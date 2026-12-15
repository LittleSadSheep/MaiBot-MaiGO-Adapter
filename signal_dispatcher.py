"""跨端信令外发调度器：将直播完成回执、直播主动冒泡与下播小结交给 QQ 麦麦自然发声。"""

from __future__ import annotations

from dataclasses import dataclass
import base64
import json
import logging
import os
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

from .context_cache import SessionTracker
from .maigo_client import MaiGOClient, MaiGOClientError

_KEEP_HANDLED = 200


@dataclass(frozen=True)
class SignalDispatchSettings:
    """播中实时回执与主动发群调度参数。"""

    enabled: bool = True
    platform: str = "qq"
    self_branch_id: str = "maibot"
    allowed_group_ids: Tuple[str, ...] = ()
    default_group_id: str = ""
    allow_private: bool = True


class SignalDispatcher:
    """消费 MaiGO 下发的待外发实时信令，并调用 ``maisaka.proactive.trigger`` 自然发声。

    触发条件：SSE 推送或定时刷新收到 ``pending_outbound_signals`` 时触发；
    执行顺序：按 signal_id 去重（持久化防重启重发）-> 解析原群/目标群会话 ID ->
    先落盘再触发 Maisaka 主动发言 -> 回写 MaiGO ``mark_notified=true`` 完结外发队列。

    直播端主动发群不设任何频率上限：麦麦在游戏里卡住时要把问题赶紧说出来，
    而丢一条主动发群的代价是问题无声消失、没人知道她卡过，比刷屏更贵；
    发多发少由直播端工具的克制使用约定和 Maisaka 自己决定要不要开口来约束。
    """

    def __init__(
        self,
        ctx: Any,
        tracker: SessionTracker,
        settings: SignalDispatchSettings,
        *,
        state_path: Optional[Path],
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self._ctx = ctx
        self._tracker = tracker
        self._settings = settings
        self._state_path = state_path
        self._logger = logger or logging.getLogger("plugin.maigo_adapter")
        self._handled: List[int] = []

    def update_settings(self, settings: SignalDispatchSettings) -> None:
        self._settings = settings

    def load(self) -> None:
        """加载已外发的信令编号，防止进程重启后重复向群里回执或发帖。"""
        if self._state_path is None or not self._state_path.exists():
            return
        try:
            raw = json.loads(self._state_path.read_text(encoding="utf-8"))
            self._handled = [int(x) for x in (raw.get("handled") or [])]
        except Exception as exc:
            self._logger.warning(f"读取跨端信令外发记录失败（{self._state_path}），从空记录开始: {exc}")
            self._handled = []

    async def dispatch_signals(
        self,
        signals: Sequence[Dict[str, Any]],
        *,
        client: Optional[MaiGOClient],
    ) -> List[int]:
        """依次处理一批待外发信令，返回本次实际触发发声的 signal_id 列表。"""
        if not self._settings.enabled or not signals:
            return []
        triggered: List[int] = []
        for sig in signals:
            if not isinstance(sig, dict):
                continue
            sig_id = int(sig.get("id") or 0)
            checkout_id = str(sig.get("checkout_id") or "").strip()
            if sig_id <= 0 or not checkout_id:
                continue
            if sig_id in self._handled:
                await self._ack_notified(client, checkout_id, sig_id)
                continue

            direction = str(sig.get("direction") or "").strip()
            if direction == "to_live":
                sent = await self._handle_receipt_signal(sig, client=client)
            elif direction == "from_live":
                if str(sig.get("kind") or "").strip() == "recap":
                    sent = await self._handle_recap_signal(sig, client=client)
                else:
                    sent = await self._handle_live_post_signal(sig, client=client)
            else:
                sent = False
            if sent:
                triggered.append(sig_id)
        return triggered

    async def _handle_receipt_signal(
        self,
        sig: Dict[str, Any],
        *,
        client: Optional[MaiGOClient],
    ) -> bool:
        """处理直播端对此前群聊/私聊托付事项的完成或暂缓回执。"""
        sig_id = int(sig["id"])
        checkout_id = str(sig["checkout_id"])
        status = str(sig.get("status") or "").strip()
        if status not in ("done", "deferred") or not bool(sig.get("reply_back", True)):
            return False

        source_scope = str(sig.get("source_scope") or "").strip()
        stream_id = await self._resolve_scope_to_stream(source_scope, allow_private=self._settings.allow_private)
        if not stream_id:
            self._logger.warning(f"信令 #{sig_id} 找不到回执目标会话（source_scope={source_scope!r}），标记已处理")
            self._remember(sig_id)
            await self._ack_notified(client, checkout_id, sig_id)
            return False

        content = str(sig.get("content") or "").strip()
        reply_note = str(sig.get("reply_note") or "").strip()
        requester = str(sig.get("requester") or "").strip()
        media_id = str(sig.get("media_id") or "").strip()
        who = f"给{requester}" if requester else "之前"

        # 先落盘防重；若附带游戏凭证截图则先单独发图并同步进 Maisaka 历史，再紧跟自然文字回执
        self._remember(sig_id)
        photo_sent = await self._maybe_send_media(stream_id, media_id, client=client)
        photo_clause = "你刚刚已经把游戏现场截图发进群里了，紧接着" if photo_sent else ""
        if status == "done":
            detail = f"（结果：{reply_note}）" if reply_note else ""
            prompt = (
                f"你刚刚在直播/游戏里把{who}答应办的事做完了：「{content}」{detail}。"
                f"{photo_clause}用你自己的自然口吻顺手在群里/聊天里告诉对方一声已经弄好了。"
            )
        else:
            detail = f"（原因：{reply_note}）" if reply_note else ""
            prompt = (
                f"你刚刚在直播/游戏里看了一下{who}答应办的事：「{content}」，眼下暂时没法马上办{detail}。"
                f"{photo_clause}用你自己的自然口吻顺手告诉对方一声当前情况。"
            )

        ok = await self._trigger_proactive(
            stream_id,
            prompt,
            reason="maigo_signal_receipt",
            metadata={
                "source": "maigo",
                "signal_id": sig_id,
                "checkout_id": checkout_id,
                "status": status,
                "photo_sent": photo_sent,
            },
        )
        await self._ack_notified(client, checkout_id, sig_id)
        return ok or photo_sent

    async def _handle_live_post_signal(
        self,
        sig: Dict[str, Any],
        *,
        client: Optional[MaiGOClient],
    ) -> bool:
        """处理直播/游戏期间麦麦主动向群里发声或晒图的请求。"""
        sig_id = int(sig["id"])
        checkout_id = str(sig["checkout_id"])
        target_scope = str(sig.get("target_scope") or "").strip()
        allowed = self._settings.allowed_group_ids
        default_gid = self._settings.default_group_id
        group_id = self._tracker.resolve_group_by_target(
            target_scope,
            allowed_group_ids=allowed,
            default_group_id=default_gid,
        )
        if not group_id and target_scope and hasattr(self._tracker, "ensure_groups_resolved"):
            await self._tracker.ensure_groups_resolved()
            group_id = self._tracker.resolve_group_by_target(
                target_scope,
                allowed_group_ids=allowed,
                default_group_id=default_gid,
            )
        if not group_id:
            self._logger.warning(f"直播主动发群信令 #{sig_id} 未匹配到允许的群（target={target_scope!r}），跳过")
            self._remember(sig_id)
            await self._ack_notified(
                client,
                checkout_id,
                sig_id,
                status="expired",
                reply_note="未匹配到允许的目标群" if target_scope else "未指定目标群且未配置多群默认目标",
            )
            return False

        stream_id = await self._resolve_group_to_stream(group_id)
        if not stream_id:
            self._logger.warning(f"直播主动发群信令 #{sig_id} 解析群 {group_id} 会话失败，跳过")
            self._remember(sig_id)
            await self._ack_notified(
                client,
                checkout_id,
                sig_id,
                status="expired",
                reply_note="解析目标群会话失败",
            )
            return False

        content = str(sig.get("content") or "").strip()
        media_id = str(sig.get("media_id") or "").strip()
        self._remember(sig_id)

        # 单独发图 + 紧跟自然文字：先把游戏截图发出并同步到 Maisaka 历史，随后唤醒 Maisaka 自然接话
        photo_sent = await self._maybe_send_media(stream_id, media_id, client=client)
        if photo_sent:
            prompt = (
                f"你此刻正在直播/玩游戏，刚刚顺手往群里发了一张游戏截图，想紧接着跟大家说一句：「{content}」。"
                "用你自己的自然口吻顺手补一两句配文直接发出来，不用再重复发图，简短自然、不要带系统腔。"
            )
        else:
            prompt = (
                f"你此刻正在直播/玩游戏，刚顺手切到副屏想在群里跟大家说一句：「{content}」。"
                "用你自己的自然口吻直接发出来，简短自然、不要带系统腔。"
            )
        ok = await self._trigger_proactive(
            stream_id,
            prompt,
            reason="maigo_live_post",
            metadata={"source": "maigo", "signal_id": sig_id, "checkout_id": checkout_id, "photo_sent": photo_sent},
        )
        delivered = ok or photo_sent
        await self._ack_notified(
            client,
            checkout_id,
            sig_id,
            status="done" if delivered else "expired",
            reply_note="" if delivered else "触发主动发言未被宿主受理",
        )
        return delivered

    async def _handle_recap_signal(
        self,
        sig: Dict[str, Any],
        *,
        client: Optional[MaiGOClient],
    ) -> bool:
        """处理正式直播签入后的下播小结：把本场纪要交给麦麦，让她用自己的口吻在群里说一场播了啥。

        小结由 MaiGO 在签入时拼装（时长、纪要、转正留单），目标群留空——与直播主动冒泡
        不同，直播端无从知道该发哪个群，这里按配置的默认群落点；未配置默认群且允许多群时
        不发，宁缺勿错。
        """
        sig_id = int(sig["id"])
        checkout_id = str(sig["checkout_id"])
        allowed = self._settings.allowed_group_ids
        group_id = self._tracker.resolve_group_by_target(
            str(sig.get("target_scope") or ""),
            allowed_group_ids=allowed,
            default_group_id=self._settings.default_group_id,
        )
        if not group_id:
            self._logger.warning(f"下播小结信令 #{sig_id} 未匹配到落点群（未配置默认群或多群无默认），跳过")
            self._remember(sig_id)
            await self._ack_notified(
                client,
                checkout_id,
                sig_id,
                status="expired",
                reply_note="未配置默认群，无处发下播小结",
            )
            return False

        stream_id = await self._resolve_group_to_stream(group_id)
        if not stream_id:
            self._logger.warning(f"下播小结信令 #{sig_id} 解析群 {group_id} 会话失败，跳过")
            self._remember(sig_id)
            await self._ack_notified(
                client,
                checkout_id,
                sig_id,
                status="expired",
                reply_note="解析目标群会话失败",
            )
            return False

        content = str(sig.get("content") or "").strip()
        self._remember(sig_id)
        # 防吹牛约束写进提示词：她只能转述小结里真发生的事，纪要里没有的不得编
        prompt = (
            f"你刚下播。这是这场直播的小结：\n{content}\n"
            "用你自己的自然口吻在群里跟大家聊聊今天这场播了什么，简短自然、不要带系统腔；"
            "只说小结里真发生的事，小结里没提到的不要编。"
            "如果小结里有没办完、留到下次的事，顺带提一句下次补上。"
        )
        ok = await self._trigger_proactive(
            stream_id,
            prompt,
            reason="maigo_recap",
            metadata={"source": "maigo", "signal_id": sig_id, "checkout_id": checkout_id},
        )
        await self._ack_notified(
            client,
            checkout_id,
            sig_id,
            status="done" if ok else "expired",
            reply_note="" if ok else "触发主动发言未被宿主受理",
        )
        return ok

    async def _maybe_send_media(
        self,
        stream_id: str,
        media_id: str,
        *,
        client: Optional[MaiGOClient],
    ) -> bool:
        """若信令附带临时图片引用，从 MaiGO 拉取后调用 send.image 单独发出并同步至 Maisaka 历史。"""
        if not media_id or client is None:
            return False
        download_fn = getattr(client, "download_media", None)
        if not callable(download_fn):
            return False
        try:
            raw_bytes = await download_fn(media_id)
            if not raw_bytes:
                return False
            image_b64 = base64.b64encode(raw_bytes).decode("ascii")
            res = await self._ctx.send.image(
                image_b64,
                stream_id,
                sync_to_maisaka_history=True,
                maisaka_source_kind="maigo_live_photo",
            )
            sent = bool(res.get("sent", True)) if isinstance(res, dict) else bool(res)
            if sent:
                self._logger.info(f"已向会话 {stream_id} 发送直播游戏截图（media_id={media_id}, {len(raw_bytes)}B）")
            else:
                self._logger.warning(f"向会话 {stream_id} 发送直播游戏截图未成功（media_id={media_id}）: {res}")
            return sent
        except Exception as exc:
            self._logger.warning(f"拉取或发送直播游戏截图失败（media_id={media_id}，继续发文字）: {exc}")
            return False

    async def _resolve_scope_to_stream(self, scope: str, *, allow_private: bool) -> Optional[str]:
        if scope.startswith("group:"):
            gid = scope[6:].strip()
            if self._settings.allowed_group_ids and gid not in self._settings.allowed_group_ids:
                return None
            return await self._resolve_group_to_stream(gid)
        if scope.startswith("private:"):
            return scope[8:].strip() if allow_private else None
        if scope.startswith("stream:"):
            return scope[7:].strip() or None
        return None

    async def _resolve_group_to_stream(self, group_id: str) -> Optional[str]:
        if not group_id:
            return None
        try:
            raw = await self._ctx.chat.get_stream_by_group_id(group_id, platform=self._settings.platform)
        except Exception as exc:
            self._logger.warning(f"查询群 {group_id} 会话失败: {exc}")
            return None
        stream = raw.get("stream") if isinstance(raw, dict) and isinstance(raw.get("stream"), dict) else raw
        if isinstance(stream, dict) and stream.get("stream_id"):
            return str(stream["stream_id"])
        return None

    async def _trigger_proactive(
        self,
        stream_id: str,
        request: str,
        *,
        reason: str,
        metadata: Dict[str, Any],
    ) -> bool:
        try:
            res = await self._ctx.maisaka.proactive.trigger(
                stream_id,
                request,
                reason=reason,
                priority="高",
                metadata=metadata,
            )
        except Exception as exc:
            self._logger.error(f"触发跨端实时主动发言失败（stream={stream_id}, reason={reason}）: {exc}", exc_info=True)
            return False
        if isinstance(res, dict) and res.get("success") is True:
            self._logger.info(f"已触发跨端实时主动发言（stream={stream_id}, reason={reason}, meta={metadata}）")
            return True
        self._logger.warning(f"跨端实时主动发言未被宿主受理（stream={stream_id}, reason={reason}）: {res}")
        return False

    async def _ack_notified(
        self,
        client: Optional[MaiGOClient],
        checkout_id: str,
        signal_id: int,
        *,
        status: Optional[str] = None,
        reply_note: str = "",
    ) -> None:
        if client is None:
            return
        payload: Dict[str, Any] = {"mark_notified": True}
        if status:
            payload["status"] = status
        if reply_note:
            payload["reply_note"] = reply_note
        try:
            await client.patch_signal(checkout_id, signal_id, payload)
        except MaiGOClientError as exc:
            self._logger.warning(f"回写信令 #{signal_id} 外发确认失败（不影响已发消息）: {exc}")

    def _remember(self, signal_id: int) -> None:
        if signal_id not in self._handled:
            self._handled.append(signal_id)
        del self._handled[:-_KEEP_HANDLED]
        if self._state_path is None:
            return
        try:
            self._state_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._state_path.with_suffix(".tmp")
            tmp.write_text(json.dumps({"handled": self._handled}, ensure_ascii=False), encoding="utf-8")
            os.replace(tmp, self._state_path)
        except OSError as exc:
            self._logger.error(f"保存跨端信令外发记录失败（{self._state_path}）: {exc}")
