"""跨端开播提示：基于 MaiGO 在播状态，延迟确认正式场稳定后唤醒 QQ 麦麦进群喊人。"""

from __future__ import annotations

from dataclasses import dataclass
import json
import logging
import os
from pathlib import Path
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

_KEEP_ANNOUNCED = 50
# 同一场直播里上一个会话结束到下一个会话开始的间隔不超过这个值，就视为同一场接着播，不重新计时
_SHOW_MERGE_GAP_MS = 10 * 60_000
_KEEP_SHOWS = 20
_PLATFORM_NAMES = {"bilibili": "B站", "douyin": "抖音", "youtube": "YouTube", "twitch": "Twitch"}


def _default_now_ms() -> int:
    return int(time.time() * 1000)


def build_room_url(platform: str, room_id: str, override: str = "") -> str:
    """构造直播间访问地址：优先采用人工覆盖配置，否则按 B 站规则拼接。"""
    if override.strip():
        return override.strip()
    if platform.strip().lower() == "bilibili" and room_id.strip():
        return f"https://live.bilibili.com/{room_id.strip()}"
    return ""


def _platform_label(platform: str) -> str:
    return _PLATFORM_NAMES.get(platform.strip().lower(), platform.strip())


@dataclass(frozen=True)
class GoLiveSettings:
    """开播延迟喊人运行参数。"""

    group_ids: Tuple[str, ...] = ()
    platform: str = "qq"
    self_branch_id: str = "maibot"
    delay_ms: int = 300_000
    # 候场倒计时阶段只需极短确认即可喊人：此时观众还没入场，早喊才能把人叫来；
    # 正式开播仍走 delay_ms，避免刚开播网络抖动时误喊。
    prelive_confirm_ms: int = 5_000
    stale_after_ms: int = 180_000
    room_url: str = ""


class GoLiveAnnouncer:
    """跟踪来自其他分支（如 Amaidesu）的在播场次，满足稳定时长后托 QQ 麦麦喊人。

    触发条件：后台定时轮询收到 MaiGO ``active_sessions`` 更新时 ``observe_and_tick``；
    执行顺序：过滤本分支场次 -> 按 ``checkout_id`` 检查历史已喊落盘 -> 核对心跳未过期且
    已稳定超过 ``delay_ms`` -> 先记入落盘集合防重发 -> 逐群调用 ``maisaka.proactive.trigger``。
    """

    def __init__(
        self,
        ctx: Any,
        settings: GoLiveSettings,
        *,
        state_path: Optional[Path],
        logger: Optional[logging.Logger] = None,
        clock_ms: Callable[[], int] = _default_now_ms,
        on_group_notified: Optional[Callable[[str, str], None]] = None,
    ) -> None:
        self._ctx = ctx
        self._settings = settings
        self._state_path = state_path
        self._logger = logger or logging.getLogger("plugin.maigo_adapter")
        self._clock_ms = clock_ms
        self._on_group_notified = on_group_notified
        self._announced: List[str] = []
        # “哪一场直播”的计时起点：场次键 -> (这一场最早开始时刻, 最近一次见到心跳的时刻)
        self._shows: Dict[str, Tuple[int, int]] = {}

    def update_settings(self, settings: GoLiveSettings) -> None:
        self._settings = settings

    def load(self) -> None:
        """从插件数据目录读回历史已喊场次编号，避免进程重启后同场重复喊人。"""
        if self._state_path is None or not self._state_path.exists():
            return
        try:
            raw = json.loads(self._state_path.read_text(encoding="utf-8"))
            self._announced = [str(item) for item in (raw.get("announced") or [])]
            for key, pair in (raw.get("shows") or {}).items():
                if isinstance(pair, (list, tuple)) and len(pair) == 2:
                    self._shows[str(key)] = (int(pair[0]), int(pair[1]))
        except Exception as exc:
            self._logger.error(f"读取开播喊人记录失败（{self._state_path}），从空记录开始: {exc}")
            self._announced = []
            self._shows = {}

    @staticmethod
    def _show_key(sess: Dict[str, Any]) -> str:
        """同一场直播的身份：同一分支、平台、房间与场次标题（直播中途换会话时这几项不变）。"""
        parts = ("branch_id", "platform", "room_id", "title")
        return "|".join(str(sess.get(name) or "").strip().lower() for name in parts)

    def _show_started_ms(self, sess: Dict[str, Any], started_ms: int, heartbeat_ms: int) -> int:
        """返回这一场直播真正的开播时刻。

        触发条件：每轮检查到一个在播会话时调用。
        处理顺序：按场次键查上一个会话记录 -> 衡接得上（间隔不超过合并阈值）就沿用最早的开始时刻 -> 否则从当前会话重新计。
        原因：主播端在同一场直播里会换会话（例如开场后几分钟切换编号），若按每个会话各自计时，“稳定播满 5 分钟”
        会被重置，只喚人的动作就被拖到群友已经手动转发之后。
        """
        key = self._show_key(sess)
        prev = self._shows.get(key)
        if prev is not None and prev[0] <= started_ms and started_ms - prev[1] <= _SHOW_MERGE_GAP_MS:
            first_ms = prev[0]
            last_seen_ms = max(prev[1], heartbeat_ms)
        else:
            first_ms = started_ms
            last_seen_ms = heartbeat_ms
        self._shows[key] = (first_ms, last_seen_ms)
        if len(self._shows) > _KEEP_SHOWS:
            newest = sorted(self._shows.items(), key=lambda kv: kv[1][1], reverse=True)[:_KEEP_SHOWS]
            self._shows = dict(newest)
        # 新的一场出现时立刻落盘，插件在开播中途重启也不会丢掉这场的起始时刻
        if prev is None or prev[0] != first_ms:
            self._save_state()
        return first_ms

    async def observe_and_tick(self, active_sessions: Sequence[Dict[str, Any]]) -> List[str]:
        """检查在播列表并对达标且未喊过的外部场次触发延迟开播通知，返回本次触发的场次标识。"""
        settings = self._settings
        if not settings.group_ids:
            return []
        now = self._clock_ms()
        triggered: List[str] = []
        for sess in active_sessions:
            if not isinstance(sess, dict):
                continue
            branch = str(sess.get("branch_id") or "").strip().lower()
            if not branch or branch == settings.self_branch_id:
                continue
            checkout_id = str(sess.get("checkout_id") or "").strip()
            if not checkout_id or checkout_id in self._announced:
                continue
            started_ms = int(sess.get("started_at_ms") or 0)
            heartbeat_ms = int(sess.get("last_heartbeat_ms") or started_ms)
            if started_ms <= 0:
                continue
            if now - heartbeat_ms > settings.stale_after_ms:
                continue
            phase = str(sess.get("phase") or "live").strip().lower()
            # 直播中临时维护期不触发开播喊人（此时在修问题，并非刚开播）
            if phase == "maintenance":
                continue
            if phase == "prelive":
                # 候场阶段不提前写入 _shows 的正式开播起点：若候场未满确认窗口就提前转正式开播，
                # 正式开播从真实开播时刻重新计时；只有候场确认喊出后才补记同一场次以防后续换会话重喊
                elapsed_ms = now - started_ms
                if elapsed_ms < settings.prelive_confirm_ms:
                    continue
                show_started_ms = self._show_started_ms(sess, started_ms, heartbeat_ms)
                show_id = f"show:{self._show_key(sess)}@{show_started_ms}"
            else:
                # 计时从这一场直播的真正开播时刻算起，不因主播端中途换会话而重置；同一场只喊一次
                show_started_ms = self._show_started_ms(sess, started_ms, heartbeat_ms)
                show_id = f"show:{self._show_key(sess)}@{show_started_ms}"
                if show_id in self._announced:
                    continue
                elapsed_ms = now - show_started_ms
                if elapsed_ms < settings.delay_ms:
                    continue

            # 先落盘防重入，避免发通知过程中失败重入刷屏
            self._remember(checkout_id, show_id)
            prompt = self._build_request_text(sess, elapsed_ms, now_ms=now, phase=phase)
            for gid in settings.group_ids:
                try:
                    await self._notify_group(gid, prompt, checkout_id=checkout_id)
                except Exception as exc:
                    self._logger.error(f"跨端开播喊人在群 {gid} 执行异常: {exc}", exc_info=True)
            triggered.append(checkout_id)
        return triggered

    def _build_request_text(self, sess: Dict[str, Any], elapsed_ms: int, *, now_ms: int, phase: str) -> str:
        title = str(sess.get("title") or "").strip()
        title_part = f"《{title}》" if title else ""
        plat = _platform_label(str(sess.get("platform") or ""))
        where = f"在{plat}" if plat else ""
        # 直播端自报的 stream_url 优先（原样透传，不经模型脱敏），缺失时按房间号规则拼
        url = str(sess.get("stream_url") or "").strip() or build_room_url(
            str(sess.get("platform") or ""), str(sess.get("room_id") or ""), self._settings.room_url
        )
        link = f"，直播间 {url}" if url else ""
        if phase == "prelive":
            ends_ms = int(sess.get("countdown_ends_at_ms") or 0)
            if ends_ms > 0:
                remain_min = max(1, round((ends_ms - now_ms) / 60_000))
                timing = f"约 {remain_min} 分钟后正式开始"
            else:
                timing = "马上就要正式开始"
            return (
                f"直播那边的你{where}准备开播{title_part}{link}，{timing}。"
                "用你自己的语气在群里喊大家来看直播。\n这件事请一定在群里说到。"
            )
        minutes = max(1, round(elapsed_ms / 60_000))
        return (
            f"直播那边的你{where}开播了{title_part}{link}，已经稳定播了约 {minutes} 分钟。"
            "用你自己的语气在群里喊大家来看直播。\n这件事请一定在群里说到。"
        )

    async def _notify_group(self, group_id: str, request: str, *, checkout_id: str) -> None:
        raw = await self._ctx.chat.get_stream_by_group_id(group_id, platform=self._settings.platform)
        stream = raw.get("stream") if isinstance(raw, dict) and isinstance(raw.get("stream"), dict) else raw
        if not isinstance(stream, dict) or not stream.get("stream_id"):
            self._logger.error(f"跨端开播喊人找不到群 {group_id} 的会话信息: {raw}")
            return
        res = await self._ctx.maisaka.proactive.trigger(
            str(stream["stream_id"]),
            request,
            reason="maigo_go_live",
            priority="高",
            metadata={"source": "maigo", "checkout_id": checkout_id},
        )
        if isinstance(res, dict) and res.get("success") is True:
            self._logger.info(f"已触发 QQ 麦麦到群 {group_id} 喊人看直播（checkout={checkout_id}）")
            if self._on_group_notified is not None:
                self._on_group_notified(checkout_id, group_id)
        else:
            self._logger.warning(f"跨端开播喊人未被宿主受理（群 {group_id}）: {res}")

    def _remember(self, checkout_id: str, show_id: str = "") -> None:
        self._announced.append(checkout_id)
        if show_id:
            self._announced.append(show_id)
        del self._announced[:-_KEEP_ANNOUNCED]
        self._save_state()

    def _save_state(self) -> None:
        if self._state_path is None:
            return
        try:
            self._state_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._state_path.with_suffix(".tmp")
            payload = {
                "announced": self._announced,
                "shows": {key: list(pair) for key, pair in self._shows.items()},
            }
            tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
            os.replace(tmp, self._state_path)
        except OSError as exc:
            self._logger.error(f"保存开播喊人记录失败（{self._state_path}）: {exc}")
