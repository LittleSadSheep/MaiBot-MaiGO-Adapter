"""MaiBot-MaiGO-Adapter 主插件：连接 MaiBot 与 MaiGO 跨端记忆生活流中心。"""

from __future__ import annotations

import asyncio
import hashlib
import re
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence
import uuid

from maibot_sdk import HookHandler, MaiBotPlugin, Tool
from maibot_sdk.types import ToolParameterInfo, ToolParamType

from .backfill import HistoryBackfiller
from .config import MaiGOAdapterConfig
from .content_safety import check_qq_outbound_compliance
from .context_cache import (
    ContextCacheStore,
    SessionTracker,
    extract_plain_text,
    format_dynamic_block,
    format_replyer_topics_snippet,
    format_schedule_reply_snippet,
    insert_dynamic_context_item,
    insert_stable_brief_item,
    is_in_quiet_hours,
)
from .embodied_attention import (
    BiliVideoSearcher,
    EmbodiedAttentionCoordinator,
    EmbodiedSettings,
    GroupPublicTopicDetector,
    has_self_hush_promise,
    sanitize_group_planner_output_items,
    sanitize_public_text,
    strip_unsolicited_group_ats,
)
from .go_live import GoLiveAnnouncer, GoLiveSettings
from .hermes_search import HermesRunnerFn, HermesWebSearcher
from .link_guard import LinkGuard, asks_for_link
from .maigo_client import HttpMaiGOClient, MaiGOClient, MaiGOClientError
from .proactive_board import ProactiveBoardDispatcher, ProactiveShareSettings
from .signal_dispatcher import SignalDispatcher, SignalDispatchSettings
from .speech_buffer import SpeechWindowBuffer, is_pre_recall_candidate_query

_CONTEXT_ITEM_SCHEMA_VERSION = 1
_PRE_RECALL_CACHE_TTL_MS = 60_000
# 刚联网查证到的链接只在这段时间内交给回复器引用，过了就当作不再相关
_LOOKUP_LINK_TTL_MS = 5 * 60_000
# 这些条目是真实的聊天、系统任务与工具结果，里面出现的链接才算“有出处”
_LINK_SOURCE_ITEM_TYPES = frozenset({"UserMessageItem", "SystemMessageItem", "FunctionCallOutputItem"})
_RECALL_META_PREFIX_RE = re.compile(r"^\[[^\]]+\]\s*")
_RECALL_MISS_MARKERS = ("未检索到", "没有找到", "暂无", "未查到", "未命中")


def _default_now_ms() -> int:
    return int(time.time() * 1000)


class MaiGOAdapterPlugin(MaiBotPlugin):
    """零侵入对接 MaiGO 的 MaiBot 轻量适配器插件。

    职责边界：
    1. 入站监听 ``chat.receive.after_process`` 追踪会话作用域、近期发言人与当前提问正文；
    2. 出站监听 ``send_service.after_send``，经窗口归并缓冲器过滤命令回执与水词后，
       将白名单群（``group``）与私聊（``private``）的高信噪比对话段异步上报给 ``POST /api/v1/events``；
    3. 规划前置注入带工具分工说明的慢层简报、高置信度短超时自动预召回与快层动态上下文；
       回复前置改走精简注入（动态近况 + 最多 3 条约定 + 本轮预召回），避免重复堆砌慢层；
    4. 定时刷新本地缓存，监听其他端稳定开播并在通知群延迟喊人，暴露 ``recall_life`` 工具供深度翻查。
    """

    config_model = MaiGOAdapterConfig

    def __init__(
        self,
        *,
        client_factory: Optional[Callable[[MaiGOAdapterConfig], MaiGOClient]] = None,
        clock_ms: Callable[[], int] = _default_now_ms,
        rand_int: Optional[Callable[[int, int], int]] = None,
        async_sleep: Optional[Callable[[float], Awaitable[None]]] = None,
        bili_runner: Optional[Callable[[Sequence[str], float], Awaitable[tuple[int, str, str]]]] = None,
        hermes_runner: Optional[HermesRunnerFn] = None,
        bot_nickname: Optional[str] = None,
        start_background: bool = True,
    ) -> None:
        super().__init__()
        self._client_factory = client_factory
        self._clock_ms = clock_ms
        self._rand_int = rand_int
        self._async_sleep = async_sleep
        self._bili_runner = bili_runner
        self._hermes_runner = hermes_runner
        self._bot_nickname = (bot_nickname or "").strip()
        self._nickname_probed = bool(self._bot_nickname)
        self._start_background = start_background
        self._client: Optional[MaiGOClient] = None
        self._tracker: Optional[SessionTracker] = None
        self._cache: Optional[ContextCacheStore] = None
        self._go_live: Optional[GoLiveAnnouncer] = None
        self._signal_dispatcher: Optional[SignalDispatcher] = None
        self._proactive_board: Optional[ProactiveBoardDispatcher] = None
        self._embodied: Optional[EmbodiedAttentionCoordinator] = None
        self._topic_detector: Optional[GroupPublicTopicDetector] = None
        self._bili_searcher: Optional[BiliVideoSearcher] = None
        self._hermes_searcher: Optional[HermesWebSearcher] = None
        self._link_guard: Optional[LinkGuard] = None
        self._backfiller: Optional[HistoryBackfiller] = None
        self._speech_buffer: Optional[SpeechWindowBuffer] = None
        self._last_pre_recall: Dict[str, tuple[int, str]] = {}
        self._pre_recall_dedup: Dict[str, tuple[str, int, str, str]] = {}
        self._last_planner_all_seq: Dict[str, int] = {}
        self._session_silent_wakeup: Dict[str, bool] = {}
        self._pending_tool_continuation: Dict[str, bool] = {}
        self._recall_turn_counts: Dict[str, tuple[int, int]] = {}
        self._last_research_ms: int = -10**9
        self._recent_research_queries: Dict[str, int] = {}
        # 会话 -> (查证时间, [(标题, 链接)])：把联网查证拿到的网址直接交给回复器，避免只传文字转述导致链接丢失
        self._recent_lookup_links: Dict[str, tuple[int, List[tuple[str, str]]]] = {}
        self._poll_task: Optional[asyncio.Task[None]] = None
        self._sse_task: Optional[asyncio.Task[None]] = None
        self._backfill_task: Optional[asyncio.Task[int]] = None
        self._pending_tasks: set[asyncio.Task[Any]] = set()
        self._schema_mismatch_logged = False

    def _build_client(self, cfg: MaiGOAdapterConfig) -> MaiGOClient:
        if self._client_factory is not None:
            return self._client_factory(cfg)
        return HttpMaiGOClient(
            base_url=cfg.server.url,
            token=cfg.server.token,
            timeout_ms=cfg.server.request_timeout_ms,
        )

    def _go_live_settings(self, cfg: MaiGOAdapterConfig) -> GoLiveSettings:
        groups = tuple(dict.fromkeys(item.strip() for item in cfg.go_live.group_ids if item.strip()))
        return GoLiveSettings(
            group_ids=groups,
            platform=cfg.scope.platform.strip() or "qq",
            self_branch_id=(cfg.server.branch_id or "maibot").strip().lower(),
            delay_ms=cfg.go_live.delay_ms,
            prelive_confirm_ms=cfg.go_live.prelive_confirm_ms,
            stale_after_ms=cfg.go_live.stale_after_ms,
            room_url=cfg.go_live.room_url.strip(),
        )

    def _relay_settings(self, cfg: MaiGOAdapterConfig) -> SignalDispatchSettings:
        raw_groups = cfg.relay.allowed_group_ids or cfg.scope.group_ids
        allowed = tuple(dict.fromkeys(item.strip() for item in raw_groups if item.strip()))
        return SignalDispatchSettings(
            enabled=cfg.relay.enabled,
            platform=cfg.scope.platform.strip() or "qq",
            self_branch_id=(cfg.server.branch_id or "maibot").strip().lower(),
            allowed_group_ids=allowed,
            default_group_id=cfg.relay.default_group_id.strip(),
            allow_private=cfg.relay.allow_private,
        )

    def _proactive_share_settings(self, cfg: MaiGOAdapterConfig) -> ProactiveShareSettings:
        ps = cfg.proactive_share
        raw_groups = ps.allowed_group_ids or cfg.scope.group_ids
        allowed = tuple(dict.fromkeys(item.strip() for item in raw_groups if item.strip()))
        topic_only = tuple(dict.fromkeys(item.strip() for item in ps.topic_match_only_group_ids if item.strip()))
        return ProactiveShareSettings(
            enabled=ps.enabled,
            platform=cfg.scope.platform.strip() or "qq",
            self_branch_id=(cfg.server.branch_id or "maibot").strip().lower(),
            allowed_group_ids=allowed,
            stash_ttl_ms=max(1, int(ps.stash_ttl_minutes)) * 60_000,
            quiet_start_hour=int(ps.quiet_start_hour),
            quiet_start_minute=int(ps.quiet_start_minute),
            quiet_end_hour=int(ps.quiet_end_hour),
            quiet_end_minute=int(ps.quiet_end_minute),
            cold_group_latest_hour=int(ps.cold_group_latest_hour),
            timezone_offset_hours=int(ps.timezone_offset_hours),
            group_cooldown_ms=max(0, int(ps.group_cooldown_minutes)) * 60_000,
            daily_limit=max(0, int(ps.daily_limit)),
            min_delay_ms=max(0, int(ps.min_delay_seconds)) * 1_000,
            max_delay_ms=max(0, int(ps.max_delay_seconds)) * 1_000,
            busy_chat_window_ms=max(0, int(ps.busy_chat_window_seconds)) * 1_000,
            self_busy_window_ms=max(0, int(ps.self_busy_window_seconds)) * 1_000,
            cold_group_min_idle_ms=max(0, int(ps.cold_group_min_idle_minutes)) * 60_000,
            skip_when_live=bool(ps.skip_when_live),
            unanswered_lock_limit=max(1, int(ps.unanswered_lock_limit)),
            group_profile_auto_enabled=bool(ps.group_profile_auto_enabled),
            topic_match_only_group_ids=topic_only,
            hush_cooldown_ms=max(0, int(ps.hush_cooldown_minutes)) * 60_000,
        )

    def _embodied_settings(self, cfg: MaiGOAdapterConfig) -> EmbodiedSettings:
        em = cfg.embodied
        return EmbodiedSettings(
            enabled=bool(em.enabled),
            speaking_defer_min_ms=int(em.speaking_defer_min_ms),
            speaking_defer_max_ms=int(em.speaking_defer_max_ms),
            stale_after_ms=int(cfg.go_live.stale_after_ms),
            self_branch_id=(cfg.server.branch_id or "maibot").strip().lower(),
            emoji_cooldown_ms=max(0, int(em.emoji_cooldown_seconds)) * 1_000,
        )

    def _link_guard_kwargs(self, cfg: MaiGOAdapterConfig) -> Dict[str, Any]:
        """把链接守卫配置转成构造/热更新参数；自家直播间地址始终放行。"""
        lg = cfg.link_guard
        prefixes = [item.strip() for item in lg.allowed_url_prefixes if item.strip()]
        room_url = cfg.go_live.room_url.strip()
        if room_url:
            prefixes.append(room_url)
        return {
            "enabled": bool(lg.enabled),
            "known_ttl_ms": max(1, int(lg.known_ttl_minutes)) * 60_000,
            "group_link_cooldown_ms": max(0, int(lg.group_link_cooldown_minutes)) * 60_000,
            "allowed_url_prefixes": prefixes,
        }

    async def on_load(self) -> None:
        """初始化 HTTP 客户端、作用域追踪器、持久化缓存并按需开启后台同步循环。"""
        cfg = self.config
        self._client = self._build_client(cfg)
        self._tracker = SessionTracker(
            self.ctx,
            platform=cfg.scope.platform,
            group_ids=cfg.scope.group_ids,
            sync_private=cfg.scope.sync_private,
            public_fallback_groups=cfg.scope.public_fallback_groups,
            logger=self.ctx.logger,
            clock_ms=self._clock_ms,
        )
        self._cache = ContextCacheStore(
            self.ctx.paths.data_dir / "maigo_cache.json",
            logger=self.ctx.logger,
            clock_ms=self._clock_ms,
        )
        self._cache.load()
        emb_kwargs: Dict[str, Any] = {"clock_ms": self._clock_ms, "logger": self.ctx.logger}
        if self._rand_int is not None:
            emb_kwargs["rand_int"] = self._rand_int
        if self._async_sleep is not None:
            emb_kwargs["async_sleep"] = self._async_sleep
        self._embodied = EmbodiedAttentionCoordinator(self._embodied_settings(cfg), **emb_kwargs)
        self._topic_detector = GroupPublicTopicDetector(
            branch_id=(cfg.server.branch_id or "maibot").strip().lower(),
            enabled=bool(cfg.embodied.group_to_live_topic_enabled),
            cooldown_minutes=int(cfg.embodied.group_topic_cooldown_minutes),
        )
        bili_kwargs: Dict[str, Any] = {
            "enabled": bool(cfg.embodied.bili_search_enabled),
            "bili_bin": cfg.embodied.bili_bin,
            "cooldown_ms": int(cfg.embodied.bili_search_cooldown_ms),
            "clock_ms": self._clock_ms,
            "logger": self.ctx.logger,
        }
        if self._bili_runner is not None:
            bili_kwargs["runner"] = self._bili_runner
        self._bili_searcher = BiliVideoSearcher(**bili_kwargs)

        hermes_kwargs: Dict[str, Any] = {
            "enabled": bool(cfg.research.live_search_enabled),
            "hermes_bin": cfg.research.hermes_bin,
            "subscriptions_config_path": cfg.research.subscriptions_config_path,
            "proxy_url": cfg.research.proxy_url,
            "timeout_ms": int(cfg.research.live_search_timeout_ms),
            "cooldown_ms": int(cfg.research.live_search_cooldown_ms),
            "clock_ms": self._clock_ms,
            "logger": self.ctx.logger,
        }
        if self._hermes_runner is not None:
            hermes_kwargs["runner"] = self._hermes_runner
        self._hermes_searcher = HermesWebSearcher(**hermes_kwargs)

        self._go_live = GoLiveAnnouncer(
            self.ctx,
            self._go_live_settings(cfg),
            state_path=self.ctx.paths.data_dir / "go_live_announced.json",
            logger=self.ctx.logger,
            clock_ms=self._clock_ms,
            on_group_notified=self._embodied.mark_group_notified,
        )
        self._go_live.load()
        self._signal_dispatcher = SignalDispatcher(
            self.ctx,
            self._tracker,
            self._relay_settings(cfg),
            state_path=self.ctx.paths.data_dir / "signal_handled.json",
            logger=self.ctx.logger,
        )
        self._signal_dispatcher.load()
        pb_kwargs: Dict[str, Any] = {
            "state_path": self.ctx.paths.data_dir / "proactive_board_state.json",
            "logger": self.ctx.logger,
            "clock_ms": self._clock_ms,
        }
        if self._rand_int is not None:
            pb_kwargs["rand_int"] = self._rand_int
        self._proactive_board = ProactiveBoardDispatcher(
            self.ctx,
            self._tracker,
            self._proactive_share_settings(cfg),
            **pb_kwargs,
        )
        self._proactive_board.load()
        self._link_guard = LinkGuard(clock_ms=self._clock_ms, **self._link_guard_kwargs(cfg))
        for muted_gid, muted_until in self._proactive_board.muted_groups_snapshot().items():
            self._embodied.record_group_hush(muted_gid, muted_until)
        self._backfiller = HistoryBackfiller(
            data_dir=self.ctx.paths.data_dir,
            client=self._client,
            logger=self.ctx.logger,
            branch_id=(cfg.server.branch_id or "maibot").strip().lower(),
            platform=cfg.scope.platform,
            group_ids=cfg.scope.group_ids,
            sync_private=cfg.scope.sync_private,
            days=cfg.backfill.days,
            min_chars=cfg.backfill.min_chars,
            batch_size=cfg.backfill.batch_size,
            batch_interval_ms=cfg.backfill.batch_interval_ms,
            db_path=cfg.backfill.db_path,
            clock_ms=self._clock_ms,
        )
        self._speech_buffer = SpeechWindowBuffer(
            on_flush=self._send_events_safe,
            branch_id=(cfg.server.branch_id or "maibot").strip().lower(),
            enabled=cfg.speech_buffer.enabled,
            flush_idle_ms=cfg.speech_buffer.flush_idle_ms,
            max_turns=cfg.speech_buffer.max_turns,
            min_chars=cfg.speech_buffer.min_chars,
            clock_ms=self._clock_ms,
        )
        if self._start_background and cfg.plugin.enabled and cfg.server.url.strip():
            self._poll_task = asyncio.create_task(self._poll_loop(), name="maigo_adapter.poll")
            if (cfg.relay.enabled or cfg.proactive_share.enabled) and cfg.relay.sse_enabled:
                self._sse_task = asyncio.create_task(self._sse_loop(), name="maigo_adapter.sse")

    async def on_unload(self) -> None:
        """停后台轮询与 SSE 监听、刷出窗口归并缓冲、等待收尾上报任务并关闭连接。"""
        for bg in (self._poll_task, self._sse_task, self._backfill_task):
            if bg is not None and not bg.done():
                bg.cancel()
                try:
                    await bg
                except asyncio.CancelledError:
                    pass
        self._poll_task = None
        self._sse_task = None
        self._backfill_task = None
        await self.flush_pending_tasks()
        if self._client is not None:
            await self._client.close()
            self._client = None

    async def on_config_update(self, scope: str, config_data: Dict[str, Any], version: str) -> None:
        """响应配置变更：更新白名单、喊人配置、窗口缓冲与服务端连接参数。"""
        del config_data, version
        if scope != "self":
            return
        cfg = self.config
        if self._tracker is not None:
            self._tracker.update_settings(
                platform=cfg.scope.platform,
                group_ids=cfg.scope.group_ids,
                sync_private=cfg.scope.sync_private,
                public_fallback_groups=cfg.scope.public_fallback_groups,
            )
        if self._go_live is not None:
            self._go_live.update_settings(self._go_live_settings(cfg))
        if self._embodied is not None:
            self._embodied.update_settings(self._embodied_settings(cfg))
        if self._topic_detector is not None:
            self._topic_detector.update_settings(
                branch_id=(cfg.server.branch_id or "maibot").strip().lower(),
                enabled=bool(cfg.embodied.group_to_live_topic_enabled),
                cooldown_minutes=int(cfg.embodied.group_topic_cooldown_minutes),
            )
        if self._bili_searcher is not None:
            self._bili_searcher.update_settings(
                enabled=bool(cfg.embodied.bili_search_enabled),
                bili_bin=cfg.embodied.bili_bin,
                cooldown_ms=int(cfg.embodied.bili_search_cooldown_ms),
            )
        if self._hermes_searcher is not None:
            self._hermes_searcher.update_settings(
                enabled=bool(cfg.research.live_search_enabled),
                hermes_bin=cfg.research.hermes_bin,
                subscriptions_config_path=cfg.research.subscriptions_config_path,
                proxy_url=cfg.research.proxy_url,
                timeout_ms=int(cfg.research.live_search_timeout_ms),
                cooldown_ms=int(cfg.research.live_search_cooldown_ms),
            )
        if self._signal_dispatcher is not None:
            self._signal_dispatcher.update_settings(self._relay_settings(cfg))
        if self._proactive_board is not None:
            self._proactive_board.update_settings(self._proactive_share_settings(cfg))
        if self._link_guard is not None:
            self._link_guard.update(**self._link_guard_kwargs(cfg))
        if self._client is not None:
            await self._client.close()
        self._client = self._build_client(cfg)
        if self._speech_buffer is not None:
            self._speech_buffer.update_settings(
                branch_id=(cfg.server.branch_id or "maibot").strip().lower(),
                enabled=cfg.speech_buffer.enabled,
                flush_idle_ms=cfg.speech_buffer.flush_idle_ms,
                max_turns=cfg.speech_buffer.max_turns,
                min_chars=cfg.speech_buffer.min_chars,
            )
        if self._backfiller is not None:
            self._backfiller.update_settings(
                client=self._client,
                branch_id=(cfg.server.branch_id or "maibot").strip().lower(),
                platform=cfg.scope.platform,
                group_ids=cfg.scope.group_ids,
                sync_private=cfg.scope.sync_private,
                days=cfg.backfill.days,
                min_chars=cfg.backfill.min_chars,
                batch_size=cfg.backfill.batch_size,
                batch_interval_ms=cfg.backfill.batch_interval_ms,
                db_path=cfg.backfill.db_path,
            )

    def _record_known_links_from_items(self, items: Sequence[Any]) -> None:
        """登记规划请求里真实消息、系统任务与工具结果中出现的链接，麦麦自己的推理与草稿不算出处。"""
        if self._link_guard is None or not self._link_guard.enabled:
            return
        for item in items:
            if not isinstance(item, dict) or item.get("item_type") not in _LINK_SOURCE_ITEM_TYPES:
                continue
            chunks: List[str] = []
            for part in item.get("parts") or ():
                if isinstance(part, dict) and isinstance(part.get("text"), str):
                    chunks.append(part["text"])
            output = item.get("output")
            if isinstance(output, str):
                chunks.append(output)
            if chunks:
                self._link_guard.record_text("\n".join(chunks))

    def _remember_lookup_links(self, stream_id: str, items: Sequence[Any]) -> None:
        """把联网查证拿到的链接记为有出处，并暂存给该会话的回复器直接引用。"""
        pairs: List[tuple[str, str]] = []
        for entry in items:
            if not isinstance(entry, dict):
                continue
            url = str(entry.get("url") or "").strip()
            if url.startswith(("http://", "https://")):
                pairs.append((str(entry.get("title") or "").strip()[:60], url))
        if not pairs:
            return
        if self._link_guard is not None:
            self._link_guard.record_urls(url for _title, url in pairs)
        sid = (stream_id or "").strip()
        if sid:
            self._recent_lookup_links[sid] = (int(self._clock_ms()), pairs[:4])

    def _fresh_lookup_links(self, session_id: str) -> List[tuple[str, str]]:
        """取该会话刚查证到、仍在有效期内的链接，过期则清掉。"""
        entry = self._recent_lookup_links.get(session_id)
        if entry is None:
            return []
        stamped_ms, pairs = entry
        if int(self._clock_ms()) - stamped_ms > _LOOKUP_LINK_TTL_MS:
            self._recent_lookup_links.pop(session_id, None)
            return []
        return list(pairs)

    def _outbound_link_block_reason(self, message: Any) -> str:
        """判断一条待发消息要不要被链接守卫拦下；放行返回空串，拦下返回原因。"""
        if not self.config.plugin.enabled or self._link_guard is None or not isinstance(message, dict):
            return ""
        if bool(message.get("is_notify", False)):
            return ""
        plain = extract_plain_text(message)
        if not plain or "http" not in plain.lower():
            return ""
        session_id = str(message.get("session_id") or "").strip()
        msg_info = message.get("message_info") if isinstance(message.get("message_info"), dict) else {}
        group_info = msg_info.get("group_info") if isinstance(msg_info.get("group_info"), dict) else {}
        gid = str(group_info.get("group_id") or "").strip()
        if not gid and self._tracker is not None and session_id:
            gid = self._tracker.group_id_of(session_id)
        # 对方刚明确索要链接时，同群链接冷却不拦，但没有出处的链接依旧不放行
        asked = bool(
            self._tracker is not None and session_id and asks_for_link(self._tracker.last_inbound_query(session_id))
        )
        return self._link_guard.check_outbound(plain, group_id=gid, asked_for_link=asked) or ""

    async def flush_pending_tasks(self) -> None:
        """立即刷出会话窗口缓冲区并等待在途异步事件上报任务全部结束（卸载与确定性测试使用）。"""
        if self._speech_buffer is not None:
            await self._speech_buffer.flush_all()
        tasks = [t for t in self._pending_tasks if not t.done()]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._pending_tasks.clear()

    def _spawn_background(self, coro: Any, *, name: str) -> None:
        task = asyncio.create_task(coro, name=name)
        self._pending_tasks.add(task)
        task.add_done_callback(self._on_bg_done)

    def _on_bg_done(self, task: asyncio.Task[Any]) -> None:
        self._pending_tasks.discard(task)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            self.ctx.logger.warning(f"MaiGO 插件后台任务 {task.get_name()} 失败: {exc}")

    # ------------------------------------------------------------------
    # 入站追踪与出站窗口归并采集
    # ------------------------------------------------------------------

    @staticmethod
    def _has_trailing_data_tool_output(items: Sequence[Any]) -> bool:
        """判断当前 Planner 上下文末尾历史（忽略尾部注入的用户提示项）是否紧接在数据查询工具结果之后。

        触发条件：区分同一逻辑回合内调完 ``recall_life`` / ``search_bilibili_video`` 后的第 2 轮继续思考，
        与无新消息到来的 ``turn.silence`` / ``wait`` 到期静默自唤醒。
        """
        idx = len(items) - 1
        while idx >= 0:
            item = items[idx]
            if not isinstance(item, dict):
                idx -= 1
                continue
            itype = str(item.get("item_type") or "")
            if itype == "UserMessageItem":
                text_parts = " ".join(
                    str(p.get("text") or "")
                    for p in (item.get("parts") or ())
                    if isinstance(p, dict) and p.get("type") == "text"
                )
                if "[回复后等待结束]" in text_parts or '"has_new_messages": false' in text_parts:
                    return False
                # 忽略系统在列表尾部附加的“当前时间 / maigo / 注意力”提示项，继续向前核对历史尾节点
                idx -= 1
                continue
            if itype == "FunctionCallOutputItem":
                tool_name = str(item.get("tool_name") or "").strip().lower()
                return tool_name not in ("", "wait", "reply")
            return False
        return False

    async def _resolve_bot_nickname(self) -> str:
        """惰性读取一次宿主配置的机器人昵称，用于识别群聊文本里是否直接呼唤麦麦。"""
        if self._bot_nickname or self._nickname_probed:
            return self._bot_nickname
        self._nickname_probed = True
        try:
            res = await self.ctx.config.get("bot.nickname", "")
            if isinstance(res, dict):
                self._bot_nickname = str(res.get("value") or "").strip()
            elif isinstance(res, str):
                self._bot_nickname = res.strip()
        except Exception as exc:
            self.ctx.logger.debug(f"读取宿主 bot.nickname 失败（仅依赖结构化 @ 与回复判定）: {exc}")
        return self._bot_nickname

    @HookHandler(
        "chat.receive.after_process",
        description="轻量追踪互通群/私聊会话类型、近期发言人与当前提问，供预召回、具身节律与群话题上推使用",
    )
    async def track_inbound_message(self, **kwargs: Any) -> Dict[str, Any]:
        message = kwargs.get("message")
        if self._tracker is not None and isinstance(message, dict) and self.config.plugin.enabled:
            session_id = str(message.get("session_id") or "").strip()
            if session_id:
                self._session_silent_wakeup[session_id] = False
                self._pending_tool_continuation[session_id] = False
            prev_raw = self._tracker.last_inbound_query(session_id) if session_id else ""
            self._tracker.record_inbound(message)
            plain_text = extract_plain_text(message)
            # 群友或私聊对象发来的链接都算有出处，之后麦麦转述或回应时可以引用
            if self._link_guard is not None and plain_text:
                self._link_guard.record_text(plain_text)
            msg_info = message.get("message_info")
            group_info = msg_info.get("group_info") if isinstance(msg_info, dict) else None
            user_info = msg_info.get("user_info") if isinstance(msg_info, dict) else None
            gid = str(group_info.get("group_id") or "").strip() if isinstance(group_info, dict) else ""
            uid = str(user_info.get("user_id") or "").strip() if isinstance(user_info, dict) else ""
            platform = str(message.get("platform") or self.config.scope.platform or "").strip()

            cls_res = None
            if self._embodied is not None and self.config.embodied.enabled:
                bot_nick = await self._resolve_bot_nickname()
                cls_res = self._embodied.classify_inbound(
                    message,
                    plain_text=plain_text,
                    bot_nickname=bot_nick,
                    prev_raw_text=prev_raw,
                )

            # 同步给主动搬运守门器：群内有真人开口立即解除无人回应锁并更新实时气氛
            if self._proactive_board is not None and gid:
                self._proactive_board.record_human_activity(
                    group_id=gid,
                    sender_id=uid,
                    text=plain_text,
                )

            # 群友明确喊停或嫌太吵时，立即启动该群 4~6 小时静默冷却，同步给主动分享与规划引导
            if cls_res is not None and cls_res.hush_signal and gid:
                until_ms = 0
                if self._proactive_board is not None:
                    until_ms = self._proactive_board.mute_group(gid, reason="群友嫌吵喊停")
                if until_ms <= 0:
                    until_ms = int(self._clock_ms()) + max(0, int(self.config.proactive_share.hush_cooldown_minutes)) * 60_000
                if self._embodied is not None and until_ms > 0:
                    self._embodied.record_group_hush(gid, until_ms)

            # 在播期间白名单互通群热聊公共话题时，彻底脱敏后直写 MaiGO 供直播端冷场接话
            if (
                self._topic_detector is not None
                and self._client is not None
                and gid
                and self._tracker.allows_group(gid, platform)
            ):
                live_state = (
                    self._embodied.resolve_live_load(self._cache.active_sessions)
                    if (self._embodied is not None and self._cache is not None)
                    else None
                )
                sighting = self._topic_detector.observe_and_extract(
                    group_id=gid,
                    sender_id=uid,
                    plain_text=plain_text,
                    now_ms=int(self._clock_ms()),
                    live_state=live_state,
                    low_effort_noise=cls_res.low_effort_noise if cls_res is not None else False,
                )
                if sighting is not None:
                    self._spawn_background(self._send_sighting_safe(sighting), name="maigo_adapter.group_topic")
        return {"action": "continue"}

    @HookHandler(
        "send_service.before_send",
        description="群聊出站物理净空无端 @ 组件 + 直播期说话-打字单核避让",
    )
    async def guard_before_send(self, **kwargs: Any) -> Dict[str, Any]:
        # 先过链接守卫：链接没有出处、或同群刚发过链接，整条拦下不发
        block_reason = self._outbound_link_block_reason(kwargs.get("message"))
        if block_reason:
            self.ctx.logger.error(f"出站链接守卫拦截消息发送：{block_reason}")
            return {"action": "abort"}
        if not self.config.plugin.enabled or not self.config.embodied.enabled:
            return {"action": "continue"}
        if self._embodied is None or self._cache is None:
            return {"action": "continue"}
        message = kwargs.get("message")
        is_notify = bool(message.get("is_notify", False)) if isinstance(message, dict) else False
        updates: Dict[str, Any] = {}
        if isinstance(message, dict):
            session_id = str(message.get("session_id") or "").strip()
            msg_info = message.get("message_info") if isinstance(message.get("message_info"), dict) else {}
            group_info = msg_info.get("group_info") if isinstance(msg_info.get("group_info"), dict) else {}
            gid = str(group_info.get("group_id") or "").strip() or (
                self._tracker.group_id_of(session_id) if self._tracker is not None and session_id else ""
            )
            if gid and not is_notify:
                safe_ok, safe_reason = check_qq_outbound_compliance(extract_plain_text(message))
                if not safe_ok:
                    self.ctx.logger.error(
                        f"QQ 群出站合规防线拦截消息发送（{safe_reason}，session={session_id}）"
                    )
                    return {"action": "abort"}
            cls = None if self._session_silent_wakeup.get(session_id, False) else self._embodied.classification_of(session_id)
            stripped_msg = strip_unsolicited_group_ats(message, cls=cls)
            if stripped_msg is not None:
                updates["message"] = stripped_msg
        live_load = self._embodied.resolve_live_load(self._cache.active_sessions)
        mod = await self._embodied.apply_before_send_coupling(live_load, is_notify=is_notify)
        if mod:
            updates.update(mod)
        if updates:
            return {"action": "continue", "modified_kwargs": {**kwargs, **updates}}
        return {"action": "continue"}

    @HookHandler(
        "send_service.after_send",
        description="麦麦在白名单互通群或私聊成功回复后，经噪声过滤与会话窗口归并异步上报至 MaiGO",
    )
    async def report_outbound_speech(self, **kwargs: Any) -> Dict[str, Any]:
        if not self.config.plugin.enabled or not kwargs.get("sent"):
            return {"action": "continue"}
        message = kwargs.get("message")
        if not isinstance(message, dict) or bool(message.get("is_notify", False)):
            return {"action": "continue"}
        if self._tracker is None or self._client is None or self._speech_buffer is None:
            return {"action": "continue"}

        session_id = str(message.get("session_id") or "").strip()
        msg_info = message.get("message_info")
        group_info = msg_info.get("group_info") if isinstance(msg_info, dict) else None
        gid = (
            str(group_info.get("group_id") or "").strip()
            if isinstance(group_info, dict) and group_info.get("group_id")
            else self._tracker.group_id_of(session_id)
        )
        verbatim = extract_plain_text(message)
        if verbatim and self._link_guard is not None:
            self._link_guard.note_outbound_sent(verbatim, group_id=gid)

        # 不管是否在冷启动或非白名单群，成功发出真实聊天后即更新单核忙碌节律、核销待确认分享、登记防复读并记录在播交代账本
        if verbatim:
            if self._proactive_board is not None:
                self._proactive_board.record_self_reply(group_id=gid, text=verbatim)
            if gid and has_self_hush_promise(verbatim):
                until_ms = 0
                if self._proactive_board is not None:
                    until_ms = self._proactive_board.mute_group(gid, reason="本人表态收声静默")
                if until_ms <= 0:
                    until_ms = int(self._clock_ms()) + max(0, int(self.config.proactive_share.hush_cooldown_minutes)) * 60_000
                if self._embodied is not None and until_ms > 0:
                    self._embodied.record_group_hush(gid, until_ms)
            if self._embodied is not None and self._cache is not None and gid:
                self._embodied.maybe_record_outbound_live_mention(
                    active_sessions=self._cache.active_sessions,
                    group_id=gid,
                    text=verbatim,
                )

        vis = await self._tracker.resolve_visibility(session_id)
        if vis is None or not verbatim:
            return {"action": "continue"}

        msg_id = str(message.get("message_id") or "").strip() or uuid.uuid4().hex[:12]
        actors = self._tracker.recent_outbound_actors(session_id)
        inbound_hint = self._tracker.last_inbound_hint(session_id)
        scope_label = "私聊" if vis == "private" else f"群「{self._tracker.group_label(session_id)}」"
        # 入队窗口缓冲器：过滤命令回执/水词，达到轮次上限立即弹出，否则按空闲窗口合并后自动刷出
        ready_events = self._speech_buffer.enqueue(
            session_id=session_id,
            visibility=vis,
            scope_label=scope_label,
            msg_id=msg_id,
            verbatim=verbatim,
            inbound_hint=inbound_hint,
            actors=actors,
            is_command=bool(message.get("is_command", False)),
            is_notify=bool(message.get("is_notify", False)),
        )
        if ready_events:
            self._spawn_background(self._send_events_safe(ready_events), name="maigo_adapter.report_send")
        return {"action": "continue"}

    @staticmethod
    def _extract_jargon_reference_snippet(recalled_text: str, *, term: str) -> str:
        """从 MaiGO 召回文本中提取严格字面命中词条的首条外界背景精简片段。"""
        clean_term = term.strip().lower()
        if not recalled_text or not clean_term:
            return ""
        head = recalled_text.strip()[:40]
        if any(marker in head for marker in _RECALL_MISS_MARKERS):
            return ""
        if clean_term not in recalled_text.lower():
            return ""
        lines = [ln.strip() for ln in recalled_text.splitlines() if ln.strip()]
        picked = ""
        for ln in lines:
            if clean_term in ln.lower():
                picked = ln
                break
        if not picked:
            for ln in lines:
                if ln.startswith("- "):
                    picked = ln
                    break
        if not picked:
            return ""
        if picked.startswith("- "):
            picked = picked[2:].strip()
        picked = _RECALL_META_PREFIX_RE.sub("", picked).strip()
        picked = sanitize_public_text(picked)
        if len(picked) > 140:
            picked = picked[:139].rstrip() + "…"
        return picked

    async def _dispatch_jargon_research_safe(self, payload: Dict[str, Any], *, term: str) -> None:
        if self._client is None:
            return
        try:
            res = await self._client.post_board(payload)
            msg_obj = res.get("message") if isinstance(res.get("message"), dict) else {}
            msg_id = msg_obj.get("id") or res.get("message_id")
            self.ctx.logger.info(
                f"黑话高频词 {term!r} 在 MaiGO 尚无公开收录，已后台派查 hermes_research（board_msg=#{msg_id}）"
            )
        except MaiGOClientError as exc:
            self.ctx.logger.warning(f"黑话高频词后台派查投递 MaiGO 失败（term={term!r}）: {exc}")

    @HookHandler(
        "jargon.inference.before_finalize",
        description="宿主黑话推断落库前联动 MaiGO 公开见闻校准释义，并将未收录高频词后台静默派给 Hermes 核查",
    )
    async def bridge_jargon_inference(self, **kwargs: Any) -> Dict[str, Any]:
        if (
            not self.config.plugin.enabled
            or not self.config.research.enabled
            or not self.config.research.jargon_bridge_enabled
            or self._tracker is None
            or self._client is None
        ):
            return {"action": "continue"}
        if kwargs.get("is_jargon") is not True:
            return {"action": "continue"}

        session_id = str(kwargs.get("session_id") or "").strip()
        if not session_id:
            return {"action": "continue"}
        # 严格只对白名单互通群生效，私聊与非白名单群严禁触发跨端检索或外发查证
        vis = await self._tracker.resolve_visibility(session_id)
        if vis != "group":
            return {"action": "continue"}

        raw_term = " ".join(str(kwargs.get("content") or "").split()).strip()
        if len(raw_term) < 2 or len(raw_term) > 24:
            return {"action": "continue"}
        if sanitize_public_text(raw_term) != raw_term:
            return {"action": "continue"}
        bot_nick = (await self._resolve_bot_nickname()).strip().lower()
        if bot_nick and raw_term.lower() == bot_nick:
            return {"action": "continue"}
        if self._tracker.is_known_actor_name(session_id, raw_term):
            return {"action": "continue"}

        branch_id = (self.config.server.branch_id or "maibot").strip().lower()
        recalled = ""
        try:
            recalled = (
                await self._client.recall_life(
                    query=raw_term,
                    days=60,
                    limit=2,
                    target_visibility="public",
                    branch_id=branch_id,
                    source="world",
                    high_confidence_only=True,
                    timeout_ms=int(self.config.research.jargon_recall_timeout_ms),
                )
            ).strip()
        except MaiGOClientError as exc:
            self.ctx.logger.debug(f"黑话前置查询 MaiGO 公开见闻失败（静默放行，term={raw_term!r}）: {exc}")

        snippet = self._extract_jargon_reference_snippet(recalled, term=raw_term)
        if snippet:
            base_meaning = " ".join(str(kwargs.get("meaning") or "").split()).strip()
            if "外界出处参考：" not in base_meaning:
                enriched = f"{base_meaning}（外界出处参考：{snippet}）" if base_meaning else f"外界出处参考：{snippet}"
                self.ctx.logger.info(f"黑话 {raw_term!r} 已命中 MaiGO 公开见闻，校准补充外界出处")
                return {"action": "continue", "modified_kwargs": {**kwargs, "meaning": enriched}}
            return {"action": "continue"}

        # 未命中 MaiGO 时若累计次数已跨过推断门槛（>=4），异步无阻塞派单给 Hermes 甄别是否属公开热梗/技术词
        raw_count = kwargs.get("count")
        count = int(raw_count) if isinstance(raw_count, (int, float)) else 0
        if count >= 4:
            now_ms = int(self._clock_ms())
            dedup_key = raw_term.lower()
            dedup_win = max(0, int(self.config.research.dedup_window_ms))
            last_same = self._recent_research_queries.get(dedup_key)
            is_dedup = bool(last_same is not None and dedup_win > 0 and now_ms - last_same < dedup_win)
            cd_ms = max(0, int(self.config.research.cooldown_ms))
            is_throttled = bool(not is_dedup and cd_ms > 0 and now_ms - self._last_research_ms < cd_ms)
            if not is_dedup and not is_throttled:
                self._last_research_ms = now_ms
                self._recent_research_queries[dedup_key] = now_ms
                if dedup_win > 0 and len(self._recent_research_queries) > 64:
                    self._recent_research_queries = {
                        k: ts for k, ts in self._recent_research_queries.items() if now_ms - ts < dedup_win
                    }
                target_branch = (self.config.research.target_branch or "hermes_research").strip().lower()
                digest = hashlib.sha1(dedup_key.encode("utf-8")).hexdigest()[:10]
                bucket = now_ms // max(dedup_win, 60_000)
                payload = {
                    "idempotency_key": f"research:jargon:{digest}:{bucket}",
                    "branch_id": branch_id,
                    "occurred_at_ms": now_ms,
                    "actor_role": "system",
                    "to": [target_branch],
                    "kind": "browsed",
                    "visibility": "group",
                    "summary": f"后台查证：{raw_term}",
                    "reaction": (
                        f"群聊高频黑话候选（累计 {count} 次）；请查全网与B站核实是否为公开网络热梗或技术名词，"
                        "若是全网无公开出处的纯群内自造私梗则直接跳过不写入 MaiGO。"
                    ),
                }
                self._spawn_background(
                    self._dispatch_jargon_research_safe(payload, term=raw_term),
                    name="maigo_adapter.jargon_research",
                )
        return {"action": "continue"}

    async def _send_events_safe(self, events: List[Dict[str, Any]]) -> None:
        if self._client is None:
            return
        try:
            await self._client.post_events(events)
        except MaiGOClientError as exc:
            self.ctx.logger.warning(f"出站发言上报 MaiGO 失败（本地不受影响）: {exc}")

    async def _send_sighting_safe(self, payload: Dict[str, Any]) -> None:
        if self._client is None:
            return
        try:
            await self._client.post_sighting(payload)
            self.ctx.logger.info(f"播中群聊公共热议话题已同步给直播端: title={payload.get('title')!r}")
        except MaiGOClientError as exc:
            self.ctx.logger.warning(f"播中群聊公共话题同步 MaiGO 失败（本地不受影响）: {exc}")

    # ------------------------------------------------------------------
    # 规划与回复双钩子注入
    # ------------------------------------------------------------------

    @HookHandler(
        "maisaka.planner.before_request",
        description="规划前置：注入稳定位慢层简报（含工具分工提示）与末尾快层动态、熟人名片及高置信度自动预召回",
    )
    async def inject_into_planner(self, **kwargs: Any) -> Dict[str, Any]:
        # 本轮规划能看到的群聊消息、主动任务与工具结果里的链接都有出处；先登记，再决定是否注入
        planner_items = kwargs.get("items")
        if self.config.plugin.enabled and isinstance(planner_items, list):
            self._record_known_links_from_items(planner_items)
        if not self.config.plugin.enabled or not self.config.injection.inject_planner:
            return {"action": "continue"}
        if self._tracker is None or self._cache is None:
            return {"action": "continue"}

        session_id = str(kwargs.get("session_id") or "").strip()
        vis = await self._tracker.resolve_injection_visibility(session_id)
        if vis is None:
            return {"action": "continue"}

        items = kwargs.get("items")
        if not isinstance(items, list):
            return {"action": "continue"}
        if kwargs.get("item_schema_version") != _CONTEXT_ITEM_SCHEMA_VERSION:
            if not self._schema_mismatch_logged:
                self._schema_mismatch_logged = True
                self.ctx.logger.warning(
                    f"MaiBot 上下文协议版本为 {kwargs.get('item_schema_version')!r}，本插件预期 {_CONTEXT_ITEM_SCHEMA_VERSION}，已跳过注入"
                )
            return {"action": "continue"}

        branch_id = (self.config.server.branch_id or "maibot").strip().lower()
        cached = self._cache.view_of(vis)
        cur_all_seq = self._tracker.all_inbound_seq(session_id)
        prev_all_seq = self._last_planner_all_seq.get(session_id)
        has_active_share = bool(
            self._proactive_board is not None and self._proactive_board.active_dispatched_share(session_id) is not None
        )
        is_tool_cont = self._pending_tool_continuation.pop(session_id, False) or self._has_trailing_data_tool_output(items)
        if prev_all_seq is not None and cur_all_seq == prev_all_seq and is_tool_cont:
            is_silent_wakeup = bool(self._session_silent_wakeup.get(session_id, False))
        else:
            is_silent_wakeup = bool(vis in ("group", "public") and prev_all_seq is not None and cur_all_seq == prev_all_seq)
        self._last_planner_all_seq[session_id] = cur_all_seq
        self._session_silent_wakeup[session_id] = is_silent_wakeup

        # 非白名单群走 public 只读兜底时不查询跨端熟人名片，严守群间隐私边界
        active_actors = (
            self._tracker.recent_actors_param(session_id)
            if self.config.injection.include_actor_cards and vis != "public"
            else ""
        )
        actor_cards: List[Dict[str, Any]] = []
        pre_recalled = ""
        if self._client is not None and self.config.server.url.strip():
            try:
                raw = await self._client.get_context(
                    branch_id=branch_id,
                    target_visibility=vis,
                    if_brief_etag=cached.brief_etag,
                    active_actors=active_actors,
                    include_topics=self.config.injection.include_topics,
                )
                cached = self._cache.apply_context_response(vis, raw)
                actor_cards = [dict(card) for card in (raw.get("actor_cards") or ()) if isinstance(card, dict)]
            except MaiGOClientError as exc:
                self.ctx.logger.warning(f"拉取 MaiGO 实时上下文失败，改用本地持久化缓存: {exc}")

            # 双保险自动预召回：仅对有新文本入站触发查强命中跨端细节；静默自唤醒或无新消息空转时跳过，防把旧梗塞回无辜表情包
            query_text = self._tracker.last_inbound_query(session_id)
            query_seq = self._tracker.last_inbound_seq(session_id)
            primary_scope = self._tracker.primary_context_scope(session_id, vis)
            if self.config.injection.pre_recall_enabled and not is_silent_wakeup and is_pre_recall_candidate_query(query_text):
                cached_pr = self._pre_recall_dedup.get(session_id)
                if cached_pr is not None and cached_pr[0] == vis and cached_pr[1] == query_seq and cached_pr[2] == query_text:
                    pre_recalled = cached_pr[3]
                else:
                    t0 = time.perf_counter()
                    try:
                        pre_recalled = (
                            await self._client.recall_life(
                                query=query_text[:120],
                                days=0,
                                limit=4,
                                target_visibility=vis,
                                branch_id=branch_id,
                                high_confidence_only=True,
                                context_scope=primary_scope,
                                timeout_ms=self.config.injection.pre_recall_timeout_ms,
                            )
                        ).strip()
                        self._pre_recall_dedup[session_id] = (vis, query_seq, query_text, pre_recalled)
                        elapsed_ms = int((time.perf_counter() - t0) * 1000)
                        if pre_recalled:
                            self.ctx.logger.info(
                                f"规划前置自动预召回命中（{elapsed_ms}ms，{len(pre_recalled)} 字）: query={query_text[:30]!r}"
                            )
                    except MaiGOClientError as exc:
                        elapsed_ms = int((time.perf_counter() - t0) * 1000)
                        self.ctx.logger.warning(
                            f"规划前置自动预召回跳过（{elapsed_ms}ms / 上限 {self.config.injection.pre_recall_timeout_ms}ms）: {exc}"
                        )

        if pre_recalled:
            self._last_pre_recall[session_id] = (self._clock_ms(), pre_recalled)
        else:
            self._last_pre_recall.pop(session_id, None)

        new_items = list(items)
        if cached.stable_brief.strip():
            new_items = insert_stable_brief_item(
                new_items,
                cached.stable_brief,
                item_id=f"maigo-stable-brief-{vis}",
            )
        scope_candidates = self._tracker.context_scope_candidates(session_id, vis)
        live_load = (
            self._embodied.resolve_live_load(self._cache.active_sessions)
            if self._embodied is not None
            else None
        )
        now_ms = int(self._clock_ms())
        is_quiet = is_in_quiet_hours(
            now_ms,
            start_hour=int(self.config.proactive_share.quiet_start_hour),
            start_minute=int(self.config.proactive_share.quiet_start_minute),
            end_hour=int(self.config.proactive_share.quiet_end_hour),
            end_minute=int(self.config.proactive_share.quiet_end_minute),
            tz_offset_hours=int(self.config.proactive_share.timezone_offset_hours),
        )
        in_minecraft_game = bool(self._cache.active_game_sessions) or ("Minecraft 服务器里游玩" in cached.live_context)
        dynamic_text = format_dynamic_block(
            live_context=cached.live_context,
            actor_cards=actor_cards if self.config.injection.include_actor_cards else (),
            fresh_topics=cached.fresh_topics if self.config.injection.include_topics else (),
            open_promises=cached.open_promises,
            pre_recalled=pre_recalled,
            current_context_scopes=scope_candidates,
            target_visibility=vis,
            is_quiet_hours=is_quiet and vis in ("group", "public"),
            is_offline_idle=(live_load is None and vis in ("group", "public")),
            is_in_game_session=in_minecraft_game,
            suspend_offline_promises=(live_load is None and vis in ("group", "public")),
        )
        if self._embodied is not None and self.config.embodied.enabled:
            if live_load is not None:
                embodied_hint = self._embodied.build_planner_embodied_hint(live_load, session_id=session_id)
            elif vis in ("group", "public"):
                embodied_hint = self._embodied.build_daily_social_hint(
                    session_id=session_id,
                    group_id=self._tracker.group_id_of(session_id),
                    is_silent_wakeup=is_silent_wakeup,
                    has_active_share=has_active_share,
                )
            else:
                embodied_hint = ""
            if embodied_hint:
                dynamic_text = f"{dynamic_text}\n\n{embodied_hint}" if dynamic_text else embodied_hint
        if dynamic_text:
            new_items = insert_dynamic_context_item(
                new_items,
                dynamic_text,
                item_id=f"maigo-dynamic-context-{vis}",
            )
        return {"action": "continue", "modified_kwargs": {**kwargs, "items": new_items}}

    @HookHandler(
        "maisaka.planner.after_response",
        description="群聊防骚扰物理护栏：剥离非点名回复的乱 @ 参数并拦截静默空转自轮询闹钟",
    )
    async def guard_after_planner_response(self, **kwargs: Any) -> Dict[str, Any]:
        if not self.config.plugin.enabled or not self.config.embodied.enabled:
            return {"action": "continue"}
        if self._tracker is None or self._embodied is None:
            return {"action": "continue"}
        if kwargs.get("item_schema_version") != _CONTEXT_ITEM_SCHEMA_VERSION:
            return {"action": "continue"}
        output_items = kwargs.get("output_items")
        if not isinstance(output_items, list) or not output_items:
            return {"action": "continue"}

        session_id = str(kwargs.get("session_id") or "").strip()
        if not session_id:
            return {"action": "continue"}
        gid = self._tracker.group_id_of(session_id)
        if not gid:
            vis = await self._tracker.resolve_injection_visibility(session_id)
            if vis not in ("group", "public"):
                return {"action": "continue"}

        # 若本轮只调用了查证/检索类工具而未结束思考（非 wait 且非 wait 模式 reply），记下续接标志以免下一轮被误判静默唤醒
        has_non_pause_step = False
        for it in output_items:
            if not isinstance(it, dict) or it.get("item_type") != "FunctionCallItem":
                continue
            tc = it.get("tool_call")
            if not isinstance(tc, dict):
                continue
            fn = str(tc.get("func_name") or "").strip()
            targs = tc.get("args") if isinstance(tc.get("args"), dict) else {}
            if fn and fn != "wait" and (fn != "reply" or targs.get("after_reply") == "continue"):
                has_non_pause_step = True
        self._pending_tool_continuation[session_id] = has_non_pause_step

        is_silent_raw = bool(self._session_silent_wakeup.get(session_id, False))
        cls = self._embodied.classification_of(session_id)
        # 仅群友显式 @ 麦麦时才放行回 @（单纯句中提到名字如“麦麦”可自然搭话但不带出站蓝字艾特）
        allow_sender_at = bool(cls is not None and cls.explicit_at and not is_silent_raw)
        has_active_share = bool(
            self._proactive_board is not None and self._proactive_board.active_dispatched_share(session_id) is not None
        )
        is_silent_idle = is_silent_raw and not has_active_share
        has_reply_emoji = any(
            isinstance(it, dict)
            and it.get("item_type") == "FunctionCallItem"
            and isinstance(it.get("tool_call"), dict)
            and str(it["tool_call"].get("func_name") or "").strip() == "reply"
            and isinstance(it["tool_call"].get("args"), dict)
            and it["tool_call"]["args"].get("attach_emoji") is not None
            for it in output_items
        )
        strip_emoji = False
        if has_reply_emoji:
            hush_now = bool(cls is not None and cls.hush_signal)
            group_hushed = bool(gid and self._embodied.is_group_hushed(gid))
            if hush_now or has_active_share or group_hushed or not self._embodied.allow_group_emoji(gid, explicit_at=allow_sender_at):
                strip_emoji = True
            elif gid:
                self._embodied.record_group_emoji(gid)
        cleaned_items, changed = sanitize_group_planner_output_items(
            output_items,
            allow_sender_at=allow_sender_at,
            is_silent_idle_wakeup=is_silent_idle,
            is_proactive_share=has_active_share,
            strip_emoji=strip_emoji,
        )
        if not changed:
            return {"action": "continue"}
        self.ctx.logger.info(
            f"群聊防骚扰护栏已清理 Planner 工具参数（session={session_id}, allow_at={allow_sender_at}, silent_idle={is_silent_idle}）"
        )
        return {"action": "continue", "modified_kwargs": {**kwargs, "output_items": cleaned_items}}

    @HookHandler(
        "maisaka.replyer.before_request",
        description="回复前置：精简注入动态近况、待兑现约定与本轮预召回细节，不重复堆砌长篇慢层",
    )
    async def inject_into_replyer(self, **kwargs: Any) -> Dict[str, Any]:
        if not self.config.plugin.enabled or not self.config.injection.inject_replyer:
            return {"action": "continue"}
        if self._tracker is None or self._cache is None:
            return {"action": "continue"}

        session_id = str(kwargs.get("session_id") or "").strip()
        vis = await self._tracker.resolve_injection_visibility(session_id)
        if vis is None:
            return {"action": "continue"}

        view = self._cache.view_of(vis)
        live_load = (
            self._embodied.resolve_live_load(self._cache.active_sessions)
            if self._embodied is not None
            else None
        )
        max_live = max(100, int(self.config.injection.replyer_max_chars))
        snippets: List[str] = []
        if view.live_context.strip():
            live_short = view.live_context.strip()
            if len(live_short) > max_live:
                live_short = live_short[: max_live - 1].rstrip() + "…"
            snippets.append(f"跨端动态：{live_short}")
        # 未开播期间在普通群聊挂起待办约定，不再向回复器反复灌输催办导致冷场汇报个人任务
        if view.open_promises and not (vis in ("group", "public") and live_load is None):
            promise_titles = "；".join(
                str(p.get("content") or "").strip() for p in view.open_promises[:3] if p.get("content")
            )
            if promise_titles:
                snippets.append(f"待兑现约定：{promise_titles}")
        schedule_snippet = format_schedule_reply_snippet(
            view.upcoming_schedule,
            window_start=view.schedule_window_start,
            window_end=view.schedule_window_end,
        )
        if schedule_snippet:
            snippets.append(schedule_snippet)

        # 若本轮规划前置命中了高置信度跨端细节（60 秒有效期内），同步透传给回复器避免细节丢漏
        cached_recall = self._last_pre_recall.get(session_id)
        if cached_recall is not None:
            ts_ms, recalled_text = cached_recall
            if self._clock_ms() - ts_ms <= _PRE_RECALL_CACHE_TTL_MS and recalled_text:
                snippets.append(f"相关跨端回忆：\n{recalled_text}")

        gid = self._tracker.group_id_of(session_id)
        if self._embodied is not None and self.config.embodied.enabled:
            embodied_reply_hint = self._embodied.build_replyer_embodied_hint(
                live_load,
                session_id=session_id,
                group_id=gid,
            )
            if embodied_reply_hint:
                snippets.append(embodied_reply_hint)

        active_share = (
            self._proactive_board.active_dispatched_share(session_id)
            if self._proactive_board is not None
            else None
        )
        topics_source = view.fresh_topics if self.config.injection.include_topics else ()
        lookup_links = self._fresh_lookup_links(session_id)
        if topics_source or active_share is not None or lookup_links:
            topics_snippet = format_replyer_topics_snippet(
                topics_source,
                current_context_scopes=self._tracker.context_scope_candidates(session_id, vis),
                target_visibility=vis,
                active_share=active_share,
                lookup_links=lookup_links,
            )
            if topics_snippet:
                snippets.append(topics_snippet)

        in_minecraft_game = bool(self._cache.active_game_sessions) or ("Minecraft 服务器里游玩" in view.live_context)
        if (
            vis in ("group", "public")
            and live_load is None
            and "开直播" not in view.live_context
            and (snippets or self.config.embodied.enabled)
        ):
            if in_minecraft_game:
                snippets.append(
                    "当前实机状态：未开播，但此刻正在 Minecraft 服务器里游玩（别说成没开游戏，也别误说成在开直播）。"
                )
            else:
                snippets.append(
                    "当前实机状态：未开播、未运行 Minecraft 客户端（勿说“现在还在玩”或许诺“等下截图”）。"
                )

        if not snippets:
            return {"action": "continue"}

        added = "<maigo-reply-context>\n" + "\n".join(snippets) + "\n</maigo-reply-context>"
        existing = str(kwargs.get("extra_prompt") or "").strip()
        combined = f"{existing}\n\n{added}" if existing else added
        return {"action": "continue", "modified_kwargs": {**kwargs, "extra_prompt": combined}}

    # ------------------------------------------------------------------
    # 工具与后台轮询
    # ------------------------------------------------------------------

    @Tool(
        "recall_life",
        description=(
            "双通路深度翻查你的跨端生活记录、日程时间表与外界见闻（历次直播精确起止时刻、MC 存档进展、同伴与建房记录、B 站/X/RSS 见闻、QQ 群、熟人与远期日程规划）："
            "1) 按日期/时间表翻看：问「昨晚几点播到几点」「昨天干嘛了」「前天」「明天/下周/某天有什么安排或外界活动」「最近一场直播」时，"
            "直接给 time_range 传相对时间或绝对日期（如「昨晚」「昨天」「明天」「下周」「最近一场直播」「2026-12-06」），query 可留空，由 MaiGO 换算成绝对时间表返回（自动分栏区分你的排期与刷到的外界节点）；"
            "2) 按主题搜：查具体人/物/事件/见闻时给 query 传简洁实体关键词（如「女仆」「演唱会」「水晶装配器」），可叠加 source 按来源筛选（live/qq/minecraft/bilibili/x/rss/world/schedule）或 time_range/days 限定时间，查全部历史传 days=0。"
        ),
        parameters=[
            ToolParameterInfo(
                name="query",
                param_type=ToolParamType.STRING,
                description="简洁的核心实体关键词或主题（例如「女仆」「房子」「水晶装配器」）；若已填 time_range 按时间表翻看可留空",
                required=False,
            ),
            ToolParameterInfo(
                name="time_range",
                param_type=ToolParamType.STRING,
                description="可选：相对时间或绝对日期（如「昨晚」「昨天」「昨天下午」「前天」「今天」「明天」「下周」「上周」「最近一场直播」「2026-12-06」「2026-12-01..2026-12-06」），由 MaiGO 统一换算为绝对时间窗处理",
                required=False,
            ),
            ToolParameterInfo(
                name="source",
                param_type=ToolParamType.STRING,
                description="可选：按来源平台筛选，如 live（直播间）、qq（QQ群）、minecraft（MC游戏）、bilibili（B站）、x（X）、rss（订阅源）、world（外界见闻）、schedule（日程规划）",
                required=False,
            ),
            ToolParameterInfo(
                name="days",
                param_type=ToolParamType.INTEGER,
                description="未填 time_range 时往前检索几天，默认 0 表示翻查全部历史；查近况可传 7 或 30",
                required=False,
            ),
            ToolParameterInfo(
                name="limit",
                param_type=ToolParamType.INTEGER,
                description="最多返回几条结果，默认 6",
                required=False,
            ),
        ],
        # 显式声明顶层可见，与 query_memory 并列直接暴露给 Planner，避免走 deferred/tool_search 导致模型无法直接调用
        visibility="visible",
    )
    async def handle_recall_life(
        self,
        query: Any = "",
        time_range: Any = "",
        source: Any = "",
        days: Any = 0,
        limit: Any = 6,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """按当前对话会话可见性调用 MaiGO 双通路检索（按主题混合检索 / 按日期时间表翻看）。"""
        if not self.config.plugin.enabled or self._client is None:
            return {"success": False, "error": "MaiGO 跨端同步未启用"}
        cleaned_query = str(query or "").strip()
        cleaned_time_range = str(time_range or "").strip()
        cleaned_source = str(source or "").strip()
        if not cleaned_query and not cleaned_time_range:
            return {"success": False, "error": "请至少提供想要检索的关键词（query）或时间范围（time_range）"}
        try:
            raw_days = 0 if days is None else int(days)
            days_int = max(0, min(365, raw_days))
            limit_int = max(1, min(20, int(limit or 6)))
        except (TypeError, ValueError):
            return {"success": False, "error": "days 与 limit 必须是整数"}

        group_id = str(kwargs.get("group_id") or "").strip()
        platform = str(kwargs.get("platform") or "").strip()
        stream_id = str(kwargs.get("stream_id") or kwargs.get("session_id") or "").strip()

        # 单轮 recall_life 调用次数封顶：防止 Planner 连续检索 75 秒空转错过群友真实 @ 提问
        if stream_id and self._tracker is not None and self.config.embodied.enabled:
            cur_seq = self._tracker.all_inbound_seq(stream_id)
            prev_seq, prev_cnt = self._recall_turn_counts.get(stream_id, (-1, 0))
            cur_cnt = (prev_cnt + 1) if prev_seq == cur_seq else 1
            self._recall_turn_counts[stream_id] = (cur_seq, cur_cnt)
            max_calls = max(1, int(self.config.embodied.max_recall_per_turn))
            if cur_cnt > max_calls:
                self.ctx.logger.info(
                    f"recall_life 当轮已达到次数上限（{cur_cnt}/{max_calls}，stream={stream_id}），已短路防止空转丢提问"
                )
                return {
                    "success": True,
                    "throttled": True,
                    "content": "本轮已经连续翻查过多次跨端记录了，记住多少算多少，想不起来的直接如实说记不全，优先短句接上刚才那个人吧。",
                }

        target_vis = "public"
        context_scope = ""
        if self._tracker is not None:
            if group_id:
                target_vis = "group" if self._tracker.allows_group(group_id, platform) else "public"
                context_scope = f"{platform or self.config.scope.platform or 'qq'}:group:{group_id}"
            elif kwargs.get("is_private") is True and self.config.scope.sync_private:
                target_vis = "private"
                context_scope = f"private:{stream_id}" if stream_id else ""
            elif stream_id:
                resolved = await self._tracker.resolve_visibility(stream_id)
                if resolved in ("group", "private"):
                    target_vis = resolved
                context_scope = self._tracker.primary_context_scope(stream_id, target_vis)

        branch_id = (self.config.server.branch_id or "maibot").strip().lower()
        t0 = time.perf_counter()
        try:
            text = await self._client.recall_life(
                query=cleaned_query,
                days=days_int,
                limit=limit_int,
                target_visibility=target_vis,
                branch_id=branch_id,
                time_range=cleaned_time_range,
                source=cleaned_source,
                context_scope=context_scope,
            )
            elapsed_ms = int((time.perf_counter() - t0) * 1000)
            self.ctx.logger.info(
                f"recall_life 工具查询完成（{elapsed_ms}ms，vis={target_vis}，返回 {len(text)} 字）: "
                f"query={cleaned_query[:40]!r}, time_range={cleaned_time_range[:24]!r}, source={cleaned_source[:20]!r}"
            )
            return {"success": True, "content": text}
        except MaiGOClientError as exc:
            self.ctx.logger.warning(f"recall_life 工具查询 MaiGO 失败: {exc}")
            return {"success": False, "error": f"暂时连不上 MaiGO：{exc}"}

    @Tool(
        "relay_to_live",
        description=(
            "将你在当前群聊/私聊中答应要在正在进行的直播/MC 游戏里办的事项（kind='action'），"
            "或者你在群里看到觉得有意思、想顺手递给直播参考的轻量想法（kind='idea'），实时同步到直播/游戏侧。"
            "kind='action' 会在播中安排执行并办完自动回传结果，未开播则自动记成下场待兑现约定；"
            "kind='idea' 仅作轻量灵感参考（权重低于直播间 SC，不强制执行、不转约定，请自己筛选后再递，勿刷屏）。"
        ),
        parameters=[
            ToolParameterInfo(
                name="content",
                param_type=ToolParamType.STRING,
                description="简明具体的内容（action 写清楚要办的事；idea 用你自己的话提炼成一句轻量点子，勿照搬整段群聊）",
                required=True,
            ),
            ToolParameterInfo(
                name="kind",
                param_type=ToolParamType.STRING,
                description="类型：action（亲口答应要动手办的托付，默认）、idea（群友启发你的轻量点子/灵感，权重低于 SC）或 note（顺口提醒）",
                required=False,
            ),
            ToolParameterInfo(
                name="requester",
                param_type=ToolParamType.STRING,
                description="提出这件事的人的可读称呼（不要填数字账号；留空自动取当前对话者）",
                required=False,
            ),
            ToolParameterInfo(
                name="reply_back",
                param_type=ToolParamType.BOOLEAN,
                description="仅对 action 生效：办完或暂时办不了时是否自动回到本会话告知结果，默认 true（idea 不触发强制回执）",
                required=False,
            ),
        ],
        visibility="visible",
    )
    async def handle_relay_to_live(
        self,
        content: Any = "",
        kind: Any = "action",
        requester: Any = "",
        reply_back: Any = True,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """将麦麦确认答应的实时事项或主动筛选的轻量群友点子秒级写入 MaiGO 场次信令。"""
        if not self.config.plugin.enabled or not self.config.relay.enabled or self._client is None:
            return {"success": False, "error": "播中实时同步未启用"}
        clean_content = " ".join(str(content or "").split()).strip()
        if not clean_content:
            return {"success": False, "error": "请写明要递到直播/游戏侧的具体事项或想法"}

        clean_kind = str(kind or "action").strip().lower()
        if clean_kind not in ("action", "idea", "note"):
            clean_kind = "action"

        group_id = str(kwargs.get("group_id") or "").strip()
        stream_id = str(kwargs.get("stream_id") or kwargs.get("session_id") or "").strip()
        is_private = kwargs.get("is_private") is True
        if not group_id and stream_id and self._tracker is not None:
            group_id = self._tracker.group_id_of(stream_id)
            if not group_id:
                resolved = await self._tracker.resolve_visibility(stream_id)
                if resolved == "private":
                    is_private = True

        settings = self._relay_settings(self.config)
        if group_id:
            if settings.allowed_group_ids and group_id not in settings.allowed_group_ids:
                return {
                    "success": False,
                    "error": "当前群未开启实时转达给直播，请直接告诉对方去直播间弹幕或游戏内说。",
                }
            vis = "group"
            source_scope = f"group:{group_id}"
        elif is_private:
            if not settings.allow_private:
                return {"success": False, "error": "当前私聊未开启实时转达给直播。"}
            vis = "private"
            source_scope = f"private:{stream_id}" if stream_id else ""
        else:
            vis = "group"
            source_scope = f"stream:{stream_id}" if stream_id else ""

        # 对群友轻量想法（idea）做温和冷却，防止群里起哄高频干扰正在推进的直播主线
        now_ms = int(self._clock_ms())
        if clean_kind == "idea":
            idea_cd = max(0, int(self.config.relay.idea_cooldown_ms))
            last_idea = getattr(self, "_last_idea_relay_ms", -idea_cd - 1)
            if idea_cd > 0 and now_ms - last_idea < idea_cd:
                return {
                    "success": False,
                    "error": "刚才已经给直播递过一个群友点子了，先让直播消化一会儿再递新想法。",
                }

        req_name = str(requester or "").strip()
        if not req_name and stream_id and self._tracker is not None:
            req_name = self._tracker.last_inbound_actor_name(stream_id)

        branch_id = (self.config.server.branch_id or "maibot").strip().lower()
        is_idea = clean_kind == "idea"
        payload: Dict[str, Any] = {
            "direction": "to_live",
            "kind": clean_kind,
            "source_branch": branch_id,
            "source_scope": source_scope,
            "visibility": vis,
            "requester": req_name[:64],
            "content": clean_content[:800],
            "reply_back": False if is_idea else bool(reply_back),
            "fallback_to_promise": False if is_idea else True,
        }
        try:
            res = await self._client.relay_signal(payload)
        except MaiGOClientError as exc:
            self.ctx.logger.warning(f"relay_to_live 投递 MaiGO 失败: {exc}")
            return {"success": False, "error": f"暂时连不上 MaiGO，无法实时同步：{exc}"}

        if not res.get("ok", True):
            return {"success": False, "error": str(res.get("message") or "直播手头待办已满，稍后再试")}
        if res.get("live"):
            sig = res.get("signal") if isinstance(res.get("signal"), dict) else {}
            sig_id = sig.get("id")
            if is_idea:
                self._last_idea_relay_ms = now_ms
                self.ctx.logger.info(
                    f"relay_to_live(idea) 已轻量化送达在播场次（signal=#{sig_id}, scope={source_scope}, content={clean_content[:40]!r}）"
                )
                return {
                    "success": True,
                    "live": True,
                    "kind": "idea",
                    "signal_id": sig_id,
                    "content": (
                        f"已把这个轻量想法顺手递给直播侧参考（#{sig_id}）：{clean_content}。"
                        "直播侧会按当时节奏和 SC 优先顺序自己决定要不要顺手试试，不保证一定会做。"
                    ),
                }
            self.ctx.logger.info(
                f"relay_to_live 已秒级同步至在播场次（signal=#{sig_id}, scope={source_scope}, content={clean_content[:40]!r}）"
            )
            return {
                "success": True,
                "live": True,
                "kind": clean_kind,
                "signal_id": sig_id,
                "content": (
                    f"已实时记到正在进行的直播/游戏手头（便条 #{sig_id}）：{clean_content}。"
                    "游戏侧腾出手就会去办，办完后会自动把结果同步回来。"
                ),
            }
        if res.get("saved_as_promise"):
            prom_id = res.get("promise_id")
            return {
                "success": True,
                "live": False,
                "saved_as_promise": True,
                "promise_id": prom_id,
                "content": (
                    f"当前没有在开直播，已把这件事记成待兑现约定（约#{prom_id}）：{clean_content}。"
                    "请如实告诉对方你现在没开播，先记下来下场开播再办。"
                ),
            }
        return {"success": True, "live": False, "content": str(res.get("message") or "当前没有进行中的直播。")}

    @Tool(
        "minecraft_session",
        description=(
            "当你自主决定现在上线进入 Minecraft 服务器一起玩（action='wake'），或决定让游戏内的角色提前下线休息（action='sleep'）时调用。"
            "仅在你真的决定上号或下线时调用，不想去时无需调用直接婉拒；调用后会同步等待服务端真实执行结果返回，请严格按返回结果回复。"
        ),
        parameters=[
            ToolParameterInfo(
                name="reason",
                param_type=ToolParamType.STRING,
                description="简短说明本次决定上号或下线的缘由（上号时会作为游戏内角色刚进服的情境背景）",
                required=True,
            ),
            ToolParameterInfo(
                name="action",
                param_type=ToolParamType.STRING,
                description="动作：wake（上线进入 Minecraft 服务器，默认）或 sleep（让角色优雅下线休息）",
                required=False,
            ),
            ToolParameterInfo(
                name="requester",
                param_type=ToolParamType.STRING,
                description="邀请或当前对话者的可读称呼（不要填数字账号；留空自动取当前对话者）",
                required=False,
            ),
        ],
        visibility="visible",
    )
    async def handle_minecraft_session(
        self,
        reason: Any = "",
        action: Any = "wake",
        requester: Any = "",
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """响应麦麦在 QQ 侧的自主决策，经 MaiGO 瞬时控制通道唤醒或休眠 Minecraft 服务端角色。"""
        if not self.config.plugin.enabled or self._client is None:
            return {"success": False, "error": "MaiGO 联动未启用，暂时无法控制 Minecraft 服务端角色上线。"}

        clean_action = str(action or "wake").strip().lower()
        if clean_action not in ("wake", "sleep"):
            return {"success": False, "error": "action 参数仅支持 wake（上线）或 sleep（下线）。"}

        clean_reason = " ".join(str(reason or "").split()).strip()
        if not clean_reason:
            clean_reason = "在 QQ 决定上线玩 Minecraft" if clean_action == "wake" else "在 QQ 决定先下线休息"

        group_id = str(kwargs.get("group_id") or "").strip()
        stream_id = str(kwargs.get("stream_id") or kwargs.get("session_id") or "").strip()
        is_private = kwargs.get("is_private") is True
        if not group_id and stream_id and self._tracker is not None:
            group_id = self._tracker.group_id_of(stream_id)
            if not group_id:
                resolved = await self._tracker.resolve_visibility(stream_id)
                if resolved == "private":
                    is_private = True

        # 复用白名单群与私聊权限边界，防止非授权公开群随意拉起或踢下服务端角色
        settings = self._relay_settings(self.config)
        if group_id:
            if settings.allowed_group_ids and group_id not in settings.allowed_group_ids:
                return {
                    "success": False,
                    "error": "当前群未开启联动控制 Minecraft 上下线，请告诉对方现在没法从这个群直接上号。",
                }
            source_scope = f"group:{group_id}"
            vis = "group"
        elif is_private:
            if not settings.allow_private:
                return {"success": False, "error": "当前私聊未开启联动控制 Minecraft 上下线。"}
            source_scope = f"private:{stream_id}" if stream_id else ""
            vis = "private"
        else:
            source_scope = f"stream:{stream_id}" if stream_id else ""
            vis = "group"

        # 短冷却防同轮重复触发两次 wake/sleep
        now_ms = int(self._clock_ms())
        cooldown_map = getattr(self, "_last_mc_command_ms", None)
        if not isinstance(cooldown_map, dict):
            cooldown_map = {}
            self._last_mc_command_ms = cooldown_map
        last_at = cooldown_map.get(clean_action, -100_000)
        if now_ms - last_at < 10_000:
            return {
                "success": True,
                "throttled": True,
                "content": "刚才几秒内已经发过同类 Minecraft 上下线指令了，按刚才的结果正常答复即可，无需重复触发。",
            }

        req_name = str(requester or "").strip()
        if not req_name and stream_id and self._tracker is not None:
            req_name = self._tracker.last_inbound_actor_name(stream_id)

        branch_id = (self.config.server.branch_id or "maibot").strip().lower()
        # 按 MaiGO BranchCommandIn 严格字段（extra="forbid"）平铺请求体，避免未知嵌套键触发 422
        payload: Dict[str, Any] = {
            "source_branch": branch_id,
            "action": clean_action,
            "reason": clean_reason[:240],
            "requester": req_name[:64],
            "source_scope": source_scope[:256],
            "visibility": vis,
            "wait_ms": 8_000,
            "ttl_ms": 30_000,
        }
        try:
            res = await self._client.dispatch_branch_command("maicraft", payload, timeout_ms=11_000)
        except MaiGOClientError as exc:
            self.ctx.logger.warning(f"minecraft_session({clean_action}) 派发失败: {exc}")
            return {
                "success": False,
                "outcome": "maigo_unavailable",
                "error": f"暂时连不上 MaiGO，没能通知 Minecraft 游戏端（{exc}），请如实说明现在连不上服。",
            }

        cooldown_map[clean_action] = now_ms
        status = str(res.get("status") or "").strip().lower()
        outcome = str(res.get("outcome") or "").strip().lower()
        detail_msg = str(res.get("message") or "").strip()
        self.ctx.logger.info(
            f"minecraft_session({clean_action}) 执行回执：status={status}, outcome={outcome}, scope={source_scope}"
        )

        if outcome in ("woken", "already_online", "slept"):
            self._spawn_background(self.refresh_once(), name="maigo_adapter.mc_cmd_refresh")

        if status == "completed":
            if outcome == "woken":
                return {
                    "success": True,
                    "outcome": outcome,
                    "content": (
                        "已经成功登录进入 Minecraft 服务器啦（上号缘由已同步给游戏内的自己）。"
                        "请自然告诉对方你已经进服了，之后玩累了会自己下线。"
                    ),
                }
            if outcome == "already_online":
                return {
                    "success": True,
                    "outcome": outcome,
                    "content": "你本来就已经在 Minecraft 服务器里在线了，刚把对方的消息顺手转告给游戏内的自己。",
                }
            if outcome == "slept":
                return {
                    "success": True,
                    "outcome": outcome,
                    "content": "已经让 Minecraft 里的角色优雅下线休息，现已离开服务器。",
                }
            if outcome == "already_offline":
                return {
                    "success": True,
                    "outcome": outcome,
                    "content": "你本来就没在 Minecraft 服务器里在线，无需再次下线。",
                }
            return {
                "success": True,
                "outcome": outcome or "completed",
                "content": detail_msg or "Minecraft 上下线指令已执行完成。",
            }

        # 被服务端护栏拒绝或游戏端离线超时：务必给出明确事实，严禁模型嘴硬说已经上号
        outcome_hints = {
            "client_online": "真人客户端此刻正在 Minecraft 服务器里在线，服务端角色不能顶号，请如实说明现在上不了号。",
            "outside_allowed_window": "当前不在 Minecraft 服务端允许自动上线的时段内，这次没能上号，请如实说明。",
            "low_tps": "Minecraft 服务器当前负载偏高（TPS 偏低），暂时不允许自动上线，请如实说明稍后再看。",
            "server_offline": "现在连不上 Minecraft 服务端，暂时上不了号，请如实说明。",
            "server_disabled": "Minecraft 服务端目前未开启服务端角色模式，暂时上不了号，请如实说明。",
            "agent_offline": "Minecraft 游戏端常驻程序暂时没有响应（可能未启动或网络波动），这次没有上线成功，请如实说明。",
        }
        hint = outcome_hints.get(outcome) or (detail_msg or "这次没能完成 Minecraft 上下线操作，请如实告知对方。")
        return {
            "success": False,
            "outcome": outcome or status or "rejected",
            "error": hint,
        }

    @Tool(
        "lookup_unknown_topic",
        description=(
            "当你在群聊中遇到上方记忆与确定知识里没有具体背景的近期实事、离谱新闻、业内事故、特定典故、"
            "陌生热梗或固定句式时（哪怕对方只提了一句，或是在补充/纠正某个梗的真实出处），"
            "立即通过同机 Hermes 现场联网返回事实摘要，并同步交由后台静默深度归档进 MaiGO 见闻库。"
        ),
        parameters=[
            ToolParameterInfo(
                name="query",
                param_type=ToolParamType.STRING,
                description="需要核实来龙去脉的近期实事、业内事故、特定典故、技术概念或热梗关键词（简短明确）",
                required=True,
            ),
            ToolParameterInfo(
                name="context_hint",
                param_type=ToolParamType.STRING,
                description="简短语境提示（例如群友在聊的具体背景），切勿填入任何数字账号或私聊隐私",
                required=False,
            ),
        ],
        visibility="visible",
    )
    async def handle_lookup_unknown_topic(
        self,
        query: Any = "",
        context_hint: Any = "",
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """先由 Hermes 现场联网返回事实摘要，同时在非私聊会话中将线索静默派给后台研究分身深度归档。"""
        if not self.config.plugin.enabled or not self.config.research.enabled or self._client is None:
            return {"success": False, "error": "后台静默查梗未启用"}
        clean_query = " ".join(str(query or "").split()).strip()[:80]
        if len(clean_query) < 2:
            return {"success": False, "error": "请给出至少 2 个字的查询词、实事线索或梗句式"}
        clean_hint = " ".join(str(context_hint or "").split()).strip()[:120]

        is_private = kwargs.get("is_private") is True
        stream_id = str(kwargs.get("stream_id") or kwargs.get("session_id") or "").strip()
        if stream_id and self._proactive_board is not None and self._proactive_board.active_dispatched_share(stream_id) is not None:
            return {
                "success": True,
                "throttled": True,
                "found": False,
                "results": [],
                "content": "本轮主动分享素材已经提供了核实过的上下文与链接，无需再额外联网检索，直接决定发送或 wait 跳过即可。",
            }
        if not is_private and stream_id and self._tracker is not None:
            is_private = (await self._tracker.resolve_visibility(stream_id)) == "private"

        # 群聊静默空转唤醒或仅收到无字表情包/单字水词时，阻止 Planner 借用外部检索工具自发搜自己的个人问题
        if not is_private and stream_id:
            is_silent = self._session_silent_wakeup.get(stream_id, False)
            cls = self._embodied.classification_of(stream_id) if self._embodied is not None else None
            is_trivial_non_call = bool(
                cls is not None
                and cls.is_group
                and not cls.direct_call
                and (cls.is_sticker_only or cls.low_effort_noise)
            )
            if is_silent or is_trivial_non_call:
                return {
                    "success": True,
                    "skipped_self_initiated": True,
                    "live_searched": False,
                    "found": False,
                    "results": [],
                    "content": "当前群内无人提及新词或仅在发表情包/静默等待，无需联网查证个人旧话题，请直接保持安静 wait。",
                }

        # 1. 优先由同机 Hermes 搜索后端现场核实，保证当轮直接拿到实事依据（不盲猜硬接）
        live_res: Dict[str, Any] = {"available": False, "found": False, "items": [], "content": ""}
        if self.config.research.live_search_enabled and self._hermes_searcher is not None:
            live_res = await self._hermes_searcher.search(clean_query)
            if live_res.get("found"):
                self._remember_lookup_links(stream_id, live_res.get("items") or ())

        # 2. 仅在非私聊场合下按去重与冷却策略异步委托后台 Hermes 分身沉淀进 MaiGO 见闻库，严防私聊语境写入 group 留言板
        now_ms = int(self._clock_ms())
        dedup_key = clean_query.lower()
        dedup_win = max(0, int(self.config.research.dedup_window_ms))
        last_same = self._recent_research_queries.get(dedup_key)
        is_deduplicated = bool(last_same is not None and dedup_win > 0 and now_ms - last_same < dedup_win)

        cd_ms = max(0, int(self.config.research.cooldown_ms))
        is_throttled = bool(not is_deduplicated and cd_ms > 0 and now_ms - self._last_research_ms < cd_ms)

        board_msg_id: Any = None
        board_ok = False
        board_error = ""
        if not is_private and not is_deduplicated and not is_throttled:
            target_branch = (self.config.research.target_branch or "hermes_research").strip().lower()
            branch_id = (self.config.server.branch_id or "maibot").strip().lower()
            digest = hashlib.sha1(dedup_key.encode("utf-8")).hexdigest()[:10]
            bucket = now_ms // max(dedup_win, 60_000)
            payload = {
                "idempotency_key": f"research:{digest}:{bucket}",
                "branch_id": branch_id,
                "occurred_at_ms": now_ms,
                "actor_role": "system",
                "to": [target_branch],
                "kind": "browsed",
                "visibility": "group",
                "summary": f"后台查证：{clean_query}",
                "reaction": clean_hint or "群聊里提到此前没摸透真实背景的事件或新梗，查清事实来龙去脉与雷点写进见闻库即可。",
            }
            try:
                res = await self._client.post_board(payload)
                self._last_research_ms = now_ms
                self._recent_research_queries[dedup_key] = now_ms
                if dedup_win > 0 and len(self._recent_research_queries) > 64:
                    self._recent_research_queries = {
                        k: ts for k, ts in self._recent_research_queries.items() if now_ms - ts < dedup_win
                    }
                msg_obj = res.get("message") if isinstance(res.get("message"), dict) else {}
                board_msg_id = msg_obj.get("id") or res.get("message_id")
                board_ok = True
                self.ctx.logger.info(
                    f"lookup_unknown_topic 已静默派单给 {target_branch}（board_msg=#{board_msg_id}, query={clean_query!r}）"
                )
            except MaiGOClientError as exc:
                board_error = str(exc)
                self.ctx.logger.warning(f"静默查梗派单到 MaiGO 失败: {exc}")

        if live_res.get("found"):
            content = str(live_res.get("content") or "")
            if board_ok:
                content += "\n（同时已交后台静默沉淀进跨端见闻。）"
            out: Dict[str, Any] = {
                "success": True,
                "live_searched": True,
                "results": list(live_res.get("items") or []),
                "content": content,
            }
            if board_msg_id is not None:
                out["board_message_id"] = board_msg_id
            if is_deduplicated:
                out["deduplicated"] = True
            if is_throttled:
                out["throttled"] = True
            return out

        if is_private:
            return {
                "success": True,
                "live_searched": False,
                "found": False,
                "private_isolated": True,
                "results": [],
                "content": (
                    f"刚才通过 Hermes 现场检索「{clean_query}」暂时没搜到确切报道（私聊会话已跳过跨端留言板归档）。"
                    "请如实表示自己没刷到具体背景或顺口问问对方是怎么回事，切勿凭字面硬猜敷衍。"
                ),
            }

        if live_res.get("available") and not live_res.get("throttled"):
            if not is_deduplicated and not is_throttled and not board_ok:
                return {"success": False, "live_searched": False, "error": f"现场未查到确切报道且后台暂不可用（{board_error}）"}
            archive_note = (
                "（该线索近期已记过后台）"
                if is_deduplicated
                else ("（后台派单冷却中）" if is_throttled else "（已同步交后台再深挖一轮）")
            )
            out_miss: Dict[str, Any] = {
                "success": True,
                "live_searched": False,
                "found": False,
                "results": [],
                "content": (
                    f"刚才通过 Hermes 现场检索「{clean_query}」暂时没搜到确切报道{archive_note}。"
                    "请如实表示自己没刷到具体背景或顺口问问对方是怎么回事，切勿凭字面硬猜敷衍。"
                ),
            }
            if board_msg_id is not None:
                out_miss["board_message_id"] = board_msg_id
            if is_deduplicated:
                out_miss["deduplicated"] = True
            if is_throttled:
                out_miss["throttled"] = True
            return out_miss

        if is_deduplicated:
            return {
                "success": True,
                "deduplicated": True,
                "content": "这个词不久前已经悄悄记给后台查过啦，先照常聊就行，不用重复派单。",
            }
        if is_throttled:
            return {
                "success": True,
                "throttled": True,
                "content": "刚记过一条待查线索，稍后再记新的，现在先照常聊天即可。",
            }
        if not board_ok:
            return {"success": False, "error": f"后台暂不可用，照常聊天即可（{board_error}）"}
        return {
            "success": True,
            "board_message_id": board_msg_id,
            "content": "已悄悄记到后台待查清单，查完会沉淀进跨端见闻。请继续自然聊天，不要提在查资料。",
        }

    @Tool(
        "search_bilibili_video",
        description=(
            "当群友聊起某个让你隐约记得在 B 站看过的视频、魔性翻唱或名场面，但手里缺原链接或想翻高赞热评原句接梗时，"
            "立刻按简短关键词现场搜出原视频链接与前排热评梗句。搜不到别硬凑。"
        ),
        parameters=[
            ToolParameterInfo(
                name="query",
                param_type=ToolParamType.STRING,
                description="简短的视频或名场面关键词（例如“司凤音乐 巴拉巴拉”“机械动力 风车”）",
                required=True,
            ),
        ],
        visibility="visible",
    )
    async def handle_search_bilibili_video(self, query: Any = "", **kwargs: Any) -> Dict[str, Any]:
        """现场按关键词搜 B 站视频与前排热评（纯只读游客态、自动剥离数字账号、遇风控立即止损）。"""
        stream_id = str(kwargs.get("stream_id") or kwargs.get("session_id") or "").strip()
        if stream_id and self._proactive_board is not None and self._proactive_board.active_dispatched_share(stream_id) is not None:
            return {
                "success": True,
                "throttled": True,
                "found": False,
                "content": "本轮主动分享素材已经自带原始 B 站链接与信息，严禁重复搜视频，请直接决定发或不发。",
            }
        if not self.config.plugin.enabled or self._bili_searcher is None:
            return {"success": False, "error": "现场 B 站检索当前未启用"}
        result = await self._bili_searcher.search_and_summarize(str(query or ""))
        bili_url = str(result.get("url") or "") if isinstance(result, dict) else ""
        if bili_url:
            self._remember_lookup_links(stream_id, [{"title": "B站检索到的视频", "url": bili_url}])
        return result

    async def refresh_once(self) -> None:
        """执行一轮慢层与在播状态刷新，处理待外发回执/主动发群、待分享口袋，并检查开播喊人条件。"""
        if not self.config.plugin.enabled or self._client is None or self._cache is None:
            return
        if not self.config.server.url.strip():
            return
        branch_id = (self.config.server.branch_id or "maibot").strip().lower()
        vis_list = ["group"]
        if self.config.scope.public_fallback_groups:
            vis_list.insert(0, "public")
        if self.config.scope.sync_private:
            vis_list.append("private")
        merged_sessions: Dict[str, Dict[str, Any]] = {}
        merged_game_sessions: Dict[str, Dict[str, Any]] = {}
        merged_outbound: Dict[int, Dict[str, Any]] = {}
        any_succeeded = False
        for vis in vis_list:
            prev = self._cache.view_of(vis)
            try:
                raw = await self._client.get_context(
                    branch_id=branch_id,
                    target_visibility=vis,
                    if_brief_etag=prev.brief_etag,
                    include_topics=self.config.injection.include_topics,
                )
                self._cache.apply_context_response(vis, raw, update_active_sessions=False)
                any_succeeded = True
                for item in raw.get("active_sessions") or ():
                    if isinstance(item, dict) and item.get("checkout_id"):
                        merged_sessions[str(item["checkout_id"])] = dict(item)
                for item in raw.get("active_game_sessions") or ():
                    if isinstance(item, dict) and item.get("checkout_id"):
                        merged_game_sessions[str(item["checkout_id"])] = dict(item)
                for sig in raw.get("pending_outbound_signals") or ():
                    if isinstance(sig, dict) and sig.get("id"):
                        merged_outbound[int(sig["id"])] = dict(sig)
                if self._proactive_board is not None and vis != "private":
                    board_msgs = raw.get("board_messages") or ()
                    if board_msgs:
                        self._proactive_board.ingest_board_messages(board_msgs, visibility=vis)
            except MaiGOClientError as exc:
                self.ctx.logger.warning(f"后台刷新 MaiGO {vis} 上下文缓存失败（保留本地缓存）: {exc}")
        if any_succeeded:
            self._cache.set_active_sessions(list(merged_sessions.values()))
            self._cache.set_active_game_sessions(list(merged_game_sessions.values()))
            self._maybe_start_backfill()
        if self._signal_dispatcher is not None and merged_outbound:
            ordered = [merged_outbound[k] for k in sorted(merged_outbound.keys())]
            await self._signal_dispatcher.dispatch_signals(ordered, client=self._client)
        if self._proactive_board is not None:
            await self._proactive_board.tick(active_sessions=self._cache.active_sessions)
        if self._go_live is not None:
            await self._go_live.observe_and_tick(self._cache.active_sessions)

    async def _sse_loop(self) -> None:
        """后台订阅 MaiGO SSE 通知流，收到完成回执、直播冒泡或跨端留言板帧时秒级触发刷新。"""
        backoff_s = 2.0
        while True:
            client = self._client
            stream_fn = getattr(client, "stream_notifications", None) if client is not None else None
            if (
                not self.config.plugin.enabled
                or (not self.config.relay.enabled and not self.config.proactive_share.enabled)
                or not callable(stream_fn)
            ):
                await asyncio.sleep(5.0)
                continue
            try:
                async for event_name, data in stream_fn():
                    backoff_s = 2.0
                    if event_name == "signal_updated" or (
                        event_name == "session_signal" and str(data.get("direction") or "") == "from_live"
                    ):
                        await self.refresh_once()
                    elif event_name in ("presence_updated", "board_message"):
                        await self.refresh_once()
            except asyncio.CancelledError:
                return
            except Exception as exc:
                self.ctx.logger.debug(f"MaiGO SSE 通知流重连等待（{backoff_s:.0f}s）: {exc}")
                await asyncio.sleep(backoff_s)
                backoff_s = min(30.0, backoff_s * 2.0)

    async def run_history_backfill_once(self) -> int:
        """执行一轮历史对话回填（供测试确定性调用与人工触发）。"""
        if not self.config.plugin.enabled or not self.config.backfill.enabled or self._backfiller is None:
            return 0
        return await self._backfiller.run_once()

    def _maybe_start_backfill(self) -> None:
        if not self.config.backfill.enabled or self._backfiller is None:
            return
        if self._backfill_task is not None and not self._backfill_task.done():
            return
        if not self._backfiller.has_pending_scopes():
            return
        self._backfill_task = asyncio.create_task(self._backfiller.run_once(), name="maigo_adapter.backfill")

    async def _poll_loop(self) -> None:
        while True:
            try:
                await self.refresh_once()
            except Exception as exc:
                self.ctx.logger.error(f"MaiGO 插件后台轮询异常: {exc}", exc_info=True)
            await asyncio.sleep(max(1.0, self.config.server.poll_interval_ms / 1000))


def create_plugin() -> MaiGOAdapterPlugin:
    """MaiBot 插件加载入口工厂。"""
    return MaiGOAdapterPlugin()
