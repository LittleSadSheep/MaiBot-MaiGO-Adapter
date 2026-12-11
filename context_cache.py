"""会话作用域追踪、慢快双层持久化缓存与 MaiBot Context Item 注入助手。"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

_CONTEXT_STABLE_ITEM_TIMESTAMP = "2026-01-01T00:00:00"
_MAX_RECENT_ACTORS_PER_SESSION = 8
_RESOLVE_RETRY_MS = 60_000
_FORGET_KEYWORDS = ("忘了我", "忘掉我")


def _default_now_ms() -> int:
    return int(time.time() * 1000)


def is_in_quiet_hours(
    ts_ms: int,
    *,
    start_hour: int,
    end_hour: int,
    tz_offset_hours: int = 8,
    start_minute: int = 0,
    end_minute: int = 0,
) -> bool:
    """判断给定毫秒时间戳在本地作息时区下是否处于深夜免打扰时段（精确到分钟，支持跨零点）。

    起点含、终点不含；起止完全相同视为不启用。例如 0:00~8:30 表示 00:00 起静默、08:30 整点恢复。
    """
    start_of_day = start_hour * 60 + start_minute
    end_of_day = end_hour * 60 + end_minute
    if start_of_day == end_of_day:
        return False
    tz = timezone(timedelta(hours=tz_offset_hours))
    local = datetime.fromtimestamp(ts_ms / 1000.0, tz=tz)
    now_of_day = local.hour * 60 + local.minute
    if start_of_day < end_of_day:
        return start_of_day <= now_of_day < end_of_day
    return now_of_day >= start_of_day or now_of_day < end_of_day


def extract_plain_text(message: Dict[str, Any]) -> str:
    """从序列化的 SessionMessage 字典里提取纯文本正文。"""
    processed = message.get("processed_plain_text")
    if isinstance(processed, str) and processed.strip():
        return processed.strip()
    raw = message.get("raw_message")
    if isinstance(raw, list):
        parts: List[str] = []
        for comp in raw:
            if isinstance(comp, dict) and comp.get("type") in ("text", "plain"):
                val = str(comp.get("data") or comp.get("text") or "").strip()
                if val:
                    parts.append(val)
        return " ".join(parts).strip()
    if isinstance(raw, dict):
        components = raw.get("components")
        if isinstance(components, list):
            parts = []
            for comp in components:
                if isinstance(comp, dict) and str(comp.get("type") or "") in ("text", "plain", "TextComponent"):
                    val = str(comp.get("text") or comp.get("data") or "").strip()
                    if val:
                        parts.append(val)
            return " ".join(parts).strip()
    return ""


@dataclass(frozen=True)
class TrackedActor:
    """会话中近期活跃的外部对象快照。"""

    platform: str
    external_id: str
    display_name: str
    last_seen_ms: int
    last_text: str = ""
    forgotten: bool = False


class SessionTracker:
    """维护 QQ 会话到目标可见性（白名单群=group / 私聊=private）的映射与近期发言人。

    触发条件：入站 Hook 记录消息元信息，规划/发送/检索钩子按 ``session_id`` 查询可见性；
    执行顺序：先查已缓存映射与消息附带的 ``group_info`` -> 未缓存群则带冷却地通过 SDK
    ``chat.get_stream_by_group_id`` 解析白名单群对应的 ``stream_id``。
    """

    def __init__(
        self,
        ctx: Any,
        *,
        platform: str,
        group_ids: Sequence[str],
        sync_private: bool = True,
        public_fallback_groups: bool = True,
        logger: Optional[logging.Logger] = None,
        clock_ms: Callable[[], int] = _default_now_ms,
        retry_ms: int = _RESOLVE_RETRY_MS,
    ) -> None:
        self._ctx = ctx
        self._logger = logger or logging.getLogger("plugin.maigo_adapter")
        self._clock_ms = clock_ms
        self._retry_ms = retry_ms
        self._platform = "qq"
        self._group_ids: Tuple[str, ...] = ()
        self._sync_private = bool(sync_private)
        self._public_fallback_groups = bool(public_fallback_groups)
        self._whitelist_streams: Dict[str, str] = {}
        self._group_names: Dict[str, str] = {}
        self._last_try_ms: Dict[str, int] = {}
        self._session_kinds: Dict[str, str] = {}
        self._session_groups: Dict[str, str] = {}
        self._recent_actors: Dict[str, List[TrackedActor]] = {}
        self._last_inbound_summary: Dict[str, str] = {}
        self._last_inbound_raw: Dict[str, str] = {}
        self._last_inbound_seq: Dict[str, int] = {}
        self._last_all_inbound_seq: Dict[str, int] = {}
        self._inbound_counter = 0
        self._all_inbound_counter = 0
        self.update_settings(
            platform=platform,
            group_ids=group_ids,
            sync_private=sync_private,
            public_fallback_groups=public_fallback_groups,
        )

    def update_settings(
        self,
        *,
        platform: str,
        group_ids: Sequence[str],
        sync_private: bool,
        public_fallback_groups: bool = True,
    ) -> None:
        """配置热更新时重置白名单会话缓存，确保变更立即生效。"""
        self._platform = (platform or "qq").strip() or "qq"
        self._group_ids = tuple(dict.fromkeys(item.strip() for item in group_ids if item.strip()))
        self._sync_private = bool(sync_private)
        self._public_fallback_groups = bool(public_fallback_groups)
        self._whitelist_streams.clear()
        self._group_names.clear()
        self._last_try_ms.clear()

    def record_inbound(self, message: Dict[str, Any]) -> None:
        """记录入站会话类别（群/私聊）及近期发言人，供出站上下文与跨端名片查询使用。"""
        session_id = str(message.get("session_id") or "").strip()
        if not session_id:
            return
        msg_info = message.get("message_info")
        if not isinstance(msg_info, dict):
            return
        platform = str(message.get("platform") or self._platform).strip().lower() or self._platform
        group_info = msg_info.get("group_info")
        if isinstance(group_info, dict) and group_info.get("group_id"):
            gid = str(group_info["group_id"]).strip()
            self._session_kinds[session_id] = "group"
            self._session_groups[session_id] = gid
            if gid in self._group_ids:
                self._whitelist_streams[session_id] = gid
                gname = str(group_info.get("group_name") or "").strip()
                if gname:
                    self._group_names[gid] = gname
        else:
            self._session_kinds[session_id] = "private"

        user_info = msg_info.get("user_info")
        if not isinstance(user_info, dict):
            return
        uid = str(user_info.get("user_id") or "").strip()
        if not uid:
            return
        display_name = str(user_info.get("user_cardname") or user_info.get("user_nickname") or "").strip()
        text = extract_plain_text(message)
        forgotten = any(kw in text for kw in _FORGET_KEYWORDS)
        now = self._clock_ms()
        # 无论是否为纯表情包/图片，均递增全量入站序号，供规划前置区分「真有新消息」与「静默自唤醒」
        self._all_inbound_counter += 1
        self._last_all_inbound_seq[session_id] = self._all_inbound_counter
        if text and not forgotten:
            self._inbound_counter += 1
            self._last_inbound_summary[session_id] = f"{display_name or '群友'}说「{text[:80]}」"
            self._last_inbound_raw[session_id] = text[:160]
            self._last_inbound_seq[session_id] = self._inbound_counter
        elif forgotten:
            self._inbound_counter += 1
            self._last_inbound_raw.pop(session_id, None)
            self._last_inbound_seq[session_id] = self._inbound_counter
        bucket = self._recent_actors.setdefault(session_id, [])
        bucket = [a for a in bucket if not (a.platform == platform and a.external_id == uid)]
        bucket.insert(
            0,
            TrackedActor(
                platform=platform,
                external_id=uid,
                display_name=display_name,
                last_seen_ms=now,
                last_text=text[:120],
                forgotten=forgotten,
            ),
        )
        self._recent_actors[session_id] = bucket[:_MAX_RECENT_ACTORS_PER_SESSION]

    async def resolve_visibility(self, session_id: str) -> Optional[str]:
        """根据会话 ID 裁决双向互通可见性档位（白名单群=group / 私聊=private / None 不上报）。"""
        sid = str(session_id or "").strip()
        if not sid:
            return None
        if sid in self._whitelist_streams:
            return "group"
        kind = self._session_kinds.get(sid)
        if kind == "group":
            gid = self._session_groups.get(sid, "")
            return "group" if gid in self._group_ids else None
        if kind == "private":
            return "private" if self._sync_private else None
        await self._resolve_missing_groups()
        if sid in self._whitelist_streams:
            return "group"
        return None

    async def resolve_injection_visibility(self, session_id: str) -> Optional[str]:
        """裁决规划/回复只读注入的可见性档位。

        触发条件：Planner / Replyer 前置钩子注入跨端背景前调用；
        执行顺序：先走白名单群（group）与私聊（private）严格判定 -> 若未命中但已确认为群聊
        且开启 ``public_fallback_groups``，降级返回 ``public`` 只读视图，避免新群完全失忆，
        同时严禁对关闭同步的私聊或未知会话泄漏更高权限记忆。
        """
        strict = await self.resolve_visibility(session_id)
        if strict is not None:
            return strict
        sid = str(session_id or "").strip()
        if not sid or not self._public_fallback_groups:
            return None
        if self._session_kinds.get(sid) == "group":
            return "public"
        return None

    def allows_group(self, group_id: str, platform: str = "") -> bool:
        """按群号校验是否属于白名单互通群。"""
        if platform and platform.strip().lower() != self._platform.lower():
            return False
        return str(group_id or "").strip() in self._group_ids

    def group_label(self, session_id: str) -> str:
        """返回白名单群的人类可读名称（若未知则回落群号）。"""
        gid = self._whitelist_streams.get(session_id) or self._session_groups.get(session_id, "")
        return self._group_names.get(gid) or gid or session_id

    def group_id_of(self, session_id: str) -> str:
        """返回会话对应的已知群号；未知或私聊返回空串。"""
        return self._whitelist_streams.get(session_id) or self._session_groups.get(session_id, "")

    def context_scope_candidates(self, session_id: str, visibility: str = "group") -> Tuple[str, ...]:
        """构造当前会话对应的作用域候选串（兼容 speech_buffer 的 ``vis:session_id`` 与 ``qq:group:gid``）。"""
        cands: List[str] = []
        sid = (session_id or "").strip()
        vis = (visibility or "group").strip().lower()
        if sid:
            cands.append(f"{vis}:{sid}")
        gid = self.group_id_of(sid) if sid else ""
        if gid:
            cands.append(f"{self._platform}:group:{gid}")
            cands.append(f"group:{gid}")
        return tuple(dict.fromkeys(c.lower() for c in cands if c))

    def primary_context_scope(self, session_id: str, visibility: str = "group") -> str:
        """返回上报给 MaiGO 的主会话作用域串（供群友近况按原群严格隔离）。"""
        cands = self.context_scope_candidates(session_id, visibility)
        return cands[0] if cands else ""

    def last_inbound_actor_name(self, session_id: str) -> str:
        """返回该会话最近一位非遗忘发言人的可读称呼（供实时托付默认填 requester）。"""
        for actor in self._recent_actors.get(session_id, ()):
            if not actor.forgotten and actor.display_name.strip():
                return actor.display_name.strip()
        return ""

    def is_known_actor_name(self, session_id: str, candidate: str) -> bool:
        """判断词条是否命中本会话近期出现过的群友称呼，避免把群内专属外号当外部热梗派查。"""
        clean = " ".join(str(candidate or "").split()).strip().lower()
        if not clean:
            return False
        for actor in self._recent_actors.get(session_id, ()):
            name = " ".join(actor.display_name.split()).strip().lower()
            if name and (clean == name or clean in name or (len(name) >= 2 and name in clean)):
                return True
        return False

    def resolve_group_by_target(
        self,
        target: str,
        *,
        allowed_group_ids: Sequence[str],
        default_group_id: str = "",
    ) -> Optional[str]:
        """按群号或脱敏群名在允许集合内定位目标群号；留空时优先取显式默认群，仅单群时才回落唯一群，多群无默认则拒发防发错私密群。"""
        allowed = [g.strip() for g in allowed_group_ids if g.strip()]
        if not allowed:
            return None
        cleaned = (target or "").strip()
        if not cleaned:
            explicit_default = (default_group_id or "").strip()
            if explicit_default and explicit_default in allowed:
                return explicit_default
            if len(allowed) == 1:
                return allowed[0]
            return None
        if cleaned in allowed:
            return cleaned
        low = cleaned.lower()
        for gid in allowed:
            name = (self._group_names.get(gid) or "").strip()
            if name and name.lower() == low:
                return gid
        for gid in allowed:
            name = (self._group_names.get(gid) or "").strip()
            if name and (low in name.lower() or name.lower() in low):
                return gid
        return None

    def recent_actors_param(
        self,
        session_id: str,
        *,
        limit: int = 2,
        max_age_ms: int = 180_000,
    ) -> str:
        """构造传给 ``GET /api/v1/views/context`` 的 ``active_actors`` 查询参数。

        仅保留当前会话最近 3 分钟内实际发言的少数活跃对象（并始终保留最新 1 位触发者），
        防止很久前退场的群友一直触发跨端熟人卡片与私人约定投放。
        """
        cutoff_ms = int(self._clock_ms()) - max(0, int(max_age_ms))
        kept: List[TrackedActor] = []
        for idx, actor in enumerate(a for a in self._recent_actors.get(session_id, ()) if not a.forgotten):
            if idx == 0 or int(actor.last_seen_ms) >= cutoff_ms:
                kept.append(actor)
            if len(kept) >= max(1, int(limit)):
                break
        return ",".join(f"{a.platform}:{a.external_id}" for a in kept)

    def recent_outbound_actors(self, session_id: str, *, limit: int = 3) -> List[Dict[str, str]]:
        """构造出站事件信封携带的近期非遗忘交互对象列表。"""
        actors = [a for a in self._recent_actors.get(session_id, ()) if not a.forgotten][:limit]
        return [
            {
                "platform": a.platform,
                "external_id": a.external_id,
                "display_name": a.display_name,
            }
            for a in actors
        ]

    def last_inbound_hint(self, session_id: str) -> str:
        """返回该会话最近一句有效入站摘要（用于出站事件上下文概括）。"""
        return self._last_inbound_summary.get(session_id, "")

    def last_inbound_query(self, session_id: str) -> str:
        """返回该会话最近一句未遗忘入站纯文本（用于规划前置高置信度跨端预召回）。"""
        return self._last_inbound_raw.get(session_id, "")

    def last_inbound_seq(self, session_id: str) -> int:
        """返回该会话最近一条入站消息的单调序号，供规划前置预召回在无新消息空转时跳过重复查询。"""
        return self._last_inbound_seq.get(session_id, 0)

    def all_inbound_seq(self, session_id: str) -> int:
        """返回包含纯表情包/图片在内的全量入站单调序号，供区分静默自唤醒与新入站消息。"""
        return self._last_all_inbound_seq.get(session_id, 0)

    async def ensure_groups_resolved(self) -> None:
        """确保已向宿主查询过白名单群的群名与 stream_id，避免重启后首次按群名发群/晒图漏匹配。"""
        await self._resolve_missing_groups()

    async def _resolve_missing_groups(self) -> None:
        now = self._clock_ms()
        known_groups = set(self._whitelist_streams.values())
        for gid in self._group_ids:
            if gid in known_groups or now - self._last_try_ms.get(gid, -self._retry_ms) < self._retry_ms:
                continue
            self._last_try_ms[gid] = now
            try:
                raw = await self._ctx.chat.get_stream_by_group_id(gid, platform=self._platform)
            except Exception as exc:
                self._logger.warning(f"查询白名单群 {gid} 会话 ID 失败（稍后重试）: {exc}")
                continue
            stream = raw.get("stream") if isinstance(raw, dict) and isinstance(raw.get("stream"), dict) else raw
            if isinstance(stream, dict) and stream.get("stream_id"):
                sid = str(stream["stream_id"])
                self._whitelist_streams[sid] = gid
                self._session_kinds[sid] = "group"
                self._session_groups[sid] = gid
                if stream.get("group_name"):
                    self._group_names[gid] = str(stream["group_name"])


@dataclass
class CachedVisibilityView:
    """按可见性分桶存盘的 MaiGO 双层视图快照。"""

    brief_etag: str = ""
    stable_brief: str = ""
    live_context: str = ""
    open_promises: List[Dict[str, Any]] = None  # type: ignore[assignment]
    fresh_topics: List[Dict[str, Any]] = None  # type: ignore[assignment]
    board_messages: List[Dict[str, Any]] = None  # type: ignore[assignment]
    save_brief: str = ""
    upcoming_schedule: List[Dict[str, Any]] = None  # type: ignore[assignment]
    schedule_window_start: str = ""
    schedule_window_end: str = ""
    updated_at_ms: int = 0

    def __post_init__(self) -> None:
        if self.open_promises is None:
            self.open_promises = []
        if self.fresh_topics is None:
            self.fresh_topics = []
        if self.board_messages is None:
            self.board_messages = []
        if self.upcoming_schedule is None:
            self.upcoming_schedule = []

    def to_dict(self) -> Dict[str, Any]:
        return {
            "brief_etag": self.brief_etag,
            "stable_brief": self.stable_brief,
            "live_context": self.live_context,
            "open_promises": list(self.open_promises),
            "fresh_topics": list(self.fresh_topics),
            "board_messages": list(self.board_messages),
            "save_brief": self.save_brief,
            "upcoming_schedule": list(self.upcoming_schedule),
            "schedule_window_start": self.schedule_window_start,
            "schedule_window_end": self.schedule_window_end,
            "updated_at_ms": self.updated_at_ms,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "CachedVisibilityView":
        return cls(
            brief_etag=str(data.get("brief_etag") or ""),
            stable_brief=str(data.get("stable_brief") or ""),
            live_context=str(data.get("live_context") or ""),
            open_promises=list(data.get("open_promises") or []),
            fresh_topics=list(data.get("fresh_topics") or []),
            board_messages=list(data.get("board_messages") or []),
            save_brief=str(data.get("save_brief") or ""),
            upcoming_schedule=list(data.get("upcoming_schedule") or []),
            schedule_window_start=str(data.get("schedule_window_start") or ""),
            schedule_window_end=str(data.get("schedule_window_end") or ""),
            updated_at_ms=int(data.get("updated_at_ms") or 0),
        )


class ContextCacheStore:
    """慢层简报与跨端活跃状态的本地持久化缓存（支持离线降级与 ETag 命中）。"""

    def __init__(
        self,
        cache_path: Optional[Path],
        *,
        logger: Optional[logging.Logger] = None,
        clock_ms: Callable[[], int] = _default_now_ms,
    ) -> None:
        self._path = cache_path
        self._logger = logger or logging.getLogger("plugin.maigo_adapter")
        self._clock_ms = clock_ms
        self._views: Dict[str, CachedVisibilityView] = {}
        self.active_sessions: List[Dict[str, Any]] = []
        # 非直播的独立游戏游玩会话（与直播 active_sessions 严格分离，绝不触发开播通知与播中节律）
        self.active_game_sessions: List[Dict[str, Any]] = []

    def view_of(self, visibility: str) -> CachedVisibilityView:
        """返回指定可见性分桶的只读或当前缓存视图（默认空视图）。"""
        return self._views.get(visibility, CachedVisibilityView())

    def apply_context_response(
        self,
        visibility: str,
        payload: Dict[str, Any],
        *,
        update_active_sessions: bool = True,
    ) -> CachedVisibilityView:
        """按 ``if_brief_etag`` 协议合并服务端响应并落盘，保持未更新慢层字节不动。"""
        prev = self._views.get(visibility, CachedVisibilityView())
        new_etag = str(payload.get("brief_etag") or prev.brief_etag)
        unchanged = bool(payload.get("stable_unchanged", False)) and payload.get("stable_brief") is None
        stable = prev.stable_brief if unchanged else str(payload.get("stable_brief") or "")
        view = CachedVisibilityView(
            brief_etag=new_etag,
            stable_brief=stable,
            live_context=str(payload.get("live_context") or ""),
            open_promises=[dict(item) for item in (payload.get("open_promises") or ()) if isinstance(item, dict)],
            fresh_topics=[dict(item) for item in (payload.get("fresh_topics") or ()) if isinstance(item, dict)],
            board_messages=[dict(item) for item in (payload.get("board_messages") or ()) if isinstance(item, dict)],
            save_brief=str(payload.get("save_brief") or ""),
            upcoming_schedule=[
                dict(item) for item in (payload.get("upcoming_schedule") or ()) if isinstance(item, dict)
            ],
            schedule_window_start=str(payload.get("schedule_window_start") or ""),
            schedule_window_end=str(payload.get("schedule_window_end") or ""),
            updated_at_ms=self._clock_ms(),
        )
        self._views[visibility] = view
        if update_active_sessions and "active_sessions" in payload and isinstance(payload.get("active_sessions"), list):
            self.active_sessions = [dict(item) for item in payload["active_sessions"] if isinstance(item, dict)]
        if (
            update_active_sessions
            and "active_game_sessions" in payload
            and isinstance(payload.get("active_game_sessions"), list)
        ):
            self.active_game_sessions = [
                dict(item) for item in payload["active_game_sessions"] if isinstance(item, dict)
            ]
        self.save()
        return view

    def set_active_sessions(self, sessions: Sequence[Dict[str, Any]]) -> None:
        """更新本轮多视图汇总后的活跃会话列表并落盘。"""
        self.active_sessions = [dict(item) for item in sessions if isinstance(item, dict)]
        self.save()

    def set_active_game_sessions(self, sessions: Sequence[Dict[str, Any]]) -> None:
        """更新本轮多视图汇总后的活跃非直播游戏会话列表并落盘。"""
        self.active_game_sessions = [dict(item) for item in sessions if isinstance(item, dict)]
        self.save()

    def load(self) -> None:
        """从本地缓存文件加载慢层快照；损坏时仅告警并从空缓存起步。"""
        if self._path is None or not self._path.exists():
            return
        try:
            raw = json.loads(self._path.read_text(encoding="utf-8"))
        except Exception as exc:
            self._logger.error(f"读取 MaiGO 本地缓存失败（{self._path}），从空状态起步: {exc}")
            self._views = {}
            self.active_sessions = []
            self.active_game_sessions = []
            return
        views_raw = raw.get("views") if isinstance(raw, dict) else {}
        if isinstance(views_raw, dict):
            self._views = {
                str(vis): CachedVisibilityView.from_dict(val) for vis, val in views_raw.items() if isinstance(val, dict)
            }
        sessions_raw = raw.get("active_sessions") if isinstance(raw, dict) else []
        if isinstance(sessions_raw, list):
            self.active_sessions = [dict(s) for s in sessions_raw if isinstance(s, dict)]
        game_sessions_raw = raw.get("active_game_sessions") if isinstance(raw, dict) else []
        if isinstance(game_sessions_raw, list):
            self.active_game_sessions = [dict(s) for s in game_sessions_raw if isinstance(s, dict)]

    def save(self) -> None:
        """原子写盘持久化缓存。"""
        if self._path is None:
            return
        payload = {
            "views": {vis: view.to_dict() for vis, view in self._views.items()},
            "active_sessions": list(self.active_sessions),
            "active_game_sessions": list(self.active_game_sessions),
        }
        try:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._path.with_suffix(".tmp")
            tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
            os.replace(tmp, self._path)
        except OSError as exc:
            self._logger.error(f"写入 MaiGO 本地缓存失败（{self._path}）: {exc}")


def build_context_item(text: str, *, item_id: str, stable: bool) -> Dict[str, Any]:
    """构造 MaiBot Schema v1 用户消息注入条目；慢层固定时间戳保前缀缓存。"""
    ts = _CONTEXT_STABLE_ITEM_TIMESTAMP if stable else datetime.now(tz=timezone.utc).replace(tzinfo=None).isoformat()
    return {
        "item_type": "UserMessageItem",
        "meta": {
            "item_id": item_id,
            "logical_turn_id": None,
            "timestamp": ts,
        },
        "parts": [{"type": "text", "text": text}],
    }


def insert_stable_brief_item(items: List[Any], text: str, *, item_id: str = "maigo-stable-brief") -> List[Any]:
    """将慢层今日生活与近期立场插在 SystemMessageItem 之后、对话历史之前以最大化前缀缓存命中。"""
    if not text.strip():
        return list(items)
    new_items = list(items)
    pos = 0
    while pos < len(new_items) and isinstance(new_items[pos], dict):
        if new_items[pos].get("item_type") != "SystemMessageItem":
            break
        pos += 1
    wrapped = (
        "<maigo-life-brief>\n"
        "以下是关于你自己的跨端生活背景与长期记忆（今天经历与近期表态）：\n"
        f"{text.strip()}\n\n"
        "【记忆检索与播中联动分工】\n"
        "- 本地 query_memory 仅覆盖当前群聊记录，不包含你的直播、MC 存档或 B 站经历；\n"
        "- 凡涉及往期直播起止时间与细节、游戏存档进展、B 站/X 外界见闻或上方未展开的历史事项，"
        "请直接调用已在可用工具列表中的 recall_life 工具（无需再用 tool_search 搜索它）查证后再答，切勿靠猜："
        "问某天/昨晚/昨天/明天/下周/最近一场直播时可直接传相对时间 time_range（如 time_range='昨晚'、'最近一场直播'、'明天'），由 MaiGO 换算成绝对时间表返回；"
        "查具体话题或实体时传 query 并可配 source（live/qq/minecraft/bilibili/x/rss/world/schedule）筛选来源，查全部历史传 days=0；\n"
        "- 你和正在直播/玩 MC 的你是同一个人：当你答应在当前直播/游戏里顺手帮忙办一件事时，"
        "必须在同一轮调用已在可用工具列表中的 relay_to_live 工具（kind='action'）实时同步过去（未开播会自动转为下场待兑现约定），切勿只口头答应不调用；\n"
        "- 当白名单群友或私聊邀请你进 Minecraft 服务器一起玩时，由你按当下兴致、安排与实机状态自主决定要不要上线："
        "决定上线时必须在同一轮调用已在可用工具列表中的 minecraft_session 工具（action='wake'，写明上号缘由），待工具返回真实结果后再答复，切勿没调工具就口头答应上线；"
        "若暂不想上线自然婉拒即可，无需调用工具；已在服里且决定提前下线时也可调用 minecraft_session（action='sleep'）；\n"
        "- 若正在直播期间群里有人聊到有趣点子或建议、你自己觉得挺好玩想顺手在直播里参考试试，可主动调用 relay_to_live（kind='idea'）提炼一句话递过去（权重低于直播间 SC，不会打断当前主线，切勿原样照搬刷屏群聊）；\n"
        "- 涉及未来开播时间、活动安排与日程计划时，一律以上方【近期日程与未来安排】为准；表中未列出的日期与活动均属尚未定档，被问到时如实说明还没定好，不替自己敲定具体时间或企划（问及更远期的特定活动可先用 recall_life 查证）；"
        "刷到或听说的外界活动与群友近况只代表你知道这件事，不代表你自己要参加或已经去过，小道传闻切勿当官宣说；\n"
        "- 遇到群友提到上方记忆里没有具体来龙去脉的近期实事、离谱新闻、技术/安全事故、圈内典故或陌生热梗/句式时"
        "（哪怕对方只随口提了一句、字面看似普通中文，或是在点破某个梗背后的真实事件），"
        "先调用 lookup_unknown_topic 让 Hermes 现场联网查清事实再回复，后台会同步沉淀进跨端见闻；"
        "没查实前切勿仅凭字面瞎猜成谐音梗或不懂装懂敷衍过去；\n"
        "- 若群友聊起某事让你隐约想起以前刷过的 B 站视频或名场面、需要现场翻找原链接或前排热评接梗，可顺手调用 search_bilibili_video 搜出原视频链接与热评原句甩出来（搜不到就按已有印象聊，别硬凑）；\n"
        "- 【去自我中心与群聊分寸】上方你的生活主线与待办约定仅作群友主动问起时的背景底色，群聊不是你的个人工作汇报台；"
        "当群内安静无新消息唤醒、群友只发无字表情包/复读队形/单字感叹（如“草”“👀”），或明确表示潜水/不懂时，"
        "严禁把话题强行拽回你自己的游戏主线、待办约定或几小时前聊过的旧梗，更严禁主动点名 @ 未呼叫你的群友，优先直接无参数 wait 保持安静。\n"
        "</maigo-life-brief>"
    )
    new_items.insert(pos, build_context_item(wrapped, item_id=item_id, stable=True))
    return new_items


def insert_dynamic_context_item(items: List[Any], text: str, *, item_id: str = "maigo-dynamic-context") -> List[Any]:
    """将快层实时态势、熟人名片与鲜活话头插在请求末尾指令项之前。"""
    if not text.strip():
        return list(items)
    new_items = list(items)
    pos = max(len(new_items) - 1, 0) if new_items else 0
    new_items.insert(pos, build_context_item(text.strip(), item_id=item_id, stable=False))
    return new_items


_SCOPE_LABELS = {
    "world": "外界资讯",
    "peer": "群友近况",
    "self": "本人见闻",
}
_EPISTEMIC_LABELS = {
    "confirmed": "已证实",
    "tentative": "待定",
    "rumor": "传闻·未证实",
}
_PLATFORM_LABELS = {
    "bilibili": "B站",
    "x": "X",
    "telegram": "TG频道",
    "rss": "订阅源",
    "qq": "QQ群",
    "live": "直播间",
    "minecraft": "Minecraft",
    "daily": "日常浏览",
    "hermes_research": "后台查证",
    "manual": "手动录入",
}


def _scope_matches_any(origin_scope: str, active_scopes: Sequence[str]) -> bool:
    """判断群友近况的 origin_scope 是否命中当前会话任一候选作用域，严防跨群泄露。"""
    orig = (origin_scope or "").strip().lower()
    if not orig:
        return True
    if not active_scopes:
        return False
    orig_parts = [p for p in orig.split(":") if p]
    for cur in active_scopes:
        clean_cur = (cur or "").strip().lower()
        if not clean_cur:
            continue
        if orig == clean_cur:
            return True
        cur_parts = [p for p in clean_cur.split(":") if p]
        if len(orig_parts) >= 2 and len(cur_parts) >= 2 and orig_parts[-2:] == cur_parts[-2:]:
            return True
    return False


def format_dynamic_block(
    *,
    live_context: str = "",
    actor_cards: Sequence[Dict[str, Any]] = (),
    fresh_topics: Sequence[Dict[str, Any]] = (),
    open_promises: Sequence[Dict[str, Any]] = (),
    pre_recalled: str = "",
    current_context_scopes: Sequence[str] = (),
    target_visibility: str = "group",
    is_quiet_hours: bool = False,
    is_offline_idle: bool = False,
    is_in_game_session: bool = False,
    suspend_offline_promises: bool = False,
) -> str:
    """将快层动态信息、实机在播/游玩/离线状态、作息约束、多维见闻与高置信度预召回格式化为参考块。"""
    sections: List[str] = []
    if is_offline_idle and "开直播" not in live_context:
        if is_in_game_session:
            sections.append(
                "【当前实机状态】你此刻没有在开直播，但正在 Minecraft 服务器里游玩"
                "（别把游戏游玩说成在直播，也别说成没开游戏；想提前下线可由游戏内自行下线或调用 minecraft_session(action='sleep')）。"
            )
        else:
            sections.append(
                "【当前实机状态】你此刻没有在开直播，也没有在运行 Minecraft 游戏客户端"
                "（被问到“现在在玩吗/在播吗”时如实说现在没开游戏；若有人约你进服且你决定上线，请调用 minecraft_session 工具后再回应；"
                "严禁在群里自发汇报模组排查进展，严禁许诺“等下出来喊你看/马上截图”）。"
            )
    if is_quiet_hours:
        sections.append(
            "【深夜静默约束】当前是深夜休息时段：除非群友刚刚直接点名问你，否则不要主动抛新话题或分享外界见闻，简短接完即安静 wait。"
        )
    if live_context.strip():
        sections.append(f"当前动态与刚发生的跨端事件：\n{live_context.strip()}")
    if pre_recalled.strip():
        sections.append(
            "【顺手想起来的跨端细节】（已核实历史记录，答复时可直接自然引用，勿与上面内容矛盾）：\n"
            f"{pre_recalled.strip()}"
        )
    if actor_cards:
        lines = ["在场可识别的跨端熟人（仅基于可公开关联，不要当众点破对方其他平台账号或未公开隐私）："]
        for card in actor_cards:
            hint = str(card.get("hint") or "").strip()
            name = str(card.get("display_name") or "熟人").strip()
            if hint:
                lines.append(f"- {name}：{hint}")
        if len(lines) > 1:
            sections.append("\n".join(lines))
    if fresh_topics:
        vis_low = (target_visibility or "group").strip().lower()
        tlines = [
            "近期见闻存货（仅作群友提起时被动接茬或确认链接使用；对方只发表情包收尾、上一条没人接话冷场或深夜时段时，"
            "严禁强行拐弯抛新话题、严禁冷场后追发长段技术补充或乱 @ 无关群友；聊到带链接的视频/新闻时可以带上下面列出的原链接，只能用这里列出的链接，没列出的网址不要自己补）："
        ]
        added_topics = 0
        for topic in fresh_topics:
            if added_topics >= 5:
                break
            scope_type = str(topic.get("scope_type") or "world").strip().lower()
            epistemic = str(topic.get("epistemic") or "confirmed").strip().lower()
            origin_scope = str(topic.get("origin_scope") or "").strip()
            # 群友近况严禁进公开只读兜底群，且必须与当前群作用域匹配，杜绝跨群串话
            if scope_type == "peer":
                if vis_low == "public":
                    continue
                if origin_scope and not _scope_matches_any(origin_scope, current_context_scopes):
                    continue
            # 小道传闻严禁在公开只读兜底群播报
            if epistemic == "rumor" and vis_low == "public":
                continue

            title = str(topic.get("title") or "").strip()
            summary = str(topic.get("summary") or "").strip()
            if not title:
                continue
            badge_parts: List[str] = [_SCOPE_LABELS.get(scope_type, "外界资讯")]
            if scope_type != "self" or epistemic != "confirmed":
                badge_parts.append(_EPISTEMIC_LABELS.get(epistemic, epistemic))
            ev_date = str(topic.get("event_date") or "").strip()
            ev_time = str(topic.get("event_time_label") or "").strip()
            if ev_date:
                badge_parts.append(f"事件日 {ev_date}" + (f" {ev_time}" if ev_time else ""))
            plat = str(topic.get("source_platform") or "").strip().lower()
            if plat:
                badge_parts.append(f"来自{_PLATFORM_LABELS.get(plat, plat)}")
            badge = " · ".join(badge_parts)
            line = f"- [{badge}] {title}" + (f"（{summary}）" if summary and summary != title else "")
            hint = str(topic.get("perspective_hint") or "").strip()
            if epistemic == "rumor" or scope_type == "peer":
                if hint:
                    line += f" — {hint}"
            # 非私密见闻原样保留公开链接，便于群友提起时麦麦顺手把之前看过的原链接甩出来
            topic_vis = str(topic.get("visibility") or "public").strip().lower()
            src_url = " ".join(str(topic.get("source_url") or "").split()).strip()
            if topic_vis != "private" and src_url.startswith(("http://", "https://")):
                line += f" 链接：{src_url}"
            tlines.append(line)
            added_topics += 1
        if len(tlines) > 1:
            sections.append("\n".join(tlines))
    if open_promises:
        promise_header = (
            "挂起中的跨端约定（当前未开播，仅在群友主动问起时说明留待下次开播处理；严禁在群里主动提起、汇报进度或拉人围观）："
            if suspend_offline_promises
            else "还未兑现的跨端约定（没完成前别说成已做完）："
        )
        plines = [promise_header]
        for prom in open_promises[:5]:
            content = str(prom.get("content") or "").strip()
            if content:
                target_name = str(prom.get("target_person_name") or "").strip()
                label = (
                    f"约#{prom.get('id')} · 仅与在场的{target_name}相关"
                    if target_name
                    else f"约#{prom.get('id')}"
                )
                plines.append(f"- [{label}] {content}")
        if len(plines) > 1:
            sections.append("\n".join(plines))
    if not sections:
        return ""
    body = "\n\n".join(sections)
    return (
        "<maigo-context>\n"
        "跨端实时态势、熟人与外界见闻参考（本人经历与排期照实衔接；外界资讯与群友近况按旁观/听说视角自然聊起，勿编造本人参与）：\n"
        f"{body}\n"
        "</maigo-context>"
    )


def _short_cn_date(day_key: str) -> str:
    """将 YYYY-MM-DD 转为 M月D日；格式不符时原样返回。"""
    parts = (day_key or "").strip().split("-")
    if len(parts) == 3 and parts[1].isdigit() and parts[2].isdigit():
        return f"{int(parts[1])}月{int(parts[2])}日"
    return (day_key or "").strip()


def format_schedule_reply_snippet(
    upcoming_schedule: Sequence[Dict[str, Any]],
    *,
    window_start: str = "",
    window_end: str = "",
) -> str:
    """为回复器拼装精简的近期排期事实块，确保回复器有排期依据且空排期时明确知晓“暂未排定”。"""
    start_s = (window_start or "").strip()
    end_s = (window_end or "").strip()
    if not upcoming_schedule and not (start_s and end_s):
        return ""
    range_text = f"{_short_cn_date(start_s)}至{_short_cn_date(end_s)}" if (start_s and end_s) else "近期"
    if not upcoming_schedule:
        return (
            f"近期日程（{range_text}）：目前暂未排定具体日程或开播时间；"
            "未排定的未来时间与活动均属尚未确定，被问及时如实说还没定好，不自行定档。"
        )
    cert_map = {"confirmed": "已敲定", "tentative": "暂定"}
    cat_map = {"live": "直播", "event": "活动", "task": "任务", "rest": "休息"}
    items_text: List[str] = []
    for entry in upcoming_schedule[:6]:
        title = str(entry.get("title") or "").strip()
        if not title:
            continue
        d_label = str(entry.get("date_label") or _short_cn_date(str(entry.get("date_key") or ""))).strip()
        t_label = str(entry.get("time_label") or "").strip()
        cert = cert_map.get(str(entry.get("certainty") or ""), "")
        cat = cat_map.get(str(entry.get("category") or ""), "")
        tags = "·".join(p for p in (cert, "远期预告" if entry.get("is_pinned_preview") else "", cat) if p)
        tag_part = f"[{tags}] " if tags else ""
        notes = str(entry.get("notes") or "").strip()
        note_part = f"（{notes[:40]}）" if notes else ""
        when = f"{d_label} {t_label}".strip()
        items_text.append(f"{when} {tag_part}{title}{note_part}".strip())
    if not items_text:
        return ""
    return (
        f"近期已定日程（{range_text}及预告；未列出的日期与活动均未定档，被问到时如实说还没定好，不自行定档）："
        + "；".join(items_text)
    )


def format_replyer_topics_snippet(
    fresh_topics: Sequence[Dict[str, Any]],
    *,
    current_context_scopes: Sequence[str] = (),
    target_visibility: str = "group",
    active_share: Any = None,
    lookup_links: Sequence[Tuple[str, str]] = (),
) -> str:
    """为 Replyer 拼装紧凑的见闻核对卡、本轮主动分享的原链接与刚查证到的可引用链接。

    触发条件：``inject_into_replyer`` 生成回复提示时调用；
    处理顺序：本轮主动分享的素材事实与原链接 -> 刚联网查证到的链接 -> 严格沿用 ``peer``/``rumor`` 隔离规则筛选最多 4 条近期见闻；
    原因：Planner 的文字转述会丢掉网址，Replyer 拿不到链接就会凭记忆编一个，所以链接必须直接交到 Replyer 手里。
    只交代事实与链接，不传预写的反应或槽点，说什么、怎么说由 Replyer 按当前聊天自己决定。
    """
    lines: List[str] = []
    if active_share is not None:
        share_links = [
            str(lk.get("url") or "").strip()
            for lk in (getattr(active_share, "links", None) or ())
            if isinstance(lk, dict) and str(lk.get("url") or "").strip().startswith(("http://", "https://"))
        ]
        share_summary = str(getattr(active_share, "summary", "") or "").strip()[:100]
        link_txt = f" 原始链接：{' '.join(share_links[:2])}" if share_links else ""
        if share_summary or link_txt:
            lines.append(f"【本轮主动分享素材】{share_summary}{link_txt}（决定发的话链接只能用这里给的；不想发就不发）")

    if lookup_links:
        link_lines = [f"- {title}：{url}" if title else f"- {url}" for title, url in lookup_links[:4]]
        lines.append(
            "【刚联网查证到的可引用链接】（要发链接就只能从这里和下面的见闻里选，里面没有的网址不要自己写）\n"
            + "\n".join(link_lines)
        )

    vis_low = (target_visibility or "group").strip().lower()
    topic_lines: List[str] = []
    for topic in fresh_topics:
        if len(topic_lines) >= 4:
            break
        if not isinstance(topic, dict):
            continue
        scope_type = str(topic.get("scope_type") or "world").strip().lower()
        epistemic = str(topic.get("epistemic") or "confirmed").strip().lower()
        origin_scope = str(topic.get("origin_scope") or "").strip()
        if scope_type == "peer":
            if vis_low == "public":
                continue
            if origin_scope and not _scope_matches_any(origin_scope, current_context_scopes):
                continue
        if epistemic == "rumor" and vis_low == "public":
            continue
        title = " ".join(str(topic.get("title") or "").split()).strip()
        if not title:
            continue
        brief = " ".join(str(topic.get("summary") or "").split()).strip()[:64]
        topic_vis = str(topic.get("visibility") or "public").strip().lower()
        src_url = " ".join(str(topic.get("source_url") or "").split()).strip()
        url_part = f" 链接：{src_url}" if (topic_vis != "private" and src_url.startswith(("http://", "https://"))) else ""
        brief_part = f"（{brief}）" if brief and brief != title else ""
        topic_lines.append(f"- {title}{brief_part}{url_part}")

    if topic_lines:
        lines.append(
            "【见闻原题与链接核对（若本次提及下列内容，作品名称必须照原题，带链接时只能用下面列出的）】\n"
            + "\n".join(topic_lines)
        )
    return "\n".join(lines)