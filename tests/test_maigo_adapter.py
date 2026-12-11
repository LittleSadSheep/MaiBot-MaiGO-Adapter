"""MaiBot-MaiGO-Adapter 完整行为与真实 HTTP 联调测试。"""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import sqlite3
import threading
from typing import Any, Dict, List
from urllib.parse import parse_qs, urlparse

from tests.fake_host import (
    NOTIFY_GROUP_ID,
    NOTIFY_STREAM_ID,
    NON_WHITELIST_GROUP_ID,
    NON_WHITELIST_STREAM_ID,
    PRIVATE_STREAM_ID,
    WHITELIST_GROUP_ID,
    WHITELIST_GROUP_NAME,
    WHITELIST_STREAM_ID,
    FakeHost,
    ManualClock,
    load_plugin_module,
)

plugin_mod = load_plugin_module()
MaiGOAdapterConfig = plugin_mod.MaiGOAdapterConfig


class _StubMaiGOClient:
    """可注入预设视图与离线故障的 MaiGOClient 替身。"""

    def __init__(self) -> None:
        self.posted_batches: List[List[Dict[str, Any]]] = []
        self.context_requests: List[Dict[str, Any]] = []
        self.recall_calls: List[Dict[str, Any]] = []
        self.relay_calls: List[Dict[str, Any]] = []
        self.patch_calls: List[Dict[str, Any]] = []
        self.command_calls: List[Dict[str, Any]] = []
        self.command_response: Dict[str, Any] = {
            "ok": True,
            "command_id": "cmd-mc-1",
            "target_branch": "maicraft",
            "source_branch": "maibot",
            "action": "wake",
            "status": "completed",
            "outcome": "woken",
            "message": "已上线进入 Minecraft 服务器。",
        }
        self.media_blobs: Dict[str, bytes] = {}
        self.relay_response: Dict[str, Any] = {
            "ok": True,
            "live": True,
            "queued": True,
            "checkout_id": "chk-live-1",
            "signal": {"id": 42, "status": "pending"},
        }
        self.fail_network = False
        self.context_by_vis: Dict[str, Dict[str, Any]] = {
            "public": {
                "brief_etag": "etag-pub1",
                "stable_brief": "【麦麦今天的经历】\n- 昨晚直播在 MC 建了海边灯塔。",
                "live_context": "你刚刚结束了bilibili直播《海边灯塔》。",
                "actor_cards": [],
                "fresh_topics": [],
                "open_promises": [
                    {
                        "id": 9,
                        "anchor_type": "promise",
                        "content": "下次直播补齐灯塔台阶",
                        "status": "open",
                        "source_branch": "amaidesu",
                    }
                ],
                "active_sessions": [],
            },
            "group": {
                "brief_etag": "etag-g1",
                "stable_brief": "【麦麦今天的经历】\n- 下午：在B站刷到手工粘土视频。",
                "live_context": "今晚准备测试跨端直播记忆。",
                "actor_cards": [
                    {
                        "person_id": 1,
                        "display_name": "老熟人甲",
                        "hint": "老熟人甲：刚刚在B站视频评论区见过。",
                        "platforms": ["qq", "bilibili"],
                    }
                ],
                "fresh_topics": [
                    {
                        "id": 11,
                        "title": "粘土手工视频",
                        "summary": "下午留过评的粘土手艺",
                        "reaction": "觉得挺有趣的",
                        "source_branch": "bilibili_ops",
                        "consumed_branches": [],
                        "transition_hint": "",
                    }
                ],
                "open_promises": [
                    {
                        "id": 3,
                        "anchor_type": "promise",
                        "content": "今晚在 MC 建一座新灯塔",
                        "status": "open",
                        "source_branch": "maibot",
                    }
                ],
                "active_sessions": [],
            },
            "private": {
                "brief_etag": "etag-p1",
                "stable_brief": "【私密经历】\n- 私下说过不想公开的小事。",
                "live_context": "",
                "actor_cards": [],
                "fresh_topics": [],
                "open_promises": [],
                "active_sessions": [],
            },
        }
        self.recall_reply = "今日下午刷过手工粘土视频，昨晚也聊过新灯塔计划。"

    async def post_events(self, events: List[Dict[str, Any]]) -> Dict[str, Any]:
        if self.fail_network:
            raise plugin_mod.MaiGOClientError("network down")
        self.posted_batches.append(list(events))
        return {"ok": True, "accepted": len(events), "deduplicated": 0}

    async def post_sighting(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        if self.fail_network:
            raise plugin_mod.MaiGOClientError("network down")
        return {"ok": True, "deduplicated": False, "topic_id": 901, "payload": payload}

    async def get_context(
        self,
        *,
        branch_id: str,
        target_visibility: str,
        if_brief_etag: str = "",
        active_actors: str = "",
        save_id: str = "",
        include_topics: bool = True,
        context_scope: str = "",
    ) -> Dict[str, Any]:
        if self.fail_network:
            raise plugin_mod.MaiGOClientError("network down")
        self.context_requests.append(
            {
                "branch_id": branch_id,
                "target_visibility": target_visibility,
                "if_brief_etag": if_brief_etag,
                "active_actors": active_actors,
                "save_id": save_id,
                "include_topics": include_topics,
                "context_scope": context_scope,
            }
        )
        base = dict(self.context_by_vis[target_visibility])
        if if_brief_etag and if_brief_etag == base.get("brief_etag"):
            base["stable_unchanged"] = True
            base["stable_brief"] = None
        else:
            base["stable_unchanged"] = False
        return base

    async def consume_topic(self, topic_id: int, *, branch_id: str) -> Dict[str, Any]:
        return {"ok": True, "topic_id": topic_id, "branch_id": branch_id}

    async def recall_life(
        self,
        *,
        query: str = "",
        days: int = 30,
        limit: int = 5,
        target_visibility: str = "public",
        branch_id: str = "",
        high_confidence_only: bool = False,
        time_range: str = "",
        source: str = "",
        context_scope: str = "",
        timeout_ms: int | None = None,
    ) -> str:
        if self.fail_network:
            raise plugin_mod.MaiGOClientError("network down")
        self.recall_calls.append(
            {
                "query": query,
                "days": days,
                "limit": limit,
                "target_visibility": target_visibility,
                "branch_id": branch_id,
                "high_confidence_only": high_confidence_only,
                "time_range": time_range,
                "source": source,
                "context_scope": context_scope,
                "timeout_ms": timeout_ms,
            }
        )
        return self.recall_reply

    async def relay_signal(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        if self.fail_network:
            raise plugin_mod.MaiGOClientError("network down")
        self.relay_calls.append(dict(payload))
        return dict(self.relay_response)

    async def patch_signal(self, checkout_id: str, signal_id: int, payload: Dict[str, Any]) -> Dict[str, Any]:
        if self.fail_network:
            raise plugin_mod.MaiGOClientError("network down")
        self.patch_calls.append({"checkout_id": checkout_id, "signal_id": signal_id, "payload": dict(payload)})
        return {"id": signal_id, "checkout_id": checkout_id, **payload}

    async def download_media(self, media_id: str) -> bytes:
        if self.fail_network:
            raise plugin_mod.MaiGOClientError("network down")
        if media_id not in self.media_blobs:
            raise plugin_mod.MaiGOClientError(f"missing media {media_id}")
        return self.media_blobs[media_id]

    async def dispatch_branch_command(
        self,
        target_branch: str,
        payload: Dict[str, Any],
        *,
        timeout_ms: int | None = None,
    ) -> Dict[str, Any]:
        if self.fail_network:
            raise plugin_mod.MaiGOClientError("network down")
        self.command_calls.append(
            {
                "target_branch": target_branch,
                "payload": dict(payload),
                "timeout_ms": timeout_ms,
            }
        )
        return dict(self.command_response)

    async def close(self) -> None:
        return None


def _make_config(
    *,
    group_ids: List[str] | None = None,
    notify_groups: List[str] | None = None,
    delay_ms: int = 300_000,
    sync_private: bool = True,
    public_fallback_groups: bool = True,
    server_url: str = "http://127.0.0.1:8768",
    token: str = "",
) -> Any:
    return MaiGOAdapterConfig.model_validate(
        {
            "plugin": {"enabled": True},
            "server": {"url": server_url, "token": token, "branch_id": "maibot"},
            "scope": {
                "platform": "qq",
                "group_ids": [WHITELIST_GROUP_ID] if group_ids is None else group_ids,
                "public_fallback_groups": public_fallback_groups,
                "sync_private": sync_private,
            },
            "injection": {
                "inject_planner": True,
                "inject_replyer": True,
                "include_actor_cards": True,
                "include_topics": True,
            },
            "go_live": {
                "group_ids": [] if notify_groups is None else notify_groups,
                "delay_ms": delay_ms,
                "stale_after_ms": 180_000,
            },
        }
    )


def _inbound_msg(
    *,
    session_id: str,
    user_id: str,
    nickname: str,
    text: str,
    group_id: str | None = None,
    group_name: str = WHITELIST_GROUP_NAME,
) -> Dict[str, Any]:
    msg_info: Dict[str, Any] = {"user_info": {"user_id": user_id, "user_nickname": nickname, "user_cardname": nickname}}
    if group_id is not None:
        msg_info["group_info"] = {"group_id": group_id, "group_name": group_name}
    return {
        "message_id": f"in-{session_id}-{user_id}",
        "platform": "qq",
        "session_id": session_id,
        "processed_plain_text": text,
        "message_info": msg_info,
    }


def _outbound_msg(*, session_id: str, message_id: str, text: str, is_notify: bool = False) -> Dict[str, Any]:
    return {
        "message_id": message_id,
        "platform": "qq",
        "session_id": session_id,
        "processed_plain_text": text,
        "is_notify": is_notify,
        "message_info": {"user_info": {"user_id": "bot", "user_nickname": "麦麦"}},
    }


async def test_inbound_tracking_and_outbound_visibility_reporting() -> None:
    host = FakeHost()
    clock = ManualClock()
    client = _StubMaiGOClient()
    plugin = plugin_mod.MaiGOAdapterPlugin(client_factory=lambda _cfg: client, clock_ms=clock, start_background=False)
    plugin._ctx = host.make_context()
    plugin._plugin_config_instance = _make_config()
    await plugin.on_load()

    try:
        # 1. 白名单群聊：入站记录发言人，出站 sent=True 按 visibility="group" 上报
        await plugin.track_inbound_message(
            message=_inbound_msg(
                session_id=WHITELIST_STREAM_ID,
                user_id="10001",
                nickname="老熟人甲",
                text="你下午是不是刷了个手工视频",
                group_id=WHITELIST_GROUP_ID,
            )
        )
        await plugin.report_outbound_speech(
            sent=True,
            message=_outbound_msg(
                session_id=WHITELIST_STREAM_ID,
                message_id="out-g1",
                text="对呀！那个粘土甲鱼眼神特别呆滞哈哈哈，晚上直播咱去建个灯塔！",
            ),
        )
        await plugin.flush_pending_tasks()

        # 2. 私聊窗口：入站无 group_info，出站按 visibility="private" 上报
        await plugin.track_inbound_message(
            message=_inbound_msg(
                session_id=PRIVATE_STREAM_ID,
                user_id="10001",
                nickname="老熟人甲",
                text="今天工作好累想悄悄吐槽两句",
                group_id=None,
            )
        )
        await plugin.report_outbound_speech(
            sent=True,
            message=_outbound_msg(
                session_id=PRIVATE_STREAM_ID,
                message_id="out-p1",
                text="辛苦啦，偷偷摸摸头，下播再陪你慢慢说。",
            ),
        )
        await plugin.flush_pending_tasks()

        # 3. 非白名单群聊以及 sent=False 均不上报
        await plugin.track_inbound_message(
            message=_inbound_msg(
                session_id=NON_WHITELIST_STREAM_ID,
                user_id="20005",
                nickname="路人乙",
                text="其他群消息",
                group_id=NON_WHITELIST_GROUP_ID,
                group_name="其他群",
            )
        )
        await plugin.report_outbound_speech(
            sent=True,
            message=_outbound_msg(session_id=NON_WHITELIST_STREAM_ID, message_id="out-x1", text="不应上报"),
        )
        await plugin.report_outbound_speech(
            sent=False,
            message=_outbound_msg(session_id=WHITELIST_STREAM_ID, message_id="out-fail", text="发送失败不上报"),
        )
        await plugin.flush_pending_tasks()

        assert len(client.posted_batches) == 2
        g_evt = client.posted_batches[0][0]
        assert g_evt["visibility"] == "group" and g_evt["actor_role"] == "self"
        assert g_evt["actors"][0]["external_id"] == "10001"
        assert "灯塔" in g_evt["verbatim"]

        p_evt = client.posted_batches[1][0]
        assert p_evt["visibility"] == "private" and p_evt["actor_role"] == "self"
        assert "悄悄" in p_evt["summary"] or "摸摸头" in p_evt["verbatim"]
    finally:
        await plugin.on_unload()


async def test_planner_two_layer_injection_replyer_and_non_whitelist_isolation() -> None:
    host = FakeHost()
    clock = ManualClock()
    client = _StubMaiGOClient()
    plugin = plugin_mod.MaiGOAdapterPlugin(client_factory=lambda _cfg: client, clock_ms=clock, start_background=False)
    plugin._ctx = host.make_context()
    plugin._plugin_config_instance = _make_config()
    await plugin.on_load()

    try:
        await plugin.track_inbound_message(
            message=_inbound_msg(
                session_id=WHITELIST_STREAM_ID,
                user_id="10001",
                nickname="老熟人甲",
                text="刚来群里看看",
                group_id=WHITELIST_GROUP_ID,
            )
        )
        items = [
            {"item_type": "SystemMessageItem", "parts": [{"type": "text", "text": "系统人设"}]},
            {"item_type": "UserMessageItem", "parts": [{"type": "text", "text": "老熟人甲: 刚来群里看看"}]},
            {"item_type": "UserMessageItem", "parts": [{"type": "text", "text": "当前时刻指令"}]},
        ]
        res = await plugin.inject_into_planner(session_id=WHITELIST_STREAM_ID, items=items, item_schema_version=1)
        new_items = res["modified_kwargs"]["items"]
        # 慢层插在 SystemMessageItem 之后（下标 1），动态层插在末尾指令项之前（下标 -2）
        assert len(new_items) == 5
        assert "<maigo-life-brief>" in new_items[1]["parts"][0]["text"]
        assert "手工粘土视频" in new_items[1]["parts"][0]["text"]
        assert "私下说过不想公开的小事" not in new_items[1]["parts"][0]["text"]

        dynamic_text = new_items[-2]["parts"][0]["text"]
        assert "<maigo-context>" in dynamic_text
        assert "老熟人甲" in dynamic_text
        assert "新灯塔" in dynamic_text
        assert new_items[-1]["parts"][0]["text"] == "当前时刻指令"

        # 确认调用参数携带 active_actors="qq:10001"，第二次命中 if_brief_etag 缓存
        assert client.context_requests[0]["active_actors"] == "qq:10001"
        res2 = await plugin.inject_into_planner(session_id=WHITELIST_STREAM_ID, items=items, item_schema_version=1)
        assert client.context_requests[1]["if_brief_etag"] == "etag-g1"
        assert "手工粘土视频" in res2["modified_kwargs"]["items"][1]["parts"][0]["text"]

        # 协议版本不符安全跳过
        bad_ver = await plugin.inject_into_planner(session_id=WHITELIST_STREAM_ID, items=items, item_schema_version=99)
        assert bad_ver == {"action": "continue"}

        # 未知会话（无入站记录）不注入
        unknown_res = await plugin.inject_into_planner(
            session_id=NON_WHITELIST_STREAM_ID, items=items, item_schema_version=1
        )
        assert unknown_res == {"action": "continue"}

        # 非白名单群入站后：默认只读注入 public 公开直播背景（不传熟人名片、不含 group/private 内容、绝不上报发言）
        await plugin.track_inbound_message(
            message=_inbound_msg(
                session_id=NON_WHITELIST_STREAM_ID,
                user_id="20005",
                nickname="路人乙",
                text="刚进群打个招呼",
                group_id=NON_WHITELIST_GROUP_ID,
                group_name="其他交流群",
            )
        )
        non_wl_pub = await plugin.inject_into_planner(
            session_id=NON_WHITELIST_STREAM_ID, items=items, item_schema_version=1
        )
        pub_items = non_wl_pub["modified_kwargs"]["items"]
        assert "海边灯塔" in pub_items[1]["parts"][0]["text"]
        assert "手工粘土视频" not in pub_items[1]["parts"][0]["text"]
        assert "私下说过不想公开的小事" not in pub_items[1]["parts"][0]["text"]
        assert client.context_requests[-1]["target_visibility"] == "public"
        assert client.context_requests[-1]["active_actors"] == ""

        # 非白名单群 replyer 未开播时仅注入公开动态、不灌输挂起约定，但出站发言严格不上报
        rep_pub = await plugin.inject_into_replyer(session_id=NON_WHITELIST_STREAM_ID, extra_prompt="")
        assert "你刚刚结束了bilibili直播《海边灯塔》" in rep_pub["modified_kwargs"]["extra_prompt"]
        assert "下次直播补齐灯塔台阶" not in rep_pub["modified_kwargs"]["extra_prompt"]
        assert "今晚在 MC 建一座新灯塔" not in rep_pub["modified_kwargs"]["extra_prompt"]
        await plugin.report_outbound_speech(
            sent=True,
            message=_outbound_msg(session_id=NON_WHITELIST_STREAM_ID, message_id="out-pub-only", text="非白名单群回复"),
        )
        await plugin.flush_pending_tasks()
        assert client.posted_batches == []

        # 关闭 public_fallback_groups 后，非白名单群恢复完全不注入
        plugin._plugin_config_instance = _make_config(public_fallback_groups=False)
        await plugin.on_config_update("self", {}, "0.1.0")
        non_wl_off = await plugin.inject_into_planner(
            session_id=NON_WHITELIST_STREAM_ID, items=items, item_schema_version=1
        )
        assert non_wl_off == {"action": "continue"}
        plugin._plugin_config_instance = _make_config(public_fallback_groups=True)
        await plugin.on_config_update("self", {}, "0.1.0")
        # 配置重载后重新追踪白名单会话再测 replyer 与离线降级
        await plugin.track_inbound_message(
            message=_inbound_msg(
                session_id=WHITELIST_STREAM_ID,
                user_id="10001",
                nickname="老熟人甲",
                text="刚来群里看看",
                group_id=WHITELIST_GROUP_ID,
            )
        )

        # 回复前置勾子保留现有 extra_prompt 并追加（未开播群聊不塞待办约定，避免冷场汇报）
        rep = await plugin.inject_into_replyer(session_id=WHITELIST_STREAM_ID, extra_prompt="保持俏皮语气")
        combined = rep["modified_kwargs"]["extra_prompt"]
        assert combined.startswith("保持俏皮语气") and "<maigo-reply-context>" in combined
        assert "今晚准备测试跨端直播记忆" in combined
        assert "今晚在 MC 建一座新灯塔" not in combined

        # 离线场景退回本地已持久化缓存继续可用，绝不抛异常
        client.fail_network = True
        offline_res = await plugin.inject_into_planner(
            session_id=WHITELIST_STREAM_ID, items=items, item_schema_version=1
        )
        assert "手工粘土视频" in offline_res["modified_kwargs"]["items"][1]["parts"][0]["text"]
    finally:
        await plugin.on_unload()


async def test_go_live_delay_announcement_and_persistence() -> None:
    host = FakeHost()
    clock = ManualClock(start_ms=10_000_000)
    client = _StubMaiGOClient()
    plugin = plugin_mod.MaiGOAdapterPlugin(client_factory=lambda _cfg: client, clock_ms=clock, start_background=False)
    plugin._ctx = host.make_context()
    plugin._plugin_config_instance = _make_config(notify_groups=[NOTIFY_GROUP_ID], delay_ms=300_000)
    await plugin.on_load()

    try:
        # 刚开播 60 秒（未满 5 分钟延迟门槛），不喊人
        client.context_by_vis["group"]["active_sessions"] = [
            {
                "checkout_id": "chk-live-7",
                "branch_id": "amaidesu",
                "external_session_id": "7",
                "title": "沿海造灯塔",
                "platform": "bilibili",
                "room_id": "9001",
                "segment_title": "闲聊开场",
                "started_at_ms": 10_000_000,
                "last_heartbeat_ms": 10_060_000,
            }
        ]
        clock.advance(60_000)
        await plugin.refresh_once()
        assert host.trigger_calls == []

        # 推进到 310 秒并刷新最新心跳，达标触发一次喊人
        clock.advance(250_000)
        client.context_by_vis["group"]["active_sessions"][0]["last_heartbeat_ms"] = clock.now_ms
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1
        call = host.trigger_calls[0]
        assert call["stream_id"] == NOTIFY_STREAM_ID
        assert "https://live.bilibili.com/9001" in call["intent"]

        # 重启插件实例再刷同一场次，因 go_live_announced.json 落盘，不会重复喊人
        await plugin.on_unload()
        plugin2 = plugin_mod.MaiGOAdapterPlugin(
            client_factory=lambda _cfg: client, clock_ms=clock, start_background=False
        )
        plugin2._ctx = host.make_context()
        plugin2._plugin_config_instance = _make_config(notify_groups=[NOTIFY_GROUP_ID], delay_ms=300_000)
        await plugin2.on_load()
        await plugin2.refresh_once()
        assert len(host.trigger_calls) == 1
        await plugin2.on_unload()
    finally:
        await plugin.on_unload()


async def test_go_live_counts_from_show_start_across_session_handover() -> None:
    """同一场直播中途换会话时，稳定时长从这一场的真正开播时刻算起，且同一场只喊一次。"""
    host = FakeHost()
    clock = ManualClock(start_ms=10_000_000)
    client = _StubMaiGOClient()
    plugin = plugin_mod.MaiGOAdapterPlugin(client_factory=lambda _cfg: client, clock_ms=clock, start_background=False)
    plugin._ctx = host.make_context()
    plugin._plugin_config_instance = _make_config(notify_groups=[NOTIFY_GROUP_ID], delay_ms=300_000)
    await plugin.on_load()

    def _session(checkout_id: str, started_ms: int, *, title: str = "沿海造灯塔") -> Dict[str, Any]:
        return {
            "checkout_id": checkout_id,
            "branch_id": "amaidesu",
            "title": title,
            "platform": "bilibili",
            "room_id": "9001",
            "started_at_ms": started_ms,
            "last_heartbeat_ms": clock.now_ms,
        }

    try:
        # 第一个会话播了 2 分 50 秒：不到 5 分钟，不喊人
        client.context_by_vis["group"]["active_sessions"] = [_session("chk-A", 10_000_000)]
        clock.advance(60_000)
        await plugin.refresh_once()
        clock.advance(110_000)
        client.context_by_vis["group"]["active_sessions"] = [_session("chk-A", 10_000_000)]
        await plugin.refresh_once()
        assert host.trigger_calls == []

        # 主播端换成第二个会话（同一场直播、紧接着开始）：这一场已播 3 分 20 秒，仍不喊人
        client.context_by_vis["group"]["active_sessions"] = [_session("chk-B", 10_170_000)]
        clock.advance(30_000)
        await plugin.refresh_once()
        assert host.trigger_calls == []

        # 这一场总共播满 5 分钟（第二个会话才播了 2 分多）就应该喊人，而不是等第二个会话自己满 5 分钟
        clock.advance(100_000)
        client.context_by_vis["group"]["active_sessions"] = [_session("chk-B", 10_170_000)]
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1

        # 又换成第三个会话：同一场不重复喊
        clock.advance(60_000)
        client.context_by_vis["group"]["active_sessions"] = [_session("chk-C", clock.now_ms - 5_000)]
        await plugin.refresh_once()
        clock.advance(400_000)
        client.context_by_vis["group"]["active_sessions"] = [_session("chk-C", 10_000_000 + 360_000 - 5_000)]
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1

        # 隔了很久之后同名的新一场：不能沿用旧场的起点，要从自己开播算起
        clock.advance(30 * 60_000)
        new_start = clock.now_ms
        client.context_by_vis["group"]["active_sessions"] = [_session("chk-D", new_start)]
        clock.advance(120_000)
        client.context_by_vis["group"]["active_sessions"] = [_session("chk-D", new_start)]
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1

        # 新一场自己播满 5 分钟之后，会照常再喊一次
        clock.advance(200_000)
        client.context_by_vis["group"]["active_sessions"] = [_session("chk-D", new_start)]
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 2
    finally:
        await plugin.on_unload()


async def test_go_live_announces_at_prelive_and_does_not_repeat_on_live() -> None:
    """候场倒计时阶段短确认即可喊人，转正式直播后同一场次不再喊第二遍。"""
    host = FakeHost()
    clock = ManualClock(start_ms=20_000_000)
    client = _StubMaiGOClient()
    plugin = plugin_mod.MaiGOAdapterPlugin(client_factory=lambda _cfg: client, clock_ms=clock, start_background=False)
    plugin._ctx = host.make_context()
    plugin._plugin_config_instance = _make_config(notify_groups=[NOTIFY_GROUP_ID], delay_ms=300_000)
    await plugin.on_load()

    try:
        client.context_by_vis["group"]["active_sessions"] = [
            {
                "checkout_id": "chk-prelive-9",
                "branch_id": "amaidesu",
                "external_session_id": "prelive-20",
                "title": "周末晚间杂谈",
                "platform": "bilibili",
                "room_id": "9001",
                "segment_title": "",
                "started_at_ms": 20_000_000,
                "last_heartbeat_ms": 20_000_000,
                "phase": "prelive",
                "countdown_ends_at_ms": 20_000_000 + 300_000,
                "stream_url": "https://live.bilibili.com/12345678",
            }
        ]
        # 候场只等极短确认窗口（默认 5 秒），不必等满 5 分钟
        clock.advance(10_000)
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1
        call = host.trigger_calls[0]
        assert "准备开播" in call["intent"]
        assert "https://live.bilibili.com/12345678" in call["intent"]

        # 倒计时结束转正式直播：同一 checkout_id 已喊过，不得重复喊人
        clock.advance(290_000)
        session = client.context_by_vis["group"]["active_sessions"][0]
        session["phase"] = "live"
        session["last_heartbeat_ms"] = clock.now_ms
        session["countdown_ends_at_ms"] = None
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1
    finally:
        await plugin.on_unload()


async def test_go_live_skips_maintenance_and_resets_timer_if_prelive_skipped_early() -> None:
    """维护阶段不触发开播喊人；候场未及确认即转正式开播时，从正式开播时刻重新算满 delay_ms。"""
    host = FakeHost()
    clock = ManualClock(start_ms=30_000_000)
    client = _StubMaiGOClient()
    plugin = plugin_mod.MaiGOAdapterPlugin(client_factory=lambda _cfg: client, clock_ms=clock, start_background=False)
    plugin._ctx = host.make_context()
    plugin._plugin_config_instance = _make_config(notify_groups=[NOTIFY_GROUP_ID], delay_ms=300_000)
    await plugin.on_load()

    try:
        # 1. 处于维护态（即便已开播超过 5 分钟）不得发开播喊人
        client.context_by_vis["group"]["active_sessions"] = [
            {
                "checkout_id": "chk-maint-1",
                "branch_id": "amaidesu",
                "external_session_id": "99",
                "title": "维护场",
                "platform": "bilibili",
                "room_id": "9002",
                "started_at_ms": 30_000_000 - 400_000,
                "last_heartbeat_ms": 30_000_000,
                "phase": "maintenance",
            }
        ]
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 0

        # 2. 候场只等 2 秒（未满 5 秒确认窗口）即手动转正式开播，并把 started_at_ms 更新为正式时刻
        client.context_by_vis["group"]["active_sessions"] = [
            {
                "checkout_id": "chk-early-live",
                "branch_id": "amaidesu",
                "external_session_id": "prelive-30",
                "title": "早开场",
                "platform": "bilibili",
                "room_id": "9003",
                "started_at_ms": clock.now_ms,
                "last_heartbeat_ms": clock.now_ms,
                "phase": "prelive",
            }
        ]
        clock.advance(2_000)
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 0

        live_start = clock.now_ms
        session = client.context_by_vis["group"]["active_sessions"][0]
        session["phase"] = "live"
        session["external_session_id"] = "100"
        session["started_at_ms"] = live_start
        session["last_heartbeat_ms"] = live_start
        # 正式开播刚过去 299 秒（虽加上候场 2 秒超过 300 秒，但正式阶段未满 300 秒）：不喊
        clock.advance(299_000)
        session["last_heartbeat_ms"] = clock.now_ms
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 0

        # 再过 1 秒正式播满 300 秒：此刻才喊
        clock.advance(1_000)
        session["last_heartbeat_ms"] = clock.now_ms
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1
    finally:
        await plugin.on_unload()


async def test_recall_life_tool_and_real_http_loopback_server() -> None:
    # 1. 先起一个轻量标准库环回 HTTP 服务器验证 HttpMaiGOClient 真实鉴权与 JSON 通信
    server_hits: List[str] = []

    class _LoopbackHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _write_json(self, status: int, payload: Dict[str, Any]) -> None:
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_POST(self) -> None:
            auth = self.headers.get("Authorization", "")
            if auth != "Bearer real-tok":
                self._write_json(401, {"detail": "bad token"})
                return
            length = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(length).decode("utf-8")) if length > 0 else {}
            parsed = urlparse(self.path)
            server_hits.append(f"POST:{parsed.path}")
            if parsed.path == "/api/v1/board/messages":
                assert isinstance(body.get("occurred_at_ms"), int)
                assert body.get("actor_role") == "system"
                self._write_json(200, {"ok": True, "message_id": 77, "event_id": 88, "deduplicated": False})
                return
            self._write_json(404, {"detail": "not found"})

        def do_GET(self) -> None:
            auth = self.headers.get("Authorization", "")
            if auth != "Bearer real-tok":
                self._write_json(401, {"detail": "bad token"})
                return
            parsed = urlparse(self.path)
            qs = parse_qs(parsed.query)
            if parsed.path == "/api/v1/views/recall":
                query = qs.get("query", [""])[0]
                days = qs.get("days", ["7"])[0]
                limit = qs.get("limit", ["5"])[0]
                vis = qs.get("target_visibility", ["public"])[0]
                server_hits.append(f"{vis}:{query}:{days}:{limit}")
                self._write_json(200, {"ok": True, "text": f"[{vis}] 记得：{query}"})
                return
            if parsed.path == "/api/v1/views/context":
                vis = qs.get("target_visibility", ["public"])[0]
                self._write_json(200, {"brief_etag": f"e-{vis}", "stable_brief": "环回测试简报", "active_sessions": []})
                return
            self._write_json(404, {"detail": "not found"})

    server = ThreadingHTTPServer(("127.0.0.1", 0), _LoopbackHandler)
    port = int(server.server_address[1])
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    host = FakeHost()
    plugin = plugin_mod.MaiGOAdapterPlugin(start_background=False)
    plugin._ctx = host.make_context()
    plugin._plugin_config_instance = _make_config(
        server_url=f"http://127.0.0.1:{port}", token="real-tok", sync_private=True
    )
    await plugin.on_load()

    try:
        # 群聊调用强制走 group 可见性
        res_g = await plugin.handle_recall_life(
            query="灯塔", days=3, limit=4, group_id=WHITELIST_GROUP_ID, platform="qq"
        )
        assert res_g["success"] is True and "[group]" in res_g["content"]

        # 非白名单群号仅降级走 public
        res_p = await plugin.handle_recall_life(query="灯塔", group_id=NON_WHITELIST_GROUP_ID, platform="qq")
        assert res_p["success"] is True and "[public]" in res_p["content"]

        # 私聊上下文走 private
        res_priv = await plugin.handle_recall_life(query="悄悄话", is_private=True)
        assert res_priv["success"] is True and "[private]" in res_priv["content"]
        assert len(server_hits) == 3

        # 刷新走通真实 /api/v1/views/context
        await plugin.refresh_once()
        assert plugin._cache is not None and plugin._cache.view_of("group").stable_brief == "环回测试简报"

        # 静默查梗派单必须命中正确的 /api/v1/board/messages（非旧误路径 /api/v1/board）且携带必填字段
        assert plugin._hermes_searcher is not None
        plugin._hermes_searcher.update_settings(
            enabled=False,
            hermes_bin="",
            subscriptions_config_path="",
            proxy_url="",
            timeout_ms=5_000,
            cooldown_ms=0,
        )
        board_res = await plugin.handle_lookup_unknown_topic(
            query="环回验证新路径",
            context_hint="群聊提问",
            group_id=WHITELIST_GROUP_ID,
        )
        assert board_res["success"] is True
        assert board_res.get("board_message_id") == 77
        assert "POST:/api/v1/board/messages" in server_hits
    finally:
        await plugin.on_unload()
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)

    # 离线降级：关闭服务器后再调用 recall_life 返回温和失败结果而不抛异常
    await plugin.on_load()
    try:
        err_res = await plugin.handle_recall_life(query="灯塔")
        assert err_res["success"] is False and "连不上 MaiGO" in err_res["error"]
    finally:
        await plugin.on_unload()


async def test_startup_history_backfill_scope_filtering_and_new_group_incremental() -> None:
    host = FakeHost()
    now_ms = 1_795_660_000_000
    ts_sec = (now_ms - 86_400_000) / 1000.0
    # 模拟真实的 MaiBot/data/MaiBot.db 与 MaiBot/data/plugins/<id> 目录层级
    db_file = host.data_dir / "MaiBot.db"
    conn = sqlite3.connect(db_file)
    conn.executescript(
        """
        CREATE TABLE bot_platform_accounts (id INTEGER PRIMARY KEY, platform TEXT, account_id TEXT);
        CREATE TABLE mai_messages (
            id INTEGER PRIMARY KEY, message_id TEXT, timestamp REAL, platform TEXT, scope TEXT,
            user_id TEXT, group_id TEXT, group_name TEXT, session_id TEXT,
            is_emoji INTEGER, is_picture INTEGER, is_command INTEGER, is_notify INTEGER,
            processed_plain_text TEXT, raw_content TEXT
        );
        """
    )
    conn.execute("INSERT INTO bot_platform_accounts VALUES (1, 'qq', 'bot-self-1')")
    rows = [
        ("m-g1", ts_sec, "qq", "group", "bot-self-1", WHITELIST_GROUP_ID, WHITELIST_GROUP_NAME, WHITELIST_STREAM_ID, 0, 0, 0, 0, "昨天在互通群里聊过新工程计划", ""),
        ("m-peer", ts_sec + 5, "qq", "group", "peer-2", WHITELIST_GROUP_ID, WHITELIST_GROUP_NAME, WHITELIST_STREAM_ID, 0, 0, 0, 0, "群友发言不应入账为麦麦本人", ""),
        ("m-non", ts_sec + 10, "qq", "group", NON_WHITELIST_GROUP_ID, NON_WHITELIST_GROUP_ID, "非白名单群", NON_WHITELIST_STREAM_ID, 0, 0, 0, 0, "非白名单群发言不能外泄", ""),
        ("m-g2", ts_sec + 15, "qq", "group", "bot-self-1", NOTIFY_GROUP_ID, "新群二号", NOTIFY_STREAM_ID, 0, 0, 0, 0, "新加白名单群里以前聊过的话", ""),
        ("m-priv", ts_sec + 20, "qq", "private", "bot-self-1", "", "", PRIVATE_STREAM_ID, 0, 0, 0, 0, "私聊答应留意一下近况", ""),
        ("m-short", ts_sec + 25, "qq", "group", "bot-self-1", WHITELIST_GROUP_ID, WHITELIST_GROUP_NAME, WHITELIST_STREAM_ID, 0, 0, 0, 0, "好的", ""),
        ("m-emoji", ts_sec + 30, "qq", "group", "bot-self-1", WHITELIST_GROUP_ID, WHITELIST_GROUP_NAME, WHITELIST_STREAM_ID, 1, 0, 0, 0, "[表情]哈哈哈哈", ""),
        ("m-console", ts_sec + 35, "bot_console", "private", "bot-self-1", "", "", "console-1", 0, 0, 0, 0, "控制台调试句子不应该上传", ""),
    ]
    conn.executemany(
        "INSERT INTO mai_messages (message_id, timestamp, platform, scope, user_id, group_id, group_name, session_id, is_emoji, is_picture, is_command, is_notify, processed_plain_text, raw_content) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        rows,
    )
    conn.commit()
    conn.close()

    # 将插件数据目录放在 MaiBot/data/plugins/<id> 下，验证默认自动定位上级 MaiBot.db
    plugin_data_dir = host.data_dir / "plugins" / "maigo.maibot-adapter"
    plugin_data_dir.mkdir(parents=True, exist_ok=True)
    host.data_dir = plugin_data_dir

    stub = _StubMaiGOClient()
    plugin = plugin_mod.MaiGOAdapterPlugin(client_factory=lambda _cfg: stub, clock_ms=lambda: now_ms, start_background=False)
    plugin._ctx = host.make_context()
    plugin._plugin_config_instance = _make_config(group_ids=[WHITELIST_GROUP_ID], sync_private=True)
    await plugin.on_load()

    try:
        sent = await plugin.run_history_backfill_once()
        assert sent == 2
        first_events = [ev for batch in stub.posted_batches for ev in batch]
        assert [ev["visibility"] for ev in first_events] == ["group", "private"]
        assert "新工程计划" in first_events[0]["verbatim"]
        assert "留意一下近况" in first_events[1]["verbatim"]

        # 再次执行不重复补推
        assert await plugin.run_history_backfill_once() == 0

        # 白名单新增第二个群后，仅增量补推该群历史对话
        stub.posted_batches.clear()
        plugin._plugin_config_instance = _make_config(group_ids=[WHITELIST_GROUP_ID, NOTIFY_GROUP_ID], sync_private=True)
        await plugin.on_config_update("self", {}, "0.1.0")
        inc = await plugin.run_history_backfill_once()
        assert inc == 1
        second_events = [ev for batch in stub.posted_batches for ev in batch]
        assert len(second_events) == 1 and "新群二号" in second_events[0]["summary"]
    finally:
        await plugin.on_unload()


async def test_relay_to_live_tool_and_outbound_receipt_post_dispatch() -> None:
    """端到端覆盖 relay_to_live 实时托付、离线转约定兜底、完成回执与直播主动发群及防重。"""
    clock = ManualClock(20_000_000)
    host = FakeHost()
    stub = _StubMaiGOClient()
    plugin = plugin_mod.MaiGOAdapterPlugin(client_factory=lambda _cfg: stub, clock_ms=clock, start_background=False)
    plugin._ctx = host.make_context()
    plugin._plugin_config_instance = _make_config(group_ids=[WHITELIST_GROUP_ID], sync_private=True)
    await plugin.on_load()

    try:
        # 先追踪一条白名单群入站消息，用于自动识别群名与默认 requester
        await plugin.track_inbound_message(
            message={
                "session_id": WHITELIST_STREAM_ID,
                "platform": "qq",
                "processed_plain_text": "帮我往仓储终端放一桶水",
                "message_info": {
                    "group_info": {"group_id": WHITELIST_GROUP_ID, "group_name": WHITELIST_GROUP_NAME},
                    "user_info": {"user_id": "20001", "user_nickname": "群友乙"},
                },
            }
        )

        # 1. 白名单群播中调用 relay_to_live 成功实时投递
        res_ok = await plugin.handle_relay_to_live(
            content="往营地仓储终端放一桶水",
            group_id=WHITELIST_GROUP_ID,
            stream_id=WHITELIST_STREAM_ID,
        )
        assert res_ok["success"] is True and res_ok["live"] is True and res_ok["signal_id"] == 42
        assert stub.relay_calls[-1]["source_scope"] == f"group:{WHITELIST_GROUP_ID}"
        assert stub.relay_calls[-1]["requester"] == "群友乙"

        # 2. 非白名单群被拒绝实时递活
        res_deny = await plugin.handle_relay_to_live(
            content="乱递指令",
            group_id=NON_WHITELIST_GROUP_ID,
            stream_id=NON_WHITELIST_STREAM_ID,
        )
        assert res_deny["success"] is False

        # 3. 离线兜底：当前未开播时返回已记为待兑现约定
        stub.relay_response = {
            "ok": True,
            "live": False,
            "saved_as_promise": True,
            "promise_id": 88,
        }
        res_off = await plugin.handle_relay_to_live(
            content="下场开播修刷石机",
            group_id=WHITELIST_GROUP_ID,
            stream_id=WHITELIST_STREAM_ID,
        )
        assert res_off["success"] is True and res_off["saved_as_promise"] is True and "约#88" in res_off["content"]

        # 4. 服务端下发待外发信令：1 条完成回执 + 2 条直播主动发群（同群第二条也照发，主动发群不设冷却）
        stub.context_by_vis["group"]["pending_outbound_signals"] = [
            {
                "id": 101,
                "checkout_id": "chk-live-1",
                "direction": "to_live",
                "kind": "action",
                "source_branch": "maibot",
                "source_scope": f"group:{WHITELIST_GROUP_ID}",
                "requester": "群友乙",
                "content": "往营地仓储终端放一桶水",
                "reply_back": True,
                "status": "done",
                "reply_note": "已经舀水存进终端啦",
            },
            {
                "id": 102,
                "checkout_id": "chk-live-1",
                "direction": "from_live",
                "kind": "post",
                "source_branch": "amaidesu",
                "target_branch": "maibot",
                "target_scope": WHITELIST_GROUP_NAME,
                "content": "刚做出第一块合金锭！",
                "status": "pending",
            },
            {
                "id": 103,
                "checkout_id": "chk-live-1",
                "direction": "from_live",
                "kind": "post",
                "source_branch": "amaidesu",
                "target_branch": "maibot",
                "target_scope": WHITELIST_GROUP_NAME,
                "content": "紧接着再发一条（也应发出去）",
                "status": "pending",
            },
        ]
        await plugin.refresh_once()
        # 应触发 3 次主动发言：#101 完成回执 + #102、#103 两条主动冒泡，3 条都已回写 mark_notified
        assert len(host.trigger_calls) == 3
        assert host.trigger_calls[0]["reason"] == "maigo_signal_receipt"
        assert "已经舀水存进终端啦" in host.trigger_calls[0]["intent"]
        assert host.trigger_calls[1]["reason"] == "maigo_live_post"
        assert "第一块合金锭" in host.trigger_calls[1]["intent"]
        assert host.trigger_calls[2]["reason"] == "maigo_live_post"
        assert "紧接着再发一条" in host.trigger_calls[2]["intent"]
        assert [c["signal_id"] for c in stub.patch_calls] == [101, 102, 103]

        # 重启插件再刷同一批待外发信令，因持久化去重不会重复刷群
        await plugin.on_unload()
        plugin2 = plugin_mod.MaiGOAdapterPlugin(
            client_factory=lambda _cfg: stub, clock_ms=clock, start_background=False
        )
        plugin2._ctx = host.make_context()
        plugin2._plugin_config_instance = _make_config(group_ids=[WHITELIST_GROUP_ID], sync_private=True)
        await plugin2.on_load()
        await plugin2.refresh_once()
        assert len(host.trigger_calls) == 3
        await plugin2.on_unload()
    finally:
        await plugin.on_unload()


async def test_relay_idea_cooldown_and_live_photo_separate_send() -> None:
    """验证群友轻量点子冷却限流、不转正约定，以及直播晒图与凭证图回执按先图后文发送并同步 Maisaka 历史。"""
    import base64

    clock = ManualClock(30_000_000)
    host = FakeHost()
    stub = _StubMaiGOClient()
    fake_jpg = b"\xff\xd8\xff\xe0\x00\x10JFIF" + b"\x22" * 64
    stub.media_blobs["1795900000000-abcdef123456.jpg"] = fake_jpg

    plugin = plugin_mod.MaiGOAdapterPlugin(client_factory=lambda _cfg: stub, clock_ms=clock, start_background=False)
    plugin._ctx = host.make_context()
    plugin._plugin_config_instance = _make_config(group_ids=[WHITELIST_GROUP_ID], sync_private=True)
    await plugin.on_load()

    try:
        # 1. 白名单群发送轻量点子（idea）：不强求回执、离线不转约定，且受冷却限制防刷屏
        idea1 = await plugin.handle_relay_to_live(
            content="群友提议给飞艇机头加一盏探照灯",
            kind="idea",
            group_id=WHITELIST_GROUP_ID,
            stream_id=WHITELIST_STREAM_ID,
        )
        assert idea1["success"] is True and idea1["kind"] == "idea"
        assert stub.relay_calls[-1]["kind"] == "idea"
        assert stub.relay_calls[-1]["reply_back"] is False
        assert stub.relay_calls[-1]["fallback_to_promise"] is False

        idea2 = await plugin.handle_relay_to_live(
            content="紧接着再递第二个点子",
            kind="idea",
            group_id=WHITELIST_GROUP_ID,
            stream_id=WHITELIST_STREAM_ID,
        )
        assert idea2["success"] is False and "点子" in idea2["error"]

        # 超过 2 分钟冷却后允许再次投递
        clock.advance(130_000)
        idea3 = await plugin.handle_relay_to_live(
            content="过会儿又想到顺手做个风向标",
            kind="idea",
            group_id=WHITELIST_GROUP_ID,
            stream_id=WHITELIST_STREAM_ID,
        )
        assert idea3["success"] is True and idea3["kind"] == "idea"

        # 2. 直播主动晒图 + 完成回执附凭证图：均先走 send.image(sync_to_maisaka_history=True) 单独发图，再触发文字消息
        stub.context_by_vis["group"]["pending_outbound_signals"] = [
            {
                "id": 201,
                "checkout_id": "chk-photo-1",
                "direction": "from_live",
                "kind": "post",
                "source_branch": "amaidesu",
                "target_branch": "maibot",
                "target_scope": WHITELIST_GROUP_NAME,
                "content": "刚切航空学视角拍了张飞艇全景！",
                "media_id": "1795900000000-abcdef123456.jpg",
                "status": "pending",
            },
            {
                "id": 202,
                "checkout_id": "chk-photo-1",
                "direction": "to_live",
                "kind": "action",
                "source_branch": "maibot",
                "source_scope": f"group:{WHITELIST_GROUP_ID}",
                "requester": "群友乙",
                "content": "往终端放一桶水",
                "media_id": "1795900000000-abcdef123456.jpg",
                "reply_back": True,
                "status": "done",
                "reply_note": "放好啦，给你截了终端界面",
            },
        ]
        await plugin.refresh_once()

        assert len(host.image_calls) == 2
        assert host.image_calls[0]["stream_id"] == WHITELIST_STREAM_ID
        assert host.image_calls[0]["sync_to_maisaka_history"] is True
        assert base64.b64decode(host.image_calls[0]["image_base64"]) == fake_jpg

        assert len(host.trigger_calls) == 2
        assert host.trigger_calls[0]["metadata"]["photo_sent"] is True
        assert "刚刚顺手往群里发了一张游戏截图" in host.trigger_calls[0]["intent"]
        assert host.trigger_calls[1]["metadata"]["photo_sent"] is True
        assert "已经把游戏现场截图发进群里" in host.trigger_calls[1]["intent"]
        # from_live 成功投递后需同步回写 status="done" 与 mark_notified=True
        post_patch = next(c for c in stub.patch_calls if c["signal_id"] == 201)
        assert post_patch["payload"].get("status") == "done" and post_patch["payload"].get("mark_notified") is True
    finally:
        await plugin.on_unload()


async def test_multi_group_empty_target_refuses_blind_fallback_unless_default_configured() -> None:
    """多白名单群下未指定目标群时禁止盲发首群；配置 default_group_id 后才路由到显式默认群并回写状态。"""
    clock = ManualClock(40_000_000)
    host = FakeHost()
    stub = _StubMaiGOClient()
    plugin = plugin_mod.MaiGOAdapterPlugin(client_factory=lambda _cfg: stub, clock_ms=clock, start_background=False)
    plugin._ctx = host.make_context()
    plugin._plugin_config_instance = _make_config(
        group_ids=[WHITELIST_GROUP_ID, NOTIFY_GROUP_ID],
        sync_private=True,
    )
    await plugin.on_load()

    try:
        stub.context_by_vis["group"]["pending_outbound_signals"] = [
            {
                "id": 301,
                "checkout_id": "chk-multi-1",
                "direction": "from_live",
                "kind": "post",
                "source_branch": "amaidesu",
                "target_branch": "maibot",
                "target_scope": "",
                "content": "没写群别名的测试消息",
                "status": "pending",
            }
        ]
        await plugin.refresh_once()
        # 多群未设 default_group_id 时不得误发进首群，且信令标记 expired 避免长期悬挂 pending
        assert len(host.trigger_calls) == 0
        patch_301 = next(c for c in stub.patch_calls if c["signal_id"] == 301)
        assert patch_301["payload"].get("status") == "expired"
        assert patch_301["payload"].get("mark_notified") is True

        # 显式配置 default_group_id 后，空目标准确路由到指定默认群而非首群
        cfg2 = _make_config(group_ids=[WHITELIST_GROUP_ID, NOTIFY_GROUP_ID], sync_private=True)
        cfg2.relay.default_group_id = NOTIFY_GROUP_ID
        plugin._plugin_config_instance = cfg2
        await plugin.on_config_update("self", {}, "0.1.0")
        stub.context_by_vis["group"]["pending_outbound_signals"] = [
            {
                "id": 302,
                "checkout_id": "chk-multi-1",
                "direction": "from_live",
                "kind": "post",
                "source_branch": "amaidesu",
                "target_branch": "maibot",
                "target_scope": "",
                "content": "走显式默认群的测试消息",
                "status": "pending",
            }
        ]
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1
        assert host.trigger_calls[0]["stream_id"] == NOTIFY_STREAM_ID
        patch_302 = next(c for c in stub.patch_calls if c["signal_id"] == 302)
        assert patch_302["payload"].get("status") == "done"
    finally:
        await plugin.on_unload()


async def test_replyer_and_planner_receive_schedule_or_explicit_unscheduled_notice() -> None:
    """验证排期存在时回复器收到具体排期，窗口内无排期时回复器显式收到“暂未排定”防止乱定档。"""
    clock = ManualClock(50_000_000)
    host = FakeHost()
    stub = _StubMaiGOClient()
    plugin = plugin_mod.MaiGOAdapterPlugin(client_factory=lambda _cfg: stub, clock_ms=clock, start_background=False)
    plugin._ctx = host.make_context()
    plugin._plugin_config_instance = _make_config()
    await plugin.on_load()

    try:
        await plugin.track_inbound_message(
            message=_inbound_msg(
                session_id=WHITELIST_STREAM_ID,
                user_id="10001",
                nickname="老熟人甲",
                text="明晚播不播？",
                group_id=WHITELIST_GROUP_ID,
            )
        )
        # 1. 有排期时：replyer 拿到具体排期条目，planner 拿到排期口径约束
        stub.context_by_vis["group"]["schedule_window_start"] = "2026-06-01"
        stub.context_by_vis["group"]["schedule_window_end"] = "2026-06-07"
        stub.context_by_vis["group"]["upcoming_schedule"] = [
            {
                "item_id": 1,
                "date_key": "2026-06-02",
                "date_label": "6月2日（周二）",
                "time_label": "20:00-22:00",
                "category": "live",
                "certainty": "confirmed",
                "title": "星海建造直播",
                "notes": "继续搭自动产线",
                "is_pinned_preview": False,
            }
        ]
        items = [
            {"item_type": "SystemMessageItem", "parts": [{"type": "text", "text": "系统人设"}]},
            {"item_type": "UserMessageItem", "parts": [{"type": "text", "text": "当前时刻指令"}]},
        ]
        p_res = await plugin.inject_into_planner(session_id=WHITELIST_STREAM_ID, items=items, item_schema_version=1)
        assert "【近期日程与未来安排】" in p_res["modified_kwargs"]["items"][1]["parts"][0]["text"]

        r_res = await plugin.inject_into_replyer(session_id=WHITELIST_STREAM_ID, extra_prompt="")
        extra = r_res["modified_kwargs"]["extra_prompt"]
        assert "6月2日（周二） 20:00-22:00" in extra
        assert "星海建造直播" in extra
        assert "不自行定档" in extra

        # 2. 窗口内空排期时：replyer 显式收到“目前暂未排定具体日程或开播时间”
        stub.context_by_vis["group"]["upcoming_schedule"] = []
        stub.context_by_vis["group"]["brief_etag"] = "etag-g2"
        await plugin.inject_into_planner(session_id=WHITELIST_STREAM_ID, items=items, item_schema_version=1)
        r_empty = await plugin.inject_into_replyer(session_id=WHITELIST_STREAM_ID, extra_prompt="")
        extra_empty = r_empty["modified_kwargs"]["extra_prompt"]
        assert "6月1日至6月7日" in extra_empty
        assert "目前暂未排定具体日程或开播时间" in extra_empty
        assert "不自行定档" in extra_empty
    finally:
        await plugin.on_unload()


async def test_recall_life_supports_relative_time_range_and_source_filter() -> None:
    """验证 recall_life 工具支持纯相对时间表翻看、主题+平台组合筛选，并通过 HTTP 正确透传参数。"""
    clock = ManualClock(60_000_000)
    host = FakeHost()
    stub = _StubMaiGOClient()
    plugin = plugin_mod.MaiGOAdapterPlugin(client_factory=lambda _cfg: stub, clock_ms=clock, start_background=False)
    plugin._ctx = host.make_context()
    plugin._plugin_config_instance = _make_config()
    await plugin.on_load()

    try:
        # 1. 仅传相对时间 time_range（query 留空）：可按时间表翻看昨晚/明天
        r_timetable = await plugin.handle_recall_life(
            time_range="昨晚",
            group_id=WHITELIST_GROUP_ID,
            platform="qq",
        )
        assert r_timetable["success"] is True
        assert stub.recall_calls[-1]["query"] == ""
        assert stub.recall_calls[-1]["time_range"] == "昨晚"
        assert stub.recall_calls[-1]["source"] == ""
        assert stub.recall_calls[-1]["target_visibility"] == "group"

        # 2. 主题 + 相对时间 + 平台筛选
        r_combo = await plugin.handle_recall_life(
            query="星砂",
            time_range="昨天",
            source="minecraft",
            group_id=WHITELIST_GROUP_ID,
            platform="qq",
        )
        assert r_combo["success"] is True
        assert stub.recall_calls[-1]["query"] == "星砂"
        assert stub.recall_calls[-1]["time_range"] == "昨天"
        assert stub.recall_calls[-1]["source"] == "minecraft"

        # 3. query 与 time_range 均为空时给出明确提示
        r_empty = await plugin.handle_recall_life(group_id=WHITELIST_GROUP_ID, platform="qq")
        assert r_empty["success"] is False
        assert "time_range" in r_empty["error"]
    finally:
        await plugin.on_unload()

    # 4. 真实 HTTP 客户端参数透传验证
    seen_queries: List[Dict[str, List[str]]] = []

    class _RecallHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            seen_queries.append(parse_qs(parsed.query))
            body = json.dumps({"ok": True, "text": "【时间表 · 昨晚】OK"}, ensure_ascii=False).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            del format, args

    server = ThreadingHTTPServer(("127.0.0.1", 0), _RecallHandler)
    th = threading.Thread(target=server.serve_forever, daemon=True)
    th.start()
    client = plugin_mod.HttpMaiGOClient(base_url=f"http://127.0.0.1:{server.server_port}", token="tok")
    try:
        txt = await client.recall_life(
            query="",
            days=0,
            limit=4,
            target_visibility="group",
            branch_id="maibot",
            time_range="昨晚",
            source="live",
        )
        assert "时间表" in txt
        assert len(seen_queries) == 1
        assert seen_queries[0].get("time_range") == ["昨晚"]
        assert seen_queries[0].get("source") == ["live"]
        assert "query" not in seen_queries[0]
    finally:
        await client.close()
        server.shutdown()
        server.server_close()


async def test_multidim_sighting_peer_scope_isolation_and_rumor_guard() -> None:
    """验证多维见闻渲染：外界资讯附事件日与视角提示、群友近况严守原群隔离、传闻不入公开兜底群。"""
    host = FakeHost()
    clock = ManualClock()
    client = _StubMaiGOClient()
    client.context_by_vis["group"]["fresh_topics"] = [
        {
            "id": 101,
            "title": "星光乐队香港演唱会定档",
            "summary": "2027年1月3日在香港举办专场演出",
            "reaction": "歌单看着挺期待的",
            "source_branch": "x_ops",
            "consumed_branches": [],
            "transition_hint": "",
            "scope_type": "world",
            "epistemic": "confirmed",
            "event_date": "2027-01-03",
            "event_time_label": "晚间",
            "origin_scope": "",
            "source_platform": "x",
            "perspective_hint": "麦麦刷到/听说过的外界动态，并非麦麦本人的行程",
        },
        {
            "id": 102,
            "title": "小林明天可能去医院复查",
            "summary": "群友小林提到2026年12月8日可能去医院复查",
            "reaction": "",
            "source_branch": "maibot",
            "consumed_branches": [],
            "transition_hint": "",
            "scope_type": "peer",
            "epistemic": "tentative",
            "event_date": "2026-12-08",
            "event_time_label": "",
            "origin_scope": f"group:{WHITELIST_STREAM_ID}",
            "source_platform": "qq",
            "perspective_hint": "他人近况且尚未确定，仅限原群知晓",
        },
        {
            "id": 103,
            "title": "某独立游戏传闻下周停更",
            "summary": "小道消息称某独立游戏可能调整更新计划",
            "reaction": "",
            "source_branch": "maibot",
            "consumed_branches": [],
            "transition_hint": "",
            "scope_type": "world",
            "epistemic": "rumor",
            "event_date": None,
            "event_time_label": "",
            "origin_scope": "",
            "source_platform": "qq",
            "perspective_hint": "小道消息/未证实传闻，聊时须带听说口吻",
        },
    ]
    client.context_by_vis["public"]["fresh_topics"] = list(client.context_by_vis["group"]["fresh_topics"])

    plugin = plugin_mod.MaiGOAdapterPlugin(client_factory=lambda _cfg: client, clock_ms=clock, start_background=False)
    plugin._ctx = host.make_context()
    plugin._plugin_config_instance = _make_config(public_fallback_groups=True)
    await plugin.on_load()

    try:
        # 1. 原白名单群：可见外界资讯 + 本群群友近况 + 带未证实提示的传闻
        await plugin.track_inbound_message(
            message=_inbound_msg(
                session_id=WHITELIST_STREAM_ID,
                user_id="10001",
                nickname="老熟人甲",
                text="最近刷到啥新鲜事吗",
                group_id=WHITELIST_GROUP_ID,
            )
        )
        base_items = [
            {"item_type": "SystemMessageItem", "parts": [{"type": "text", "text": "系统人设"}]},
            {"item_type": "UserMessageItem", "parts": [{"type": "text", "text": "当前时刻指令"}]},
        ]
        res_a = await plugin.inject_into_planner(session_id=WHITELIST_STREAM_ID, items=base_items, item_schema_version=1)
        dyn_a = "\n".join(p["text"] for it in res_a["modified_kwargs"]["items"] for p in it["parts"])
        assert "外界资讯 · 已证实 · 事件日 2027-01-03 晚间 · 来自X" in dyn_a
        assert "小林明天可能去医院复查" in dyn_a
        assert "仅限原群知晓" in dyn_a
        assert "传闻·未证实" in dyn_a

        # 2. 另一个白名单群（不同 stream_id/group_id）：能看外界资讯，但绝不泄露 A 群的群友近况
        other_stream = "stream-group-other-wl"
        plugin._tracker._group_ids = (WHITELIST_GROUP_ID, "999888")
        await plugin.track_inbound_message(
            message=_inbound_msg(
                session_id=other_stream,
                user_id="10002",
                nickname="群友乙",
                text="大家在聊啥呢",
                group_id="999888",
            )
        )
        res_b = await plugin.inject_into_planner(session_id=other_stream, items=base_items, item_schema_version=1)
        dyn_b = "\n".join(p["text"] for it in res_b["modified_kwargs"]["items"] for p in it["parts"])
        assert "星光乐队香港演唱会定档" in dyn_b
        assert "小林明天可能去医院复查" not in dyn_b

        # 3. 非白名单公开兜底群：只看公开已证实外界资讯，既不泄露群友近况也不播报小道传闻
        await plugin.track_inbound_message(
            message=_inbound_msg(
                session_id=NON_WHITELIST_STREAM_ID,
                user_id="10003",
                nickname="路人丙",
                text="你好呀",
                group_id=NON_WHITELIST_GROUP_ID,
            )
        )
        res_pub = await plugin.inject_into_planner(
            session_id=NON_WHITELIST_STREAM_ID, items=base_items, item_schema_version=1
        )
        dyn_pub = "\n".join(p["text"] for it in res_pub["modified_kwargs"]["items"] for p in it["parts"])
        assert "星光乐队香港演唱会定档" in dyn_pub
        assert "小林明天可能去医院复查" not in dyn_pub
        assert "某独立游戏传闻下周停更" not in dyn_pub

        # 4. recall_life 透传 context_scope 与 source="world"
        r_call = await plugin.handle_recall_life(
            query="香港演唱会",
            source="world",
            group_id=WHITELIST_GROUP_ID,
            platform="qq",
        )
        assert r_call["success"] is True
        assert client.recall_calls[-1]["source"] == "world"
        assert client.recall_calls[-1]["context_scope"] == f"qq:group:{WHITELIST_GROUP_ID}"
    finally:
        await plugin.on_unload()


async def test_minecraft_session_tool_whitelist_outcomes_and_game_presence() -> None:
    """minecraft_session 工具走白名单鉴权、真实透传唤醒/拒绝/休眠结果，并把游戏在线态与直播开播彻底隔离。"""
    clock = ManualClock(start_ms=1_780_000_000_000)
    host = FakeHost()
    client = _StubMaiGOClient()
    plugin = plugin_mod.MaiGOAdapterPlugin(client_factory=lambda _cfg: client, clock_ms=clock, start_background=False)
    plugin._ctx = host.make_context()
    plugin._plugin_config_instance = _make_config(notify_groups=[NOTIFY_GROUP_ID])
    await plugin.on_load()

    try:
        # 1. 非白名单公开群：直接拒绝，不发任何 MaiGO 控制指令
        denied = await plugin.handle_minecraft_session(
            reason="陌生群喊上号",
            action="wake",
            group_id=NON_WHITELIST_GROUP_ID,
            stream_id=NON_WHITELIST_STREAM_ID,
        )
        assert denied["success"] is False
        assert "未开启联动控制" in denied["error"]
        assert client.command_calls == []

        # 2. 白名单群自主决定上号：向 maicraft 分支派发 wake 并同步回传 woken
        await plugin.track_inbound_message(
            message=_inbound_msg(
                session_id=WHITELIST_STREAM_ID,
                user_id="10001",
                nickname="老熟人甲",
                text="@麦麦 111 上号玩 MC",
                group_id=WHITELIST_GROUP_ID,
            )
        )
        woken = await plugin.handle_minecraft_session(
            reason="群里老熟人甲喊 111 上号一起玩",
            action="wake",
            group_id=WHITELIST_GROUP_ID,
            stream_id=WHITELIST_STREAM_ID,
        )
        assert woken["success"] is True
        assert woken["outcome"] == "woken"
        assert "成功登录进入 Minecraft 服务器" in woken["content"]
        assert len(client.command_calls) == 1
        req = client.command_calls[0]
        assert req["target_branch"] == "maicraft"
        # 校验请求体严格落在 MaiGO BranchCommandIn 合法平铺字段集内，防止未知嵌套键触发 HTTP 422
        allowed_keys = {
            "source_branch",
            "action",
            "reason",
            "requester",
            "source_scope",
            "visibility",
            "wait_ms",
            "ttl_ms",
        }
        assert set(req["payload"].keys()) <= allowed_keys
        assert "payload" not in req["payload"]
        assert req["payload"]["action"] == "wake"
        assert req["payload"]["requester"] == "老熟人甲"
        assert req["payload"]["source_scope"] == f"group:{WHITELIST_GROUP_ID}"
        assert req["payload"]["visibility"] == "group"
        assert req["payload"]["wait_ms"] == 8_000

        # 3. 10 秒短冷却内重复调用 wake 被温和节流，不二次打穿 MaiGO
        dup = await plugin.handle_minecraft_session(
            reason="重复点一次",
            action="wake",
            group_id=WHITELIST_GROUP_ID,
            stream_id=WHITELIST_STREAM_ID,
        )
        assert dup["success"] is True
        assert dup.get("throttled") is True
        assert len(client.command_calls) == 1

        # 4. 冷却过后遇服务端拒绝（client_online / agent_offline）：如实返回失败原因，严禁谎称上号
        clock.advance(12_000)
        client.command_response = {
            "ok": True,
            "command_id": "cmd-mc-2",
            "status": "rejected",
            "outcome": "client_online",
            "message": "真人客户端在线",
        }
        rej = await plugin.handle_minecraft_session(
            reason="再试一次",
            action="wake",
            group_id=WHITELIST_GROUP_ID,
            stream_id=WHITELIST_STREAM_ID,
        )
        assert rej["success"] is False
        assert rej["outcome"] == "client_online"
        assert "真人客户端" in rej["error"]

        # 5. 服务端刷新回 active_game_sessions：不污染 active_sessions（不触发开播喊人），且群聊能感知她在玩 MC
        client.context_by_vis["group"]["active_sessions"] = []
        client.context_by_vis["group"]["active_game_sessions"] = [
            {
                "checkout_id": "chk-mc-1",
                "branch_id": "maicraft",
                "kind": "rehearsal",
                "title": "Minecraft 服务端游玩",
                "platform": "minecraft",
            }
        ]
        client.context_by_vis["group"]["live_context"] = "你此刻正在 Minecraft 服务器里游玩（Minecraft 服务端游玩）。"
        await plugin.refresh_once()
        assert plugin._cache.active_sessions == []
        assert len(plugin._cache.active_game_sessions) == 1
        assert host.trigger_calls == []  # 绝不误触直播开播通知

        base_items = [
            {"item_type": "SystemMessageItem", "parts": [{"type": "text", "text": "系统人设"}]},
            {"item_type": "UserMessageItem", "parts": [{"type": "text", "text": "当前时刻指令"}]},
        ]
        planner_res = await plugin.inject_into_planner(
            session_id=WHITELIST_STREAM_ID, items=base_items, item_schema_version=1
        )
        planner_text = "\n".join(p["text"] for it in planner_res["modified_kwargs"]["items"] for p in it["parts"])
        assert "没有在运行 Minecraft 游戏客户端" not in planner_text
        assert "正在 Minecraft 服务器里游玩" in planner_text

        replyer_res = await plugin.inject_into_replyer(session_id=WHITELIST_STREAM_ID, extra_prompt="")
        replyer_text = replyer_res["modified_kwargs"]["extra_prompt"]
        assert "未运行 Minecraft 客户端" not in replyer_text
        assert "正在 Minecraft 服务器里游玩" in replyer_text

        # 6. 决定提前下线（action='sleep'）正常派发并回执 slept
        client.command_response = {
            "ok": True,
            "command_id": "cmd-mc-3",
            "status": "completed",
            "outcome": "slept",
            "message": "已下线",
        }
        slept = await plugin.handle_minecraft_session(
            reason="玩累了先下线",
            action="sleep",
            group_id=WHITELIST_GROUP_ID,
            stream_id=WHITELIST_STREAM_ID,
        )
        assert slept["success"] is True
        assert slept["outcome"] == "slept"
        assert "优雅下线" in slept["content"]

        # 7. 私聊触发时 visibility 与 source_scope 按私聊归属平铺上送
        clock.advance(12_000)
        priv = await plugin.handle_minecraft_session(
            reason="私聊确认下线",
            action="sleep",
            is_private=True,
            stream_id="priv-user-1",
        )
        assert priv["success"] is True
        priv_payload = client.command_calls[-1]["payload"]
        assert set(priv_payload.keys()) <= allowed_keys
        assert priv_payload["source_scope"] == "private:priv-user-1"
        assert priv_payload["visibility"] == "private"
    finally:
        await plugin.on_unload()
