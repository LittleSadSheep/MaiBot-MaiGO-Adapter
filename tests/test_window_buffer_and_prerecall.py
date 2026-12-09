"""会话窗口归并、指令/水词过滤、高置信度自动预召回与精简回复注入专项测试。"""

from __future__ import annotations

from typing import Any, Dict, List

from tests.fake_host import (
    WHITELIST_GROUP_ID,
    WHITELIST_GROUP_NAME,
    WHITELIST_STREAM_ID,
    FakeHost,
    ManualClock,
    load_plugin_module,
)
from tests.test_maigo_adapter import _StubMaiGOClient, _inbound_msg, _make_config, _outbound_msg

plugin_mod = load_plugin_module()


async def test_speech_window_merging_and_low_signal_filtering() -> None:
    """验证多轮连续发言按窗口归并、指令回执与短水词被过滤、达轮次上限立即刷出。"""
    host = FakeHost()
    clock = ManualClock()
    client = _StubMaiGOClient()
    plugin = plugin_mod.MaiGOAdapterPlugin(client_factory=lambda _cfg: client, clock_ms=clock, start_background=False)
    plugin._ctx = host.make_context()
    cfg = _make_config()
    cfg.speech_buffer.flush_idle_ms = 90_000
    cfg.speech_buffer.max_turns = 3
    plugin._plugin_config_instance = cfg
    await plugin.on_load()

    try:
        await plugin.track_inbound_message(
            message=_inbound_msg(
                session_id=WHITELIST_STREAM_ID,
                user_id="10001",
                nickname="测试群友甲",
                text="昨晚建的晶体装配器好用吗",
                group_id=WHITELIST_GROUP_ID,
            )
        )

        # 1. 命令回执与短水词直接拦截，不进入缓冲也不触发上报
        for noise_id, noise_text, is_cmd in (
            ("m-perm", "你没有权限使用此命令", False),
            ("m-clear", "我暂时失忆了", False),
            ("m-cmd", "命令已执行成功，切回默认模式", True),
            ("m-short", "咋了", False),
            ("m-filler", "能啊", False),
        ):
            msg = _outbound_msg(session_id=WHITELIST_STREAM_ID, message_id=noise_id, text=noise_text)
            msg["is_command"] = is_cmd
            await plugin.report_outbound_speech(sent=True, message=msg)

        # 2. 同会话 2 轮有效回复留在缓冲区内等待合并，尚未立刻上报
        await plugin.report_outbound_speech(
            sent=True,
            message=_outbound_msg(
                session_id=WHITELIST_STREAM_ID,
                message_id="m-good-1",
                text="好用呀，昨天刚接上能源线就开始自动搓芯片了。",
            ),
        )
        await plugin.report_outbound_speech(
            sent=True,
            message=_outbound_msg(
                session_id=WHITELIST_STREAM_ID,
                message_id="m-good-2",
                text="就是红石线路还绕了一小圈，下次再整理一下布线。",
            ),
        )
        assert len(client.posted_batches) == 0

        # 3. 第 3 轮触达 max_turns=3 -> 立刻合并为单条窗口事件上报
        await plugin.report_outbound_speech(
            sent=True,
            message=_outbound_msg(
                session_id=WHITELIST_STREAM_ID,
                message_id="m-good-3",
                text="对了仓库那边也顺手扩了三排抽屉。",
            ),
        )
        await plugin.flush_pending_tasks()

        assert len(client.posted_batches) == 1
        merged_ev = client.posted_batches[0][0]
        assert merged_ev["idempotency_key"] == "maibot-win-m-good-1-m-good-3"
        assert merged_ev["metadata"]["window_turns"] == 3
        assert "自动搓芯片" in merged_ev["verbatim"]
        assert "抽屉" in merged_ev["verbatim"]
        assert "你没有权限" not in merged_ev["verbatim"]
        assert "暂时失忆" not in merged_ev["verbatim"]
    finally:
        await plugin.on_unload()


async def test_planner_auto_prerecall_routing_note_and_thin_replyer_injection() -> None:
    """验证规划前置工具分工提示、高置信度预召回注入，以及回复前置精简注入不堆砌慢层。"""
    host = FakeHost()
    clock = ManualClock()
    client = _StubMaiGOClient()
    client.recall_reply = "[2026-11-20 · 直播《下界探险》] 用床在下界炸出三块远古残骸"
    plugin = plugin_mod.MaiGOAdapterPlugin(client_factory=lambda _cfg: client, clock_ms=clock, start_background=False)
    plugin._ctx = host.make_context()
    plugin._plugin_config_instance = _make_config()
    await plugin.on_load()

    try:
        await plugin.track_inbound_message(
            message=_inbound_msg(
                session_id=WHITELIST_STREAM_ID,
                user_id="10001",
                nickname="测试群友甲",
                text="你上次下界挖远古残骸挖到几块呀",
                group_id=WHITELIST_GROUP_ID,
                group_name=WHITELIST_GROUP_NAME,
            )
        )
        items: List[Dict[str, Any]] = [
            {"item_type": "SystemMessageItem", "parts": [{"type": "text", "text": "系统人设"}]},
            {"item_type": "UserMessageItem", "parts": [{"type": "text", "text": "当前时刻指令"}]},
        ]
        res = await plugin.inject_into_planner(session_id=WHITELIST_STREAM_ID, items=items, item_schema_version=1)
        new_items = res["modified_kwargs"]["items"]

        # 慢层稳定位固定包含 recall_life 与 query_memory 分工提示，且明确告知无需走 tool_search
        stable_text = new_items[1]["parts"][0]["text"]
        assert "recall_life" in stable_text and "query_memory" in stable_text
        assert "无需再用 tool_search" in stable_text

        # 自动预召回以 days=0 / high_confidence_only=True / branch_id=maibot 触发并注入动态块
        assert len(client.recall_calls) == 1
        call = client.recall_calls[0]
        assert call["days"] == 0 and call["high_confidence_only"] is True and call["branch_id"] == "maibot"
        dynamic_text = new_items[-2]["parts"][0]["text"]
        assert "【顺手想起来的跨端细节】" in dynamic_text
        assert "远古残骸" in dynamic_text

        # 同一回合工具续接（例如刚调完 recall_life 后进入第 2 轮）应复用上次预召回结果，不重复请求 MaiGO
        tool_cont_items: List[Dict[str, Any]] = [
            {"item_type": "SystemMessageItem", "parts": [{"type": "text", "text": "系统人设"}]},
            {"item_type": "FunctionCallOutputItem", "call_id": "c-r1", "output": "检索完成", "success": True, "tool_name": "recall_life"},
            {"item_type": "UserMessageItem", "parts": [{"type": "text", "text": "当前时刻指令"}]},
        ]
        res_cont = await plugin.inject_into_planner(
            session_id=WHITELIST_STREAM_ID, items=tool_cont_items, item_schema_version=1
        )
        assert len(client.recall_calls) == 1
        assert "远古残骸" in res_cont["modified_kwargs"]["items"][-2]["parts"][0]["text"]

        # 群内无新入站消息时的静默唤醒（非工具续接）：跳过预召回且下发安静退出约束
        res_silent = await plugin.inject_into_planner(
            session_id=WHITELIST_STREAM_ID, items=items, item_schema_version=1
        )
        assert len(client.recall_calls) == 1
        assert "静默巡检/等待到期唤醒" in res_silent["modified_kwargs"]["items"][-2]["parts"][0]["text"]

        # 新入站消息到达后才重新触发预召回
        await plugin.track_inbound_message(
            message=_inbound_msg(
                session_id=WHITELIST_STREAM_ID,
                user_id="10001",
                nickname="测试群友甲",
                text="顺便问下昨晚灯塔点亮了吗",
                group_id=WHITELIST_GROUP_ID,
                group_name=WHITELIST_GROUP_NAME,
            )
        )
        await plugin.inject_into_planner(session_id=WHITELIST_STREAM_ID, items=items, item_schema_version=1)
        assert len(client.recall_calls) == 2

        # 回复前置仅精简注入动态近况、排期与本轮预召回（未开播普通群挂起待办约定不催办；已开播时才注入约定）
        rep = await plugin.inject_into_replyer(session_id=WHITELIST_STREAM_ID, extra_prompt="保持自然语气")
        rep_prompt = rep["modified_kwargs"]["extra_prompt"]
        assert "远古残骸" in rep_prompt
        assert "今晚在 MC 建一座新灯塔" not in rep_prompt
        assert "在B站刷到手工粘土视频" not in rep_prompt

        # 工具调用 recall_life 必须声明顶层可见（不藏在 tool_search 延迟工具里），且默认预算覆盖云端向量延迟
        assert plugin.config.injection.pre_recall_timeout_ms == 1_800
        tool_meta = getattr(plugin.handle_recall_life, "__maibot_tool__", None) or getattr(
            plugin_mod.MaiGOAdapterPlugin.handle_recall_life, "_component_info", None
        )
        if tool_meta is not None and hasattr(tool_meta, "metadata"):
            assert tool_meta.metadata.get("visibility") == "visible"

        # 工具调用 recall_life 支持 days=0 全量历史并携带 branch_id
        tool_res = await plugin.handle_recall_life(
            query="远古残骸", days=0, limit=3, group_id=WHITELIST_GROUP_ID, platform="qq"
        )
        assert tool_res["success"] is True
        assert client.recall_calls[-1]["days"] == 0
        assert client.recall_calls[-1]["branch_id"] == "maibot"
    finally:
        await plugin.on_unload()


async def test_pre_recall_skips_pure_emoji_and_replyer_gets_links_and_offline_state() -> None:
    """验证纯表情包/纯媒体不触发预召回、引用回复正问仍触发，且 Replyer 能拿到见闻原题链接与未开播状态。"""
    is_pre_recall_candidate_query = plugin_mod.is_pre_recall_candidate_query

    assert is_pre_recall_candidate_query("[表情包: 世界观+1,震惊,无语,吐槽,无奈]") is False
    assert is_pre_recall_candidate_query("@麦麦 [图片]") is False
    assert is_pre_recall_candidate_query("[回复了麦麦的消息: 刚才聊到抽象短片] 视频链接发来看看") is True

    host = FakeHost()
    clock = ManualClock()
    client = _StubMaiGOClient()
    client.context_by_vis["group"]["fresh_topics"] = [
        {
            "id": 21,
            "title": "独眼食人魔考古短片",
            "summary": "把游戏怪物当古代遗骸考古",
            "reaction": "弹幕《瓦是一个生物》笑死",
            "scope_type": "world",
            "epistemic": "confirmed",
            "source_platform": "bilibili",
            "source_url": "https://www.bilibili.com/video/BV1demo777888",
            "visibility": "public",
        },
        {
            "id": 22,
            "title": "他群友近况",
            "summary": "别的群的私密八卦",
            "scope_type": "peer",
            "epistemic": "confirmed",
            "origin_scope": "group:other-stream-999",
            "visibility": "group",
        },
    ]
    plugin = plugin_mod.MaiGOAdapterPlugin(client_factory=lambda _cfg: client, clock_ms=clock, start_background=False)
    plugin._ctx = host.make_context()
    plugin._plugin_config_instance = _make_config()
    await plugin.on_load()

    try:
        # 1. 入站纯表情包 -> 规划前置不应浪费一次 recall_life 请求
        await plugin.track_inbound_message(
            message=_inbound_msg(
                session_id=WHITELIST_STREAM_ID,
                user_id="10001",
                nickname="测试群友甲",
                text="[表情包: 世界观+1,震惊,无语,吐槽,无奈]",
                group_id=WHITELIST_GROUP_ID,
                group_name=WHITELIST_GROUP_NAME,
            )
        )
        items: List[Dict[str, Any]] = [
            {"item_type": "SystemMessageItem", "parts": [{"type": "text", "text": "系统人设"}]},
            {"item_type": "UserMessageItem", "parts": [{"type": "text", "text": "当前时刻指令"}]},
        ]
        plan_res = await plugin.inject_into_planner(session_id=WHITELIST_STREAM_ID, items=items, item_schema_version=1)
        assert client.recall_calls == []
        plan_dyn = plan_res["modified_kwargs"]["items"][-2]["parts"][0]["text"]
        assert "【当前实机状态】你此刻没有在开直播，也没有在运行 Minecraft 游戏客户端" in plan_dyn

        # 2. Replyer 前置同步收到见闻原标题与链接，严格隔离外群 peer，并附未开播/未运行客户端状态
        rep_res = await plugin.inject_into_replyer(session_id=WHITELIST_STREAM_ID, extra_prompt="")
        extra = rep_res["modified_kwargs"]["extra_prompt"]
        assert "独眼食人魔考古短片" in extra
        assert "https://www.bilibili.com/video/BV1demo777888" in extra
        assert "他群友近况" not in extra
        assert "未开播、未运行 Minecraft 客户端" in extra
        assert "在B站刷到手工粘土视频" not in extra
    finally:
        await plugin.on_unload()
