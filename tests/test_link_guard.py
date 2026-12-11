"""出站链接守卫：只放行有出处的链接、限制同群连发、查证链接直达回复器。"""

from __future__ import annotations

import json
import sys
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional, Sequence, Tuple

from tests.fake_host import (
    WHITELIST_GROUP_ID,
    WHITELIST_STREAM_ID,
    FakeHost,
    ManualClock,
    load_plugin_module,
)
from tests.test_embodied_and_bili_search import _make_embodied_plugin
from tests.test_proactive_board_and_research import _BoardStubClient, _group_inbound

plugin_mod = load_plugin_module()
link_guard_mod = sys.modules[f"{plugin_mod.__name__}.link_guard"]

_TZ = timezone(timedelta(hours=8))


def _ts_ms(year: int, month: int, day: int, hour: int, minute: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, tzinfo=_TZ).timestamp() * 1000)


def _outbound(text: str, *, session_id: str = WHITELIST_STREAM_ID, group_id: str = WHITELIST_GROUP_ID) -> Dict[str, Any]:
    return {
        "message_id": f"out-{abs(hash(text)) % 100000}",
        "platform": "qq",
        "session_id": session_id,
        "processed_plain_text": text,
        "is_notify": False,
        "message_info": {
            "group_info": {"group_id": group_id, "group_name": "测试群"},
            "user_info": {"user_id": "bot", "user_nickname": "测试bot"},
        },
    }


# ---------------------------------------------------------------------------
# 链接守卫本体
# ---------------------------------------------------------------------------


def test_extract_urls_strips_trailing_punctuation_and_keeps_order() -> None:
    text = "看这个 https://example.org/a/b。还有（https://example.net/x?y=1），以及重复 https://example.org/a/b"
    assert link_guard_mod.extract_urls(text) == ["https://example.org/a/b", "https://example.net/x?y=1"]


def test_unknown_link_is_blocked_until_it_shows_up_in_context() -> None:
    clock = ManualClock(1_800_000_000_000)
    guard = link_guard_mod.LinkGuard(clock_ms=clock, group_link_cooldown_ms=0)
    reply = "这个才叫赛博玩具 https://toy.example.com/"
    assert guard.check_outbound(reply, group_id="g1") is not None

    # 群里有人先发过同一个链接（忽略 www、查询参数与末尾斜杠差异）后即可放行
    guard.record_text("你们看 http://www.toy.example.com?utm=1")
    assert guard.check_outbound(reply, group_id="g1") is None

    # 超过保质期后重新变成没有出处
    clock.advance(13 * 60 * 60 * 1000)
    assert guard.check_outbound(reply, group_id="g1") is not None


def test_allowed_prefix_matches_exact_path_boundary() -> None:
    guard = link_guard_mod.LinkGuard(allowed_url_prefixes=["https://live.example.org/123"], group_link_cooldown_ms=0)
    assert guard.check_outbound("来看 https://live.example.org/123") is None
    assert guard.check_outbound("来看 https://live.example.org/123?from=x") is None
    # 前缀必须在路径边界上匹配，不能把 /1234 当成 /123
    assert guard.check_outbound("来看 https://live.example.org/1234") is not None


def test_group_link_cooldown_and_explicit_request_exemption() -> None:
    clock = ManualClock(1_800_000_000_000)
    guard = link_guard_mod.LinkGuard(clock_ms=clock, group_link_cooldown_ms=20 * 60_000)
    guard.record_text("https://a.example.com/1 https://b.example.com/2")

    first = "https://a.example.com/1 这个不错"
    assert guard.check_outbound(first, group_id="g1") is None
    guard.note_outbound_sent(first, group_id="g1")

    second = "https://b.example.com/2 这个也行"
    # 刚发过链接：同群被拦，换个群不受影响
    assert guard.check_outbound(second, group_id="g1") is not None
    assert guard.check_outbound(second, group_id="g2") is None
    # 对方明确索要链接时放行；但没有出处的链接即使被索要也不放行
    assert guard.check_outbound(second, group_id="g1", asked_for_link=True) is None
    assert guard.check_outbound("https://c.example.com/3", group_id="g1", asked_for_link=True) is not None
    # 冷却结束后放行
    clock.advance(21 * 60_000)
    assert guard.check_outbound(second, group_id="g1") is None


def test_asks_for_link_detects_explicit_requests() -> None:
    assert link_guard_mod.asks_for_link("链接发我一下")
    assert link_guard_mod.asks_for_link("这个在哪看")
    assert not link_guard_mod.asks_for_link("来点好看的")
    assert not link_guard_mod.asks_for_link("还有赛博玩具")


# ---------------------------------------------------------------------------
# 插件层：出站前拦截、冷却与索要放行
# ---------------------------------------------------------------------------


async def test_before_send_blocks_invented_link_and_throttles_chained_links() -> None:
    host = FakeHost()
    client = _BoardStubClient()
    clock = ManualClock(_ts_ms(2026, 12, 11, 14, 0))
    plugin = _make_embodied_plugin(host, client, clock, sleeps=[])
    await plugin.on_load()
    try:
        # 群友先后发了两个链接，它们都算有出处
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u1", "看看这个 https://example.org/known-a")
        )
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u2", "还有这个 https://example.org/known-b")
        )

        # 凭记忆编出来的网址：整条拦下
        invented = await plugin.guard_before_send(message=_outbound("这个才叫赛博玩具 https://invented.example.com/"), typing=False)
        assert invented == {"action": "abort"}

        # 有出处的链接：放行，并在真正发出后开始计同群冷却
        ok_msg = _outbound("这个不错 https://example.org/known-a")
        assert (await plugin.guard_before_send(message=ok_msg, typing=False))["action"] == "continue"
        await plugin.report_outbound_speech(sent=True, message=ok_msg)

        # 几分钟内同群再发另一个链接：被冷却拦下
        clock.advance(3 * 60_000)
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u3", "来点好看的")
        )
        chained = _outbound("这个也行 https://example.org/known-b")
        assert await plugin.guard_before_send(message=chained, typing=False) == {"action": "abort"}

        # 对方明确索要链接后放行
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u3", "第二个的链接发我一下")
        )
        assert (await plugin.guard_before_send(message=chained, typing=False))["action"] == "continue"

        # 不带链接的普通回复不受影响
        plain = _outbound("在呢，怎么了")
        assert (await plugin.guard_before_send(message=plain, typing=False))["action"] == "continue"
    finally:
        await plugin.on_unload()


async def test_planner_request_links_count_as_sourced_and_guard_can_be_disabled() -> None:
    host = FakeHost()
    client = _BoardStubClient()
    clock = ManualClock(_ts_ms(2026, 12, 11, 14, 0))
    plugin = _make_embodied_plugin(host, client, clock, sleeps=[])
    await plugin.on_load()
    try:
        # 规划请求里的系统任务、聊天消息与工具结果里的链接算有出处；推理与草稿里的不算
        items = [
            {"item_type": "SystemMessageItem", "parts": [{"type": "text", "text": "开播地址 https://live.example.org/1"}]},
            {"item_type": "FunctionCallOutputItem", "output": "查到 https://news.example.org/post/9"},
            {"item_type": "ReasoningItem", "text_parts": ["我猜是 https://guess.example.org/z"]},
            {"item_type": "AssistantMessageItem", "parts": [{"type": "text", "text": "https://draft.example.org/q"}]},
        ]
        await plugin.inject_into_planner(session_id=WHITELIST_STREAM_ID, items=items, item_schema_version=1)
        guard = plugin._link_guard
        assert guard.is_known("https://live.example.org/1")
        assert guard.is_known("https://news.example.org/post/9")
        assert not guard.is_known("https://guess.example.org/z")
        assert not guard.is_known("https://draft.example.org/q")

        plugin._plugin_config_instance.link_guard.enabled = False
        await plugin.on_config_update("self", {}, "v2")
        out = await plugin.guard_before_send(message=_outbound("随便 https://guess.example.org/z"), typing=False)
        assert out["action"] == "continue"
    finally:
        await plugin.on_unload()


async def test_lookup_links_go_straight_to_replyer_and_expire() -> None:
    """联网查证拿到的网址直接交给回复器，不再只靠规划器的文字转述。"""
    host = FakeHost()
    client = _BoardStubClient()
    clock = ManualClock(_ts_ms(2026, 12, 11, 14, 0))

    async def fake_hermes_runner(
        argv: Sequence[str],
        timeout_s: float,
        env: Optional[Dict[str, str]] = None,
    ) -> Tuple[int, str, str]:
        del timeout_s, env
        if list(argv)[1:2] == ["--print-runtime-command"]:
            return 0, json.dumps(["/opt/hermes/bin/python3", "-I", "-c", "pass"]), ""
        payload = {
            "success": True,
            "data": {
                "web": [
                    {
                        "title": "某开源桌面机器人",
                        "description": "硬件软件全开源",
                        "url": "https://repo.example.com/robot",
                    }
                ]
            },
        }
        return 0, "__HERMES_WEB_RES__" + json.dumps(payload, ensure_ascii=False), ""

    plugin = _make_embodied_plugin(
        host, client, clock, sleeps=[], hermes_runner=fake_hermes_runner, hermes_bin="hermes"
    )
    await plugin.on_load()
    try:
        res = await plugin.handle_lookup_unknown_topic(query="赛博玩具 开源项目", stream_id=WHITELIST_STREAM_ID)
        assert res["live_searched"] is True

        rep = await plugin.inject_into_replyer(session_id=WHITELIST_STREAM_ID, extra_prompt="")
        extra = rep["modified_kwargs"]["extra_prompt"]
        assert "【刚联网查证到的可引用链接】" in extra
        assert "https://repo.example.com/robot" in extra

        # 查证到的链接同时算有出处，回复里引用时守卫放行
        msg = _outbound("这个全开源 https://repo.example.com/robot")
        assert (await plugin.guard_before_send(message=msg, typing=False))["action"] == "continue"

        # 超过有效期后不再往回复器里塞
        clock.advance(6 * 60_000)
        rep2 = await plugin.inject_into_replyer(session_id=WHITELIST_STREAM_ID, extra_prompt="")
        extra2 = rep2.get("modified_kwargs", {}).get("extra_prompt", "")
        assert "【刚联网查证到的可引用链接】" not in extra2
    finally:
        await plugin.on_unload()
