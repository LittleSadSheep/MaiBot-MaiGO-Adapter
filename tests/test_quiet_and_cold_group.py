"""静默时段分钟精度、冷群暖场收紧与嫌吵识别回归测试。"""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone

from tests.fake_host import (
    WHITELIST_GROUP_ID,
    WHITELIST_STREAM_ID,
    FakeHost,
    ManualClock,
    load_plugin_module,
)
from tests.test_proactive_board_and_research import (
    _board_msg,
    _BoardStubClient,
    _group_inbound,
    _make_plugin,
)

plugin_mod = load_plugin_module()
context_cache_mod = sys.modules[f"{plugin_mod.__name__}.context_cache"]
embodied_mod = sys.modules[f"{plugin_mod.__name__}.embodied_attention"]

_TZ = timezone(timedelta(hours=8))


def _ts_ms(year: int, month: int, day: int, hour: int, minute: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, tzinfo=_TZ).timestamp() * 1000)


# ---------------------------------------------------------------------------
# 静默时段：00:00~08:30，精确到分钟
# ---------------------------------------------------------------------------


def test_quiet_hours_minute_precision_across_boundaries() -> None:
    check = context_cache_mod.is_in_quiet_hours

    def quiet(hour: int, minute: int) -> bool:
        return check(
            _ts_ms(2026, 12, 11, hour, minute),
            start_hour=0,
            start_minute=0,
            end_hour=8,
            end_minute=30,
            tz_offset_hours=8,
        )

    assert quiet(0, 0)
    assert quiet(0, 9)
    assert quiet(8, 29)
    assert not quiet(8, 30)
    assert not quiet(12, 0)
    assert not quiet(23, 59)
    # 起止完全相同表示不启用
    assert not check(_ts_ms(2026, 12, 11, 3, 0), start_hour=3, start_minute=15, end_hour=3, end_minute=15)


def test_default_quiet_window_is_midnight_to_half_past_eight() -> None:
    cfg = plugin_mod.MaiGOAdapterConfig().proactive_share
    assert (cfg.quiet_start_hour, cfg.quiet_start_minute) == (0, 0)
    assert (cfg.quiet_end_hour, cfg.quiet_end_minute) == (8, 30)


async def test_board_share_waits_for_half_past_eight() -> None:
    host = FakeHost()
    client = _BoardStubClient()
    clock = ManualClock(_ts_ms(2026, 12, 11, 8, 10))
    plugin = await _make_plugin(
        host, client, clock, allowed_groups=[WHITELIST_GROUP_ID], min_delay_s=0, max_delay_s=0
    )
    try:
        client.board_messages_by_vis["group"] = [_board_msg(901, summary="早上刷到的一个开源小工具", created_at_ms=clock())]
        await plugin.refresh_once()
        assert host.trigger_calls == []  # 08:10 仍在静默时段内

        clock.now_ms = _ts_ms(2026, 12, 11, 8, 29)
        await plugin.refresh_once()
        assert host.trigger_calls == []

        clock.now_ms = _ts_ms(2026, 12, 11, 8, 31)
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1
    finally:
        await plugin.on_unload()


# ---------------------------------------------------------------------------
# 冷群暖场收紧
# ---------------------------------------------------------------------------


async def test_cold_group_warmup_skips_emoji_only_tail() -> None:
    host = FakeHost()
    client = _BoardStubClient()
    clock = ManualClock(_ts_ms(2026, 12, 11, 14, 0))
    plugin = await _make_plugin(
        host, client, clock, allowed_groups=[WHITELIST_GROUP_ID], min_delay_s=0, max_delay_s=0
    )
    try:
        # 群里最后一条只有表情包：大家已经没在聊，不适合暖场
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u1", "[表情包: 开心,可爱]")
        )
        clock.advance(30 * 60_000)
        client.board_messages_by_vis["group"] = [_board_msg(902, summary="一个有趣的开源项目", created_at_ms=clock())]
        await plugin.refresh_once()
        assert host.trigger_calls == []

        # 有人说了正经话、又安静了一阵之后，才允许暖场
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u2", "今天天气真不错啊")
        )
        clock.advance(20 * 60_000)
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1
        assert host.trigger_calls[0]["metadata"]["mode"] == "cold_group"
    finally:
        await plugin.on_unload()


async def test_cold_group_warmup_stops_late_but_topic_match_still_allowed() -> None:
    host = FakeHost()
    client = _BoardStubClient()
    clock = ManualClock(_ts_ms(2026, 12, 11, 23, 10))
    plugin = await _make_plugin(
        host, client, clock, allowed_groups=[WHITELIST_GROUP_ID], min_delay_s=0, max_delay_s=0
    )
    try:
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u1", "晚上好呀大家都在吗")
        )
        clock.advance(20 * 60_000)  # 23:30，群里安静了 20 分钟
        client.board_messages_by_vis["group"] = [_board_msg(903, summary="一个有趣的开源项目", created_at_ms=clock())]
        await plugin.refresh_once()
        assert host.trigger_calls == []  # 过了 23 点不再靠暖场冒泡

        # 但群里正聊着相关话题时依然可以接茬
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u2", "最近那个有趣的开源项目你们看了吗")
        )
        clock.advance(30_000)
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1
        assert host.trigger_calls[0]["metadata"]["mode"] == "topic_match"
    finally:
        await plugin.on_unload()


# ---------------------------------------------------------------------------
# 嫌吵识别
# ---------------------------------------------------------------------------


def test_teasing_about_link_dumping_counts_as_hush_signal() -> None:
    pattern = embodied_mod._HUSH_SIGNAL_RE
    assert pattern.search("麦麦搬矢")
    assert pattern.search("别搬屎了")
    assert pattern.search("少发链接")
    assert not pattern.search("今天天气不错")
