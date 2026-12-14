"""真人感主动搬运口袋、六道社交护栏、动态群画像与后台静默查梗回归测试。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

from tests.fake_host import (
    NOTIFY_GROUP_ID,
    NOTIFY_STREAM_ID,
    WHITELIST_GROUP_ID,
    WHITELIST_STREAM_ID,
    FakeHost,
    ManualClock,
    load_plugin_module,
)

plugin_mod = load_plugin_module()
MaiGOAdapterConfig = plugin_mod.MaiGOAdapterConfig
format_dynamic_block = plugin_mod.format_dynamic_block

_TZ = timezone(timedelta(hours=8))


def _ts_ms(year: int, month: int, day: int, hour: int, minute: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, tzinfo=_TZ).timestamp() * 1000)


class _BoardStubClient:
    """支持留言板拉取与静默查梗派单的 MaiGOClient 测试替身。"""

    def __init__(self) -> None:
        self.posted_boards: List[Dict[str, Any]] = []
        self.posted_sightings: List[Dict[str, Any]] = []
        self.board_messages_by_vis: Dict[str, List[Dict[str, Any]]] = {"public": [], "group": [], "private": []}
        self.active_sessions: List[Dict[str, Any]] = []

    async def post_events(self, events: List[Dict[str, Any]]) -> Dict[str, Any]:
        return {"accepted": len(events)}

    async def post_sighting(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        self.posted_sightings.append(dict(payload))
        return {"ok": True, "deduplicated": False, "topic_id": 700 + len(self.posted_sightings)}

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
        del branch_id, if_brief_etag, active_actors, save_id, include_topics, context_scope
        return {
            "brief_etag": f"etag-{target_visibility}",
            "stable_brief": "今日经历简报",
            "live_context": "",
            "actor_cards": [],
            "fresh_topics": [],
            "open_promises": [],
            "board_messages": list(self.board_messages_by_vis.get(target_visibility, ())),
            "active_sessions": list(self.active_sessions),
        }

    async def consume_topic(self, topic_id: int, *, branch_id: str) -> Dict[str, Any]:
        return {"ok": True, "topic_id": topic_id, "branch_id": branch_id}

    async def recall_life(self, **kwargs: Any) -> str:
        del kwargs
        return ""

    async def relay_signal(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        return {"ok": True, "payload": payload}

    async def patch_signal(self, checkout_id: str, signal_id: int, payload: Dict[str, Any]) -> Dict[str, Any]:
        return {"ok": True, "checkout_id": checkout_id, "signal_id": signal_id, "payload": payload}

    async def post_board(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        self.posted_boards.append(dict(payload))
        return {"ok": True, "message": {"id": 500 + len(self.posted_boards)}}

    async def close(self) -> None:
        return None


def _group_inbound(group_id: str, stream_id: str, user_id: str, text: str) -> Dict[str, Any]:
    return {
        "session_id": stream_id,
        "platform": "qq",
        "processed_plain_text": text,
        "message_info": {
            "group_info": {"group_id": group_id, "group_name": f"群-{group_id}"},
            "user_info": {"user_id": user_id, "user_nickname": f"群友-{user_id}"},
        },
    }


def _board_msg(
    msg_id: int,
    *,
    summary: str,
    reaction: str = "有点离谱",
    url: str = "https://www.bilibili.com/video/BV1demo123456",
    title: str = "测试魔性视频",
    source_branch: str = "bilibili_ops",
    visibility: str = "public",
    created_at_ms: int = 0,
) -> Dict[str, Any]:
    return {
        "id": msg_id,
        "source_branch": source_branch,
        "visibility": visibility,
        "kind": "browsed",
        "summary": summary,
        "reaction": reaction,
        "created_at_ms": created_at_ms,
        "materials": [{"kind": "link", "url": url, "title": title}] if url else [],
    }


async def _make_plugin(
    host: FakeHost,
    client: _BoardStubClient,
    clock: ManualClock,
    *,
    allowed_groups: List[str],
    min_delay_s: int = 60,
    max_delay_s: int = 60,
    daily_limit: int = 3,
    stash_ttl_min: int = 300,
    overnight_catchup_limit: int = 1,
    quiet_hours: Optional[Tuple[int, int, int, int]] = None,
) -> Any:
    plugin = plugin_mod.MaiGOAdapterPlugin(
        client_factory=lambda _cfg: client,
        clock_ms=clock,
        rand_int=lambda lo, _hi: lo,
        start_background=False,
    )
    cfg = MaiGOAdapterConfig()
    cfg.server.url = "http://127.0.0.1:8768"
    cfg.scope.group_ids = list(allowed_groups)
    cfg.scope.public_fallback_groups = True
    cfg.scope.sync_private = True
    cfg.backfill.enabled = False
    cfg.proactive_share.enabled = True
    cfg.proactive_share.allowed_group_ids = list(allowed_groups)
    cfg.proactive_share.min_delay_seconds = min_delay_s
    cfg.proactive_share.max_delay_seconds = max_delay_s
    cfg.proactive_share.daily_limit = daily_limit
    cfg.proactive_share.stash_ttl_minutes = stash_ttl_min
    cfg.proactive_share.overnight_catchup_limit = overnight_catchup_limit
    if quiet_hours is not None:
        qs_h, qs_m, qe_h, qe_m = quiet_hours
        cfg.proactive_share.quiet_start_hour = qs_h
        cfg.proactive_share.quiet_start_minute = qs_m
        cfg.proactive_share.quiet_end_hour = qe_h
        cfg.proactive_share.quiet_end_minute = qe_m
    plugin._ctx = host.make_context()
    plugin._plugin_config_instance = cfg
    await plugin.on_load()
    return plugin


async def test_stash_random_delay_topic_match_cold_group_and_single_target() -> None:
    """验证待分享口袋随机延迟、热闹暂缓、同类话题撞车择优单发、原链接透传与冷群暖场。"""
    host = FakeHost()
    client = _BoardStubClient()
    # 2026-12-08 14:00+08:00 白天正常时段
    clock = ManualClock(_ts_ms(2026, 12, 8, 14, 0))
    plugin = await _make_plugin(
        host,
        client,
        clock,
        allowed_groups=[WHITELIST_GROUP_ID, NOTIFY_GROUP_ID],
        min_delay_s=60,
        max_delay_s=60,
    )
    try:
        # 群 10001 正在热闹聊无关话题（做晚饭）；群 88888 正好聊到“格雷科技”和“模组”
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u1", "今晚点外卖吃什么好呀")
        )
        await plugin.track_inbound_message(
            message=_group_inbound(NOTIFY_GROUP_ID, NOTIFY_STREAM_ID, "u2", "最近格雷科技模组的供电线路又炸了")
        )

        url = "https://www.bilibili.com/video/BV1greg987654"
        client.board_messages_by_vis["group"] = [
            _board_msg(
                101,
                summary="刷到一个格雷科技模组离谱自动化产线实况",
                reaction="这套电线排布简直抽象艺术",
                url=url,
                title="格雷科技离谱产线",
                created_at_ms=clock(),
            )
        ]

        # 1. 刚收进待分享口袋，尚未过 60 秒随机延迟 -> 暂不触发，避免刚发就秒转
        await plugin.refresh_once()
        assert host.trigger_calls == []
        assert plugin._proactive_board.stash_size == 1

        # 2. 过了 65 秒随机延迟 -> 群 88888 刚好撞车“格雷科技/模组”，单条只发往 88888（绝不群发给 10001）
        clock.advance(65_000)
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1
        call = host.trigger_calls[0]
        assert call["stream_id"] == NOTIFY_STREAM_ID
        assert call["reason"] == "maigo_board_share"
        assert call["metadata"]["mode"] == "topic_match"
        assert url in call["intent"]
        assert "就什么都不发" in call["intent"]
        # 板上预写的反应不再往下传，避免被原样复述
        assert "这套电线排布简直抽象艺术" not in call["intent"]
        assert "你当时顺手的想法" not in call["intent"]
        assert "群友A：最近格雷科技模组的供电线路又炸了" in call["intent"]
        assert plugin._proactive_board.stash_size == 0
        # 模拟 Maisaka 通过预演实际把这条主动分享发出群聊，核销待确认凭证
        plugin._proactive_board.record_self_reply(group_id=NOTIFY_GROUP_ID)

        # 3. 再来一条与两群当前话题都无关的分享 -> 群 10001 刚在 1 分钟前说过话（热闹避让）暂缓
        client.board_messages_by_vis["group"] = [
            _board_msg(
                102,
                summary="某独立音游出了魔性鬼畜翻唱合集",
                reaction="笑死这节奏太洗脑",
                url="https://www.bilibili.com/video/BV1music555666",
                created_at_ms=clock(),
            )
        ]
        await plugin.refresh_once()
        clock.advance(70_000)
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1  # 群 10001 还在热闹窗口，88888 处于冷却+无人回应锁
        assert plugin._proactive_board.stash_size == 1

        # 4. 等 16 分钟群 10001 进入冷群窗口 -> 自然在群 10001 暖场发出
        clock.advance(16 * 60_000)
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 2
        assert host.trigger_calls[1]["stream_id"] == WHITELIST_STREAM_ID
        assert host.trigger_calls[1]["metadata"]["mode"] == "cold_group"
    finally:
        await plugin.on_unload()


async def test_quiet_hours_overnight_rescue_live_skip_self_busy_and_daytime_expiry() -> None:
    """验证深夜免打扰、隔夜素材次日限量补发、播中避让、自身密集聊天避让与清醒 5 小时过期。"""
    host = FakeHost()
    client = _BoardStubClient()
    # 2026-12-08 02:30+08:00 深夜免打扰时段
    clock = ManualClock(_ts_ms(2026, 12, 8, 2, 30))
    plugin = await _make_plugin(
        host,
        client,
        clock,
        allowed_groups=[WHITELIST_GROUP_ID],
        min_delay_s=0,
        max_delay_s=0,
        stash_ttl_min=300,  # 清醒时间 5 小时
    )
    try:
        # 1. 凌晨 02:30 收到两条分享 -> 深夜免打扰拦截，但照常入袋（保质期暂停计时）
        client.board_messages_by_vis["group"] = [
            _board_msg(201, summary="凌晨刷到一条奇葩新闻", created_at_ms=clock()),
            _board_msg(203, summary="凌晨刷到一条冷知识", created_at_ms=clock()),
        ]
        await plugin.refresh_once()
        assert host.trigger_calls == []
        assert plugin._proactive_board.stash_size == 2

        # 2. 早上 09:05 解禁：睡着 6 小时不计入保质期（清醒仅 35 分钟），隔夜补发第 1 条
        clock.now_ms = _ts_ms(2026, 12, 8, 9, 5)
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1
        call = host.trigger_calls[0]
        assert call["metadata"]["board_message_id"] == 201
        assert call["metadata"]["mode"] == "cold_group"
        # 隔夜素材开场白改为“之前刷”，不再说“刚才”
        assert "之前刷" in call["intent"]
        assert "刚才" not in call["intent"]
        assert plugin._proactive_board.stash_size == 1

        # 3. 第 2 条隔夜素材被每日隔夜补发上限（默认 1 条）挡住，留在口袋
        clock.advance(30_000)
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1
        assert plugin._proactive_board.stash_size == 1

        # 4. 播中避让（俩手一个脑子）：存在健康在播场次时白天新素材暂缓
        client.active_sessions = [
            {"checkout_id": "chk-1", "status": "active", "last_heartbeat_ms": clock()}
        ]
        client.board_messages_by_vis["group"] = [
            _board_msg(202, summary="白天刷到一条新奇开源项目", created_at_ms=clock())
        ]
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1
        assert plugin._proactive_board.stash_size == 2

        # 5. 下播后，但麦麦刚刚 30 秒内连发 2 条群回复（高强度聊天）-> 依然暂缓
        client.active_sessions = []
        plugin._proactive_board.record_self_reply(group_id=WHITELIST_GROUP_ID)
        clock.advance(20_000)
        plugin._proactive_board.record_self_reply(group_id=WHITELIST_GROUP_ID)
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1

        # 6. 群友开口解除无人回应锁；等同群 3 小时冷却结束后，白天素材 202 顺利触发
        clock.now_ms = _ts_ms(2026, 12, 8, 9, 10)
        plugin._proactive_board.record_human_activity(
            group_id=WHITELIST_GROUP_ID, sender_id="u1", text="早上好呀"
        )
        clock.now_ms = _ts_ms(2026, 12, 8, 12, 10)
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 2
        assert host.trigger_calls[1]["metadata"]["board_message_id"] == 202
        # 白天素材没睡过免打扰时段，开场白仍是“刚才空闲刷”
        assert "刚才空闲刷" in host.trigger_calls[1]["intent"]

        # 7. 清醒时间满 5 小时自然作废：隔夜素材 203 清醒 6 小时过保 -> 不积压补发
        clock.now_ms = _ts_ms(2026, 12, 8, 14, 31)
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 2
        assert plugin._proactive_board.stash_size == 0
    finally:
        await plugin.on_unload()


async def test_overnight_catchup_limit_zero_blocks_rescue_only() -> None:
    """overnight_catchup_limit=0 时隔夜素材不再补发并自然作废，白天素材不受影响。"""
    host = FakeHost()
    client = _BoardStubClient()
    clock = ManualClock(_ts_ms(2026, 12, 8, 2, 30))
    plugin = await _make_plugin(
        host,
        client,
        clock,
        allowed_groups=[WHITELIST_GROUP_ID],
        min_delay_s=0,
        max_delay_s=0,
        overnight_catchup_limit=0,
    )
    try:
        # 凌晨入袋 -> 免打扰拦截
        client.board_messages_by_vis["group"] = [
            _board_msg(301, summary="凌晨刷到一条离谱新闻", created_at_ms=clock())
        ]
        await plugin.refresh_once()
        assert host.trigger_calls == []
        assert plugin._proactive_board.stash_size == 1

        # 早上解禁：隔夜补发上限为 0 -> 不发；清醒 5 小时后自然作废
        clock.now_ms = _ts_ms(2026, 12, 8, 9, 5)
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 0
        assert plugin._proactive_board.stash_size == 1
        clock.now_ms = _ts_ms(2026, 12, 8, 14, 31)
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 0
        assert plugin._proactive_board.stash_size == 0

        # 白天新素材照常触发（隔夜上限不影响当天清醒素材）
        client.board_messages_by_vis["group"] = [
            _board_msg(302, summary="白天刷到一条新模组发布", created_at_ms=clock())
        ]
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1
        assert host.trigger_calls[0]["metadata"]["board_message_id"] == 302
        assert "刚才空闲刷" in host.trigger_calls[0]["intent"]
    finally:
        await plugin.on_unload()


async def test_quiet_overlap_cross_midnight_and_disabled() -> None:
    """跨零点免打扰窗口的重叠计算与清醒时间过期，以及起止相同视为不启用。"""
    host = FakeHost()
    client = _BoardStubClient()
    clock = ManualClock(_ts_ms(2026, 12, 8, 22, 0))
    plugin = await _make_plugin(
        host,
        client,
        clock,
        allowed_groups=[WHITELIST_GROUP_ID],
        quiet_hours=(23, 0, 7, 0),
    )
    try:
        board = plugin._proactive_board
        # 23:30 -> 次日 06:00 落在 23:00-07:00 窗口内：30 分钟 + 6 小时
        assert board._quiet_overlap_ms(_ts_ms(2026, 12, 8, 23, 30), _ts_ms(2026, 12, 9, 6, 0)) == 23_400_000
        # 白天区间与窗口无交集
        assert board._quiet_overlap_ms(_ts_ms(2026, 12, 8, 10, 0), _ts_ms(2026, 12, 8, 11, 0)) == 0
        # 只蹭到窗口尾部 30 分钟（窗口从前一天 23:00 起跨到当天 07:00）
        assert board._quiet_overlap_ms(_ts_ms(2026, 12, 9, 6, 30), _ts_ms(2026, 12, 9, 8, 0)) == 1_800_000
        # 跨一整夜：22:00 -> 次日 08:00 命中 23:00-07:00 全窗 8 小时
        assert board._quiet_overlap_ms(_ts_ms(2026, 12, 8, 22, 0), _ts_ms(2026, 12, 9, 8, 0)) == 28_800_000
        # 跨两天则累加两夜的完整窗口
        assert board._quiet_overlap_ms(_ts_ms(2026, 12, 8, 10, 0), _ts_ms(2026, 12, 10, 10, 0)) == 57_600_000

        # 清醒时间过期：22:00 入袋素材睡 8 小时后，次日 10:00 清醒 4 小时仍存活，12:00 清醒 6 小时过保
        # （用健康在播场次挡住触发，只考察留存与过期）
        clock.now_ms = _ts_ms(2026, 12, 9, 10, 0)
        client.active_sessions = [
            {"checkout_id": "chk-1", "status": "active", "last_heartbeat_ms": clock()}
        ]
        client.board_messages_by_vis["group"] = [
            _board_msg(401, summary="深夜刷到一条资源汇总", created_at_ms=_ts_ms(2026, 12, 8, 22, 0))
        ]
        await plugin.refresh_once()
        assert plugin._proactive_board.stash_size == 1
        clock.now_ms = _ts_ms(2026, 12, 9, 12, 0)
        client.active_sessions[0]["last_heartbeat_ms"] = clock()
        await plugin.refresh_once()
        assert plugin._proactive_board.stash_size == 0
    finally:
        await plugin.on_unload()

    # 起止时刻完全相同表示不启用免打扰：任意跨度的窗口重叠都为 0
    host2 = FakeHost()
    client2 = _BoardStubClient()
    clock2 = ManualClock(_ts_ms(2026, 12, 8, 10, 0))
    plugin2 = await _make_plugin(
        host2,
        client2,
        clock2,
        allowed_groups=[WHITELIST_GROUP_ID],
        quiet_hours=(5, 0, 5, 0),
    )
    try:
        assert plugin2._proactive_board._quiet_overlap_ms(
            _ts_ms(2026, 12, 8, 0, 0), _ts_ms(2026, 12, 9, 23, 0)
        ) == 0
    finally:
        await plugin2.on_unload()


async def test_unanswered_lock_human_unlock_daily_limit_and_privacy_isolation() -> None:
    """验证无人回应自动闭嘴、真人开口解锁、每日上限重置与私密留言绝不进群。"""
    host = FakeHost()
    client = _BoardStubClient()
    clock = ManualClock(_ts_ms(2026, 12, 8, 10, 0))
    plugin = await _make_plugin(
        host,
        client,
        clock,
        allowed_groups=[WHITELIST_GROUP_ID],
        min_delay_s=0,
        max_delay_s=0,
        daily_limit=1,
    )
    try:
        # 1. 私密留言即使出现在 private 视图也绝不能进入群聊口袋
        client.board_messages_by_vis["private"] = [
            _board_msg(300, summary="私聊悄悄话绝对不能进群", visibility="private", created_at_ms=clock())
        ]
        client.board_messages_by_vis["group"] = [
            _board_msg(301, summary="群可见的有趣开源玩具", visibility="public", created_at_ms=clock())
        ]
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1
        assert host.trigger_calls[0]["metadata"]["board_message_id"] == 301
        # 模拟 Maisaka 实际把 msg 301 发进了群聊（之后群里无人接话应触发锁定）
        plugin._proactive_board.record_self_reply(group_id=WHITELIST_GROUP_ID)

        # 2. 次日 10:00（已过 24 小时冷却与每日上限重置），但群里一直没人回应 -> 无人回应锁继续拦住
        clock.now_ms = _ts_ms(2026, 12, 9, 10, 0)
        client.board_messages_by_vis["group"] = [
            _board_msg(302, summary="第二天的新奇科技演示", visibility="public", created_at_ms=clock())
        ]
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1
        assert plugin._proactive_board.stash_size == 1

        # 3. 群里有真人开口说话 -> 无人回应锁立刻解除；安静 20 分钟进入冷群窗口后顺利发出
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u9", "早上好呀")
        )
        clock.advance(20 * 60_000)
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 2
        assert host.trigger_calls[1]["metadata"]["board_message_id"] == 302
    finally:
        await plugin.on_unload()


async def test_dynamic_group_profile_confidence_anti_sarcasm_and_url_rendering() -> None:
    """验证动态群画像宁缺毋滥与反串过滤，以及短期见闻透传 TG频道与原链接。"""
    host = FakeHost()
    client = _BoardStubClient()
    clock = ManualClock(_ts_ms(2026, 12, 8, 15, 0))
    plugin = await _make_plugin(host, client, clock, allowed_groups=[WHITELIST_GROUP_ID])
    try:
        # 1. 单人反复刷屏或明显反串句 -> 不应写入高置信度群画像
        for _ in range(4):
            await plugin.track_inbound_message(
                message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u1", "量子波动速读太神了")
            )
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u2", "狗头反串一下，量子波动速读真的假的")
        )
        assert plugin._proactive_board.confident_topics_of(WHITELIST_GROUP_ID) == ()

        # 2. 两名不同群友正常提及“机械动力”累计 3 次 -> 达到高置信度门槛才录入
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u1", "机械动力的新齿轮箱真好玩")
        )
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u2", "机械动力这版本蒸汽机效率高")
        )
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u3", "我也想在机械动力搭一条铁路")
        )
        assert "机械动力" in plugin._proactive_board.confident_topics_of(WHITELIST_GROUP_ID)

        # 3. 短期见闻渲染：支持 telegram -> TG频道 并保留非私密公开原链接
        block = format_dynamic_block(
            fresh_topics=[
                {
                    "title": "SSD 存 KV 论文",
                    "summary": "用 NVMe 存稀疏 KV 达到高吞吐",
                    "scope_type": "world",
                    "epistemic": "confirmed",
                    "source_platform": "telegram",
                    "source_url": "https://t.me/demo_channel/189",
                    "visibility": "public",
                },
                {
                    "title": "私密草稿",
                    "summary": "不该暴露链接",
                    "scope_type": "world",
                    "epistemic": "confirmed",
                    "source_platform": "telegram",
                    "source_url": "https://example.com/secret-999999",
                    "visibility": "private",
                },
            ],
            target_visibility="group",
        )
        assert "来自TG频道" in block
        assert "链接：https://t.me/demo_channel/189" in block
        assert "https://example.com/secret-999999" not in block
    finally:
        await plugin.on_unload()


async def test_lookup_unknown_topic_dispatches_to_hermes_research_with_dedup() -> None:
    """验证 lookup_unknown_topic 静默向 MaiGO 留言板派单给 hermes_research，并具备去重与冷却。"""
    host = FakeHost()
    client = _BoardStubClient()
    clock = ManualClock(_ts_ms(2026, 12, 8, 16, 0))
    plugin = await _make_plugin(host, client, clock, allowed_groups=[WHITELIST_GROUP_ID])
    try:
        # 1. 首次查新梗 -> 成功贴留言给 hermes_research
        res1 = await plugin.handle_lookup_unknown_topic(
            query="司凤音乐是什么梗",
            context_hint="群里连续几个人在刷这个AI翻唱词",
        )
        assert res1["success"] is True
        assert len(client.posted_boards) == 1
        sent = client.posted_boards[0]
        assert sent["to"] == ["hermes_research"]
        assert sent["visibility"] == "group"
        assert sent["actor_role"] == "system"
        assert isinstance(sent["occurred_at_ms"], int)
        assert "司凤音乐是什么梗" in sent["summary"]

        # 2. 短时间内重复查同一个词 -> 命中 6 小时去重不重复发单
        res2 = await plugin.handle_lookup_unknown_topic(query="司凤音乐是什么梗")
        assert res2["success"] is True
        assert res2.get("deduplicated") is True
        assert len(client.posted_boards) == 1

        # 3. 冷却期内查另一个新词 -> 被冷却拦截
        res3 = await plugin.handle_lookup_unknown_topic(query="另一个新热梗")
        assert res3["success"] is True
        assert res3.get("throttled") is True
        assert len(client.posted_boards) == 1

        # 4. 过 3 分钟冷却后查另一个新词 -> 顺利派单
        clock.advance(180_000)
        res4 = await plugin.handle_lookup_unknown_topic(query="另一个新热梗")
        assert res4["success"] is True
        assert len(client.posted_boards) == 2

        # 5. 私聊调用查梗不得向 group 留言板派单（严防私聊语境泄露到群级共享面板）
        clock.advance(180_000)
        res_priv = await plugin.handle_lookup_unknown_topic(
            query="私聊专属新名词",
            context_hint="私聊刚提到的隐私背景",
            is_private=True,
        )
        assert res_priv["success"] is True
        assert res_priv.get("private_isolated") is True
        assert len(client.posted_boards) == 2
    finally:
        await plugin.on_unload()


async def test_proactive_reaction_rehearsal_and_silent_veto_rollback() -> None:
    """验证反应预演带入最近 10 分钟匿名在场群友语境，以及 90s 无出站发言自动回滚冷却与每日上限。"""
    host = FakeHost()
    client = _BoardStubClient()
    clock = ManualClock(_ts_ms(2026, 12, 8, 15, 0))
    plugin = await _make_plugin(
        host,
        client,
        clock,
        allowed_groups=[WHITELIST_GROUP_ID, NOTIFY_GROUP_ID],
        min_delay_s=0,
        max_delay_s=0,
        daily_limit=1,
    )
    try:
        # 1. 在群 10001 模拟两名不同群友在 10 分钟内对话，验证仅带入匿名角色标签（严禁带出真实 QQ 号）
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "888111", "刚下班好困，想看点抽象整活")
        )
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "888222", "有啥魔性音乐推荐吗")
        )
        client.board_messages_by_vis["group"] = [
            _board_msg(
                601,
                summary="魔性抽象 AI 翻唱巴拉巴拉蹦合集",
                reaction="0:42 开始难绷",
                created_at_ms=clock(),
            )
        ]
        clock.advance(60_000)
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1
        intent = host.trigger_calls[0]["intent"]
        assert "群友A：刚下班好困，想看点抽象整活" in intent
        assert "群友B：有啥魔性音乐推荐吗" in intent
        assert "888111" not in intent and "888222" not in intent

        # 此时因 daily_limit=1 暂消耗完毕，再收到一条应被暂留
        client.board_messages_by_vis["group"] = [
            _board_msg(602, summary="另一条整活合集", created_at_ms=clock())
        ]
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1

        # 2. 假设 Maisaka 预演后静默否决（90 秒内未发出任何聊天回复） -> 到 11 分钟后既过 90s 回滚也过 10 分钟轻退避
        clock.advance(11 * 60_000)
        await plugin.refresh_once()
        # 每日额度已回滚、无人回应锁也回滚、3 小时重冷却退化为 10 分钟轻退避 -> 允许向同群或新群再次触发 602
        assert len(host.trigger_calls) == 2
        assert host.trigger_calls[1]["metadata"]["board_message_id"] == 602

        # 3. 本次模拟真实发送，随后即使经过 15 分钟也不会被误回滚
        plugin._proactive_board.record_self_reply(group_id=WHITELIST_GROUP_ID)
        clock.advance(15 * 60_000)
        client.board_messages_by_vis["group"] = [
            _board_msg(603, summary="第三条测试素材", created_at_ms=clock())
        ]
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 2  # 已达 daily_limit=1 且无人回应锁真实保持生效
    finally:
        await plugin.on_unload()


async def test_reply_header_stripped_echo_dedup_and_active_share_replyer_handoff() -> None:
    """验证引用头/表情包噪声剥离、6 小时同群防复读，以及主动分享必带链接直达 Replyer 并于发出后清除。"""
    host = FakeHost()
    client = _BoardStubClient()
    clock = ManualClock(_ts_ms(2026, 12, 9, 10, 0))
    plugin = await _make_plugin(
        host,
        client,
        clock,
        allowed_groups=[WHITELIST_GROUP_ID],
        min_delay_s=0,
        max_delay_s=0,
        daily_limit=3,
    )
    try:
        # 1. 带 [回复了...] 与 [表情包: ...] 的连续发言不再让群画像抽成“麦麦 / 消息 / 回复”
        for uid, txt in (
            ("u1", "[回复了测试 bot 的消息: 上午在聊啥] [表情包: 震惊] @测试bot 最近迷上机械动力铁路了"),
            ("u2", "[回复了测试 bot 的消息: 真的吗] [表情包: 期待] 机械动力铁路的蒸汽机车真酷"),
            ("u1", "[回复了测试 bot 的消息: 是的] 机械动力铁路造起来挺上头"),
        ):
            await plugin.track_inbound_message(
                message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, uid, txt)
            )
        topics = plugin._proactive_board.confident_topics_of(WHITELIST_GROUP_ID)
        for noise_tok in ("麦麦", "消息", "回复", "表情", "表情包"):
            assert noise_tok not in topics
        assert any("机械动力" in tok or "铁路" in tok for tok in topics)

        # 2. 本群 2 小时前已经聊过 AI短片《行吧》+ 同 BV 号 -> 口袋再收到《行吧》留言应直接判定已聊并丢弃，绝不重讲
        await plugin.report_outbound_speech(
            sent=True,
            message={
                "message_id": "self-echo-1",
                "platform": "qq",
                "session_id": WHITELIST_STREAM_ID,
                "processed_plain_text": "刚才刷到AI短片《行吧》太乐了 https://www.bilibili.com/video/BV1demo998877",
                "is_notify": False,
                "message_info": {"user_info": {"user_id": "bot", "user_nickname": "测试bot"}},
            },
        )
        clock.advance(20 * 60_000)
        client.board_messages_by_vis["group"] = [
            _board_msg(
                701,
                summary="AI短片《行吧》：猫卡墙中间的爆笑告白",
                reaction="0:58 弹幕半渡击之",
                url="https://www.bilibili.com/video/BV1demo998877",
                title="AI短片《行吧》",
                created_at_ms=clock(),
            )
        ]
        await plugin.refresh_once()
        assert host.trigger_calls == []
        assert plugin._proactive_board.stash_size == 0

        # 3. 来一条全新的离谱见闻 -> 触发主动分享时 prompt 强制留白四拍，且 Replyer 能拿到必带链接并在真实发出后清除
        client.board_messages_by_vis["group"] = [
            _board_msg(
                702,
                summary="虚构证书机构迁移脚本把私钥截断成首字节",
                reaction="256种可能直接爆破下得了",
                url="https://example.invalid/post/incident-99",
                title="虚构弱私钥事故",
                created_at_ms=clock(),
            )
        ]
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1
        intent = host.trigger_calls[0]["intent"]
        assert "【发不发、怎么发由你判断】" in intent
        assert "有链接必先甩链接" not in intent
        assert "256种可能直接爆破下得了" not in intent

        rep1 = await plugin.inject_into_replyer(session_id=WHITELIST_STREAM_ID, extra_prompt="")
        rep1_txt = rep1["modified_kwargs"]["extra_prompt"]
        assert "【本轮主动分享素材】" in rep1_txt
        assert "https://example.invalid/post/incident-99" in rep1_txt
        # 回复器拿到的只有事实与链接，没有预写的参考点或槽点
        assert "256种可能直接爆破下得了" not in rep1_txt
        assert "参考点" not in rep1_txt
        assert "槽点" not in rep1_txt

        # 真实发出消息后，挂起的本轮主动分享素材应清零，不串扰下一轮普通回复
        plugin._proactive_board.record_self_reply(
            group_id=WHITELIST_GROUP_ID,
            text="https://example.invalid/post/incident-99 256种可能直接爆破下得了",
        )
        rep2 = await plugin.inject_into_replyer(session_id=WHITELIST_STREAM_ID, extra_prompt="")
        assert "【本轮主动分享素材】" not in rep2["modified_kwargs"]["extra_prompt"]
    finally:
        await plugin.on_unload()


async def test_proactive_safety_filters_topic_only_group_and_proactive_guardrails() -> None:
    """验证 X 源与纯搞笑混剪不入待分享口袋、开发群禁冷场硬塞、主动轮清 msg_id/表情包并阻断重复搜网。"""
    host = FakeHost()
    dev_gid = "group-dev-only"
    dev_sid = "stream-dev-only"
    fan_gid = "group-fan-main"
    fan_sid = "stream-fan-main"
    host.streams[dev_gid] = {"stream_id": dev_sid, "group_id": dev_gid, "group_name": "开发测试群"}
    host.streams[fan_gid] = {"stream_id": fan_sid, "group_id": fan_gid, "group_name": "粉丝测试群"}

    client = _BoardStubClient()
    clock = ManualClock(_ts_ms(2026, 12, 9, 13, 0))
    plugin = await _make_plugin(
        host,
        client,
        clock,
        allowed_groups=[dev_gid, fan_gid],
        daily_limit=3,
    )
    plugin._plugin_config_instance.proactive_share.topic_match_only_group_ids = [dev_gid]
    plugin._proactive_board.update_settings(plugin._proactive_share_settings(plugin._plugin_config_instance))

    try:
        # 1. X 风险源、方言搞笑混剪与讣告悼念全部被口袋守门拒收（stash_size=0）
        client.board_messages_by_vis["group"] = [
            _board_msg(
                801,
                source_branch="x_ops",
                summary="外网快讯摘要",
                url="https://x.com/demo_acc/status/1",
                created_at_ms=clock(),
            ),
            _board_msg(
                802,
                source_branch="bilibili_ops",
                summary="方言混剪抽象短片合集",
                reaction="建议直接空耳笑得停不下来",
                url="https://www.bilibili.com/video/BV1comedy001",
                title="抽象方言混剪",
                created_at_ms=clock(),
            ),
            _board_msg(
                803,
                source_branch="bilibili_ops",
                summary="某制作人去世享年51岁回顾",
                url="https://www.bilibili.com/video/BV1obit001",
                created_at_ms=clock(),
            ),
        ]
        await plugin.refresh_once()
        assert plugin._proactive_board.stash_size == 0

        # 2. 合法科技安全素材只配置允许 dev_gid（topic_match_only）且群内冷场无话题交集 -> 绝不硬塞
        plugin._proactive_board.update_settings(
            plugin_mod.ProactiveShareSettings(
                enabled=True,
                allowed_group_ids=(dev_gid,),
                topic_match_only_group_ids=(dev_gid,),
                daily_limit=3,
                min_delay_ms=60_000,
                max_delay_ms=60_000,
            )
        )
        client.board_messages_by_vis["group"] = [
            _board_msg(
                804,
                summary="某证书私钥截取只剩首字节256种可能漏洞",
                reaction="脚本截成1字节太离谱",
                url="https://example.invalid/cve/804",
                title="弱私钥安全事故",
                created_at_ms=clock(),
            )
        ]
        await plugin.refresh_once()
        assert plugin._proactive_board.stash_size == 1
        clock.advance(20 * 60_000)
        await plugin.refresh_once()
        assert host.trigger_calls == []

        # 3. 只有当 dev 群刚好正在聊“私钥”相关话题时，命中 topic_match 才顺势触发；
        #    触发后拦截多余 msg_id/attach_at/attach_emoji，并阻断重复 search_bilibili_video / lookup_unknown_topic
        await plugin.track_inbound_message(
            message=_group_inbound(dev_gid, dev_sid, "u1", "最近私钥生成脚本怎么老出问题")
        )
        await plugin.refresh_once()
        assert len(host.trigger_calls) == 1
        assert host.trigger_calls[0]["metadata"]["mode"] == "topic_match"

        bad_proactive_fc = [
            {
                "item_type": "FunctionCallItem",
                "meta": {"item_id": "fc-pro", "logical_turn_id": "lt-p", "timestamp": "2026-12-09T13:21:00"},
                "tool_call": {
                    "call_id": "cp1",
                    "func_name": "reply",
                    "args": {
                        "msg_id": "old-sticker-id-99",
                        "attach_at": ["u1"],
                        "attach_emoji": {"emotion": "委屈"},
                        "chat_anlyze": "顺嘴接一嘴",
                    },
                    "extra_content": None,
                },
            }
        ]
        sanitized = await plugin.guard_after_planner_response(
            session_id=dev_sid, output_items=bad_proactive_fc, item_schema_version=1
        )
        s_args = sanitized["modified_kwargs"]["output_items"][0]["tool_call"]["args"]
        assert "msg_id" not in s_args
        assert "attach_at" not in s_args
        assert "attach_emoji" not in s_args

        bili_block = await plugin.handle_search_bilibili_video(query="私钥", stream_id=dev_sid)
        lookup_block = await plugin.handle_lookup_unknown_topic(query="私钥事故", stream_id=dev_sid)
        assert bili_block.get("throttled") is True
        assert lookup_block.get("throttled") is True
        assert client.posted_boards == []
    finally:
        await plugin.on_unload()
