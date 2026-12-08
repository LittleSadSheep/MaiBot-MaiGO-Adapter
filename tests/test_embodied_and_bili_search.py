"""单核具身注意力、播中说话打字避让、群聊公共话题上推直播与现场搜 B 站专项测试。"""

from __future__ import annotations

import json
from typing import Any, Dict, List, Sequence, Tuple

from tests.fake_host import (
    WHITELIST_GROUP_ID,
    WHITELIST_GROUP_NAME,
    WHITELIST_STREAM_ID,
    FakeHost,
    ManualClock,
    load_plugin_module,
)
from tests.test_proactive_board_and_research import _BoardStubClient, _group_inbound

plugin_mod = load_plugin_module()
MaiGOAdapterConfig = plugin_mod.MaiGOAdapterConfig


def _make_embodied_plugin(
    host: FakeHost,
    client: _BoardStubClient,
    clock: ManualClock,
    *,
    sleeps: List[float],
    bili_runner: Any = None,
) -> Any:
    async def fake_sleep(sec: float) -> None:
        sleeps.append(sec)

    plugin = plugin_mod.MaiGOAdapterPlugin(
        client_factory=lambda _cfg: client,
        clock_ms=clock,
        rand_int=lambda lo, _hi: lo,
        async_sleep=fake_sleep,
        bili_runner=bili_runner,
        bot_nickname="麦麦",
        start_background=False,
    )
    cfg = MaiGOAdapterConfig()
    cfg.server.url = "http://127.0.0.1:8768"
    cfg.scope.group_ids = [WHITELIST_GROUP_ID]
    cfg.backfill.enabled = False
    cfg.proactive_share.enabled = False
    cfg.embodied.enabled = True
    cfg.embodied.bili_bin = "bili"
    cfg.embodied.bili_search_cooldown_ms = 10_000
    plugin._ctx = host.make_context()
    plugin._plugin_config_instance = cfg
    return plugin


async def test_live_embodied_load_planner_replyer_and_before_send_coupling() -> None:
    """验证直播高负荷时水群静默引导、单次在播交代收敛以及说话-打字短时避让。"""
    host = FakeHost()
    client = _BoardStubClient()
    clock = ManualClock(1_950_000_000_000)
    sleeps: List[float] = []
    plugin = _make_embodied_plugin(host, client, clock, sleeps=sleeps)
    await plugin.on_load()

    try:
        # 1. 设为正在直播，双手游戏操作中 + 正在开口说话
        client.active_sessions = [
            {
                "checkout_id": "chk-live-77",
                "branch_id": "amaidesu",
                "title": "机械动力搭铁轨",
                "segment_title": "自动化采矿",
                "status": "active",
                "started_at_ms": clock() - 600_000,
                "last_heartbeat_ms": clock(),
                "live_status": {
                    "speaking": True,
                    "hands_busy": True,
                    "attention_load": "high",
                    "current_activity": "正在调试矿车换向站",
                    "last_speech_end_ms": None,
                },
            }
        ]
        await plugin.refresh_once()

        # 2. 群里有人发纯水词、未点名麦麦 -> Planner 注入优先保持静默引导
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u1", "哈哈哈")
        )
        base_items: List[Dict[str, Any]] = [
            {"item_type": "SystemMessageItem", "parts": [{"type": "text", "text": "系统人设"}]},
            {"item_type": "UserMessageItem", "parts": [{"type": "text", "text": "当前命令"}]},
        ]
        plan_noise = await plugin.inject_into_planner(
            session_id=WHITELIST_STREAM_ID,
            items=base_items,
            item_schema_version=1,
        )
        noise_text = plan_noise["modified_kwargs"]["items"][-2]["parts"][0]["text"]
        assert "<maigo-embodied-state>" in noise_text
        assert "优先保持静默" in noise_text
        assert "双手正忙着游戏操作" in noise_text

        # 3. 群里有人直接叫“麦麦”问干嘛呢（本场该群尚未交代在播）-> Replyer 允许顺嘴说在播
        msg_call = _group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u2", "麦麦在干嘛呀怎么回这么慢")
        msg_call["is_mentioned"] = True
        await plugin.track_inbound_message(message=msg_call)

        rep1 = await plugin.inject_into_replyer(session_id=WHITELIST_STREAM_ID, extra_prompt="")
        rep1_txt = rep1["modified_kwargs"]["extra_prompt"]
        assert "不太方便长打字" in rep1_txt

        # 4. send_service.before_send：说话中时触发 typing=True 且短暂异步让步 <3s
        out_msg = {
            "message_id": "out-1",
            "platform": "qq",
            "session_id": WHITELIST_STREAM_ID,
            "processed_plain_text": "在直播呢手忙，急的话来直播间说",
            "is_notify": False,
            "message_info": {
                "group_info": {"group_id": WHITELIST_GROUP_ID, "group_name": WHITELIST_GROUP_NAME},
                "user_info": {"user_id": "bot", "user_nickname": "麦麦"},
            },
        }
        bs1 = await plugin.guard_before_send(message=out_msg, typing=False)
        assert bs1["modified_kwargs"]["typing"] is True
        assert sleeps == [1.8]

        # 5. 出站汇报后该场该群已被记为“已交代过在播” -> 下次同场再被 @ 不再重复引流
        await plugin.report_outbound_speech(sent=True, message=out_msg)
        msg_call2 = _group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u3", "麦麦这个齿轮比怎么算")
        msg_call2["is_mentioned"] = True
        await plugin.track_inbound_message(message=msg_call2)

        rep2 = await plugin.inject_into_replyer(session_id=WHITELIST_STREAM_ID, extra_prompt="")
        assert "无需再次重复交代在播或引流去直播间" in rep2["modified_kwargs"]["extra_prompt"]

        # 6. 非在播且非口播时 before_send 不延迟直接放行
        client.active_sessions = []
        await plugin.refresh_once()
        bs2 = await plugin.guard_before_send(message=out_msg, typing=False)
        assert bs2 == {"action": "continue"}
        assert len(sleeps) == 1
    finally:
        await plugin.on_unload()


async def test_group_public_topic_pushed_to_maigo_only_while_live_and_sanitized() -> None:
    """验证播中白名单群多人共议公共话题时彻底脱敏直写 MaiGO，私聊、反串与个人私事绝不上推。"""
    host = FakeHost()
    client = _BoardStubClient()
    clock = ManualClock(1_951_000_000_000)
    plugin = _make_embodied_plugin(host, client, clock, sleeps=[])
    await plugin.on_load()

    try:
        client.active_sessions = [
            {
                "checkout_id": "chk-live-88",
                "branch_id": "amaidesu",
                "title": "日常直播",
                "status": "active",
                "started_at_ms": clock(),
                "last_heartbeat_ms": clock(),
                "live_status": {},
            }
        ]
        await plugin.refresh_once()

        # 私聊、包含“体检”的私人近况、明显反串句不得进入话题上推
        await plugin.track_inbound_message(
            message={
                "session_id": "private-1",
                "platform": "qq",
                "processed_plain_text": "开源向量检索这几天好火，开源向量检索太强了",
                "message_info": {"user_info": {"user_id": "998877", "user_nickname": "私聊好友"}},
            }
        )
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "998801", "我明天医院体检顺便看看机械动力更新")
        )
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "998802", "狗头反串一下端侧模型太厉害了真的假的")
        )

        # 白名单群内两位群友连发 4 条正常技术讨论（含 @ 与长 QQ 号，必须被清理）
        for sender, txt in (
            ("11223344", "@11223355 最近端侧模型的本地推理速度怎么样"),
            ("11223355", "我测下来端侧模型在消费级显卡跑得飞快"),
            ("11223344", "端侧模型现在的量化工具链比去年省事多了"),
            ("11223355", "对，端侧模型配上本地检索体验确实稳"),
        ):
            await plugin.track_inbound_message(
                message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, sender, txt)
            )

        await plugin.flush_pending_tasks()
        assert len(client.posted_sightings) == 1
        pushed = client.posted_sightings[0]
        assert pushed["scope_type"] == "world"
        assert pushed["visibility"] == "public"
        assert pushed["cross_branch_allowed"] is True
        assert "端侧模型" in pushed["title"]
        assert "11223344" not in json.dumps(pushed, ensure_ascii=False)
        assert "11223355" not in json.dumps(pushed, ensure_ascii=False)
        assert WHITELIST_GROUP_ID not in json.dumps(pushed, ensure_ascii=False)
    finally:
        await plugin.on_unload()


async def test_bili_video_searcher_returns_hot_comments_redacts_ids_and_aborts_on_risk_control() -> None:
    """验证现场搜 B 站视频并补拉热评原句、剥离 mid 与长账号，以及遇到风控立即止损。"""
    host = FakeHost()
    client = _BoardStubClient()
    clock = ManualClock(1_952_000_000_000)
    calls: List[List[str]] = []

    async def fake_runner(argv: Sequence[str], timeout_s: float) -> Tuple[int, str, str]:
        del timeout_s
        args = list(argv)
        calls.append(args)
        if args[1:3] == ["search", "video"] and "风控词" in args[3]:
            return 1, json.dumps({"ok": False, "error": {"code": "risk_control", "message": "HTTP 412"}}), ""
        if args[1:3] == ["search", "video"]:
            return (
                0,
                json.dumps(
                    {
                        "ok": True,
                        "data": {
                            "items": [
                                {
                                    "bvid": "BV1sifeng1234",
                                    "title": "【AI重唱】司凤音乐全网最魔性版本",
                                    "author": {"mid": 3493081687001221, "name": "翻唱UP甲"},
                                    "duration": "02:34",
                                    "desc": "全网刷屏的嗯巴拉巴啦洗脑神曲 QQ群号987654321",
                                }
                            ]
                        },
                    }
                ),
                "",
            )
        if args[1:3] == ["comment", "list"]:
            return (
                0,
                json.dumps(
                    {
                        "ok": True,
                        "data": {
                            "oid": 117745035253988,
                            "items": [
                                {
                                    "rpid": 322502793233,
                                    "user": {"mid": 888999777666, "name": "热评路人"},
                                    "content": "0:42 空耳巴拉巴啦把啦蹦直接笑醒，加群123456789讨论",
                                    "like": 4200,
                                }
                            ],
                        },
                    }
                ),
                "",
            )
        raise AssertionError(f"未预期命令行: {args}")

    plugin = _make_embodied_plugin(host, client, clock, sleeps=[], bili_runner=fake_runner)
    await plugin.on_load()

    try:
        # 1. 正常搜索并返回视频链接与高赞热评，彻底剥离 mid / rpid / 群号，保留 BV 号与 0:42 时间戳
        res = await plugin.handle_search_bilibili_video(query="司凤音乐 巴拉巴拉")
        assert res["success"] is True
        assert res["found"] is True
        assert res["url"] == "https://www.bilibili.com/video/BV1sifeng1234"
        content = res["content"]
        assert "0:42 空耳巴拉巴啦把啦蹦直接笑醒" in content
        assert "4200赞" in content
        assert "3493081687001221" not in content
        assert "888999777666" not in content
        assert "117745035253988" not in content
        assert "987654321" not in content
        assert "123456789" not in content
        assert len(calls) == 2

        # 2. 短冷却内不重复发进程
        res_cd = await plugin.handle_search_bilibili_video(query="机械动力")
        assert res_cd.get("throttled") is True
        assert len(calls) == 2

        # 3. 遇风控错误立即温和止损，绝不重试
        clock.advance(20_000)
        res_rc = await plugin.handle_search_bilibili_video(query="风控词测试")
        assert res_rc["success"] is False
        assert "风控" in res_rc["error"]
        assert len(calls) == 3
    finally:
        await plugin.on_unload()
