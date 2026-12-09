"""单核具身注意力、播中说话打字避让、群聊公共话题上推直播与现场搜 B 站专项测试。"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

from tests.fake_host import (
    NOTIFY_GROUP_ID,
    NOTIFY_STREAM_ID,
    PRIVATE_STREAM_ID,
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
    hermes_runner: Any = None,
    hermes_bin: str = "",
    subscriptions_config_path: str = "",
) -> Any:
    async def fake_sleep(sec: float) -> None:
        sleeps.append(sec)

    plugin = plugin_mod.MaiGOAdapterPlugin(
        client_factory=lambda _cfg: client,
        clock_ms=clock,
        rand_int=lambda lo, _hi: lo,
        async_sleep=fake_sleep,
        bili_runner=bili_runner,
        hermes_runner=hermes_runner,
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
    cfg.research.hermes_bin = hermes_bin
    if subscriptions_config_path:
        cfg.research.subscriptions_config_path = subscriptions_config_path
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


async def test_lookup_unknown_topic_live_hermes_search_and_cache_hit(tmp_path: Path) -> None:
    """验证 lookup_unknown_topic 现场走 Hermes 返回实事依据、透传代理并同时缓存和后台派单。"""
    host = FakeHost()
    client = _BoardStubClient()
    clock = ManualClock(1_953_000_000_000)
    sub_toml = tmp_path / "subscriptions.toml"
    sub_toml.write_text('proxy_url = "http://127.0.0.1:18080"\n', encoding="utf-8")

    probe_calls = 0
    search_calls: List[Tuple[List[str], Optional[Dict[str, str]]]] = []

    async def fake_hermes_runner(
        argv: Sequence[str],
        timeout_s: float,
        env: Optional[Dict[str, str]] = None,
    ) -> Tuple[int, str, str]:
        nonlocal probe_calls
        del timeout_s
        args = list(argv)
        if args[1:2] == ["--print-runtime-command"]:
            probe_calls += 1
            runtime = [
                "/opt/hermes/bin/python3",
                "-I",
                "-c",
                "import sys; sys.path.insert(0, '/opt/hermes/hermes-agent')",
            ]
            return 0, json.dumps(runtime), ""
        search_calls.append((args, env))
        payload = {
            "success": True,
            "data": {
                "web": [
                    {
                        "title": "虚构机构 AlphaCert 私钥熵不足事件",
                        "description": "研究披露测试证书私钥值为 4 引发信任吊销，QQ群87654321 热议三生万物不生四",
                        "url": "https://example.com/security/20261208/alphacert-key-4",
                    }
                ]
            },
        }
        return 0, "__HERMES_WEB_RES__" + json.dumps(payload, ensure_ascii=False), ""

    plugin = _make_embodied_plugin(
        host,
        client,
        clock,
        sleeps=[],
        hermes_runner=fake_hermes_runner,
        hermes_bin="hermes",
        subscriptions_config_path=str(sub_toml),
    )
    await plugin.on_load()

    try:
        # 1. 首次提问某近期离谱实事 -> 现场通过 Hermes 返回报道摘要并派单后台归档
        res1 = await plugin.handle_lookup_unknown_topic(
            query="虚构机构私钥是4事件",
            context_hint="群友提到三生万物不生四背后的安全事故",
        )
        assert res1["success"] is True
        assert res1["live_searched"] is True
        assert probe_calls == 1
        assert len(search_calls) == 1
        cmd_args, cmd_env = search_calls[0]
        assert cmd_args[0] == "/opt/hermes/bin/python3"
        assert cmd_args[4] == "/opt/hermes/hermes-agent"
        assert cmd_args[5] == "虚构机构私钥是4事件"
        assert cmd_env is not None
        assert cmd_env["HTTP_PROXY"] == "http://127.0.0.1:18080"
        assert "192.168.1.203" in cmd_env["NO_PROXY"]
        assert "AlphaCert" in res1["content"]
        assert "https://example.com/security/20261208/alphacert-key-4" in res1["content"]
        assert "87654321" not in res1["content"]
        assert len(client.posted_boards) == 1
        assert client.posted_boards[0]["to"] == ["hermes_research"]

        # 2. 短时间再次查同一词 -> 留言板命中去重，但仍从内存缓存即时拿回实事摘要（不再重复起进程）
        res2 = await plugin.handle_lookup_unknown_topic(query="虚构机构私钥是4事件")
        assert res2["success"] is True
        assert res2["live_searched"] is True
        assert res2.get("deduplicated") is True
        assert "AlphaCert" in res2["content"]
        assert probe_calls == 1
        assert len(search_calls) == 1
        assert len(client.posted_boards) == 1
    finally:
        await plugin.on_unload()


async def test_lookup_unknown_topic_hermes_timeout_and_missing_bin_degrade_gracefully() -> None:
    """验证 Hermes 检索超时或未安装时优雅降级回纯异步留言板派单，不抛异常。"""
    host = FakeHost()
    client = _BoardStubClient()
    clock = ManualClock(1_954_000_000_000)

    async def timeout_runner(
        argv: Sequence[str],
        timeout_s: float,
        env: Optional[Dict[str, str]] = None,
    ) -> Tuple[int, str, str]:
        del timeout_s, env
        if argv[1:2] == ["--print-runtime-command"]:
            return 0, json.dumps(["/opt/hermes/bin/python3"]), ""
        raise asyncio.TimeoutError("simulated search timeout")

    plugin_timeout = _make_embodied_plugin(
        host,
        client,
        clock,
        sleeps=[],
        hermes_runner=timeout_runner,
        hermes_bin="hermes",
    )
    await plugin_timeout.on_load()
    try:
        res_to = await plugin_timeout.handle_lookup_unknown_topic(query="超时降级实事线索")
        assert res_to["success"] is True
        assert "live_searched" not in res_to
        assert len(client.posted_boards) == 1
    finally:
        await plugin_timeout.on_unload()

    # 未安装 hermes（hermes_bin 为空且系统无可执行文件时，传入不存在路径模拟缺失）
    async def missing_runner(
        argv: Sequence[str],
        timeout_s: float,
        env: Optional[Dict[str, str]] = None,
    ) -> Tuple[int, str, str]:
        del argv, timeout_s, env
        raise FileNotFoundError("no such binary")

    plugin_missing = _make_embodied_plugin(
        host,
        client,
        clock,
        sleeps=[],
        hermes_runner=missing_runner,
        hermes_bin="nonexistent-hermes",
    )
    await plugin_missing.on_load()
    try:
        res_miss = await plugin_missing.handle_lookup_unknown_topic(query="缺二进制降级线索")
        assert res_miss["success"] is True
        assert "board_message_id" in res_miss
        assert len(client.posted_boards) == 2
    finally:
        await plugin_missing.on_unload()


class _JargonRecallStubClient(_BoardStubClient):
    """支持按 query 模拟 MaiGO recall_life 返回的黑话联动替身。"""

    def __init__(self, recall_map: Dict[str, str]) -> None:
        super().__init__()
        self.recall_map = dict(recall_map)
        self.recall_calls: List[Dict[str, Any]] = []
        self.open_promises: List[Dict[str, Any]] = []

    async def get_context(self, **kwargs: Any) -> Dict[str, Any]:
        res = await super().get_context(**kwargs)
        res["open_promises"] = list(self.open_promises)
        return res

    async def recall_life(self, **kwargs: Any) -> str:
        self.recall_calls.append(dict(kwargs))
        q = str(kwargs.get("query") or "").strip()
        return self.recall_map.get(q, "未检索到相关记录。")


async def test_jargon_bridge_enriches_meaning_with_literal_maigo_match_only() -> None:
    """验证黑话钩子仅在 MaiGO 公开外界见闻严格字面命中时补充出处，模糊语义结果绝不误污染。"""
    host = FakeHost()
    client = _JargonRecallStubClient(
        {
            "齿轮秘闻梗": (
                "- [#42 · 2026-12-08 得知 · 外界资讯 · 已证实] "
                "齿轮秘闻梗：虚构测试热梗源自蒸汽工坊演示 链接：https://example.com/gear"
            ),
            "模糊语义词": "- [#43 · 2026-12-08 得知 · 外界资讯] 无关的近期实验记录",
        }
    )
    clock = ManualClock(1_955_000_000_000)
    plugin = _make_embodied_plugin(host, client, clock, sleeps=[])
    await plugin.on_load()
    try:
        # 先让白名单会话入栈识别为 group
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u1", "最近大家总聊齿轮秘闻梗")
        )

        # 1. 严格字面命中 -> 将公开出处精简拼入 meaning，且不再重复后台派查
        hook1 = await plugin.bridge_jargon_inference(
            session_id=WHITELIST_STREAM_ID,
            content="齿轮秘闻梗",
            count=4,
            is_jargon=True,
            meaning="群友常用来吐槽模组连锁爆炸的梗",
        )
        assert "modified_kwargs" in hook1
        enriched = hook1["modified_kwargs"]["meaning"]
        assert "外界出处参考：" in enriched
        assert "虚构测试热梗源自蒸汽工坊演示" in enriched
        assert "https://example.com/gear" in enriched
        assert len(client.recall_calls) == 1
        assert client.recall_calls[0]["target_visibility"] == "public"
        assert client.recall_calls[0]["source"] == "world"
        assert client.posted_boards == []

        # 2. 模糊召回文本中不含原词字面匹配（count=2 未达 4 次门槛）-> 原样放行绝不张冠李戴
        hook2 = await plugin.bridge_jargon_inference(
            session_id=WHITELIST_STREAM_ID,
            content="模糊语义词",
            count=2,
            is_jargon=True,
            meaning="本群原意释义",
        )
        assert "modified_kwargs" not in hook2
        await plugin.flush_pending_tasks()
        assert client.posted_boards == []
    finally:
        await plugin.on_unload()


async def test_jargon_bridge_dispatches_unseen_high_freq_and_isolates_private_or_nicknames() -> None:
    """验证未收录高频黑话触发无阻塞后台查证，同时隔离私聊、非白名单群、昵称与长账号。"""
    host = FakeHost()
    client = _JargonRecallStubClient({})
    clock = ManualClock(1_956_000_000_000)
    plugin = _make_embodied_plugin(host, client, clock, sleeps=[])
    await plugin.on_load()
    try:
        # 入栈：白名单群（含已知发言人昵称）、非白名单群、私聊
        await plugin.track_inbound_message(
            message={
                "session_id": WHITELIST_STREAM_ID,
                "platform": "qq",
                "processed_plain_text": "飞艇新热词最近总刷到",
                "message_info": {
                    "group_info": {"group_id": WHITELIST_GROUP_ID, "group_name": WHITELIST_GROUP_NAME},
                    "user_info": {"user_id": "556677", "user_nickname": "阿哲"},
                },
            }
        )
        await plugin.track_inbound_message(
            message=_group_inbound("999999", "stream-other-group", "u9", "非白名单群里的神秘词")
        )
        await plugin.track_inbound_message(
            message={
                "session_id": "private-stream-1",
                "platform": "qq",
                "processed_plain_text": "私聊专属暗语",
                "message_info": {"user_info": {"user_id": "778899", "user_nickname": "好友甲"}},
            }
        )

        # 1. 白名单群未命中 MaiGO 且 count >= 4 -> 异步派单后台查证，标记仅公开梗入库、私梗跳过
        res_wl = await plugin.bridge_jargon_inference(
            session_id=WHITELIST_STREAM_ID,
            content="飞艇新热词",
            count=4,
            is_jargon=True,
            meaning="某种群里讨论的飞行载具流行词",
        )
        assert "modified_kwargs" not in res_wl
        await plugin.flush_pending_tasks()
        assert len(client.posted_boards) == 1
        board_req = client.posted_boards[0]
        assert board_req["to"] == ["hermes_research"]
        assert board_req["visibility"] == "group"
        assert "飞艇新热词" in board_req["summary"]
        assert "纯群内自造私梗则直接跳过不写入 MaiGO" in board_req["reaction"]

        # 2. 非白名单群、私聊、群友昵称、带 @ 或长数字词条、is_jargon=False 一律跳过不查不派
        calls_before = len(client.recall_calls)
        clock.advance(200_000)
        for sid, term, is_j in (
            ("stream-other-group", "非白名单新词", True),
            ("private-stream-1", "私聊暗语词", True),
            (WHITELIST_STREAM_ID, "阿哲", True),
            (WHITELIST_STREAM_ID, "@123456", True),
            (WHITELIST_STREAM_ID, "正常高频常规词", False),
        ):
            r = await plugin.bridge_jargon_inference(
                session_id=sid,
                content=term,
                count=8,
                is_jargon=is_j,
                meaning="任意释义",
            )
            assert "modified_kwargs" not in r
        await plugin.flush_pending_tasks()
        assert len(client.recall_calls) == calls_before
        assert len(client.posted_boards) == 1
    finally:
        await plugin.on_unload()


async def test_daily_social_cues_and_suspend_offline_promises_in_group() -> None:
    """验证日常未开播群聊对纯表情包/复读队形/潜水退让/单字感叹注入退让提示，并挂起待办约定。"""
    host = FakeHost()
    client = _JargonRecallStubClient({"昨晚记忆线索": "- 昨晚聊过的某话题"})
    client.active_sessions = []
    client.open_promises = [
        {"id": 88, "anchor_type": "promise", "content": "下次开播去下界探险", "status": "open"}
    ]
    clock = ManualClock(1_957_000_000_000)
    plugin = _make_embodied_plugin(host, client, clock, sleeps=[])
    await plugin.on_load()

    base_items: List[Dict[str, Any]] = [
        {"item_type": "SystemMessageItem", "parts": [{"type": "text", "text": "系统人设"}]},
        {"item_type": "UserMessageItem", "parts": [{"type": "text", "text": "当前时刻指令"}]},
    ]
    try:
        # 1. 无字思考表情包 -> Planner 提示优先 wait、严禁强扯回昨晚旧话题，且挂起约定；Replyer 不收约定催办
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u101", "[表情包: 思考,疑惑,发呆]")
        )
        p1 = await plugin.inject_into_planner(session_id=WHITELIST_STREAM_ID, items=base_items, item_schema_version=1)
        dyn1 = p1["modified_kwargs"]["items"][-2]["parts"][0]["text"]
        assert "<maigo-social-cue>" in dyn1
        assert "无字表情包/反应图" in dyn1
        assert "挂起中的跨端约定" in dyn1
        rep1 = await plugin.inject_into_replyer(session_id=WHITELIST_STREAM_ID, extra_prompt="")
        assert "下次开播去下界探险" not in rep1["modified_kwargs"]["extra_prompt"]

        # 2. 另一位群友跟队形复读同一表情包 -> 识别 repeat_chain
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u102", "[表情包: 思考,疑惑,发呆]")
        )
        cls2 = plugin._embodied.classification_of(WHITELIST_STREAM_ID)
        assert cls2 is not None and cls2.is_repeat_chain is True
        p2 = await plugin.inject_into_planner(session_id=WHITELIST_STREAM_ID, items=base_items, item_schema_version=1)
        assert "顺着队形复读" in p2["modified_kwargs"]["items"][-2]["parts"][0]["text"]

        # 3. 群友明说“我不知道，我是潜水选手” -> 退让收手信号
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u103", "我不知道，我是潜水选手")
        )
        p3 = await plugin.inject_into_planner(session_id=WHITELIST_STREAM_ID, items=base_items, item_schema_version=1)
        assert "潜水、不知道或退让收手" in p3["modified_kwargs"]["items"][-2]["parts"][0]["text"]

        # 4. 单字“草” -> 低脑力水词退让提示
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u104", "草")
        )
        p4 = await plugin.inject_into_planner(session_id=WHITELIST_STREAM_ID, items=base_items, item_schema_version=1)
        assert "简短感叹/水词" in p4["modified_kwargs"]["items"][-2]["parts"][0]["text"]
    finally:
        await plugin.on_unload()


async def test_silent_wakeup_sanitizes_polling_and_blocks_lookup_self_search() -> None:
    """验证群聊静默唤醒跳过预召回、物理剥离定时自唤醒闹钟与乱艾特，并阻止静默轮次滥用查梗工具。"""
    host = FakeHost()
    client = _JargonRecallStubClient({"长句热议事件回忆": "- 之前查到的某热议事件"})
    search_queries: List[str] = []

    async def fake_hermes(query: str) -> Dict[str, Any]:
        search_queries.append(query)
        return {"available": True, "found": True, "items": [{"title": "x", "url": "https://example.invalid", "snippet": "s"}], "content": "命中"}

    clock = ManualClock(1_958_000_000_000)
    plugin = _make_embodied_plugin(host, client, clock, sleeps=[], hermes_runner=fake_hermes)
    plugin._plugin_config_instance.research.live_search_enabled = True
    await plugin.on_load()

    base_items: List[Dict[str, Any]] = [
        {"item_type": "SystemMessageItem", "parts": [{"type": "text", "text": "系统人设"}]},
        {"item_type": "UserMessageItem", "parts": [{"type": "text", "text": "当前时刻指令"}]},
    ]
    try:
        # 1. 新入站文本触发首次规划与预召回
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u1", "这个长句热议事件回忆挺离谱的")
        )
        await plugin.inject_into_planner(session_id=WHITELIST_STREAM_ID, items=base_items, item_schema_version=1)
        assert len(client.recall_calls) == 1

        # 2. 群内无任何新消息再次进入 Planner（模拟 turn.silence 或 wait 到期）：
        #    跳过预召回 + 下发静默巡检硬约束 + after_response 剥离 wait(seconds) 与 reply(attach_at/wait_seconds)
        p_silent = await plugin.inject_into_planner(session_id=WHITELIST_STREAM_ID, items=base_items, item_schema_version=1)
        assert len(client.recall_calls) == 1
        dyn_silent = p_silent["modified_kwargs"]["items"][-2]["parts"][0]["text"]
        assert "静默巡检/等待到期唤醒" in dyn_silent

        raw_out = [
            {
                "item_type": "FunctionCallItem",
                "meta": {"item_id": "fc-1", "logical_turn_id": "lt-1", "timestamp": "2026-12-09T10:18:00"},
                "tool_call": {"call_id": "c1", "func_name": "wait", "args": {"seconds": 600}, "extra_content": None},
            },
            {
                "item_type": "FunctionCallItem",
                "meta": {"item_id": "fc-2", "logical_turn_id": "lt-1", "timestamp": "2026-12-09T10:18:01"},
                "tool_call": {
                    "call_id": "c2",
                    "func_name": "reply",
                    "args": {"chat_anlyze": "汇报进展", "attach_at": ["m1"], "wait_seconds": 600},
                    "extra_content": None,
                },
            },
        ]
        hook_res = await plugin.guard_after_planner_response(
            session_id=WHITELIST_STREAM_ID,
            output_items=raw_out,
            item_schema_version=1,
        )
        assert hook_res["modified_kwargs"]["item_schema_version"] == 1
        cleaned = hook_res["modified_kwargs"]["output_items"]
        assert cleaned[0]["tool_call"]["args"] == {}
        assert "attach_at" not in cleaned[1]["tool_call"]["args"]
        assert "wait_seconds" not in cleaned[1]["tool_call"]["args"]

        # 3. 静默轮次调用 lookup_unknown_topic 试图自查自身游戏 bug -> 必须直接拦下不搜网不写板
        lu_silent = await plugin.handle_lookup_unknown_topic(
            query="某种虚构模组熔炉异常",
            stream_id=WHITELIST_STREAM_ID,
            group_id=WHITELIST_GROUP_ID,
        )
        assert lu_silent["skipped_self_initiated"] is True
        assert search_queries == []
        assert client.posted_boards == []

        # 4. 若刚刚进群的是单一“草”或纯表情包，同样拦截自嗨搜网
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u2", "草")
        )
        lu_noise = await plugin.handle_lookup_unknown_topic(
            query="虚构排查问题",
            stream_id=WHITELIST_STREAM_ID,
            group_id=WHITELIST_GROUP_ID,
        )
        assert lu_noise["skipped_self_initiated"] is True
        assert search_queries == []

        # 5. 私聊不在群防骚扰范围内：wait(seconds=300) 必须原样放行
        await plugin.track_inbound_message(
            message={
                "session_id": PRIVATE_STREAM_ID,
                "platform": "qq",
                "processed_plain_text": "等我十分钟查一下",
                "message_info": {"user_info": {"user_id": "p1", "user_nickname": "私聊好友"}},
            }
        )
        await plugin.inject_into_planner(session_id=PRIVATE_STREAM_ID, items=base_items, item_schema_version=1)
        await plugin.inject_into_planner(session_id=PRIVATE_STREAM_ID, items=base_items, item_schema_version=1)
        priv_out = [
            {
                "item_type": "FunctionCallItem",
                "meta": {"item_id": "fc-p1", "logical_turn_id": "lt-p1", "timestamp": "2026-12-09T10:19:00"},
                "tool_call": {"call_id": "cp1", "func_name": "wait", "args": {"seconds": 300}, "extra_content": None},
            }
        ]
        priv_res = await plugin.guard_after_planner_response(
            session_id=PRIVATE_STREAM_ID, output_items=priv_out, item_schema_version=1
        )
        assert priv_res == {"action": "continue"}
    finally:
        await plugin.on_unload()


async def test_group_at_guardrails_keep_caller_only_and_strip_unsolicited_before_send() -> None:
    """验证点名呼叫麦麦时仅允许回艾特呼叫者一人，未点名或夹带旁人时前后双钩子一律剥离（开播通知豁免）。"""
    host = FakeHost()
    client = _JargonRecallStubClient({})
    clock = ManualClock(1_959_000_000_000)
    plugin = _make_embodied_plugin(host, client, clock, sleeps=[])
    await plugin.on_load()

    base_items: List[Dict[str, Any]] = [
        {"item_type": "SystemMessageItem", "parts": [{"type": "text", "text": "系统人设"}]},
        {"item_type": "UserMessageItem", "parts": [{"type": "text", "text": "当前时刻指令"}]},
    ]
    try:
        # 1. u201 直接 @ 麦麦求助 -> Planner 想双艾特 [m_caller, m_bystander]，after_response 只留首位
        call_msg = _group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u201", "麦麦看看这个配置对不对")
        call_msg["is_at"] = True
        await plugin.track_inbound_message(message=call_msg)
        await plugin.inject_into_planner(session_id=WHITELIST_STREAM_ID, items=base_items, item_schema_version=1)

        out_double_at = [
            {
                "item_type": "FunctionCallItem",
                "meta": {"item_id": "fc-at", "logical_turn_id": "lt-at", "timestamp": "2026-12-09T10:20:00"},
                "tool_call": {
                    "call_id": "cat1",
                    "func_name": "reply",
                    "args": {"chat_anlyze": "回答提问", "attach_at": ["m-u201", "m-u202"]},
                    "extra_content": None,
                },
            }
        ]
        res_after = await plugin.guard_after_planner_response(
            session_id=WHITELIST_STREAM_ID, output_items=out_double_at, item_schema_version=1
        )
        assert res_after["modified_kwargs"]["output_items"][0]["tool_call"]["args"]["attach_at"] == ["m-u201"]

        # 出站兜底：若 raw_message 夹带了 u202（未呼叫者），仅保留呼叫者 u201 的 at，并清理多余文本
        mixed_out_msg = {
            "message_id": "out-mixed",
            "platform": "qq",
            "session_id": WHITELIST_STREAM_ID,
            "is_notify": False,
            "processed_plain_text": "@群友甲 @路人乙 看着没问题",
            "raw_message": [
                {"type": "at", "data": {"target_user_id": "u201", "target_user_nickname": "群友甲", "target_user_cardname": "群友甲"}},
                {"type": "at", "data": {"target_user_id": "u202", "target_user_nickname": "路人乙", "target_user_cardname": "路人乙"}},
                {"type": "text", "data": " 看着没问题"},
            ],
            "message_info": {
                "group_info": {"group_id": WHITELIST_GROUP_ID, "group_name": WHITELIST_GROUP_NAME},
                "user_info": {"user_id": "bot", "user_nickname": "麦麦"},
            },
        }
        bs_mixed = await plugin.guard_before_send(message=mixed_out_msg, typing=False)
        cleaned_msg = bs_mixed["modified_kwargs"]["message"]
        at_ids = [c["data"]["target_user_id"] for c in cleaned_msg["raw_message"] if c.get("type") == "at"]
        assert at_ids == ["u201"]
        assert "@路人乙" not in cleaned_msg["processed_plain_text"]
        assert "@群友甲" in cleaned_msg["processed_plain_text"]

        # 2. 群里没人叫麦麦，仅路人发了无关短句 -> 出站 before_send 彻底剥离所有 at 与前导空格
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u202", "路过看看")
        )
        unsolicited_msg = {
            "message_id": "out-unsol",
            "platform": "qq",
            "session_id": WHITELIST_STREAM_ID,
            "is_notify": False,
            "processed_plain_text": "@路人乙 昨晚那事我想起来了",
            "raw_message": [
                {"type": "at", "data": {"target_user_id": "u202", "target_user_nickname": "路人乙", "target_user_cardname": "路人乙"}},
                {"type": "text", "data": " 昨晚那事我想起来了"},
            ],
            "message_info": {
                "group_info": {"group_id": WHITELIST_GROUP_ID, "group_name": WHITELIST_GROUP_NAME},
                "user_info": {"user_id": "bot", "user_nickname": "麦麦"},
            },
        }
        bs_unsol = await plugin.guard_before_send(message=unsolicited_msg, typing=False)
        stripped = bs_unsol["modified_kwargs"]["message"]
        assert all(c.get("type") != "at" for c in stripped["raw_message"])
        assert stripped["raw_message"][0]["data"] == "昨晚那事我想起来了"
        assert stripped["processed_plain_text"] == "昨晚那事我想起来了"

        # 3. 开播通知（is_notify=True）豁免，不剥离全体/指定通知 @
        notify_msg = dict(unsolicited_msg, is_notify=True, session_id=NOTIFY_STREAM_ID)
        notify_msg["message_info"] = {
            "group_info": {"group_id": NOTIFY_GROUP_ID, "group_name": "开播通知群"},
            "user_info": {"user_id": "bot", "user_nickname": "麦麦"},
        }
        assert await plugin.guard_before_send(message=notify_msg, typing=False) == {"action": "continue"}
    finally:
        await plugin.on_unload()


async def test_plain_name_mention_strips_at_and_recent_actors_window() -> None:
    """验证句中纯喊名字不放行蓝字 @、raw at 组件仍放行、活跃发言人收紧至 3 分钟窗口及约定对象署名。"""
    host = FakeHost()
    client = _JargonRecallStubClient({})
    clock = ManualClock(1_960_000_000_000)
    plugin = _make_embodied_plugin(host, client, clock, sleeps=[])
    await plugin.on_load()

    base_items: List[Dict[str, Any]] = [
        {"item_type": "SystemMessageItem", "parts": [{"type": "text", "text": "系统人设"}]},
        {"item_type": "UserMessageItem", "parts": [{"type": "text", "text": "当前时刻指令"}]},
    ]
    try:
        # 1. 句中纯提起名字（is_mentioned=True 但 is_at=False）-> direct_call=True 而 explicit_at=False，前后双钩子均剥离 @
        mention_msg = _group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u201", "你们要不要试试麦麦特配置")
        mention_msg["is_mentioned"] = True
        mention_msg["is_at"] = False
        await plugin.track_inbound_message(message=mention_msg)

        cls_mention = plugin._embodied.classification_of(WHITELIST_STREAM_ID)
        assert cls_mention is not None
        assert cls_mention.direct_call is True
        assert cls_mention.explicit_at is False

        await plugin.inject_into_planner(session_id=WHITELIST_STREAM_ID, items=base_items, item_schema_version=1)
        out_with_at = [
            {
                "item_type": "FunctionCallItem",
                "meta": {"item_id": "fc-mention", "logical_turn_id": "lt-m", "timestamp": "2026-12-09T11:00:00"},
                "tool_call": {
                    "call_id": "cm1",
                    "func_name": "reply",
                    "args": {"chat_anlyze": "顺手搭话", "attach_at": ["m-u201"]},
                    "extra_content": None,
                },
            }
        ]
        res_mention = await plugin.guard_after_planner_response(
            session_id=WHITELIST_STREAM_ID, output_items=out_with_at, item_schema_version=1
        )
        cleaned_args = res_mention["modified_kwargs"]["output_items"][0]["tool_call"]["args"]
        assert not cleaned_args.get("attach_at")

        outbound_at_msg = {
            "message_id": "out-plain-mention",
            "platform": "qq",
            "session_id": WHITELIST_STREAM_ID,
            "is_notify": False,
            "processed_plain_text": "@群友甲 来试试看",
            "raw_message": [
                {"type": "at", "data": {"target_user_id": "u201", "target_user_nickname": "群友甲", "target_user_cardname": "群友甲"}},
                {"type": "text", "data": " 来试试看"},
            ],
            "message_info": {
                "group_info": {"group_id": WHITELIST_GROUP_ID, "group_name": WHITELIST_GROUP_NAME},
                "user_info": {"user_id": "bot", "user_nickname": "麦麦"},
            },
        }
        bs_mention = await plugin.guard_before_send(message=outbound_at_msg, typing=False)
        stripped = bs_mention["modified_kwargs"]["message"]
        assert all(c.get("type") != "at" for c in stripped["raw_message"])
        assert stripped["processed_plain_text"] == "来试试看"

        # 2. raw_message 携带指向机器人的显式 at 组件（哪怕 is_at 未置位）-> explicit_at=True，放行回 @ 呼叫者
        raw_at_msg = _group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u201", "@麦麦 看看")
        raw_at_msg["account_id"] = "bot-acc"
        raw_at_msg["is_mentioned"] = True
        raw_at_msg["is_at"] = False
        raw_at_msg["raw_message"] = [
            {"type": "at", "data": {"target_user_id": "bot-acc"}},
            {"type": "text", "data": " 看看"},
        ]
        await plugin.track_inbound_message(message=raw_at_msg)
        cls_raw_at = plugin._embodied.classification_of(WHITELIST_STREAM_ID)
        assert cls_raw_at is not None and cls_raw_at.explicit_at is True

        res_raw_at = await plugin.guard_after_planner_response(
            session_id=WHITELIST_STREAM_ID, output_items=out_with_at, item_schema_version=1
        )
        assert res_raw_at["action"] == "continue"

        # 3. 活跃发言人 3 分钟窗口与人数上限（最多 2 人，超龄旧成员不再触发个人约定）
        clock.advance(200_000)
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u202", "路人乙冒泡")
        )
        assert plugin._tracker.recent_actors_param(WHITELIST_STREAM_ID) == "qq:u202"

        clock.advance(10_000)
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u203", "角色丙紧接着说话")
        )
        assert plugin._tracker.recent_actors_param(WHITELIST_STREAM_ID) == "qq:u203,qq:u202"

        clock.advance(10_000)
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u204", "角色丁也发一句")
        )
        assert plugin._tracker.recent_actors_param(WHITELIST_STREAM_ID) == "qq:u204,qq:u203"

        # 4. 动态约定块对已绑对象的条目标注“仅与在场的XX相关”
        dyn = plugin_mod.format_dynamic_block(
            open_promises=[{"id": 12, "content": "下次帮忙看合成表", "target_person_name": "角色乙"}]
        )
        assert "[约#12 · 仅与在场的角色乙相关] 下次帮忙看合成表" in dyn
    finally:
        await plugin.on_unload()


async def test_compliance_hush_peer_directed_emoji_cooldown_and_recall_cap() -> None:
    """验证 QQ 群出站合规熔断、旁人点对点退避、嫌吵 5 小时真闭嘴冷却、表情包冷却与 recall_life 封顶。"""
    host = FakeHost()
    client = _JargonRecallStubClient({"MC存档": "[昨天] 建好了红石电站"})
    clock = ManualClock(1_970_000_000_000)
    plugin = _make_embodied_plugin(host, client, clock, sleeps=[])
    cfg = plugin._plugin_config_instance
    cfg.proactive_share.enabled = True
    cfg.proactive_share.allowed_group_ids = [WHITELIST_GROUP_ID]
    cfg.proactive_share.hush_cooldown_minutes = 300
    cfg.embodied.emoji_cooldown_seconds = 600
    cfg.embodied.max_recall_per_turn = 2
    cfg.injection.pre_recall_enabled = False
    await plugin.on_load()

    base_items: List[Dict[str, Any]] = [
        {"item_type": "SystemMessageItem", "parts": [{"type": "text", "text": "系统人设"}]},
        {"item_type": "UserMessageItem", "parts": [{"type": "text", "text": "当前指令"}]},
    ]
    try:
        # 1. send_service.before_send 终极合规拦截建政/开盒与零宽混淆，放行正常 MC 讨论
        safe_out = {
            "message_id": "out-safe",
            "platform": "qq",
            "session_id": WHITELIST_STREAM_ID,
            "is_notify": False,
            "processed_plain_text": "机械动力风车今天加到四组帆了",
            "raw_message": [{"type": "text", "data": "机械动力风车今天加到四组帆了"}],
            "message_info": {"group_info": {"group_id": WHITELIST_GROUP_ID, "group_name": WHITELIST_GROUP_NAME}},
        }
        assert (await plugin.guard_before_send(message=safe_out, typing=False))["action"] == "continue"

        pol_out = dict(
            safe_out,
            message_id="out-pol",
            processed_plain_text="今天讨论一下外\u200b交\u200b制\u200b裁和执政党政局",
            raw_message=[{"type": "text", "data": "今天讨论一下外\u200b交\u200b制\u200b裁和执政党政局"}],
        )
        assert await plugin.guard_before_send(message=pol_out, typing=False) == {"action": "abort"}

        # 2. 群友点对点回复/@ 其他群友且未呼唤麦麦 -> peer_directed=True，引导不插嘴
        peer_msg = _group_inbound(
            WHITELIST_GROUP_ID,
            WHITELIST_STREAM_ID,
            "u201",
            "[回复了示例群友甲的消息: 今天天气如何] @示例群友甲 确实降温了",
        )
        peer_msg["raw_message"] = [
            {"type": "reply", "data": {"target_message_sender_id": "u202", "target_message_sender_nickname": "示例群友甲"}},
            {"type": "at", "data": {"target_user_id": "u202"}},
            {"type": "text", "data": " 确实降温了"},
        ]
        peer_msg["account_id"] = "bot-acc"
        await plugin.track_inbound_message(message=peer_msg)
        cls_peer = plugin._embodied.classification_of(WHITELIST_STREAM_ID)
        assert cls_peer is not None
        assert cls_peer.direct_call is False
        assert cls_peer.peer_directed is True

        plan_peer = await plugin.inject_into_planner(
            session_id=WHITELIST_STREAM_ID, items=base_items, item_schema_version=1
        )
        peer_hint = plan_peer["modified_kwargs"]["items"][-2]["parts"][0]["text"]
        assert "点对点 @" in peer_hint
        assert "切勿强行插嘴" in peer_hint

        # 3. recall_life 单轮次数封顶（2次）：第 3 次不击打 MaiGO 直接短路；新消息到达后计数清零
        r1 = await plugin.handle_recall_life(query="MC存档", group_id=WHITELIST_GROUP_ID, stream_id=WHITELIST_STREAM_ID)
        r2 = await plugin.handle_recall_life(query="MC存档", group_id=WHITELIST_GROUP_ID, stream_id=WHITELIST_STREAM_ID)
        r3 = await plugin.handle_recall_life(query="MC存档", group_id=WHITELIST_GROUP_ID, stream_id=WHITELIST_STREAM_ID)
        assert r1.get("throttled") is not True
        assert r2.get("throttled") is not True
        assert r3.get("throttled") is True
        assert len(client.recall_calls) == 2

        clock.advance(5_000)
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u202", "麦麦昨晚直播玩的啥")
        )
        r4 = await plugin.handle_recall_life(query="MC存档", group_id=WHITELIST_GROUP_ID, stream_id=WHITELIST_STREAM_ID)
        assert r4.get("throttled") is not True
        assert len(client.recall_calls) == 3

        # 4. 群表情包冷却：同群未显式 @ 时第一次放行，10 分钟内第二次强行剥离 attach_emoji，显式 @ 豁免
        fc_emoji = [
            {
                "item_type": "FunctionCallItem",
                "meta": {"item_id": "fc-emo", "logical_turn_id": "lt-e", "timestamp": "2026-12-09T12:00:00"},
                "tool_call": {
                    "call_id": "ce1",
                    "func_name": "reply",
                    "args": {"chat_anlyze": "正常接茬", "attach_emoji": {"emotion": "开心"}},
                    "extra_content": None,
                },
            }
        ]
        res_emo1 = await plugin.guard_after_planner_response(
            session_id=WHITELIST_STREAM_ID, output_items=fc_emoji, item_schema_version=1
        )
        assert res_emo1["action"] == "continue" and "modified_kwargs" not in res_emo1

        clock.advance(30_000)
        res_emo2 = await plugin.guard_after_planner_response(
            session_id=WHITELIST_STREAM_ID, output_items=fc_emoji, item_schema_version=1
        )
        assert "attach_emoji" not in res_emo2["modified_kwargs"]["output_items"][0]["tool_call"]["args"]

        # 5. 群友喊停“少耍点手机” -> 触发 5 小时静默冷却、同轮强剥离表情包、后续路人聊天引导 wait
        clock.advance(1_000_000)
        hush_msg = _group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u201", "麦麦少耍点手机")
        hush_msg["is_mentioned"] = True
        await plugin.track_inbound_message(message=hush_msg)
        cls_hush = plugin._embodied.classification_of(WHITELIST_STREAM_ID)
        assert cls_hush is not None and cls_hush.hush_signal is True
        assert plugin._proactive_board.is_group_muted(WHITELIST_GROUP_ID) is True

        plan_hush = await plugin.inject_into_planner(
            session_id=WHITELIST_STREAM_ID, items=base_items, item_schema_version=1
        )
        assert "只发 1 句超短回应" in plan_hush["modified_kwargs"]["items"][-2]["parts"][0]["text"]

        res_hush_emo = await plugin.guard_after_planner_response(
            session_id=WHITELIST_STREAM_ID, output_items=fc_emoji, item_schema_version=1
        )
        assert "attach_emoji" not in res_hush_emo["modified_kwargs"]["output_items"][0]["tool_call"]["args"]

        clock.advance(60_000)
        await plugin.track_inbound_message(
            message=_group_inbound(WHITELIST_GROUP_ID, WHITELIST_STREAM_ID, "u202", "大家午饭吃的啥呀")
        )
        plan_muted = await plugin.inject_into_planner(
            session_id=WHITELIST_STREAM_ID, items=base_items, item_schema_version=1
        )
        assert "静默退避冷却期" in plan_muted["modified_kwargs"]["items"][-2]["parts"][0]["text"]

        # 推过 5 小时冷却后解除静默
        clock.advance(301 * 60_000)
        assert plugin._embodied.is_group_hushed(WHITELIST_GROUP_ID) is False
        assert plugin._proactive_board.is_group_muted(WHITELIST_GROUP_ID) is False

        # 本人表态“我收声”也会开启静默冷却
        await plugin.report_outbound_speech(
            sent=True,
            message={
                "message_id": "self-hush",
                "platform": "qq",
                "session_id": WHITELIST_STREAM_ID,
                "is_notify": False,
                "processed_plain_text": "我收声，不刷了",
                "message_info": {"group_info": {"group_id": WHITELIST_GROUP_ID}},
            },
        )
        assert plugin._proactive_board.is_group_muted(WHITELIST_GROUP_ID) is True
    finally:
        await plugin.on_unload()
