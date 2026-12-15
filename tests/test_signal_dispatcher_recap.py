"""下播小结信令外发回归测试：落默认群触发自然发声、多群无默认拒发与去重回执。"""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Sequence, Tuple

from tests.fake_host import (
    WHITELIST_GROUP_ID,
    WHITELIST_STREAM_ID,
    FakeHost,
    load_plugin_module,
)

plugin_mod = load_plugin_module()

SignalDispatcher = plugin_mod.SignalDispatcher
SignalDispatchSettings = plugin_mod.SignalDispatchSettings


class _StubTracker:
    """只复刻信令外发需要的群解析规则：白名单内认群号，留空按默认群/唯一群落点。"""

    def resolve_group_by_target(
        self,
        target: str,
        *,
        allowed_group_ids: Sequence[str],
        default_group_id: str = "",
    ) -> Optional[str]:
        allowed = [g.strip() for g in allowed_group_ids if g.strip()]
        cleaned = (target or "").strip()
        if cleaned:
            return cleaned if cleaned in allowed else None
        if default_group_id and default_group_id in allowed:
            return default_group_id
        return allowed[0] if len(allowed) == 1 else None


class _StubClient:
    """记录 patch_signal 回写的最小 MaiGO 客户端桩。"""

    def __init__(self) -> None:
        self.patched: List[Tuple[str, int, Dict[str, Any]]] = []

    async def patch_signal(self, checkout_id: str, signal_id: int, payload: Dict[str, Any]) -> Dict[str, Any]:
        self.patched.append((checkout_id, signal_id, dict(payload)))
        return {"ok": True}


def _make_dispatcher(host: FakeHost, *, default_group_id: str = WHITELIST_GROUP_ID) -> SignalDispatcher:
    settings = SignalDispatchSettings(
        enabled=True,
        allowed_group_ids=(WHITELIST_GROUP_ID, "20002"),
        default_group_id=default_group_id,
    )
    return SignalDispatcher(
        host.make_context(),
        _StubTracker(),
        settings,
        state_path=host.data_dir / "signals_state.json",
    )


def _recap_signal(signal_id: int = 7) -> Dict[str, Any]:
    return {
        "id": signal_id,
        "checkout_id": "chk-recap-1",
        "direction": "from_live",
        "kind": "recap",
        "target_scope": "",
        "source_branch": "amaidesu",
        "content": "「工坊实况」已下播，本场共播约 90 分钟。\n本场纪要：做好了刷石机。",
        "status": "pending",
        "reply_back": False,
    }


async def test_recap_dispatches_to_default_group_and_acks() -> None:
    """小结落到配置的默认群并触发自然发声，成功后回写 mark_notified。"""
    host = FakeHost()
    dispatcher = _make_dispatcher(host)
    client = _StubClient()

    triggered = await dispatcher.dispatch_signals([_recap_signal()], client=client)  # type: ignore[arg-type]

    assert triggered == [7]
    assert len(host.trigger_calls) == 1
    call = host.trigger_calls[0]
    assert call["stream_id"] == WHITELIST_STREAM_ID
    assert call["reason"] == "maigo_recap"
    # 提示词必须带小结原文与防吹牛约束
    assert "工坊实况」已下播" in call["intent"]
    assert "不要编" in call["intent"]
    assert client.patched == [("chk-recap-1", 7, {"mark_notified": True, "status": "done"})]


async def test_recap_multi_group_without_default_is_skipped() -> None:
    """多群且未配置默认群时小结不发，按过期回写，避免发错私密群。"""
    host = FakeHost()
    dispatcher = _make_dispatcher(host, default_group_id="")
    client = _StubClient()

    triggered = await dispatcher.dispatch_signals([_recap_signal(8)], client=client)  # type: ignore[arg-type]

    assert triggered == []
    assert host.trigger_calls == []
    assert client.patched == [
        ("chk-recap-1", 8, {"mark_notified": True, "status": "expired", "reply_note": "未配置默认群，无处发下播小结"})
    ]


async def test_recap_deduplicated_by_persisted_state() -> None:
    """同一信令编号不重复发声：落盘已处理记录后再次投递只补一次回执。"""
    host = FakeHost()
    dispatcher = _make_dispatcher(host)
    client = _StubClient()

    await dispatcher.dispatch_signals([_recap_signal(9)], client=client)  # type: ignore[arg-type]
    assert len(host.trigger_calls) == 1

    dispatcher.load()
    triggered = await dispatcher.dispatch_signals([_recap_signal(9)], client=client)  # type: ignore[arg-type]
    assert triggered == []
    assert len(host.trigger_calls) == 1
    # 第二次只补 mark_notified 回执，不重复触发发声
    assert client.patched[-1] == ("chk-recap-1", 9, {"mark_notified": True})
