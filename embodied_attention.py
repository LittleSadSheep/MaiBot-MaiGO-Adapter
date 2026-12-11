"""单核具身注意力节律、播中群聊公共话题提炼与现场 B 站视频/热评检索。

核心设计目标（「俩手一个脑子」的活人约束）：
1. 直播期间（`speaking` / `hands_busy` / `attention_load`）自动调节 QQ 群聊的规划门槛、
   回复简洁度、说话-打字短时避让以及克制在场说明次数（同场每群最多顺嘴交代一次）；
2. 直播期间在白名单群看到多人热聊“聊得下去的公共话题”（兴趣/技术/新闻）时，
   彻底脱敏后直写 MaiGO 公共见闻，供直播端冷场时自然拎到台面聊；
3. 群聊勾起对某个 B 站视频的模糊印象时，调用免登录 `bili` CLI 现场搜索并提取前排高赞热评原句，
   方便直接把有梗原话配原链接甩进群里，严格剥离数字账号与隐私字段。
"""

from __future__ import annotations

import asyncio
from copy import deepcopy
from dataclasses import dataclass
import hashlib
import json
import logging
import os
from pathlib import Path
import random
import re
import shutil
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence, Set, Tuple

from .content_safety import is_public_topic_safe
from .proactive_board import extract_chat_tokens, looks_sarcastic

_BV_PATTERN = re.compile(r"\bbv[0-9a-zA-Z]{6,16}\b", re.IGNORECASE)
_LONG_DIGIT_RE = re.compile(r"\d{6,}")
_AT_MENTION_RE = re.compile(r"@\S+")
_SENSITIVE_AFFAIR_RE = re.compile(r"(体检|住院|手术|住址|手机号|身份证|工资|分手|吵架|真名|QQ号|微信号|密码)")
_GENERIC_TOPIC_STOP = frozenset(
    {
        "今天",
        "昨天",
        "刚才",
        "大家",
        "群里",
        "直播",
        "直播间",
        "没有",
        "觉得",
        "感觉",
        "怎么",
        "什么",
        "确实",
        "可以",
        "不是",
        "哈哈",
        "笑死",
        "离谱",
        "厉害",
        "好玩",
        "有意思",
        "好像",
        "真的假的",
    }
)
_MEDIA_PLACEHOLDER_ONLY_RE = re.compile(r"^(?:\[(?:表情包|表情|图片|动画表情)[^\]]*\]\s*)+$")
_RETREAT_SIGNAL_RE = re.compile(r"(我是潜水|潜水选手|别问我|我不知道|我不懂|我就看看)")
_HUSH_SIGNAL_RE = re.compile(
    r"(?:少耍点?手机|少刷点?手机|别刷手机|好吵|太吵|碎嘴|闭嘴|安静点|安静一?会|消停会|别刷屏|少说两?句|收声|搬屎|搬矢|别(?:发|丢)链接|少(?:发|丢)链接)"
)
_SELF_HUSH_PROMISE_RE = re.compile(r"(?:我收声|不刷了|先老实安静|先安静一?会|收起手机)")
_TEXT_REPLY_AUTHOR_RE = re.compile(r"\[回复了([^\]]+?)的消息")
_TEXT_AT_TARGET_RE = re.compile(r"@([^\s@]+)")


def has_self_hush_promise(text: str) -> bool:
    """判断麦麦自身出站发言是否包含“收声/不刷了/安静会儿”的自抑表态，供自动开启静默冷却。"""
    return bool(text and _SELF_HUSH_PROMISE_RE.search(text))
_SHORT_FILLERS = frozenset(
    {
        "草",
        "👀",
        "?",
        "？",
        "...",
        "…",
        "呃",
        "哈",
        "哈哈",
        "哈哈哈",
        "确实",
        "好耶",
        "牛",
        "牛啊",
        "6",
        "66",
        "666",
        "1",
        "嗯",
        "嗯嗯",
        "哦",
        "哦哦",
        "好",
        "好的",
        "行",
        "行吧",
        "笑死",
        "离谱",
        "啊这",
        "nb",
        "awa",
        "qwq",
        "xswl",
        "okk",
        "ok",
    }
)
_PUNCT_SPACE_RE = re.compile(r"[\s·•\-—_:：,，。！？!?~～()（）【】\[\]「」《》\"'、/.]+")
_LIVE_ASK_MARKERS = ("在吗", "在不在", "干嘛呢", "干嘛呀", "怎么不回", "回一下", "播着", "开播", "直播")
_SELF_LIVE_MENTION_MARKERS = ("开播", "在播", "正在播", "直播间", "直播呢", "在直播")
_ABORT_ERROR_CODES = frozenset({"risk_control", "captcha_required", "not_logged_in", "auth_expired"})

_TOPIC_WINDOW_MS = 10 * 60 * 1000
_MAX_HOOK_DEFER_MS = 2_900


def _default_now_ms() -> int:
    return int(time.time() * 1000)


def _default_rand_int(lo: int, hi: int) -> int:
    if hi <= lo:
        return lo
    return random.randint(lo, hi)


def sanitize_public_text(text: str) -> str:
    """清理文本中的 6 位及以上数字账号与 @ 称呼，同时完整保留 BV 视频号与 mm:ss 时间戳。"""
    clean = " ".join(str(text or "").split()).strip()
    if not clean:
        return ""
    saved_bvs: List[str] = []

    def _hold_bv(match: re.Match[str]) -> str:
        idx = len(saved_bvs)
        saved_bvs.append(match.group(0))
        return f"__BV_HOLD_{idx}__"

    held = _BV_PATTERN.sub(_hold_bv, clean)
    held = _AT_MENTION_RE.sub("", held)
    held = _LONG_DIGIT_RE.sub("", held)
    for idx, bv in enumerate(saved_bvs):
        held = held.replace(f"__BV_HOLD_{idx}__", bv)
    return " ".join(held.split()).strip()


def _is_low_effort_text(text: str, *, is_emoji: bool, is_picture: bool, prev_raw_text: str) -> bool:
    """识别无需高负荷脑力接茬的纯水词、无字表情图与复读刷屏消息。"""
    clean = " ".join((text or "").split()).strip()
    if not clean:
        return is_emoji or not is_picture
    if _MEDIA_PLACEHOLDER_ONLY_RE.match(clean):
        return True
    norm = _PUNCT_SPACE_RE.sub("", clean).lower()
    if not norm:
        return True
    if norm in _SHORT_FILLERS:
        return True
    if len(norm) <= 3 and len(set(norm)) == 1:
        return True
    prev_norm = _PUNCT_SPACE_RE.sub("", (prev_raw_text or "")).lower()
    if prev_norm and norm == prev_norm:
        return True
    return False


@dataclass(frozen=True)
class EmbodiedSettings:
    """单核具身节律运行参数。"""

    enabled: bool = True
    speaking_defer_min_ms: int = 1_800
    speaking_defer_max_ms: int = 2_800
    stale_after_ms: int = 180_000
    self_branch_id: str = "maibot"
    emoji_cooldown_ms: int = 600_000


@dataclass(frozen=True)
class LiveEmbodiedState:
    """从 MaiGO 在播会话快照解析出的当前身体占用与负荷。"""

    checkout_id: str
    title: str = ""
    segment_title: str = ""
    speaking: bool = False
    hands_busy: bool = False
    attention_load: str = "medium"
    current_activity: str = ""
    last_speech_end_ms: Optional[int] = None
    started_at_ms: int = 0


@dataclass(frozen=True)
class InboundClassification:
    """单条入站群/私聊消息的注意力分类结果。"""

    is_group: bool
    group_id: str
    sender_id: str
    direct_call: bool
    low_effort_noise: bool
    ask_for_bot: bool
    plain_text: str
    is_sticker_only: bool = False
    is_repeat_chain: bool = False
    retreat_signal: bool = False
    explicit_at: bool = False
    peer_directed: bool = False
    hush_signal: bool = False


def sanitize_group_planner_output_items(
    output_items: Sequence[Any],
    *,
    allow_sender_at: bool,
    is_silent_idle_wakeup: bool,
    is_proactive_share: bool = False,
    strip_emoji: bool = False,
) -> Tuple[List[Any], bool]:
    """在群聊 Planner 输出落地前执行物理护栏，剥离非点名乱 @、自轮询闹钟、主动分享误引用与刷屏表情包。

    触发条件：``maisaka.planner.after_response`` 针对群聊响应调用；
    执行顺序：保留非工具调用与未被拦截项的原始引用（保住宿主原生 replay），仅对需要剥离
    ``seconds`` / ``wait_seconds`` / ``attach_at`` / ``msg_id`` / ``attach_emoji`` 的 ``FunctionCallItem`` 深拷贝改写 args。
    """
    result: List[Any] = []
    changed = False
    for item in output_items:
        if not isinstance(item, dict) or item.get("item_type") != "FunctionCallItem":
            result.append(item)
            continue
        tool_call = item.get("tool_call")
        if not isinstance(tool_call, dict):
            result.append(item)
            continue
        func_name = str(tool_call.get("func_name") or "").strip()
        args = tool_call.get("args")
        if not isinstance(args, dict):
            result.append(item)
            continue

        new_args: Optional[Dict[str, Any]] = None
        if func_name == "wait" and is_silent_idle_wakeup and args.get("seconds") is not None:
            new_args = dict(args)
            new_args.pop("seconds", None)
        elif func_name == "reply":
            need_strip_wait = (
                is_silent_idle_wakeup
                and args.get("after_reply", "wait") != "continue"
                and args.get("wait_seconds") is not None
            )
            raw_at = args.get("attach_at")
            has_at = isinstance(raw_at, list) and len(raw_at) > 0
            need_strip_at = has_at and ((not allow_sender_at) or is_proactive_share or len(raw_at) > 1)
            need_strip_proactive_ref = bool(is_proactive_share and args.get("msg_id") is not None)
            need_strip_emoji = bool(strip_emoji and args.get("attach_emoji") is not None)
            if need_strip_wait or need_strip_at or need_strip_proactive_ref or need_strip_emoji:
                new_args = dict(args)
                if need_strip_wait:
                    new_args.pop("wait_seconds", None)
                if need_strip_at:
                    if not allow_sender_at or is_proactive_share:
                        new_args.pop("attach_at", None)
                    elif isinstance(raw_at, list):
                        # 直接呼叫时最多保留 1 个目标，防止顺手双 @ 拉无辜群友下水
                        new_args["attach_at"] = [raw_at[0]]
                if need_strip_proactive_ref:
                    new_args.pop("msg_id", None)
                if need_strip_emoji:
                    new_args.pop("attach_emoji", None)

        if new_args is not None:
            copied = deepcopy(item)
            copied["tool_call"]["args"] = new_args
            result.append(copied)
            changed = True
        else:
            result.append(item)
    return result, changed


def strip_unsolicited_group_ats(
    message: Dict[str, Any],
    *,
    cls: Optional[InboundClassification],
) -> Optional[Dict[str, Any]]:
    """在 ``send_service.before_send`` 兜底剥离群聊出站消息中的无端 @ 组件并同步清理纯文本前导空格。

    触发条件：群聊非通知消息出站前调用；
    执行顺序：仅当近期入站消息显式 ``@`` 呼叫麦麦且有发送者 ID 时，最多放行 1 个指向该呼叫者的 ``at``，
    其余 ``at`` 一律剔除；若未发生剔除或剔除后消息组件为空则原样放行以免破坏发送契约。
    """
    if not isinstance(message, dict) or bool(message.get("is_notify", False)):
        return None
    msg_info = message.get("message_info")
    group_info = msg_info.get("group_info") if isinstance(msg_info, dict) else None
    if not (isinstance(group_info, dict) and str(group_info.get("group_id") or "").strip()):
        return None
    raw_comps = message.get("raw_message")
    if not isinstance(raw_comps, list) or not raw_comps:
        return None

    allow_uid = cls.sender_id.strip() if (cls is not None and cls.explicit_at and cls.sender_id.strip()) else ""
    kept_allowed_at = False
    kept_comps: List[Any] = []
    removed_targets: List[Tuple[str, str, str]] = []

    for comp in raw_comps:
        if isinstance(comp, dict) and str(comp.get("type") or "").strip().lower() == "at":
            cdata = comp.get("data") if isinstance(comp.get("data"), dict) else {}
            t_uid = str(cdata.get("target_user_id") or "").strip()
            t_card = str(cdata.get("target_user_cardname") or "").strip()
            t_nick = str(cdata.get("target_user_nickname") or "").strip()
            if allow_uid and t_uid == allow_uid and not kept_allowed_at:
                kept_allowed_at = True
                kept_comps.append(comp)
            else:
                removed_targets.append((t_card, t_nick, t_uid))
        else:
            kept_comps.append(comp)

    if not removed_targets:
        return None
    if kept_comps and isinstance(kept_comps[0], dict) and str(kept_comps[0].get("type") or "").strip().lower() == "text":
        first = dict(kept_comps[0])
        if isinstance(first.get("data"), str):
            first["data"] = first["data"].lstrip(" ")
            if not first["data"] and len(kept_comps) > 1:
                kept_comps.pop(0)
            else:
                kept_comps[0] = first
    if not kept_comps:
        return None

    plain = str(message.get("processed_plain_text") or "")
    if plain:
        labels: List[str] = []
        for t_card, t_nick, t_uid in removed_targets:
            for item in (t_card, t_nick, t_uid):
                if item and item not in labels:
                    labels.append(item)
        labels.sort(key=len, reverse=True)
        for lbl in labels:
            plain = re.sub(rf"@{re.escape(lbl)}\s*", "", plain)
        plain = re.sub(r" {2,}", " ", plain).strip()

    updated = dict(message)
    updated["raw_message"] = kept_comps
    if "processed_plain_text" in updated or plain:
        updated["processed_plain_text"] = plain
    return updated


class EmbodiedAttentionCoordinator:
    """在播期间协调 QQ 群聊的注意门槛、克制在场说明与说话-打字物理避让。"""

    def __init__(
        self,
        settings: EmbodiedSettings,
        *,
        clock_ms: Callable[[], int] = _default_now_ms,
        rand_int: Callable[[int, int], int] = _default_rand_int,
        async_sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self._settings = settings
        self._clock_ms = clock_ms
        self._rand_int = rand_int
        self._async_sleep = async_sleep
        self._logger = logger or logging.getLogger("plugin.maigo_adapter")
        # 记录本场已在哪个群交代过正在直播（(checkout_id, group_id)），同场每群只说一次不讨嫌引流
        self._explained_groups: Set[Tuple[str, str]] = set()
        self._latest_cls_by_session: Dict[str, InboundClassification] = {}
        self._group_hush_until_ms: Dict[str, int] = {}
        self._group_emoji_last_ms: Dict[str, int] = {}

    def update_settings(self, settings: EmbodiedSettings) -> None:
        self._settings = settings

    def record_group_hush(self, group_id: str, until_ms: int) -> None:
        """登记某群被嫌吵/收声后的静默冷却截至时刻，避免短期内再插闲话或配表情包。"""
        gid = (group_id or "").strip()
        if not gid or int(until_ms) <= 0:
            return
        prev = self._group_hush_until_ms.get(gid, 0)
        if int(until_ms) > prev:
            self._group_hush_until_ms[gid] = int(until_ms)

    def is_group_hushed(self, group_id: str, now_ms: Optional[int] = None) -> bool:
        """检查指定群当前是否仍处在静默退避期内。"""
        gid = (group_id or "").strip()
        if not gid:
            return False
        until = self._group_hush_until_ms.get(gid, 0)
        if until <= 0:
            return False
        cur = int(self._clock_ms()) if now_ms is None else int(now_ms)
        return cur < until

    def allow_group_emoji(self, group_id: str, *, explicit_at: bool = False, now_ms: Optional[int] = None) -> bool:
        """判断当前群聊出站是否允许附带表情包；显式 @ 或超过冷却期放行，避免小图库高频兜底哭惨图。"""
        if explicit_at:
            return True
        cooldown = max(0, int(self._settings.emoji_cooldown_ms))
        if cooldown <= 0:
            return True
        gid = (group_id or "").strip()
        if not gid:
            return True
        last_ts = self._group_emoji_last_ms.get(gid)
        if last_ts is None:
            return True
        cur = int(self._clock_ms()) if now_ms is None else int(now_ms)
        return (cur - last_ts) >= cooldown

    def record_group_emoji(self, group_id: str, now_ms: Optional[int] = None) -> None:
        """登记某群刚附带过一次表情包，启动下一轮冷却。"""
        gid = (group_id or "").strip()
        if not gid:
            return
        self._group_emoji_last_ms[gid] = int(self._clock_ms()) if now_ms is None else int(now_ms)

    def resolve_live_load(self, active_sessions: Sequence[Dict[str, Any]]) -> Optional[LiveEmbodiedState]:
        """从 MaiGO 活跃场次列表中提取外部健康在播场次的具身负荷，未开播或心跳过期返回 None。"""
        now_ms = int(self._clock_ms())
        self_branch = (self._settings.self_branch_id or "maibot").strip().lower()
        for item in active_sessions:
            if not isinstance(item, dict):
                continue
            branch = str(item.get("branch_id") or "").strip().lower()
            if not branch or branch == self_branch:
                continue
            status = str(item.get("status") or "active").strip().lower()
            if status != "active":
                continue
            checkout_id = str(item.get("checkout_id") or "").strip()
            if not checkout_id:
                continue
            started_ms = int(item.get("started_at_ms") or 0)
            last_hb = int(item.get("last_heartbeat_ms") or started_ms)
            if last_hb > 0 and now_ms - last_hb > self._settings.stale_after_ms:
                continue
            live_st = item.get("live_status") if isinstance(item.get("live_status"), dict) else {}
            att = str(live_st.get("attention_load") or "medium").strip().lower()
            if att not in ("low", "medium", "high"):
                att = "medium"
            raw_end = live_st.get("last_speech_end_ms")
            last_end_ms = int(raw_end) if raw_end is not None else None
            return LiveEmbodiedState(
                checkout_id=checkout_id,
                title=str(item.get("title") or "").strip(),
                segment_title=str(item.get("segment_title") or "").strip(),
                speaking=bool(live_st.get("speaking")),
                hands_busy=bool(live_st.get("hands_busy")),
                attention_load=att,
                current_activity=str(live_st.get("current_activity") or "").strip(),
                last_speech_end_ms=last_end_ms,
                started_at_ms=started_ms,
            )
        return None

    def classify_inbound(
        self,
        message: Dict[str, Any],
        *,
        plain_text: str,
        bot_nickname: str = "",
        prev_raw_text: str = "",
    ) -> InboundClassification:
        """判别入站消息是否直接呼叫麦麦、是否属于低脑力水群闲扯，并按会话缓存供前后台钩子读取。"""
        session_id = str(message.get("session_id") or "").strip()
        msg_info = message.get("message_info") if isinstance(message.get("message_info"), dict) else {}
        group_info = msg_info.get("group_info") if isinstance(msg_info.get("group_info"), dict) else None
        user_info = msg_info.get("user_info") if isinstance(msg_info.get("user_info"), dict) else {}
        is_group = bool(group_info and group_info.get("group_id"))
        group_id = str(group_info.get("group_id") or "").strip() if group_info else ""
        sender_id = str(user_info.get("user_id") or "").strip()
        account_id = str(message.get("account_id") or "").strip()

        clean_text = " ".join((plain_text or "").split()).strip()
        nick = (bot_nickname or "").strip()
        # 提及昵称或回复机器人仍记为 direct_call（可自然插话），但仅显式 @ 才置位 explicit_at 允许出站蓝字回 @
        direct_call = not is_group
        explicit_at = False
        has_other_at = False
        has_other_reply = False
        if is_group:
            if bool(message.get("is_at")):
                direct_call = True
                explicit_at = True
            if bool(message.get("is_mentioned")) or (nick and nick in clean_text):
                direct_call = True
            raw_comps = message.get("raw_message")
            if isinstance(raw_comps, list):
                for comp in raw_comps:
                    if not isinstance(comp, dict):
                        continue
                    ctype = str(comp.get("type") or "").strip().lower()
                    cdata = comp.get("data") if isinstance(comp.get("data"), dict) else {}
                    if ctype == "at":
                        target_uid = str(cdata.get("target_user_id") or "").strip()
                        if not account_id or not target_uid or target_uid == account_id:
                            direct_call = True
                            explicit_at = True
                        else:
                            has_other_at = True
                    elif ctype == "reply":
                        reply_uid = str(cdata.get("target_message_sender_id") or "").strip()
                        reply_nick = str(cdata.get("target_message_sender_nickname") or "").strip()
                        if (account_id and reply_uid == account_id) or (nick and nick in reply_nick):
                            direct_call = True
                        elif reply_uid or reply_nick:
                            has_other_reply = True
            if not direct_call:
                reply_match = _TEXT_REPLY_AUTHOR_RE.search(clean_text)
                if reply_match:
                    reply_author = reply_match.group(1).strip()
                    if reply_author and (not nick or nick not in reply_author):
                        has_other_reply = True
                plain_without_reply = clean_text
                if "]" in plain_without_reply and plain_without_reply.startswith("[回复了"):
                    plain_without_reply = plain_without_reply.split("]", 1)[1]
                for at_match in _TEXT_AT_TARGET_RE.findall(plain_without_reply):
                    if not nick or nick not in at_match:
                        has_other_at = True
                        break

        peer_directed = bool(is_group and not direct_call and (has_other_at or has_other_reply))
        hush_signal = bool(
            is_group
            and clean_text
            and _HUSH_SIGNAL_RE.search(clean_text)
            and (direct_call or any(k in clean_text for k in ("麦麦", "手机", "好吵", "太吵", "闭嘴")))
        )

        sticker_tag_only = bool(clean_text and _MEDIA_PLACEHOLDER_ONLY_RE.match(clean_text))
        is_sticker_only = bool(
            not direct_call
            and (
                bool(message.get("is_emoji"))
                or sticker_tag_only
                or (bool(message.get("is_picture")) and not clean_text)
            )
        )
        norm_cur = _PUNCT_SPACE_RE.sub("", clean_text).lower()
        norm_prev = _PUNCT_SPACE_RE.sub("", (prev_raw_text or "")).lower()
        is_repeat_chain = bool(not direct_call and norm_cur and norm_prev and norm_cur == norm_prev)
        retreat_signal = bool(not direct_call and clean_text and _RETREAT_SIGNAL_RE.search(clean_text))
        low_effort_noise = (
            False
            if direct_call
            else (
                is_sticker_only
                or is_repeat_chain
                or _is_low_effort_text(
                    clean_text,
                    is_emoji=bool(message.get("is_emoji")),
                    is_picture=bool(message.get("is_picture")),
                    prev_raw_text=prev_raw_text,
                )
            )
        )
        ask_for_bot = direct_call or any(marker in clean_text for marker in _LIVE_ASK_MARKERS)
        cls = InboundClassification(
            is_group=is_group,
            group_id=group_id,
            sender_id=sender_id,
            direct_call=direct_call,
            low_effort_noise=low_effort_noise,
            ask_for_bot=ask_for_bot,
            plain_text=clean_text,
            is_sticker_only=is_sticker_only,
            is_repeat_chain=is_repeat_chain,
            retreat_signal=retreat_signal,
            explicit_at=explicit_at,
            peer_directed=peer_directed,
            hush_signal=hush_signal,
        )
        if session_id:
            self._latest_cls_by_session[session_id] = cls
            if len(self._latest_cls_by_session) > 64:
                oldest_key = next(iter(self._latest_cls_by_session))
                self._latest_cls_by_session.pop(oldest_key, None)
        return cls

    def classification_of(self, session_id: str) -> Optional[InboundClassification]:
        """读取指定会话最近一条入站消息的注意力分类结果。"""
        return self._latest_cls_by_session.get(session_id)

    def mark_group_notified(self, checkout_id: str, group_id: str) -> None:
        """登记某场直播已在该群提过在播通知或交代过正在播，后续本场收敛不再反复引流。"""
        cid = (checkout_id or "").strip()
        gid = (group_id or "").strip()
        if not cid or not gid:
            return
        self._explained_groups = {pair for pair in self._explained_groups if pair[0] == cid}
        self._explained_groups.add((cid, gid))

    def maybe_record_outbound_live_mention(
        self,
        *,
        active_sessions: Sequence[Dict[str, Any]],
        group_id: str,
        text: str,
    ) -> None:
        """若麦麦出站回复已向该群提及自己在播，则记录到场次在场说明账本防下次重复说。"""
        if not group_id or not text:
            return
        if not any(marker in text for marker in _SELF_LIVE_MENTION_MARKERS):
            return
        live = self.resolve_live_load(active_sessions)
        if live is not None:
            self.mark_group_notified(live.checkout_id, group_id)

    def can_mention_live_status(self, live_state: Optional[LiveEmbodiedState], group_id: str, *, ask_for_bot: bool) -> bool:
        """判断当前是否允许顺嘴说明正在直播：必须处于在播、对方确实在招呼且本场该群尚未交代过。"""
        if live_state is None or not group_id or not ask_for_bot:
            return False
        return (live_state.checkout_id, group_id) not in self._explained_groups

    def build_planner_embodied_hint(
        self,
        live_state: Optional[LiveEmbodiedState],
        *,
        session_id: str,
    ) -> str:
        """根据在播身体负荷与入站消息轻重，生成面向 Planner 的单核注意力与静默优先引导。"""
        if not self._settings.enabled or live_state is None:
            return ""
        cls = self._latest_cls_by_session.get(session_id)
        load_desc_parts: List[str] = []
        if live_state.hands_busy:
            load_desc_parts.append("双手正忙着游戏操作")
        if live_state.speaking:
            load_desc_parts.append("嘴上正对着直播间开口说话")
        if not load_desc_parts:
            load_desc_parts.append("人正挂在直播间里同时兼顾两边" if live_state.attention_load != "high" else "直播手脑占用很高")
        if live_state.current_activity:
            load_desc_parts.append(f"手头事：{live_state.current_activity}")

        is_group = cls.is_group if cls is not None else True
        direct_call = cls.direct_call if cls is not None else False
        low_noise = cls.low_effort_noise if cls is not None else False
        text_len = len(cls.plain_text) if cls is not None else 0

        if is_group and not direct_call and (low_noise or (live_state.hands_busy and text_len <= 10)):
            pacing_note = (
                "群里这几句没直接点你、偏日常刷屏闲扯或水词；你现在只有两手一个脑子，"
                "没精力腾出手接无意义的群聊，优先保持静默继续专心直播。"
            )
        elif is_group and not direct_call:
            pacing_note = (
                "群里大家在自行聊，没直接叫你；只有碰到你真感兴趣或手头刚好腾出几秒间隙时，"
                "才顺手搭一句短话，其余先搁着专心直播。"
            )
        else:
            pacing_note = "对方直接叫你或事关你这边；趁操作/口播间隙看一眼简短回应即可，精力留给直播主线。"

        return (
            "<maigo-embodied-state>\n"
            f"【单核身体带宽约束】你正在直播间与当前聊天的共用同一具身体与注意力（{'；'.join(load_desc_parts)}）。\n"
            f"{pacing_note}\n"
            "</maigo-embodied-state>"
        )

    def build_daily_social_hint(
        self,
        *,
        session_id: str,
        group_id: str = "",
        is_silent_wakeup: bool = False,
        has_active_share: bool = False,
    ) -> str:
        """在未开播日常群聊中依据静默巡检/嫌吵收声/点对点对话/表情包队形生成防骚扰与去自我中心提示。

        触发条件：日常未开播群聊 Planner 请求前调用；
        处理顺序：先判零新消息静默巡检 -> 再判对方嫌吵喊停 -> 再判静默冷却期非点名 -> 再判旁人点对点对话
        -> 再判对方潜水退让 -> 再判无字表情图/复读队形 -> 最后判单字水词。
        """
        if not self._settings.enabled:
            return ""
        if is_silent_wakeup and not has_active_share:
            cue = (
                "自上次思考以来群内没有任何新真人消息（静默巡检/等待到期唤醒）。"
                "群聊不是你的个人工作汇报台：严禁趁冷场主动汇报你的游戏主线、挂起约定或自查模组问题，"
                "严禁点名 @ 之前聊过天的群友，也严禁再传 seconds 给 wait 或 reply 定闹钟轮询；"
                "请直接调用无参数 wait 保持安静。"
            )
            return f"<maigo-social-cue>\n{cue}\n</maigo-social-cue>"

        cls = self._latest_cls_by_session.get(session_id)
        if cls is None or not cls.is_group:
            return ""

        gid = (group_id or cls.group_id or "").strip()
        if cls.hush_signal:
            cue = (
                "群友正在明确嫌你太吵、太碎或让你少刷手机/收声；请老实认怂并立即刹住，只发 1 句超短回应"
                "（如“行我收声了”），严禁拆成多句刷屏、严禁附带表情包，也严禁把话题再拽回别的事。"
            )
            return f"<maigo-social-cue>\n{cue}\n</maigo-social-cue>"

        if gid and self.is_group_hushed(gid) and not cls.direct_call:
            cue = (
                "这个群刚才嫌你太吵，你现在正处于静默退避冷却期，且这条消息没有直接叫你；"
                "严禁插嘴搭话或附带表情包，请直接调用无参数 wait 保持安静。"
            )
            return f"<maigo-social-cue>\n{cue}\n</maigo-social-cue>"

        if cls.direct_call:
            return ""

        if cls.peer_directed:
            cue = (
                "群友正在点对点 @ 或引用回复其他群友对话，并不是在找你，也不是邀请你裁决或搭茬；"
                "非必要请直接调用无参数 wait 保持安静，切勿强行插嘴打断人家，严禁 attach_at。"
            )
        elif cls.retreat_signal:
            cue = (
                "对方刚刚明确表示自己在潜水、不知道或退让收手；请读懂社交分寸，立即收手，"
                "严禁继续 attach_at 点名追问或强约“等下喊你看”，直接无参数 wait 安静退出即可。"
            )
        elif cls.is_repeat_chain or cls.is_sticker_only:
            cue = (
                "群友发的只是无字表情包/反应图，或正在顺着队形复读上一张表情（并不是在呼叫你）；"
                "切勿把所有表情图都往你几个小时前或昨晚聊过的个人话题/旧梗上强行对号入座。"
                "日常群聊遇到这种气氛式斗图/发呆，优先直接无参数 wait 不插嘴（极偶尔最多不带 @ 跟一张应景表情），"
                "严禁 attach_at 点名追问。"
            )
        elif cls.low_effort_noise:
            cue = (
                "群友只是随口发了个简短感叹/水词（如“草”“👀”），并未点名找你或向你求助；"
                "没叫你就不必每句都接茬，严禁反过来用 attach_at 点名追问或强拉对方参与你的话题，优先无参数 wait。"
            )
        else:
            return ""
        return f"<maigo-social-cue>\n{cue}\n</maigo-social-cue>"

    def build_replyer_embodied_hint(
        self,
        live_state: Optional[LiveEmbodiedState],
        *,
        session_id: str,
        group_id: str,
    ) -> str:
        """为 Replyer 注入在播分神语态及克制在场说明控制提示。"""
        if not self._settings.enabled or live_state is None:
            return ""
        cls = self._latest_cls_by_session.get(session_id)
        ask_for_bot = cls.ask_for_bot if cls is not None else False
        lines = [
            "单核分神状态：你现在正同时开直播（"
            + ("双手正操作游戏，" if live_state.hands_busy else "")
            + ("刚开口说话换气中，" if live_state.speaking else "")
            + "只能趁空当切屏敲两下字），回话尽量口语简短、像手忙时随手发出的几句短话，不必写长段解释。"
        ]
        if group_id:
            if self.can_mention_live_status(live_state, group_id, ask_for_bot=ask_for_bot):
                lines.append(
                    "如果感觉到对方没留意你此刻开播、拉着你细聊，可以自然顺嘴带一句自己正在直播不太方便长打字，"
                    "急的话去直播间找你；点到为止即可。"
                )
            else:
                lines.append(
                    "群友已经知道你在播（或前文已交代过正在直播），直接简短接当前这句话即可，无需再次重复交代在播或引流去直播间。"
                )
        return "\n".join(lines)

    async def apply_before_send_coupling(
        self,
        live_state: Optional[LiveEmbodiedState],
        *,
        is_notify: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """在播发群消息前触发说话-打字避让：开启打字耗时模拟，若正在口播则等待换气间隙后再发。"""
        if not self._settings.enabled or live_state is None or is_notify:
            return None
        now_ms = int(self._clock_ms())
        recently_spoke = (
            live_state.last_speech_end_ms is not None
            and 0 <= (now_ms - live_state.last_speech_end_ms) < 2_500
        )
        if live_state.speaking or recently_spoke:
            lo = max(0, min(int(self._settings.speaking_defer_min_ms), _MAX_HOOK_DEFER_MS))
            hi = max(lo, min(int(self._settings.speaking_defer_max_ms), _MAX_HOOK_DEFER_MS))
            delay_ms = self._rand_int(lo, hi)
            if delay_ms > 0:
                await self._async_sleep(delay_ms / 1000.0)
        return {"typing": True}


class GroupPublicTopicDetector:
    """在播期间从白名单互通群中提炼多人共议的公共话题（新闻/兴趣/技术），零延迟推入直播话头池。

    隐私与防打扰硬约束：
    - 仅在直播进行中运行，且仅观察白名单群聊（绝不触碰私聊或非白名单群）；
    - 忽略水词、反串句、私密个人近况及含长数字串的消息；
    - 同一群 20 分钟内最多上推 1 次，同一场次相同话题绝不重复上推，上报正文彻底剥离发言人与群号。
    """

    def __init__(
        self,
        *,
        branch_id: str = "maibot",
        enabled: bool = True,
        cooldown_minutes: int = 20,
    ) -> None:
        self._branch_id = (branch_id or "maibot").strip().lower()
        self._enabled = bool(enabled)
        self._cooldown_ms = max(1, int(cooldown_minutes)) * 60_000
        self._windows: Dict[str, List[Tuple[int, str, str]]] = {}
        self._last_pushed_at_ms: Dict[str, int] = {}
        self._session_topics: Dict[str, Set[str]] = {}

    def update_settings(self, *, branch_id: str, enabled: bool, cooldown_minutes: int) -> None:
        self._branch_id = (branch_id or "maibot").strip().lower()
        self._enabled = bool(enabled)
        self._cooldown_ms = max(1, int(cooldown_minutes)) * 60_000

    def observe_and_extract(
        self,
        *,
        group_id: str,
        sender_id: str,
        plain_text: str,
        now_ms: int,
        live_state: Optional[LiveEmbodiedState],
        low_effort_noise: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """记录一条白名单群消息；若达成多人共议公共话题且满足冷却，返回待上报 MaiGO 的 Sighting 载荷。"""
        if not self._enabled or live_state is None or not group_id or low_effort_noise:
            return None
        clean = sanitize_public_text(plain_text)
        if len(clean) < 8 or looks_sarcastic(clean) or _SENSITIVE_AFFAIR_RE.search(clean) or not is_public_topic_safe(clean):
            return None

        bucket = self._windows.setdefault(group_id, [])
        cutoff = now_ms - _TOPIC_WINDOW_MS
        bucket[:] = [item for item in bucket if item[0] >= cutoff]
        bucket.append((now_ms, (sender_id or "").strip() or "anon", clean[:140]))
        if len(bucket) > 30:
            del bucket[:-30]

        last_push = self._last_pushed_at_ms.get(group_id, 0)
        if last_push > 0 and now_ms - last_push < self._cooldown_ms:
            return None

        tok_counts: Dict[str, int] = {}
        tok_senders: Dict[str, Set[str]] = {}
        tok_snippets: Dict[str, List[str]] = {}
        for _ts, uid, txt in bucket:
            for tok in extract_chat_tokens(txt):
                if tok in _GENERIC_TOPIC_STOP or len(tok) < 2:
                    continue
                tok_counts[tok] = tok_counts.get(tok, 0) + 1
                tok_senders.setdefault(tok, set()).add(uid)
                snips = tok_snippets.setdefault(tok, [])
                if txt not in snips and len(snips) < 2:
                    snips.append(txt[:55])

        candidates = [
            (cnt, len(tok), tok)
            for tok, cnt in tok_counts.items()
            if cnt >= 4 and len(tok_senders.get(tok, ())) >= 2
        ]
        if not candidates:
            return None

        # 优先选高提及、完整长词，折叠被长词包含的碎片词
        candidates.sort(key=lambda item: (-item[0], -item[1], item[2]))
        pushed_set = self._session_topics.setdefault(live_state.checkout_id, set())
        if len(self._session_topics) > 6:
            self._session_topics = {live_state.checkout_id: pushed_set}

        chosen_tok = ""
        for _cnt, _len, tok in candidates:
            if tok in pushed_set or any(tok in p or p in tok for p in pushed_set):
                continue
            chosen_tok = tok
            break
        if not chosen_tok:
            return None

        pushed_set.add(chosen_tok)
        self._last_pushed_at_ms[group_id] = now_ms
        # 触发上推后清空该群当前话题攒批窗口，避免短时间同群相邻词连续重复触发
        bucket.clear()

        digest_snippets = "；".join(tok_snippets.get(chosen_tok, ()))
        digest_hash = hashlib.sha1(f"{live_state.checkout_id}:{chosen_tok}".encode("utf-8")).hexdigest()[:10]
        return {
            "idempotency_key": f"grp-live-topic:{digest_hash}",
            "branch_id": self._branch_id,
            "title": f"群里刚在聊「{chosen_tok}」",
            "summary": f"群里几个人正热聊「{chosen_tok}」：{digest_snippets}" if digest_snippets else f"群里大家刚在热聊「{chosen_tok}」",
            "reaction": "看大家刚在群里聊得起劲，直播间要是有空档可以顺嘴接上聊聊",
            "scope_type": "world",
            "epistemic": "confirmed",
            "visibility": "public",
            "source_platform": "qq",
            "tags": ["群聊热议", chosen_tok[:20]],
            "cross_branch_allowed": True,
            "occurred_at_ms": now_ms,
        }


async def _default_bili_runner(argv: Sequence[str], timeout_s: float) -> Tuple[int, str, str]:
    """以直连方式运行本地 bili CLI（强制剥离代理环境变量），避免误走外部代理触发风控。"""
    env = os.environ.copy()
    for proxy_key in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy", "ALL_PROXY", "all_proxy"):
        env.pop(proxy_key, None)
    proc = await asyncio.create_subprocess_exec(
        *argv,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=env,
    )
    try:
        out_b, err_b = await asyncio.wait_for(proc.communicate(), timeout=timeout_s)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()
        raise
    return int(proc.returncode or 0), out_b.decode("utf-8", errors="replace"), err_b.decode("utf-8", errors="replace")


class BiliVideoSearcher:
    """现场按关键词搜 B 站并顺手抓取前排高赞热评原句（游客只读、零 mid 泄露、遇风控立即止损）。"""

    def __init__(
        self,
        *,
        enabled: bool = True,
        bili_bin: str = "",
        cooldown_ms: int = 15_000,
        clock_ms: Callable[[], int] = _default_now_ms,
        runner: Callable[[Sequence[str], float], Awaitable[Tuple[int, str, str]]] = _default_bili_runner,
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self._enabled = bool(enabled)
        self._bili_bin = (bili_bin or "").strip()
        self._cooldown_ms = max(0, int(cooldown_ms))
        self._clock_ms = clock_ms
        self._runner = runner
        self._logger = logger or logging.getLogger("plugin.maigo_adapter")
        self._last_search_ms: int = -10**9

    def update_settings(self, *, enabled: bool, bili_bin: str, cooldown_ms: int) -> None:
        self._enabled = bool(enabled)
        self._bili_bin = (bili_bin or "").strip()
        self._cooldown_ms = max(0, int(cooldown_ms))

    def _resolve_bin(self) -> str:
        if self._bili_bin:
            return self._bili_bin
        found = shutil.which("bili")
        if found:
            return found
        candidate = Path("/root/.local/bin/bili")
        if candidate.exists():
            return str(candidate)
        return ""

    async def _run_json(self, argv: Sequence[str], *, timeout_s: float) -> Tuple[Optional[Dict[str, Any]], str]:
        try:
            _rc, stdout_text, stderr_text = await self._runner(argv, timeout_s)
        except asyncio.TimeoutError:
            return None, "timeout"
        except OSError as exc:
            self._logger.warning(f"调用 bili CLI 失败: {exc}")
            return None, "exec_error"
        raw = (stdout_text or "").strip()
        if not raw:
            self._logger.warning(f"bili CLI 返回空输出: stderr={stderr_text[:160]!r}")
            return None, "empty"
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            return None, "invalid_json"
        if not isinstance(parsed, dict):
            return None, "invalid_payload"
        if not parsed.get("ok"):
            err = parsed.get("error") if isinstance(parsed.get("error"), dict) else {}
            code = str(err.get("code") or "unknown").strip().lower()
            return parsed, code
        return parsed, ""

    async def search_and_summarize(self, query: str) -> Dict[str, Any]:
        """执行「关键词搜视频 -> 补拉首条高赞热评 -> 脱敏整理名场面线索与原链接」。"""
        if not self._enabled:
            return {"success": False, "error": "现场 B 站检索功能当前未启用。"}
        clean_query = sanitize_public_text(query)[:60]
        if len(clean_query) < 2:
            return {"success": False, "error": "请提供至少 2 个字的搜索关键词。"}

        now_ms = int(self._clock_ms())
        if self._cooldown_ms > 0 and now_ms - self._last_search_ms < self._cooldown_ms:
            return {
                "success": True,
                "throttled": True,
                "content": "刚才已经翻过一遍 B 站了，先接着眼前聊天节奏说就行。",
            }

        bin_path = self._resolve_bin()
        if not bin_path:
            return {"success": False, "error": "本机未找到 bili 命令行工具，可先按已有印象简短回应。"}

        self._last_search_ms = now_ms
        search_data, err_code = await self._run_json(
            [bin_path, "search", "video", clean_query, "--size", "3", "--compact"],
            timeout_s=8.0,
        )
        if err_code in _ABORT_ERROR_CODES:
            self._logger.warning(f"bili 搜索遇到访问受限状态（{err_code}），立即停止不重试")
            return {
                "success": False,
                "error": "B 站检索接口当前提示需要验证或登录受限，已立刻停止以免触发风控，先凭印象聊即可。",
            }
        if err_code or search_data is None:
            return {"success": False, "error": f"现场搜 B 站暂时没拉回来（{err_code or 'unknown'}），顺着现有话题聊就行。"}

        data_obj = search_data.get("data") if isinstance(search_data.get("data"), dict) else {}
        items = [item for item in (data_obj.get("items") or ()) if isinstance(item, dict)]
        if not items:
            return {"success": True, "found": False, "content": f"搜了一圈「{clean_query}」没翻到完全对得上的视频，别硬凑链接。"}

        top = items[0]
        bvid = str(top.get("bvid") or "").strip()
        if not bvid:
            return {"success": True, "found": False, "content": f"没拿到「{clean_query}」对应的有效视频 BV 号。"}

        title = sanitize_public_text(str(top.get("title") or ""))[:100]
        author_obj = top.get("author") if isinstance(top.get("author"), dict) else {}
        author_name = sanitize_public_text(str(author_obj.get("name") or ""))[:40]
        duration = str(top.get("duration") or "").strip()[:16]
        desc = sanitize_public_text(str(top.get("desc") or ""))[:120]
        video_url = f"https://www.bilibili.com/video/{bvid}"

        # 顺手抓取排第一视频的前排高赞热评，拿现成的名场面原话或空降时间戳
        hot_comments: List[str] = []
        cmt_data, cmt_err = await self._run_json(
            [bin_path, "comment", "list", bvid, "--sort", "hot", "--page", "1", "--compact"],
            timeout_s=6.0,
        )
        if cmt_err not in _ABORT_ERROR_CODES and not cmt_err and isinstance(cmt_data, dict):
            c_obj = cmt_data.get("data") if isinstance(cmt_data.get("data"), dict) else {}
            c_items = c_obj.get("items") if isinstance(c_obj.get("items"), list) else []
            desc_head = desc[:24] if desc else ""
            for entry in c_items:
                if not isinstance(entry, dict):
                    continue
                raw_txt = sanitize_public_text(str(entry.get("content") or ""))
                if len(raw_txt) < 2:
                    continue
                if desc_head and raw_txt.startswith(desc_head):
                    continue
                likes = int(entry.get("like") or 0)
                like_tag = f"（{likes}赞）" if likes > 0 else ""
                hot_comments.append(f"「{raw_txt[:90]}」{like_tag}")
                if len(hot_comments) >= 3:
                    break

        parts = [f"翻到了相关的 B 站视频：{video_url}"]
        meta_bits = [b for b in (title, f"UP：{author_name}" if author_name else "", f"时长 {duration}" if duration else "") if b]
        if meta_bits:
            parts.append("标题与作者：" + " · ".join(meta_bits))
        if desc:
            parts.append(f"简介摘录：{desc}")
        if hot_comments:
            parts.append("前排高赞热评（可直接原句复述玩梗或带空降秒数）：" + "；".join(hot_comments))
        parts.append("如果确定就是群友提到的那个画面或梗，可以带上这个链接；不确定的话别硬凑。")
        return {
            "success": True,
            "found": True,
            "bvid": bvid,
            "url": video_url,
            "content": "\n".join(parts),
        }
