"""真人感主动搬运与择群分享调度器（待分享口袋 + 动态气氛守门 + 六道护栏）。

设计原则（模拟真实人类刷手机后的分享节奏）：
1. 跨端精选分享（来自 MaiGO 留言板 ``@maibot``，如 B 站/频道/RSS 顺手看到的宝藏内容）
   不立即盲发，先进入带保质期（默认 5 小时）的持久化待分享口袋并叠加随机人类延迟；
2. 严守单线程心智占用（「俩手一个脑子」）：正在直播或麦麦自身刚密集聊天时暂缓；
3. 严守六道社交护栏：
   - 隐私红线：绝不将 ``private`` 留言带入群聊；
   - 深夜免打扰：夜间静默，睡着的时间不计入保质期；隔夜素材次日解禁后每日限量补发（默认至多 1 条），不集中轰炸；
   - 无人回应自动闭嘴：某群上次主动冒泡后若尚无真人说话，锁定该群直到真人开口再解锁；
   - 氛围择时：群里正密集聊无关话题时暂缓；若恰好聊到同类词则高分顺势接茬，否则等待适度冷群暖场；
   - 动态群画像宁缺毋滥：仅记录多人多次高频出现的活跃词，低置信度或疑似反串语气直接忽略不硬整；
   - 单条单发 + 冷却 + 每日上限：同一条分享最多只发往 1 个最合适群，只发一句话吐槽+链接（不转封面），
     并把最终“说不说”的把关权交给直面当前真实群聊语境的 Maisaka。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import random
import re
import time
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from .content_safety import check_proactive_share_safety
from .context_cache import SessionTracker, is_in_quiet_hours

_KEEP_SEEN_IDS = 300
_MAX_RECENT_GROUP_MSGS = 24
_TOPIC_MATCH_WINDOW_MS = 15 * 60 * 1000
_RECENT_BUSY_COUNT_WINDOW_MS = 5 * 60 * 1000
_REHEARSAL_WINDOW_MS = 10 * 60 * 1000
_PROFILE_WINDOW_MS = 24 * 60 * 60 * 1000
_LIVE_STALE_DEFAULT_MS = 180_000
_DEFAULT_VETO_TIMEOUT_MS = 90_000
_VETO_LIGHT_BACKOFF_MS = 10 * 60 * 1000
_SELF_ECHO_WINDOW_MS = 6 * 60 * 60 * 1000
_MAX_RECENT_SELF_TEXTS = 12
_MAX_PERSISTED_SELF_TEXTS = 10
# 唤醒时间保质期逐日累加免打扰窗口重叠时的枚举天数上限，正常素材跨度远小于此，仅防极端配置死循环
_MAX_OVERLAP_SCAN_DAYS = 40

# 提取英文技术词与连续中文片段，再对中文片段做去虚词 2~4 字滑窗切分以精准匹配无空格中文聊天
_ASCII_TOKEN_RE = re.compile(r"[A-Za-z][A-Za-z0-9_+#.-]{1,23}")
_ZH_RUN_RE = re.compile(r"[\u4e00-\u9fff]{2,}")
_REPLY_HEADER_RE = re.compile(r"\[回复了[^\]]*\]")
_MEDIA_TAG_RE = re.compile(r"\[(?:表情包|表情|图片|动画表情|闪传|文件|语音|视频)[^\]]*\]")
_AT_MENTION_RE = re.compile(r"@\S+")
_LONG_DIGIT_RE = re.compile(r"\d{6,}")
_HTTP_URL_RE = re.compile(r"https?://[^\s\u4e00-\u9fff]+")
_BV_RE = re.compile(r"\bbv[0-9a-zA-Z]{6,16}\b", re.IGNORECASE)
_BOOK_TITLE_RE = re.compile(r"《([^》]{2,24})》")
# 含这些高频虚词/助词/代词的边界不适合作为独立话题核心词
_ZH_FUNC_CHARS = frozenset("的了是在我你他她它也都要就会很把被给让对和与及跟或但而却又还再才只就这那哪谁吗呢吧啊呀哇哦嗯哈草个些")
_STOPWORDS = frozenset(
    {
        "这个",
        "那个",
        "什么",
        "怎么",
        "感觉",
        "真的",
        "假的",
        "不是",
        "可以",
        "就是",
        "一下",
        "大家",
        "今天",
        "刚才",
        "现在",
        "有点",
        "好像",
        "其实",
        "但是",
        "所以",
        "因为",
        "如果",
        "已经",
        "还是",
        "哈哈",
        "确实",
        "笑死",
        "离谱",
        "不错",
        "应该",
        "可能",
        "知道",
        "觉得",
        "看看",
        "有没有",
        "怎么样",
        "为什么",
        "一个",
        "我们",
        "你们",
        "他们",
        "最近",
        "刷到",
        "视频",
        "内容",
        "方面",
        "时候",
        "东西",
        "消息",
        "回复",
        "表情",
        "表情包",
        "图片",
        "链接",
        "群友",
        "粉丝",
        "麦麦",
    }
)
# 含明显反串、阴阳怪气或玩梗标记的句子不计入群画像统计，防止误把反串当真心话
_SARCASM_MARKERS = ("反串", "狗头", "/s", "赢麻了", "典中典", "孝死", "真的假的", "急了")

_SOURCE_LABELS = {
    "bilibili_ops": "B站",
    "tg_channels": "频道",
    "rss_collector": "订阅源",
    "x_ops": "X",
    "hermes_research": "外网",
    "daily_feeder": "网上",
}


def _default_now_ms() -> int:
    return int(time.time() * 1000)


def _default_rand_int(lo: int, hi: int) -> int:
    if hi <= lo:
        return lo
    return random.randint(lo, hi)


def _extract_tokens(text: str) -> List[str]:
    """抽取用于中文无空格聊天话题撞车与群画像统计的标准化关键词（先剥离引用头/表情包/@提及）。"""
    if not text:
        return []
    cleaned = _REPLY_HEADER_RE.sub(" ", text)
    cleaned = _MEDIA_TAG_RE.sub(" ", cleaned)
    cleaned = _AT_MENTION_RE.sub(" ", cleaned)
    out: List[str] = []
    seen: set[str] = set()

    for m in _ASCII_TOKEN_RE.findall(cleaned):
        tok = m.strip().lower()
        if len(tok) >= 2 and tok not in _STOPWORDS and not tok.isdigit() and tok not in seen:
            seen.add(tok)
            out.append(tok)

    for run in _ZH_RUN_RE.findall(cleaned):
        # 按虚词切开连续中文块，避免把“的/了/在/我”等粘进话题词里
        segs = [s for s in re.split(f"[{re.escape(''.join(_ZH_FUNC_CHARS))}]", run) if len(s) >= 2]
        for seg in segs:
            n = len(seg)
            for size in (4, 3, 2):
                if n < size:
                    continue
                for i in range(0, n - size + 1):
                    gram = seg[i : i + size]
                    if gram in _STOPWORDS or gram in seen:
                        continue
                    seen.add(gram)
                    out.append(gram)
    return out


def _sanitize_self_echo_text(text: str) -> str:
    """清洗自身出站文本用于同群 6 小时防复读比对：保留公开链接与 BV 号，剥离 @ 提及与长数字账号。"""
    clean = " ".join(str(text or "").split()).strip()
    if not clean:
        return ""
    held_tokens: List[str] = []

    def _hold(match: re.Match[str]) -> str:
        idx = len(held_tokens)
        held_tokens.append(match.group(0))
        return f"__KEEP_TOK_{idx}__"

    clean = _HTTP_URL_RE.sub(_hold, clean)
    clean = _BV_RE.sub(_hold, clean)
    clean = _AT_MENTION_RE.sub(" ", clean)
    clean = _MEDIA_TAG_RE.sub(" ", clean)
    clean = _LONG_DIGIT_RE.sub(" ", clean)
    for idx, val in enumerate(held_tokens):
        clean = clean.replace(f"__KEEP_TOK_{idx}__", val)
    return " ".join(clean.split()).strip()[:200]


def _looks_sarcastic(text: str) -> bool:
    """粗筛明显反串或阴阳怪气句式，避免写入动态群画像。"""
    low = (text or "").lower()
    return any(marker in low for marker in _SARCASM_MARKERS)


# 供同插件具身公共话题提炼模块复用同一套中文拆词与反串判定逻辑
extract_chat_tokens = _extract_tokens
looks_sarcastic = _looks_sarcastic


def _has_active_live_session(active_sessions: Sequence[Dict[str, Any]], *, now_ms: int) -> bool:
    """判断 MaiGO 当前是否存在健康在播的直播/游戏场次（供单线程心智门控使用）。"""
    for item in active_sessions:
        if not isinstance(item, dict):
            continue
        status = str(item.get("status") or "active").strip().lower()
        if status != "active":
            continue
        last_hb = int(item.get("last_heartbeat_ms") or item.get("started_at_ms") or 0)
        if last_hb > 0 and now_ms - last_hb > _LIVE_STALE_DEFAULT_MS:
            continue
        return True
    return False


@dataclass(frozen=True)
class ProactiveShareSettings:
    """主动搬运与择群分享运行参数。"""

    enabled: bool = True
    platform: str = "qq"
    self_branch_id: str = "maibot"
    allowed_group_ids: Tuple[str, ...] = ()
    stash_ttl_ms: int = 300 * 60 * 1000
    # 隔夜素材（在免打扰时段睡过觉）次日解禁后每日最多补发几条；0 表示隔夜素材一律不再补发
    overnight_catchup_limit: int = 1
    quiet_start_hour: int = 0
    quiet_start_minute: int = 0
    quiet_end_hour: int = 8
    quiet_end_minute: int = 30
    # 冷群暖场（没人在聊相关话题、纯找机会冒泡）的最晚小时；到点后只允许话题撞车时接茬
    cold_group_latest_hour: int = 23
    timezone_offset_hours: int = 8
    group_cooldown_ms: int = 180 * 60 * 1000
    daily_limit: int = 3
    min_delay_ms: int = 45_000
    max_delay_ms: int = 150_000
    busy_chat_window_ms: int = 180_000
    self_busy_window_ms: int = 120_000
    cold_group_min_idle_ms: int = 15 * 60 * 1000
    skip_when_live: bool = True
    unanswered_lock_limit: int = 1
    group_profile_auto_enabled: bool = True
    veto_timeout_ms: int = _DEFAULT_VETO_TIMEOUT_MS
    topic_match_only_group_ids: Tuple[str, ...] = ()
    hush_cooldown_ms: int = 300 * 60 * 1000


@dataclass
class PendingShareCheck:
    """待核对是否被 Maisaka 静默否决的触发记录，超时未出站即自动回滚计数与冷却。"""

    group_id: str
    message_id: int
    triggered_at_ms: int
    prev_last_shared_ms: int
    prev_unanswered: int
    expires_check_ms: int

    def to_dict(self) -> Dict[str, Any]:
        return {
            "group_id": self.group_id,
            "message_id": self.message_id,
            "triggered_at_ms": self.triggered_at_ms,
            "prev_last_shared_ms": self.prev_last_shared_ms,
            "prev_unanswered": self.prev_unanswered,
            "expires_check_ms": self.expires_check_ms,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> Optional["PendingShareCheck"]:
        gid = str(data.get("group_id") or "").strip()
        if not gid:
            return None
        try:
            return cls(
                group_id=gid,
                message_id=int(data["message_id"]),
                triggered_at_ms=int(data["triggered_at_ms"]),
                prev_last_shared_ms=int(data.get("prev_last_shared_ms") or 0),
                prev_unanswered=max(0, int(data.get("prev_unanswered") or 0)),
                expires_check_ms=int(data["expires_check_ms"]),
            )
        except (KeyError, TypeError, ValueError):
            return None


@dataclass
class StashedBoardShare:
    """存放在待分享口袋里的单条精选搬运素材。"""

    message_id: int
    source_branch: str
    visibility: str
    summary: str
    reaction: str
    links: List[Dict[str, str]]
    created_at_ms: int
    ready_at_ms: int
    expires_at_ms: int

    def to_dict(self) -> Dict[str, Any]:
        return {
            "message_id": self.message_id,
            "source_branch": self.source_branch,
            "visibility": self.visibility,
            "summary": self.summary,
            "reaction": self.reaction,
            "links": list(self.links),
            "created_at_ms": self.created_at_ms,
            "ready_at_ms": self.ready_at_ms,
            "expires_at_ms": self.expires_at_ms,
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> Optional["StashedBoardShare"]:
        try:
            msg_id = int(data["message_id"])
        except (KeyError, TypeError, ValueError):
            return None
        return cls(
            message_id=msg_id,
            source_branch=str(data.get("source_branch") or ""),
            visibility=str(data.get("visibility") or "public"),
            summary=str(data.get("summary") or ""),
            reaction=str(data.get("reaction") or ""),
            links=[dict(x) for x in (data.get("links") or ()) if isinstance(x, dict)],
            created_at_ms=int(data.get("created_at_ms") or 0),
            ready_at_ms=int(data.get("ready_at_ms") or 0),
            expires_at_ms=int(data.get("expires_at_ms") or 0),
        )


@dataclass
class GroupRuntimeState:
    """单个白名单群的实时气氛、冷却、无人回应计数、近期出站摘要与高置信度滚动主题。"""

    last_human_ms: int = 0
    # 最近一条真人消息是否带有文字；只有表情包/图片的收尾说明群里已经没人在聊，不能当成适合暖场
    last_human_has_text: bool = True
    last_shared_ms: int = 0
    unanswered_shares: int = 0
    confident_topics: List[str] = field(default_factory=list)
    # 近期真人消息仅在内存窗口滚动保存，不落盘原文，防止无谓堆积群聊记录
    recent_messages: List[Tuple[int, str, str]] = field(default_factory=list)
    # 近期本群麦麦出站发言脱敏摘要（仅留 6 小时内话题关键词与公开链接，用于同群防复读）
    recent_self_texts: List[Tuple[int, str]] = field(default_factory=list)
    muted_until_ms: int = 0

    def to_persisted_dict(self) -> Dict[str, Any]:
        return {
            "last_human_ms": self.last_human_ms,
            "last_shared_ms": self.last_shared_ms,
            "unanswered_shares": self.unanswered_shares,
            "confident_topics": list(self.confident_topics),
            "recent_self_texts": [[ts, txt] for ts, txt in self.recent_self_texts[-_MAX_PERSISTED_SELF_TEXTS:]],
            "muted_until_ms": self.muted_until_ms,
        }

    @classmethod
    def from_persisted_dict(cls, data: Dict[str, Any]) -> "GroupRuntimeState":
        parsed_self: List[Tuple[int, str]] = []
        for entry in (data.get("recent_self_texts") or ()):
            if isinstance(entry, (list, tuple)) and len(entry) == 2:
                try:
                    ts = int(entry[0])
                except (TypeError, ValueError):
                    continue
                txt = str(entry[1] or "").strip()
                if txt:
                    parsed_self.append((ts, txt[:200]))
        return cls(
            last_human_ms=int(data.get("last_human_ms") or 0),
            last_shared_ms=int(data.get("last_shared_ms") or 0),
            unanswered_shares=max(0, int(data.get("unanswered_shares") or 0)),
            confident_topics=[str(x) for x in (data.get("confident_topics") or ()) if str(x).strip()][:8],
            recent_self_texts=parsed_self[-_MAX_PERSISTED_SELF_TEXTS:],
            muted_until_ms=max(0, int(data.get("muted_until_ms") or 0)),
        )


class ProactiveBoardDispatcher:
    """消费 MaiGO 跨端留言板中的精选分享，经待分享口袋与六道护栏择群触发 Maisaka 主动发声。"""

    def __init__(
        self,
        ctx: Any,
        tracker: SessionTracker,
        settings: ProactiveShareSettings,
        *,
        state_path: Optional[Path],
        logger: Optional[logging.Logger] = None,
        clock_ms: Callable[[], int] = _default_now_ms,
        rand_int: Callable[[int, int], int] = _default_rand_int,
    ) -> None:
        self._ctx = ctx
        self._tracker = tracker
        self._settings = settings
        self._state_path = state_path
        self._logger = logger or logging.getLogger("plugin.maigo_adapter")
        self._clock_ms = clock_ms
        self._rand_int = rand_int

        self._seen_ids: List[int] = []
        self._stash: List[StashedBoardShare] = []
        self._groups: Dict[str, GroupRuntimeState] = {}
        self._daily_date: str = ""
        self._daily_count: int = 0
        # 隔夜补发计数：与每日额度同日翻转并持久化，重启后不重置，保证隔夜素材每日最多补发 N 条
        self._catchup_date: str = ""
        self._catchup_count: int = 0
        self._self_reply_times_ms: List[int] = []
        self._pending_checks: List[PendingShareCheck] = []
        self._dispatched_by_stream: Dict[str, Tuple[int, str, StashedBoardShare]] = {}

    def update_settings(self, settings: ProactiveShareSettings) -> None:
        self._settings = settings

    def load(self) -> None:
        """从插件数据目录加载已处理留言、待分享口袋与各群冷却/无人回应状态。"""
        if self._state_path is None or not self._state_path.exists():
            return
        try:
            raw = json.loads(self._state_path.read_text(encoding="utf-8"))
        except Exception as exc:
            self._logger.warning(f"读取主动分享状态失败（{self._state_path}），从空状态起步: {exc}")
            return
        self._seen_ids = [int(x) for x in (raw.get("seen_ids") or ())][- _KEEP_SEEN_IDS:]
        self._stash = [
            item
            for entry in (raw.get("stash") or ())
            if isinstance(entry, dict)
            for item in [StashedBoardShare.from_dict(entry)]
            if item is not None
        ]
        groups_raw = raw.get("groups")
        if isinstance(groups_raw, dict):
            self._groups = {
                str(gid): GroupRuntimeState.from_persisted_dict(val)
                for gid, val in groups_raw.items()
                if isinstance(val, dict)
            }
        self._daily_date = str(raw.get("daily_date") or "")
        self._daily_count = max(0, int(raw.get("daily_count") or 0))
        # 兼容旧 state 文件：无隔夜补发字段时从 0 起步
        self._catchup_date = str(raw.get("catchup_date") or "")
        self._catchup_count = max(0, int(raw.get("catchup_count") or 0))
        self._pending_checks = [
            chk
            for entry in (raw.get("pending_checks") or ())
            if isinstance(entry, dict)
            for chk in [PendingShareCheck.from_dict(entry)]
            if chk is not None
        ]

    def save(self) -> None:
        """原子写盘持久化主动分享状态，重启后不丢冷却计数、不重复发声。"""
        if self._state_path is None:
            return
        payload = {
            "seen_ids": self._seen_ids[-_KEEP_SEEN_IDS:],
            "stash": [item.to_dict() for item in self._stash],
            "groups": {gid: st.to_persisted_dict() for gid, st in self._groups.items()},
            "daily_date": self._daily_date,
            "daily_count": self._daily_count,
            "catchup_date": self._catchup_date,
            "catchup_count": self._catchup_count,
            "pending_checks": [chk.to_dict() for chk in self._pending_checks],
        }
        try:
            self._state_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._state_path.with_suffix(".tmp")
            tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(tmp, self._state_path)
        except OSError as exc:
            self._logger.error(f"保存主动分享状态失败（{self._state_path}）: {exc}")

    def _local_dt(self, ts_ms: int) -> datetime:
        tz = timezone(timedelta(hours=self._settings.timezone_offset_hours))
        return datetime.fromtimestamp(ts_ms / 1000.0, tz=tz)

    def _is_quiet_hours(self, ts_ms: int) -> bool:
        """判断当前本地时刻是否落在深夜免打扰区间（精确到分钟，支持跨零点配置）。"""
        return is_in_quiet_hours(
            ts_ms,
            start_hour=self._settings.quiet_start_hour,
            start_minute=self._settings.quiet_start_minute,
            end_hour=self._settings.quiet_end_hour,
            end_minute=self._settings.quiet_end_minute,
            tz_offset_hours=self._settings.timezone_offset_hours,
        )

    def _quiet_overlap_ms(self, start_ms: int, end_ms: int) -> int:
        """统计 [start_ms, end_ms) 落在每日深夜免打扰窗口内的总毫秒数。

        窗口语义与 ``is_in_quiet_hours`` 完全一致：本地时区、起点含终点不含、
        起止相同视为不启用、结束时刻早于起始时刻表示跨零点窗口。
        处理顺序：按本地日从查询起点前一天枚举到终点后一天，逐日构造窗口并累加与查询区间的交集；
        枚举天数有上限，防止跨度异常的素材拖慢巡检。
        """
        if end_ms <= start_ms:
            return 0
        start_min = self._settings.quiet_start_hour * 60 + self._settings.quiet_start_minute
        end_min = self._settings.quiet_end_hour * 60 + self._settings.quiet_end_minute
        if start_min == end_min:
            return 0
        tz = timezone(timedelta(hours=self._settings.timezone_offset_hours))
        first_day = datetime.fromtimestamp(start_ms / 1000.0, tz=tz).date()
        last_day = datetime.fromtimestamp(end_ms / 1000.0, tz=tz).date()
        if (last_day - first_day).days > _MAX_OVERLAP_SCAN_DAYS:
            last_day = first_day + timedelta(days=_MAX_OVERLAP_SCAN_DAYS)
        total = 0
        day = first_day - timedelta(days=1)
        while day <= last_day + timedelta(days=1):
            day_start = datetime(day.year, day.month, day.day, tzinfo=tz)
            window_start = day_start + timedelta(minutes=start_min)
            window_end = day_start + timedelta(minutes=end_min)
            if end_min < start_min:
                # 跨零点窗口（如 23:00-次日07:00）：终点落到次日的对应时刻
                window_end += timedelta(days=1)
            overlap_start = max(start_ms, int(window_start.timestamp() * 1000))
            overlap_end = min(end_ms, int(window_end.timestamp() * 1000))
            if overlap_end > overlap_start:
                total += overlap_end - overlap_start
            day += timedelta(days=1)
        return total

    def _stash_expired(self, created_ms: int, now_ms: int) -> bool:
        """判断素材是否已过保质期：免打扰时段睡着的时间不计入，只按清醒时间累计。

        设计原因：深夜贴上留言板的分享若按墙钟过期，会在免打扰结束前全部作废，
        白天永远无料可发；改为清醒时间后素材次日早上仍可用，隔夜补发数量由每日上限另行约束。
        """
        wall = now_ms - created_ms
        if wall <= 0:
            return False
        awake = wall - self._quiet_overlap_ms(created_ms, now_ms)
        return awake >= max(1, self._settings.stash_ttl_ms)

    def _is_overnight_share(self, share: StashedBoardShare, now_ms: int) -> bool:
        """判断素材是否属于隔夜补发：入袋后在免打扰时段睡过至少一段（如深夜贴的留言次日早上补发）。"""
        return self._quiet_overlap_ms(share.created_at_ms, now_ms) > 0

    def _rollover_daily_counter(self, ts_ms: int) -> None:
        day_key = self._local_dt(ts_ms).strftime("%Y-%m-%d")
        if self._daily_date != day_key:
            self._daily_date = day_key
            self._daily_count = 0
        # 隔夜补发计数与每日额度同一本地日翻转
        if self._catchup_date != day_key:
            self._catchup_date = day_key
            self._catchup_count = 0

    def _group_state(self, group_id: str) -> GroupRuntimeState:
        return self._groups.setdefault(group_id, GroupRuntimeState())

    def mute_group(self, group_id: str, duration_ms: Optional[int] = None, *, reason: str = "") -> int:
        """对指定群挂起主动分享静默冷却窗口（被嫌吵/自表态收声后立即停发主动搬运）。"""
        gid = (group_id or "").strip()
        if not gid:
            return 0
        now_ms = int(self._clock_ms())
        dur = self._settings.hush_cooldown_ms if duration_ms is None else max(0, int(duration_ms))
        if dur <= 0:
            return 0
        st = self._group_state(gid)
        until_ms = now_ms + dur
        if until_ms > st.muted_until_ms:
            st.muted_until_ms = until_ms
            self._logger.info(
                f"群 {gid} 进入主动分享静默冷却 {dur // 60_000} 分钟"
                + (f"（原因：{reason}）" if reason else "")
            )
            self.save()
        return st.muted_until_ms

    def is_group_muted(self, group_id: str, now_ms: Optional[int] = None) -> bool:
        """判断指定群此刻是否处于被嫌吵后的静默冷却期内。"""
        gid = (group_id or "").strip()
        if not gid:
            return False
        st = self._groups.get(gid)
        if st is None:
            return False
        cur = int(self._clock_ms()) if now_ms is None else int(now_ms)
        return st.muted_until_ms > cur

    def muted_groups_snapshot(self, now_ms: Optional[int] = None) -> Dict[str, int]:
        """返回仍在冷却期内的群号与截至时间戳映射，供插件启动后同步给具身协调器。"""
        cur = int(self._clock_ms()) if now_ms is None else int(now_ms)
        return {
            gid: st.muted_until_ms
            for gid, st in self._groups.items()
            if st.muted_until_ms > cur
        }

    def _refresh_confident_topics(self, st: GroupRuntimeState, now_ms: int) -> None:
        """仅基于多名群友多次重复提及的词更新高置信度活跃话题；低置信度一律留空。"""
        if not self._settings.group_profile_auto_enabled:
            st.confident_topics = []
            return
        cutoff = now_ms - _PROFILE_WINDOW_MS
        token_counts: Dict[str, int] = {}
        token_senders: Dict[str, set[str]] = {}
        for ts_ms, sender_id, text in st.recent_messages:
            if ts_ms < cutoff or _looks_sarcastic(text):
                continue
            for tok in _extract_tokens(text):
                token_counts[tok] = token_counts.get(tok, 0) + 1
                token_senders.setdefault(tok, set()).add(sender_id or "anon")
        # 严守宁缺毋滥：至少 2 位不同群友且累计提及 >= 3 次才算高置信度活跃方向，否则留空
        qualified = [
            (count, len(tok), tok)
            for tok, count in token_counts.items()
            if count >= 3 and len(token_senders.get(tok, ())) >= 2
        ]
        # 按出现次数降序、词长降序排列，并将被更长同频词包含的短子串折叠去重（如“机械”折叠到“机械动力”）
        qualified.sort(key=lambda item: (-item[0], -item[1], item[2]))
        kept: List[str] = []
        for count, _length, tok in qualified:
            if any(tok in existing and token_counts.get(existing, 0) >= count for existing in kept):
                continue
            kept.append(tok)
            if len(kept) >= 6:
                break
        st.confident_topics = kept

    def record_human_activity(self, *, group_id: str, sender_id: str, text: str) -> None:
        """记录白名单群真人入站消息：立刻解除该群无人回应锁定，并更新实时气氛与高置信度话题。"""
        gid = (group_id or "").strip()
        if not gid:
            return
        if self._settings.allowed_group_ids and gid not in self._settings.allowed_group_ids:
            return
        now_ms = int(self._clock_ms())
        st = self._group_state(gid)
        was_locked = st.unanswered_shares > 0
        st.last_human_ms = now_ms
        # 只要群里有真人再次发言，立即解除冷场自说自话锁
        st.unanswered_shares = 0
        clean_text = " ".join((text or "").split()).strip()
        # 去掉表情包/图片/引用头/@ 之后还剩文字，才算真正在聊天；纯表情包收尾不算
        bare_text = _AT_MENTION_RE.sub(" ", _MEDIA_TAG_RE.sub(" ", _REPLY_HEADER_RE.sub(" ", clean_text))).strip()
        st.last_human_has_text = bool(bare_text)
        if clean_text:
            st.recent_messages.append((now_ms, (sender_id or "").strip(), clean_text[:160]))
            if len(st.recent_messages) > _MAX_RECENT_GROUP_MSGS:
                del st.recent_messages[:-_MAX_RECENT_GROUP_MSGS]
            self._refresh_confident_topics(st, now_ms)
        if was_locked:
            self.save()

    def record_self_reply(self, *, group_id: str = "", text: str = "") -> None:
        """记录麦麦自身发出聊天回复的时间与本群出站要点，并核销对应群待确认的主动分享记录。"""
        now_ms = int(self._clock_ms())
        self._self_reply_times_ms.append(now_ms)
        cutoff = now_ms - max(self._settings.self_busy_window_ms, 60_000)
        self._self_reply_times_ms = [t for t in self._self_reply_times_ms if t >= cutoff][-16:]
        gid = (group_id or "").strip()
        need_save = False
        if gid and self._pending_checks:
            before = len(self._pending_checks)
            self._pending_checks = [chk for chk in self._pending_checks if chk.group_id != gid]
            if len(self._pending_checks) != before:
                need_save = True
        if gid and self._dispatched_by_stream:
            stale_streams = [sid for sid, (_ts, dg, _sh) in self._dispatched_by_stream.items() if dg == gid]
            for sid in stale_streams:
                self._dispatched_by_stream.pop(sid, None)
        clean_echo = _sanitize_self_echo_text(text) if gid and text else ""
        if gid and clean_echo:
            st = self._group_state(gid)
            echo_cutoff = now_ms - _SELF_ECHO_WINDOW_MS
            st.recent_self_texts = [item for item in st.recent_self_texts if item[0] >= echo_cutoff]
            st.recent_self_texts.append((now_ms, clean_echo))
            if len(st.recent_self_texts) > _MAX_RECENT_SELF_TEXTS:
                del st.recent_self_texts[:-_MAX_RECENT_SELF_TEXTS]
            need_save = True
        if need_save:
            self.save()

    def active_dispatched_share(
        self,
        stream_id: str,
        *,
        within_ms: int = _DEFAULT_VETO_TIMEOUT_MS,
    ) -> Optional[StashedBoardShare]:
        """返回刚向指定会话触发且尚未发出的主动分享素材，供 Replyer 拿到完整链接与槽点。"""
        sid = (stream_id or "").strip()
        if not sid:
            return None
        entry = self._dispatched_by_stream.get(sid)
        if entry is None:
            return None
        triggered_ms, _gid, share = entry
        if int(self._clock_ms()) - triggered_ms > max(1_000, int(within_ms)):
            self._dispatched_by_stream.pop(sid, None)
            return None
        return share

    def _reconcile_vetoed_shares(self, now_ms: int) -> bool:
        """超时未检测到出站发言的触发判定为 Maisaka 静默否决：回滚每日额度、无人回应锁与重冷却。"""
        if not self._pending_checks:
            return False
        still_pending: List[PendingShareCheck] = []
        rolled_back = False
        for chk in self._pending_checks:
            if now_ms < chk.expires_check_ms:
                still_pending.append(chk)
                continue
            rolled_back = True
            st = self._group_state(chk.group_id)
            if st.unanswered_shares > 0:
                st.unanswered_shares = max(0, st.unanswered_shares - 1)
            if self._settings.group_cooldown_ms > 0:
                target_last = chk.triggered_at_ms - max(0, self._settings.group_cooldown_ms - _VETO_LIGHT_BACKOFF_MS)
                st.last_shared_ms = max(chk.prev_last_shared_ms, target_last)
            else:
                st.last_shared_ms = chk.prev_last_shared_ms
            if self._daily_count > 0 and self._local_dt(chk.triggered_at_ms).strftime("%Y-%m-%d") == self._daily_date:
                self._daily_count -= 1
            self._logger.info(
                f"群 {chk.group_id} 主动分享（board_msg=#{chk.message_id}）超时未外发，"
                "判定为 Maisaka 预演跳过，已回滚每日次数与长冷却"
            )
        self._pending_checks = still_pending
        return rolled_back

    def _build_recent_chat_snapshot(self, group_id: str, now_ms: int) -> List[str]:
        """整理目标群最近 10 分钟在场匿名群友的简短对话脉络（严禁包含真实账号 ID），供反应预演。"""
        st = self._groups.get(group_id)
        if st is None or not st.recent_messages:
            return []
        cutoff = now_ms - _REHEARSAL_WINDOW_MS
        window_msgs = [(ts, uid, txt) for ts, uid, txt in st.recent_messages if ts >= cutoff and txt.strip()]
        if not window_msgs:
            return []
        alias_map: Dict[str, str] = {}
        lines: List[str] = []
        for _ts, uid, txt in window_msgs[-5:]:
            key = uid or "__anon__"
            if key not in alias_map:
                idx = len(alias_map)
                alias_map[key] = f"群友{chr(ord('A') + idx)}" if idx < 26 else f"群友#{idx + 1}"
            lines.append(f"- {alias_map[key]}：{txt[:80]}")
        return lines

    def _is_self_chat_busy(self, now_ms: int) -> bool:
        """过去 self_busy_window_ms 内麦麦连回 >= 2 条消息视为正高强度聊天，暂缓搬运手机见闻。"""
        win = self._settings.self_busy_window_ms
        if win <= 0:
            return False
        recent = [t for t in self._self_reply_times_ms if now_ms - t <= win]
        return len(recent) >= 2

    def ingest_board_messages(
        self,
        board_messages: Sequence[Dict[str, Any]],
        *,
        visibility: str = "group",
    ) -> int:
        """把提及本端的新留言收入待分享口袋（严格过滤私密内容、自身留言并按 ID 去重）。"""
        if not self._settings.enabled:
            return 0
        vis_norm = (visibility or "group").strip().lower()
        # 隐私红线：private 视图拉出的留言绝不进入群聊待分享口袋
        if vis_norm == "private":
            return 0
        now_ms = int(self._clock_ms())
        added = 0
        rejected = 0
        seen_set = set(self._seen_ids)
        for msg in board_messages:
            if not isinstance(msg, dict):
                continue
            try:
                msg_id = int(msg.get("id") or 0)
            except (TypeError, ValueError):
                continue
            if msg_id <= 0 or msg_id in seen_set:
                continue
            src_branch = str(msg.get("source_branch") or "").strip().lower()
            if src_branch == self._settings.self_branch_id:
                continue
            msg_vis = str(msg.get("visibility") or vis_norm).strip().lower()
            if msg_vis == "private":
                continue

            summary = " ".join(str(msg.get("summary") or "").split()).strip()
            reaction = " ".join(str(msg.get("reaction") or "").split()).strip()
            if not summary and not reaction:
                continue

            links: List[Dict[str, str]] = []
            for mat in msg.get("materials") or ():
                if not isinstance(mat, dict) or str(mat.get("kind") or "").lower() != "link":
                    continue
                url = " ".join(str(mat.get("url") or "").split()).strip()
                if url.startswith(("http://", "https://")):
                    links.append({"url": url, "title": str(mat.get("title") or "").strip()[:80]})

            created_at_ms = int(msg.get("created_at_ms") or now_ms)
            # 基础截止时刻只做记录与持久化展示；实际过期判定走 _stash_expired（免打扰时段暂停计时）
            expires_at_ms = created_at_ms + self._settings.stash_ttl_ms
            seen_set.add(msg_id)
            self._seen_ids.append(msg_id)
            if len(self._seen_ids) > _KEEP_SEEN_IDS:
                del self._seen_ids[:-_KEEP_SEEN_IDS]

            # 已经超过口袋保质期的旧留言直接记已见丢弃，绝不补发过期内容；
            # 保质期按清醒时间计（免打扰时段暂停计时），深夜素材次日仍可隔夜补发
            if self._stash_expired(created_at_ms, now_ms):
                continue

            # 接入端安全守门：涉建政/引战/色暴、X 外网风险源、讣告悼念与纯搞笑混剪直接丢弃不入待分享口袋
            safe_ok, reject_reason = check_proactive_share_safety(
                source_branch=src_branch,
                summary=summary,
                reaction=reaction,
                links=links,
            )
            if not safe_ok:
                rejected += 1
                self._logger.warning(f"留言 #{msg_id} 未通过主动搬运安全准入（{reject_reason}），已丢弃")
                continue

            delay_ms = self._rand_int(self._settings.min_delay_ms, max(self._settings.min_delay_ms, self._settings.max_delay_ms))
            ready_at_ms = max(now_ms, created_at_ms) + delay_ms
            self._stash.append(
                StashedBoardShare(
                    message_id=msg_id,
                    source_branch=src_branch,
                    visibility=msg_vis,
                    summary=summary[:240],
                    reaction=reaction[:160],
                    links=links[:3],
                    created_at_ms=created_at_ms,
                    ready_at_ms=ready_at_ms,
                    expires_at_ms=expires_at_ms,
                )
            )
            added += 1

        if added > 0 or rejected > 0:
            self.save()
        return added

    def _group_recently_discussed_share(
        self,
        st: GroupRuntimeState,
        share: StashedBoardShare,
        now_ms: int,
    ) -> bool:
        """判断麦麦 6 小时内是否已在本群聊过同一视频/链接或《作品名》，防止同群重讲一遍。"""
        cutoff = now_ms - _SELF_ECHO_WINDOW_MS
        recent_texts = [txt for ts, txt in st.recent_self_texts if ts >= cutoff and txt]
        if not recent_texts:
            return False
        recent_joined = " ".join(recent_texts)
        recent_low = recent_joined.lower()

        # 1. URL 或 BV 号命中
        recent_bvs = {bv.lower() for bv in _BV_RE.findall(recent_joined)}
        for lk in share.links:
            url = (lk.get("url") or "").strip().rstrip("/").lower()
            if url and url in recent_low:
                return True
            for bv in _BV_RE.findall(url):
                if bv.lower() in recent_bvs:
                    return True

        # 2. 《作品名》命中（如早上刚在群里提过《行吧》）
        title_blob = f"{share.summary} {' '.join(lk.get('title', '') for lk in share.links)}"
        recent_titles = {t.strip().lower() for t in _BOOK_TITLE_RE.findall(recent_joined) if t.strip()}
        for work in _BOOK_TITLE_RE.findall(title_blob):
            w_low = work.strip().lower()
            if w_low and (w_low in recent_titles or w_low in recent_low):
                return True

        # 3. 主题核心词高度重合（至少命中 3 个去噪 2~4 字词）
        share_toks = set(_extract_tokens(title_blob))
        if len(share_toks) >= 3:
            recent_toks = set(_extract_tokens(recent_joined))
            if len(share_toks & recent_toks) >= 3:
                return True
        return False

    def _score_group_for_share(
        self,
        group_id: str,
        share: StashedBoardShare,
        *,
        now_ms: int,
    ) -> Optional[Tuple[float, str, List[str]]]:
        """评估某个候选群此刻是否适合发这条分享；不适合返回 None，适合返回 (得分, 模式, 群活跃词)。"""
        st = self._group_state(group_id)
        # 护栏 0：被嫌吵或主动收声后的静默冷却期内，绝不再主动挑话头刷存在感
        if st.muted_until_ms > now_ms:
            return None
        # 护栏 1：无人回应锁死，绝不连着自说自话
        if st.unanswered_shares >= self._settings.unanswered_lock_limit:
            return None
        # 护栏 2：单群冷却与 6 小时同群防复读
        if st.last_shared_ms > 0 and now_ms - st.last_shared_ms < self._settings.group_cooldown_ms:
            return None
        if self._group_recently_discussed_share(st, share, now_ms):
            return None

        share_tokens = set(
            _extract_tokens(
                f"{share.summary} {share.reaction} {' '.join(lk.get('title', '') for lk in share.links)}"
            )
        )

        # 检查该群最近 15 分钟真实消息，判断是否正在聊同类话题或正忙于无关对话
        recent_15m = [item for item in st.recent_messages if now_ms - item[0] <= _TOPIC_MATCH_WINDOW_MS]
        recent_5m = [item for item in recent_15m if now_ms - item[0] <= _RECENT_BUSY_COUNT_WINDOW_MS]
        recent_tokens: set[str] = set()
        for _, _, txt in recent_15m:
            recent_tokens.update(_extract_tokens(txt))
        overlap = share_tokens & recent_tokens

        # 路径 A1：群里近期刚好聊到相近话题/同类梗 -> 顺势接茬（高优先级）
        if len(overlap) >= 2 or (len(overlap) == 1 and any(len(tok) >= 3 for tok in overlap)):
            score = 100.0 + len(overlap) * 10.0
            if st.confident_topics and (share_tokens & set(st.confident_topics)):
                score += 15.0
            return score, "topic_match", list(st.confident_topics)

        # 护栏 3：未命中同类话题时，若群里刚有密集无关聊天或 3 分钟内刚有人发言 -> 暂缓不硬插话
        if st.last_human_ms > 0 and now_ms - st.last_human_ms < self._settings.busy_chat_window_ms:
            return None
        if len(recent_5m) >= 4:
            return None

        # 开发类群等仅限话题撞车接梗：不允许无关联冷场主动硬塞视频
        if group_id in self._settings.topic_match_only_group_ids:
            return None

        # 路径 A2 前置：群里最后只剩表情包、或已过当天暖场截止时刻，说明大家要么没在聊、要么该休息了，
        # 此时再主动冒泡只会吓到人，只保留上面的话题撞车接茬
        if st.last_human_ms > 0 and not st.last_human_has_text:
            return None
        if self._local_dt(now_ms).hour >= self._settings.cold_group_latest_hour:
            return None

        # 路径 A2：冷群暖场窗口（安静超过 cold_group_min_idle_minutes；冷启动尚无记录时仅兜底允许）
        idle_ms = (now_ms - st.last_human_ms) if st.last_human_ms > 0 else self._settings.cold_group_min_idle_ms
        if idle_ms < self._settings.cold_group_min_idle_ms:
            return None

        score = 50.0
        # 更偏向近期活跃过但眼下刚好静下来的群，其次命中高置信度群活跃主题加分
        if st.last_human_ms > 0:
            score += 20.0
            idle_hours = idle_ms / 3_600_000.0
            score -= min(idle_hours, 24.0) * 0.5
        if st.confident_topics and (share_tokens & set(st.confident_topics)):
            score += 25.0
        return score, "cold_group", list(st.confident_topics)

    def _build_proactive_prompt(
        self,
        share: StashedBoardShare,
        *,
        mode: str,
        group_topics: Sequence[str],
        recent_chat_lines: Sequence[str] = (),
        now_ms: int = 0,
    ) -> str:
        """构造主动分享的发声提示：只交代素材事实与原始链接，说什么、怎么说交给 Maisaka 按当下群聊语境自行决定。

        刻意不传板上预写的反应与槽点：预写台词会被原样复述，三层提示里出现同一句话是“人机感”的主要来源。
        """
        where = _SOURCE_LABELS.get(share.source_branch, "网上")
        link_block = ""
        if share.links:
            primary = share.links[0]
            url = primary["url"]
            title = primary.get("title") or ""
            link_block = f"\n原始链接：{url}" + (f"（{title}）" if title else "")
        # 隔夜素材已经睡过一晚，开场白不再说“刚才”，避免明显的时间错位露馅
        overnight = now_ms > 0 and self._quiet_overlap_ms(share.created_at_ms, now_ms) > 0
        lead = (
            f"你之前刷{where}的时候看到一个内容：{share.summary}{link_block}"
            if overnight
            else f"你刚才空闲刷{where}时顺手看到一个内容：{share.summary}{link_block}"
        )
        scene_hint = (
            "看群里大家最近刚好聊到相近话题，如果觉得顺手可以顺势提一嘴。"
            if mode == "topic_match"
            else "群里这会儿比较安静，如果觉得这群里的大家会感兴趣，可以随手提一下。"
        )
        profile_line = (
            f"\n（该群近期较常聊的方向：{', '.join(group_topics)}；若群风向已变以最新聊天记录为准）"
            if group_topics
            else ""
        )
        rehearsal_block = ""
        if recent_chat_lines:
            rehearsal_block = "\n【该群最近 10 分钟在场对话脉络】\n" + "\n".join(recent_chat_lines)
        return (
            f"{lead}\n"
            f"{scene_hint}{profile_line}{rehearsal_block}\n"
            "【发不发、怎么发由你判断】\n"
            "1. 先看一眼上面的群聊氛围，做个预演：内容跟群里的兴趣对不上、群里正在认真讨论别的事、"
            "或者近期有人嫌你吵，就什么都不发（无参数 wait）；\n"
            "2. 决定发时 `reply` 的 `msg_id` 留空，不引用任何旧消息；链接和背景已经给齐，不用再调用搜索或查证工具；\n"
            "3. 话怎么说完全按你此刻的心情和这个群的语气来，像顺口跟熟人提一件刚看到的事；"
            "链接只能用上面给出的那一个，不要自己补别的网址。"
        )

    async def _resolve_group_to_stream(self, group_id: str) -> Optional[str]:
        try:
            raw = await self._ctx.chat.get_stream_by_group_id(group_id, platform=self._settings.platform)
        except Exception as exc:
            self._logger.warning(f"主动分享查询群 {group_id} 会话失败: {exc}")
            return None
        stream = raw.get("stream") if isinstance(raw, dict) and isinstance(raw.get("stream"), dict) else raw
        if isinstance(stream, dict) and stream.get("stream_id"):
            return str(stream["stream_id"])
        return None

    async def tick(self, *, active_sessions: Sequence[Dict[str, Any]] = ()) -> List[Tuple[int, str]]:
        """巡检待分享口袋：清理过期素材，并在全部护栏放行时择最优单群触发主动发声。"""
        if not self._settings.enabled:
            return []
        now_ms = int(self._clock_ms())
        self._rollover_daily_counter(now_ms)
        rolled_back = self._reconcile_vetoed_shares(now_ms)

        # 1. 先清理超保质期的旧条目：清醒时间过完就自然忘掉，绝不积压补发
        # （免打扰时段暂停计时，深夜素材次日早上仍在，隔夜补发条数由每日上限另行约束）
        before = len(self._stash)
        self._stash = [item for item in self._stash if not self._stash_expired(item.created_at_ms, now_ms)]
        expired_dropped = len(self._stash) != before
        dirty = expired_dropped or rolled_back

        if not self._stash:
            if dirty:
                self.save()
            return []

        # 2. 全局护栏：日上限、深夜免打扰、播中避让、自身密集聊天避让
        if self._settings.daily_limit <= 0 or self._daily_count >= self._settings.daily_limit:
            if dirty:
                self.save()
            return []
        if self._is_quiet_hours(now_ms):
            if dirty:
                self.save()
            return []
        if self._settings.skip_when_live and _has_active_live_session(active_sessions, now_ms=now_ms):
            if dirty:
                self.save()
            return []
        if self._is_self_chat_busy(now_ms):
            if dirty:
                self.save()
            return []

        allowed_groups = list(self._settings.allowed_group_ids)
        if not allowed_groups:
            if dirty:
                self.save()
            return []

        # 3. 逐条检查已过随机延迟的候选素材；单轮最多触发 1 条，避免一口气连发两条
        dispatched: List[Tuple[int, str]] = []
        remaining: List[StashedBoardShare] = []
        sent_this_tick = False

        for share in self._stash:
            if sent_this_tick or share.ready_at_ms > now_ms:
                remaining.append(share)
                continue

            # 隔夜素材（睡过免打扰时段的）受每日隔夜补发上限约束：
            # 超限则留在口袋继续等合适氛围，清醒时间耗尽后自然作废，避免早晨集中补发轰炸
            if self._is_overnight_share(share, now_ms) and self._catchup_count >= max(0, self._settings.overnight_catchup_limit):
                remaining.append(share)
                continue

            best_choice: Optional[Tuple[float, str, str, List[str]]] = None
            for gid in allowed_groups:
                scored = self._score_group_for_share(gid, share, now_ms=now_ms)
                if scored is None:
                    continue
                score, mode, topics = scored
                if best_choice is None or score > best_choice[0]:
                    best_choice = (score, gid, mode, topics)

            if best_choice is None:
                # 所有允许群近期都已经聊过同链接/同作品时，直接视为已消化丢弃，避免 5 小时后再刷出来重发
                if all(self._group_recently_discussed_share(self._group_state(gid), share, now_ms) for gid in allowed_groups):
                    self._logger.info(
                        f"主动分享素材（board_msg=#{share.message_id}）近 6 小时已在目标群聊过，跳过不再重复搬运"
                    )
                    dirty = True
                    continue
                # 否则继续留在口袋暂缓等待合适氛围
                remaining.append(share)
                continue

            _, chosen_gid, mode, group_topics = best_choice
            stream_id = await self._resolve_group_to_stream(chosen_gid)
            if not stream_id:
                remaining.append(share)
                continue

            recent_lines = self._build_recent_chat_snapshot(chosen_gid, now_ms)
            prompt = self._build_proactive_prompt(
                share,
                mode=mode,
                group_topics=group_topics,
                recent_chat_lines=recent_lines,
                now_ms=now_ms,
            )
            try:
                res = await self._ctx.maisaka.proactive.trigger(
                    stream_id,
                    prompt,
                    reason="maigo_board_share",
                    priority="低",
                    metadata={
                        "source": "maigo_board",
                        "board_message_id": share.message_id,
                        "source_branch": share.source_branch,
                        "mode": mode,
                        "urls": [lk["url"] for lk in share.links],
                    },
                )
            except Exception as exc:
                self._logger.error(f"触发主动分享失败（msg=#{share.message_id}, group={chosen_gid}）: {exc}")
                remaining.append(share)
                continue

            if isinstance(res, dict) and res.get("success") is True:
                st = self._group_state(chosen_gid)
                prev_last_shared = st.last_shared_ms
                prev_unanswered = st.unanswered_shares
                st.last_shared_ms = now_ms
                st.unanswered_shares += 1
                self._daily_count += 1
                # 隔夜素材消耗隔夜补发额度（与每日额度独立计数），便于观察早晨补发节奏
                overnight_dispatched = self._is_overnight_share(share, now_ms)
                if overnight_dispatched:
                    self._catchup_count += 1
                self._pending_checks.append(
                    PendingShareCheck(
                        group_id=chosen_gid,
                        message_id=share.message_id,
                        triggered_at_ms=now_ms,
                        prev_last_shared_ms=prev_last_shared,
                        prev_unanswered=prev_unanswered,
                        expires_check_ms=now_ms + max(1_000, int(self._settings.veto_timeout_ms)),
                    )
                )
                self._dispatched_by_stream[stream_id] = (now_ms, chosen_gid, share)
                sent_this_tick = True
                dispatched.append((share.message_id, chosen_gid))
                self._logger.info(
                    f"已按 {mode} 氛围向群 {chosen_gid} 触发主动分享（board_msg=#{share.message_id}, "
                    f"今日第 {self._daily_count} 条"
                    + (f"，隔夜补发 第 {self._catchup_count} 条" if overnight_dispatched else "")
                    + "）"
                )
            else:
                self._logger.warning(f"主动分享未被宿主受理（board_msg=#{share.message_id}, group={chosen_gid}）: {res}")
                remaining.append(share)

        self._stash = remaining
        if dispatched or dirty:
            self.save()
        return dispatched

    @property
    def stash_size(self) -> int:
        return len(self._stash)

    def confident_topics_of(self, group_id: str) -> Tuple[str, ...]:
        """返回指定群当前的高置信度活跃话题列表（用于观测与单测）。"""
        st = self._groups.get(group_id)
        return tuple(st.confident_topics) if st is not None else ()
