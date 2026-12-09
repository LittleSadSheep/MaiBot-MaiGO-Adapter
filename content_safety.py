"""QQ 群端内容合规硬防线、X/搞笑水视频搬运拦截与公共话题安全守门。

设计原则：
1. 与服务端 ``MaiGO`` 内容守门保持同口径但零运行时耦合（独立可测试），构成接入端最后一公里安全网；
2. 严禁建政、时政敏感议题、地域对立开盒与涉黄暴违法灰产从任何路径（主动搬运 / Replyer 偶发生成）出站至 QQ 群；
3. 严禁把 X/Twitter 风险源、悲痛悼念讣告与纯搞笑方言混剪水视频主动搬进 QQ 群，避免“建政翻车”或“刷屏发水视频”。
"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Dict, Optional, Sequence, Tuple
from urllib.parse import urlsplit

_ZERO_WIDTH_RE = re.compile(r"[\u200b-\u200f\u202a-\u202e\ufeff]+")
_WS_RE = re.compile(r"\s+")

_HIGH_RISK_SOCIAL_BRANCHES = frozenset({"x", "twitter", "x_ops", "x_crawler"})
_HIGH_RISK_SOCIAL_HOSTS = frozenset(
    {
        "x.com",
        "twitter.com",
        "t.co",
        "fxtwitter.com",
        "vxtwitter.com",
        "fixupx.com",
        "twittpr.com",
        "xcancel.com",
        "mobile.x.com",
        "mobile.twitter.com",
        "nitter.net",
    }
)

# 高置信度政治敏感与建政模式（绝不把日常地名或常规技术词汇误判为敏感词）
_POLITICAL_SENSITIVE_TERMS = (
    "建政",
    "键政",
    "时政讨论",
    "时政评论",
    "政治敏感",
    "政治立场",
    "政治体制",
    "意识形态",
    "政权颠覆",
    "颠覆政权",
    "执政党",
    "领导人",
    "中南海",
    "白宫",
    "国会山",
    "国会选举",
    "总统大选",
    "大选投票",
    "选举政党",
    "政变",
    "外交制裁",
    "制裁清单",
    "贸易战",
    "关税战",
    "芯片禁令制裁",
    "俄乌战局",
    "俄乌冲突",
    "俄乌战争",
    "巴以冲突",
    "言论审查",
    "反贼",
    "粉红",
    "润学",
    "台独",
    "港独",
    "疆独",
    "藏独",
    "武统",
    "游行示威",
    "示威游行",
    "街头抗议",
    "人大代表",
    "全国两会",
    "翻墙教程",
    "梯子教程",
)

_CONFLICT_HATE_TERMS = (
    "地域黑",
    "地图炮",
    "男女对立",
    "性别对立",
    "极端女权",
    "拳师",
    "开盒",
    "人肉搜索",
    "网络暴力",
    "网暴",
    "群体引战",
    "黑称互撕",
)

_NSFW_ILLEGAL_TERMS = (
    "色情网站",
    "色情资源",
    "约炮",
    "裸聊",
    "成人影片",
    "里番资源",
    "血腥屠杀",
    "自残教程",
    "自杀教程",
    "自杀方法",
    "网络赌博",
    "菠菜盘口",
    "吸毒教程",
    "嗑药教程",
    "非法灰产",
    "洗钱教程",
    "购买枪支",
)

_TRAGEDY_OBITUARY_TERMS = (
    "去世",
    "逝世",
    "享年",
    "讣告",
    "悼念",
    "不幸遇难",
    "因病离世",
    "意外身亡",
    "告别仪式",
)

_COMEDY_SHARE_TERMS = (
    "搞笑视频",
    "搞笑混剪",
    "搞笑短片",
    "沙雕视频",
    "整蛊视频",
    "方言混剪",
    "建议直接空耳",
    "直接空耳",
    "腔势太浓",
    "笑得停不下来",
    "笑到停不下来",
    "抽象神作",
    "抽象短片",
)

# 含技术、MC、AI、安全或音游研究价值的内容豁免误杀
_HIGH_SIGNAL_TECH_RE = re.compile(
    r"(?:minecraft|模组|格雷|机械动力|开源|github|漏洞|私钥|证书|算法|架构|论文|虚拟机|音游|编程|编译器|插件|服务器"
    r"|(?<![a-z])(?:ai|mc|cve)(?![a-z]))",
    re.IGNORECASE,
)

_EXTRA_BLOCKLIST_CACHE: Dict[str, Tuple[int, Tuple[str, ...]]] = {}


def _normalize_for_scan(text: str) -> Tuple[str, str]:
    """剥离零宽字符并返回规整小写串与去空白紧凑串，防止中插空格或零宽字符绕过检测。"""
    cleaned = _ZERO_WIDTH_RE.sub("", str(text or ""))
    collapsed = _WS_RE.sub(" ", cleaned).strip().lower()
    compact = _WS_RE.sub("", cleaned).lower()
    return collapsed, compact


def _contains_any_term(collapsed: str, compact: str, terms: Sequence[str]) -> str:
    for term in terms:
        norm = term.strip().lower()
        if not norm:
            continue
        if norm in collapsed or norm.replace(" ", "") in compact:
            return term
    return ""


def _load_extra_blocklist() -> Tuple[str, ...]:
    """按需读取宿主机自定义本地敏感词表（``MAIGO_EXTRA_BLOCKLIST_PATH``），按 mtime 缓存。"""
    raw_path = os.environ.get("MAIGO_EXTRA_BLOCKLIST_PATH", "").strip()
    if not raw_path:
        return ()
    path = Path(raw_path)
    try:
        stat = path.stat()
    except OSError:
        return ()
    mtime_ns = int(stat.st_mtime_ns)
    cached = _EXTRA_BLOCKLIST_CACHE.get(raw_path)
    if cached is not None and cached[0] == mtime_ns:
        return cached[1]
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return ()
    words = tuple(
        line.strip().lower()
        for line in lines
        if line.strip() and not line.strip().startswith("#")
    )
    _EXTRA_BLOCKLIST_CACHE[raw_path] = (mtime_ns, words)
    return words


def _is_high_risk_social_url(url: str) -> bool:
    """检查链接域名是否属于 X/Twitter 及其常见预览镜像域名。"""
    raw = str(url or "").strip()
    if not raw.startswith(("http://", "https://")):
        return False
    try:
        host = (urlsplit(raw).hostname or "").strip().lower()
    except ValueError:
        return False
    if not host:
        return False
    if host in _HIGH_RISK_SOCIAL_HOSTS:
        return True
    if host.endswith((".x.com", ".twitter.com", ".fxtwitter.com", ".vxtwitter.com", ".xcancel.com")):
        return True
    if host.startswith("nitter.") or ".nitter." in host:
        return True
    return False


def _scan_hard_redlines(text: str) -> Optional[Tuple[str, str]]:
    """检查是否命中建政/引战/色暴违法红线或宿主机额外词表；命中返回 ``(category, reason)``。"""
    collapsed, compact = _normalize_for_scan(text)
    if not compact:
        return None
    if _contains_any_term(collapsed, compact, _POLITICAL_SENSITIVE_TERMS):
        return "political_sensitive", "命中建政或敏感时政红线"
    if _contains_any_term(collapsed, compact, _CONFLICT_HATE_TERMS):
        return "conflict_hate", "命中地域对立或网暴开盒引战红线"
    if _contains_any_term(collapsed, compact, _NSFW_ILLEGAL_TERMS):
        return "nsfw_illegal", "命中低俗色情、暴力或违法灰产红线"
    extra_terms = _load_extra_blocklist()
    if extra_terms and _contains_any_term(collapsed, compact, extra_terms):
        return "custom_blocked", "命中自定义阻断词表"
    return None


def check_proactive_share_safety(
    *,
    source_branch: str,
    summary: str,
    reaction: str = "",
    links: Sequence[Dict[str, str]] = (),
) -> Tuple[bool, str]:
    """在待分享口袋入袋前过滤高风险与低营养水视频内容。

    触发条件：``ProactiveBoardDispatcher.ingest_board_messages`` 消费留言板时调用；
    执行顺序：先查硬红线 -> 再拦 X/Twitter 风险源与外链 -> 再拦悼念讣告与无价值纯搞笑混剪。
    """
    link_titles = " ".join(str(lk.get("title") or "") for lk in links if isinstance(lk, dict))
    link_urls = [str(lk.get("url") or "").strip() for lk in links if isinstance(lk, dict)]
    joined = " ".join(part for part in (summary, reaction, link_titles, " ".join(link_urls)) if part)

    hit = _scan_hard_redlines(joined)
    if hit is not None:
        return False, hit[1]

    src_norm = (source_branch or "").strip().lower()
    if src_norm in _HIGH_RISK_SOCIAL_BRANCHES or any(_is_high_risk_social_url(u) for u in link_urls):
        return False, "高风险外网社媒源严禁主动搬运入 QQ 群"

    collapsed, compact = _normalize_for_scan(" ".join(p for p in (summary, reaction, link_titles) if p))
    if _contains_any_term(collapsed, compact, _TRAGEDY_OBITUARY_TERMS):
        return False, "悲痛悼念与讣告资讯不主动搬运进 QQ 群"

    if _contains_any_term(collapsed, compact, _COMEDY_SHARE_TERMS) and not (
        _HIGH_SIGNAL_TECH_RE.search(collapsed) or _HIGH_SIGNAL_TECH_RE.search(compact)
    ):
        return False, "纯搞笑混剪水视频禁止主动搬运入 QQ 群"

    return True, ""


def check_qq_outbound_compliance(text: str) -> Tuple[bool, str]:
    """群聊出站终极防建政兜底：命中高置信政治/引战/色暴灰产红线时直接返回阻断。

    触发条件：``send_service.before_send`` 对每条待发送 QQ 群聊消息执行最终合规核查。
    """
    hit = _scan_hard_redlines(text)
    if hit is not None:
        return False, hit[1]
    return True, ""


def is_public_topic_safe(text: str) -> bool:
    """播中群聊公共话题上推直播间前的安全过滤：拒绝把建政/引战/色暴或讣告推入直播话头池。"""
    if _scan_hard_redlines(text) is not None:
        return False
    collapsed, compact = _normalize_for_scan(text)
    if _contains_any_term(collapsed, compact, _TRAGEDY_OBITUARY_TERMS):
        return False
    return True
