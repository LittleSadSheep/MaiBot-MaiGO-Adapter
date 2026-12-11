"""出站链接守卫：只放行上下文里确实出现过的链接，并限制同一群连续发链接。

背景：回复模型在拿不到链接时会凭记忆写一个网址，既可能是错的，也让人读起来像机器人；
另外同一个群里几分钟内连发几条“链接 + 一句话”，哪怕每条都有出处，也会显得像在搬运。

做法：
1. 凡是出现在群聊消息、见闻、联网查证结果、主动分享素材里的链接，都登记进“已知链接表”（带保质期）；
2. 麦麦要发出的消息里若带有表里没有的链接，整条拦下（宁可不发，也不发编出来的网址）；
3. 同一群两次带链接发言之间要隔开一段时间，除非对方刚明确索要链接。
"""

from __future__ import annotations

import re
import time
from typing import Callable, Dict, Iterable, List, Optional, Sequence
from urllib.parse import urlsplit

# 链接在中文标点或空白处结束；末尾若粘着标点再单独剥掉
_URL_RE = re.compile(r"https?://[^\s\u4e00-\u9fff<>\"'，。！？、；：）】》」]+", re.IGNORECASE)
_TRAILING_PUNCT = ".,;:!?)]}>'\"~"
# 对方在索要链接时的常见说法；命中则允许在冷却期内再次发链接
_ASK_LINK_RE = re.compile(r"(链接|网址|地址|原帖|出处|来源|仓库|在哪看|哪里看|发一?下|发我|丢一?下|给我)")

_MAX_KNOWN_URLS = 2000


def extract_urls(text: str) -> List[str]:
    """从文本里按出现顺序取出全部链接（去掉粘在末尾的标点，保持去重）。"""
    if not text:
        return []
    found: List[str] = []
    for raw in _URL_RE.findall(text):
        url = raw.rstrip(_TRAILING_PUNCT)
        if url and url not in found:
            found.append(url)
    return found


def url_key(url: str) -> str:
    """把链接归一成比对用的键：忽略协议、www 前缀、查询参数、片段与末尾斜杠，路径大小写保持不变。"""
    try:
        parts = urlsplit(url.strip())
    except ValueError:
        return url.strip().lower()
    host = (parts.hostname or "").lower()
    if host.startswith("www."):
        host = host[4:]
    path = parts.path.rstrip("/")
    return f"{host}{path}"


def asks_for_link(text: str) -> bool:
    """判断对方最近一句话是不是在明确索要链接/出处。"""
    return bool(text and _ASK_LINK_RE.search(text))


class LinkGuard:
    """已知链接表 + 同群发链接冷却，决定一条待发消息能不能放行。"""

    def __init__(
        self,
        *,
        enabled: bool = True,
        known_ttl_ms: int = 12 * 60 * 60 * 1000,
        group_link_cooldown_ms: int = 20 * 60 * 1000,
        allowed_url_prefixes: Sequence[str] = (),
        clock_ms: Optional[Callable[[], int]] = None,
    ) -> None:
        self._clock_ms: Callable[[], int] = clock_ms or (lambda: int(time.time() * 1000))
        self._enabled = bool(enabled)
        self._known_ttl_ms = max(60_000, int(known_ttl_ms))
        self._cooldown_ms = max(0, int(group_link_cooldown_ms))
        self._allowed_prefix_keys: List[str] = []
        # 链接键 -> 最近一次见到的时间
        self._known: Dict[str, int] = {}
        # 群号 -> 麦麦上一次发出带链接消息的时间
        self._last_link_sent_ms: Dict[str, int] = {}
        self.update_allowed_prefixes(allowed_url_prefixes)

    def update(
        self,
        *,
        enabled: bool,
        known_ttl_ms: int,
        group_link_cooldown_ms: int,
        allowed_url_prefixes: Sequence[str],
    ) -> None:
        """配置热更新时刷新开关、保质期、冷却与固定放行前缀。"""
        self._enabled = bool(enabled)
        self._known_ttl_ms = max(60_000, int(known_ttl_ms))
        self._cooldown_ms = max(0, int(group_link_cooldown_ms))
        self.update_allowed_prefixes(allowed_url_prefixes)

    def update_allowed_prefixes(self, prefixes: Iterable[str]) -> None:
        keys = [url_key(p) for p in prefixes if p and p.strip().startswith(("http://", "https://"))]
        self._allowed_prefix_keys = [k for k in keys if k]

    @property
    def enabled(self) -> bool:
        return self._enabled

    def record_text(self, text: str) -> int:
        """把文本里出现的所有链接登记为已知，返回登记条数。"""
        return self.record_urls(extract_urls(text))

    def record_urls(self, urls: Iterable[str]) -> int:
        now_ms = int(self._clock_ms())
        added = 0
        for url in urls:
            key = url_key(url)
            if not key:
                continue
            self._known[key] = now_ms
            added += 1
        if len(self._known) > _MAX_KNOWN_URLS:
            self._purge(now_ms)
        return added

    def _purge(self, now_ms: int) -> None:
        cutoff = now_ms - self._known_ttl_ms
        self._known = {k: ts for k, ts in self._known.items() if ts >= cutoff}
        if len(self._known) > _MAX_KNOWN_URLS:
            newest = sorted(self._known.items(), key=lambda kv: kv[1], reverse=True)[:_MAX_KNOWN_URLS]
            self._known = dict(newest)

    def is_known(self, url: str) -> bool:
        key = url_key(url)
        if not key:
            return False
        for prefix in self._allowed_prefix_keys:
            if key == prefix or key.startswith(prefix + "/"):
                return True
        seen_ms = self._known.get(key)
        if seen_ms is None:
            return False
        return int(self._clock_ms()) - seen_ms <= self._known_ttl_ms

    def unknown_urls(self, text: str) -> List[str]:
        return [url for url in extract_urls(text) if not self.is_known(url)]

    def check_outbound(self, text: str, *, group_id: str = "", asked_for_link: bool = False) -> Optional[str]:
        """检查一条待发消息：放行返回 None，需要拦下返回原因。"""
        if not self._enabled:
            return None
        urls = extract_urls(text)
        if not urls:
            return None
        unknown = [url for url in urls if not self.is_known(url)]
        if unknown:
            return f"链接没有出处（上下文里从未出现过）：{' '.join(unknown[:3])}"
        gid = (group_id or "").strip()
        if gid and self._cooldown_ms > 0 and not asked_for_link:
            last_ms = self._last_link_sent_ms.get(gid, 0)
            if last_ms > 0:
                remain_ms = self._cooldown_ms - (int(self._clock_ms()) - last_ms)
                if remain_ms > 0:
                    return f"同群刚发过链接，还需间隔 {remain_ms // 60_000 + 1} 分钟"
        return None

    def note_outbound_sent(self, text: str, *, group_id: str = "") -> None:
        """消息真正发出后调用：带链接的群消息开始计冷却，并把它的链接也记为已知。"""
        urls = extract_urls(text)
        if not urls:
            return
        self.record_urls(urls)
        gid = (group_id or "").strip()
        if gid:
            self._last_link_sent_ms[gid] = int(self._clock_ms())
