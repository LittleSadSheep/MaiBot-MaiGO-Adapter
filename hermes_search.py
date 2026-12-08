"""群聊遇到未知近期实事、典故或热梗时，直连同机 Hermes 搜索后端现场核实。

触发条件：``lookup_unknown_topic`` 工具在异步向 MaiGO 留言板投递后台深度查证之前调用；
执行顺序：先查 10 分钟内存缓存 -> 未命中且不在短冷却内则通过 ``hermes --print-runtime-command``
探测免 API Key 的同机 Hermes 运行时与 ``web_search_tool``（复用 ``subscriptions.toml`` 中的代理），
在 MaiBot 宿主 30 秒插件 RPC 上限内（默认 12 秒）拿回核实摘要与出处链接并彻底脱敏。
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from pathlib import Path
import re
import shutil
import time
import tomllib
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence, Tuple

from .embodied_attention import sanitize_public_text

_CACHE_TTL_MS = 600_000
_CACHE_MAX_ENTRIES = 32
_PROBE_TIMEOUT_S = 4.0
_NO_PROXY_LAN = "127.0.0.1,localhost,192.168.1.203,192.168.1.254"
_DEFAULT_AGENT_ROOT = "/root/.hermes/hermes-agent"
_SYS_PATH_RE = re.compile(r"sys\.path\.insert\(0,\s*'([^']+)'\)")
_RESULT_MARKER = "__HERMES_WEB_RES__"

# 固定短脚本仅从 sys.argv 读取参数，严禁拼接任何用户输入的查询文本防命令注入
_HERMES_SEARCH_SNIPPET = (
    "import os, pathlib, sys; "
    "agent_root, query, limit = sys.argv[1], sys.argv[2], int(sys.argv[3]); "
    "sys.path.insert(0, agent_root); "
    "sys._hermes_pin_default_home = True; "
    "import hermes_bootstrap; "
    "os.environ.setdefault('HERMES_HOME', str(pathlib.Path(agent_root).parent)); "
    "from tools.web_tools import web_search_tool; "
    f"print({_RESULT_MARKER!r} + str(web_search_tool(query, limit=limit)))"
)

HermesRunnerFn = Callable[
    [Sequence[str], float, Optional[Dict[str, str]]],
    Awaitable[Tuple[int, str, str]],
]


def _default_now_ms() -> int:
    return int(time.time() * 1000)


async def _default_hermes_runner(
    argv: Sequence[str],
    timeout_s: float,
    env: Optional[Dict[str, str]] = None,
) -> Tuple[int, str, str]:
    """安全启动子进程执行 Hermes 运行时探针或 web_search，超时强杀防止句柄泄漏。"""
    merged_env = os.environ.copy()
    if env:
        merged_env.update(env)
    proc = await asyncio.create_subprocess_exec(
        *argv,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=merged_env,
    )
    try:
        out_b, err_b = await asyncio.wait_for(proc.communicate(), timeout=timeout_s)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()
        raise
    return (
        int(proc.returncode or 0),
        out_b.decode("utf-8", errors="replace"),
        err_b.decode("utf-8", errors="replace"),
    )


class HermesWebSearcher:
    """复用同机 Hermes 免密钥网页搜索后端，在当轮对话内实时查清实事与典故。"""

    def __init__(
        self,
        *,
        enabled: bool = True,
        hermes_bin: str = "",
        subscriptions_config_path: str = "/root/.hermes/workspace/subscriptions.toml",
        proxy_url: str = "",
        timeout_ms: int = 12_000,
        cooldown_ms: int = 8_000,
        clock_ms: Callable[[], int] = _default_now_ms,
        runner: HermesRunnerFn = _default_hermes_runner,
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self._enabled = bool(enabled)
        self._hermes_bin = (hermes_bin or "").strip()
        self._subscriptions_config_path = (subscriptions_config_path or "").strip()
        self._proxy_url = (proxy_url or "").strip()
        self._timeout_ms = max(2_000, min(25_000, int(timeout_ms)))
        self._cooldown_ms = max(0, int(cooldown_ms))
        self._clock_ms = clock_ms
        self._runner = runner
        self._logger = logger or logging.getLogger("plugin.maigo_adapter")
        self._runtime_info: Optional[Tuple[str, str]] = None
        self._cached_proxy_from_file: Optional[str] = None
        self._last_search_ms: int = -10**9
        self._cache: Dict[str, Tuple[int, Dict[str, Any]]] = {}

    def update_settings(
        self,
        *,
        enabled: bool,
        hermes_bin: str,
        subscriptions_config_path: str,
        proxy_url: str,
        timeout_ms: int,
        cooldown_ms: int,
    ) -> None:
        """配置热更新时重置运行时与代理缓存，确保路径或代理调整立即生效。"""
        clean_bin = (hermes_bin or "").strip()
        clean_sub = (subscriptions_config_path or "").strip()
        if clean_bin != self._hermes_bin:
            self._runtime_info = None
        if clean_sub != self._subscriptions_config_path or (proxy_url or "").strip() != self._proxy_url:
            self._cached_proxy_from_file = None
        self._enabled = bool(enabled)
        self._hermes_bin = clean_bin
        self._subscriptions_config_path = clean_sub
        self._proxy_url = (proxy_url or "").strip()
        self._timeout_ms = max(2_000, min(25_000, int(timeout_ms)))
        self._cooldown_ms = max(0, int(cooldown_ms))

    def _resolve_bin(self) -> str:
        if self._hermes_bin:
            return self._hermes_bin
        found = shutil.which("hermes")
        if found:
            return found
        candidate = Path("/root/.local/bin/hermes")
        if candidate.exists():
            return str(candidate)
        return ""

    def _resolve_proxy_url(self) -> str:
        if self._proxy_url:
            return self._proxy_url
        if self._cached_proxy_from_file is not None:
            return self._cached_proxy_from_file
        resolved = ""
        if self._subscriptions_config_path:
            cfg_path = Path(self._subscriptions_config_path)
            if cfg_path.exists():
                try:
                    data = tomllib.loads(cfg_path.read_text(encoding="utf-8"))
                    resolved = str(data.get("proxy_url") or "").strip()
                except Exception as exc:
                    self._logger.warning(f"读取 Hermes 订阅代理配置失败（{cfg_path}）: {exc}")
        self._cached_proxy_from_file = resolved
        return resolved

    def _build_env(self) -> Dict[str, str]:
        proxy = self._resolve_proxy_url()
        if not proxy:
            return {}
        return {
            "HTTP_PROXY": proxy,
            "HTTPS_PROXY": proxy,
            "http_proxy": proxy,
            "https_proxy": proxy,
            "NO_PROXY": _NO_PROXY_LAN,
            "no_proxy": _NO_PROXY_LAN,
        }

    async def _discover_runtime(self, bin_path: str, *, timeout_s: float) -> Optional[Tuple[str, str]]:
        """通过 ``--print-runtime-command`` 探测 Hermes 隔离 Python 路径，避免硬编码版本目录。"""
        if self._runtime_info is not None:
            return self._runtime_info
        try:
            rc, stdout_text, stderr_text = await self._runner(
                [bin_path, "--print-runtime-command"],
                min(_PROBE_TIMEOUT_S, timeout_s),
                None,
            )
        except (asyncio.TimeoutError, OSError) as exc:
            self._logger.warning(f"探测 Hermes 运行时命令失败: {exc}")
            return None
        if rc != 0:
            self._logger.warning(f"Hermes 运行时探针返回非零状态 rc={rc}: {stderr_text[:160]!r}")
            return None
        raw = (stdout_text or "").strip()
        try:
            cmd_parts = json.loads(raw)
        except json.JSONDecodeError:
            self._logger.warning(f"解析 Hermes 运行时命令 JSON 失败: {raw[:160]!r}")
            return None
        if not isinstance(cmd_parts, list) or not cmd_parts or not str(cmd_parts[0]).strip():
            return None
        python_bin = str(cmd_parts[0]).strip()
        joined = " ".join(str(part) for part in cmd_parts)
        match = _SYS_PATH_RE.search(joined)
        agent_root = match.group(1).strip() if match else _DEFAULT_AGENT_ROOT
        self._runtime_info = (python_bin, agent_root)
        return self._runtime_info

    def _get_cached(self, norm_key: str, now_ms: int) -> Optional[Dict[str, Any]]:
        item = self._cache.get(norm_key)
        if item is None:
            return None
        cached_ms, payload = item
        if now_ms - cached_ms > _CACHE_TTL_MS:
            self._cache.pop(norm_key, None)
            return None
        return dict(payload)

    def _put_cache(self, norm_key: str, now_ms: int, payload: Dict[str, Any]) -> None:
        self._cache[norm_key] = (now_ms, dict(payload))
        if len(self._cache) > _CACHE_MAX_ENTRIES:
            oldest_key = min(self._cache.items(), key=lambda kv: kv[1][0])[0]
            self._cache.pop(oldest_key, None)

    async def search(self, query: str, *, limit: int = 4) -> Dict[str, Any]:
        """在宿主 RPC 超时预算内调用同机 Hermes ``web_search_tool`` 返回脱敏实事依据。"""
        if not self._enabled:
            return {"available": False, "found": False, "items": [], "content": ""}
        clean_query = sanitize_public_text(query)[:80]
        if len(clean_query) < 2:
            return {"available": False, "found": False, "items": [], "content": ""}

        now_ms = int(self._clock_ms())
        norm_key = " ".join(clean_query.lower().split())
        cached = self._get_cached(norm_key, now_ms)
        if cached is not None:
            cached["cached"] = True
            return cached

        bin_path = self._resolve_bin()
        if not bin_path:
            return {"available": False, "found": False, "items": [], "content": ""}

        if self._cooldown_ms > 0 and now_ms - self._last_search_ms < self._cooldown_ms:
            return {"available": True, "found": False, "throttled": True, "items": [], "content": ""}

        total_budget_s = self._timeout_ms / 1000.0
        t_start = time.monotonic()
        runtime = await self._discover_runtime(bin_path, timeout_s=total_budget_s)
        if runtime is None:
            return {"available": False, "found": False, "items": [], "content": ""}

        remaining_s = max(1.5, total_budget_s - (time.monotonic() - t_start))
        python_bin, agent_root = runtime
        self._last_search_ms = now_ms
        try:
            rc, stdout_text, stderr_text = await self._runner(
                [
                    python_bin,
                    "-I",
                    "-c",
                    _HERMES_SEARCH_SNIPPET,
                    agent_root,
                    clean_query,
                    str(max(1, min(6, int(limit)))),
                ],
                remaining_s,
                self._build_env(),
            )
        except asyncio.TimeoutError:
            self._logger.warning(f"Hermes 现场联网搜索超时（>{remaining_s:.1f}s）: query={clean_query!r}")
            return {"available": False, "found": False, "error": "timeout", "items": [], "content": ""}
        except OSError as exc:
            self._logger.warning(f"启动 Hermes 运行时搜索失败: {exc}")
            return {"available": False, "found": False, "error": "exec_error", "items": [], "content": ""}

        raw_out = (stdout_text or "").strip()
        if _RESULT_MARKER in raw_out:
            raw_json = raw_out.split(_RESULT_MARKER, 1)[-1].strip()
        else:
            raw_json = raw_out
        if not raw_json:
            self._logger.warning(f"Hermes 搜索返回空结果 rc={rc}: stderr={stderr_text[:160]!r}")
            return {"available": False, "found": False, "error": "empty", "items": [], "content": ""}

        try:
            parsed = json.loads(raw_json)
        except json.JSONDecodeError:
            self._logger.warning(f"Hermes 搜索输出非合法 JSON: {raw_json[:160]!r}")
            return {"available": False, "found": False, "error": "invalid_json", "items": [], "content": ""}
        if not isinstance(parsed, dict):
            return {"available": False, "found": False, "error": "invalid_payload", "items": [], "content": ""}
        if not parsed.get("success"):
            err_msg = str(parsed.get("error") or "search_failed")
            self._logger.warning(f"Hermes 现场联网搜索失败: query={clean_query!r}, error={err_msg}")
            return {"available": True, "found": False, "error": err_msg, "items": [], "content": ""}

        data_obj = parsed.get("data") if isinstance(parsed.get("data"), dict) else {}
        web_items = data_obj.get("web") if isinstance(data_obj.get("web"), list) else []
        clean_items: List[Dict[str, str]] = []
        for entry in web_items:
            if not isinstance(entry, dict):
                continue
            title = sanitize_public_text(str(entry.get("title") or ""))[:80]
            desc = sanitize_public_text(str(entry.get("description") or ""))[:180]
            url = " ".join(str(entry.get("url") or "").split()).strip()
            if not url.startswith(("http://", "https://")):
                url = ""
            if not title and not desc:
                continue
            clean_items.append({"title": title, "description": desc, "url": url})
            if len(clean_items) >= 4:
                break

        if not clean_items:
            miss_payload: Dict[str, Any] = {"available": True, "found": False, "items": [], "content": ""}
            self._put_cache(norm_key, now_ms, miss_payload)
            return miss_payload

        lines = [f"Hermes 现场联网检索「{clean_query}」返回 {len(clean_items)} 条实事线索："]
        for idx, item in enumerate(clean_items, 1):
            head = item["title"] or "相关报道"
            body = f"：{item['description']}" if item["description"] else ""
            link_part = f"（来源：{item['url']}）" if item["url"] else ""
            lines.append(f"{idx}. {head}{body}{link_part}")
        lines.append(
            "请结合以上核实到的真实背景，用平时群聊的口吻自然接话（若之前把它误当成了谐音梗或理解偏差，直接坦然顺口纠正即可；勿照念条目）。"
        )
        ok_payload: Dict[str, Any] = {
            "available": True,
            "found": True,
            "items": clean_items,
            "content": "\n".join(lines),
        }
        self._put_cache(norm_key, now_ms, ok_payload)
        return ok_payload
