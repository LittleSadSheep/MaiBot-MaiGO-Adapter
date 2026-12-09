"""MaiGO HTTP REST 客户端协议与 httpx 异步实现。"""

from __future__ import annotations

from typing import Any, AsyncIterator, Dict, List, Optional, Protocol, Tuple
import json

import httpx


class MaiGOClientError(RuntimeError):
    """调用 MaiGO 服务端发生的网络或状态码异常。"""


class MaiGOClient(Protocol):
    """MaiGO 同步插件依赖的异步接口端口。"""

    async def post_events(self, events: List[Dict[str, Any]]) -> Dict[str, Any]: ...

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
    ) -> Dict[str, Any]: ...

    async def consume_topic(self, topic_id: int, *, branch_id: str) -> Dict[str, Any]: ...

    async def recall_life(
        self,
        *,
        query: str = "",
        days: int = 30,
        limit: int = 5,
        target_visibility: str = "public",
        branch_id: str = "",
        high_confidence_only: bool = False,
        time_range: str = "",
        source: str = "",
        context_scope: str = "",
        timeout_ms: Optional[int] = None,
    ) -> str: ...

    async def relay_signal(self, payload: Dict[str, Any]) -> Dict[str, Any]: ...

    async def patch_signal(self, checkout_id: str, signal_id: int, payload: Dict[str, Any]) -> Dict[str, Any]: ...

    async def post_board(self, payload: Dict[str, Any]) -> Dict[str, Any]: ...

    async def post_sighting(self, payload: Dict[str, Any]) -> Dict[str, Any]: ...

    async def dispatch_branch_command(
        self,
        target_branch: str,
        payload: Dict[str, Any],
        *,
        timeout_ms: Optional[int] = None,
    ) -> Dict[str, Any]: ...

    async def close(self) -> None: ...


class HttpMaiGOClient:
    """基于 httpx.AsyncClient 的 MaiGO REST JSON 客户端。

    触发条件：插件后台刷新循环、发送完成上报钩子、规划前置注入与回想工具调用时触发；
    执行顺序：按需惰性构建带超时的 AsyncClient（携可选 Bearer 令牌）-> 发起 HTTP 请求
    -> 非 2xx 响应统一包装为 MaiGOClientError，供调用方降级放行并记录上下文日志。
    """

    def __init__(self, *, base_url: str, token: str = "", timeout_ms: int = 5_000) -> None:
        self._base_url = base_url.strip().rstrip("/")
        cleaned_token = token.strip()
        self._headers: Dict[str, str] = {"Authorization": f"Bearer {cleaned_token}"} if cleaned_token else {}
        self._timeout_s = max(0.5, timeout_ms / 1000)
        self._client: Optional[httpx.AsyncClient] = None

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            self._client = httpx.AsyncClient(
                base_url=self._base_url,
                headers=self._headers,
                timeout=self._timeout_s,
            )
        return self._client

    async def post_events(self, events: List[Dict[str, Any]]) -> Dict[str, Any]:
        """批量或单批上报 MaiBot 的入站/出站经历事件。"""
        if not self._base_url:
            raise MaiGOClientError("MaiGO 服务端地址未配置")
        client = self._get_client()
        try:
            resp = await client.post("/api/v1/events", json={"events": events})
            resp.raise_for_status()
            data = resp.json()
            return dict(data) if isinstance(data, dict) else {}
        except httpx.HTTPError as exc:
            raise MaiGOClientError(f"上报事件到 MaiGO 失败: {exc}") from exc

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
        """拉取指定可见性档位的慢层与快层双层上下文视图。"""
        if not self._base_url:
            raise MaiGOClientError("MaiGO 服务端地址未配置")
        params: Dict[str, Any] = {
            "branch_id": branch_id,
            "target_visibility": target_visibility,
            "include_topics": str(bool(include_topics)).lower(),
        }
        if if_brief_etag:
            params["if_brief_etag"] = if_brief_etag
        if active_actors:
            params["active_actors"] = active_actors
        if save_id:
            params["save_id"] = save_id
        if context_scope.strip():
            params["context_scope"] = context_scope.strip()
        client = self._get_client()
        try:
            resp = await client.get("/api/v1/views/context", params=params)
            resp.raise_for_status()
            data = resp.json()
            return dict(data) if isinstance(data, dict) else {}
        except httpx.HTTPError as exc:
            raise MaiGOClientError(f"拉取 MaiGO 上下文视图失败: {exc}") from exc

    async def consume_topic(self, topic_id: int, *, branch_id: str) -> Dict[str, Any]:
        """标记某条跨端话头已在当前分支提及，避免其他分支冷场时重复照念。"""
        if not self._base_url:
            raise MaiGOClientError("MaiGO 服务端地址未配置")
        client = self._get_client()
        try:
            resp = await client.post(f"/api/v1/topics/{int(topic_id)}/consume", json={"branch_id": branch_id})
            resp.raise_for_status()
            data = resp.json()
            return dict(data) if isinstance(data, dict) else {}
        except httpx.HTTPError as exc:
            raise MaiGOClientError(f"标记话头已消费失败: {exc}") from exc

    async def recall_life(
        self,
        *,
        query: str = "",
        days: int = 30,
        limit: int = 5,
        target_visibility: str = "public",
        branch_id: str = "",
        high_confidence_only: bool = False,
        time_range: str = "",
        source: str = "",
        context_scope: str = "",
        timeout_ms: Optional[int] = None,
    ) -> str:
        """调用 HTTP 经历检索口，支持按主题混合检索与按相对/绝对时间表翻看及来源筛选。"""
        if not self._base_url:
            raise MaiGOClientError("MaiGO 服务端地址未配置")
        client = self._get_client()
        params: Dict[str, Any] = {
            "days": int(days),
            "limit": int(limit),
            "target_visibility": target_visibility,
        }
        if query.strip():
            params["query"] = query.strip()
        if time_range.strip():
            params["time_range"] = time_range.strip()
        if source.strip():
            params["source"] = source.strip()
        if branch_id.strip():
            params["branch_id"] = branch_id.strip()
        if context_scope.strip():
            params["context_scope"] = context_scope.strip()
        if high_confidence_only:
            params["high_confidence_only"] = "true"
        req_timeout = max(0.1, timeout_ms / 1000.0) if timeout_ms is not None else self._timeout_s
        try:
            resp = await client.get("/api/v1/views/recall", params=params, timeout=req_timeout)
            resp.raise_for_status()
            data = resp.json()
            return str(data.get("text") or "") if isinstance(data, dict) else ""
        except httpx.HTTPError as exc:
            raise MaiGOClientError(f"检索 MaiGO 跨端经历失败: {exc}") from exc

    async def relay_signal(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """向当前活跃场次实时投递事项或口信（无活跃场次时服务端可自动落为待兑现约定）。"""
        if not self._base_url:
            raise MaiGOClientError("MaiGO 服务端地址未配置")
        client = self._get_client()
        try:
            resp = await client.post("/api/v1/sessions/active/signals", json=payload)
            resp.raise_for_status()
            data = resp.json()
            return dict(data) if isinstance(data, dict) else {}
        except httpx.HTTPError as exc:
            raise MaiGOClientError(f"向 MaiGO 实时投递事项失败: {exc}") from exc

    async def patch_signal(self, checkout_id: str, signal_id: int, payload: Dict[str, Any]) -> Dict[str, Any]:
        """更新场次实时信令状态或标记本端已完成外发通知。"""
        if not self._base_url:
            raise MaiGOClientError("MaiGO 服务端地址未配置")
        client = self._get_client()
        try:
            resp = await client.patch(f"/api/v1/sessions/{checkout_id}/signals/{int(signal_id)}", json=payload)
            resp.raise_for_status()
            data = resp.json()
            return dict(data) if isinstance(data, dict) else {}
        except httpx.HTTPError as exc:
            raise MaiGOClientError(f"更新 MaiGO 实时信令失败: {exc}") from exc

    async def post_board(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """向 MaiGO 留言板贴一条跨端留言（例如将未知热梗或求知线索静默派给后台研究分身）。"""
        if not self._base_url:
            raise MaiGOClientError("MaiGO 服务端地址未配置")
        client = self._get_client()
        try:
            resp = await client.post("/api/v1/board/messages", json=payload)
            resp.raise_for_status()
            data = resp.json()
            return dict(data) if isinstance(data, dict) else {}
        except httpx.HTTPError as exc:
            raise MaiGOClientError(f"向 MaiGO 留言板贴留言失败: {exc}") from exc

    async def post_sighting(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """向 MaiGO 直接上报结构化见闻（即时落入 topic_seeds，供直播端增量话头或回忆检索使用）。"""
        if not self._base_url:
            raise MaiGOClientError("MaiGO 服务端地址未配置")
        client = self._get_client()
        try:
            resp = await client.post("/api/v1/sightings", json=payload)
            resp.raise_for_status()
            data = resp.json()
            return dict(data) if isinstance(data, dict) else {}
        except httpx.HTTPError as exc:
            raise MaiGOClientError(f"向 MaiGO 上报见闻失败: {exc}") from exc

    async def dispatch_branch_command(
        self,
        target_branch: str,
        payload: Dict[str, Any],
        *,
        timeout_ms: Optional[int] = None,
    ) -> Dict[str, Any]:
        """向 MaiGO 跨端控制通道派发瞬时指令（如唤醒或休眠 Minecraft 服务端角色）并等待回执。"""
        clean_target = (target_branch or "").strip().lower()
        if not self._base_url or not clean_target:
            raise MaiGOClientError("MaiGO 服务端地址或目标分支标识为空")
        client = self._get_client()
        req_timeout = max(1.0, timeout_ms / 1000.0) if timeout_ms is not None else max(self._timeout_s, 11.0)
        try:
            resp = await client.post(
                f"/api/v1/branches/{clean_target}/commands",
                json=payload,
                timeout=req_timeout,
            )
            resp.raise_for_status()
            data = resp.json()
            return dict(data) if isinstance(data, dict) else {}
        except httpx.HTTPError as exc:
            raise MaiGOClientError(f"向 MaiGO 派发跨端控制指令失败 ({clean_target}): {exc}") from exc

    async def download_media(self, media_id: str) -> bytes:
        """从 MaiGO 拉取跨端临时中转图片的原始字节（JPEG/PNG）。"""
        clean_id = (media_id or "").strip()
        if not self._base_url or not clean_id:
            raise MaiGOClientError("MaiGO 服务端地址或 media_id 为空")
        client = self._get_client()
        try:
            resp = await client.get(f"/api/v1/media/{clean_id}")
            resp.raise_for_status()
            return bytes(resp.content)
        except httpx.HTTPError as exc:
            raise MaiGOClientError(f"从 MaiGO 拉取临时图片失败 ({clean_id}): {exc}") from exc

    async def stream_notifications(self) -> AsyncIterator[Tuple[str, Dict[str, Any]]]:
        """订阅 MaiGO SSE 通知流，逐帧产出 ``(event_type, data_dict)``（自动忽略保活注释帧）。"""
        if not self._base_url:
            raise MaiGOClientError("MaiGO 服务端地址未配置")
        timeout = httpx.Timeout(connect=5.0, read=None, write=5.0, pool=5.0)
        try:
            async with httpx.AsyncClient(base_url=self._base_url, headers=self._headers, timeout=timeout) as client:
                async with client.stream("GET", "/api/v1/stream/notifications") as resp:
                    resp.raise_for_status()
                    event_name = "message"
                    data_lines: List[str] = []
                    async for raw_line in resp.aiter_lines():
                        line = raw_line.rstrip("\r\n")
                        if not line:
                            if data_lines:
                                raw_data = "\n".join(data_lines)
                                try:
                                    parsed = json.loads(raw_data)
                                except json.JSONDecodeError:
                                    parsed = {"raw": raw_data}
                                yield event_name, (parsed if isinstance(parsed, dict) else {"value": parsed})
                            event_name = "message"
                            data_lines = []
                            continue
                        if line.startswith(":"):
                            continue
                        if line.startswith("event:"):
                            event_name = line[6:].strip() or "message"
                        elif line.startswith("data:"):
                            data_lines.append(line[5:].lstrip())
        except httpx.HTTPError as exc:
            raise MaiGOClientError(f"订阅 MaiGO SSE 通知流中断: {exc}") from exc

    async def close(self) -> None:
        """关闭底层 httpx 连接池（幂等）。"""
        if self._client is not None and not self._client.is_closed:
            await self._client.aclose()
        self._client = None
