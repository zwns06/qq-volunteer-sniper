from __future__ import annotations

import asyncio
import json
import re
import time
import uuid
from typing import Any, Awaitable, Callable
from urllib.parse import urlencode, urlsplit, urlunsplit

import websockets
from websockets.asyncio.client import ClientConnection

EventHandler = Callable[[dict[str, Any]], Awaitable[None]]
StatusHandler = Callable[[bool, str], Awaitable[None]]

CQ_TAG_RE = re.compile(r"\[CQ:([^\],]+)(?:,[^\]]*)?\]")


def extract_plain_text(raw_message: Any) -> str:
    """兼容 OneBot array 消息段与 string/CQ 码格式，提取纯文本。"""
    if raw_message is None:
        return ""
    if isinstance(raw_message, list):
        parts: list[str] = []
        for seg in raw_message:
            if not isinstance(seg, dict):
                continue
            seg_type = seg.get("type")
            data = seg.get("data") or {}
            if seg_type == "text":
                parts.append(str(data.get("text", "")))
            elif seg_type == "image":
                parts.append("[图片]")
            elif seg_type == "at":
                qq = data.get("qq", "")
                parts.append("@全体成员" if str(qq) == "all" else f"@{qq}")
            elif seg_type == "reply":
                parts.append("[回复]")
        return "".join(parts).strip()

    text = str(raw_message)

    def _replace_cq(match: re.Match[str]) -> str:
        cq_type = match.group(1)
        if cq_type == "image":
            return "[图片]"
        if cq_type == "at":
            return "@全体成员" if "qq=all" in match.group(0) else "@"
        return ""

    return CQ_TAG_RE.sub(_replace_cq, text).strip()


def has_image_segment(raw_message: Any) -> bool:
    if isinstance(raw_message, list):
        return any(isinstance(seg, dict) and seg.get("type") == "image" for seg in raw_message)
    if isinstance(raw_message, str):
        return "[CQ:image" in raw_message
    return False


class OneBotClient:
    """NapCatQQ OneBot v11 正向 WebSocket 客户端。"""

    def __init__(
        self,
        ws_url: str = "ws://127.0.0.1:3001",
        access_token: str = "",
        reconnect_interval: float = 3.0,
    ) -> None:
        self.ws_url = ws_url
        self.access_token = access_token
        self.reconnect_interval = reconnect_interval

        self._ws: ClientConnection | None = None
        self._running = False
        self._task: asyncio.Task[None] | None = None
        self._pending: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._event_handlers: list[EventHandler] = []
        self._status_handlers: list[StatusHandler] = []

        self.connected: bool = False
        self.self_id: int | None = None
        self.nickname: str = ""
        self.last_error: str = ""
        self.last_event_ts: float = 0.0
        self.group_cache: dict[int, dict[str, Any]] = {}

    def on_event(self, handler: EventHandler) -> None:
        self._event_handlers.append(handler)

    def on_status(self, handler: StatusHandler) -> None:
        self._status_handlers.append(handler)

    def configure(self, ws_url: str, access_token: str, reconnect_interval: float = 3.0) -> bool:
        changed = (
            ws_url.strip() != self.ws_url
            or access_token != self.access_token
            or reconnect_interval != self.reconnect_interval
        )
        self.ws_url = ws_url.strip()
        self.access_token = access_token
        self.reconnect_interval = max(1.0, float(reconnect_interval))
        return changed

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._connect_loop(), name="onebot-ws-loop")

    async def stop(self) -> None:
        self._running = False
        if self._ws is not None:
            try:
                await self._ws.close()
            except Exception:
                pass
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        self._fail_all_pending("客户端已停止")
        await self._set_connected(False, "已停止连接")

    async def reconnect(self) -> None:
        """配置更新后主动断开触发重连。"""
        if self._ws is not None:
            try:
                await self._ws.close()
            except Exception:
                pass

    def _build_ws_url(self) -> str:
        if not self.access_token:
            return self.ws_url
        parts = urlsplit(self.ws_url)
        query = parts.query
        token_q = urlencode({"access_token": self.access_token})
        new_query = f"{query}&{token_q}" if query else token_q
        return urlunsplit((parts.scheme, parts.netloc, parts.path, new_query, parts.fragment))

    async def _set_connected(self, state: bool, message: str = "") -> None:
        changed = self.connected != state or (message and message != self.last_error)
        self.connected = state
        self.last_error = "" if state else message
        if changed:
            for handler in self._status_handlers:
                try:
                    await handler(state, message)
                except Exception:
                    pass

    def _fail_all_pending(self, reason: str) -> None:
        for echo, fut in list(self._pending.items()):
            if not fut.done():
                fut.set_exception(RuntimeError(reason))
            self._pending.pop(echo, None)

    async def _connect_loop(self) -> None:
        while self._running:
            url = self._build_ws_url()
            headers = {}
            if self.access_token:
                headers["Authorization"] = f"Bearer {self.access_token}"
            try:
                async with websockets.connect(
                    url,
                    additional_headers=headers or None,
                    ping_interval=20,
                    ping_timeout=20,
                    max_size=16 * 1024 * 1024,
                ) as ws:
                    self._ws = ws
                    await self._set_connected(True, "已连接 OneBot v11 协议端")
                    asyncio.create_task(self._bootstrap_info())
                    async for raw in ws:
                        await self._handle_raw(raw)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self._ws = None
                self._fail_all_pending(f"连接断开: {exc}")
                await self._set_connected(False, f"等待 OneBot 协议端连接 ({exc})")
                if self._running:
                    await asyncio.sleep(self.reconnect_interval)
            else:
                self._ws = None
                self._fail_all_pending("WebSocket 连接已关闭")
                await self._set_connected(False, "OneBot 协议端连接已断开，准备重连")
                if self._running:
                    await asyncio.sleep(self.reconnect_interval)

    async def _bootstrap_info(self) -> None:
        try:
            login = await self.get_login_info()
            if login:
                self.self_id = int(login.get("user_id", 0)) or self.self_id
                self.nickname = str(login.get("nickname", ""))
        except Exception:
            pass
        try:
            await self.refresh_group_list()
        except Exception:
            pass

    async def _handle_raw(self, raw: str | bytes) -> None:
        try:
            data = json.loads(raw)
        except Exception:
            return
        if not isinstance(data, dict):
            return

        # API 调用回包
        echo = data.get("echo")
        if echo is not None and str(echo) in self._pending:
            fut = self._pending.pop(str(echo))
            if not fut.done():
                fut.set_result(data)
            return

        # 事件推送
        self.last_event_ts = time.time()
        if data.get("self_id") and not self.self_id:
            try:
                self.self_id = int(data["self_id"])
            except Exception:
                pass

        for handler in self._event_handlers:
            asyncio.create_task(self._safe_dispatch(handler, data))

    async def _safe_dispatch(self, handler: EventHandler, data: dict[str, Any]) -> None:
        try:
            await handler(data)
        except Exception:
            pass

    async def call_api(
        self,
        action: str,
        params: dict[str, Any] | None = None,
        timeout: float = 5.0,
    ) -> dict[str, Any]:
        if not self.connected or self._ws is None:
            raise RuntimeError("NapCatQQ 尚未连接")

        echo = uuid.uuid4().hex
        payload = {
            "action": action,
            "params": params or {},
            "echo": echo,
        }
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[dict[str, Any]] = loop.create_future()
        self._pending[echo] = fut
        try:
            await self._ws.send(json.dumps(payload, ensure_ascii=False))
            return await asyncio.wait_for(fut, timeout=timeout)
        finally:
            self._pending.pop(echo, None)

    async def get_login_info(self) -> dict[str, Any]:
        resp = await self.call_api("get_login_info", timeout=4.0)
        return resp.get("data") or {}

    async def refresh_group_list(self) -> list[dict[str, Any]]:
        resp = await self.call_api("get_group_list", timeout=6.0)
        groups = resp.get("data") or []
        if isinstance(groups, list):
            cache: dict[int, dict[str, Any]] = {}
            for g in groups:
                if isinstance(g, dict) and g.get("group_id") is not None:
                    gid = int(g["group_id"])
                    cache[gid] = {
                        "group_id": gid,
                        "group_name": str(g.get("group_name") or gid),
                        "member_count": int(g.get("member_count") or 0),
                    }
            self.group_cache = cache
        return list(self.group_cache.values())

    def get_group_name(self, group_id: int) -> str:
        info = self.group_cache.get(group_id)
        if info:
            return str(info.get("group_name") or group_id)
        return str(group_id)

    async def send_group_msg(
        self,
        group_id: int,
        message: str,
        timeout: float = 4.0,
    ) -> tuple[bool, int | None, str]:
        """极速发送群文本消息，返回 (成功与否, message_id, 错误信息)。"""
        try:
            resp = await self.call_api(
                "send_group_msg",
                {"group_id": int(group_id), "message": message},
                timeout=timeout,
            )
        except Exception as exc:
            return False, None, str(exc)

        status = resp.get("status")
        retcode = resp.get("retcode")
        data = resp.get("data") or {}
        msg_id = data.get("message_id") if isinstance(data, dict) else None

        if (status == "ok" or retcode == 0) and msg_id is not None:
            return True, int(msg_id), ""

        err = str(resp.get("wording") or resp.get("message") or f"retcode={retcode}")
        return False, None, err

    def get_status(self) -> dict[str, Any]:
        return {
            "connected": self.connected,
            "ws_url": self.ws_url,
            "self_id": self.self_id,
            "nickname": self.nickname,
            "last_error": self.last_error,
            "group_count": len(self.group_cache),
        }
