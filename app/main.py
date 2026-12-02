from __future__ import annotations

import asyncio
import time
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from app.command_handler import ControlCommandHandler
from app.config import BASE_DIR, ConfigManager
from app.notifier import BarkNotifier
from app.ntp_sync import NtpClock
from app.onebot_client import OneBotClient
from app.sniper import SniperEngine

STATIC_DIR = BASE_DIR / "static"


class ArmRequest(BaseModel):
    group_id: int
    reply_text: str
    countdown_sec: int | None = None
    target_time_hhmmss: str | None = None


class CancelRequest(BaseModel):
    group_id: int | None = None


class SimulateRequest(BaseModel):
    reply_text: str = "1"
    countdown_sec: int = 8
    test_false_unban: bool = True


class DashboardHub:
    """管理浏览器 WebSocket 连接，实现实时日志与状态广播。"""

    def __init__(self) -> None:
        self._clients: set[WebSocket] = set()
        self.logs: deque[dict[str, Any]] = deque(maxlen=200)

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self._clients.add(ws)

    def disconnect(self, ws: WebSocket) -> None:
        self._clients.discard(ws)

    async def broadcast(self, payload: dict[str, Any]) -> None:
        dead: list[WebSocket] = []
        for ws in list(self._clients):
            try:
                await ws.send_json(payload)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self._clients.discard(ws)

    async def push_log(
        self, level: str, message: str, meta: dict[str, Any] | None = None
    ) -> None:
        entry = {
            "ts": time.time(),
            "level": level,
            "message": message,
            "meta": meta or {},
        }
        self.logs.append(entry)
        await self.broadcast({"type": "log", "data": entry})


config_mgr = ConfigManager()
hub = DashboardHub()
initial_cfg = config_mgr.get()
ntp_clock = NtpClock(initial_cfg.ntp.servers)
bark_notifier = BarkNotifier(config_mgr)
onebot_client = OneBotClient(
    ws_url=initial_cfg.napcat.ws_url,
    access_token=initial_cfg.napcat.access_token,
    reconnect_interval=initial_cfg.napcat.reconnect_interval,
)

command_handler: ControlCommandHandler | None = None
sniper_engine: SniperEngine | None = None
_ntp_loop_task: asyncio.Task[None] | None = None


def build_state_payload() -> dict[str, Any]:
    cfg = config_mgr.get()
    return {
        "onebot": onebot_client.get_status(),
        "ntp": ntp_clock.status.to_dict(),
        "server_time_ts": ntp_clock.now(),
        "config": cfg.model_dump(mode="json", exclude={"history"}),
        "groups": list(onebot_client.group_cache.values()),
        "sessions": sniper_engine.get_all_sessions_snapshot() if sniper_engine else [],
        "history": [r.model_dump(mode="json") for r in cfg.history],
    }


async def broadcast_state() -> None:
    await hub.broadcast({"type": "state", "data": build_state_payload()})


async def handle_notify(title: str, body: str, meta: dict[str, Any] | None = None) -> None:
    urgent = bool((meta or {}).get("urgent", True))
    ok, msg = await bark_notifier.send(title, body, urgent=urgent)
    if config_mgr.get().bark.enabled:
        await hub.push_log(
            "info" if ok else "warn",
            f"[Bark 提醒] {msg}: {title}",
            meta,
        )
    # 同步推送至 1 人专属控制群
    if command_handler is not None:
        await command_handler.send_control_notice(f"{title}\n{body}")


sniper_engine = SniperEngine(
    config_mgr=config_mgr,
    onebot=onebot_client,
    ntp=ntp_clock,
    on_log=hub.push_log,
    on_notify=handle_notify,
    on_state_change=broadcast_state,
)

command_handler = ControlCommandHandler(
    config_mgr=config_mgr,
    onebot=onebot_client,
    sniper=sniper_engine,
    ntp=ntp_clock,
    bark=bark_notifier,
    on_log=hub.push_log,
)


async def _on_onebot_event(event: dict[str, Any]) -> None:
    if command_handler is not None:
        await command_handler.handle_onebot_event(event)
    if sniper_engine is not None:
        await sniper_engine.handle_onebot_event(event)


async def _on_onebot_status(connected: bool, message: str) -> None:
    await hub.push_log("success" if connected else "warn", f"[OneBot] {message}", None)
    await broadcast_state()


onebot_client.on_event(_on_onebot_event)
onebot_client.on_status(_on_onebot_status)


async def _periodic_ntp_sync() -> None:
    while True:
        try:
            interval = config_mgr.get().ntp.sync_interval_sec
            await asyncio.sleep(max(60, interval))
            st = await ntp_clock.sync()
            if st.synced:
                await hub.push_log(
                    "info",
                    f"[NTP 周期校时] {st.server} | 偏移 {st.offset_ms:+.2f}ms | RTT {st.rtt_ms:.1f}ms",
                    None,
                )
            await broadcast_state()
        except asyncio.CancelledError:
            break
        except Exception:
            await asyncio.sleep(60)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global _ntp_loop_task
    await hub.push_log("info", "志愿活动抢报引擎正在启动...", None)
    st = await ntp_clock.sync()
    if st.synced:
        await hub.push_log(
            "success",
            f"[NTP 校时成功] {st.server} | 时钟偏移 {st.offset_ms:+.2f}ms (RTT {st.rtt_ms:.1f}ms)",
            None,
        )
    else:
        await hub.push_log("warn", f"[NTP 校时暂不可用] {st.error}，暂用本机时钟", None)

    await onebot_client.start()
    _ntp_loop_task = asyncio.create_task(_periodic_ntp_sync())
    try:
        yield
    finally:
        if _ntp_loop_task:
            _ntp_loop_task.cancel()
        await onebot_client.stop()
        await bark_notifier.close()


app = FastAPI(title="QQ 志愿活动监控与极速抢报系统", lifespan=lifespan)

if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/")
async def index():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/state")
async def api_state():
    data = build_state_payload()
    data["logs"] = list(hub.logs)
    return JSONResponse(data)


@app.put("/api/config")
async def api_update_config(payload: dict[str, Any]):
    updated = config_mgr.update(payload)
    ntp_clock.set_servers(updated.ntp.servers)
    ws_changed = onebot_client.configure(
        updated.napcat.ws_url,
        updated.napcat.access_token,
        updated.napcat.reconnect_interval,
    )
    await hub.push_log("info", "配置已保存并热生效", None)
    if ws_changed:
        await onebot_client.reconnect()
    await broadcast_state()
    return JSONResponse({"ok": True, "config": updated.model_dump(mode="json", exclude={"history"})})


@app.post("/api/groups/refresh")
async def api_refresh_groups():
    try:
        groups = await onebot_client.refresh_group_list()
        await hub.push_log("success", f"已同步 {len(groups)} 个 QQ 群列表", None)
        await broadcast_state()
        return JSONResponse({"ok": True, "groups": groups})
    except Exception as exc:
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)


@app.post("/api/ntp/sync")
async def api_ntp_sync():
    st = await ntp_clock.sync(samples_per_server=2)
    await hub.push_log(
        "success" if st.synced else "warn",
        f"[手动校时] {'成功 ' + st.server + f' ({st.offset_ms:+.2f}ms)' if st.synced else st.error}",
        None,
    )
    await broadcast_state()
    return JSONResponse({"ok": st.synced, "ntp": st.to_dict()})


@app.post("/api/bark/test")
async def api_bark_test():
    ok, msg = await bark_notifier.send_test()
    await hub.push_log("success" if ok else "warn", f"[Bark 测试] {msg}", None)
    return JSONResponse({"ok": ok, "message": msg})


@app.post("/api/sniper/arm")
async def api_sniper_arm(req: ArmRequest):
    assert sniper_engine is not None
    target_ts: float | None = None
    is_sched: bool | None = None
    if req.countdown_sec is not None and req.countdown_sec > 0:
        target_ts = ntp_clock.now() + req.countdown_sec
        is_sched = True
    elif req.target_time_hhmmss:
        parts = req.target_time_hhmmss.strip().split(":")
        if len(parts) in (2, 3) and all(p.isdigit() for p in parts):
            now_dt = ntp_clock.now_dt()
            hh, mm = int(parts[0]), int(parts[1])
            ss = int(parts[2]) if len(parts) == 3 else 0
            try:
                dt = now_dt.replace(hour=hh, minute=mm, second=ss, microsecond=0)
                if dt.timestamp() < ntp_clock.now() - 300:
                    from datetime import timedelta

                    dt += timedelta(days=1)
                target_ts = dt.timestamp()
                is_sched = True
            except ValueError:
                pass

    ok, msg = await sniper_engine.arm_group(
        group_id=req.group_id,
        reply_text=req.reply_text,
        source="Web 控制台",
        target_unban_ts=target_ts,
        is_scheduled_ban=is_sched,
        simulated=False,
    )
    return JSONResponse({"ok": ok, "message": msg})


@app.post("/api/sniper/cancel")
async def api_sniper_cancel(req: CancelRequest):
    assert sniper_engine is not None
    if req.group_id is not None:
        ok, msg = await sniper_engine.cancel_group(req.group_id, reason="Web 控制台取消")
        return JSONResponse({"ok": ok, "message": msg})
    count = await sniper_engine.cancel_all(reason="Web 控制台一键取消")
    return JSONResponse({"ok": True, "cancelled": count})


@app.post("/api/sniper/simulate")
async def api_sniper_simulate(req: SimulateRequest):
    assert sniper_engine is not None
    session = await sniper_engine.run_simulation(
        reply_text=req.reply_text,
        countdown_sec=req.countdown_sec,
        test_false_unban=req.test_false_unban,
    )
    return JSONResponse({"ok": True, "session": session})


@app.delete("/api/history")
async def api_clear_history():
    config_mgr.clear_history()
    await hub.push_log("info", "已清空历史抢报记录", None)
    await broadcast_state()
    return JSONResponse({"ok": True})


@app.websocket("/ws/dashboard")
async def ws_dashboard(ws: WebSocket):
    await hub.connect(ws)
    try:
        init = build_state_payload()
        init["logs"] = list(hub.logs)
        await ws.send_json({"type": "init", "data": init})
        while True:
            # 保持连接，接收前端心跳
            await ws.receive_text()
    except WebSocketDisconnect:
        hub.disconnect(ws)
    except Exception:
        hub.disconnect(ws)
