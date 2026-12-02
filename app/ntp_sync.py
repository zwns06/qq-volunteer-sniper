from __future__ import annotations

import asyncio
import socket
import struct
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Iterable

NTP_EPOCH_DELTA = 2208988800  # 1900-01-01 to 1970-01-01


@dataclass
class NtpStatus:
    synced: bool = False
    offset_ms: float = 0.0
    rtt_ms: float = 0.0
    server: str = ""
    last_sync_ts: float = 0.0
    error: str = ""

    def to_dict(self) -> dict:
        return {
            "synced": self.synced,
            "offset_ms": round(self.offset_ms, 2),
            "rtt_ms": round(self.rtt_ms, 2),
            "server": self.server,
            "last_sync_ts": self.last_sync_ts,
            "error": self.error,
        }


def _query_ntp_sync(server: str, timeout: float = 2.0) -> tuple[float, float]:
    """同步发送一次 SNTP UDP 请求，返回 (offset_sec, rtt_sec)。"""
    # LI=0, VN=3, Mode=3 (client) => 0x1B
    packet = b"\x1b" + 47 * b"\x00"
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(timeout)
        t1 = time.time()
        sock.sendto(packet, (server, 123))
        data, _ = sock.recvfrom(1024)
        t4 = time.time()

    if len(data) < 48:
        raise ValueError(f"NTP 响应长度异常: {len(data)}")

    unpacked = struct.unpack("!12I", data[:48])
    recv_sec, recv_frac = unpacked[8], unpacked[9]
    tx_sec, tx_frac = unpacked[10], unpacked[11]

    t2 = (recv_sec - NTP_EPOCH_DELTA) + recv_frac / (2**32)
    t3 = (tx_sec - NTP_EPOCH_DELTA) + tx_frac / (2**32)

    rtt = (t4 - t1) - (t3 - t2)
    offset = ((t2 - t1) + (t3 - t4)) / 2.0
    return offset, max(rtt, 0.0)


class NtpClock:
    """无须管理员权限的内存级毫秒校时器。"""

    def __init__(self, servers: Iterable[str] | None = None) -> None:
        self.servers: list[str] = list(
            servers or ["ntp.aliyun.com", "ntp.tencent.com", "cn.pool.ntp.org"]
        )
        self.status = NtpStatus()
        self._offset_sec: float = 0.0

    def set_servers(self, servers: Iterable[str]) -> None:
        cleaned = [s.strip() for s in servers if s and s.strip()]
        if cleaned:
            self.servers = cleaned

    def now(self) -> float:
        """返回校准后的 Unix 时间戳（秒）。"""
        return time.time() + self._offset_sec

    def now_dt(self) -> datetime:
        """返回校准后的本地 datetime。"""
        return datetime.fromtimestamp(self.now())

    async def sync(self, samples_per_server: int = 2, timeout: float = 2.0) -> NtpStatus:
        """向配置的 NTP 节点并发采样，择优取最低延迟样本更新时钟偏移。"""
        best: tuple[float, float, str] | None = None  # (rtt, offset, server)
        errors: list[str] = []

        for server in self.servers:
            for _ in range(samples_per_server):
                try:
                    offset, rtt = await asyncio.to_thread(_query_ntp_sync, server, timeout)
                    if best is None or rtt < best[0]:
                        best = (rtt, offset, server)
                except Exception as exc:
                    errors.append(f"{server}: {exc}")
                    break

        if best is not None:
            rtt, offset, server = best
            self._offset_sec = offset
            self.status = NtpStatus(
                synced=True,
                offset_ms=offset * 1000.0,
                rtt_ms=rtt * 1000.0,
                server=server,
                last_sync_ts=time.time(),
                error="",
            )
        else:
            self.status = NtpStatus(
                synced=False,
                offset_ms=self._offset_sec * 1000.0,
                rtt_ms=0.0,
                server="",
                last_sync_ts=self.status.last_sync_ts,
                error="; ".join(errors[:3]) or "NTP 校时失败",
            )
        return self.status
