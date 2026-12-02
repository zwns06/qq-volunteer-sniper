from __future__ import annotations

from typing import Any

import httpx

from app.config import ConfigManager


class BarkNotifier:
    """iOS Bark 强提醒推送客户端（支持 critical 静音穿透与持续响铃）。"""

    def __init__(self, config_mgr: ConfigManager) -> None:
        self.config_mgr = config_mgr
        self._client = httpx.AsyncClient(timeout=8.0)

    async def close(self) -> None:
        await self._client.aclose()

    async def send(
        self,
        title: str,
        body: str,
        *,
        urgent: bool = True,
        force: bool = False,
    ) -> tuple[bool, str]:
        cfg = self.config_mgr.get().bark
        if not force and not cfg.enabled:
            return False, "Bark 推送未开启"
        key = cfg.device_key.strip().strip("/")
        if not key:
            return False, "尚未填写 Bark 设备密钥 (Device Key)"

        server = cfg.server_url.strip().rstrip("/") or "https://api.day.app"
        url = f"{server}/{key}"

        payload: dict[str, Any] = {
            "title": title,
            "body": body,
            "group": cfg.group or "志愿抢报",
            "level": cfg.level if urgent else "active",
        }
        if cfg.sound:
            payload["sound"] = cfg.sound
        if urgent and cfg.level == "critical":
            payload["volume"] = cfg.volume
        if urgent and cfg.call:
            payload["call"] = "1"

        try:
            resp = await self._client.post(url, json=payload)
            if resp.status_code == 200:
                data = resp.json()
                if data.get("code") == 200:
                    return True, "Bark 推送成功"
                return False, f"Bark 返回异常: {data.get('message', resp.text)}"
            return False, f"HTTP {resp.status_code}: {resp.text[:120]}"
        except Exception as exc:
            return False, f"Bark 网络请求失败: {exc}"

    async def send_test(self) -> tuple[bool, str]:
        return await self.send(
            "志愿抢报助手 - 强提醒测试",
            "如果你听到了响铃，说明 Bark 静音穿透与通道配置成功！",
            urgent=True,
            force=True,
        )
