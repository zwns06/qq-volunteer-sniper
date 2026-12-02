from __future__ import annotations

import json
import threading
import time
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, Field

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
CONFIG_PATH = DATA_DIR / "config.json"

DEFAULT_KEYWORDS = [
    "志愿",
    "义工",
    "班次",
    "招募",
    "报名",
    "解禁",
    "解除禁言",
    "禁言",
    "call",
    "扣1",
    "回复",
    "名额",
    "抢",
]


class NapCatConfig(BaseModel):
    ws_url: str = "ws://127.0.0.1:3001"
    access_token: str = ""
    reconnect_interval: float = 3.0


class BarkConfig(BaseModel):
    enabled: bool = False
    server_url: str = "https://api.day.app"
    device_key: str = ""
    level: Literal["active", "timeSensitive", "critical"] = "critical"
    sound: str = "alarm"
    call: bool = True
    volume: int = Field(default=8, ge=0, le=10)
    group: str = "志愿抢报"


class SniperConfig(BaseModel):
    mode: Literal["turbo", "human"] = "turbo"
    turbo_offset_ms: int = Field(default=10, ge=-200, le=500)
    turbo_retry_interval_ms: int = Field(default=120, ge=50, le=1000)
    turbo_max_retries: int = Field(default=4, ge=0, le=8)
    human_delay_min_ms: int = Field(default=60, ge=0, le=3000)
    human_delay_max_ms: int = Field(default=160, ge=0, le=5000)
    safe_window_sec: int = Field(default=60, ge=10, le=600)
    pending_timeout_sec: int = Field(default=3600, ge=60, le=43200)
    aggregation_window_sec: int = Field(default=180, ge=30, le=600)
    rank_collect_sec: float = Field(default=3.0, ge=1.0, le=15.0)
    auto_arm_fallback: bool = False
    default_reply_text: str = "1"
    trigger_on_member_msg: bool = True


class MonitorConfig(BaseModel):
    target_groups: list[int] = Field(default_factory=list)
    control_group_id: int | None = None
    only_admins: bool = True
    keywords: list[str] = Field(default_factory=lambda: list(DEFAULT_KEYWORDS))


class NtpConfig(BaseModel):
    servers: list[str] = Field(
        default_factory=lambda: [
            "ntp.aliyun.com",
            "ntp.tencent.com",
            "cn.pool.ntp.org",
        ]
    )
    sync_interval_sec: int = Field(default=600, ge=60, le=86400)


class SnipeRecord(BaseModel):
    id: str
    timestamp: float
    group_id: int
    group_name: str = ""
    reply_text: str
    trigger_source: str
    mode: str
    success: bool
    message_id: int | None = None
    rank: int | None = None
    latency_ms: float | None = None
    attempts: int = 1
    simulated: bool = False
    error: str = ""


class AppConfig(BaseModel):
    napcat: NapCatConfig = Field(default_factory=NapCatConfig)
    bark: BarkConfig = Field(default_factory=BarkConfig)
    sniper: SniperConfig = Field(default_factory=SniperConfig)
    monitor: MonitorConfig = Field(default_factory=MonitorConfig)
    ntp: NtpConfig = Field(default_factory=NtpConfig)
    history: list[SnipeRecord] = Field(default_factory=list)


class ConfigManager:
    """线程安全的本地 config.json 读写管理器。"""

    def __init__(self, path: Path = CONFIG_PATH) -> None:
        self.path = path
        self._lock = threading.RLock()
        self._config = self._load_or_init()

    def _load_or_init(self) -> AppConfig:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if not self.path.exists():
            cfg = AppConfig()
            self._write_file(cfg)
            return cfg
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            return AppConfig.model_validate(raw)
        except Exception:
            # 配置损坏时保留备份，避免静默丢失用户密钥
            backup = self.path.with_suffix(f".bak.{int(time.time())}.json")
            try:
                backup.write_text(self.path.read_text(encoding="utf-8"), encoding="utf-8")
            except Exception:
                pass
            cfg = AppConfig()
            self._write_file(cfg)
            return cfg

    def _write_file(self, cfg: AppConfig) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(
            json.dumps(cfg.model_dump(mode="json"), ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        tmp.replace(self.path)

    def get(self) -> AppConfig:
        with self._lock:
            return self._config.model_copy(deep=True)

    def update(self, data: dict) -> AppConfig:
        with self._lock:
            merged = self._config.model_dump(mode="json")
            for key, value in data.items():
                if key == "history":
                    continue
                if isinstance(value, dict) and isinstance(merged.get(key), dict):
                    merged[key].update(value)
                else:
                    merged[key] = value
            self._config = AppConfig.model_validate(merged)
            self._write_file(self._config)
            return self._config.model_copy(deep=True)

    def append_record(self, record: SnipeRecord, max_items: int = 100) -> None:
        with self._lock:
            self._config.history.insert(0, record)
            if len(self._config.history) > max_items:
                self._config.history = self._config.history[:max_items]
            self._write_file(self._config)

    def clear_history(self) -> None:
        with self._lock:
            self._config.history = []
            self._write_file(self._config)
