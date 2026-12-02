from __future__ import annotations

import asyncio
import random
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Awaitable, Callable

from app.config import ConfigManager, SnipeRecord
from app.detector import (
    ActivityDetection,
    ActivityDetector,
    extract_unban_time,
    is_gray_scheduled_ban_notice,
    is_gray_unban_notice,
)
from app.ntp_sync import NtpClock
from app.onebot_client import OneBotClient, extract_plain_text, has_image_segment

LogCallback = Callable[[str, str, dict[str, Any] | None], Awaitable[None]]
NotifyCallback = Callable[[str, str, dict[str, Any] | None], Awaitable[None]]
StateCallback = Callable[[], Awaitable[None]]


class SniperState(str, Enum):
    IDLE = "IDLE"
    PENDING = "PENDING"
    ARMED = "ARMED"
    SAFE_GUARD = "SAFE_GUARD"
    READY_WINDOW = "READY_WINDOW"
    FIRING = "FIRING"
    COMPLETED = "COMPLETED"


STATE_LABELS = {
    SniperState.IDLE: "待机监控",
    SniperState.PENDING: "发现活动(待确认)",
    SniperState.ARMED: "已上膛",
    SniperState.SAFE_GUARD: "保护窗防误触",
    SniperState.READY_WINDOW: "临战待发",
    SniperState.FIRING: "正在抢发",
    SniperState.COMPLETED: "本轮完成",
}


@dataclass
class GroupSession:
    group_id: int
    group_name: str
    state: SniperState = SniperState.IDLE
    summary: str = ""
    candidates: list[str] = field(default_factory=lambda: ["1", "2", "3", "4"])
    target_unban_ts: float | None = None
    is_scheduled_ban: bool = False
    reply_text: str = ""
    detected_at: float = 0.0
    armed_at: float = 0.0
    last_update_ts: float = 0.0
    simulated: bool = False
    last_result: dict[str, Any] | None = None

    # 运行时控制原语（不序列化）
    fire_lock: asyncio.Lock = field(default_factory=asyncio.Lock, repr=False)
    fired: bool = False
    safe_task: asyncio.Task[None] | None = field(default=None, repr=False)
    ntp_fire_task: asyncio.Task[None] | None = field(default=None, repr=False)
    timeout_task: asyncio.Task[None] | None = field(default=None, repr=False)
    rank_task: asyncio.Task[None] | None = field(default=None, repr=False)

    # 楼层统计缓存
    collecting_rank: bool = False
    unban_observed_ts: float = 0.0
    my_message_id: int | None = None
    my_sent_ts: float = 0.0
    post_unban_messages: list[tuple[float, int | None, int | None]] = field(
        default_factory=list, repr=False
    )

    def cancel_tasks(self) -> None:
        for attr in ("safe_task", "ntp_fire_task", "timeout_task", "rank_task"):
            task = getattr(self, attr)
            if task is not None and not task.done():
                task.cancel()
            setattr(self, attr, None)

    def to_dict(self, now_ts: float) -> dict[str, Any]:
        countdown = None
        target_str = ""
        if self.target_unban_ts is not None:
            countdown = round(self.target_unban_ts - now_ts, 2)
            target_str = datetime.fromtimestamp(self.target_unban_ts).strftime("%H:%M:%S")
        return {
            "group_id": self.group_id,
            "group_name": self.group_name,
            "state": self.state.value,
            "state_label": STATE_LABELS.get(self.state, self.state.value),
            "summary": self.summary,
            "candidates": self.candidates,
            "target_unban_ts": self.target_unban_ts,
            "target_unban_str": target_str,
            "countdown_sec": countdown,
            "is_scheduled_ban": self.is_scheduled_ban,
            "reply_text": self.reply_text,
            "simulated": self.simulated,
            "last_update_ts": self.last_update_ts,
            "last_result": self.last_result,
        }


class SniperEngine:
    """双引擎毫秒级志愿抢报状态机。"""

    def __init__(
        self,
        config_mgr: ConfigManager,
        onebot: OneBotClient,
        ntp: NtpClock,
        on_log: LogCallback,
        on_notify: NotifyCallback,
        on_state_change: StateCallback,
    ) -> None:
        self.config_mgr = config_mgr
        self.onebot = onebot
        self.ntp = ntp
        self.on_log = on_log
        self.on_notify = on_notify
        self.on_state_change = on_state_change

        self.detector = ActivityDetector()
        self.sessions: dict[int, GroupSession] = {}

    def _get_or_create_session(self, group_id: int, group_name: str | None = None) -> GroupSession:
        sess = self.sessions.get(group_id)
        if sess is None:
            name = group_name or self.onebot.get_group_name(group_id)
            sess = GroupSession(group_id=group_id, group_name=name, last_update_ts=time.time())
            self.sessions[group_id] = sess
        elif group_name:
            sess.group_name = group_name
        return sess

    def get_active_sessions(self) -> list[GroupSession]:
        active = [
            s
            for s in self.sessions.values()
            if s.state not in (SniperState.IDLE, SniperState.COMPLETED)
        ]
        active.sort(key=lambda s: s.last_update_ts, reverse=True)
        return active

    def get_all_sessions_snapshot(self) -> list[dict[str, Any]]:
        now_ts = self.ntp.now()
        cfg = self.config_mgr.get()
        # 确保已配置的监控群都出现在面板中
        for gid in cfg.monitor.target_groups:
            self._get_or_create_session(gid)
        items = sorted(
            self.sessions.values(),
            key=lambda s: (
                0 if s.state != SniperState.IDLE else 1,
                -s.last_update_ts,
                s.group_id,
            ),
        )
        return [s.to_dict(now_ts) for s in items]

    async def handle_onebot_event(self, event: dict[str, Any]) -> None:
        post_type = event.get("post_type")
        if post_type == "message":
            if event.get("message_type") == "group":
                await self._handle_group_message(event)
        elif post_type == "notice":
            await self._handle_notice(event)

    async def _handle_group_message(self, event: dict[str, Any]) -> None:
        group_id = int(event.get("group_id") or 0)
        if not group_id:
            return
        cfg = self.config_mgr.get()
        if group_id not in cfg.monitor.target_groups:
            return

        sender = event.get("sender") or {}
        role = str(sender.get("role") or "member")
        user_id = int(event.get("user_id") or 0)
        msg_id = event.get("message_id")
        sender_name = str(sender.get("card") or sender.get("nickname") or user_id)
        raw_msg = event.get("message") if event.get("message") is not None else event.get("raw_message")
        text = extract_plain_text(raw_msg)
        has_img = has_image_segment(raw_msg)

        sess = self._get_or_create_session(group_id)

        # 如果正在收集抢报后的 3 秒消息流以统计楼层
        if sess.collecting_rank:
            sess.post_unban_messages.append(
                (self.ntp.now(), int(msg_id) if msg_id is not None else None, user_id)
            )

        is_admin = role in ("owner", "admin")

        # 链路 A3 兜底：临战窗口内，非管理员普通群友成功发出消息 => 说明实际已解禁
        if (
            sess.state == SniperState.READY_WINDOW
            and not is_admin
            and user_id != self.onebot.self_id
            and cfg.sniper.trigger_on_member_msg
            and not sess.fired
        ):
            await self.on_log(
                "warn",
                f"[{sess.group_name}] 检测到普通群友发言，判定群已解禁，立即触发兜底抢发",
                {"group_id": group_id, "sender": sender_name},
            )
            await self._trigger_fire(sess, trigger_source="群友发言兜底")
            return

        # 监控管理员发布活动
        if cfg.monitor.only_admins and not is_admin:
            return

        detection = self.detector.process_message(
            group_id=group_id,
            text=text,
            sender_name=sender_name,
            has_image=has_img,
            now_dt=self.ntp.now_dt(),
            keywords=cfg.monitor.keywords,
            aggregation_window_sec=cfg.sniper.aggregation_window_sec,
        )
        if detection is not None:
            await self._on_activity_detected(sess, detection)

    async def _handle_notice(self, event: dict[str, Any]) -> None:
        group_id = int(event.get("group_id") or 0)
        if not group_id:
            return
        cfg = self.config_mgr.get()
        if group_id not in cfg.monitor.target_groups:
            return

        sess = self._get_or_create_session(group_id)
        notice_type = str(event.get("notice_type") or "")
        sub_type = str(event.get("sub_type") or "")

        # 1. 标准 OneBot 全员禁言 / 解禁事件
        if notice_type == "group_ban":
            user_id = int(event.get("user_id") or 0)
            if user_id == 0:
                if sub_type == "lift_ban":
                    await self._handle_unban_signal(sess, source="OneBot 全员解禁事件")
                elif sub_type == "ban":
                    await self.on_log(
                        "info",
                        f"[{sess.group_name}] 收到全员禁言事件",
                        {"group_id": group_id},
                    )
            return

        # 2. NapCat 系统灰字通知（不同版本字段可能位于 raw_info / tip / message / text）
        gray_text = self._extract_gray_tip_text(event)
        if not gray_text:
            return

        # 2a. 系统灰字：定时禁言时段，如 "禁言时段为12月2日11:41-12:40"
        if is_gray_scheduled_ban_notice(gray_text):
            t_info = extract_unban_time(gray_text, self.ntp.now_dt())
            if t_info is not None:
                sess.target_unban_ts = t_info.target_ts
                sess.is_scheduled_ban = True
                sess.last_update_ts = time.time()
                await self.on_log(
                    "info",
                    f"[{sess.group_name}] 捕获定时禁言灰字，精准锁定解禁时刻 {t_info.display_time}",
                    {"group_id": group_id, "gray_text": gray_text},
                )
                if sess.state in (SniperState.ARMED, SniperState.SAFE_GUARD, SniperState.READY_WINDOW):
                    await self._enter_armed_schedule(sess)
                await self.on_state_change()
                return

        # 2b. 系统灰字：定时禁言已结束 / 关闭了全员禁言 / 关闭了始终禁言
        if is_gray_unban_notice(gray_text):
            await self._handle_unban_signal(sess, source=f"系统灰字({gray_text[:20]})")

    @staticmethod
    def _extract_gray_tip_text(event: dict[str, Any]) -> str:
        for key in ("tip", "text", "message", "raw_message"):
            val = event.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
        raw_info = event.get("raw_info")
        if isinstance(raw_info, list):
            parts = []
            for item in raw_info:
                if isinstance(item, dict) and item.get("txt"):
                    parts.append(str(item["txt"]))
            return "".join(parts).strip()
        return ""

    async def _on_activity_detected(
        self, sess: GroupSession, detection: ActivityDetection
    ) -> None:
        cfg = self.config_mgr.get()
        is_new_round = sess.state in (SniperState.IDLE, SniperState.COMPLETED)

        sess.summary = detection.summary
        sess.candidates = detection.candidates
        sess.last_update_ts = time.time()
        if is_new_round:
            sess.detected_at = detection.timestamp
            sess.fired = False
            sess.simulated = False

        if detection.time_info is not None:
            # 定时禁言时间优先级高于普通文案时间
            if not sess.is_scheduled_ban or detection.time_info.is_scheduled_ban:
                sess.target_unban_ts = detection.time_info.target_ts
                if detection.time_info.is_scheduled_ban:
                    sess.is_scheduled_ban = True

        time_label = (
            datetime.fromtimestamp(sess.target_unban_ts).strftime("%H:%M:%S")
            if sess.target_unban_ts
            else "未写明(将监听实时解禁)"
        )
        cand_label = " / ".join(sess.candidates[:5])

        if is_new_round:
            sess.state = SniperState.PENDING
            self._schedule_pending_timeout(sess, cfg.sniper.pending_timeout_sec)

            await self.on_log(
                "info",
                f"[{sess.group_name}] 识别到管理员发布志愿活动 | 解禁: {time_label} | 候选口令: {cand_label}",
                {"group_id": sess.group_id, "summary": sess.summary},
            )

            title = f"志愿活动 | {sess.group_name} ({time_label}解禁)"
            body = (
                f"候选口令: {cand_label}\n"
                f"内容摘要: {sess.summary}\n"
                f"请在控制群直接回复口令(如 1)上膛，或回复 取消。"
            )
            await self.on_notify(
                title,
                body,
                {"group_id": sess.group_id, "event": "activity_detected", "urgent": True},
            )

            # 如果用户开启了自动兜底上膛，则自动使用默认口令进入 ARMED
            if cfg.sniper.auto_arm_fallback and cfg.sniper.default_reply_text.strip():
                await self.arm_group(
                    sess.group_id,
                    cfg.sniper.default_reply_text.strip(),
                    source="自动兜底策略",
                )
        else:
            # 已处于 PENDING/ARMED/SAFE_GUARD，更新聚合摘要和时间
            await self.on_log(
                "info",
                f"[{sess.group_name}] 已聚合管理员补充消息 | 解禁: {time_label} | 候选: {cand_label}",
                {"group_id": sess.group_id},
            )
            if sess.state in (SniperState.ARMED, SniperState.SAFE_GUARD, SniperState.READY_WINDOW):
                await self._enter_armed_schedule(sess)

        await self.on_state_change()

    def _schedule_pending_timeout(self, sess: GroupSession, timeout_sec: int) -> None:
        if sess.timeout_task and not sess.timeout_task.done():
            sess.timeout_task.cancel()

        async def _wait_timeout() -> None:
            try:
                await asyncio.sleep(timeout_sec)
                if sess.state == SniperState.PENDING:
                    await self.cancel_group(sess.group_id, reason="长时间未确认，自动复位")
            except asyncio.CancelledError:
                pass

        sess.timeout_task = asyncio.create_task(_wait_timeout())

    async def arm_group(
        self,
        group_id: int,
        reply_text: str,
        source: str = "控制台",
        target_unban_ts: float | None = None,
        is_scheduled_ban: bool | None = None,
        simulated: bool = False,
    ) -> tuple[bool, str]:
        """锁定待发口令并进入上膛/保护窗/临战状态。"""
        clean_reply = reply_text.strip()
        if not clean_reply:
            return False, "待发口令不能为空"

        sess = self._get_or_create_session(group_id)
        sess.cancel_tasks()
        sess.reply_text = clean_reply
        sess.fired = False
        sess.armed_at = time.time()
        sess.last_update_ts = time.time()
        sess.simulated = simulated
        if target_unban_ts is not None:
            sess.target_unban_ts = target_unban_ts
        if is_scheduled_ban is not None:
            sess.is_scheduled_ban = is_scheduled_ban

        sess.state = SniperState.ARMED
        await self._enter_armed_schedule(sess)

        target_desc = (
            datetime.fromtimestamp(sess.target_unban_ts).strftime("%H:%M:%S")
            if sess.target_unban_ts
            else "实时监听解禁"
        )
        msg = (
            f"[{sess.group_name}] 已上膛口令「{clean_reply}」({source}) | "
            f"当前状态: {STATE_LABELS[sess.state]} | 目标: {target_desc}"
        )
        await self.on_log("success", msg, {"group_id": group_id, "state": sess.state.value})
        await self.on_state_change()
        return True, msg

    async def _enter_armed_schedule(self, sess: GroupSession) -> None:
        """根据距解禁时间的长短，决定进入保护窗(SAFE_GUARD)还是临战窗口(READY_WINDOW)。"""
        cfg = self.config_mgr.get()
        sess.cancel_tasks()

        if sess.target_unban_ts is None:
            sess.state = SniperState.READY_WINDOW
            return

        now_ts = self.ntp.now()
        remaining = sess.target_unban_ts - now_ts
        safe_sec = cfg.sniper.safe_window_sec

        if remaining > safe_sec:
            sess.state = SniperState.SAFE_GUARD
            wait_until_ready = remaining - safe_sec

            async def _safe_guard_waiter() -> None:
                try:
                    await asyncio.sleep(wait_until_ready)
                    if sess.state != SniperState.SAFE_GUARD or sess.fired:
                        return
                    await self.on_log(
                        "info",
                        f"[{sess.group_name}] 进入解禁前 {safe_sec} 秒临战窗口，正在执行二次 NTP 精密校时...",
                        {"group_id": sess.group_id},
                    )
                    status = await self.ntp.sync(samples_per_server=2)
                    await self.on_log(
                        "info",
                        f"二次 NTP 校时完成: 偏移 {status.offset_ms:+.2f}ms (RTT {status.rtt_ms:.1f}ms, {status.server or '本地时钟'})",
                        {"group_id": sess.group_id},
                    )
                    sess.state = SniperState.READY_WINDOW
                    sess.last_update_ts = time.time()
                    self._start_ntp_fire_timer(sess)
                    await self.on_state_change()
                except asyncio.CancelledError:
                    pass

            sess.safe_task = asyncio.create_task(_safe_guard_waiter())
        else:
            sess.state = SniperState.READY_WINDOW
            self._start_ntp_fire_timer(sess)

    def _start_ntp_fire_timer(self, sess: GroupSession) -> None:
        """链路 B：NTP 毫秒级准点卡秒定时器。"""
        if sess.target_unban_ts is None:
            return
        if sess.ntp_fire_task and not sess.ntp_fire_task.done():
            sess.ntp_fire_task.cancel()

        cfg = self.config_mgr.get()
        offset_sec = (
            cfg.sniper.turbo_offset_ms / 1000.0 if cfg.sniper.mode == "turbo" else 0.0
        )
        fire_at = sess.target_unban_ts + offset_sec

        async def _ntp_timer() -> None:
            try:
                while True:
                    remain = fire_at - self.ntp.now()
                    if remain <= 0:
                        break
                    # 距离开火 > 1 秒时粗休眠，最后 1 秒分段细休眠避免调度漂移
                    if remain > 1.0:
                        await asyncio.sleep(remain - 0.5)
                    elif remain > 0.05:
                        await asyncio.sleep(remain - 0.02)
                    else:
                        await asyncio.sleep(remain)
                        break
                if sess.state == SniperState.READY_WINDOW and not sess.fired:
                    await self._trigger_fire(sess, trigger_source="NTP 准点卡秒")
            except asyncio.CancelledError:
                pass

        sess.ntp_fire_task = asyncio.create_task(_ntp_timer())

    async def _handle_unban_signal(self, sess: GroupSession, source: str) -> None:
        """处理链路 A（实时解禁事件 / 系统灰字解禁）。"""
        if sess.state == SniperState.SAFE_GUARD:
            remain = (sess.target_unban_ts - self.ntp.now()) if sess.target_unban_ts else 0
            await self.on_log(
                "warn",
                f"[{sess.group_name}] 保护窗拦截假解禁({source})！距预告解禁尚余 {remain:.0f} 秒，已忽略防抢跑",
                {"group_id": sess.group_id, "source": source},
            )
            return

        if sess.state == SniperState.READY_WINDOW and not sess.fired:
            await self._trigger_fire(sess, trigger_source=source)
        elif sess.state == SniperState.PENDING:
            await self.on_log(
                "warn",
                f"[{sess.group_name}] 收到解禁信号({source})，但尚未上膛口令，已跳过发送",
                {"group_id": sess.group_id},
            )

    async def _trigger_fire(self, sess: GroupSession, trigger_source: str) -> None:
        """原子唯一锁保护下的开火执行逻辑。"""
        async with sess.fire_lock:
            if sess.fired or not sess.reply_text:
                return
            sess.fired = True
            sess.state = SniperState.FIRING
            sess.unban_observed_ts = self.ntp.now()
            sess.last_update_ts = time.time()
            # 取消定时任务避免冗余
            if sess.safe_task and not sess.safe_task.done():
                sess.safe_task.cancel()
            if sess.ntp_fire_task and not sess.ntp_fire_task.done():
                sess.ntp_fire_task.cancel()

        await self.on_state_change()
        cfg = self.config_mgr.get()
        mode = cfg.sniper.mode
        reply_text = sess.reply_text
        t_start = time.perf_counter()

        if mode == "human":
            low = min(cfg.sniper.human_delay_min_ms, cfg.sniper.human_delay_max_ms)
            high = max(cfg.sniper.human_delay_min_ms, cfg.sniper.human_delay_max_ms)
            delay_ms = random.randint(low, high)
            if delay_ms > 0:
                await asyncio.sleep(delay_ms / 1000.0)
            max_attempts = 1
            retry_interval_sec = 0.0
        else:
            max_attempts = 1 + cfg.sniper.turbo_max_retries
            retry_interval_sec = cfg.sniper.turbo_retry_interval_ms / 1000.0

        success = False
        msg_id: int | None = None
        last_err = ""
        attempts = 0

        for attempt in range(1, max_attempts + 1):
            attempts = attempt
            if sess.simulated:
                # 模拟演练模式：绝不向真实 QQ 群发消息
                await asyncio.sleep(0.012)
                success = True
                msg_id = int(time.time() * 1000) % 100000000
                last_err = ""
            else:
                success, msg_id, last_err = await self.onebot.send_group_msg(
                    sess.group_id, reply_text
                )
            if success:
                break
            if attempt < max_attempts and retry_interval_sec > 0:
                await self.on_log(
                    "warn",
                    f"[{sess.group_name}] 第 {attempt} 次发送未成功({last_err})，{cfg.sniper.turbo_retry_interval_ms}ms 后微重试...",
                    {"group_id": sess.group_id},
                )
                await asyncio.sleep(retry_interval_sec)

        latency_ms = round((time.perf_counter() - t_start) * 1000.0, 1)
        sess.my_message_id = msg_id
        sess.my_sent_ts = self.ntp.now()
        sess.state = SniperState.COMPLETED
        sess.last_update_ts = time.time()

        if success:
            await self.on_log(
                "success",
                f"[{sess.group_name}] {'[演练]' if sess.simulated else ''}抢报已发出「{reply_text}」| 触发源: {trigger_source} | 耗时 {latency_ms}ms (第 {attempts} 次成功)",
                {"group_id": sess.group_id, "message_id": msg_id, "latency_ms": latency_ms},
            )
            # 开启 3 秒楼层采集统计
            sess.collecting_rank = True
            sess.post_unban_messages = [(sess.my_sent_ts, msg_id, self.onebot.self_id)]
            sess.rank_task = asyncio.create_task(
                self._finalize_rank_and_reset(
                    sess=sess,
                    reply_text=reply_text,
                    trigger_source=trigger_source,
                    mode=mode,
                    msg_id=msg_id,
                    latency_ms=latency_ms,
                    attempts=attempts,
                    collect_sec=cfg.sniper.rank_collect_sec,
                )
            )
        else:
            record = SnipeRecord(
                id=uuid.uuid4().hex[:10],
                timestamp=time.time(),
                group_id=sess.group_id,
                group_name=sess.group_name,
                reply_text=reply_text,
                trigger_source=trigger_source,
                mode=mode,
                success=False,
                latency_ms=latency_ms,
                attempts=attempts,
                simulated=sess.simulated,
                error=last_err,
            )
            self.config_mgr.append_record(record)
            sess.last_result = record.model_dump(mode="json")
            await self.on_log(
                "error",
                f"[{sess.group_name}] 抢报发送失败({attempts}次): {last_err}",
                {"group_id": sess.group_id},
            )
            await self.on_notify(
                f"抢报失败 | {sess.group_name}",
                f"口令「{reply_text}」尝试 {attempts} 次失败: {last_err}",
                {"group_id": sess.group_id, "event": "snipe_failed", "urgent": True},
            )
            self._reset_session_to_idle(sess, keep_last_result=True)

        await self.on_state_change()

    async def _finalize_rank_and_reset(
        self,
        *,
        sess: GroupSession,
        reply_text: str,
        trigger_source: str,
        mode: str,
        msg_id: int | None,
        latency_ms: float,
        attempts: int,
        collect_sec: float,
    ) -> None:
        try:
            await asyncio.sleep(collect_sec if not sess.simulated else min(collect_sec, 1.5))
            sess.collecting_rank = False

            if sess.simulated:
                rank = 1
            else:
                # 去重并按到达时间排序计算楼层
                seen_ids: set[int] = set()
                ordered: list[tuple[float, int | None, int | None]] = []
                for ts, mid, uid in sorted(sess.post_unban_messages, key=lambda x: x[0]):
                    if mid is not None:
                        if mid in seen_ids:
                            continue
                        seen_ids.add(mid)
                    ordered.append((ts, mid, uid))
                rank = 1
                for idx, (_ts, mid, uid) in enumerate(ordered, start=1):
                    if (msg_id is not None and mid == msg_id) or (
                        self.onebot.self_id is not None and uid == self.onebot.self_id
                    ):
                        rank = idx
                        break

            record = SnipeRecord(
                id=uuid.uuid4().hex[:10],
                timestamp=time.time(),
                group_id=sess.group_id,
                group_name=sess.group_name,
                reply_text=reply_text,
                trigger_source=trigger_source,
                mode=mode,
                success=True,
                message_id=msg_id,
                rank=rank,
                latency_ms=latency_ms,
                attempts=attempts,
                simulated=sess.simulated,
            )
            self.config_mgr.append_record(record)
            sess.last_result = record.model_dump(mode="json")

            prefix = "[演练] " if sess.simulated else ""
            title = f"{prefix}抢报成功！第 {rank} 楼 | {sess.group_name}"
            body = (
                f"内容「{reply_text}」\n"
                f"解禁后排第 {rank} 楼，触发耗时 {latency_ms}ms\n"
                f"触发链路: {trigger_source} ({'极速模式' if mode == 'turbo' else '拟人微延迟'})"
            )
            await self.on_log("success", f"{title} - 耗时 {latency_ms}ms", {"group_id": sess.group_id})
            await self.on_notify(
                title,
                body,
                {"group_id": sess.group_id, "event": "snipe_success", "urgent": False},
            )
            self._reset_session_to_idle(sess, keep_last_result=True)
            await self.on_state_change()
        except asyncio.CancelledError:
            sess.collecting_rank = False

    def _reset_session_to_idle(self, sess: GroupSession, keep_last_result: bool = True) -> None:
        last_res = sess.last_result if keep_last_result else None
        sess.cancel_tasks()
        sess.state = SniperState.IDLE
        sess.summary = ""
        sess.target_unban_ts = None
        sess.is_scheduled_ban = False
        sess.reply_text = ""
        sess.fired = False
        sess.simulated = False
        sess.collecting_rank = False
        sess.post_unban_messages.clear()
        sess.last_result = last_res
        sess.last_update_ts = time.time()
        self.detector.clear_group(sess.group_id)

    async def cancel_group(self, group_id: int, reason: str = "手动取消") -> tuple[bool, str]:
        sess = self.sessions.get(group_id)
        if sess is None or sess.state == SniperState.IDLE:
            return False, "当前群未处于待命或上膛状态"
        self._reset_session_to_idle(sess, keep_last_result=True)
        msg = f"[{sess.group_name}] 已撤下待命状态 ({reason})"
        await self.on_log("info", msg, {"group_id": group_id})
        await self.on_state_change()
        return True, msg

    async def cancel_all(self, reason: str = "手动取消") -> int:
        count = 0
        for sess in list(self.sessions.values()):
            if sess.state != SniperState.IDLE:
                self._reset_session_to_idle(sess, keep_last_result=True)
                count += 1
        if count:
            await self.on_log("info", f"已取消全部 {count} 个活跃群的待命状态 ({reason})", None)
            await self.on_state_change()
        return count

    async def run_simulation(
        self,
        *,
        group_id: int = 999999001,
        group_name: str = "模拟演练志愿者群",
        reply_text: str = "1",
        countdown_sec: int = 8,
        test_false_unban: bool = True,
    ) -> dict[str, Any]:
        """内置安全模拟演练：不向真实 QQ 群发任何消息，完整验证防误触与卡秒链路。"""
        countdown_sec = max(3, min(120, int(countdown_sec)))
        now_ts = self.ntp.now()
        target_ts = now_ts + countdown_sec
        target_str = datetime.fromtimestamp(target_ts).strftime("%H:%M:%S")

        sess = self._get_or_create_session(group_id, group_name=group_name)
        self._reset_session_to_idle(sess, keep_last_result=True)

        sess.summary = f"【模拟演练】周末志愿班次招募：班次1(上午) call1，班次2(下午) call2，预计 {target_str} 解除禁言"
        sess.candidates = ["1", "2", "3", "4"]
        sess.detected_at = now_ts
        sess.simulated = True

        # 如果要求演练假解禁拦截，则临时模拟处于保护窗内
        if test_false_unban:
            sess.target_unban_ts = target_ts + 300
            sess.is_scheduled_ban = True
            sess.reply_text = reply_text.strip() or "1"
            sess.state = SniperState.SAFE_GUARD
            await self.on_log(
                "info",
                f"[模拟演练] 1/3 管理员发布活动并切换定时禁言，触发一次“关闭始终禁言”假解禁事件...",
                {"group_id": group_id},
            )
            await self._handle_unban_signal(sess, source="模拟切换定时禁言(假解禁)")

        # 正式上膛进入倒计时临战
        await self.on_log(
            "info",
            f"[模拟演练] 2/3 已自动上膛口令「{reply_text}」，倒计时 {countdown_sec} 秒（目标 {target_str}）...",
            {"group_id": group_id},
        )
        await self.arm_group(
            group_id=group_id,
            reply_text=reply_text,
            source="模拟演练台",
            target_unban_ts=target_ts,
            is_scheduled_ban=True,
            simulated=True,
        )
        return sess.to_dict(self.ntp.now())
