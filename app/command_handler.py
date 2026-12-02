from __future__ import annotations

import re
import time
from datetime import datetime
from typing import Any, Awaitable, Callable

from app.config import ConfigManager
from app.ntp_sync import NtpClock
from app.notifier import BarkNotifier
from app.onebot_client import OneBotClient, extract_plain_text
from app.sniper import STATE_LABELS, SniperEngine, SniperState

BOT_REPLY_PREFIX = "[志愿助手]"


class ControlCommandHandler:
    """1 人专属 QQ 控制群远程指令解析与回复。"""

    def __init__(
        self,
        config_mgr: ConfigManager,
        onebot: OneBotClient,
        sniper: SniperEngine,
        ntp: NtpClock,
        bark: BarkNotifier,
        on_log: Callable[[str, str, dict[str, Any] | None], Awaitable[None]],
    ) -> None:
        self.config_mgr = config_mgr
        self.onebot = onebot
        self.sniper = sniper
        self.ntp = ntp
        self.bark = bark
        self.on_log = on_log
        self._own_sent_msg_ids: dict[int, float] = {}

    def _remember_sent_id(self, msg_id: int | None) -> None:
        if msg_id is None:
            return
        now = time.time()
        self._own_sent_msg_ids[msg_id] = now
        # 清理 2 分钟前的缓存
        for k, ts in list(self._own_sent_msg_ids.items()):
            if now - ts > 120:
                self._own_sent_msg_ids.pop(k, None)

    async def send_control_notice(self, text: str) -> bool:
        """主动向 1 人控制群推送摘要/战果消息。"""
        control_gid = self.config_mgr.get().monitor.control_group_id
        if not control_gid or not self.onebot.connected:
            return False
        full_text = f"{BOT_REPLY_PREFIX} {text}"
        ok, msg_id, err = await self.onebot.send_group_msg(control_gid, full_text)
        if ok:
            self._remember_sent_id(msg_id)
        else:
            await self.on_log("warn", f"控制群回复发送失败: {err}", {"group_id": control_gid})
        return ok

    async def handle_onebot_event(self, event: dict[str, Any]) -> None:
        post_type = event.get("post_type")
        if post_type not in ("message", "message_sent"):
            return
        if event.get("message_type") != "group":
            return

        cfg = self.config_mgr.get()
        control_gid = cfg.monitor.control_group_id
        if not control_gid:
            return

        group_id = int(event.get("group_id") or 0)
        if group_id != control_gid:
            return

        # 避免处理机器人自己发出的回复（防止死循环）
        msg_id = event.get("message_id")
        if msg_id is not None and int(msg_id) in self._own_sent_msg_ids:
            return

        raw_msg = event.get("message") if event.get("message") is not None else event.get("raw_message")
        text = extract_plain_text(raw_msg).strip()
        if not text or text.startswith(BOT_REPLY_PREFIX):
            return

        await self.on_log("info", f"[控制群指令] 收到: {text}", {"group_id": group_id})
        reply = await self.execute_command(text)
        if reply:
            await self.send_control_notice(reply)

    async def execute_command(self, text: str) -> str:
        cmd = text.strip()
        lower = cmd.lower()

        if cmd in ("帮助", "菜单", "指令", "help", "?"):
            return (
                "可用远程指令：\n"
                "• 1 或 抢 1 —— 锁定待发口令为「1」并上膛\n"
                "• 抢 群序号 口令 —— 多群活跃时指定群上膛（如 抢 1 2）\n"
                "• 取消 或 0 —— 撤下当前待命状态\n"
                "• 状态 —— 查看监控群、上膛口令、倒计时与校时误差\n"
                "• 模式 极速 / 模式 拟人 —— 切换抢发速度模式\n"
                "• 校时 / 测试 —— 立即 NTP 校时或测试 Bark 响铃"
            )

        if cmd in ("状态", "查状态", "进度", "status"):
            return self._build_status_text()

        if cmd in ("校时", "同步时间", "ntp"):
            st = await self.ntp.sync()
            if st.synced:
                return f"NTP 校时成功：{st.server}，时钟偏移 {st.offset_ms:+.2f}ms，延迟 {st.rtt_ms:.1f}ms"
            return f"NTP 校时失败：{st.error}"

        if cmd in ("测试", "测试提醒", "test"):
            ok, msg = await self.bark.send_test()
            return f"Bark 测试结果：{msg}" if ok else f"Bark 测试失败：{msg}"

        if cmd in ("取消", "0", "撤回", "停", "cancel"):
            count = await self.sniper.cancel_all(reason="控制群远程取消")
            return f"已撤下 {count} 个群的待命状态。" if count else "当前没有正在待命或上膛的群。"

        if cmd.startswith("取消 "):
            arg = cmd[3:].strip()
            active = self.sniper.get_active_sessions()
            if arg.isdigit():
                idx = int(arg) - 1
                if 0 <= idx < len(active):
                    _ok, msg = await self.sniper.cancel_group(active[idx].group_id, reason="控制群取消")
                    return msg
            count = await self.sniper.cancel_all(reason="控制群取消")
            return f"已撤下 {count} 个群的待命状态。"

        if cmd.startswith("模式"):
            if "极速" in cmd or "0ms" in lower or "turbo" in lower:
                self.config_mgr.update({"sniper": {"mode": "turbo"}})
                return "已切换为「0ms 极限抢首屏模式」。"
            if "拟人" in cmd or "稳" in cmd or "human" in lower:
                self.config_mgr.update({"sniper": {"mode": "human"}})
                return "已切换为「拟人微延迟模式」。"
            return "请发送「模式 极速」或「模式 拟人」。"

        # 匹配「抢 群序号 口令」或「抢 口令」或纯短口令（如 1 / 2 / A / call1）
        m_multi = re.match(r"^(?:抢|上膛|锁定)\s+(\d+)\s+(.+)$", cmd)
        if m_multi:
            idx = int(m_multi.group(1)) - 1
            token = m_multi.group(2).strip()
            active = self.sniper.get_active_sessions()
            if 0 <= idx < len(active):
                _ok, msg = await self.sniper.arm_group(
                    active[idx].group_id, token, source="控制群指令"
                )
                return msg
            # 若不在活跃列表，尝试按已配置的监控群序号匹配
            targets = self.config_mgr.get().monitor.target_groups
            if 0 <= idx < len(targets):
                _ok, msg = await self.sniper.arm_group(targets[idx], token, source="控制群指令")
                return msg
            return f"未找到序号为 {idx + 1} 的群，请先发送「状态」查看序号。"

        m_single = re.match(r"^(?:抢|上膛|锁定|回复|发)\s*(.+)$", cmd)
        if m_single:
            token = m_single.group(1).strip()
            return await self._arm_default_target(token)

        # 单群活跃时，直接发短口令（如 "1"、"2"、"3"、"call1" 等 <= 12 字符）即可快捷上膛
        if len(cmd) <= 12 and not any(ch in cmd for ch in ("\n", "？", "?")):
            return await self._arm_default_target(cmd)

        return "未识别的指令，可发送「状态」「1」「抢 1」「取消」或「帮助」。"

    async def _arm_default_target(self, token: str) -> str:
        active = self.sniper.get_active_sessions()
        if len(active) == 1:
            _ok, msg = await self.sniper.arm_group(active[0].group_id, token, source="控制群指令")
            return msg

        if len(active) > 1:
            lines = ["当前有多个群同时活跃，请使用「抢 序号 口令」指定："]
            for idx, s in enumerate(active, start=1):
                lines.append(f"{idx}. {s.group_name} ({STATE_LABELS.get(s.state, s.state.value)})")
            return "\n".join(lines)

        # 没有活跃活动时，若仅监控了 1 个群，允许提前手动上膛
        targets = self.config_mgr.get().monitor.target_groups
        if len(targets) == 1:
            _ok, msg = await self.sniper.arm_group(targets[0], token, source="控制群提前上膛")
            return msg

        if not targets:
            return "尚未配置需要监控的志愿者群，请先在本地 Web 控制台勾选监控群。"

        lines = ["当前暂无刚发布的活动，如需提前上膛请发送「抢 序号 口令」："]
        for idx, gid in enumerate(targets, start=1):
            lines.append(f"{idx}. {self.onebot.get_group_name(gid)} ({gid})")
        return "\n".join(lines)

    def _build_status_text(self) -> str:
        cfg = self.config_mgr.get()
        ntp_st = self.ntp.status
        now_ts = self.ntp.now()
        mode_str = "0ms 极限抢首屏" if cfg.sniper.mode == "turbo" else "拟人微延迟"
        ntp_str = (
            f"已校准 ({ntp_st.offset_ms:+.1f}ms)"
            if ntp_st.synced
            else "未校准(使用本机时钟)"
        )
        lines = [
            f"监控群数: {len(cfg.monitor.target_groups)} | 模式: {mode_str}",
            f"NTP 校时: {ntp_str}",
        ]
        active = self.sniper.get_active_sessions()
        if not active:
            lines.append("当前状态: 全部群待机监控中")
        else:
            lines.append("活跃任务:")
            for idx, s in enumerate(active, start=1):
                extra = []
                if s.reply_text:
                    extra.append(f"口令「{s.reply_text}」")
                if s.target_unban_ts:
                    remain = max(0, int(s.target_unban_ts - now_ts))
                    t_str = datetime.fromtimestamp(s.target_unban_ts).strftime("%H:%M:%S")
                    extra.append(f"解禁 {t_str}(剩{remain}秒)")
                lines.append(
                    f"{idx}. {s.group_name} | {STATE_LABELS.get(s.state, s.state.value)}"
                    + (f" | {'，'.join(extra)}" if extra else "")
                )
        return "\n".join(lines)
