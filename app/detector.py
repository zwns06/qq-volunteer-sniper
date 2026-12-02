from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Iterable

# 系统灰字：定时禁言时段，如 "禁言时段为12月2日11:41-12:40" 或 "禁言时段：11:41-12:40"
SCHEDULED_BAN_RANGE_RE = re.compile(
    r"(?:禁言时段|定时禁言)[^0-9]{0,12}"
    r"(?:(\d{1,2})月(\d{1,2})日\s*)?"
    r"(\d{1,2})[:：](\d{2})\s*[-~—至到]\s*"
    r"(?:(\d{1,2})月(\d{1,2})日\s*)?"
    r"(\d{1,2})[:：](\d{2})"
)

# 管理员文本解禁时间，如 "12:40解除禁言"、"12：40 解禁"、"12点40分解禁"、"12点半解禁"
UNBAN_TIME_COLON_RE = re.compile(
    r"(?:(\d{1,2})月(\d{1,2})日\s*)?"
    r"(明天|明日|今晚|今天|今日)?"
    r"\s*(\d{1,2})[:：](\d{2})(?:[:：](\d{2}))?"
    r"\s*(?:左右|准时|整|开始|开放|正式)?"
    r"(?:解除禁言|解禁|开抢|开始报名|开放报名|取消禁言|放名额)"
)

UNBAN_TIME_PREFIX_RE = re.compile(
    r"(?:解除禁言|解禁|开抢|开放报名|禁言至|禁言到)"
    r"(?:时间)?(?:为|是|在|于|:|：)?\s*"
    r"(?:(\d{1,2})月(\d{1,2})日\s*)?"
    r"(明天|明日|今晚|今天|今日)?"
    r"\s*(\d{1,2})[:：](\d{2})(?:[:：](\d{2}))?"
)

UNBAN_TIME_CN_RE = re.compile(
    r"(?:(\d{1,2})月(\d{1,2})日\s*)?"
    r"(明天|明日|今晚|今天|今日)?"
    r"\s*(\d{1,2})点(?:(半)|(\d{1,2})分?)?"
    r"\s*(?:左右|准时|整|开始)?"
    r"(?:解除禁言|解禁|开抢|开始报名|开放报名)"
)

# 口令候选提取
CALL_TOKEN_PATTERNS = [
    re.compile(r"(?:call|Call|CALL|扣|回复|回|报|抢|发)\s*([0-9]{1,2}|[A-Za-z])"),
    re.compile(r"(?:班次|序号|编号)\s*([0-9]{1,2})"),
]

CIRCLED_NUM_MAP = {
    "①": "1",
    "②": "2",
    "③": "3",
    "④": "4",
    "⑤": "5",
    "⑥": "6",
    "⑦": "7",
    "⑧": "8",
    "⑨": "9",
}

GRAY_UNBAN_KEYWORDS = (
    "定时禁言已结束",
    "关闭了全员禁言",
    "关闭了始终禁言",
    "已解除全员禁言",
    "解除全员禁言",
    "解除了全员禁言",
)

GRAY_SCHEDULED_BAN_KEYWORDS = (
    "定时禁言",
    "禁言时段为",
    "禁言时段",
)


@dataclass
class TimeExtraction:
    target_ts: float
    display_time: str
    is_scheduled_ban: bool
    source_text: str


@dataclass
class ActivityDetection:
    group_id: int
    summary: str
    candidates: list[str]
    explicit_candidates: bool
    time_info: TimeExtraction | None
    has_image: bool
    message_count: int
    sender_name: str
    timestamp: float


@dataclass
class _BufferedMsg:
    ts: float
    text: str
    sender_name: str
    has_image: bool


def _build_target_dt(
    now_dt: datetime,
    hour: int,
    minute: int,
    second: int = 0,
    month: int | None = None,
    day: int | None = None,
    day_hint: str | None = None,
) -> datetime | None:
    if not (0 <= hour <= 23 and 0 <= minute <= 59 and 0 <= second <= 59):
        return None
    year = now_dt.year
    try:
        if month is not None and day is not None:
            candidate = datetime(year, month, day, hour, minute, second)
            # 跨年场景处理（例如 12 月底预告 1 月初）
            if (candidate - now_dt).days < -180:
                candidate = datetime(year + 1, month, day, hour, minute, second)
        else:
            candidate = now_dt.replace(hour=hour, minute=minute, second=second, microsecond=0)
            if day_hint in ("明天", "明日"):
                candidate += timedelta(days=1)
            elif candidate < now_dt - timedelta(minutes=5):
                # 没有显式日期且已过去超过 5 分钟，顺延到次日
                candidate += timedelta(days=1)
    except ValueError:
        return None
    return candidate


def extract_unban_time(text: str, now_dt: datetime) -> TimeExtraction | None:
    """从管理员文案或系统灰字中提取目标解禁时间。"""
    if not text:
        return None

    # 1. 优先识别系统灰字中的定时禁言时段，如 "禁言时段为12月2日11:41-12:40"
    m = SCHEDULED_BAN_RANGE_RE.search(text)
    if m:
        start_m, start_d, _sh, _sm, end_m, end_d, eh, em = m.groups()
        month = int(end_m or start_m) if (end_m or start_m) else None
        day = int(end_d or start_d) if (end_d or start_d) else None
        dt = _build_target_dt(now_dt, int(eh), int(em), 0, month=month, day=day)
        if dt is not None:
            return TimeExtraction(
                target_ts=dt.timestamp(),
                display_time=dt.strftime("%H:%M:%S"),
                is_scheduled_ban=True,
                source_text=m.group(0),
            )

    # 2. 识别 "12:40解除禁言"
    m = UNBAN_TIME_COLON_RE.search(text)
    if m:
        mo, da, hint, hh, mm, ss = m.groups()
        dt = _build_target_dt(
            now_dt,
            int(hh),
            int(mm),
            int(ss) if ss else 0,
            month=int(mo) if mo else None,
            day=int(da) if da else None,
            day_hint=hint,
        )
        if dt is not None:
            return TimeExtraction(
                target_ts=dt.timestamp(),
                display_time=dt.strftime("%H:%M:%S"),
                is_scheduled_ban=False,
                source_text=m.group(0),
            )

    # 3. 识别 "解禁时间：12:40" / "禁言至12:40"
    m = UNBAN_TIME_PREFIX_RE.search(text)
    if m:
        mo, da, hint, hh, mm, ss = m.groups()
        dt = _build_target_dt(
            now_dt,
            int(hh),
            int(mm),
            int(ss) if ss else 0,
            month=int(mo) if mo else None,
            day=int(da) if da else None,
            day_hint=hint,
        )
        if dt is not None:
            is_sched = "禁言至" in m.group(0) or "禁言到" in m.group(0)
            return TimeExtraction(
                target_ts=dt.timestamp(),
                display_time=dt.strftime("%H:%M:%S"),
                is_scheduled_ban=is_sched,
                source_text=m.group(0),
            )

    # 4. 识别 "12点40分解禁" / "12点半解禁"
    m = UNBAN_TIME_CN_RE.search(text)
    if m:
        mo, da, hint, hh, half, mm = m.groups()
        minute = 30 if half else (int(mm) if mm else 0)
        dt = _build_target_dt(
            now_dt,
            int(hh),
            minute,
            0,
            month=int(mo) if mo else None,
            day=int(da) if da else None,
            day_hint=hint,
        )
        if dt is not None:
            return TimeExtraction(
                target_ts=dt.timestamp(),
                display_time=dt.strftime("%H:%M:%S"),
                is_scheduled_ban=False,
                source_text=m.group(0),
            )

    return None


def extract_candidates(text: str) -> tuple[list[str], bool]:
    """提取候选报名口令（如 call1/扣1/回复1/班次1），返回 (候选列表, 是否显式匹配)。"""
    found: list[str] = []

    def _add(tok: str) -> None:
        tok = tok.strip()
        if tok and tok not in found:
            found.append(tok)

    for pattern in CALL_TOKEN_PATTERNS:
        for m in pattern.finditer(text):
            _add(m.group(1))

    # 识别圆圈序号 ①②③④
    for ch in text:
        if ch in CIRCLED_NUM_MAP:
            _add(CIRCLED_NUM_MAP[ch])

    # 识别 "1/2/3/4" 或 "1、2、3" 形式
    slash_match = re.search(r"(?<!\d)([1-9](?:\s*[/、,，]\s*[1-9]){1,5})(?!\d)", text)
    if slash_match:
        for num in re.findall(r"[1-9]", slash_match.group(1)):
            _add(num)

    if found:
        return found[:8], True
    return ["1", "2", "3", "4"], False


def is_gray_unban_notice(text: str) -> bool:
    if not text:
        return False
    return any(kw in text for kw in GRAY_UNBAN_KEYWORDS)


def is_gray_scheduled_ban_notice(text: str) -> bool:
    if not text:
        return False
    return any(kw in text for kw in GRAY_SCHEDULED_BAN_KEYWORDS)


class ActivityDetector:
    """按群维护 3 分钟滑动窗口，聚合管理员连续发言并识别志愿活动。"""

    def __init__(self) -> None:
        self._buffers: dict[int, list[_BufferedMsg]] = {}

    def clear_group(self, group_id: int) -> None:
        self._buffers.pop(group_id, None)

    def process_message(
        self,
        *,
        group_id: int,
        text: str,
        sender_name: str,
        has_image: bool,
        now_dt: datetime,
        keywords: Iterable[str],
        aggregation_window_sec: int = 180,
    ) -> ActivityDetection | None:
        now_ts = now_dt.timestamp()
        buf = self._buffers.setdefault(group_id, [])
        cutoff = now_ts - max(30, aggregation_window_sec)
        buf[:] = [m for m in buf if m.ts >= cutoff]

        clean_text = text.strip()
        if clean_text or has_image:
            buf.append(
                _BufferedMsg(
                    ts=now_ts,
                    text=clean_text or "[图片]",
                    sender_name=sender_name,
                    has_image=has_image,
                )
            )

        combined_lines = [m.text for m in buf if m.text]
        combined_text = "\n".join(combined_lines)
        any_image = any(m.has_image for m in buf)

        time_info = extract_unban_time(combined_text, now_dt)
        candidates, explicit_candidates = extract_candidates(combined_text)

        lower_text = combined_text.lower()
        keyword_hit = any(kw.lower() in lower_text for kw in keywords if kw.strip())

        # 命中条件：包含关键词，或解析出解禁时间，或明确包含 call/扣/回复 口令
        if not (keyword_hit or time_info is not None or explicit_candidates):
            return None

        summary = combined_text.strip()
        if len(summary) > 220:
            summary = summary[:220] + "…"

        return ActivityDetection(
            group_id=group_id,
            summary=summary,
            candidates=candidates,
            explicit_candidates=explicit_candidates,
            time_info=time_info,
            has_image=any_image,
            message_count=len(buf),
            sender_name=sender_name,
            timestamp=now_ts,
        )
