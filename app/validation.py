"""入参校验与规范化。

报送（upsert）字段：alarm_no, revision, street, event_time(UTC), sound_level
撤回（withdraw）字段：alarm_no, revision
时间统一按 UTC 解析；naive 时间戳视为 UTC。
"""
from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import Any

UPSERT_FIELDS = ("alarm_no", "revision", "street", "event_time", "sound_level")
WITHDRAW_FIELDS = ("alarm_no", "revision")
ACTION_UPSERT = "upsert"
ACTION_WITHDRAW = "withdraw"


class ValidationError(Exception):
    """整批校验失败：调用方据此整批退回。"""


def _require_str(rec: dict, key: str) -> str:
    val = rec.get(key)
    if not isinstance(val, str):
        raise ValidationError(f"字段 {key} 必须是字符串，收到 {type(val).__name__}")
    val = val.strip()
    if not val:
        raise ValidationError(f"字段 {key} 不能为空")
    return val


def _require_revision(rec: dict) -> int:
    val = rec.get("revision")
    # bool 是 int 的子类，显式拒绝
    if isinstance(val, bool) or not isinstance(val, int):
        raise ValidationError("字段 revision 必须是整数")
    if val < 1:
        raise ValidationError("字段 revision 必须为 >=1 的整数")
    return val


def _parse_utc(val: Any) -> datetime:
    if not isinstance(val, str):
        raise ValidationError("字段 event_time 必须是 UTC 时间字符串（ISO 8601）")
    text = val.strip()
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValidationError(f"event_time 无法解析：{val!r}") from exc
    if dt.tzinfo is None:
        # 约定：不带时区的时间戳按 UTC 处理
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _require_sound_level(rec: dict) -> float:
    val = rec.get("sound_level")
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise ValidationError("字段 sound_level 必须是数值")
    fval = float(val)
    if not math.isfinite(fval):
        raise ValidationError("字段 sound_level 必须是有限数值")
    return fval


def validate_record(raw: Any, action: str) -> dict:
    """校验并规范化单条记录，返回可入库的 dict。"""
    if not isinstance(raw, dict):
        raise ValidationError("每条记录必须是 JSON 对象")
    if action == ACTION_UPSERT:
        unknown = set(raw) - set(UPSERT_FIELDS)
        if unknown:
            raise ValidationError(f"报送记录含未知字段：{sorted(unknown)}")
        missing = [f for f in UPSERT_FIELDS if f not in raw]
        if missing:
            raise ValidationError(f"报送记录缺少字段：{missing}")
        return {
            "action": ACTION_UPSERT,
            "alarm_no": _require_str(raw, "alarm_no"),
            "revision": _require_revision(raw),
            "street": _require_str(raw, "street"),
            "event_time": _parse_utc(raw["event_time"]),
            "sound_level": _require_sound_level(raw),
        }
    if action == ACTION_WITHDRAW:
        unknown = set(raw) - set(WITHDRAW_FIELDS)
        if unknown:
            raise ValidationError(f"撤回记录含未知字段：{sorted(unknown)}（撤回只填 alarm_no、revision）")
        missing = [f for f in WITHDRAW_FIELDS if f not in raw]
        if missing:
            raise ValidationError(f"撤回记录缺少字段：{missing}")
        return {
            "action": ACTION_WITHDRAW,
            "alarm_no": _require_str(raw, "alarm_no"),
            "revision": _require_revision(raw),
        }
    raise ValidationError(f"未知操作类型：{action}")
