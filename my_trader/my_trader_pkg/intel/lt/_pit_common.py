"""长线池 PIT 序列公共纯函数/常量 (从 pit_series 拆出, 2026-09-11 L3 大文件清偿).

拆分只为让 ``pit_series.py`` 回到 1000 行棘轮内; 语义零改动(原样迁移)。
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import math
from pathlib import Path
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ


LANE = "lt"
LAYERS: tuple[str, ...] = ("lt_primary", "lt_watch", "lt_core")


SCHEMA = "lt_pit_series.v1"


_NAV_STEP = {"fwd1": 1, "fwd5": 5}


_RETURN_BASIS = {
    "fwd1": "T+1 开盘 → 收盘 (cohort.fwd_returns 口径, 非重叠日频)",
    "fwd5": "T+1 开盘 → T+5 收盘 (cohort.fwd_returns 口径, 5 日持有期)",
}


_MIN_SEGMENT_PERIODS = 5


_MIN_SEGMENT_SAMPLES = 20


class PitSeriesError(ValueError):
    """PIT 序列的用法错误 (未知层/非法日期/序列结构破损/取数依赖缺失)。"""


class LookaheadError(ValueError):
    """前视违规: 序列出现「引用未来留痕」或「无来源留痕」的成员 (阻断式, 不降级)。"""


def payload_hash(payload: Any) -> str:
    """业务载荷哈希 (同日重跑一致): 只算业务载荷, 不含 ``generated_at`` 等运行期
    时间戳。口径同 ``my_trader_pkg/intel/mt/pools.py:payload_hash`` (排序键归一 +
    ``allow_nan=False``), 本泳道自持一份 (不跨泳道 import mt, 避免泳道耦合; 自持豁免登记:
    股票池跨泳道口径对照表_20260913.md 口径 9 —— C-06 登档)。"""
    canon = json.dumps(payload, ensure_ascii=False, sort_keys=True, allow_nan=False)
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()


def _biz_date(value: Any) -> _dt.date | None:
    """业务日字段 → date (脏值按 None 处理, 不抛; 调用方决定未知语义)."""
    if value is None:
        return None
    if isinstance(value, _dt.datetime):
        return value.date()
    if isinstance(value, _dt.date):
        return value
    text = str(value).strip()
    if not text:
        return None
    try:
        return _dt.date.fromisoformat(text[:10])
    except ValueError:
        return None


def _ts_date(value: Any) -> _dt.date | None:
    """留痕时间戳 (``store._now_iso`` 的 CN 时区 ISO 串) → 所在业务日.

    带时区偏移的串先归一到 CN 时区再取日期 —— 直接截前 10 位在 UTC 串上会差一天。
    """
    if value is None:
        return None
    if isinstance(value, _dt.datetime):
        stamp = value
        return (stamp.astimezone(CN_TZ) if stamp.tzinfo else stamp).date()
    text = str(value).strip()
    if not text:
        return None
    try:
        stamp = _dt.datetime.fromisoformat(text)
    except ValueError:
        return _biz_date(text)
    return (stamp.astimezone(CN_TZ) if stamp.tzinfo else stamp).date()


def _canon_layer(layer: Any) -> str:
    """层名归一: 接受 ``lt_watch`` 与 ``watch`` 两种写法, 统一到带前缀形态。

    未知层一律抛错 (fail-visible) —— 静默返回空集会伪装成「该层无成员」。
    """
    raw = str(layer or "").strip()
    key = raw if raw.startswith("lt_") else f"lt_{raw}"
    if key not in LAYERS:
        raise PitSeriesError(f"未知序列层 {layer!r}; 受控枚举 {LAYERS}")
    return key


def _mean(values: list[float]) -> float:
    return round(sum(values) / len(values), 6)


def _finite(value: Any) -> bool:
    """有限数值判定 (None/NaN/inf/非数值一律 False —— 脏收益按缺失处理, 不参与均值)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    return math.isfinite(float(value))


def _series_path(cfg: Any, start: _dt.date, end: _dt.date) -> Path:
    return (
        Path(cfg.lt_dir)
        / "pit"
        / f"lt_pit_{start.strftime('%Y%m%d')}_{end.strftime('%Y%m%d')}.json"
    )
