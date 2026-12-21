"""统一信号文件契约 (策略库 SPEC §6.2-1, S3) —— signals/*.json 的读写唯一入口.

D 系信号 (d1 竞价判定 / d1.5 动能确认 / d2 盘中确认) 的生产者与消费者一律经
本模块读写 —— 生产者注入 ``schema_version`` 并过信封校验后原子落盘; 消费者
(ebb fire-set / D2 确认层 / 未来 signal-driven 策略) 禁止各自 ``json.loads``
裸读 (S3 前的裸读形态即本模块要消灭的断层)。

契约 (v1):
- 信封必填 ``schema_version`` / ``date`` (ISO) / ``signals`` (列表);
- 每条信号必填 ``code``; 其余富字段 (pct/price/state/reason/grade/...) 属
  生产者域, 消费者只依赖本结构里声明的可选公共字段;
- 未知 ``schema_version`` 拒读 (返回 None + 留痕), 不猜测降级解析;
- 缺失 / JSON 损坏 / 契约不符 → None (诚实空, 调用方按无信号处理)。
"""

from __future__ import annotations

import datetime as _dt
import logging
from pathlib import Path
from typing import Any

import msgspec

from my_trader_pkg.common.unknown import Unknown

logger = logging.getLogger("intel.signals_schema")

SCHEMA_VERSION = "1"
KNOWN_VERSIONS = frozenset({"1"})


class SignalEntry(msgspec.Struct, frozen=True):
    """单条信号的公共契约字段 (富字段由生产者域自持, 此处只冻结消费者可依赖面)."""

    code: str
    pct: float | None = None
    state: str | None = None  # D2 三态: confirm | wait | reject (d1/d1.5 无此字段)
    reason: str | None = None
    source: str | None = None
    grade: str | None = None
    position_cap: str | None = None
    fire_time: str | None = None


class SignalFile(msgspec.Struct, frozen=True):
    """信号文件信封 —— 校验后消费者拿到的视图 (extra 字段被 msgspec 忽略)。"""

    schema_version: str
    date: str
    signals: list[SignalEntry]


def validate_payload(payload: dict[str, Any]) -> list[str]:
    """校验信号 payload 契约, 返回违规描述列表 (空列表 = 合法)。

    不修改 payload; 供 ``save_signals`` 写前校验与测试直接使用。
    """
    errors: list[str] = []
    if not isinstance(payload.get("date"), str) or not payload.get("date"):
        errors.append("date 缺失/非字符串")
    signals = payload.get("signals")
    if not isinstance(signals, list):
        errors.append("signals 缺失/非列表")
        return errors
    for i, s in enumerate(signals):
        if not isinstance(s, dict) or not isinstance(s.get("code"), str) or not s.get("code"):
            errors.append(f"signals[{i}].code 缺失/非非空字符串")
    return errors


def save_signals(path: Path, payload: dict[str, Any]) -> None:
    """写信号文件 (注入 schema_version + 契约校验 + 原子落盘)。

    payload 已带不同 ``schema_version`` 时拒绝 (版本由本模块唯一管理)。
    原子写复用 ``intel.momentum_confirm.config.atomic_write_json``
    (与 d1 现行落盘同源)。
    """
    declared = payload.get("schema_version")
    if declared is not None and declared != SCHEMA_VERSION:
        raise ValueError(
            f"信号文件 {path.name} schema_version={declared!r} 与当前 {SCHEMA_VERSION!r} 不符, 拒绝写入"
        )
    errors = validate_payload(payload)
    if errors:
        raise ValueError(f"信号 payload 契约不符: {'; '.join(errors)}")
    out = {**payload, "schema_version": SCHEMA_VERSION}
    from my_trader_pkg.common.atomic_io import atomic_write_json

    atomic_write_json(path, out)


def _decode_signals(path: Path) -> SignalFile | None | Unknown:
    """读取契约视图，区分确实缺失和无法验证的信号文件。"""
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        return None
    except OSError as e:
        logger.warning("信号文件读取失败 (%s): %s", path.name, e)
        return Unknown("signal_file_unreadable")
    try:
        doc = msgspec.json.decode(raw, type=SignalFile)
    except (msgspec.DecodeError, msgspec.ValidationError) as e:
        logger.warning("信号文件契约不符 (%s): %s", path.name, e)
        return Unknown("signal_file_invalid")
    if doc.schema_version not in KNOWN_VERSIONS:
        logger.warning(
            "信号文件 %s schema_version=%r 未知 (已知 %s), 拒读",
            path.name,
            doc.schema_version,
            sorted(KNOWN_VERSIONS),
        )
        return Unknown("signal_schema_version_unknown")
    return doc


def load_signals_with_status(path: Path) -> SignalFile | None | Unknown:
    """严格读取生产输入，验证必填日期和代码。"""
    doc = _decode_signals(path)
    if isinstance(doc, SignalFile) and (not doc.date or any(not row.code for row in doc.signals)):
        logger.warning("信号文件缺必填日期或代码 (%s)", path.name)
        return Unknown("signal_file_required_value_empty")
    return doc


def load_signals(path: Path) -> SignalFile | None:
    """提供兼容视图，将缺失或不可用文件归一为无信号。"""
    doc = _decode_signals(path)
    return doc if isinstance(doc, SignalFile) else None


def load_signal_codes(path: Path) -> set[str]:
    """读信号文件 → 6 位码集合 (ebb fire-set 等消费形态)。

    缺失/损坏 → 空集合 (诚实空)。注意: D2 消费须自行过滤 state, 本函数
    不做状态过滤 (d1/d1.5 无状态语义)。
    """
    doc = load_signals(path)
    if doc is None:
        return set()
    return {s.code.split(".")[0] for s in doc.signals if s.code}


def signal_path(cfg_data_dir: Path, kind: str, day: _dt.date) -> Path:
    """统一路径派生: data_dir/signals/{kind}_{YYYYMMDD}.json (kind ∈ d1|d15|d2)。"""
    return cfg_data_dir / "signals" / f"{kind}_{day.strftime('%Y%m%d')}.json"


__all__ = [
    "KNOWN_VERSIONS",
    "SCHEMA_VERSION",
    "SignalEntry",
    "SignalFile",
    "load_signal_codes",
    "load_signals",
    "load_signals_with_status",
    "save_signals",
    "signal_path",
    "validate_payload",
]
