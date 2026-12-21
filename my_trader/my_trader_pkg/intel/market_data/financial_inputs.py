"""财务原件投影：复用泳道权威装载器，不生成因子或质量通行状态。"""

from __future__ import annotations

import datetime as dt
import math
import logging
from dataclasses import dataclass
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Protocol

from my_trader_pkg.common.tz_utils import CN_TZ, parse_iso_cn
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.intel.market_data.financial_isolation import (
    REASON_IDENTITY_CONFLICT,
    IsolationLog,
    load_isolation_policy,
)
from my_trader_pkg.intel.market_data.pack import file_sha256

FINANCIAL_FIELDS = (
    "revenue",
    "net_profit",
    "cogs",
    "ocf",
    "eps",
    "bps",
    "roe",
    "gear_ratio",
    "gross_profit_inc",
    "goodwill",
    "total_equity",
)


class FinancialHistoryLoader(Protocol):
    """调用者绑定已有四表装载器及其唯一 SDK 上下文。"""

    def __call__(self, codes: list[str], *, as_of: dt.date) -> Mapping[str, Any]: ...


def _date(value: Any) -> dt.date | None:
    if not isinstance(value, str) or len(value) != 8 or not value.isdecimal():
        return None
    parsed = parse_iso_cn(value)
    return parsed.date() if parsed is not None else None


def _finite(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    parsed: float | Unknown
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        parsed = Unknown(f"财务数值转换失败: {type(exc).__name__}")
    else:
        parsed = number if math.isfinite(number) else Unknown("财务数值非有限")
    if is_unknown(parsed):
        logging.getLogger(__name__).debug("%s", parsed.reason)
        return None  # JSON 财务载荷以 null 明示未知，不能填成零。
    return parsed


def _historical_available(
    source: Mapping[str, Any], day: dt.date, observed: dt.datetime
) -> str | None:
    """历史补件的首次可得时点；None 表示普通当日采集。

    历史模式必须显式声明 ``historical_backfill`` 与带时区的
    ``historical_available_at``，且业务日必须早于真实观察日；不能用旧业务日
    冒充当日截面，也不能把未来时点写成已可得。
    """
    if source.get("historical_backfill") is not True:
        return None
    raw = source.get("historical_available_at")
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError("历史财务补件缺少 historical_available_at")
    available = dt.datetime.fromisoformat(raw.replace("Z", "+00:00"))
    if available.tzinfo is None or available.utcoffset() is None:
        raise ValueError("历史财务补件 historical_available_at 必须带时区")
    observed_day = observed.astimezone(CN_TZ).date()
    available_day = available.astimezone(CN_TZ).date()
    if day >= observed_day or not (day <= available_day <= observed_day) or available > observed:
        raise ValueError("历史财务补件可用时点必须落在业务日与真实观察时点之间")
    return available.isoformat()


def _evidence(source: Mapping[str, Any], day: dt.date) -> dict[str, Any]:
    if source.get("source_kind") != "miniquote_xtdata_history":
        raise ValueError("财务输入必须来自绑定的 MiniQMT/xtdata 历史上下文")
    for key in ("provider_id", "producer_run_id", "source_observed_at"):
        if not isinstance(source.get(key), str) or not source[key].strip():
            raise ValueError(f"财务输入缺少 {key}")
    if source.get("snapshot_business_day") != day.isoformat():
        raise ValueError("财务截面业务日与调用不一致")
    observed = dt.datetime.fromisoformat(source["source_observed_at"].replace("Z", "+00:00"))
    if observed.tzinfo is None or observed.utcoffset() is None:
        raise ValueError("财务原观察时间须带时区并属于快照业务日")
    historical = _historical_available(source, day, observed)
    if historical is None and observed.astimezone(CN_TZ).date() != day:
        raise ValueError("财务原观察时间须带时区并属于快照业务日")
    reference = source.get("source_reference")
    if not isinstance(reference, Mapping):
        raise ValueError("财务输入缺少同次采集原引用")
    path = Path(str(reference.get("path", "")))
    if not path.is_absolute() or not path.is_file() or file_sha256(path) != reference.get("sha256"):
        raise ValueError("财务输入源引用不存在或 SHA 不匹配")
    evidence = {**source, "source_reference": dict(reference), "capability": "financial"}
    if historical is not None:
        evidence.update(historical_backfill=True, historical_available_at=historical)
    return evidence


class DisclosureIdentityConflict(ValueError):
    """同一披露身份（披露日, 报告期）下值不一致：单票隔离，不整表失败。"""

    def __init__(self, message: str, table: str) -> None:
        super().__init__(message)
        self.table = table


@dataclass(frozen=True)
class _SymbolProjection:
    item: dict[str, Any]
    invalid_n: int
    future_n: int
    duplicate_n: int
    lt_valid: bool
    bc_valid: bool


def _distinct_disclosures(
    rows: list[dict[str, Any]], label: str, table: str = "history"
) -> tuple[list[dict[str, Any]], int]:
    """只折叠完全相同重份；不同披露日保留，不能在此猜同日更正顺序。"""
    distinct: dict[tuple[str, str], dict[str, Any]] = {}
    for row in rows:
        identity = (row["ann_time"], row["timetag"])
        if identity in distinct and distinct[identity] != row:
            raise DisclosureIdentityConflict(f"{label} 财务披露身份冲突: {identity}", table)
        distinct[identity] = row
    return list(distinct.values()), len(rows) - len(distinct)


def _project_symbol(
    symbol: str,
    code: str,
    history_rows: Any,
    jgjj_rows: Any,
    business_day: dt.date,
) -> _SymbolProjection:
    """单票投影；披露身份冲突抛 ``DisclosureIdentityConflict`` 交由调用方隔离。"""
    invalid_n = future_n = duplicate_n = 0
    rows = []
    for raw in history_rows:
        if not isinstance(raw, Mapping):
            invalid_n += 1
            continue
        ann, report = _date(raw.get("ann_time")), _date(raw.get("timetag"))
        if ann is None or report is None or report > ann:
            invalid_n += 1
            continue
        if ann > business_day:
            future_n += 1
            continue
        rows.append(
            {
                "ann_time": raw["ann_time"],
                "timetag": raw["timetag"],
                **{key: _finite(raw.get(key)) for key in FINANCIAL_FIELDS},
                "report_date": report.isoformat(),
                "announcement_date": ann.isoformat(),
            }
        )
    rows.sort(key=lambda row: row["ann_time"])
    capital = []
    for item in jgjj_rows:
        if not isinstance(item, (tuple, list)) or len(item) != 3:
            invalid_n += 1
            continue
        report, ann = _date(item[0]), _date(item[1])
        value = _finite(item[2])
        if report is None or ann is None or report > ann or value is None or value <= 0:
            invalid_n += 1
            continue
        if ann > business_day:
            future_n += 1
            continue
        capital.append(
            {
                "timetag": item[0],
                "ann_time": item[1],
                "value": value,
                "report_date": report.isoformat(),
                "announcement_date": ann.isoformat(),
            }
        )
    capital.sort(key=lambda row: (row["timetag"], row["ann_time"]))
    rows, lt_duplicates = _distinct_disclosures(rows, f"{symbol} history", "history")
    capital, bc_duplicates = _distinct_disclosures(
        capital, f"{symbol} jgjj_history", "jgjj_history"
    )
    duplicate_n += lt_duplicates + bc_duplicates
    lt_valid = any(any(row[key] is not None for key in FINANCIAL_FIELDS) for row in rows)
    return _SymbolProjection(
        item={"symbol": symbol, "code": code, "history": rows, "jgjj_history": capital},
        invalid_n=invalid_n,
        future_n=future_n,
        duplicate_n=duplicate_n,
        lt_valid=lt_valid,
        bc_valid=bool(capital),
    )


def build_financial_inputs(
    symbols: list[str],
    business_day: dt.date,
    *,
    financial_loader: FinancialHistoryLoader,
    jgjj_loader: FinancialHistoryLoader,
    source_evidence: Mapping[str, Any],
) -> dict[str, dict[str, Any]]:
    """封存 LT 四表历史与 BC 每股公积金原读数，保留实际期末和公告日。

    两个装载器分别绑定 ``lt.factors.load_financial_history`` 及
    ``bc.market_loader.jgjj_pit_rows``。本层只作 JSON 投影与防前看；同比、
    估值与每股公积金选择仍由泳道已有函数负责。source_reference 只证明同次
    SDK 会话血缘，实际财务原件由调用方封存 payload 后绑定质量及 manifest。
    """
    evidence = _evidence(source_evidence, business_day)
    if not symbols or len(set(symbols)) != len(symbols):
        raise ValueError("财务证券清单不能为空或重复")
    codes = [symbol.split(".")[0] for symbol in symbols]
    if len(set(codes)) != len(codes):
        raise ValueError("财务证券清单裸码重复")
    history = financial_loader(symbols, as_of=business_day)
    jgjj = jgjj_loader(symbols, as_of=business_day)
    if not isinstance(history, Mapping) or not isinstance(jgjj, Mapping):
        raise ValueError("财务权威装载器返回形态非法")
    payload = []
    lt_n = bc_n = observed_n = invalid_n = future_n = duplicate_n = 0
    isolation = IsolationLog()
    for symbol, code in zip(symbols, codes, strict=True):
        try:
            projected = _project_symbol(
                symbol, code, history.get(code, []), jgjj.get(code, []), business_day
            )
        except DisclosureIdentityConflict as exc:
            isolation.add(symbol, exc.table, REASON_IDENTITY_CONFLICT, str(exc))
            invalid_n += 1
            # 隔离票财务按未知落空表，不填零、不进入因子。
            payload.append(
                {
                    "symbol": symbol,
                    "code": code,
                    "history": [],
                    "jgjj_history": [],
                    "isolated_reason": REASON_IDENTITY_CONFLICT,
                    "isolated_table": exc.table,
                    "isolated_detail": str(exc),
                }
            )
            continue
        payload.append(projected.item)
        invalid_n += projected.invalid_n
        future_n += projected.future_n
        duplicate_n += projected.duplicate_n
        lt_n += int(projected.lt_valid)
        bc_n += int(projected.bc_valid)
        observed_n += int(projected.lt_valid or projected.bc_valid)
    policy = load_isolation_policy()
    isolation.enforce(len(symbols), scope="财务输入", policy=policy)
    historical_fields = (
        {
            "historical_backfill": True,
            "historical_available_at": evidence["historical_available_at"],
        }
        if evidence.get("historical_backfill") is True
        else {}
    )
    return {
        "financial": {
            "payload": payload,
            "checks": {"financial_observed": observed_n > 0},
            "coverage": {
                "expected_n": len(symbols),
                "observed_n": observed_n,
                "lt_history_n": lt_n,
                "bc_jgjj_n": bc_n,
                "invalid_rows_n": invalid_n,
                "future_rows_n": future_n,
                "duplicate_rows_n": duplicate_n,
                "isolated_symbols_n": len(isolation),
                "isolation": isolation.summary(len(symbols), policy),
            },
            "latest_data_day": business_day.isoformat(),
            "source_observed_at": source_evidence["source_observed_at"],
            **historical_fields,
            "capability_evidence": evidence,
        }
    }
