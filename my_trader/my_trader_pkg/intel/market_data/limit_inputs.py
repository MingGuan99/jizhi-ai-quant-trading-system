"""从同一固定日线原件封存涨停池；不取数、不发布、不伪造未知指标。"""

from __future__ import annotations

import datetime as dt
import json
import logging
import re
from collections.abc import Mapping, Sequence
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.board_series_common import build_board_series
from my_trader_pkg.intel.store import parse_zt_pool_doc
from my_trader_pkg.intel.zt_pool_local import LOCAL_LOOKBACK_DAYS, build_local_zt_pool
from my_trader_pkg.lakehouse.daily_history import VALUES, normalize
from my_trader_pkg.market.trading_session import is_trading_day_strict, previous_trading_day

logger = logging.getLogger(__name__)

#: QMT 申万一级行业板块前缀（``SW1电子`` 等）；带「加权」后缀的是指数类板块，须排除。
_SW1_PREFIX = "SW1"
_SW1_EXCLUDE_SUFFIX = "加权"

#: 冻结的申万一级行业名录（31 类）。QMT ``get_sector_list`` 在板块名含非 UTF-8
#: 字节时会抛 UnicodeDecodeError（2026-12-01 本机实证），此时按该名录逐板块反查，
#: 不因板块清单反查失败把行业面整体丢空。
_SW1_L1_NAMES: tuple[str, ...] = (
    "农林牧渔",
    "基础化工",
    "钢铁",
    "有色金属",
    "电子",
    "家用电器",
    "食品饮料",
    "纺织服饰",
    "轻工制造",
    "医药生物",
    "公用事业",
    "交通运输",
    "房地产",
    "商贸零售",
    "社会服务",
    "综合",
    "建筑材料",
    "建筑装饰",
    "电力设备",
    "国防军工",
    "计算机",
    "传媒",
    "通信",
    "银行",
    "非银金融",
    "汽车",
    "机械设备",
    "煤炭",
    "石油石化",
    "环保",
    "美容护理",
)


def sw1_industry_by_symbol(
    *,
    symbols: Sequence[str] | None = None,
    xtdata: Any | None = None,
    failed_sectors: dict[str, str] | None = None,
) -> dict[str, str] | None:
    """QMT 申万一级行业板块成员 → ``{全后缀码: 行业名}``；结果未知时返回 None.

    只读板块成员这一静态事实，不推断个股所属行业。``symbols`` 给定时只保留命中
    代码；不给则返回全量。任一板块成员 RPC 超时即判「结果未知」返回 None（不把
    残缺行业图当完整结果发布），单个板块异常则跳过该板块（局部事实）。
    ``failed_sectors`` 是出参，逐项记录被跳过的板块及原因，供封存侧显式 PARTIAL。
    """
    if failed_sectors is not None:
        failed_sectors.clear()
    from my_trader_pkg.market.instrument_provider import (
        _DETAIL_RPC_TIMEOUT,
        _DETAIL_RPC_TIMEOUT_S,
        _bounded_rpc,
    )

    if xtdata is None:
        try:
            from xtquant import xtdata as handle
        except ImportError as exc:
            raise RuntimeError("QMT xtdata 不可用, 无法读取申万一级行业板块") from exc
    else:
        handle = xtdata
    try:
        sectors_raw = _bounded_rpc(handle.get_sector_list, _DETAIL_RPC_TIMEOUT_S, "xtdata-sw1-list")
    except Exception:
        # 板块清单反查失败（含 QMT 板块名非 UTF-8 的解码异常）→ 回退冻结名录。
        logger.debug("申万板块清单反查失败, 回退 31 类申万一级名录", exc_info=True)
        sectors_raw = None
    if sectors_raw is _DETAIL_RPC_TIMEOUT:
        return None
    names = [
        str(name)[len(_SW1_PREFIX) :]
        for name in (sectors_raw or [])
        if isinstance(name, str)
        and name.startswith(_SW1_PREFIX)
        and not name.endswith(_SW1_EXCLUDE_SUFFIX)
        and len(name) > len(_SW1_PREFIX)
    ]
    if not names:
        names = list(_SW1_L1_NAMES)
    wanted = {str(symbol).upper() for symbol in symbols} if symbols is not None else None
    out: dict[str, str] = {}
    incomplete = False
    for name in names:
        sector = f"{_SW1_PREFIX}{name}"
        try:
            codes_raw = _bounded_rpc(
                lambda s=sector: handle.get_stock_list_in_sector(s),
                _DETAIL_RPC_TIMEOUT_S,
                "xtdata-sw1-members",
            )
        except Exception as exc:
            # 单板块成员异常属局部事实：跳过该板块，记名供封存收据降级。
            if failed_sectors is not None:
                failed_sectors[sector] = str(exc) or type(exc).__name__
            logger.debug("申万板块成员反查失败: %s", sector, exc_info=True)
            continue
        if codes_raw is _DETAIL_RPC_TIMEOUT:
            incomplete = True
            continue
        for code in codes_raw or []:
            symbol = str(code).upper()
            if wanted is None or symbol in wanted:
                out.setdefault(symbol, name)
    if incomplete:
        return None
    return out


class _FrozenDailyView:
    """唯一一次原件读取的纯数据视图，算法不能意外回退到 SDK。"""

    def __init__(self, frames: dict[str, Any], details: dict[str, Any]) -> None:
        self.frames, self.details = frames, details

    def get_instrument_detail(self, symbol: str) -> dict[str, Any]:
        return dict(self.details[symbol])

    def get_market_data_ex(
        self,
        field_list: list[str],
        stock_list: list[str],
        *,
        period: str = "1d",
        start_time: str = "",
        end_time: str = "",
        count: int = -1,
        dividend_type: str = "none",
        fill_data: bool = False,
    ) -> dict[str, Any]:
        if period != "1d" or dividend_type != "none" or fill_data is not False:
            raise ValueError("涨停封存只允许真实不复权日线")
        start, end = dt.date.fromisoformat(start_time), dt.date.fromisoformat(end_time)
        out = {}
        for symbol in stock_list:
            if symbol not in self.frames:
                continue
            frame = self.frames[symbol]
            selected = frame.loc[
                [(start <= value.date() <= end) for value in frame.index], field_list
            ]
            out[symbol] = selected.tail(count).copy() if count > 0 else selected.copy()
        return out


def _fixed_window(
    market: Any,
    business_day: dt.date,
    *,
    historical_available_at: dt.datetime | None = None,
) -> tuple[Any, dict[str, Any]]:
    """逐码核窗口，以既有覆盖率底线裁决，不把排除成员当作零涨停。

    ``historical_available_at`` 非空 = 显式历史回补：业务日早于真实观测日，
    快照 ``source_cutoff`` 允许晚于业务日（数据被裁到业务日），但必须记录
    带时区的首次可得时点、观察时点及元信息采集时点，禁止伪装当日原件。
    """
    import pandas as pd
    from my_trader_pkg.intel.market_data_sync import FEED_COVERAGE_MIN

    evidence = market.evidence
    observed = dt.datetime.fromisoformat(evidence["source_observed_at"])
    captured = dt.datetime.fromisoformat(evidence["metadata_captured_at"])
    historical = historical_available_at
    base_invalid = (
        observed.tzinfo is None
        or observed.utcoffset() is None
        or captured.tzinfo is None
        or captured.utcoffset() is None
        or captured > observed
        or not evidence.get("producer_run_id")
        or re.fullmatch(r"[0-9a-f]{64}", evidence.get("input_sha256", "")) is None
    )
    observed_day = observed.astimezone(CN_TZ).date() if observed.tzinfo is not None else None
    if historical is None:
        if (
            base_invalid
            or market.today != business_day
            or evidence["source_cutoff"] != business_day.isoformat()
            or observed_day != business_day
            or captured.astimezone(CN_TZ).date() != business_day
        ):
            raise ValueError("涨停池必须绑定同日原件、观察时点及导入身份")
    else:
        try:
            cutoff_day = dt.date.fromisoformat(str(evidence.get("source_cutoff")))
        except (TypeError, ValueError):
            cutoff_day = None
        available_day = (
            historical.astimezone(CN_TZ).date()
            if isinstance(historical, dt.datetime)
            and historical.tzinfo is not None
            and historical.utcoffset() is not None
            else None
        )
        if (
            base_invalid
            or not isinstance(historical, dt.datetime)
            or available_day is None
            or market.today != business_day
            or cutoff_day is None
            or cutoff_day < business_day
            or observed_day is None
            or business_day >= observed_day
            or not (business_day <= available_day <= observed_day)
            or historical > observed
            or captured.astimezone(CN_TZ).date() != observed_day
        ):
            raise ValueError("历史涨停池必须绑定固定历史快照、可用时点及导入身份")
    symbols = market.get_stock_list_in_sector("沪深A股")
    if (
        not symbols
        or len(set(symbols)) != len(symbols)
        or any(re.fullmatch(r"[0-9]{6}\.(SH|SZ)", symbol) is None for symbol in symbols)
    ):
        raise ValueError("涨停池官方沪深 A 股集合为空或非法")
    expected: dict[str, list[dt.date]] = {}
    for exchange in ("SH", "SZ"):
        raw = market.calendars[exchange]["dates"]
        if raw != sorted(set(raw)):
            raise ValueError("涨停池官方日历重复或乱序")
        days = [dt.date.fromisoformat(value) for value in raw]
        eligible = [day for day in days if day <= business_day]
        if (
            len(eligible) < 22
            or eligible[-1] != business_day
            or eligible[-2] != previous_trading_day(business_day)
            or any(not is_trading_day_strict(day) for day in eligible[-22:])
            or any(
                previous_trading_day(day) != prior
                for prior, day in zip(eligible[-22:-1], eligible[-21:], strict=True)
            )
        ):
            raise ValueError("涨停池官方日历不足完整 22 交易日或业务日冲突")
        expected[exchange] = eligible[-22:]
    start = min(days[0] for days in expected.values())
    # 原算法窗口至少30自然日；扩窗只提供真实样本，不改变连板算法。
    start = min(start, business_day - dt.timedelta(days=LOCAL_LOOKBACK_DAYS))
    frames = market.get_market_data_ex(
        list(VALUES),
        symbols,
        period="1d",
        start_time=start.isoformat(),
        end_time=business_day.isoformat(),
        count=-1,
        dividend_type="none",
        fill_data=False,
    )
    if not isinstance(frames, dict) or set(frames) - set(symbols):
        raise ValueError("涨停池原帧返回集合身份非法")
    details, copies, excluded = {}, {}, {}
    checked_n = suspended_n = 0
    for symbol in symbols:
        try:
            frame = frames.get(symbol)
            detail = market.get_instrument_detail(symbol)
            name = detail.get("InstrumentName")
            if not isinstance(name, str) or not name.strip():
                raise ValueError("官方名称缺失")
            if not isinstance(frame, pd.DataFrame) or frame.empty:
                raise ValueError("日线空帧或缺失")
            data = frame.copy()
            dates = [value.date() for value in pd.to_datetime(data.index)]
            official = {
                dt.date.fromisoformat(value) for value in market.calendars[symbol[-2:]]["dates"]
            }
            if (
                len(set(dates)) != len(dates)
                or dates != sorted(dates)
                or not set(expected[symbol[-2:]]).issubset(dates)
                or not set(dates).issubset(official)
                or any(day < start or day > business_day for day in dates)
            ):
                raise ValueError("日线缺日、重复或越界")
            data.index = pd.to_datetime(dates)
            data["stock_code"] = symbol
            data["business_date"] = [day.strftime("%Y%m%d") for day in dates]
            normalize(data, symbols={symbol}, cutoff=business_day)
            if not bool(
                (
                    (data.low <= data.open)
                    & (data.open <= data.high)
                    & (data.low <= data.close)
                    & (data.close <= data.high)
                ).all()
            ):
                raise ValueError("真实日线 OHLC 关系非法")
            if bool(((data.suspendFlag != 1) & (data.preClose <= 0)).any()):
                raise ValueError("正常交易日缺少有效前收盘价")
        except (ValueError, TypeError, KeyError, OverflowError, OSError) as exc:
            excluded[symbol] = str(exc)
            continue
        copies[symbol] = data.loc[:, VALUES].copy()
        details[symbol] = dict(detail)
        checked_n += len(data)
        suspended_n += int((data.suspendFlag == 1).sum())
    ratio = len(copies) / len(symbols)
    if not copies or ratio < FEED_COVERAGE_MIN:
        raise ValueError(f"涨停池完整有效窗口覆盖不足 {len(copies)}/{len(symbols)}: {excluded}")
    return _FrozenDailyView(copies, details), {
        "expected_n": len(symbols),
        "observed_n": len(copies),
        "ratio": ratio,
        "minimum_ratio": FEED_COVERAGE_MIN,
        "expected_symbols": list(symbols),
        "checked_symbols": list(copies),
        "excluded_symbols": excluded,
        "unknown_n": len(excluded),
        "zero_conclusion": "OBSERVED_SCOPE_ONLY" if excluded else "COMPLETE_OFFICIAL_SCOPE",
        "window_start": start.isoformat(),
        "window_end": business_day.isoformat(),
        "checked_rows": checked_n,
        "suspended_rows": suspended_n,
        "expected_dates": {ex: [day.isoformat() for day in days] for ex, days in expected.items()},
        "membership_scope": "official_a_share_universe",
    }


def build_limit_inputs(
    market: Any,
    business_day: dt.date,
    *,
    historical_available_at: dt.datetime | None = None,
    industry_by_code: Mapping[str, str] | None = None,
    failed_sectors: Mapping[str, str] | None = None,
) -> dict[str, dict[str, Any]]:
    """返回既有 producer spec；质量收据及 schema2 manifest 由编排者实检发布。

    ``industry_by_code`` 是同业务日可得的申万一级行业板块成员（``sw1_industry_by_symbol``
    的结果）。生产当日用它补齐 1d 复算行的 industry；历史回补不得携带行业，故在
    ``historical_available_at`` 非空时忽略该参数，避免把当前行业冒充历史事实。
    """
    frozen, coverage = _fixed_window(
        market, business_day, historical_available_at=historical_available_at
    )
    symbols = coverage["checked_symbols"]
    start = dt.date.fromisoformat(coverage["window_start"])
    lookback = (business_day - start).days
    series, _ = build_board_series(frozen, symbols, business_day, lookback_days=lookback)
    dates = [previous_trading_day(business_day), business_day]
    payload, day_counts = [], {}
    by_plain = {symbol.split(".")[0]: symbol for symbol in symbols}
    evidence = market.evidence
    historical = historical_available_at
    industry_map = {} if historical is not None else dict(industry_by_code or {})
    historical_fields = (
        {
            "historical_backfill": True,
            "historical_available_at": historical.isoformat(),
            "derived_at": dt.datetime.now(CN_TZ).isoformat(),
            "source_mode": "fixed_historical_pack",
        }
        if historical is not None
        else {}
    )
    for day in dates:
        raw_rows = build_local_zt_pool(
            frozen,
            day,
            codes=symbols,
            lookback_days=(day - start).days,
            external_error="固定日线原件封存，未调用外部涨停源",
        )
        expected_hits = {
            code
            for code, rows in series.items()
            if any(row.biz_date == day.isoformat() and row.is_limit_up for row in rows)
        }
        actual_hits = {row["symbols"][0] for row in raw_rows}
        if actual_hits != expected_hits:
            raise ValueError("涨停池封存与唯一板序列权威不一致")
        day_counts[day.isoformat()] = len(raw_rows)
        # 真实观察统计本身是数据记录；无涨停时仍保留已实检的范围与零计数。
        # 前日统计的可用时点也是本次原件观察时点，不伪装历史时点可得性。
        payload.append(
            {
                "record_type": "observation",
                "biz_date": day.isoformat(),
                "date": day.isoformat(),
                "source_observed_at": evidence["source_observed_at"],
                "source_reference_sha256": evidence["input_sha256"],
                "provider": "local_1d",
                **{
                    key: coverage[key]
                    for key in (
                        "expected_n",
                        "observed_n",
                        "ratio",
                        "expected_symbols",
                        "checked_symbols",
                        "excluded_symbols",
                        "unknown_n",
                        "checked_rows",
                        "window_start",
                        "window_end",
                        "zero_conclusion",
                    )
                },
                "limit_up_n": len(raw_rows),
            }
        )
        for raw_row in raw_rows:
            parsed = parse_zt_pool_doc(
                raw_row["url"],
                json.dumps(raw_row["symbols"], allow_nan=False),
                json.dumps(raw_row["extra"], allow_nan=False),
            )
            if parsed is None:
                raise ValueError("涨停池权威输出无法映射既有消费字段")
            code = parsed["code"]
            history = [row for row in series[code] if row.biz_date <= day.isoformat()]
            # 整个已观察窗口均连板时，无法证明更早边界；不把截断计数冒充完整连板。
            if history[-1].board_count == len(history):
                parsed["board_count"] = None
            symbol = by_plain[code]
            payload.append(
                {
                    **parsed,
                    "record_type": "event",
                    "symbol": symbol,
                    "biz_date": day.isoformat(),
                    "date": day.isoformat(),
                    "provider": "local_1d",
                    "board_count_status": "UNKNOWN" if parsed["board_count"] is None else "KNOWN",
                    "seal_rate": None,
                    # 行业只取同业务日申万一级板块成员；拿不到就留空，不猜。
                    "industry": parsed["industry"] or industry_map.get(symbol, ""),
                }
            )
    event_rows = [row for row in payload if row["record_type"] == "event"]
    industry_covered_n = sum(1 for row in event_rows if row["industry"])
    sector_failures = dict(failed_sectors or {})
    industry_status = (
        "AVAILABLE"
        if event_rows and industry_covered_n == len(event_rows)
        else "PARTIAL"
        if industry_covered_n
        else "UNAVAILABLE"
    )
    # 单板块成员异常属局部事实：覆盖率即使 100% 也不能把「有板块没读到」展示成 AVAILABLE。
    if industry_map and sector_failures and industry_status == "AVAILABLE":
        industry_status = "PARTIAL"
    industry_evidence: dict[str, Any] = (
        {}
        if historical is not None
        else {
            "industry_source": "qmt_sw1_sector" if industry_map else "UNAVAILABLE",
            "industry_status": industry_status,
            "industry_covered_n": industry_covered_n,
            "industry_event_n": len(event_rows),
            "failed_sectors": sector_failures,
            "failed_sector_n": len(sector_failures),
        }
    )
    return {
        "limit_pool": {
            "payload": payload,
            "coverage": {
                **coverage,
                "limit_up_n": day_counts,
                "covered_days": [day.isoformat() for day in dates],
            },
            "checks": {
                "fixed_source_identity_and_time": True,
                "official_scope_coverage_threshold": True,
                "full_window_calendar_coverage": True,
                "raw_fields_finite_time_and_unique": True,
                "authoritative_limit_algorithm": True,
                "unknown_intraday_preserved": True,
            },
            "latest_data_day": business_day.isoformat(),
            "source_observed_at": evidence["source_observed_at"],
            **historical_fields,
            "capability_evidence": {
                "capability": "limit_pool",
                "provider": "local_1d",
                "source_reference_sha256": evidence["input_sha256"],
                "source_observed_at": evidence["source_observed_at"],
                "metadata_captured_at": evidence["metadata_captured_at"],
                "producer_run_id": evidence["producer_run_id"],
                "membership_scope": "official_a_share_universe",
                "intraday_metrics": "UNKNOWN",
                "historical_membership": evidence.get("membership", "UNKNOWN"),
                **industry_evidence,
                **historical_fields,
            },
        }
    }


#: 全市场申万一级行业归属数据集（2026-12-03 用户裁决 R1：题材与行业只用这一套口径）。
INDUSTRY_DATASET = "industry_sw1"
INDUSTRY_SOURCE = "qmt_sw1_sector"
#: 可用性三态：映射为空（RPC 超时/结果未知）、覆盖不足、可用。
INDUSTRY_AVAILABLE, INDUSTRY_PARTIAL, INDUSTRY_UNAVAILABLE = "AVAILABLE", "PARTIAL", "UNAVAILABLE"


def build_industry_inputs(
    market: Any,
    business_day: dt.date,
    *,
    industry_by_code: Mapping[str, str],
    source_observed_at: str,
    failed_sectors: Mapping[str, str] | None = None,
) -> dict[str, dict[str, Any]]:
    """把封包时已取到的全市场申万一级映射封存为独立数据集（只在生产当日补件调用）。

    行业归属只来自同一次采集的 ``sw1_industry_by_symbol``，不推断、不跨源回填；历史回补
    不调用本函数（历史包不得携带当前行业，与 :func:`build_limit_inputs` 的纪律一致）。
    第一行是观察记录（来源、观测时刻、覆盖率与可用性三态），其后逐码一行成员记录；
    映射为空时仍封存观察记录，让消费侧能区分「行业源不可用」与「旧包没有该数据集」。
    """
    from my_trader_pkg.intel.market_data_sync import FEED_COVERAGE_MIN

    universe = list(market.codes)
    mapping = dict(industry_by_code)
    if any(
        not isinstance(key, str) or not isinstance(value, str) or not value.strip()
        for key, value in mapping.items()
    ) or not set(mapping).issubset(universe):
        raise ValueError("申万一级行业归属非法或证券越界")
    ratio = len(mapping) / len(universe) if universe else 0.0
    sector_failures = dict(failed_sectors or {})
    status = (
        INDUSTRY_UNAVAILABLE
        if not mapping
        else INDUSTRY_PARTIAL
        if sector_failures or ratio < FEED_COVERAGE_MIN
        else INDUSTRY_AVAILABLE
    )
    observation = {
        "record_type": "observation",
        "biz_date": business_day.isoformat(),
        "industry_source": INDUSTRY_SOURCE,
        "taxonomy": "sw1",
        "industry_status": status,
        "source_observed_at": source_observed_at,
        "source_reference_sha256": market.evidence["input_sha256"],
        "expected_n": len(universe),
        "covered_n": len(mapping),
        "ratio": ratio,
        "minimum_ratio": FEED_COVERAGE_MIN,
        "failed_sectors": sector_failures,
        "failed_sector_n": len(sector_failures),
    }
    members = [
        {"record_type": "member", "symbol": symbol, "code": symbol.split(".")[0], "industry": name}
        for symbol, name in sorted(mapping.items())
    ]
    coverage = {
        key: observation[key]
        for key in ("expected_n", "covered_n", "ratio", "failed_sectors", "failed_sector_n")
    }
    return {
        INDUSTRY_DATASET: {
            "payload": [observation, *members],
            "coverage": {**coverage, "industry_status": status},
            "checks": {
                "fixed_source_identity_and_time": True,
                "members_within_official_universe": True,
                "industry_names_nonempty": True,
            },
            "latest_data_day": business_day.isoformat(),
            "source_observed_at": source_observed_at,
            "capability_evidence": {
                "capability": INDUSTRY_DATASET,
                "industry_source": INDUSTRY_SOURCE,
                "industry_status": status,
                "source_reference_sha256": market.evidence["input_sha256"],
                "source_observed_at": source_observed_at,
                "producer_run_id": market.evidence["producer_run_id"],
                **coverage,
            },
        }
    }


__all__ = [
    "INDUSTRY_DATASET",
    "build_industry_inputs",
    "build_limit_inputs",
    "sw1_industry_by_symbol",
]
