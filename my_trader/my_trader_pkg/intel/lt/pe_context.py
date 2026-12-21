"""lt 池输入上下文：PE 分位、包内日线峰值与回撤入参.

2026-11-29 ARC-02b：``_pe_context`` 从 :mod:`core_context` 抽出并增加输入包
分支；``run_lt_core`` 盘后批传入 ``MarketInputPack`` 时只读包内 ``stock_daily`` /
``financial``（与 #11527 的 ``read_pack_rows`` 共用同一 reference 摘要校验），
不触达行情 SDK；未传包时保留原 SDK 口径供实时腿/旧调用面使用。
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import logging
import math
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from my_trader_pkg.common.unknown import Unknown, is_unknown

logger = logging.getLogger("intel.lt.pe_context")


def _pack_day(value: Any) -> _dt.date:
    """把行情包内日期字段解析成日期；ISO 与 YYYYMMDD 两种在包内都出现过。"""
    if isinstance(value, _dt.datetime):
        return value.date()
    if isinstance(value, _dt.date):
        return value
    if value is None or not str(value).strip():
        raise ValueError("行情包日线必须带明确日期")
    text = str(value).strip()
    if len(text) == 8 and text.isdigit():
        return _dt.date(int(text[:4]), int(text[4:6]), int(text[6:]))
    return _dt.datetime.fromisoformat(text[:10]).date()


def _pack_cutoff(payload: Mapping[str, Any], biz_date: _dt.date) -> _dt.date:
    """包业务日与请求日取更早者：包内业务日是取数身份，请求日不得越到未来。"""
    raw = payload.get("business_day")
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return biz_date
    pack_day = _pack_day(raw)
    if pack_day == biz_date:
        return biz_date
    cutoff = min(pack_day, biz_date)
    logger.warning(
        "行情包业务日 %s 与请求日 %s 不一致，按 PIT 裁剪到 %s",
        pack_day.isoformat(),
        biz_date.isoformat(),
        cutoff.isoformat(),
    )
    return cutoff


def _record_peak_window(
    diagnostics: dict[str, Any] | None,
    available_bars: int,
    used_bars: int,
    limit: int,
) -> None:
    """显式记录峰值窗口可用根数与是否短窗，禁止静默用更短窗口。"""
    short = available_bars < limit
    if diagnostics is not None:
        diagnostics.update(
            {
                "peak_window_bars": available_bars,
                "peak_window_used_bars": used_bars,
                "peak_window_short": short,
                "peak_window_limit": limit,
            }
        )
    if short:
        logger.warning(
            "回撤复核峰值窗口不足: peak_window_bars=%d peak_window_short=True peak_window_limit=%d",
            available_bars,
            limit,
        )


# 深窗请求跨度：覆盖 ≥1100 个交易日，供峰值窗口与 3 年 PE 分位共同使用。
_DEEP_LOOKBACK_DAYS = 1700


def _read_deep_window_ref(capability: Mapping[str, Any]) -> dict[str, Any] | None:
    """读取 pack 声明的深窗引用；未声明返回 None，声明不可用即抛错（不静默回退）。

    ``deep_window_ref`` 由 ``intel.market_data.deep_window`` 在盘后封包时生产：
    reference 指向同 run 目录的小 JSON，内容记录全深快照身份、请求窗口与探针
    实测深度。声明存在但不可读/未达 READY 时**不得**退回 22 根 reference 冒充
    3 年窗口 —— 这是「包内深度不足必须 fail-closed」的入口级闸。
    """
    raw_ref = capability.get("deep_window_ref")
    if raw_ref is None:
        return None
    if not isinstance(raw_ref, Mapping):
        raise ValueError("stock_daily.deep_window_ref 无效")
    reference = raw_ref.get("reference")
    if not isinstance(reference, Mapping):
        raise ValueError("stock_daily.deep_window_ref.reference 缺失")
    path, digest = reference.get("path"), reference.get("sha256")
    if not isinstance(path, str) or not isinstance(digest, str) or not path or not digest:
        raise ValueError("stock_daily.deep_window_ref.reference 无效")
    raw = Path(path).read_bytes()
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError("stock_daily.deep_window_ref 摘要不符")
    evidence = json.loads(raw.decode("utf-8"))
    if not isinstance(evidence, Mapping):
        raise ValueError("stock_daily.deep_window_ref 内容不是对象")
    if evidence.get("status") != "READY":
        reason = str(evidence.get("reason") or evidence.get("status") or "未就绪")
        raise ValueError(f"stock_daily.deep_window_ref 未就绪: {reason}")
    depth = evidence.get("depth")
    declared = depth.get("available_trading_days") if isinstance(depth, Mapping) else None
    if not isinstance(declared, int) or declared <= 0:
        raise ValueError("stock_daily.deep_window_ref.depth 缺失")
    snapshot = evidence.get("snapshot_ref")
    if not isinstance(snapshot, Mapping):
        raise ValueError("stock_daily.deep_window_ref.snapshot_ref 缺失")
    snap_path, snap_digest = snapshot.get("path"), snapshot.get("sha256")
    if (
        not isinstance(snap_path, str)
        or not isinstance(snap_digest, str)
        or not snap_path
        or not snap_digest
    ):
        raise ValueError("stock_daily.deep_window_ref.snapshot_ref 无效")
    window = evidence.get("window")
    lookback = window.get("lookback_days") if isinstance(window, Mapping) else None
    if not isinstance(lookback, int) or lookback <= 0:
        lookback = _DEEP_LOOKBACK_DAYS
    return {
        "path": snap_path,
        "sha256": snap_digest,
        "lookback_days": lookback,
        "declared_depth": declared,
    }


def _deep_bars(
    path: str,
    digest: str,
    cutoff: _dt.date,
    codes: list[str],
    lookback_days: int,
) -> dict[str, list[tuple[_dt.date, float]]]:
    """按快照身份读取深窗收盘序列；只请求 close 列（实测可显著降低扫描成本）。"""
    from my_trader_pkg.intel.lakehouse_market import LakehouseMarket

    market = LakehouseMarket(path, digest, today=cutoff)
    start = cutoff - _dt.timedelta(days=lookback_days)
    frames = market.get_market_data_ex(
        ["close"],
        _xt_symbols(codes),
        start_time=start.isoformat(),
        end_time=cutoff.isoformat(),
        fill_data=False,
    )
    bars: dict[str, list[tuple[_dt.date, float]]] = {}
    for symbol, frame in frames.items():
        values = _frame_bars(frame, cutoff)
        if values:
            bars[str(symbol).split(".")[0]] = values
    return bars


def _pack_price_bars(
    payload: Mapping[str, Any],
    biz_date: _dt.date,
    codes: list[str],
    diagnostics: dict[str, Any] | None = None,
) -> tuple[dict[str, list[tuple[_dt.date, float]]], bool, _dt.date, int | None]:
    """读取包日线深窗：优先 ``deep_window_ref``，其次旧 ``daily_snapshot_ref``，最后 reference 行。

    返回 ``(按裸码分组的升序日线, 是否使用快照引用, 业务日裁剪点, 声明的深窗交易日数)``。
    生产包 ``deep_window_ref`` 在封包时已用探针核验 ≥1100 个交易日；旧包只有
    ``daily_snapshot_ref`` 时按实际读取的并集交易日核验（不再因 ``deep=True`` 跳过）。
    """
    from my_trader_pkg.intel.market_data import validate_provider_binding
    from my_trader_pkg.intel.universe_pack_adapter import read_pack_rows

    datasets = payload.get("datasets")
    item = datasets.get("stock_daily") if isinstance(datasets, Mapping) else None
    if not isinstance(item, Mapping):
        raise ValueError("行情包缺少 stock_daily")
    validate_provider_binding(item)
    cutoff = _pack_cutoff(payload, biz_date)
    capability = item.get("capability_evidence")
    capability = capability if isinstance(capability, Mapping) else {}
    deep_ref = _read_deep_window_ref(capability)
    bars: dict[str, list[tuple[_dt.date, float]]] = {}
    if deep_ref is not None:
        bars = _deep_bars(
            deep_ref["path"],
            deep_ref["sha256"],
            cutoff,
            codes,
            int(deep_ref["lookback_days"]),
        )
        available = {day for values in bars.values() for day, _close in values}
        from my_trader_pkg.intel.lt.factors import _PCTILE_3Y_MIN_BARS

        if payload.get("purpose") != "test" and len(available) < _PCTILE_3Y_MIN_BARS:
            raise ValueError(
                f"深窗内容不足: 声明 {deep_ref['declared_depth']} 个交易日，"
                f"实际读取仅 {len(available)} < {_PCTILE_3Y_MIN_BARS}"
            )
        if diagnostics is not None:
            diagnostics["price_source"] = "deep_window_ref"
            diagnostics["price_lookback_start"] = (
                cutoff - _dt.timedelta(days=int(deep_ref["lookback_days"]))
            ).isoformat()
            diagnostics["deep_window_declared_days"] = int(deep_ref["declared_depth"])
        return bars, True, cutoff, int(deep_ref["declared_depth"])

    ref = capability.get("daily_snapshot_ref")
    if isinstance(ref, Mapping):
        path, digest = ref.get("path"), ref.get("sha256")
        if not isinstance(path, str) or not isinstance(digest, str) or not path or not digest:
            raise ValueError("stock_daily.daily_snapshot_ref 无效")
        bars = _deep_bars(path, digest, cutoff, codes, _DEEP_LOOKBACK_DAYS)
        if diagnostics is not None:
            diagnostics["price_source"] = "daily_snapshot_ref"
            diagnostics["price_lookback_start"] = (
                cutoff - _dt.timedelta(days=_DEEP_LOOKBACK_DAYS)
            ).isoformat()
        return bars, True, cutoff, None

    rows = read_pack_rows(payload, "stock_daily")
    for row in rows:
        symbol = str(row.get("symbol") or row.get("code") or "").strip()
        if not symbol:
            continue
        day = _pack_day(
            row.get("date") or row.get("trade_date") or row.get("day") or row.get("datetime")
        )
        if day > cutoff:
            continue
        raw_close = row.get("close")
        if raw_close is None:
            continue
        try:
            close = float(raw_close)
        except (TypeError, ValueError):
            logger.debug("行情包跳过脏收盘价: symbol=%r close=%r", symbol, raw_close)
            continue
        if math.isfinite(close) and close > 0:
            bars.setdefault(symbol.split(".")[0], []).append((day, close))
    for values in bars.values():
        values.sort()
    if diagnostics is not None:
        diagnostics["price_source"] = "pack_reference"
    return bars, False, cutoff, None


def _shallow_pack_failure(
    payload: Mapping[str, Any],
    available_days: list[_dt.date],
    declared_depth: int | None,
    *,
    action: str,
) -> str | None:
    """包级深窗 fail-closed：短窗（含声明的深窗不可用）拒绝冒充 3 年窗口。

    ``declared_depth`` 来自 ``deep_window_ref`` 的探针实测：声明 ≥1100 即视为
    包级深窗达标（逐票新上市/停牌仍按各自根数诚实置 None）。旧包/历史包没有
    声明时按本次实际读取的并集交易日判定，门槛仍为 ``_PCTILE_3Y_MIN_BARS``。
    """
    if payload.get("purpose") == "test":
        return None
    from my_trader_pkg.intel.lt.factors import _PCTILE_3Y_MIN_BARS

    depth = declared_depth if declared_depth is not None else len(available_days)
    if depth >= _PCTILE_3Y_MIN_BARS:
        return None
    return (
        f"{action}深窗不足: 包级日线仅 {depth} 个交易日 < {_PCTILE_3Y_MIN_BARS}"
        f"（实际并集 {len(available_days)}）；拒绝以短窗冒充 3 年窗口"
    )


def _frame_bars(frame: Any, cutoff: _dt.date) -> list[tuple[_dt.date, float]]:
    """pandas 日线帧 → 升序 (日期, 收盘)；业务日以后与非法值一律丢弃。"""
    if frame is None or getattr(frame, "empty", True):
        return []
    try:
        closes = frame["close"].tolist()
    except (KeyError, TypeError, AttributeError):
        logger.debug("日线帧缺少 close 列，改用属性访问")
        close_attr = getattr(frame, "close", None)
        if close_attr is None:
            return []
        closes = close_attr.tolist()
    out: list[tuple[_dt.date, float]] = []
    for stamp, raw in zip(frame.index, closes, strict=False):
        try:
            day = _pack_day(stamp)
        except ValueError:
            logger.debug("行情包日线日期非法，跳过: %r", stamp)
            continue
        if day > cutoff:
            continue
        try:
            close = float(raw)
        except (TypeError, ValueError):
            logger.debug("行情包跳过非数值收盘价: %r", raw)
            continue
        if math.isfinite(close) and close > 0:
            out.append((day, close))
    out.sort()
    return out


def _xt_symbols(codes: list[str]) -> list[str]:
    """裸码 → 交易所后缀符号；无法路由的代码不进入深窗请求。"""
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

    out: list[str] = []
    for code in codes:
        try:
            symbol = route_plain_to_xt_symbol(code)
        except Exception:
            symbol = ""
        if symbol and symbol not in out:
            out.append(symbol)
    return out


def _position_peaks_from_pack(
    codes: list[str],
    biz_date: _dt.date,
    pack: Any,
    diagnostics: dict[str, Any] | None = None,
) -> dict[str, float | None] | Unknown:
    """从有日期和身份的输入包取深窗日线，按业务日与窗口裁剪后逐码取收盘峰值。"""
    from my_trader_pkg.intel.lt.factors import PRICE_LOOKBACK_DAYS

    payload = getattr(pack, "payload", pack)
    if not isinstance(payload, Mapping):
        return Unknown("行情包 payload 不可读")
    try:
        bars, _snapshot, _cutoff, declared_depth = _pack_price_bars(
            payload, biz_date, codes, diagnostics
        )
    except Exception as exc:
        logger.warning("回撤复核价格序列取数失败（记 unknown）: %s", str(exc)[:120])
        return Unknown(f"价格序列取数失败: {exc}")

    available_days = sorted({day for values in bars.values() for day, _close in values})
    shallow = _shallow_pack_failure(payload, available_days, declared_depth, action="回撤峰值")
    if shallow is not None:
        logger.warning("%s", shallow)
        return Unknown(shallow)

    used_days = available_days[-PRICE_LOOKBACK_DAYS:]
    _record_peak_window(diagnostics, len(available_days), len(used_days), PRICE_LOOKBACK_DAYS)
    window_start = used_days[0] if used_days else None
    out: dict[str, float | None] = {}
    for code in codes:
        values = [
            close
            for day, close in (bars.get(code) or [])
            if window_start is None or day >= window_start
        ]
        out[code] = max(values) if values else None
    return out


def _lt_position_peaks(
    codes: list[str],
    biz_date: _dt.date,
    *,
    market_input_pack: Any = None,
    diagnostics: dict[str, Any] | None = None,
) -> dict[str, float | None] | Unknown:
    """个股价格序列窗口峰值 (回撤复核个股触发判据).

    传入 ``market_input_pack`` 时只从有日期与身份的包内日线取价，并按包业务日
    与请求日的更早者裁剪，再按包内可用交易日倒排取至多 ``PRICE_LOOKBACK_DAYS``
    根（与原 3 年窗口同量级）；窗口不足时通过 ``diagnostics`` 与告警显式记录
    ``peak_window_short=True``，不静默使用短窗。盘后/历史路径不再触达行情 SDK；
    未传包时保留既有的 ``route_plain_to_xt_symbol + load_price_series`` 口径供
    实时腿/旧调用面使用。批量取数失败 → ``Unknown`` (读取失败不得折叠成逐码
    None); 单票无序列 → ``None`` (确定缺失)。
    """
    if not codes:
        return {}
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

    syms: list[str] = []
    symbols: dict[str, str] = {}
    for c in codes:
        try:
            sym = route_plain_to_xt_symbol(c)
        except Exception:
            sym = ""
        if sym:
            syms.append(sym)
            symbols[c] = sym
    if not syms:
        # 全部代码无法路由到行情符号 = 数据不可知，不能报「确定无峰值」。
        return Unknown("无可路由的行情符号")
    if market_input_pack is not None:
        return _position_peaks_from_pack(codes, biz_date, market_input_pack, diagnostics)
    from my_trader_pkg.intel.lt.factors import load_price_series

    try:
        closes = load_price_series(syms, as_of=biz_date) or {}
    except Exception as e:
        logger.warning("回撤复核价格序列取数失败（记 unknown）: %s", str(e)[:120])
        return Unknown(f"价格序列取数失败: {e}")
    out: dict[str, float | None] = {}
    for c in codes:
        cl = [float(v) for v in (closes.get(c) or []) if v is not None and float(v) > 0]
        out[c] = max(cl) if cl else None
    return out


def _drawdown_positions(
    codes: list[str],
    price_by_code: dict[str, float | None],
    peaks: dict[str, float | None] | Unknown,
) -> list[dict[str, Any]]:
    """峰值三态 → ``drawdown_review`` 入参：``Unknown`` 原样透传（带原因）。

    批量峰值取数失败时不得 ``.get()`` 逐码折叠成 None，否则消费方会把
    「读失败」显示成「确定无峰值」；让 ``drawdown_review`` 按 unknown 记账。
    """
    if is_unknown(peaks):
        return [{"code": c, "price": price_by_code.get(c), "peak_price": peaks} for c in codes]
    return [{"code": c, "price": price_by_code.get(c), "peak_price": peaks.get(c)} for c in codes]


def _financial_history_from_pack(
    payload: Mapping[str, Any],
    cutoff: _dt.date,
    biz_date: _dt.date,
    diagnostics: dict[str, Any] | None = None,
) -> dict[str, list[dict[str, Any]]] | Unknown:
    """从包内 ``financial`` 取每只股票自披露日升序的季度行；缺席按滞后补件口径。"""
    from my_trader_pkg.intel.lt.factors import days_in_years
    from my_trader_pkg.intel.market_data import validate_provider_binding
    from my_trader_pkg.intel.universe_pack_adapter import read_pack_rows

    datasets = payload.get("datasets")
    item = datasets.get("financial") if isinstance(datasets, Mapping) else None
    rows: list[dict[str, Any]] = []
    if isinstance(item, Mapping):
        try:
            validate_provider_binding(item)
            rows = read_pack_rows(payload, "financial")
        except Exception as exc:
            logger.warning("PE 上限上下文财务取数失败（记 unknown）: %s", str(exc)[:120])
            return Unknown(f"PE 上下文财务取数失败: {exc}")
    else:
        # 与 lt_scan 文件装载器同口径：当日 financial 缺席时只沿用上限内已封存补件。
        from my_trader_pkg.intel.market_data.financial_lag import (
            FinancialLagExceeded,
            resolve_lagged_financial,
        )

        try:
            lagged = resolve_lagged_financial(cutoff, pool_business_day=biz_date)
        except FinancialLagExceeded as exc:
            logger.warning("PE 上限上下文财务缺失（记 unknown）: %s", str(exc)[:120])
            return Unknown(f"PE 上下文财务输入缺失: {exc}")
        rows = lagged.rows
        if diagnostics is not None:
            diagnostics.update(dict(lagged.evidence))

    start = cutoff - _dt.timedelta(days=days_in_years(4))
    out: dict[str, list[dict[str, Any]]] = {}
    for item_row in rows:
        if not isinstance(item_row, Mapping):
            continue
        symbol = str(item_row.get("symbol") or item_row.get("code") or "").strip()
        if not symbol:
            continue
        history = item_row.get("history")
        if isinstance(history, list):
            entries = history
        elif item_row.get("ann_time") is not None:
            entries = [item_row]
        else:
            continue
        kept: list[dict[str, Any]] = []
        for row in entries:
            if not isinstance(row, Mapping):
                continue
            try:
                ann_day = _pack_day(row.get("ann_time"))
            except ValueError:
                logger.debug(
                    "PE 上限上下文跳过非法披露日: symbol=%r ann_time=%r",
                    symbol,
                    row.get("ann_time"),
                )
                continue
            if start <= ann_day <= cutoff:
                kept.append(dict(row))
        if not kept:
            continue
        kept.sort(key=lambda r: (str(r.get("ann_time") or ""), str(r.get("timetag") or "")))
        out[symbol.split(".")[0]] = kept
    return out


def _pe_entry(
    closes: list[float],
    eps: float | None,
    min_bars: int,
    percentile_value: Any,
) -> dict[str, float | None]:
    """单票 PE 分位条目：窗口不足只给现价 PE，不伪造 3 年分位。"""
    cl = [float(c) for c in closes if c is not None and float(c) > 0]
    if not cl or not eps or eps <= 0:
        return {"pe": None, "own_pe_p80": None, "own_pe_p10": None, "close": None}
    if len(cl) < min_bars:
        return {
            "pe": round(cl[-1] / eps, 4),
            "own_pe_p80": None,
            "own_pe_p10": None,
            "close": round(cl[-1], 4),
        }
    pe_series = [c / eps for c in cl]
    return {
        "pe": round(cl[-1] / eps, 4),
        "own_pe_p80": percentile_value(pe_series, 80.0),
        "own_pe_p10": percentile_value(pe_series, 10.0),
        "close": round(cl[-1], 4),
    }


def _pe_context_from_pack(
    codes: list[str],
    biz_date: _dt.date,
    pack: Any,
    diagnostics: dict[str, Any] | None = None,
) -> dict[str, dict[str, float | None]] | Unknown:
    """只读包内深窗日线与财务构造 PE 上下文；任何取数失败返回 ``Unknown``。"""
    from my_trader_pkg.intel.lt.factors import (
        _PCTILE_3Y_MIN_BARS,
        PRICE_LOOKBACK_DAYS,
        financial_factors,
    )
    from my_trader_pkg.intel.lt.scoring import pe_percentile_value

    payload = getattr(pack, "payload", pack)
    if not isinstance(payload, Mapping):
        return Unknown("行情包 payload 不可读")
    try:
        bars, _snapshot, cutoff, declared_depth = _pack_price_bars(
            payload, biz_date, codes, diagnostics
        )
    except Exception as exc:
        logger.warning("PE 上限上下文日线取数失败（记 unknown）: %s", str(exc)[:120])
        return Unknown(f"PE 上下文日线取数失败: {exc}")

    available_days = sorted({day for values in bars.values() for day, _close in values})
    shallow = _shallow_pack_failure(payload, available_days, declared_depth, action="PE 上下文")
    if shallow is not None:
        logger.warning("%s", shallow)
        return Unknown(shallow)

    pe_start = cutoff - _dt.timedelta(days=PRICE_LOOKBACK_DAYS)
    window_days = [day for day in available_days if day >= pe_start]
    short = len(window_days) < _PCTILE_3Y_MIN_BARS
    if diagnostics is not None:
        diagnostics.update(
            {
                "pe_window_bars": len(window_days),
                "pe_window_start": pe_start.isoformat(),
                "pe_window_short": short,
                "pe_window_limit": _PCTILE_3Y_MIN_BARS,
            }
        )

    financial = _financial_history_from_pack(payload, cutoff, biz_date, diagnostics)
    if is_unknown(financial):
        return financial

    out: dict[str, dict[str, float | None]] = {}
    for code in codes:
        closes = [close for day, close in (bars.get(code) or []) if day >= pe_start]
        eps = financial_factors(financial.get(code) or []).get("eps")
        out[code] = _pe_entry(closes, eps, _PCTILE_3Y_MIN_BARS, pe_percentile_value)
        if diagnostics is not None and len(closes) < _PCTILE_3Y_MIN_BARS:
            diagnostics.setdefault("pe_short_codes", []).append(code)
    return out


def _pe_context(
    cfg: Any,
    codes: list[str],
    biz_date: _dt.date,
    *,
    market_input_pack: Any = None,
    diagnostics: dict[str, Any] | None = None,
) -> dict[str, dict[str, float | None]] | Unknown:
    """目标 PE 上限所需的**真实数据面输入** (SPEC §6.3 / REQ-L-029).

    ``own_pe_p80``/``own_pe_p10`` = 自身 3 年 PE 分位 (PE 序列 = 历史收盘 ÷ 最新
    已披露全年口径 EPS —— 一致预期未接入 (§14-4), 该序列是**价格驱动的相对分位代理**,
    报告里显式标 ``pe_series_proxy``, 不冒充「盈利预测分位」)。
    ``pe`` = 当日 PE (供行业可比中位数用)。

    传入 ``market_input_pack`` 时只读包内日线与财务（SDK 零调用）；未传包时保留
    既有 SDK 口径供实时腿/旧调用面使用。字段缺失允许人工 PE 回退; 采集失败没有新的
    估值结论, 返回 ``Unknown`` 由调用侧保留旧池, 不把取数失败折叠成空结论。
    """
    if not codes:
        return {}
    if market_input_pack is not None:
        return _pe_context_from_pack(codes, biz_date, market_input_pack, diagnostics)
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
    from my_trader_pkg.intel.lt.factors import (
        _PCTILE_3Y_MIN_BARS,
        financial_factors,
        load_financial_history,
        load_price_series,
    )
    from my_trader_pkg.intel.lt.scoring import pe_percentile_value

    out: dict[str, dict[str, float | None]] = {}
    syms: list[str] = []
    for c in codes:
        try:
            sym = route_plain_to_xt_symbol(c)
        except Exception:
            sym = ""
        if sym:
            syms.append(sym)
    if not syms:
        return out
    try:
        closes = load_price_series(syms, as_of=biz_date, raise_on_error=True) or {}
        fins = load_financial_history(syms, as_of=biz_date, raise_on_error=True) or {}
    except Exception as e:
        # 字段缺失允许人工 PE 回退；采集失败没有新的估值结论，必须保留旧池。
        logger.warning("PE 上限上下文取数失败，保留旧结论: %s", str(e)[:120])
        return Unknown(str(e))
    for code in codes:
        # 全年口径 EPS (TTM/年化, LM-03): 累计 EPS 会让一季报季 PE 虚高约 4 倍
        eps = financial_factors(fins.get(code) or []).get("eps")
        out[code] = _pe_entry(closes.get(code) or [], eps, _PCTILE_3Y_MIN_BARS, pe_percentile_value)
    return out


__all__ = [
    "_drawdown_positions",
    "_lt_position_peaks",
    "_pe_context",
]
