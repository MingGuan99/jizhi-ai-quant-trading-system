"""中线池启动信号引擎与催化剂日历日批 (SPEC 20260908 §3.3/§7.2/§7.3, P3).

五类启动信号 (§7.2 修订后受控枚举; upgrade/holder_shrink 因数据源不接入已删,
§14-4 裁决):
- ``breakout_52w``: 现价创 52 周收盘新高且昨日非新高 (首次突破才落信号, 防重复);
- ``rps_cross``: 250 日 RPS 上穿 87 (昨日 <87 且今日 ≥87);
- ``earnings_accel``: np_accel=True 且最近披露日落在近 5 个交易日内 (新财报触发);
- ``pead_confirm``: pead 代理 abnormal3 > 0 且最近披露日落在近 5 个交易日内;
- ``lhb_institution``: 龙虎榜不换手机构专用净买入近 1 个交易日有新值且 > 0
  (席位表缺失时该信号恒不产出, 诚实降级).

催化剂日历接线 (§6.1 催化维 20 分): catalyst_mapper E1/E2/E3 三级证据 →
``catalyst_evidence_index`` 产出 {code: {"E1"/"E2"/"E3": 0-1}} (仅含任一通道
>0 的候选)，供 ``mt.scoring.score_catalyst`` 从基线 0.5 切到真实证据。
无事件才使用基线，证据读取失败沿受控错误路径返回。

口径注: 信号候选域 = mt 漏斗内候选 (watch/scan/core 池条目 ∪ 最近一期
mt_scores), 非全市场; rps_cross 的截面分位在候选域内计算 (每周 mt_scan 全市场
口径为权威, 本批为日频代理, 已在 payload 注明 cross_section_scope). 行情/财务
加载复用 ``mt.factors`` 与 ``lt.factors`` 权威实现, 禁止重写.
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
from typing import TYPE_CHECKING, Any, Protocol

from my_trader_pkg.common.atomic_io import atomic_write_file, atomic_write_json
from my_trader_pkg.common.audit import exclusive_file_lock
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.market.trading_session import previous_trading_day

if TYPE_CHECKING:
    from pathlib import Path

    from my_trader_pkg.intel.market_data import MarketInputPack

logger = logging.getLogger("intel.mt.catalyst")

# 五类启动信号受控枚举 (SPEC §7.2 修订, 新增值走 schema 评审)
SIGNAL_BREAKOUT = "breakout_52w"
SIGNAL_RPS_CROSS = "rps_cross"
SIGNAL_EARNINGS_ACCEL = "earnings_accel"
SIGNAL_PEAD_CONFIRM = "pead_confirm"
SIGNAL_LHB_INST = "lhb_institution"
SIGNAL_TYPES = (
    SIGNAL_BREAKOUT,
    SIGNAL_RPS_CROSS,
    SIGNAL_EARNINGS_ACCEL,
    SIGNAL_PEAD_CONFIRM,
    SIGNAL_LHB_INST,
)

# 信号判定阈值 (§7.2 口径; strength 归一系数为标定域初值 §10.3)
_RPS_CROSS = 87.0
_ANN_WITHIN_DAYS = 5  # 最近披露日落在近 5 个交易日内
_BREAKOUT_FULL_STRENGTH_PCT = 0.05  # 超出前高 5% 满档
_EARN_ACCEL_FULL_NP_YOY = 0.50  # 单季净利同比 ≥50% 满档
_PEAD_FULL_ABNORMAL3 = 0.15  # 公告后 3 日超额 ≥15% 满档
_LHB_FULL_NET_WAN = 30000.0  # 机构净买 3 亿满档 (与 score_flow 同口径)


class CatalystEvidenceUnavailable(OSError):
    """催化证据读取失败，不能据此替换当日结果。"""


def _ann_within_trading_days(ann_date: str, biz_date: _dt.date, n: int) -> bool:
    """披露日 (YYYYMMDD) 是否落在 biz_date 之前 n 个交易日内 (含当日).

    用 previous_trading_day 回数 n 次 (市场日口径, 跳周末/节假日); 披露日
    晚于 biz_date (前视) 一律 False. 解析失败 → False (诚实不产出).
    """
    try:
        ann = _dt.date(int(ann_date[:4]), int(ann_date[4:6]), int(ann_date[6:8]))
    except (ValueError, IndexError):
        return False
    if ann > biz_date:
        return False
    floor = biz_date
    for _ in range(n):
        floor = previous_trading_day(floor)
    return ann >= floor


def lhb_recent_rows(
    st: Any, code: str, biz_date: _dt.date, days: int = 5
) -> list[dict[str, Any]] | None:
    """近 days 个交易日席位行 → IntelStore.lhb_recent_rows (架构收敛 C-15, 2026-09-13).

    原白盒直连 (st 私有连接) 探测迁入 store 公开访问器 (单一权威); 本函数保留旧
    签名 (调用方/测试不迁移), 仅作兼容转发. 非 store 对象 (None/fake) → None.
    """
    if st is None:
        return None
    try:
        return st.lhb_recent_rows(code, biz_date, days=days)
    except AttributeError:
        return None


def _lhb_fresh_inst_net(st: Any, code: str, biz_date: _dt.date) -> float | None:
    """龙虎榜不换手机构专用净买入「近 1 个交易日有新值」探针 (万元).

    口径 (§7.2): 席位表内该 code 的机构行最新席位日 ≥ biz_date 前 1 个交易日
    → 记净买合计; 席位表缺失/无机构行/最新席位日过旧 → None (诚实降级,
    信号不产出)。**单位**: lhb_seats.net_amt 落库为元, 此处 /1e4 归一为万元
    (2026-09-14, 与 mt.factors.lhb_inst_net_buy 同款纪律)。
    """
    from my_trader_pkg.intel.mt.factors import _INST_SEAT_MARKS

    rows = lhb_recent_rows(st, code, biz_date, days=1)
    if rows is None:
        return None
    floor = previous_trading_day(biz_date).isoformat()
    total = 0.0
    has_inst = False
    for r in rows:
        seat = str(r.get("seat_name") or "")
        if any(mark in seat for mark in _INST_SEAT_MARKS):
            has_inst = True
            if str(r.get("biz_date")) >= floor:
                total += float(r.get("net_amt") or 0.0) / 1e4  # 元 → 万元 (落库元纪律)
    if not has_inst or total <= 0:
        return None
    return round(total, 4)


class _SignalDataSource(Protocol):
    """信号批的日线与财务读端：封存文件输入或现有行情装载器。"""

    def load_price_series_meta(self, symbols: list[str], *, as_of: _dt.date) -> dict[str, Any]: ...

    def load_financial_history(self, symbols: list[str], *, as_of: _dt.date) -> dict[str, Any]: ...


class _SignalDataUnavailable(OSError):
    """现有装载器读取财务失败，不能据此替换当日结果。"""


class _LiveSignalSource:
    """未给封存包时复用 ``lt.factors`` 现有装载器，并保留每码真实末根日期。

    ``load_price_series_meta`` 以 ``fill_data=False`` 取数，``last_date`` 为真实末根
    日期，消费侧据此剔除末根早于业务日的陈旧序列。财务读取失败显式抛出，
    避免同日替换把读取失败当成无信号。
    """

    def load_price_series_meta(self, symbols: list[str], *, as_of: _dt.date) -> dict[str, Any]:
        from my_trader_pkg.intel.lt.factors import load_price_series_meta

        return load_price_series_meta(symbols, as_of=as_of)

    def load_financial_history(self, symbols: list[str], *, as_of: _dt.date) -> dict[str, Any]:
        from my_trader_pkg.intel.lt.factors import load_financial_history

        try:
            return load_financial_history(symbols, as_of=as_of, raise_on_error=True)
        except Exception as exc:
            raise _SignalDataUnavailable(f"财务历史读取失败: {exc}") from exc


def _default_signal_data(
    codes: list[str], *, as_of: _dt.date, data_source: _SignalDataSource
) -> dict[str, Any]:
    """从封存文件输入或现有装载器读取日线、财务及市场基准（均带真实末根日期）。"""
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
    from my_trader_pkg.intel.mt.pools import _pead_bar_dates

    sym_by_code: dict[str, str] = {}
    for c in codes:
        try:
            sym = route_plain_to_xt_symbol(c)
        except Exception:
            sym = ""
        if sym:
            sym_by_code[c] = sym
    price_meta: dict[str, Any] = {}
    hist_map: dict[str, list[dict[str, Any]]] = {}
    if sym_by_code:
        syms = list(sym_by_code.values())
        price_meta = data_source.load_price_series_meta(syms, as_of=as_of)
        hist_map = data_source.load_financial_history(syms, as_of=as_of)
    market = data_source.load_price_series_meta(["000300.SH"], as_of=as_of).get("000300") or {}
    market_closes = (
        market.get("closes") if market.get("last_date") == as_of.strftime("%Y%m%d") else []
    )
    return {
        "closes": {code: meta.get("closes") or [] for code, meta in price_meta.items()},
        "price_last_dates": {code: meta.get("last_date") for code, meta in price_meta.items()},
        "price_bar_dates": {
            code: _pead_bar_dates(meta, as_of) for code, meta in price_meta.items()
        },
        "hist": hist_map,
        "market_closes": market_closes or [],
        "market_bar_dates": _pead_bar_dates(market, as_of),
        "codes": codes,
    }


def _current_closes(data: dict[str, Any], biz_date: _dt.date) -> dict[str, list[float]]:
    closes_map: dict[str, list[float]] = data.get("closes") or {}
    price_last_dates = data.get("price_last_dates")
    if price_last_dates is None:
        # 保留显式注入的合成数据契约。封存输入始终携带真实末根日期。
        return {code: closes for code, closes in closes_map.items() if closes}
    expected_day = biz_date.strftime("%Y%m%d")
    return {
        code: closes
        for code, closes in closes_map.items()
        if closes and price_last_dates.get(code) == expected_day
    }


def _candidate_codes(st: Any) -> list[str]:
    """信号候选域: mt_pool_entries 活跃条目 (watch/scan/core) ∪ 最近一期
    mt_scores 代码 (去重升序). 无任何候选 → [] (诚实空跑)."""
    codes: set[str] = set()
    for layer in ("scan", "watch", "core"):
        for e in st.mt_pool_entries(layer=layer, active_only=True):
            codes.add(str(e["code"]))
    dates = st.mt_score_dates(limit=1)
    if dates:
        for row in st.mt_scores_rows(dates[-1]):
            codes.add(str(row["code"]))
    return sorted(codes)


def compute_mt_signals(
    cfg: Any,
    st: Any,
    biz_date: _dt.date,
    *,
    data: dict[str, Any] | None = None,
    codes: list[str] | None = None,
    data_source: _SignalDataSource | None = None,
) -> list[dict[str, Any]]:
    """五类启动信号引擎 (确定性纯机械, SPEC §7.2): 输入行情/财务数据 →
    [{biz_date, code, signal_type, strength, payload}] 待落 mt_signals.

    data=None 时从 ``data_source`` 装载，未给时用现有装载器；测试可注入合成数据。
    不可得 → 不产出该信号 (诚实); 强度 0-1 归一 (标定域初值 §10.3).
    """
    from my_trader_pkg.intel.mt import factors as mtf

    if data is None:
        code_list = codes or _candidate_codes(st)
        data = _default_signal_data(
            code_list, as_of=biz_date, data_source=data_source or _LiveSignalSource()
        )
    closes_map = _current_closes(data, biz_date)
    hist_map: dict[str, list[dict[str, Any]]] = data.get("hist") or {}
    market_closes: list[float] = data.get("market_closes") or []
    price_bar_dates = data.get("price_bar_dates")
    market_bar_dates = data.get("market_bar_dates")
    code_list = codes or sorted(closes_map)

    today_rps = mtf.rps_250(code_list, closes_map)
    yest_closes = {c: v[:-1] for c, v in closes_map.items()}
    yest_rps = mtf.rps_250(code_list, yest_closes)

    signals: list[dict[str, Any]] = []
    for code in code_list:
        closes = closes_map.get(code) or []
        if not closes:
            continue
        rows = hist_map.get(code) or []
        fin = mtf.financial_factors(rows)
        ann_date = mtf.latest_ann_date(rows)
        ann_fresh = ann_date is not None and _ann_within_trading_days(
            ann_date, biz_date, _ANN_WITHIN_DAYS
        )

        # 1) breakout_52w: 首次创 52 周收盘新高 (昨日非新高防重复)
        if mtf.new_high_12m(closes) is True and mtf.new_high_12m(closes[:-1]) is False:
            prior_high = max(closes[-251:-1])
            if math.isfinite(prior_high) and prior_high > 0:
                strength = round(
                    min(
                        1.0, max(0.0, (closes[-1] / prior_high - 1.0) / _BREAKOUT_FULL_STRENGTH_PCT)
                    ),
                    4,
                )
                signals.append(
                    {
                        "biz_date": biz_date.isoformat(),
                        "code": code,
                        "signal_type": SIGNAL_BREAKOUT,
                        "strength": strength,
                        "payload": {
                            "close": closes[-1],
                            "prior_high_250d": prior_high,
                            "excess_pct": round((closes[-1] / prior_high - 1.0) * 100.0, 4),
                        },
                    }
                )

        # 2) rps_cross: 250 日 RPS 上穿 87 (候选域截面口径, 见模块 docstring)
        rps_now = today_rps.get(code)
        rps_prev = yest_rps.get(code)
        if rps_now is not None and rps_prev is not None and rps_prev < _RPS_CROSS <= rps_now:
            strength = round(min(1.0, max(0.0, (rps_now - _RPS_CROSS) / (100.0 - _RPS_CROSS))), 4)
            signals.append(
                {
                    "biz_date": biz_date.isoformat(),
                    "code": code,
                    "signal_type": SIGNAL_RPS_CROSS,
                    "strength": strength,
                    "payload": {
                        "rps_250_today": rps_now,
                        "rps_250_prev": rps_prev,
                        "cross_section_scope": "candidates",
                    },
                }
            )

        # 3) earnings_accel: 新财报触发加速 (np_accel + 披露日近 5 个交易日内)
        if fin.get("np_accel") is True and ann_fresh:
            np_yoy = fin.get("np_yoy")
            base = float(np_yoy) if np_yoy is not None else 0.0
            strength = round(min(1.0, max(0.0, base) / _EARN_ACCEL_FULL_NP_YOY), 4)
            signals.append(
                {
                    "biz_date": biz_date.isoformat(),
                    "code": code,
                    "signal_type": SIGNAL_EARNINGS_ACCEL,
                    "strength": strength,
                    "payload": {"ann_date": ann_date, "np_yoy": np_yoy, "np_accel": True},
                }
            )

        # 4) pead_confirm: 公告后 3 日超额为正 + 披露日近 5 个交易日内
        bar_dates = price_bar_dates.get(code) if price_bar_dates is not None else None
        if ann_fresh and (price_bar_dates is None or bar_dates):
            benchmark = market_closes if bar_dates == market_bar_dates else None
            pead = mtf.pead_proxy(
                closes, ann_date, market_closes=benchmark, bar_dates=bar_dates, as_of=biz_date
            )
            abnormal3 = (pead or {}).get("abnormal3")
            if abnormal3 is not None and abnormal3 > 0:
                strength = round(min(1.0, max(0.0, abnormal3 / _PEAD_FULL_ABNORMAL3)), 4)
                signals.append(
                    {
                        "biz_date": biz_date.isoformat(),
                        "code": code,
                        "signal_type": SIGNAL_PEAD_CONFIRM,
                        "strength": strength,
                        "payload": {"ann_date": ann_date, "pead": pead},
                    }
                )

        # 5) lhb_institution: 机构席位近 1 个交易日有新净买 (席位表缺失恒不产出)
        lhb_net = _lhb_fresh_inst_net(st, code, biz_date)
        if lhb_net is not None and lhb_net > 0:
            strength = round(min(1.0, max(0.0, lhb_net / _LHB_FULL_NET_WAN)), 4)
            signals.append(
                {
                    "biz_date": biz_date.isoformat(),
                    "code": code,
                    "signal_type": SIGNAL_LHB_INST,
                    "strength": strength,
                    "payload": {"inst_net_buy_wan": lhb_net, "window": "1_trading_day"},
                }
            )
    return signals


def catalyst_evidence_index(
    cfg: Any,
    st: Any,
    codes: list[str],
    biz_date: _dt.date,
    *,
    e3_members: list[tuple[str, str, str]] | None = None,
    raise_on_error: bool = False,
) -> dict[str, dict[str, float]]:
    """催化剂日历 E1/E2/E3 三级证据索引 (§6.1 催化维接线, catalyst_mapper 权威).

    - E1 (1.0): 窗口 documents 利好命中 (单一权威源 auction_rank._window_docs,
      与 call_auction_pool 同款别名引用, 禁复制实现);
    - E2 (0.2-0.9): e2_score_many 文本重检 (entity_dict.EntityDict 词典单一权威);
    - E3 (0.5): e3_score_many 题材联动.
    返回每个有证据候选的 E1/E2/E3 分数。成功读取且无事件时返回空字典。
    中线显式要求严格时，读取失败抛出 ``CatalystEvidenceUnavailable``。
    """
    if not codes:
        return {}
    try:
        from my_trader_pkg.intel.auction_rank import _window_docs
        from my_trader_pkg.intel.catalyst_mapper import e2_score_many, e3_score_many
        from my_trader_pkg.intel.entity_dict import EntityDict

        yesterday = previous_trading_day(biz_date).isoformat()
        window = (yesterday, biz_date.isoformat())
        docs_idx = _window_docs(cfg.db_path, window)
        extract_fn = EntityDict(st, raise_on_error=raise_on_error).extract
        e2_idx = e2_score_many(cfg.db_path, window, extract_fn)
        if e3_members is None:
            e3_idx = e3_score_many(cfg.db_path, set(codes), biz_date)
        else:
            e3_idx = e3_score_many(cfg.db_path, set(codes), biz_date, member_rows=e3_members)
    except Exception as exc:
        logger.warning("催化证据读取失败: %s", exc)
        if raise_on_error:
            raise CatalystEvidenceUnavailable("催化证据读取失败") from exc
        return {}
    out: dict[str, dict[str, float]] = {}
    for code in codes:
        e1 = 1.0 if code in docs_idx else 0.0
        e2, _ = e2_idx.get(code, (0.0, []))
        e3, _ = e3_idx.get(code, (0.0, None))
        if any(v > 0 for v in (e1, e2, e3)):
            out[code] = {
                "E1": round(e1, 2),
                "E2": round(e2, 2),
                "E3": round(e3, 2),
            }
    return out


class _CalendarRestoreFailed(OSError):
    """信号事务失败后，旧日历未能恢复。"""


def _replace_signal_calendar(
    st: Any,
    path: Path,
    biz_date: _dt.date,
    signals: list[dict[str, Any]],
    artifact: dict[str, Any],
) -> None:
    """同日信号替换与日历落盘共用一个写边界。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    with exclusive_file_lock(path.with_suffix(".json.lock")):
        try:
            old_calendar = path.read_bytes()
        except FileNotFoundError:
            old_calendar = None

        calendar_replaced = False
        try:
            with st._immediate_tx():
                st.mt_signals_replace(biz_date, list(SIGNAL_TYPES), signals, _commit=False)
                atomic_write_json(path, artifact)
                calendar_replaced = True
        except BaseException as exc:
            if calendar_replaced:
                try:
                    if old_calendar is None:
                        path.unlink(missing_ok=True)
                    else:
                        atomic_write_file(path, lambda tmp: tmp.write_bytes(old_calendar))
                except OSError as restore_error:
                    raise _CalendarRestoreFailed(
                        f"信号发布失败: {exc}；恢复旧日历失败: {restore_error}"
                    ) from restore_error
            raise


def run_mt_catalyst(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    data: dict[str, Any] | None = None,
    market_input_pack: MarketInputPack | None = None,
) -> dict[str, Any]:
    """mt_catalyst 日批 (SPEC §7.3): 漏斗候选 × 五类启动信号 → mt_signals 落库
    （同日五类信号原子替换）与催化剂日历日快照 mt_catalyst_YYYYMMDD.json。

    返回 {ok, degraded, message, stats} 与 run_mt_scan 同形态; 盘后执行
    (注册 15:55, 避开 intensity 15:50 / irm_full 16:05 日批窗口).
    """
    from my_trader_pkg.intel.mt.pools import payload_hash
    from my_trader_pkg.intel.pool_file_inputs import PoolFileInputs
    from my_trader_pkg.intel.store import IntelStore

    biz_date = business_day(today)
    own = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        codes = _candidate_codes(st)
        if not codes:
            return {
                "ok": True,
                "degraded": False,
                "message": (
                    "mt_catalyst 空跑: 无漏斗候选 (mt_pool_entries/mt_scores 均无数据), "
                    "信号不产出 (诚实)"
                ),
                "stats": {"candidates_n": 0, "signals_n": 0},
            }
        try:
            evidence = catalyst_evidence_index(cfg, st, codes, biz_date, raise_on_error=True)
        except CatalystEvidenceUnavailable as exc:
            return {
                "ok": True,
                "degraded": True,
                "message": f"mt_catalyst 保留旧结论: {exc}",
                "stats": {
                    "candidates_n": len(codes),
                    "catalyst_evidence_state": "read_failed",
                    "preserve_previous": True,
                },
            }
        data_source_name = "injected"
        if data is None:
            # 统一入口当前不为本批取封存包（LM-N08 裁决 B）：未给包时沿用现有装载器，
            # 以真实末根日期剔除陈旧序列；给包时只读包内封存数据。
            data_source_name = "market_input_pack" if market_input_pack is not None else "live"
            try:
                source: _SignalDataSource = (
                    PoolFileInputs(market_input_pack, "mt_scan", codes, biz_date)
                    if market_input_pack is not None
                    else _LiveSignalSource()
                )
                data = _default_signal_data(codes, as_of=biz_date, data_source=source)
            except (OSError, RuntimeError, ValueError, TypeError, KeyError) as exc:
                error_key = (
                    "market_input_pack_error"
                    if market_input_pack is not None
                    else "signal_data_error"
                )
                return {
                    "ok": True,
                    "degraded": True,
                    "message": f"mt_catalyst 行情输入失败，保留旧结论: {exc}",
                    "stats": {
                        error_key: str(exc),
                        "signal_data_source": data_source_name,
                        "preserve_previous": True,
                    },
                }
        current_prices = _current_closes(data, biz_date)
        missing_day = sorted(set(codes) - current_prices.keys())
        ready = len(codes) - len(missing_day)
        if missing_day and ready == 0:
            # 当日行情全缺（含装载器不可用）：整批不替换，保留旧结论。
            return {
                "ok": False,
                "degraded": True,
                "message": f"mt_catalyst 当日行情覆盖 {ready}/{len(codes)}，保留旧结论",
                "stats": {
                    "missing_day_codes": missing_day,
                    "ready_price_n": ready,
                    "candidates_n": len(codes),
                    "signal_data_source": data_source_name,
                    "preserve_previous": True,
                },
            }
        signals = compute_mt_signals(cfg, st, biz_date, data=data, codes=codes)
        carried: list[dict[str, Any]] = []
        if missing_day:
            # 部分代码缺当日 bar（如停牌）：这些代码不发新信号，也不撤回其同日旧信号；
            # 其余代码照常替换，避免个别停牌股拖住整批。
            missing_set = set(missing_day)
            day_iso = biz_date.isoformat()
            carried = [
                row
                for row in st.mt_signals_rows(since=biz_date)
                if row.get("biz_date") == day_iso
                and str(row.get("code")) in missing_set
                and str(row.get("signal_type")) in SIGNAL_TYPES
            ]
            signals = [s for s in signals if str(s["code"]) not in missing_set] + carried
        # 催化剂日历日快照 (§7.3 mt.catalyst 支撑数据): E1/E2/E3 证据 + 当日信号
        calendar: list[dict[str, Any]] = []
        for code in codes:
            item = {
                "code": code,
                "catalyst_evidence": evidence.get(code) or {},
                "signal_types": sorted(
                    {str(s["signal_type"]) for s in signals if s["code"] == code}
                ),
            }
            if item["catalyst_evidence"] or item["signal_types"]:
                calendar.append(item)
        path = cfg.mt_dir / "catalyst" / f"mt_catalyst_{biz_date.strftime('%Y%m%d')}.json"
        artifact = {
            "date": biz_date.isoformat(),
            "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
            "meta": {
                "engine": "mt.catalyst",
                "llm_enabled": False,
                "shadow": bool(cfg.mt_shadow),
                "cross_section_scope": "candidates",
            },
            "candidate_codes": codes,
            "payload_hash": payload_hash(calendar),
            "calendar": calendar,
        }
        try:
            _replace_signal_calendar(st, path, biz_date, signals, artifact)
        except Exception as exc:
            logger.warning("mt_catalyst 发布失败: %s", exc)
            return {
                "ok": False,
                "degraded": True,
                "message": f"mt_catalyst 发布失败: {exc}",
                "stats": {"preserve_previous": not isinstance(exc, _CalendarRestoreFailed)},
            }
        by_type: dict[str, int] = {}
        for s in signals:
            by_type[str(s["signal_type"])] = by_type.get(str(s["signal_type"]), 0) + 1
        partial_note = (
            f"；当日行情覆盖 {ready}/{len(codes)}，缺 bar 代码沿用同日旧信号 {len(carried)} 条"
            if missing_day
            else ""
        )
        return {
            "ok": True,
            "degraded": bool(missing_day),
            "message": (
                f"mt_catalyst 完成: 候选 {len(codes)} 只, 启动信号 {len(signals)} 条 "
                f"({by_type or '无'}), 催化剂日历 {len(calendar)} 只 → {path}{partial_note}"
            ),
            "stats": {
                "candidates_n": len(codes),
                "signals_n": len(signals),
                "by_type": by_type,
                "calendar_n": len(calendar),
                "missing_day_codes": missing_day,
                "ready_price_n": ready,
                "carried_signals_n": len(carried),
                "signal_data_source": data_source_name,
                "path": str(path),
            },
        }
    finally:
        if own:
            st.close()


__all__ = [
    "CatalystEvidenceUnavailable",
    "SIGNAL_BREAKOUT",
    "SIGNAL_EARNINGS_ACCEL",
    "SIGNAL_LHB_INST",
    "SIGNAL_PEAD_CONFIRM",
    "SIGNAL_RPS_CROSS",
    "SIGNAL_TYPES",
    "catalyst_evidence_index",
    "compute_mt_signals",
    "lhb_recent_rows",
    "run_mt_catalyst",
]
