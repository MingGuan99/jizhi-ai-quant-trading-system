"""中线池池管理 (SPEC 20260908 §5/§7.3): run_mt_scan 周度初筛批.

- mt.scan (primary): 周五盘后可投域 × 动量因子 × 财务加速因子 × 龙虎榜 →
  五维评分 + 分型 + 三乘数 (P1/P2 EPS 情景恒缺位 → upside 全 None 诚实降级)
  + 基率环境闸 → mt_scores 落库 + mt_primary_YYYYMMDD.json (payload_hash
  幂等重跑哈希一致); 纯机械无 LLM.
- mt.watch / mt.core / mt.catalyst: P3/P4/P5 专属 (催化接线/深度研究双签/
  月度重评), 本模块仅提供产物路径与基础条目 helper, 不预支其批实现.
- 池治理留痕: 入池/淘汰全量写 pool_admission_log (pool_layer=mt_scan),
  淘汰留痕率 ≥80% (父 SPEC §8.3 纪律, 镜像 lt 写法).
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import time as _time
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.common.tz_utils import cn_trading_day
from my_trader_pkg.intel.market_data import (
    MarketInputError,
    MarketInputPack,
    validate_pack_for_batch,
)
from my_trader_pkg.intel.market_data.financial_lag import FinancialLagExceeded
from my_trader_pkg.intel.market_data_sync import feed_freshness
from my_trader_pkg.intel.mt.scoring import (
    PATH_MANUAL_ONLY,
    env_coeff,
    five_dim_score,
    score_catalyst,
    score_earnings,
    score_flow,
    score_momentum,
    score_valuation,
    three_multiplier,
    type_path_from_signals,
)
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.universe_label import afterclose_universe_label

logger = logging.getLogger("intel.mt.pools")

# 池文件层受控枚举: primary 日文件; watch/core/catalyst 常驻 SQLite 条目
_FILE_LAYERS = ("primary", "core")


def payload_hash(entries: list[Any]) -> str:
    """池文件 entries 的载荷哈希 (幂等重跑一致): 仅对业务载荷计算,
    不含 generated_at 等运行期时间戳. 同输入重算同哈希 (排序键归一双关).
    条目类型 Any: 调用方载荷形态不一 (dict / list / 汇总段混排), 与
    json.dumps 的混合容器口径一致. 自持豁免登记: 股票池跨泳道口径对照表_20260913.md 口径 9 (C-06 登档).
    算法单源在 publication.payload_hash (发布协议校验同一实现)."""
    from my_trader_pkg.intel.mt.publication import payload_hash as _publication_payload_hash

    return _publication_payload_hash(entries)


def _validate_mt_market_input_pack(
    pack: Any,
    *,
    business_day: _dt.date,
    expected_sha256: str = "",
    historical_date: _dt.date | None = None,
) -> dict[str, Any]:
    """校验 mt_scan 的 P0 行情输入合同并返回可审计摘要。

    required 数据集闸必须先于 universe/factor 读取执行；失败由调用方转换为
    fail-closed 结果，绝不触发池文件覆盖。路径输入只允许通过 P0 的 read 解析，
    禁止把任意 JSON 当作行情包。

    ``historical_date`` 只由历史回补入口显式传入：``purpose=backfill`` 包必须与
    该日同日。生产当日路径保持缺省 ``None``，调用面与判定逐字不变。
    """

    if pack is None or pack == "":
        raise MarketInputError("mt_scan 缺少 MarketInputPack")
    if isinstance(pack, (str, Path)):
        pack = MarketInputPack.read(
            pack,
            expected_sha256=expected_sha256 or None,
            verify_references=True,
        )
    payload = pack.payload if isinstance(pack, MarketInputPack) else pack
    if not isinstance(payload, Mapping):
        raise MarketInputError("mt_scan MarketInputPack 必须是映射或 P0 对象")
    kwargs: dict[str, Any] = {"verify_references": True}
    if historical_date is not None:
        kwargs["historical_date"] = historical_date
    value = validate_pack_for_batch(payload, "mt_scan", **kwargs)
    expected_day = business_day.isoformat()
    if value.get("business_day") != expected_day:
        raise MarketInputError(
            f"mt_scan MarketInputPack 业务日不匹配: pack={value.get('business_day')}, expected={expected_day}"
        )
    scope = value.get("expected_scope")
    scope = scope if isinstance(scope, Mapping) else {}
    return {
        "pack_sha256": MarketInputPack(value).pack_sha256,
        "business_day": expected_day,
        "as_of": value.get("as_of"),
        "required_datasets": ["stock_daily", "sector_members", "index_daily", "calendar"],
        # 回补收据：用途/包种类/生产者 run_id/日期锚点，供心跳与审计归因。
        "purpose": str(value.get("purpose") or ""),
        "pack_kind": str(scope.get("pack_kind") or ""),
        "run_id": str(value.get("pack_id") or ""),
        "historical_date": historical_date.isoformat() if historical_date is not None else "",
    }


def _pead_bar_dates(info: dict[str, Any], as_of: _dt.date | None) -> list[str] | None:
    """Validate actual dates, never reconstruct a holiday calendar from price count."""
    dates = info.get("bar_dates")
    closes = info.get("closes") or []
    if not isinstance(dates, list) or not dates or len(dates) != len(closes):
        return None
    previous = ""
    for value in dates:
        if not isinstance(value, str) or len(value) != 8 or not value.isdigit():
            return None
        parsed: _dt.date | None = None
        try:
            parsed = _dt.date(int(value[:4]), int(value[4:6]), int(value[6:]))
        except ValueError:
            parsed = None
        if parsed is None or value <= previous or (as_of is not None and parsed > as_of):
            return None
        previous = value
    return dates


def _default_factor_loader(
    cfg: Any,
    st: Any,
    codes: list[str],
    *,
    biz_date: _dt.date | None = None,
    data_source: Any = None,
) -> dict[str, Any]:
    """默认因子装载器 (批内实跑; 测试注入 fake). 返回 {"packs": {code: pack},
    "env": {double_ratio/env_coeff/valuation_downgrade/fin_coverage}}.

    P3 接线 (SPEC §6.1/§7.3): 催化维经 catalyst_mapper E1/E2/E3 三级证据
    (mt.catalyst.catalyst_evidence_index) 从基线 0.5 切到真实证据。无事件时维持
    基线，读取失败由批次报告降级并保留旧结论。biz_date 用于证据窗口
    (昨日/今日), 缺省按最近可投域快照日由调用方传入.
    """
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
    from my_trader_pkg.intel.lt.factors import (
        compute_valuation_extra,
        price_factors,
    )
    from my_trader_pkg.intel.mt import factors as mtf
    from my_trader_pkg.intel.mt.catalyst import catalyst_evidence_index

    price_meta_loader = (
        data_source.load_price_series_meta
        if data_source is not None
        else mtf.load_price_series_meta
    )
    financial_loader = (
        data_source.load_financial_history
        if data_source is not None
        else mtf.load_financial_history
    )
    sym_by_code: dict[str, str] = {}
    for c in codes:
        try:
            sym = route_plain_to_xt_symbol(c)
        except Exception:
            sym = ""
        if sym:
            sym_by_code[c] = sym
    closes_map: dict[str, list[float]] = {}
    hist: dict[str, list[dict[str, Any]]] = {}
    market_closes: list[float] = []
    _meta: dict[str, Any] = {}
    market_dates: list[str] | None = None
    # P-03 / F-09 (2026-09-13 裁决): 数据面新鲜度材料 —— 逐码有效段末根真实
    # bar 日按日计数, 供 run_mt_scan 走 market_data_sync.feed_freshness
    # (单一判据, 禁另立阈值)。取数同 load_price_series 单一实现, 不多发请求。
    feed_day_counts: dict[str, int] = {}
    if sym_by_code:
        # xtquant 行情/财务接口要求带交易所后缀合约码 (lt_scan 实证: 裸码
        # 批量全炸 invalid stockCode); 装载器返回裸码键, 映射透明
        syms = list(sym_by_code.values())
        _meta = price_meta_loader(syms, as_of=biz_date)
        closes_map = {c: (v.get("closes") or []) for c, v in _meta.items()}
        for _v in _meta.values():
            _d = str(_v.get("last_date") or "")
            if _d:
                feed_day_counts[_d] = feed_day_counts.get(_d, 0) + 1
        hist = financial_loader(syms, as_of=biz_date)
        try:
            market_meta = price_meta_loader(["000300.SH"], as_of=biz_date).get("000300") or {}
            market_closes = market_meta.get("closes") or []
            market_dates = _pead_bar_dates(market_meta, biz_date)
        except Exception:
            market_closes = []

    # 催化剂日历 E1/E2/E3 证据：成功读取且无事件时使用基线 0.5。
    evidence_idx: dict[str, dict[str, float]] = {}
    if biz_date is not None:
        evidence_idx = catalyst_evidence_index(cfg, st, codes, biz_date, raise_on_error=True)

    rps_map = mtf.rps_250(codes, closes_map)
    mom_raw: dict[str, float] = {}
    for code in codes:
        v = mtf.momentum_12_1(closes_map.get(code) or [])
        if v is not None:
            mom_raw[code] = v
    mom_pct_map = mtf.cross_section_pctile(mom_raw)
    double_ratio = mtf.year_double_ratio(closes_map)
    env = {
        "double_ratio": double_ratio,
        "env_coeff": env_coeff(
            double_ratio,
            valuation_downgrade=bool(cfg.mt_env_valuation_downgrade),
            coeff_map=tuple(cfg.mt_env_coeff_map),
        ),
        "valuation_downgrade": bool(cfg.mt_env_valuation_downgrade),
        "fin_coverage": round(len(hist) / len(codes), 4) if codes else 0.0,
    }

    packs: dict[str, Any] = {}
    for code in codes:
        closes = closes_map.get(code) or []
        rows = hist.get(code) or []
        fin_raw = mtf.financial_factors(rows)
        pf = price_factors(closes)
        fin_raw.update(
            compute_valuation_extra(
                pf.get("price"),
                fin_raw.get("eps"),
                fin_raw.get("bps"),
                fin_raw.get("rev_3y_cagr"),
            )
        )
        tpl8 = mtf.template_8(closes)
        ann_date = mtf.latest_ann_date(rows)
        bar_dates = _pead_bar_dates(_meta.get(code) or {}, biz_date)
        pead = (
            mtf.pead_proxy(
                closes,
                ann_date,
                market_closes=market_closes if market_dates == bar_dates else None,
                bar_dates=bar_dates,
                as_of=biz_date,
            )
            if bar_dates is not None
            else None
        )
        lhb = mtf.lhb_inst_net_buy(code, days=20, store=st, as_of=biz_date)
        path = type_path_from_signals(
            roe=fin_raw.get("roe"),
            roe_prev=fin_raw.get("roe_prev"),
            single_q_turn=bool(mtf.single_q_turn(rows) or False),
        )
        # 局部收窄 np_accel: None 原样传, 非 None 按 truthiness 转 bool (语义等价)
        np_accel_raw = fin_raw.get("np_accel")
        dims = {
            "momentum": score_momentum(
                mom_pct_map.get(code),
                rps_map.get(code),
                tpl8,
                mtf.dd_52w_pct(closes),
                mtf.new_high_12m(closes),
                mtf.bottom_months(closes),
            ),
            "earnings": score_earnings(
                fin_raw.get("np_yoy"),
                None if np_accel_raw is None else bool(np_accel_raw),
                mtf.eps_3y_up(rows),
                (pead or {}).get("abnormal3"),
                fin_raw.get("roe"),
                fin_raw.get("roe_prev"),
            ),
            "catalyst": score_catalyst(
                evidence_idx.get(code) or None, baseline=float(cfg.mt_catalyst_baseline)
            ),
            "valuation": score_valuation(fin_raw.get("peg"), mtf.dd_52w_pct(closes)),
            "flow": score_flow(lhb),
        }
        packs[code] = {
            "dims": dims,
            "path_type": path,
            "factors": {
                "fin": fin_raw,
                "pf": pf,
                "momentum_12_1": mom_raw.get(code),
                "mom_pctile": mom_pct_map.get(code),
                "rps_250": rps_map.get(code),
                "template_8": tpl8,
                "dd_52w_pct": mtf.dd_52w_pct(closes),
                "new_high_12m": mtf.new_high_12m(closes),
                "bottom_months": mtf.bottom_months(closes),
                "pead": pead,
                "lhb_inst_net_wan": lhb,
                "catalyst_evidence": evidence_idx.get(code) or {},
            },
        }
    return {"packs": packs, "env": env, "feed_day_counts": feed_day_counts}


def run_mt_scan(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    factor_loader: Callable[..., dict[str, Any]] | None = None,
    market_input_pack: Any = None,
    market_input_sha256: str = "",
    require_market_input_pack: bool = False,
    historical_date: _dt.date | None = None,
    pool_biz_date: _dt.date | None = None,
) -> dict[str, Any]:
    """mt_scan 批 (SPEC §7.3): 可投域 × 因子 → 五维评分 + 分型 + 三乘数 +
    基率环境闸 → mt_scores + mt_primary 文件.

    today=None 取最近可投域快照日 (最近交易日口径); factor_loader(cfg, st,
    codes, *, biz_date) → {"packs": {code: {dims, path_type, factors}},
    "env": {...}} (测试注入点; 默认走 mt.factors + catalyst_mapper 证据接线).
    P1/P2: EPS 三情景人工录入缺位 → upside_* 全 None (诚实降级); 催化维
    P3 起按 E1/E2/E3 证据计分, mapper 无事件维持基线 (score_catalyst).

    ``historical_date`` 只由历史回补入口显式传入：``purpose=backfill`` 包必须与
    该日同日；生产当日路径保持缺省 ``None``，行为不变。
    """
    from my_trader_pkg.intel.mt.catalyst import CatalystEvidenceUnavailable
    from my_trader_pkg.intel.store import IntelStore

    own = store is None
    st = store or IntelStore(cfg.db_path)
    started = _time.perf_counter()
    try:
        if today is None:
            dates = st.universe_dates(limit=1)
            # 生成者**包裹**调用：日期读数仍取自**本模块**的 ``cn_trading_day``
            # （测试 `test_intel_lt_mt_feed_guard_20260913` 以
            # `monkeypatch.setattr(mt_pools, "cn_trading_day", …)` 控钟 —— 若把该名字
            # 从调用链上摘掉，patch 会失效并抛 AttributeError，2026-09-30 实测踩到）。
            biz_date = dates[-1] if dates else business_day(cn_trading_day())
            # 债-F01 (2026-09-14): 自动路径取最新 universe 行, 其 biz_date 是
            # 「次日」(写入侧 next_trading_day 预生成口径), 而 1d bar 永远止于
            # 最近交易日 → feed 闸 target 必须落**数据日**, 否则恒不匹配 →
            # mt_scan 每周期拒写、泳道停更。池业务键仍用次日 biz_date 不变;
            # 显式 today 分支 (历史重算) biz_date 即数据日, 语义不变。
            feed_target = business_day(cn_trading_day())
            # 自动池键必须由既有交易日历确认，不能信任最新 universe 行的日期。
            # next_trading_day 可降级近似；strict 复核禁止把近似日冒充可发布日。
            # 期望池键 = 数据日的盘后可投域标签（换算唯一家 universe_label）。
            from my_trader_pkg.market.trading_session import is_trading_day_strict

            try:
                calendar_valid = (
                    bool(dates)
                    and is_trading_day_strict(feed_target)
                    and is_trading_day_strict(biz_date)
                    and biz_date > feed_target
                    and biz_date == afterclose_universe_label(feed_target)
                )
            except (OSError, ValueError, TypeError, OverflowError, RuntimeError):
                calendar_valid = False
            if not calendar_valid:
                return {
                    "ok": False,
                    "degraded": True,
                    "message": "mt_scan 自动池日期未获交易日历确认，保留旧结论",
                    "stats": {"calendar_blocked": True, "preserve_previous": True},
                }
        else:
            if pool_biz_date is not None:
                from my_trader_pkg.market.trading_session import is_trading_day_strict

                biz_date = pool_biz_date
                feed_target = today
                # 显式池业务键（盘前刷新周一 mt 场景）：biz_date = 次日标签、
                # feed_target = 数据日 D。写任何池文件/准入账本前 fail-closed 复核标签与
                # 交易日历，不成立即保留旧结论，不写池。
                try:
                    label_ok = (
                        pool_biz_date == afterclose_universe_label(feed_target)
                        and is_trading_day_strict(feed_target)
                        and is_trading_day_strict(pool_biz_date)
                        and pool_biz_date > feed_target
                    )
                except (OSError, ValueError, TypeError, OverflowError, RuntimeError):
                    label_ok = False
                if not label_ok:
                    return {
                        "ok": False,
                        "degraded": True,
                        "message": "mt_scan 显式池业务键未获交易日历/标签确认，保留旧结论",
                        "stats": {"calendar_blocked": True, "preserve_previous": True},
                    }
            else:
                biz_date = today
                feed_target = biz_date
        market_input_evidence: dict[str, Any] = {}
        if require_market_input_pack:
            try:
                market_input_evidence = _validate_mt_market_input_pack(
                    market_input_pack,
                    # mt 自动路径的池业务键是次日 D+1，但行情输入包绑定刚收盘
                    # 的数据日 D（feed_target）；显式回放时两者相同。
                    business_day=feed_target,
                    expected_sha256=market_input_sha256,
                    historical_date=historical_date,
                )
            except (MarketInputError, OSError, ValueError) as exc:
                # required 闸必须在 universe/factor 读取和任何池写入前返回；旧池
                # 文件保持不动，避免“取数失败”被误写成空结论。
                return {
                    "ok": False,
                    "degraded": True,
                    "message": f"mt_scan 行情 pack 拒绝: {exc} (保留旧结论不撤回)",
                    "stats": {
                        "market_input_pack": "blocked",
                        "market_input_pack_error": str(exc),
                        "elapsed_s": round(_time.perf_counter() - started, 3),
                    },
                }
        pack_factor_loader = None
        if market_input_pack is not None:
            for _name in ("factor_loader", "load_factors", "resolve_factors"):
                _candidate = getattr(market_input_pack, _name, None)
                if callable(_candidate):
                    pack_factor_loader = _candidate
                    break
                _payload = getattr(market_input_pack, "payload", None)
                if isinstance(_payload, Mapping):
                    _candidate = _payload.get(_name)
                    if callable(_candidate):
                        pack_factor_loader = _candidate
                        break
        if (
            pack_factor_loader is None
            and historical_date is not None
            and isinstance(market_input_pack, MarketInputPack)
        ):
            # 历史回补传入已校验的包时，由泳道绑定文件装载器。
            from my_trader_pkg.intel.pool_file_inputs import file_loader

            pack_factor_loader = file_loader(
                market_input_pack, "mt_scan", historical_date=historical_date
            )
        if require_market_input_pack and factor_loader is None and pack_factor_loader is None:
            return {
                "ok": False,
                "degraded": True,
                "message": "mt_scan required MarketInputPack 未提供因子装载器 (保留旧结论不撤回)",
                "stats": {
                    "market_input_pack": market_input_evidence,
                    "market_input_pack_error": "factor_loader_missing",
                    "elapsed_s": round(_time.perf_counter() - started, 3),
                },
            }
        rows = st.universe_rows(biz_date)
        if not rows:
            return {
                "ok": False,
                "degraded": True,
                "message": f"无可投域快照 ({biz_date.isoformat()}), mt_scan 拒绝空跑",
                "stats": {},
            }
        investable = [r for r in rows if r.get("in_investable")]
        codes = [str(r["code"]) for r in investable]
        adv_map = {str(r["code"]): r.get("adv_20d") for r in investable}
        from my_trader_pkg.intel.pool_file_inputs import bind_financial_policy_day

        loader = factor_loader or pack_factor_loader or _default_factor_loader
        loader = bind_financial_policy_day(loader, pool_business_day=biz_date)
        try:
            loaded = loader(cfg, st, codes, biz_date=feed_target)
        except CatalystEvidenceUnavailable as exc:
            return {
                "ok": False,
                "degraded": True,
                "message": f"mt_scan 保留旧结论: {exc}",
                "stats": {
                    "catalyst_evidence_state": "read_failed",
                    "publication_state": "withheld",
                    "primary_written": False,
                    "preserve_previous": True,
                },
            }
        except FinancialLagExceeded as exc:
            # 与 registry 的 lagged 口径一致（LM-02）：财务超出滞后上限才阻断，且显式说明。
            return {
                "ok": False,
                "degraded": True,
                "message": f"mt_scan 财务滞后超限，候选未发布，保留旧结论: {exc}",
                "stats": {
                    "market_input_pack_error": str(exc),
                    "financial_lag_exceeded": True,
                    "publication_state": "withheld",
                    "primary_written": False,
                    "preserve_previous": True,
                },
            }
        except (OSError, TypeError, ValueError, KeyError) as exc:
            return {
                "ok": False,
                "degraded": True,
                "message": f"行情文件输入失败，保留旧结论: {exc}",
                "stats": {"market_input_pack_error": str(exc), "preserve_previous": True},
            }
        packed = (loaded or {}).get("packs") or {}
        env_meta = (loaded or {}).get("env") or {}
        financial_evidence = (loaded or {}).get("financial_evidence")
        financial_lagged = isinstance(financial_evidence, dict) and bool(
            financial_evidence.get("degraded")
        )

        def invalid_publication_input() -> dict[str, Any]:
            return {
                "ok": False,
                "degraded": True,
                "message": "mt_scan 发布输入数值或序列化校验失败，保留旧结论",
                "stats": {
                    "publication_state": "withheld",
                    "primary_written": False,
                    "preserve_previous": True,
                    "publication_input_invalid": True,
                },
            }

        import math

        fin_input = env_meta.get("fin_coverage")
        if fin_input is not None and (
            type(fin_input) not in (int, float)
            or not math.isfinite(fin_input)
            or not 0.0 <= fin_input <= 1.0
        ):
            return invalid_publication_input()
        try:
            json.dumps(env_meta, allow_nan=False)
            # 只对显式 None 兜底 0.5（AUD-20261207-lt-mt-pool-audit B-04）：0.0 是合法
            # 环境档（熊市停开新仓），or 回退会把它抬成 0.5 且与产物 env.env_coeff 自相矛盾。
            raw_env_coeff = env_meta.get("env_coeff")
            env_c = 0.5 if raw_env_coeff is None else float(raw_env_coeff)
            if not math.isfinite(env_c):
                return invalid_publication_input()
        except (ValueError, TypeError, OverflowError):
            return invalid_publication_input()
        # P-03 / F-09 (2026-09-13 裁决): 数据面新鲜度闸 —— 判据唯一实现
        # market_data_sync.feed_freshness (接判据不接阈值, 不另立第三套;
        # 2026-09-12 裁决: 就绪线权威归 market_data_sync)。默认装载器恒供
        # feed_day_counts; 键缺席 (测试替身/第三方装载器) → 不判。空 dict
        # 判 sample_n=0 → 不 ok → 拒写: 「可投域为空/取数失败」与「当日无
        # 结论」不可区分, 按 pool_write_retract_guard §0 不得撤回旧结论。
        feed_counts = (loaded or {}).get("feed_day_counts")
        feed_stats: dict[str, Any] = {}
        if feed_counts is not None:
            fresh = feed_freshness(
                feed_counts, feed_target.strftime("%Y%m%d"), expected_n=len(set(codes))
            )
            feed_stats = {
                "feed_day": fresh["feed_day"],
                "target_day": feed_target.strftime("%Y%m%d"),
                "fresh_n": fresh["fresh_n"],
                "coverage_n": fresh["sample_n"],
                "coverage_ratio": fresh["coverage"],
            }
            if not fresh["ok"]:
                return {
                    "ok": False,
                    "degraded": True,
                    "message": (
                        f"行情数据面未就绪 ({fresh['message']}), mt_scan 拒写"
                        "（保留当日旧结论不撤回）"
                    ),
                    "stats": feed_stats,
                }

        missing_factor_n = 0
        no_pack_n = 0
        manual_only_n = 0
        scored: list[dict[str, Any]] = []
        score_rows: list[dict[str, Any]] = []
        admission: list[tuple[str, str, str, str, str, str]] = []
        snapshot_at = _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat()
        for code in codes:
            pack = packed.get(code)
            if pack is None:
                no_pack_n += 1
                # 淘汰留痕 (父 SPEC §8.3 ≥80% 纪律): 因子装载失败的候选也留痕
                admission.append(
                    (biz_date.isoformat(), "mt_scan", code, "rejected", "no_factor_pack", "{}")
                )
                continue
            dims = pack.get("dims") or {}
            path = str(pack.get("path_type") or "")
            factors = pack.get("factors") or {}
            scored_dims, total, missing = five_dim_score(cfg, dims, path)
            payload = {
                "dims": dims,
                "missing": missing,
                "adv_20d": adv_map.get(code),
                "price": (factors.get("pf") or {}).get("price"),
                "manual_only": path in PATH_MANUAL_ONLY,
                "momentum_12_1": factors.get("momentum_12_1"),
                "mom_pctile": factors.get("mom_pctile"),  # P5 反身性快环代理 (12-1 分位环比)
                "rps_250": factors.get("rps_250"),
                "template_8": factors.get("template_8"),
                "bottom_months": factors.get("bottom_months"),
                "env_coeff": env_c,
                "upside": {"neutral": None, "bull": None, "bear": None},
            }
            if total is None:
                if path in PATH_MANUAL_ONLY:
                    manual_only_n += 1
                else:
                    missing_factor_n += 1
                admission.append(
                    (
                        biz_date.isoformat(),
                        "mt_scan",
                        code,
                        "rejected",
                        "insufficient_factors",
                        json.dumps({"missing": missing}, ensure_ascii=False, allow_nan=False),
                    )
                )
                continue
            # 中线三乘数 (SPEC §6.3): EPS 三情景人工录入缺位 → 全 None (诚实)
            # 局部收窄 price 载荷类型 (仅数值型进入, 其余诚实 None, 语义等价)
            price_raw = payload.get("price")
            price: float | None = None
            if isinstance(price_raw, (int, float)) and not isinstance(price_raw, bool):
                price = float(price_raw)
            upside = three_multiplier(
                eps_bull=None,
                eps_neutral=None,
                eps_bear=None,
                pe_target=None,
                pe_bear=None,
                price=price,
            )
            # 重建 dict 消解 invariance (dict[str, float] → dict[str, float | None])
            dims_up: dict[str, float | None] = {k: v for k, v in scored_dims.items()}
            score_rows.append(
                {
                    "biz_date": biz_date,
                    "code": code,
                    "dims": dims_up,
                    "total_score": total,
                    "path_type": path,
                    "template_8": str(factors.get("template_8") or ""),
                    "rps_250": factors.get("rps_250"),
                    "upside": upside,
                    "env_coeff": env_c,
                    "payload": payload,
                    "snapshot_at": snapshot_at,
                }
            )
            scored.append(
                {
                    "code": code,
                    "total_score": total,
                    "path_type": path,
                    "missing": missing,
                    "payload": payload,
                }
            )

        # Separate explicit business exclusions from absent automatic inputs.
        automatic_n = len(codes) - manual_only_n
        covered = len(scored)
        fin_cov = env_meta.get("fin_coverage")
        score_coverage_low = automatic_n > 0 and covered < automatic_n * 0.5
        fin_coverage_low = automatic_n > 0 and fin_cov is not None and fin_cov < 0.5
        degraded = score_coverage_low or fin_coverage_low
        # 完整性契约 (2026-11-23 放宽, 用户裁决): 只有系统性输入失败 —— 装载器对某码
        # 根本没返回 pack (no_pack_n) / 评分覆盖不足 (covered<0.5*automatic_n) /
        # 财务覆盖不足 (fin_cov<0.5) —— 才整批 fail-closed。单候选「因子不足」
        # (missing_factor_n: 动量/业绩维诚实 None, 如上市不满一年的次新股) 按
        # admission 个别拒绝 (insufficient_factors), 不再拖垮整批, 与 lt 同构。
        if not codes or no_pack_n or degraded:
            # 扣留判据不变；把触发的理由逐条写明，值班人能区分财务覆盖、评分覆盖和缺因子包。
            withhold_reasons: list[str] = []
            reason_text: list[str] = []
            if not codes:
                withhold_reasons.append("no_investable")
                reason_text.append("可投域为空")
            if no_pack_n:
                withhold_reasons.append("no_pack")
                reason_text.append(f"缺因子包 {no_pack_n} 只")
            if score_coverage_low:
                withhold_reasons.append("score_coverage")
                reason_text.append(f"评分覆盖 {covered}/{automatic_n}（需至少一半）")
            if fin_coverage_low:
                withhold_reasons.append("fin_coverage")
                reason_text.append(f"财务覆盖 {fin_cov}（需至少 0.5）")
            return {
                "ok": False,
                "degraded": True,
                "message": "mt_scan 候选未发布，保留旧结论：" + "；".join(reason_text),
                "stats": {
                    "withhold_reasons": withhold_reasons,
                    "factor_inputs_blocked": bool(no_pack_n or not codes),
                    "publication_state": "withheld",
                    "primary_written": False,
                    "preserve_previous": True,
                    "investable_n": len(codes),
                    "automatic_n": automatic_n,
                    "manual_only_n": manual_only_n,
                    "no_pack_n": no_pack_n,
                    "missing_factor_n": missing_factor_n,
                    "candidate_scored_n": covered,
                    "scored_n": 0,
                    "fin_coverage": fin_cov,
                    "financial": financial_evidence,
                    "input_day": feed_target.isoformat(),
                    "pool_day": biz_date.isoformat(),
                    "feed": feed_stats,
                    "market_input_pack": market_input_evidence,
                },
            }
        # 发布前先在内存里核一遍可序列化/有限性 (biz_date 不是 JSON 值, 单独剔除);
        # 真正的协议校验仍在 publication.prepare 内、任何写入之前完成。
        try:
            json.dumps(
                [{k: v for k, v in row.items() if k != "biz_date"} for row in score_rows],
                allow_nan=False,
            )
        except (ValueError, TypeError, OverflowError):
            return invalid_publication_input()

        scored.sort(key=lambda r: (-r["total_score"], r["code"]))
        top = scored[: cfg.mt_primary_hard_cap]
        entries: list[dict[str, Any]] = []
        for i, r in enumerate(top):
            admitted = i < cfg.mt_primary_soft_cap
            needs_review = bool(r["missing"])
            entries.append(
                {
                    "code": r["code"],
                    "reviews": {
                        "mt_scan": {
                            "score": r["total_score"],
                            "dims": r["payload"]["dims"],
                            "path_type": r["path_type"],
                            "missing": r["missing"],
                        }
                    },
                    "final": {
                        "admitted": admitted,
                        "needs_review": needs_review,
                        "notes": "初筛入围 (软上限外观察)" if not admitted else "",
                    },
                }
            )
            admission.append(
                (
                    biz_date.isoformat(),
                    "mt_scan",
                    r["code"],
                    "admitted" if admitted else "rejected",
                    "cap_overflow" if not admitted else "",
                    json.dumps({"score": r["total_score"]}, ensure_ascii=False, allow_nan=False),
                )
            )
        # 产物文件路径用独立变量 (path 上方是 path_type 字符串, 避免类型混用)
        pool_path = mt_pool_file_path(cfg, "primary", biz_date)
        artifact = {
            "date": biz_date.isoformat(),
            "snapshot_id": "close",  # pool_contract C1: S4 收盘快照
            "generated_at": snapshot_at,
            "meta": {
                "engine": "mt.factors",
                "llm_enabled": False,
                "shadow": bool(cfg.mt_shadow),
            },
            "env": env_meta,
            "payload_hash": payload_hash(entries),
            "entries": entries,
        }
        try:
            legacy_rel = pool_path.resolve().relative_to(Path(cfg.data_dir).resolve()).as_posix()
        except ValueError:
            legacy_rel = None
        input_summary = {
            "engine": "mt.factors",
            "pool": "mt",
            "biz_date": biz_date.isoformat(),
            # 数据日/产物日分离 (2026-11-16 裁决): 摘要同时绑定输入日与池业务日,
            # 防同日不同输入或同输入不同池日被误判为同一代。
            "input_day": feed_target.isoformat(),
            "pool_day": biz_date.isoformat(),
            "codes": codes,
            "adv_20d": {c: adv_map.get(c) for c in codes},
            "env": env_meta,
            "feed": feed_stats,
            "market_input_pack": market_input_evidence,
            "shadow": bool(cfg.mt_shadow),
            **({"financial": financial_evidence} if financial_evidence is not None else {}),
        }
        from my_trader_pkg.intel.mt import publication as mt_publication

        # 协议 §9「批次启动」恢复入口 (AUD-20261207-mt-pool-audit/MT-03): 崩溃点 A/B 残留的
        # 同日 pending 必须先完结/中止。否则新输入的 run_id 与孤儿不同 → prepare 恒
        # PublicationBusy → 该业务日此后再也发不出去 (LM-N09 的残余面: 恢复 owner
        # recover_pending 此前没有任何生产调用方, 只能人工进解释器执行)。
        # 恢复幂等; 失败不改变判据 (后续 publish 自行报 Busy/失败, 仍保留旧代)。
        if mt_publication.has_pending(st, pool=mt_publication.POOL_MT, biz_date=biz_date):
            try:
                mt_publication.recover_pending(st, pool=mt_publication.POOL_MT, biz_date=biz_date)
            except Exception as exc:  # 恢复失败必须降级为后续发布的判据
                logger.warning("mt_scan 恢复残留 pending 失败 (交由发布判定): %s", exc)
        try:
            published = mt_publication.publish(
                st,
                pool=mt_publication.POOL_MT,
                biz_date=biz_date,
                artifact=artifact,
                scores=score_rows,
                admissions=admission,
                input_summary=input_summary,
                legacy_relpath=legacy_rel,
            )
        except (
            mt_publication.PublicationBusy,
            mt_publication.PublicationSuperseded,
        ) as exc:
            return {
                "ok": False,
                "degraded": True,
                "message": f"mt_scan 发布被并发/更新代拒绝，保留旧代: {exc}",
                "stats": {
                    "publication": "rejected",
                    "publication_error": str(exc),
                    "preserve_previous": True,
                    "elapsed_s": round(_time.perf_counter() - started, 3),
                },
            }
        except mt_publication.PublicationValidationError:
            # 非有限值/缺字段在写 intent 前被拒绝, 旧代原样保留 (与落库前校验同一出口)。
            return invalid_publication_input()
        except (
            mt_publication.PublicationCorrupt,
            OSError,
        ) as exc:
            return {
                "ok": False,
                "degraded": True,
                "message": f"mt_scan 发布失败，保留旧代: {exc}",
                "stats": {
                    "publication": "failed",
                    "publication_error": str(exc),
                    "preserve_previous": True,
                    "elapsed_s": round(_time.perf_counter() - started, 3),
                },
            }
        covered = len(scored)
        n_admitted = sum(1 for e in entries if e["final"]["admitted"])
        fin_cov = env_meta.get("fin_coverage")
        # 财务沿用已封存补件 = 显式降级发布（LM-02 与 registry lagged 口径统一）。
        degraded = financial_lagged
        # 证据自带的 note 已含滞后沿用与单票隔离两类降级原因（BC-11/LM-05），不在此另拼。
        lag_note = (
            f"; {financial_evidence.get('note')}"
            if financial_lagged
            and isinstance(financial_evidence, dict)
            and financial_evidence.get("note")
            else ""
        )
        return {
            "ok": True,
            "degraded": degraded,
            "message": (
                f"mt_scan 完成: 可投域 {len(codes)} 只, 评分成功 {covered} 只 "
                f"(财务覆盖率 {fin_cov if fin_cov is not None else 'n/a'}), "
                f"初筛入围 {n_admitted} 只, 基率环境闸 {env_c} → {pool_path} "
                f"(影子观察期, 仅落盘不部署){lag_note}"
            ),
            "stats": {
                "publication_state": "published",
                "primary_written": True,
                "automatic_n": automatic_n,
                "manual_only_n": manual_only_n,
                "investable_n": len(codes),
                "scored_n": covered,
                "admitted_n": n_admitted,
                "no_pack_n": no_pack_n,
                "missing_factor_n": missing_factor_n,
                "fin_coverage": fin_cov,
                "financial": financial_evidence,
                "double_ratio": env_meta.get("double_ratio"),
                "env_coeff": env_c,
                "feed": feed_stats,
                "market_input_pack": market_input_evidence,
                "elapsed_s": round(_time.perf_counter() - started, 3),
                "path": str(pool_path),
                "publication": {
                    "run_id": published.run_id,
                    "generation": published.generation,
                    "input_digest": published.input_digest,
                    "content_digest": published.content_digest,
                    "artifact_path": str(published.artifact_path or ""),
                    "legacy_path": str(pool_path),
                    "mirror_error": published.mirror_error or "",
                },
            },
        }
    finally:
        if own:
            st.close()


def mt_pool_file_path(cfg: Any, pool_id: str, biz_date: _dt.date) -> Path:
    """layer/pool_id → mt 产物文件路径 (UI/批共用, 禁散落拼路径).

    "mt.scan"/"scan"/"primary" → mt_primary_YYYYMMDD.json; "core" →
    mt_core_YYYYMMDD.json (P5 月度重评); watch/catalyst 无日文件 (SQLite
    常驻条目/支撑数据), 传入即 ValueError.
    """
    layer = str(pool_id).rsplit(".", 1)[-1]
    if layer == "scan":
        layer = "primary"
    if layer not in _FILE_LAYERS:
        raise ValueError(f"mt 文件层非法: {pool_id!r}")
    return cfg.mt_dir / f"mt_{layer}_{biz_date.strftime('%Y%m%d')}.json"


__all__ = [
    "mt_pool_file_path",
    "payload_hash",
    "run_mt_scan",
]
