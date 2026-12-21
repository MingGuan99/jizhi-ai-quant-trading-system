"""bc 池重建 · 环境档位回放与输入保真度归因（``bc_pool_rebuild`` 的内聚子模块）。

**职责**：把逐日环境序列回放出来，并对「回放口径 vs 官方 zt_pool 口径」做定量归因：

- ``_stage_of`` —— 单日五档（``st.indicators.board_ecology`` → ``st.env.classify_stage``，
  st 域唯一权威，bc 禁自算/自造档名）；
- ``_env_series`` —— 逐日五档 → ``bc.env.build_env``（含熔断状态机镜像生产口径）；
- ``_zt_fidelity`` —— 官方 ``zt_pool`` 行 vs 1d 自算行的档位归因（同一 ``_stage_of``，只换输入）。

**拆分纪律**：函数体逐字节搬迁自 ``research/bc_pool_rebuild.py``，判定逻辑/输入口径/
日期语义一律不变；唯一改动是 ``_zt_fidelity`` 的失败分支按三态收敛（见其 docstring）。

**三态纪律**：归因腿读取失败 → ``Unknown``，由报告层显式渲染「归因段不可出具」，
与「窗口内**确实**无可用官方交易日」（确定空 ``[]``）严格区分 —— 旧实现把两者都
折成 ``[]``，会让报告谎称「窗口内无可用日」（``code_debt_fail_open_returns`` 靶面）。
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
from typing import Any

import numpy as np

from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.intel.bc import env as bcenv
from my_trader_pkg.intel.bc.baserate_stage import _iso_day
from my_trader_pkg.intel.bc.baserate_stage_stats import _as_date
from my_trader_pkg.intel.bc.params import BcParams
from my_trader_pkg.research.bc_pool_panels import _load_production

#: 日志名与拆分前保持一致 —— 运行时可观测口径（logger 名 / 过滤规则 / 抓取关键字）不变。
logger = logging.getLogger("research.bc_pool_rebuild")

#: 官方 ``zt_pool`` 文档可用日（清点用；表不存在/为空 → 归因段留空）
_ZT_POOL_DATES_SQL = (
    "SELECT DISTINCT publish_date FROM documents "
    "WHERE doc_type='zt_pool' AND publish_date BETWEEN ? AND ? ORDER BY publish_date"
)


def _stage_of(
    market: dict[str, dict[int, Any]],
    p: int,
    params: BcParams,
    cfg: Any,
    zt_rows: list[Any],
    index_ret: float | None,
) -> tuple[str, dict[str, Any], list[str]]:
    """单日五档：``board_ecology`` → ``classify_stage``（st 域唯一权威，bc 禁自算/自造档名）。

    ``zt_rows`` 由调用方给（回放用 1d 自算行；归因诊断用官方 zt_pool 行）——
    同一份判定代码，只换输入，故「输入不同源」的影响可被**同口径对比**分离出来。
    """
    from my_trader_pkg.intel.st import env as stenv
    from my_trader_pkg.intel.st import indicators as sti

    ind = sti.board_ecology(
        zt_today=list(zt_rows),
        zt_prev=(market["zt_rows"].get(p - 1) or []),
        closes_today=(market["zt_close"].get(p) or {}),
        closes_prev=(market["zt_close"].get(p - 1) or {}),
        limit_down_codes=(market["down_codes"].get(p) or set()),
        min_samples=int(cfg.st_min_samples),
        min_prev_cov=float(cfg.st_prev_cov_floor) / 100.0,
    )
    stage, _coeff, _score, notes = stenv.classify_stage(
        **{
            "limit_up_cnt": ind["limit_up_cnt"],
            "limit_down_cnt": ind["limit_down_cnt"],
            "promote_rate": ind["promotion_rate"],
            "break_rate": ind["break_rate"],
            "yest_board_prem": ind["yest_board_prem"],
            "board_prem": ind["board_prem"],
            "ice_cnt": float(cfg.st_zt_cnt_ice),
            "dt_cnt": float(cfg.st_dt_cnt_recede),
            "hot_cnt": float(cfg.st_zt_cnt_hot),
            "break_recede": float(cfg.st_break_rate_recede),
            "promo_floor": float(cfg.st_promo_floor),
            "prem_strong": float(cfg.st_prem_strong),
            "coeffs": stenv.coeffs_from_cfg(cfg),
            "index_ret": index_ret,
            "mainline_conc": ind["mainline_conc"],
            "prev_mainline_conc": None,
            "index_protect_pct": float(cfg.st_index_protect_pct),
            "mainline_drop_abs": float(cfg.st_mainline_drop_abs),
        }
    )
    return stage, ind, list(notes)


def _env_series(
    market: dict[str, dict[int, Any]],
    calendar: list[str],
    index_close: np.ndarray,
    index_panel: list[Any],
    cross: dict[str, np.ndarray],
    params: BcParams,
    cfg: Any,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """逐日环境行（五档 → ``bc.env.build_env`` → env_coeff/fusing_state）+ 熔断口径诊断。

    **熔断输入严格镜像生产 ``pools.run_bc_scan``**：喂给 ``evaluate_fusing`` 的是
    截至当日已产生的**全部连续前向环境历史**的 ``ice_next_up_ratio``，再接当日比值 ——
    与 2026-12-02 修复后的生产同式（全量连续历史，不按 ``env_fusing_window × 2`` 截断；
    ``evaluate_fusing`` 内部先滤 ``None`` 再取末窗）。
    """
    zt_rows = market["zt_rows"]
    index_ret = np.full(len(calendar), np.nan, dtype="float64")
    if len(index_close) == len(calendar) and len(calendar) > 1:
        prev = index_close[:-1]
        with np.errstate(divide="ignore", invalid="ignore"):
            index_ret[1:] = np.where(prev > 0, index_close[1:] / prev - 1.0, np.nan)
    panel_pos = {b.biz_date: k for k, b in enumerate(index_panel)}
    rows: list[dict[str, Any]] = []
    stages: list[str] = []
    day_ratios: list[Any] = []
    alt_signals: list[float] = []
    prev_fusing = bcenv.FUSING_NORMAL
    alt_fusing = bcenv.FUSING_NORMAL
    fusing_diag: dict[str, Any] = {
        "max_samples_mirror": 0,
        "max_samples_full": 0,
        "degraded_days_mirror": 0,
        "degraded_days_full": 0,
        "days": len(calendar),
    }
    for p, day in enumerate(calendar):
        ir = float(index_ret[p]) if math.isfinite(index_ret[p]) else None
        stage, ind, notes = _stage_of(market, p, params, cfg, zt_rows.get(p) or [], ir)
        stages.append(stage)
        today_ratio: float | None = None
        if p >= 1 and stages[p - 1] == bcenv.STAGE_ICE:
            ratio = float(cross["up_ratio"][p])
            if math.isfinite(ratio):
                today_ratio = ratio
                alt_signals.append(ratio)
        # 生产镜像口径：全量连续历史 + 今日（与 2026-12-02 修复后的 pools.py 同式）
        fusing_ratios: list[Any] = list(day_ratios)
        if today_ratio is not None:
            fusing_ratios.append(today_ratio)
        # RSHC-01 (anchor-wave3): index_panel 的 biz_date 是 ISO 形态
        # (YYYY-MM-DD), calendar 元素是 8 位 YYYYMMDD —— 直接 get(day) 恒
        # None → index_bars 恒空 → bottom_signal_score 恒 0 (不可判).
        k = panel_pos.get(_iso_day(day))
        index_bars: list[Any] = list(index_panel[max(0, k - 60) : k + 1]) if k is not None else []
        env_row = bcenv.build_env(
            _as_date(day),
            params,
            stage=stage,
            stages_history=stages,
            fusing_ratios=fusing_ratios,
            prev_fusing_state=prev_fusing,
            index_bars=index_bars,
            board_amount_topn=(float(cross["board_amount"][p]) or None),
            market_amount=(float(cross["market_amount"][p]) or None),
            thermo_stage="",
        )
        env_row["_stage_notes"] = notes
        env_row["_limit_up_cnt"] = ind.get("limit_up_cnt")
        env_row["_break_rate"] = ind.get("break_rate")
        env_row["_ice_ratio"] = today_ratio
        prev_fusing = str(env_row["fusing_state"])
        if prev_fusing == bcenv.FUSING_DEGRADED:
            fusing_diag["degraded_days_mirror"] += 1
        # 反事实全历史口径（不截断 24 行）—— 仅诊断，不参与判定
        alt_fusing, _alt_detail = bcenv.evaluate_fusing(
            list(alt_signals), params, prev_state=alt_fusing
        )
        env_row["_fusing_full_history"] = alt_fusing
        if alt_fusing == bcenv.FUSING_DEGRADED:
            fusing_diag["degraded_days_full"] += 1
        day_ratios.append(today_ratio)
        fusing_diag["max_samples_mirror"] = max(
            fusing_diag["max_samples_mirror"],
            int((env_row.get("fusing_detail") or {}).get("samples") or 0),
        )
        fusing_diag["max_samples_full"] = max(fusing_diag["max_samples_full"], len(alt_signals))
        rows.append(env_row)
    logger.info(
        "熔断口径: 生产镜像 degraded %d/%d 日（信号样本上限 %d）；反事实全历史口径 degraded %d/%d 日",
        fusing_diag["degraded_days_mirror"],
        fusing_diag["days"],
        fusing_diag["max_samples_mirror"],
        fusing_diag["degraded_days_full"],
        fusing_diag["days"],
    )
    return rows, fusing_diag


def _zt_fidelity(
    cfg: Any,
    calendar: list[str],
    market: dict[str, dict[int, Any]],
    params: BcParams,
    index_close: np.ndarray,
    env_rows: list[dict[str, Any]],
    start: str,
    end: str,
) -> list[dict[str, Any]] | Unknown:
    """官方 ``zt_pool`` 行 vs 1d 自算行的**档位归因**（用同一 ``_stage_of``，只换输入）。

    动机：回放的 ``zt_today`` 是 1d 自算行 —— ``industry`` 恒空、``break_times`` 只能取
    ``{0,1}``（``_scan_market`` 的 ``touched`` 受 4% 预筛约束），而官方 ``zt_pool`` 文档的
    ``炸板次数`` 可到 6 ⇒ ``break_rate`` 两口径差一个量级，而 ``classify_stage`` 的
    「炸板率 > 40% 降一档」正是靠这个读数触发。本诊断把「档位不一致」的锅**归到输入源**
    而不是判定逻辑。

    三态返回：``[]`` = 清点成功但窗口内**确实**无官方可用交易日（确定空）；
    ``Unknown`` = 清点/取数失败（未知）—— 报告层须渲染「归因段不可出具」，
    不得谎报成「窗口内无可用交易日」。
    """
    from my_trader_pkg.intel import store as intel_store

    date_to_pos = {_iso_day(d): p for p, d in enumerate(calendar)}
    window = [d for d in calendar if start <= d <= end]
    try:
        raw_dates = intel_store.read_only_rows(
            cfg.db_path, _ZT_POOL_DATES_SQL, (_iso_day(window[0]), _iso_day(window[-1]))
        )
    except Exception as e:  # 诊断腿缺失不阻塞主流程
        logger.warning("zt_pool 文档清点失败 → 保真度归因段不可出具: %r", e)
        return Unknown(f"zt_pool 文档清点失败: {e!r}")
    # 官方行按「日历位置」索引（不是按日期字符串，便于与 env_rows 对齐）
    off_rows: dict[int, list[Any]] = {}
    for r in raw_dates:
        iso = str(r["publish_date"] or "")
        pos = date_to_pos.get(iso)
        if pos is None:
            continue
        try:
            rows = intel_store.read_zt_pool_rows(cfg.db_path, _dt.date.fromisoformat(iso))
        except Exception as e:  # 单日 zt_pool 读取失败不阻塞整段归因
            logger.warning("zt_pool 行读取失败 %s: %r", iso, e)
            continue
        if rows:
            off_rows[pos] = rows
    if not off_rows:
        logger.info("官方 zt_pool 文档在窗口内无可用日 → 保真度归因段留空（确定空，非读取失败）")
        return []
    index_ret = np.full(len(calendar), np.nan, dtype="float64")
    if len(index_close) == len(calendar) and len(calendar) > 1:
        prev = index_close[:-1]
        with np.errstate(divide="ignore", invalid="ignore"):
            index_ret[1:] = np.where(prev > 0, index_close[1:] / prev - 1.0, np.nan)
    out: list[dict[str, Any]] = []
    for p in sorted(off_rows):
        ir = float(index_ret[p]) if math.isfinite(index_ret[p]) else None
        off_stage, off_ind, off_notes = _stage_of(market, p, params, cfg, off_rows[p], ir)
        replay_notes = list((env_rows[p] or {}).get("_stage_notes") or [])
        iso = _iso_day(calendar[p])
        prod = _load_production(cfg, iso)
        prod_known = isinstance(prod, dict)
        #: 收窄必须写成 ``isinstance(...)`` 本身：mypy 不透过 ``prod_known`` 这个
        #: 布尔别名做类型收窄（``bool`` 变量不是类型守卫），故此处显式重判。
        prod_env = prod.get("env") if isinstance(prod, dict) else None
        prod_env = prod_env if isinstance(prod_env, dict) else {}
        replay_stage = str(env_rows[p]["stage"])
        out.append(
            {
                "day": iso,
                "official_rows": len(off_rows[p]),
                "replay_rows": len(market["zt_rows"].get(p) or []),
                "official_stage": off_stage,
                "replay_stage": replay_stage,
                "stage_differs": off_stage != replay_stage,
                "replay_coeff": float(env_rows[p]["env_coeff"]),
                "replay_fusing": str(env_rows[p]["fusing_state"]),
                "production_stage": str(prod_env.get("stage") or "—") if prod_known else "读取失败",
                "production_coeff": prod_env.get("env_coeff") if prod_known else None,
                "production_file": prod_known,
                "production_read_error": is_unknown(prod),
                "prev_anchor_source": "官方" if (p - 1) in off_rows else "1d自算",
                "official_break_rate": off_ind["break_rate"],
                "replay_break_rate": env_rows[p].get("_break_rate"),
                "official_limit_up_cnt": int(off_ind["limit_up_cnt"] or 0),
                "replay_limit_up_cnt": int(env_rows[p].get("_limit_up_cnt") or 0),
                "official_mainline_conc": off_ind["mainline_conc"],
                "official_notes": off_notes,
                "replay_notes": replay_notes,
            }
        )
    agree = sum(1 for r in out if r["official_stage"] == r["replay_stage"])
    prod_known_rows = [r for r in out if r["production_file"]]
    prod_hit = sum(1 for r in prod_known_rows if r["official_stage"] == r["production_stage"])
    prod_err = sum(1 for r in out if r["production_read_error"])
    logger.info(
        "输入保真度归因: 官方 zt_pool 可用 %d 日；官方口径档位与回放一致 %d 日；"
        "官方口径与生产日文件一致 %d/%d 日；生产日文件读取失败 %d 日",
        len(out),
        agree,
        prod_hit,
        len(prod_known_rows),
        prod_err,
    )
    return out
