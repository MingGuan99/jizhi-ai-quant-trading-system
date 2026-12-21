"""bc 池 PIT 逐日重建（历史回放产物，供 NautilusTrader 回测消费）。

**定位**：bc 泳道 2026-09-13 才落地，``pool_admission_log`` 的 ``pool_layer='bc_scan'``
只有 3 个交易日 ⇒ 无法做 5 年回测。本模块用本地 6.7 年日线，按 bc 的因子/形态/评分
逻辑**逐日 point-in-time 重算**每日候选池，产出池序列。

**禁双实现（本模块唯一的存在理由）**：所有判定一律调用现有权威实现，本模块只做
「取数 + 逐日驱动 + 装配 + 落盘」：
- 六因子 ``bc.factors.recognizability`` / 副属性 ``bc.factors.bonus_attrs``；
- 六形态 ``bc.patterns.evaluate_patterns``（窗口构造复用 ``bc.patterns._window_bars``）；
- 评分 ``bc.scoring.final_score`` / 两轨 ``resolve_track`` / 分型 ``classify_play_type``
  / 核心池 ``select_core``；
- 涨跌停/连板 ``intel.board_series_common``（经 ``bc.baserate_stage._scan_universe`` 调用，
  本模块不另写判定）；
- 取数与日历 ``bc.fetch``（经 ``bc.baserate_stage._build_calendar`` 薄包装）；
- 环境层 ``intel.st.indicators.board_ecology`` + ``intel.st.env.classify_stage``
  （st 五档唯一权威）→ ``bc.env.build_env`` 叠 bc 专有四件；
- 环境闸 ``bc.exits.env_allows_new``；作顶校准缓存 ``bc.scan_helpers.load_top_turnover_cache``；
- 送转披露 ``bc.disclosure``；股权公告 ``intel.store`` + ``bc.disclosure`` 解析；
- 每股公积金 PIT ``bc.market_loader.jgjj_pit_rows`` / ``jgjj_asof``；
- 参数 ``bc.params.load_bc_params``（``configs/bc_params.toml``，**本模块零硬编码阈值**）。

**PIT 纪律**：第 d 日的池只用 ≤d 的数据 —— 取数窗只到 ``end``；逐码派生量按 bar 位置取值，
不使用任何未来 bar；每股公积金/送转/股权三腿按公告日/披露日历的**覆盖闸**判可算性。

**不污染生产库**：本模块**只读** ``data/intel``（披露/作顶缓存 + 只读 SQL），产物一律写
``data/intel_replay/bc_pool_rebuild/``（见 ``_resolve_out_dir`` 的落盘闸）。

**模块拆分（2026-09-19，``python_large_files`` 棘轮清偿）**：本文件原 1826 行（超 1000 行硬闸），
按**内聚**拆成三个同域子模块，函数体与常量逐字节搬迁、**只做物理搬迁**（数据口径 / 日期语义 /
取数行为一律不变），对外全部模块级名字在文末 re-export：

- ``bc_pool_panels`` —— 取数与派生面板（横截面 / 指数面板 / 财务面 PIT / 候选三源并集 /
  生产日对账样本读取）；
- ``bc_pool_env`` —— 环境档位回放（``_stage_of`` / ``_env_series``）与输入保真度归因
  （``_zt_fidelity``）；
- ``bc_pool_report`` —— ``summary.md`` 渲染（§一 小样本对账 / §四 保真度归因 / 已知降级清单）。

---- 已知降级（回放口径 ≠ 生产日批口径，报告须同步标注，不静默）----
1. **题材归属（industry）按日读取 ``zt_pool``**：覆盖日使用生产 ``industry_of``、
   ``theme_rank_map`` 和 ``theme_first_day``（与生产同一纯函数入口，当日与前一日同取
   ``zt_pool`` 一个口径）；文档缺失、空文档或读取失败时 ``theme_alive``/``theme_rank`` 回落为
   ``False``/``None``，``theme_first_day`` 对当日涨停票为 ``None``（不可判 ⇒
   ``theme_unverifiable`` 不准入，与生产同口径），对非涨停票恒 ``False``（不受约束）；
   并在产物 ``theme_source`` 与 summary 中分别留痕。覆盖范围由当前数据库动态计算，
   不把概念成员表当行业替代源。
2. **席位因子**：历史龙虎榜未落库 ⇒ ``seat_hit=False``（``seat_source=inactive``，
   进 ``constant_downgrades``，辨识度覆盖度口径同步下调，见 ``recognizability`` 注释）。
3. **人气因子**：无人气榜历史回补 ⇒ 取参数表中性值（与生产「当日截面缺失」同口径，
   两者 0914 实测一致）。
4. **``yield_to_st``**：需 ``st_pool`` 当日在册条目（DB 快照）⇒ 回放恒不参与，
   ``admitted`` 因此比生产多（实测 0915/0916 有此差异）。
5. **可投域**：生产的 ``investable`` 取自 ``universe_rows(biz_date)`` 快照（DB）；
   回放用 ``baserate_stage._scan_universe`` 的 E1-E3（非 ST/退、上市满 60 交易日、
   当日有成交）近似 —— 分位类读数（成交额/价格/超跌）分母随之略有差异。
6. **送转/股权腿的覆盖闸**：披露日历快照只含 2026 年预约表、``documents`` 只覆盖 2026 年 ⇒
   覆盖区外的交易日该腿传 ``None``（**不可算**，不冒充「未命中」）。生产日批无覆盖闸，
   故覆盖区外``missing`` 会比生产多 ``bonus_share``/``equity`` 项（**不加分，分数不受影响**）。
7. **作顶校准表**（``bc_top_turnover.json``）是 2026-09-11 的单点快照（滚动 250 交易日），
   用于 2020-2026 全历史属**校准表前视**。保留它是因为它决定 ``open_board`` 是否**可评估**
   （形态得分分母 5 vs 4），去掉会让 ``pattern_score`` 与生产口径结构性失真；
   该表只影响 ``open_board`` 可评估性与命中，不影响任何其它判定。
8. ``thermo_stage``（温度计档位）为日批运行时读数，无历史 ⇒ 落空串（不入 ``env_coeff``）。
9. ``index_ret`` 走本地指数 1d 自算（与生产 ``market_loader`` 同候选同口径）；``mainline_conc``
   不可得 ⇒ §6.4 第三条强制修正不触发（与 ``baserate_stage`` 同款已知降级）。
10. **回放炸板率结构性恒 0**（**最需防的偏置**）：上游 ``baserate_stage._scan_market`` 只在涨停
   bar 上产 ``zt_rows``，循环内 ``break_times`` 恒 False ⇒ 回放 ``break_rate`` 恒 0.0000
   （官方口径 0.48~0.72）⇒ ``classify_stage`` 的「炸板率 > 40% 降一档」**永不触发** ⇒
   回放档位系统性比官方/生产**热一档** ⇒ ``env_coeff`` 偏高 ⇒ 池规模偏大。
   本模块**不修改上游**（禁改既有文件），只声明；summary §四 给出逐日定量对照。
11. ``zt_pool`` 官方行提供的 ``industry``/``炸板次数`` 覆盖不全（本机仅 23 个交易日文档），
   故不足以支撑 5 年回放 —— 这是「必须用 1d 自算行」的原因本身，summary §四 同时给出
   「官方行替换当日 ``zt_today``」的归因对照（含官方口径与生产日文件的一致日数）。

**窗口截断不变性**（为什么形态评估只用 45 根）：固定回放口径下（``theme_alive=False``、
``theme_rank=None``）六形态里只有 ``sideways_gap`` 与 ``n_shape`` 可能命中，两者对 bar 序列的
依赖分别是「末 20 根窗口 + 其前 20 根的一字痕迹」与「末 21 根窗口 + 前缀 10 日均线」——
在 ``len(bars) ≥ 41`` 时传入末 45 根与传入全历史**逐字节等价**（前缀均线取的都是同一批绝对 bar；
窗口锚点相对序列末端而非序列起点）；``len(bars) < 45`` 时传真实长度 ⇒ 无近似。故形态评估传
``min(i+1, 45)`` 根是**精确**而非近似；因子/副属性则传 ``min(i+1, bonus_new_high_days)`` 根
（生产 ``bonus_attrs`` 只消费末 ``bonus_new_high_days`` 根，同样精确等价）。

CLI::

    python -m my_trader_pkg.research.bc_pool_rebuild         --start 20200101 --end 20260916 [--out <dir>] [--top-n 8] [--limit-codes N]
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as _dt
import json
import logging
import math
import time as _time
from collections import defaultdict
from pathlib import Path
from typing import Any


from my_trader_pkg.common.atomic_io import atomic_write_text
from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.intel import config as intel_config
from my_trader_pkg.intel.bc import bars as bcbars
from my_trader_pkg.intel.bc import disclosure as bcdis
from my_trader_pkg.intel.bc import exits as bcexits
from my_trader_pkg.intel.bc import factors as bcfactors
from my_trader_pkg.intel.bc import patterns as bcpat
from my_trader_pkg.intel.bc import scoring as bcsc
from my_trader_pkg.intel.bc import theme as bc_theme
from my_trader_pkg.intel.bc.baserate_stage import (
    _build_calendar,
    _day_list,
    _equity_codes_asof,
    _equity_day_covered,
    _iso_day,
    _list_days_ago,
    _load_equity_events,
    _scan_market,
    _scan_universe,
)
from my_trader_pkg.intel.bc.baserate_stage_stats import _as_date, _f
from my_trader_pkg.intel.bc.market_loader import jgjj_asof
from my_trader_pkg.intel.bc.params import BcParams, load_bc_params
from my_trader_pkg.intel.bc.patterns import _window_bars
from my_trader_pkg.intel.bc.pools import _REASON_ENV_GATE_CLOSED
from my_trader_pkg.intel.bc.scan_helpers import _median, load_top_turnover_cache

# ── 拆出的内聚子模块（本模块对外名字不变：以下 import 即再导出，禁删）────────
from my_trader_pkg.research.bc_pool_env import (
    _ZT_POOL_DATES_SQL,
    _env_series,
    _stage_of,
    _zt_fidelity,
)
from my_trader_pkg.research.bc_pool_panels import (
    _ONE_WORD_EPS,
    _build_candidates,
    _counts_10d,
    _cross_sections,
    _index_panel,
    _load_jgjj_pit,
    _load_production,
    _one_word_flags,
    _pattern_prefilter,
    _prefix_sum,
    _prev_board,
    _prev_one_word_streak,
)
from my_trader_pkg.research.bc_pool_report import (
    _KNOWN_DEGRADATIONS,
    _SMALL_SAMPLE_DAYS,
    _fmt_score_stats,
    _fmt_stats,
    _percentiles,
    _render_summary,
    _small_sample_section,
    _zt_fidelity_section,
)
from my_trader_pkg.research.bc_pool_theme import ThemeDay, load_theme_context

logger = logging.getLogger("research.bc_pool_rebuild")

#: 全市场标的来源（与生产 ``pools.run_bc_scan`` 同源）
_SECTOR_ALL_A = "沪深A股"

#: 预热日历天数（因子窗口回看上限：60 日收益 / 20 日均量 / 250 日分位）
_WARMUP_CAL_DAYS = 400

#: 形态判定的最长回看 bar 数（与 ``bc.patterns`` 的最长窗口一致）
_PAT_BARS = 45

#: 产物三件套
_PARQUET_NAME = "bc_pool_daily.parquet"
_CSV_NAME = "bc_pool_daily.csv"
_SUMMARY_NAME = "summary.md"
_CONTRACT_FIELDS = [
    "trade_date",
    "code",
    "recog_score",
    "bonus_score",
    "pattern_score",
    "final_score",
    "selected",
    "admitted",
    "gate",
    "track",
    "play_type",
    "board_count",
    "pattern_hits",
    "missing",
    "stage",
    "env_coeff",
    "ice_streak",
    "fusing_state",
    "industry",
    "theme_alive",
    "theme_rank",
    "theme_first_day",
    "theme_source",
]

#: 产物根（越界闸基准）：``<app>/data/intel_replay/``；与 ``IntelConfig`` 的
#: ``data/intel`` 同根，避免把研究产物写到仓库协作入口旁的同名目录。
_OUT_ROOT = Path(__file__).resolve().parents[2] / "data" / "intel_replay"
_DEFAULT_OUT_DIR = _OUT_ROOT / "bc_pool_rebuild"


class RebuildError(RuntimeError):
    """重建前置条件不满足（fail-closed，不静默降级出伪产物）。"""


def _resolve_out_dir(raw: str | None) -> Path:
    """产物目录解析 + 越界闸：必须落在 ``<repo>/data/intel_replay/`` 之内。

    项目纪律「不污染生产库」的机械闸：生产库在 ``data/intel/``，而 ``data/intel_replay/``
    是研究域产品目录。越界（如误传 ``data/intel``）直接抛错，不落任何文件。
    """
    root = _OUT_ROOT.resolve()
    target = _DEFAULT_OUT_DIR if raw is None else Path(raw)
    target = target.resolve() if target.is_absolute() else (root / target).resolve()
    if root != target and root not in target.parents:
        raise RebuildError(f"--out 越界: {target} 不在 {root} 之内（产物禁落生产库 data/intel/）")
    return target


def _day_entries(
    day: str,
    pos: int,
    pairs: list[tuple[str, int]],
    codes: dict[str, dict[str, Any]],
    derived: dict[str, dict[str, Any]],
    market: dict[str, dict[int, Any]],
    env_row: dict[str, Any],
    params: BcParams,
    jgjj_pit: dict[str, Any] | Unknown,
    equity_ctx: dict[str, Any],
    disc_cal: Any,
    disc_cov: Any,
    top_table: dict[str, Any],
    board_max: int,
    diag: dict[str, Any],
    theme_day: ThemeDay | None = None,
) -> list[dict[str, Any]]:
    """单日候选评估 → 生产同构 ``staged`` 列表（形态 → 因子/副属性 → 三源闸）。

    三源闸（生产 ``pools`` 原式）：``patterns.hits or is_board or broken_board``；
    ``env_coeff <= 0``（退潮/熔断）时 ``total = 0.0``（仍留痕，生产同口径）。

    ``jgjj_pit`` 走**三态**（``common/unknown.py`` 权威）：``Unknown``（财务面腿整体读炸了）
    ⇒ 该腿逐码传 ``None``（**不可算**，与 ``sr_window``/``equity_event`` 的覆盖闸同口径、
    由 ``bonus_attrs`` 归入 ``missing``），**不得**冒充「全市场无已公告报告期」这一确定空。
    """
    stage = str(env_row["stage"])
    env_coeff = float(env_row["env_coeff"])
    amounts_u = _day_list(market["day_amounts"].get(pos))
    closes_u = _day_list(market["day_closes"].get(pos))
    neg_ret60_u = [-v for v in _day_list(market["day_ret60"].get(pos))]
    day_iso = _iso_day(day)
    day_date = _as_date(day)
    sr_days = int(params.bonus_sr_window_days)
    eq_window = int(params.bonus_equity_window_days)
    sr_ok = bcdis.sr_window_covered(disc_cov, day_date, max_days=sr_days)
    eq_day_ok = bool(equity_ctx["ok"]) and _equity_day_covered(
        day_iso, str(equity_ctx["cov_start"] or ""), eq_window
    )
    eq_codes = _equity_codes_asof(equity_ctx["by_day"], day_iso, eq_window) if eq_day_ok else set()
    diag["days_sr_covered"] += int(sr_ok)
    diag["days_equity_covered"] += int(eq_day_ok)
    bars_long = max(int(params.bonus_new_high_days), int(params.env_bottom_ma_days), 20)
    #: 三态分派：``None`` 表示该腿**不可算**（读炸了或取数窗无覆盖），不是「未命中」
    jgjj_rows_by_code: dict[str, Any] | None = None if is_unknown(jgjj_pit) else jgjj_pit
    staged: list[dict[str, Any]] = []
    for code, i in pairs:
        cd = codes[code]
        if int(cd["pos"][i]) != pos:
            continue
        diag["evaluated"] += 1
        amount = float(cd["amount"][i]) if math.isfinite(cd["amount"][i]) else None
        close = float(cd["close"][i]) if math.isfinite(cd["close"][i]) else None
        is_board = bool(cd["ups"][i])
        prev_board = _prev_board(cd, i)
        broken = prev_board >= 2 and not is_board
        one_word = derived[code]["one_word"]
        today_one_word = bool(one_word[i])
        gain_pct = (
            float(cd["close"][i] / cd["close"][i - 1] - 1.0)
            if i > 0
            and int(cd["pos"][i - 1]) == pos - 1
            and math.isfinite(cd["close"][i - 1])
            and cd["close"][i - 1] > 0
            else None
        )
        float_mv = (
            float(cd["float_shares"]) * close
            if cd.get("float_shares") and close is not None and close > 0
            else None
        )
        top_value = None
        if float_mv is not None:
            cell = top_table.get(params.bucket_of(float_mv)) or {}
            if isinstance(cell.get("turnover"), (int, float)):
                top_value = float(cell["turnover"]) * float_mv
        theme_value = theme_day.for_code(code) if theme_day is not None else None
        theme_alive = bool(theme_value.theme_alive) if theme_value is not None else False
        theme_rank = theme_value.theme_rank if theme_value is not None else None
        industry = theme_value.industry if theme_value is not None else ""
        theme_source = theme_value.theme_source if theme_value is not None else "missing"
        pats = bcpat.evaluate_patterns(
            params,
            bars=_window_bars(cd, i, min(i + 1, _PAT_BARS)),
            stage=stage,
            theme_alive=theme_alive,
            theme_rank=theme_rank,
            board_count_10d=int(derived[code]["counts10"][i]),
            broken_board=broken,
            prev_one_word_streak=_prev_one_word_streak(cd, one_word, i),
            amount=amount,
            top_turnover_value=top_value,
            prev_break_times=None,
            recognizable=False,
            closed_board=is_board,
        )
        diag[f"pattern_eval_{len(pats['evaluable'])}"] += 1
        for key in pats["hits"]:
            diag[f"pattern_hit_{key}"] += 1
        if not (pats["hits"] or is_board or broken):
            diag["dropped_three_source_gate"] += 1
            continue
        window = _window_bars(cd, i, min(i + 1, bars_long))
        recog, recog_detail = bcfactors.recognizability(
            params,
            board_count=int(cd["boards"][i]),
            market_max_board=board_max,
            amount=amount,
            universe_amounts=amounts_u,
            close=close,
            universe_closes=closes_u,
            bars=window,
            seat_hit=False,
            popularity_rank=None,
            popularity_universe=None,
        )
        ret60_i = _f(cd["ret60"][i])
        drawdown_rank = (
            None if not math.isfinite(ret60_i) else bcbars.pct_rank(-ret60_i, neg_ret60_u)
        )
        bonus, bonus_detail = bcfactors.bonus_attrs(
            params,
            bars=window,
            close=close,
            list_days_ago=_list_days_ago(cd, i),
            drawdown_pct_rank=drawdown_rank,
            jgjj=(
                None
                if jgjj_rows_by_code is None
                else jgjj_asof(jgjj_rows_by_code.get(code) or (), day_date)
            ),
            small_cap=(
                None
                if float_mv is None
                else (float_mv / 100000000.0 <= float(params.bonus_small_cap_yi))
            ),
            sr_window=(
                bcdis.in_sr_window(disc_cal, code, day_date, max_days=sr_days) if sr_ok else None
            ),
            equity_event=(code in eq_codes) if eq_day_ok else None,
        )
        total = (
            bcsc.final_score(
                params,
                env_coeff=env_coeff,
                recog_score=recog,
                bonus_score=bonus,
                pattern_score=float(pats["score"]),
            )
            if env_coeff > 0
            else 0.0
        )
        staged.append(
            {
                "code": code,
                "idx": i,
                "one_word": today_one_word,
                "gain_pct": gain_pct,
                "is_board": is_board,
                "broken_board": broken,
                "board_count": int(cd["boards"][i]),
                "recog": recog,
                "recog_detail": recog_detail,
                "bonus": bonus,
                "bonus_detail": bonus_detail,
                "patterns": pats,
                "total": total,
                "gate": "pattern" if pats["hits"] else ("board" if is_board else "broken"),
                "industry": industry,
                "theme_alive": theme_alive,
                "theme_rank": theme_rank,
                # 与生产同一入口：只约束当日涨停票，不可判为 None（C-03）。
                "theme_first_day": bc_theme.theme_first_day(
                    industry,
                    theme_day.prev_industries if theme_day is not None else None,
                    limit_up=is_board,
                ),
                "theme_source": theme_source,
            }
        )
    return staged


def _admit_day(
    staged: list[dict[str, Any]],
    env_row: dict[str, Any],
    params: BcParams,
    diag: dict[str, Any],
) -> tuple[list[dict[str, Any]], set[str]]:
    """两轨判定 → entries（生产同构）+ 核心池（``bc.scoring.select_core`` 权威挑选）。

    回放口径的已知降级在此落地：``theme_first_day=None``（涨停票题材首日不可判 ⇒
    ``theme_unverifiable``，与生产同口径不准入）与 ``st_active=∅``（``st_pool`` 快照不可得）
    ⇒ ``yield_to_st`` 恒 False。
    """
    stage = str(env_row["stage"])
    env_coeff = float(env_row["env_coeff"])
    allow_new, _gate_reason = bcexits.env_allows_new(
        params, stage=stage, fusing_state=str(env_row["fusing_state"])
    )
    gate_closed = (not allow_new) or env_coeff <= 0
    recog_median = _median([float(s["recog"]) for s in staged])
    entries: list[dict[str, Any]] = []
    for item in staged:
        track, track_reason = bcsc.resolve_track(
            params,
            theme_first_day=item.get("theme_first_day", False),
            one_word=bool(item["one_word"]),
            gain_pct=item["gain_pct"],
            stage=stage,
            recog_score=float(item["recog"]),
            recog_median=recog_median,
            limit_up=bool(item["is_board"]),
        )
        admitted = bool(allow_new and track_reason not in bcsc.NON_ADMIT_REASONS and env_coeff > 0)
        if gate_closed:
            reason = _REASON_ENV_GATE_CLOSED
        elif track_reason:
            reason = track_reason
        else:
            reason = "pattern_or_board" if admitted else "not_selected"
        diag[f"reason_{reason}"] += 1
        diag["admitted"] += int(admitted)
        play_type = bcsc.classify_play_type(
            item["patterns"]["hits"],
            is_board_candidate=bool(item["is_board"]),
            broken_board=bool(item["broken_board"]),
        )
        confidence, position_coeff = bcsc.sizing_for_track(params, track)
        entries.append(
            {
                "code": item["code"],
                "idx": item["idx"],
                "gate": item["gate"],
                "is_board": item["is_board"],
                "broken_board": item["broken_board"],
                "board_count": item["board_count"],
                "recog_score": item["recog"],
                "bonus_score": item["bonus"],
                "pattern_score": item["patterns"]["score"],
                "pattern_hits": item["patterns"]["hits"],
                "pattern_unverifiable": item["patterns"]["unverifiable"],
                "final_score": item["total"],
                "missing": sorted(
                    set(item["recog_detail"]["missing"]) | set(item["bonus_detail"]["missing"])
                ),
                "admitted": admitted,
                "reason": reason,
                "track": track,
                "play_type": play_type,
                "confidence": confidence,
                "position_coeff": position_coeff,
                "industry": str(item.get("industry") or ""),
                "theme_alive": bool(item.get("theme_alive", False)),
                "theme_rank": item.get("theme_rank"),
                "theme_first_day": item.get("theme_first_day", False),
                "theme_source": str(item.get("theme_source") or "missing"),
            }
        )
    core_input = [
        {
            "code": e["code"],
            "final": {"admitted": e["admitted"], "score": e["final_score"]},
        }
        for e in entries
    ]
    picked, core_report = bcsc.select_core(core_input, params)
    diag["core_shortfall"] += int(core_report["shortfall"])
    return entries, set(picked)


def run(start: str, end: str, out_dir: Path, top_n: int, limit_codes: int) -> dict[str, Any]:
    """跑全量重建：取数 → 环境回放 → 逐日候选 → 落盘（parquet/csv + summary.md）。"""
    from xtquant import xtdata

    t0 = _time.perf_counter()
    params = load_bc_params()
    if int(top_n) != int(params.core_max):
        logger.warning("--top-n %d 覆盖参数表 score.core_max=%d", top_n, params.core_max)
        params = dataclasses.replace(params, core_max=int(top_n))
    cfg = intel_config.IntelConfig.from_env()
    out_dir.mkdir(parents=True, exist_ok=True)
    diag: dict[str, Any] = defaultdict(int)

    syms = list(xtdata.get_stock_list_in_sector(_SECTOR_ALL_A) or [])
    if not syms:
        raise RebuildError(f"标的池为空: get_stock_list_in_sector({_SECTOR_ALL_A})")
    universe_total = len(syms)
    if limit_codes:
        syms = syms[: int(limit_codes)]
        logger.warning(
            "--limit-codes %d 生效：本次仅 %d 只，池规模不可代表全市场", limit_codes, len(syms)
        )

    warm_start = (_as_date(start) - _dt.timedelta(days=_WARMUP_CAL_DAYS)).strftime("%Y%m%d")
    calendar, index_close = _build_calendar(xtdata, warm_start, end)
    if not calendar:
        raise RebuildError("交易日历为空（bc.fetch.build_index_calendar 双候选均失败）")
    target = [d for d in calendar if start <= d <= end]
    if not target:
        raise RebuildError(f"窗口 {start}~{end} 内无交易日（日历 {calendar[0]}~{calendar[-1]}）")
    logger.info(
        "窗口 %s~%s: 日历 %d 日（含预热 %s 起），目标交易日 %d 日，标的 %d 只",
        start,
        end,
        len(calendar),
        warm_start,
        len(target),
        len(syms),
    )
    theme_context = load_theme_context(cfg.db_path, target)
    logger.info(
        "题材 PIT 覆盖: covered=%d / fallback=%d / read_error=%d / rows=%d / codes=%d",
        len([d for d in target if theme_context.source_status.get(_iso_day(d)) == "covered"]),
        len([d for d in target if theme_context.source_status.get(_iso_day(d)) != "covered"]),
        len([d for d in target if theme_context.source_status.get(_iso_day(d)) == "read_error"]),
        theme_context.coverage_rows,
        len(theme_context.unique_codes),
    )

    codes = _scan_universe(xtdata, syms, calendar, warm_start, end, diag)
    if not codes:
        raise RebuildError("逐码派生面为空（取数失败）")
    market = _scan_market(codes, len(calendar), diag)
    logger.info("逐码派生面就绪 %d 码；开始横截面/环境回放", len(codes))

    cross = _cross_sections(codes, len(calendar))
    index_panel = _index_panel(xtdata, warm_start, end)
    env_rows, fusing_diag = _env_series(
        market, calendar, index_close, index_panel, cross, params, cfg
    )
    stage_counts: dict[str, int] = defaultdict(int)
    for row in env_rows:
        stage_counts[str(row["stage"])] += 1
    logger.info("环境回放完成：%s", dict(sorted(stage_counts.items())))

    #: 财务腿预热（公告日闸：409 日窗口足以覆盖 400 日回看）
    fin_start = (_as_date(start) - _dt.timedelta(days=400)).strftime("%Y%m%d")
    jgjj_pit = _load_jgjj_pit(xtdata, syms, fin_start, end)
    if is_unknown(jgjj_pit):
        #: 三态分派：腿「读炸了」≠「全市场未命中」—— 逐码判不可算并留痕，不静默降级
        logger.error(
            "财务面腿不可得（%s）⇒ 副属性 jgjj 腿逐码判**不可算**（missing 增加，不冒充未命中）",
            jgjj_pit.reason,
        )
        diag["jgjj_leg_unknown"] = 1
    eq_by_day, eq_ok, eq_cov_start = _load_equity_events(
        cfg.db_path, _iso_day(start), _iso_day(end)
    )
    equity_ctx = {"by_day": eq_by_day, "ok": eq_ok, "cov_start": eq_cov_start}
    disc_cal = bcdis.load_disclosure_calendar(cfg)
    disc_cov = bcdis.coverage_bounds(disc_cal)
    top_cache = load_top_turnover_cache(cfg)
    top_table = (top_cache or {}).get("table") or {}
    if not top_table:
        logger.warning(
            "作顶校准缓存缺失 → open_board 不可评估（形态得分分母 4 而非 5，见已知降级 #7）"
        )
    logger.info(
        "覆盖闸数据面: 财务 %d 码 / 股权 %d 日(读取%s) / 披露日历 %d 码(覆盖 %s) / 作顶表 %d 档",
        len(jgjj_pit) if not is_unknown(jgjj_pit) else 0,
        len(eq_by_day),
        ("成功" if eq_ok else "失败"),
        len(disc_cal),
        (f"{disc_cov[0]}~{disc_cov[1]}" if disc_cov else "缺失"),
        len(top_table),
    )

    cand_by_day, derived = _build_candidates(codes, params, len(calendar), diag)
    target_pos = {d: p for p, d in enumerate(calendar)}
    rows_out: list[dict[str, Any]] = []
    day_stat: list[dict[str, Any]] = []
    for seq, day in enumerate(target):
        p = target_pos[day]
        env_row = env_rows[p]
        pairs = cand_by_day.get(p) or []
        candidate_codes = [code for code, _ in pairs]
        official_codes = [
            str(row.get("code")) for row in theme_context.rows_for_day(day) if row.get("code")
        ]
        prev_height: dict[str, int] = {}
        for code in set(candidate_codes) | set(official_codes):
            cd = codes.get(code)
            if cd is not None:
                # 题材位次的昨日高度必须沿用生产的相邻交易日语义。
                positions = cd["pos"]
                matches = [idx for idx, value in enumerate(positions) if int(value) == p]
                if matches:
                    prev_height[code] = _prev_board(cd, matches[0])
        theme_day = theme_context.for_day(
            day,
            p,
            candidate_codes=candidate_codes,
            prev_height=prev_height,
        )
        diag[f"theme_source_{theme_day.source_status}"] += 1
        staged = _day_entries(
            day,
            p,
            pairs,
            codes,
            derived,
            market,
            env_row,
            params,
            jgjj_pit,
            equity_ctx,
            disc_cal,
            disc_cov,
            top_table,
            int(cross["board_max"][p]),
            diag,
            theme_day,
        )
        entries, picked = _admit_day(staged, env_row, params, diag)
        iso_day = _iso_day(day)
        for e in entries:
            rows_out.append(
                {
                    "trade_date": iso_day,
                    "code": e["code"],
                    "recog_score": e["recog_score"],
                    "bonus_score": e["bonus_score"],
                    "pattern_score": e["pattern_score"],
                    "final_score": e["final_score"],
                    "selected": e["code"] in picked,
                    "admitted": e["admitted"],
                    "gate": e["gate"],
                    "track": e["track"],
                    "play_type": e["play_type"],
                    "board_count": e["board_count"],
                    "pattern_hits": json.dumps(
                        e["pattern_hits"], ensure_ascii=False, allow_nan=False
                    ),
                    "missing": json.dumps(e["missing"], ensure_ascii=False, allow_nan=False),
                    "stage": str(env_row["stage"]),
                    "env_coeff": float(env_row["env_coeff"]),
                    "ice_streak": int(env_row["ice_streak"]),
                    "fusing_state": str(env_row["fusing_state"]),
                    "industry": e["industry"],
                    "theme_alive": e["theme_alive"],
                    "theme_rank": e["theme_rank"],
                    "theme_first_day": e["theme_first_day"],
                    "theme_source": e["theme_source"],
                }
            )
        day_stat.append(
            {
                "trade_date": iso_day,
                "candidates": len(entries),
                "admitted": sum(1 for e in entries if e["admitted"]),
                "selected": len(picked),
                "stage": str(env_row["stage"]),
                "env_coeff": float(env_row["env_coeff"]),
            }
        )
        if seq and seq % 100 == 0:
            logger.info(
                "重建进度 %d/%d 日（累计候选 %d / 入池 %d）",
                seq,
                len(target),
                len(rows_out),
                diag["admitted"],
            )
    logger.info("重建主循环完成：%d 行 / %d 日", len(rows_out), len(day_stat))

    zt_fidelity = _zt_fidelity(cfg, calendar, market, params, index_close, env_rows, start, end)
    if is_unknown(zt_fidelity):
        logger.error(
            "官方 zt_pool 归因腿不可得（%s）⇒ summary §四 按「归因段不可出具」渲染",
            zt_fidelity.reason,
        )
    elapsed = _time.perf_counter() - t0
    logger.info("重建完成（含归因诊断）：%.1fs", elapsed)
    paths = _write_outputs(out_dir, rows_out)
    payload: dict[str, Any] = {
        "start": start,
        "end": end,
        "out_dir": str(out_dir),
        "params": params,
        "top_cache": top_cache,
        "disc_covered": bool(disc_cov),
        "diag": dict(diag),
        "day_stat": day_stat,
        "fusing_diag": fusing_diag,
        "zt_fidelity": zt_fidelity,
        "theme_context": theme_context,
        "failures": {"syms": universe_total, "codes": len(codes), "limit_codes": int(limit_codes)},
        "elapsed_s": round(elapsed, 3),
        "rows": rows_out,
    }
    summary_path = out_dir / _SUMMARY_NAME
    payload["paths"] = {**paths, "summary": str(summary_path)}
    md = _render_summary(payload, cfg, params)
    atomic_write_text(summary_path, md)
    logger.info("产物: %s / %s", paths, summary_path)
    return payload


def _write_outputs(out_dir: Path, rows: list[dict[str, Any]]) -> dict[str, str]:
    """落盘逐日池序列（parquet 优先，缺 pyarrow 回落 csv）+ 明细 csv。"""
    import csv

    csv_path = out_dir / _CSV_NAME
    fields = list(_CONTRACT_FIELDS)
    tmp_csv = csv_path.with_suffix(".csv.tmp")
    with tmp_csv.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    tmp_csv.replace(csv_path)
    out = {"csv": str(csv_path)}

    parquet_path = out_dir / _PARQUET_NAME
    try:
        import pandas as pd

        frame = pd.DataFrame(rows, columns=fields)
        tmp_parquet = parquet_path.with_suffix(".parquet.tmp")
        frame.to_parquet(tmp_parquet, index=False)
        tmp_parquet.replace(parquet_path)
        out["parquet"] = str(parquet_path)
    except Exception as e:
        logger.warning("parquet 落盘失败（回落 csv）: %r", e)
    return out


def main(argv: list[str] | None = None) -> int:
    """CLI 入口。"""
    ap = argparse.ArgumentParser(
        description="bc 池 PIT 逐日重建（只读生产库；产物写 data/intel_replay/）"
    )
    ap.add_argument("--start", default="20200101")
    ap.add_argument("--end", default=now_cn().date().strftime("%Y%m%d"))
    ap.add_argument("--out", default="", help="产物目录（须在 data/intel_replay/ 之内）")
    ap.add_argument("--top-n", type=int, default=8, help="核心池上限（覆盖参数表 core_max）")
    ap.add_argument("--limit-codes", type=int, default=0, help="只取前 N 只标的（冒烟用）")
    ap.add_argument("--log-level", default="INFO")
    ap.add_argument("--log-file", default="", help="日志文件（本机 stdout 不回显时的留痕通道）")
    args = ap.parse_args(argv)

    handlers: list[logging.Handler] = []
    if args.log_file:
        Path(args.log_file).parent.mkdir(parents=True, exist_ok=True)
        handlers.append(logging.FileHandler(args.log_file, encoding="utf-8"))
    logging.basicConfig(
        level=getattr(logging, str(args.log_level).upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        handlers=handlers or None,
        force=True,
    )

    out_dir = _resolve_out_dir(args.out or None)
    payload = run(
        args.start,
        args.end,
        out_dir=out_dir,
        top_n=int(args.top_n),
        limit_codes=int(args.limit_codes),
    )
    logger.info("产物路径: %s", payload.get("paths"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
