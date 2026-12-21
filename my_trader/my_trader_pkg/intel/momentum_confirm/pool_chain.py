"""动能确认三级池 + 五窗口系列池构建链 (2026-08-21).

初级池 (全市场流动性预筛) → 中级池 (∩ 消息面主题池 pool_entries) →
高级池 (专用 agent 过滤) → 系列池 1-5 (09:31-09:35 时点快照:
现价涨幅 >= pct_min 且未封板, 附等权买入量)。

用法:
    python -m my_trader_pkg.intel.momentum_confirm.pool_chain chain      # primary→intermediate→advanced
    python -m my_trader_pkg.intel.momentum_confirm.pool_chain advanced   # 仅重跑 agent 过滤
    python -m my_trader_pkg.intel.momentum_confirm.pool_chain series-now # 手动全窗口快照 (测试用, manual=true)
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as _dt
import hashlib
import json
import logging
import math
import os
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Any

from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir
from my_trader_pkg.common.tz_utils import CN_TZ, date_stamp
from my_trader_pkg.common.tz_utils import tick_beijing_day
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.common.unknown import Unknown
from my_trader_pkg.env_utils import scoped_env
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.momentum_confirm import dq as _dq
from my_trader_pkg.intel.momentum_confirm._chain_attempt import ChainAttempt, _load_theme_pool
from my_trader_pkg.intel.momentum_confirm.config import (
    SERIES,
    McConfig,
    series_window_label,
    universe_1d_window,
)
from my_trader_pkg.intel.momentum_confirm.config import (
    cn_now_naive as _cn_now_naive,
)
from my_trader_pkg.intel.momentum_confirm.config import (
    cn_today as _cn_today,
)
from my_trader_pkg.intel.momentum_confirm.xtdata_bounded import (
    XtdataTimeout,
    XtdataWorkerNoResult,
    bounded_proxy,
    load_full_ticks,
)

logger = logging.getLogger("intel.momentum_confirm.pool_chain")

_TICK_BATCH = 500

# Tier 2-A: 连续多少批 xtdata 超时即熔断 (放弃余下批次, 交由 dq 判降级)。
# 取 3 —— 单批上限 60s, 3 批 = 180s 空转上限, 远小于 D1 的任务级挂死阈值 30min;
# 且真挂死 (2026-09-24 形态) 必然连续命中, 不会因偶发抖动误熔断。
_MAX_CONSECUTIVE_XT_TIMEOUTS = 3

# ── 可观测性面已抽至同包 ``_chain_observability``（2026-09-26，棘轮大文件阈值）──
# 这里保留**重导出**：既有调用点与 `test_mc_pipeline_hang_observability_20260924.py` 经 `pool_chain.<name>` 访问，入口不变。
# 2026-09-26（L3 清红）：F401 已在 ``pyproject.toml`` 的 ``[tool.ruff.lint].ignore``
# 全局豁免 ⇒ 行内 ``noqa`` 是**惰性冗余**，且会被棘轮 ``python_noqa`` 按文件照数
# （该池 per-file 锁 0 ⇒ 自造违规）。已摘除。
# 2026-09-30：段级心跳**读侧**（CHAIN_STAGES / chain_stage_path / read_chain_stages /
# stale_chain_stages）同理由该模块承载（读写同家），此处照旧重导出 —— 消费方
# `web_monitor/routers/topology.py:119-120` 与 `test_mc_chain_stage_heartbeat_20260925.py`
# 都经 `pool_chain.<name>` 访问。
from my_trader_pkg.intel.momentum_confirm._chain_observability import (
    CHAIN_STAGES as CHAIN_STAGES,
    _STAGE_WARN_SECS as _STAGE_WARN_SECS,
    _write_heartbeat,
    _write_json,
    chain_stage_path as chain_stage_path,
    read_chain_stages as read_chain_stages,
    stage_warn_secs as stage_warn_secs,
    stall_watchdog,
    stale_chain_stages as stale_chain_stages,
)

# 同标的多事件簇收敛时的等级优先序 (保留题材质量最高的一条)
_GRADE_RANK = {"S": 3, "A": 2, "B": 1, "C": 0}


def _load_xtdata() -> Any:
    """载入 xtdata，阻塞读取交由有界代理在子进程隔离。"""
    from my_trader_pkg.intel.xtquant_entry import prepare_xtquant_entry

    prepare_xtquant_entry()
    from xtquant import xtdata

    return bounded_proxy(xtdata)


# ---- 初级池 ---------------------------------------------------------------


def _load_universe_1d(
    xtdata: Any, codes: list[str], *, today: _dt.date | None = None
) -> dict[str, dict[str, Any]]:
    """全市场 1d 末根: {code: {close, prev_close, amount, pct, bar_day}}.

    ``bar_day`` = 末根所属交易日 (无法解析时 None), 供 DQ-3 新鲜度闸
    (SPEC v2 §5.2, D-6 教训) 使用; 不进入下游池文件的 entries 落盘。

    ``today`` 为空时取当前 CN 日期 —— 过滤界统一用本参数, 使 --date 回放
    口径下「排除当日部分 K 线」与 DQ 期望日都与运行日对齐, 不再隐式依赖
    真实墙钟 (回放下会误把未来的真实末根当候选)。
    """
    out: dict[str, dict[str, Any]] = {}
    _today = today or _cn_today()
    # 显式限窗（2026-09-30，修 #6486 引入的全史批读回归）：窗口算一次、全批复用；
    # 锚在 ``_today`` 而非墙钟 ⇒ 回放口径一致。取值依据（60 自然日的实测标定）
    # 见 ``config.universe_1d_window``。
    _win_start, _win_end = universe_1d_window(_today)
    # 分批进度日志 (2026-09-24 P0): 原实现全程无输出, 11 批中任一批卡死时
    # 外部只能看到「config 快照之后什么都没有」, 无法分辨卡在第几批。
    _n_batches = (len(codes) + _TICK_BATCH - 1) // _TICK_BATCH if codes else 0
    _timeout_streak = 0
    for _bi, i in enumerate(range(0, len(codes), _TICK_BATCH), start=1):
        _chunk = codes[i : i + _TICK_BATCH]
        _t0 = time.monotonic()
        logger.info(
            "1d 批量查询开始 %d/%d: codes[%d:%d] (%d 只), 此前已解析 %d 只",
            _bi,
            _n_batches,
            i,
            i + len(_chunk),
            len(_chunk),
            len(out),
        )
        try:
            # fill_data=False (不改 bounded_proxy): 填充柱日期=请求日会让 DQ-3 新鲜度闸读到假末根日。
            raw = xtdata.get_market_data_ex(
                [],
                _chunk,
                period="1d",
                start_time=_win_start,
                end_time=_win_end,
                fill_data=False,
            )
        except XtdataTimeout as e:
            # Tier 2-A (2026-09-24 P0): 本调用实测在 C 层挂死 71min 且零日志零异常
            # ⇒ 超时已被隔离层 kill。按「本批数据不可得」处置, 并把连续超时熔断 ——
            # 否则 11 批 x 60s 的空转虽不再挂死, 仍白等 11 分钟。
            # G3 审计 #6298 P2-2 (2026-09-28): XtdataWorkerNoResult (子进程启动失败/
            # 崩溃/结果不可 pickle) 是 XtdataTimeout 子类 ⇒ fail-closed 跳批与熔断
            # 语义逐字保持, 但日志按类型分流, 不把环境类故障记成「挂死形态」。
            _timeout_streak += 1
            _failure_kind = (
                "worker 未回结果 (非挂死: 启动失败/崩溃/不可 pickle)"
                if isinstance(e, XtdataWorkerNoResult)
                else "超时已隔离 kill"
            )
            logger.error(
                "1d 批量查询失败 [%s] %d/%d (连续 %d 批): %s",
                _failure_kind,
                _bi,
                _n_batches,
                _timeout_streak,
                e,
            )
            if _timeout_streak >= _MAX_CONSECUTIVE_XT_TIMEOUTS:
                logger.error(
                    "1d 批量查询连续 %d 批失败 [%s] ⇒ 熔断, 放弃余下批次 "
                    "(覆盖率不足将由 dq 判降级, 不再静默挂死)",
                    _timeout_streak,
                    _failure_kind,
                )
                break
            continue
        except Exception:
            logger.warning("1d 批量查询失败 (本批跳过)", exc_info=True)
            continue
        _timeout_streak = 0
        logger.info("1d 批量查询完成 %d/%d: 耗时 %.2fs", _bi, _n_batches, time.monotonic() - _t0)
        for sym, f in (raw or {}).items():
            if f is None or not len(f):
                continue
            last_day: _dt.date | None = None
            try:
                # R2-B8 (MC-F5): 末根日期校验 —— 盘中重跑 (非 09:20 计划窗) 末根
                # 为当日部分 K (成交额仅数分钟量级), 直接当「昨日」用 →
                # below_amount 大面积误杀 → 初级池近空且无降级标记
                import pandas as _pd

                from my_trader_pkg.common.tz_utils import CN_TZ

                # R2-B8 (盲审同型): xtdata time 列为 UTC 毫秒 —— unit="s"
                # 全量 NaT 静默退化为 iloc[-1]; 毫秒解析换算 CN 墙钟取日期
                _dates = (
                    _pd.to_datetime(f["time"], unit="ms", errors="coerce", utc=True)
                    .dt.tz_convert(CN_TZ)
                    .dt.date
                )
                _hist = f[  # R2-B8 (盲审F2-N8): NaT 显式滤除 (比较抛 TypeError 被静默吞)
                    [_d is not None and not _pd.isna(_d) and _d < _today for _d in _dates]
                ]
                last_idx = _hist.index[-1] if len(_hist) >= 1 else f.index[-1]
                _bd = _dates.loc[last_idx]
                last_day = None if _bd is None or _pd.isna(_bd) else _bd
                last = f.loc[last_idx]
            except Exception as e:
                # BC-13 (2026-11-24 审计): 日期不明则无法排除当日部分 K, 不静默退回
                # iloc[-1]; 该码显式降级 (不入候选/不计覆盖), 原因交 build_primary 落盘。
                logger.warning("1d 末根日期不可解析 (%s) ⇒ 该码显式降级: %r", sym, e)
                out[sym] = {"degraded_reason": f"末根日期不可解析: {type(e).__name__}: {e}"}
                continue
            try:
                close = float(last["close"])
                pc = float(last.get("preClose") or 0.0)
                amount = float(last.get("amount") or 0.0)
            except (KeyError, TypeError, ValueError, IndexError) as e:
                # 非静默吞异常(棘轮 code_debt_silent_swallow): 留痕后跳过
                logger.debug("1d 末根字段解析失败 (%s), 跳过: %r", sym, e)
                continue
            if not (math.isfinite(close) and math.isfinite(pc) and math.isfinite(amount)):
                continue
            if close <= 0 or pc <= 0:
                continue
            out[sym] = {
                "close": close,
                "prev_close": pc,
                "amount": amount,
                "pct": (close / pc - 1.0) * 100.0,
                "bar_day": last_day,
            }
    return out


def _prev_primary_entries_n(mc_cfg: McConfig, today: _dt.date, *, max_back: int = 7) -> int | None:
    """前一交易日初级池规模 (DQ-1 环比基线); 无历史文件时返回 None (跳过该规则)."""
    d = today
    for _ in range(max_back):
        prev = _dq.expect_bar_day(d)
        if prev is None:
            return None
        p = mc_cfg.pool_dir / f"mc_primary_{date_stamp(prev)}.json"
        if p.exists():
            try:
                return int(json.loads(p.read_text(encoding="utf-8")).get("entries_n") or 0)
            except (OSError, ValueError, TypeError):
                return None
        d = prev
    return None


def _dq_for_primary(
    mc_cfg: McConfig,
    today: _dt.date,
    uni: dict[str, dict[str, Any]],
    universe_n: int,
    entries_n: int,
) -> _dq.DqVerdict:
    """初级池 DQ 判定 (SPEC v2 §5.2): DQ-2 覆盖率 / DQ-3 新鲜度 / DQ-1 环比."""
    expect = _dq.expect_bar_day(today)
    valid = [v["bar_day"] for v in uni.values() if v.get("bar_day") is not None]
    last = Counter(valid).most_common(1)[0][0] if valid else None
    fresh_n = sum(1 for bd in valid if bd == expect)
    return _dq.check_data_quality(
        expect_bar_day=expect,
        last_bar_day=last,
        universe_n=universe_n,
        covered_n=len(uni),
        fresh_n=fresh_n,
        candidates_n=entries_n,
        prev_candidates_n=_prev_primary_entries_n(mc_cfg, today),
        coverage_min=mc_cfg.dq_coverage_min,
        fresh_ratio_min=mc_cfg.dq_fresh_ratio_min,
        candidates_floor_ratio=mc_cfg.dq_candidates_floor_ratio,
    )


def _existing_primary_entries_n(pool_path: Path) -> int | None:
    """既有初级池文件的 ``entries_n``（无文件 / 不可读 ⇒ None）。

    撤回守卫的**落点判据**（``pool_write_retract_guard.md`` §3「报错分支不撤回」）：
    只有「当日同路径已有池文件」才存在可被覆写掉的对象。无文件 ⇒ None ⇒ 不拦，
    保持「当日首轮就失败」的诚实语义（空池 + dq=degraded + 下游拒开仓）。
    """
    if not pool_path.exists():
        return None
    try:
        return int(json.loads(pool_path.read_text(encoding="utf-8")).get("entries_n") or 0)
    except (OSError, ValueError, TypeError):
        return None


def build_primary(mc_cfg: McConfig, today: _dt.date, xtdata: Any = None) -> dict[str, Any]:
    """初级池: 全市场沪深 A 股流动性预筛 (收盘价/成交额下限, 数据有效性).

    附 DQ 闸 (P0-2): degraded 时 entries 仍落盘 (供诊断), 但 ``dq.status``
    与 ``last_bar_day`` 记录实际数据日, 下游系列池据此拒绝开仓。

    撤回守卫 (2026-09-30, ``pool_write_retract_guard.md`` §0): 本轮判为取数失败
    **且** 0 候选 **且** 当日已有良好池时，**不得覆写**（保留 + 留痕 + 告警），
    见函数内分支说明。
    """
    if xtdata is None:
        xtdata = _load_xtdata()
    mc_cfg.ensure_dirs()
    mc_cfg.write_config_snapshot(today)
    sector_read_failed = False
    try:
        codes = list(xtdata.get_stock_list_in_sector("沪深A股"))
    except Exception:
        logger.warning("get_stock_list_in_sector 沪深A股列表获取失败", exc_info=True)
        sector_read_failed = True
        codes = []
    loaded = _load_universe_1d(xtdata, codes, today=today)
    unparsed = {s: v["degraded_reason"] for s, v in loaded.items() if "degraded_reason" in v}
    uni = {s: v for s, v in loaded.items() if s not in unparsed}
    entries: list[dict[str, Any]] = []
    below_close = 0
    below_amount = 0
    for sym, v in uni.items():
        if v["close"] < mc_cfg.min_close:
            below_close += 1
            continue
        if v["amount"] < mc_cfg.min_amount:
            below_amount += 1
            continue
        entries.append(
            {
                "code": sym,
                "prev_close": round(v["prev_close"], 3),
                "close": round(v["close"], 3),
                "amount": round(v["amount"], 2),
                "pct": round(v["pct"], 2),
            }
        )
    verdict = _dq_for_primary(mc_cfg, today, uni, len(codes), len(entries))
    out: dict[str, Any] = {  # 显式注解：字面量异构取值 ⇒ 否则 mypy 判 object 不可索引
        "date": today.isoformat(),
        "stage": "primary",
        "params": {"min_amount": mc_cfg.min_amount, "min_close": mc_cfg.min_close},
        "universe_n": len(codes),
        "entries_n": len(entries),
        "counts": {
            "no_data": len(codes) - len(loaded),
            "bar_day_unparsed": len(unparsed),
            "below_close": below_close,
            "below_amount": below_amount,
        },
        "bar_day_unparsed": dict(sorted(unparsed.items())),
        "dq": verdict.payload(),
        "last_bar_day": verdict.last_bar_day,
        "expect_bar_day": verdict.expect_bar_day,
        "entries": sorted(entries, key=lambda e: -e["amount"]),
    }
    if sector_read_failed:
        out["market_data_failure"] = "get_stock_list_in_sector"
    _stamp = date_stamp(today)
    pool_path = mc_cfg.pool_dir / f"mc_primary_{_stamp}.json"
    kept_n = _existing_primary_entries_n(pool_path)
    # ── 撤回守卫（规则 `.trae/rules/pool_write_retract_guard.md` §0/§3）────────
    # **数据源失败 ≠ 空结论**：本轮 DQ 判降级 = 取数被判失败（候选是否为 0 不论）。
    # 判据**单源 = `verdict.ok`**（SPEC v2 §5.2 唯一权威）：全失败 ⇒ DQ-2 覆盖率塌缩；
    # 部分失败（09-29 的 1503 只 no_data）⇒ DQ-2 不足；板块列表失败 ⇒ universe_n=0
    # ⇒ DQ-2 塌缩 —— 三种失败形态都被 DQ 覆盖，不另立并行谓词（防同语义双实现）。
    # 无条件原子覆写会把当日早先的良好池洗掉：全失败洗成空池（2026-09-28：3484 只
    # 被补跑洗成 0）；部分失败洗成降级部分池（2026-10-02 24h 审计 P2：旧判据
    # `len(entries) == 0` 对 entries 非零 + dq=degraded 失明，洗掉良好池且不留侧车）。
    # 反向：**有效空结论**（dq=ok）照常覆写；当日无既有良好池（kept_n 缺失/为 0）时
    # 降级结果仍照写（供诊断）。降级现场落 ``.retracted.json`` 侧车 + 心跳 + ERROR，
    # 既有良好池**逐字节不动**（中级/高级池继续消费它）。
    if not verdict.ok and kept_n is not None and kept_n > 0:
        out["note"] = "pool_write_retracted"
        out["write"] = "retracted"
        out["kept_entries_n"] = kept_n
        _write_json(mc_cfg.pool_dir / f"mc_primary_{_stamp}.retracted.json", out)
        _write_heartbeat(
            mc_cfg,
            today,
            "chain",
            {
                "stage": "primary",
                "universe_n": len(codes),
                "entries_n": len(entries),
                "dq": verdict.status,
                "last_bar_day": verdict.last_bar_day,
                "note": "pool_write_retracted",
                "kept_entries_n": kept_n,
            },
        )
        logger.error(
            "初级池本轮未达标 (dq=%s, entries=%d, no_data=%d/%d) ⇒ 撤回覆写, "
            "保留既有良好池 %d 只; 本轮诊断已落 mc_primary_%s.retracted.json",
            verdict.status,
            len(entries),
            out["counts"]["no_data"],
            len(codes),
            kept_n,
            _stamp,
        )
        return out
    _write_json(pool_path, out)
    _write_heartbeat(
        mc_cfg,
        today,
        "chain",
        {
            "stage": "primary",
            "universe_n": len(codes),
            "entries_n": len(entries),
            "dq": verdict.status,
            "last_bar_day": verdict.last_bar_day,
        },
    )
    logger.info(
        "初级池: %d/%d (剔除 close<%g %d, amount<%g %d), dq=%s last_bar_day=%s",
        len(entries),
        len(codes),
        mc_cfg.min_close,
        below_close,
        mc_cfg.min_amount,
        below_amount,
        verdict.status,
        verdict.last_bar_day or "未知",
    )
    return out


# ---- 中级池 ---------------------------------------------------------------


def _is_recent_listing(code: str, today: _dt.date, xtdata: Any, *, days: int) -> bool | Unknown:
    """上市自然日 <= days 视为次新；读取/解析异常 ⇒ ``Unknown``（三态），形态不符 ⇒ 确定 ``False``。"""
    try:
        det = xtdata.get_instrument_detail(code) or {}
    except Exception as e:
        logger.debug("次新判定 instrument_detail 失败, 按非次新: %r", e)
        return Unknown("instrument_detail 读取失败")
    od = str(det.get("OpenDate") or "").strip()
    if len(od) == 8 and od.isdigit():
        try:
            d = _dt.datetime.strptime(od, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        except ValueError as e:
            logger.debug("次新判定 OpenDate 解析失败(%s), 按非次新: %r", od, e)
            return Unknown(f"OpenDate 不可解析: {od}")
        return (today - d).days <= days
    return False


def build_intermediate(
    mc_cfg: McConfig, intel_cfg: IntelConfig, today: _dt.date, xtdata: Any = None
) -> dict[str, Any]:
    """中级池 = 初级池 ∩ 消息面主题池, 硬排除 ST/退/次新 (单标 detail 小批量)."""
    from my_trader_pkg.adapters.common.code_resolver import resolve_xt_code
    from my_trader_pkg.intel.tradability import is_banned_name, is_new_listing

    mc_cfg.ensure_dirs()
    attempt = ChainAttempt(mc_cfg, today)
    attempt_id = attempt.start()
    primary_path = mc_cfg.pool_dir / f"mc_primary_{date_stamp(today)}.json"
    try:
        primary_bytes = primary_path.read_bytes()
        primary = json.loads(primary_bytes)
        if not isinstance(primary, dict) or not isinstance(primary.get("entries"), list):
            raise ValueError("初级池内容缺少候选列表")
        if primary.get("date") != today.isoformat():
            raise ValueError("初级池内容日期与尝试日期不符")
        by_code = {str(e["code"]).split(".")[0]: e for e in primary["entries"]}
    except FileNotFoundError:
        reason = "no_primary"
    except (OSError, ValueError, KeyError, TypeError):
        reason = "primary_unreadable"
        logger.warning("初级池无可用内容 (%s)", primary_path, exc_info=True)
    else:
        reason = ""
    if reason:
        attempt.record_intermediate(attempt_id, payload=None, reason=reason)
        return {
            "date": today.isoformat(),
            "stage": "intermediate",
            "ok": False,
            "entries": [],
            "note": reason,
        }
    if xtdata is None:
        try:
            xtdata = _load_xtdata()
        except (ImportError, OSError, RuntimeError):
            reason = "xtdata_unavailable"
            attempt.record_intermediate(attempt_id, payload=None, reason=reason)
            logger.warning("中级池无法加载行情读取端", exc_info=True)
            return {"ok": False, "entries": [], "note": reason}
    theme, theme_ok = _load_theme_pool(intel_cfg)
    if not theme_ok:
        reason = "theme_pool_query_failed"
        attempt.record_intermediate(attempt_id, payload=None, reason=reason)
        return {"ok": False, "entries": [], "note": reason}
    try:
        theme_bytes = json.dumps(theme, ensure_ascii=False, sort_keys=True, allow_nan=False).encode(
            "utf-8"
        )
    except (ValueError, TypeError):
        attempt.record_intermediate(attempt_id, payload=None, reason="theme_rows_unserializable")
        raise
    # 按 code 收敛: pool_entries 主键是 event_key (= code:event_kind), 同一标的多
    # 事件簇同时活跃即多行 —— 逐行 append 会让 n=len(entries) 虚高, 使系列池的
    # eq_notional = initial_cash/n 稀释、单标仓位低于设计值 (审计 2026-08-22)。
    by_full: dict[str, dict[str, Any]] = {}
    counts = {
        "theme_n": len(theme),
        "not_in_primary": 0,
        "banned": 0,
        "new_listing": 0,
        "dup_code": 0,
    }
    for t in theme:
        plain = str(t.get("code") or "")
        p = by_code.get(plain)
        if p is None:
            counts["not_in_primary"] += 1
            continue
        full = resolve_xt_code(f"{plain}.XTQUANT")
        if not full or not str(full).endswith((".SH", ".SZ", ".BJ")):
            counts["not_in_primary"] += 1
            continue
        full = str(full)
        if is_banned_name(full, xtdata):
            counts["banned"] += 1
            continue
        recent_listing = _is_recent_listing(full, today, xtdata, days=mc_cfg.new_listing_days)
        # Unknown 按既有保守语义视同「非次新」；禁止进布尔上下文（__bool__ 抛 TypeError）。
        if is_new_listing(full, today, xtdata) or recent_listing is True:
            counts["new_listing"] += 1
            continue
        grade = str(t.get("event_grade") or "")
        prev = by_full.get(full)
        if prev is not None:
            counts["dup_code"] += 1
            if _GRADE_RANK.get(str(prev.get("event_grade") or ""), -1) >= _GRADE_RANK.get(
                grade, -1
            ):
                continue
        by_full[full] = {
            "code": full,
            "name": str(t.get("name") or ""),
            "theme_id": str(t.get("theme_id") or ""),
            "pool_tag": str(t.get("pool_tag") or ""),
            "relevance": str(t.get("relevance") or ""),
            "business_pct": t.get("business_pct"),
            "event_grade": grade,
            "reason_summary": str(t.get("reason_summary") or ""),
            "source_url": str(t.get("source_url") or ""),
            "magnitude": str(t.get("magnitude") or ""),
            "source_count": int(t.get("source_count") or 0),
            "freshness": float(t.get("freshness") or 0.0),
            "needs_review": int(t.get("needs_review") or 0),
            "prev_close": p["prev_close"],
            "close": p["close"],
            "amount": p["amount"],
            "pct": p["pct"],
        }
    entries = list(by_full.values())
    dq_block = primary.get("dq")
    out = {
        "date": today.isoformat(),
        "stage": "intermediate",
        "entries_n": len(entries),
        "counts": counts,
        "note": "",
        "source": {
            "business_day": today.isoformat(),
            "primary_sha256": hashlib.sha256(primary_bytes).hexdigest(),
            "theme_rows_sha256": hashlib.sha256(theme_bytes).hexdigest(),
        },
        "entries": entries,
    }
    if dq_block:
        out["dq"] = dq_block  # 继承初级池 DQ 判定 (系列池据此拒绝开仓)
    if not attempt.record_intermediate(attempt_id, payload=out):
        return {"ok": False, "entries": [], "note": "superseded"}
    logger.info(
        "中级池: %d/%d (剔除 非初级 %d, ST/退 %d, 次新 %d, 同码合并 %d)",
        len(entries),
        len(theme),
        counts["not_in_primary"],
        counts["banned"],
        counts["new_listing"],
        counts["dup_code"],
    )
    return out


# ---- 高级池 ---------------------------------------------------------------


def build_advanced(
    mc_cfg: McConfig,
    intel_cfg: IntelConfig,
    today: _dt.date,
    xtdata: Any = None,
    *,
    llm_call_fn: Any = None,
) -> dict[str, Any]:
    """高级池 = 中级池经专用 agent 过滤 (双 agent + 规则降级).

    收口口径 (裁-07 裁决 2026-08-29): 绿色收口 = 本函数落盘成功且 entries 非空;
    空态分级: no_intermediate = 本函数早退 (上游中级池缺失),
    advanced_empty = series 快照消费方 (_load_advanced 空判定) 的落盘注记。
    消费方以空判定+note 分级识别上游状态, 不另设绿灯概念。"""
    del xtdata  # 本阶段不读行情 (agent 输入为池元数据 + 主题情报)
    from my_trader_pkg.intel.momentum_confirm import agent_filter

    mc_cfg.ensure_dirs()
    attempt = ChainAttempt(mc_cfg, today)
    claim = attempt.start_advanced()
    inter, reason = attempt.read_intermediate(claim)
    if inter is None:
        logger.warning("高级池中级前驱不可用 (%s): %s", today, reason)
        return attempt.fail_advanced(claim, reason)
    try:
        entries, meta = agent_filter.filter_entries(
            mc_cfg, intel_cfg, today, inter["entries"], llm_call_fn=llm_call_fn
        )
        admitted = [e for e in entries if e.get("admitted")]
        for e in admitted:
            e["position_cap"] = f"{mc_cfg.position_cap_pct:g}%"
        out = {
            "date": today.isoformat(),
            "stage": "advanced",
            "filter_mode": meta["filter_mode"],
            "llm_meta": {
                "calls": meta["calls"],
                "budget_capped": meta["budget_capped"],
                "note": meta["note"],
            },
            "entries_n": len(entries),
            "admitted_n": len(admitted),
            "source": inter.get("source"),
            "entries": entries,
        }
        if dq_block := inter.get("dq"):
            out["dq"] = dq_block  # 继承初级池 DQ 判定 (系列池据此拒绝开仓)
    except Exception:
        logger.warning("高级池过滤失败 (%s)", today, exc_info=True)
        return attempt.fail_advanced(claim, "advanced_filter_failed")
    try:
        published = attempt.record_advanced(claim, out)
    except (OSError, ValueError, TypeError):
        logger.warning("高级池发布失败 (%s)", today, exc_info=True)
        return attempt.fail_advanced(claim, "advanced_publish_failed")
    if not published:
        return attempt.fail_advanced(claim, "superseded")
    logger.info(
        "高级池: admitted %d/%d (filter_mode=%s)", len(admitted), len(entries), meta["filter_mode"]
    )
    # A1 台账记账 (Agent SPEC §10.2): 高级池跑完即落一行, 失败只告警不炸链
    try:
        from my_trader_pkg.intel.agent_ledger import record as _record_run

        _record_run(
            intel_cfg.db_path,
            role="R2-fast",
            engine="intel.llm-batch",
            task="mc_advanced",
            model_tier="flash",
            status="ok",
            n_outputs=len(admitted),
            artifacts=[str(mc_cfg.pool_dir / f"advanced_{date_stamp(today)}.json")],
            evidence_ids=[],
            gate="",
            biz_date=today.isoformat(),
        )
    except Exception:
        logger.warning("agent_runs 记账失败 (mc_advanced)", exc_info=True)
    return out


def _load_advanced_doc(mc_cfg: McConfig, today: _dt.date) -> dict[str, Any] | None:
    """高级池全文 (含 dq 块); 未落盘返回 None."""
    doc, _ = ChainAttempt(mc_cfg, today).read_advanced()
    return doc


def _load_advanced(mc_cfg: McConfig, today: _dt.date) -> list[dict[str, Any]]:
    doc = _load_advanced_doc(mc_cfg, today)
    if doc is None:
        return []
    return [e for e in doc.get("entries", []) if e.get("admitted")]


# ---- 系列池 ---------------------------------------------------------------


def _series_minute(k: int) -> int:
    """系列 k 的快照分钟 (k=1 → 09:31)."""
    return 30 + k


def snapshot_series(
    mc_cfg: McConfig,
    today: _dt.date,
    k: int,
    xtdata: Any = None,
    *,
    manual: bool = False,
    now_fn: Any = None,
) -> dict[str, Any]:
    """系列 k 时点快照: 现价涨幅 >= pct_min 且未封板 → series_k 落盘.

    manual=True (series-now 测试口径): 放宽 tick 陈旧守卫 (盘后手动跑用).
    """
    from my_trader_pkg.intel.momentum_entry import momentum_fired

    publication_time = (now_fn or _cn_now_naive)()
    publication_time = (
        publication_time.replace(tzinfo=CN_TZ)
        if publication_time.tzinfo is None
        else publication_time.astimezone(CN_TZ)
    )
    mc_cfg.ensure_dirs()
    stamp = date_stamp(today)
    attempt = ChainAttempt(mc_cfg, today)
    advanced_doc, read_note = attempt.read_advanced()
    advanced = [e for e in (advanced_doc or {}).get("entries", []) if e.get("admitted")]
    dq_status = ((advanced_doc or {}).get("dq") or {}).get("status", "ok")
    if dq_status != "ok" or not advanced:
        # 上游失败拒绝开仓；合法高级池的空结论可发布为有效空池。
        note = "dq_degraded" if dq_status != "ok" else read_note or "advanced_empty"
        out: dict[str, Any] = {
            "date": today.isoformat(),
            "series": k,
            "window": series_window_label(k, mc_cfg.first_window, mc_cfg.window_step_minutes),
            "snapshot_at": publication_time.strftime("%H:%M:%S"),
            "entries_n": 0,
            "counts": {},
            "dq": dq_status,
            "note": note,
            "entries": [],
        }
        out = attempt.publish_series(
            advanced_doc,
            k,
            out,
            as_of=publication_time,
            conclusion_valid=dq_status == "ok" and advanced_doc is not None,
        )
        if dq_status != "ok":
            logger.warning("系列池 %d: 上游 DQ degraded, 拒绝开仓 (note=%s)", k, note)
        return out

    codes = [e["code"] for e in advanced]
    names = {e["code"]: str(e.get("name") or "") for e in advanced}
    quote_note = ""
    try:
        if xtdata is None:
            xtdata = _load_xtdata()
        ticks = load_full_ticks(xtdata, codes, _TICK_BATCH)
    except Exception:
        logger.warning("get_full_tick 窗口行情不可用，拒绝发布有效结论", exc_info=True)
        ticks = {}
        quote_note = "full_tick_unavailable"

    entries: list[dict[str, Any]] = []
    counts = {"below_pct_min": 0, "limit_sealed": 0, "no_quote": 0, "stale_tick": 0}
    for code in codes:
        tk = ticks.get(code)
        if not isinstance(tk, dict):
            counts["no_quote"] += 1
            continue
        # timetag 文本按宿主时区格式化（海外主机早一天），改按 epoch+CN_TZ 判定。
        if not manual and tick_beijing_day(tk) != today:
            counts["stale_tick"] += 1
            continue
        try:
            last = float(tk.get("lastPrice") or 0.0)
            lc = float(tk.get("lastClose") or 0.0)
        except (TypeError, ValueError):
            counts["no_quote"] += 1
            continue
        if not (math.isfinite(last) and math.isfinite(lc)) or last <= 0 or lc <= 0:
            counts["no_quote"] += 1
            continue
        # 复用d15同源momentum_fired；排除计数键与reason词表一致（S3方向A）。
        verdict = momentum_fired(
            price=last,
            prev_close=lc,
            pct_min=mc_cfg.pct_min,
            code=code,
            name=names[code],
            tick=tk,
        )
        if not verdict.fired:
            counts[verdict.reason] += 1
            continue
        entries.append(
            {
                "code": code,
                "name": names[code],
                "price": round(last, 3),
                "prev_close": round(lc, 3),
                "pct": round(verdict.pct, 2),
                "limit_price": round(verdict.limit, 3),
                "tick_ts": str(tk.get("timetag") or ""),
            }
        )

    # 固定1000股=10手（20260824裁决），现金不足剔除，禁止降到100股地板。
    qty_target = max(100, int(mc_cfg.buy_qty_shares) // 100 * 100)  # 股 → 整手 (U3)
    sized: list[dict[str, Any]] = []
    below_lot = 0
    for ent in entries:
        need = qty_target * float(ent["price"])
        if need <= 0 or need > mc_cfg.initial_cash:
            below_lot += 1
            continue
        ent["qty"] = qty_target
        ent["trade_notional"] = round(need, 2)
        sized.append(ent)
    counts["below_lot"] = below_lot
    entries = sized
    out = {
        "date": today.isoformat(),
        "series": k,
        "window": series_window_label(k, mc_cfg.first_window, mc_cfg.window_step_minutes),
        "snapshot_at": publication_time.strftime("%H:%M:%S"),
        "params": {
            "pct_min": mc_cfg.pct_min,
            "position_cap_pct": mc_cfg.position_cap_pct,
            "initial_cash": mc_cfg.initial_cash,
            "buy_qty_shares": mc_cfg.buy_qty_shares,
        },
        "manual": manual,
        "entries_n": len(entries),
        "counts": counts,
        "dq": "degraded" if quote_note else dq_status,
        "note": quote_note,
        "entries": entries,
    }
    out = attempt.publish_series(
        advanced_doc,
        k,
        out,
        as_of=publication_time,
        conclusion_valid=len(codes) > counts["no_quote"] + counts["stale_tick"],
    )
    logger.info("系列池 %d (%s): %d 只 (%s)", k, out["window"], len(entries), counts)
    return out


# ---- CLI ------------------------------------------------------------------


def _chain(mc_cfg: McConfig, intel_cfg: IntelConfig, today: _dt.date) -> int:
    # 入口日志置于交易日闸之前 (2026-09-24 P0): 原实现「启动过」与「根本没启动」
    # 在外部不可分辨 —— 事故当天 chain 进程实际已启动, 但日志里连一行「开始」都
    # 没有, 只能靠计划任务 State=Running 反推。
    logger.info(
        "池链开始: date=%s pid=%d 阶段=primary→intermediate→advanced",
        today.isoformat(),
        os.getpid(),
    )
    if not _is_trading_day(today):
        _write_heartbeat(mc_cfg, today, "chain", {"note": "not_trading_day"})
        logger.info("非交易日, 池链跳过: %s", today.isoformat())
        return 0
    with stall_watchdog():
        xtdata = _load_xtdata()
        logger.info("池链阶段开始: primary")
        build_primary(mc_cfg, today, xtdata)
        logger.info("池链阶段完成: primary")
        logger.info("池链阶段开始: intermediate")
        intermediate = build_intermediate(mc_cfg, intel_cfg, today, xtdata)
        if intermediate and (
            intermediate.get("ok") is False or intermediate.get("note") == "no_primary"
        ):
            return 1
        logger.info("池链阶段完成: intermediate")
        logger.info("池链阶段开始: advanced")
        advanced = build_advanced(mc_cfg, intel_cfg, today)
        if advanced and (advanced.get("ok") is False or advanced.get("note") == "no_intermediate"):
            return 1
        logger.info("池链阶段完成: advanced")
    logger.info("池链全部完成: date=%s", today.isoformat())
    return 0


def _is_trading_day(today: _dt.date) -> bool:
    """交易日闸 (exchange_calendars; 判定失败保守按交易日继续, 勿误杀)."""
    try:
        from my_trader_pkg.market.trading_session import is_trading_day

        return is_trading_day(_dt.datetime.combine(today, _dt.time(9, 30)))
    except Exception as e:
        logger.warning("交易日判定失败, 按交易日继续: %r", e)
        return True


def _bootstrap_env() -> None:
    """计划任务 bat 独立入口自加载 .env (GLM_API_KEY 等)。

    与 high_pool/horizon_pools 同款兜底 (2026-08-21 实盘缺口教训): mc 链
    计划任务不经 run_batch (那里才有 dotenv), 缺这一步 agent_filter 双
    agent 的 LLM 调用自 08-24 起全程降级规则版 (题材质量评估缺席)。

    B8-W1 (2026-08-28): 原实现 ``parents[2] / ".env"`` 指向 my_trader_pkg/.env
    (不存在), 真实 .env 在 my_trader/ (parents[3]) —— 等于从未加载过。对照
    series_worker/launcher 同款 ``load_channel_env(_cur, _cur.parent)`` 模式
    修正 (双 root 第一存在语义 + 通道 overlay)。
    """
    try:
        from pathlib import Path

        from my_trader_pkg.env_utils import load_channel_env

        _cur = (
            Path(__file__).resolve().parents[2]
        )  # my_trader_pkg/intel/momentum_confirm → my_trader_pkg
        load_channel_env(_cur, _cur.parent)
    except Exception:  # 兜底: 无 .env 时 os.environ 已有值照样工作
        logger.debug("load_channel_env 失败 (忽略)", exc_info=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="动能确认三级池/五窗口系列池构建链")
    parser.add_argument("command", choices=["chain", "advanced", "series-now", "primary"])
    parser.add_argument("--date", default="", help="YYYYMMDD (默认今日)")
    args = parser.parse_args(argv)
    # 债-07 (L14 收敛): 委托 logging_setup 统一 drop-in (与各进程入口同格式).
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_LOG_FORMAT, ensure_basic_logging

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    # PYTHONUTF8 是**进程级口径覆盖**, 权威入口 = env_utils.scoped_env
    # (.trae/rules/authority_sources.md §环境变量): 退出即还原。原
    # os.environ.setdefault 只在缺失时写入却**永不还原** —— 测试/宿主在 pytest
    # 长驻进程内直调 main() (如 tests/test_mc_env_bootstrap_20260826.py) 会把
    # UTF-8 模式永久留在宿主 env, 而宿主解释器启动早于本行、locale 仍是 cp936
    # ⇒ 后续 subprocess.run(..., text=True) 由父进程按 GBK 解子进程 UTF-8 输出
    # ⇒ reader 线程 UnicodeDecodeError ⇒ result.stderr=None（2026-09-30 S16 定位:
    # pytest-5p 分片顺序/批量态假红触发源）。
    with scoped_env("PYTHONUTF8", "1"):
        _bootstrap_env()
        try:
            mc_cfg = McConfig.from_env()
            intel_cfg = IntelConfig.from_env()
            today = (
                _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
                if args.date
                else _cn_today()
            )
            if args.command == "chain":
                return _chain(mc_cfg, intel_cfg, today)
            if args.command == "primary":
                build_primary(mc_cfg, today)
                return 0
            if args.command == "advanced":
                advanced = build_advanced(mc_cfg, intel_cfg, today)
                return int(
                    bool(
                        advanced
                        and (
                            advanced.get("ok") is False or advanced.get("note") == "no_intermediate"
                        )
                    )
                )
            # series-now: 手动全窗口快照 (测试口径, 放宽陈旧守卫)
            xtdata = _load_xtdata()
            for k in SERIES:
                snapshot_series(mc_cfg, today, k, xtdata, manual=True)
            return 0
        except Exception:
            # 计划任务跑在 pythonw (stderr 被吞), 崩溃 traceback 必须自落文件
            logger.error("池链执行异常 (traceback 见 logs/mc_pool_chain_error.log)", exc_info=True)
            import traceback

            err_dir = runtime_log_dir(root=Path(__file__).resolve().parents[3])
            try:
                err_dir.mkdir(parents=True, exist_ok=True)
                with (err_dir / "mc_pool_chain_error.log").open("a", encoding="utf-8") as f:
                    f.write(f"--- {_project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat()} ---\n")
                    f.write(traceback.format_exc())
            except OSError:
                logger.error("崩溃日志写入失败", exc_info=True)
            return 1


__all__ = [
    "build_primary",
    "build_intermediate",
    "build_advanced",
    "snapshot_series",
    "main",
]

if __name__ == "__main__":
    import sys

    sys.exit(main())
