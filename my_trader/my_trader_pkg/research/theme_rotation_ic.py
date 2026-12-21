"""题材轮动 IC 标定 (回测总装 SPEC §6 T4b 消费形态, J-05 / Z-5, 2026-09-13).

执行方案权威: ``docs/九大域留白接口J01-05执行方案_SPEC_20260913.md`` §5。
试点点火闸 (裁-12 裁决点): chain_map_snapshots 交易日数 ≥ 20 —— 当前 11/20
积累中, 达标点 ≈09-25~28, 达标前试点拒绝。确认位: **2026-09-13 用户裁决
「全部启用」** —— 缺省即确认 (裁-12 试点裁决点已行使), 显式置非 ``"1"``
值仍视为未确认 (严格语义不变, 可单点撤回)。
确认位读取经 ``env_utils.env_truthy_strict_one`` (环境变量访问权威入口,
authority_sources.md 直读白名单): 严格 ``"1"`` 语义 —— ``true``/``yes``/``on``/
``01`` 一律视为未确认 (防误触); helper 内部 strip, 故首尾空白包裹的 ``"1"``
亦算确认 (该 strip 口径与确认位的 env 读法已在执行方案 SPEC §5 登记 —— 原文
「用户确认位=config 旗标」是**口径简称**, 实现刻意不经 ConfigManager: 其 BOOL
归一化会把 ``"1"`` 变 ``"True"`` 击穿严格比较)。本模块禁裸读 ``os.environ``
(棘轮 ``code_debt_env_bypass`` 对本文件 ceiling=0)。

口径三列 (fail-visible, 总装 SPEC §6 T4b 定稿, 逐日披露):
- asof_pool_version        = pool_series trade_date (池生效日)
- asof_intensity_version   = chain_map_snapshots 中 ≤ 池日 的最新 d (强度版本日)
- theme_ids_source         = {snapshot: theme_ids 非空行数, honest_empty: 空行数}
  (universe 层无题材概念, 如实空 —— 禁回填默认值)

前视零容忍: ``theme_db.get_theme_intensity`` SQL 强制 date ≤ D (盘中不得读
当日强度); 本模块逐日以池日 as-of 调用, 契约钉见 tests (时间旅行钉 + 诚实空钉)。

只读纪律: 生产库一律 ``store.read_only_rows`` 读、PoolSeriesStore 只做查询
(本模块零写入口, 不构造不迁移生产 schema)。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import math
from datetime import date
from pathlib import Path
from typing import Any, Callable

logger = logging.getLogger("research.theme_rotation_ic")

PILOT_MIN_SNAPSHOT_DAYS = 20  # 点火闸: chain_map_snapshots 交易日数 (总装 SPEC §6 T4b)


def snapshot_days(intel_db_path: str | Path) -> list[str]:
    """chain_map_snapshots 已有切片的交易日列表 (升序; 只读)."""
    from my_trader_pkg.intel.store import read_only_rows

    rows = read_only_rows(intel_db_path, "SELECT DISTINCT d FROM chain_map_snapshots ORDER BY d")
    return [str(r[0]) for r in rows]


def pilot_gate(
    intel_db_path: str | Path, *, min_days: int = PILOT_MIN_SNAPSHOT_DAYS
) -> dict[str, Any]:
    """点火闸判据: 积累达标检查 (N=20 机械判据, 总装 SPEC §6 T4b)."""
    days = snapshot_days(intel_db_path)
    return {
        "gate": "theme_ic_pilot",
        "snapshot_days": len(days),
        "required_days": min_days,
        "met": len(days) >= min_days,
        "first": days[0] if days else None,
        "last": days[-1] if days else None,
    }


def intensity_version_for(snap_days: list[str], pool_day: str) -> str | None:
    """口径列 asof_intensity_version: ≤ 池日 的最新快照日 (无 → None 诚实空)."""
    return max((d for d in snap_days if d <= pool_day), default=None)


def _rank_ic(xs: list[float], ys: list[float]) -> float | None:
    """截面 rank IC (Spearman, 按日单截面小数组).

    与 factor_metrics 的面板级 pandas 助手 (DataFrame 逐日 min10 列) 粒度不同
    (本模块题材截面通常 2~100 条), 独立实现; 样本 <2 或秩方差为 0 → None。
    """
    n = len(xs)
    if n < 2:
        return None

    def _avg_rank(vals: list[float]) -> list[float]:
        order = sorted(range(n), key=lambda i: vals[i])
        ranks = [0.0] * n
        i = 0
        while i < n:
            j = i
            while j + 1 < n and vals[order[j + 1]] == vals[order[i]]:
                j += 1
            avg = (i + j) / 2.0 + 1.0
            for k in range(i, j + 1):
                ranks[order[k]] = avg
            i = j + 1
        return ranks

    rx, ry = _avg_rank(xs), _avg_rank(ys)
    mx, my = sum(rx) / n, sum(ry) / n
    cov = sum((rx[i] - mx) * (ry[i] - my) for i in range(n))
    vx = sum((x - mx) ** 2 for x in rx)
    vy = sum((y - my) ** 2 for y in ry)
    if vx <= 0.0 or vy <= 0.0:
        return None
    return cov / math.sqrt(vx * vy)


def xtdata_forward_returns(xtdata: Any) -> Callable[[str, date, int], float | None]:
    """生产取数器: code 自 day 收盘起 horizon 个交易日的收益 % (停牌/缺数 → None).

    1d 历史 [start,end] 双闭区间取 day..day+h 共 h+1 根; 复用 code_resolver
    后缀路由权威与 ebb_backtest 的 DataFrame tolist() 纪律。
    """

    def _fwd(code: str, day: date, horizon: int) -> float | None:
        if xtdata is None:
            return None
        try:
            from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
            from my_trader_pkg.market.trading_session import next_trading_day

            sym = route_plain_to_xt_symbol(code)
            if not sym:
                return None
            end = day
            for _ in range(horizon):
                end = next_trading_day(end)
            rows = xtdata.get_market_data_ex(
                ["close"],
                [sym],
                period="1d",
                start_time=day.strftime("%Y%m%d"),
                end_time=end.strftime("%Y%m%d"),
                count=-1,
                # 回测需保留停牌/缺数事实，否则合成 bar 会把收益误算为 0%。
                fill_data=False,
            )
            df = (rows or {}).get(sym)
            if df is None or len(df) < horizon + 1:
                return None
            closes = df["close"].tolist()
            base, last = closes[-horizon - 1], closes[-1]
            if not all(math.isfinite(v) and v > 0 for v in (base, last)):
                # NaN/Inf 兜底 (xtdata 停牌/缺口可下发 NaN 行): 报告 allow_nan=False
                # 遇 NaN 炸整轮, 必须在此拦下。
                return None
            return (last / base - 1.0) * 100.0
        except Exception as exc:
            logger.debug("前向收益获取失败 %s %s h=%d: %s", code, day, horizon, exc)
            return None

    return _fwd


def theme_rotation_ic(
    pool_db: str | Path,
    intel_db: str | Path,
    *,
    start: date | str | None = None,
    end: date | str | None = None,
    horizons: tuple[int, ...] = (1, 5),
    returns_fn: Callable[[str, date, int], float | None] | None = None,
) -> dict[str, Any]:
    """按池日 as-of 的题材分层截面 rank IC (逐日 + 汇总).

    returns_fn(code, day, horizon) 注入 (测试替身 / xtdata_forward_returns);
    返回: 逐日口径三列 + 各 horizon 的 IC 序列与 mean IC / ICIR / 样本日数 +
    血缘计数 (`skipped_blocked_sections` / `skipped_blocked_days` /
    `lineage_unknown_sections`)。

    多日聚合血缘 (WO-33 下游接线, 2026-11-20): 池日实际消费的强度截面若为
    `promotion_eligible=False` / `execution_blocked=True` 的补算/重建截面,
    整日排除、不进 `daily` 也不进 IC, 并计入 `skipped_blocked_sections`;
    缺失血缘行按可用放行但计入 `lineage_unknown_sections` (不静默)。
    缺历史决策输入的近似回放整日排除，日期记入 `skipped_approximate_pool_days`。
    """
    from my_trader_pkg.intel.pool_series import PoolSeriesStore, is_approximate_replay
    from my_trader_pkg.intel.store import LINEAGE_UNKNOWN, read_intensity_day_eligibility
    from my_trader_pkg.intel.theme_db import get_theme_intensity, resolve_intensity_snapshot_day

    if returns_fn is None:
        raise ValueError("returns_fn 必填 —— 生产用 xtdata_forward_returns(xtdata), 测试注入替身")

    store = PoolSeriesStore(pool_db)
    snap = snapshot_days(intel_db)
    ic_series: dict[int, list[float]] = {h: [] for h in horizons}
    daily: list[dict[str, Any]] = []
    snapshot_total = 0
    honest_empty_total = 0
    skipped_blocked_sections = 0
    skipped_blocked_days: list[str] = []
    skipped_approximate_pool_days: list[str] = []
    lineage_unknown_sections = 0
    try:
        for d in store.dates(start=start, end=end):
            iso = d.isoformat()
            pool_rows = store.members(iso)
            if any(is_approximate_replay(row) for row in pool_rows):
                skipped_approximate_pool_days.append(iso)
                continue
            snapshot_day = resolve_intensity_snapshot_day(iso, intel_db)
            if snapshot_day is not None:
                eligible, reason = read_intensity_day_eligibility(intel_db, snapshot_day)
                if not eligible:
                    skipped_blocked_sections += 1
                    skipped_blocked_days.append(iso)
                    logger.warning(
                        "题材轮动 IC 排除 %s: 其强度截面 %s 为 %s (promotion_eligible=false)",
                        iso,
                        snapshot_day,
                        reason,
                    )
                    continue
                if reason == LINEAGE_UNKNOWN:
                    lineage_unknown_sections += 1
            theme_codes: dict[str, set[str]] = {}
            snap_n = 0
            honest = 0
            for r in pool_rows:
                try:
                    ids = json.loads(r["theme_ids"] or "[]")
                except ValueError:
                    ids = []
                if not ids:
                    honest += 1
                    continue
                snap_n += 1
                for t in ids:
                    theme_codes.setdefault(str(t), set()).add(str(r["code"]))
            for h in horizons:
                xs: list[float] = []
                ys: list[float] = []
                for t, codes in theme_codes.items():
                    ti = get_theme_intensity(t, iso, intel_db)
                    if ti is None:
                        continue
                    fwd = [v for v in (returns_fn(c, d, h) for c in sorted(codes)) if v is not None]
                    if not fwd:
                        continue
                    xs.append(float(ti["composite"]))
                    ys.append(sum(fwd) / len(fwd))
                ic = _rank_ic(xs, ys)
                if ic is not None:
                    ic_series[h].append(ic)
            snapshot_total += snap_n
            honest_empty_total += honest
            daily.append(
                {
                    "date": iso,
                    "asof_pool_version": iso,
                    "asof_intensity_version": intensity_version_for(snap, iso),
                    "theme_ids_source": {"snapshot": snap_n, "honest_empty": honest},
                    "themes_n": len(theme_codes),
                }
            )
    finally:
        store.close()
    summary: dict[str, Any] = {"days": len(daily)}
    for h in horizons:
        seq = ic_series[h]
        summary[f"h{h}"] = {
            "ic_n": len(seq),
            "mean_ic": (sum(seq) / len(seq)) if seq else None,
            "ic_std": (
                (sum((v - sum(seq) / len(seq)) ** 2 for v in seq) / len(seq)) ** 0.5
                if seq
                else None
            ),
        }
    return {
        "daily": daily,
        "summary": summary,
        "theme_ids_source_total": {"snapshot": snapshot_total, "honest_empty": honest_empty_total},
        "skipped_blocked_sections": skipped_blocked_sections,
        "skipped_blocked_days": skipped_blocked_days,
        "skipped_approximate_pool_days": skipped_approximate_pool_days,
        "lineage_unknown_sections": lineage_unknown_sections,
    }


def main(argv: list[str] | None = None) -> int:
    """CLI: --gate 点火闸判据 / --pilot 试点运行 (确认位缺省已确认; 闸达标才点火)."""
    import argparse

    from my_trader_pkg.common.logging_setup import (
        _INTEL_BATCH_LOG_FORMAT,
        ensure_basic_logging,
    )
    from my_trader_pkg.env_utils import env_str, env_truthy_strict_one
    from my_trader_pkg.intel.config import IntelConfig

    parser = argparse.ArgumentParser(description="题材轮动 IC 标定 (T4b 试点)")
    parser.add_argument("--gate", action="store_true", help="只输出点火闸判据")
    parser.add_argument("--pilot", action="store_true", help="跑试点 (需确认位+闸达标)")
    parser.add_argument("--start", default="", help="YYYYMMDD (默认池序列最早)")
    parser.add_argument("--end", default="", help="YYYYMMDD (默认池序列最晚)")
    parser.add_argument("--horizon", type=int, default=5, help="前向收益窗口 (交易日)")
    args = parser.parse_args(argv)
    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    cfg = IntelConfig.from_env()
    intel_db: Path = cfg.db_path
    pool_db: Path = cfg.data_dir.parent / "intel_replay" / "pool_series.sqlite"

    if args.gate:
        print(json.dumps(pilot_gate(intel_db), ensure_ascii=False, allow_nan=False))
        return 0
    if not args.pilot:
        parser.error("须给 --gate 或 --pilot")

    # 2026-09-13 用户裁决「全部启用」: 确认位缺省即确认 (裁-12 试点裁决点已
    # 由用户行使); 显式置非 "1" 值仍视为未确认 (严格语义不变, 可单点撤回)。
    pilot_raw = env_str("THEME_IC_PILOT")
    if pilot_raw and not env_truthy_strict_one("THEME_IC_PILOT"):
        parser.error("试点确认位被显式置非 1 (2026-09-13 裁决后缺省即确认; 置 1 恢复)")
    gate = pilot_gate(intel_db)
    if not gate["met"]:
        print(json.dumps(gate, ensure_ascii=False, allow_nan=False))
        logger.error(
            "点火闸未达标 (%d/%d), 试点拒绝 (积累不足不动工)",
            gate["snapshot_days"],
            gate["required_days"],
        )
        return 1

    from xtquant import xtdata as _xt

    start = _dt.date.fromisoformat(args.start) if args.start else None
    end = _dt.date.fromisoformat(args.end) if args.end else None
    out = theme_rotation_ic(
        pool_db,
        intel_db,
        start=start,
        end=end,
        horizons=(args.horizon,),
        returns_fn=xtdata_forward_returns(_xt),
    )
    print(json.dumps(out, ensure_ascii=False, allow_nan=False, default=str))
    return 0
