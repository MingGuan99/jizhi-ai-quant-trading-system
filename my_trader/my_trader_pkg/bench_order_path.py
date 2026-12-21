"""下单热路径 latency 压测（P2-18）.

Standalone script，不依赖 pytest-benchmark / 真柜台，只测 Python 层 + 风控
叠加后的开销.回答两个问题：

  1. 风控接通前后的 latency 差是多少？（MT_RISK_GUARD_ENABLED=0 vs 1）
  2. T+1 / 时段判定 / NetExposureGuard.check_can_trade 各自占多少 ns？

使用
----
::

    MT_LIVE_TRADING_ALLOW=0 .venv/Scripts/python.exe python/bench_order_path.py

    # 自定义迭代次数 / 输出 JSON
    MT_BENCH_ITERATIONS=20000 \\
        .venv/Scripts/python.exe python/bench_order_path.py --out reports/bench/order_path.json

输出
----
- 终端表格：每个组件 P50 / P95 / P99 / mean (ns/μs)
- 可选 JSON artifact 给 CI 跟踪 latency 趋势

设计取舍
--------
本工具测的是**Python 层 + 风控判断**，不含 Rust FFI submit_order（那是 ~13ms 网络
RTT，已实测）.问的不是"端到端多快"而是"我们叠的风控/检查逻辑增加了多少开销".
"""

from __future__ import annotations
from typing import Any

import argparse
import json
import logging
import os
import statistics
import sys
import time
from my_trader_pkg.common.tz_utils import now_cn
from decimal import Decimal
from pathlib import Path

# sys.path 自举必须在 from clock 之前:
# 云效 runner 的 python-embed 为 isolated 模式 (._pth 固定 sys.path,
# 脚本目录/cwd 不自动入路), 依赖 脚本目录作 sys.path[0] 会 ModuleNotFoundError
# (2026-08-17 hft-perf-gate 首跑实证, 495793168)。
_CUR = Path(__file__).resolve().parent
_ROOT = _CUR.parent
for _p in (_ROOT,):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

from my_trader_pkg.common.clock import clock
from my_trader_pkg.common.logging_setup import ensure_basic_logging

ensure_basic_logging(level=logging.WARNING)  # 静默业务日志，避免污染 latency 数据
logger = logging.getLogger("bench")


def percentile(data: list[float], pct: float) -> float:
    if not data:
        return 0.0
    s = sorted(data)
    k = (len(s) - 1) * pct / 100
    lo = int(k)
    hi = min(lo + 1, len(s) - 1)
    frac = k - lo
    return s[lo] * (1 - frac) + s[hi] * frac


def measure(name: str, fn: Any, iterations: int) -> dict:
    """跑 iterations 次 fn()，返回每个调用的 latency 统计（ns）."""
    # warm-up
    for _ in range(min(100, iterations)):
        fn()

    samples: list[float] = []
    for _ in range(iterations):
        t0 = clock.perf_ns()
        fn()
        samples.append(clock.perf_ns() - t0)

    return {
        "name": name,
        "iterations": iterations,
        "p50_ns": int(percentile(samples, 50)),
        "p90_ns": int(percentile(samples, 90)),
        "p95_ns": int(percentile(samples, 95)),
        "p99_ns": int(percentile(samples, 99)),
        "mean_ns": int(statistics.mean(samples)),
        "min_ns": min(samples),
        "max_ns": max(samples),
    }


def fmt_ns(ns: int) -> str:
    if ns < 1_000:
        return f"{ns}ns"
    if ns < 1_000_000:
        return f"{ns / 1_000:.2f}μs"
    if ns < 1_000_000_000:
        return f"{ns / 1_000_000:.2f}ms"
    return f"{ns / 1_000_000_000:.2f}s"


def print_table(results: list[dict]) -> None:
    print()
    print("=" * 92)
    print(f"{'Component':<40} {'P50':>10} {'P95':>10} {'P99':>10} {'Mean':>10} {'Iter':>10}")
    print("-" * 92)
    for r in results:
        print(
            f"{r['name']:<40} "
            f"{fmt_ns(r['p50_ns']):>10} "
            f"{fmt_ns(r['p95_ns']):>10} "
            f"{fmt_ns(r['p99_ns']):>10} "
            f"{fmt_ns(r['mean_ns']):>10} "
            f"{r['iterations']:>10,}"
        )
    print("=" * 92)


def main() -> Any:
    # L-10 修复 (2026-07-16): bench 进程不应污染调用方 MT_STATE_DB.
    # 原实现直接 os.environ["MT_STATE_DB"] = ... 后从不还原, 导致 bench 跑完后
    # 后续同进程逻辑误用临时 bench_t1.db. 这里用 try/finally 包裹保证还原.
    _orig_state_db = os.environ.get("MT_STATE_DB")
    try:
        return _run_bench()
    finally:
        if _orig_state_db is None:
            os.environ.pop("MT_STATE_DB", None)
        else:
            os.environ["MT_STATE_DB"] = _orig_state_db


def _run_bench() -> int:
    ap = argparse.ArgumentParser(description="下单热路径 latency 压测")
    ap.add_argument(
        "--iterations", type=int, default=int(os.environ.get("MT_BENCH_ITERATIONS", "10000"))
    )
    ap.add_argument("--out", default="", help="输出 JSON 路径")
    args = ap.parse_args()

    iter_n = args.iterations
    print(f"\n>>> 下单热路径 latency 压测（每项 {iter_n:,} 次）\n")

    results: list[dict] = []

    # ─── 1. trading_session 判定 ────────────────────────────────────
    from my_trader_pkg.market.trading_session import (
        can_cancel_now,
        current_phase,
        is_continuous_session,
    )

    results.append(measure("trading_session.current_phase", current_phase, iter_n))
    results.append(measure("trading_session.is_continuous_session", is_continuous_session, iter_n))
    results.append(measure("trading_session.can_cancel_now", can_cancel_now, iter_n))

    # ─── 2. EnginePositionGuard T+1 检查 ──────────────────────────
    import tempfile

    from my_trader_pkg.risk.engine_position_guard import EnginePositionGuard

    db_path = Path(tempfile.gettempdir()) / "bench_t1.db"
    if db_path.exists():
        db_path.unlink()
    os.environ["MT_STATE_DB"] = str(db_path)
    from my_trader_pkg.engine.persistence import reset_pool_for_tests

    reset_pool_for_tests(Path(str(db_path)))
    guard = EnginePositionGuard()
    guard.on_trade("600000.SH", "BUY", 1000, Decimal("10.0"), Decimal(0), "", "")

    def t1_check_pass() -> Any:
        return guard.check_can_sell_t_plus_1("600519.SH", 100)  # 不同标的、可卖 0

    def t1_check_blocked() -> Any:
        return guard.check_can_sell_t_plus_1("600000.SH", 500)  # 当日买入，应拒

    results.append(
        measure("EnginePositionGuard.check_can_sell_t_plus_1 (pass)", t1_check_pass, iter_n)
    )
    results.append(
        measure("EnginePositionGuard.check_can_sell_t_plus_1 (blocked)", t1_check_blocked, iter_n)
    )

    # ─── 3. NetExposureGuard 组合层风控 ───────────────────────────
    from my_trader_pkg.risk.net_exposure_guard import NetExposureGuard

    neg = NetExposureGuard(
        max_net_exposure=Decimal(100000),
        max_gross_exposure=Decimal(200000),
    )
    neg.set_initial_equity(Decimal(100000))
    neg.update_position("600000.SH", 200, Decimal("8.0"))
    from my_trader_pkg.market.market_data_view import inject_test_prices

    inject_test_prices({"600000.SH": Decimal("8.0")})

    def neg_pass() -> Any:
        return neg.check_can_trade("600519.SH", "BUY", 100, Decimal("100.0"))

    def neg_blocked() -> Any:
        # 故意触发 net exposure 上限
        return neg.check_can_trade("600519.SH", "BUY", 100000, Decimal("100.0"))

    results.append(measure("NetExposureGuard.check_can_trade (pass)", neg_pass, iter_n))
    results.append(measure("NetExposureGuard.check_can_trade (blocked)", neg_blocked, iter_n))
    results.append(
        measure(
            "NetExposureGuard.on_trade",
            lambda: neg.on_trade("600000.SH", "BUY", 100, Decimal("8.0")),
            iter_n,
        )
    )

    # ─── 4. 组合：完整 pre-trade check 链（风控 + T+1 + 时段） ─────
    # 用 MT_TEST_NOW_CN 强制让 trading_session 认为当前是连续竞价时段，
    # 避免 bench 在收盘后跑时被 "not_continuous" 早期 return 假象遮蔽真实成本.
    os.environ["MT_TEST_NOW_CN"] = "2026-04-29T10:30:00"

    def full_pretrade() -> Any:
        if not is_continuous_session():
            return False, "not_continuous"
        ok1, _ = guard.check_can_sell_t_plus_1("600519.SH", 100)
        if not ok1:
            return False, "t+1"
        ok2, _ = neg.check_can_trade("600519.SH", "BUY", 100, Decimal("100.0"))
        return ok2, "ok"

    results.append(
        measure("FULL pre-trade chain (session + T+1 + NetExposure)", full_pretrade, iter_n)
    )
    os.environ.pop("MT_TEST_NOW_CN", None)

    # ─── 5. baseline：dict 操作（参考底线） ────────────────────────
    d = {"a": 1, "b": 2, "c": 3}
    results.append(measure("[baseline] dict.get", lambda: d.get("a", 0), iter_n))
    results.append(measure("[baseline] time.perf_counter_ns", time.perf_counter_ns, iter_n))

    # ─── 输出 ──────────────────────────────────────────────────────
    print_table(results)

    # 关键派生指标
    full_p99 = next((r["p99_ns"] for r in results if "FULL pre-trade" in r["name"]), 0)
    print(
        f"\n关键结论：完整 pre-trade chain P99 = {fmt_ns(full_p99)}"
        f"\n相对真柜台 RTT 13ms = {full_p99 / 13_000_000 * 100:.2f}%"
    )

    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        artifact = {
            "generated_at": now_cn().isoformat(timespec="seconds"),
            "iterations": iter_n,
            "results": results,
            "full_pretrade_p99_ns": full_p99,
        }
        out_path.write_text(
            json.dumps(artifact, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
        )
        print(f"\nJSON artifact: {out_path}")

    return 0


if __name__ == "__main__":
    sys.exit(main())
