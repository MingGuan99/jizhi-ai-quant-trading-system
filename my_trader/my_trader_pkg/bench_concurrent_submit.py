"""并发下单压测 — 多策略实例并发提交订单场景.

模拟 10 个策略实例并发提交订单（threading），测量锁竞争下的 P99 延迟，
验证无死锁、无订单丢失。输出 JSON 与 bench_order_path.py 格式一致。

用法:
    .venv/Scripts/python.exe python/bench_concurrent_submit.py
    .venv/Scripts/python.exe python/bench_concurrent_submit.py --iterations 500 \
        --out reports/bench/concurrent.json
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import threading
import time
from pathlib import Path

_CUR = Path(__file__).resolve().parent
_ROOT = _CUR.parent
for _p in (_ROOT,):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

DEFAULT_ITERATIONS = 200
NUM_STRATEGIES = 10


def percentile(data: list[float], pct: float) -> float:
    if not data:
        return 0.0
    s = sorted(data)
    k = (len(s) - 1) * pct / 100
    lo = int(k)
    hi = min(lo + 1, len(s) - 1)
    frac = k - lo
    return s[lo] * (1 - frac) + s[hi] * frac


class MockOrderGateway:
    """模拟订单网关，含锁竞争（模拟真实风控检查路径）."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._order_count = 0
        self._orders: list[dict] = []

    def submit_order(self, strategy_id: str, order_spec: dict) -> int:
        """模拟下单：获取锁 → 风控检查 → 分配 order_id → 释放锁."""
        with self._lock:
            # 模拟风控检查耗时（~1-5μs 的计算）
            _risk_check(order_spec)
            self._order_count += 1
            order_id = self._order_count
            self._orders.append(
                {
                    "order_id": order_id,
                    "strategy_id": strategy_id,
                    "ts": time.perf_counter_ns(),
                }
            )
            return order_id

    @property
    def total_orders(self) -> int:
        return self._order_count


def _risk_check(spec: dict) -> None:
    """模拟风控检查计算（非空操作，制造真实 CPU 开销）."""
    qty = spec.get("quantity", 100)
    price = spec.get("price", 10.0)
    notional = qty * price
    # 模拟多次比较判断
    if notional > 50000:
        _ = notional * 0.001
    if qty > 1000:
        _ = qty // 100


def run_strategy_worker(
    gateway: MockOrderGateway,
    strategy_id: str,
    iterations: int,
    latencies: list[float],
    barrier: threading.Barrier,
) -> None:
    """单个策略实例的下单循环."""
    barrier.wait()  # 同步启动，制造最大并发压力
    for i in range(iterations):
        spec = {
            "instrument_id": "002261.SZ",
            "side": "BUY" if i % 2 == 0 else "SELL",
            "quantity": 100 * (1 + i % 10),
            "price": 10.0 + (i % 100) * 0.01,
        }
        t0 = time.perf_counter_ns()
        gateway.submit_order(strategy_id, spec)
        t1 = time.perf_counter_ns()
        latencies.append(t1 - t0)


def run_bench(iterations: int = DEFAULT_ITERATIONS) -> dict:
    """运行并发下单压测."""
    gateway = MockOrderGateway()
    barrier = threading.Barrier(NUM_STRATEGIES)
    all_latencies: list[list[float]] = [[] for _ in range(NUM_STRATEGIES)]
    threads: list[threading.Thread] = []

    for idx in range(NUM_STRATEGIES):
        sid = f"strategy_{idx:02d}"
        t = threading.Thread(
            target=run_strategy_worker,
            args=(gateway, sid, iterations, all_latencies[idx], barrier),
        )
        threads.append(t)

    t_start = time.perf_counter()
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    t_total = time.perf_counter() - t_start

    # 验证无死锁（所有线程完成）
    alive = [t for t in threads if t.is_alive()]
    if alive:
        print(f"FATAL: {len(alive)} 个线程未结束（疑似死锁）")
        sys.exit(1)

    # 合并延迟数据
    merged: list[float] = []
    for lat_list in all_latencies:
        merged.extend(lat_list)

    # 验证无订单丢失
    expected_total = NUM_STRATEGIES * iterations
    actual_total = gateway.total_orders
    if actual_total != expected_total:
        print(f"FATAL: 订单丢失! 期望 {expected_total}, 实际 {actual_total}")
        sys.exit(1)

    # 计算统计
    p50 = percentile(merged, 50)
    p95 = percentile(merged, 95)
    p99 = percentile(merged, 99)
    mean = statistics.mean(merged) if merged else 0.0
    throughput = expected_total / t_total if t_total > 0 else 0.0

    result = {
        "test": "concurrent_submit",
        "num_strategies": NUM_STRATEGIES,
        "iterations_per_strategy": iterations,
        "total_orders": actual_total,
        "total_time_sec": round(t_total, 4),
        "throughput_ops_sec": round(throughput, 1),
        "p50_ns": round(p50, 1),
        "p95_ns": round(p95, 1),
        "p99_ns": round(p99, 1),
        "mean_ns": round(mean, 1),
        "no_deadlock": True,
        "no_order_loss": True,
    }
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="并发下单压测")
    parser.add_argument("--iterations", type=int, default=DEFAULT_ITERATIONS)
    parser.add_argument("--out", type=str, default=None)
    args = parser.parse_args()

    print(f"=== 并发下单压测 ({NUM_STRATEGIES} 策略 × {args.iterations} 次) ===")
    result = run_bench(args.iterations)

    print(f"  总订单: {result['total_orders']}")
    print(f"  总耗时: {result['total_time_sec']}s")
    print(f"  吞吐: {result['throughput_ops_sec']:.0f} ops/s")
    print(f"  P50: {result['p50_ns']:.0f}ns")
    print(f"  P95: {result['p95_ns']:.0f}ns")
    print(f"  P99: {result['p99_ns']:.0f}ns")
    print(f"  Mean: {result['mean_ns']:.0f}ns")
    print(f"  死锁: {'无' if result['no_deadlock'] else '有!'}")
    print(f"  订单丢失: {'无' if result['no_order_loss'] else '有!'}")

    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(result, indent=2, allow_nan=False), encoding="utf-8")
        print(f"\n结果已写入: {out_path}")

    print("\n=== 并发下单压测 PASS ===")


if __name__ == "__main__":
    main()
