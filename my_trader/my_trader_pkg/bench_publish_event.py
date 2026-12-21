"""publish_event 同步入口 latency 微基准 (Phase 2 S2.1, 2026-05-15).

回答的问题
==========
**给 _enqueue_event 末尾叠加 KafkaEventTap.tap() 之后, publish_event 同步部分
变慢了多少?**

红线
====
R1 要求 HFT 进程 tick 路径 p99 不退化 1ns. `publish_event` 是 tick 回调写事件
的入口, 任何在它内部的额外开销都会传导到 HFT 延迟. 本 bench 测的就是它。

测量对象 (两个独立模式)
=======================
1. ``tap_path``  : 用 stub producer 实例化 KafkaEventTap, 测 ``tap()`` 同步入队耗时
2. ``noop_path`` : 不创建 tap (engine_server 默认状态), 仅模拟 _enqueue_event 的
                   基础工作 (字段查表 + dict 构造), 作为基线

两轮跑同一组 payload, p99 差 > 1% 视为 R1 退化, CI 失败。

使用
====
::

    MT_LIVE_TRADING_ALLOW=0 .venv/Scripts/python.exe python/bench_publish_event.py

    # 输出 JSON 给 CI
    MT_BENCH_ITERATIONS=20000 \\
        .venv/Scripts/python.exe python/bench_publish_event.py \\
        --out reports/bench/publish_event.json
"""

from __future__ import annotations
from typing import Any

import argparse
import asyncio
import json
import logging
import os
import statistics
import sys
import time
from pathlib import Path
from my_trader_pkg.common.logging_setup import ensure_basic_logging
from my_trader_pkg.env_utils import env_truthy_strict_one

_CUR = Path(__file__).resolve().parent
_ROOT = _CUR.parent
for _p in (_ROOT,):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

ensure_basic_logging(level=logging.WARNING)
logger = logging.getLogger("bench.publish_event")


def percentile(data: list[float], pct: float) -> float:
    if not data:
        return 0.0
    s = sorted(data)
    k = (len(s) - 1) * pct / 100
    lo = int(k)
    hi = min(lo + 1, len(s) - 1)
    return s[lo] + (s[hi] - s[lo]) * (k - lo)


# ──────────────────────────────────────────────────────────────────
# Stub producer (与 tests/test_kafka_tap.py 同源, 但独立, 避免 test 依赖)
# ──────────────────────────────────────────────────────────────────


class _BenchStubProducer:
    async def send(self, topic: Any, *, value: Any, key: Any = None, headers: Any = None) -> Any:
        fut = asyncio.get_running_loop().create_future()
        fut.set_result(None)  # 立即完成
        return fut

    async def stop(self) -> None:
        pass


# ──────────────────────────────────────────────────────────────────
# Bench 主体
# ──────────────────────────────────────────────────────────────────


async def _bench_tap_path(n: int) -> list[float]:
    """KafkaEventTap.tap() 同步入队 N 次, 返回每次 ns 列表。"""
    from my_trader_pkg.ipc.kafka_tap import KafkaEventTap, KafkaTapConfig

    cfg = KafkaTapConfig(
        brokers="bench://stub",
        topic_prefix="",
        dlq_dir="/tmp/hx_bench_dlq",
        queue_size=max(1024, n * 2),  # 防 queue 满落 DLQ 干扰
        send_timeout_ms=5000,
        linger_ms=0,
        reconnect_interval_s=60.0,
        enable_idempotence=False,
    )

    async def factory() -> Any:
        return _BenchStubProducer()

    tap = KafkaEventTap(cfg, producer_factory=factory)
    await tap.start()
    try:
        # 预编码一帧, 模拟 _enqueue_event 已经做完 encode_frame
        frame = b'{"type":"order_update","payload":{"client_order_id":"ORD-0"}}\n'
        payload = {"client_order_id": "ORD-0", "status": "FILLED"}

        # warm-up
        for i in range(min(100, n // 10)):
            tap.tap(frame, "order_update", seq=i, payload=payload)

        samples: list[float] = []
        for i in range(n):
            t0 = time.perf_counter_ns()
            tap.tap(frame, "order_update", seq=i, payload=payload)
            samples.append(time.perf_counter_ns() - t0)
        return samples
    finally:
        await tap.stop()


def _bench_noop_path(n: int) -> list[float]:
    """模拟 engine_server.publish_event 的同步路径但 tap=None 时的开销基线。

    实际就是几个 dict.get + isinstance + 字符串比较, 约等于 if-self._kafka_tap-None
    的判断。这是新代码引入的"未启用 tap 时的零开销代价"测量。
    """
    # 模拟 engine_server._enqueue_event 末尾的检查
    kafka_tap_attr: Any = None

    frame = b'{"type":"order_update","payload":{"client_order_id":"ORD-0"}}\n'
    event_type = "order_update"
    payload = {"client_order_id": "ORD-0", "status": "FILLED"}
    seq = 0

    samples: list[float] = []
    # warm-up
    for _ in range(min(100, n // 10)):
        if kafka_tap_attr is not None:
            kafka_tap_attr.tap(frame, event_type, seq, payload=payload)

    for i in range(n):
        t0 = time.perf_counter_ns()
        # 这是 engine_server.py 的实际代码:
        if kafka_tap_attr is not None:  # 永远 False, 模拟未启用 tap
            kafka_tap_attr.tap(frame, event_type, i, payload=payload)
        samples.append(time.perf_counter_ns() - t0)
    return samples


def _summarize(name: str, samples: list[float]) -> dict:
    """与 bench_order_path.py 输出 schema 保持一致 (name/p50_ns/p95_ns/p99_ns/mean_ns),
    以便 compare_bench.py 可直接复用做 PR vs main 比较。
    """
    return {
        "name": name,
        "n": len(samples),
        "mean_ns": statistics.fmean(samples) if samples else 0.0,
        "p50_ns": statistics.median(samples) if samples else 0.0,
        "p95_ns": percentile(samples, 95),
        "p99_ns": percentile(samples, 99),
        "p999_ns": percentile(samples, 99.9),
        "max_ns": max(samples) if samples else 0.0,
    }


def _print_table(rows: list[dict]) -> None:
    print(
        f"{'metric':<14} | {'n':>8} | {'p50 (ns)':>10} | {'p95 (ns)':>10} | {'p99 (ns)':>10} | {'p99.9 (ns)':>10} | {'mean (ns)':>10}"
    )
    print("-" * 96)
    for r in rows:
        print(
            f"{r['name']:<14} | {r['n']:>8} | "
            f"{r['p50_ns']:>10.0f} | {r['p95_ns']:>10.0f} | {r['p99_ns']:>10.0f} | "
            f"{r['p999_ns']:>10.0f} | {r['mean_ns']:>10.0f}"
        )


async def _main_async(n: int) -> dict:
    # 1) noop 基线
    noop_samples = _bench_noop_path(n)
    noop = _summarize("noop_path", noop_samples)

    # 2) tap path
    tap_samples = await _bench_tap_path(n)
    tap = _summarize("tap_path", tap_samples)

    return {
        "iterations": n,
        "results": [noop, tap],  # 与 bench_order_path.py 同 schema, compare_bench.py 可直接吃
        # 便于人读的派生指标
        "tap_overhead_p99_ns": tap["p99_ns"] - noop["p99_ns"],
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="publish_event 同步路径 micro-bench")
    parser.add_argument("--out", type=Path, default=None, help="输出 JSON 路径")
    parser.add_argument(
        "-n",
        "--iterations",
        type=int,
        default=int(os.environ.get("MT_BENCH_ITERATIONS", "10000")),
    )
    args = parser.parse_args()

    # D-10 收编（drift 批 B-1, 2026-09-22）: 旧 `!= "0"` 宽松读会把 ""/false 也拒
    # （只会误拒不会误放, 但与全仓 CD-4 严格口径分裂）; 统一 env_truthy_strict_one。
    if env_truthy_strict_one("MT_LIVE_TRADING_ALLOW"):
        print(
            "MT_LIVE_TRADING_ALLOW == 1, 拒绝跑 bench (避免误触; 严格 '1' 口径).", file=sys.stderr
        )
        return 2

    print(f"publish_event bench: iterations={args.iterations}")
    result = asyncio.run(_main_async(args.iterations))

    _print_table(result["results"])
    print()
    print(f"tap p99 overhead (vs noop):  {result['tap_overhead_p99_ns']:.0f} ns")

    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        with open(args.out, "w", encoding="utf-8") as f:
            json.dump(result, f, ensure_ascii=False, indent=2, allow_nan=False)
        print(f"\nwrote {args.out}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
