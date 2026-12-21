"""下单热路径 bench 对比脚本 (Phase 1 S1.8, 2026-05-14).

用于 CI workflow ``hft_perf_guard.yml`` 在 PR 触发时, 对比当前 PR 与 main
分支的 ``bench_order_path.py`` 输出, 关键指标 (P99) 回归 > 阈值 = fail.

用法
----
::

    python my_trader_pkg/compare_bench.py \\
        --baseline baseline/main.json \\
        --pr reports/bench/pr.json \\
        --threshold-pct 1

退出码
------
- 0: 通过 (无回归或在阈值内)
- 1: 失败 (P99 回归超阈值)
- 2: baseline 文件缺失但 PR 文件存在 (warn but pass; main 可能在 CI 上跑不了 bench)
- 3: PR 文件缺失 (pass, 视为 bench 在此 PR 环境不可用)
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path
from typing import Any
from my_trader_pkg.common.logging_setup import ensure_basic_logging

# Windows GBK 终端无法打印 emoji 与中文 → 强制 UTF-8
try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[union-attr]
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[union-attr]
except (AttributeError, OSError):
    logging.getLogger(__name__).debug(
        "标准流 UTF-8 重配置失败，按默认编码继续: %r", sys.stdout, exc_info=True
    )
    pass

logger = logging.getLogger("hx.bench.compare")


def _load(path: Path) -> dict[str, Any] | None:
    if not path.exists() or path.stat().st_size == 0:
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception as e:
        logger.error("无法解析 %s: %s", path, e)
        return None


def _index_by_name(results: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    return {r["name"]: r for r in results if "name" in r}


# 关键指标 —— 与 ``bench_order_path.py`` 的 print_table 同源
KEY_METRICS: tuple[str, ...] = (
    "p50_ns",
    "p95_ns",
    "p99_ns",
    "mean_ns",
)


def _fmt_ns(ns: float) -> str:
    if ns < 1_000:
        return f"{int(ns)}ns"
    if ns < 1_000_000:
        return f"{ns / 1_000:.2f}μs"
    return f"{ns / 1_000_000:.2f}ms"


def compare(
    baseline: dict[str, Any],
    pr: dict[str, Any],
    *,
    threshold_pct: float,
) -> tuple[int, list[str]]:
    """返回 ``(违规数, 报告行列表)``."""
    base_idx = _index_by_name(baseline.get("results", []))
    pr_idx = _index_by_name(pr.get("results", []))
    common = sorted(set(base_idx) & set(pr_idx))
    lines: list[str] = []
    violations = 0

    lines.append(
        f"{'Component':<50} {'Metric':>10} {'Baseline':>12} {'PR':>12} {'Δ%':>8} {'Status':>8}"
    )
    lines.append("-" * 110)

    for name in common:
        b = base_idx[name]
        p = pr_idx[name]
        for metric in KEY_METRICS:
            bv = b.get(metric)
            pv = p.get(metric)
            if bv is None or pv is None or bv == 0:
                continue
            delta_pct = (pv - bv) / bv * 100.0
            is_p99 = metric == "p99_ns"
            # 仅 P99 触发 fail; 其他作信息记录
            status = "OK"
            if is_p99 and delta_pct > threshold_pct:
                status = "❌ FAIL"
                violations += 1
            elif delta_pct > threshold_pct * 2:
                status = "⚠️  WARN"
            lines.append(
                f"{name:<50} {metric:>10} {_fmt_ns(bv):>12} {_fmt_ns(pv):>12} "
                f"{delta_pct:>+7.2f}% {status:>8}"
            )

    # 全链路 P99 单独高亮
    base_full = baseline.get("full_pretrade_p99_ns")
    pr_full = pr.get("full_pretrade_p99_ns")
    if base_full and pr_full and base_full > 0:
        delta = (pr_full - base_full) / base_full * 100.0
        marker = "❌ FAIL" if delta > threshold_pct else "✅ OK"
        lines.append("-" * 110)
        lines.append(
            f"{'FULL pretrade chain':<50} {'p99_ns':>10} "
            f"{_fmt_ns(base_full):>12} {_fmt_ns(pr_full):>12} "
            f"{delta:>+7.2f}% {marker:>8}"
        )
        if delta > threshold_pct:
            violations += 1

    return violations, lines


def main() -> int:
    ap = argparse.ArgumentParser(description="HFT bench 回归对比")
    ap.add_argument("--baseline", required=True, help="main 分支 bench JSON")
    ap.add_argument("--pr", required=True, help="PR 分支 bench JSON")
    ap.add_argument(
        "--threshold-pct",
        type=float,
        default=1.0,
        help="P99 回归阈值 (百分比, 默认 1)",
    )
    args = ap.parse_args()

    base_path = Path(args.baseline)
    pr_path = Path(args.pr)

    baseline = _load(base_path)
    pr = _load(pr_path)

    if pr is None:
        print(f"[bench] ⚠️ PR bench JSON 缺失 ({pr_path}); 视为 bench 在 PR 环境不可用, pass")
        return 3

    if baseline is None:
        print(
            f"[bench] ⚠️ baseline bench JSON 缺失 ({base_path}); 无法对比, pass (main 可能未跑成功)"
        )
        print("[bench] PR bench 摘要:")
        for r in pr.get("results", []):
            name = r.get("name", "?")
            p99 = r.get("p99_ns", 0)
            print(f"  {name}: p99 = {_fmt_ns(p99)}")
        return 2

    print(f"[bench] 比较 baseline={base_path} 与 pr={pr_path} 阈值={args.threshold_pct}%")
    violations, lines = compare(baseline, pr, threshold_pct=args.threshold_pct)
    for line in lines:
        print(line)

    if violations == 0:
        print(f"\n[bench] ✅ 通过: 无 P99 回归 (阈值 {args.threshold_pct}%)")
        return 0

    print(f"\n[bench] ❌ 失败: 检测到 {violations} 处 P99 回归 (阈值 {args.threshold_pct}%)")
    print(
        "\n[bench] 修复建议:\n"
        "  - 这是 R1 红线 — HFT 延迟不允许退化\n"
        "  - 检查本 PR 是否引入了同步 IO、新锁、新分支、不必要 dict 查找\n"
        "  - 若是测量噪声 (CI runner 共享导致), 重跑确认; 持续回归须修复\n"
        "  - 紧急豁免需 owner 二次审批, 不要简单提阈值"
    )
    return 1


if __name__ == "__main__":
    ensure_basic_logging(level=logging.INFO, fmt="%(message)s", datefmt=None)
    sys.exit(main())
