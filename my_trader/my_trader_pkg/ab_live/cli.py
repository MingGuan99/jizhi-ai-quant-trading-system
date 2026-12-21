"""ab_live CLI — 灰度实验管理与报告 (Phase 4 S4.2 + Sprint 2-C 扩展).

::

    # 列出全部实验
    python -m ab_live.cli list

    # 创建一个新实验 (默认 draft, traffic_pct=0)
    python -m ab_live.cli create \
        --experiment-id trader_canary_v1 \
        --description "Trader Agent v2 灰度" \
        --owner alice

    # 启动灰度 5%
    python -m ab_live.cli update --experiment-id trader_canary_v1 \
        --status active --traffic-pct 5

    # Sprint 2-C: 临时开关 (active ↔ paused)
    python -m ab_live.cli enable  --experiment-id trader_canary_v1
    python -m ab_live.cli disable --experiment-id trader_canary_v1

    # 报告
    python -m ab_live.cli report --experiment-id trader_canary_v1

    # Sprint 2-C followup: 7 日 dry-run markdown
    python -m ab_live.cli report --experiment-id trader_canary_v1 \
        --days 7 --format markdown --output reports/ablive_weekly.md

    # Sprint 2-C: 离线验签 ab_decisions.jsonl (JSON 解析 + 两阶段 join 完整性)
    python -m ab_live.cli verify

    # 归档
    python -m ab_live.cli archive --experiment-id trader_canary_v1
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import sys
from pathlib import Path
from typing import Any, get_args

from .journal import AB_LOG_NAME_DEFAULT, _resolve_log_dir
from .registry import ABExperimentRegistry, _resolve_default_path
from .report import ABReportBuilder
from .report_format import format_markdown
from .types import ABExperiment, ABExperimentStatus, ABVariant

# CLI choices 由权威 Literal 派生 (R8 B 线残留清偿, 2026-09-22):
# 原手抄 choices 与 types.py 权威声明双源, 收敛为 get_args() 派生,
# 声明序 = 原手抄序, 零行为变化; tripwire 见
# tests/audit_regression/test_exec_debt_c1_arch_r8_20260922.py。
_STATUS_CHOICES = list(get_args(ABExperimentStatus))
_VARIANT_CHOICES = list(get_args(ABVariant))


def _rotation_sort_key(path: str) -> tuple[int, str]:
    """轮转文件数值感知排序键 (C3-C05, 2026-09-30 钱侧收口).

    ``ab_decisions.jsonl.N`` 按轮转序号 N 的**数值**升序 (.2 < .10) —— 字典序
    会把 ".10" 排在 ".2" 前, 跨轮转 join (两遍法) 虽不依赖顺序, 但路径序
    影响可读性与日志回放顺序。非数字后缀排在最后 (保持字典序兜底)。
    """
    name = Path(path).name
    if "." not in name:
        return (-1, name)
    suffix = name.rsplit(".", 1)[-1]
    if suffix.isdigit():
        return (int(suffix), name)
    return (10**9, name)


def _default_journal_paths() -> list[str]:
    log_dir = _resolve_log_dir()
    # 默认文件名与 journal writer 同源 (R8 B 线「journal env 胶水」清偿, 2026-09-22)。
    name = os.environ.get("MT_ABLIVE_LOG_NAME", AB_LOG_NAME_DEFAULT)
    base = Path(log_dir) / name
    # C3-C05: 轮转文件按序号数值感知排序 (原 sorted 为字典序, .10 会排在 .2 前)。
    cands = [str(base)] + sorted(glob.glob(f"{base}.*"), key=_rotation_sort_key)
    return [p for p in cands if Path(p).exists()]


# ──────────────────────────────────────────────────────────────────
# Commands
# ──────────────────────────────────────────────────────────────────


def _cmd_list(args: argparse.Namespace) -> int:
    reg = ABExperimentRegistry(path=args.registry_path)
    payload = [exp.to_dict() for exp in reg.list()]
    sys.stdout.write(json.dumps(payload, indent=2, ensure_ascii=False, allow_nan=False) + "\n")
    return 0


def _cmd_create(args: argparse.Namespace) -> int:
    reg = ABExperimentRegistry(path=args.registry_path)
    if reg.get(args.experiment_id) is not None:
        sys.stderr.write(f"[ab_live.cli] experiment {args.experiment_id} 已存在; 用 update.\n")
        return 2
    meta: dict[str, Any] = {}
    if args.owner:
        meta["owner"] = args.owner
    exp = ABExperiment(
        experiment_id=args.experiment_id,
        description=args.description or "",
        traffic_pct=int(args.traffic_pct or 0),
        status=args.status or "draft",
        sticky=not args.no_sticky,
        final_variant=args.final_variant or "champion",
        metadata=meta,
    )
    reg.upsert(exp)
    sys.stdout.write(
        json.dumps(exp.to_dict(), indent=2, ensure_ascii=False, allow_nan=False) + "\n"
    )
    return 0


def _cmd_update(args: argparse.Namespace) -> int:
    reg = ABExperimentRegistry(path=args.registry_path)
    try:
        # C8-16 (2026-09-30 钱侧收口): 原写法 ``x if x is not None else None``
        # 为恒等式 (两表达式在所有输入下求值相等), 直接传值 —— 纯等价重构。
        exp = reg.update(
            args.experiment_id,
            traffic_pct=args.traffic_pct,
            status=args.status,
            description=args.description,
            sticky=(False if args.no_sticky else (True if args.sticky else None)),
            final_variant=args.final_variant,
        )
    except KeyError as exc:
        sys.stderr.write(f"[ab_live.cli] {exc}\n")
        return 2
    sys.stdout.write(
        json.dumps(exp.to_dict(), indent=2, ensure_ascii=False, allow_nan=False) + "\n"
    )
    return 0


def _cmd_archive(args: argparse.Namespace) -> int:
    reg = ABExperimentRegistry(path=args.registry_path)
    try:
        exp = reg.archive(args.experiment_id)
    except KeyError as exc:
        sys.stderr.write(f"[ab_live.cli] {exc}\n")
        return 2
    sys.stdout.write(
        json.dumps(exp.to_dict(), indent=2, ensure_ascii=False, allow_nan=False) + "\n"
    )
    return 0


def _cmd_enable(args: argparse.Namespace) -> int:
    """Sprint 2-C: 临时开关 — status: * → active (恢复灰度).

    与 update --status active 等价, 但语义化命名 + 阻断 archived → active 误操作.
    """
    reg = ABExperimentRegistry(path=args.registry_path)
    exp = reg.get(args.experiment_id)
    if exp is None:
        sys.stderr.write(f"[ab_live.cli] experiment {args.experiment_id} 不存在\n")
        return 2
    if exp.status == "archived":
        sys.stderr.write(
            f"[ab_live.cli] {args.experiment_id} 已 archived (终态); 用 create 起新实验.\n"
        )
        return 3
    if exp.status == "active":
        sys.stdout.write(
            json.dumps(
                {**exp.to_dict(), "_noop": True}, indent=2, ensure_ascii=False, allow_nan=False
            )
            + "\n"
        )
        return 0
    updated = reg.update(args.experiment_id, status="active")
    sys.stdout.write(
        json.dumps(updated.to_dict(), indent=2, ensure_ascii=False, allow_nan=False) + "\n"
    )
    return 0


def _cmd_disable(args: argparse.Namespace) -> int:
    """Sprint 2-C: 临时开关 — status: active → paused (停灰但保留历史).

    与 update --status paused 等价; archived 不允许回退到 paused.
    """
    reg = ABExperimentRegistry(path=args.registry_path)
    exp = reg.get(args.experiment_id)
    if exp is None:
        sys.stderr.write(f"[ab_live.cli] experiment {args.experiment_id} 不存在\n")
        return 2
    if exp.status == "archived":
        sys.stderr.write(
            f"[ab_live.cli] {args.experiment_id} 已 archived (终态); 不可改回 paused.\n"
        )
        return 3
    if exp.status == "paused":
        sys.stdout.write(
            json.dumps(
                {**exp.to_dict(), "_noop": True}, indent=2, ensure_ascii=False, allow_nan=False
            )
            + "\n"
        )
        return 0
    updated = reg.update(args.experiment_id, status="paused")
    sys.stdout.write(
        json.dumps(updated.to_dict(), indent=2, ensure_ascii=False, allow_nan=False) + "\n"
    )
    return 0


def _cmd_verify(args: argparse.Namespace) -> int:
    """Sprint 2-C: 离线验签 ab_decisions.jsonl — JSON 完整性 + 两阶段 join 完整性.

    - 每行 JSON 可解析
    - 每条 decision/outcome 必须有 decision_id
    - 每条 outcome 必须能 join 到 decision (允许 decision 在更早 rotation 中)
    - 输出 ``{"chain_ok": True, "decisions": N, "outcomes": N, "orphan_outcomes": K}``

    ABL-N6 (2026-09-30 钱侧收口): ``total_outcomes == 0`` 时 orphan_ratio=0.0 是
    空集口径的 vacuous pass —— 输出「无任何 outcome 可验, 验签未实际执行」提示。
    默认仍 exit 0 (兼容); ``--strict`` 下按诚实化原则返回非零。

    退出码:
      0 — 通过 (orphan_outcomes 比例 < 阈值; 零回报默认仍 0, --strict 除外)
      1 — 链异常 (JSON 解析失败 / decision_id 缺失 / orphan 比例超阈值 /
          --strict 下零回报 vacuous pass)
      2 — 找不到 journal 路径
    """
    from my_trader_pkg.ab_live.journal import iter_journal_lines

    paths = args.paths or _default_journal_paths()
    if not paths:
        sys.stderr.write(
            "[ab_live.cli] 找不到 ab_decisions.jsonl; 用 --paths 显式或检查 MT_ABLIVE_LOG_DIR.\n"
        )
        return 2
    decisions: dict[str, dict] = {}
    outcomes: list[dict] = []
    bad_lines = 0
    for path in paths:
        for rec in iter_journal_lines(path):
            kind = rec.get("kind")
            dec_id = rec.get("decision_id")
            if not dec_id or not isinstance(dec_id, str):
                bad_lines += 1
                continue
            if kind == "decision":
                decisions[dec_id] = rec
            elif kind == "outcome":
                outcomes.append(rec)
            else:
                bad_lines += 1
    orphan = sum(1 for o in outcomes if o["decision_id"] not in decisions)
    total_outcomes = len(outcomes)
    orphan_ratio = orphan / total_outcomes if total_outcomes else 0.0
    # 默认阈值: orphan 比例 ≤ 5% 视为 OK (跨 rotation 可能丢一些早期 decision)
    threshold = float(args.orphan_threshold)
    strict = bool(getattr(args, "strict", False))
    vacuous = total_outcomes == 0
    chain_ok = bad_lines == 0 and orphan_ratio <= threshold
    if vacuous:
        note = "无任何 outcome 可验, 验签未实际执行 (orphan_ratio=0.0 为空集口径)"
        sys.stderr.write(f"[ab_live.cli] {note}\n")
    else:
        note = None
    summary = {
        "chain_ok": chain_ok,
        "paths": [str(p) for p in paths],
        "decisions": len(decisions),
        "outcomes": total_outcomes,
        "orphan_outcomes": orphan,
        "orphan_ratio": round(orphan_ratio, 4),
        "orphan_threshold": threshold,
        "bad_lines": bad_lines,
    }
    if note is not None:
        summary["note"] = note
    sys.stdout.write(json.dumps(summary, indent=2, ensure_ascii=False, allow_nan=False) + "\n")
    if vacuous and strict:
        return 1
    return 0 if chain_ok else 1


def _cmd_report(args: argparse.Namespace) -> int:
    paths = args.paths or _default_journal_paths()
    if not paths:
        sys.stderr.write(
            "[ab_live.cli] 找不到 ab_decisions.jsonl; 用 --paths 显式或检查 MT_ABLIVE_LOG_DIR.\n"
        )
        return 2
    fmt = (getattr(args, "format", None) or "json").lower()
    days = getattr(args, "days", None)
    until_arg = getattr(args, "until", None)
    until_f = float(until_arg) if until_arg else None
    # Sprint 2-C followup: --days 走多日窗口 (含 by_day); 必须给 --experiment-id.
    if days is not None and days > 0:
        if not args.experiment_id:
            sys.stderr.write("[ab_live.cli] --days 模式必须配合 --experiment-id\n")
            return 2
        report = ABReportBuilder.from_paths_days(
            paths,
            experiment_id=args.experiment_id,
            days=int(days),
            until_ts=until_f,
        )
        if fmt == "markdown":
            data = format_markdown(report)
        else:
            data = json.dumps(report.to_dict(), indent=2, ensure_ascii=False, allow_nan=False)
    else:
        # 单一窗口 (兼容 Phase 4 行为).
        reports = ABReportBuilder.from_paths(
            paths,
            experiment_id=args.experiment_id,
            since_ts=float(args.since) if args.since else None,
            until_ts=until_f,
        )
        if args.experiment_id:
            if fmt == "markdown":
                data = format_markdown(reports)  # type: ignore[arg-type]
            else:
                data = json.dumps(reports.to_dict(), indent=2, ensure_ascii=False, allow_nan=False)  # type: ignore[union-attr]
        else:
            if fmt == "markdown":
                sys.stderr.write(
                    "[ab_live.cli] --format markdown 仅支持单实验 (传 --experiment-id)\n"
                )
                return 2
            data = json.dumps(
                [r.to_dict() for r in reports],  # type: ignore[union-attr]
                indent=2,
                ensure_ascii=False,
                allow_nan=False,
            )
    if args.output:
        Path(args.output).parent.mkdir(parents=True, exist_ok=True)
        Path(args.output).write_text(data, encoding="utf-8")
        sys.stderr.write(f"[ab_live.cli] 报告已写入 {args.output}\n")
    else:
        sys.stdout.write(data + "\n")
    return 0


# ──────────────────────────────────────────────────────────────────
# Parser
# ──────────────────────────────────────────────────────────────────


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="ab_live.cli", description="A/B Live (灰度发单) 管理")
    parser.add_argument(
        "--registry-path",
        default=None,
        help=f"registry 路径 (默认 {_resolve_default_path()})",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    # list
    pl = sub.add_parser("list", help="列出全部实验 (JSON)")
    pl.set_defaults(func=_cmd_list)

    # create
    pc = sub.add_parser("create", help="创建新实验 (默认 draft, traffic_pct=0)")
    pc.add_argument("--experiment-id", required=True)
    pc.add_argument("--description", default="")
    pc.add_argument("--traffic-pct", type=int, default=0)
    pc.add_argument("--status", choices=_STATUS_CHOICES)
    pc.add_argument("--no-sticky", action="store_true", help="非确定性 (每次随机)")
    pc.add_argument("--final-variant", choices=_VARIANT_CHOICES)
    pc.add_argument("--owner", default=None)
    pc.set_defaults(func=_cmd_create)

    # update
    pu = sub.add_parser("update", help="局部更新实验字段")
    pu.add_argument("--experiment-id", required=True)
    pu.add_argument("--description", default=None)
    pu.add_argument("--traffic-pct", type=int, default=None)
    pu.add_argument("--status", choices=_STATUS_CHOICES)
    pu.add_argument("--sticky", action="store_true")
    pu.add_argument("--no-sticky", action="store_true")
    pu.add_argument("--final-variant", choices=_VARIANT_CHOICES)
    pu.set_defaults(func=_cmd_update)

    # archive
    pa = sub.add_parser("archive", help="status=archived")
    pa.add_argument("--experiment-id", required=True)
    pa.set_defaults(func=_cmd_archive)

    # Sprint 2-C: enable / disable
    pe = sub.add_parser("enable", help="status: * → active (临时开关 ON)")
    pe.add_argument("--experiment-id", required=True)
    pe.set_defaults(func=_cmd_enable)

    pd = sub.add_parser("disable", help="status: active → paused (临时开关 OFF)")
    pd.add_argument("--experiment-id", required=True)
    pd.set_defaults(func=_cmd_disable)

    # Sprint 2-C: verify
    pv = sub.add_parser(
        "verify",
        help="离线验签 ab_decisions.jsonl (JSON 完整性 + 两阶段 join 完整性)",
    )
    pv.add_argument("--paths", nargs="*", help="JSONL 路径 (默认 logs/ab_decisions.jsonl + 轮转)")
    pv.add_argument(
        "--orphan-threshold",
        type=float,
        default=0.05,
        help="允许 outcome 没 decision 的最大比例 (默认 0.05, 跨 rotation 丢失容忍)",
    )
    pv.add_argument(
        "--strict",
        action="store_true",
        help="ABL-N6 (2026-09-30): 零回报 vacuous pass 按诚实化原则返回非零 (默认 exit 0 兼容)",
    )
    pv.set_defaults(func=_cmd_verify)

    # report
    pr = sub.add_parser("report", help="生成 per-experiment 聚合报告")
    pr.add_argument("--experiment-id", default=None, help="留空 → 全实验列表")
    pr.add_argument("--paths", nargs="*", help="JSONL 路径 (默认 logs/ab_decisions.jsonl + 轮转)")
    pr.add_argument("--since", default=None, help="epoch 秒 (含, 单一窗口)")
    pr.add_argument("--until", default=None, help="epoch 秒 (不含, 单一窗口) / 多日窗口右界")
    pr.add_argument(
        "--days",
        type=int,
        default=None,
        help="Sprint 2-C followup: 多日窗口跨度 (天); 默认 None=单一窗口, 传 7 即 7 日 dry-run",
    )
    pr.add_argument(
        "--format",
        choices=["json", "markdown"],
        default="json",
        help="Sprint 2-C followup: 输出格式; markdown 仅支持单实验",
    )
    pr.add_argument("--output", default=None)
    pr.set_defaults(func=_cmd_report)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args) or 0)


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
