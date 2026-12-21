"""counterfactual CLI — scenario CRUD + 报告 (Phase 4 S4.3, 2026-05-15)."""

from __future__ import annotations

import argparse
import glob
import json
import os
import sys
from pathlib import Path

from typing import cast, get_args

from my_trader_pkg.env_utils import env_str

from .journal import CF_LOG_NAME_DEFAULT, _resolve_log_dir
from .registry import CFScenarioRegistry, _resolve_default_path
from .report import CFReport, CFReportBuilder
from .types import CFScenario, CFScenarioStatus, new_scenario_id

# CLI choices 由权威 Literal 派生 (R8 B 线残留清偿, 2026-09-22):
# 原手抄 choices 与 types.py 权威声明双源, 收敛为 get_args() 派生,
# 声明序 = 原手抄序, 零行为变化; tripwire 见
# tests/audit_regression/test_exec_debt_c1_arch_r8_20260922.py。
_STATUS_CHOICES = list(get_args(CFScenarioStatus))


def _default_journal_paths() -> list[str]:
    log_dir = _resolve_log_dir()
    # 默认文件名与 journal writer 同源 (R8 B 线「journal env 胶水」清偿, 2026-09-22):
    # 原双写字面量归一到 CF_LOG_NAME_DEFAULT 常量。
    name = env_str("MT_CF_LOG_NAME", CF_LOG_NAME_DEFAULT)
    base = Path(log_dir) / name
    cands = [str(base)] + sorted(glob.glob(f"{base}.*"))
    return [p for p in cands if Path(p).exists()]


def _cmd_list(args: argparse.Namespace) -> int:
    reg = CFScenarioRegistry(path=args.registry_path)
    out = [sc.to_dict() for sc in reg.list()]
    sys.stdout.write(json.dumps(out, indent=2, ensure_ascii=False, allow_nan=False) + "\n")
    return 0


def _cmd_create(args: argparse.Namespace) -> int:
    reg = CFScenarioRegistry(path=args.registry_path)
    sid = args.scenario_id or new_scenario_id()
    if reg.get(sid) is not None:
        sys.stderr.write(f"[cf.cli] scenario {sid} 已存在.\n")
        return 2
    # O-014: 非法 JSON 给出友好错误与退出码, 不裸抛 traceback
    try:
        state = json.loads(args.baseline_state) if args.baseline_state else {}
        outcome = json.loads(args.baseline_outcome) if args.baseline_outcome else {}
    except json.JSONDecodeError as exc:
        sys.stderr.write(f"[cf.cli] baseline JSON 解析失败: {exc}\n")
        return 2
    # OF-008: CFScenario 构造校验 (空白 scenario_id / 非法 status 等) 同样友好退出
    try:
        sc = CFScenario(
            scenario_id=sid,
            title=args.title or "",
            description=args.description or "",
            baseline_state=state,
            baseline_outcome=outcome,
            status=args.status or "draft",
        )
    except ValueError as exc:
        sys.stderr.write(f"[cf.cli] scenario 参数非法: {exc}\n")
        return 2
    reg.upsert(sc)
    # CF-N4 (2026-09-30): 基座 json_registry 写盘 fail-open (R1 红线: 写失败不抛),
    # CLI 侧用独立实例 reload 自证落盘 —— 写失败不再假成功 exit 0.
    verify = CFScenarioRegistry(path=args.registry_path)
    if verify.get(sid) is None:
        sys.stderr.write(
            f"[cf.cli] scenario {sid} 落盘校验失败 (写盘被拒/磁盘故障), "
            f"请检查 {args.registry_path or _resolve_default_path()} 所在目录可写性.\n"
        )
        return 1
    sys.stdout.write(json.dumps(sc.to_dict(), indent=2, ensure_ascii=False, allow_nan=False) + "\n")
    return 0


def _cmd_archive(args: argparse.Namespace) -> int:
    reg = CFScenarioRegistry(path=args.registry_path)
    try:
        sc = reg.archive(args.scenario_id)
    except KeyError as exc:
        sys.stderr.write(f"[cf.cli] {exc}\n")
        return 2
    sys.stdout.write(json.dumps(sc.to_dict(), indent=2, ensure_ascii=False, allow_nan=False) + "\n")
    return 0


def _cmd_report(args: argparse.Namespace) -> int:
    paths = args.paths or _default_journal_paths()
    if not paths:
        sys.stderr.write(
            "[cf.cli] 找不到 cf_scenarios.jsonl; 用 --paths 显式或检查 MT_CF_LOG_DIR.\n"
        )
        return 2
    # O-014: since/until 非法数值给出友好错误与退出码
    try:
        since_ts = float(args.since) if args.since else None
        until_ts = float(args.until) if args.until else None
    except ValueError as exc:
        sys.stderr.write(f"[cf.cli] since/until 必须为 epoch 秒数值: {exc}\n")
        return 2
    reports = CFReportBuilder.from_paths(
        paths,
        scenario_id=args.scenario_id,
        since_ts=since_ts,
        until_ts=until_ts,
    )
    # from_paths 按 scenario_id 有无返回 CFReport | list[CFReport]（见 report.py
    # 的返回契约）。用 cast 窄化取代 type: ignore —— python_type_ignore 棘轮只减
    # 不增、本文件额度（by_file=2）已满；cast 是运行时 no-op，故调用方/测试的鸭子
    # 类型替身行为与改前逐字一致（不用 isinstance 判定，替身非 CFReport 实例时会误
    # 走 list 分支 → IndexError，实测踩过）。
    if args.scenario_id:
        single = cast(CFReport, reports)
        all_reports: list[CFReport] = [single]
        payload: object = single.to_dict()
    else:
        all_reports = list(cast("list[CFReport]", reports))
        payload = [r.to_dict() for r in all_reports]
    # CF-N9: 聚合含估算口径 PnL 时输出脚注, 提示不可与含费 PnL 直接对比
    if any(getattr(r, "pnl_is_estimate", False) for r in all_reports):
        sys.stderr.write(
            "[cf.cli] ⚠ 报告含无费用毛口径估算 PnL (pnl_is_estimate), 不可与含费 PnL 直接对比.\n"
        )
    data = json.dumps(payload, indent=2, ensure_ascii=False, allow_nan=False)
    if args.output:
        # CF-N11 (2026-09-30): tmp + os.replace 原子写, 失败友好退出不留半截文件
        out_path = Path(args.output)
        try:
            out_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = out_path.with_name(f"{out_path.name}.tmp-{os.getpid()}")
            tmp.write_text(data, encoding="utf-8")
            os.replace(tmp, out_path)
        except OSError as exc:
            sys.stderr.write(f"[cf.cli] 报告写入失败 ({args.output}): {exc}\n")
            return 1
        sys.stderr.write(f"[cf.cli] 报告已写入 {args.output}\n")
    else:
        sys.stdout.write(data + "\n")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="counterfactual.cli",
        description="反事实场景管理与报告 (Phase 4 S4.3).",
    )
    parser.add_argument(
        "--registry-path",
        default=None,
        help=f"scenario registry 路径 (默认 {_resolve_default_path()})",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    pl = sub.add_parser("list", help="列出全部 scenario")
    pl.set_defaults(func=_cmd_list)

    pc = sub.add_parser("create", help="新建 scenario")
    pc.add_argument("--scenario-id", default=None, help="留空自动生成")
    pc.add_argument("--title", default="")
    pc.add_argument("--description", default="")
    pc.add_argument("--baseline-state", default=None, help="JSON string")
    pc.add_argument("--baseline-outcome", default=None, help="JSON string")
    pc.add_argument("--status", choices=_STATUS_CHOICES)
    pc.set_defaults(func=_cmd_create)

    pa = sub.add_parser("archive", help="status=archived")
    pa.add_argument("--scenario-id", required=True)
    pa.set_defaults(func=_cmd_archive)

    pr = sub.add_parser("report", help="生成 cf 聚合报告")
    pr.add_argument("--scenario-id", default=None)
    pr.add_argument("--paths", nargs="*")
    pr.add_argument("--since", default=None)
    pr.add_argument("--until", default=None)
    pr.add_argument("--output", default=None)
    pr.set_defaults(func=_cmd_report)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args) or 0)


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
