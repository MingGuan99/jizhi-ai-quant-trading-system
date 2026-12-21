"""Shadow CLI — 生成每日影子报告 (Phase 4 S4.1, 2026-05-15).

::

    # 拿当日所有 shadow_predictions.jsonl (含轮转备份) 生成报告 → stdout JSON
    python -m shadow.cli daily-report

    # 限定 model_id, 自定义路径, 写到文件
    python -m shadow.cli daily-report \
        --model-id alpha_lgbm \
        --paths logs/shadow_predictions.jsonl logs/shadow_predictions.jsonl.1 \
        --output reports/shadow_2026-05-15.json

    # 时间窗 (ISO 字符串; C8-14 起按时刻比较, 非字典序)
    python -m shadow.cli daily-report \
        --since 2026-05-15T00:00:00 \
        --until 2026-05-16T00:00:00
"""

from __future__ import annotations

import argparse
import glob
import json
import sys
from pathlib import Path

from .journal import _resolve_log_dir, resolve_log_name
from .report import ShadowReportBuilder


def _default_paths() -> list[str]:
    log_dir = _resolve_log_dir()
    # 默认文件名与 journal writer 同源 (R8 B 线「journal env 胶水」清偿, 2026-09-22;
    # SHD-N4 2026-09-30: 空白串归一 —— strip 后空即未设回落默认, 与 journal/router
    # 共用 resolve_log_name 同一语义, 消灭第三副本字面量)。
    base = Path(log_dir) / resolve_log_name()
    candidates = [str(base)] + sorted(glob.glob(f"{base}.*"))
    return [p for p in candidates if Path(p).exists()]


def _cmd_daily_report(args: argparse.Namespace) -> int:
    paths = args.paths or _default_paths()
    if not paths:
        sys.stderr.write(
            "[shadow.cli] 找不到 shadow_predictions.jsonl 路径; "
            "用 --paths 显式指定或检查 MT_SHADOW_LOG_DIR / MT_WEB_LOG_DIR.\n"
        )
        return 2
    report = ShadowReportBuilder.from_paths(
        paths,
        model_id=args.model_id,
        since_ts=args.since,
        until_ts=args.until,
    )
    payload = json.dumps(report.to_dict(), indent=2, ensure_ascii=False, allow_nan=False)
    if args.output:
        Path(args.output).parent.mkdir(parents=True, exist_ok=True)
        Path(args.output).write_text(payload, encoding="utf-8")
        sys.stderr.write(f"[shadow.cli] 报告已写入 {args.output}\n")
    else:
        sys.stdout.write(payload + "\n")
    return 0


def _load_report_dict(args: argparse.Namespace) -> dict:
    if args.report:
        return json.loads(Path(args.report).read_text(encoding="utf-8"))
    paths = args.paths or _default_paths()
    if not paths:
        raise FileNotFoundError("无 shadow jsonl / --report")
    return ShadowReportBuilder.from_paths(
        paths,
        model_id=getattr(args, "model_id", None),
        since_ts=getattr(args, "since", None),
        until_ts=getattr(args, "until", None),
    ).to_dict()


def _cmd_suggest_promotion(args: argparse.Namespace) -> int:
    from .promotion import evaluate_report

    try:
        report = _load_report_dict(args)
    except Exception as exc:
        sys.stderr.write(f"[shadow.cli] 读报告失败: {exc}\n")
        return 2
    out = evaluate_report(report)
    sys.stdout.write(json.dumps(out, indent=2, ensure_ascii=False, allow_nan=False) + "\n")
    return 0


def _cmd_apply_promotion(args: argparse.Namespace) -> int:
    from .promotion import apply_promotion, evaluate_report

    version_id = args.version_id
    if not version_id:
        try:
            report = _load_report_dict(args)
        except Exception as exc:
            sys.stderr.write(f"[shadow.cli] 读报告失败: {exc}\n")
            return 2
        suggestion = evaluate_report(report)
        rec = suggestion.get("recommended")
        if not rec:
            sys.stderr.write("[shadow.cli] 无 eligible 候选, 拒绝 apply\n")
            sys.stdout.write(
                json.dumps(suggestion, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
            )
            return 2
        version_id = rec["version_id"]
    # MS-C-09 (2026-09-14): 显式 --version-id 直通 apply_promotion 会绕过报告
    # 证据闸 (零证据上 champion)。报告可读时, 该版本必须在推荐清单内; 报告
    # 不可读时拒绝执行 (C8-5, 2026-09-22, 原降级放行属 fail-open 开口);
    # 显式绕过需 MT_SHADOW_PROMOTE_BYPASS_EVIDENCE=1 (留痕式豁免)。
    from my_trader_pkg.env_utils import env_bool

    bypass_env = env_bool("MT_SHADOW_PROMOTE_BYPASS_EVIDENCE", False)
    if not bypass_env:
        rep = None
        rec = None
        try:
            rep = _load_report_dict(args)
            rec = evaluate_report(rep).get("recommended")
        except Exception as exc:
            # C8-5 (2026-09-22): 原「报告不可读降级放行」是 fail-open 开口 ——
            # 显式 --version-id + 报告不可读 = 零证据直通 champion（MS-C-09 要堵
            # 的正是零证据上 champion；原裁决只定义了「可读且不在推荐清单 →
            # 拒绝」，未裁决不可读可放行）。改为拒绝执行，要求提供可读报告
            # （--report / --paths）或显式留痕豁免 env。
            sys.stderr.write(
                f"[shadow.cli] 证据闸: 报告不可读 ({exc}), 显式 --version-id 拒绝执行; "
                "请提供可读报告 (--report / --paths) 或设 MT_SHADOW_PROMOTE_BYPASS_EVIDENCE=1\n"
            )
            return 2
        if rep is not None and (not rec or rec.get("version_id") != version_id):
            sys.stderr.write(
                f"[shadow.cli] 证据闸: 版本 {version_id} 不在推荐清单, 拒绝绕过晋升; "
                "确需强制设 MT_SHADOW_PROMOTE_BYPASS_EVIDENCE=1\n"
            )
            return 2
    # 独立审计 2026-09-30（#6799 复核）：豁免留痕的判据是「本次晋升是否真的
    # 零证据」, 而不是「豁免 env 是否被设」。未显式给 --version-id 时, 版本号取自
    # 上面 evaluate_report 的推荐清单（证据已实际使用）, 此时即使 env 开着也
    # 不构成零证据晋升 —— 原实现只看 env, 会把证据齐全的晋升在 ModelRegistry
    # deploy_notes 上永久误标「零证据豁免」, 污染强推审计面。
    result = apply_promotion(
        version_id,
        registry_db=args.registry_db,
        confirm=bool(args.confirm),
        notes=args.notes or "",
        bypass_evidence=bypass_env and bool(args.version_id),
    )
    sys.stdout.write(json.dumps(result, indent=2, ensure_ascii=False, allow_nan=False) + "\n")
    return 0 if result.get("success") else 2


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="shadow.cli",
        description="Shadow Model 每日报告 / 半自动晋升 (Phase 4 S4.1 + 2026-07-13).",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    pr = sub.add_parser("daily-report", help="聚合 shadow_predictions.jsonl 输出 JSON 报告")
    pr.add_argument("--model-id", default=None, help="过滤 model_id, 留空则跨模型聚合")
    pr.add_argument(
        "--paths",
        nargs="*",
        help="JSONL 文件路径列表 (默认: logs/shadow_predictions.jsonl + 轮转备份)",
    )
    pr.add_argument("--since", default=None, help="起始 ISO 时间戳 (含; 按时刻比较)")
    pr.add_argument("--until", default=None, help="结束 ISO 时间戳 (不含; 按时刻比较)")
    pr.add_argument("--output", default=None, help="输出文件 (默认写 stdout)")
    pr.set_defaults(func=_cmd_daily_report)

    ps = sub.add_parser("suggest-promotion", help="根据报告给出 champion 晋升建议 (只读)")
    ps.add_argument("--report", default=None, help="已有 daily-report JSON 路径")
    ps.add_argument("--model-id", default=None)
    ps.add_argument("--paths", nargs="*")
    ps.add_argument("--since", default=None)
    ps.add_argument("--until", default=None)
    ps.set_defaults(func=_cmd_suggest_promotion)

    pa = sub.add_parser(
        "apply-promotion",
        help="晋升为 champion (需 MT_SHADOW_PROMOTE_APPLY=1 + --confirm)",
    )
    pa.add_argument("--version-id", default=None, help="显式 version; 空则取 recommended")
    pa.add_argument("--report", default=None)
    pa.add_argument("--model-id", default=None)
    pa.add_argument("--paths", nargs="*")
    pa.add_argument("--registry-db", default=None)
    pa.add_argument("--confirm", action="store_true")
    pa.add_argument("--notes", default="")
    pa.set_defaults(func=_cmd_apply_promotion)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args) or 0)


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
