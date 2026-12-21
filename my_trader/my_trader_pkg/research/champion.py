"""Champion 首部署 CLI — 把 registry 最新版本标为 champion (2026-07-13).

用法
====
::

    # 只读: 当前 champion / latest
    python -m my_trader_pkg.research.champion status --model-id alpha_lgbm

    # 写: 将 latest 部署为 champion (双门控; --model-id 接受 name 或 id)
    MT_CHAMPION_DEPLOY_APPLY=1 python -m my_trader_pkg.research.champion deploy-latest \\
        --model-id alpha_lgbm --confirm

安全
====
- 默认拒绝写操作; 须 ``MT_CHAMPION_DEPLOY_APPLY=1`` **且** ``--confirm``.
- **不**在 bootstrap / 日训里无脑 auto; 本 CLI 是运维显式首部署入口.
- Shadow 半自动晋升仍走 ``python -m shadow.cli apply-promotion``.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any


def _default_db() -> str:
    return os.environ.get("MT_MODEL_REGISTRY_DB", "data/model_registry.db")


def _load_registry(db: str) -> Any:
    from my_trader_pkg.research.model_registry import ModelRegistry

    path = Path(db)
    if not path.exists() and db != ":memory:":
        # 允许新建空库? 否 — status/deploy 都需要已有模型
        pass
    return ModelRegistry(str(db))


def _resolve_model_id(reg: Any, model_id: str) -> str | None:
    """RSHB-10 (anchor-wave3): ``--model-id`` 支持 name 或 id 双查.

    原 CLI 只按 ``models.id`` (uuid) 匹配 —— docstring 示例 ``alpha_lgbm`` 是
    name 形态, 传 name 时 latest/champion 全 null、deploy-latest 恒报
    no_versions (fail-closed 但误导). 复用 model_registry CLI 的
    by_name→by_id 双查模式.
    """
    m = reg.get_model_by_name(model_id)
    if m is not None:
        return str(m["id"])
    if reg.get_model(model_id) is not None:
        return model_id
    return None


def _cmd_status(args: argparse.Namespace) -> int:
    reg = _load_registry(args.db)
    model_id = args.model_id
    if not model_id:
        champ = reg.get_champion_deployment(environment=args.environment)
        out = {
            "registry_db": args.db,
            "environment": args.environment,
            "champion_deployment": champ,
            "hint": "传 --model-id 查看某模型 latest vs champion",
        }
        sys.stdout.write(json.dumps(out, indent=2, ensure_ascii=False, allow_nan=False) + "\n")
        return 0

    # RSHB-10: name/id 双查后按真 id 查询.
    resolved = _resolve_model_id(reg, model_id)
    if resolved is None:
        out = {
            "registry_db": args.db,
            "model_id": model_id,
            "error": "model_not_found",
            "hint": "--model-id 接受模型 name 或 id (uuid)",
        }
        sys.stdout.write(json.dumps(out, indent=2, ensure_ascii=False, allow_nan=False) + "\n")
        return 2
    latest = reg.get_latest_version(resolved)
    champion = reg.get_champion_version(resolved, environment=args.environment)
    out = {
        "registry_db": args.db,
        "model_id": model_id,
        "latest": latest,
        "environment": args.environment,
        "champion": champion,
        "needs_first_deploy": champion is None and latest is not None,
    }
    sys.stdout.write(json.dumps(out, indent=2, ensure_ascii=False, allow_nan=False) + "\n")
    return 0


def _cmd_deploy_latest(args: argparse.Namespace) -> int:
    apply = os.environ.get("MT_CHAMPION_DEPLOY_APPLY", "").strip().lower() in (
        "1",
        "true",
        "yes",
        "on",
    )
    if not apply:
        sys.stderr.write(
            "[research.champion] 拒绝: 未设 MT_CHAMPION_DEPLOY_APPLY=1 "
            "(首部署须显式门控, 禁止无脑 auto)\n"
        )
        return 2
    if not args.confirm:
        sys.stderr.write("[research.champion] 拒绝: 缺少 --confirm\n")
        return 2
    model_id = args.model_id
    if not model_id:
        sys.stderr.write("[research.champion] 拒绝: 需要 --model-id\n")
        return 2

    reg = _load_registry(args.db)
    # RSHB-10: name/id 双查.
    model_id = _resolve_model_id(reg, model_id) or ""
    if not model_id:
        sys.stdout.write(
            json.dumps(
                {"success": False, "error": "model_not_found", "model_id": args.model_id},
                indent=2,
                ensure_ascii=False,
                allow_nan=False,
            )
            + "\n"
        )
        return 2
    existing = reg.get_champion_version(model_id, environment=args.environment)
    if existing is not None and not args.force:
        sys.stdout.write(
            json.dumps(
                {
                    "success": False,
                    "error": "champion_already_exists",
                    "champion": existing,
                    "hint": "加 --force 覆盖晋升, 或用 shadow.cli apply-promotion",
                },
                indent=2,
                ensure_ascii=False,
                allow_nan=False,
            )
            + "\n"
        )
        return 2

    latest = reg.get_latest_version(model_id)
    if latest is None:
        sys.stdout.write(
            json.dumps(
                {"success": False, "error": "no_versions", "model_id": model_id},
                indent=2,
                ensure_ascii=False,
                allow_nan=False,
            )
            + "\n"
        )
        return 2

    vid = str(latest.get("id") or "")
    if not vid:
        sys.stdout.write(
            json.dumps(
                {"success": False, "error": "latest_missing_id"},
                indent=2,
                ensure_ascii=False,
                allow_nan=False,
            )
            + "\n"
        )
        return 2

    # N-059 (2026-08-16): 空 artifact 版本无推理加载能力 (inference_gateway 会拒载),
    # 晋升前显式确认; 仅 --force 可覆盖 (人工确认后放行).
    if not str(latest.get("model_artifact_path") or "") and not args.force:
        sys.stdout.write(
            json.dumps(
                {
                    "success": False,
                    "error": "latest_has_no_artifact",
                    "model_id": model_id,
                    "version_id": vid,
                    "hint": "该版本无模型 artifact (训练入口 best-effort 失败退化), "
                    "晋升后 inference_gateway 将无法加载; 确认晋升请加 --force",
                },
                indent=2,
                ensure_ascii=False,
                allow_nan=False,
            )
            + "\n"
        )
        return 2

    deploy_id = reg.deploy_version(
        model_version_id=vid,
        environment=args.environment,
        is_champion=True,
        deploy_notes=args.notes or "champion.cli deploy-latest",
    )
    out = {
        "success": True,
        "model_id": model_id,
        "version_id": vid,
        "deploy_id": deploy_id,
        "environment": args.environment,
    }
    sys.stdout.write(json.dumps(out, indent=2, ensure_ascii=False, allow_nan=False) + "\n")
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="research.champion",
        description="Champion 状态查询 / 首部署 (MT_CHAMPION_DEPLOY_APPLY + --confirm)",
    )
    sub = p.add_subparsers(dest="cmd", required=True)

    ps = sub.add_parser("status", help="查看 champion / latest")
    ps.add_argument("--model-id", default=None)
    ps.add_argument("--db", default=_default_db())
    ps.add_argument("--environment", default="production", help="部署环境，默认 production")
    ps.set_defaults(func=_cmd_status)

    pd = sub.add_parser(
        "deploy-latest",
        help="将 latest 部署为 champion (需 MT_CHAMPION_DEPLOY_APPLY=1 + --confirm)",
    )
    pd.add_argument("--model-id", required=True)
    pd.add_argument("--db", default=_default_db())
    pd.add_argument("--environment", default="production")
    pd.add_argument("--confirm", action="store_true")
    pd.add_argument("--force", action="store_true", help="已有 champion 时仍覆盖")
    pd.add_argument("--notes", default="")
    pd.set_defaults(func=_cmd_deploy_latest)
    return p


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args) or 0)


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
