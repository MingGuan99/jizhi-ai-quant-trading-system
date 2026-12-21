"""``historical_rebuild`` 的 CLI 入口（拆分以满足「生产 Python 文件 >1000 行」棘轮）。

模块职责：参数解析、purpose/pools 前置校验、网络环境准备、逐池终态表输出、退出码。
编排本身在 :mod:`my_trader_pkg.intel.historical_rebuild`；本模块只做入口层适配，
不重复任何业务判定。

⚠ 正式入口是 ``python -m my_trader_pkg.intel.historical_rebuild``（本模块由它的
``__main__`` 薄壳驱动）。直接 ``python -m my_trader_pkg.intel.historical_rebuild_cli``
时：无参/缺参一律非零退出并打印用法 —— 不允许出现「导入即成功、rc=0、零产物」。
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import sys
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.historical_support import POOL_ORDER
from my_trader_pkg.intel.historical_rebuild import (
    BACKFILL_PURPOSE,
    R_BAD_DAY,
    R_NO_ARGS,
    R_POOL_UNKNOWN,
    R_PURPOSE,
    R_STEP_FAILED,
    _parse_day,
    _resolve_pools,
    run_day_rebuild,
)


def format_table(receipt: dict[str, Any]) -> str:
    """逐池终态表（人读；与收据同源，不另算）。编排模块只出结构化收据。"""
    header = f"日期 {receipt['business_day']}  池 {','.join(receipt['requested_pools'])}"
    lines = [header, f"{'池/步骤':<22}{'终态':<16}{'原因码':<34}产物"]
    for row in receipt["table"]:
        if row["pool"] == "documents":
            continue
        lines.append(
            f"{row['pool'] + '/' + row['step']:<22}{row['status']:<16}"
            f"{row['reason_code']:<34}{row['artifact']}"
        )
    docs = [row for row in receipt["table"] if row["pool"] == "documents"]
    if docs:
        counts: dict[str, int] = {}
        for row in docs:
            counts[row["status"]] = counts.get(row["status"], 0) + 1
        lines.append(
            f"文档回放: {len(docs)} 源  " + " ".join(f"{k}={v}" for k, v in sorted(counts.items()))
        )
    summary = receipt["summary"]
    lines.append("汇总: " + " ".join(f"{key}={value}" for key, value in summary.items()))
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    from my_trader_pkg.intel.xtquant_entry import prepare_xtquant_entry

    # 首次触达 xtquant 前修补连接配置（审计 20261120 H3）；本编排直调各泳道
    # ``run_*_historical_backfill`` 函数，绕过它们 ``main`` 里的同一修补
    # （#10913/#10918/#10939/#10950 同型第六处遗漏，2026-11-19 假冰点实证）。
    # lt/mt/ms/st/bc/thermometer/universe 全部在本进程内、经 ``run_day_rebuild``
    # 于本调用之后执行，无子进程入口，故此处单点修补即覆盖全部泳道。
    prepare_xtquant_entry()
    parser = argparse.ArgumentParser(
        description="通用历史业务日重建编排（六泳道 + 三支撑面；purpose 恒为 backfill）"
    )
    parser.add_argument("--state-root", required=True, type=Path)
    parser.add_argument(
        "--data-dir", required=True, type=Path, help="目标 data/intel（隔离根优先）"
    )
    parser.add_argument("--date", required=True, help="业务日 YYYYMMDD（必须早于北京今日）")
    parser.add_argument("--pools", default="all", help=f"all 或逗号列表（{','.join(POOL_ORDER)}）")
    parser.add_argument("--purpose", default=BACKFILL_PURPOSE)
    parser.add_argument("--operator", default="", help="操作者署名（留痕）")
    parser.add_argument("--reason", default="", help="重建原因（留痕）")
    parser.add_argument("--sandbox", type=Path, default=None)
    parser.add_argument("--market-input-pack", type=Path, default=None)
    parser.add_argument("--market-input-sha256", default="")
    parser.add_argument(
        "--quality-root",
        type=Path,
        default=None,
        help="历史日质量原件根；只允许指向包自带 quality 目录（run 目录内），缺省读共享状态根",
    )
    parser.add_argument("--documents", default="auto", help="auto|off 或源列表（逗号分隔）")
    parser.add_argument("--allow-predecessor-gap", action="store_true")
    parser.add_argument("--continue-on-failure", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--json", action="store_true", help="只输出 JSON 收据")
    raw = list(sys.argv[1:] if argv is None else argv)
    if not raw:
        # 无参/走空时「导入即成功」曾让 ``python -m ..._cli`` rc=0、零输出、零产物
        # （2026-11-19 1.0.37 实证）。入口层显式拒绝：用法 + 原因码进 stderr。
        parser.print_usage(sys.stderr)
        print(
            json.dumps(
                {
                    "ok": False,
                    "error_code": R_NO_ARGS,
                    "error": (
                        "无参调用：本模块只是 CLI 实现，正式入口是 "
                        "python -m my_trader_pkg.intel.historical_rebuild（用法见 usage）"
                    ),
                },
                ensure_ascii=False,
                allow_nan=False,
            ),
            file=sys.stderr,
        )
        return 2
    args = parser.parse_args(raw)

    try:
        day = _parse_day(args.date)
    except ValueError:
        print(
            json.dumps(
                {"ok": False, "error_code": R_BAD_DAY, "error": "--date 必须为 YYYYMMDD"},
                ensure_ascii=False,
                allow_nan=False,
            )
        )
        return 2
    if str(args.purpose) != BACKFILL_PURPOSE:
        print(
            json.dumps(
                {
                    "ok": False,
                    "error_code": R_PURPOSE,
                    "error": f"--purpose 只接受 {BACKFILL_PURPOSE!r}: {args.purpose!r}",
                },
                ensure_ascii=False,
                allow_nan=False,
            )
        )
        return 2
    try:
        pools = _resolve_pools(args.pools)
    except ValueError as exc:
        print(
            json.dumps(
                {"ok": False, "error_code": R_POOL_UNKNOWN, "error": str(exc)},
                ensure_ascii=False,
                allow_nan=False,
            )
        )
        return 2
    if args.documents == "off":
        sources: tuple[str, ...] | None = ()
        replay = False
    elif args.documents == "auto":
        sources, replay = None, True
    else:
        sources = tuple(item.strip() for item in args.documents.split(",") if item.strip())
        replay = True
    try:
        if replay and not args.dry_run:
            # 批入口统一的网络环境准备（清代理 env + no_proxy=* + socket 兜底超时）。
            # 与 ``run_batch.main`` 同源复用，不在 run_* 库态里调用（见其 docstring）。
            from my_trader_pkg.intel.run_batch import _prepare_network_env

            _prepare_network_env()
        receipt = run_day_rebuild(
            state_root=args.state_root,
            data_dir=args.data_dir,
            day=day,
            pools=pools,
            operator=args.operator,
            reason=args.reason,
            purpose=args.purpose,
            sandbox_root=args.sandbox,
            dry_run=args.dry_run,
            allow_predecessor_gap=args.allow_predecessor_gap,
            continue_on_failure=args.continue_on_failure,
            market_input_pack=args.market_input_pack,
            market_input_sha256=args.market_input_sha256,
            quality_root=args.quality_root,
            document_sources=sources,
            replay_documents=replay,
            progress=(lambda message: None)
            if args.json
            else (lambda message: print(message, flush=True)),
        )
    except ValueError as exc:
        text = str(exc)
        code = text.split(":", 1)[0] if ":" in text else R_STEP_FAILED
        print(
            json.dumps(
                {"ok": False, "error_code": code, "error": text},
                ensure_ascii=False,
                allow_nan=False,
            )
        )
        return 2
    if args.json:
        print(json.dumps(receipt, ensure_ascii=False, allow_nan=False, default=str))
    else:
        print(format_table(receipt), flush=True)
        print(
            json.dumps(
                {"ok": receipt["ok"], "receipt": receipt.get("receipt_path", "")},
                ensure_ascii=False,
                allow_nan=False,
            )
        )
    return 0 if receipt["ok"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
