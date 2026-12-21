"""长线池 CLI 的 argparse 构造（自 lt/cli.py 拆出，2026-12-09 master 存量红清偿）。

拆出原因：``lt/cli.py`` 经 ruff format 后超过 1000 行阈值（python_large_files 棘轮），
把纯装配层（parser/subparser 定义）外移；处理器仍由 ``lt.cli`` 提供，本模块在调用期
惰性解析 ``lt.cli`` 以避免循环导入，既有 ``lt.cli._parser`` 再导出面保持不变。
"""

from __future__ import annotations

import argparse


def _parser() -> argparse.ArgumentParser:
    from my_trader_pkg.intel.lt import cli as _cli

    from my_trader_pkg.intel.lt.promotion import (
        APPROVAL_DECISIONS,
        APPROVAL_STAGES,
        PRIMARY_LOOKBACK_DAYS,
    )

    p = argparse.ArgumentParser(description="长线股票池 CLI (SPEC 20260908)")
    sub = p.add_subparsers(dest="command", required=True)

    for name, fn in (
        ("scan", _cli.cmd_scan),
        ("sector", _cli.cmd_sector),
        ("review", _cli.cmd_review),
        ("core", _cli.cmd_core),
        ("watch-seed", _cli.cmd_watch_seed),
        ("validate", _cli.cmd_validate),
    ):
        sp = sub.add_parser(name, help=f"lt_{name} 批单跑 (盘后)")
        sp.add_argument("--date", default="", type=_cli._ymd, help="YYYYMMDD (默认今日)")
        if name == "core":
            sp.add_argument(
                "--market-input-pack",
                default="",
                help="lt_core 盘后批必须显式传入的行情包路径",
            )
            sp.add_argument(
                "--market-input-sha256",
                default="",
                help="lt_core 行情包 sha256（与 --market-input-pack 同时必填）",
            )
        sp.set_defaults(fn=fn)

    pit = sub.add_parser("pit", help="独立 PIT 序列重建 + 收益桥 (REQ-L-017, 只读数据面)")
    pit.add_argument("--start", required=True, type=_cli._ymd, help="起始业务日 YYYYMMDD")
    pit.add_argument("--end", default="", type=_cli._ymd, help="结束业务日 YYYYMMDD (默认今日)")
    pit.set_defaults(fn=_cli.cmd_pit)

    cov = sub.add_parser("coverage", help="财务覆盖率证据探针 (REQ-L-005)")
    cov.add_argument("--date", default="", type=_cli._ymd, help="YYYYMMDD (默认今日)")
    cov.add_argument("--sample-n", type=int, default=None, help="抽样只数 (默认全量)")
    cov.set_defaults(fn=_cli.cmd_coverage)

    rc = sub.add_parser("recompute", help="历史业务日重算一致性 (REQ-L-006)")
    rc.add_argument("--dates", default="", help="逗号分隔 YYYYMMDD (默认最近三个评分日)")
    rc.add_argument("--runs", type=int, default=2, help="每日重跑次数 (默认 2)")
    rc.set_defaults(fn=_cli.cmd_recompute)

    ca = sub.add_parser("catalyst", help="主链事件→催化日历/证伪提醒 (REQ-L-031)")
    ca.add_argument("--date", default="", type=_cli._ymd, help="YYYYMMDD (默认今日)")
    ca.add_argument("--window-days", type=int, default=3, help="回看自然日数 (默认 3)")
    ca.set_defaults(fn=_cli.cmd_catalyst)

    pr = sub.add_parser("promote", help="初筛候选晋级批 (primary → 六维快审 → 双签 → watch)")
    pr.add_argument("--date", default="", type=_cli._ymd, help="YYYYMMDD (默认今日)")
    pr.add_argument(
        "--lookback-days",
        type=int,
        default=PRIMARY_LOOKBACK_DAYS,
        help=f"lt_primary 产物回看天数 (默认 {PRIMARY_LOOKBACK_DAYS})",
    )
    pr.set_defaults(fn=_cli.cmd_promote)

    ha = sub.add_parser("hypothesis", help="逻辑假设管理")
    hsub = ha.add_subparsers(dest="hcmd", required=True)
    hadd = hsub.add_parser("add", help="登记/修订逻辑假设 (EPS 三情景人工录入)")
    hadd.add_argument("--code", required=True)
    hadd.add_argument("--thesis", required=True, help="投资逻辑 (必带)")
    hadd.add_argument("--id", default="", help="hypothesis_id (默认自动生成)")
    hadd.add_argument("--catalyst", action="append", help="催化剂 (可多次)")
    hadd.add_argument("--falsify", action="append", help="证伪条件 (可多次)")
    hadd.add_argument("--eps-bull", type=float)
    hadd.add_argument("--eps-neutral", type=float)
    hadd.add_argument("--eps-bear", type=float)
    hadd.add_argument("--pe-target", type=float)
    hadd.add_argument("--pe-bear", type=float)
    hadd.add_argument("--horizon-months", type=int, default=36)
    hadd.set_defaults(fn=_cli.cmd_hypothesis_add)
    hshow = hsub.add_parser("show", help="查看假设")
    hshow.add_argument("--id", default="")
    hshow.add_argument("--code", default="")
    hshow.set_defaults(fn=_cli.cmd_hypothesis_show)
    mt_add = hsub.add_parser("mt-add", help="登记中线研究假设草稿")
    mt_add.add_argument("--code", required=True)
    mt_add.add_argument("--thesis", required=True)
    mt_add.add_argument("--catalyst", action="append", default=[])
    mt_add.add_argument("--falsify", action="append", required=True)
    mt_add.add_argument("--evidence", action="append", required=True, help="可复核来源，可多次填写")
    for option in ("eps-bull", "eps-neutral", "eps-bear", "pe-target", "pe-bear"):
        mt_add.add_argument(f"--{option}", type=float, required=True)
    mt_add.add_argument("--horizon-months", type=int, default=18)
    mt_add.set_defaults(fn=_cli.cmd_mt_hypothesis)
    mt_sign = hsub.add_parser("mt-sign", help="按草稿编号人工签认中线研究假设")
    mt_sign.add_argument("--id", required=True)
    mt_sign.set_defaults(fn=_cli.cmd_mt_hypothesis)

    sh = sub.add_parser("show", help="池条目查看")
    sh.add_argument("--layer", required=True, choices=("watch", "core"))
    sh.add_argument("--code", default="")
    sh.set_defaults(fn=_cli.cmd_show_pool)

    ex = sub.add_parser("exit", help="人工退出池条目 (带再入冷却登记)")
    ex.add_argument("--code", required=True)
    ex.add_argument("--layer", required=True, choices=_cli._EXIT_LAYERS)
    ex.add_argument("--reason", required=True, choices=sorted(_cli.EXIT_REASONS))
    ex.set_defaults(fn=_cli.cmd_exit)

    sg = sub.add_parser("sign", help="人工第二签登记 (只写审批留痕, 不触达下单)")
    sg.add_argument("--code", required=True)
    sg.add_argument("--decision", required=True, choices=list(APPROVAL_DECISIONS))
    sg.add_argument("--signer", required=True, help="签署人 (非空, 禁用机器署名占位)")
    sg.add_argument("--note", default="", help="签署说明 (留痕原文)")
    sg.add_argument(
        "--layer", default="watch", choices=("watch", "core"), help="目标层 (留痕元数据)"
    )
    sg.add_argument("--date", default="", type=_cli._ymd, help="YYYYMMDD (默认今日)")
    sg.set_defaults(fn=_cli.cmd_sign)

    ap = sub.add_parser("approvals", help="审批留痕查询 (含第二签齐备性)")
    ap.add_argument("--code", default="", help="可选: 只查该标 (并判第二签是否有效)")
    ap.add_argument("--stage", default="", choices=("", *APPROVAL_STAGES))
    ap.set_defaults(fn=_cli.cmd_approvals)

    dp = sub.add_parser("deploy-preview", help="核心池可投性预检 (只出报告不部署)")
    dp.add_argument("--date", default="", type=_cli._ymd, help="YYYYMMDD (默认今日)")
    dp.set_defaults(fn=_cli.cmd_deploy_preview)
    return p
