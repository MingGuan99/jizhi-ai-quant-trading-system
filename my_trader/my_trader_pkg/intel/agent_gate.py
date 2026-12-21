"""agent 产物轻量闸 (Agent 体系建设 SPEC §13 L1) — 存在性三校验.

不复制 mid_pool_gate 语义 (那归池域); 本闸只对 R1/R3/R5/R6 等批外
agent 产物收口:
① artifacts 均存在 (.json 另校验 JSON 合法; 非 .json 仅存在性);
② agent_runs 有对应记账行 (role + biz_date);
③ (--require-evidence) 记账行 evidence_ids 非空且为字符串数组.

**本闸是通用存在性/形状闸, 不是原文校验器** (2026-10-15 澄清): ③ 只证明
「台账里的 evidence_ids 非空且是字符串数组」, **既不读原文、也不校验引用是否
逐字命中原文**。把 ③ 读成「原文逐字校验已完成」是过度声明。域内原文逐字
校验属于各域入库边界 (如纪要深读 = ``intel/minutes_pipeline.py`` 的
``verify_source_evidence``, 对 ``--role R1`` 的 ``evidence_spans`` 逐字命中
指定 ``source_file``); 不要为满足某域需要而把本通用闸改成所有角色的原文
校验器。

用法:
    python -m my_trader_pkg.intel.agent_gate check --role R1 --date 2026-08-25 \\
        --artifacts data/intel/agent/xxx.json [--require-evidence]
退出码: 0 通过 / 1 未通过 / 2 参数致命.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))


def check(
    *,
    db_path: str | Path,
    role: str,
    biz_date: str,
    artifacts: list[str],
    require_evidence: bool = False,
) -> tuple[bool, list[str]]:
    msgs: list[str] = []
    for a in artifacts:
        p = Path(a)
        if not p.exists():
            msgs.append(f"artifact 缺失: {a}")
            continue
        # 按后缀分支: .json 才做 JSON 合法性校验; 非 .json (goal 契约的 .md
        # 报告等) 只做存在性校验 —— 无差别 json.loads 会把合法 .md 产物
        # 误判 FAIL (B7 审计 2026-08-28)。
        if p.suffix.lower() == ".json":
            try:
                json.loads(p.read_text(encoding="utf-8"))
            except (OSError, ValueError) as e:
                msgs.append(f"artifact 不可读/非合法 JSON: {a} ({e})")
    from my_trader_pkg.intel.agent_ledger import query

    rows = query(db_path, role=role, biz_date=biz_date, limit=5)
    if not rows:
        msgs.append(f"agent_runs 无记账行 (role={role}, date={biz_date})")
    else:
        row = rows[0]
        # R3-24 修复 (2026-09-14, 三轮审计 S3): 原闸门三项判据全部取自**与被闸方
        # 同一方提供的 CLI 参数**, 且对台账行 ``status`` 盲判 —— status='failed' 的
        # 行照样 PASS、``--artifacts`` 缺省为空时存在性判据恒真(vacuous PASS)。
        # 改为以**台账列为独立事实源**: (a) status 失败即 FAIL;
        # (b) 台账 artifacts 列的路径逐一做存在性校验(不再只信 CLI 自证)。
        status = row.get("status")
        if status in ("failed", "gate_failed"):
            msgs.append(f"记账行 status={status} (该角色产物验收未通过)")
        arts_raw = row.get("artifacts") or "[]"
        try:
            arts: Any = json.loads(arts_raw)
        except ValueError:
            arts = []
            msgs.append("记账行 artifacts 非法 JSON")
        if isinstance(arts, list):
            for ap in arts:
                if not Path(str(ap)).exists():
                    msgs.append(f"记账行 artifact 缺失: {ap}")
        ev_raw = row.get("evidence_ids") or "[]"
        try:
            ev: Any = json.loads(ev_raw)
        except ValueError:
            ev = None
            msgs.append("记账行 evidence_ids 非法 JSON")
        if require_evidence and not (
            isinstance(ev, list) and ev and all(isinstance(i, str) for i in ev)
        ):
            msgs.append("require-evidence 但 evidence_ids 空/非字符串数组")
    return (not msgs), msgs


def _main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="agent_gate")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("check")
    p.add_argument("--db", default="", help="SQLite 路径 (默认 intel.sqlite)")
    p.add_argument("--role", required=True)
    p.add_argument("--date", required=True, help="业务日 YYYY-MM-DD")
    p.add_argument("--artifacts", default="", help="逗号分隔产物路径")
    p.add_argument("--require-evidence", action="store_true")
    args = parser.parse_args(argv)
    if args.cmd != "check":
        parser.error("仅支持 check 子命令")
    from my_trader_pkg.intel.agent_ledger import default_db_path

    db = args.db or default_db_path()
    ok, msgs = check(
        db_path=db,
        role=args.role,
        biz_date=(
            # R2-B7 (B7-5): 8 位日期查表恒零命中 → 闸门假 FAIL (fail-closed
            # 方向但为误报); 与 agent_ledger._norm_date 同口径归一
            (
                f"{args.date[:4]}-{args.date[4:6]}-{args.date[6:]}"
                if len(args.date) == 8 and args.date.isdigit()
                else args.date
            )
            if args.date
            else ""
        ),
        artifacts=[a for a in args.artifacts.split(",") if a.strip()],
        require_evidence=args.require_evidence,
    )
    for m in msgs:
        print(f"[agent_gate] {m}")
    print(f"[agent_gate] {'PASS' if ok else 'FAIL'} role={args.role} date={args.date}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(_main())


__all__ = ["check"]
