"""R5 复盘与标定分析师 — 机械半边 (Agent SPEC §7.5/§9.3, A3).

R5 (DSH-goal) 负责解读数字; 本模块只做可机械的部分:
- collect_weekly_inputs: 归集周度 validate/calibrate/cohort/layer_validate/
  一致性度量产物 → 单份「解读输入包」JSON (数字归集, 不解读);
- collect_daily_inputs: 归集当日 agent_runs 汇总 + 池快照 + 信号统计;
- write_weekly_retro: R5 解读报告落盘 + agent_runs 记账 (R5 行 + 证据链闸挂接点);
- write_daily_retro: 日复盘模板落盘 + 记账。

解读永远由 DSH-goal 会话完成, 本模块不调用 LLM (原则 2 档位分流)。

消费形态 (E-5 裁决「保留 R5 角色」, 2026-09-26 补入口):
本模块此前**零生产消费方且无任何入口** —— 而 ``dsh/intel_review/goals/weekly_retro_goal.md``
的契约明文假设「输入包已由机械层归集」, 前提从未成立。现按同批 ``minutes_pipeline``
的形态补内联 CLI (``python -m my_trader_pkg.intel.retro_analyst …``), 由 R5 会话按需调用;
**刻意不挂计划任务** —— 产物零代码消费方、唯一读者是 R5 会话, 周批自动跑会在无人解读的
周次白跑 (对照: ``consistency_batch`` 挂周批是因为其产物被其他代码 glob 读取)。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.config import IntelConfig

logger = logging.getLogger("hx.intel.retro_analyst")

# 周度产物清单: 文件名模式 → 用途 (collect 时按 latest 读取)
_WEEKLY_PATTERNS = {
    "validate": "validate_P2_*.json",
    "review_validate": "review_validate_P3_*.json",
    "calibrate": "calibrate_*.json",
    "cohort": "cohort_*.json",
    "layer_validate": "layer_validate_*.json",
    "consistency": "consistency_*.json",
}


def _reports_dir(cfg: IntelConfig) -> Path:
    d = cfg.data_dir / "reports"
    d.mkdir(parents=True, exist_ok=True)
    return d


def _latest(reports_dir: Path, pattern: str) -> dict[str, Any] | None:
    cands = sorted(reports_dir.glob(pattern), reverse=True)
    if not cands:
        return None
    try:
        return json.loads(cands[0].read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.warning("周度产物不可读: %s (%s)", cands[0], e)
        return None


def collect_weekly_inputs(cfg: IntelConfig, biz_date: _dt.date) -> dict[str, Any]:
    """归集全部周度产物为解读输入包 (缺失项记 null + note 诚实留痕)."""
    reports = _reports_dir(cfg)
    inputs: dict[str, Any] = {"biz_date": biz_date.isoformat(), "items": {}}
    for key, pattern in _WEEKLY_PATTERNS.items():
        inputs["items"][key] = _latest(reports, pattern)
    missing = [k for k, v in inputs["items"].items() if v is None]
    inputs["missing"] = missing
    inputs["note"] = (
        "部分周度产物缺失, 解读时不得虚构数字 (原则 4 诚实降级)."
        if missing
        else "全部周度产物就绪."
    )
    return inputs


def collect_daily_inputs(cfg: IntelConfig, biz_date: _dt.date) -> dict[str, Any]:
    """当日复盘输入: agent_runs 台账 + 高级池/信号心跳快照."""
    from my_trader_pkg.intel.agent_ledger import query

    rows = query(cfg.db_path, biz_date=biz_date.isoformat(), limit=500)
    by_role: dict[str, int] = {}
    by_status: dict[str, int] = {}
    total_cost = 0.0
    for r in rows:
        by_role[r["role"]] = by_role.get(r["role"], 0) + 1
        by_status[r["status"]] = by_status.get(r["status"], 0) + 1
        if r["cost_yuan"]:
            total_cost += float(r["cost_yuan"])

    def _heartbeat(name: str) -> dict[str, Any] | None:
        p = cfg.heartbeat_dir / name
        if not p.exists():
            return None
        try:
            return json.loads(p.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None

    return {
        "biz_date": biz_date.isoformat(),
        "agent_runs": {
            "n_runs": len(rows),
            "by_role": by_role,
            "by_status": by_status,
            "total_cost_yuan": round(total_cost, 2),
        },
        "high_pool": _heartbeat("high_pool.json"),
        "horizon_pools": _heartbeat("horizon_pools.json"),
        "d1": _heartbeat("d1.json"),
        "auction_full": _heartbeat("auction_full.json"),
    }


def _persist_md(out_dir: Path, fname: str, content: str) -> Path:
    from my_trader_pkg.common.atomic_io import atomic_write_text

    out_dir.mkdir(parents=True, exist_ok=True)
    p = out_dir / fname
    atomic_write_text(p, content)
    return p


def _record_run(cfg: IntelConfig, task: str, biz_date: _dt.date, artifacts: list[str]) -> None:
    try:
        from my_trader_pkg.intel.agent_ledger import record

        record(
            cfg.db_path,
            role="R5",
            engine="dsh-goal",
            task=task,
            model_tier="flagship",
            status="ok",
            artifacts=artifacts,
            evidence_ids=[],
            gate="",
            biz_date=biz_date.isoformat(),
        )
    except Exception:
        logger.warning("agent_runs 记账失败 (R5 %s)", task, exc_info=True)


def write_weekly_retro(
    cfg: IntelConfig,
    biz_date: _dt.date,
    *,
    content: str,
    inputs: dict[str, Any],
) -> Path:
    """R5 周度解读报告落盘 (content 由 DSH-goal 产出) + 输入包归档 + 记账."""
    out_dir = cfg.data_dir / "agent"
    report = _persist_md(out_dir, f"weekly_retro_{biz_date.strftime('%Y%m%d')}.md", content)
    inputs_path = out_dir / f"weekly_retro_inputs_{biz_date.strftime('%Y%m%d')}.json"
    from my_trader_pkg.common.atomic_io import atomic_write_json

    atomic_write_json(inputs_path, inputs)
    _record_run(cfg, "weekly_retro", biz_date, [str(report), str(inputs_path)])
    return report


def write_daily_retro(cfg: IntelConfig, biz_date: _dt.date, *, content: str) -> Path:
    """日复盘报告落盘 + 记账."""
    out_dir = cfg.data_dir / "agent"
    report = _persist_md(out_dir, f"daily_retro_{biz_date.strftime('%Y%m%d')}.md", content)
    _record_run(cfg, "daily_retro", biz_date, [str(report)])
    return report


def weekly_inputs_path(cfg: IntelConfig, biz_date: _dt.date) -> Path:
    """周度输入包落点 (``weekly_retro_goal.md`` 契约点名的「唯一数字源」)."""
    return cfg.data_dir / "agent" / f"weekly_retro_inputs_{biz_date.strftime('%Y%m%d')}.json"


def _main(argv: list[str] | None = None) -> int:
    """R5 机械半边入口: ``collect`` 归集输入包 / ``write`` 落盘解读报告 + 记账.

    退出码: 0 = 成功; 1 = 周度六类产物**全缺**(输入包为空壳, 不假绿);
    2 = 入参不可用(--file 不可读 / 日期非法)。
    """
    import argparse

    parser = argparse.ArgumentParser(prog="retro_analyst")
    sub = parser.add_subparsers(dest="cmd", required=True)
    for name in ("collect", "write"):
        p = sub.add_parser(name)
        p.add_argument("--period", required=True, choices=("weekly", "daily"))
        p.add_argument("--date", required=True, help="业务日 YYYY-MM-DD")
        if name == "write":
            p.add_argument("--file", required=True, help="R5 会话产出的解读 md 路径")
    args = parser.parse_args(argv)

    try:
        biz_date = _dt.date.fromisoformat(args.date)
    except ValueError:
        print(f"[retro_analyst] --date 不是 ISO 日期: {args.date!r}")
        return 2
    cfg = IntelConfig.from_env()

    if args.cmd == "collect":
        if args.period == "daily":
            # 日度契约不含独立输入包文件 (write_daily_retro 只落 md), 直接打到 stdout。
            print(
                json.dumps(
                    collect_daily_inputs(cfg, biz_date),
                    ensure_ascii=False,
                    allow_nan=False,
                    default=str,
                )
            )
            return 0
        inputs = collect_weekly_inputs(cfg, biz_date)
        found = sorted(k for k, v in inputs["items"].items() if v is not None)
        missing = sorted(inputs["missing"])
        if not found:
            print(f"[retro_analyst] 周度六类产物全缺, 不写空壳输入包: {missing}")
            return 1
        from my_trader_pkg.common.atomic_io import atomic_write_json

        out = weekly_inputs_path(cfg, biz_date)
        out.parent.mkdir(parents=True, exist_ok=True)
        atomic_write_json(out, inputs)
        print(
            json.dumps(
                {"inputs": str(out), "found": found, "missing": missing},
                ensure_ascii=False,
                allow_nan=False,
            )
        )
        return 0

    try:
        content = Path(args.file).read_text(encoding="utf-8")
    except OSError as e:
        print(f"[retro_analyst] 解读稿不可读: {e}")
        return 2
    if args.period == "daily":
        report = write_daily_retro(cfg, biz_date, content=content)
    else:
        cached = weekly_inputs_path(cfg, biz_date)
        if cached.exists():
            # 复用 collect 落盘的快照, 保证 md 与归档输入包同一次归集 (不重算致漂移)。
            inputs = json.loads(cached.read_text(encoding="utf-8"))
        else:
            inputs = collect_weekly_inputs(cfg, biz_date)
        report = write_weekly_retro(cfg, biz_date, content=content, inputs=inputs)
    print(json.dumps({"report": str(report)}, ensure_ascii=False, allow_nan=False))
    return 0


if __name__ == "__main__":
    import sys as _sys

    _sys.exit(_main())


__all__ = [
    "collect_daily_inputs",
    "collect_weekly_inputs",
    "weekly_inputs_path",
    "write_daily_retro",
    "write_weekly_retro",
]
