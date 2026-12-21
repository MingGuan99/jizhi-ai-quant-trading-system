"""策略研究闭环 (Agent 体系建设 SPEC §7.3/§9.4, A2) — R3 三体的机械半边.

R3 策略研究员 (DSH-goal) 产出 proposals JSON; 本模块是机械层:
- validate_proposals: proposals schema 机械闸 (agent 只提议, schema 不过不开跑);
- run_runner: 消费 proposals → executor (默认 subprocess 调 batch_backtest,
  测试注入 mock) → evaluate_result 统计闸 → 建议 JSON 落盘 + agent_runs 记账;
- record_adoption: 人工采纳动作接审批流留痕 (ai_approvals + agent_runs)。

只出建议不产真钱: 参数生效永远走 set_live_params 四步 (人工), 本模块
无任何写生产参数的路径 (SPEC §7.3 执行边界)。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import math
import subprocess
import sys
from pathlib import Path
from typing import Any, Callable
from uuid import uuid4

from my_trader_pkg.intel.config import IntelConfig

logger = logging.getLogger("hx.intel.strategy_research")

_ROOT = Path(__file__).resolve().parents[2]

MIN_SAMPLE_DAYS = 5  # 统计闸 (SPEC §7.3, 复用 calibrate 纪律): 样本 <5 日不产出结论
PROPOSAL_KINDS = ("param_grid", "factor_candidate", "filter_rule")


# ---- 数据访问层 (工具面 + runner 共用; 全部只读) ---------------------------


def list_strategies() -> list[dict[str, Any]]:
    """策略清单 (轻量: 读 backtest_entries 元数据表, 不触发 nautilus 导入)."""
    from decimal import Decimal

    from strategies.backtest_entries import _BACKTEST_ENTRIES

    def _jsonable(v: Any) -> Any:  # backtest_entries 参数为混合原生值（Decimal/str/int 等）
        # default_params 含 Decimal (trade_size 等) → MCP JSON-RPC 序列化炸
        return float(v) if isinstance(v, Decimal) else v

    return [
        {
            "strategy_id": sid,
            "data_type": e.data_type,
            "category": e.category,
            "uses_actor": e.uses_actor,
            "default_params": {k: _jsonable(v) for k, v in (e.default_params or {}).items()},
        }
        for sid, e in sorted(_BACKTEST_ENTRIES.items())
    ]


def get_strategy(strategy_id: str) -> dict[str, Any] | None:
    for s in list_strategies():
        if s["strategy_id"] == strategy_id:
            return s
    return None


def default_factor_db() -> Path:
    """因子库路径: 与 web_monitor/routers/factor_research 同口径 (env 可覆盖)."""
    from my_trader_pkg.env_utils import env_str

    raw = env_str("MT_FACTOR_STORE_DB").strip()
    return Path(raw) if raw else _ROOT / "data" / "factor_store.db"


def list_factors(
    db_path: str | Path | None = None, *, status: str = "", limit: int = 50
) -> list[dict[str, Any]]:
    from my_trader_pkg.research.factor_store import FactorStore

    st = FactorStore(str(db_path or default_factor_db()))
    return st.list_factors(status=status or None, limit=limit)


def get_factor(db_path: str | Path | None, factor_id: str) -> dict[str, Any]:
    from my_trader_pkg.research.factor_store import FactorStore

    st = FactorStore(str(db_path or default_factor_db()))
    out = st.get_factor(factor_id) or {}
    if out:
        out["factor_id"] = out.get("id", factor_id)  # factors 表 PK 列名为 id
        out["metrics"] = st.get_metrics(factor_id) or {}
    return out


def default_results_dir() -> Path:
    # ED-F11 (2026-09-22): 收敛单源 backtest_results_paths —— 与 runner/api 同源
    # (env/配置 > 仓库根缺省, 相对值锚定仓库根); 本函数旧缺省值即仓库根绝对路径,
    # 行为不变, 仅消除第三处独立解析。
    from my_trader_pkg.backtest_results_paths import resolve_results_dir

    return resolve_results_dir()


def read_backtest_result(results_dir: str | Path | None, job_id: str = "") -> dict[str, Any]:
    """读回测结果 JSON (job_id 空 = 最新一份). 结果白名单字段见
    backtest_runner._save_results; 此处原样返回, 不做二次加工.

    J7-AUTH-F03 (2026-09-28): job_id 来自 AI 工具入参 (A2 可控), 此前
    ``d / f"{job_id}.json"`` 无任何校验 —— ``../`` 相对穿越与 Windows
    绝对路径 (pathlib 拼接绝对路径会整体替换基目录) 均可读任意 .json,
    错误消息回显完整路径成探测 oracle。现收敛为安全字符白名单
    (真实 job_id 由 runner 生成, 形如 ``uuid4`` hex / ``{ts}_{sid}``,
    均在白名单内), 错误消息不回显基目录绝对路径。
    """
    import re

    d = Path(results_dir) if results_dir else default_results_dir()
    if job_id:
        if not re.fullmatch(r"[A-Za-z0-9_\-.]{1,128}", job_id) or job_id in {".", ".."}:
            return {"success": False, "error": f"job_id 含非法字符: {job_id!r}"}
        p = d / f"{job_id}.json"
        if not p.exists():
            return {"success": False, "error": f"job 结果不存在: {job_id}"}
    else:
        cands = sorted(d.glob("*.json")) if d.exists() else []
        if not cands:
            return {"success": False, "error": "结果目录无 JSON 文件"}
        p = cands[-1]
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        return {"success": False, "error": f"结果不可读: {type(e).__name__}"}
    return {
        "success": True,
        "job_id": p.stem,
        "strategy_id": data.get("strategy_id"),
        "status": data.get("status"),
        "metrics": data.get("metrics"),
        "data_period": data.get("data_period"),
    }


# ---- proposals schema 机械闸 ----------------------------------------------


def validate_proposals(
    payload: Any,
) -> list[str]:  # MCP 外部输入，直接调用可能传非 dict（下方保留防御校验）
    """机械校验 proposals JSON; 返回错误清单 (空 = 通过)."""
    errs: list[str] = []
    if not isinstance(payload, dict):
        return ["payload 必须是对象"]
    entries = payload.get("entries")
    if not isinstance(entries, list) or not entries:
        return ["entries 必须是非空数组"]
    seen: set[str] = set()
    for i, e in enumerate(entries):
        tag = f"entries[{i}]"
        if not isinstance(e, dict):
            errs.append(f"{tag}: 必须是对象")
            continue
        pid = str(e.get("proposal_id") or "")
        if not pid:
            errs.append(f"{tag}: proposal_id 必填")
        elif pid in seen:
            errs.append(f"{tag}: proposal_id 重复 {pid}")
        seen.add(pid)
        sid = str(e.get("strategy_id") or "")
        if not sid:
            errs.append(f"{tag}: strategy_id 必填")
        elif get_strategy(sid) is None:
            errs.append(f"{tag}: 未注册策略 {sid}")
        if e.get("kind") not in PROPOSAL_KINDS:
            errs.append(f"{tag}: kind 必须是 {PROPOSAL_KINDS} 之一")
        if not isinstance(e.get("params"), dict) or not e.get("params"):
            errs.append(f"{tag}: params 必须是非空对象")
        if not str(e.get("hypothesis") or "").strip():
            errs.append(f"{tag}: hypothesis 必填 (可检验假设)")
        ev = e.get("evidence")
        if (
            not isinstance(ev, list)
            or not ev
            or not all(isinstance(x, str) and x.strip() for x in ev)
        ):
            errs.append(f"{tag}: evidence 必须是非空字符串数组 (证据链纪律)")
    return errs


# ---- 统计闸 + runner -------------------------------------------------------


def _finite_safe(obj: Any) -> Any:
    """非有限浮点 → None: verdict/建议 JSON 恒标准 JSON (``allow_nan=False`` 兜底).

    24h 审计 20260825: executor 返回 NaN/Inf 指标时裸 ``allow_nan=False`` 会
    ValueError 炸整批写入 (全部回测算完才丢), 与 persistence #4205 同族。
    """
    if isinstance(obj, float) and not math.isfinite(obj):
        return None
    if isinstance(obj, dict):
        return {k: _finite_safe(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_finite_safe(v) for v in obj]
    return obj


def evaluate_result(result: dict[str, Any]) -> dict[str, Any]:
    """单个回测结果的统计闸: <5 交易日样本不产出结论 (诚实降档)."""
    status = str(result.get("status") or "ok")
    if status not in ("ok", "completed", "success", ""):
        return {"verdict": "error", "note": f"回测状态异常: {status}"}
    metrics = result.get("metrics") or {}
    trp = metrics.get("total_return_pct") if isinstance(metrics, dict) else None
    if trp is None:
        return {"verdict": "error", "note": "metrics 缺失 (total_return_pct 无值)"}
    # 非有限/布尔收益不得判 candidate: NaN 使阈值比较恒假 (D-001 同族)
    if isinstance(trp, bool) or not isinstance(trp, (int, float)) or not math.isfinite(trp):
        return {"verdict": "error", "note": f"total_return_pct 非有限/非法: {trp!r}"}
    try:
        n_days = int(result.get("n_days") or 0)
    except (TypeError, ValueError):
        n_days = 0  # NaN/坏样本数按样本不足降档, 不炸批次
    if n_days < MIN_SAMPLE_DAYS:
        return {
            "verdict": "insufficient_sample",
            "note": f"样本 {n_days} < {MIN_SAMPLE_DAYS} 交易日, 不产出结论",
        }
    return {
        "verdict": "candidate",
        "n_days": n_days,
        "total_return_pct": trp,
        "sharpe_ratio": _finite_safe(metrics.get("sharpe_ratio")),
        "max_drawdown_pct": _finite_safe(metrics.get("max_drawdown_pct")),
    }


def _default_executor(proposal: dict[str, Any], cfg: IntelConfig) -> dict[str, Any]:
    """默认执行器: subprocess 调 scripts/batch_backtest.py (复用既有回测设施).

    传 --output 落盘回测汇总 JSON 并解析对应策略条目的 metrics 回填 ——
    统计闸 (evaluate_result) 依赖 total_return_pct, metrics 恒空会恒判 error
    (裁-01 裁决修, 2026-08-29)。失败诚实标 error 不炸批。"""
    bt = proposal.get("backtest") or {}
    out_dir = cfg.data_dir / "agent"
    out_dir.mkdir(parents=True, exist_ok=True)
    tmp_out = out_dir / f"bt_probe_{uuid4().hex[:8]}.json"
    cmd = [
        sys.executable,
        str(_ROOT / "scripts" / "batch_backtest.py"),
        "--strategy",
        str(proposal["strategy_id"]),
        "--symbol",
        str(bt.get("symbol", "600000.XSHG")),
        "--days",
        str(bt.get("days", 180)),
        "--output",
        str(tmp_out),
    ]
    try:
        try:
            r = subprocess.run(cmd, capture_output=True, check=False, timeout=1800, cwd=str(_ROOT))
        except (OSError, subprocess.TimeoutExpired) as e:
            return {"status": "error", "note": f"回测进程失败: {e}", "metrics": {}, "n_days": 0}
        if r.returncode != 0:
            return {
                "status": "error",
                "note": f"回测退出码 {r.returncode}",
                "metrics": {},
                "n_days": 0,
            }
        try:
            rows = json.loads(tmp_out.read_text(encoding="utf-8"))
        except (OSError, ValueError) as e:
            return {
                "status": "error",
                "note": f"回测输出不可读: {e}",
                "metrics": {},
                "n_days": 0,
            }
        row = (
            next(
                (
                    x
                    for x in rows
                    if isinstance(x, dict)
                    and str(x.get("strategy_id")) == str(proposal["strategy_id"])
                ),
                None,
            )
            if isinstance(rows, list)
            else None
        )
        if row is None:
            return {
                "status": "error",
                "note": f"回测输出无策略 {proposal['strategy_id']} 条目",
                "metrics": {},
                "n_days": 0,
            }
        metrics = row.get("metrics") if isinstance(row.get("metrics"), dict) else {}
        # batch_backtest --output 的条目 status 契约 = BacktestResult.status
        # ("DONE"/"FAILED", backtest_api), 与旧 "ok/completed" 口径兼容归一
        if str(row.get("status") or "").strip().upper() not in (
            "DONE",
            "OK",
            "COMPLETED",
            "SUCCESS",
            "",
        ):
            return {
                "status": "error",
                "note": f"回测条目状态异常: {row.get('status')}",
                "metrics": metrics,
                "n_days": 0,
            }
        # R2-B7 (B7-1/B7-2): days 非整数形态 (None/"180.5") 原裸 int() 抛
        # TypeError 穿透无 except 的执行器炸整批; 防御归一 + 口径标注
        # (n_days 为「请求窗口」, 实际样本天数待 batch_backtest 输出补字段)
        try:
            n_days = int(float(bt.get("days", 180)))
        except (TypeError, ValueError):
            n_days = 0
        return {"status": "ok", "metrics": metrics, "n_days": n_days}
    finally:
        tmp_out.unlink(missing_ok=True)


def run_runner(
    cfg: IntelConfig,
    today: _dt.date,
    proposals_path: Path,
    *,
    executor: Callable[[dict[str, Any], IntelConfig], dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """三段式机械半边: 校验 → 执行 → 统计闸 → 建议 JSON + agent_runs 记账.

    executor 注入点供测试 mock (A2 验收线: mock 回测结果全流程走通)。"""
    try:
        payload = json.loads(Path(proposals_path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        return {"ok": False, "status": "gate_failed", "errors": [f"proposals 不可读: {e}"]}
    errs = validate_proposals(payload)
    if errs:
        return {"ok": False, "status": "gate_failed", "errors": errs}
    exec_fn = executor or _default_executor
    evaluated: list[dict[str, Any]] = []
    for prop in payload["entries"]:
        result = exec_fn(prop, cfg)
        verdict = evaluate_result(result)
        evaluated.append(
            {
                "proposal_id": prop["proposal_id"],
                "strategy_id": prop["strategy_id"],
                "kind": prop["kind"],
                "params": prop["params"],
                "verdict": verdict["verdict"],
                "note": verdict.get("note", ""),
                "metrics": result.get("metrics") or {},
                "n_days": result.get("n_days") or 0,
            }
        )
    out = {
        "date": today.isoformat(),
        "proposals_n": len(payload["entries"]),
        "evaluated": evaluated,
        "note": "建议仅供人工采纳; 参数生效走 set_live_params 四步 (SPEC §7.3)",
    }
    out_dir = cfg.data_dir / "agent"
    out_dir.mkdir(parents=True, exist_ok=True)
    advice_path = out_dir / f"strategy_advice_{today.strftime('%Y%m%d')}.json"
    out = _finite_safe(out)  # 返回值与落盘同口径: 非有限指标归一 None
    # R2-B7 (B7-3): 原子写 (第一轮 F10 报告族同型漏修; A5 collect_gain_summary
    # 活读该文件, 半写 JSON 会被误登「无产物」)
    from my_trader_pkg.common.atomic_io import atomic_write_json

    atomic_write_json(advice_path, json.loads(json.dumps(out, ensure_ascii=False, allow_nan=False)))
    try:
        from my_trader_pkg.intel.agent_ledger import record as _record_run

        _record_run(
            cfg.db_path,
            role="R3",
            engine="strategy-research-runner",
            task="strategy_research",
            model_tier="flagship",
            status="ok",
            n_outputs=len(evaluated),
            artifacts=[str(advice_path), str(proposals_path)],
            evidence_ids=[e["proposal_id"] for e in payload["entries"]],
            gate="schema_pass; verdicts=" + ",".join(sorted({v["verdict"] for v in evaluated})),
            biz_date=today.isoformat(),
        )
    except Exception:
        logger.warning("agent_runs 记账失败 (strategy_research)", exc_info=True)
    return {**out, "ok": True, "status": "ok", "advice_path": str(advice_path)}


# ---- 人工采纳留痕 (SPEC §8.3: set_live_params 前记一条 approval) ------------


def record_adoption(
    db_path: str | Path,
    *,
    proposal_id: str,
    strategy_id: str,
    params: dict[str, Any],
    adopted_by: str,
    biz_date: str | None = None,
) -> dict[str, Any]:
    """人工采纳动作留痕: ai_approvals (submit+approve, source=human) + agent_runs.

    本函数只留痕不生效 —— 真正的参数落地仍走 set_live_params 四步。"""
    from my_trader_pkg.ai_tools.approvals import get_approval_queue

    q = get_approval_queue()
    rec = q.submit(
        tool_name="strategy_research_adopt",
        args={
            "proposal_id": proposal_id,
            "strategy_id": strategy_id,
            "params": params,
        },
        requester=adopted_by,
        source="human",
        reason=f"R3 建议采纳留痕 (proposal={proposal_id})",
    )
    q.approve(rec.id, approver=adopted_by, note="人工采纳 (record-only, 参数另走四步生效)")
    from my_trader_pkg.intel.agent_ledger import record as _record_run

    _record_run(
        db_path,
        role="R3",
        engine="human-adoption",
        task="params_adopted",
        model_tier="flagship",
        status="ok",
        n_outputs=1,
        artifacts=[],
        evidence_ids=[proposal_id],
        gate=f"approval_id={rec.id}",
        biz_date=biz_date,
    )
    return {"approval_id": rec.id, "status": "approved", "proposal_id": proposal_id}


__all__ = [
    "PROPOSAL_KINDS",
    "MIN_SAMPLE_DAYS",
    "default_factor_db",
    "default_results_dir",
    "evaluate_result",
    "get_factor",
    "get_strategy",
    "list_factors",
    "list_strategies",
    "read_backtest_result",
    "record_adoption",
    "run_runner",
    "validate_proposals",
]
