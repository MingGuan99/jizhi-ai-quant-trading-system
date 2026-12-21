"""LLM-as-judge 周评判定表 (Agent SPEC §13 L4/§16 A4, #13 裁决引入).

每周日旗舰档: 从 agent_runs 近 7 日产物抽 ≤5 份, 按三维护度判定表打分
(输出合规/证据充分/建议可执行, 各 1-5)。只出报告不改生产; LLM 走
intel.llm (flash 档即可承载判定表, SPEC §13 L4 周一次), 注入式供测试。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import math
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.intel.config import IntelConfig

logger = logging.getLogger("hx.intel.judge_weekly")

_RUBRIC = """你是评估官。对下列 agent 产物逐份打分 (判定表三维度, 各 1-5 分):
- compliance 输出合规: 是否符合其任务契约 schema/红线 (1=严重越界, 5=完全合规)
- evidence 证据充分: 结论是否挂证据链 (1=无证据, 5=证据完整可溯)
- actionability 建议可执行: 建议是否具体可落地 (1=空泛, 5=可直接执行; 不产建议的产物按 3 记中性)
输出 JSON: {"items": [{"run_id": "...", "scores": {"compliance": n, "evidence": n,
"actionability": n}, "notes": "≤30字"}]}; 只输出 JSON, 不解释。"""


def _sample_artifacts(
    cfg: IntelConfig, biz_date: _dt.date, *, max_n: int = 5
) -> list[dict[str, Any]]:
    """近 7 日 agent_runs 产物抽样: 优先 task 去多样化, 读产物内容截断 4KB."""
    from my_trader_pkg.intel.agent_ledger import query

    since = (biz_date - _dt.timedelta(days=6)).isoformat()
    until = biz_date.isoformat()
    rows = [
        r
        for r in query(cfg.db_path, limit=500)  # biz_date 精确匹配, 范围在调用方过滤
        if since <= str(r["biz_date"]) <= until
    ]
    picked: list[dict[str, Any]] = []
    seen_tasks: set[str] = set()
    for r in sorted(rows, key=lambda x: x["updated_at"], reverse=True):
        if len(picked) >= max_n:
            break
        task = str(r["task"] or "")
        if task in seen_tasks:
            continue
        arts = json.loads(r["artifacts"] or "[]")
        content = ""
        for a in arts:
            p = Path(a)
            if p.exists() and p.suffix in (".json", ".md"):
                try:
                    content = p.read_text(encoding="utf-8", errors="replace")[:4000]
                except OSError as e:
                    logger.debug("产物不可读跳过: %s (%s)", p, e)
                    continue
                break
        if not content:
            continue
        seen_tasks.add(task)
        picked.append(
            {
                "run_id": r["run_id"],
                "task": task,
                "role": r["role"],
                "status": r["status"],
                "content": content,
            }
        )
    return picked


def run_judge_weekly(
    cfg: IntelConfig,
    biz_date: _dt.date,
    *,
    llm_call_fn: Callable[..., tuple[str, dict[str, Any]]] | None = None,
) -> dict[str, Any]:
    """周评主流程: 抽样 → 判定表打分 → 报告落盘 + agent_runs 记账."""
    samples = _sample_artifacts(cfg, biz_date)
    base: dict[str, Any] = {"date": biz_date.isoformat(), "sampled_n": len(samples)}
    if not samples:
        base.update({"status": "skipped", "note": "近 7 日无可读 agent 产物, 诚实跳过"})
        return base
    if llm_call_fn is None:
        from my_trader_pkg.intel.llm import call_usage

        llm_call_fn = call_usage

    user_payload = json.dumps(
        [
            {
                "run_id": s["run_id"],
                "task": s["task"],
                "status": s["status"],
                "content": s["content"],
            }
            for s in samples
        ],
        ensure_ascii=False,
        allow_nan=False,
    )
    try:
        text, _usage = llm_call_fn(_RUBRIC, user_payload, tier="flash", temperature=0.0)
        parsed = json.loads(text)
        # R3-26 修复 (2026-09-14, 三轮审计 S3): 单样本坍缩成对象
        # (``{"items": {...}}``) 时原实现取到 dict → 下方「漏评补中性」段的
        # ``items.append`` 抛 AttributeError, 而该段在 try **之外** → 周评任务
        # 崩溃、心跳不写、当周无产物。容器在此归一为列表(非列表按诚实降级)。
        raw_items = parsed.get("items", []) if isinstance(parsed, dict) else []
        items = list(raw_items) if isinstance(raw_items, list) else []
        if not isinstance(raw_items, list):
            logger.warning("周评 items 非列表 (%s), 按诚实降级", type(raw_items).__name__)
    except Exception as e:
        logger.warning("周评 LLM 调用/解析失败, 诚实降级: %s", e)
        items = []
    scored_ids = {str(i.get("run_id") or "") for i in items if isinstance(i, dict)}
    for s in samples:  # LLM 漏评的样本补中性 3 分 + 标注
        if s["run_id"] not in scored_ids:
            items.append(
                {
                    "run_id": s["run_id"],
                    "scores": {"compliance": 3, "evidence": 3, "actionability": 3},
                    "notes": "未评(漏评补中性)",
                }
            )

    def _avg(dim: str) -> float | None:
        vals = []
        skipped = 0
        for i in items:
            if not (isinstance(i, dict) and isinstance(i.get("scores"), dict)):
                continue
            raw = i["scores"].get(dim)
            if raw is None:
                continue
            try:
                f = float(raw)
            except (TypeError, ValueError):
                # 非数值评分（如 "4/5"）按无效跳过, 不得炸掉整份周报
                skipped += 1
                continue
            # R3-26 修复 (2026-09-14, 三轮审计 S3): 非有限数(json.loads 默认接受
            # NaN 字面量)不得进均值 —— 否则下方 round(sum/len,2) 得 nan,
            # atomic_write_json 的 allow_nan=False 抛 ValueError → 整份周报不落,
            # 与 R3-02/R3-10 同型(解析侧宽容 / 落盘侧严格不对称)。
            if not math.isfinite(f):
                skipped += 1
                continue
            vals.append(f)
        if skipped:
            logger.warning("周评 %s 维度跳过 %d 个非数值评分", dim, skipped)
        return round(sum(vals) / len(vals), 2) if vals else None

    payload = {
        **base,
        "status": "ok" if scored_ids else "degraded",
        "items": items,
        "avg": {d: _avg(d) for d in ("compliance", "evidence", "actionability")},
        "note": "只出报告不改生产 (SPEC §13 L4); 漏评补中性 3 分并标注",
    }
    out_dir = cfg.data_dir / "reports"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"judge_weekly_{biz_date.strftime('%Y%m%d')}.json"
    from my_trader_pkg.common.atomic_io import atomic_write_json
    from my_trader_pkg.intel.strategy_research import _finite_safe

    # R3-26 修复 (2026-09-14, 三轮审计 S3): LLM 返回体属外部输入, 其 items 会被
    # **原样**嵌进 payload —— 只要模型吐过 NaN/inf(``json.loads`` 默认接受 NaN
    # 字面量), ``allow_nan=False`` 就在落盘时抛 ValueError: 整份周报不落、心跳
    # 不写、当周链断。复用同包既有防御 ``_finite_safe``(strategy_research,
    # 24h 审计 20260825 同族), 不另造同语义双实现。
    # 上方 ``_avg`` 处的 isfinite 闸仍保留 —— 它改变的是**均值语义**(剔除单个
    # 非有限值而非把整维置空), 与本层落盘兜底职责不同。
    payload = _finite_safe(payload)  # 返回值与落盘同口径
    atomic_write_json(out_path, payload)
    try:
        from my_trader_pkg.intel.agent_ledger import record

        record(
            cfg.db_path,
            role="R4",
            engine="intel.llm-batch",
            task="llm_judge_weekly",
            model_tier="flash",
            status=payload["status"],
            n_outputs=len(items),
            artifacts=[str(out_path)],
            evidence_ids=[s["run_id"] for s in samples],
            gate=f"sampled={len(samples)}",
            biz_date=biz_date.isoformat(),
        )
    except Exception:
        logger.warning("agent_runs 记账失败 (llm_judge_weekly)", exc_info=True)
    return {**payload, "path": str(out_path)}


__all__ = ["run_judge_weekly"]
