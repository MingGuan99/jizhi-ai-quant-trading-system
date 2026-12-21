"""A5 增益汇总与 P5 门槛审计 (Agent SPEC §16 A5, 机械半边).

- collect_gain_summary: 归集各 agent 环节增益度量产物 (validate/review_validate/
  cohort/layer_validate/consistency/deep_compare/judge_weekly) → 汇总 JSON;
  每环节口径 =「增益>0 或诚实登记无增益/样本不足」(验收线), 不虚构。
- collect_p5_thresholds: P5 实盘四门槛 (施工文档 §P5.4) 的 agent 承载审计段
  —— 门槛现状由各产物/台账机械推导 (可得性), 判定本身永远人工。
- run_agent_eval_summary: 落 reports/agent_eval_summary_<date>.json + 记账。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.config import IntelConfig

logger = logging.getLogger("hx.intel.agent_eval_summary")

# 环节 → 增益产物文件模式 (reports/ 下按 latest 读取)
_GAIN_SOURCES = {
    "validate": "validate_P2_*.json",
    "review_validate": "review_validate_P3_*.json",
    "cohort": "cohort_*.json",
    "layer_validate": "layer_validate_*.json",
    "consistency": "consistency_*.json",
    "deep_compare": "deep_compare_*.json",
    "judge_weekly": "judge_weekly_*.json",
}

# P5 实盘四门槛 (施工进度控制 §P5.4 原文口径; agent 承载 = 数据可得性审计)
_P5_THRESHOLDS = (
    {
        "id": "oos_expectancy",
        "name": "样本外期望 >2× 成本 (CI 下界)",
        "agent_source": "R3 策略域 OOS 小计 (advice + walk_forward)",
    },
    {
        "id": "thermometer",
        "name": "温度计拐点命中 >60%",
        "agent_source": "温度计 v2 (未接线, P4.6 遗留)",
    },
    {
        "id": "risk_math",
        "name": "风控数学自洽",
        "agent_source": "机械层已由风控域承载 (非 agent 层)",
    },
    {
        "id": "layer_c",
        "name": "层 C 人工 ≥50 例留痕",
        "agent_source": "agent_runs (R3 adoption) + obs_pool promote_report",
    },
)


def _latest_payload(reports: Path, pattern: str) -> dict[str, Any] | None:
    cands = sorted(reports.glob(pattern), reverse=True)
    if not cands:
        return None
    return _read_payload(cands[0])


def _read_payload(path: Path) -> dict[str, Any] | None:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.warning("增益产物不可读: %s (%s)", path, e)
        return None


def collect_gain_summary(cfg: IntelConfig, biz_date: _dt.date) -> dict[str, Any]:
    """各环节增益归集: 产物缺失/样本不足 → 诚实登记 (不产出结论 ≠ 无增益)."""
    reports = cfg.data_dir / "reports"
    stages: dict[str, Any] = {}
    for stage, pattern in _GAIN_SOURCES.items():
        source = max(reports.glob(pattern), default=None)
        payload = _read_payload(source) if source is not None else None
        if payload is None:
            stages[stage] = {"available": False, "note": "无产物 —— 诚实登记: 未度量/未积累"}
            continue
        # F-21 (2026-10-03 审计 D01-1): 只认产物显式声明的 conclusion_ready ——
        # 不再回退 status=="ok" (deep_compare/judge_weekly 的 ok 只代表「产物算
        # 出来了」, 不代表结论就绪; validate 样本零时写侧已诚实置 False,
        # 读侧兜底会把它重新点亮)。
        ready = payload.get("conclusion_ready") is True
        stages[stage] = {
            "available": True,
            "conclusion_ready": bool(ready),
            "file": str(source),
            "key_metrics": {
                # 键名与产侧真名对齐 (B7 审计 2026-08-28): validate 写 ic_1d、
                # review_validate 写 filter_gain_pp —— 旧 ic_mean/mean_diff_pct
                # 恒漏采。其余: theme_validate jaccard_mean / deep_compare
                # admitted_agreement / judge_weekly avg。
                k: payload.get(k)
                for k in ("ic_1d", "filter_gain_pp", "jaccard_mean", "admitted_agreement", "avg")
                if k in payload
            },
            "note": payload.get("note", ""),
        }
    # 策略域 OOS 小计 (R3): advice verdicts 聚合
    advice = _latest_payload(reports, "strategy_advice_*.json") or _latest_payload(
        cfg.data_dir / "agent", "strategy_advice_*.json"
    )
    if advice:
        verdicts = [e.get("verdict") for e in advice.get("evaluated", [])]
        stages["strategy_oos"] = {
            "available": True,
            "candidate": verdicts.count("candidate"),
            "insufficient_sample": verdicts.count("insufficient_sample"),
            "error": verdicts.count("error"),
            "note": advice.get("note", ""),
        }
    else:
        stages["strategy_oos"] = {"available": False, "note": "R3 建议产物未生成 (周度节奏)"}
    return {"date": biz_date.isoformat(), "stages": stages}


def collect_p5_thresholds(cfg: IntelConfig, biz_date: _dt.date) -> list[dict[str, Any]]:
    """P5 四门槛 agent 承载审计段 (数据可得性; 判定永远人工)."""
    out: list[dict[str, Any]] = []
    from my_trader_pkg.intel.agent_ledger import query
    from my_trader_pkg.intel.store import read_only_rows

    # R2-B7 (B7-4): 留痕数走 SQL count —— 原从「最新 500 行」窗口内数,
    # 台账累计超 500 后早期 params_adopted 被挤出窗口, 审计段系统性低估
    try:
        row = read_only_rows(
            cfg.db_path,
            "SELECT COUNT(*) c FROM agent_runs WHERE task='params_adopted'",
        )
        adoption_n = int(row[0]["c"]) if row else 0
    except Exception:
        rows = query(cfg.db_path, limit=500)
        adoption_n = sum(1 for r in rows if r.get("task") == "params_adopted")
    for t in _P5_THRESHOLDS:
        item: dict[str, Any] = {**t, "date": biz_date.isoformat()}
        if t["id"] == "layer_c":
            item["agent_evidence"] = {
                "adoption_records": adoption_n,
                "note": "≥50 例人工留痕 (含 obs_pool 双签另计)",
            }
        elif t["id"] == "oos_expectancy":
            item["agent_evidence"] = {
                "note": "样本外期望计算归回测域 (层 A 报告), agent 只承载文档段"
            }
        else:
            item["agent_evidence"] = {"note": "见 agent_source"}
        item["verdict"] = "human_only"
        out.append(item)
    return out


def run_agent_eval_summary(cfg: IntelConfig, biz_date: _dt.date) -> dict[str, Any]:
    """汇总落盘 + agent_runs 记账 (A5 验收: 每环节 增益>0 或诚实登记无增益)."""
    gains = collect_gain_summary(cfg, biz_date)
    thresholds = collect_p5_thresholds(cfg, biz_date)
    payload = {
        "date": biz_date.isoformat(),
        "gain_summary": gains,
        "p5_threshold_audit": thresholds,
        "note": "机械归集; 增益判定与门槛判定永远人工 (SPEC §16 A5)",
    }
    out_dir = cfg.data_dir / "reports"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"agent_eval_summary_{biz_date.strftime('%Y%m%d')}.json"
    from my_trader_pkg.common.atomic_io import atomic_write_json

    atomic_write_json(out_path, payload)
    try:
        from my_trader_pkg.intel.agent_ledger import record

        record(
            cfg.db_path,
            role="R5",
            engine="mechanical",
            task="agent_eval_summary",
            model_tier="flash",
            status="ok",
            n_outputs=len(gains["stages"]),
            artifacts=[str(out_path)],
            evidence_ids=[],
            gate=f"stages={len(gains['stages'])}",
            biz_date=biz_date.isoformat(),
        )
    except Exception:
        logger.warning("agent_runs 记账失败 (agent_eval_summary)", exc_info=True)
    return {**payload, "path": str(out_path)}


__all__ = ["collect_gain_summary", "collect_p5_thresholds", "run_agent_eval_summary"]
