"""策略晋级喂数批：把回测、纸面样本、健康历史和人工动作串成证据快照。"""

from __future__ import annotations
import json
import logging
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any
from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.logging_setup import ensure_basic_logging
from my_trader_pkg.common.tz_utils import cn_trading_day
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.market import trading_session
from my_trader_pkg.strategy_support import strategy_evidence
from my_trader_pkg.strategy_support.strategy_evidence import (
    CENSUS_HEALTH_EVENT,
    CensusVersionMismatch,
    collect_evidence,
    latest_signoff,
    record_event,
)
from my_trader_pkg.strategy_support.strategy_lifecycle import (
    CENSUS_ARTIFACT_DIRNAME,
    Stage,
    evaluate_promotion,
)

logger = logging.getLogger("intel.promotion_feed")
_REPO_ROOT = Path(__file__).resolve().parents[2]
_DEFAULT_BACKTEST_DIR = _REPO_ROOT / "data" / "intel_replay" / "pool_backtest"


def _load_latest(bt_dir: Path) -> dict[str, Any] | None | Unknown:
    """读 ``latest.json``；文件缺失 → ``None``（确定无产物）; 读失败/损坏 → ``Unknown``.

    exec-20260926 三态收敛：``is_file()`` 前置守承载「确定缺失」，except 是纯
    「读值未知」。消费方对两种情况都按 ``missing_latest`` 诚实降级，行为不变。
    """
    path = bt_dir / "latest.json"
    if not path.is_file():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError) as exc:
        logger.warning("[promotion_feed] latest.json 读取失败 (读值未知): %s", exc)
        return Unknown("latest.json unreadable")
    return payload if isinstance(payload, dict) else Unknown("latest.json not a dict")


@dataclass(frozen=True)
class _CensusObservation:
    day: date
    producer_version: str
    alerts: list[str]


def _load_census_observation(
    census_path: Path | None, strategy_id: str, today: date
) -> _CensusObservation | Unknown:
    """仅接受明确覆盖本策略及版本的同日普查；其余一律返回带原因的 ``Unknown``。"""
    if census_path is None or not census_path.is_file():
        return Unknown("census 当日产物缺失")
    try:
        data = json.loads(census_path.read_text(encoding="utf-8"))
        raw_day = data.get("date") if isinstance(data, dict) else None
        if not isinstance(raw_day, str):
            return Unknown("census 缺少日期")
        observed_day = date.fromisoformat(raw_day)
    except (OSError, ValueError) as exc:
        logger.warning("[promotion_feed] census 读取失败: %s", exc)
        return Unknown(f"census 读取失败: {exc}")
    if observed_day != today or raw_day != observed_day.isoformat():
        return Unknown("census 日期非当日")
    if census_path.name.startswith("strategy_census_") and census_path.name != (
        f"strategy_census_{observed_day:%Y%m%d}.json"
    ):
        return Unknown("census 文件名与日期不符")
    if not trading_session.is_trading_day_strict(observed_day):
        return Unknown("census 日期非交易日")

    rows = data.get("strategies")
    observations = data.get("observation_list")
    if not isinstance(rows, list) or not isinstance(observations, list):
        return Unknown("census 结构缺字段")
    rows_by_id: dict[str, dict[str, Any]] = {}
    for row in rows:
        sid = row.get("id") if isinstance(row, dict) else None
        if not isinstance(sid, str) or not sid.strip() or sid in rows_by_id:
            return Unknown("census 策略行标识无效或重复")
        rows_by_id[sid] = row
    row = rows_by_id.get(strategy_id)
    if row is None:
        return Unknown("census 未覆盖本策略")
    producer_version = row.get("strategy_version")
    if (
        not isinstance(producer_version, str)
        or not producer_version
        or producer_version != strategy_evidence.strategy_version(strategy_id)
    ):
        return Unknown("census 策略版本不符")
    status, found, flags = row.get("status"), row.get("evidence_found"), row.get("flags")
    if (
        not isinstance(status, str)
        or not status.strip()
        or not isinstance(found, bool)
        or not isinstance(flags, list)
        or any(not isinstance(flag, str) or not flag.strip() for flag in flags)
    ):
        return Unknown("census 策略行字段无效")

    alerts: list[str] = []
    for item in observations:
        if isinstance(item, str):
            sid, separator, reason_text = item.partition(" (")
            if sid not in rows_by_id or (separator and not reason_text.endswith(")")):
                return Unknown("census 观察条目无效")
            if sid == strategy_id:
                alerts.append(f"census: {item}")
        elif isinstance(item, dict):
            sid, reason = item.get("strategy_id"), item.get("reason") or item.get("note")
            if not isinstance(sid, str) or sid not in rows_by_id:
                return Unknown("census 观察条目无效")
            if not isinstance(reason, str) or not reason.strip():
                return Unknown("census 观察条目缺原因")
            if sid == strategy_id:
                alerts.append(f"census: {reason}")
        else:
            return Unknown("census 观察条目类型无效")
    if not alerts and (status != "active" or not found or flags):
        return Unknown("census 本策略非健康且无观察条目")
    return _CensusObservation(observed_day, producer_version, alerts)


def _load_census_path(cfg: IntelConfig, today: date) -> Path | None:
    path = cfg.data_dir / CENSUS_ARTIFACT_DIRNAME / f"strategy_census_{today:%Y%m%d}.json"
    return path if path.is_file() else None


def _load_latest_oos(cfg: IntelConfig) -> dict[str, Any]:
    reports = sorted(cfg.report_dir.glob("agent_eval_summary_*.json"))
    if not reports:
        return {"available": False, "human_only": True}
    path = reports[-1]
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {"available": False, "human_only": True, "artifact": str(path)}
    audit = payload.get("p5_threshold_audit")
    return {
        "available": isinstance(audit, list),
        "human_only": True,
        "artifact": str(path),
        "p5_threshold_audit": audit,
    }


def run_promotion_feed(
    cfg: IntelConfig,
    strategy_id: str,
    *,
    from_stage: Stage = Stage.BACKTEST,
    pool_backtest_dir: Path | None = None,
    census_path: Path | None = None,
) -> dict[str, Any]:
    bt_dir = Path(pool_backtest_dir) if pool_backtest_dir else _DEFAULT_BACKTEST_DIR
    latest = _load_latest(bt_dir)
    assessment_version = strategy_evidence.strategy_version(strategy_id)
    excess_pct: float | None = None
    data_grade = "ok"
    diagnostic_backtest: dict[str, Any] | None = None
    if latest is None or is_unknown(latest):
        data_grade = "missing_latest"
    else:
        from my_trader_pkg.research.nt_backtest_contract import (
            assert_research_result_not_promotable,
            promotable_backtest_identity,
        )

        config = latest.get("config")
        config = config if isinstance(config, dict) else None
        if config is None:
            logger.error("[promotion_feed] latest.json 缺可读 config，拒绝晋级消费")
            data_grade = "invalid_nt_research_contract"
        else:
            attribution = latest.get("attribution")
            attribution = attribution if isinstance(attribution, dict) else {}
            groups = config.get("groups") or []
            effect = attribution.get("pool_effect_a_minus_b")
            starting_cash = config.get("starting_cash")
            # 先核证据形状（缺组/缺资金不因产物类型而改口径）。
            if "a_pool_gated" not in groups or effect is None:
                data_grade = "missing_a_group"
            elif not (
                isinstance(starting_cash, (int, float))
                and not isinstance(starting_cash, bool)
                and starting_cash > 0
            ):
                data_grade = "missing_starting_cash"
            else:
                try:
                    assert_research_result_not_promotable(config)
                except ValueError:
                    research_marked = False
                else:
                    research_marked = True
                if research_marked:
                    # 研究诊断只作展示证据，不进入晋级布尔。
                    data_grade = "research_only_not_promotable"
                    diagnostic_backtest = {
                        "available": True,
                        "model_id": config.get("model_id"),
                        "pool_effect_a_minus_b": effect,
                        "starting_cash": starting_cash,
                        "note": "研究/诊断产物仅展示，不进入晋级判定",
                    }
                else:
                    identity = promotable_backtest_identity(latest)
                    declared = (
                        {
                            identity["strategy_id"],
                            identity["model_id"],
                        }
                        - {""}
                        if identity is not None
                        else set()
                    )
                    if identity is None:
                        data_grade = "invalid_nt_research_contract"
                    elif strategy_id not in declared:
                        data_grade = "strategy_identity_mismatch"
                    elif identity["strategy_version"] != assessment_version:
                        data_grade = "strategy_version_mismatch"
                    else:
                        excess_pct = round(float(effect) / float(starting_cash), 8)

    run_day = cn_trading_day()
    today = run_day.isoformat()
    census = _load_census_path(cfg, run_day) if census_path is None else Path(census_path)
    loaded = _load_census_observation(census, strategy_id, run_day)
    observation: _CensusObservation | None = None
    if is_unknown(loaded):
        logger.info("[promotion_feed] 当日健康观测未知: %s", loaded.reason)
    else:
        observation = loaded
    if observation is not None:
        try:
            record_event(
                cfg.data_dir,
                strategy_id,
                CENSUS_HEALTH_EVENT,
                as_of=observation.day.isoformat(),
                payload={
                    "census_date": observation.day.isoformat(),
                    "census_artifact": str(census),
                    "census_strategy_version": observation.producer_version,
                    "health_alerts": observation.alerts,
                },
            )
        except CensusVersionMismatch as exc:
            logger.warning("[promotion_feed] 忽略版本已变化的健康观测: %s", exc)
            observation = None
    evidence = collect_evidence(
        cfg.data_dir,
        strategy_id,
        as_of=today,
        backtest={
            "available": latest is not None and not is_unknown(latest),
            "data_grade": data_grade,
            "excess_pct": excess_pct,
            "promotable": excess_pct is not None,
            "artifact": str(bt_dir / "latest.json"),
            "diagnostic": diagnostic_backtest,
        },
    )
    # #11255 起晋级评估版本必须绑定证据快照版本（record_event 强校验）。快照由
    # collect_evidence 现场采集，采集期间策略版本可能已切换：以快照捕获版本为准，
    # 避免用采集前的陈旧版本引用/落账（否则触发「评估版本必须绑定同日同策略的
    # 晋级证据快照」fail-closed 误伤；2026-11-30）。
    snapshot_version = evidence.get("strategy_version")
    if isinstance(snapshot_version, str) and snapshot_version:
        assessment_version = snapshot_version
    if observation is not None and observation.producer_version != assessment_version:
        observation = None
    census_observed = observation is not None
    health_alerts = observation.alerts if observation is not None else []
    observation_date = observation.day.isoformat() if observation is not None else None
    census_version = observation.producer_version if observation is not None else None
    evidence["health"]["current_alerts"] = health_alerts
    oos = _load_latest_oos(cfg)
    signoff = latest_signoff(cfg.data_dir, strategy_id, strategy_version_value=assessment_version)
    signoff_payload = (signoff or {}).get("payload") or {}
    oos_pass = signoff_payload.get("oos_pass")
    if isinstance(oos_pass, bool):
        oos["signoff_oos_status"] = "passed" if oos_pass else "failed"
    elif "oos_pass" in signoff_payload:
        oos["signoff_oos_status"] = "invalid_type"
    else:
        oos["signoff_oos_status"] = "missing"
    evidence["oos"] = oos
    if from_stage == Stage.PAPER:
        sample_days = evidence["paper"]["sample_days"]
        health_history_complete = evidence["health"]["complete"]
    else:
        sample_days = None
        health_history_complete = None
    assessment = evaluate_promotion(
        strategy_id,
        from_stage=from_stage,
        backtest_excess_pct=excess_pct,
        health_alerts=health_alerts if census_observed else ["census: 当日策略健康观测未知"],
        sample_days=sample_days,
        health_history_complete=health_history_complete,
        eval_oos_pass=oos.get("available") is True and oos_pass is True,
        human_signoff=bool(signoff and signoff_payload.get("decision") == "approved"),
    )
    record_event(
        cfg.data_dir,
        strategy_id,
        "promotion_assessment",
        as_of=today,
        assessment_version=assessment_version,
        payload={
            "from_stage": assessment.from_stage.value,
            "to_stage": assessment.to_stage.value,
            "passed": assessment.passed,
            "health_observed": census_observed,
            "census_observation_date": observation_date,
            "census_strategy_version": census_version,
            "health_alerts": health_alerts,
            "sample_days": sample_days,
            "health_history_complete": health_history_complete,
            "evidence": evidence,
        },
    )
    payload: dict[str, Any] = {
        "schema_version": 1,
        "date": today,
        "strategy_id": strategy_id,
        "strategy_version": assessment_version,
        "from_stage": assessment.from_stage.value,
        "to_stage": assessment.to_stage.value,
        "passed": assessment.passed,
        "gates": [
            {"gate": g.gate, "passed": g.passed, "reason": g.reason} for g in assessment.gates
        ],
        "reasons": assessment.reasons,
        "backtest_excess_pct": excess_pct,
        "data_grade": data_grade,
        "diagnostic_backtest": diagnostic_backtest,
        "evidence": {
            "snapshot": evidence,
            "health_alerts": health_alerts,
            "census_observation_date": observation_date,
            "census_strategy_version": census_version,
            "note": "health_alerts 证据代理 = census 观察名单条目；健康历史已进入 strategy_evidence 台账",
            "ledger": str(cfg.data_dir / "strategy_evidence" / f"strategy_{strategy_id}.json"),
            "pool_backtest_latest": str(bt_dir / "latest.json"),
            "census": str(census) if census else None,
            "human_signoff": signoff,
        },
        "note": "评估产物只读落盘；证据台账追加留痕，不自动晋级、不自动启用参数；实盘仍需人工签核、手工 set_live_params 和 activation 留痕。",
    }
    out_dir = cfg.data_dir / "promotion_feed"
    out_path = out_dir / f"promotion_{strategy_id}_{today}.json"
    # 使用原子替换，避免半写 JSON 被读侧当成缺失产物。
    atomic_write_json(out_path, payload)
    logger.info(
        "[promotion_feed] %s %s→%s passed=%s grade=%s excess=%s sample=%s health=%s",
        strategy_id,
        assessment.from_stage.value,
        assessment.to_stage.value,
        assessment.passed,
        data_grade,
        excess_pct,
        sample_days,
        evidence["health"],
    )
    return payload


if __name__ == "__main__":
    import argparse
    import sys

    parser = argparse.ArgumentParser(description="晋级喂数评估（含证据台账）")
    parser.add_argument("strategy_id")
    parser.add_argument("--from-stage", default="backtest", choices=[s.value for s in Stage])
    args = parser.parse_args()
    ensure_basic_logging(
        level=logging.INFO, fmt="%(asctime)s %(levelname)s %(name)s %(message)s", datefmt=None
    )
    result = run_promotion_feed(
        IntelConfig.from_env(), args.strategy_id, from_stage=Stage(args.from_stage)
    )
    print(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))
    sys.exit(0)
