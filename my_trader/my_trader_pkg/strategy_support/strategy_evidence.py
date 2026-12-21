"""策略研究到实盘的证据台账。"""

from __future__ import annotations
import argparse
import hashlib
import inspect
import json
import logging
import re
from datetime import date
from pathlib import Path
from typing import Any
from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.audit import exclusive_file_lock
from my_trader_pkg.common.tz_utils import cn_trading_day
from my_trader_pkg.market import trading_session

logger = logging.getLogger("strategy_support.evidence")
SCHEMA_VERSION = 1
CENSUS_HEALTH_EVENT = "census_health_observation"
_SAFE_ID = re.compile(r"[^A-Za-z0-9_.-]+")


class CensusVersionMismatch(ValueError):
    """生成普查的策略版本与本次台账写入版本不同。"""


def _safe_id(strategy_id: str) -> str:
    value = _SAFE_ID.sub("_", str(strategy_id)).strip("._")
    if not value:
        raise ValueError("strategy_id 不能为空")
    return value[:160]


def _resolve_registry_entry(strategy_id: str) -> Any | None:
    """取注册表条目；``strategy_cls=None`` 的**壳条目**按需懒提升后重取。

    ``strategies/__init__._register_all()`` 先写入只带实盘工厂的壳条目
    （``strategy_cls``/``config_cls`` 为 None），真实类由
    ``backtest_entries.ensure_backtest_registered`` 懒提升 —— 未提升就读
    ``strategy_cls.__module__`` 会抛 ``AttributeError``（2026-09-14 master 门禁红：
    ``promotion_feed → latest_signoff → strategy_version`` 对**全部 31 个**回测
    条目崩）。提升失败（未知策略/依赖缺失）归约到壳态，由调用方按降级处理。
    """
    try:
        from strategies.registry import get_entry
    except (ImportError, AttributeError, ModuleNotFoundError):
        return None
    entry = get_entry(strategy_id)
    # ``getattr`` 而非硬取属性: 注册表条目形态可被测试/插件注入(非 ``StrategyEntry``),
    # 硬取 ``entry.strategy_cls`` 抛 AttributeError 会击穿整个台账写入/签名
    # (R8-C-4 实测: ``set_strategy_status`` 落台账时撞上 Duck Typing 注入条目)。
    # 缺字段按壳条目归约 —— 与本节既有「提升失败归约到壳态」同一降级策略。
    if entry is None or getattr(entry, "strategy_cls", None) is not None:
        return entry
    try:
        from strategies.backtest_entries import ensure_backtest_registered

        ensure_backtest_registered(strategy_id)
    except Exception as exc:  # 提升不可用属可降级态, 不得炸批 (指纹退化为 registry: False)
        logger.debug("策略 %s 惰性提升失败, 版本指纹降级: %r", strategy_id, exc)
        return entry
    return get_entry(strategy_id)


def _strategy_code_digest(strategy_cls: Any) -> str:
    """策略实现**源码内容**哈希 —— 函数体变更必须改变指纹。

    R8-C-1（2026-09-21）：此前指纹只覆盖注册表元数据（模块名/类名/默认参数），
    **改策略函数体而参数不变 ⇒ 指纹不变 ⇒ 既有 ``human_signoff`` 静默继续有效**
    （签核的是「当时那份实现」，却对「改后的实现」生效）。此处并入实现源码内容哈希，
    使「实现变更 = 指纹变更 = 旧签核失配需重签」。

    取不到源码（动态注入 / 无文件 / OSError）→ 返回 ``"unknown"``，由调用方按既有
    降级策略处理：**不猜、不抛** —— 台账写入与 ``promotion_feed`` 不得被本项击穿
    （与 ``_resolve_registry_entry`` 的壳态归约同源）。

    口径：整模块文件字节的 sha256 前 16 位（非单函数 AST）—— 宁可多失效（同模块内
    无关改动也换指纹），不可少失效（真实现变更被漏过）。
    """
    try:
        src_path = inspect.getfile(strategy_cls)
    except (TypeError, OSError):
        return "unknown"
    try:
        return hashlib.sha256(Path(src_path).read_bytes()).hexdigest()[:16]
    except OSError:
        return "unknown"


def strategy_version(strategy_id: str) -> str:
    """返回注册表代码/参数的稳定指纹，版本变化会使旧签核失效。"""
    entry = _resolve_registry_entry(strategy_id)
    if (
        entry is None
        or getattr(entry, "strategy_cls", None) is None
        or getattr(entry, "config_cls", None) is None
    ):
        descriptor: dict[str, Any] = {"strategy_id": strategy_id, "registry": False}
    else:
        strategy_cls = entry.strategy_cls
        config_cls = entry.config_cls
        descriptor = {
            "strategy_id": strategy_id,
            "strategy_module": strategy_cls.__module__,
            "strategy_qualname": strategy_cls.__qualname__,
            # R8-C-1: 实现源码内容 —— 改函数体必须换指纹（否则人工签核不失效）
            "strategy_code_digest": _strategy_code_digest(strategy_cls),
            "config_module": config_cls.__module__,
            "config_qualname": config_cls.__qualname__,
            "default_params": entry.default_params,
            "live_params": entry.live_params,
            "pool_binding": entry.pool_binding.value,
        }
    raw = json.dumps(
        descriptor, ensure_ascii=False, sort_keys=True, default=str, allow_nan=False
    ).encode()
    return hashlib.sha256(raw).hexdigest()[:16]


def ledger_path(data_dir: Path, strategy_id: str) -> Path:
    return Path(data_dir) / "strategy_evidence" / f"strategy_{_safe_id(strategy_id)}.json"


def load_ledger(data_dir: Path, strategy_id: str) -> dict[str, Any]:
    path = ledger_path(data_dir, strategy_id)
    if not path.is_file():
        return {
            "schema_version": SCHEMA_VERSION,
            "strategy_id": strategy_id,
            "strategy_version": strategy_version(strategy_id),
            "events": [],
        }
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.warning("策略证据台账损坏，按空台账处理: %s: %s", path, exc)
        return {
            "schema_version": SCHEMA_VERSION,
            "strategy_id": strategy_id,
            "strategy_version": strategy_version(strategy_id),
            "events": [],
            "integrity_warning": "ledger_unreadable",
        }
    if not isinstance(payload, dict) or not isinstance(payload.get("events"), list):
        raise ValueError(f"策略证据台账结构非法: {path}")
    return payload


def _event_id(event: str, as_of: str, strategy_version_value: str) -> str:
    return hashlib.sha256(f"{event}|{as_of}|{strategy_version_value}".encode()).hexdigest()[:20]


def record_event(
    data_dir: Path,
    strategy_id: str,
    event: str,
    *,
    as_of: str | None = None,
    payload: dict[str, Any] | None = None,
    operator: str | None = None,
    idempotency_key: str | None = None,
    assessment_version: str | None = None,
) -> dict[str, Any]:
    """原子写入事件；同一幂等键重跑覆盖，避免重复样本日。

    普查健康事件必须携带与本次写入一致的生产版本。晋级评估可绑定已采样的快照版本。
    """
    day = as_of or cn_trading_day().isoformat()
    current_version = strategy_version(strategy_id)
    version = current_version
    if assessment_version is not None:
        snapshot = (payload or {}).get("evidence")
        if (
            event != "promotion_assessment"
            or not assessment_version
            or not isinstance(snapshot, dict)
            or snapshot.get("strategy_id") != strategy_id
            or snapshot.get("as_of") != day
            or snapshot.get("strategy_version") != assessment_version
        ):
            raise ValueError("评估版本必须绑定同日同策略的晋级证据快照")
        version = assessment_version
    event_id = idempotency_key or _event_id(event, day, version)
    item: dict[str, Any] = {
        "event_id": event_id,
        "event": event,
        "as_of": day,
        "strategy_version": version,
        "operator": operator,
        "payload": payload or {},
    }
    if event == CENSUS_HEALTH_EVENT and item["payload"].get("census_strategy_version") != version:
        raise CensusVersionMismatch(f"策略 {strategy_id} 普查生成版本与台账版本不符")
    path = ledger_path(data_dir, strategy_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    with exclusive_file_lock(path.with_suffix(".lock")):
        ledger = load_ledger(data_dir, strategy_id)
        events = [e for e in ledger["events"] if e.get("event_id") != event_id]
        events.append(item)
        events.sort(key=lambda e: (str(e.get("as_of", "")), str(e.get("event_id", ""))))
        out = {
            "schema_version": SCHEMA_VERSION,
            "strategy_id": strategy_id,
            "strategy_version": current_version,
            "events": events,
        }
        atomic_write_json(path, out)
    return item


def _paper_sample_dates(
    data_dir: Path, strategy_id: str, as_of: str
) -> tuple[list[str], list[str]]:
    dates: list[str] = []
    artifacts: list[str] = []
    for path in sorted((Path(data_dir) / "paper_portfolio").glob("paper_*.json")):
        stamp = path.stem.removeprefix("paper_")
        if not re.fullmatch(r"\d{8}", stamp):
            continue
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            logger.warning("跳过不可读的历史台账 %s: %s", path, exc)
            continue
        report_day = str(payload.get("date") or "")
        if not report_day or report_day > as_of:
            continue
        found = any(
            isinstance(row, dict)
            and (
                str(row.get("name") or "") == strategy_id
                or str(row.get("id") or "").startswith(strategy_id + "-")
            )
            for row in (payload.get("strategies") or [])
        )
        if found:
            dates.append(report_day)
            artifacts.append(str(path))
    return sorted(set(dates)), artifacts


def collect_evidence(
    data_dir: Path,
    strategy_id: str,
    *,
    as_of: str | None = None,
    current_health_alerts: list[str] | None = None,
    backtest: dict[str, Any] | None = None,
    oos: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """从权威日报与台账生成晋级所需证据快照。缺失证据保持 None。"""
    day = as_of or cn_trading_day().isoformat()
    dates, artifacts = _paper_sample_dates(data_dir, strategy_id, day)
    ledger = load_ledger(data_dir, strategy_id)
    version = strategy_version(strategy_id)
    per_day: dict[str, bool] = {}
    for event in ledger.get("events", []):
        if (
            not isinstance(event, dict)
            or event.get("event") != CENSUS_HEALTH_EVENT
            or event.get("strategy_version") != version
        ):
            continue
        payload, as_of_day = event.get("payload"), event.get("as_of")
        if (
            not isinstance(payload, dict)
            or not isinstance(as_of_day, str)
            or as_of_day > day
            or payload.get("census_date") != as_of_day
            or payload.get("census_strategy_version") != version
        ):
            continue
        artifact, alerts = payload.get("census_artifact"), payload.get("health_alerts")
        if (
            not isinstance(artifact, str)
            or not artifact.strip()
            or not isinstance(alerts, list)
            or any(not isinstance(alert, str) or not alert.strip() for alert in alerts)
        ):
            continue
        try:
            observed_day = date.fromisoformat(as_of_day)
        except ValueError:
            logger.debug("忽略日期无效的普查健康观测: %r", as_of_day)
            continue
        if as_of_day != observed_day.isoformat() or not trading_session.is_trading_day_strict(
            observed_day
        ):
            continue
        per_day[as_of_day] = per_day.get(as_of_day, True) and not alerts
    healthy_days = sum(per_day.values())
    observed_days = len(per_day)
    return {
        "schema_version": SCHEMA_VERSION,
        "strategy_id": strategy_id,
        "strategy_version": version,
        "as_of": day,
        "backtest": backtest or {"available": False},
        "paper": {
            "sample_days": len(dates),
            "first_date": dates[0] if dates else None,
            "last_date": dates[-1] if dates else None,
            "dates": dates,
            "artifacts": artifacts,
            "complete": bool(dates),
        },
        "health": {
            "current_alerts": list(current_health_alerts or []),
            "observed_days": observed_days,
            "healthy_days": healthy_days,
            "required_days": 20,
            "complete": observed_days >= 20 and healthy_days >= 20,
            "source": "promotion_feed.census",
        },
        "oos": oos or {"available": False, "human_only": True},
    }


def latest_signoff(
    data_dir: Path, strategy_id: str, *, strategy_version_value: str | None = None
) -> dict[str, Any] | None:
    version = (
        strategy_version(strategy_id) if strategy_version_value is None else strategy_version_value
    )
    signoffs = [
        e
        for e in load_ledger(data_dir, strategy_id).get("events", [])
        if e.get("event") == "human_signoff" and e.get("strategy_version") == version
    ]
    if not signoffs:
        return None
    latest = max(signoffs, key=lambda e: (str(e.get("as_of", "")), str(e.get("event_id", ""))))
    return latest if (latest.get("payload") or {}).get("decision") == "approved" else None


def record_human_signoff(
    data_dir: Path,
    strategy_id: str,
    *,
    approver: str,
    decision: str = "approved",
    oos_pass: bool = False,
    note: str = "",
    as_of: str | None = None,
) -> dict[str, Any]:
    if not approver.strip() or not note.strip():
        raise ValueError("人工签核必须提供 approver 和 note")
    if decision not in {"approved", "rejected"}:
        raise ValueError("decision 必须为 approved 或 rejected")
    day = as_of or cn_trading_day().isoformat()
    return record_event(
        data_dir,
        strategy_id,
        "human_signoff",
        as_of=day,
        operator=approver,
        payload={"decision": decision, "oos_pass": bool(oos_pass), "note": note},
        idempotency_key=f"human_signoff|{strategy_id}|{day}|{approver}",
    )


def _manual_event(
    data_dir: Path, strategy_id: str, event: str, operator: str, note: str
) -> dict[str, Any]:
    if not operator.strip() or not note.strip():
        raise ValueError("人工动作必须提供 operator 和 note")
    return record_event(data_dir, strategy_id, event, operator=operator, payload={"note": note})


def record_activation(
    data_dir: Path, strategy_id: str, *, operator: str, note: str
) -> dict[str, Any]:
    signoff = latest_signoff(data_dir, strategy_id)
    if not signoff or not (signoff.get("payload") or {}).get("oos_pass"):
        raise ValueError("实际启用前必须存在当前策略版本的 approved + oos_pass 人工签核")
    return _manual_event(data_dir, strategy_id, "activation", operator, note)


def record_retirement(
    data_dir: Path, strategy_id: str, *, operator: str, note: str
) -> dict[str, Any]:
    return _manual_event(data_dir, strategy_id, "retirement", operator, note)


def _main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="策略证据台账人工动作")
    parser.add_argument("action", choices=("signoff", "activate", "retire"))
    parser.add_argument("strategy_id")
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--operator", required=True)
    parser.add_argument("--note", required=True)
    parser.add_argument("--decision", choices=("approved", "rejected"), default="approved")
    parser.add_argument("--oos-pass", action="store_true")
    args = parser.parse_args(argv)
    if args.action == "signoff":
        item = record_human_signoff(
            args.data_dir,
            args.strategy_id,
            approver=args.operator,
            decision=args.decision,
            oos_pass=args.oos_pass,
            note=args.note,
        )
    elif args.action == "activate":
        item = record_activation(
            args.data_dir, args.strategy_id, operator=args.operator, note=args.note
        )
    else:
        item = record_retirement(
            args.data_dir, args.strategy_id, operator=args.operator, note=args.note
        )
    print(json.dumps(item, ensure_ascii=False, indent=2, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())

__all__ = [
    "CENSUS_HEALTH_EVENT",
    "CensusVersionMismatch",
    "collect_evidence",
    "latest_signoff",
    "load_ledger",
    "record_activation",
    "record_event",
    "record_human_signoff",
    "record_retirement",
    "strategy_version",
]
