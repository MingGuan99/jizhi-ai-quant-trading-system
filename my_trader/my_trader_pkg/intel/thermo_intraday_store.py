"""盘中温度计（战术层）落盘 / 台账 / 证据 / 闸门 —— SPEC docs/盘中温度计战术层_SPEC_20260907.md §6.4-6.6/§8.

拆分子模块（thermo_intraday.py 的持久化半边）：快照落盘、事件台账
（append-only JSONL + 去重依据）、冰点/过热证据文件（人工确认制）、
open_gate_state 开仓节奏闸门 API（fail-open, 只吃已确认建议）。
单向依赖: 核心 thermo_intraday → 本模块; 本模块不回 import 核心（无环）。
"""

from __future__ import annotations

import contextlib
import datetime as _dt
import json
import logging
from pathlib import Path
from typing import Any

logger = logging.getLogger("intel.thermo_intraday_store")

EVIDENCE_TTL_MIN = 30  # 已确认建议生效时长 (SPEC §6.6 TTL 过期自动失效)


def _snapshot_path(cfg: Any, day: _dt.date, slot: str) -> Path:
    return (
        cfg.thermo_intra_dir / f"thermo_intra_{day.strftime('%Y%m%d')}_{slot.replace(':', '')}.json"
    )


def _read_snapshot(cfg: Any, day: _dt.date, slot: str) -> dict[str, Any] | None:
    p = _snapshot_path(cfg, day, slot)
    try:
        payload = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.debug("快照缺失/损坏: %s %r", p.name, e)
        return None
    return payload if payload.get("date") == day.isoformat() else None


def _persist(cfg: Any, day: _dt.date, slot: str, out: dict[str, Any]) -> None:
    from my_trader_pkg.common.atomic_io import atomic_write_json

    cfg.thermo_intra_dir.mkdir(parents=True, exist_ok=True)
    atomic_write_json(_snapshot_path(cfg, day, slot), out)


def _load_baseline(cfg: Any) -> dict[str, Any]:
    p = cfg.thermo_intra_dir / "baseline" / "bucket_stats_v1.json"
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.debug("基线表缺失/损坏: %r", e)
        return {}


def _events_path(cfg: Any, day: _dt.date) -> Path:
    return cfg.thermo_intra_dir / "events" / f"events_{day.strftime('%Y%m%d')}.jsonl"


def _read_events(cfg: Any, day: _dt.date) -> list[dict[str, Any]]:
    p = _events_path(cfg, day)
    try:
        raw = p.read_text(encoding="utf-8")
    except OSError as e:
        logger.debug("事件台账缺失: %s %r", p.name, e)
        return []
    # 逐行容错: 单行损坏 (append 中途被 kill 留半行) 不得弃整日台账 ——
    # 台账是 detect_events 去重/日上限依据 (thermo_intraday ledger=_read_events),
    # 弃台账 → 去重与日上限双失效 → 已发事件重复 append; 跳坏行保留其余有效历史
    events: list[dict[str, Any]] = []
    for line in raw.splitlines():
        if not line.strip():
            continue
        try:
            events.append(json.loads(line))
        except ValueError as e:
            logger.debug("事件台账坏行跳过: %s %r", p.name, e)
            continue
    return events


def _append_events(cfg: Any, day: _dt.date, events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not events:
        return []
    p = _events_path(cfg, day)
    p.parent.mkdir(parents=True, exist_ok=True)
    with p.open("a", encoding="utf-8") as fh:
        for e in events:
            fh.write(json.dumps(e, ensure_ascii=False, allow_nan=False) + "\n")
    return events


def _update_evidence(cfg: Any, day: _dt.date, events: list[dict[str, Any]]) -> None:
    """冰点(E1/E2/E5)/过热(E6)形态证据落盘 (ebb 人工确认制; SPEC M4)."""
    p = cfg.thermo_intra_dir / f"evidence_{day.strftime('%Y%m%d')}.json"
    data: dict[str, Any] = {"date": day.isoformat(), "entries": []}
    if p.is_file():
        with contextlib.suppress(OSError, ValueError):
            data = json.loads(p.read_text(encoding="utf-8"))
    for e in events:
        if not e.get("action_hint"):
            continue
        data.setdefault("entries", []).append(
            {
                "id": e["id"],
                "ts": e["ts"],
                "type": e["type"],
                "code": e.get("code"),
                "action_hint": e["action_hint"],
                "payload": e.get("payload", {}),
                "status": "suggested",
                "ttl_min": EVIDENCE_TTL_MIN,
            }
        )
    from my_trader_pkg.common.atomic_io import atomic_write_json

    atomic_write_json(p, data)


def _parse_cn(raw: Any, ref: _dt.datetime) -> _dt.datetime | None:
    """解析 ISO 时间; 与基准时刻时区口径对齐 (naive 视同基准时区); 非法返回 None."""
    t: _dt.datetime | None = None
    try:
        t = _dt.datetime.fromisoformat(raw)
    except (TypeError, ValueError) as exc:
        logger.debug("确认/建议时点不可解析, 按无效时点处理: %r (%s)", raw, exc)
    if t is None:
        return None
    if t.tzinfo is None and ref.tzinfo is not None:
        return t.replace(tzinfo=ref.tzinfo)
    if t.tzinfo is not None and ref.tzinfo is None:
        return t.replace(tzinfo=None)
    return t


def open_gate_state(
    cfg: Any, *, now: _dt.datetime | None = None, replay: bool = False
) -> dict[str, Any]:
    """开仓节奏闸门 API (SPEC §6.6/§7): 只吃已人工确认的建议, fail-open.

    返回 {"state": "ok"|"pause", "reason", "hints"}。未确认/过期/数据缺失
    → ok (fail-open: 战术闸是概率调节非硬安全闸)。kill-switch
    THERMO_INTRA_GATE=0 → 恒 ok (消费升级须用户裁决, SPEC §7/§13).

    replay=True (EBB-V2-05, 历史分钟回放): ``now`` 是目标分钟; 只接受 confirmed_at
    不晚于目标分钟的确认, 缺失/非法 confirmed_at 与晚于目标分钟的建议一律不生效.
    默认 False 保持原行为.
    """
    from my_trader_pkg.common.tz_utils import now_cn

    now = now or now_cn()
    day = now.date()
    if not getattr(cfg, "thermo_intra_gate_enabled", True):
        return {"state": "ok", "reason": "gate disabled (THERMO_INTRA_GATE=0)", "hints": []}
    p = cfg.thermo_intra_dir / f"evidence_{day.strftime('%Y%m%d')}.json"
    state, hints = "ok", []
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.debug("证据文件缺失 (fail-open): %s %r", p.name, e)
        return {"state": "ok", "reason": "今日无证据文件 (fail-open)", "hints": []}
    for entry in data.get("entries", []):
        if entry.get("action_hint") != "OPEN_PAUSE_SUGGEST":
            continue
        if entry.get("status") != "confirmed":
            continue
        try:
            ts = _dt.datetime.fromisoformat(entry["ts"])
        except (KeyError, ValueError, TypeError) as e:
            logger.debug("证据时间戳异常, 跳过: %r", e)
            continue
        if replay:
            confirmed = _parse_cn(entry.get("confirmed_at"), now)
            ts_cmp = _parse_cn(entry["ts"], now)
            if confirmed is None or ts_cmp is None or confirmed > now or ts_cmp > now:
                continue  # 目标分钟之后的确认/建议不得影响历史窗口
        age_min = (now - ts).total_seconds() / 60.0
        if age_min > entry.get("ttl_min", EVIDENCE_TTL_MIN):
            continue  # TTL 过期自动失效 (SPEC §6.6)
        hints.append(entry["id"])
    if hints:
        state = "pause"
    return {
        "state": state,
        "reason": f"{len(hints)} 条已确认暂停建议生效" if hints else "无已确认建议",
        "hints": hints,
    }


def confirm_hint(
    cfg: Any, hint_id: str, action: str, by: str, *, now: _dt.datetime | None = None
) -> bool:
    """证据建议人工确认 CLI 出口 (SPEC §6.6: 建议自动、执行人工; 全台账审计)."""
    from my_trader_pkg.common.tz_utils import now_cn

    now = now or now_cn()
    day = now.date()
    p = cfg.thermo_intra_dir / f"evidence_{day.strftime('%Y%m%d')}.json"
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        logger.warning("证据文件缺失, 无法确认: %s", hint_id)
        return False
    for e in data.get("entries", []):
        if e.get("id") != hint_id:
            continue
        if action == "confirm":
            e["status"] = "confirmed"
            e["confirmed_by"] = by
            e["confirmed_at"] = now.isoformat(timespec="seconds")
        elif action == "dismiss":
            e["status"] = "dismissed"
            e["confirmed_by"] = by
            e["dismissed_at"] = now.isoformat(timespec="seconds")
        else:
            return False
        from my_trader_pkg.common.atomic_io import atomic_write_json

        atomic_write_json(p, data)
        return True
    return False


__all__ = [
    "EVIDENCE_TTL_MIN",
    "_append_events",
    "_events_path",
    "_load_baseline",
    "_persist",
    "_read_events",
    "_read_snapshot",
    "_snapshot_path",
    "_update_evidence",
    "confirm_hint",
    "open_gate_state",
]
