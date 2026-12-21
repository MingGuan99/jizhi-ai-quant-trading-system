"""MSAS 快照落盘/历史读取/人工降档台账 —— SPEC §10 (data/intel/market_state/).

- state_YYYYMMDD.json: 日频状态快照 (正式日批原子封存首版)
- ledger/manual_override.jsonl: 人工降档台账 (append-only, 只降不升)
- 历史读取供 U4 经验外判定与覆盖率闸 (§5.4.4)
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import logging
import math
import os
import stat
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.intel.market_data import MarketInputError
from my_trader_pkg.intel.market_state import center, constants as C
from my_trader_pkg.intel.source_registry import business_day

logger = logging.getLogger("intel.market_state.store")


def state_path(cfg: Any, biz_date: _dt.date) -> Path:
    return cfg.market_state_dir / f"state_{biz_date.strftime('%Y%m%d')}.json"


def commit_marker_stat(path: Path) -> os.stat_result:
    """发布证明只接受新建的空普通文件，不跟随重解析链接。"""
    metadata = path.lstat()
    if (
        not stat.S_ISREG(metadata.st_mode)
        or metadata.st_size != 0
        or getattr(metadata, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
    ):
        raise MarketInputError("市场状态提交标记必须为非链接的空普通文件")
    return metadata


def first_snapshot_marker(directory: Path, biz_date: _dt.date, raw: bytes) -> Path:
    """已有日期标记约束原件身份，不接受原件自报旧格式绕过。"""
    home = directory / "first_commits" / biz_date.strftime("%Y%m%d")
    marker = home / f"{hashlib.sha256(raw).hexdigest()}.commit"
    existing = tuple(home.glob("*.commit"))
    if existing and existing != (marker,):
        raise MarketInputError("当日首版已有其他封存身份，禁止重新盖章")
    if existing:
        commit_marker_stat(marker)
    return marker


def read_state(cfg: Any, biz_date: _dt.date) -> dict[str, Any] | None:
    p = state_path(cfg, biz_date)
    try:
        raw = p.read_bytes()
        payload = json.loads(raw)
        if not isinstance(payload, dict) or payload.get("date") != biz_date.isoformat():
            return None
        first_snapshot_marker(p.parent, biz_date, raw)
    except (OSError, ValueError):
        return None
    return payload


def with_manual_lower(cfg: Any, snapshot: dict[str, Any]) -> dict[str, Any]:
    """把人工台账投影到当前观察值，由原快照保留首次发布状态。"""
    r = snapshot.get("R")
    if not isinstance(r, dict):
        return snapshot
    current = r.get("r_eff")
    if (
        not isinstance(current, (int, float))
        or isinstance(current, bool)
        or (isinstance(current, float) and not math.isfinite(current))
    ):
        return snapshot
    manual = latest_manual(cfg, _dt.date.fromisoformat(snapshot["date"]))
    if manual is None:
        return snapshot
    saved = snapshot.get("manual_override") or {}
    if isinstance(saved, dict) and all(
        saved.get(key) == manual.get(key) for key in ("band", "by", "reason", "at")
    ):
        return snapshot
    before_manual = r.get("r_eff_before_manual", current)
    if (
        not isinstance(before_manual, (int, float))
        or isinstance(before_manual, bool)
        or (isinstance(before_manual, float) and not math.isfinite(before_manual))
    ):
        logger.warning("manual_lower_baseline_invalid; using_current date=%s", snapshot["date"])
        before_manual = current
    r_eff, note = center.apply_manual_lower(before_manual, manual)
    return {
        **snapshot,
        "R": {**r, "r_eff": r_eff, "stage": center.r_band(r_eff)},
        "manual_override": {**(note or {}), "at": manual.get("at")},
    }


def read_history_states(cfg: Any, *, before: _dt.date, limit: int = 250) -> list[dict[str, Any]]:
    """<before 的最近 limit 份快照 (时间升序); 损坏/日期不符跳过 (诚实).

    先按日期过滤再截尾 (原实现 files[-limit:] 先截最近 N 份再过滤, 两个坑:
    ① before 落在历史深处时被截尾吃掉早期样本; ② 当日幂等重跑时最近一份
    = 当日快照被过滤 → prev=None 丢迟滞上下文).
    """
    out: list[dict[str, Any]] = []
    try:
        files = sorted(cfg.market_state_dir.glob("state_*.json"))
    except OSError:
        return out
    for p in files:
        try:
            raw = p.read_bytes()
            payload = json.loads(raw)
            if not isinstance(payload, dict) or not isinstance(payload.get("date"), str):
                continue
            day = _dt.date.fromisoformat(payload["date"])
            if p != state_path(cfg, day):
                continue
            first_snapshot_marker(p.parent, day, raw)
        except (OSError, ValueError) as e:
            logger.debug("状态快照解析失败, 跳过 %s: %r", p.name, e)
            continue
        d = payload.get("date")
        if not isinstance(d, str):
            continue
        if d >= before.isoformat():
            continue
        out.append(payload)
    return out[-limit:]


def read_prev_state(cfg: Any, biz_date: _dt.date) -> dict[str, Any] | None:
    hist = read_history_states(cfg, before=biz_date, limit=1)
    return with_manual_lower(cfg, hist[-1]) if hist else None


def history_tuples(cfg: Any, before: _dt.date, limit: int = 250) -> list[tuple[str, ...]]:
    """历史 (T,E,B,F,V) 档位元组序列 (U4 输入; 缺失面 → '?')."""
    out: list[tuple[str, ...]] = []
    for s in read_history_states(cfg, before=before, limit=limit):
        faces = s.get("faces") or {}
        out.append(
            tuple(str((faces.get(f) or {}).get("stage") or "?") for f in ("T", "E", "B", "F", "V"))
        )
    return out


def write_state(cfg: Any, snapshot: dict[str, Any]) -> Path:
    cfg.market_state_dir.mkdir(parents=True, exist_ok=True)
    path = state_path(cfg, _dt.date.fromisoformat(snapshot["date"]))
    atomic_write_json(path, snapshot, durable=True, overwrite=False)
    return path


# ---------------------------------------------------------------------------
# 人工降档台账 (append-only JSONL; 只降不升由 center.apply_manual_lower 保证)
# ---------------------------------------------------------------------------


def manual_ledger_path(cfg: Any) -> Path:
    return cfg.market_state_dir / "ledger" / "manual_override.jsonl"


def append_manual(
    cfg: Any,
    biz_date: _dt.date,
    band: str,
    *,
    by: str,
    reason: str,
) -> dict[str, Any]:
    entry = {
        "date": biz_date.isoformat(),
        "band": band,
        "by": by,
        "reason": reason,
        "at": now_cn().isoformat(),
    }
    p = manual_ledger_path(cfg)
    p.parent.mkdir(parents=True, exist_ok=True)
    with p.open("a", encoding="utf-8") as f:
        f.write(json.dumps(entry, ensure_ascii=False, allow_nan=False) + "\n")
    return entry


_MANUAL_BANDS = ("R0", "R1", "R2", "R3")


def latest_manual(cfg: Any, biz_date: _dt.date) -> dict[str, Any] | None:
    """当日人工降档 (只对当日生效, 不跨日继承; §8.3 值班语义).

    同日多条按「只降不升」取**最低档** (R0<R1<R2<R3): 值班先降 R0 后再记 R2 不得
    撤销已生效的降档 (原实现取最后一条 → 会把基准换回 R2, R0 失效); 同档取更晚一条。

    台账按字节读入并以 ``errors="replace"`` 解码: 坏 UTF-8 行替换后解析失败即跳过,
    不再让 ``UnicodeDecodeError`` 顶穿日批导致当日快照不落盘。
    """
    p = manual_ledger_path(cfg)
    try:
        raw = p.read_bytes()
    except OSError:
        return None
    best: dict[str, Any] | None = None
    best_rank = len(_MANUAL_BANDS)
    for line in raw.decode("utf-8", errors="replace").splitlines():
        try:
            entry = json.loads(line)
        except ValueError as e:
            logger.debug("人工台账行解析失败, 跳过: %r", e)
            continue
        if not isinstance(entry, dict) or entry.get("date") != biz_date.isoformat():
            continue
        band = entry.get("band")
        if band not in _MANUAL_BANDS:
            continue
        rank = _MANUAL_BANDS.index(band)
        if rank <= best_rank:  # 同档取更晚一条 (at 更近)
            best, best_rank = entry, rank
    return best


def compute_coverage(
    cfg: Any, *, before: _dt.date | None = None, since: _dt.date | None = None
) -> dict[str, Any]:
    """混沌覆盖率闸 (§5.4.4): chaotic>60% 或 mixed+chaotic>80% → 阈值回标定信号.

    ``since`` = 统计窗口下界 (含), 用于**回标定后窗口**复验 (§5.4.5) —— 回标定前的
    快照是旧 U2 语义, 混入会把复验结论带偏; 缺省 None = 全史 (与原口径一致)。

    ``before`` 缺省为今日, 且统计**含 before 当日** (内部把上界推到 before+1 日):
    原实现直接把 ``business_day(before)`` 传给严格 ``<`` 的 ``read_history_states``,
    当日快照被排除, 使 ``--calibration`` 的 window.days 与 coverage_gate.n 恒差 1。
    """
    upper = business_day(before) + _dt.timedelta(days=1)
    states = read_history_states(cfg, before=upper, limit=10000)
    if since is not None:
        cutoff = since.isoformat()
        states = [s for s in states if str(s.get("date") or "") >= cutoff]
    n = len(states)
    if n == 0:
        return {
            "n": 0,
            "chaotic_share": None,
            "mixed_share": None,
            "thresholds_breached": False,
            "since": since.isoformat() if since else None,
        }
    chaotic = sum(1 for s in states if (s.get("uncertainty") or {}).get("u_state") == "chaotic")
    mixed = sum(1 for s in states if (s.get("uncertainty") or {}).get("u_state") == "mixed")
    ch_share = chaotic / n
    mx_share = mixed / n
    breached = ch_share > C.COVERAGE_CHAOTIC_MAX or (ch_share + mx_share) > C.COVERAGE_MIXED_MAX
    return {
        "n": n,
        "chaotic_share": round(ch_share, 4),
        "mixed_share": round(mx_share, 4),
        "thresholds_breached": breached,
        "since": since.isoformat() if since else None,
    }


__all__ = [
    "state_path",
    "read_state",
    "read_history_states",
    "read_prev_state",
    "history_tuples",
    "write_state",
    "manual_ledger_path",
    "append_manual",
    "latest_manual",
    "compute_coverage",
]
