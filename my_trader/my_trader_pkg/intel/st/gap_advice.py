"""S9 开盘建议：竞价跳空估计（gap1_est）与「回踩不追开盘」提示。

**只产建议，不改准入、不排序、不动执行语义**（SPEC §10.4 影子纪律）。

数据源：``intel/auction_rank.py`` 在 09:25 竞价结算后落盘的 open_rank 快照
（``data/intel/auction/open_rank_YYYYMMDD.json``，字段 ``code/pct/open/prev_close``）。
``pct`` 为竞价开盘涨幅（%），``gap1_est = pct/100`` 是**竞价估计**，不是事后真实
开盘跳空；真实对照由 st_validate 的 ``t1_open`` 事后核算（口径不同，分别留痕）。

口径依据（2026-12-09 复盘）：core 成熟样本中 ``gap1 ≥ 5%`` 的 7 条 r5 −5.3%、
r10 −11.1%，故高开 ≥5% 只建议回踩、不追开盘。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

#: 高开建议阈值（%）：竞价开盘涨幅 ≥ 该值 → 建议回踩不追开盘
DEFAULT_ADVICE_PCT = 5.0
ADVICE_CHASE_BLOCKED = "回踩不追开盘"
ADVICE_NORMAL = "正常"
NO_QUOTE = "no_auction_quote"


def _plain(code: str) -> str:
    return code.split(".", 1)[0].strip()


def open_rank_path(data_dir: Path, day: _dt.date) -> Path:
    return data_dir / "auction" / f"open_rank_{day.strftime('%Y%m%d')}.json"


def load_open_rank(data_dir: Path, day: _dt.date) -> dict[str, dict[str, Any]]:
    """读当日竞价 open_rank 快照 → {裸码: 记录}；缺失/损坏返回空字典（不编造）。"""
    path = open_rank_path(data_dir, day)
    payload: Any = None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        # 快照缺失/损坏属「盘前未生成」的正常缺段，只留痕、按无报价处理
        logger.debug("open_rank 快照不可读（按无报价处理）: %s %r", path, exc)
    if payload is None:
        return {}
    rows = payload.get("rows") if isinstance(payload, dict) else payload
    out: dict[str, dict[str, Any]] = {}
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        code = _plain(str(row.get("code") or ""))
        if code:
            out[code] = row
    return out


def compute_gap_advice(
    entries: list[dict[str, Any]],
    open_rank: dict[str, dict[str, Any]],
    *,
    threshold_pct: float = DEFAULT_ADVICE_PCT,
) -> dict[str, Any]:
    """逐条给 gap1_est 与建议；无竞价报价的标 advice=None + reason=no_auction_quote。

    返回 ``{"threshold_pct", "coverage", "rows"}``；``coverage`` 有报价占比
    （无条目时为 None，不伪装 0%）。
    """
    rows: list[dict[str, Any]] = []
    for entry in entries:
        code = _plain(str(entry.get("code") or ""))
        quote = open_rank.get(code)
        if not quote:
            rows.append({"code": code, "gap1_est": None, "advice": None, "reason": NO_QUOTE})
            continue
        raw_pct = quote.get("pct")
        if raw_pct is None:
            rows.append({"code": code, "gap1_est": None, "advice": None, "reason": NO_QUOTE})
            continue
        try:
            pct = float(raw_pct)
        except (TypeError, ValueError):
            rows.append({"code": code, "gap1_est": None, "advice": None, "reason": NO_QUOTE})
            continue
        rows.append(
            {
                "code": code,
                "gap1_est": round(pct / 100.0, 6),
                "advice": ADVICE_CHASE_BLOCKED if pct >= threshold_pct else ADVICE_NORMAL,
                "reason": "",
            }
        )
    covered = sum(1 for row in rows if row["gap1_est"] is not None)
    return {
        "threshold_pct": threshold_pct,
        "coverage": (covered / len(rows)) if rows else None,
        "rows": rows,
    }


def _core_path(cfg: Any, day: _dt.date) -> Path | None:
    """st.core 当日文件：``st_core_YYYYMMDD.json``，缺失时取最新 ``__rNNN`` 修订。"""
    st_dir = Path(cfg.st_dir)
    exact = st_dir / f"st_core_{day.strftime('%Y%m%d')}.json"
    if exact.is_file():
        return exact
    candidates = sorted(st_dir.glob(f"st_core_{day.strftime('%Y%m%d')}__r*.json"))
    return candidates[-1] if candidates else None


def write_gap_advice(cfg: Any, day: _dt.date) -> Path | None:
    """读当日 st.core 清单 → 算 gap 建议 → 写 sidecar（不修改 st.core 本体）。

    st.core 文件缺失/无 entries → 返回 None（当日无建议可给，不是错误）。
    """
    from my_trader_pkg.common.atomic_io import atomic_write_json

    core_path = _core_path(cfg, day)
    if core_path is None:
        return None
    payload: Any = None
    try:
        payload = json.loads(core_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        logger.debug("st.core 快照不可读（跳过建议生成）: %s %r", core_path, exc)
    if payload is None:
        return None
    entries = payload.get("entries") if isinstance(payload, dict) else None
    if not entries:
        return None
    report = compute_gap_advice(list(entries), load_open_rank(cfg.data_dir, day))
    report["date"] = day.isoformat()
    report["source"] = "auction_open_rank"
    out = cfg.data_dir / "st_pools" / f"gap_advice_{day.strftime('%Y%m%d')}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_json(out, report)
    return out


def main(argv: list[str] | None = None) -> int:
    """CLI：竞价结算后（09:26+）为当日 st.core 生成 gap 建议 sidecar。

    用法：``python -m my_trader_pkg.intel.st.gap_advice --date 20261210``
    当日无 st.core 清单 → 打印跳过并返回 0（无建议可给不是错误）。
    """
    import argparse

    from my_trader_pkg.intel.config import IntelConfig

    parser = argparse.ArgumentParser(description="st 开盘建议（gap1_est，竞价口径）")
    parser.add_argument("--date", required=True, help="业务日 YYYYMMDD")
    ns = parser.parse_args(argv)
    day = _dt.date(int(ns.date[:4]), int(ns.date[4:6]), int(ns.date[6:8]))
    cfg = IntelConfig.from_env()
    cfg.ensure_dirs()
    out = write_gap_advice(cfg, day)
    if out is None:
        print(f"[st.gap_advice] {day.isoformat()} 无 st.core 清单或清单为空, 跳过")
        return 0
    print(f"[st.gap_advice] {day.isoformat()} -> {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
