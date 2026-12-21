"""快审 vs 深审对照统计 (Agent SPEC §13 L4/§16 A4, #10 裁决配套).

同一标的当日既有批量快审结论 (high_pool) 又有 DSH 深度抽检结论 (mid_pool)
时, 逐标的对照 admitted/grade/veto, 产出一致率与翻转清单。只统计不裁决——
生产一律以快审+机械闸为准 (SPEC 风险表口径)。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from pathlib import Path
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.intel.config import IntelConfig

logger = logging.getLogger("hx.intel.deep_compare")


def _load(path: Path) -> dict[str, Any] | None | Unknown:
    """读对照输入 JSON；文件缺失 → ``None``（确定无产物）; 读失败/损坏 → ``Unknown``.

    exec-20260926 三态收敛：``path.exists()`` 前置守承载「确定缺失」，except 是纯
    「读值未知」。生产方在「读失败」时把 ``fast/deep_present`` 记为 False 并诚实
    skip —— 与旧 ``None`` 同分支，行为不变。
    """
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.warning("对照输入不可读 (读值未知): %s: %r", path, e)
        return Unknown("deep compare input unreadable")


def run_deep_compare(cfg: IntelConfig, biz_date: _dt.date) -> dict[str, Any]:
    """当日 high_pool (快审) × mid_pool (深审抽检) 对照 → reports/deep_compare_<date>.json."""
    day = biz_date.strftime("%Y%m%d")
    fast = _load(cfg.data_dir / "high_pool" / f"high_pool_{day}.json")
    # 深审独立落盘路径 (17:30 抽检位, Agent SPEC A4 修正 2026-08-26):
    # 不覆盖 09:25 生产 mid_pool; 对照只认深审专目录 —— 读旧路径会拿到
    # 规则版 mid_pool 造成假对照 (DSH 深审抽检 2026-08-26 自主发现)
    deep = _load(cfg.data_dir / "mid_pool_deep" / f"mid_pool_deep_{day}.json")
    base: dict[str, Any] = {
        "date": biz_date.isoformat(),
        "fast_present": fast is not None and not is_unknown(fast),
        "deep_present": deep is not None and not is_unknown(deep),
    }
    if fast is None or is_unknown(fast) or deep is None or is_unknown(deep):
        base.update({"status": "skipped", "note": "快审或深审产物缺失, 诚实跳过"})
        return base

    def _index(payload: dict[str, Any]) -> dict[str, dict[str, Any]]:
        out: dict[str, dict[str, Any]] = {}
        for e in payload.get("entries", []):
            code = str(e.get("code") or "").split(".")[0]
            final = e.get("final") or {}
            if code:
                out[code] = final
        return out

    fast_idx, deep_idx = _index(fast), _index(deep)
    overlap = sorted(set(fast_idx) & set(deep_idx))
    flips: list[dict[str, Any]] = []
    admitted_agree = grade_agree = veto_agree = 0
    for code in overlap:
        f, d = fast_idx[code], deep_idx[code]
        f_adm, d_adm = bool(f.get("admitted")), bool(d.get("admitted"))
        f_veto, d_veto = bool(f.get("veto")), bool(d.get("veto"))
        if f_adm == d_adm:
            admitted_agree += 1
        else:
            flips.append(
                {
                    "code": code,
                    "fast_admitted": f_adm,
                    "deep_admitted": d_adm,
                    "fast_grade": f.get("grade"),
                    "deep_grade": d.get("grade"),
                    "deep_veto": d_veto,
                    "deep_needs_review": bool(d.get("needs_review")),
                }
            )
        if str(f.get("grade") or "") == str(d.get("grade") or ""):
            grade_agree += 1
        if f_veto == d_veto:
            veto_agree += 1
    n = len(overlap)
    payload = {
        **base,
        "status": "ok",
        "fast_n": len(fast_idx),
        "deep_n": len(deep_idx),
        "overlap_n": n,
        "admitted_agreement": round(admitted_agree / n, 4) if n else None,
        "grade_agreement": round(grade_agree / n, 4) if n else None,
        "veto_agreement": round(veto_agree / n, 4) if n else None,
        "flips": flips,
        "note": "只统计不裁决; 生产以快审+机械闸为准 (SPEC §17 风险口径)",
    }
    out_dir = cfg.data_dir / "reports"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"deep_compare_{day}.json"
    from my_trader_pkg.common.atomic_io import atomic_write_json

    atomic_write_json(out_path, payload)
    try:
        from my_trader_pkg.intel.agent_ledger import record

        record(
            cfg.db_path,
            role="R5",
            engine="mechanical",
            task="deep_compare",
            model_tier="flash",
            status="ok",
            n_outputs=n,
            artifacts=[str(out_path)],
            evidence_ids=[],
            gate=f"overlap={n}",
            biz_date=biz_date.isoformat(),
        )
    except Exception:
        logger.warning("agent_runs 记账失败 (deep_compare)", exc_info=True)
    return {**payload, "path": str(out_path)}


def _main(argv: list[str] | None = None) -> int:
    """CLI: python -m my_trader_pkg.intel.deep_compare --date YYYYMMDD (ps1 链尾调用)."""
    import argparse

    from my_trader_pkg.intel.config import IntelConfig as _Cfg

    parser = argparse.ArgumentParser(prog="deep_compare")
    parser.add_argument("--date", default="", help="YYYYMMDD (默认今日)")
    args = parser.parse_args(argv)
    from my_trader_pkg.intel.source_registry import business_day

    d = (
        _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        if args.date
        else business_day()
    )
    out = run_deep_compare(_Cfg.from_env(), d)
    print(
        json.dumps(
            {k: out.get(k) for k in ("status", "overlap_n", "admitted_agreement", "note")},
            ensure_ascii=False,
            allow_nan=False,
        )
    )
    return 0 if out.get("status") in ("ok", "skipped") else 1


if __name__ == "__main__":
    import sys as _sys

    _sys.exit(_main())


__all__ = ["run_deep_compare"]
