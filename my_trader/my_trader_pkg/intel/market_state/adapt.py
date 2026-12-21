"""MSAS 消费契约 (M5 第一步, 影子期) —— SPEC docs/市场状态自适应系统_SPEC_20260910.md §7.2.

**定位 (2026-09-13 立项, 用户裁决 §14-13 第一层)**: r_eff 是 `center.py` 已算好并
落进快照的**全局风险预算系数** (r_E×r_T×r_V → 混沌折扣 → 迟滞 → 人工降档)。本模块
**不重算 r_eff**, 只做消费侧契约的**纯函数 + 影子落盘**:

- ``compute_position_cap``: 快照 → 总仓位帽 = ``r_eff × 账户纪律上限`` (纯函数);
- ``paper_cap_shadow``: 日批尾部把**建议值注记**原子落
  ``market_state/adapt/position_cap_YYYYMMDD.json`` —— 该序列即「paper 域 ≥1 季度
  对照」(§12 M5 验收) 的时序起点。

**铁律 (§14-13 裁决重申, 违反即回滚)**:
- **零行为**: 影子只落盘注记, 不接任何真实/仿真账户仓位, ``MSAS_GATE_POSITION``
  恒 0; 生产仓位调整 = 人工四眼审批 + 审计台账 (谁/何时/依据哪个 R 读数/改了什么);
- **不解禁「接入仓位控制仍禁止」** (thermometer 裁-14 / st SPEC §2 既有裁决);
- **只缩放总仓位, 不触碰单票帽与泳道内组合约束** (防双实现);
- **分层适用 (§14-9)**: 组合层/多策略账户适用; 短线单票账户 (st) 仍以情绪闸为纲,
  ``account_kind="st_single"`` → 恒不适用;
- **fail-closed (§8.1)**: r_eff 缺失/非有限 → cap=0 收缩档 + 告警, 解除须人工确认。

标定域占位 (§14-13 第二层, 未裁): δ 混沌折扣 / r_E/r_T 定稿 / C 型 r=0 边界 —— 均待
2026-10-19 (U2 影子期) / 2026-11-18 (B 面 60 交易日) 后走 §13 四步审批。
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.intel.market_state import constants as C

logger = logging.getLogger("intel.market_state.adapt")

# 账户类型 → 是否适用 r_eff 全账户缩放 (§14-9 分层适用, 2026-09-11 已裁决)
_APPLICABLE_KINDS = {"portfolio"}
_ST_NOTE = "短线单票账户不适用 r_V 全账户缩放 (§14-9): 仍以情绪闸为纲"


def adapt_dir(cfg: Any) -> Path:
    return Path(cfg.market_state_dir) / "adapt"


def cap_artifact_path(cfg: Any, biz_date: _dt.date) -> Path:
    return adapt_dir(cfg) / f"position_cap_{biz_date.strftime('%Y%m%d')}.json"


def _r_eff_of(snapshot: dict[str, Any]) -> float | None:
    """快照 → r_eff (缺失/非有限 → None, 由调用侧 fail-closed)。"""
    r = snapshot.get("R") or {}
    v = r.get("r_eff")
    if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(float(v)):
        return None
    return float(v)


def compute_position_cap(
    snapshot: dict[str, Any],
    *,
    account_cap: float,
    account_kind: str = "portfolio",
) -> dict[str, Any]:
    """总仓位帽纯函数 (§7.2): cap = r_eff × 账户纪律上限。

    - ``account_kind="portfolio"``: 适用; cap ∈ [0, account_cap]。
    - ``account_kind="st_single"``: 不适用 (§14-9), cap=None + 恒定注记。
    - **fail-closed (§8.1)**: r_eff 缺失/非有限 → cap=0.0, status="fail_closed"
      (解除须人工确认, 影子只留痕不动作)。
    - 只缩放**总仓位**; 单票帽与泳道内组合约束由既有纪律另行约束, 本函数不触碰。
    """
    if account_kind not in _APPLICABLE_KINDS:
        return {
            "applied": False,
            "cap": None,
            "status": "not_applicable",
            "note": _ST_NOTE,
        }
    r_eff = _r_eff_of(snapshot)
    if r_eff is None:
        return {
            "applied": False,
            "cap": 0.0,
            "status": "fail_closed",
            "note": "r_eff 缺失/非有限 → cap=0 收缩档 (解除须人工确认, §8.1)",
        }
    if not math.isfinite(float(account_cap)) or float(account_cap) <= 0:
        return {
            "applied": False,
            "cap": 0.0,
            "status": "fail_closed",
            "note": "账户纪律上限缺失/非法 → cap=0 收缩档",
        }
    return {
        "applied": True,
        "cap": round(min(max(r_eff * float(account_cap), 0.0), float(account_cap)), 4),
        "status": "ok",
        "note": "cap = r_eff × 账户纪律上限; 只缩放总仓位, 不触碰单票帽/泳道内组合约束",
    }


def paper_cap_shadow(cfg: Any, biz_date: _dt.date) -> dict[str, Any]:
    """日批尾部影子注记 (T3 起点): 读当日快照 → 建议值原子落盘。

    **零行为**: 不接任何账户仓位; ``MSAS_GATE_POSITION`` 恒 0, 影子照落并标注
    ``gate="off"`` (影子期纪律 §7.3: 消费升级须用户裁决, 本函数只产对照时序)。
    快照缺失/不可读 → 不落盘 (禁以空工件顶掉已有序列, 同 M4 纪律)。
    """
    from my_trader_pkg.intel.market_state import store as _store

    snapshot = _store.read_state(cfg, biz_date)
    if snapshot is None:
        logger.warning("M5 影子: 当日快照缺失 → 不落盘 (禁以空工件顶掉序列)")
        return {"status": "insufficient", "note": "当日快照缺失"}
    snapshot = _store.with_manual_lower(cfg, snapshot)
    r_eff = _r_eff_of(snapshot)
    fail_closed = r_eff is None
    r = snapshot.get("R") or {}
    unc = snapshot.get("uncertainty") or {}
    artifact = {
        "date": biz_date.isoformat(),
        "schema_version": C.SCHEMA_VERSION,
        "consumer": "T3 影子注记 (paper 域对照时序起点; 零行为)",
        "gate": "off",  # MSAS_GATE_POSITION 恒 0; 消费升级须用户裁决 (§7.3)
        "r_eff": r_eff,
        "stage": r.get("stage"),
        "r_components": {
            "r": r.get("r"),
            "r_e": r.get("r_e"),
            "r_t": r.get("r_t"),
            "r_v": r.get("r_v"),
        },
        "u_state": unc.get("u_state"),
        "chaos_type": list(unc.get("chaos_type") or []),
        "manual_override": snapshot.get("manual_override"),
        "fail_closed": fail_closed,
        "cap_ratio": (r_eff if not fail_closed else 0.0),
        "note": (
            "cap_ratio = r_eff (总仓位帽比例); 绝对额 = cap_ratio × 账户纪律上限"
            " (上限配置与 δ/r_E/r_T 定稿待 §14-13 第二层标定域, 未裁)"
            if not fail_closed
            else "r_eff 缺失 → fail-closed 收缩档 (解除须人工确认, §8.1)"
        ),
    }
    path = cap_artifact_path(cfg, biz_date)
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_json(path, artifact)
    return {"status": "ok", "artifact": str(path), "r_eff": r_eff, "fail_closed": fail_closed}


__all__ = [
    "adapt_dir",
    "cap_artifact_path",
    "compute_position_cap",
    "paper_cap_shadow",
]
