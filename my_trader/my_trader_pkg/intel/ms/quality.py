"""MS 产物「质量维 + 上游缺口」装配 (2026-11-30 P2).

从 ``ms/pools.py`` 抽出, 避免 1000 行大文件棘轮被本次增量越过 (新增逻辑
下沉到本模块, pools 只保留一次调用)。

三个上游缺口的口径 (现场见 `股票池系统代码审计报告_20261130.md` §2.2/§3):

- ``zt_pool`` 文档未落库: 涨停口径回退 1d 自算, 与「当日真无涨停」不可区分。
  **A2-01 (2026-12-04 ms 池全链路审计)**: 此前只写 ``upstream_gaps`` 而
  ``missing_file_dimensions`` 恒 ``[]`` ⇒ ``degraded`` 结构性恒 False, ``rc=1``
  分支与派发证明降级门永不可达, 该缺口在 exit code / 心跳 / UI 三面全静默。
  ``zt_pool`` 是 ms_scan 的**必需**口径来源 (独立补采 ``zt_pool_refresh``
  15:50/16:05/16:20 先于 16:25 主批), 缺席即真降级 → 计入
  ``missing_file_dimensions``。
- 龙虎榜 D 日榜未入库 (``lhb_status='not_collected'``): Flow 维缺测。**不**计入
  ``missing_file_dimensions``、不翻转 ``degraded`` —— MS-06 用户裁决 (2026-11-29)
  下 16:25 主批跑在东财发布窗之前, 该状态由 17:35–23:00 的 11 个
  ``ms_lhb_recheck`` 槽 + 次日腿有界自愈; 若按降级处理则 ms 主批每天 degraded,
  与 SW1 同型事故 (2026-12-01 池链审计 DY-1)。但必须在 ``upstream_gaps`` 显式
  点名, 禁静默 (A2-01: 此前 lhb 缺口连 ``upstream_gaps`` 都没进)。
- ``SW1`` 申万一级行业分类缺失: 行业估值维全 None, 与「个股无 PE」不可区分。
  记 ``upstream_gaps`` + ``optional_missing_dimensions``, **不**计入
  ``missing_file_dimensions``、不翻转 ``degraded`` —— SW1 在
  ``pool_file_inputs.OPTIONAL_FILE_DIMENSIONS`` 里是合同可选维 (MS-03,
  2026-11-24「真降级不得含本表维度」), 生产行情包从不提供该表 (取数侧恒抛),
  若按降级处理则 ms 每天都被判 degraded、派发证明恒 unknown、月度晋级评审
  剔除全部 ms 观测日 (2026-12-01 池链审计 DY-1 修复)。
"""

from __future__ import annotations

from typing import Any as _Any

from my_trader_pkg.intel.ms.lhb_late import LHB_STATUS_NOT_COLLECTED


def build_ms_quality(
    *,
    file_source_present: bool,
    optional_dims: tuple[str, ...] | list[str],
    lhb_quality: dict[str, _Any],
    scan_id: str,
    zt_pool_present: bool,
    industry_status: dict[str, _Any],
) -> dict[str, _Any]:
    """装配 ``ms.scan`` 的 quality 字段 (含 missing 维与 upstream_gaps)。"""
    quality: dict[str, _Any] = {
        "missing_file_dimensions": [],
        "optional_missing_dimensions": list(optional_dims) if file_source_present else [],
        **lhb_quality,
        "scan_id": scan_id,
    }
    gaps: list[str] = []
    if not zt_pool_present:
        # A2-01: 必需口径来源缺席 = 真降级 (rc=1 / 派发证明降级门可达)。
        quality["missing_file_dimensions"].append("zt_pool")
        gaps.append("zt_pool 文档未落库: 涨停口径回退 1d 自算 (复检不可用)")
    if str(lhb_quality.get("lhb_status") or "") == LHB_STATUS_NOT_COLLECTED:
        gaps.append(
            "龙虎榜 D 日榜未入库: Flow 维缺测 (不记 0、不参与确认; "
            f"backfill={lhb_quality.get('lhb_backfill')})"
        )
    if industry_status.get("status") == "missing":
        gaps.append(
            "SW1 申万一级行业分类缺失: 行业估值维 None "
            f"(映射 {industry_status.get('n_mapped', 0)}/{industry_status.get('n_universe', 0)})"
        )
        # SW1 是合同可选维: 只留缺口痕迹, 不进 missing_file_dimensions / 不降级。
        if "sw1_industry" not in quality["optional_missing_dimensions"]:
            quality["optional_missing_dimensions"].append("sw1_industry")
    quality["upstream_gaps"] = gaps
    quality["degraded"] = bool(quality["missing_file_dimensions"])
    return quality


def upstream_gap_note(quality: dict[str, _Any]) -> str:
    """心跳 message 用的一句话缺口摘要 (空列表 → 空串)。"""
    gaps = quality.get("upstream_gaps") or []
    return f"; 上游缺口: {'; '.join(gaps)}" if gaps else ""


__all__ = ["build_ms_quality", "upstream_gap_note"]
