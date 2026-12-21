"""st 情绪周期五档自算器（SPEC 20260909 v1.1 §6.4，日频）。

先按涨停家数、昨日涨停溢价和晋级率计算基础档，再以炸板率 >40% 或
连板溢价转负强制降一档；涨停 <30 且跌停 >10 直接进入退潮空仓档；
「指数红 + 主线集中度骤降」背离（9/4 陷阱形态）强制降一档
（2026-09-12 裁决落地，阈值标定域：指数日收益 ≥ -1% 视为红/抗跌掩体、
主线集中度较前一交易日降幅 ≥ 10pp 视为骤降；指数或前日集中度缺失 →
不判定，不 fail-closed——该修正属陷阱检测，与炸板率/连板溢价 None 容忍同口径）。
关键读数缺失或非有限时诚实输出冰点。连板溢价无可算样本可为 None，
不以昨日涨停全池溢价代替。系数仅供研究域缩放，不接生产仓位控制。
"""

from __future__ import annotations

import json
import logging
import math
import re
import sqlite3
from collections.abc import Mapping
from datetime import date, datetime, time
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import CN_TZ, as_cn, now_cn
from my_trader_pkg.intel.market_data.pack import canonical_sha256

# 环境档受控枚举（E-8 收敛：单源定义在 intel.pool_enums，本模块仅薄 re-export，
# 保持旧路径 `from my_trader_pkg.intel.st.env import STAGE_*` 不变；取值/语义仍以本节为权威）。
from my_trader_pkg.intel.pool_enums import (
    STAGE_CLIMAX,
    STAGE_DIVERGE,
    STAGE_FERMENT,
    STAGE_ICE,
    STAGE_ORDER,
    STAGE_RECEDE,
)

# 系数表顺序 (ice/ferment/diverge/climax/recede), 与 config st_env_coeff_* 对应
_COEFF_KEYS = (STAGE_ICE, STAGE_FERMENT, STAGE_DIVERGE, STAGE_CLIMAX, STAGE_RECEDE)
logger = logging.getLogger(__name__)


def _clip01(v: float) -> float:
    return max(0.0, min(float(v), 1.0))


def stage_score_composite(
    *,
    limit_up_cnt: int,
    promote_rate: float,
    break_rate: float | None,
    yest_board_prem: float,
    hot_cnt: float,
    break_recede: float,
) -> float:
    """五档评分明细 (0~1, 仅供 st_env.stage_score 记录, 不是档位判据).

    0.25×(涨停家数分位) + 0.25×(溢价归一) + 0.25×(晋级率归一) +
    0.25×(1-炸板率归一) — v1 初值标定域.
    """
    zt_n = _clip01(limit_up_cnt / hot_cnt)
    prem_n = _clip01((yest_board_prem + 0.05) / 0.08)  # −5%→0, +3%→1
    promo_n = _clip01(promote_rate / 0.25)
    # 缺失日内因子只在显式日线观察调用中出现；固定权重下给出保守下界，
    # 不伪造 break_rate=0，也不把新日线未封率套进旧阈值。
    break_component = (
        0.0 if break_rate is None else 1.0 - _clip01(break_rate / (break_recede / 100.0))
    )
    return round(0.25 * zt_n + 0.25 * prem_n + 0.25 * promo_n + 0.25 * break_component, 4)


def climax_conditions_met(
    *,
    limit_up_cnt: int | None,
    yest_board_prem: float | None,
    hot_cnt: float,
    prem_strong: float,
) -> bool:
    """高潮档的**原始读数条件**是否成立（涨停过热线 + 连板溢价强势线）。

    单源判定：``classify_stage`` 用它定高潮，调用方（``pools``）用它标
    ``climax_unconfirmed``——避免「高潮 + 炸板率不可测」被降档为发酵后被当成
    普通发酵档放行新开仓（S1/S2 组合语义）。
    """
    return (
        limit_up_cnt is not None
        and yest_board_prem is not None
        and limit_up_cnt >= hot_cnt
        and yest_board_prem * 100.0 >= prem_strong
    )


def overheat_view(
    break_rate: float | None, daily_unsealed_rate: float | None
) -> tuple[float | None, str | None]:
    """过热读数 (rate, source)：涨停池真炸板率优先，日线触板未封率兜底。

    两者分母不同：真炸板率 = 炸板次数/涨停池，日线触板未封率 =
    触板未封数/触板数，故各自用独立阈值（``break_recede`` / ``fallback_recede``）。
    """
    if break_rate is not None:
        return break_rate, "limit_pool"
    if daily_unsealed_rate is not None:
        return daily_unsealed_rate, "daily_unsealed"
    return None, None


def overheat_fields(
    *,
    break_rate: float | None,
    daily_unsealed_rate: float | None,
    daily_observation: bool,
    limit_up_cnt: int | None,
    yest_board_prem: float | None,
    hot_cnt: float,
    prem_strong: float,
) -> dict[str, object]:
    """env 落盘用过热字段：来源/取值 + 「不可确认高潮」标记（两读数都缺且高潮条件成立）。"""
    rate, source = overheat_view(break_rate, daily_unsealed_rate)
    unconfirmed = bool(
        daily_observation
        and source is None
        and climax_conditions_met(
            limit_up_cnt=limit_up_cnt,
            yest_board_prem=yest_board_prem,
            hot_cnt=hot_cnt,
            prem_strong=prem_strong,
        )
    )
    return {"overheat_rate": rate, "overheat_source": source, "climax_unconfirmed": unconfirmed}


def classify_stage(
    *,
    limit_up_cnt: int | None,
    limit_down_cnt: int | None,
    promote_rate: float | None,
    break_rate: float | None,
    yest_board_prem: float | None,
    board_prem: float | None = None,
    # 炸板率不可测时的显式降级路径（2026-12-09）：日线口径「触板未封率」。
    # 与涨停池炸板率分母不同，故用独立阈值 fallback_recede（%），不共用 40%。
    break_rate_fallback: float | None = None,
    fallback_recede: float = 30.0,
    ice_cnt: float = 30.0,
    dt_cnt: float = 10.0,
    hot_cnt: float = 70.0,
    break_recede: float = 40.0,
    promo_floor: float = 10.0,
    prem_strong: float = 3.0,
    coeffs: tuple[float, float, float, float, float] = (0.3, 0.6, 0.4, 0.8, 0.0),
    index_ret: float | None = None,
    mainline_conc: float | None = None,
    prev_mainline_conc: float | None = None,
    intraday_optional: bool = False,
    index_protect_pct: float = -1.0,
    mainline_drop_abs: float = 0.10,
    climax_requires_break_rate: bool = False,
) -> tuple[str, float, float, list[str]]:
    """返回（档位、研究系数、评分、注记），输入收益和占比统一为小数比例。

    配置阈值仍沿用百分数（如 break_recede=40），在比较处统一换算。
    board_prem=None 表示无连板样本，不据此编造连板溢价修正。
    index_ret/mainline_conc/prev_mainline_conc 三读数为 §6.4 第三条强制修正
    （2026-09-12 裁决落地）；任一缺失 → 不判定（陷阱检测非安全闸，不 fail-closed）。
    ``climax_requires_break_rate=True`` 时，「高潮」必须由可测的炸板率证明不过热，
    缺失即降一档（st.scan 显式开启；默认 False 保持其它泳道既有行为不变）。
    ``break_rate_fallback`` 为炸板率不可测时的日线口径兜底（触板未封率），按
    ``fallback_recede`` 独立阈值参与同一「降一档」修正；两者都缺才算不可测。
    """
    coeff_map = dict(zip(_COEFF_KEYS, coeffs, strict=True))
    readings: tuple[int | float | None, ...] = (
        limit_up_cnt,
        limit_down_cnt,
        promote_rate,
        yest_board_prem,
    )
    if not intraday_optional or break_rate is not None:
        readings += (break_rate,)
    if (
        any(v is None or not math.isfinite(v) for v in readings)
        or (board_prem is not None and not math.isfinite(board_prem))
        or any(
            not math.isfinite(v)
            for v in (ice_cnt, dt_cnt, hot_cnt, break_recede, promo_floor, prem_strong)
        )
        or any(
            v is not None and not math.isfinite(v)
            for v in (index_ret, mainline_conc, prev_mainline_conc, break_rate_fallback)
        )
        or not math.isfinite(index_protect_pct)
        or not math.isfinite(mainline_drop_abs)
        or hot_cnt <= 0
        or break_recede <= 0
    ):
        return STAGE_ICE, coeff_map[STAGE_ICE], 0.0, ["关键读数缺失或非法 fail-closed 冰点"]
    assert limit_up_cnt is not None and limit_down_cnt is not None
    assert promote_rate is not None and yest_board_prem is not None
    if (
        limit_up_cnt < 0
        or limit_down_cnt < 0
        or not 0 <= promote_rate <= 1
        or (break_rate is not None and not 0 <= break_rate <= 1)
        or (break_rate_fallback is not None and not 0 <= break_rate_fallback <= 1)
    ):
        return STAGE_ICE, coeff_map[STAGE_ICE], 0.0, ["关键读数越界 fail-closed 冰点"]

    score = stage_score_composite(
        limit_up_cnt=limit_up_cnt,
        promote_rate=promote_rate,
        break_rate=break_rate,
        yest_board_prem=yest_board_prem,
        hot_cnt=hot_cnt,
        break_recede=break_recede,
    )
    notes: list[str] = []
    if break_rate is None:
        notes.append("日线观察阶段不确定；日内炸板次数不可用，评分为保守下界，非标定/生产准入")
    if limit_up_cnt < ice_cnt and limit_down_cnt > dt_cnt:
        notes.append(f"空仓档: 涨停 {limit_up_cnt}<{ice_cnt:g} 且跌停 {limit_down_cnt}>{dt_cnt:g}")
        return STAGE_RECEDE, coeff_map[STAGE_RECEDE], score, notes

    if limit_up_cnt < ice_cnt:
        stage = STAGE_ICE
        notes.append(f"涨停 {limit_up_cnt}<{ice_cnt:g} 冰点")
    elif climax_conditions_met(
        limit_up_cnt=limit_up_cnt,
        yest_board_prem=yest_board_prem,
        hot_cnt=hot_cnt,
        prem_strong=prem_strong,
    ):
        stage = STAGE_CLIMAX
        notes.append(f"涨停 {limit_up_cnt}≥{hot_cnt:g} 且溢价 ≥+{prem_strong:g}% 高潮")
    elif promote_rate * 100.0 >= promo_floor and yest_board_prem >= 0:
        stage = STAGE_FERMENT
    else:
        stage = STAGE_DIVERGE

    corrections = []
    if break_rate is not None and break_rate * 100.0 > break_recede:
        corrections.append(f"炸板率 {break_rate * 100.0:.1f}% > {break_recede:g}%")
    elif (
        break_rate is None
        and break_rate_fallback is not None
        and break_rate_fallback * 100.0 > fallback_recede
    ):
        # 2026-12-09 裁决：炸板率不可测时的显式降级路径（日线触板未封率，独立阈值）。
        corrections.append(
            f"炸板率不可测，日线触板未封率 {break_rate_fallback * 100.0:.1f}% > {fallback_recede:g}%"
        )
    # 连板溢价不可测时修正段不判定，但必须留痕（§8.5 降级诚实）；只在 st 调用点
    # （climax_requires_break_rate=True）落注记，其它泳道共用本函数不受影响。
    if climax_requires_break_rate and board_prem is None:
        notes.append("连板溢价不可测，降级不判定")
    if board_prem is not None and board_prem < 0:
        corrections.append(f"连板溢价转负 {board_prem * 100.0:.2f}%")
    # S2 (2026-12-09 复盘): 高潮 = 满攻档，其「未被证实过热」必须可测。日线观察
    # 路径 (intraday_optional=True) 下炸板率缺失时，旧实现静默跳过炸板率修正、
    # 把高潮照常交给 st_core（实测 2026-11-10 高潮 + 炸板率不可测 → 16 只准入、
    # 5 日 −10.5%）。按 §8.5 降级诚实铁律，不可证明不过热的上限档不得渲染为正常
    # 结论：降一档为发酵（STAGE_ORDER 相邻）。范围只限高潮，不牵连发酵/分歧。
    # 由调用方显式开启（st.scan）；默认关闭以保持 bc 等其它泳道观察口径不变。
    # 已有日线兜底读数时不算「不可测」，改由上面的兜底阈值判定（不双降档）。
    if (
        climax_requires_break_rate
        and break_rate is None
        and break_rate_fallback is None
        and stage == STAGE_CLIMAX
    ):
        corrections.append("炸板率不可测，高潮不可确认不过热")
    # §6.4 第三条强制修正 (2026-09-12 裁决): 「指数红 + 主线集中度骤降」背离
    # (9/4 陷阱形态)。指数日收益 ≥ index_protect_pct 视为红/抗跌掩体; 当日主线
    # 集中度较前日降幅 ≥ mainline_drop_abs 视为骤降。三读数任一缺失 → 不判定。
    if (
        index_ret is not None
        and mainline_conc is not None
        and prev_mainline_conc is not None
        and index_ret * 100.0 >= index_protect_pct
        and prev_mainline_conc - mainline_conc >= mainline_drop_abs
    ):
        corrections.append(
            f"指数红/抗跌 {index_ret * 100.0:.2f}% + 主线集中度骤降 "
            f"{prev_mainline_conc * 100.0:.1f}%→{mainline_conc * 100.0:.1f}%"
        )
    if corrections:
        previous = stage
        stage = STAGE_ORDER[max(0, STAGE_ORDER.index(stage) - 1)]
        notes.append(f"{'；'.join(corrections)}，降一档: {previous}→{stage}")
    return stage, coeff_map[stage], score, notes


def coeffs_from_cfg(cfg: Any) -> tuple[float, float, float, float, float]:
    """config → 系数五元组 (保持单一映射点, 与 config.st_env_coeff_* 对应)."""
    return (
        cfg.st_env_coeff_ice,
        cfg.st_env_coeff_ferment,
        cfg.st_env_coeff_diverge,
        cfg.st_env_coeff_climax,
        cfg.st_env_coeff_recede,
    )


def close_environment_pack_sha256(evidence: Mapping[str, Any], day: date) -> str | None:
    """只有已核同日盘后生产包能作为独立环境证明的来源。"""
    digest = evidence.get("pack_sha256")
    if (
        evidence.get("batch") == "st_scan"
        and evidence.get("business_day") == day.isoformat()
        and evidence.get("cutoff_id") == "afterclose"
        and evidence.get("purpose") == "production"
        and isinstance(digest, str)
        and re.fullmatch(r"[0-9a-f]{64}", digest)
    ):
        return digest
    return None


def _close_environment_path(st_dir: Path, day: date, scan_id: str) -> Path:
    return st_dir / "environment_proofs" / day.isoformat() / f"{scan_id}.json"


def _close_environment_identity(row: dict[str, Any] | None, day: date) -> dict[str, Any]:
    if not row or row.get("biz_date") != day.isoformat():
        raise ValueError("缺同一业务日的 ST 环境行")
    payload = row.get("payload")
    if not isinstance(payload, dict) or payload.get("degraded") is not False:
        raise ValueError("ST 环境行质量未通过")
    scan_id = payload.get("scan_id")
    pack_sha256 = payload.get("close_env_pack_sha256")
    if (
        row.get("stage") not in STAGE_ORDER
        or not isinstance(scan_id, str)
        or not re.fullmatch(r"[0-9a-f]{32}", scan_id)
        or not isinstance(pack_sha256, str)
        or not re.fullmatch(r"[0-9a-f]{64}", pack_sha256)
    ):
        raise ValueError("ST 环境缺有效档位、扫描身份或生产包摘要")
    return {
        "kind": "st_close_environment_v1",
        "status": "PASS",
        "business_day": day.isoformat(),
        "cutoff_id": "afterclose",
        "stage": row["stage"],
        "scan_id": scan_id,
        "pack_sha256": pack_sha256,
        "environment_sha256": canonical_sha256(row),
    }


def _close_environment_available_in_window(day: date, available_at: datetime) -> bool:
    """可用时刻是否落在业务日 D 的正常生产窗口 ``[D 15:00, 下一交易日 09:15)``。

    2026-11-27 23:11 / 2026-11-30 用户裁决（``pool_contract.md``「生成时点与『正常生产』
    口径」）：D 的盘后产物在 ``next_trading_day(D)`` 09:15 前完成落盘即属正常生产；跨零点
    补产仍以 D 为业务日，写/读两端不得按自然日拒收。截止算术唯一家是
    ``market.trading_session.carry_over_deadline``；交易日历不可核时 fail-closed。
    """
    from my_trader_pkg.market.trading_session import carry_over_deadline

    if available_at < datetime.combine(day, time(15), CN_TZ):
        return False
    try:
        deadline = carry_over_deadline(day)
    except Exception as exc:  # 交易日历不可核: 不按自然日猜窗口, 拒绝发布/读取
        raise ValueError("ST 环境证明可用时刻窗口无法核对（交易日历不可用）") from exc
    return available_at < deadline


def publish_close_environment_proof(st_dir: Path, day: date, store: Any, scan_id: str) -> None:
    """在环境事务完成后发布，证明只绑定该事务读取出的精确版本。"""
    try:
        row = store.st_env_by_date(day.isoformat())
        payload = row.get("payload") if row else None
        if not isinstance(payload, dict) or payload.get("scan_id") != scan_id:
            return
        available_at = now_cn()
        # 写端与读端同一窗口口径: 跨零点补产仍以 D 为业务日, 不因自然日拒发。
        if not _close_environment_available_in_window(day, available_at):
            return
        identity = _close_environment_identity(row, day)
        atomic_write_json(
            _close_environment_path(st_dir, day, scan_id),
            {**identity, "available_at": available_at.isoformat()},
            overwrite=False,
        )
    except (OSError, ValueError, sqlite3.Error) as exc:
        logger.warning("ST 环境完成证明写入失败: %s", exc)


def read_close_environment_proof(
    st_dir: Path, day: date, as_of: datetime, row: dict[str, Any] | None
) -> dict[str, Any]:
    """用 BC 即将使用的同一行核对证明，时间晚于所查时点时拒绝。"""
    identity = _close_environment_identity(row, day)
    try:
        proof = json.loads(_close_environment_path(st_dir, day, identity["scan_id"]).read_bytes())
    except FileNotFoundError:
        raise ValueError("缺同日 ST 环境完成证明") from None
    if not isinstance(proof, dict) or any(
        proof.get(key) != value for key, value in identity.items()
    ):
        raise ValueError("ST 环境证明与精确行身份或摘要不符")
    stamp = proof.get("available_at")
    if not isinstance(stamp, str):
        raise ValueError("ST 环境证明缺可用时刻")
    available_at = datetime.fromisoformat(stamp)
    if available_at.utcoffset() is None or as_of.utcoffset() is None:
        raise ValueError("ST 环境证明缺带时区的可用时刻")
    try:
        available_at = as_cn(available_at)
    except OverflowError:
        raise ValueError("ST 环境证明可用时刻无法投影到北京时间") from None
    # 2026-11-27/11-30 用户裁决: D 的盘后产物在下一交易日 09:15 前完成属正常生产,
    # 跨零点补产仍以 D 为业务日; 窗口与发布端共用同一 helper, 不用自然日拒收。
    if not _close_environment_available_in_window(day, available_at) or available_at > as_of:
        raise ValueError("ST 环境证明可用时刻超出同日已收盘范围")
    return {**identity, "available_at": available_at.isoformat()}


__all__ = [
    "STAGE_CLIMAX",
    "STAGE_DIVERGE",
    "STAGE_FERMENT",
    "STAGE_ICE",
    "STAGE_ORDER",
    "STAGE_RECEDE",
    "classify_stage",
    "coeffs_from_cfg",
    "stage_score_composite",
]
