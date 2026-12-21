"""情绪环境闸 (SPEC 20260909 §6.4: ms 总仓位系数, 第一层过滤).

单一同源接线 (§15 验收#2): 温度计四段 (thermometer.read_thermo) × ebb 退潮日旗
(ebb.day_flag) × 涨停溢价三指标 (ms.premium) → 环境档 + ms 总仓位上限系数。
本模块只做纯函数判定, 读文件/读库的 IO 在 ``ms.pools.run_ms_scan`` 侧装配,
读数缺失/过期 fail-closed 按「冰点」档 (§6.4 纪律)。

机械映射权威 = §6.4 表 (不另立口径):
- 温度计「瓦解」或 ebb 退潮旗 → 退潮 (0%)
- 温度计「高潮」 → 高潮 (≤30%, 只减不加)
- 温度计「一致」: 溢价 ≥+3% 或接力率 ≥60% → 发酵确认 (80%); 否则并入分歧修复细分
- 温度计「分歧修复」: 溢价 ≥+2% 且晋级率回升 → 启动发酵 (60%); 否则冰点 (20%)
- 温度计缺失/溢价缺失 → 冰点 (fail-closed)

初值全部标定域 (config ms_env_coeff_*/ms_premium_*): 变更走父 SPEC §11.3 参数
生命周期四步, 禁止先验拍板改生产参数。
"""

from __future__ import annotations

from typing import Any

from my_trader_pkg.common.num_utils import to_finite_float

# 环境档受控枚举 (与 §6.4 表「环境档」列一致)
ENV_RECEDE = "退潮"
ENV_ICE = "冰点"
ENV_FERMENT = "启动发酵"
ENV_CONFIRM = "发酵确认"
ENV_CLIMAX = "高潮"

# 系数表顺序 (reflux/ice/ferment/confirm/climax), 与 config ms_env_coeff_* 对应
ENV_ORDER = (ENV_RECEDE, ENV_ICE, ENV_FERMENT, ENV_CONFIRM, ENV_CLIMAX)

# 温度计四段 (thermometer.STAGES 权威单源; 此处仅作命中判定, 不复制段序)
_T_STAGE_RECEDE = "瓦解"
_T_STAGE_REPAIR = "分歧修复"
_T_STAGE_CONSIST = "一致"
_T_STAGE_CLIMAX = "高潮"


def classify_env(
    *,
    thermo_stage: str | None,
    ebb: bool,
    avg_premium: float | None,
    relay_rate: float | None,
    promotion_rate: float | None,
    prev_promotion_rate: float | None,
    strong_pct: float = 3.0,
    starter_pct: float = 2.0,
    relay_strong_pct: float = 60.0,
    coeffs: tuple[float, float, float, float, float] = (0.0, 0.2, 0.6, 0.8, 0.3),
) -> tuple[str, float]:
    """环境档 + ms 总仓位系数 (fail-closed 钉).

    ``coeffs`` = (退潮, 冰点, 启动发酵, 发酵确认, 高潮) 系数; ``thermo_stage``
    None (读数缺失/过期) 或溢价三指标任一无效 → 冰点档。平均溢价与两种
    比率均为小数口径，配置阈值为百分数，比较前统一乘 100。``ebb=True`` 优先
    退潮 (人工旗是方向性最高裁决, 覆盖温度计分歧修复/一致两档)。
    """
    if ebb:
        return ENV_RECEDE, coeffs[0]
    if thermo_stage is None:
        return ENV_ICE, coeffs[1]

    def _ice() -> tuple[str, float]:
        return ENV_ICE, coeffs[1]

    if thermo_stage == _T_STAGE_RECEDE:
        return ENV_RECEDE, coeffs[0]

    # 溢价三指标缺一即 fail-closed 冰点 (高潮档也需读数支撑, 2026-09-11 审计:
    # 原实现高潮分支在缺失检查之前短路, 读数缺失时放行 30% 仓位 = fail-open)
    avg_premium = to_finite_float(avg_premium)
    relay_rate = to_finite_float(relay_rate)
    promotion_rate = to_finite_float(promotion_rate)
    if (
        avg_premium is None
        or relay_rate is None
        or not 0 <= relay_rate <= 1
        or promotion_rate is None
        or not 0 <= promotion_rate <= 1
    ):
        return _ice()

    if thermo_stage == _T_STAGE_CLIMAX:
        return ENV_CLIMAX, coeffs[4]

    if thermo_stage == _T_STAGE_CONSIST and (
        avg_premium * 100.0 >= strong_pct or relay_rate * 100.0 >= relay_strong_pct
    ):
        return ENV_CONFIRM, coeffs[3]
    # 一致但未达强确认 → 并入分歧修复细分 (平均溢价/晋级率回升再论)

    # 分歧修复细分 (含「一致未确认」回落): 溢价 ≥+2% 且晋级率回升 → 启动发酵
    prev_promotion_rate = to_finite_float(prev_promotion_rate)
    promo_rising = (
        prev_promotion_rate is not None
        and 0 <= prev_promotion_rate <= 1
        and promotion_rate >= prev_promotion_rate
    )
    if (
        thermo_stage in (_T_STAGE_REPAIR, _T_STAGE_CONSIST)
        and avg_premium * 100.0 >= starter_pct
        and promo_rising
    ):
        return ENV_FERMENT, coeffs[2]
    return _ice()


def coeffs_from_cfg(cfg: Any) -> tuple[float, float, float, float, float]:
    """config → 系数五元组 (保持单一映射点, 与 config.ms_env_coeff_* 对应)."""
    return (
        cfg.ms_env_coeff_reflux,
        cfg.ms_env_coeff_ice,
        cfg.ms_env_coeff_ferment,
        cfg.ms_env_coeff_confirm,
        cfg.ms_env_coeff_climax,
    )


__all__ = [
    "ENV_CLIMAX",
    "ENV_CONFIRM",
    "ENV_FERMENT",
    "ENV_ICE",
    "ENV_ORDER",
    "ENV_RECEDE",
    "classify_env",
    "coeffs_from_cfg",
]
