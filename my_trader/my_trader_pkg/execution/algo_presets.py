"""算法订单命名模板 (preset).

把 TWAP / VWAP / ICEBERG / POV 的常用参数组合封装成 10 个命名模板,
普通用户和策略层只需要选模板名, 不用调每个细参.

调用方
------
1. 前端 OrderEntry "执行方式" 下拉 (走 GET /api/algo/presets 拿列表)
2. AI 工具 ``place_algo_order_by_preset`` (LLM 友好版)
3. ``RemoteStrategy.execute_algo(preset=...)`` 策略层 helper

红线
----
- **不引入新的 IPC 命令 / 新的算法类型** —— 模板是 schema 上的"语义化别名",
  最终仍走 ``CMD_ALGO_START`` + ``AlgoExecutor``.
- 模板 id 是稳定的英文 snake_case key, label / description 用中文.
- 模板默认参数可被 caller 显式 override (e.g. duration_sec 改短),
  但 ``algo_type`` sealed —— 想换算法类型就换 preset.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Literal

AlgoType = Literal["TWAP", "VWAP", "ICEBERG", "POV"]


@dataclass(frozen=True)
class AlgoPreset:
    """单个算法模板定义.

    Fields
    ------
    id : str
        稳定 key, 英文 snake_case. e.g. ``"gentle_buy_30m"``.
    label : str
        中文短名, 给用户看. e.g. ``"温和建仓 30 分钟"``.
    description : str
        一句话场景说明.
    algo_type : AlgoType
        底层算法类型, sealed.
    slices / duration_sec / display_qty : int
        默认参数; 可被 ``apply_preset`` 的 ``overrides`` 覆盖.
    """

    id: str
    label: str
    description: str
    algo_type: AlgoType
    slices: int = 10
    duration_sec: int = 1800
    display_qty: int = 100

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "label": self.label,
            "description": self.description,
            "algo_type": self.algo_type,
            "slices": self.slices,
            "duration_sec": self.duration_sec,
            "display_qty": self.display_qty,
        }


# 10 个内置模板, 基于真实交易场景:
#   - 温和建仓 30 分钟: TWAP 10 片均匀分布, 开盘后慢慢吸筹避免冲击
#   - 紧急清仓 5 分钟:  ICEBERG 5 分钟出清, 小显露但要快
#   - 盘口隐藏 60 分钟: ICEBERG 长时间分片, 100 股显露隐藏意图
#   - 午盘 TWAP 60 分钟: TWAP 30 片均匀分布, 横盘段慢慢吃流动性
#   - VWAP 跟市 30 分钟: U 形分布, 开盘+收盘多, 午盘少 (做市风格)
#   - POV 跟量 15 分钟: 跟随市场成交量发单, 适合活跃股票快速建仓
#   - 快速建仓 3 分钟:  TWAP 5 片极短拆, 急买盘但仍要避免裸单冲击
#   - 慢速清仓 2 小时:  TWAP 40 片大单慢卖, 全日吸出深度避免砸盘
#   - 收盘 VWAP 20 分钟: VWAP 20 片对齐尾盘成交基准 (基金调仓常用)
#   - 午盘冰山 45 分钟: ICEBERG 22 片隐藏量在午盘流动性低区段慢吃
_BUILTIN_PRESETS: tuple[AlgoPreset, ...] = (
    AlgoPreset(
        id="gentle_buy_30m",
        label="温和建仓 30 分钟",
        description="TWAP 分 10 片在 30 分钟内完成下单, 适合慢慢吸筹避免单一时段冲击.",
        algo_type="TWAP",
        slices=10,
        duration_sec=1800,
    ),
    AlgoPreset(
        id="urgent_unwind_5m",
        label="紧急清仓 5 分钟",
        description="ICEBERG 5 分钟内全部出清, 小显露量但要求快速完成.",
        algo_type="ICEBERG",
        slices=20,
        duration_sec=300,
        display_qty=100,
    ),
    AlgoPreset(
        id="dark_pool_hide_60m",
        label="盘口隐藏 60 分钟",
        description="ICEBERG 大单分 60 分钟慢慢吃, 100 股显露量隐藏交易意图.",
        algo_type="ICEBERG",
        slices=30,
        duration_sec=3600,
        display_qty=100,
    ),
    AlgoPreset(
        id="midday_twap_60m",
        label="午盘 TWAP 60 分钟",
        description="TWAP 30 片均匀分布, 适合午盘横盘段慢慢吃流动性.",
        algo_type="TWAP",
        slices=30,
        duration_sec=3600,
    ),
    AlgoPreset(
        id="vwap_market_30m",
        label="VWAP 跟市 30 分钟",
        description="VWAP U 形分布 30 片, 开盘和收盘多发, 中段少发 (做市风格).",
        algo_type="VWAP",
        slices=30,
        duration_sec=1800,
    ),
    AlgoPreset(
        id="pov_chase_15m",
        label="POV 跟量 15 分钟",
        description="POV 跟随市场成交量发单, 适合活跃股票快速建仓.",
        algo_type="POV",
        slices=15,
        duration_sec=900,
        display_qty=200,
    ),
    AlgoPreset(
        id="quick_buy_3m",
        label="快速建仓 3 分钟",
        description="TWAP 5 片极短拆 3 分钟完成, 急买盘但仍要避免裸单冲击.",
        algo_type="TWAP",
        slices=5,
        duration_sec=180,
    ),
    AlgoPreset(
        id="slow_unwind_2h",
        label="慢速清仓 2 小时",
        description="TWAP 40 片在 2 小时内大单慢卖, 全日吸出深度避免砸盘.",
        algo_type="TWAP",
        slices=40,
        duration_sec=7200,
    ),
    AlgoPreset(
        id="closing_vwap_20m",
        label="收盘 VWAP 20 分钟",
        description="VWAP 20 片对齐尾盘 14:40-15:00 成交基准, 基金调仓常用.",
        algo_type="VWAP",
        slices=20,
        duration_sec=1200,
    ),
    AlgoPreset(
        id="iceberg_lunch_45m",
        label="午盘冰山 45 分钟",
        description="ICEBERG 22 片在 11:00-13:00 流动性低区段慢吃, 100 股显露.",
        algo_type="ICEBERG",
        slices=22,
        duration_sec=2700,
        display_qty=100,
    ),
)


_PRESET_BY_ID: dict[str, AlgoPreset] = {p.id: p for p in _BUILTIN_PRESETS}


def list_presets() -> list[AlgoPreset]:
    """返回所有内置模板列表 (用于前端下拉 / AI 工具枚举)."""
    return list(_BUILTIN_PRESETS)


def get_preset(preset_id: str) -> AlgoPreset | None:
    return _PRESET_BY_ID.get(preset_id)


def preset_ids() -> list[str]:
    """返回所有 preset id 列表 (用于 AI 工具 schema enum)."""
    return [p.id for p in _BUILTIN_PRESETS]


def apply_preset(
    preset_id: str,
    *,
    symbol: str,
    side: str,
    total_qty: int,
    price_limit: float | None = None,
    notes: str = "",
    overrides: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """根据 preset_id + 必填三项生成 AlgoExecutor payload 字典.

    Parameters
    ----------
    preset_id : str
        模板 id (e.g. ``"gentle_buy_30m"``).
    symbol / side / total_qty
        每次下单都不同, 模板不承载.
    price_limit : float | None
        每片固定限价; 不传时按最新价限价委托（无有效行情的片跳过, 见
        ``algo_nt._resolve_price``）.
    notes : str
        备注; 自动追加 ``[preset:xxx]`` 前缀供审计追溯.
    overrides : dict | None
        覆盖模板默认 ``slices`` / ``duration_sec`` / ``display_qty``.
        ``algo_type`` sealed, 不可覆盖.

    Returns
    -------
    dict
        与 ``AlgoExecutor._build_order`` 接受的 ``algo`` 字典格式一致,
        可直接发 ``CMD_ALGO_START``.

    Raises
    ------
    KeyError
        ``preset_id`` 未知.
    ValueError
        ``side`` 非法或 ``total_qty`` ≤ 0.
    """
    preset = get_preset(preset_id)
    if preset is None:
        raise KeyError(f"unknown algo preset: {preset_id!r}")
    side_u = side.upper()
    if side_u not in ("BUY", "SELL"):
        raise ValueError(f"side must be BUY or SELL, got {side!r}")
    total = int(total_qty)
    if total <= 0:
        raise ValueError(f"total_qty must be > 0, got {total}")

    overrides = overrides or {}
    slices = int(overrides.get("slices", preset.slices))
    duration_sec = int(overrides.get("duration_sec", preset.duration_sec))
    display_qty = int(overrides.get("display_qty", preset.display_qty))

    note_prefix = f"[preset:{preset.id}]"
    combined = f"{note_prefix} {notes}".strip() if notes else note_prefix

    payload: dict[str, Any] = {
        "type": preset.algo_type,
        "symbol": symbol.strip().upper(),
        "side": side_u,
        "total_qty": total,
        "slices": max(2, slices),
        "duration_sec": max(60, duration_sec),
        "display_qty": max(100, display_qty),
        "notes": combined[:200],
    }
    if price_limit is not None:
        # G6-4 (执行域审计 2026-09-15): price_limit 有限性/正数校验 —— Web 与 AI
        # 两入口已挡, RemoteStrategy.execute_algo → apply_preset 是声明过的第三
        # 入口, NaN/负值放行至算法会整单静默零执行（跳片 + 无终态）。单源收口。
        try:
            _pl = float(price_limit)
        except (TypeError, ValueError) as e:
            raise ValueError(f"price_limit 非法: {price_limit!r}") from e
        if not math.isfinite(_pl) or _pl <= 0:
            raise ValueError(f"price_limit 必须为正有限数值, got {price_limit!r}")
        payload["price_limit"] = _pl
    return payload


__all__ = [
    "AlgoPreset",
    "AlgoType",
    "apply_preset",
    "get_preset",
    "list_presets",
    "preset_ids",
]
