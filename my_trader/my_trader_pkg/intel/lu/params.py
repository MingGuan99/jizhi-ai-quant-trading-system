"""打板泳道参数快照（唯一权威 ``configs/lu_params.toml``；SPEC 20261218 §5.1、§5.7~§5.9）.

缺文件、缺段、类型不符一律抛 ``LuParamsError``（fail-closed），不在代码里藏第二份默认值：
dataclass 上的默认值只服务纯函数单测，批入口必须经 ``load_lu_params``。
"""

from __future__ import annotations

import math
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.lu.height import HeightThresholds
from my_trader_pkg.intel.lu.ladder import UniverseRules
from my_trader_pkg.intel.lu.outcomes import SettleParams

# <my_trader>/configs/lu_params.toml（与 bc_params 同款路径惯例）
DEFAULT_PARAMS_PATH = Path(__file__).resolve().parents[3] / "configs" / "lu_params.toml"


class LuParamsError(ValueError):
    """参数文件缺失或非法：批入口据此整批拒跑，不落任何结论。"""


@dataclass(frozen=True)
class LuParams:
    universe: UniverseRules
    height: HeightThresholds
    settle_by_tier: dict[int, SettleParams]
    observation_min_days: int


def _section(payload: dict[str, Any], name: str) -> dict[str, Any]:
    value = payload.get(name)
    if not isinstance(value, dict):
        raise LuParamsError(f"lu_params 缺少 [{name}] 段")
    return value


def _int(section: dict[str, Any], key: str) -> int:
    value = section.get(key)
    if type(value) is not int or value <= 0:
        raise LuParamsError(f"lu_params.{key} 须为正整数: {value!r}")
    return value


def _ratio(section: dict[str, Any], key: str) -> float:
    value = section.get(key)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise LuParamsError(f"lu_params.{key} 须为数值: {value!r}")
    number = float(value)
    if not math.isfinite(number) or not 0.0 <= number < 1.0:
        raise LuParamsError(f"lu_params.{key} 须在 [0, 1) 内: {value!r}")
    return number


def _bool(section: dict[str, Any], key: str) -> bool:
    value = section.get(key)
    if not isinstance(value, bool):
        raise LuParamsError(f"lu_params.{key} 须为布尔: {value!r}")
    return value


def parse_lu_params(payload: dict[str, Any]) -> LuParams:
    lane = _section(payload, "lane")
    universe = _section(payload, "universe")
    height = _section(payload, "height")
    paper = _section(payload, "paper")
    rules = UniverseRules(
        ipo_min_trading_days=_int(universe, "ipo_min_trading_days"),
        ipo_recent_max_trading_days=_int(universe, "ipo_recent_max_trading_days"),
        exclude_bse=_bool(universe, "exclude_bse"),
        exclude_st=_bool(universe, "exclude_st"),
    )
    if rules.ipo_recent_max_trading_days < rules.ipo_min_trading_days:
        raise LuParamsError("ipo_recent_max_trading_days 不得小于 ipo_min_trading_days")
    thresholds = HeightThresholds(
        runup_days=_int(height, "runup_days"),
        runup_cap=_ratio(height, "runup_cap"),
        near_high_days=_int(height, "near_high_days"),
        near_high_min_distance=_ratio(height, "near_high_min_distance"),
        low_days=_int(height, "low_days"),
        low_drawdown=_ratio(height, "low_drawdown"),
    )
    settle = {
        tier: SettleParams(
            quote_cap=_ratio(paper, "quote_cap"),
            low_hang_k=_ratio(paper, f"low_hang_k_b{tier}"),
            cost=_ratio(paper, "cost"),
            hold_max=_int(paper, "hold_max"),
            strict_fill_ratio=_ratio(paper, "strict_fill_ratio"),
        )
        for tier in (1, 2, 3)
    }
    return LuParams(
        universe=rules,
        height=thresholds,
        settle_by_tier=settle,
        observation_min_days=_int(lane, "observation_min_days"),
    )


def load_lu_params(path: Path | str | None = None) -> LuParams:
    target = Path(path) if path is not None else DEFAULT_PARAMS_PATH
    try:
        with target.open("rb") as fh:
            payload = tomllib.load(fh)
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise LuParamsError(f"lu_params 读取失败: {target}: {exc}") from exc
    return parse_lu_params(payload)


__all__ = ["DEFAULT_PARAMS_PATH", "LuParams", "LuParamsError", "load_lu_params", "parse_lu_params"]
