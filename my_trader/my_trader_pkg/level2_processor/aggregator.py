"""Level2 十档 → 五档不可逆聚合引擎

合规底线
--------
1. 每个聚合区间至少包含 2 个原始档 (K >= 2)
2. 聚合一经执行即不可逆——给定聚合结果，存在无限多种原始十档组合
3. 聚合粒度设计为 5 档 (2+2+2+2+2)，确保信息损失足够大

聚合算法
--------
相邻两档合并为一个区间：
  Tier 1: Level 1+2  →  (成交价加权均价, 总委托量, 价格跨度)
  Tier 2: Level 3+4  →  ...
  Tier 3: Level 5+6
  Tier 4: Level 7+8
  Tier 5: Level 9+10

不可逆性
--------
给定 Tier1 = (12.44, 80万)，无法确定:
  Level1=12.45/50万 + Level2=12.43/30万，还是
  Level1=12.46/10万 + Level2=12.42/70万，还是
  其他任意满足 VWAP=12.44 和 total=80万 的组合
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field


def _get_l2_group_size() -> int:
    """延迟求值: 从 ConfigManager 读 market_data.l2_aggregation_group_size.

    架构收敛 (2026-07-15): 原模块级 ``_L2_GROUP_SIZE`` 在 import 期直读
    ``os.environ`` 冻结, 导致 yaml ``market_data.l2_aggregation_group_size`` 与
    ``cfg.set(...)`` runtime override 双双失效. 改为函数内延迟求值, 运行时
    ConfigManager 已就绪.

    ⚠️ 禁止用 ``env_utils.env_int``: ``_resolve_key("MT_MARKET_DATA_L2_AGGREGATION_GROUP_SIZE")``
    返回 ``market.l2.aggregation_group_size`` (前缀映射 "l2"→"market.l2"),
    与 schema key ``market_data.l2_aggregation_group_size`` 不一致, 会读到错误 key.
    必须直接 ``cfg.get_int("market_data.l2_aggregation_group_size", 2)``.

    schema: configs/schema.py:197 (INT, 默认 2, env MT_MARKET_DATA_L2_AGGREGATION_GROUP_SIZE, yaml engine.yaml).
    """
    from my_trader_pkg.configs import get_config

    val = get_config().get_int("market_data.l2_aggregation_group_size", 2)
    if val < 2:
        return 2
    return val


# M-11：此 aggregator.py 仅做 L2 十档→五档聚合，使用 time.time_ns 直接落盘 timestamp_ns。


@dataclass
class AggregatedTier:
    """一个聚合区间"""

    mid_price: float = 0.0
    agg_vol: float = 0.0
    price_span: float = 0.0
    level_range: str = ""


@dataclass
class Level2AggregatedDepth:
    """5 档聚合深度数据"""

    instrument_id: str = ""
    bid_tiers: list[AggregatedTier] = field(default_factory=list)
    ask_tiers: list[AggregatedTier] = field(default_factory=list)
    obi_fast: float = 0.0
    bid_wall_tier: int = 0
    ask_wall_tier: int = 0
    ts_event: int = 0
    timestamp_ns: int = 0

    def to_dict(self) -> dict:
        return {
            "instrument_id": self.instrument_id,
            "bid_tiers": [t.__dict__ for t in self.bid_tiers],
            "ask_tiers": [t.__dict__ for t in self.ask_tiers],
            "obi_fast": self.obi_fast,
            "bid_wall_tier": self.bid_wall_tier,
            "ask_wall_tier": self.ask_wall_tier,
            "ts_event": self.ts_event,
            "timestamp_ns": self.timestamp_ns,
        }


def _aggregate_one_side(
    prices: list[float],
    sizes: list[float],
    group_size: int = 0,
) -> tuple[list[AggregatedTier], int]:
    # D-2′: 哨兵阈值 < 1 (原 < 2) —— 0=未指定取配置 K; 显式 1 是 L1 直通的
    # 合法分组值 (aggregate_10_to_5 档数自适应传入), 不得被覆盖回 K≥2。
    if group_size < 1:
        group_size = _get_l2_group_size()
    tiers: list[AggregatedTier] = []
    max_vol = 0.0
    wall_tier = 0

    for grp_idx in range(0, len(prices), group_size):
        grp_p = prices[grp_idx : grp_idx + group_size]
        grp_s = sizes[grp_idx : grp_idx + group_size]

        valid_pairs = [(p, s) for p, s in zip(grp_p, grp_s, strict=False) if p > 0 and s >= 0]
        level_range = f"{grp_idx + 1}-{min(grp_idx + group_size, len(prices))}"

        if not valid_pairs:
            tiers.append(
                AggregatedTier(
                    mid_price=grp_p[0] if grp_p else 0.0,
                    agg_vol=0.0,
                    price_span=0.0,
                    level_range=level_range,
                )
            )
            continue

        total_vol = sum(s for _, s in valid_pairs)
        if total_vol > 0:
            vwap = round(sum(p * s for p, s in valid_pairs) / total_vol, 4)
        else:
            vwap = round(sum(p for p, _ in valid_pairs) / len(valid_pairs), 4)

        all_p = [p for p, _ in valid_pairs]
        price_span = round(max(all_p) - min(all_p), 4) if all_p else 0.0

        tiers.append(
            AggregatedTier(
                mid_price=vwap,
                agg_vol=round(total_vol, 2),
                price_span=price_span,
                level_range=level_range,
            )
        )

        if total_vol > max_vol:
            max_vol = total_vol
            wall_tier = len(tiers)

    return tiers, wall_tier


def aggregate_10_to_5(
    instrument_id: str,
    bid_prices: list[float],
    bid_sizes: list[float],
    ask_prices: list[float],
    ask_sizes: list[float],
    ts_event: int = 0,
    group_size: int = 0,
    fast_levels: int = 2,
) -> Level2AggregatedDepth:
    # D-2′ (2026-09-05): 档数自适应 —— ≤5 档 (L1 五档) 直通 tier "1-1".."5-5",
    # 前端 Level2Panel.isL1Passthrough 自动切 "L1 盘口" 形态; ≥6 档才走 L2
    # 聚合分组 (group_size ≥2)。旧形态 (5 档也被 K=2 聚成 3 tier) 相比,
    # 前端从"聚合 3 档"变"L1 直通 5 档", 信息只增不减。
    if group_size < 2:
        _n_levels = max(len(bid_prices), len(ask_prices))
        group_size = 1 if _n_levels <= 5 else _get_l2_group_size()
    bid_tiers, bid_wall_tier = _aggregate_one_side(bid_prices, bid_sizes, group_size)
    ask_tiers, ask_wall_tier = _aggregate_one_side(ask_prices, ask_sizes, group_size)

    fast_bid = sum(s for s in bid_sizes[:fast_levels] if s > 0)
    fast_ask = sum(s for s in ask_sizes[:fast_levels] if s > 0)
    total_fast = fast_bid + fast_ask
    obi_fast = round((fast_bid - fast_ask) / total_fast, 6) if total_fast > 0 else 0.0

    return Level2AggregatedDepth(
        instrument_id=instrument_id,
        bid_tiers=bid_tiers,
        ask_tiers=ask_tiers,
        obi_fast=obi_fast,
        bid_wall_tier=bid_wall_tier,
        ask_wall_tier=ask_wall_tier,
        ts_event=ts_event,
        timestamp_ns=time.time_ns(),
    )
