"""Engine 级上下文 —— 承接 NT TradingNode + 所有自定义组件.

NautilusTrader 的 TradingNode 已管理: trader / portfolio / cache / msgbus / clock /
data_clients / exec_clients / strategies / actors.

本模块补充 TradingNode 不管理的自定义组件，提供统一的注入入口，
逐步替代代码库中 40+ 个模块级全局单例。

使用方式::

    from engine_context import EngineContext, set_engine_context, get_engine_context

    # engine_assembly.py: 唯一装配点
    ctx = EngineContext(
        node=node,
        fat_finger_guard=FatFingerGuard(),
        daily_loss_guard=DailyLossGuard(),
        ...
    )
    set_engine_context(ctx)

    # 任意模块: 从 ctx 获取（替代 get_xxx() 全局单例）
    ctx = get_engine_context()
    guard = ctx.fat_finger_guard

向后兼容
--------
模块迁移期间，旧 get_xxx() 函数会先检查 EngineContext 是否已设置：
    - 已设置 → 返回 ctx.xxx
    - 未设置 → 沿原有懒初始化路径（向后兼容测试/脚本）
"""

from __future__ import annotations

import logging
import threading
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from my_trader_pkg.adapters.common.circuit_breaker import CircuitBreaker
    from my_trader_pkg.risk.compliance_limits import ComplianceLimitManager
    from my_trader_pkg.configs.manager import ConfigManager
    from my_trader_pkg.risk.daily_loss_guard import DailyLossGuard
    from my_trader_pkg.risk.engine_position_guard import EnginePositionGuard
    from my_trader_pkg.risk.fat_finger_guard import FatFingerGuard
    from my_trader_pkg.ipc.engine_server import EngineIPCServer
    from my_trader_pkg.ipc.ipc_dispatcher import CommandDispatcher
    from my_trader_pkg.risk.liquidity_risk_monitor import LiquidityRiskMonitor
    from my_trader_pkg.market.market_data_view import MarketDataView
    from my_trader_pkg.risk.net_exposure_guard import NetExposureGuard
    from my_trader_pkg.position.portfolio_access import PortfolioAccess
    from my_trader_pkg.position.position_feed import PositionFeed
    from my_trader_pkg.risk.price_limit_tracker import PriceLimitTracker
    from my_trader_pkg.risk.restricted_list import RestrictedListManager
    from my_trader_pkg.risk.risk_rule_engine import RiskRuleEngine
    from my_trader_pkg.risk.sector_exposure_guard import SectorExposureGuard
    from my_trader_pkg.market.tick_diff_suppressor import EventBridge

logger = logging.getLogger(__name__)


# ── 全局 EngineContext 单例 ────────────────────────────────────

_ENGINE_CTX: EngineContext | None = None
_CTX_LOCK = threading.Lock()


def get_engine_context() -> EngineContext | None:
    return _ENGINE_CTX


def set_engine_context(ctx: EngineContext) -> None:
    global _ENGINE_CTX
    with _CTX_LOCK:
        _ENGINE_CTX = ctx
    logger.info("EngineContext 已设置")


def has_engine_context() -> bool:
    return _ENGINE_CTX is not None


def reset_engine_context() -> None:
    """重置全局 EngineContext 单例（仅供测试使用）."""
    global _ENGINE_CTX
    with _CTX_LOCK:
        _ENGINE_CTX = None
    logger.info("EngineContext 已重置")


# ── EngineContext ──────────────────────────────────────────────


@dataclass
class EngineContext:
    """Engine 级上下文容器.

    收纳所有自定义组件，统一注入到 ExecutionClient / IPC / Strategy 等.
    """

    # ── NT 核心（已由 TradingNode 管理，此处为引用）──
    # node 刻意保持 Any: nautilus_trader.live.node.TradingNode 为 NT Cython
    # 扩展, 不便在 TYPE_CHECKING 外导入, 故不作类型标注.
    node: Any = None

    # ── 风控守卫 ──
    fat_finger_guard: FatFingerGuard | None = None
    daily_loss_guard: DailyLossGuard | None = None
    engine_position_guard: EnginePositionGuard | None = None
    net_exposure_guard: NetExposureGuard | None = None
    sector_exposure_guard: SectorExposureGuard | None = None
    circuit_breaker: CircuitBreaker | None = None
    price_limit_tracker: PriceLimitTracker | None = None

    # ── 数据/持仓 ──
    position_feed: PositionFeed | None = None
    portfolio_access: PortfolioAccess | None = None
    market_data_view: MarketDataView | None = None

    # ── 合规/风控规则 ──
    compliance_manager: ComplianceLimitManager | None = None
    risk_rule_engine: RiskRuleEngine | None = None
    liquidity_monitor: LiquidityRiskMonitor | None = None
    restricted_list: RestrictedListManager | None = None

    # ── IPC ──
    ipc_server: EngineIPCServer | None = None
    bridge: EventBridge | None = None
    dispatcher: CommandDispatcher | None = None

    # ── 配置 ──
    config: ConfigManager | None = None
