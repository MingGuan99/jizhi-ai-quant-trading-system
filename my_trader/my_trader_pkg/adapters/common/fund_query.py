"""资金查询接口抽象层（接口定义 + 生产实现 + Mock 实现）

资金查询接口已对接华鑫柜台 ``query_trading_account_sync``，
由 ``HuaxinFundQueryProvider`` 实现并通过 ``try_create()`` 工厂激活.
同时保留 ``MockFundQueryProvider`` 用于单测和回测场景.

接口设计参照华鑫极速柜台常见资金字段：
  - 可用资金 (available_fund / enable_balance)
  - 总资产   (total_asset)
  - 冻结资金 (frozen_fund / pre_balance)
  - 持仓列表 (position_list)
  - 市值     (market_value)
  - 累计盈亏 (total_pnl)

使用示例::

    from my_trader_pkg.adapters.common.fund_query import MockFundQueryProvider

    provider = MockFundQueryProvider(available_fund=1_000_000.0)
    balance = provider.query_fund_balance()
    print(balance.available_fund)  # 1000000.0
"""

from __future__ import annotations

import abc
import logging
import math
import threading
from dataclasses import dataclass
from typing import Any

from my_trader_pkg.common.clock import clock

logger = logging.getLogger(__name__)


def _safe_fund_float(record: Any, key: str, default: float = 0.0) -> float:
    """脏字段隔离 (入站边界审计 P2-#8, 2026-08-16).

    柜台记录字段转 float; 非数值/非有限/负值一律归 default —— 修前该转换
    裸露在 try 之外, 脏字段 ValueError 直接抛给上层调用方
    (NAV/EOD/Web 全链路失败)。本模块被 xtquant 通道顶层无条件 import
    (channel_boundary §2.1 共享层), 仅隔离脏数据、不动合法数据语义。
    负值拦截 (审计跟进 F-004): 资金字段 (可用/冻结/额度) 协议语义非负,
    负值即柜台 bug 帧, 与 xttrader 侧 P2-7 的 v<0 拒收口径对齐,
    归 default + warning 观测, 不得穿透 NAV。
    """
    try:
        f = float(record.get(key, default))
    except (TypeError, ValueError):
        logger.warning("huaxin fund_query 资金字段 %s 非数值, 归默认值 %s", key, default)
        return default
    if not math.isfinite(f) or f < 0:
        logger.warning("huaxin fund_query 资金字段 %s 非有限/负值, 归默认值 %s", key, default)
        return default
    return f


from my_trader_pkg.configs import get_config

from my_trader_pkg.adapters.common.constants import MARKET_ID_TO_SUFFIX
from my_trader_pkg.adapters.common.funds_caliber import FundsSnapshot, balance_to_snapshot

# ─────────────────────────────────────────────────────────────────────
# 数据模型
# ─────────────────────────────────────────────────────────────────────


@dataclass
class HuaxinFundBalance:
    """账户资金余额快照.

    对应华鑫柜台资金查询返回的核心字段.
    所有金额单位为 CNY（元）.
    """

    available_fund: float = 0.0
    """可用资金（enable_balance / 可撤单立即再用的资金）."""

    total_asset: float = 0.0
    """总资产 = 可用资金 + 持仓市值 + 冻结资金.

    华鑫柜台 UsefulMoney (可用资金) 仅指现金余额，不含持仓市值。
    公式: total_asset = useful_money + market_value + frozen_cash

    DQ-XTA-5 (跨通道口径登记, 2026-08-19): 华鑫 total_asset 为本地拼装
    (useful_money+market_value+frozen_cash), xtquant 为柜台直取 —— 同名异义,
    消费方按通道取用时须查口径权威表 (docs/资金口径权威表_20260819.md)。
    验证: total_cash = useful_money + frozen_cash 应约等于 pre_deposit ± 当日盈亏
    """

    frozen_fund: float = 0.0
    """冻结资金（已挂单未成交占用的资金 / pre_balance）."""

    fetch_balance: float = 0.0
    """可提现余额（T+1 交收后实际可取金额，≤ available_fund）."""

    market_value: float = 0.0
    """持仓总市值（∑ 持仓数量 × 最新价）."""

    total_pnl: float = 0.0
    """累计盈亏（含已实现 + 未实现）."""

    timestamp: int = 0
    """查询时间戳（纳秒）."""

    account_id: str = ""
    """关联账户 ID（对应 accounts.py 中的 account_id）."""

    def to_dict(self) -> dict[str, Any]:
        return {
            "available_fund": self.available_fund,
            "total_asset": self.total_asset,
            "frozen_fund": self.frozen_fund,
            "fetch_balance": self.fetch_balance,
            "market_value": self.market_value,
            "total_pnl": self.total_pnl,
            "timestamp": self.timestamp,
            "account_id": self.account_id,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> HuaxinFundBalance:
        return cls(
            available_fund=float(data.get("available_fund", 0.0)),
            total_asset=float(data.get("total_asset", 0.0)),
            frozen_fund=float(data.get("frozen_fund", 0.0)),
            fetch_balance=float(data.get("fetch_balance", 0.0)),
            market_value=float(data.get("market_value", 0.0)),
            total_pnl=float(data.get("total_pnl", 0.0)),
            timestamp=int(data.get("timestamp", 0)),
            account_id=str(data.get("account_id", "")),
        )


@dataclass
class HuaxinFundPosition:
    """单条持仓明细.

    对应华鑫柜台持仓查询返回的单条记录.
    金额单位均为 CNY，数量单位为股.
    """

    instrument_id: str = ""
    """标的代码（如 "000001.SZ"）."""

    instrument_name: str = ""
    """标的名称（如 "平安银行"）."""

    direction: str = "LONG"
    """持仓方向：LONG（多头）/ SHORT（空头，A 股暂不支持融券则为 LONG）."""

    quantity: int = 0
    """持仓数量（股）."""

    available_quantity: int = 0
    """可卖数量（股）= 总持仓 - 冻结持仓."""

    avg_cost: float = 0.0
    """持仓均价（成本价）."""

    last_price: float = 0.0
    """最新价."""

    market_value: float = 0.0
    """市值 = 数量 × 最新价."""

    unrealized_pnl: float = 0.0
    """未实现盈亏 = (最新价 - 成本价) × 数量."""

    realized_pnl: float = 0.0
    """已实现盈亏（历史累计）."""

    timestamp: int = 0
    """查询时间戳（纳秒）."""

    def to_dict(self) -> dict[str, Any]:
        return {
            "instrument_id": self.instrument_id,
            "instrument_name": self.instrument_name,
            "direction": self.direction,
            "quantity": self.quantity,
            "available_quantity": self.available_quantity,
            "avg_cost": self.avg_cost,
            "last_price": self.last_price,
            "market_value": self.market_value,
            "unrealized_pnl": self.unrealized_pnl,
            "realized_pnl": self.realized_pnl,
            "timestamp": self.timestamp,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> HuaxinFundPosition:
        return cls(
            instrument_id=str(data.get("instrument_id", "")),
            instrument_name=str(data.get("instrument_name", "")),
            direction=str(data.get("direction", "LONG")),
            quantity=int(data.get("quantity", 0)),
            available_quantity=int(data.get("available_quantity", 0)),
            avg_cost=float(data.get("avg_cost", 0.0)),
            last_price=float(data.get("last_price", 0.0)),
            market_value=float(data.get("market_value", 0.0)),
            unrealized_pnl=float(data.get("unrealized_pnl", 0.0)),
            realized_pnl=float(data.get("realized_pnl", 0.0)),
            timestamp=int(data.get("timestamp", 0)),
        )


@dataclass
class HuaxinAccountAsset:
    """账户资产总览（汇总级别）.

    相比 HuaxinFundBalance 增加了风险指标（风险度、维持担保比例等），
    用于风控和 Web 仪表板展示.
    """

    total_asset: float = 0.0
    """总资产."""

    net_asset: float = 0.0
    """净资产（总资产 - 总负债）."""

    available_fund: float = 0.0
    """可用资金."""

    frozen_fund: float = 0.0
    """冻结资金."""

    market_value: float = 0.0
    """持仓总市值."""

    total_debt: float = 0.0
    """总负债（融资金额，A 股现货账户为 0）."""

    risk_ratio: float = 0.0
    """风险度（总负债 / 总资产 × 100，现货账户为 0）."""

    maintenance_ratio: float | None = None
    """维持担保比例（总资产 / 总负债）。``None`` = 无负债/不适用（现货账户）。

    B-D3 统一（2026-09-22 按甲类裁决执行）：三通道统一 ``float | None``——有负债时
    为有限比率，无负债时 ``None``（取代旧 Mock/华鑫 ``+inf`` 与 xtquant ``0.0`` 的
    跨通道分裂）；``to_dict`` 对非有限值兜底归一为 ``None``，序列化方不再可能拿到
    非法 JSON（``json.dumps(inf)`` 产 ``Infinity``、orjson 直接 TypeError）。"""

    total_pnl: float = 0.0
    """累计盈亏."""

    daily_pnl: float = 0.0
    """当日盈亏."""

    timestamp: int = 0
    """查询时间戳（纳秒）."""

    account_id: str = ""

    def to_dict(self) -> dict[str, Any]:
        maintenance = self.maintenance_ratio
        if maintenance is not None and not math.isfinite(maintenance):
            maintenance = None
        return {
            "total_asset": self.total_asset,
            "net_asset": self.net_asset,
            "available_fund": self.available_fund,
            "frozen_fund": self.frozen_fund,
            "market_value": self.market_value,
            "total_debt": self.total_debt,
            "risk_ratio": self.risk_ratio,
            "maintenance_ratio": maintenance,
            "total_pnl": self.total_pnl,
            "daily_pnl": self.daily_pnl,
            "timestamp": self.timestamp,
            "account_id": self.account_id,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> HuaxinAccountAsset:
        return cls(
            total_asset=float(data.get("total_asset", 0.0)),
            net_asset=float(data.get("net_asset", 0.0)),
            available_fund=float(data.get("available_fund", 0.0)),
            frozen_fund=float(data.get("frozen_fund", 0.0)),
            market_value=float(data.get("market_value", 0.0)),
            total_debt=float(data.get("total_debt", 0.0)),
            risk_ratio=float(data.get("risk_ratio", 0.0)),
            # B-D3: None（无负债/不适用）原样保留；兼容旧序列化里的非有限/0.0-不适用值
            maintenance_ratio=(mr if (mr := data.get("maintenance_ratio")) is None else float(mr)),
            total_pnl=float(data.get("total_pnl", 0.0)),
            daily_pnl=float(data.get("daily_pnl", 0.0)),
            timestamp=int(data.get("timestamp", 0)),
            account_id=str(data.get("account_id", "")),
        )


# ─────────────────────────────────────────────────────────────────────
# 抽象接口
# ─────────────────────────────────────────────────────────────────────


class FundQueryProvider(abc.ABC):
    """资金查询提供者抽象接口.

    定义统一的资金/资产/持仓查询契约.所有上层模块
    （FundsTransferManager / ReverseRepoManager / EOD Reconciliation /
    Web Monitor）依赖此接口而非具体实现.

    子类实现要求：
      - 所有方法必须是同步的（华鑫柜台 API 为同步模型）.
      - 若底层数据不可用，返回默认值数据对象（含 status 字段），
        不抛异常（优雅降级）.
      - 多账户支持：``account_id`` 参数为空时查询默认活跃账户.
    """

    @abc.abstractmethod
    def query_fund_balance(self, account_id: str = "") -> HuaxinFundBalance:
        """查询账户资金余额.

        Returns
        -------
        HuaxinFundBalance
            资金余额快照.不可用时返回字段全 0 的默认对象，
            调用方应检查 ``timestamp`` 是否为 0.
        """

    @abc.abstractmethod
    def query_position_list(self, account_id: str = "") -> list[HuaxinFundPosition]:
        """查询持仓明细列表.

        Returns
        -------
        list[HuaxinFundPosition]
            持仓列表，无持仓时返回空列表.
        """

    @abc.abstractmethod
    def query_account_asset(self, account_id: str = "") -> HuaxinAccountAsset:
        """查询账户资产总览（含风险指标）.

        Returns
        -------
        HuaxinAccountAsset
            资产总览快照.不可用时返回字段全 0 的默认对象.
        """

    def query_available_fund(self, account_id: str = "") -> float:
        """便捷方法：直接返回可用资金数值.

        默认实现委托 ``query_fund_balance().available_fund``.
        子类可覆盖以优化（如直接取本地缓存）.
        """
        return self.query_fund_balance(account_id).available_fund

    def query_canonical(self, account_id: str = "") -> FundsSnapshot:
        """canonical 资金快照（funds_caliber 语义权威，2026-08-19 口径权威化）.

        默认实现把 ``query_fund_balance`` 结果翻译为 :class:`FundsSnapshot`；
        通道实现应覆盖以登记派生字段/可取口径/当日盈亏的通道差异
        （华鑫 total_asset 系本地拼装恒派生；xtquant withdrawable 柜台未提供）。
        无数据（timestamp<=0）时返回 ``as_of_ns=0`` 空快照。
        """
        balance = self.query_fund_balance(account_id)
        if getattr(balance, "timestamp", 0) <= 0:
            return FundsSnapshot(account_id=account_id or getattr(balance, "account_id", ""))
        return balance_to_snapshot(balance)

    @property
    def is_available(self) -> bool:
        """当前实现是否可用（连接正常、API 就绪）.

        Mock 实现始终返回 True；真实实现应基于连接状态判断.
        """
        return True


# ─────────────────────────────────────────────────────────────────────
# Mock 实现（开发/测试用）
# ─────────────────────────────────────────────────────────────────────


class MockFundQueryProvider(FundQueryProvider):
    """Mock 资金查询提供者.

    用于开发、测试和演示环境.通过构造函数注入预设数据，
    完全模拟真实柜台返回的字段结构.

    特性：
      - 所有查询为同步、零延迟
      - 数据完全由构造参数控制，确定性可复现
      - 支持动态更新数据（用于测试异常场景）
      - 自动填充合理的衍生字段值

    使用示例::

        provider = MockFundQueryProvider(
            available_fund=500_000.0,
            frozen_fund=50_000.0,
            market_value=250_000.0,
            positions=[
                {"instrument_id": "000001.SZ", "quantity": 10000, "avg_cost": 12.50},
            ],
        )
        balance = provider.query_fund_balance()
        positions = provider.query_position_list()
    """

    def __init__(
        self,
        available_fund: float = 1_000_000.0,
        frozen_fund: float = 0.0,
        fetch_balance: float | None = None,
        market_value: float = 0.0,
        total_pnl: float = 0.0,
        positions: list[dict[str, Any]] | None = None,
        total_debt: float = 0.0,
        daily_pnl: float = 0.0,
        account_id: str = "default",
        available: bool = True,
    ) -> None:
        # DQ-XTA-6 (2026-08-19 用户裁决实施): available=False 形态供生产护栏使用
        # (is_available=False → PA 穿透被阻断, 不供给假余额); 测试默认 True 语义不变.
        self._available = bool(available)
        self._available_fund = float(available_fund)
        self._frozen_fund = float(frozen_fund)
        self._fetch_balance = (
            float(fetch_balance) if fetch_balance is not None else self._available_fund
        )
        self._market_value = float(market_value)
        self._total_pnl = float(total_pnl)
        self._total_debt = float(total_debt)
        self._daily_pnl = float(daily_pnl)
        self._account_id = account_id

        if positions is None:
            self._positions: list[dict[str, Any]] = []
        else:
            self._positions = list(positions)

        logger.info(
            "MockFundQueryProvider 已就绪 | available_fund=%.2f market_value=%.2f "
            "positions=%d account_id=%s",
            self._available_fund,
            self._market_value,
            len(self._positions),
            self._account_id,
        )

    def update_fund(
        self,
        available_fund: float | None = None,
        frozen_fund: float | None = None,
        fetch_balance: float | None = None,
        market_value: float | None = None,
        total_pnl: float | None = None,
        daily_pnl: float | None = None,
    ) -> None:
        """动态更新资金数据（用于测试异常场景和模拟盘中变化）.

        所有参数为可选，仅更新传入的非 None 字段.
        """
        if available_fund is not None:
            self._available_fund = float(available_fund)
        if frozen_fund is not None:
            self._frozen_fund = float(frozen_fund)
        if fetch_balance is not None:
            self._fetch_balance = float(fetch_balance)
        if market_value is not None:
            self._market_value = float(market_value)
        if total_pnl is not None:
            self._total_pnl = float(total_pnl)
        if daily_pnl is not None:
            self._daily_pnl = float(daily_pnl)

    def set_positions(self, positions: list[dict[str, Any]]) -> None:
        """替换全部持仓数据."""
        self._positions = list(positions)

    def add_position(self, position: dict[str, Any]) -> None:
        """追加一条持仓."""
        self._positions.append(dict(position))

    def clear_positions(self) -> None:
        """清空全部持仓."""
        self._positions.clear()

    @property
    def is_available(self) -> bool:
        return self._available

    def query_fund_balance(self, account_id: str = "") -> HuaxinFundBalance:
        ts = clock.wall_ns()
        total_asset = self._available_fund + self._market_value + self._frozen_fund
        return HuaxinFundBalance(
            available_fund=self._available_fund,
            total_asset=total_asset,
            frozen_fund=self._frozen_fund,
            fetch_balance=self._fetch_balance,
            market_value=self._market_value,
            total_pnl=self._total_pnl,
            timestamp=ts,
            account_id=account_id or self._account_id,
        )

    def query_position_list(self, account_id: str = "") -> list[HuaxinFundPosition]:
        ts = clock.wall_ns()
        result: list[HuaxinFundPosition] = []
        for pos_data in self._positions:
            qty = int(pos_data.get("quantity", 0))
            frozen = int(pos_data.get("frozen_quantity", 0))
            available_qty = qty - frozen
            avg_cost = float(pos_data.get("avg_cost", 0.0))
            last_price = float(pos_data.get("last_price", avg_cost))
            mkt_val = qty * last_price
            unrealized = (last_price - avg_cost) * qty if avg_cost > 0 else 0.0

            result.append(
                HuaxinFundPosition(
                    instrument_id=str(pos_data.get("instrument_id", "")),
                    instrument_name=str(pos_data.get("instrument_name", "")),
                    direction=str(pos_data.get("direction", "LONG")),
                    quantity=qty,
                    available_quantity=max(available_qty, 0),
                    avg_cost=avg_cost,
                    last_price=last_price,
                    market_value=mkt_val,
                    unrealized_pnl=unrealized,
                    realized_pnl=float(pos_data.get("realized_pnl", 0.0)),
                    timestamp=ts,
                )
            )
        return result

    def query_account_asset(self, account_id: str = "") -> HuaxinAccountAsset:
        ts = clock.wall_ns()
        total_asset = self._available_fund + self._market_value + self._frozen_fund
        net_asset = total_asset - self._total_debt

        if self._total_debt > 0:
            risk_ratio = (self._total_debt / total_asset * 100.0) if total_asset > 0 else 100.0
            maintenance_ratio: float | None = total_asset / self._total_debt
        else:
            risk_ratio = 0.0
            maintenance_ratio = None

        return HuaxinAccountAsset(
            total_asset=total_asset,
            net_asset=net_asset,
            available_fund=self._available_fund,
            frozen_fund=self._frozen_fund,
            market_value=self._market_value,
            total_debt=self._total_debt,
            risk_ratio=risk_ratio,
            maintenance_ratio=maintenance_ratio,
            total_pnl=self._total_pnl,
            daily_pnl=self._daily_pnl,
            timestamp=ts,
            account_id=account_id or self._account_id,
        )


# ─────────────────────────────────────────────────────────────────────
# HuaxinFundQueryProvider — 真实柜台实现
# ─────────────────────────────────────────────────────────────────────


class HuaxinFundQueryProvider(FundQueryProvider):
    """华鑫柜台资金查询真实实现.

    通过执行客户端（``HuaxinExecutionClient``）调用华鑫交易 API：
    ``ReqQryTradingAccount`` 获取资金余额，
    ``ReqQryPosition`` 获取持仓列表.

    三个核心方法均为同步调用，底层通过 ``asyncio.run()``
    或 ``run_coroutine_threadsafe`` 桥接异步回调模型.

    Parameters
    ----------
    execution_client : HuaxinExecutionClient
        华鑫交易执行客户端实例，需已完成 ``attach_trader_client``.
    account_id : str
        默认账户 ID（资金账户号），为空时使用 execution_client 的默认账户.

    Example::

        provider = HuaxinFundQueryProvider(execution_client=exec_client)
        provider.activate()  # 注册为全局单例
        balance = provider.query_fund_balance()
        positions = provider.query_position_list()
        asset = provider.query_account_asset()
    """

    def __init__(
        self,
        execution_client: Any | None = None,
        account_id: str = "",
    ) -> None:
        self._client = execution_client
        self._account_id = account_id
        self._api_ready: bool = False

        if execution_client is not None:
            logger.info(
                "HuaxinFundQueryProvider 已创建（execution_client=%s, account_id=%s）",
                type(execution_client).__name__,
                account_id or "(default)",
            )
        else:
            logger.warning(
                "HuaxinFundQueryProvider 已创建但 execution_client 为空."
                "激活前所有查询将返回空数据（timestamp=0）."
            )

    @property
    def is_available(self) -> bool:
        return self._api_ready

    def activate(self) -> None:
        """激活真实资金查询.

        调用后将：
          1. 设置 ``_api_ready = True``
          2. 注册为全局 ``FundQueryProvider`` 单例
          3. 后续所有资金/持仓/资产查询走真实柜台
        """
        self._api_ready = True
        set_fund_query_provider(self)
        logger.info(
            "HuaxinFundQueryProvider 已激活：资金查询已接入华鑫柜台 (account_id=%s)",
            self._account_id or "(default)",
        )

    @staticmethod
    def try_activate(
        execution_client: Any = None,
        account_id: str = "",
    ) -> HuaxinFundQueryProvider | None:
        """按 ``execution.fund_query_enabled`` 配置决定是否一键激活.

        架构收敛 (2026-07-15): 原直读 ``MT_EXECUTION_FUND_QUERY_ENABLED`` env 绕过 ConfigManager,
        导致 ``cfg.set("execution.fund_query_enabled", False)`` runtime override 不生效.
        现走 ``ConfigManager.get_bool_live`` 单源 (schema key execution.fund_query_enabled,
        BOOL, 默认 True, env MT_EXECUTION_FUND_QUERY_ENABLED, 见 configs/schema.py:1669).

        当配置为 truthy 且 ``execution_client`` 非空时，创建 ``HuaxinFundQueryProvider``
        并调用 ``activate()``. 返回实例或 ``None``（未激活）.
        """
        if not get_config().get_bool_live("execution.fund_query_enabled", True):
            logger.debug("execution.fund_query_enabled=False → 跳过激活")
            return None
        if execution_client is None:
            logger.debug("execution_client 为空 → 跳过 HuaxinFundQueryProvider 激活")
            return None
        provider = HuaxinFundQueryProvider(
            execution_client=execution_client,
            account_id=account_id,
        )
        provider.activate()
        return provider

    def query_fund_balance(self, account_id: str = "") -> HuaxinFundBalance:
        # B2-C05b (2026-09-15): SDK 按 provider 绑定账户查询, 无按 account_id 查询能力
        # —— 请求账户与绑定账户不一致时如实告警并回退实际账户标签, 防「查默认账户、
        # 却把数据标成请求账户」的张冠李戴。
        if account_id and self._account_id and account_id != self._account_id:
            logger.warning(
                "query_fund_balance: 请求账户 %s 与绑定账户 %s 不一致，"
                "SDK 仅能查绑定账户；返回数据归属 %s（标签以实际数据源为准）",
                account_id,
                self._account_id,
                self._account_id,
            )
            account_id = ""
        if not self._api_ready or self._client is None:
            logger.warning(
                "query_fund_balance 返回空数据: HuaxinFundQueryProvider 未激活或 "
                "execution_client 为空.可用资金/总资产/冻结资金等字段均为默认值 0."
            )
            return HuaxinFundBalance(account_id=account_id or self._account_id)

        try:
            records = self._client.query_trading_account_sync(timeout=10.0)
        except Exception as e:
            logger.error("query_trading_account_sync 失败: %s", e, exc_info=True)
            return HuaxinFundBalance(account_id=account_id or self._account_id)

        if not records:
            logger.warning("query_trading_account_sync 返回空记录")
            return HuaxinFundBalance(account_id=account_id or self._account_id)

        acct = records[0]
        ts = clock.wall_ns()
        available_fund = _safe_fund_float(acct, "useful_money")
        frozen_fund = _safe_fund_float(acct, "frozen_cash")
        fetch_balance = _safe_fund_float(acct, "fetch_limit")
        pre_deposit = _safe_fund_float(acct, "pre_deposit")
        _ = _safe_fund_float(acct, "commission")

        positions = self.query_position_list()
        market_value = self._calc_market_value(positions)

        total_asset = available_fund + market_value + frozen_fund

        total_cash = available_fund + frozen_fund
        if pre_deposit > 0 and total_cash > 0:
            expected_max_cash = pre_deposit * 1.5
            if total_cash > expected_max_cash and market_value > 0:
                logger.warning(
                    "total_asset 交叉校验: total_cash(%.2f) 远大于 pre_deposit(%.2f)，"
                    "确认 UsefulMoney 不含持仓市值后公式正确。"
                    "total_asset=%.2f = available(%.2f) + market_value(%.2f) + frozen(%.2f)",
                    total_cash,
                    pre_deposit,
                    total_asset,
                    available_fund,
                    market_value,
                    frozen_fund,
                )

        return HuaxinFundBalance(
            available_fund=available_fund,
            total_asset=total_asset,
            frozen_fund=frozen_fund,
            fetch_balance=fetch_balance,
            market_value=market_value,
            total_pnl=self._calc_total_pnl(positions),
            timestamp=ts,
            account_id=account_id or self._account_id or acct.get("account_id", ""),
        )

    def query_position_list(self, account_id: str = "") -> list[HuaxinFundPosition]:
        # B2-C05b (2026-09-15): 同 query_fund_balance —— 账户不一致时告警并回退实际账户。
        if account_id and self._account_id and account_id != self._account_id:
            logger.warning(
                "query_position_list: 请求账户 %s 与绑定账户 %s 不一致，"
                "SDK 仅能查绑定账户；返回数据归属 %s（标签以实际数据源为准）",
                account_id,
                self._account_id,
                self._account_id,
            )
            account_id = ""
        if not self._api_ready or self._client is None:
            logger.warning(
                "query_position_list 返回空列表: HuaxinFundQueryProvider 未激活或 "
                "execution_client 为空."
            )
            return []

        try:
            records = self._client.query_all_positions_sync(timeout=10.0)
        except Exception as e:
            logger.error("query_all_positions_sync 失败: %s", e, exc_info=True)
            return []

        if not records:
            return []

        ts = clock.wall_ns()
        result: list[HuaxinFundPosition] = []
        for pos in records:
            try:
                qty = int(pos.get("current_position", 0))
                available_qty = int(pos.get("available_position", 0))
                avg_cost = float(pos.get("open_pos_cost", 0.0))
            except (TypeError, ValueError):
                # 入站边界审计 P2-#8 (2026-08-16): 脏持仓记录逐条跳过,
                # 修前 ValueError 直接抛给上层调用方 (NAV/EOD/Web 全链路失败)。
                logger.warning("huaxin fund_query 脏持仓记录跳过: %r", pos)
                continue
            if not math.isfinite(avg_cost):
                avg_cost = 0.0
            instrument_id = self._make_instrument_id(
                pos.get("security_id", ""), pos.get("exchange_char", "")
            )
            # AC-03（本审计 2026-09-15）：open_pos_cost 是总成本，qty<0（融券空头）
            # 旧实现不除 |qty| → avg_cost 字段保留总成本原值（比真实每股成本大
            # |qty| 倍），to_dict()/Web 展示错值。
            # B-D6 裁决执行（2026-09-22，清账乙类#13 去门）：unrealized 不再
            # qty>0 门控——Mock 通道本就无门（现门属通道漂移非语义选择）；
            # qty<0 时 (last-avg)*qty 数学上自动为空头盈亏，EOD 对账读数随之
            # 与 Mock 口径对齐（空头不再恒 0）。
            if avg_cost > 0 and qty != 0:
                avg_cost = avg_cost / abs(qty)
            last_price = self._get_last_price(instrument_id, avg_cost)
            mkt_val = qty * last_price
            unrealized = (last_price - avg_cost) * qty if avg_cost > 0 and qty != 0 else 0.0

            result.append(
                HuaxinFundPosition(
                    instrument_id=instrument_id,
                    instrument_name=str(pos.get("security_name", "")),
                    # audit/GLM-5.1-20260614 P2 #10: 方向按持仓数量符号动态判定
                    # (A 股现货恒 LONG;两融 / 期货负持仓显示 SHORT,避免硬编码误标).
                    direction="SHORT" if qty < 0 else "LONG",
                    quantity=qty,
                    available_quantity=max(available_qty, 0),
                    avg_cost=avg_cost,
                    last_price=last_price,
                    market_value=mkt_val,
                    unrealized_pnl=unrealized,
                    realized_pnl=0.0,
                    timestamp=ts,
                )
            )
        return result

    def query_account_asset(self, account_id: str = "") -> HuaxinAccountAsset:
        balance = self.query_fund_balance(account_id)
        ts = balance.timestamp or clock.wall_ns()

        total_debt = 0.0
        net_asset = balance.total_asset - total_debt
        risk_ratio = 0.0
        maintenance_ratio: float | None = None  # B-D3: 现货无负债统一 None（原 +inf 分裂表示）

        return HuaxinAccountAsset(
            total_asset=balance.total_asset,
            net_asset=net_asset,
            available_fund=balance.available_fund,
            frozen_fund=balance.frozen_fund,
            market_value=balance.market_value,
            total_debt=total_debt,
            risk_ratio=risk_ratio,
            maintenance_ratio=maintenance_ratio,
            total_pnl=balance.total_pnl,
            daily_pnl=0.0,
            timestamp=ts,
            account_id=account_id or self._account_id or balance.account_id,
        )

    def query_available_fund(self, account_id: str = "") -> float:
        return self.query_fund_balance(account_id).available_fund

    def query_canonical(self, account_id: str = "") -> FundsSnapshot:
        """华鑫通道 canonical 快照（funds_caliber 语义权威）.

        华鑫 total_asset 系本地拼装 (available + mv + frozen, 见
        query_fund_balance)，恒标 derived；fetch_balance 为柜台直报可取
        (fetch_limit)，非现金冒充。
        """
        balance = self.query_fund_balance(account_id)
        if getattr(balance, "timestamp", 0) <= 0:
            return FundsSnapshot(account_id=account_id or self._account_id)
        return balance_to_snapshot(balance, derived=frozenset({"equity_total"}))

    def _calc_market_value(self, positions: list[HuaxinFundPosition] | None = None) -> float:
        if positions is None:
            positions = self.query_position_list()
        return sum(p.market_value for p in positions)

    def _calc_total_pnl(self, positions: list[HuaxinFundPosition] | None = None) -> float:
        if positions is None:
            positions = self.query_position_list()
        return sum(p.unrealized_pnl + p.realized_pnl for p in positions)

    @staticmethod
    def _make_instrument_id(security_id: str, exchange_char: str) -> str:
        if not security_id:
            return ""
        suffix = MARKET_ID_TO_SUFFIX.get(exchange_char, "SH")
        return f"{security_id}.{suffix}"

    def _get_last_price(self, instrument_id: str, avg_cost: float) -> float:
        if not instrument_id:
            return avg_cost
        try:
            from my_trader_pkg.market.market_data_view import get_market_data_view

            quote = get_market_data_view().get_rich_quote(instrument_id)
            if quote is not None:
                last = getattr(quote, "last_price", None) or getattr(quote, "last", None)
                if last is not None and float(last) > 0:
                    return float(last)
        except Exception:
            # audit/GLM-5.1-20260614 P2 #11: 至少记录降级日志,避免静默吞掉行情异常
            # (退化为 avg_cost 行为不变,仅补可观测性).
            logger.debug(
                "获取行情失败,last_price 退化为 avg_cost: instrument_id=%s",
                instrument_id,
                exc_info=True,
            )
        return avg_cost


# ─────────────────────────────────────────────────────────────────────
# 全局单例（按模式与 funds_transfer.py 一致）
# ─────────────────────────────────────────────────────────────────────

_provider: FundQueryProvider | None = None
_provider_lock = threading.Lock()


def get_fund_query_provider() -> FundQueryProvider:
    """获取全局资金查询提供者实例.

    若未显式注入，返回默认的 MockFundQueryProvider.
    生产环境中应在 engine 启动时注入真实实现.
    """
    global _provider
    with _provider_lock:
        if _provider is None:
            _provider = MockFundQueryProvider()
            logger.debug("未注入 FundQueryProvider，使用默认 MockFundQueryProvider")
        return _provider


def ensure_no_fake_default_provider() -> None:
    """DQ-XTA-6 (2026-08-19 用户裁决实施): 生产入口幂等护栏.

    若全局 provider 仍是惰性默认 Mock (available=True), 替换为不可用 Mock
    —— 堵住「无通道 provider 激活却吃假 100 万」的污染窗口 (XTA 实验实证:
    PA TTL 过期穿透把假余额写进资金槽)。通道 provider 激活时仍正常接管
    (set_fund_query_provider 覆盖); 本护栏只堵无通道窗口。测试不调用,
    默认 Mock 的测试语义不受影响。幂等: 已不可用/已是真实 provider 不动。
    """
    global _provider
    with _provider_lock:
        if _provider is None:
            _provider = MockFundQueryProvider(available=False)
            logger.warning(
                "DQ-XTA-6: 未注入通道 FundQueryProvider, 默认 Mock 置不可用 "
                "(is_available=False, 防假资金入 PA/NAV)"
            )
        elif isinstance(_provider, MockFundQueryProvider) and _provider.is_available:
            _provider = MockFundQueryProvider(available=False)
            logger.warning(
                "DQ-XTA-6: 全局 provider 为可用 Mock 且无通道接管, 置不可用 (防假资金入 PA/NAV)"
            )


def set_fund_query_provider(provider: FundQueryProvider) -> None:
    """注入全局资金查询提供者实例."""
    global _provider
    with _provider_lock:
        _provider = provider
    logger.info("FundQueryProvider 已注入: %s", type(provider).__name__)


__all__ = [
    "FundQueryProvider",
    "HuaxinAccountAsset",
    "HuaxinFundBalance",
    "HuaxinFundPosition",
    "HuaxinFundQueryProvider",
    "MockFundQueryProvider",
    "get_fund_query_provider",
    "set_fund_query_provider",
]
