"""合规限额管理模块 (Compliance Limit Manager).

集中管理所有合规限额（合同合规、监管合规），在事前拦截检查超限交易.

核心功能：
  - 多维度限额：单标的集中度、行业集中度、发行人集中度、
    流动性资产比例、权益资产总比例等
  - 事前校验 + 预警：check_can_open 对拟开仓订单做多维度限额检查
  - 配置热加载：从 JSON 文件加载限额规则，支持运行时动态添加/移除
  - 限额快照：方便外接监控面板解析
  - 审计日志：所有违规和预警事件记录可追溯（统一经 common.audit.InMemoryAuditLog）

P02 收敛 (2026-05-07):
  - 检查接口新增 ``check()`` 返回 ``GuardResult``，与风控守卫体系统一
  - 审计日志改用 ``common.audit.InMemoryAuditLog`` 替代手写环形缓冲区
  - ``check_can_open()`` 恢复返回 ``CheckResult`` 以保持向后兼容
  - 单例改用 ``threadsafe_lazy``

P03 统一接口 (2026-05-07):
  - ``check_can_open()`` 返回值改为 ``GuardResult``，与 ``check()`` 一致
  - ``CheckResult`` 保留但标记为已废弃，新增 ``from_guard_result()`` 反向构造
  - ``check()`` 直接委托 ``check_can_open()``，消除冗余转换

D-12 收敛 (2026-05-09):
  - 继承 ``common.abstract_guard.AbstractGuard``, 统一风控守卫基类
  - ``self._lock`` 由基类 RLock 提供, 删自有 Lock
  - ``self._audit`` (InMemoryAuditLog 实例) → ``self._audit_logger`` 避开
    AbstractGuard._audit 方法名冲突
  - ``check()`` 入口委托 AbstractGuard.check() → ``_do_check`` → ``check_can_open``

使用方式
--------
::

    from compliance_limits import ComplianceLimitManager, LimitType, get_compliance_limit_manager

    manager = get_compliance_limit_manager()
    result = manager.check(inst_id="600000.SH", mv=100000, total_value=1000000)
    if not result.allowed:
        print(f"拒绝交易: {result.reason}")
"""

from __future__ import annotations

import json
import logging
import math
from dataclasses import dataclass, field
from my_trader_pkg.common.tz_utils import now_cn
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Iterator

from my_trader_pkg.common.abstract_guard import AbstractGuard
from my_trader_pkg.common.audit import InMemoryAuditLog
from my_trader_pkg.common.guard_result import GuardResult
from my_trader_pkg.common.singleton import threadsafe_lazy_with_shutdown
from my_trader_pkg.env_utils import env_str
from my_trader_pkg.position.position_source_of_truth import get_position_store

logger = logging.getLogger("hx.compliance")


class LimitType(Enum):
    """合规限额类型.

    架构收敛: 吸收原 investment_restrictions.py 的 RestrictionType,
    统一为单一限额类型枚举.
    """

    SINGLE_INSTRUMENT = "SINGLE_INSTRUMENT"
    SINGLE_INSTRUMENT_NAV = "SINGLE_INSTRUMENT_NAV"
    SINGLE_INDUSTRY = "SINGLE_INDUSTRY"
    SINGLE_ISSUER = "SINGLE_ISSUER"
    TOTAL_EQUITY_RATIO = "TOTAL_EQUITY_RATIO"
    LIQUIDITY_RATIO = "LIQUIDITY_RATIO"
    SINGLE_SECTOR = "SINGLE_SECTOR"
    CUSTOM = "CUSTOM"
    ASSET_ALLOCATION_EQUITY_MAX = "ASSET_ALLOCATION_EQUITY_MAX"
    ASSET_ALLOCATION_EQUITY_MIN = "ASSET_ALLOCATION_EQUITY_MIN"
    ASSET_ALLOCATION_FIXED_INCOME_MAX = "ASSET_ALLOCATION_FIXED_INCOME_MAX"
    ASSET_ALLOCATION_CASH_MIN = "ASSET_ALLOCATION_CASH_MIN"
    SINGLE_INSTRUMENT_FREE_FLOAT = "SINGLE_INSTRUMENT_FREE_FLOAT"
    TOP5_HOLDINGS = "TOP5_HOLDINGS"
    TOP10_HOLDINGS = "TOP10_HOLDINGS"
    LIQUID_ASSETS_MIN = "LIQUID_ASSETS_MIN"
    PROHIBITED_SECURITY = "PROHIBITED_SECURITY"
    LEVERAGE_PLEDGE_REPO = "LEVERAGE_PLEDGE_REPO"
    LEVERAGE_MARGIN = "LEVERAGE_MARGIN"
    DERIVATIVE_FUTURES_LONG = "DERIVATIVE_FUTURES_LONG"
    DERIVATIVE_FUTURES_SHORT = "DERIVATIVE_FUTURES_SHORT"
    DERIVATIVE_OPTIONS_PREMIUM = "DERIVATIVE_OPTIONS_PREMIUM"
    RELATED_PARTY = "RELATED_PARTY"
    RESTRICTED_IPO_LOCKUP = "RESTRICTED_IPO_LOCKUP"
    RESTRICTED_DELISTING_RELIST = "RESTRICTED_DELISTING_RELIST"
    CONVERTIBLE_BOND = "CONVERTIBLE_BOND"
    IPO_SUBSCRIPTION = "IPO_SUBSCRIPTION"


# BUG-DG-201（2026-08-17 D 组三轮审计）：check_can_open 可评估的类型白名单。
# 枚举吸收了 26 种类型（707245b05），其中 20 种无评估分支——load_from_file
# 对不在白名单内的类型拒绝加载并告警（对照 CUSTOM fail-closed 先例）。
_EVALUABLE_LIMIT_TYPES = frozenset(
    {
        LimitType.SINGLE_INSTRUMENT,
        LimitType.SINGLE_INDUSTRY,
        LimitType.SINGLE_ISSUER,
        LimitType.LIQUIDITY_RATIO,
        LimitType.TOTAL_EQUITY_RATIO,
        LimitType.CUSTOM,
    }
)


def is_evaluable_limit_type(limit_type: LimitType) -> bool:
    """该限额类型是否由 ``check_can_open`` 评估（BUG-DG-201 白名单）.

    对外注册口（``ai_tools/tools/compliance.py``）复用本判据，与文件加载路径
    ``load_from_file`` 同政策：不评估的类型不得静默注册成"看起来已防护"。
    """
    return limit_type in _EVALUABLE_LIMIT_TYPES


@dataclass
class LimitConfig:
    """单项限额配置."""

    limit_type: LimitType
    max_value: float
    warn_value: float | None = None
    description: str = ""
    scope: str | None = None

    @property
    def effective_warn_value(self) -> float:
        # P2-3 修复 (2026-06-17): LIQUIDITY_RATIO 的 max_value 是下限 (ratio < max_value 违规),
        # 预警阈值应比违规阈值更高 (如 max_value=0.3, warn=0.33 预警, 0.3 违规),
        # 这样 ratio 降到 0.33 时先预警, 降到 0.3 时才违规. 原先统一用 max_value * 0.9
        # 会导致下限场景预警阈值 (0.27) 低于违规阈值 (0.3), 预警永远在违规之后才触发,
        # 预警失去意义. 其他限额类型 (上限) 保持 max_value * 0.9.
        if self.limit_type == LimitType.LIQUIDITY_RATIO:
            return self.warn_value if self.warn_value is not None else self.max_value * 1.1
        return self.warn_value if self.warn_value is not None else self.max_value * 0.9


@dataclass
class CheckResult:
    """限额检查结果 (已废弃).

    自 P03 起，``check_can_open()`` 直接返回 ``GuardResult``。
    保留此类型仅为向后兼容，新代码请使用 ``GuardResult``。
    可通过 ``to_guard_result()`` 转换，或直接用 ``from_guard_result()`` 从 GuardResult 反向构造。

    ``from_guard_result()`` 主要用于从 GuardResult 反向构造 CheckResult 以保持
    向后兼容，例如旧模块仍需消费 CheckResult 格式的中间过渡场景。
    新代码应直接使用 ``GuardResult``，避免不必要的类型转换。
    """

    allowed: bool = True
    violations: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    utilization: dict[str, float] = field(default_factory=dict)

    def to_guard_result(self, guard_name: str = "ComplianceLimit") -> GuardResult:
        if self.allowed:
            result = GuardResult.allow(
                guard_name=guard_name,
                details={
                    "utilization": self.utilization,
                    "warnings": self.warnings,
                },
            )
        else:
            reason = "; ".join(self.violations) if self.violations else "合规限额超限"
            result = GuardResult.deny(
                reason,
                guard_name=guard_name,
                details={
                    "violations": self.violations,
                    "warnings": self.warnings,
                    "utilization": self.utilization,
                },
            )
        return result

    @staticmethod
    def from_guard_result(gr: GuardResult) -> CheckResult:
        return CheckResult(
            allowed=gr.allowed,
            violations=gr.details.get("violations", []) if gr.details else [],
            warnings=gr.details.get("warnings", []) if gr.details else [],
            utilization=gr.details.get("utilization", {}) if gr.details else {},
        )


@dataclass
class ComplianceLimitSnapshot:
    """合规限额快照（D-02 收敛 2026-05-07 v2）.

    旧名 ``ComplianceSnapshot`` 与 ``investment_restrictions.ComplianceSnapshot``
    撞名（字段集完全不同），下游 ``import ComplianceSnapshot`` 不指明路径会拿到
    歧义对象。改名为更精确的 ``ComplianceLimitSnapshot``，旧名保留为模块内别名
    以兼容现有 ``from compliance_limits import ComplianceSnapshot`` 调用方与测试.
    """

    snapshot_at: str = ""
    total_limits: int = 0
    violations: int | None = 0
    warnings: int | None = 0
    available: bool = True
    reason: str = ""
    details: dict[str, dict[str, Any]] = field(default_factory=dict)


# D-02 兼容别名：旧名继续可用，新代码请用 ComplianceLimitSnapshot.
ComplianceSnapshot = ComplianceLimitSnapshot


class ComplianceLimitManager(AbstractGuard):
    """合规限额管理器.

    P2 FATAL-03 Phase2 (2026-05-07): 仓位市值不再本地缓存,
    从 ``PositionStore`` + ``MarketDataView`` 动态计算.
    ``_position_metadata`` 仅存分类信息.

    D-12 收敛 (2026-05-09): 继承 AbstractGuard, ``_lock`` / ``_cfg`` /
    ``_logger`` 由基类提供。

    Parameters
    ----------
    config_path : str | Path | None
        限额配置文件路径（JSON 格式）.
    """

    _guard_name: str = "ComplianceLimit"

    def __init__(
        self,
        *,
        config_path: str | Path | None = None,
    ) -> None:
        super().__init__()
        self._limits: dict[str, LimitConfig] = {}
        self._position_metadata: dict[str, dict[str, Any]] = {}

        # D-12: _audit 在 AbstractGuard 已是方法名, 实例属性必须改名.
        self._audit_logger: InMemoryAuditLog = InMemoryAuditLog(
            file_path=str(Path("logs") / "compliance_audit.log"),
        )

        self._store = get_position_store()

        if config_path is not None:
            self.load_from_file(config_path)

        env_path = env_str("MT_COMPLIANCE_LIMITS_PATH", "").strip()
        if env_path:
            if Path(env_path).exists():
                self.load_from_file(env_path)
            else:
                # BUG-DG-205（2026-08-17 D 组三轮审计）：env 已设但路径失效时
                # exists() 前置短路会让 load_from_file 内部 warning 永不触发——
                # 防线无声消失。保留「空=放行」语义但必须留痕告警。
                logger.warning(
                    "MT_COMPLIANCE_LIMITS_PATH 已设置但文件不存在: %s —— 合规限额"
                    "防线将以空配置（全放行）运行，请核实路径",
                    env_path,
                )

        logger.info(
            "ComplianceLimitManager 已就绪 (P2 FATAL-03: guard cache 已消除, "
            "仓位委托 PositionStore) | limits=%d",
            len(self._limits),
        )

    def _get_price(self, instrument_id: str) -> float | None:
        from my_trader_pkg.market.market_data_view import get_market_data_view as _get_mdv

        try:
            # BUG-CL-1 修复 (2026-07-26): get_price_or_none 在部分路径返回
            # decimal.Decimal（NT Price/ rich quote），下游 ``abs(float(qty)) * price``
            # 会 TypeError → 守卫异常 → pipeline fail-closed 拒单（paper 撮合
            # 全链 e2e 坐实：首单 BUY 过后，任意次单必崩）。统一归一化为 float。
            _p = _get_mdv().get_price_or_none(instrument_id)
            return float(_p) if _p is not None else None
        except Exception:
            return None

    def _compute_position_mv_unlocked(self, instrument_id: str) -> float:
        snap = self._store.get(instrument_id)
        if snap is None or abs(snap.net_quantity) < 1e-10:
            return 0.0
        price = self._get_price(instrument_id)
        if price is None:
            return 0.0
        return abs(float(snap.net_quantity)) * price

    def _compute_total_value_unlocked(self) -> float:
        # cl-2 修复 (audit/opus48-20260615): tv 分母 = 持仓市值 + 账户现金,与已修的
        # ``SectorExposureGuard._compute_total_market_value_unlocked``(audit/#275 H-03)
        # 对齐。旧实现只算持仓 → 全现金/无持仓账户 tv=0 → ``check_can_open`` 第 422 行
        # ``tv<=0`` fail-closed 拒首单(BUY)。降级语义同 SEG:PortfolioAccess 未就绪/
        # 取值异常 → 不加 cash(无持仓时仍 tv=0 走原 fail-closed,保留安全行为)。
        total = 0.0
        for iid, qty in self._store.get_net_positions().items():
            price = self._get_price(iid)
            if price is not None:
                total += abs(float(qty)) * price
        return total + self._read_cash_value_unlocked()

    def _read_cash_value_unlocked(self) -> float:
        """复用交易检查与诊断的既有现金降级口径。"""
        try:
            from my_trader_pkg.position.portfolio_access import PortfolioAccess

            pa = PortfolioAccess.get_instance()
            if pa.is_fund_ready:
                return float(pa.get_cash_balance())
            else:
                # 第三批(2026-09-18): 原先静默跳过 ⇒ NAV 分母缺现金而无人知晓
                pa.note_nav_cash_degraded("compliance_limits.total")
        except Exception as _nav_e:
            # 原为 `except Exception: pass`(零留痕) —— 升 warning, 不改降级语义
            logger.warning(
                "compliance_limits total 资金取值失败 (non-fatal, NAV 口径不含现金): %s",
                _nav_e,
                exc_info=True,
            )
        return 0.0

    def _iter_positions_unlocked(self) -> Iterator[tuple[str, float, dict[str, Any]]]:
        for iid, qty in self._store.get_net_positions().items():
            price = self._get_price(iid)
            if price is None:
                continue
            meta = self._position_metadata.get(iid, {})
            yield iid, abs(float(qty)) * price, meta

    def _unpriced_same_tag_holdings_unlocked(self, tag_key: str, target: str) -> list[str]:
        """同标签持仓缺价则无法评估集中度（调用方已持锁）。空 target 不匹配。"""
        if not target:
            return []
        missing: list[str] = []
        for iid, qty in self._store.get_net_positions().items():
            if abs(float(qty)) < 1e-10:
                continue
            meta = self._position_metadata.get(iid, {})
            if meta.get(tag_key, "") == target and self._get_price(iid) is None:
                missing.append(iid)
        return missing

    def add_limit(
        self,
        limit_type: LimitType,
        max_value: float,
        warn_value: float | None = None,
        description: str = "",
        scope: str | None = None,
    ) -> None:
        """添加合规限额.

        Parameters
        ----------
        limit_type : LimitType
            限额类型.
        max_value : float
            最大允许值（比例口径，取值 (0, 1]）.
        warn_value : float | None
            预警值.为 None 时自动设为 max_value 的 90%.
        description : str
            限额描述.
        scope : str | None
            限额适用范围（如行业名称、发行人名称）.
        """
        if not math.isfinite(float(max_value)):
            raise ValueError(f"合规限额 max_value 必须为有限数，收到 {max_value!r}")
        # UC-AUDIT-01 (2026-09-16 单位契约审计): 全部评估分支一律按「比例」比较
        # (ratio > max_value), 从未实现过「>1 绝对金额」语义 —— 旧 docstring 宣称
        # 双单位是纸面契约, 按绝对金额配 max_value=500000 时限额恒不触发
        # (静默 fail-open)。故 >1 注册即拒, 错误信息指向金额限额的正确字段。
        # 0 / 负值语义**保持不变**: load_from_file 对缺键上限刻意默认 0 走
        # fail-closed（见该处注释）, 若在此一并拒绝会让条目被逐条容错静默跳过,
        # 反而把 fail-closed 变成限额不存在（fail-open）。
        if float(max_value) > 1.0:
            raise ValueError(
                f"合规限额 max_value 为比例口径 (0,1]，收到 {max_value!r}; "
                "绝对金额限额请用 fat_finger.max_notional / net_exposure.max"
            )
        # J3-B2 CL-B2-01（2026-09-28）：**下限型**（LIQUIDITY_RATIO 的 max_value 是
        # 下限）负值 = 死下限（ratio < 负数 恒 False）⇒ 配置即静默 fail-open，与
        # load_from_file 对 LIQUIDITY_RATIO 「缺键/null 都拒，避免死下限」（L995）
        # 的分型口径对齐：显式负值在下限型上一律拒绝。上限型负值维持原语义
        # （恒违规 = fail-closed，且会被 use 端迅速发现），不受本条影响。
        if limit_type == LimitType.LIQUIDITY_RATIO and float(max_value) < 0:
            raise ValueError(
                f"LIQUIDITY_RATIO 是下限型限额，max_value 不接受负值，收到 {max_value!r}"
                "（负下限恒不触发 = 静默 fail-open）"
            )
        if warn_value is not None and not math.isfinite(float(warn_value)):
            raise ValueError(f"合规限额 warn_value 必须为有限数，收到 {warn_value!r}")
        if scope and limit_type in (LimitType.SINGLE_INDUSTRY, LimitType.SINGLE_ISSUER):
            # 注册口前置告警（24h 审计 r5 盲审 P1-1 + #4305 语义对齐）: scoped
            # 限额对元数据缺失的标的**跳过评估仅告警**（warn-and-skip）—— 生产
            # 下单链路 (risk_pipeline.check_can_open) 不传 industry/issuer, 元数据
            # 只能经 update_position() 登记。注册即提示, 防止"配了限额但实际未
            # 生效"静默裸奔。
            logger.warning(
                "ComplianceLimit: 注册 scoped %s 限额 (scope=%s)。注意: 未登记对应"
                " 元数据的标的将跳过该限额评估（仅告警留痕）—— 须先经 update_position()"
                " 或 check_can_open(industry=/issuer=) 提供元数据, 限额才真正生效。",
                limit_type.value,
                scope,
            )
        key = self._make_key(limit_type, scope)
        # 审计 2026-09-13 (MS-A-09): 与 load_from_file 的 BUG-DG-201 政策对齐 ——
        # 枚举 26 种中 check_can_open 仅评估 6 种（_EVALUABLE_LIMIT_TYPES），其余
        # 类型注册后在评估链静默落空（无 fallthrough，killers_s6 钉为设计）。编程
        # 注册口此前无任何提示：注册即告警，防止「配了限额但实际未生效」静默裸奔
        # （与上方 scoped 限额 warn-and-skip 同款口径）。对外注册口
        # （ai_tools/tools/compliance.py）按同一白名单**拒绝**注册。
        if limit_type not in _EVALUABLE_LIMIT_TYPES:
            logger.warning(
                "ComplianceLimit: 注册 %s 限额 —— 类型不在引擎评估白名单"
                "（check_can_open 仅评估 %s），注册后不会生效（静默放行方向）。",
                limit_type.value,
                " / ".join(sorted(t.value for t in _EVALUABLE_LIMIT_TYPES)),
            )
        config = LimitConfig(
            limit_type=limit_type,
            max_value=max_value,
            warn_value=warn_value,
            description=description,
            scope=scope,
        )
        with self._lock:
            self._limits[key] = config
            self._audit_logger.record("ADD_LIMIT", key, [f"max={max_value}", f"desc={description}"])

        logger.info(
            "添加合规限额: %s max=%.4f warn=%.4f scope=%s",
            limit_type.value,
            max_value,
            config.effective_warn_value,
            scope,
        )

    def remove_limit(self, limit_type: LimitType, scope: str | None = None) -> bool:
        """移除合规限额."""
        key = self._make_key(limit_type, scope)
        with self._lock:
            removed = self._limits.pop(key, None) is not None
            if removed:
                self._audit_logger.record("REMOVE_LIMIT", key, [])
        return removed

    def update_position(
        self,
        instrument_id: str,
        market_value: float,
        *,
        industry: str = "",
        issuer: str = "",
        is_liquid: bool = True,
        asset_class: str = "equity",
    ) -> None:
        """更新持仓分类信息.

        P2 FATAL-03 Phase2 (2026-05-07): ``market_value`` 参数保留为
        向后兼容, 实际仓位市值从 PositionStore 动态计算.
        本方法仅更新分类元数据 (industry / issuer / is_liquid / asset_class).

        Parameters
        ----------
        instrument_id : str
            标的代码.
        market_value : float
            持仓市值（已忽略, 保留为向后兼容）.
        industry : str
            所属行业.
        issuer : str
            发行人.
        is_liquid : bool
            是否为流动性资产.
        asset_class : str
            资产类别 (equity / fixed_income / cash / other)，默认 equity.
        """
        with self._lock:
            # BUG-003 修复（2026-06-14）：market_value 参数已标记为"忽略"，
            # 不应作为删除元数据的条件。改为：仅当所有分类字段均为默认值时
            # 才删除（即调用方未提供任何有效分类信息）。
            has_classification = any((industry, issuer, not is_liquid, asset_class != "equity"))
            if not has_classification:
                self._position_metadata.pop(instrument_id, None)
            else:
                self._position_metadata[instrument_id] = {
                    "industry": industry,
                    "issuer": issuer,
                    "is_liquid": is_liquid,
                    "asset_class": asset_class,
                }

    def remove_position(self, instrument_id: str) -> None:
        """移除持仓."""
        with self._lock:
            self._position_metadata.pop(instrument_id, None)

    # ─── 统一检查接口（D-12: AbstractGuard._do_check 实现）────────

    def _do_check(self, *args: Any, **kwargs: Any) -> GuardResult:
        """事前拦截检查 — AbstractGuard.check() 入口.

        AbstractGuard.check() 已加 self._lock (RLock), check_can_open
        的内部 ``with self._lock`` 同线程可重入, 安全。
        """
        inst_id = (
            kwargs["inst_id"]
            if "inst_id" in kwargs
            else kwargs["instrument_id"]
            if "instrument_id" in kwargs
            else (args[0] if args else "")
        )
        mv = (
            kwargs.get("mv")
            if kwargs.get("mv") is not None
            else kwargs.get("market_value")
            if kwargs.get("market_value") is not None
            else (args[1] if len(args) > 1 else 0.0)
        )
        total_value = (
            kwargs.get("total_value")
            if "total_value" in kwargs
            else (args[2] if len(args) > 2 else None)
        )
        return self.check_can_open(
            instrument_id=inst_id,
            market_value=mv,  # type: ignore[arg-type]
            total_value=total_value,
            industry=kwargs.get("industry", ""),
            issuer=kwargs.get("issuer", ""),
            is_liquid=kwargs.get("is_liquid", True),
            side=kwargs.get("side", "BUY"),
        )

    def check_can_open(
        self,
        instrument_id: str,
        market_value: float,
        total_value: float | None = None,
        *,
        industry: str = "",
        issuer: str = "",
        is_liquid: bool = True,
        side: str = "BUY",
    ) -> GuardResult:
        """事前拦截检查：是否允许开仓.

        P2 FATAL-03 Phase2 (2026-05-07): 持仓市值从 PositionStore +
        MarketDataView 动态计算, 不再依赖本地 ``_positions`` 缓存.

        .. deprecated::
           推荐使用 ``check()``，两接口返回值已统一为 ``GuardResult``。
        """
        # RG-02 (2026-06-17): market_value 非有限值 (NaN/Inf) 守卫 —— 补齐合规限额这一
        # isfinite 守卫族唯一缺口 (DailyLoss/FatFinger/NEG 配置侧均已有). 下方
        # SINGLE_INSTRUMENT 分支 ``ratio = new_mv / new_total`` 后用 ``ratio > max`` 判超限,
        # 当 market_value=NaN 时 new_total/new_mv/ratio 皆 NaN、``NaN > max`` 恒 False →
        # 配了集中度限额却静默放行 (fail-open); Inf 同样使 ratio 退化为 NaN. 一律 fail-closed.
        if not math.isfinite(market_value):
            logger.warning(
                "ComplianceLimit: 开仓市值为非有限值 (market_value=%s)，安全拒单 (fail-closed)",
                market_value,
            )
            return GuardResult.deny(
                "开仓市值为非有限值 (NaN/Inf)，无法完成合规限额检查，安全拒单",
                "ComplianceLimit",
                details={"market_value": market_value},
            )

        violations: list[str] = []
        warn_msgs: list[str] = []
        utilization: dict[str, float] = {}

        with self._lock:
            tv = total_value if total_value is not None else self._compute_total_value_unlocked()
            # RG-02 续: tv 非有限值同样 fail-closed —— NaN 会绕过下方 ``tv <= 0`` (NaN<=0
            # 恒 False), Inf 会让所有 ratio 退化 (new_mv/Inf=0 或 Inf/Inf=NaN) → 静默放行.
            if not math.isfinite(tv):
                logger.warning(
                    "ComplianceLimit: 组合总市值为非有限值 (tv=%s)，安全拒单 (fail-closed)",
                    tv,
                )
                return GuardResult.deny(
                    "组合总市值为非有限值 (NaN/Inf)，无法完成合规限额检查，安全拒单",
                    "ComplianceLimit",
                    details={"total_value": tv},
                )
            if tv <= 0:
                logger.warning(
                    "ComplianceLimit: 组合总市值不可用(tv=%s)，安全拒单 (fail-closed)",
                    tv,
                )
                return GuardResult.deny(
                    "组合总市值不可用，无法完成合规限额检查，安全拒单",
                    "ComplianceLimit",
                    details={"total_value": tv},
                )

            is_buy = side.upper() in ("BUY", "1")
            if is_buy:  # noqa: SIM108 — else 分支含 cl-1 降险长注释,保留显式分支
                # BUG-001 修复 (audit/GLM-5.2-20260620): cl-2 把 _compute_total_value_unlocked
                # 从「仅持仓市值」升级为 NAV(持仓市值 + 现金)后,SELL 分支(cl-1)已同步改为
                # ``new_total = tv``(NAV 守恒),但 BUY 分支漏改,仍用旧口径表达式
                # ``tv + market_value``。新 NAV 口径下 tv 已是全账户净值,A 股现货 BUY
                # 现金→标的 NAV 守恒(总值不变),再加 market_value 构成双重计数,分母被高估
                # → 集中度 ratio 被低估 → 超限 BUY fail-open 放行(实际放行上限 = max/(1−max))。
                # 修复:与 SELL 分支对称用 tv,恢复 NAV 守恒。
                new_total = tv
            else:
                # cl-1 修复 (audit/opus48-20260615): SELL 是降险离场,且 SELL 路径只评估
                # LIQUIDITY_RATIO(下方循环对其余限额 ``continue``),而所有 SELL 相关除法
                # 都已 ``if new_total > 0 else 0.0`` 守护(唯一未守护的 SINGLE_INSTRUMENT
                # 除法对 SELL 被跳过)。旧实现 ``new_total=tv-market_value<=0`` 的 upfront
                # fail-closed 在全额清仓(market_value≈tv)时**误拒合法清仓单**,与 sector/EPG
                # 「SELL 减仓放行」原则矛盾。卖出把持仓转为现金、NAV 守恒,故不再据此拒单;
                # ``max(.,0)`` 仅作除法分母下限,避免负分母。
                # cl-1 续 (audit/GLM-5.1-20260616, C-01): SELL 路径仅评估 LIQUIDITY_RATIO,
                # 其分母应反映 NAV 守恒(卖出持仓→现金,总值不变),故改为 tv。
                # 旧 max(tv-market_value,0) 低估分母,与分子低估叠加后比率仍被低估
                # (数学证明: (a-m)/(a+b-m) < a/(a+b) when b,m>0),可能误拒合法卖出。
                new_total = tv

            for key, limit in self._limits.items():
                lt = limit.limit_type

                if not is_buy and lt != LimitType.LIQUIDITY_RATIO:
                    continue

                if lt == LimitType.SINGLE_INSTRUMENT:
                    snap = self._store.get(instrument_id)
                    current_qty = float(snap.net_quantity) if snap is not None else 0.0
                    price = self._get_price(instrument_id) or 0.0
                    # H-02 修复 (2026-05-28, audit #275): price ≤ 0 时原实现走
                    # ``order_qty=0 → new_mv=0 → ratio=0``, 等同对该标的禁用所有
                    # SINGLE_INSTRUMENT 限额 (冷门标的 / 停牌恢复 / 行情线程晚启动)。
                    # 与 L414 ``tv<=0 fail-closed`` 思路对齐, 这里直接拒单。
                    if price <= 0:
                        logger.warning(
                            "ComplianceLimit: 标的 %s 价格不可用(price=%s)，"
                            "无法评估单标的集中度，安全拒单 (fail-closed)",
                            instrument_id,
                            price,
                        )
                        violations.append(
                            f"无法获取标的价格无法评估集中度: {instrument_id} (price={price})"
                        )
                        utilization[key] = 0.0
                        continue
                    order_qty = market_value / price
                    new_qty = current_qty + order_qty if is_buy else current_qty - order_qty
                    new_mv = abs(new_qty) * price
                    ratio = new_mv / new_total
                    utilization[key] = ratio
                    if ratio > limit.max_value:
                        violations.append(
                            f"单标的集中度超限: {instrument_id} {ratio:.1%} > {limit.max_value:.1%}"
                        )
                    elif ratio > limit.effective_warn_value:
                        warn_msgs.append(
                            f"单标的集中度预警: {instrument_id} "
                            f"{ratio:.1%} > {limit.effective_warn_value:.1%}"
                        )

                elif lt == LimitType.SINGLE_INDUSTRY:
                    target_industry = industry
                    if not target_industry:
                        target_industry = self._position_metadata.get(instrument_id, {}).get(
                            "industry", ""
                        )
                    # scope 非空时只约束该行业；空 scope 仍全局适用。
                    # 不对 SINGLE_INSTRUMENT 等按 scope 当行业过滤（scope 是多限额 key）。
                    if limit.scope and target_industry != limit.scope:
                        # 行业未知 ≠ 不属于该行业: 静默跳过会让 scoped 限额在
                        # 元数据缺失时不可观测地失效（本标的真属该行业也拦不住）。
                        if not target_industry:
                            logger.warning(
                                "scoped 行业限额因 %s 行业元数据缺失被跳过 "
                                "(scope=%r) —— 该限额未生效, 须补录行业元数据",
                                instrument_id,
                                limit.scope,
                            )
                        continue
                    industry_mv = market_value
                    # BUG-DG-202（2026-08-17 D 组三轮审计）：target 为空时不再
                    # 「空串匹配空串」——否则全部无元数据存量持仓被算进新单的行业，
                    # ratio≈(新单+全部存量)/组合 恒超限（配置即恒拒）。空 target 时
                    # 行业未知的存量持仓不计入，新标的按「自成一类」保守评估
                    # （与 mutmut killer test_do_check_default_industry_empty_string
                    #  锁定的 ratio=只新单 语义一致）。
                    missing_px = self._unpriced_same_tag_holdings_unlocked(
                        "industry", target_industry
                    )
                    if missing_px:
                        logger.warning(
                            "ComplianceLimit: 同业持仓价格不可用，无法评估集中度，安全拒单: %s",
                            missing_px,
                        )
                        violations.append(
                            f"无法获取同业持仓价格无法评估集中度: {','.join(missing_px)}"
                        )
                        utilization[key] = 0.0
                        continue
                    for _iid, mv_inst, meta in self._iter_positions_unlocked():
                        if target_industry and meta.get("industry", "") == target_industry:
                            industry_mv += mv_inst
                    ratio = industry_mv / new_total if new_total > 0 else 0.0
                    utilization[key] = ratio
                    if ratio > limit.max_value:
                        violations.append(
                            f"行业集中度超限: {target_industry} {ratio:.1%} > {limit.max_value:.1%}"
                        )
                    elif ratio > limit.effective_warn_value:
                        warn_msgs.append(
                            f"行业集中度预警: {target_industry} "
                            f"{ratio:.1%} > {limit.effective_warn_value:.1%}"
                        )

                elif lt == LimitType.SINGLE_ISSUER:
                    target_issuer = issuer
                    if not target_issuer:
                        target_issuer = self._position_metadata.get(instrument_id, {}).get(
                            "issuer", ""
                        )
                    if limit.scope and target_issuer != limit.scope:
                        # 对称补齐（r5）: #4305 只给行业侧加了缺元数据告警,
                        # 发行人侧同样静默跳过会让 scoped 限额不可观测地失效。
                        if not target_issuer:
                            logger.warning(
                                "scoped 发行人限额因 %s 发行人元数据缺失被跳过 "
                                "(scope=%r) —— 该限额未生效, 须补录发行人元数据",
                                instrument_id,
                                limit.scope,
                            )
                        continue
                    issuer_mv = market_value
                    # BUG-DG-202（同 SINGLE_INDUSTRY 形态）：空 target 不匹配空串，
                    # 防全部无元数据存量持仓被算进新单发行人（恒超限）。
                    missing_px = self._unpriced_same_tag_holdings_unlocked("issuer", target_issuer)
                    if missing_px:
                        logger.warning(
                            "ComplianceLimit: 同发行人持仓价格不可用，无法评估集中度，安全拒单: %s",
                            missing_px,
                        )
                        violations.append(
                            f"无法获取同发行人持仓价格无法评估集中度: {','.join(missing_px)}"
                        )
                        utilization[key] = 0.0
                        continue
                    for _iid, mv_inst, meta in self._iter_positions_unlocked():
                        if target_issuer and meta.get("issuer", "") == target_issuer:
                            issuer_mv += mv_inst
                    ratio = issuer_mv / new_total if new_total > 0 else 0.0
                    utilization[key] = ratio
                    if ratio > limit.max_value:
                        violations.append(
                            f"发行人集中度超限: {target_issuer} {ratio:.1%} > {limit.max_value:.1%}"
                        )
                    elif ratio > limit.effective_warn_value:
                        warn_msgs.append(
                            f"发行人集中度预警: {target_issuer} "
                            f"{ratio:.1%} > {limit.effective_warn_value:.1%}"
                        )

                elif lt == LimitType.LIQUIDITY_RATIO:
                    # BUY/SELL 一律回退 metadata.is_liquid：生产管线不传 is_liquid
                    # （默认 True），只信参数会把已登记非流动买入按流动计 → fail-open。
                    pos_liquid = self._position_metadata.get(instrument_id, {}).get(
                        "is_liquid", is_liquid
                    )
                    if is_buy:
                        # P1-6 修复 (audit/GLM-5.1-20260616): BUY 方向需扣减现金流出。
                        # 买入消耗现金(最流动资产)换入标的:
                        #   流动标的: +market_value(新持仓流动) - market_value(现金流出) = 0
                        #   非流动标的: 0(新持仓非流动) - market_value(现金流出) = -market_value
                        # 旧实现遗漏现金流出项,买入非流动标的时高估分子致 fail-open 漏拒。
                        # 与已合 cl-3(audit/GLM-5.1-20260616, C-01)的 SELL 侧现金流入对称。
                        liquid_mv = (market_value if pos_liquid else 0.0) - market_value
                    else:
                        # cl-3 修复 (audit/GLM-5.1-20260616, C-01): 保留 -market_value
                        # 以抵消 _iter_positions_unlocked 中卖出标的的全额市值(尚未成交),
                        # 再在下方加回 market_value 作为现金流入。净效果:
                        # 流动标的: -m + m = 0 (持仓→现金,均为流动,比率不变)
                        # 非流动标的: 0 + m = +m (非流动→现金,流动性上升)
                        liquid_mv = -market_value if pos_liquid else 0.0
                    for _iid, mv_inst, meta in self._iter_positions_unlocked():
                        if meta.get("is_liquid", True):
                            liquid_mv += mv_inst
                    # cl-2 一致性 (audit/opus48-20260615): 分母 new_total 已含现金(NAV 口径),
                    # 现金是**最流动**资产,流动性比率分子也必须计入 —— 否则高现金账户(分子缺现金、
                    # 分母含现金)被误判"流动性不足"而拒单。仅 PA 就绪时计入(与 tv 口径一致)。
                    try:
                        from my_trader_pkg.position.portfolio_access import PortfolioAccess

                        _pa = PortfolioAccess.get_instance()
                        if _pa.is_fund_ready:
                            liquid_mv += float(_pa.get_cash_balance())
                        else:
                            # 第三批(2026-09-18): 原先静默跳过 ⇒ 流动性分子缺现金而无人知晓
                            _pa.note_nav_cash_degraded("compliance_limits.liquid_mv")
                    except Exception as _nav_e:
                        # 原为 `except Exception: pass`(零留痕) —— 升 warning, 不改降级语义
                        logger.warning(
                            "compliance_limits liquid_mv 资金取值失败 "
                            "(non-fatal, 流动性比率分子不含现金): %s",
                            _nav_e,
                            exc_info=True,
                        )
                    # cl-3 续: SELL 时卖出所得现金也是流动资产,必须计入分子。
                    # 对流动标的: -market_value(上方已减) + market_value(现金增) = 净效果 0,
                    #   即卖出流动性资产不改变流动性比率(持仓→现金,均为流动)。
                    # 对非流动标的: 0(上方未减) + market_value(现金增) = 净效果 +market_value,
                    #   即卖出非流动资产增加流动性比率(非流动→现金,流动性上升)。
                    if not is_buy:
                        liquid_mv += market_value
                    if liquid_mv < 0:
                        liquid_mv = 0.0
                    ratio = liquid_mv / new_total if new_total > 0 else 0.0
                    utilization[key] = ratio
                    if ratio < limit.max_value:
                        violations.append(f"流动性比例不足: {ratio:.1%} < {limit.max_value:.1%}")
                    elif ratio < limit.effective_warn_value:
                        warn_msgs.append(
                            f"流动性比例预警: {ratio:.1%} < {limit.effective_warn_value:.1%}"
                        )

                elif lt == LimitType.TOTAL_EQUITY_RATIO:
                    equity_mv = market_value
                    for _iid, mv_inst, meta in self._iter_positions_unlocked():
                        asset_class = meta.get("asset_class", "equity") if meta else "equity"
                        if asset_class == "equity":
                            equity_mv += mv_inst
                    ratio = equity_mv / new_total if new_total > 0 else 0.0
                    utilization[key] = ratio
                    if ratio > limit.max_value:
                        violations.append(
                            f"权益类资产比例超限: {ratio:.1%} > {limit.max_value:.1%}"
                        )
                    elif ratio > limit.effective_warn_value:
                        warn_msgs.append(
                            f"权益类资产比例预警: {ratio:.1%} > {limit.effective_warn_value:.1%}"
                        )

                elif lt == LimitType.CUSTOM:
                    logger.warning(
                        "合规限额 [%s] 类型为 CUSTOM，引擎无法评估，"
                        "安全拒单 (fail-closed). "
                        "请改用 SINGLE_INSTRUMENT / SINGLE_INDUSTRY / "
                        "SINGLE_ISSUER / LIQUIDITY_RATIO / TOTAL_EQUITY_RATIO。",
                        key,
                    )
                    violations.append(f"限额 [{key}] 类型为 CUSTOM，引擎无法评估，安全拒单")

            if violations:
                self._audit_logger.record("VIOLATION", instrument_id, violations)
            if warn_msgs:
                self._audit_logger.record("WARNING", instrument_id, warn_msgs)

        if violations:
            reason = "; ".join(violations)
            return GuardResult.deny(
                reason,
                guard_name="ComplianceLimit",
                details={
                    "violations": violations,
                    "warnings": warn_msgs,
                    "utilization": utilization,
                },
            )
        if warn_msgs:
            result = GuardResult.allow(
                guard_name="ComplianceLimit",
                details={
                    "violations": violations,
                    "warnings": warn_msgs,
                    "utilization": utilization,
                },
            )
            for w in warn_msgs:
                result.add_warning(w)
            return result
        return GuardResult.allow(
            guard_name="ComplianceLimit",
            details={"utilization": utilization},
        )

    def snapshot(self) -> ComplianceSnapshot:
        """只读诊断快照；未评估维度或缺价不冒充零违规。

        交易检查仍由 check_can_open 负责。details 标明每条规则的诊断覆盖，
        任一规则不可用时总体计数为 None，已评估明细继续保留。
        """
        with self._lock:
            snap = ComplianceSnapshot(
                snapshot_at=now_cn().isoformat(), total_limits=len(self._limits)
            )
            if not self._limits:
                return snap
            positions: list[tuple[str, float]] = []
            missing: list[str] = []
            has_single = any(
                limit.limit_type == LimitType.SINGLE_INSTRUMENT for limit in self._limits.values()
            )
            total_mv = 0.0
            if has_single:
                # 同一观察只取一次持仓与每标价格，分子分母不得重新取价。
                for iid, qty in self._store.get_net_positions().items():
                    quantity = abs(float(qty))
                    if quantity < 1e-10:
                        continue
                    price = self._get_price(iid)
                    if price is None or not math.isfinite(price) or price <= 0:
                        missing.append(iid)
                    else:
                        positions.append((iid, quantity * price))
                total_mv = sum(mv for _iid, mv in positions) + self._read_cash_value_unlocked()
            warnings = violations = 0
            reasons: list[str] = []
            for key, limit in self._limits.items():
                detail: dict[str, Any] = {
                    "type": limit.limit_type.value,
                    "max_value": limit.max_value,
                    "warn_value": limit.effective_warn_value,
                    "scope": limit.scope,
                    "available": True,
                }
                reason = ""
                if limit.limit_type != LimitType.SINGLE_INSTRUMENT:
                    reason = "诊断尚未评估此限额维度"
                elif missing:
                    reason = "持仓价格不可用: " + ", ".join(missing)
                elif positions and (not math.isfinite(total_mv) or total_mv <= 0):
                    reason = "总市值不可用"
                if reason:
                    detail.update(available=False, reason=reason, violations=None, warnings=None)
                    reasons.append(f"{key}: {reason}")
                else:
                    ratios = [mv / total_mv for _iid, mv in positions]
                    detail["violations"] = sum(ratio > limit.max_value for ratio in ratios)
                    detail["warnings"] = sum(ratio > limit.effective_warn_value for ratio in ratios)
                    violations += detail["violations"]
                    warnings += detail["warnings"]
                snap.details[key] = detail
            snap.available = not reasons
            snap.reason = "; ".join(reasons)
            snap.violations = violations if snap.available else None
            snap.warnings = warnings if snap.available else None
            return snap

    def load_from_file(self, path: str | Path) -> int:
        """从 JSON 文件加载限额配置."""
        try:
            p = Path(path)
            if not p.exists():
                logger.warning("合规限额配置文件不存在: %s", p)
                return 0

            with open(p, encoding="utf-8") as f:
                cfg = json.load(f)

            limits = cfg.get("limits", [])
            count = 0
            for item in limits:
                if not isinstance(item, dict):
                    logger.warning("合规限额条目非对象形态，已跳过: %r", item)
                    continue
                try:
                    lt = LimitType(item.get("type", "CUSTOM"))
                except ValueError:
                    logger.warning("未知限额类型: %s", item.get("type"))
                    continue

                # BUG-DG-201（2026-08-17 D 组三轮审计）：LimitType 枚举吸收了 26 种
                # 类型（707245b05 架构收敛），但 check_can_open 仅评估 6 种——其余
                # 20 种「可配置、不可评估、静默放行」。对照 CUSTOM 的 fail-closed 先例
                # （项目语义 = 无法评估不应装作已防护），此类条目拒绝加载并告警，
                # 不进入热路径空转。
                if lt not in _EVALUABLE_LIMIT_TYPES:
                    logger.warning(
                        "合规限额类型 %s 已配置但引擎不评估（check_can_open 仅支持 6 类），"
                        "拒绝加载该条以免静默放行: %s",
                        lt.value,
                        item,
                    )
                    continue

                # BUG-DG-204（2026-08-17 D 组三轮审计）：坏条目逐条容错——旧形态单
                # 一大 try 里中途 float() 抛异常会跳到外层 except return 0，但已加载
                # 条目残留在 _limits（部分加载）且日志谎报「加载失败」。改为单条告警
                # 跳过，返回实际加载数，状态一致。
                try:
                    # 缺键 vs 显式 null：dict.get 会把两者都变成 None。
                    # 上限缺键仍默认 0（fail-closed）；显式 null 抛错单条跳过。
                    # 流动性缺键/null 都拒，避免死下限。显式 0 仍装。
                    if "max_value" not in item:
                        if lt == LimitType.LIQUIDITY_RATIO:
                            raise ValueError(
                                "LIQUIDITY_RATIO 缺 max_value，拒绝默认 0（下限恒不触发）"
                            )
                        parsed_max = 0.0
                    else:
                        raw_max = item["max_value"]
                        if raw_max is None:
                            raise ValueError(
                                "LIQUIDITY_RATIO 缺 max_value，拒绝默认 0（下限恒不触发）"
                                if lt == LimitType.LIQUIDITY_RATIO
                                else "max_value 为 null"
                            )
                        parsed_max = float(raw_max)
                    self.add_limit(
                        limit_type=lt,
                        max_value=parsed_max,
                        warn_value=(
                            float(item["warn_value"])
                            if item.get("warn_value") is not None
                            else None
                        ),
                        description=item.get("description", ""),
                        scope=item.get("scope"),
                    )
                    count += 1
                except Exception as entry_err:
                    logger.warning(
                        "合规限额条目加载失败（跳过该条继续）: %s | 条目=%s", entry_err, item
                    )

            logger.info("从 %s 加载合规限额: %d 条", p, count)
            return count
        except Exception as e:
            logger.error("加载合规限额配置失败: %s", e)
            return 0

    def get_audit_log(self, limit: int = 100) -> list[dict[str, Any]]:
        """获取审计日志.委托 InMemoryAuditLog."""
        return self._audit_logger.get_entries(limit)

    def clear_for_test(self) -> None:
        """测试辅助: 清空限额规则/持仓元数据与审计日志, 不销毁单例对象."""
        with self._lock:
            self._limits.clear()
            self._position_metadata.clear()
            self._audit_logger.clear()

    @staticmethod
    def _make_key(limit_type: LimitType, scope: str | None = None) -> str:
        if scope:
            return f"{limit_type.value}:{scope}"
        return limit_type.value


_raw_get_compliance_limit_manager, _shutdown_compliance_limit_manager = (
    threadsafe_lazy_with_shutdown(lambda: ComplianceLimitManager())
)


def get_compliance_limit_manager() -> ComplianceLimitManager:
    from my_trader_pkg.engine.engine_context import get_engine_context

    ctx = get_engine_context()
    manager = getattr(ctx, "compliance_manager", None) if ctx is not None else None
    if manager is not None:
        return manager
    return _raw_get_compliance_limit_manager()


def reset_compliance_limit_manager_for_test() -> None:
    """测试辅助: 清空 ``ComplianceLimitManager`` 跨测试泄漏态并复位模块级单例.

    优先 ``clear_for_test()`` 清内部限额/元数据; 再 ``_shutdown_compliance_limit_manager()``
    置 lazy 槽为 ``None``, 避免全量套件中 ``add_limit`` / ``load_from_file`` 残留泄漏到
    后续 submit / 风控路径. 不调用 ``get_compliance_limit_manager()`` 以免意外构造尚未
    存在的单例; ``engine_context`` 上的 manager 若存在则就地 ``clear_for_test()``.
    """
    try:
        from my_trader_pkg.engine.engine_context import get_engine_context

        ctx = get_engine_context()
        manager = getattr(ctx, "compliance_manager", None) if ctx is not None else None
        if manager is not None:
            manager.clear_for_test()
    except Exception:
        logger.debug("清理 compliance_manager 失败，跳过并继续复位模块单例", exc_info=True)
        pass
    _shutdown_compliance_limit_manager()


__all__ = [
    "CheckResult",
    "ComplianceLimitManager",
    "ComplianceLimitSnapshot",  # D-02：精确名（推荐）
    "ComplianceSnapshot",  # D-02：兼容别名（保留）
    "LimitConfig",
    "LimitType",
    "get_compliance_limit_manager",
    "reset_compliance_limit_manager_for_test",
]
