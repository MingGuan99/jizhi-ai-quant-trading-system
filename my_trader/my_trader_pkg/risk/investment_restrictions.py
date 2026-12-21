"""投资限制合规校验模块

架构收敛（2026-05-07）：
本模块的 ``RestrictionType`` 已合并到 ``compliance_limits.LimitType``.
``InvestmentRestrictionValidator`` 保留为独立类（因基金合同配置加载逻辑
与通用合规限额不同），但 ``RestrictionType`` 现为 ``LimitType`` 的别名.

核心 API 不变:
- ``InvestmentRestrictionValidator.check_can_order()`` — 事前拦截
- ``InvestmentRestrictionValidator.update_position()`` — 持仓同步
- ``InvestmentRestrictionValidator.snapshot()`` — 合规快照
- ``get_investment_restriction_validator()`` — 全局单例
"""

from __future__ import annotations

import json
import logging
import math
from collections import defaultdict
from dataclasses import dataclass, field
from my_trader_pkg.common.tz_utils import now_cn
from pathlib import Path
from typing import TYPE_CHECKING, Any, Self

if TYPE_CHECKING:
    from collections.abc import Iterator
    from types import TracebackType

    from my_trader_pkg.common.guard_result import GuardResult

from my_trader_pkg.common.clock import clock
from my_trader_pkg.common.abstract_guard import AbstractGuard
from .compliance_limits import LimitType
from my_trader_pkg.env_utils import env_str

RestrictionType = LimitType

logger = logging.getLogger("hx.investment_restrictions")


def _finite_number(v: Any) -> float | None:
    """合同解析：只接受有限数（含 0），拒 NaN/Inf。

    非 ``int``/``float``（含 bool、str、None、对象）必须抛 ``TypeError``，
    让 ``load_config`` 回滚旧规则；不得吞异常后静默丢规则。
    融资融券 ``max_ratio_of_nav=0`` 是合同禁令，不得当「无规则」。
    """
    if isinstance(v, bool) or not isinstance(v, int | float):
        raise TypeError(f"合同阈值须为数字, 得到 {type(v).__name__}")
    f = float(v)
    if not math.isfinite(f):
        return None
    return f


def _positive_finite(v: Any) -> float | None:
    """合同解析：只接受有限且 >0 的阈值，拒 NaN/Inf/非数字（避免死规则 fail-open）。"""
    f = _finite_number(v)
    if f is None or f <= 0:
        return None
    return f


def _present_max(section: dict[str, Any], key: str) -> float | None:
    """合同 **max 类**阈值解析：「键存在即装」—— 0 = 全面禁止（J3-B1 IRV-01，2026-09-28）。

    与 ``_parse_leverage_limits`` 的 margin_trading 先例（「键存在即装：0 = 全面
    禁止融资，不得走 ``_positive_finite`` 丢掉规则」）同口径推广：此前 max 类统一
    走 ``_positive_finite``，合同填 0（禁止性上限）会被静默丢弃 ⇒ 该防线整支
    消失（fail-open）。缺键 = 未配置（不装）；NaN/Inf/非数字仍拒（fail-closed）。
    min 类阈值 0 无语义，继续用 ``_positive_finite``。
    """
    if key not in section:
        return None
    return _finite_number(section[key])


def _warn_ratio(raw: Any, default: float) -> float:
    """预警阈：解析为有限数则用，否则回退默认。禁止把 str 装进 ``ratio > warn``."""
    if raw is None or isinstance(raw, bool):
        return default
    try:
        f = float(raw)
    except (TypeError, ValueError):
        return default
    if not math.isfinite(f):
        return default
    return f


def _pending_entry_value(entry: tuple[Any, ...]) -> float:
    """在途预扣金额。生产与存量测试均为 2 元组；若遇更长元组只取 [0]。"""
    return float(entry[0])


def _pending_entry_ts(entry: tuple[Any, ...]) -> float:
    """在途预扣时间戳。生产与存量测试均为 2 元组；若遇更长元组只取 [1]。"""
    return float(entry[1])


def _pending_entry_industry(entry: tuple[Any, ...]) -> str:
    return str(entry[2] or "") if len(entry) >= 3 else ""


def _pending_entry_issuer(entry: tuple[Any, ...]) -> str:
    return str(entry[3] or "") if len(entry) >= 4 else ""


# V4-C-07 收敛 (2026-05-10): warn_ratio 默认折算系数收敛.
# 历史: 14 处 max_ratio * 0.9 / min_ratio * 1.1 / max_ratio * 0.8 散落,
# 合规官改预警阈值需修 14 处源码; 抽常量后只需改一处, 同时保留旧调用方
# 通过 yaml 显式 warn_ratio 字段覆盖 (优先级最高).
#
# 业务取值: 0.9 表示"硬限的 90% 时预警", 给合规官 10% 缓冲. 部分场景
# (NAV-relative 单一标的) 用 0.8 给更大缓冲, 但绝大多数限额 (集中度 /
# 流动性 / 行业) 用 0.9 通用值.
WARN_RATIO_DEFAULT_FACTOR = 0.9
"""默认预警折算系数 (硬限的 90%); ``warn_ratio = max_ratio * FACTOR``."""

WARN_RATIO_NAV_FACTOR = 0.8
"""NAV-relative 单一标的预警折算系数 (硬限的 80%); 给合规官更大缓冲.

I-02 收敛 (2026-05-20): V4-C-07 首轮抽常量遗漏了 ``_parse_concentration_limits``
中这一处 ``* 0.8`` 裸系数, 本轮补抽为命名常量, 与既有 default/min 常量对齐."""

WARN_RATIO_MIN_INFLATE_FACTOR = 1.1
"""最低限额预警折算系数 (低限的 110%); ``warn_ratio = min_ratio * FACTOR``.
   语义反向: 持仓低于"硬下限 ÷ 1.1"即预警, 提前提示合规官补仓."""


@dataclass
class RestrictionRule:
    restriction_type: RestrictionType
    max_value: float | None = None
    min_value: float | None = None
    warn_ratio: float | None = None
    description: str = ""
    severity: str = "critical"
    is_active: bool = True


@dataclass
class SingleCheckResult:
    restriction_type: RestrictionType
    allowed: bool = True
    current_value: float = 0.0
    limit_value: float = 0.0
    severity: str = "ok"
    detail: str = ""


@dataclass
class RestrictionCheckResult:
    allowed: bool = True
    checks: list[SingleCheckResult] = field(default_factory=list)
    violations: list[SingleCheckResult] = field(default_factory=list)
    warnings: list[SingleCheckResult] = field(default_factory=list)
    block_reason: str = ""

    @property
    def has_violations(self) -> bool:
        return len(self.violations) > 0

    @property
    def has_warnings(self) -> bool:
        return len(self.warnings) > 0

    def to_guard_result(self, guard_name: str = "InvestmentRestrictions") -> GuardResult:
        """D-07 收敛 (2026-05-09): 转换为统一 GuardResult.

        与 ``compliance_limits.CheckResult`` / ``liquidity_risk_monitor.LiquidityCheckResult``
        对齐, 让所有风控守卫返回类型可经 ``to_guard_result()`` 收敛到
        ``common.guard_result.GuardResult`` 单一权威类型.
        """
        from my_trader_pkg.common.guard_result import GuardResult

        violation_strs = [v.detail for v in self.violations]
        warning_strs = [w.detail for w in self.warnings]
        if self.allowed:
            gr = GuardResult.allow(
                guard_name=guard_name,
                details={
                    "checks": len(self.checks),
                    "violations": violation_strs,
                    "warnings": warning_strs,
                },
            )
            for w in warning_strs:
                gr.add_warning(w)
            return gr
        reason = self.block_reason or (
            "; ".join(violation_strs) if violation_strs else "投资限制拒绝"
        )
        return GuardResult.deny(
            reason,
            guard_name=guard_name,
            details={
                "checks": len(self.checks),
                "violations": violation_strs,
                "warnings": warning_strs,
                "block_reason": self.block_reason,
            },
        )


@dataclass
class InvestmentComplianceSnapshot:
    """投资限制合规快照（D-02 收敛 2026-05-07 v2）.

    旧名 ``ComplianceSnapshot`` 与 ``compliance_limits.ComplianceSnapshot``
    撞名（字段集完全不同）。改名为更精确的 ``InvestmentComplianceSnapshot``,
    旧名保留为模块内别名以兼容现有
    ``from investment_restrictions import ComplianceSnapshot`` 调用方与测试.
    """

    snapshot_at: str = ""
    fund_name: str = ""
    total_nav: float = 0.0
    total_restrictions: int = 0
    active_violations: int = 0
    active_warnings: int = 0
    asset_allocation: dict[str, float] = field(default_factory=dict)
    concentration: dict[str, Any] = field(default_factory=dict)
    details: list[dict[str, Any]] = field(default_factory=list)


# D-02 兼容别名：旧名继续可用，新代码请用 InvestmentComplianceSnapshot.
ComplianceSnapshot = InvestmentComplianceSnapshot


class InvestmentRestrictionValidator(AbstractGuard):
    """基金合同投资限制合规校验器.

    D-12 收敛 (2026-05-09): 继承 AbstractGuard, ``_lock`` / ``_cfg`` /
    ``_logger`` 由基类提供; 自定义的 ``_audit(level, instrument_id,
    messages)`` 方法改名 ``_record_audit`` 避开基类 ``_audit(action,
    details)`` 签名冲突.

    Parameters
    ----------
    config_path : str | Path | None
        基金合同配置文件路径（JSON 格式）.
    """

    _guard_name: str = "InvestmentRestriction"
    # BUG-R01 修复 (Composer-2.5 审计 2026-06-19): BUY 侧在途名义金额预扣 TTL,
    # 与 EnginePositionGuard._RESERVE_TTL_SEC 对齐.
    _RESERVE_TTL_SEC: float = 60.0

    def __init__(self, *, config_path: str | Path | None = None) -> None:
        super().__init__()
        self._config: dict[str, Any] = {}
        self._rules: dict[RestrictionType, RestrictionRule] = {}
        self._security_name_provider: Any = None
        # D-01 收敛 (2026-05-09 Phase 2): 删除独立 _positions 缓存,
        # 仓位市值统一从 PositionStore × MarketDataView 实时计算.
        # _position_metadata 存所有静态元数据 (industry / issuer / asset_type /
        # is_liquid / is_prohibited / is_related_party / is_ipo_locked /
        # free_float_market_cap / name); 同时保留 ``_stale_mv`` 字段作为
        # PositionStore 不可用时 (启动期 / 测试场景) 的兜底市值, 让 update_position
        # 提供的 market_value 在 PositionStore 未注入时仍可用.
        self._position_metadata: dict[str, dict[str, Any]] = {}
        self._instrument_metadata: dict[str, dict[str, Any]] = {}
        self._total_nav: float = 0.0
        # UR1 修复（merged_bug_001）：用 _audit_logger 命名实例属性，避免遮蔽
        # 类方法 _audit() — 旧实现 self._audit = InMemoryAuditLog() 让所有
        # self._audit("VIOLATION", ...) 调用抛 TypeError（'InMemoryAuditLog' not callable）.
        # A-18 收敛 (2026-05-09): 把独立 self._audit_file = open(...) 替换为
        # InMemoryAuditLog(file_path=...), 让审计写入走 common.audit.AuditWriter
        # 集中入口 (HMAC / 轮转 / 文件锁配置统一).
        from my_trader_pkg.common.audit import InMemoryAuditLog

        self._audit_logger = InMemoryAuditLog(
            file_path=str(Path("logs") / "investment_restrictions_audit.log"),
        )
        # SED-DG-203（2026-08-17 D 组三轮审计删除）：原 _audit_log/_audit_file 兼容
        # 别名死属性——全库测试零属性访问（grep 命中均为 get_audit_log 方法），
        # _audit_file 恒 None 使 close() 内部块恒不执行，已连同死块一并删除。
        self._asset_type_total: dict[str, float] = {
            "equity": 0.0,
            "fixed_income": 0.0,
            "cash": 0.0,
            "other": 0.0,
        }
        self._loaded_from: str = ""
        # BUG-R01: instrument_id -> order_id -> (order_value_cny, wall_sec)
        # R5S2-01: 同行 sidecar 存 industry/issuer，保持 2 元组契约供存量测试拆包。
        # R5S3-01: sidecar 第三元存 asset_type；旧 2 元组仍可读（缺类型当空，不合成伪桶）。
        self._pending_buy_value: dict[str, dict[str, tuple[Any, ...]]] = defaultdict(dict)
        self._active_order_ids: set[str] = set()
        self._pending_buy_tags: dict[str, dict[str, tuple[str, ...]]] = defaultdict(dict)

        self._position_store = None
        self._market_data_view = None
        try:
            from my_trader_pkg.market.market_data_view import get_market_data_view
            from my_trader_pkg.position.position_source_of_truth import get_position_store

            self._position_store = get_position_store()
            self._market_data_view = get_market_data_view()
        except Exception as e:
            logger.debug("缓存 PositionStore / MarketDataView 失败: %s", e)

        if config_path is not None:
            self.load_config(config_path)

        env_path = env_str("MT_FUND_CONTRACT_PATH", "").strip()
        if env_path:
            if Path(env_path).exists():
                self.load_config(env_path)
            else:
                # BUG-DG-205（2026-08-17 D 组三轮审计）：env 已设但路径失效时
                # exists() 前置短路让内部 warning 永不触发——防线无声消失，须留痕。
                logger.warning(
                    "MT_FUND_CONTRACT_PATH 已设置但文件不存在: %s —— 基金合同投资限制"
                    "防线将以空规则（has_rules=False 全放行）运行，请核实路径",
                    env_path,
                )

        logger.info(
            "InvestmentRestrictionValidator 已就绪 | rules=%d | config=%s",
            len(self._rules),
            self._loaded_from or "未加载",
        )

    def close(self) -> None:
        """关闭审计文件句柄，释放资源.

        A-18 收敛 (2026-05-09): self._audit_file 已不再持有, AuditWriter
        持久化由 common.audit 集中管理 (含进程退出时 flush). close() 退化
        为 no-op 兼容 __exit__ / __del__ 调用方.
        """
        # SED-DG-203：_audit_file 恒 None 死块已删除；保留方法本体（显式 no-op）
        # 因 threadsafe_lazy_with_shutdown(shutdown=lambda v: v.close()) 消费其存在性。

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()

    def __del__(self) -> None:
        self.close()

    def load_config(self, path: str | Path) -> bool:
        """从 JSON 文件加载基金合同投资限制配置.

        Parameters
        ----------
        path : str | Path
            基金合同配置文件路径

        Returns
        -------
        bool
            加载成功返回 True
        """
        try:
            p = Path(path)
            if not p.exists():
                logger.warning("基金合同配置文件不存在: %s", p)
                return False

            with open(p, encoding="utf-8") as f:
                cfg = json.load(f)

            # 装配期读取名称缓存；订单持风险锁时只读取已装配的内存对象。
            name_provider = None
            prohibited = cfg.get("prohibited_securities", {})
            if prohibited.get("st_stocks") or prohibited.get("delisting_risk_stocks"):
                from my_trader_pkg.market.instrument_provider import get_instrument_provider

                name_provider = get_instrument_provider()

            with self._lock:
                old_config = self._config
                old_rules = dict(self._rules)
                old_from = self._loaded_from
                try:
                    self._config = cfg
                    self._rules.clear()
                    self._parse_asset_allocation(cfg)
                    self._parse_concentration_limits(cfg)
                    self._parse_liquidity_constraints(cfg)
                    self._parse_prohibited_securities(cfg)
                    self._parse_leverage_limits(cfg)
                    self._parse_derivatives_limits(cfg)
                    self._parse_related_party(cfg)
                    self._parse_restricted_securities(cfg)
                    self._parse_convertible_bond(cfg)
                    self._parse_ipo_subscription(cfg)
                    self._loaded_from = str(p)
                    self._security_name_provider = name_provider
                except Exception:
                    self._config = old_config
                    self._rules = old_rules
                    self._loaded_from = old_from
                    raise

            logger.info(
                "已加载基金合同配置: %s (%s) | rules=%d | loaded_from=%s",
                cfg.get("fund_name", "未知"),
                cfg.get("fund_code", "未知"),
                len(self._rules),
                p,
            )
            return True
        except Exception as e:
            logger.error("加载基金合同配置失败: %s", e)
            return False

    def requires_security_names(self) -> bool:
        """当前有效合同是否消费证券名称；供引擎周期刷新装配使用。"""
        with self._lock:
            rule = self._rules.get(RestrictionType.PROHIBITED_SECURITY)
            ps = self._config.get("prohibited_securities", {})
            return bool(
                rule is not None
                and rule.is_active
                and (ps.get("st_stocks") or ps.get("delisting_risk_stocks"))
            )

    def _parse_asset_allocation(self, cfg: dict[str, Any]) -> None:
        aa = cfg.get("asset_allocation", {})
        for asset_type, key_max, key_min, desc in [
            (
                "equity",
                RestrictionType.ASSET_ALLOCATION_EQUITY_MAX,
                RestrictionType.ASSET_ALLOCATION_EQUITY_MIN,
                "股票",
            ),
            ("fixed_income", RestrictionType.ASSET_ALLOCATION_FIXED_INCOME_MAX, None, "固定收益"),
        ]:
            section = aa.get(asset_type, {})
            max_r = _present_max(section, "max_ratio")
            if max_r is not None:
                self._rules[key_max] = RestrictionRule(
                    restriction_type=key_max,
                    max_value=max_r,
                    warn_ratio=_warn_ratio(
                        section.get("warn_ratio"), max_r * WARN_RATIO_DEFAULT_FACTOR
                    ),
                    description=section.get("description", f"{desc}资产上限"),
                )
            min_r = (
                _positive_finite(section["min_ratio"])
                if key_min and "min_ratio" in section
                else None
            )
            if key_min and min_r is not None:
                self._rules[key_min] = RestrictionRule(
                    restriction_type=key_min,
                    min_value=min_r,
                    warn_ratio=_warn_ratio(
                        section.get("warn_ratio_min"), min_r * WARN_RATIO_MIN_INFLATE_FACTOR
                    ),
                    description=section.get("description", f"{desc}资产下限"),
                )
        cash = aa.get("cash_equivalent", {})
        cash_min = _positive_finite(cash["min_ratio"]) if "min_ratio" in cash else None
        if cash_min is not None:
            self._rules[RestrictionType.ASSET_ALLOCATION_CASH_MIN] = RestrictionRule(
                restriction_type=RestrictionType.ASSET_ALLOCATION_CASH_MIN,
                min_value=cash_min,
                warn_ratio=_warn_ratio(
                    cash.get("warn_ratio_min"), cash_min * WARN_RATIO_MIN_INFLATE_FACTOR
                ),
                description=cash.get("description", "现金最低比例"),
            )

    def _parse_concentration_limits(self, cfg: dict[str, Any]) -> None:
        cl = cfg.get("concentration_limits", {})
        mapping = {
            "single_instrument": (
                RestrictionType.SINGLE_INSTRUMENT_NAV,
                "max_ratio_of_nav",
                "warn_ratio_of_nav",
            ),
            "single_instrument_free_float": (
                RestrictionType.SINGLE_INSTRUMENT_FREE_FLOAT,
                "max_ratio",
                None,
            ),
            "single_industry": (RestrictionType.SINGLE_INDUSTRY, "max_ratio", "warn_ratio"),
            "single_issuer": (RestrictionType.SINGLE_ISSUER, "max_ratio", "warn_ratio"),
            "top5_holdings": (RestrictionType.TOP5_HOLDINGS, "max_ratio", None),
            "top10_holdings": (RestrictionType.TOP10_HOLDINGS, "max_ratio", None),
        }
        for cfg_key, (rt, max_key, warn_key) in mapping.items():
            section = cl.get(cfg_key, {})
            limit_val = _present_max(section, max_key)
            if limit_val is None:
                continue
            default_warn = limit_val * (
                WARN_RATIO_NAV_FACTOR
                if rt == RestrictionType.SINGLE_INSTRUMENT_NAV
                else WARN_RATIO_DEFAULT_FACTOR
            )
            warn_raw = section.get(warn_key) if warn_key else None
            self._rules[rt] = RestrictionRule(
                restriction_type=rt,
                max_value=limit_val,
                warn_ratio=_warn_ratio(warn_raw, default_warn),
                description=section.get("description", ""),
            )

    def _parse_liquidity_constraints(self, cfg: dict[str, Any]) -> None:
        lc = cfg.get("liquidity_constraints", {})
        min_r = _positive_finite(lc.get("liquid_assets_min_ratio", 0))
        if min_r is not None:
            self._rules[RestrictionType.LIQUID_ASSETS_MIN] = RestrictionRule(
                restriction_type=RestrictionType.LIQUID_ASSETS_MIN,
                min_value=min_r,
                warn_ratio=min_r * WARN_RATIO_MIN_INFLATE_FACTOR,
                description=lc.get("description", "流动性资产最低比例"),
            )

    def _parse_prohibited_securities(self, cfg: dict[str, Any]) -> None:
        ps = cfg.get("prohibited_securities", {})
        if (
            ps.get("st_stocks")
            or ps.get("delisting_risk_stocks")
            or ps.get("excluded_instruments")
            or ps.get("excluded_issuers")
            or ps.get("excluded_industries")
        ):
            self._rules[RestrictionType.PROHIBITED_SECURITY] = RestrictionRule(
                restriction_type=RestrictionType.PROHIBITED_SECURITY,
                max_value=0.0,
                description=ps.get("description", "禁止投资证券"),
                # J3-B1 IRV-06（2026-09-28）：enforcement 在合同**顶层**（随附
                # fund_contract.json 实证），原代码在 prohibited_securities 节内
                # 嵌套查找 ⇒ 恒回退默认。顶层优先、节内兼容。
                severity=(cfg.get("enforcement") or ps.get("enforcement") or {}).get(
                    "violation_severity", "critical"
                ),
            )

    def _parse_leverage_limits(self, cfg: dict[str, Any]) -> None:
        ll = cfg.get("leverage_limits", {})
        pr = ll.get("pledge_repo", {})
        pr_max = _present_max(pr, "max_ratio_of_nav")
        if pr_max is not None:
            self._rules[RestrictionType.LEVERAGE_PLEDGE_REPO] = RestrictionRule(
                restriction_type=RestrictionType.LEVERAGE_PLEDGE_REPO,
                max_value=pr_max,
                warn_ratio=_warn_ratio(pr.get("warn_ratio"), pr_max * WARN_RATIO_DEFAULT_FACTOR),
                description=pr.get("description", "质押式回购上限"),
            )
        mt = ll.get("margin_trading", {})
        # 键存在即装：0 = 全面禁止融资，不得走 _positive_finite 丢掉规则。
        mt_max = _finite_number(mt.get("max_ratio_of_nav")) if "max_ratio_of_nav" in mt else None
        if mt_max is not None:
            self._rules[RestrictionType.LEVERAGE_MARGIN] = RestrictionRule(
                restriction_type=RestrictionType.LEVERAGE_MARGIN,
                max_value=mt_max,
                warn_ratio=_warn_ratio(mt.get("warn_ratio"), mt_max * WARN_RATIO_DEFAULT_FACTOR),
                description=mt.get("description", "融资融券上限"),
            )

    def _parse_derivatives_limits(self, cfg: dict[str, Any]) -> None:
        dl = cfg.get("derivatives_limits", {})
        sif = dl.get("stock_index_futures", {})
        long_max = _present_max(sif, "max_long_exposure_ratio")
        if long_max is not None:
            self._rules[RestrictionType.DERIVATIVE_FUTURES_LONG] = RestrictionRule(
                restriction_type=RestrictionType.DERIVATIVE_FUTURES_LONG,
                max_value=long_max,
                warn_ratio=_warn_ratio(sif.get("warn_ratio"), long_max * WARN_RATIO_DEFAULT_FACTOR),
                description=sif.get("description", "股指期货多头") + "（多头）",
            )
        short_max = _present_max(sif, "max_short_exposure_ratio")
        if short_max is not None:
            self._rules[RestrictionType.DERIVATIVE_FUTURES_SHORT] = RestrictionRule(
                restriction_type=RestrictionType.DERIVATIVE_FUTURES_SHORT,
                max_value=short_max,
                warn_ratio=_warn_ratio(
                    sif.get("warn_ratio"), short_max * WARN_RATIO_DEFAULT_FACTOR
                ),
                description=sif.get("description", "股指期货") + "（空头）",
            )
        opt = dl.get("options", {})
        prem_max = _present_max(opt, "max_premium_ratio")
        if prem_max is not None:
            self._rules[RestrictionType.DERIVATIVE_OPTIONS_PREMIUM] = RestrictionRule(
                restriction_type=RestrictionType.DERIVATIVE_OPTIONS_PREMIUM,
                max_value=prem_max,
                warn_ratio=_warn_ratio(opt.get("warn_ratio"), prem_max * WARN_RATIO_DEFAULT_FACTOR),
                description=opt.get("description", "期权权利金上限"),
            )

    def _parse_related_party(self, cfg: dict[str, Any]) -> None:
        rp = cfg.get("related_party", {})
        max_r = _present_max(rp, "max_ratio_of_nav")
        if max_r is not None:
            self._rules[RestrictionType.RELATED_PARTY] = RestrictionRule(
                restriction_type=RestrictionType.RELATED_PARTY,
                max_value=max_r,
                warn_ratio=_warn_ratio(rp.get("warn_ratio"), max_r * WARN_RATIO_DEFAULT_FACTOR),
                description=rp.get("description", "关联交易上限"),
            )

    def _parse_restricted_securities(self, cfg: dict[str, Any]) -> None:
        rs = cfg.get("restricted_securities_trading", {})
        ipo_max = _present_max(rs, "ipo_lockup_max_ratio")
        if ipo_max is not None:
            self._rules[RestrictionType.RESTRICTED_IPO_LOCKUP] = RestrictionRule(
                restriction_type=RestrictionType.RESTRICTED_IPO_LOCKUP,
                max_value=ipo_max,
                warn_ratio=_warn_ratio(rs.get("warn_ratio"), ipo_max * WARN_RATIO_DEFAULT_FACTOR),
                description=rs.get("description", "IPO锁定期") + "（IPO锁定期）",
            )
        dr_max = _present_max(rs, "delisting_relist_max_ratio")
        if dr_max is not None:
            self._rules[RestrictionType.RESTRICTED_DELISTING_RELIST] = RestrictionRule(
                restriction_type=RestrictionType.RESTRICTED_DELISTING_RELIST,
                max_value=dr_max,
                warn_ratio=_warn_ratio(rs.get("warn_ratio"), dr_max * WARN_RATIO_DEFAULT_FACTOR),
                description=rs.get("description", "退市重新上市") + "（退市重新上市）",
            )

    def _parse_convertible_bond(self, cfg: dict[str, Any]) -> None:
        cb = cfg.get("convertible_bond_limits", {})
        max_r = _present_max(cb, "max_ratio_of_nav")
        if max_r is not None:
            self._rules[RestrictionType.CONVERTIBLE_BOND] = RestrictionRule(
                restriction_type=RestrictionType.CONVERTIBLE_BOND,
                max_value=max_r,
                warn_ratio=_warn_ratio(cb.get("warn_ratio"), max_r * WARN_RATIO_DEFAULT_FACTOR),
                description=cb.get("description", "可转债上限"),
            )

    def _parse_ipo_subscription(self, cfg: dict[str, Any]) -> None:
        ipo = cfg.get("ipo_subscription", {})
        max_r = _positive_finite(ipo.get("max_subscription_ratio", 0))
        if max_r is not None:
            self._rules[RestrictionType.IPO_SUBSCRIPTION] = RestrictionRule(
                restriction_type=RestrictionType.IPO_SUBSCRIPTION,
                max_value=max_r,
                warn_ratio=_warn_ratio(ipo.get("warn_ratio"), max_r * WARN_RATIO_DEFAULT_FACTOR),
                description=ipo.get("description", "新股申购上限"),
            )

    def set_total_nav(self, nav: float) -> None:
        """设置基金资产净值（NAV）.

        Parameters
        ----------
        nav : float
            基金资产净值（CNY 元）.
        """
        with self._lock:
            # 非有限 NAV(inf/nan)守卫:max(0.0, inf)==inf 会让下游所有 eq/nav 比值变 0
            # → 静默放行超限单(fail-open)。归 0 使下游 nav<=0 安全拒单(fail-closed)。
            self._total_nav = nav if (nav > 0 and math.isfinite(nav)) else 0.0

    def update_position(
        self,
        instrument_id: str,
        market_value: float,
        *,
        asset_type: str = "equity",
        industry: str = "",
        issuer: str = "",
        is_liquid: bool = False,
        is_prohibited: bool = False,
        is_related_party: bool = False,
        is_ipo_locked: bool = False,
        free_float_market_cap: float = 0.0,
    ) -> None:
        """更新持仓信息.

        Parameters
        ----------
        instrument_id : str
            标的代码.
        market_value : float
            持仓市值.设为 0 或负数表示移除.
        asset_type : str
            资产类型：equity / fixed_income / cash / derivative / convertible_bond / other.
        industry : str
            所属行业.
        issuer : str
            发行人.
        is_liquid : bool
            是否为流动性资产.
        is_prohibited : bool
            是否为禁止投资的证券.
        is_related_party : bool
            是否为关联方.
        is_ipo_locked : bool
            是否为IPO锁定期证券.
        free_float_market_cap : float
            该股票的流通市值.
        """
        with self._lock:
            if market_value <= 0:
                self._position_metadata.pop(instrument_id, None)
            else:
                # D-01 (Phase 2): market_value 写入 ``_stale_mv`` 作为 PositionStore
                # 不可用时的兜底市值 (主要服务于测试场景与启动初始化).
                # 生产路径优先 PositionStore × MarketDataView, 见 _compute_position_mv_unlocked.
                self._position_metadata[instrument_id] = {
                    "_stale_mv": float(market_value),
                    "asset_type": asset_type,
                    "industry": industry,
                    "issuer": issuer,
                    "is_liquid": is_liquid,
                    "is_prohibited": is_prohibited,
                    "is_related_party": is_related_party,
                    "is_ipo_locked": is_ipo_locked,
                    "free_float_market_cap": free_float_market_cap,
                }
            self._recalc_totals()

    def remove_position(self, instrument_id: str) -> None:
        with self._lock:
            self._position_metadata.pop(instrument_id, None)
            self._recalc_totals()

    def set_instrument_metadata(
        self,
        instrument_id: str,
        *,
        asset_type: str = "equity",
        industry: str = "",
        issuer: str = "",
        is_prohibited: bool = False,
        is_related_party: bool = False,
        is_ipo_locked: bool = False,
        free_float_market_cap: float = 0.0,
    ) -> None:
        """登记标的静态合规元数据 (无持仓亦可), 供 pipeline ctx 预填与 check_can_order 使用."""
        with self._lock:
            self._instrument_metadata[instrument_id] = {
                "asset_type": asset_type,
                "industry": industry,
                "issuer": issuer,
                "is_prohibited": is_prohibited,
                "is_related_party": is_related_party,
                "is_ipo_locked": is_ipo_locked,
                "free_float_market_cap": free_float_market_cap,
            }

    # ─── D-01 Phase 2 helpers (2026-05-09) ────────────────────────────────
    # 测试用 _stage_positions monkeypatch 这几个方法即可隔离 PositionStore + MDV.

    def _get_price(self, instrument_id: str) -> float | None:
        if self._market_data_view is None:
            return None
        try:
            return self._market_data_view.get_price_or_none(instrument_id)  # type: ignore[return-value]
        except Exception:
            return None

    def _compute_position_mv_unlocked(self, instrument_id: str) -> float | None:
        """单标的市值. 优先 PositionStore × MDV; 兜底 _stale_mv; 不可知 → ``None``.

        债-11 (2026-09-14): 有仓但(无行情价 且 _stale_mv<=0)时, 旧实现静默
        返回 ``0.0`` → 集中度分母按零存量估算 → SINGLE_INSTRUMENT_NAV 被
        绕过(fail-open, 违 pool_write_retract_guard §0「失败≠空结论」)。
        返回 ``None`` = 市值不可知, 由 BUY 方向消费点 fail-closed;
        真空仓(store 无快照)仍返回 ``0.0``(确定无存量, 不误拦新开仓),
        有仓卖出方向不受影响(降险不误拒)。
        """
        had_position = False
        fallback_reason: str | None = None
        if self._position_store is not None:
            try:
                snap = self._position_store.get(instrument_id)
                if snap is not None:
                    qty = abs(float(getattr(snap, "net_quantity", 0)))
                    if qty > 0:
                        had_position = True
                        price = self._get_price(instrument_id)
                        if price is not None:
                            return float(price) * qty
                        fallback_reason = "无行情价"
            except Exception as e:
                # 审计 2026-09-14（钱侧批 5 MS-A-04）：有仓缺价 / store 读取异常时
                # 静默回退 _stale_mv（多为登记时的最后已知市值）→ 集中度分母低估且
                # 无任何留痕。对齐 _compute_total_value_unlocked 同款告警：回退必须
                # 让运维可见（行为不变，仅补留痕）。
                had_position = True
                fallback_reason = f"PositionStore 读取异常: {e}"
        meta = self._position_metadata.get(instrument_id, {})
        stale = float(meta.get("_stale_mv", 0.0))
        if had_position and fallback_reason is not None:
            logger.warning(
                "InvestmentRestrictions 持仓 %s 市值回退 _stale_mv=%.2f（%s），"
                "集中度/净值口径可能失真（请核实行情订阅/停牌状态）",
                instrument_id,
                stale,
                fallback_reason,
            )
        if had_position and fallback_reason is not None and stale <= 0.0:
            return None
        return stale

    def _compute_total_value_unlocked(self) -> float:
        """组合总市值. 走 PositionStore 已知标的 + _position_metadata 兜底标的."""
        seen: set[str] = set()
        total = 0.0
        if self._position_store is not None:
            try:
                for iid, qty in self._position_store.get_net_positions().items():
                    seen.add(iid)
                    price = self._get_price(iid)
                    if price is not None:
                        # MDV.get_price_or_none 返回 Decimal, 必须先 float() 再与
                        # float(qty) 相乘; 漏写 float() 会触发 float×Decimal TypeError,
                        # 被下方 except 吞掉致总市值静默归零 (风控 fail-open).
                        total += abs(float(qty)) * float(price)
                    else:
                        meta = self._position_metadata.get(iid, {})
                        total += float(meta.get("_stale_mv", 0.0))
            except Exception as e:
                # 收窄: 不再静默吞算术/类型编程错误, 至少记一次告警以暴露 fail-open.
                logger.warning("_compute_total_value_unlocked 计算异常, 总市值可能低估: %s", e)
        # 仅在 _position_metadata 中的 (PositionStore 不知道) 用兜底市值.
        for iid, meta in self._position_metadata.items():
            if iid not in seen:
                total += float(meta.get("_stale_mv", 0.0))
        return total

    def _iter_positions_unlocked(self) -> Iterator[tuple[str, float, dict[str, Any]]]:
        """遍历所有持仓, yield (iid, mv, meta).

        合并 PositionStore (生产权威) 与 _position_metadata (测试 / metadata 持有方).
        """
        seen: set[str] = set()
        if self._position_store is not None:
            try:
                for iid, qty in self._position_store.get_net_positions().items():
                    seen.add(iid)
                    meta = self._position_metadata.get(iid, {})
                    price = self._get_price(iid)
                    mv = (
                        # 同 _compute_total_value_unlocked: price 为 Decimal,
                        # 必须 float() 后再与 float(qty) 相乘, 否则 float×Decimal
                        # TypeError 被吞掉, store 持仓将不被 yield (风控 fail-open).
                        abs(float(qty)) * float(price)
                        if price is not None
                        else float(meta.get("_stale_mv", 0.0))
                    )
                    yield iid, mv, meta
            except Exception as e:
                # 收窄: 不再静默吞算术/类型编程错误, 至少记一次告警以暴露 fail-open.
                logger.warning(
                    "_iter_positions_unlocked 遍历 PositionStore 异常, 部分持仓可能漏算: %s",
                    e,
                )
        for iid, meta in self._position_metadata.items():
            if iid in seen:
                continue
            yield iid, float(meta.get("_stale_mv", 0.0)), meta

    def _compute_asset_type_total_unlocked(self) -> dict[str, float]:
        """按 asset_type 聚合市值."""
        totals: dict[str, float] = {}
        for _iid, mv, meta in self._iter_positions_unlocked():
            at = meta.get("asset_type", "equity")
            totals[at] = totals.get(at, 0.0) + mv
        return totals

    def _recalc_totals(self) -> None:
        """D-01 (2026-05-09): _asset_type_total 从可变缓存改为按需计算缓存.

        本函数保持调用接口不变, 内部走 _compute_asset_type_total_unlocked.
        现金 = total_nav - sum(其他资产).
        """
        totals = self._compute_asset_type_total_unlocked()
        total_mv = sum(totals.values())
        # 重置已知 key, 写入新值.
        for k in self._asset_type_total:
            self._asset_type_total[k] = totals.get(k, 0.0)
        # 加入 totals 中新出现的 key (如 derivative_long, pledge_repo 等).
        for k, v in totals.items():
            if k not in self._asset_type_total:
                self._asset_type_total[k] = v
        if self._total_nav > 0:
            self._asset_type_total["cash"] = max(0.0, self._total_nav - total_mv)

    def get_asset_allocation(self) -> dict[str, float]:
        with self._lock:
            self._recalc_totals()
            result = dict(self._asset_type_total)
            if self._total_nav > 0:
                total_mv = sum(mv for _iid, mv, _meta in self._iter_positions_unlocked())
                result["cash"] = max(0.0, self._total_nav - total_mv)
            return result

    def has_rules(self) -> bool:
        """检查是否已加载投资限制规则（线程安全）."""
        with self._lock:
            return len(self._rules) > 0

    def _expire_pending_buy_unlocked(self, instrument_id: str | None = None) -> None:
        now = clock.wall_sec()
        inst_keys = (
            [instrument_id] if instrument_id is not None else list(self._pending_buy_value.keys())
        )
        for inst in inst_keys:
            pending = self._pending_buy_value.get(inst)
            if not pending:
                continue
            expired = [
                oid
                for oid, entry in pending.items()
                if oid not in self._active_order_ids
                and now - _pending_entry_ts(entry) > self._RESERVE_TTL_SEC
            ]
            tags = self._pending_buy_tags.get(inst)
            for oid in expired:
                del pending[oid]
                if tags is not None:
                    tags.pop(oid, None)
            if not pending:
                self._pending_buy_value.pop(inst, None)
                self._pending_buy_tags.pop(inst, None)

    def _sum_pending_buy_value_unlocked(self, instrument_id: str) -> float:
        return sum(
            _pending_entry_value(entry)
            for entry in self._pending_buy_value.get(instrument_id, {}).values()
        )

    def _sum_all_pending_buy_value_unlocked(self) -> float:
        return sum(
            _pending_entry_value(entry)
            for pending in self._pending_buy_value.values()
            for entry in pending.values()
        )

    def _sum_pending_equity_like_unlocked(self) -> float:
        """股票敞口在途：只计 equity 与空类型（存量 2 元组无 sidecar 仍计入股票）。"""
        total = 0.0
        for inst, pending in self._pending_buy_value.items():
            for oid, entry in pending.items():
                asset_type = self._pending_asset_type_unlocked(inst, oid)
                if asset_type in ("", "equity"):
                    total += _pending_entry_value(entry)
        return total

    def _pending_tag_unlocked(
        self, inst: str, order_id: str, entry: tuple[Any, ...], key: str
    ) -> str:
        sidecar = self._pending_buy_tags.get(inst, {}).get(order_id)
        if sidecar:
            tagged = sidecar[0] if key == "industry" else sidecar[1]
            if tagged:
                return tagged
        tagged = (
            _pending_entry_industry(entry) if key == "industry" else _pending_entry_issuer(entry)
        )
        if tagged:
            return tagged
        meta = self._position_metadata.get(inst, {})
        if meta.get(key):
            return str(meta[key])
        inst_meta = self._instrument_metadata.get(inst, {})
        return str(inst_meta.get(key, "") or "")

    def _pending_asset_type_unlocked(self, inst: str, order_id: str) -> str:
        sidecar = self._pending_buy_tags.get(inst, {}).get(order_id)
        if sidecar and len(sidecar) >= 3 and sidecar[2]:
            return str(sidecar[2])
        meta = self._position_metadata.get(inst, {})
        if meta.get("asset_type"):
            return str(meta["asset_type"])
        inst_meta = self._instrument_metadata.get(inst, {})
        return str(inst_meta.get("asset_type", "") or "")

    def _sum_pending_by_asset_type_unlocked(self, asset_type: str) -> float:
        """按 asset_type 合计全部在途预扣（含同标的）。空类型不匹配（不合成伪桶）。"""
        if not asset_type:
            return 0.0
        total = 0.0
        for inst, pending in self._pending_buy_value.items():
            for oid, entry in pending.items():
                if self._pending_asset_type_unlocked(inst, oid) == asset_type:
                    total += _pending_entry_value(entry)
        return total

    def _projected_asset_type_mv_unlocked(
        self,
        bucket: str,
        order_asset: str,
        order_value: float,
        is_buy: bool,
    ) -> float:
        """资产桶投影：仅同类型订单累加；BUY 再计入同类型在途，SELL 只减本笔。"""
        current = self._asset_type_total.get(bucket, 0)
        if order_asset != bucket:
            return current
        if is_buy:
            return current + order_value + self._sum_pending_by_asset_type_unlocked(bucket)
        return current - order_value

    def _sum_other_pending_by_tag_unlocked(
        self,
        exclude_instrument: str,
        *,
        industry: str | None = None,
        issuer: str | None = None,
    ) -> float:
        """跨标的在途预扣按行业/发行人合计（排除当前标的，避免与 effective 双计）。

        空 target 不匹配空串（BUG-DG-202）；无当前标的（snapshot）不计在途。
        """
        if not exclude_instrument:
            return 0.0
        total = 0.0
        for inst, pending in self._pending_buy_value.items():
            if inst == exclude_instrument:
                continue
            for oid, entry in pending.items():
                industry_hit = bool(industry) and (
                    self._pending_tag_unlocked(inst, oid, entry, "industry") == industry
                )
                issuer_hit = bool(issuer) and (
                    self._pending_tag_unlocked(inst, oid, entry, "issuer") == issuer
                )
                if industry_hit or issuer_hit:
                    total += _pending_entry_value(entry)
        return total

    def _merge_other_pending_into_hypothetical_unlocked(
        self,
        hypothetical: dict[str, float],
        exclude_instrument: str,
    ) -> None:
        """把其他标的在途预扣并入 TOP5/TOP10 投影。无当前标的（snapshot）不并入。"""
        if not exclude_instrument:
            return
        for inst, pending in self._pending_buy_value.items():
            if inst == exclude_instrument:
                continue
            extra = sum(_pending_entry_value(entry) for entry in pending.values())
            if extra:
                hypothetical[inst] = hypothetical.get(inst, 0.0) + extra

    def release_pending_buy(self, instrument_id: str, order_id: str) -> None:
        """释放 BUY 侧在途名义金额预扣 (订单终态时由 cleanup 驱动)."""
        if not order_id:
            return
        with self._lock:
            self._active_order_ids.discard(order_id)
            pending = self._pending_buy_value.get(instrument_id, {})
            pending.pop(order_id, None)
            tags = self._pending_buy_tags.get(instrument_id)
            if tags is not None:
                tags.pop(order_id, None)
                if not tags:
                    self._pending_buy_tags.pop(instrument_id, None)
            if not pending and instrument_id in self._pending_buy_value:
                del self._pending_buy_value[instrument_id]

    def mark_order_active(self, instrument_id: str, order_id: str) -> None:
        """发往柜台前固定预占；结果未知或已接受均不能按本地 TTL 释放。"""
        with self._lock:
            if order_id in self._pending_buy_value.get(instrument_id, {}):
                self._active_order_ids.add(order_id)

    def check_can_order_and_reserve(
        self,
        instrument_id: str,
        order_value: float,
        side: str,
        *,
        order_id: str,
        asset_type: str = "equity",
        industry: str = "",
        issuer: str = "",
        is_prohibited: bool = False,
        is_related_party: bool = False,
        is_ipo_locked: bool = False,
        free_float_market_cap: float = 0.0,
        total_nav: float | None = None,
    ) -> RestrictionCheckResult:
        """check_can_order + BUY 在途预扣原子操作 (BUG-R01 修复, 2026-06-19).

        与 EnginePositionGuard.check_can_open_and_reserve 对称: 同一 ``self._lock`` 内
        完成合规校验与预扣, 防止并发买单穿透单标/资产集中度上限.
        """
        with self._lock:
            self._expire_pending_buy_unlocked()
            result = self._check_can_order_unlocked(
                instrument_id,
                order_value,
                side,
                asset_type=asset_type,
                industry=industry,
                issuer=issuer,
                is_prohibited=is_prohibited,
                is_related_party=is_related_party,
                is_ipo_locked=is_ipo_locked,
                free_float_market_cap=free_float_market_cap,
                total_nav=total_nav,
            )
            if result.allowed and str(side).upper() in ("BUY", "1") and order_id:
                self._pending_buy_value[instrument_id][order_id] = (
                    float(order_value),
                    clock.wall_sec(),
                )
                self._pending_buy_tags[instrument_id][order_id] = (
                    industry or "",
                    issuer or "",
                    asset_type or "",
                )
            return result

    def check_can_order(
        self,
        instrument_id: str,
        order_value: float,
        side: str,
        *,
        asset_type: str = "equity",
        industry: str = "",
        issuer: str = "",
        is_prohibited: bool = False,
        is_related_party: bool = False,
        is_ipo_locked: bool = False,
        free_float_market_cap: float = 0.0,
        total_nav: float | None = None,
    ) -> RestrictionCheckResult:
        """事前投资限制合规校验.

        在发出订单前调用，检查是否违反基金合同投资限制.

        Parameters
        ----------
        instrument_id : str
            标的代码.
        order_value : float
            订单名义金额（CNY 元）.
        side : str
            方向：BUY / SELL；数字 ``"1"`` 与 BUY 同口径。
        asset_type : str
            资产类型.
        industry : str
            所属行业.
        issuer : str
            发行人.
        is_prohibited : bool
            是否为禁止投资证券.
        is_related_party : bool
            是否为关联方.
        is_ipo_locked : bool
            是否为IPO锁定期证券.
        free_float_market_cap : float
            该股票的流通市值.
        total_nav : float | None
            当前基金资产净值.为 None 时使用内部跟踪值.

        Returns
        -------
        RestrictionCheckResult
            校验结果.``allowed=True`` 表示通过，可下单.
        """
        with self._lock:
            self._expire_pending_buy_unlocked()
            return self._check_can_order_unlocked(
                instrument_id,
                order_value,
                side,
                asset_type=asset_type,
                industry=industry,
                issuer=issuer,
                is_prohibited=is_prohibited,
                is_related_party=is_related_party,
                is_ipo_locked=is_ipo_locked,
                free_float_market_cap=free_float_market_cap,
                total_nav=total_nav,
            )

    def _check_can_order_unlocked(
        self,
        instrument_id: str,
        order_value: float,
        side: str,
        *,
        asset_type: str = "equity",
        industry: str = "",
        issuer: str = "",
        is_prohibited: bool = False,
        is_related_party: bool = False,
        is_ipo_locked: bool = False,
        free_float_market_cap: float = 0.0,
        total_nav: float | None = None,
    ) -> RestrictionCheckResult:
        """``check_can_order`` / ``check_can_order_and_reserve`` 共享逻辑 (调用方已持锁)."""
        result = RestrictionCheckResult()
        checks: list[SingleCheckResult] = []

        self._recalc_totals()
        nav = total_nav if total_nav is not None else self._total_nav
        # inf/nan 守卫(含 total_nav 参数注入路径,绕过 set_total_nav 的归一):
        # nav==inf 时 `nav <= 0` 为 False 会放行,改为"正且有限"才通过,否则走下面安全拒单。
        if not (nav > 0 and math.isfinite(nav)):
            logger.error(
                "NAV 未设置或无效 (nav=%s)，无法进行投资限制校验，安全拒单",
                nav,
            )
            result.allowed = False
            result.block_reason = "NAV 未初始化，无法进行投资限制校验"
            result.violations.append(
                SingleCheckResult(
                    restriction_type=RestrictionType.ASSET_ALLOCATION_EQUITY_MAX,
                    allowed=False,
                    severity="violation",
                    detail="NAV 未初始化，投资限制校验不可用，安全拒单",
                )
            )
            self._record_audit("VIOLATION", instrument_id, [result.block_reason])
            return result

        # R5Z3-01：order_value=NaN 使所有 ratio > max 恒假，限额零效力，
        # 且 check_can_order_and_reserve 会把 NaN 写入在途预扣毒化后续有限单。
        try:
            order_value_f = float(order_value)
        except (TypeError, ValueError):
            order_value_f = float("nan")
        if not math.isfinite(order_value_f):
            logger.error(
                "order_value 非有限 (order_value=%s)，无法进行投资限制校验，安全拒单",
                order_value,
            )
            result.allowed = False
            result.block_reason = "order_value 非有限，无法进行投资限制校验"
            result.violations.append(
                SingleCheckResult(
                    restriction_type=RestrictionType.ASSET_ALLOCATION_EQUITY_MAX,
                    allowed=False,
                    severity="violation",
                    detail="order_value 非有限，投资限制校验不可用，安全拒单",
                )
            )
            self._record_audit("VIOLATION", instrument_id, [result.block_reason])
            return result

        # 与预扣层 / compliance_limits / engine_position_guard / risk_pipeline 对齐：
        # xtquant 数字方向 "1" 归 BUY，否则买向限额整组被跳过。
        actual_side = str(side).upper()
        is_buy = actual_side in ("BUY", "1")
        extra_pending_same_inst = (
            self._sum_pending_buy_value_unlocked(instrument_id) if is_buy else 0.0
        )

        if not is_buy:
            existing_mv = self._compute_position_mv_unlocked(instrument_id)
            # 债-11: existing_mv 可为 None(有仓但市值不可知) —— or 0 收敛后再比,
            # 下方 store qty>0 补查兜住「无价但有仓」的卖出放行(降险不误拒)。
            existing = (existing_mv or 0.0) > 0 or instrument_id in self._position_metadata
            if not existing and self._position_store is not None:
                try:
                    snap = self._position_store.get(instrument_id)
                    if snap is not None and abs(float(getattr(snap, "net_quantity", 0))) > 0:
                        existing = True
                except Exception:
                    logger.debug("快照读取失败，按无持仓继续: %r", instrument_id, exc_info=True)
                    pass
            if not existing:
                result.allowed = False
                result.block_reason = f"无法卖出: {instrument_id} 不在持仓中"
                result.violations.append(
                    SingleCheckResult(
                        restriction_type=RestrictionType.SINGLE_INSTRUMENT_NAV,
                        allowed=False,
                        severity="violation",
                        detail=result.block_reason,
                    )
                )
                self._record_audit("VIOLATION", instrument_id, [result.block_reason])
                return result

        _BUY_ONLY_RULES = frozenset(
            {
                RestrictionType.SINGLE_INSTRUMENT_NAV,
                RestrictionType.SINGLE_INSTRUMENT_FREE_FLOAT,
                RestrictionType.SINGLE_INDUSTRY,
                RestrictionType.SINGLE_ISSUER,
                RestrictionType.TOP5_HOLDINGS,
                RestrictionType.TOP10_HOLDINGS,
                RestrictionType.ASSET_ALLOCATION_EQUITY_MAX,
                RestrictionType.ASSET_ALLOCATION_FIXED_INCOME_MAX,
                RestrictionType.LEVERAGE_PLEDGE_REPO,
                RestrictionType.DERIVATIVE_FUTURES_LONG,
                RestrictionType.DERIVATIVE_FUTURES_SHORT,
                RestrictionType.CONVERTIBLE_BOND,
                RestrictionType.IPO_SUBSCRIPTION,
                RestrictionType.LEVERAGE_MARGIN,
                RestrictionType.DERIVATIVE_OPTIONS_PREMIUM,
                RestrictionType.RESTRICTED_DELISTING_RELIST,
                RestrictionType.RELATED_PARTY,
                RestrictionType.RESTRICTED_IPO_LOCKUP,
            }
        )

        for rt, rule in self._rules.items():
            if not rule.is_active:
                continue
            if not is_buy and rt in _BUY_ONLY_RULES:
                continue

            sc = self._check_single_rule(
                rt,
                rule,
                instrument_id,
                order_value,
                nav,
                asset_type,
                industry,
                issuer,
                is_prohibited,
                is_related_party,
                is_ipo_locked,
                free_float_market_cap,
                is_buy=is_buy,
                extra_pending_buy_value=extra_pending_same_inst,
            )
            checks.append(sc)
            if sc.severity == "violation":
                if not sc.allowed:
                    result.allowed = False
                    result.violations.append(sc)
                    result.block_reason = result.block_reason or sc.detail
            elif sc.severity == "warning":
                result.warnings.append(sc)

        result.checks = checks

        if result.violations:
            self._record_audit("VIOLATION", instrument_id, [v.detail for v in result.violations])
        if result.warnings:
            self._record_audit("WARNING", instrument_id, [w.detail for w in result.warnings])

        return result

    # ─── 统一检查接口（D-12: AbstractGuard._do_check 实现）────────

    def _do_check(self, *args: Any, **kwargs: Any) -> Any:
        """事前检查 — AbstractGuard.check() 入口.

        AbstractGuard.check() 已加 self._lock (RLock), check_can_order
        的内部 ``with self._lock`` 同线程可重入, 安全。返回 GuardResult
        而非 RestrictionCheckResult, 与其他守卫体系统一; 调用方仍可用
        ``check_can_order`` 直接拿 RestrictionCheckResult.
        """
        instrument_id = (
            kwargs["instrument_id"]
            if "instrument_id" in kwargs
            else kwargs["inst_id"]
            if "inst_id" in kwargs
            else (args[0] if args else "")
        )
        order_value = (
            kwargs.get("order_value")
            if kwargs.get("order_value") is not None
            else kwargs.get("mv")
            if kwargs.get("mv") is not None
            else (args[1] if len(args) > 1 else 0.0)
        )
        side = kwargs.get("side") or (args[2] if len(args) > 2 else "BUY")
        cr = self.check_can_order(
            instrument_id=instrument_id,
            order_value=order_value,  # type: ignore[arg-type]
            side=side,
            asset_type=kwargs.get("asset_type", "equity"),
            industry=kwargs.get("industry", ""),
            issuer=kwargs.get("issuer", ""),
            is_prohibited=kwargs.get("is_prohibited", False),
            is_related_party=kwargs.get("is_related_party", False),
            is_ipo_locked=kwargs.get("is_ipo_locked", False),
            free_float_market_cap=kwargs.get("free_float_market_cap", 0.0),
            total_nav=kwargs.get("total_nav"),
        )
        return cr.to_guard_result(guard_name=self._guard_name)

    def _check_single_rule(
        self,
        rt: RestrictionType,
        rule: RestrictionRule,
        instrument_id: str,
        order_value: float,
        nav: float,
        asset_type: str,
        industry: str,
        issuer: str,
        is_prohibited: bool,
        is_related_party: bool,
        is_ipo_locked: bool,
        free_float_market_cap: float,
        *,
        is_buy: bool = True,
        extra_pending_buy_value: float = 0.0,
    ) -> SingleCheckResult:
        """单项限制校验."""
        effective_buy_value = order_value + (extra_pending_buy_value if is_buy else 0.0)
        # CASH_MIN：全部在途都耗现金。EQUITY_MAX：只计股票/空类型在途，固收等不得膨胀股票敞口。
        total_pending_cash = self._sum_all_pending_buy_value_unlocked() if is_buy else 0.0
        total_pending_equity = self._sum_pending_equity_like_unlocked() if is_buy else 0.0
        max_val: float = rule.max_value or 0.0
        min_val: float = rule.min_value or 0.0
        warn_ratio: float = rule.warn_ratio or 0.0
        sc = SingleCheckResult(restriction_type=rt, limit_value=max_val or min_val or 0)

        if rt == RestrictionType.ASSET_ALLOCATION_EQUITY_MAX:
            if is_buy:
                current_eq = self._asset_type_total.get("equity", 0) + (
                    order_value + total_pending_equity if asset_type == "equity" else 0
                )
            else:
                current_eq = self._asset_type_total.get("equity", 0) - (
                    order_value if asset_type == "equity" else 0
                )
            current_ratio = current_eq / nav if nav > 0 else 0
            sc.current_value = current_ratio
            sc.limit_value = max_val or 0
            if current_ratio > max_val:
                sc.allowed = False
                sc.severity = "violation"
                sc.detail = f"股票资产比例超限: {current_ratio:.1%} > {max_val:.1%} (上限)"
            elif warn_ratio and current_ratio > warn_ratio:
                sc.severity = "warning"
                sc.detail = f"股票资产比例预警: {current_ratio:.1%} > {warn_ratio:.1%}"

        elif rt == RestrictionType.ASSET_ALLOCATION_EQUITY_MIN:
            pre_eq = self._asset_type_total.get("equity", 0)
            current_eq = pre_eq
            if asset_type == "equity":
                if is_buy:
                    current_eq += order_value
                else:
                    current_eq -= order_value
            pre_ratio = pre_eq / nav if nav > 0 else 0
            current_ratio = current_eq / nav if nav > 0 else 0
            sc.current_value = current_ratio
            sc.limit_value = min_val or 0
            # 已低于下限时 SELL 放行 de-risk, BUY 放行补仓 (即使单笔不足以回到下限).
            # 仅当合规区间内 SELL 会恶化至低于下限时拦截.
            if pre_ratio < min_val:
                pass
            elif current_ratio < min_val:
                sc.allowed = False
                sc.severity = "violation"
                sc.detail = f"股票资产比例低于下限: {current_ratio:.1%} < {min_val:.1%} (下限)"

        elif rt == RestrictionType.ASSET_ALLOCATION_FIXED_INCOME_MAX:
            current_fi = self._projected_asset_type_mv_unlocked(
                "fixed_income", asset_type, order_value, is_buy
            )
            current_ratio = current_fi / nav if nav > 0 else 0
            sc.current_value = current_ratio
            sc.limit_value = max_val or 0
            if current_ratio > max_val:
                sc.allowed = False
                sc.severity = "violation"
                sc.detail = f"固定收益资产比例超限: {current_ratio:.1%} > {max_val:.1%} (上限)"

        elif rt == RestrictionType.ASSET_ALLOCATION_CASH_MIN:
            projected_cash = self._asset_type_total.get("cash", 0)
            if is_buy:
                projected_cash -= order_value + total_pending_cash
            else:
                projected_cash += order_value
            cash_ratio = projected_cash / nav if nav > 0 else 0
            sc.current_value = cash_ratio
            sc.limit_value = min_val or 0
            if cash_ratio < min_val:
                sc.allowed = False
                sc.severity = "violation"
                sc.detail = f"现金比例不足: {cash_ratio:.1%} < {min_val:.1%} (下限)"

        elif rt == RestrictionType.SINGLE_INSTRUMENT_NAV:
            current_mv = self._compute_position_mv_unlocked(instrument_id)
            if current_mv is None:
                # 债-11 (2026-09-14): 有仓但市值不可知(无价且无 _stale_mv) → 旧实现
                # 按 0.0 计 → 集中度按零存量估算 → 本上限被绕过(fail-open)。
                # 对齐 SINGLE_INSTRUMENT_FREE_FLOAT 缺 cap 同款 fail-closed; 本规则
                # 属 _BUY_ONLY_RULES, 仅 BUY 方向评估, 卖出减仓不受影响。
                logger.warning(
                    "InvestmentRestrictions 单标的净值限制: %s 有仓但市值不可知"
                    "（无行情价且无 _stale_mv），BUY 单 fail-closed 拒绝",
                    instrument_id,
                )
                sc.current_value = 0.0
                sc.limit_value = max_val or 0
                sc.allowed = False
                sc.severity = "violation"
                sc.detail = (
                    f"单标的({instrument_id})持仓市值不可知(无行情价且无登记市值),"
                    "无法评估占净值上限,拒绝该买入单(恢复行情后放行)"
                )
            else:
                new_ratio = (current_mv + effective_buy_value) / nav if nav > 0 else 0
                sc.current_value = new_ratio
                sc.limit_value = max_val or 0
                if new_ratio > max_val:
                    sc.allowed = False
                    sc.severity = "violation"
                    sc.detail = (
                        f"单标的({instrument_id})占净值超限: {new_ratio:.1%} > {max_val:.1%}"
                    )
                elif warn_ratio and new_ratio > warn_ratio:
                    sc.severity = "warning"
                    sc.detail = (
                        f"单标的({instrument_id})占净值预警: {new_ratio:.1%} > {warn_ratio:.1%}"
                    )

        elif rt == RestrictionType.SINGLE_INSTRUMENT_FREE_FLOAT:
            if free_float_market_cap > 0:
                current_mv = self._compute_position_mv_unlocked(instrument_id)
                if current_mv is None:
                    # 债-11: 有仓但市值不可知 → 占流通市值比例无法评估, 同款 fail-closed。
                    logger.warning(
                        "InvestmentRestrictions 单标的流通市值限制: %s 有仓但市值不可知"
                        "（无行情价且无 _stale_mv），BUY 单 fail-closed 拒绝",
                        instrument_id,
                    )
                    sc.current_value = 0.0
                    sc.limit_value = max_val or 0
                    sc.allowed = False
                    sc.severity = "violation"
                    sc.detail = (
                        f"单标的({instrument_id})持仓市值不可知(无行情价且无登记市值),"
                        "无法评估占流通市值上限,拒绝该买入单(恢复行情后放行)"
                    )
                else:
                    ff_ratio = (current_mv + effective_buy_value) / free_float_market_cap
                    sc.current_value = ff_ratio
                    sc.limit_value = max_val or 0
                    if ff_ratio > max_val:
                        sc.allowed = False
                        sc.severity = "violation"
                        sc.detail = (
                            f"单标的({instrument_id})占流通市值超限: {ff_ratio:.1%} > {max_val:.1%}"
                        )
            else:
                # 审计 2026-09-14（钱侧批 5 MS-A-05）：cap 缺失/无效（<=0）时旧实现
                # 无 else 无日志 → 该集中度上限整支静默放行（fail-open）。本规则属
                # _BUY_ONLY_RULES（仅 BUY 评估），fail-closed：无法评估上限即拒开仓
                # 方向单并告警，倒逼运维补齐流通市值元数据；正常路径（cap>0）语义
                # 零变更。SELL 减仓方向不受本规则评估，不产生误拦。
                logger.warning(
                    "InvestmentRestrictions 单标的流通市值限制: %s 的 free_float_market_cap"
                    "<=0（元数据缺失），无法评估集中度上限，BUY 单 fail-closed 拒绝",
                    instrument_id,
                )
                sc.current_value = 0.0
                sc.limit_value = max_val or 0
                sc.allowed = False
                sc.severity = "violation"
                sc.detail = (
                    f"单标的({instrument_id})流通市值数据缺失(free_float_market_cap<=0),"
                    "无法评估占流通市值上限,拒绝该买入单(补齐元数据后放行)"
                )

        elif rt == RestrictionType.SINGLE_INDUSTRY:
            target_ind = industry or self._position_metadata.get(instrument_id, {}).get(
                "industry", ""
            )
            # D-002：同标的在途走 effective_buy_value；R5S2-01：他标的同行业在途另计。
            industry_mv = effective_buy_value
            for _iid, mv, meta in self._iter_positions_unlocked():
                # 下单路径空 target 不吞并无标签存量（R5S4-02 / BUG-DG-202）。
                # snapshot() 以空 instrument_id 调用，仍按旧监控口径计入无标签存量。
                same = meta.get("industry", "") == target_ind
                if instrument_id:
                    same = bool(target_ind) and same
                if same:
                    industry_mv += mv
            industry_mv += self._sum_other_pending_by_tag_unlocked(
                instrument_id, industry=target_ind
            )
            ratio = industry_mv / nav if nav > 0 else 0
            sc.current_value = ratio
            sc.limit_value = max_val or 0
            if ratio > max_val:
                sc.allowed = False
                sc.severity = "violation"
                sc.detail = f"行业({target_ind})集中度超限: {ratio:.1%} > {max_val:.1%}"
            elif warn_ratio and ratio > warn_ratio:
                sc.severity = "warning"
                sc.detail = f"行业({target_ind})集中度预警: {ratio:.1%} > {warn_ratio:.1%}"

        elif rt == RestrictionType.SINGLE_ISSUER:
            target_iss = issuer or self._position_metadata.get(instrument_id, {}).get("issuer", "")
            # D-002：同标的在途走 effective_buy_value；R5S2-01：他标的同发行人在途另计。
            issuer_mv = effective_buy_value
            for _iid, mv, meta in self._iter_positions_unlocked():
                same = meta.get("issuer", "") == target_iss
                if instrument_id:
                    same = bool(target_iss) and same
                if same:
                    issuer_mv += mv
            issuer_mv += self._sum_other_pending_by_tag_unlocked(instrument_id, issuer=target_iss)
            ratio = issuer_mv / nav if nav > 0 else 0
            sc.current_value = ratio
            sc.limit_value = max_val or 0
            if ratio > max_val:
                sc.allowed = False
                sc.severity = "violation"
                sc.detail = f"发行人({target_iss})集中度超限: {ratio:.1%} > {max_val:.1%}"
            elif warn_ratio and ratio > warn_ratio:
                sc.severity = "warning"
                sc.detail = f"发行人({target_iss})集中度预警: {ratio:.1%} > {warn_ratio:.1%}"

        elif rt == RestrictionType.TOP5_HOLDINGS:
            hypothetical = {iid: mv for iid, mv, _meta in self._iter_positions_unlocked()}
            # D-002：同标的在途走 effective；R5S2-01：他标的在途并入投影。
            self._merge_other_pending_into_hypothetical_unlocked(hypothetical, instrument_id)
            hypothetical[instrument_id] = hypothetical.get(instrument_id, 0) + effective_buy_value
            sorted_vals = sorted(hypothetical.values(), reverse=True)
            new_top5 = sum(sorted_vals[:5])
            ratio = new_top5 / nav if nav > 0 else 0
            sc.current_value = ratio
            sc.limit_value = max_val or 0
            if ratio > max_val:
                sc.allowed = False
                sc.severity = "violation"
                sc.detail = f"前5大持仓合计超限: {ratio:.1%} > {max_val:.1%}"

        elif rt == RestrictionType.TOP10_HOLDINGS:
            hypothetical = {iid: mv for iid, mv, _meta in self._iter_positions_unlocked()}
            # D-002：同标的在途走 effective；R5S2-01：他标的在途并入投影。
            self._merge_other_pending_into_hypothetical_unlocked(hypothetical, instrument_id)
            hypothetical[instrument_id] = hypothetical.get(instrument_id, 0) + effective_buy_value
            sorted_vals = sorted(hypothetical.values(), reverse=True)
            new_top10 = sum(sorted_vals[:10])
            ratio = new_top10 / nav if nav > 0 else 0
            sc.current_value = ratio
            sc.limit_value = max_val or 0
            if ratio > max_val:
                sc.allowed = False
                sc.severity = "violation"
                sc.detail = f"前10大持仓合计超限: {ratio:.1%} > {max_val:.1%}"

        elif rt == RestrictionType.LIQUID_ASSETS_MIN:
            liquid_mv = sum(
                mv for _iid, mv, meta in self._iter_positions_unlocked() if meta.get("is_liquid")
            )
            # BUG-002 修复 (GLM-5.1 审计 2026-06-15): 与 compliance_limits.LIQUIDITY_RATIO
            # 口径对齐，现金是最流动资产，必须计入流动性分子。否则高现金账户被误判"流动性不足"。
            try:
                from my_trader_pkg.position.portfolio_access import PortfolioAccess

                _pa = PortfolioAccess.get_instance()
                if _pa.is_fund_ready:
                    liquid_mv += float(_pa.get_cash_balance())
                else:
                    # 第三批(2026-09-18): 原先静默跳过 ⇒ 流动性分子缺现金而无人知晓
                    _pa.note_nav_cash_degraded("investment_restrictions.liquid_mv")
            except Exception as _nav_e:
                # 原为 `except Exception: pass`(零留痕) —— 升 warning, 不改降级语义
                logger.warning(
                    "investment_restrictions liquid_mv 资金取值失败 "
                    "(non-fatal, 流动性比率分子不含现金): %s",
                    _nav_e,
                    exc_info=True,
                )
            inst_meta = self._position_metadata.get(instrument_id, {})
            if is_buy:
                # BUG-001 修复 (GLM-5.2 审计 2026-06-19): BUY 扣减现金流出（最流动资产）。
                # 买流动标的: +order_value(新持仓流动) - order_value(现金流出) = 净 0
                # 买非流动标的: 0(新持仓非流动) - order_value(现金流出) = -order_value
                # 旧实现仅对流动标的 += order_value, 漏扣现金流出, 买非流动标的时
                # 高估流动性分子致 fail-open 放行。与权威源 compliance_limits.py:598 对齐。
                if inst_meta.get("is_liquid"):
                    liquid_mv += order_value
                liquid_mv -= order_value
            elif not is_buy:
                # C-03 修复 (audit/GLM-5.1-20260616): SELL 时卖出所得现金也是流动资产。
                # 旧实现仅对流动标的做 liquid_mv -= order_value,未计入现金流入,
                # 导致流动性比例被低估(与 compliance_limits cl-3 同根)。
                # 修复:对流动标的,先减 order_value(抵消 _iter_positions 中全额市值),
                # 再加 order_value(现金流入),净效果 0(持仓→现金,均为流动);
                # 对非流动标的,仅加 order_value(现金流入),流动性比例上升。
                if inst_meta.get("is_liquid"):
                    liquid_mv -= order_value  # 抵消 _iter_positions 中卖出标的的全额市值
                liquid_mv += order_value  # 卖出所得现金流入
            liquid_ratio = liquid_mv / nav if nav > 0 else 0
            sc.current_value = liquid_ratio
            sc.limit_value = min_val or 0
            if liquid_ratio < min_val:
                # BUG-006 修复: 流动性比例低于下限应阻断，与 ASSET_ALLOCATION_EQUITY_MIN 等同类规则一致
                sc.allowed = False
                sc.severity = "violation"
                sc.detail = f"流动性资产比例 {liquid_ratio:.2%} 低于下限 {min_val:.2%}"

        elif rt == RestrictionType.PROHIBITED_SECURITY:
            # BUG-003 修复: 禁投证券检查区分 BUY/SELL 方向
            # SELL 禁投证券应放行（允许基金退出已持有的禁投标的），仅 BUY 拦截
            # BUG-008 修复: 多子检查 detail 用 "; " 拼接而非覆盖，保留所有触发原因
            _prohibited_reasons: list[str] = []
            if is_prohibited:
                if is_buy:
                    sc.allowed = False
                    sc.severity = "violation"
                _prohibited_reasons.append("在基金合同禁止投资名单中")
            ps = self._config.get("prohibited_securities", {})
            if instrument_id and (ps.get("st_stocks") or ps.get("delisting_risk_stocks")):
                from my_trader_pkg.adapters.common.a_share_market_rules import (
                    classify_board,
                    is_repo_instrument,
                    is_st_by_name,
                )

                if (
                    asset_type == "equity"
                    and classify_board(instrument_id) not in ("CB", "FUND")
                    and not is_repo_instrument(instrument_id)
                ):
                    if is_buy:
                        name = (
                            self._security_name_provider.get_cached_verified_name(instrument_id)
                            if self._security_name_provider is not None
                            else None
                        )
                    else:
                        # SELL保留原本地诊断，不依赖新增名称供给即可退出。
                        name = str(
                            self._position_metadata.get(instrument_id, {}).get("name")
                            or instrument_id
                        )
                    # 股票代码不能代替名称；缺名的BUY保守拒绝，SELL仍允许退出。
                    label = name or ""
                    prohibited_st = (ps.get("st_stocks") and is_st_by_name(label)) or (
                        ps.get("delisting_risk_stocks") and "*ST" in label.upper()
                    )
                    if prohibited_st:
                        if is_buy:
                            sc.allowed = False
                            sc.severity = "violation"
                        _prohibited_reasons.append(
                            "含*ST标识" if "*ST" in label.upper() else "含ST标识"
                        )
                    elif name is None and is_buy:
                        sc.allowed = False
                        sc.severity = "violation"
                        _prohibited_reasons.append("证券名称尚未核实或已过期，无法确认ST禁投限制")
            excluded = ps.get("excluded_instruments", [])
            if instrument_id in excluded:
                if is_buy:
                    sc.allowed = False
                    sc.severity = "violation"
                _prohibited_reasons.append("在排除名单中")
            excluded_issuers = ps.get("excluded_issuers", [])
            if issuer in excluded_issuers:
                if is_buy:
                    sc.allowed = False
                    sc.severity = "violation"
                _prohibited_reasons.append(f"发行人 {issuer} 在排除名单中")
            excluded_industries = ps.get("excluded_industries", [])
            if industry in excluded_industries:
                if is_buy:
                    sc.allowed = False
                    sc.severity = "violation"
                _prohibited_reasons.append(f"行业 {industry} 在排除名单中")
            if _prohibited_reasons:
                if is_buy:
                    sc.detail = f"禁投证券: {instrument_id} " + "; ".join(_prohibited_reasons)
                else:
                    sc.severity = "warning"
                    sc.detail = (
                        f"禁投证券卖出: {instrument_id} "
                        + "; ".join(_prohibited_reasons)
                        + "，允许卖出退出"
                    )

        elif rt == RestrictionType.LEVERAGE_PLEDGE_REPO:
            current_pledge = self._projected_asset_type_mv_unlocked(
                "pledge_repo", asset_type, order_value, is_buy
            )
            ratio = current_pledge / nav if nav > 0 else 0
            sc.current_value = ratio
            sc.limit_value = max_val or 0
            if ratio > max_val:
                sc.allowed = False
                sc.severity = "violation"
                sc.detail = f"质押式回购超限: {ratio:.1%} > {max_val:.1%}"

        elif rt == RestrictionType.DERIVATIVE_FUTURES_LONG:
            current_long = self._projected_asset_type_mv_unlocked(
                "derivative_long", asset_type, order_value, is_buy
            )
            ratio = current_long / nav if nav > 0 else 0
            sc.current_value = ratio
            sc.limit_value = max_val or 0
            if ratio > max_val:
                sc.allowed = False
                sc.severity = "violation"
                sc.detail = f"股指期货多头超限: {ratio:.1%} > {max_val:.1%}"

        elif rt == RestrictionType.RELATED_PARTY:
            if is_related_party:
                rp_mv = sum(
                    mv
                    for _iid, mv, meta in self._iter_positions_unlocked()
                    if meta.get("is_related_party")
                )
                new_rp_mv = rp_mv + order_value if is_buy else rp_mv - order_value
                ratio = new_rp_mv / nav if nav > 0 else 0
                sc.current_value = ratio
                sc.limit_value = max_val or 0
                if ratio > max_val:
                    sc.allowed = False
                    sc.severity = "violation"
                    sc.detail = f"关联交易超限: {ratio:.1%} > {max_val:.1%}（需投决会审批）"

        elif rt == RestrictionType.RESTRICTED_IPO_LOCKUP:
            if is_ipo_locked:
                ipo_mv = sum(
                    mv
                    for _iid, mv, meta in self._iter_positions_unlocked()
                    if meta.get("is_ipo_locked")
                )
                new_ipo_mv = ipo_mv + order_value if is_buy else ipo_mv - order_value
                ratio = new_ipo_mv / nav if nav > 0 else 0
                sc.current_value = ratio
                sc.limit_value = max_val or 0
                if ratio > max_val:
                    sc.allowed = False
                    sc.severity = "violation"
                    sc.detail = f"流通受限(IPO)证券超限: {ratio:.1%} > {max_val:.1%}"

        elif rt == RestrictionType.CONVERTIBLE_BOND:
            current_cb = self._projected_asset_type_mv_unlocked(
                "convertible_bond", asset_type, order_value, is_buy
            )
            ratio = current_cb / nav if nav > 0 else 0
            sc.current_value = ratio
            sc.limit_value = max_val or 0
            if ratio > max_val:
                sc.allowed = False
                sc.severity = "violation"
                sc.detail = f"可转债比例超限: {ratio:.1%} > {max_val:.1%}"

        elif rt == RestrictionType.IPO_SUBSCRIPTION:
            current_ipo = self._projected_asset_type_mv_unlocked(
                "ipo_subscription", asset_type, order_value, is_buy
            )
            ratio = current_ipo / nav if nav > 0 else 0
            sc.current_value = ratio
            sc.limit_value = max_val or 0
            if ratio > max_val:
                sc.allowed = False
                sc.severity = "violation"
                sc.detail = f"新股申购金额超限: {ratio:.1%} > {max_val:.1%}"

        elif rt == RestrictionType.LEVERAGE_MARGIN:
            current_margin = self._projected_asset_type_mv_unlocked(
                "margin_trading", asset_type, order_value, is_buy
            )
            ratio = current_margin / nav if nav > 0 else 0
            sc.current_value = ratio
            sc.limit_value = max_val or 0
            if ratio > max_val:
                sc.allowed = False
                sc.severity = "violation"
                sc.detail = f"融资融券超限: {ratio:.1%} > {max_val:.1%}"
            elif warn_ratio and ratio > warn_ratio:
                sc.severity = "warning"
                sc.detail = f"融资融券预警: {ratio:.1%} > {warn_ratio:.1%}"

        elif rt == RestrictionType.DERIVATIVE_FUTURES_SHORT:
            current_short = self._projected_asset_type_mv_unlocked(
                "derivative_short", asset_type, order_value, is_buy
            )
            ratio = current_short / nav if nav > 0 else 0
            sc.current_value = ratio
            sc.limit_value = max_val or 0
            if ratio > max_val:
                sc.allowed = False
                sc.severity = "violation"
                sc.detail = f"股指期货空头超限: {ratio:.1%} > {max_val:.1%}"
            elif warn_ratio and ratio > warn_ratio:
                sc.severity = "warning"
                sc.detail = f"股指期货空头预警: {ratio:.1%} > {warn_ratio:.1%}"

        elif rt == RestrictionType.DERIVATIVE_OPTIONS_PREMIUM:
            current_opt = self._projected_asset_type_mv_unlocked(
                "options_premium", asset_type, order_value, is_buy
            )
            ratio = current_opt / nav if nav > 0 else 0
            sc.current_value = ratio
            sc.limit_value = max_val or 0
            if ratio > max_val:
                sc.allowed = False
                sc.severity = "violation"
                sc.detail = f"期权权利金超限: {ratio:.1%} > {max_val:.1%}"
            elif warn_ratio and ratio > warn_ratio:
                sc.severity = "warning"
                sc.detail = f"期权权利金预警: {ratio:.1%} > {warn_ratio:.1%}"

        elif rt == RestrictionType.RESTRICTED_DELISTING_RELIST:
            current_dr = self._projected_asset_type_mv_unlocked(
                "delisting_relist", asset_type, order_value, is_buy
            )
            ratio = current_dr / nav if nav > 0 else 0
            sc.current_value = ratio
            sc.limit_value = max_val or 0
            if ratio > max_val:
                sc.allowed = False
                sc.severity = "violation"
                sc.detail = f"退市重新上市证券超限: {ratio:.1%} > {max_val:.1%}"
            elif warn_ratio and ratio > warn_ratio:
                sc.severity = "warning"
                sc.detail = f"退市重新上市证券预警: {ratio:.1%} > {warn_ratio:.1%}"

        else:
            raise NotImplementedError(f"Unknown RestrictionType: {RestrictionType}")

        return sc

    def snapshot(self) -> ComplianceSnapshot:
        """生成投资限制合规快照."""
        with self._lock:
            # D-01 Phase 2: snapshot 走 _iter_positions_unlocked / _compute_*_unlocked
            # 统一从 PositionStore × MDV 计算; _stale_mv 兜底测试场景.
            self._recalc_totals()
            nav = self._total_nav if self._total_nav > 0 else 1.0
            positions_view = list(self._iter_positions_unlocked())
            total_mv = sum(mv for _iid, mv, _meta in positions_view)

            snap = ComplianceSnapshot(
                snapshot_at=now_cn().isoformat(),
                fund_name=self._config.get("fund_name", ""),
                total_nav=self._total_nav,
                total_restrictions=len(self._rules),
                asset_allocation={
                    "equity_ratio": self._asset_type_total.get("equity", 0) / nav,
                    "fixed_income_ratio": self._asset_type_total.get("fixed_income", 0) / nav,
                    "cash_ratio": max(0.0, self._total_nav - total_mv) / nav,
                },
            )

            sorted_pos = sorted(positions_view, key=lambda x: x[1], reverse=True)
            top5 = sorted_pos[:5]
            top10 = sorted_pos[:10]
            snap.concentration = {
                "top5_ratio": sum(mv for _iid, mv, _meta in top5) / nav,
                "top10_ratio": sum(mv for _iid, mv, _meta in top10) / nav,
                "position_count": len(positions_view),
                "top_holdings": [
                    {"instrument_id": iid, "ratio": mv / nav} for iid, mv, _meta in top5
                ],
            }

            for rt, rule in self._rules.items():
                detail: dict[str, Any] = {
                    "type": rt.value,
                    "description": rule.description,
                    "is_active": rule.is_active,
                    "severity": rule.severity,
                }
                sc = SingleCheckResult(
                    restriction_type=rt, limit_value=rule.max_value or rule.min_value or 0
                )
                # C-02 续修 (PR#829 漏改): _check_single_rule 已移除 new_total_mv 形参,
                # snapshot() 这一调用点同步删掉第 6 位的 total_mv,否则运行时
                # TypeError: too many positional arguments(snapshot 每次调用即崩)。
                sc = self._check_single_rule(
                    rt,
                    rule,
                    "",
                    0,
                    nav,
                    "",
                    "",
                    "",
                    False,
                    False,
                    False,
                    0,
                )
                detail["current_value"] = sc.current_value
                detail["limit_value"] = sc.limit_value
                detail["status"] = sc.severity
                detail["detail"] = sc.detail
                if sc.severity == "violation":
                    snap.active_violations += 1
                elif sc.severity == "warning":
                    snap.active_warnings += 1
                snap.details.append(detail)

            return snap

    def get_audit_log(self, limit: int = 100) -> list[dict[str, Any]]:
        # UR1 修复（merged_bug_001）：用 _audit_logger 而非旧 _audit（已遮蔽方法）.
        return self._audit_logger.get_entries(limit)

    @property
    def is_loaded(self) -> bool:
        return len(self._rules) > 0

    @property
    def config_name(self) -> str:
        return self._config.get("fund_name", "") if self._config else ""

    def _record_audit(self, level: str, instrument_id: str, messages: list[str]) -> None:
        """D-12: 改名避开 AbstractGuard._audit(action, details) 签名冲突.

        A-18 收敛 (2026-05-09): InMemoryAuditLog(file_path=...) 已自带持久化
        通过 common.audit.AuditWriter, 不再单独维护 self._audit_file 双写.
        """
        self._audit_logger.record(level, instrument_id, messages)

    def clear_for_test(self) -> None:
        """测试辅助: 清空规则/持仓元数据/在途预扣/审计日志, 不销毁单例对象."""
        with self._lock:
            self._config.clear()
            self._rules.clear()
            self._position_metadata.clear()
            self._instrument_metadata.clear()
            self._total_nav = 0.0
            self._audit_logger.clear()
            self._asset_type_total = {
                "equity": 0.0,
                "fixed_income": 0.0,
                "cash": 0.0,
                "other": 0.0,
            }
            self._loaded_from = ""
            self._pending_buy_value.clear()
            self._pending_buy_tags.clear()
            # J3-B1 IRV-12（2026-09-28）：残留 active id 会让同 id 复用的预扣
            # 永不过期（过度拒单）；name provider 残留会跨用例泄漏标的元数据。
            self._active_order_ids.clear()
            self._security_name_provider = None


from my_trader_pkg.common.singleton import threadsafe_lazy_with_shutdown

_get_investment_restriction_validator, _reset_investment_restriction_validator = (
    threadsafe_lazy_with_shutdown(
        lambda: InvestmentRestrictionValidator(),
        shutdown=lambda v: v.close(),
    )
)
get_investment_restriction_validator = _get_investment_restriction_validator


def reset_investment_restriction_validator_for_test() -> None:
    """测试辅助: 复位 ``get_investment_restriction_validator()`` 模块级单例.

    根因 (POLL-01n): 进程级共享; 部分测试 ``load_config`` / ``update_position`` /
    BUY 在途预扣后无 teardown → 规则/持仓元数据泄漏到后续 submit / 风控路径.
    不调用 ``get_investment_restriction_validator()`` 以免意外构造尚未存在的单例.
    """
    _reset_investment_restriction_validator()


__all__ = [
    "ComplianceSnapshot",  # D-02：兼容别名（保留）
    "InvestmentComplianceSnapshot",  # D-02：精确名（推荐）
    "InvestmentRestrictionValidator",
    "RestrictionCheckResult",
    "RestrictionRule",
    "RestrictionType",
    "SingleCheckResult",
    "get_investment_restriction_validator",
    "reset_investment_restriction_validator_for_test",
]
