"""风控流水线 — 从 execution.py 抽出（A7 + P05 架构收敛, 2026-05-07）.

P05 重构：``execution.py`` 中的 ``_pre_trade_risk_check`` 不再走两套路径
（先 RiskPipeline 再 fallback 到 ``run_risk_check_chain``），改为 RiskPipeline 单一入口.

N-02 / N-03 修复（2026-05-07）：

- 旧 ``_safe_import_guard`` 静默吞 ImportError → 任意一个 guard 模块加载失败
  整层风控失效但只 debug 日志，运维难以察觉.新增 ``strict`` 模式：
  ``MT_RISK_PIPELINE_STRICT=1``（默认）下任一关键 guard 加载失败即 ``RuntimeError``
  阻断启动；MT_RISK_PIPELINE_STRICT=0 仅供 dev/test.
- 旧注释声称 "Layer 3 — 熔断器 : CircuitBreaker"，但代码不注册熔断器；
  熔断器实际由 ``execution._submit_order`` Phase 0 单独处理，本模块不负责.
  注释更新以避免误导未来重构者.

注释 vs 行为一致化（N-18）：
``RiskPipeline.evaluate`` 在 guard 异常时 deny+break（fail-closed），与类
docstring 中"fail-open"描述矛盾；以 deny+break 为正解，改写 docstring.

用法::

    from my_trader_pkg.adapters.common.risk_pipeline import get_risk_pipeline, build_default_risk_pipeline

    pipeline = build_default_risk_pipeline()
    result = pipeline.evaluate(context)
    if result.rejected:
        raise RiskViolationError(result.reasons)

GuardResult 收敛
----------------
使用 ``common.guard_result.GuardResult`` 统一类型.
"""

from __future__ import annotations

import logging
import math
import sqlite3
import time
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, TypedDict, cast

from nautilus_trader.model import InstrumentId

# D-16 收敛 (2026-05-09): 走 ConfigManager (schema: risk.pipeline_strict_mode).
from my_trader_pkg.configs import get_config as _get_config

if TYPE_CHECKING:
    from decimal import Decimal


from my_trader_pkg.common.guard_result import GuardResult, PipelineResult
from my_trader_pkg.common.singleton import threadsafe_lazy

from my_trader_pkg.adapters.common.circuit_breaker import CircuitBreaker
from my_trader_pkg.adapters.common.constants import is_market_order_type
from my_trader_pkg.adapters.common.order_validators import validate_tradable

logger = logging.getLogger(__name__)

# G5 观测计数(2026-09-17 独立盲审 N3): 「T+1 检查不可用 → fail-closed 拒单」的累计次数。
#
# 为什么要模块级: 该分支在 ``_make_epg_guard`` 的闭包内, 那里没有 guard 实例可直接挂属性
# (而 G5b 的对应计数挂在 ``EnginePositionGuard`` 实例上)。本计数与 G5b 同构地
# 供 infra_health / 监控消费。
#
# 线程安全说明: ``+= 1`` 在 CPython 下是 LOAD/ADD/STORE 三个字节码, 严格说可被打断,
# 极端并发下**可能偶发少记一次**。对「进监控阈值告警」的用途可接受(不用于对账),
# 故不为它引入锁 —— 与 ``EnginePositionGuard._cross_check_error_count`` 同款取舍。
_t1_check_unavailable_count: int = 0


def get_t1_check_unavailable_count() -> int:
    """G5:**T+1 检查不可用**导致 fail-closed 拒单的累计次数(供 infra_health 消费)。

    注意:该值随进程存活单调递增(不自动归零),消费方应做**差分**或按时间窗采样,
    不要当作「本轮/今日」计数。测试请用 ``before/after`` 相对断言,勿钉绝对值
    (模块级状态在 pytest 同进程内跨用例保留)。
    """
    return _t1_check_unavailable_count


# BUG-XTC-102（XTC 一轮，2026-08-18）：RiskRules 软跳过告警去重 —— 每类 client
# 进程内只告警一次（避免每单一条 warning 刷屏），集合只增不减（进程生命周期内
# 语义稳定）。
_RISK_RULES_SOFTSKIP_WARNED: set[str] = set()

# strict mode: 默认 ON —— 任一关键 guard import 失败即启动期 ``RuntimeError``；
# dev/test 环境可通过 ``MT_RISK_PIPELINE_STRICT=0`` 关闭.
# 生产部署脚本应显式 export MT_RISK_PIPELINE_STRICT=1 作为双重保障.
# L3 复发防护 (2026-07-25): 禁止 import 期 ``get_bool`` 固化 —— load_all 缓存
# 导致运行期 env 变更 (MT_RISK_PIPELINE_STRICT=0/1) 不生效; 改走
# ``_pipeline_strict_mode()`` → ``ConfigManager.get_bool_live`` 在 build / guard
# 加载时重读 env (与 huaxin/types.py ``_resolve_trading_phase`` 同形).
# R-14 修复（2026-05-08 review）：日志从 import-time 移到首次构建 pipeline 时
# 一次性输出。避免 module 重复 import（如 reload / 测试热路径）触发噪音 +
# 让模块加载本身保持无副作用。
_STRICT_MODE_LOGGED = False


def _pipeline_strict_mode() -> bool:
    """运行期读取 risk.pipeline_strict_mode (MT_RISK_PIPELINE_STRICT)."""
    return _get_config().get_bool_live("risk.pipeline_strict_mode", True)


def _liquidity_enabled() -> bool:
    """运行期读取 risk.liquidity.enabled (MT_LIQUIDITY_ENABLED).

    audit 2026-08-15（D 组预审 D-1）：默认 False —— LiquidityRiskMonitor 无生产
    喂数方，无条件注册会让实盘每笔订单被 fail-closed 全拒。启用前必须完成喂数
    接线（tick_diff_suppressor.set_liquidity_monitor 钩子已预留）。
    """
    return _get_config().get_bool_live("risk.liquidity.enabled", False)


_LIQUIDITY_DISABLED_LOGGED = False


def _log_liquidity_disabled_once() -> None:
    global _LIQUIDITY_DISABLED_LOGGED
    if _LIQUIDITY_DISABLED_LOGGED:
        return
    _LIQUIDITY_DISABLED_LOGGED = True
    logger.warning(
        "[D-1] 流动性风控未启用（risk.liquidity.enabled=0）—— LiquidityRiskMonitor "
        "无生产喂数方，注册即全拒；启用前须先完成喂数接线（tick_diff_suppressor "
        "钩子已预留），本层防护当前显式关闭"
    )


def _log_strict_mode_once() -> None:
    global _STRICT_MODE_LOGGED
    if _STRICT_MODE_LOGGED:
        return
    _STRICT_MODE_LOGGED = True
    strict = _pipeline_strict_mode()
    logger.info(
        "[risk_pipeline] MT_RISK_PIPELINE_STRICT=%s — 关键 guard 缺失时%s阻断启动",
        "1" if strict else "0",
        "" if strict else "不",
    )


# N-02：关键 guard 集合（缺失即 strict fail-fast）.
# ESCALATION-20260614-04 修复：daily_loss_guard 从 _OPTIONAL_GUARDS 升级到
# _CRITICAL_GUARDS。旧设计中 daily_loss_guard 在 OPTIONAL 中，import 失败时
# _make_guard_check 返回 GuardResult.allow() 无运行时日志，日内亏损硬限制
# 完全失效。升级后 import 失败将阻断启动（fail-closed）。
_CRITICAL_GUARDS: frozenset[str] = frozenset(
    {
        "engine_position_guard",
        "net_exposure_guard",
        "daily_loss_guard",  # ESCALATION-20260614-04: 从 OPTIONAL 升级
    }
)

# N-02：可选 guard 集合（缺失允许软跳过 + warning，不阻断启动）.
# DOC-DG-501 勘误（2026-08-17 D 组三轮审计）：本集合命名语义（缺失不阻断启动）与
# 注册形态并不一致——FFG 在 build_default_risk_pipeline 中无条件注册且实例为 None 时
# _make_guard_check 走 fail-closed deny（每单拒），而 SEG/IRV/RL 是条件注册（None 时
# 静默不注册=防线缺席）。同一集合内两种 fail 方向，维护时勿按集合名推断行为。
_OPTIONAL_GUARDS: frozenset[str] = frozenset(
    {
        # daily_loss_guard 已升级到 _CRITICAL_GUARDS
        "compliance_limits",
        "liquidity_risk_monitor",
        "fat_finger_guard",
        "sector_exposure_guard",
        "investment_restrictions",
        "restricted_list",
    }
)

_GuardedCallable = Callable[..., object]


class RiskOrderContext(TypedDict, total=False):
    """RiskPipeline.evaluate / guard 闭包共享的订单上下文字段."""

    instrument_id: str
    instrument_id_obj: InstrumentId | None
    side: str
    quantity: int | Any
    price: float | Any
    order_type: str
    client: Any
    client_order_id: str
    strategy_id: str
    epg_reserve: bool
    asset_type: str
    industry: str
    issuer: str
    is_prohibited: bool
    is_related_party: bool
    is_ipo_locked: bool
    free_float_market_cap: float
    ts_init: int


GuardCheck = Callable[[RiskOrderContext], GuardResult | None]
"""Guard 校验签名：接收一个 order context，返回 GuardResult 或 None（通过）."""


class RiskPipeline:
    """可注册的风控流水线.

    按注册顺序依次执行 guard，首个失败的 guard 会导致整体拒绝.

    N-18 修复（2026-05-07）：guard 抛异常时 fail-CLOSED（deny + break），
    旧文档写的 "fail-open" 与代码行为相反，已改为与代码一致的"异常即拒绝".
    """

    def __init__(self) -> None:
        self._guards: list[tuple[str, GuardCheck]] = []
        self._enabled = True

    def register(self, name: str, check: GuardCheck) -> None:
        self._guards.append((name, check))

    def disable(self) -> None:
        self._enabled = False

    def enable(self) -> None:
        self._enabled = True

    def is_empty(self) -> bool:
        return len(self._guards) == 0

    def clear(self) -> None:
        """清空所有已注册 guard (F-07 收敛: 替代 global rebind).

        仅供测试刷新使用；生产路径不应调用此方法.
        """
        self._guards.clear()
        self._enabled = True

    def evaluate(self, context: RiskOrderContext | Mapping[str, Any]) -> PipelineResult:
        result = PipelineResult()
        if not self._enabled:
            logger.debug("RiskPipeline 已禁用，跳过所有 guard")
            return result
        for name, check in self._guards:
            try:
                guard_result = check(cast(RiskOrderContext, context))
                if guard_result is None:
                    guard_result = GuardResult.allow(name)
                result.add(guard_result)
                if not guard_result.allowed:
                    break
            except (KeyboardInterrupt, SystemExit):
                # C-M5 修复: 系统级中断不得被吞，必须向上传播。
                # 注: Python 3.x 中 KeyboardInterrupt/SystemExit 继承自 BaseException
                # 而非 Exception，except Exception 本身不捕获二者。此处为防御性显式声明，
                # 防止未来有人将 except Exception 改为 except BaseException 时意外吞中断。
                raise
            except Exception as exc:
                # HX-RISK-09：行为是 deny + break（N-18），文案如实化（旧文案写「跳过」）
                logger.exception("Guard [%s] 评估异常，fail-closed 拒绝: %s", name, exc)
                result.add(
                    GuardResult.deny(
                        reason=f"{name} 评估异常: {exc}",
                        guard_name=name,
                    )
                )
                break
        return result


get_risk_pipeline = threadsafe_lazy(lambda: RiskPipeline())


def reset_risk_pipeline() -> None:
    """重置流水线为干净状态 (F-07 收敛: 委托 clear() 替代 global rebind).

    仅供测试使用.
    """
    get_risk_pipeline().clear()


# ---- T-05: 瞬时错误分类 + 退避重试 (2026-09-24, P0 七件套) ----
#
# 事故背景: 引擎冷启动时并发 import 大量 guard 模块，Windows 上偶发
# ``[WinError 32] 另一个程序正在使用此文件`` / ``WinError 5`` / 杀软扫描
# 导致的短暂 ``PermissionError``。这类错误**瞬时**且可自愈，但旧实现把它
# 和「模块根本不存在」混为一谈 —— 在 strict 模式下直接 RuntimeError 阻断
# 启动，上午引擎全灭。修复: 对可重试异常做短退避重试，对不可重试异常保持
# 原有分级 fail-fast 语义 (不改变任何持久错误的处理路径)。
_T5_RETRYABLE_EXC: tuple[type[BaseException], ...] = (
    OSError,  # 覆盖 PermissionError / FileNotFoundError(临时) / WinError
    ImportError,  # 覆盖 ImportError / ModuleNotFoundError(临时半写)
    EOFError,  # 半写 .pyc / .json 截断
)
_T5_RETRY_ATTEMPTS = 3
_T5_RETRY_BACKOFF_SEC = 0.2  # 0.2s, 0.4s (指数)
#: 重试**总耗时预算**（G6 审计 C-1，2026-10-01）：busy_timeout 60s（#6227）× 3 次尝试
#: （T-05/P1-03）同向叠加 ⇒ 启动期单个 guard 遇分钟级持锁者最坏阻塞 ~180s，多个
#: 关键 guard 串行可逼近 watchdog 25min 启动窗（触发 startup_timeout_relaunch 重拉，
#: 回到「重拉-再阻塞」循环）。预算在**尝试之间**检查（不打断在飞的 busy 排队）：
#: 快速失败族（OSError/ImportError 冷启动文件占用，毫秒级 ×3）不受影响；长阻塞
#: 尝试吃满预算即停止重试、交分级处置。
_T5_RETRY_BUDGET_SEC = 45.0

#: P1-03（2026-09-25 平台总谱）：SQLite **锁/忙**族同属瞬时错误，但
#: ``sqlite3.OperationalError`` **不是** ``OSError`` 子类（继承链
#: DatabaseError→Error→Exception）⇒ 旧 `_T5_RETRYABLE_EXC` 把它整体漏掉，
#: 「database is locked」在 guard getter 内直接走 fail-fast ⇒ 启动期
#: `'FATAL: edition'`（SPEC §1.2 现场逐字串）。
_T5_SQLITE_LOCK_TOKENS: tuple[str, ...] = ("locked", "busy")


def _t5_is_retryable(exc: BaseException) -> bool:
    """瞬时错误判定：``OSError`` / ``ImportError`` / ``EOFError``（T-05）
    ＋ **SQLite 锁/忙**（P1-03）。

    ``SyntaxError`` / ``AttributeError`` / ``TypeError`` 等**语法或契约**级
    错误不可重试 —— 重试只会浪费时间并掩盖真实缺陷。

    P1-03 补充判据（**刻意收窄**）：``sqlite3.OperationalError`` **仅当**消息含
    ``locked`` / ``busy`` 时才算可重试；``no such table`` / ``no such column``
    等是**持久**错误，绝不宽泛重试 —— 宽泛重试会把真缺陷掩盖成「偶发」。
    """
    if isinstance(exc, _T5_RETRYABLE_EXC):
        return True
    if isinstance(exc, sqlite3.OperationalError):
        msg = str(exc).lower()
        return any(tok in msg for tok in _T5_SQLITE_LOCK_TOKENS)
    return False


def _safe_import_guard(module_name: str, getter_name: str) -> Any | None:
    """N-02 修复（2026-05-07）：分级 fail-fast 的 guard 加载.

    - ``module_name`` 在 ``_CRITICAL_GUARDS`` 集合内 → strict 模式 ImportError
      直接抛 RuntimeError 阻断启动；
    - 在 ``_OPTIONAL_GUARDS`` 集合内 → 仅 logger.warning，返回 None（不影响启动）；
    - 不在两集合内 → 走旧"debug + return None"路径（极少数情况，应避免新增）.

    T-05（2026-09-24）：对**瞬时**异常（OSError/ImportError/EOFError，典型为
    冷启动并发 import 时的 Windows 文件占用）先做短退避重试 ``_T5_RETRY_ATTEMPTS``
    次，全部失败才落入下方分级处置；不可重试异常立即走原路径。
    """
    qual = (
        module_name
        if module_name.startswith("my_trader_pkg.")
        else f"my_trader_pkg.risk.{module_name}"
    )
    last_exc: BaseException | None = None
    # C-1（G6 审计 2026-10-01）：重试总预算 —— 只在尝试之间检查，不打断在飞的
    # busy_timeout 排队；耗尽即停止重试交分级处置（防 3×busy 叠加逼近启动窗）。
    _retry_deadline = time.monotonic() + _T5_RETRY_BUDGET_SEC
    for attempt in range(1, _T5_RETRY_ATTEMPTS + 1):
        try:
            mod = __import__(qual, fromlist=[getter_name])
            return getattr(mod, getter_name)()
        # ruff BLE001 不适用：— 分类处置由下方分支决定
        except Exception as e:
            last_exc = e
            if _t5_is_retryable(e) and attempt < _T5_RETRY_ATTEMPTS:
                if time.monotonic() >= _retry_deadline:
                    logger.error(
                        "[T-05] guard %s.%s 重试总预算 %.0fs 耗尽（单次尝试被长阻塞，"
                        "典型为 SQLite busy_timeout 排队），停止重试交分级处置",
                        module_name,
                        getter_name,
                        _T5_RETRY_BUDGET_SEC,
                    )
                    break
                delay = _T5_RETRY_BACKOFF_SEC * (2 ** (attempt - 1))
                logger.warning(
                    "[T-05] guard %s.%s 瞬时错误 (%s)，%.1fs 后重试 (第 %d/%d 次)",
                    module_name,
                    getter_name,
                    type(e).__name__,
                    delay,
                    attempt,
                    _T5_RETRY_ATTEMPTS,
                )
                time.sleep(delay)
                continue
            break
    final_exc = last_exc
    assert final_exc is not None
    return _t5_dispose_guard_failure(module_name, getter_name, final_exc)


def _t5_dispose_guard_failure(module_name: str, getter_name: str, e: BaseException) -> Any | None:
    """N-02 分级处置 (重试耗尽 / 不可重试后调用). 语义与重构前逐行一致."""
    if module_name in _CRITICAL_GUARDS:
        if _pipeline_strict_mode():
            logger.critical(
                "[N-02] 关键 guard %s.%s 加载失败 (strict=1)，启动失败：%s",
                module_name,
                getter_name,
                e,
            )
            raise RuntimeError(
                f"关键 guard 加载失败 (N-02 strict): {module_name}.{getter_name}: {e}"
            ) from e
        else:
            logger.error(
                "[N-02] 关键 guard %s.%s 加载失败 (strict=0 软放过): %s",
                module_name,
                getter_name,
                e,
            )
            return None
    if module_name in _OPTIONAL_GUARDS:
        logger.warning(
            "[N-02] 可选 guard 模块不可用 %s.%s: %s（流水线缺该层风控）",
            module_name,
            getter_name,
            e,
        )
        return None
    logger.debug("Guard 模块不可用: %s.%s: %s", module_name, getter_name, e)
    return None


def build_default_risk_pipeline() -> RiskPipeline:
    """构造生产环境默认风控流水线.

    按 P05 优先级注册所有已知 guard，缺失的关键 guard 在 strict 模式下抛
    RuntimeError 阻断启动（N-02 修复）.

    N-03 注释更新（2026-05-07）：CircuitBreaker 由 execution._submit_order 的
    Phase 0 单独负责（``self._circuit_breaker.try_acquire()``），不在本流水线
    内注册.以下分层中删除 "Layer 3 — 熔断器" 误导性条目.

    F-02 收敛（2026-05-08）：注册顺序遵循完整的提交前风控分层，
    从最轻量的零成本检查到最重的后端风控:
      Layer 0.1 — 数量 > 0           : Quantity                     【零成本】
      Layer 0.2 — ClientOrderId 格式 : ClientOrderId                【零成本】
      Layer 0.3 — 停牌检查           : Tradable                     【零成本】
      Layer 0.4 — 价格涨跌停范围     : Price                        【零成本】
      Layer 0.5 — 市价单滑点/价差    : MarketSlippage               【market】
      Layer 0.6 — 涨跌停封板         : LimitBoard                   【market】
      Layer 0.7 — 自成交防护         : SelfTrade                    【pending】
      Layer 0.8 — 连接状态           : Connection                   【connection】
      Layer 0.9 — 交易时段           : TradingSession               【零成本】
      Layer 1.0 — Fat Finger         : FatFingerGuard               【risk】
      Layer 1.5 — 仓位硬限制         : EnginePositionGuard          【关键】
      Layer 2   — 日内亏损硬限制     : DailyLossGuard               【关键】
      Layer 2.5 — 净敞口暴露         : NetExposureGuard             【关键】
      Layer 2.7 — 合规限额           : ComplianceLimits
      Layer 2.9 — 流动性风险         : LiquidityRiskMonitor
      Layer 4.1 — 风控规则引擎       : RiskRules                    【risk_engine】
      Layer 4.3 — 行业敞口           : SectorExposureGuard
      Layer 4.5 — 投资限制           : InvestmentRestrictions
      Layer 5   — 举牌/短线/内幕/敏感期 : RestrictedList
      CancelSession 不在 default pipeline 内 —— 由 cancel_phases 单独使用.
      （熔断器在 _submit_order Phase 0 单独 try_acquire，不在 pipeline 内.）
    """
    _log_strict_mode_once()  # R-14：首次构建时输出 strict mode 状态
    pipeline = RiskPipeline()

    # 修复（2026-05-07）：guard 工厂改为 client 字段优先 + 全局 default 兜底，
    # 因此即使全局 getter 不可用（_safe_import_guard 返回 None），仍然注册工厂——
    # 让运行时 ctx["client"] 注入路径生效（per-account daily_loss / 测试 fixture mock）.

    # ── F-02 收敛：零成本 + market + pending 层 ──
    # R-01/R-02 修复（2026-05-08 review）：恢复全部曾被删 guard.
    # 删除的初衷是 "_submit_order Phase 0.5 已校验" + "InstrumentId-keyed dict 类型问题"，
    # 但 ``simple_order_api.submit_basic_order`` / ``conditional_orders._pre_trade_risk_check``
    # / ``modify_via_cancel_replace`` 都不经 Phase 0.5；删后这些路径可绕过停牌、涨跌停、
    # 封板、滑点、自成交（含 G-08 价交叉）防线。解法：guard 内部统一走 ``MarketDataView`` +
    # 显式 InstrumentId 转换，杜绝 str-key dict miss；并让 Phase 0.5 与 pipeline 共享同一组
    # guard，幂等重复检查不影响正确性（Phase 0.5 短路在前），但保证非主路径入口也得到完整覆盖.
    # D-04 收敛（2026-05-10）：precision / min_quantity / max_quantity /
    # effective_quantity 已委托 NT RiskEngine，但本 guard 保留 quantity > 0
    # 作为 defense-in-depth（HxRiskEngineConfig 当前未配置 min_quantity）.
    pipeline.register("Quantity", _make_quantity_guard())
    pipeline.register("Tradable", _make_tradable_guard())
    pipeline.register("Price", _make_price_guard())
    pipeline.register("MarketSlippage", _make_market_slippage_guard())
    pipeline.register("LimitBoard", _make_limit_board_guard())
    # R-02 复审修复（2026-05-09）：SelfTrade 自成交 guard 重新注册到 pipeline.
    # Phase 0.5 版本在 _submit_order 中保留以使用 _data_lock 下的精确 pending
    # count（消除 TOCTOU 窗口）；pipeline 版本对 simple_order_api / 条件单等
    # 非 _submit_order 路径提供自成交防护基线.
    # 两份实现的语义相同但底层数据新鲜度不同：pipeline 版使用 ctx 构建时的
    # snapshot（允许 ~1 个计数偏差），Phase 0.5 版使用锁内最新值.
    pipeline.register("SelfTrade", _make_self_trade_guard())
    pipeline.register("ClientOrderId", _make_client_order_id_guard())
    pipeline.register("Connection", _make_connection_guard())
    # G2 收敛（2026-06-18）：标的级零成本校验(Tradable/Price)先于日历闸
    # (TradingSession)与 FatFinger，拒单理由优先返回停牌/涨跌停等业务语义，
    # 避免 MT_TEST_NOW_CN 锚在非交易日时 TradingSession 抢先拦截测试路径.
    pipeline.register("TradingSession", _make_trading_session_guard())
    ffg = _safe_import_guard("fat_finger_guard", "get_fat_finger_guard")
    pipeline.register("FatFingerGuard", _make_ffg_guard(ffg))

    # ── 原有 guard 层 ──
    epg = _safe_import_guard("engine_position_guard", "get_engine_position_guard")
    pipeline.register("EnginePositionGuard", _make_epg_guard(epg))

    dlg = _safe_import_guard("daily_loss_guard", "get_daily_loss_guard")
    pipeline.register("DailyLossGuard", _make_dlg_guard(dlg))

    neg = _safe_import_guard("net_exposure_guard", "get_net_exposure_guard")
    pipeline.register("NetExposureGuard", _make_neg_guard(neg))

    clm = _safe_import_guard("compliance_limits", "get_compliance_limit_manager")
    pipeline.register("ComplianceLimits", _make_compliance_guard(clm))

    lrm = _safe_import_guard("liquidity_risk_monitor", "get_liquidity_risk_monitor")
    # audit 2026-08-15（D 组预审 D-1）：门控注册 —— 无喂数时注册即全拒（P0），
    # 默认不注册并显式告警；enabled=True 后 guard 自身 fail-closed 语义生效。
    if _liquidity_enabled():
        pipeline.register("LiquidityRiskMonitor", _make_liquidity_guard(lrm))
    else:
        _log_liquidity_disabled_once()

    # ── F-02 收敛：风控规则引擎 ──
    pipeline.register("RiskRules", _make_risk_rules_guard())

    seg = _safe_import_guard("sector_exposure_guard", "get_sector_exposure_guard")
    if seg is not None:
        pipeline.register("SectorExposureGuard", _make_seg_guard(seg))

    irv = _safe_import_guard("investment_restrictions", "get_investment_restriction_validator")
    if irv is not None:
        pipeline.register("InvestmentRestrictions", _make_irv_guard(irv))

    rl = _safe_import_guard("restricted_list", "get_restricted_list_manager")
    if rl is not None:
        pipeline.register("RestrictedList", _make_rl_guard(rl))

    # N-02：strict 模式下 pipeline 必须至少注册到所有 _CRITICAL_GUARDS（显示名；
    # 模块名→显示名一一对应：engine_position_guard/net_exposure_guard/daily_loss_guard）.
    # AC-16（本审计 2026-09-15）：旧实现硬编码 {"EnginePositionGuard","NetExposureGuard"}
    # 子集且三者上方均无条件注册 → missing 恒空集、启动闸恒绿（自比较恒假死闸同族）。
    # 补全 DailyLossGuard（其注册在上方 :379-380 无条件、import 失败已由
    # _safe_import_guard 的 _CRITICAL_GUARDS 分支 fail-fast），未来任何把注册
    # 改条件化的重构在 strict 下立即翻红。
    strict = _pipeline_strict_mode()
    if strict:
        registered_names = {name for name, _ in pipeline._guards}
        required = {"EnginePositionGuard", "NetExposureGuard", "DailyLossGuard"}
        missing = required - registered_names
        if missing:
            raise RuntimeError(
                f"[N-02] strict 模式下 RiskPipeline 缺关键 guard: {sorted(missing)}; "
                f"已注册: {sorted(registered_names)}"
            )

    guard_names_log = [name for name, _ in pipeline._guards]
    logger.info(
        "[risk_pipeline] build_default_risk_pipeline 完成: strict=%s, 已注册 guards=%s (%d 个)",
        strict,
        guard_names_log,
        len(guard_names_log),
    )
    return pipeline


# ─────────────────────────────────────────────────────────────────────────────
# Guard 工厂（2026-05-07 修复）：闭包优先从 ctx["client"] 取字段，缺失才用 build
# 时绑定的全局实例；让测试 fixture 通过 ``client._xxx_guard = MagicMock(...)``
# 注入 mock 能直接生效，同时不破坏 P05 收敛（pipeline 仍是单一入口）.
# ─────────────────────────────────────────────────────────────────────────────


_GUARD_DISABLED: Any = object()
"""测试侧显式禁用 guard 的 sentinel.

audit/#275 C-02 修复后 ``_resolve_guard`` 把 ``None`` 视为"未配置 → 走
default", 而非旧版"显式禁用 → 软放过".但测试 fixture（``capturing_client``
等）仍需要"测某条 guard 路径时禁用其他 guard"的隔离能力 —— 用本 sentinel
替代裸 ``None``:

    from my_trader_pkg.adapters.common.risk_pipeline import _GUARD_DISABLED
    client._fat_finger_guard = _GUARD_DISABLED   # 显式禁用, _resolve_guard 返 sentinel

_resolve_guard 返回 sentinel 本身 (非 None), _make_guard_check 识别后
直接 allow (跳过检查), 与 None→deny (ESCALATION-20260614-04 fail-closed)
路径区分.

生产代码绝不应使用这个 sentinel.若发现生产端用了它, 说明有人误把测试隔离
手段搬进生产 → 等同把 fail-closed 的 guard 静默关掉.
"""


def _resolve_guard(ctx: RiskOrderContext, client_attr: str, default: Any) -> Any:
    """优先从 ctx["client"].<client_attr> 取，缺失才用 default.

    audit/#275 C-02 修复（2026-05-27, P0-2）：旧实现用 ``hasattr=True`` 一刀
    判断 → ``XtTraderClient.__init__`` 把 9 个 guard 字段全预设 ``None``
    时返回 ``None`` → ``_make_guard_check`` 短路 allow → 5 类风控
    (fat_finger / compliance / liquidity / circuit_breaker / risk_rule)
    在 xtquant 通道**静默缺席**.huaxin 也有同形 3 个字段(audit H-01).

    新语义:
    - 字段为 ``_GUARD_DISABLED`` sentinel → 测试侧显式禁用,返回 sentinel 本身;
    - 字段存在且非 None 非 sentinel → 用 client 实例;
    - 字段不存在或为 None → default 兜底.

    一处改,xt + huaxin 两通道同修.旧"client._x = None 显式禁用"语义
    (收尾 A, 2026-05-08) 被推翻 —— 测试侧改用 ``_GUARD_DISABLED`` sentinel
    保留隔离能力, 同时让生产 None (xt __init__ 预设) 自动走 default 兜底.

    ESCALATION-20260614-04 回归修复 (audit 2026-06-16): 旧版返回 None
    被 _make_guard_check ESCALATION 修复误判为"未注入 → deny",破坏了
    _GUARD_DISABLED 的 allow 语义. 改为返回 sentinel 本身, 由
    _make_guard_check 区分 "测试禁用→allow" vs "未注入→deny".
    """
    client = ctx.get("client")
    if client is not None and hasattr(client, client_attr):
        v = getattr(client, client_attr)
        if v is _GUARD_DISABLED:
            return _GUARD_DISABLED
        if v is not None:
            return v
    return default


def _make_guard_check(
    guard_name: str,
    client_attr: str,
    default_instance: Any,
    check_fn: Callable[[Any, RiskOrderContext], GuardResult],
) -> GuardCheck:
    """通用 guard 工厂 — 消除 9 个 _make_*_guard 中的重复样板 (A-07).

    Parameters
    ----------
    guard_name : str
        Guard 显示名称（如 "EnginePositionGuard"）.
    client_attr : str
        从 ctx["client"] 上读取的属性名（如 "_engine_position_guard"）.
    default_instance : Any
        _resolve_guard 的兜底实例（build 时绑定的全局 getter 返回值）.
    check_fn : Callable[[guard_instance, ctx], GuardResult]
        核心检查逻辑闭包.接收 (guard_instance, ctx)，返回 GuardResult.

    返回值语义
    ----------
    - ``_GUARD_DISABLED`` sentinel → 测试侧显式禁用, 直接 allow;
    - ``None`` → 未注入, fail-closed deny (ESCALATION-20260614-04);
    - 实例 → 调用 check_fn 执行检查.
    """

    def check(ctx: RiskOrderContext) -> GuardResult | None:
        guard = _resolve_guard(ctx, client_attr, default_instance)
        if guard is _GUARD_DISABLED:
            # 测试侧显式禁用: _resolve_guard 返回 sentinel → allow (跳过检查).
            # ESCALATION-20260614-04 回归修复 (audit 2026-06-16): 旧版
            # _resolve_guard 返回 None → 被 ESCALATION deny 误杀. 改为返回
            # sentinel 本身, 此处识别并 allow, 与 None→deny 路径区分.
            return GuardResult.allow(guard_name)
        if guard is None:
            # ESCALATION-20260614-04 修复：guard=None 时 deny 而非 allow。
            # 旧实现静默 allow 无运行时日志，导致风控形同虚设。
            logger.error(
                "[ESCALATION-20260614-04] guard %s 未注入 (client_attr=%s)，"
                "fail-closed 拒绝订单。请检查 guard 注入逻辑。",
                guard_name,
                client_attr,
            )
            return GuardResult.deny(
                f"guard {guard_name} 未注入，fail-closed",
                guard_name=guard_name,
            )
        return check_fn(guard, ctx)

    return check


def _extract_order_fields(ctx: RiskOrderContext) -> tuple[str, str, int, Any]:
    """从 ctx 提取标准订单字段 (instrument_id, side, quantity, price)."""
    return (
        str(ctx.get("instrument_id", "")),
        str(ctx.get("side", "")).upper(),
        int(ctx.get("quantity", 0)),
        ctx.get("price"),
    )


# 市价分类**单源** = ``constants.is_market_order_type``（F-04 / AC-05 两处先例已按
# 单源修过同一错误类别）。2026-09-26 审计发现：此处原为本地字面量
# ``frozenset({"MARKET", "MOC", "MOO"})``，**缺 MARKET_TO_LIMIT**（华鑫 A 股
# 「五档剩转限」核心类型，见 ``ipc/strategy_protocol.py``）⇒ 该类型订单在下方
# 判为非市价 ⇒ 金额类 guard（SEG/Compliance/IRV/RiskRules/FFG/DLG）按 0 元名义
# 金额静默空转，与 HX-RISK-01（2026-08-16）修的 MARKET/MOC/MOO 属同一缺陷类别。
# 故删除本地字面量，判定统一走单源（零行为变化面：MARKET/MOC/MOO/LIMIT/空串
# 判定不变，仅 MARKET_TO_LIMIT 由「非市价」翻为「市价」）。
_MARKET_EFF_PX_UNRESOLVED_WARNED = False


def _resolve_effective_price(ctx: RiskOrderContext) -> float | None:
    """HX-RISK-01（2026-08-16 预审）：市价单名义金额用行情对手价折算.

    语义：
    - LIMIT 单（price 非 0，含负价/NaN 损坏输入直通）返回原值，零行为变化；
    - 市价类 = ``constants.is_market_order_type`` **单源**（``MARKET`` / ``MOC`` /
      ``MOO`` / ``MARKET_TO_LIMIT`` 四类；2026-09-26 起含 ``MARKET_TO_LIMIT``）；
    - 市价单（price == 0 / None；华鑫 submit_phases 传 0.0、xtquant 传 None）
      BUY 取 ask / SELL 取 bid，对手侧缺失（如封板空档）退用另一侧；
    - 取不到时返回 None，调用方保持旧 0 值语义并一次性告警，**绝不 deny**
      —— 2026-06-16 BUG-3 裁决约束（市价平仓单不得因金额维度被误拒）；
      strict 模式下 Price guard 已对市价单缺行情 fail-close，此处残余仅
      非 strict dev 面。

    修复前 SEG/Compliance/IRV/RiskRules/FFG/DLG 对市价单按 0 元名义金额
    静默空转（order_value=0 直接放行）。本函数实现 C-M4（2026-08-15）
    承诺的「市价单传 None 让金额类 guard 内部从行情取价」语义。
    """
    global _MARKET_EFF_PX_UNRESOLVED_WARNED

    def _warn_unresolved_once() -> None:
        global _MARKET_EFF_PX_UNRESOLVED_WARNED
        if not _MARKET_EFF_PX_UNRESOLVED_WARNED:
            _MARKET_EFF_PX_UNRESOLVED_WARNED = True
            logger.warning(
                "[HX-RISK-01] 市价单对手价不可解析，金额类 guard 本笔按 0 元"
                "口径跳过（不拒单；strict 下 Price guard 已 fail-close）"
            )

    raw = ctx.get("price")
    if raw is not None:
        try:
            p = float(raw)
        except (TypeError, ValueError):
            p = 0.0
        # HX-RISK-01：非 0 原值（含负价/NaN 损坏输入）按旧 `or 0` 语义直通
        # （负价 Decimal 计算被 killers 锁死；价格合法性归上游 Price guard）。
        # 仅 0 / None（市价单两通道形态）才进入下方行情折算分支。
        if p != 0:
            return p
    if not is_market_order_type(ctx.get("order_type", "LIMIT")):
        return None
    instrument_id_obj = ctx.get("instrument_id_obj")
    if instrument_id_obj is None:
        _warn_unresolved_once()
        return None
    quote = _resolve_quote(ctx, instrument_id_obj)
    if quote is None:
        _warn_unresolved_once()
        return None
    side_upper = str(ctx.get("side", "")).upper()
    primary_attr = "bid_price" if side_upper == "SELL" else "ask_price"
    fallback_attr = "ask_price" if side_upper == "SELL" else "bid_price"
    for attr in (primary_attr, fallback_attr):
        v = getattr(quote, attr, None)
        if v is None:
            continue
        try:
            fv = float(v)
        except (TypeError, ValueError):
            logger.debug("有效价转换失败按跳过该档: attr=%r value=%r", attr, v, exc_info=True)
            continue
        if fv > 0:
            return fv
    _warn_unresolved_once()
    return None


def _compute_order_value_dec(ctx: RiskOrderContext) -> Decimal:
    """F-05 收敛: 统一计算 ``Decimal(price) * quantity``.

    取代 4 处重复的 ``Decimal(str(price_val)) * quantity`` 样板.
    返回 Decimal；调用方按需用 ``float()`` 转换.

    HX-RISK-01（2026-08-16）：市价单（price 0/None）经
    ``_resolve_effective_price`` 折算对手价，金额类 guard 不再 0 元空转；
    取不到价保持旧 0 值语义（不拒单，见该函数 docstring）。
    """
    from decimal import Decimal

    _, _, quantity, _price = _extract_order_fields(ctx)
    eff_price = _resolve_effective_price(ctx)
    price_val = eff_price if eff_price is not None else 0
    return Decimal(str(price_val)) * quantity


def _extract_irv_order_kwargs(
    ctx: RiskOrderContext, irv_inst: Any, instrument_id: str
) -> dict[str, Any]:
    """从 ctx 提取 IRV check_can_order 关键字参数, 缺省回退持仓/标的静态 metadata."""
    meta: dict[str, Any] = {}
    if hasattr(irv_inst, "_position_metadata"):
        try:
            meta = irv_inst._position_metadata.get(instrument_id, {})
        except (AttributeError, TypeError):
            meta = {}
    inst_meta: dict[str, Any] = {}
    if hasattr(irv_inst, "_instrument_metadata"):
        try:
            inst_meta = irv_inst._instrument_metadata.get(instrument_id, {})
        except (AttributeError, TypeError):
            inst_meta = {}

    ctx_data = cast(dict[str, Any], ctx)

    def _pick(key: str, default: Any) -> Any:
        if key in ctx_data and ctx_data[key] is not None:
            return ctx_data[key]
        if key in meta:
            return meta[key]
        if key in inst_meta:
            return inst_meta[key]
        return default

    return {
        "asset_type": _pick("asset_type", "equity"),
        "industry": _pick("industry", ""),
        "issuer": _pick("issuer", ""),
        "is_prohibited": bool(_pick("is_prohibited", False)),
        "is_related_party": bool(_pick("is_related_party", False)),
        "is_ipo_locked": bool(_pick("is_ipo_locked", False)),
        "free_float_market_cap": float(_pick("free_float_market_cap", 0.0) or 0.0),
    }


def _populate_irv_ctx_flags(ctx: RiskOrderContext, client: Any, instrument_id: str) -> None:
    """BUG-004: pre_trade ctx 构造时预填 IRV 合规 flag, 新标的亦可从 _instrument_metadata 注入."""
    try:
        from my_trader_pkg.risk.investment_restrictions import get_investment_restriction_validator

        _default_irv = get_investment_restriction_validator()
    except Exception:
        _default_irv = None
    irv = _resolve_guard(ctx, "_investment_restriction_validator", _default_irv)
    if irv is None or irv is _GUARD_DISABLED:
        return
    ctx_data = cast(dict[str, Any], ctx)
    for key, val in _extract_irv_order_kwargs(ctx, irv, instrument_id).items():
        if key not in ctx_data or ctx_data[key] is None:
            ctx_data[key] = val


def _make_epg_guard(epg_default: Any) -> GuardCheck:
    # H-01 修复（2026-05-08）：guard 通过后立即 reserve(quantity)，让后续并发买单
    # 在 check_can_open 时把已挂订单的预扣量计入 ``current + pending + quantity``。
    # 旧实现 reserve() 没有任何调用方 → _pending_buy_qty 永远为空 → 仓位硬限制
    # 可被并发买单穿透。release 由 cleanup_order_state 在 terminal 状态触发。
    #
    # P0-B 修复（2026-05-20）：H-01 用 check_can_open + reserve 两次进入 _lock,
    # 并发 evaluate 仍可在中间窗口穿透. 改走 check_can_open_and_reserve 原子方法,
    # 同一锁内 check + reserve, 彻底消除 race condition. 旧版 EPG / Mock 不提供
    # atomic 方法时优雅回退老路径(check_can_open + 显式 reserve).
    #
    # S-001 修复（2026-05-20）：P0-B 只对称到 BUY 侧, SELL 仍只 check 不预扣 ——
    # 首笔卖单未成交前(NT 持仓未下降)发第二笔, 两笔按相同持仓通过校验 → 本地
    # 超卖. 改走 check_can_sell_and_reserve 原子方法, 与 BUY 侧完全对称. 该
    # atomic 方法已内含 T+1 检查, 故仅回退老路径时才补 check_can_sell_t_plus_1.
    def _check_epg(epg: Any, ctx: RiskOrderContext) -> GuardResult:
        instrument_id, side, quantity, _ = _extract_order_fields(ctx)
        is_buy = str(side).upper() in ("BUY", "1")
        is_sell = str(side).upper() in ("SELL", "2")
        order_id = str(ctx.get("client_order_id", ""))
        # 便捷接口 EPG reserve 生命周期缺口 (audit miniqmt round2 follow-up, 2026-05-29):
        # ctx 标记 epg_reserve=False 时本 guard 只做 check 不做 reserve 预扣 (check-only).
        # 触发方: xtquant 便捷下单 (submit_limit_order / submit_market_order, 无 NT order)
        # 的 _pre_trade_risk_check(reserve_position=False). 原因 (R3-T8 修正 2026-07-25):
        # xtquant NT 标准下单路径已有完整 EPG release 接线 (xttrader_client.py
        # _release_epg_reserve 四终态回调 + _release_epg_on_local_reject 本地拒单,
        # 对齐华鑫 cleanup._cleanup_order_state); 便捷接口仍须 check-only —— 其占位
        # client_order_id 无 NT order 生命周期来配对 release. 此时若预扣: 占位 coid 同
        # symbol 多笔相同 → "覆盖而非
        # 累加" (under-reserve, 击穿仓位硬上限); 给占位加唯一后缀 → "预扣不释放"
        # (leak, 60s TTL 内累积过度拒单). check-only 保留硬上限/裸卖空/T+1 全部校验,
        # 仅放弃在途预扣, 显式承认便捷接口与 NT 标准下单的 reserve 语义差异.
        # NT 路径 (_submit_order) reserve_position 缺省 True → epg_reserve 缺省 True,
        # coid 唯一无碰撞, 行为不变 (保留 P0-B / S-001 并发预扣保护).
        reserve_enabled = bool(ctx.get("epg_reserve", True))
        # P2-20260520-01 FIX: 旧实现 `if epg.get_max_position(...) <= 0: return allow`
        # 短路把 strict-mode 安全拒单 (engine_position_guard.py:209-220 在
        # max_pos=0 + MT_RISK_STRICT_RISK_MODE=1 + BUY 时 deny) 整段跳过, 致用户显式
        # 开启的安全开关在生产下单路径上静默失效. 改为「仅当 strict mode 关闭」
        # 才短路 — 保留性能优化的同时让 EnginePositionGuard._check_can_open_locked
        # 的 strict 拒单分支可达.
        try:
            from my_trader_pkg.env_utils import env_bool

            _strict = env_bool("MT_RISK_STRICT_RISK_MODE")
            # 非 strict + 未配置上限仅对「0=不限」语义 (A 股现货) 的 BUY 短路;
            # 期货 0=拒增仓 (M1a-C01 修点B, 2026-09-14) 不得短路 —— 语义判定
            # 唯一权威 = EPG.max_position_semantics (内部经 G0 is_futures)。
            # SELL 须走 EPG 裸卖空/T+1 检查; 旧版 EPG/Mock 无该方法的
            # AttributeError 落 catch 走完整检查 (保守, 不短路)。
            if not _strict and is_buy and epg.max_position_semantics(instrument_id) == "unlimited":
                return GuardResult.allow("EnginePositionGuard")
        except (TypeError, AttributeError):
            logger.debug("EPG 上限语义探测失败按完整检查继续: %r", instrument_id, exc_info=True)
            pass

        # P0-B (BUY) / S-001 (SELL): check + reserve 原子化 —— 同一把锁内完成
        # check 与预扣, 消除并发/串行同标的订单跨锁穿透 (买侧双倍开仓 / 卖侧
        # 本地超卖). 旧版 EPG / Mock 不提供 atomic 方法或返回畸形时优雅回退
        # 老路径 (纯 check, 无预扣).
        def _try_atomic(fn_name: str) -> tuple[bool, bool, str]:
            """返回 (是否走了 atomic, ok, reason); 首项 False 表示需回退老路径."""
            fn = getattr(epg, fn_name, None)
            if fn is None:
                return False, True, ""
            try:
                _ret = fn(instrument_id, side, int(quantity), order_id=order_id)
                # 严格校验返回类型: 旧 Mock 会返回 MagicMock 实例, 触发 TypeError
                if not (isinstance(_ret, tuple) and len(_ret) == 2):
                    raise TypeError(f"{fn_name} 返回非 (bool, str) tuple: {type(_ret).__name__}")
                return True, bool(_ret[0]), str(_ret[1])
            except (TypeError, ValueError, AttributeError) as e:
                logger.debug("[risk] %s 不可用 (%s), 回退老路径", fn_name, type(e).__name__)
                return False, True, ""

        ok, reason = True, ""
        use_buy_atomic = False
        use_sell_atomic = False
        if is_buy and order_id and reserve_enabled:
            use_buy_atomic, ok, reason = _try_atomic("check_can_open_and_reserve")
        elif is_sell and order_id and reserve_enabled:
            use_sell_atomic, ok, reason = _try_atomic("check_can_sell_and_reserve")

        if not use_buy_atomic and not use_sell_atomic:
            ok, reason = epg.check_can_open(instrument_id, side, quantity)

        if not ok:
            return GuardResult.deny(reason, "EnginePositionGuard")

        # SELL 走 atomic 时 check_can_sell_and_reserve 已内含 T+1; 仅在回退
        # 老路径 (use_sell_atomic=False) 时补 T+1 检查.
        #
        # 资金不变式 G5(2026-09-17 资金不变式清单审计 / 裁决建议书 §2.2):
        # T+1 检查**本身不可用**时必须 fail-closed 拒单,不得静默放行。原实现
        # ``except (TypeError, AttributeError): pass`` 把异常吞掉后继续走完 guard
        # → allow,等于 T+1 闸可被「让检查方法抛 TypeError/不存在」绕过(本地超卖)。
        # 该处与同文件 atomic 分支(:774 捕获后**回退老路径**,非放行)语义不对称,
        # 且违反仓库既有权威姿势 —— huaxin/execution_sender.py:145
        # 「T+1 检查不可用，安全拒单 (fail-closed)」+ logger.critical。此处对齐。
        # 异常面从 (TypeError, AttributeError) 扩到 Exception 是**有意**的:
        # quantity 解析错(ValueError)、权威源抖动(RuntimeError)等同属「检查不可用」,
        # 都必须一致 fail-closed;否则换个异常类型就能绕过同一道闸。
        # 代价是可能因非致命错误误拒单 —— 但 T+1 闸误拒的代价 << 本地超卖(违规)代价。
        if is_sell and not use_sell_atomic:
            try:
                ok2, reason2 = epg.check_can_sell_t_plus_1(instrument_id, quantity)
                if not ok2:
                    return GuardResult.deny(reason2, "EnginePositionGuard")
            except Exception as t1_err:
                # N3(2026-09-17 独立盲审): 除 critical 日志外**补一个可消费计数** ——
                # 与 G5b 的 ``EnginePositionGuard._cross_check_error_count`` 同构,
                # 供 infra_health / 监控消费。
                #
                # 为什么必须要计数: 本分支是**活跃路径** —— xtquant 便捷 SELL
                # (``xttrader_convenience.py`` 的 submit_limit_order/submit_market_order
                # 传 reserve_position=False)会使 ``:783`` 的 atomic 分支被跳过、
                # ``:806`` 必然进入 T+1 补检。即「T+1 检查抛异常」在该通道上等价于
                # **全天无法卖出**(fail-closed 误拒)。日志会被海量行情日志淹没,
                # 计数才能进监控阈值告警。
                global _t1_check_unavailable_count
                _t1_check_unavailable_count += 1
                # 脱敏:唯一权威 sanitize_client_order_id(common/sanitization),
                # 惰性 import 防模块级耦合;失败退 "***" 不因日志细节而漏拦。
                try:
                    from my_trader_pkg.common.sanitization import (
                        sanitize_client_order_id as _san_coid,
                    )

                    _coid_txt = _san_coid(order_id)
                except Exception:  # 日志脱敏失败不得影响拒单
                    _coid_txt = "***"
                logger.critical(
                    "[G5] T+1 检查不可用，安全拒单 (fail-closed, 累计第 %d 次): %s/%s "
                    "qty=%s, error=%s(%s)",
                    _t1_check_unavailable_count,
                    instrument_id,
                    _coid_txt,
                    quantity,
                    type(t1_err).__name__,
                    t1_err,
                    exc_info=True,
                )
                return GuardResult.deny(
                    f"T+1 检查不可用，安全拒单: {type(t1_err).__name__}: {t1_err}",
                    "EnginePositionGuard",
                )

        # 非 atomic 的 BUY 才补 H-01 显式 reserve (atomic 路径已原子预扣).
        # reserve_enabled=False (便捷接口 check-only) 时一并跳过显式 reserve.
        if is_buy and not use_buy_atomic and order_id and reserve_enabled:
            try:
                epg.reserve(instrument_id, order_id, int(quantity))
            except Exception as e:
                logger.exception(
                    "[H-01] EnginePositionGuard.reserve 失败: %s/%s qty=%s, error=%s",
                    instrument_id,
                    order_id,
                    quantity,
                    type(e).__name__,
                )
        return GuardResult.allow("EnginePositionGuard")

    return _make_guard_check(
        "EnginePositionGuard", "_engine_position_guard", epg_default, _check_epg
    )


def _make_dlg_guard(dlg_default: Any) -> GuardCheck:
    def _check_dlg(dlg: Any, ctx: RiskOrderContext) -> GuardResult:
        instrument_id, side, quantity, price = _extract_order_fields(ctx)
        # HX-RISK-01: 市价单用对手价参与 S-13 worst-loss 前向预判
        eff_price = _resolve_effective_price(ctx)
        price_arg = eff_price if eff_price is not None else price
        allowed, reason = dlg.check_can_trade(
            quantity,
            instrument_id=instrument_id,
            side=side,
            price=price_arg,
        )
        if not allowed:
            return GuardResult.deny(reason, "DailyLossGuard")
        return GuardResult.allow("DailyLossGuard")

    return _make_guard_check("DailyLossGuard", "_daily_loss_guard", dlg_default, _check_dlg)


def _make_neg_guard(neg_default: Any) -> GuardCheck:
    def _check_neg(neg: Any, ctx: RiskOrderContext) -> GuardResult:
        instrument_id, side, quantity, price = _extract_order_fields(ctx)
        # BUG-XTC-201（XTC 一轮 / XTCS-026）：市价单 price=None 时接入与
        # DLG/FFG 同源的 _resolve_effective_price 对手价契约 —— 此前把原始
        # None 直传 NEG，NEG 自行走 NT cache get_price_or_none（与 Gate2
        # 保证的 rich quote 是两条通路），标的无 NT 行情订阅时静默按
        # Decimal(0) 计增量敞口，同 pipeline 内金额口径分裂。
        if price is None or price == 0:
            _eff = _resolve_effective_price(ctx)
            if _eff is not None:
                price = float(_eff)
        ok, reason = neg.check_can_trade(instrument_id, side, quantity, price)
        if not ok:
            return GuardResult.deny(reason, "NetExposureGuard")
        return GuardResult.allow("NetExposureGuard")

    return _make_guard_check("NetExposureGuard", "_net_exposure_guard", neg_default, _check_neg)


# ─────────────────────────────────────────────────────────────────────────────
# R-11 修复（2026-05-08 review）：guard 返回结构防御
#
# 多个 guard 工厂直接读 ``result.allowed`` / ``result.violations`` /
# ``result.warnings`` / ``result.reason``，未做 None / 缺属性防御。
# guard 实例返回结构体异常（mock 错位、guard 升级未同步、第三方库版本差异）
# 会触发 AttributeError → 被 RiskPipeline.evaluate 外层 ``except Exception``
# 吞成"评估异常"，遮蔽具体根因，运维很难定位是哪个字段出了问题。
#
# 本助手统一防御：
#   - ``_guard_attr(result, name)`` 同时支持 dataclass / namedtuple / dict
#     形态，缺字段时返回 sentinel；
#   - ``_coerce_guard_decision(name, result)`` 把 ``allowed`` 字段强制语义化，
#     畸形返回时显式 deny 并把 ``type(result).__name__`` + repr 截断后写进
#     reason，让 audit 拿到可定位的诊断字符串.
# ─────────────────────────────────────────────────────────────────────────────


_GUARD_RESULT_MISSING = object()


def _guard_attr(result: Any, name: str, default: Any = _GUARD_RESULT_MISSING) -> Any:
    if result is None:
        return default
    if isinstance(result, dict):
        return result.get(name, default)
    return getattr(result, name, default)


def _coerce_guard_decision(
    guard_name: str,
    result: Any,
) -> tuple[bool, GuardResult | None]:
    """把 guard 返回值强制语义化为 (allowed, optional pre-built deny GuardResult).

    Returns
    -------
    (True, None)        — 通过；调用方可继续读 violations/warnings/reason 等字段
    (False, GuardResult)— 已经构造好"结构异常 deny"，调用方直接 return；
    (False, None)       — 显式 disallowed（result.allowed=False），调用方按
                          原逻辑读 violations 字段构造 deny GuardResult.
    """
    if result is None:
        return False, GuardResult.deny(
            f"{guard_name} 返回 None（结构异常 R-11）",
            guard_name,
        )
    allowed = _guard_attr(result, "allowed", _GUARD_RESULT_MISSING)
    if allowed is _GUARD_RESULT_MISSING:
        # 兼容部分 guard 用 ``ok``/``passed`` 命名
        for alt in ("ok", "passed", "is_allowed"):
            v = _guard_attr(result, alt, _GUARD_RESULT_MISSING)
            if v is not _GUARD_RESULT_MISSING:
                allowed = v
                break
    if allowed is _GUARD_RESULT_MISSING:
        return False, GuardResult.deny(
            f"{guard_name} 返回值缺 .allowed 字段（结构异常 R-11）："
            f"{type(result).__name__}={repr(result)[:120]}",
            guard_name,
        )
    return bool(allowed), None


def _coerce_violations(result: Any) -> list[str]:
    """安全提取 violations 列表（dict / dataclass 形态均可），缺失返回空列表."""
    raw = _guard_attr(result, "violations", None)
    if raw is None:
        # 部分 guard 把违规理由放在 ``reason`` / ``block_reason`` / ``error``
        for alt in ("reason", "block_reason", "error", "message"):
            r = _guard_attr(result, alt, None)
            if r:
                return [str(r)]
        return []
    if isinstance(raw, str):
        return [raw]
    try:
        return [str(x) for x in raw]
    except TypeError:
        return [str(raw)]


def _coerce_warnings(result: Any) -> list[str]:
    raw = _guard_attr(result, "warnings", None)
    if not raw:
        return []
    out: list[str] = []
    for w in raw:
        # 兼容 ``WarningEntry(detail=...)`` 风格
        detail = _guard_attr(w, "detail", None)
        out.append(str(detail) if detail is not None else str(w))
    return out


def _make_compliance_guard(clm_default: Any) -> GuardCheck:
    def _check_clm(clm: Any, ctx: RiskOrderContext) -> GuardResult:
        instrument_id, side, _, _ = _extract_order_fields(ctx)
        market_value = float(_compute_order_value_dec(ctx))
        # ESCALATION-20260524-01 相邻修复: ComplianceLimits.check_can_open 内部已正确
        # 区分买卖 (SELL 跳过 SINGLE_INSTRUMENT/INDUSTRY 等集中度限额, 仅查 LIQUIDITY_RATIO),
        # 但旧调用丢弃 side → 默认 "BUY", 致 SELL 减仓被合规集中度误拒 (同 sector 根因).
        # 透传 side 让卖出减仓不被开仓类集中度限额拦截; 仅「明确 SELL」走减仓路径,
        # side 缺失/异常一律按 BUY (fail-safe, 不放松约束).
        _side = "SELL" if str(side).upper() in ("SELL", "2") else "BUY"
        result = clm.check_can_open(instrument_id, market_value, side=_side)
        allowed, struct_deny = _coerce_guard_decision("ComplianceLimits", result)
        if struct_deny is not None:
            return struct_deny
        if not allowed:
            return GuardResult.deny(
                "; ".join(_coerce_violations(result)) or "合规限额拦截",
                "ComplianceLimits",
            )
        return GuardResult.allow("ComplianceLimits")

    return _make_guard_check(
        "ComplianceLimits", "_compliance_limit_manager", clm_default, _check_clm
    )


def _make_liquidity_guard(lrm_default: Any) -> GuardCheck:
    def _check_lrm(lrm: Any, ctx: RiskOrderContext) -> GuardResult:
        instrument_id, side, _, _ = _extract_order_fields(ctx)
        market_value = float(_compute_order_value_dec(ctx))
        # 与合规限额相同：仅明确 SELL 透传减仓方向，缺失方向保守按 BUY。
        normalized_side = "SELL" if str(side).upper() in ("SELL", "2") else "BUY"
        result = lrm.check_can_open(instrument_id, market_value, side=normalized_side)
        allowed, struct_deny = _coerce_guard_decision("LiquidityRiskMonitor", result)
        if struct_deny is not None:
            return struct_deny
        if not allowed:
            return GuardResult.deny(
                "; ".join(_coerce_violations(result)) or "流动性风险拦截",
                "LiquidityRiskMonitor",
            )
        gr = GuardResult.allow("LiquidityRiskMonitor")
        for w in _coerce_warnings(result):
            gr.add_warning(w)
        return gr

    return _make_guard_check(
        "LiquidityRiskMonitor", "_liquidity_risk_monitor", lrm_default, _check_lrm
    )


_FFG_NAV_FAIL_OPEN_WARNED = False

#: 2026-12-07（审计 P2-A）：FFG 采信柜台 ``total_fund`` 的最大槽龄（秒）。
#: 槽时间戳是 PA 本进程单调写入时间（``_FundSlot.ts``）；超过该年龄不采信，
#: 避免半死连接下用陈旧柜台总资产把占净值比例分母放大。
_FFG_BROKER_TOTAL_MAX_AGE_SEC = 120.0
#: 陈旧/未登记提示只打一次（降噪，不把观测提示变成每单日志）。
_FFG_BROKER_TOTAL_HINTED = False
#: 「未获降险豁免」提示只打一次（安全侧降级提示，不刷每单日志）。
_FFG_REDUCE_ONLY_UNPROVEN_HINTED = False


def _resolve_nav_for_ffg() -> float | None:
    """audit/#275 H-02（2026-05-28）：取组合净值供 FatFingerGuard.max_nav_ratio。

    旧 ``_check_ffg`` 不传 nav → ``fat_finger_guard.py`` 的 nav 比例校验
    ``nav is not None`` 永真假，``max_nav_ratio`` 配置失效。

    语义
    ----
    - PA.is_fund_ready=True → 先算风控口径 ``nav = PA.get_total_equity()``
      （现金 + NT/PositionStore 持仓市值）；
    - 2026-12-07（审计 P1-2 / P2-A）：大QMT 持仓不进 store/NT 时自算 NAV 只剩
      现金，而柜台 ``total_fund``（含市值）才是真实总资产。仅当柜台总资产
      **有限、>0、严格大于自算 nav、不小于现金，且槽龄 ≤
      ``_FFG_BROKER_TOTAL_MAX_AGE_SEC``** 时采信；paper 槽
      ``total_fund == available+frozen`` 恒 ≤ 自算 NAV ⇒ 不采信（避免 paper
      净值退化成现金）。柜台读数/新鲜度任何一步异常只降级回退 nav，不把已取到
      的有效 nav 置空；
    - PA 未就绪 / 异常 → 返回 None，调用方 fail-open（打一次 warning）让其他
      guard（DLG / EPG / NEG）兜底；拒所有单会让全现金账户首单永远卡住。
    """
    global _FFG_NAV_FAIL_OPEN_WARNED, _FFG_BROKER_TOTAL_HINTED
    try:
        from my_trader_pkg.position.portfolio_access import PortfolioAccess

        # DQ-XTA-4 (2026-08-19 用户裁决实施): 下单热路径改用槽内缓存 NAV ——
        # 不穿透 provider 同步 RPC (半死连接下 join 3s 会冻住事件循环);
        # 新鲜度由心跳 5s + 成交后主动刷新 (DQ-XTA-11) 保证.
        pa = PortfolioAccess.get_instance()
        nav = pa.get_total_equity(allow_fallback=False)
    except Exception as exc:
        nav = None
        if not _FFG_NAV_FAIL_OPEN_WARNED:
            _FFG_NAV_FAIL_OPEN_WARNED = True
            logger.warning(
                "[H-02] FatFingerGuard nav 取值异常, fail-open: %s",
                exc,
            )
        return None

    if nav is not None:
        # 柜台读数独立 try：旧桩/旧实现没有 get_broker_fund_view 或返回不可解包
        # 对象时，只放弃「柜台分母」，**不得**把已取到的 nav 置 None。
        total_fund: float | None = None
        cash = 0.0
        as_of_ts = 0.0
        try:
            total_fund, cash, as_of_ts = pa.get_broker_fund_view()
        except Exception:
            logger.debug("FFG 柜台总资产读数失败，保留自算 NAV（nav=%s）", nav, exc_info=True)
            total_fund = None
        if (
            total_fund is not None
            and total_fund > 0
            and total_fund > nav
            and total_fund >= cash
            and as_of_ts > 0
        ):
            age = time.monotonic() - as_of_ts
            if 0.0 <= age <= _FFG_BROKER_TOTAL_MAX_AGE_SEC:
                return total_fund
            if not _FFG_BROKER_TOTAL_HINTED:
                _FFG_BROKER_TOTAL_HINTED = True
                logger.warning(
                    "FFG 柜台总资产槽已陈旧（age=%.1fs > %.0fs），不采信、回退自算 NAV",
                    age,
                    _FFG_BROKER_TOTAL_MAX_AGE_SEC,
                )

    if nav is None and not _FFG_NAV_FAIL_OPEN_WARNED:
        _FFG_NAV_FAIL_OPEN_WARNED = True
        logger.warning(
            "[H-02] FatFingerGuard nav 不可用 (PortfolioAccess 资金未就绪), "
            "max_nav_ratio 本笔 fail-open; 其他 guard (DLG/EPG/NEG) 兜底"
        )
    return nav


def _is_reduce_only_sell(ctx: RiskOrderContext) -> bool:
    """平仓/减仓 SELL：数量不超过**可证明归属**的持仓 ⇒ 只跳过 FFG 的开仓类防线。

    2026-12-07 现场：大QMT 底仓 600000.SH 500 股占净值 86%，用户点「平仓」被
    ``Fat-finger: 订单金额占净值比例 641.68% 超过上限 10.00%`` 拦住（当时 NAV 还因
    大QMT 持仓不进 store/NT 退化成可用资金 809）。Fat-finger 的开仓类防线（名义
    金额 / 占净值比例 / 历史基线）防的是**异常新增敞口**；数量已由持仓证明的 SELL
    只会降低敞口，与 ``SectorExposureGuard`` 对 SELL 放行、CTP 平腿「不过开仓类
    风控」同源。

    判据 fail-safe（任一不成立即不豁免）：
    - ``side`` 必须是 SELL；数量必须是有限正数（``_extract_order_fields`` 已 int 化）；
    - 账户归属可证明：ctx 上执行客户端自报 ``_owning_account_id``，且 PA 登记的
      执行账户键集合**恰好只有它**（与 EPG round-3 同款；多账户下不成立）；
    - 持仓 = PositionStore/NT 与 PA 柜台快照取大者，且数量 ≤ 持仓。

    异常/未知一律按「不可证明」处理（不豁免），并留 debug 痕迹；账户归属未登记
    只在首次降险时打一条提示（不新增失败路径）。
    """
    global _FFG_REDUCE_ONLY_UNPROVEN_HINTED
    instrument_id, side, quantity, _ = _extract_order_fields(ctx)
    reduce_only = False
    if str(side).upper() in ("SELL", "2") and quantity > 0:
        held = 0
        proven = False
        try:
            from my_trader_pkg.position.portfolio_access import PortfolioAccess

            pa = PortfolioAccess.get_instance()
            client = ctx.get("client")
            account = ""
            if client is not None:
                account = str(cast(Any, client)._owning_account_id or "").strip()
            proven = bool(account) and pa._engine_account_keys == frozenset({account})
            if proven:
                raw_held = pa.get_position_fast(instrument_id)
                held = (
                    raw_held if isinstance(raw_held, int) and not isinstance(raw_held, bool) else 0
                )
                snapshot = pa.get_position_snapshot()
                row = snapshot.get(str(instrument_id)) if isinstance(snapshot, dict) else None
                if isinstance(row, dict):
                    held = max(held, int(row.get("qty") or 0))
        except Exception:
            logger.debug("reduce_only 持仓/账户证明失败，按不可证明处理（不豁免）", exc_info=True)
            held = 0
            proven = False
        if not proven and not _FFG_REDUCE_ONLY_UNPROVEN_HINTED:
            _FFG_REDUCE_ONLY_UNPROVEN_HINTED = True
            logger.info(
                "平仓/减仓单未获得 FFG 豁免：执行客户端未登记 _owning_account_id "
                "或 PA 账户键不唯一（多账户）。该单按普通开仓类风控处理（安全侧）。"
            )
        reduce_only = proven and held > 0 and quantity <= held
    return reduce_only


def _make_ffg_guard(ffg_default: Any) -> GuardCheck:
    def _check_ffg(ffg: Any, ctx: RiskOrderContext) -> GuardResult:
        instrument_id, _, quantity, price = _extract_order_fields(ctx)
        # HX-RISK-01: 市价单用对手价参与名义金额/净值比例/涨跌停穿越校验
        eff_price = _resolve_effective_price(ctx)
        price_arg = eff_price if eff_price is not None else price
        nav = _resolve_nav_for_ffg()
        # 2026-12-07 现场：平仓/减仓属降险，向 FFG 传 reduce_only=True —— 跳过
        # 开仓类防线（名义金额 / 占净值比例 / 历史不足 strict 拒 / 中位数倍数），
        # 其余检查（degraded、abs_qty、price·nav 非有限、涨跌停）由 FFG 照常执行。
        # 判据见 _is_reduce_only_sell（fail-safe：无法证明减仓即 False）。
        reduce_only = _is_reduce_only_sell(ctx)
        if reduce_only:
            result = ffg.check(
                instrument_id, float(quantity), price=price_arg, nav=nav, reduce_only=True
            )
        elif nav is not None:
            result = ffg.check(instrument_id, float(quantity), price=price_arg, nav=nav)
        else:
            result = ffg.check(instrument_id, float(quantity), price=price_arg)
        allowed, struct_deny = _coerce_guard_decision("FatFingerGuard", result)
        if struct_deny is not None:
            return struct_deny
        if not allowed:
            reason = (
                _guard_attr(result, "reason", None)
                or "; ".join(_coerce_violations(result))
                or "数量异常"
            )
            return GuardResult.deny(f"Fat-finger: {reason}", "FatFingerGuard")
        return GuardResult.allow("FatFingerGuard")

    return _make_guard_check("FatFingerGuard", "_fat_finger_guard", ffg_default, _check_ffg)


def _make_seg_guard(seg: Any) -> GuardCheck:
    def _check_seg(seg_inst: Any, ctx: RiskOrderContext) -> GuardResult:
        instrument_id, side, _, _ = _extract_order_fields(ctx)
        # ESCALATION-20260524-01 FIX: 行业暴露 guard 只约束「增加敞口」的方向.
        # check_can_open 按 (current_sector_mv + market_value)/tv (tv=NAV, BUG-002 后分母不再 +market_value)
        # 估「开仓后行业权重」, 对 SELL 同样按 +market_value 累加 → 行业已超集中度时
        # SELL 减仓被误判为加仓而恒被 deny, 用户无法主动 de-risk. SELL 减仓只会降低
        # 行业敞口, 直接放行. 仅在「明确 SELL」时放行, side 缺失/异常一律按 BUY 走
        # 集中度检查 (fail-safe, 不放松约束).
        if str(side).upper() in ("SELL", "2"):
            return GuardResult.allow("SectorExposureGuard")
        order_value = float(_compute_order_value_dec(ctx))
        if order_value <= 0:
            return GuardResult.allow("SectorExposureGuard")
        ok = seg_inst.check_can_open(instrument_id, order_value)
        if not ok:
            return GuardResult.deny(
                f"行业暴露超限: {instrument_id}",
                "SectorExposureGuard",
            )
        return GuardResult.allow("SectorExposureGuard")

    return _make_guard_check("SectorExposureGuard", "_sector_exposure_guard", seg, _check_seg)


def _make_irv_guard(irv: Any) -> GuardCheck:
    def _check_irv(irv_inst: Any, ctx: RiskOrderContext) -> GuardResult:
        if not (hasattr(irv_inst, "has_rules") and irv_inst.has_rules()):
            return GuardResult.allow("InvestmentRestrictions")
        instrument_id, side, _, _ = _extract_order_fields(ctx)
        order_value = float(_compute_order_value_dec(ctx))
        irv_kwargs = _extract_irv_order_kwargs(ctx, irv_inst, instrument_id)
        order_id = str(ctx.get("client_order_id", "") or "")
        is_buy = str(side).upper() in ("BUY", "1")

        # BUG-R01 修复 (Composer-2.5 审计 2026-06-19): BUY 走 check_can_order_and_reserve
        # 原子预扣, 与 EPG check_can_open_and_reserve 对称, 防并发穿透集中度上限.
        if is_buy and order_id and bool(ctx.get("epg_reserve", True)):
            atomic_fn = getattr(irv_inst, "check_can_order_and_reserve", None)
            if atomic_fn is not None:
                r = atomic_fn(
                    instrument_id,
                    order_value,
                    side,
                    order_id=order_id,
                    **irv_kwargs,
                )
            else:
                r = irv_inst.check_can_order(instrument_id, order_value, side, **irv_kwargs)
        else:
            r = irv_inst.check_can_order(instrument_id, order_value, side, **irv_kwargs)
        allowed, struct_deny = _coerce_guard_decision("InvestmentRestrictions", r)
        if struct_deny is not None:
            return struct_deny
        if not allowed:
            block = _guard_attr(r, "block_reason", None) or _guard_attr(r, "reason", None)
            return GuardResult.deny(
                str(block) if block else "投资限制拒绝",
                "InvestmentRestrictions",
            )
        gr = GuardResult.allow("InvestmentRestrictions")
        for w in _coerce_warnings(r):
            gr.add_warning(w)
        return gr

    return _make_guard_check(
        "InvestmentRestrictions", "_investment_restriction_validator", irv, _check_irv
    )


def _make_rl_guard(rl: Any) -> GuardCheck:
    def _check_rl(rl_inst: Any, ctx: RiskOrderContext) -> GuardResult:
        instrument_id, side, _, _ = _extract_order_fields(ctx)
        # S-AUDIT-B1 修复 (2026-05-20 安全审查): 旧实现调用
        # ``is_restricted(instrument_id, side)``, 但 ``RestrictedListManager
        # .is_restricted`` 只接受单个 ``instrument_id`` 参数 —— 多传 ``side`` 会在
        # 每一笔订单上抛 ``TypeError``, 被 ``RiskPipeline.evaluate`` 兜底 deny, 导致
        # 平台无法下任何单, 且黑名单 (BUY_BAN/SELL_BAN/TRADE_BAN) 逻辑从未真正执行.
        # 改用带方向语义的 ``check_can_trade(instrument_id, side)`` (返回 True=允许),
        # 与 ``ipc_handlers/order_handler.py`` 的用法一致 —— 这正是 2 参调用点本应
        # 使用的方法.
        if not rl_inst.check_can_trade(instrument_id, side):
            reason = rl_inst.get_restriction_reason(instrument_id)
            return GuardResult.deny(
                reason or f"标的 {instrument_id} 在限制名单中",
                "RestrictedList",
            )
        return GuardResult.allow("RestrictedList")

    return _make_guard_check("RestrictedList", "_restricted_list", rl, _check_rl)


# ─────────────────────────────────────────────────────────────────────────────
# F-02 收敛 (2026-05-08): 新增 11 个 guard 工厂，吸收 order_validators.py 的
# validate_* 纯函数.
#
# Patching 约定（R3-followup #9, 2026-05-18）
# -------------------------------------------
# 下面的 ``_make_*_guard`` 闭包**有意**在 ``_check`` 内部 ``from .order_validators
# import validate_xxx``，而非 module-level import. 这有两个直接后果，写测试时必须
# 牢记，否则 monkeypatch 会成为 NO-OP：
#
# 1. **本模块** ``adapters.common.risk_pipeline`` **不持有** ``validate_xxx``
#    符号绑定（``validate_tradable`` 是唯一例外 — 它在 module 顶部已显式 import）.
#    因此 ``monkeypatch.setattr(risk_pipeline, "validate_xxx", ...)`` **不生效** —
#    每次 ``_check`` 调用都会再从 ``order_validators`` 模块名空间里 fresh 拿名字.
#
# 2. **patch 必须落在权威源 ``adapters.common.order_validators`` 模块本身**：
#
#        from adapters.common import order_validators as _ov
#        monkeypatch.setattr(_ov, "validate_trading_session", lambda: (False, "..."))
#
#    这样闭包内 ``from adapters.common.order_validators import validate_trading_session`` 命中
#    的就是被 patch 的版本.
#
# 3. ``validate_tradable`` 是历史遗留例外：module 顶部 ``from .order_validators
#    import validate_tradable`` 让 ``risk_pipeline.validate_tradable`` 也是有效
#    binding，patch 任一处皆可生效；既有测试 ``test_execution_hot_path_coverage
#    .test_pre_trade_risk_check_tradable_blocks`` 双 patch 是 belt-and-suspenders.
#
# 为什么不 hoist 成 module-level import?
# - 闭包 import 让 ``risk_pipeline`` 加载时不强制 import ``order_validators``，
#   避免启动期对 NT / trading_session 等下游模块形成 hard import 依赖.
# - 历史上闭包 import 也是规避 P05 重构期间循环 import 的副产物，目前
#   ``order_validators`` 不反向依赖 ``risk_pipeline``，但保留闭包 import 作为
#   防御层（未来 order_validators 若新增依赖到 risk_pipeline 不会爆 ImportError）.
#
# Lint 建议（grep）: 若新加 ``_make_*_guard``，请保持闭包 import 模式，并在
# 测试中始终 patch ``order_validators`` 模块（不要 patch ``risk_pipeline``）.
# 现有 lint 没有静态检查；如未来引入，可在 CI 加一条 grep 规则：
#     ! git grep -nE "monkeypatch.setattr\([^,]*risk_pipeline[^,]*,\s*['\"]validate_" -- tests/
# ─────────────────────────────────────────────────────────────────────────────


def _make_trading_session_guard() -> GuardCheck:
    def _check(ctx: RiskOrderContext) -> GuardResult:
        from my_trader_pkg.adapters.common.order_validators import validate_trading_session

        ok, reason = validate_trading_session()
        if not ok:
            return GuardResult.deny(reason, "TradingSession")
        return GuardResult.allow("TradingSession")

    return _check


def _make_client_order_id_guard() -> GuardCheck:
    def _check(ctx: RiskOrderContext) -> GuardResult:
        from my_trader_pkg.adapters.common.order_validators import validate_client_order_id

        # BUG-HX-204（2026-08-17 第三轮审计）：原值传入 —— 旧 str() 强转把
        # None/非 str 变成 "None"/"123" 匹配白名单放行，类型判定交给校验器.
        coid = ctx.get("client_order_id", "")
        ok, reason = validate_client_order_id(coid)
        if not ok:
            return GuardResult.deny(reason, "ClientOrderId")
        return GuardResult.allow("ClientOrderId")

    return _check


def _make_quantity_guard() -> GuardCheck:
    # D-04 收敛（2026-05-10）：precision / min_quantity / max_quantity /
    # effective_quantity 已委托 NT RiskEngine，但 HxRiskEngineConfig 未配置
    # min_quantity，因此保留最基本的 quantity > 0 defense-in-depth.
    # HX-RISK-04/10b（2026-08-16 预审）：闭包不再重写校验逻辑，委托
    # order_validators.validate_quantity 单源（含 NaN 拒绝），消除双实现漂移面.
    def _check(ctx: RiskOrderContext) -> GuardResult:
        from my_trader_pkg.adapters.common.order_validators import validate_quantity

        ok, reason = validate_quantity(ctx.get("quantity"))
        if not ok:
            return GuardResult.deny(reason, "Quantity")
        return GuardResult.allow("Quantity")

    return _check


def _make_tradable_guard() -> GuardCheck:
    def _check(ctx: RiskOrderContext) -> GuardResult:
        # Q 项修复（2026-05-08）：``client.is_instrument_tradable`` 内部用 NT
        # ``InstrumentId`` 类型作为 ``_trading_phase_codes`` dict 的 key，对它
        # 传 str 会触发 NT Cython 严格类型检查 ``Argument 'other' has incorrect
        # type``——异常被风控管道捕获后 strict 模式 fail-closed，每个走
        # _submit_order 的限价单都被 Tradable guard 拒掉.
        # 这里把 ctx 里的 str 转回 InstrumentId 再传.phase05 的 validate_tradable
        # 已先于本 guard 跑过，本 guard 实际是冗余审计（保留以防 phase05 改造）.
        client = ctx.get("client")
        instrument_id_raw = ctx.get("instrument_id", "")
        # N-11 修复 (audit 2026-05-29, C-01 同形族第 4 个): is_instrument_tradable
        # 是华鑫 HuaxinExecutionClient 私有方法(用 NT trading_phase 判停牌);
        # xtquant XtQuantLiveExecClient 无此方法 → AttributeError → except →
        # is_tradable=False → 拒所有 xtquant 真单(与 PR #287 修的 SelfTrade /
        # Connection / RiskRules 同形, 当时漏了 Tradable). 非华鑫客户端跳过本
        # guard —— xtquant 通道停牌/不可交易由其行情机制兜底(_validate_order_price
        # 缺行情 fail-close + Price guard 涨跌停校验). 与 SelfTrade guard 统一修法.
        if client is not None and not hasattr(client, "is_instrument_tradable"):
            return GuardResult.allow("Tradable")
        if client is not None:
            try:
                iid = InstrumentId.from_str(str(instrument_id_raw))
                is_tradable = client.is_instrument_tradable(iid)
            except Exception as exc:
                logger.warning(
                    "[Tradable guard] InstrumentId 解析失败 raw=%r: %s",
                    instrument_id_raw,
                    exc,
                )
                is_tradable = False
        else:
            is_tradable = True
        ok, reason = validate_tradable(is_tradable, str(instrument_id_raw))
        if not ok:
            return GuardResult.deny(reason, "Tradable")
        return GuardResult.allow("Tradable")

    return _check


def _get_rich_quote(instrument_id_obj: Any) -> Any | None:
    try:
        from my_trader_pkg.market.market_data_view import get_market_data_view

        mdv = get_market_data_view()
        return mdv.get_rich_quote(instrument_id_obj)
    except Exception:
        return None


def _resolve_quote(ctx: RiskOrderContext, instrument_id_obj: Any) -> Any | None:
    """C-10 修复：行情查询统一走 MarketDataView 权威源.

    旧实现 fallback 到 ``client._latest_quotes``，绕过 MarketDataView
    权威源（违反 authority_sources.md 规则）。新实现：
    1. 优先 MarketDataView.get_rich_quote()（权威源）
    2. MarketDataView 不可用时返回 None（fail-closed）
    不再直接访问 ``client._latest_quotes``.
    """
    quote_obj = _get_rich_quote(instrument_id_obj)
    if quote_obj is not None:
        return quote_obj
    return None


def _make_price_guard() -> GuardCheck:
    def _check(ctx: RiskOrderContext) -> GuardResult:
        from my_trader_pkg.adapters.common.order_validators import validate_price

        instrument_id = ctx.get("instrument_id")
        instrument_id_obj = ctx.get("instrument_id_obj") or instrument_id
        order_price = ctx.get("price")
        order_type = str(ctx.get("order_type", "LIMIT"))
        side = str(ctx.get("side", ""))
        quote_obj = None
        upper_limit = None
        lower_limit = None
        if instrument_id_obj is not None:
            quote_obj = _resolve_quote(ctx, instrument_id_obj)
            if quote_obj is not None:
                upper_limit = getattr(quote_obj, "upper_limit", None)
                lower_limit = getattr(quote_obj, "lower_limit", None)
        ok, reason = validate_price(
            order_price,
            quote_obj,
            upper_limit,
            lower_limit,
            order_type,
            side=side,
        )
        if not ok:
            return GuardResult.deny(reason, "Price")
        return GuardResult.allow("Price")

    return _check


def _make_market_slippage_guard() -> GuardCheck:
    def _check(ctx: RiskOrderContext) -> GuardResult:
        from my_trader_pkg.adapters.common.order_validators import validate_market_slippage

        client = ctx.get("client")
        instrument_id_obj = ctx.get("instrument_id_obj")
        side = str(ctx.get("side", ""))
        quote_obj = None
        max_slip = 0.0
        max_spread = 0.0
        if instrument_id_obj is not None:
            quote_obj = _resolve_quote(ctx, instrument_id_obj)
        if client is not None:
            # private_getattr 清偿 (2026-11-14): 改读执行客户端公有只读属性
            # max_slippage_bps / max_spread_bps（读口统一在共享
            # ExecutionClientMixin，xtquant 与 huaxin 两个宿主同源继承；实现仍读
            # 同一私有槽，兜底 0.0=禁用与旧三参 getattr 逐字一致）。
            max_slip = getattr(client, "max_slippage_bps", 0.0)
            max_spread = getattr(client, "max_spread_bps", 0.0)
        ok, reason = validate_market_slippage(side, quote_obj, max_slip, max_spread)
        if not ok:
            return GuardResult.deny(reason, "MarketSlippage")
        return GuardResult.allow("MarketSlippage")

    return _check


def _make_limit_board_guard() -> GuardCheck:
    def _check(ctx: RiskOrderContext) -> GuardResult:
        from my_trader_pkg.adapters.common.order_validators import validate_limit_board

        _ = ctx.get("client")
        instrument_id_obj = ctx.get("instrument_id_obj")
        # BUG-HX-203（2026-08-17 第三轮审计）：side 归一（HX-RISK-11 同款防御）
        side = str(ctx.get("side", "")).upper()
        quote_obj = None
        upper_limit = None
        lower_limit = None
        if instrument_id_obj is not None:
            quote_obj = _resolve_quote(ctx, instrument_id_obj)
            if quote_obj is not None:
                upper_limit = getattr(quote_obj, "upper_limit", None)
                lower_limit = getattr(quote_obj, "lower_limit", None)
        ok, reason = validate_limit_board(quote_obj, side, upper_limit, lower_limit)
        if not ok:
            return GuardResult.deny(reason, "LimitBoard")
        return GuardResult.allow("LimitBoard")

    return _check


_SELF_TRADE_NON_ACTIVE_STATUSES: frozenset[str] = frozenset(
    {
        "ALL_TRADED",
        "ALL_CANCELED",
        "REJECTED",
        "PART_TRADE_CANCELED",
        "4",
        "6",
        "7",
        "5",  # TORA 数字码（兼容 last_status 写入侧）
    }
)


_SELF_TRADE_SKIP_WARNED = False


def _warn_self_trade_skip_once(client: Any) -> None:
    """非华鑫且未实现自成交上下文的客户端 → 节流告警（可观测性）."""
    global _SELF_TRADE_SKIP_WARNED
    if _SELF_TRADE_SKIP_WARNED:
        return
    _SELF_TRADE_SKIP_WARNED = True
    logger.warning(
        "[SelfTrade] client=%r 无华鑫私有字段且未实现 _build_self_trade_context，"
        "自成交防护跳过（仅登记；xtquant 生产路径已实现协议）",
        type(client).__name__,
    )


def _make_self_trade_guard() -> GuardCheck:
    # C-02 修复（2026-05-08）：旧实现读取 client._active_orders_by_key 字段，
    # 但 HuaxinExecutionClient 从未初始化该字段，每单 AttributeError → fail-closed
    # 拒所有订单。新实现从已存在的 client._order_metadata 反查反向活跃订单
    # （筛掉终态），同样满足 validate_self_trade 的"价交叉"判定语义。
    def _check(ctx: RiskOrderContext) -> GuardResult:
        from my_trader_pkg.adapters.common.order_validators import validate_self_trade

        client = ctx.get("client")
        if client is None:
            return GuardResult.allow("SelfTrade")

        # ── 华鑫路径（既有实现，零行为变化）──
        # audit/#275 C-01 修复（2026-05-27, P0-1）：SelfTrade guard 依赖华鑫
        # ``HuaxinExecutionClient`` 私有元数据 (``with_data_lock`` /
        # ``_order_metadata`` / ``_pending_count_by_key`` /
        # ``_cross_strategy_pending_count``).xtquant ``XtTraderClient``
        # 没有这些字段, 旧实现直接 ``with client.with_data_lock()`` →
        # AttributeError → RiskPipeline.evaluate except 兜成 deny+break →
        # MiniQMT 路线所有真单 100% fail-closed.
        # NEW-01 (audit 2026-06-16): N-9 修复 RiskRules guard 时补全了全部 4 个
        # 华鑫私有属性的 hasattr 检查, 但 SelfTrade guard 仍只查前 2 个
        # (with_data_lock / _order_metadata), 漏 _pending_count_by_key /
        # _cross_strategy_pending_count —— 有前两个但无后两个的客户端过守卫后
        # 仍 AttributeError → deny (N-9 同形缝隙). 与 RiskRules guard 统一修法,
        # hasattr 守卫覆盖 guard 体用到的**全部**华鑫私有属性.
        if (
            hasattr(client, "with_data_lock")
            and hasattr(client, "_order_metadata")
            and hasattr(client, "_pending_count_by_key")
            and hasattr(client, "_cross_strategy_pending_count")
        ):
            instrument_id = str(ctx.get("instrument_id", ""))
            # HX-RISK-11（2026-08-16 预审）：side 统一 upper —— 旧实现
            # `side == "BUY"` 大小写敏感，非规范小写 side 会让反向单收集错向、
            # 价交叉检查静默 no-op、pending 计数键错配。现有生产入口均已
            # canonicalize，此处为 guard 层防御归一。
            side = str(ctx.get("side", "")).upper()
            order_price = ctx.get("price")
            strategy_id = str(ctx.get("strategy_id", ""))
            pending_count = 0
            max_pending = 3
            cross_pending_count = 0
            max_cross_pending = 5
            opposite_pending_orders: list[dict] | None = None
            opposite_side = "SELL" if side == "BUY" else "BUY"
            with client.with_data_lock():
                pending_count = client._pending_count_by_key.get(
                    (instrument_id, strategy_id, side),
                    0,
                )
                cross_pending_count = client._cross_strategy_pending_count.get(
                    (instrument_id, side),
                    0,
                )
                # C-02：从 _order_metadata 反查同标的反向活跃订单
                opp_list: list[dict] = []
                for meta in client._order_metadata.values():
                    if str(meta.get("instrument_id", "")) != instrument_id:
                        continue
                    meta_side = str(meta.get("order_side", "")).upper().rsplit(".", 1)[-1]
                    if meta_side != opposite_side:
                        continue
                    last_status = str(meta.get("last_status", ""))
                    if last_status in _SELF_TRADE_NON_ACTIVE_STATUSES:
                        continue
                    opp_list.append(
                        {
                            "price": meta.get("original_price", 0) or 0,
                            "side": opposite_side,
                        }
                    )
                opposite_pending_orders = opp_list
            max_pending = getattr(client, "_max_self_trade_pending", 3)
            max_cross_pending = getattr(client, "_max_cross_self_trade_pending", 5)
            # 市价单 price=0.0：对 validate_self_trade 归一化为 None，
            # 触发"存在反向挂单即拒"语义
            _raw_price = order_price
            if _raw_price is not None and float(_raw_price) > 0:
                _norm_price: float | None = float(_raw_price)
            else:
                _norm_price = None
            ok, reason = validate_self_trade(
                pending_count,
                max_pending,
                instrument_id,
                cross_pending_count=cross_pending_count,
                max_cross_pending=max_cross_pending,
                side=side,
                order_price=_norm_price,
                opposite_pending_orders=opposite_pending_orders,
            )
            if not ok:
                return GuardResult.deny(reason, "SelfTrade")
            return GuardResult.allow("SelfTrade")

        # ── xtquant / 新 venue 路径（P0-1 移植，2026-08-11）──
        # 客户端实现 ``_build_self_trade_context(instrument_id, side, strategy_id)``
        # 协议时走 venue-agnostic 判定；上下文必须为 dict，否则视为不可用
        # （MagicMock 桩返回非 dict → allow+告警，不误伤既有 stub 测试）。
        self_trade_ctx_fn = getattr(client, "_build_self_trade_context", None)
        if callable(self_trade_ctx_fn):
            instrument_id = str(ctx.get("instrument_id", ""))
            # HX-RISK-11：side 统一 upper（与华鑫路径同修，防御非规范输入）
            side = str(ctx.get("side", "")).upper()
            strategy_id = str(ctx.get("strategy_id", ""))
            try:
                st_ctx = self_trade_ctx_fn(instrument_id, side, strategy_id)
            except Exception:
                return GuardResult.deny("自成交防护上下文获取失败 (fail-closed)", "SelfTrade")
            if not isinstance(st_ctx, dict):
                _warn_self_trade_skip_once(client)
                return GuardResult.allow("SelfTrade")
            # 上下文协议约定：实现方任何内部失败必须返回 {"error": ...}，
            # 此处 fail-closed 拒单（绝不把错误上下文当“干净”放行）。
            _st_error = st_ctx.get("error")
            if _st_error:
                return GuardResult.deny(
                    f"自成交防护上下文不可用: {_st_error} (fail-closed)", "SelfTrade"
                )
            try:
                pending_count = int(st_ctx.get("pending_count", 0) or 0)
                cross_pending_count = int(st_ctx.get("cross_pending_count", 0) or 0)
                max_pending = int(st_ctx.get("max_pending", 3) or 3)
                max_cross_pending = int(st_ctx.get("max_cross_pending", 5) or 5)
            except (TypeError, ValueError):
                return GuardResult.deny("自成交防护上下文字段非法 (fail-closed)", "SelfTrade")
            opposite_pending_orders = st_ctx.get("opposite_pending_orders") or []
            _raw_price = ctx.get("price")
            _st_norm_price: float | None = None
            if _raw_price is not None:
                try:
                    _p = float(_raw_price)
                    _st_norm_price = _p if _p > 0 else None
                except (TypeError, ValueError):
                    _st_norm_price = None
            ok, reason = validate_self_trade(
                pending_count,
                max_pending,
                instrument_id,
                cross_pending_count=cross_pending_count,
                max_cross_pending=max_cross_pending,
                side=side,
                order_price=_st_norm_price,
                opposite_pending_orders=opposite_pending_orders,
            )
            if not ok:
                return GuardResult.deny(reason, "SelfTrade")
            return GuardResult.allow("SelfTrade")

        # ── 其它无协议客户端：维持既有 allow（仅登记告警）──
        _warn_self_trade_skip_once(client)
        return GuardResult.allow("SelfTrade")

    return _check


def _make_connection_guard() -> GuardCheck:
    def _check(ctx: RiskOrderContext) -> GuardResult:
        from my_trader_pkg.adapters.common.order_validators import validate_connection

        client = ctx.get("client")
        # audit/#275 C-01 同形修复（2026-05-27, P0-3, auditor 揭出）:
        # 旧实现裸调 ``client._connected_event.is_set()``. ``_connected_event``
        # 是华鑫 ``HuaxinExecutionClient`` 私有 ``threading.Event`` 字段;
        # xtquant ``XtTraderClient`` 没有该字段 (它的事件叫 ``_trader_connected``,
        # xttrader_client.py:430) → AttributeError → RiskPipeline.evaluate
        # except → deny+break → 与 C-01 同形 fail-closed.
        # 语义: ``_connected_event`` 是华鑫特定的连接状态字段, 非华鑫客户端
        # 不应被本 guard 校验; xt 通道的连接状态由 xt 自己的 ``_trader_connected``
        # / ``_xt_trader.connected()`` 检查 (走 xt 通道内部前置).
        if client is not None and not hasattr(client, "_connected_event"):
            return GuardResult.allow("Connection")
        connected = False
        if client is not None:
            connected = client._connected_event.is_set()
        ok, reason = validate_connection(connected)
        if not ok:
            return GuardResult.deny(reason, "Connection")
        return GuardResult.allow("Connection")

    return _check


def _make_risk_rules_guard() -> GuardCheck:
    # H-11 修复（2026-05-08）：risk_engine 未注入时区分两种语义.
    #   - "重启窗口未就绪" / "可选 guard": 软放过（warning + allow）；
    #   - "运行时 evaluate 抛异常": 仍按 fail-closed deny.
    # 旧实现走 ``validate_risk_rules → _missing_guard``，受 MT_RISK_GUARD_STRICT_MODE
    # 全局开关控制. strict=1 时启动早期 risk_engine 未注入会拒所有订单，没有 fallback
    # 给运维准备时间. 新实现把"未注入"和"运行时异常"解耦，前者警告放行，后者 fail-closed.
    def _check(ctx: RiskOrderContext) -> GuardResult:
        from my_trader_pkg.adapters.common.order_validators import validate_risk_rules

        client = ctx.get("client")
        risk_engine = None
        risk_context = None
        if client is not None:
            risk_engine = getattr(client, "_risk_rule_engine", None)

        # SED-DG-301 收敛（2026-08-18 B 方案裁决批）：client 未注入引擎时回退全局
        # getter（与 FFG/EPG 等 guard 的「client 优先 + 全局兜底」协议对齐）。此前
        # 恒走 H-11 软放过 —— set_risk_rule_engine 生产零调用使规则文件
        # （MT_RISK_RULES_PATH）加载进全局单例后也到不了 guard，防线事实性空转
        # 且设了路径无告警。回退后：设了路径规则真实参与评估；未设路径单例规则
        # 空、evaluate 全过（不误拦）。H-11 收敛为 getter 本身不可用（import/
        # 构造异常）时的最后软放过；getter 正常路径永不返回 None
        # （threadsafe_lazy_with_shutdown reset 后重建而非返 None），故无需
        # 再保留旧「risk_engine 未注入 → 软放过」分支（#3591 追修：死代码移除）。
        if risk_engine is None:
            try:
                from my_trader_pkg.risk.risk_rule_engine import get_risk_rule_engine

                risk_engine = get_risk_rule_engine()
            except Exception as _getter_err:
                logger.warning(
                    "[H-11] RiskRules: 全局规则引擎不可用（%s），软放过本次", _getter_err
                )
                return GuardResult.allow("RiskRules")

        # audit/#275 C-01 同形防御 (2026-05-27, auditor 揭出 P2; N-9 2026-05-29 第二轮
        # 审计补全): 即使 risk_engine 注入了, RiskRules 闭包后续会用
        # ``with_data_lock`` / ``_pending_count_by_key`` / ``_cross_strategy_pending_count``
        # —— 华鑫私有接口, 缺失的客户端调用即 AttributeError → outer except → deny.
        # hasattr 守卫须覆盖 guard 体实际用到的**全部**私有属性 (N-9: 原仅查前两个,
        # 漏 _pending_count_by_key / _cross_strategy_pending_count, 留下"有前两个属性但
        # 无计数 dict 的客户端过守卫后仍 AttributeError → deny"的缝隙), 与 SelfTrade /
        # Connection guard 统一修法.
        # BUG-XTC-102（XTC 一轮，2026-08-18）：探测清单对齐 guard 体实际用到的属性 ——
        # ``_connected_event`` 在现行 guard 体中已无任何消费点（N-9 时点列出的四个
        # 之一，后继版本移除了用法但探测清单未同步），继续探测会把已补齐计数上下文
        # 的 xtquant 客户端（有 with_data_lock/_pending_count_by_key，mixin 补
        # _cross_strategy_pending_count）继续挡在评估外 → MT_RISK_RULES_PATH 规则在
        # 首要发行通道形同虚设。移除该探测项后：华鑫客户端四属性俱全，行为不变；
        # xtquant 客户端三属性俱全，进入评估（OBS-XTC-1: xt 的 pending 计数当前仅
        # 覆盖 algo 切片维度，not_exceed_pending 类规则按 0 计，见 mixin 属性注释）。
        _missing_attrs = [
            attr
            for attr in ("with_data_lock", "_pending_count_by_key", "_cross_strategy_pending_count")
            if not hasattr(client, attr)
        ]
        if client is not None and _missing_attrs:
            # BUG-XTC-102: 软跳过不再静默 —— 缺上下文的通道每类客户端进程内告警一次，
            # 让「规则文件设了但该通道不评估」可观测（对齐 SED-DG-301 的设路径可见性目标）。
            _cls_name = type(client).__name__
            if _cls_name not in _RISK_RULES_SOFTSKIP_WARNED:
                _RISK_RULES_SOFTSKIP_WARNED.add(_cls_name)
                logger.warning(
                    "[BUG-XTC-102] RiskRules: client=%s 缺少 %s，规则引擎在该通道"
                    "不参与评估（MT_RISK_RULES_PATH 规则空转），本进程内只告警本条",
                    _cls_name,
                    "/".join(_missing_attrs),
                )
            return GuardResult.allow("RiskRules")

        if client is None:
            logger.error("风险上下文构建失败: client 未注入", exc_info=False)
            return GuardResult.deny("风险规则引擎异常: client 未注入", "RiskRules")

        try:
            from my_trader_pkg.risk.risk_rule_engine import RiskRuleContext
            from my_trader_pkg.market.trading_session import current_phase as _current_phase

            instrument_id = str(ctx.get("instrument_id", ""))
            # BUG-HX-203（2026-08-17 第三轮审计）：side 归一（HX-RISK-11 同款防御，
            # 写入侧 _pending_count_by_key 键为 canonical 大写）
            side = str(ctx.get("side", "")).upper()
            # HX-RISK-01: 市价单（price 0/None）用对手价折算 order_price/market_value
            eff_price = _resolve_effective_price(ctx)
            order_price_val = float(eff_price) if eff_price is not None else 0.0
            qty_int = int(ctx.get("quantity", 0))
            order_type_str = str(ctx.get("order_type", "LIMIT"))
            order_market_value = order_price_val * qty_int
            # HX-RISK-03（2026-08-16 预审）：is_trading_hours 由交易会话判定，
            # 不再喂 TCP 连接状态 —— 旧实现让 not_trading_hours 规则在「断连」
            # 触发、在「非交易时段但连接存活」漏触发。判定式对齐
            # submit_phases._build_risk_rule_context 的 phase 版权威形态。
            try:
                phase_obj = _current_phase()
                phase_name = str(phase_obj.value)
                try:
                    # SessionPhase 尚未定义 can_submit_orders, cast 显式标记动态
                    # 契约（未来 phase API 提供该方法时自动生效; 缺失/类型错走回退）。
                    is_trading_hours = cast(Any, phase_obj).can_submit_orders()
                except (AttributeError, TypeError):
                    phase_str = phase_name.upper()
                    is_trading_hours = not (
                        phase_str.startswith("AUCTION")
                        or phase_str in ("CLOSED", "PRE_OPEN", "POST_CLOSE", "HALT")
                    )
            except Exception:
                is_trading_hours = True
                phase_name = "unknown"
            with client.with_data_lock():
                pending_for_ctx = client._pending_count_by_key.get(
                    (instrument_id, str(ctx.get("strategy_id", "")), side),
                    0,
                )
                cross_pending_for_ctx = client._cross_strategy_pending_count.get(
                    (instrument_id, side),
                    0,
                )
            ts_init = ctx.get("ts_init", 0)
            # 未接入字段保持未知，只有配置了消费该字段的规则才会拒绝。
            # 不能用 RiskRuleContext 的便利默认0把“未取数”伪装成零风险。
            daily_pnl = None
            try:
                owning_account = str(client._owning_account_id or "")
                account_dlg = client._daily_loss_guard
                if (
                    owning_account
                    and account_dlg is not None
                    and account_dlg.is_global_fallback is False
                    and account_dlg.account_id == owning_account
                ):
                    daily_pnl = float(account_dlg.total_pnl)
            except Exception as exc:
                logger.warning("RiskRules账户日损不可用，保持未知: %s", exc)
            risk_context = RiskRuleContext(
                instrument_id=instrument_id,
                side=side,
                order_value=order_market_value,
                position_value=None,
                total_value=None,
                position_ratio=None,
                daily_pnl=daily_pnl,
                daily_pnl_ratio=None,
                industry=ctx.get("industry") or None,
                industry_ratio=None,
                price_change_pct=None,
                is_trading_hours=is_trading_hours,
                order_price=order_price_val,
                order_quantity=qty_int,
                order_type=order_type_str,
                session_phase=phase_name,
                same_strategy_pending=pending_for_ctx,
                cross_strategy_pending=cross_pending_for_ctx,
                ts_submit_ns=ts_init,
            )
        except Exception as e:
            # H-11：运行时构造 risk_context 异常 → deny（保留 fail-closed 语义）
            logger.error("风险上下文构建失败: %s", e, exc_info=True)
            return GuardResult.deny(f"风险规则引擎异常: {e}", "RiskRules")

        ok, reason = validate_risk_rules(risk_engine, risk_context)
        if not ok:
            return GuardResult.deny(reason, "RiskRules")
        return GuardResult.allow("RiskRules")

    return _check


# ═══════════════════════════════════════════════════════════════════════════
# D-06 第六刀（2026-05-08）：pre_trade_risk_check 风控聚合入口
# ═══════════════════════════════════════════════════════════════════════════
#
# 从 ``execution.py`` 抽出 ``HuaxinExecutionClient._pre_trade_risk_check``
# 的核心实现.它是 ``_submit_order`` Phase 1 的同步风控入口，
# 先做熔断器 try_acquire 然后走 RiskPipeline 权威聚合,
# 最后做 trader 重连状态门控.属于风控聚合主题，并入 risk_pipeline.py.
#
# F-02 收敛（2026-05-08）：去除已失效的双轨注释，本函数是 ``_submit_order``
# Phase 1 的**唯一**风控入口.原 ``submit_phases.pre_trade_risk_check`` 中被
# 本 pipeline 覆盖的 validate_* 调用已删除.
#
# tests 通过 ``monkeypatch.setattr(c, "_pre_trade_risk_check", ...)`` 注入
# mock；client 上保留同名薄 delegate，monkeypatch 路径不变.


def _resolve_order_ts_init_ns(client: Any) -> int:
    """ED-G04 / 台账 D-5：取订单提交时刻的 epoch 纳秒真值（恒非 0）。

    优先级：
    1. ``client._clock.timestamp_ns()`` —— NT LiveClock（与 NT 订单 ``ts_init``
       同源的权威时钟，纳秒）；
    2. ``time.time_ns()`` —— 墙钟兜底（同为 epoch 纳秒口径）。

    各通道 client（华鑫/xtquant/paper/sim）不一定挂 ``_clock``，全部走
    getattr 防御；时钟调用抛异常也回落墙钟 —— 时间戳缺失不得让风控入口炸单
    （fail-open 到墙钟，仍比恒 0 的旧语义严格）。
    """
    clock = getattr(client, "_clock", None)
    ts_fn = getattr(clock, "timestamp_ns", None)
    if callable(ts_fn):
        try:
            return int(ts_fn())
        except Exception:
            logger.debug("client._clock.timestamp_ns() 失败, 回落墙钟", exc_info=True)
    return time.time_ns()


def pre_trade_risk_check(
    client: Any,
    instrument_id_str: str,
    side: str,
    qty_int: int,
    limit_price: float | None = 0.0,
    order_type_str: str = "LIMIT",
    client_order_id: str = "",
    strategy_id: str = "",
    skip_circuit_breaker: bool = False,
    epg_reserve: bool = True,
) -> tuple[bool, str]:
    """事前风控聚合检查（D-06 第六刀，2026-05-08）.

    顺序：

    1. ``validate_circuit_breaker(client._circuit_breaker)``
       —— 唯一前置检查；熔断器不在 RiskPipeline 内（NT 兼容性考量），
       必须在 pipeline 之前先 try_acquire.
       当 ``skip_circuit_breaker=True`` 时跳过（调用方已通过
       ``phase0_acquire_circuit_breaker`` 做过熔断器获取，避免 HALF_OPEN
       态重复消耗试探配额）.
    2. ``RiskPipeline.evaluate(ctx)`` —— 权威风控聚合，覆盖
       EnginePositionGuard / DailyLossGuard / NetExposureGuard /
       ComplianceLimits / LiquidityRiskMonitor / FatFingerGuard /
       SectorExposureGuard / InvestmentRestrictions / RestrictedList.
    3. trader 重连状态门控 —— RECONNECTING / FATAL_ERROR 一律拒单.

    audit 2026-08-15（C 组预审 C-M4）：新增 ``epg_reserve`` 参数（缺省 True，
    华鑫 NT 路径行为零变化）——xtquant 便捷下单（无 NT order、占位 coid）传
    False 实现 EPG check-only（硬上限/裸卖空/T+1 校验保留，仅放弃在途预扣），
    使 xtquant 入口可委托本权威入口而非复制编排（消入口复制漂移）。
    ``limit_price`` 类型放宽为 ``float | None``：市价单可传 None 让金额类
    guard 内部从行情取价（0.0 会按零元金额放行，见 C-M1）。

    Parameters
    ----------
    client: Any
        交易客户端.
    instrument_id_str : str
        标的代码（NT InstrumentId 字符串形式，如 "000001.SZSE"）.
    side : str
        买卖方向 "BUY" / "SELL".
    qty_int : int
        下单数量（整数）.
    limit_price : float, default 0.0
        限价（市价单传 0.0）.
    order_type_str : str, default "LIMIT"
        订单类型 "LIMIT" / "MARKET" 等.
    client_order_id : str, default ""
        客户端订单 ID（审计/跟踪用）.
    skip_circuit_breaker : bool, default False
        为 True 时跳过 ``validate_circuit_breaker`` 步骤.
        条件单预检等路径使用 —— 该路径的最终下单会走 ``_submit_order``
        → Phase 0 ``phase0_acquire_circuit_breaker``，此处跳过可避免
        HALF_OPEN 试探配额被重复消耗.

    Returns
    -------
    tuple[bool, str]
        ``(passed, reason)`` —— passed=True 表示通过；False 时 reason
        是中文人类可读拒因.
    """
    if not skip_circuit_breaker:
        # 经 order_validators 模块 binding 取 validate_circuit_breaker（权威实现
        # 所在）。tests 打桩锚点已随 2026-08-18 共享层迁移：旧
        # ``monkeypatch.setattr(adapters.huaxin.execution, 'validate_circuit_breaker', ...)``
        # 改打 ``adapters.common.order_validators`` —— 函数内 from-import 每次执行
        # 都按模块属性查找，打桩仍可命中。
        from my_trader_pkg.adapters.common import order_validators as _ov

        try:
            ok, reason = _ov.validate_circuit_breaker(client._circuit_breaker)
        except Exception as e:
            ok, reason = False, f"熔断器校验异常: {e}"
        if not ok:
            return False, reason

    # Phase -1（2026-05-09 修复，P0-03）：重连状态门控提到 pipeline 之前.
    # 旧位置在 pipeline 之后 —— 若未来 pipeline.evaluate 改为异常跳过而非
    # deny-break，重连状态可能被绕过；且 pipeline guard 有副作用（如
    # EnginePositionGuard reserve 预扣），应按"零副作用→有副作用"顺序排列.
    # R4-07-PY 修复(2026-06-12): pre_trade_risk_check 是 huaxin/xtquant/
    # paper/sim 共用入口, 其他通道 client 不一定带 _trader_reconnect_state
    # 属性, 直接 `client._trader_reconnect_state` 会 AttributeError 冒泡,
    # 整条订单路径 fail-open/关闸不可控. 改 getattr 兜底.
    _reconnect_state = getattr(client, "_trader_reconnect_state", None)
    # BUG-002 修复 (audit/opus48-20260622): 对账窗口内阻断下单。
    if _reconnect_state in ("RECONNECTING", "FATAL_ERROR", "RECONCILING"):
        return False, f"交易柜台{_reconnect_state}，暂不可下单"

    unsettled = getattr(client, "has_unsettled_position", None)
    if callable(unsettled):
        try:
            if unsettled(str(instrument_id_str)) is True:
                return False, f"{instrument_id_str} 已确认成交尚未完成持仓入账，暂不可下单"
        except Exception as exc:
            return False, f"成交入账状态无法确认，暂不可下单: {exc}"

    _pipeline = get_risk_pipeline()
    if _pipeline.is_empty():
        # C-M4（#3346, 2026-08-15）锁死语义：空管线 → 构建默认 → 在构建产物上
        # evaluate，**不回填 singleton**（test_xtquant_xttrader_risk 锁死）。
        # 生产路径 import 期 bootstrap 已预填 singleton，本分支仅
        # reset_risk_pipeline() 后的测试路径可达。HX-RISK-12（2026-08-16 预审）
        # 曾建议回填对齐，复核与该契约相抵 → 降级不修，留此注释防再挖掘。
        _pipeline = build_default_risk_pipeline()

    # Q 项修复（2026-05-08）：ctx 双字段策略，避免 NT InstrumentId 类型检查异常.
    # - ``instrument_id``：str — 给 LimitBoard / SelfTrade 等用 str 拼 tuple
    #   key 或拼日志的 guard（向后兼容）；
    # - ``instrument_id_obj``：NT InstrumentId — 给 Tradable / Price /
    #   MarketSlippage 等 guard 用 (行情查询经 ``_resolve_quote`` → MarketDataView,
    #   R-14 收敛 2026-05-09: 不再直读 ``client._latest_quotes``;
    #   trading_phase 走 ``client._trading_phase_codes.get(iid)``).
    # 局部 import 避免 risk_pipeline 模块加载期对 NT 形成 hard import 依赖.
    from nautilus_trader.model import InstrumentId as _InstrumentId

    try:
        _iid_obj = _InstrumentId.from_str(str(instrument_id_str))
    except Exception as _exc:
        logger.warning(
            "[risk_pipeline] InstrumentId.from_str 失败 raw=%r: %s",
            instrument_id_str,
            _exc,
        )
        _iid_obj = None

    _ctx: RiskOrderContext = {
        "instrument_id": str(instrument_id_str),
        "instrument_id_obj": _iid_obj,
        "side": side,
        "quantity": qty_int,
        "price": limit_price,
        "order_type": order_type_str,
        "client": client,
        "client_order_id": client_order_id,
        # R-07 修复（2026-05-08 review）：补 strategy_id，让 SelfTrade /
        # RiskRules 等以 (instrument_id, strategy_id, side) 为 key 的同策略
        # pending 计数能正确命中；缺省 "" 与 _pending_count_by_key 写入侧
        # ``str(order.strategy_id)`` 不一致会让自成交防护误判为 0.
        "strategy_id": str(strategy_id),
        # C-M4：EPG check-only 标记透传（xtquant 便捷接口 False，华鑫缺省 True）
        "epg_reserve": epg_reserve,
        # ED-G04 / 台账 D-5（2026-09-15 共享适配层审计）：ts_init 此前唯一生产
        # 构造点不填，RiskRules guard 的 ts_submit_ns 恒 0 —— 未来任何时间维度
        # 规则（限频/冷却）接入即失真。真值优先取 client 挂的 NT 时钟（与订单
        # ts_init 同源的 epoch 纳秒），取不到用墙钟 time_ns() 兜底（同口径），
        # 保证生产路径恒非 0。
        "ts_init": _resolve_order_ts_init_ns(client),
    }
    _populate_irv_ctx_flags(_ctx, client, str(instrument_id_str))
    pipe_result = _pipeline.evaluate(_ctx)
    if pipe_result.rejected:
        return False, "; ".join(pipe_result.reasons)

    return True, ""


def check_circuit_breaker(
    client: Any,
) -> tuple[bool, str]:
    """P2-04 收敛 (2026-05-10)：熔断器门控统一入口。

    算法执行器（close_position / reverse_position / TWAP / VWAP）在
    进入切片循环前需要快速检查熔断器是否 OPEN，避免对已熔断柜台发起
    无意义的下单尝试。

    此函数从 ``risk_pipeline`` 统一出口，替代 ``execution_algo`` 中
    直接 ``from adapters.common.order_validators import validate_circuit_breaker``
    的绕过行为。

    与 ``pre_trade_risk_check`` 一致：经 ``order_validators`` 模块 binding 取
    ``validate_circuit_breaker``（权威实现所在），测试打桩锚点已随 2026-08-18
    共享层迁移改打 ``adapters.common.order_validators``。
    """
    from my_trader_pkg.adapters.common import order_validators as _ov

    try:
        ok, reason = _ov.validate_circuit_breaker(
            cast(CircuitBreaker | None, client._circuit_breaker)
        )
    except Exception as e:
        ok, reason = False, f"熔断器校验异常: {e}"
    return ok, reason


__all__ = [
    "GuardCheck",
    "PipelineResult",
    "RiskOrderContext",
    "RiskPipeline",
    "build_default_risk_pipeline",
    "check_circuit_breaker",
    "get_risk_pipeline",
    "get_t1_check_unavailable_count",
    "pre_trade_risk_check",
    "reset_risk_pipeline",
]


# P3-03（2026-05-09）：模块加载时预初始化 pipeline，消除 pre_trade_risk_check
# 热路径上的 is_empty() 检查 + build 分支.
# R2 修复（2026-05-09 iter 2）：旧实现将 _bootstrap 局部变量重新绑定到
# build_default_risk_pipeline() 返回的新实例，但 threadsafe_lazy 闭包内的
# _instance 仍指向空的旧 RiskPipeline —— 预初始化实际是 NO-OP.
# 新实现：把 build 的 guards 逐个注册进 singleton，确保 get_risk_pipeline()
# 返回已填充的 pipeline.
_pipeline_singleton = get_risk_pipeline()
if _pipeline_singleton.is_empty():
    _built = build_default_risk_pipeline()
    for _guard_name, _guard_fn in _built._guards:
        _pipeline_singleton.register(_guard_name, _guard_fn)
    logger.debug("[P3-03] risk_pipeline 模块导入期预初始化完成 (%d guards)", len(_built._guards))
