"""风控规则引擎模块

基于 business-rules 库的轻量级风控规则引擎，支持 JSON/YAML 格式定义规则，
运行时动态加载/卸载，无需修改代码即可调整风控策略.

核心功能：
  - 声明式规则定义：条件 + 动作，JSON/YAML 格式
  - 内置风控条件：仓位超限 / 亏损超限 / 行业集中度 / 涨跌幅 / 时间窗口
  - 内置风控动作：拒绝下单 / 发出告警 / 触发熔断 / 记录日志
  - 运行时热加载：修改规则文件后自动生效
  - 规则优先级：高优先级规则先执行
  - 审计追踪：所有规则触发事件可追溯

与现有风控体系的关系：
  - Layer 1 — 价格保护    : execution.py（硬编码规则）
  - Layer 2 — 仓位/亏损    : daily_loss_guard / engine_position_guard（分层见 risk/__init__.py）
  - Layer 2.5~2.7         : 行业暴露/限制名单/合规限额（专项规则）
  - Layer 2.8 — 规则引擎   : 本模块（灵活可配置规则，覆盖上述未覆盖的场景）
  - Layer 3 — 熔断器       : circuit_breaker.py

使用方式
--------
::

    from risk_rule_engine import RiskRuleEngine

    engine = RiskRuleEngine()

    # 从 JSON 加载规则
    engine.load_rules_from_file("configs/risk_rules.json")

    # 运行时添加规则
    engine.add_rule({
        "name": "单标的仓位上限",
        "priority": 10,
        "conditions": [
            {"name": "position_ratio_exceeds", "params": {"instrument_id": "600000.SH", "threshold": 0.10}},
        ],
        "actions": [
            {"name": "reject_order", "params": {"reason": "单标的仓位超限"}},
        ],
    })

    # 事前检查
    result = engine.evaluate(context)
    if result.rejected:
        print(f"规则引擎拦截: {result.triggered_rules}")
"""

from __future__ import annotations

import json
import logging
import math
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from my_trader_pkg.common.tz_utils import now_cn
from pathlib import Path
from typing import Any

logger = logging.getLogger("hx.risk_rule_engine")

# P02 收敛（2026-05-07）: 从 errors 权威源导入.
from my_trader_pkg.errors import RiskRuleConfigError, RiskRuleError, RiskRuleEvalError

_BUSINESS_RULES_AVAILABLE = False
try:
    from business_rules import run_all
    from business_rules.actions import rule_action
    from business_rules.fields import FIELD_TEXT
    from business_rules.variables import (
        BaseVariables,
        numeric_rule_variable,
        select_rule_variable,
        string_rule_variable,
    )

    _BUSINESS_RULES_AVAILABLE = True
except ImportError:
    run_all = None
    rule_action = None
    BaseVariables = object
    numeric_rule_variable = None
    string_rule_variable = None
    select_rule_variable = None


# ── 数据模型与规则上下文（2026-09-29 机械抽取至 risk_rule_context，重导出保兼容）──
from my_trader_pkg.risk.risk_rule_context import (
    RiskRuleContext,
    RuleDefinition,
    RuleEvaluationResult,
    _coerce_priority,
)


# ── business-rules 动作函数（模块级，供 run_all 使用）──────
if _BUSINESS_RULES_AVAILABLE:

    class RiskRuleActions:
        """business-rules 动作注册类.

        每个 @rule_action 装饰的方法对应规则定义中的 action name.
        方法签名中的 params 参数需与规则 action 的 params 字段一致.

        每次 ``_evaluate_rule`` 走 business-rules 路径前都重建一个绑定
        当前 ``RiskRuleContext`` 的实例 (A 方案), 让 action 方法能把效果
        写回 context. 这是 2026-05-27 P0-3 修复 (审计 PR #275):
        历史上三个 action 都是 pass, 导致 business-rules 路径完全失效.
        """

        def __init__(self, context: RiskRuleContext) -> None:
            self._context = context

        @rule_action(params={"reason": FIELD_TEXT})
        def reject_order(self, reason: str = "") -> None:
            self._context.reject(reason)

        @rule_action(params={"message": FIELD_TEXT})
        def send_warning(self, message: str = "") -> None:
            self._context.warn(message)

        @rule_action(params={"message": FIELD_TEXT})
        def log_event(self, message: str = "") -> None:
            self._context.log_action(f"LOG: {message}")
            logger.info("规则引擎日志: %s", message)

        # R6-04：自动处置动作（此前 docstring 宣称“触发熔断”但无对应 @rule_action）。
        # 决策层只把请求写回 context（标志+留痕），真实处置由 apply_remediation 执行，
        # 保持决策/执行分离、可测、且规则误配不会在评估期直接掀翻交易。
        @rule_action(params={"reason": FIELD_TEXT})
        def halt_trading(self, reason: str = "") -> None:
            self._context.request_halt(reason or "规则引擎请求停止交易")
            logger.warning("规则引擎请求处置 HALT: %s", reason)

        @rule_action(params={"reason": FIELD_TEXT})
        def trigger_emergency_stop(self, reason: str = "") -> None:
            self._context.request_emergency_stop(reason or "规则引擎请求紧急停机")
            logger.warning("规则引擎请求处置 EMERGENCY_STOP: %s", reason)
else:
    RiskRuleActions = None  # type: ignore[assignment,misc]


def apply_remediation(
    result: RuleEvaluationResult,
    *,
    halt_fn: Callable[[str], None] | None = None,
    emergency_stop_fn: Callable[[str], None] | None = None,
) -> list[str]:
    """把规则引擎产出的处置请求（halt/emergency_stop）落到真实执行器（决策→执行桥）。

    决策层（``RiskRuleContext``/``RiskRuleActions``）只**记录**处置请求，保持纯净可测；
    本函数由风控消费方（``risk_pipeline``）调用，把请求落到权威执行器：
    默认 ``halt_fn`` = ``risk.trading_halt.halt_trading``；``emergency_stop_fn`` 缺省时
    退化为 ``halt_trading``（急停的最强形式即停止交易）。fail-safe：执行器异常记 error
    不外抛（处置尽力而为，不掀翻风控评估）。返回已执行的处置名列表。
    """
    executed: list[str] = []
    if result.emergency_stop_requested:
        try:
            if emergency_stop_fn is not None:
                emergency_stop_fn("risk_rule_engine: emergency_stop requested")
            else:
                from my_trader_pkg.risk.trading_halt import halt_trading

                halt_trading("risk_rule_engine: emergency_stop requested")
            executed.append("emergency_stop")
        except Exception:  # 处置尽力而为，不掀翻风控评估
            logger.error("apply_remediation: emergency_stop 执行失败", exc_info=True)
    if result.halt_requested:
        try:
            if halt_fn is not None:
                halt_fn("risk_rule_engine: halt requested")
            else:
                from my_trader_pkg.risk.trading_halt import halt_trading

                halt_trading("risk_rule_engine: halt requested")
            executed.append("halt_trading")
        except Exception:  # 处置尽力而为，不掀翻风控评估
            logger.error("apply_remediation: halt_trading 执行失败", exc_info=True)
    return executed


class RiskRuleEngine:
    """风控规则引擎.

    Parameters
    ----------
    config_path : str | Path | None
        规则配置文件路径（JSON 格式）.
    auto_reload : bool
        是否自动检测文件变更并重载.默认 False.
    """

    def __init__(
        self,
        *,
        config_path: str | Path | None = None,
        auto_reload: bool = False,
    ) -> None:
        self._lock = threading.Lock()
        self._rules: dict[str, RuleDefinition] = {}
        from my_trader_pkg.common.audit import InMemoryAuditLog

        self._audit_store = (
            InMemoryAuditLog()
        )  # P2-06 收敛: 默认值来自 ConfigManager audit.max_entries / audit.trim_to
        self._auto_reload = auto_reload
        self._config_path: Path | None = None
        self._last_load_time: float = 0.0
        self._eval_exception_count: int = 0

        if config_path is not None:
            self._config_path = Path(config_path)
            self.load_rules_from_file(config_path)

        from my_trader_pkg.env_utils import env_str

        env_path = env_str("MT_RISK_RULES_PATH", "").strip()
        if env_path:
            # SED-DG-301 追修（2026-08-18）：路径设了但文件不存在时必须告警。
            # 旧实现静默跳过 → 运维 typo 路径时引擎空规则运行、无任何提示，
            # 「设了路径」与「规则生效」的期望错配无感知面（仅 log，行为不变）。
            if Path(env_path).exists():
                self._config_path = Path(env_path)
                self.load_rules_from_file(env_path)
            else:
                logger.warning(
                    "MT_RISK_RULES_PATH=%s 指向的规则文件不存在，"
                    "规则引擎将以空规则集运行（不拦单），请检查路径配置",
                    env_path,
                )

        if not _BUSINESS_RULES_AVAILABLE:
            logger.warning(
                "business-rules 未安装，规则引擎将使用内置简化评估器."
                "请运行: pip install business-rules"
            )

        if self._rules:
            logger.info(
                "RiskRuleEngine 已就绪 | rules=%d business_rules=%s",
                len(self._rules),
                _BUSINESS_RULES_AVAILABLE,
            )
        else:
            # 审计 2026-09-14（钱侧批 5 Arule-C04）：空规则集只打 info 会让
            # 「已就绪 rules=0」与「规则齐备全绿」在监控面不可区分（零防守假绿）。
            # 升级为 warning（仅 log，行为不变，对齐 SED-DG-301 设路径可见性口径）：
            # 未配置规则属有意降级时运维可见；误以为已配置时能立即感知零防守。
            logger.warning(
                "RiskRuleEngine 已就绪 | rules=0（规则集为空：规则引擎零防守，"
                "本通道仅靠其余风控守卫拦截；如非有意降级请检查 rules_path 配置）"
                " business_rules=%s",
                _BUSINESS_RULES_AVAILABLE,
            )

    def add_rule(self, rule_def: dict[str, Any]) -> None:
        """添加规则.

        Parameters
        ----------
        rule_def : dict
            规则定义，包含 name / priority / conditions / actions.

        Raises
        ------
        ValueError
            ``priority`` 非 int（J3-B1 RRE-03，2026-09-28）：字符串 priority 会在
            ``evaluate`` 的 ``sorted(key=priority)`` 抛 TypeError 穿透全部兜底
            ⇒ 修文件前每单全拒。加载入口拒绝坏类型，不放行进内存。
        """
        name = rule_def.get("name", "")
        if not name:
            logger.warning("规则缺少名称，跳过")
            return

        rule = RuleDefinition(
            name=name,
            priority=_coerce_priority(rule_def.get("priority", 0), name),
            enabled=rule_def.get("enabled", True),
            conditions=rule_def.get("conditions", []),
            actions=rule_def.get("actions", []),
            description=rule_def.get("description", ""),
        )

        with self._lock:
            self._rules[name] = rule

        logger.info(
            "添加规则: %s priority=%d conditions=%d actions=%d",
            name,
            rule.priority,
            len(rule.conditions),
            len(rule.actions),
        )

    def remove_rule(self, name: str) -> bool:
        """移除规则."""
        with self._lock:
            return self._rules.pop(name, None) is not None

    def enable_rule(self, name: str) -> None:
        """启用规则."""
        with self._lock:
            if name in self._rules:
                self._rules[name].enabled = True

    def disable_rule(self, name: str) -> None:
        """禁用规则."""
        with self._lock:
            if name in self._rules:
                self._rules[name].enabled = False

    def evaluate(self, context: RiskRuleContext) -> RuleEvaluationResult:
        """评估所有规则.

        Parameters
        ----------
        context : RiskRuleContext
            风控上下文数据.

        Returns
        -------
        RuleEvaluationResult

        Raises
        ------
        TypeError
            系统级类型错误（规则数据结构损坏等），不应静默吞掉.
        """
        from my_trader_pkg.configs import get_config

        if not get_config().get_bool("risk.rule_engine.enabled", True):
            # 总开关仅停止本引擎新增评估，不能撤销其他守卫已作出的判定。
            return RuleEvaluationResult(
                rejected=context.rejected,
                warnings=list(context._warnings),
                actions_taken=list(context._actions_taken),
                halt_requested=context.halt_requested,
                emergency_stop_requested=context.emergency_stop_requested,
            )

        if self._auto_reload and self._config_path:
            self._maybe_reload()

        result = RuleEvaluationResult()

        with self._lock:
            sorted_rules = sorted(
                self._rules.values(),
                key=lambda r: r.priority,
                reverse=True,
            )

            for rule in sorted_rules:
                if not rule.enabled:
                    continue

                try:
                    triggered = self._evaluate_rule(rule, context)
                except RiskRuleEvalError as e:
                    logger.error(
                        "规则评估业务异常 [%s]: %s — 安全拒单 (fail-closed)",
                        rule.name,
                        e,
                        exc_info=True,
                    )
                    context.reject(f"规则 [{rule.name}] 评估业务异常，安全拒单: {e}")
                    context._warnings.append(f"规则 [{rule.name}] 评估异常: {e}")
                    triggered = False
                    result.rejected = True
                except Exception as e:
                    self._eval_exception_count += 1
                    logger.critical(
                        "规则评估系统异常 [%s]: %s — 安全拒单 (fail-closed) | 累计异常=%d",
                        rule.name,
                        e,
                        self._eval_exception_count,
                        exc_info=True,
                    )
                    context.reject(
                        f"规则 [{rule.name}] 评估异常，安全拒单: {type(e).__name__}: {e}"
                    )
                    triggered = False
                    result.rejected = True

                if triggered:
                    result.triggered_rules.append(rule.name)
                    self._audit("TRIGGERED", rule.name, context)

                    if context.rejected:
                        result.rejected = True
                        break

                if not triggered and context.rejected:
                    result.rejected = True
                    result.triggered_rules.append(f"{rule.name}(fail-closed)")
                    break

        result.warnings = list(context._warnings)
        result.actions_taken = list(context._actions_taken)
        # R6-04：把处置请求透传到结果，供消费方（risk_pipeline）经 apply_remediation 执行
        result.halt_requested = context.halt_requested
        result.emergency_stop_requested = context.emergency_stop_requested

        return result

    def _evaluate_rule(self, rule: RuleDefinition, context: RiskRuleContext) -> bool:
        """评估单条规则.

        优先使用 business-rules 引擎，回退到内置简化评估器.
        """
        if _BUSINESS_RULES_AVAILABLE and RiskRuleActions is not None:
            try:
                br_rule = {
                    "conditions": {"all": rule.conditions},
                    "actions": rule.actions,
                }
                # 每次新建 actions 实例并注入 context, 让 reject_order /
                # send_warning / log_event 能写回 context (P0-3 修复).
                actions = RiskRuleActions(context=context)
                # business-rules 的 run_all 返回 rule_was_triggered (任一条规则
                # condition 命中即 True), 这正是 _evaluate_rule 上层用来决定
                # 是否记 triggered_rules + 写 _audit 的"触发"语义.
                # 历史上这里 `return context.rejected`, 导致仅 send_warning /
                # log_event 的规则即便命中也不进 audit (P0-3 修复二审 followup).
                triggered = run_all(
                    [br_rule],
                    defined_variables=context,
                    defined_actions=actions,
                )
                return bool(triggered)
            except Exception as e:
                logger.warning("business-rules 引擎执行失败，回退到内置评估器: %s", e)
        return self._builtin_evaluate(rule, context)

    @staticmethod
    def _finite_threshold(
        params: dict[str, Any], default: float, context: RiskRuleContext
    ) -> float:
        """配置阈值必须有限。缺省走 default（order_value_exceeds 默认 inf 表示无上限）。

        显式 NaN/Inf 使 ``x > threshold`` 恒假，规则静默死亡（R5Z3-02）。
        """
        if "threshold" not in params:
            return default
        raw = params["threshold"]
        if raw is None:
            context.reject("规则阈值 threshold 为 None，规则不可评估")
            return 0.0
        try:
            value = float(raw)
        except (TypeError, ValueError):
            context.reject("规则阈值 threshold 类型无效，规则不可评估")
            return 0.0
        if not math.isfinite(value):
            context.reject(f"规则阈值 threshold 为非有限值 ({value})，规则不可评估")
            return 0.0
        return value

    def _builtin_evaluate(self, rule: RuleDefinition, context: RiskRuleContext) -> bool:
        """内置简化规则评估器.

        支持的条件：
          - position_ratio_exceeds: 仓位比例超限
          - daily_loss_exceeds: 日内亏损超限
          - industry_ratio_exceeds: 行业集中度超限
          - price_change_exceeds: 涨跌幅超限
          - not_trading_hours: 非交易时间
          - order_value_exceeds: 单笔金额超限

        支持的动作：
          - reject_order: 拒绝下单
          - send_warning: 发出告警
          - log_event: 记录日志
        """
        all_conditions_met = True

        for cond in rule.conditions:
            cond_name = cond.get("name", "")
            params = cond.get("params", {})

            if cond_name == "position_ratio_exceeds":
                threshold = self._finite_threshold(params, 1.0, context)
                position_ratio = context._safe_float("position_ratio")
                if not (position_ratio > threshold):
                    all_conditions_met = False

            elif cond_name == "daily_loss_exceeds":
                # A-08 收敛 (2026-05-09): 明确双路径边界 + 阈值收敛.
                # DailyLossGuard 是 Layer 2 硬限制 (auto_stop=True 触发紧急停止),
                # 阈值固定从 ConfigManager risk.daily_loss.max_daily_loss 读;
                # 本路径是 Layer 2.8 软规则 — YAML 配置驱动, 默认动作为
                # send_warning / reject_order, 不触发紧急停止.
                # 阈值 fallback: YAML 未显式指定 threshold 时, 取与
                # DailyLossGuard 相同的 ConfigManager 阈值, 避免双源默认值漂移.
                configured = (
                    self._finite_threshold(params, 0.0, context) if "threshold" in params else None
                )
                if configured is None:
                    try:
                        from my_trader_pkg.configs import get_config

                        threshold = float(
                            get_config().get_decimal("risk.daily_loss.max_daily_loss", "50000")
                        )
                    except Exception as _rre_e:
                        logger.warning(
                            "RRE daily_loss_exceeds 阈值读取失败，使用保守默认值: %s", _rre_e
                        )
                        threshold = 2000.0
                else:
                    threshold = configured
                # D-001 修复: 经 _safe_float 取 daily_pnl，拦截 NaN/Inf。直接读
                # context.daily_pnl 时 NaN 使 `NaN < -threshold` 恒为 False → 日亏软
                # 规则静默不触发且不拒单 (fail-open)；_safe_float 对非有限值 reject
                # (fail-closed)，再由 evaluate() 的 `not triggered and rejected` 兜底拒单。
                daily_pnl = context._safe_float("daily_pnl")
                if not (daily_pnl < -abs(threshold)):
                    all_conditions_met = False

            elif cond_name == "industry_ratio_exceeds":
                threshold = self._finite_threshold(params, 1.0, context)
                industry_ratio = context._safe_float("industry_ratio")
                if not (industry_ratio > threshold):
                    all_conditions_met = False

            elif cond_name == "price_change_exceeds":
                threshold = self._finite_threshold(params, 0.1, context)
                price_change_pct = context._safe_float("price_change_pct")
                if not (abs(price_change_pct) > threshold):
                    all_conditions_met = False

            elif cond_name == "not_trading_hours":
                if context.is_trading_hours:
                    all_conditions_met = False

            elif cond_name == "order_value_exceeds":
                threshold = self._finite_threshold(params, float("inf"), context)
                # 专项整治（2026-08-08）：与 daily_pnl 的 D-001 模式对齐，经 _safe_float
                # 拦截 NaN/Inf。直接读 context.order_value 时 NaN 使 `NaN > threshold`
                # 恒为 False → "单笔超限"规则静默不触发且不拒单（fail-open）。_safe_float
                # 对非有限值置 context.rejected → evaluate() 的 fail-closed 兜底拒单。
                order_value = context._safe_float("order_value")
                if not (order_value > threshold):
                    all_conditions_met = False

            elif cond_name == "always_true":
                pass

            else:
                # BUG-001 修复 (2026-06-14): 未知条件名走 fail-closed。
                # 旧实现 return False (fail-open): 拼写错误/未知条件让规则静默失效,
                # 本应 reject_order 的规则被跳过 → 风控绕过。
                # 修复: 未知条件视为"条件满足"(fail-closed),确保含未知条件的规则
                # 能触发其 action(如 reject_order),防止配置错误导致风控失效。
                logger.error(
                    "内置评估器不支持的规则条件: %s (规则: %s)，fail-closed 视为条件满足",
                    cond_name,
                    rule.name,
                )
                # 在 actions_taken 留痕,使 fail-closed 决策可审计(满足
                # test_unknown_condition_not_triggered 对 "不支持/fail-closed" 的断言).
                context.log_action(
                    f"fail-closed: 不支持的条件 {cond_name} (规则: {rule.name}) 视为满足"
                )
                # 不设置 all_conditions_met = False,让该条件被视为满足

            if not all_conditions_met:
                break

        if not all_conditions_met:
            return False

        for action in rule.actions:
            action_name = action.get("name", "")
            params = action.get("params", {})

            if action_name == "reject_order":
                reason = params.get("reason", f"规则 {rule.name} 触发拦截")
                context.reject(reason)

            elif action_name == "send_warning":
                message = params.get("message", f"规则 {rule.name} 触发预警")
                context.warn(message)

            elif action_name == "log_event":
                message = params.get("message", f"规则 {rule.name} 触发")
                context.log_action(f"LOG: {message}")
                logger.info("规则引擎日志: %s", message)

            else:
                # 与未知 condition 对称：拼错/文档宣称但不存在的动作不得静默 no-op。
                logger.error(
                    "内置评估器不支持的规则动作: %s (规则: %s)，fail-closed 拒单",
                    action_name,
                    rule.name,
                )
                context.reject(f"fail-closed: 不支持的动作 {action_name} (规则: {rule.name})")
                context.log_action(f"fail-closed: 不支持的动作 {action_name} (规则: {rule.name})")

        return True

    def load_rules_from_file(self, path: str | Path) -> int:
        """从 JSON 文件加载规则."""
        try:
            p = Path(path)
            if not p.exists():
                logger.warning("规则文件不存在: %s", p)
                return 0

            with open(p, encoding="utf-8") as f:
                cfg = json.load(f)

            rules = cfg.get("rules", [])
            if not isinstance(rules, list):
                logger.error("规则文件 %s 的 rules 字段不是列表, 放弃本次重载 (保留旧规则)", p)
                self._last_load_time = p.stat().st_mtime
                return 0

            # 原子替换 (24h 审计 20260825): 锁外完整构建新规则集, 全部合法才
            # 整体换入。旧实现先 clear 再逐条 add, 有两个失败面 ——
            # ① clear 与逐条 add 之间并发 evaluate() 拿到空/残缺规则集
            #   (下单前风控 fail-open 空窗);
            # ② 任一条目损坏 (非 dict) 抛 AttributeError 时旧规则已被清掉,
            #   且 _last_load_time 不更新 → 每次 evaluate 重读再失败,
            #   规则集永久停留在空/残缺状态。
            new_rules: dict[str, RuleDefinition] = {}
            for rule_def in rules:
                if not isinstance(rule_def, dict):
                    logger.error(
                        "规则文件 %s 含非对象条目 %r, 放弃本次重载 (保留旧规则)", p, rule_def
                    )
                    self._last_load_time = p.stat().st_mtime
                    return 0
                name = rule_def.get("name", "")
                if not name:
                    logger.warning("规则缺少名称，跳过")
                    continue
                # J3-B1 RRE-03（2026-09-28）：priority 坏类型按「坏条目放弃」
                # 口径处理——跳过该条并告警，不整文件回退（非对象条目才回退），
                # 更不允许带病进内存（evaluate 的 sorted 会 TypeError 穿透
                # 全部兜底 ⇒ 每单全拒直到文件修好）。
                try:
                    priority = _coerce_priority(rule_def.get("priority", 0), name)
                except ValueError as exc:
                    logger.error("规则 %s priority 非法，跳过该条: %s", name, exc)
                    continue
                new_rules[name] = RuleDefinition(
                    name=name,
                    priority=priority,
                    enabled=rule_def.get("enabled", True),
                    conditions=rule_def.get("conditions", []),
                    actions=rule_def.get("actions", []),
                    description=rule_def.get("description", ""),
                )

            with self._lock:
                self._rules = new_rules

            self._last_load_time = p.stat().st_mtime
            logger.info("从 %s 加载规则: %d 条", p, len(new_rules))
            return len(new_rules)
        except Exception as e:
            logger.error("加载规则文件失败: %s", e)
            return 0

    def save_rules_to_file(self, path: str | Path) -> None:
        """将当前规则保存到 JSON 文件."""
        with self._lock:
            rules = []
            for rule in self._rules.values():
                rules.append(
                    {
                        "name": rule.name,
                        "priority": rule.priority,
                        "enabled": rule.enabled,
                        "conditions": rule.conditions,
                        "actions": rule.actions,
                        "description": rule.description,
                    }
                )

            data = {"rules": rules, "saved_at": now_cn().isoformat()}

        try:
            p = Path(path)
            p.parent.mkdir(parents=True, exist_ok=True)
            with open(p, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2, allow_nan=False)
            logger.info("规则已保存到 %s (%d 条)", p, len(rules))
        except Exception as e:
            logger.error("保存规则文件失败: %s", e)

    def _maybe_reload(self) -> None:
        """自动检测文件变更并重载."""
        if self._config_path is None:
            return
        try:
            mtime = self._config_path.stat().st_mtime
            if mtime > self._last_load_time:
                logger.info("检测到规则文件变更，自动重载")
                self.load_rules_from_file(self._config_path)
        except Exception:
            logger.exception("规则文件检测/重载失败，继续使用已有规则")

    def get_rules(self) -> list[dict[str, Any]]:
        """获取所有规则定义."""
        with self._lock:
            return [
                {
                    "name": r.name,
                    "priority": r.priority,
                    "enabled": r.enabled,
                    "conditions": r.conditions,
                    "actions": r.actions,
                    "description": r.description,
                }
                for r in sorted(self._rules.values(), key=lambda x: x.priority, reverse=True)
            ]

    def get_audit_log(self, limit: int = 100) -> list[dict[str, Any]]:
        """获取审计日志."""
        return self._audit_store.get_entries(limit)

    def _audit(self, event: str, rule_name: str, context: RiskRuleContext) -> None:
        # 通过 InMemoryAuditLog 的 **extra 通道把 rule / event / rejected 字段保留
        # 在条目顶层 (而非塞进 messages 字符串里), 让审计消费侧能直接按字段查询.
        self._audit_store.record(
            level=event,
            instrument_id=context.instrument_id,
            messages=[f"rule={rule_name} rejected={context.rejected}"],
            event=event,
            rule=rule_name,
            rejected=context.rejected,
        )


from my_trader_pkg.common.singleton import threadsafe_lazy_with_shutdown

_raw_get_risk_rule_engine, _shutdown_risk_rule_engine = threadsafe_lazy_with_shutdown(
    lambda: RiskRuleEngine()
)


def get_risk_rule_engine() -> RiskRuleEngine:
    from my_trader_pkg.engine.engine_context import get_engine_context

    ctx = get_engine_context()
    engine = getattr(ctx, "risk_rule_engine", None) if ctx is not None else None
    if engine is not None:
        return engine
    return _raw_get_risk_rule_engine()


def reset_risk_rule_engine_for_test() -> None:
    """测试辅助: reset 已构造的全局 lazy 单例.

    danger-zone 复核: 仅测试 teardown 复位 API, 不改规则评估与 fail-closed 路径.

    根因 (POLL-01): ``get_risk_rule_engine()`` 进程级共享;
    部分测试 ``add_rule`` / ``load_rules_from_file`` 后无 teardown
    → 残留规则泄漏到后续风控 / 下单路径.
    不调用 ``get_risk_rule_engine()`` 以免为清理而构造新引擎.
    """
    _shutdown_risk_rule_engine()


__all__ = [
    "apply_remediation",
    "RiskRuleConfigError",
    "RiskRuleContext",
    "RiskRuleEngine",
    "RiskRuleError",
    "RiskRuleEvalError",
    "RuleDefinition",
    "RuleEvaluationResult",
    "get_risk_rule_engine",
    "reset_risk_rule_engine_for_test",
]
