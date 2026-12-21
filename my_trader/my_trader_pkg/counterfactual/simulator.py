"""CFSimulator — 反事实模拟器核心 (Phase 4 S4.3, 2026-05-15).

模式
====
``predictor(state: dict) -> dict`` 是用户自定义的"模型 + 撮合"; 模拟器仅:
1. 应用 mutators 到 baseline_state
2. 调 predictor 得到 counterfactual_outcome
3. 与 baseline_outcome 算 delta
4. 写 :class:`CFRunResult` 到 journal

模拟器不知道 NT / 风控 / 模型细节 — 它只是把所有反事实跑的 plumbing 收敛到
一处, 让上层 (前端 ExplainView 或运维 CLI) 可以按"换个模型 / 调下价格"
快速产出对照.

线程模型
========
``run`` 同步; 一个 predictor 内部若需要重型 IO 自己异步即可. ``CFSimulator``
本身不持线程池 (与 ``ShadowRunner`` 不同: shadow 是 N×并行, cf 是单线程串行).
"""

from __future__ import annotations

import copy
import logging
import math
import threading
import time
from collections.abc import Callable
from typing import Any

from .journal import CFJournal
from .mutators import BaseMutator, apply_mutations
from .registry import CFScenarioRegistry, get_default_cf_registry
from .types import (
    CFMutation,
    CFRunResult,
    CFScenario,
    new_run_id,
)

logger = logging.getLogger("hx.counterfactual.simulator")


DEFAULT_PREDICTOR_ID = "lgbm_champion"
"""CF-N7c (2026-09-30): ``run`` 未指定 predictor_id 时的默认回退 id.
与 AI Service 进程注册的 champion predictor 命名一致 (ai_tools 工具链
``cf_run`` 留空即走默认, 对齐 schema「留空走默认 champion」描述)."""


Predictor = Callable[[dict[str, Any]], Any]
"""predictor 协议: 接 state, 返 outcome dict.

outcome 推荐含 ``pnl: float`` 才能算 ``delta_pnl``; 其它数值键会自动收入
``delta_summary``.
"""


def _cf_enabled() -> bool:
    # Sprint 3-C (2026-05-19): 默认翻 True. 反事实是只读模拟, 不接撮合, R1 安全.
    # 关闭走 ``MT_CF_ENABLED=0`` 或 ``CFSimulator(enable_override=False)``.
    try:
        from my_trader_pkg.env_utils import env_bool

        return env_bool("MT_CF_ENABLED", True)
    except Exception:
        return True


def _cf_autowrite_enabled() -> bool:
    """Sprint 3-C 新增: 控制默认 simulator 是否把 run result 落盘.

    分离 ``MT_CF_ENABLED`` (能不能跑) 与 ``MT_CF_AUTOWRITE_ENABLED`` (是否
    自动落 ``logs/cf_scenarios.jsonl``) — flip 默认开后给 1 周 dry-run 缓冲:
    跑得了但 in-memory only, 验证 predictor 行为后再 flip autowrite.
    """
    try:
        from my_trader_pkg.env_utils import env_bool

        return env_bool("MT_CF_AUTOWRITE_ENABLED", False)
    except Exception:
        return False


# ──────────────────────────────────────────────────────────────────────────────
# Simulator
# ──────────────────────────────────────────────────────────────────────────────


class CFSimulator:
    """反事实模拟器.

    Parameters
    ----------
    registry : CFScenarioRegistry, optional
        scenario 库; ``None`` → 共享默认.
    journal : CFJournal, optional
        ``None`` → 非持久化测试 journal.
    enable_override : bool | None
        ``None`` 走 ``MT_CF_ENABLED``; 显式覆盖环境变量.
    """

    def __init__(
        self,
        *,
        registry: CFScenarioRegistry | None = None,
        journal: CFJournal | None = None,
        enable_override: bool | None = None,
    ) -> None:
        self._registry = registry if registry is not None else get_default_cf_registry()
        # Sprint 3-C: 默认 journal 是否持久化由 MT_CF_AUTOWRITE_ENABLED 决定;
        # 显式传 journal 完全覆盖, 走调用方约定.
        if journal is None:
            journal = CFJournal(persistent=_cf_autowrite_enabled())
        self._journal = journal
        self._enable_override = enable_override
        self._predictors: dict[str, Predictor] = {}
        self._lock = threading.Lock()

    # ──────────────────────────────────────────────────────────────
    # Properties
    # ──────────────────────────────────────────────────────────────

    @property
    def journal(self) -> CFJournal:
        return self._journal

    @property
    def registry(self) -> CFScenarioRegistry:
        return self._registry

    @property
    def enabled(self) -> bool:
        if self._enable_override is not None:
            return self._enable_override
        return _cf_enabled()

    # ──────────────────────────────────────────────────────────────
    # Predictor management
    # ──────────────────────────────────────────────────────────────

    def register_predictor(self, predictor_id: str, predictor: Predictor) -> None:
        if not callable(predictor):
            raise TypeError("predictor 必须可调用")
        with self._lock:
            self._predictors[predictor_id] = predictor

    def deregister_predictor(self, predictor_id: str) -> None:
        with self._lock:
            self._predictors.pop(predictor_id, None)

    def list_predictors(self) -> list[str]:
        with self._lock:
            return sorted(self._predictors.keys())

    # ──────────────────────────────────────────────────────────────
    # Main entry
    # ──────────────────────────────────────────────────────────────

    def run(
        self,
        *,
        scenario_id: str | None = None,
        scenario: CFScenario | None = None,
        baseline_state: dict[str, Any] | None = None,
        baseline_outcome: dict[str, Any] | None = None,
        mutations: list[BaseMutator | CFMutation | dict[str, Any]] | None = None,
        predictor_id: str = "",
        predictor: Predictor | None = None,
        tag: str = "",
    ) -> CFRunResult:
        """跑一次反事实.

        scenario 来源优先级:
        1. 显式传 ``scenario`` 对象
        2. ``scenario_id`` + registry 查找
        3. 三个 baseline_* 参数 (临时, 不入 registry)

        predictor 来源优先级:
        1. 显式传 ``predictor`` callable
        2. ``predictor_id`` 在已注册 predictor 中查找
        """
        # 解析 scenario
        sc = self._resolve_scenario(scenario_id, scenario, baseline_state, baseline_outcome)
        # CF-N12 配套: mutator 解析/构造错误 (未知 type / 空标识 / 参数非法) 与
        # apply 同口径承接进 result.error, 不裸抛反噬调用方 (R1)
        try:
            mutator_list = self._resolve_mutators(mutations or [])
            applied = [m.to_mutation() for m in mutator_list]
        except Exception as exc:
            logger.exception("cf mutator 解析失败")
            return self._finalize(
                run_id=new_run_id(),
                scenario=sc,
                applied=[],
                mutated_state=dict(sc.baseline_state),
                outcome={},
                error=f"mutation_error: {exc}",
                predictor_id=predictor_id,
                ts=time.time(),
                tag=tag,
            )

        run_id = new_run_id()
        ts = time.time()

        if not self.enabled:
            # O-017: disabled 也走 _finalize 落 journal, 与 archived 分支口径一致
            return self._finalize(
                run_id=run_id,
                scenario=sc,
                applied=applied,
                mutated_state={},
                outcome={},
                error="cf_disabled",
                predictor_id=predictor_id,
                ts=ts,
                tag=tag,
            )

        # archived scenario 拒跑
        if sc.status == "archived":
            return self._finalize(
                run_id=run_id,
                scenario=sc,
                applied=applied,
                mutated_state=dict(sc.baseline_state),
                outcome={},
                error="scenario_archived",
                predictor_id=predictor_id,
                ts=ts,
                tag=tag,
            )

        # O-009: draft 拒跑 (types.CFScenarioStatus 注释承诺「draft 不接受 run」)
        if sc.status == "draft":
            return self._finalize(
                run_id=run_id,
                scenario=sc,
                applied=applied,
                mutated_state=dict(sc.baseline_state),
                outcome={},
                error="scenario_draft",
                predictor_id=predictor_id,
                ts=ts,
                tag=tag,
            )

        # 应用 mutations
        # CF-01 (2026-09-30, 并行审计 #6811 发现 + 本 PR 独立复核证实, 双路交叉印证):
        # 喂 predictor / 落 run 结果的必须是 baseline_state 的**防御性深拷贝**。
        # 零突变时 apply_mutations(state, []) 原样返回同一对象 (循环体不执行 ⇒ 无
        # 任一 mutator 的 deepcopy), 而 sc 来自 registry.get() = 缓存**活对象** ⇒
        # predictor 就地改写会污染 registry 基线, 并可经 autosave 持久化到磁盘
        # (下一次同 scenario 的「基线」已被上一轮反事实悄悄改掉, Δ 口径失真)。
        try:
            mutated = apply_mutations(copy.deepcopy(sc.baseline_state), mutator_list)
        except Exception as exc:
            logger.exception("cf apply_mutations 失败")
            return self._finalize(
                run_id=run_id,
                scenario=sc,
                applied=applied,
                mutated_state=dict(sc.baseline_state),
                outcome={},
                error=f"mutation_error: {exc}",
                predictor_id=predictor_id,
                ts=ts,
                tag=tag,
            )

        # 解析 predictor (CF-N7c: 空 id 回退默认 —— lgbm_champion 优先, 否则字典序首个)
        pred_fn, resolved_pid = self._resolve_predictor(predictor_id, predictor)
        if pred_fn is None:
            return self._finalize(
                run_id=run_id,
                scenario=sc,
                applied=applied,
                mutated_state=mutated,
                outcome={},
                # 注: 错误串保持既有口径 (killers 断言严格相等), 区分信息走 predictor_id 字段
                error="predictor_not_found",
                predictor_id=predictor_id,
                ts=ts,
                tag=tag,
            )
        predictor_id = resolved_pid

        # O-006: predictor 声明不消费的 mutation type 显式报错, 不做假 Δ=0
        supported = getattr(pred_fn, "supported_mutation_types", None)
        if supported is not None:
            bad = sorted({m.mutation_type for m in applied if m.mutation_type not in supported})
            if bad:
                return self._finalize(
                    run_id=run_id,
                    scenario=sc,
                    applied=applied,
                    mutated_state=mutated,
                    outcome={},
                    error=f"mutation_not_consumed_by_predictor: {', '.join(bad)}",
                    predictor_id=predictor_id,
                    ts=ts,
                    tag=tag,
                )

        # 跑 predictor
        try:
            outcome = pred_fn(mutated)
            if not isinstance(outcome, dict):
                outcome = {"value": outcome}
        except Exception as exc:
            logger.exception("cf predictor 抛错, 不反噬调用方")
            return self._finalize(
                run_id=run_id,
                scenario=sc,
                applied=applied,
                mutated_state=mutated,
                outcome={},
                error=f"{type(exc).__name__}: {exc}",
                predictor_id=predictor_id,
                ts=ts,
                tag=tag,
            )

        return self._finalize(
            run_id=run_id,
            scenario=sc,
            applied=applied,
            mutated_state=mutated,
            outcome=outcome,
            error=None,
            predictor_id=predictor_id,
            ts=ts,
            tag=tag,
        )

    # ──────────────────────────────────────────────────────────────
    # 内部工具
    # ──────────────────────────────────────────────────────────────

    def _resolve_scenario(
        self,
        scenario_id: str | None,
        scenario: CFScenario | None,
        baseline_state: dict[str, Any] | None,
        baseline_outcome: dict[str, Any] | None,
    ) -> CFScenario:
        if scenario is not None:
            return scenario
        if scenario_id:
            sc = self._registry.get(scenario_id)
            if sc is None and baseline_state is None and baseline_outcome is None:
                raise KeyError(f"scenario 不存在于 registry: {scenario_id}")
            if sc is not None:
                return sc
        # 临时 scenario
        sid = scenario_id or f"cf-tmp-{int(time.time() * 1000)}"
        return CFScenario(
            scenario_id=sid,
            baseline_state=dict(baseline_state or {}),
            baseline_outcome=dict(baseline_outcome or {}),
            status="active",
        )

    def _resolve_mutators(
        self,
        mutations: list[BaseMutator | CFMutation | dict[str, Any]],
    ) -> list[BaseMutator]:
        from .mutators import parse_mutation

        out: list[BaseMutator] = []
        for m in mutations:
            if isinstance(m, BaseMutator):
                out.append(m)
            else:
                out.append(parse_mutation(m))
        return out

    def _resolve_predictor(
        self,
        predictor_id: str,
        predictor: Predictor | None,
    ) -> tuple[Predictor | None, str]:
        """解析 predictor callable + 实际生效的 predictor_id.

        CF-N7c (2026-09-30): ``predictor_id`` 为空串时不再直接返回 None ——
        回退语义「空 = 默认」: 优先 :data:`DEFAULT_PREDICTOR_ID` (lgbm_champion),
        未注册则取字典序首个已注册 predictor, 全空才 None (predictor_not_found).
        返回 ``(fn, resolved_id)`` 供 run 结果如实记录实际后端.
        """
        if predictor is not None:
            return predictor, predictor_id
        with self._lock:
            if predictor_id:
                return self._predictors.get(predictor_id), predictor_id
            if DEFAULT_PREDICTOR_ID in self._predictors:
                return self._predictors[DEFAULT_PREDICTOR_ID], DEFAULT_PREDICTOR_ID
            if self._predictors:
                first = sorted(self._predictors.keys())[0]
                return self._predictors[first], first
            return None, predictor_id

    def _finalize(
        self,
        *,
        run_id: str,
        scenario: CFScenario,
        applied: list[CFMutation],
        mutated_state: dict[str, Any],
        outcome: dict[str, Any],
        error: str | None,
        predictor_id: str,
        ts: float,
        tag: str,
    ) -> CFRunResult:
        delta_pnl, delta_summary = _compute_deltas(scenario.baseline_outcome, outcome)
        # CF-N9: predictor 声明的 PnL 估算口径透传到 run 结果 (报告/前端据此加脚注)
        pnl_is_estimate = (
            bool(outcome.get("pnl_is_estimate")) if isinstance(outcome, dict) else False
        )
        result = CFRunResult(
            run_id=run_id,
            scenario_id=scenario.scenario_id,
            ts=ts,
            mutations_applied=applied,
            mutated_state=dict(mutated_state),
            counterfactual_outcome=dict(outcome),
            baseline_outcome=dict(scenario.baseline_outcome),
            delta_pnl=delta_pnl,
            delta_summary=delta_summary,
            error=error,
            predictor_id=predictor_id,
            tag=tag,
            pnl_is_estimate=pnl_is_estimate,
        )
        self._journal.append(result)
        return result


def _compute_deltas(
    baseline: dict[str, Any], counterfactual: dict[str, Any]
) -> tuple[float | None, dict[str, Any]]:
    delta_pnl: float | None = None
    # CF-N8/C8-18 (2026-09-30): 两侧排 bool —— True/False 是 int 子类, 任一侧是
    # bool 即跳过该键 (主路径同样适用), 与 O-013 纪律一致, 不再被 float() 成 1.0/0.0
    if (
        "pnl" in baseline
        and "pnl" in counterfactual
        and not isinstance(baseline["pnl"], bool)
        and not isinstance(counterfactual["pnl"], bool)
    ):
        try:
            candidate = float(counterfactual["pnl"]) - float(baseline["pnl"])
            # O-012: NaN/Inf 不进入 delta_pnl, 防污染下游聚合
            if math.isfinite(candidate):
                delta_pnl = candidate
        except (TypeError, ValueError):
            delta_pnl = None
    summary: dict[str, Any] = {}
    keys = set(baseline.keys()) | set(counterfactual.keys())
    for k in keys:
        b = baseline.get(k)
        c = counterfactual.get(k)
        if (
            isinstance(b, (int, float))
            and isinstance(c, (int, float))
            and not isinstance(b, bool)
            and not isinstance(c, bool)
        ):
            try:
                diff = float(c) - float(b)
                if math.isfinite(diff):
                    summary[k] = diff
            except (TypeError, ValueError):
                logger.debug("cf 反事实差值计算失败按跳过该指标继续: key=%r", k, exc_info=True)
                continue
    return delta_pnl, summary


# ──────────────────────────────────────────────────────────────────────────────
# Default singleton
# ──────────────────────────────────────────────────────────────────────────────


_default: CFSimulator | None = None
_default_lock = threading.Lock()


def get_default_simulator() -> CFSimulator:
    global _default
    if _default is not None:
        return _default
    with _default_lock:
        if _default is None:
            _default = CFSimulator()
        return _default


def reset_default_simulator() -> None:
    global _default
    with _default_lock:
        _default = None


__all__ = [
    "CFSimulator",
    "Predictor",
    "get_default_simulator",
    "reset_default_simulator",
]
