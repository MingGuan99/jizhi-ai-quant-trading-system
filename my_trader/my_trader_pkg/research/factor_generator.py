"""自动因子生成器 —— 基于表达式树的随机生成 + 遗传算法迭代

工作流
------
1. **初始化种群**: 用语法规则随机生成 N 棵表达式树作为初始个体
2. **适应度评估**: 对每棵表达式树计算因子值 → 截面 IC — 越大越好
3. **选择**: 锦标赛选择（tournament selection）挑出父代
4. **交叉**: 两棵树的随机子树交换
5. **变异**: 随机替换子树、修改常数参数、或改变一元函数
6. **精英保留**: 每代保留 top-K 直接进入下一代
7. **终止**: 达最大代数或 IC 收敛

表达式树语法
------------
::

    Expr   →  Term  BinOp  Term  |  Term
    Term   →  UnaryFunc ( Expr )  |  BinaryFunc ( Expr , Expr , Int )
           |  Variable  |  Number
    BinOp  →  + | - | * | /
    UnaryFunc → abs | log | sqrt | sign | rank | scale | delay | delta |
               ts_mean | ts_std | ts_max | ts_min | ts_sum | ts_zscore |
               ts_rank | ts_skew | ts_kurt | ts_delta | ts_pct_change |
               cross_rank | cross_zscore
    BinaryFunc → ts_corr | ts_cov
    Variable → open | high | low | close | volume | vwap | amount

随机生成时按概率选择各分支，防止深度爆炸（max_depth=6）.

设计要点
--------
- 自实现遗传算法，零外部 GPU/遗传库依赖
- 表达式树可直接传递给 ``factor_expression.evaluate`` 求值
- 并行评估（ThreadPoolExecutor）加速因子 IC 计算
- 支持 checkpoint 保存/恢复演化状态
"""

from __future__ import annotations
from typing import Any

import json
import logging
import random
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd
from my_trader_pkg.common.clock import clock

from .factor_expression import (
    BinaryOpNode,
    EvalContext,
    ExprNode,
    FuncCallNode,
    NumberNode,
    UnaryOpNode,
    VariableNode,
    evaluate,
)
from my_trader_pkg.common.logging_setup import ensure_basic_logging

logger = logging.getLogger(__name__)

# ═══════════════════════════════════════════════════════════════════════════
# 语法定义
# ═══════════════════════════════════════════════════════════════════════════

FIELD_VARS = ("open", "high", "low", "close", "volume", "vwap", "amount")

# 一元函数：name → (arity, 是否带 window 参数)
# 带 window 的会额外生成一个整数参数
_UNARY_FUNCTIONS: dict[str, tuple[int, bool]] = {
    "abs": (1, False),
    "log": (1, False),
    "sqrt": (1, False),
    "sign": (1, False),
    "rank": (1, False),
    "scale": (1, False),
    "cross_rank": (1, False),
    "cross_zscore": (1, False),
    "ts_mean": (1, True),
    "ts_std": (1, True),
    "ts_max": (1, True),
    "ts_min": (1, True),
    "ts_sum": (1, True),
    "ts_zscore": (1, True),
    "ts_rank": (1, True),
    "ts_skew": (1, True),
    "ts_kurt": (1, True),
    "ts_delta": (1, True),
    "ts_pct_change": (1, True),
    "delay": (1, True),
    "delta": (1, True),
}

_BINARY_FUNCTIONS: dict[str, int] = {
    "ts_corr": 2,
    "ts_cov": 2,
}

_BINOPS = ("+", "-", "*", "/")

# 常量生成范围
_CONST_MIN = 1
_CONST_MAX = 252
_CONST_SMALL_MIN = 0.01
_CONST_SMALL_MAX = 0.99

# 窗口参数范围
_WINDOW_MIN = 2
_WINDOW_MAX = 252

# 生成概率权重
_P_LEAF_VAR = 0.35
_P_LEAF_NUM = 0.15
_P_UNARY = 0.25
_P_BINARY = 0.10
_P_BINOP = 0.15


# ═══════════════════════════════════════════════════════════════════════════
# 随机表达式树生成
# ═══════════════════════════════════════════════════════════════════════════


def _random_window() -> int:
    return random.randint(_WINDOW_MIN, _WINDOW_MAX)


def _random_constant() -> float:
    if random.random() < 0.3:
        return random.randint(_CONST_MIN, _CONST_MAX)
    return round(random.uniform(_CONST_SMALL_MIN, _CONST_SMALL_MAX), 4)


def generate_random_tree(
    *,
    max_depth: int = 6,
    variables: tuple[str, ...] = FIELD_VARS,
) -> ExprNode:
    """生成一棵随机因子表达式树."""

    def _node(depth: int) -> ExprNode:
        if depth >= max_depth:
            return _leaf()
        r = random.random()
        if r < _P_LEAF_VAR:
            return _leaf_var(variables)
        elif r < _P_LEAF_VAR + _P_LEAF_NUM:
            return _leaf_num()
        elif r < _P_LEAF_VAR + _P_LEAF_NUM + _P_UNARY:
            return _unary(depth)
        elif r < _P_LEAF_VAR + _P_LEAF_NUM + _P_UNARY + _P_BINARY:
            return _binary_func(depth)
        else:
            return _binop_node(depth)

    def _leaf() -> ExprNode:
        if random.random() < 0.7:
            return _leaf_var(variables)
        return _leaf_num()

    def _leaf_var(vars_tuple: tuple[str, ...]) -> VariableNode:
        return VariableNode(random.choice(vars_tuple))

    def _leaf_num() -> NumberNode:
        return NumberNode(_random_constant())

    def _unary(depth: int) -> ExprNode:
        fn_name, (_arity, has_window) = random.choice(list(_UNARY_FUNCTIONS.items()))
        if has_window:
            return FuncCallNode(fn_name, [_node(depth + 1), NumberNode(_random_window())])
        return FuncCallNode(fn_name, [_node(depth + 1)])

    def _binary_func(depth: int) -> ExprNode:
        fn_name = random.choice(list(_BINARY_FUNCTIONS.keys()))
        return FuncCallNode(
            fn_name,
            [_node(depth + 1), _node(depth + 1), NumberNode(_random_window())],
        )

    def _binop_node(depth: int) -> ExprNode:
        op = random.choice(_BINOPS)
        return BinaryOpNode(op, _node(depth + 1), _node(depth + 1))

    return _node(1)


# ═══════════════════════════════════════════════════════════════════════════
# Individual
# ═══════════════════════════════════════════════════════════════════════════


@dataclass
class Individual:
    tree: ExprNode
    expression: str = ""
    fitness: float = float("-inf")
    ic: float = float("nan")
    rank_ic: float = float("nan")
    ic_std: float = float("nan")
    gen: int = 0

    def __post_init__(self: Any) -> None:
        self.expression = self.tree.to_expression()


# ═══════════════════════════════════════════════════════════════════════════
# 种群与遗传操作
# ═══════════════════════════════════════════════════════════════════════════


@dataclass
class EvolutionConfig:
    """遗传算法配置."""

    population_size: int = 200
    generations: int = 50
    tournament_size: int = 5
    crossover_rate: float = 0.80
    mutation_rate: float = 0.25
    elitism_count: int = 5
    max_tree_depth: int = 7
    early_stop_generations: int = 10
    early_stop_tolerance: float = 0.001
    parallel_workers: int = 4
    seed: int = 42

    def validate(self) -> EvolutionConfig:
        if self.elitism_count >= self.population_size:
            raise ValueError("elitism_count must be < population_size")
        self.tournament_size = min(self.tournament_size, self.population_size)
        return self


# ── 适应度 ────────────────────────────────────────────────────────────────


def _daily_cross_sectional_ic(
    factor_values: pd.DataFrame, forward_returns: pd.DataFrame
) -> tuple[float, float, float]:
    """计算截面 IC / Rank IC 的日均值及 std.

    factor_values / forward_returns: index=datetime, columns=instrument_id
    """
    common_idx = factor_values.index.intersection(forward_returns.index)
    if len(common_idx) < 5:
        return float("nan"), float("nan"), float("nan")

    ic_list = []
    for dt in common_idx:
        fv = factor_values.loc[dt].dropna()
        fr = forward_returns.loc[dt]
        common_cols = fv.index.intersection(fr.dropna().index)
        if len(common_cols) < 10:
            continue
        f = fv[common_cols].astype(float)
        r = fr[common_cols].astype(float)
        corr = f.corr(r)
        if not np.isnan(corr):
            ic_list.append(corr)

    if not ic_list:
        return float("nan"), float("nan"), float("nan")

    ic_arr = np.array(ic_list)
    return float(np.mean(ic_arr)), 0.0, float(np.std(ic_arr))


def _daily_cross_sectional_rank_ic(
    factor_values: pd.DataFrame, forward_returns: pd.DataFrame
) -> tuple[float, float, float]:
    common_idx = factor_values.index.intersection(forward_returns.index)
    if len(common_idx) < 5:
        return float("nan"), float("nan"), float("nan")

    rc_list = []
    for dt in common_idx:
        fv = factor_values.loc[dt].dropna()
        fr = forward_returns.loc[dt]
        common_cols = fv.index.intersection(fr.dropna().index)
        if len(common_cols) < 10:
            continue
        f = fv[common_cols].rank()
        r = fr[common_cols].rank()
        corr = f.corr(r)
        if not np.isnan(corr):
            rc_list.append(corr)

    if not rc_list:
        return float("nan"), float("nan"), float("nan")

    rc_arr = np.array(rc_list)
    return float(np.mean(rc_arr)), float(np.std(rc_arr)), float(np.std(rc_arr))


def evaluate_fitness(
    expr: ExprNode,
    data: EvalContext,
    forward_returns: pd.DataFrame,
) -> dict[str, float]:
    """计算单个表达式的适应度（IC + penalty 控制复杂度）."""
    try:
        fv = evaluate(expr, data)
    except Exception:
        return {"ic": float("nan"), "rank_ic": float("nan"), "fitness": float("-inf")}

    fv = fv.replace([np.inf, -np.inf], np.nan)

    ic, _, ic_std = _daily_cross_sectional_ic(fv, forward_returns)
    rank_ic, _, _ = _daily_cross_sectional_rank_ic(fv, forward_returns)

    if np.isnan(ic) or np.isnan(rank_ic):
        return {"ic": float("nan"), "rank_ic": float("nan"), "fitness": float("-inf")}

    # 复杂度惩罚：节点数越多惩罚越大
    n_nodes = expr.node_count()
    complexity_penalty = 0.001 * max(0, n_nodes - 10)

    # 稳定性奖励：IC std 小则奖励
    stability_bonus = 0.0
    if not np.isnan(ic_std) and ic_std > 0:
        stability_bonus = 0.05 * abs(ic) / ic_std

    fitness = abs(ic) * 0.6 + abs(rank_ic) * 0.4 - complexity_penalty + stability_bonus

    return {"ic": ic, "rank_ic": rank_ic, "fitness": fitness}


def _evaluate_one(args: tuple[Individual, EvalContext, pd.DataFrame]) -> Individual:
    ind, data, forward_returns = args
    metrics = evaluate_fitness(ind.tree, data, forward_returns)
    ind.ic = metrics["ic"]
    ind.rank_ic = metrics["rank_ic"]
    ind.fitness = metrics["fitness"]
    return ind


def evaluate_population(
    population: list[Individual],
    data: EvalContext,
    forward_returns: pd.DataFrame,
    *,
    parallel_workers: int = 1,
) -> list[Individual]:
    """评估整个种群的适应度.支持并行."""
    if parallel_workers <= 1:
        return [_evaluate_one((ind, data, forward_returns)) for ind in population]

    results: list[Individual] = [None] * len(population)  # type: ignore[list-item]
    with ThreadPoolExecutor(max_workers=parallel_workers) as exec:
        futures = {
            exec.submit(_evaluate_one, (ind, data, forward_returns)): i
            for i, ind in enumerate(population)
        }
        for fut in as_completed(futures):
            i = futures[fut]
            results[i] = fut.result()
    return results


# ── 选择 ──────────────────────────────────────────────────────────────────


def tournament_select(
    population: list[Individual],
    tournament_size: int,
    n: int,
) -> list[Individual]:
    """锦标赛选择 n 个个体."""
    selected = []
    pop_size = len(population)
    for _ in range(n):
        candidates = random.sample(population, min(tournament_size, pop_size))
        winner = max(candidates, key=lambda x: x.fitness)
        ind = Individual(winner.tree, gen=winner.gen)
        ind.fitness = winner.fitness
        ind.ic = winner.ic
        ind.rank_ic = winner.rank_ic
        selected.append(ind)
    return selected


# ── 交叉 ──────────────────────────────────────────────────────────────────


def _get_all_nodes(node: ExprNode) -> list[tuple[ExprNode, str | None, int]]:
    """收集树中所有节点及其父引用信息.返回 (node, parent_attr, child_index)."""
    nodes: list[tuple[ExprNode, str | None, int]] = [(node, None, 0)]

    def _walk(n: ExprNode) -> None:
        for ci, child in enumerate(n.children()):
            attr = (
                "left"
                if ci == 0 and isinstance(n, BinaryOpNode)
                else ("right" if ci == 1 and isinstance(n, BinaryOpNode) else "args")
            )
            nodes.append((child, attr, ci))
            _walk(child)

    _walk(node)
    return nodes


def _replace_child(
    parent: ExprNode, child_attr: str | None, child_idx: int, new_child: ExprNode
) -> None:
    if isinstance(parent, BinaryOpNode):
        if child_attr == "left":
            parent.left = new_child
        elif child_attr == "right":
            parent.right = new_child
    elif isinstance(parent, FuncCallNode):
        parent.args[child_idx] = new_child


def _copy_tree_with_replacement(root: ExprNode, old_node: ExprNode, new_node: ExprNode) -> ExprNode:
    """复制整棵树但把 old_node 替换为 new_node."""

    def _copy(node: ExprNode) -> ExprNode:
        if node is old_node:
            return new_node
        if isinstance(node, NumberNode):
            return NumberNode(node.value)
        if isinstance(node, VariableNode):
            return VariableNode(node.name)
        if isinstance(node, UnaryOpNode):
            return type(node)(node.op, _copy(node.operand))
        if isinstance(node, BinaryOpNode):
            return BinaryOpNode(node.op, _copy(node.left), _copy(node.right))
        if isinstance(node, FuncCallNode):
            return FuncCallNode(node.name, [_copy(a) for a in node.args])
        return node

    return _copy(root)


def crossover(
    parent1: Individual,
    parent2: Individual,
    max_depth: int = 7,
) -> tuple[Individual, Individual]:
    """子树交叉：从两棵父亲树中各选一个随机节点，交换子节点."""
    tree1, tree2 = parent1.tree, parent2.tree

    nodes1 = _get_all_nodes(tree1)
    nodes2 = _get_all_nodes(tree2)
    valid1 = [(n, a, i) for n, a, i in nodes1 if n.depth() + tree2.depth() <= max_depth * 2]
    valid2 = [(n, a, i) for n, a, i in nodes2 if n.depth() + tree1.depth() <= max_depth * 2]

    if not valid1 or not valid2:
        return Individual(tree1, gen=parent1.gen), Individual(tree2, gen=parent2.gen)

    node1, _, _ = random.choice(valid1)
    node2, _, _ = random.choice(valid2)

    child1 = _copy_tree_with_replacement(tree1, node1, node2)
    child2 = _copy_tree_with_replacement(tree2, node2, node1)

    return Individual(child1), Individual(child2)


# ── 变异 ──────────────────────────────────────────────────────────────────


def mutate(
    individual: Individual,
    *,
    max_depth: int = 7,
    mutation_rate: float = 0.25,
    variables: tuple[str, ...] = FIELD_VARS,
) -> Individual:
    """随机变异一棵树."""
    tree = individual.tree
    nodes = _get_all_nodes(tree)
    if not nodes:
        return individual

    r = random.random()
    if r < 0.3:
        # 替换子树
        target = random.choice(nodes)
        new_subtree = generate_random_tree(
            max_depth=min(max_depth, max(1, max_depth - target[0].depth())),
            variables=variables,
        )
        new_tree = _copy_tree_with_replacement(tree, target[0], new_subtree)
    elif r < 0.6:
        # 修改数字参数
        num_nodes = [(n, a, i) for n, a, i in nodes if isinstance(n, NumberNode)]
        if not num_nodes:
            mutated = mutate_tree_op(tree)
            new_tree = mutated if mutated is not None else tree
        else:
            target_n = random.choice(num_nodes)
            old_val = target_n[0].value
            if old_val == int(old_val) and old_val >= _WINDOW_MIN and old_val <= _WINDOW_MAX:
                new_val = old_val + random.choice([-5, -3, -1, 1, 3, 5, 10, 20])
                new_val = max(_WINDOW_MIN, min(_WINDOW_MAX, int(new_val)))
            else:
                factor = random.uniform(0.5, 2.0)
                new_val = old_val * factor
                new_val = round(new_val) if 1 <= new_val <= 252 else round(new_val, 4)
            new_tree = _copy_tree_with_replacement(tree, target_n[0], NumberNode(new_val))
    else:
        # 改变算子
        mutated = mutate_tree_op(tree)
        new_tree = mutated if mutated is not None else tree

    try:
        if new_tree.depth() > max_depth + 2:
            return individual
    except Exception:
        logger.debug("表达式树深度检查失败, 放行该个体", exc_info=True)

    return Individual(new_tree)


def mutate_tree_op(tree: ExprNode) -> ExprNode | None:
    """随机改变树中的一个算子（函数或二元操作符）."""
    nodes = _get_all_nodes(tree)

    func_nodes = [(n, a, i) for n, a, i in nodes if isinstance(n, FuncCallNode)]
    binop_nodes = [(n, a, i) for n, a, i in nodes if isinstance(n, BinaryOpNode)]

    mutable = func_nodes + binop_nodes
    if not mutable:
        unary_nodes = [(n, a, i) for n, a, i in nodes if isinstance(n, type(tree))]
        if unary_nodes:
            return tree
        return None

    target = random.choice(mutable)
    node: Any = target[0]  # 运行时防御：未覆盖节点类型 fall-through

    if isinstance(node, FuncCallNode):
        new_fn = random.choice(list(_UNARY_FUNCTIONS.keys()) + list(_BINARY_FUNCTIONS.keys()))
        if new_fn in _BINARY_FUNCTIONS:
            needed = 3
            args = node.args[:needed]
            while len(args) < needed:
                args.append(NumberNode(_random_window()))
            args[-1] = NumberNode(
                abs(int(args[-1].value if isinstance(args[-1], NumberNode) else _random_window()))
            )
            new_node = FuncCallNode(new_fn, args)
        else:
            _, has_w = _UNARY_FUNCTIONS.get(new_fn, (1, False))
            needed = 2 if has_w else 1
            args = node.args[:needed]
            while len(args) < needed:
                args.append(NumberNode(_random_window()))
            new_node = FuncCallNode(new_fn, args)
        return _copy_tree_with_replacement(tree, node, new_node)

    if isinstance(node, BinaryOpNode):
        new_op = random.choice([o for o in _BINOPS if o != node.op])
        binop_node = BinaryOpNode(new_op, node.left, node.right)
        return _copy_tree_with_replacement(tree, node, binop_node)

    return tree


# ═══════════════════════════════════════════════════════════════════════════
# 多目标评估
# ═══════════════════════════════════════════════════════════════════════════


def evaluate_multi_objective(
    expr: ExprNode,
    data: EvalContext,
    forward_returns: pd.DataFrame,
) -> dict[str, float]:
    """多目标评估：IC / IC_IR / 复杂度 / 稳定性."""
    try:
        fv = evaluate(expr, data)
    except Exception:
        return {
            "ic": float("nan"),
            "rank_ic": float("nan"),
            "ic_ir": float("nan"),
            "complexity": float("inf"),
            "stability": float("nan"),
        }
    fv = fv.replace([np.inf, -np.inf], np.nan)
    ic, _, ic_std = _daily_cross_sectional_ic(fv, forward_returns)
    rank_ic, _, _ = _daily_cross_sectional_rank_ic(fv, forward_returns)
    if np.isnan(ic) or np.isnan(rank_ic):
        return {
            "ic": float("nan"),
            "rank_ic": float("nan"),
            "ic_ir": float("nan"),
            "complexity": float("inf"),
            "stability": float("nan"),
        }
    ic_ir = abs(ic) / ic_std if ic_std and ic_std > 0 else 0.0
    complexity = float(expr.node_count())
    stability = abs(ic) / (ic_std + 1e-8) if not np.isnan(ic_std) else 0.0
    return {
        "ic": abs(ic),
        "rank_ic": abs(rank_ic),
        "ic_ir": ic_ir,
        "complexity": complexity,
        "stability": stability,
    }


def _dominates(a: dict[str, float], b: dict[str, float]) -> bool:
    """a Pareto-dominates b? (越大越好，复杂度除外)"""
    objectives = ["ic", "rank_ic", "ic_ir", "stability"]
    at_least_one_better = False
    for obj in objectives:
        if (a.get(obj) or 0.0) < (b.get(obj) or 0.0):
            return False
        if (a.get(obj) or 0.0) > (b.get(obj) or 0.0):
            at_least_one_better = True
    if not at_least_one_better:
        return (a.get("complexity", float("inf")) or float("inf")) < (
            b.get("complexity", float("inf")) or float("inf")
        )
    return True


def _compute_pareto_front(
    individuals: list[Individual],
) -> tuple[list[Individual], dict[int, int]]:
    n = len(individuals)
    dominated_count = [0] * n
    dominates_list: list[list[int]] = [[] for _ in range(n)]
    for i in range(n):
        for j in range(n):
            if i == j:
                continue
            a = {
                "ic": abs(individuals[i].ic),
                "rank_ic": abs(individuals[i].rank_ic),
                "ic_ir": getattr(individuals[i], "ic_ir", 0.0),
                "complexity": getattr(individuals[i], "complexity", float("inf")),
                "stability": getattr(individuals[i], "stability", 0.0),
            }
            b = {
                "ic": abs(individuals[j].ic),
                "rank_ic": abs(individuals[j].rank_ic),
                "ic_ir": getattr(individuals[j], "ic_ir", 0.0),
                "complexity": getattr(individuals[j], "complexity", float("inf")),
                "stability": getattr(individuals[j], "stability", 0.0),
            }
            if _dominates(a, b):
                dominates_list[i].append(j)
                dominated_count[j] += 1

    front: list[Individual] = [individuals[i] for i in range(n) if dominated_count[i] == 0]
    ranks: dict[int, int] = {}
    for i in range(n):
        ranks[id(individuals[i])] = dominated_count[i]
    return front, ranks


def _population_diversity(population: list[Individual]) -> float:
    """计算种群表达式结构的多样度 (基于表达式长度分布)."""
    if len(population) < 2:
        return 0.0
    lengths = np.array([len(ind.expression) for ind in population])
    return float(np.std(lengths) / max(np.mean(lengths), 1.0))


# ═══════════════════════════════════════════════════════════════════════════
# Pareto Front data
# ═══════════════════════════════════════════════════════════════════════════


@dataclass
class ParetoFront:
    individuals: list[Individual]
    generation: int


# ═══════════════════════════════════════════════════════════════════════════
# 演化主循环
# ═══════════════════════════════════════════════════════════════════════════


@dataclass
class GenerationStats:
    generation: int
    best_fitness: float
    best_ic: float
    best_rank_ic: float
    best_expression: str
    avg_fitness: float
    median_fitness: float
    elapsed_s: float
    diversity: float = 0.0
    pareto_size: int = 0


@dataclass
class EvolutionResult:
    best_individual: Individual
    final_population: list[Individual]
    history: list[GenerationStats]
    total_elapsed_s: float
    config: EvolutionConfig
    pareto_fronts: list[ParetoFront] | None = None


def initialize_population(
    size: int,
    *,
    max_depth: int = 6,
    variables: tuple[str, ...] = FIELD_VARS,
) -> list[Individual]:
    """生成初始种群.去重确保初始多样性."""
    seen: set[str] = set()
    population: list[Individual] = []
    max_attempts = size * 5
    attempts = 0
    while len(population) < size and attempts < max_attempts:
        tree = generate_random_tree(max_depth=max_depth, variables=variables)
        expr_str = tree.to_expression()
        if expr_str not in seen and tree.node_count() >= 2:
            seen.add(expr_str)
            population.append(Individual(tree))
        attempts += 1

    while len(population) < size:
        tree = generate_random_tree(max_depth=max_depth, variables=variables)
        population.append(Individual(tree))

    return population


def evolve(
    data: EvalContext,
    forward_returns: pd.DataFrame,
    *,
    config: EvolutionConfig | None = None,
    initial_population: list[Individual] | None = None,
    variables: tuple[str, ...] = FIELD_VARS,
    checkpoint_dir: str | Path | None = None,
) -> EvolutionResult:
    """运行遗传算法演化主循环.

    Parameters
    ----------
    data : 因子求值用的行情数据 ``{字段名: DataFrame}``
    forward_returns : 未来收益面板 DataFrame (index=datetime, columns=instrument_id)
    config : 演化配置
    initial_population : 初始种群（None 则随机生成）
    variables : 可选变量名
    checkpoint_dir : 每隔 5 代保存种群快照的目录（None 不保存）

    Returns
    -------
    EvolutionResult
    """
    if config is None:
        config = EvolutionConfig()
    config.validate()

    # N-035 (2026-08-16): 原 global random.seed/np.random.seed 污染同进程其他
    # 随机逻辑 (worker 重试抖动等). 改为保存调用方随机态 → 局部播种 → 结束后恢复;
    # 演化结果仍按 config.seed 复现.
    rand_state = random.getstate()
    np_rand_state = np.random.get_state()
    try:
        random.seed(config.seed)
        return _evolve_seeded(
            config,
            data,
            forward_returns,
            initial_population=initial_population,
            variables=variables,
            checkpoint_dir=checkpoint_dir,
        )
    finally:
        random.setstate(rand_state)
        np.random.set_state(np_rand_state)


def _evolve_seeded(
    config: EvolutionConfig,
    data: EvalContext,
    forward_returns: pd.DataFrame,
    *,
    initial_population: list[Individual] | None = None,
    variables: tuple[str, ...] = FIELD_VARS,
    checkpoint_dir: str | Path | None = None,
) -> EvolutionResult:
    """evolve 的播种后主体 (N-035: 播种/恢复由 evolve 包裹)."""
    if initial_population and len(initial_population) > 0:
        population = initial_population[:]
        while len(population) < config.population_size:
            population.append(
                Individual(
                    generate_random_tree(max_depth=config.max_tree_depth, variables=variables)
                )
            )
    else:
        population = initialize_population(
            config.population_size, max_depth=config.max_tree_depth, variables=variables
        )

    for _i, ind in enumerate(population):
        ind.gen = 0

    logger.info(
        "演化开始: pop_size=%d, gens=%d, cx=%.2f, mut=%.2f",
        len(population),
        config.generations,
        config.crossover_rate,
        config.mutation_rate,
    )

    history: list[GenerationStats] = []
    best_overall: Individual | None = None
    best_fitness_stagnation = 0
    t_start = clock.wall_sec()

    for gen in range(config.generations):
        t_gen = clock.wall_sec()

        # 评估
        population = evaluate_population(
            population, data, forward_returns, parallel_workers=config.parallel_workers
        )

        population.sort(key=lambda x: x.fitness, reverse=True)
        best = population[0]
        fits = [ind.fitness for ind in population if not np.isneginf(ind.fitness)]
        avg_fit = float(np.mean(fits)) if fits else float("-inf")
        med_fit = float(np.median(fits)) if fits else float("-inf")

        diversity = _population_diversity(population)

        # 记录
        stats = GenerationStats(
            generation=gen,
            best_fitness=best.fitness,
            best_ic=best.ic,
            best_rank_ic=best.rank_ic,
            best_expression=best.expression,
            avg_fitness=avg_fit,
            median_fitness=med_fit,
            elapsed_s=clock.wall_sec() - t_gen,
            diversity=diversity,
        )
        history.append(stats)
        logger.info(
            "Gen %3d | best_fit=%.4f  ic=%+.4f  r_ic=%+.4f  avg=%.4f  div=%.3f  expr=%s",
            gen,
            best.fitness,
            best.ic,
            best.rank_ic,
            avg_fit,
            diversity,
            best.expression[:80],
        )

        # 自适应超参：多样性低时提升变异率
        adaptive_mutation = config.mutation_rate
        if diversity < 0.1 and gen > 5:
            adaptive_mutation = min(0.6, config.mutation_rate * 1.5)
            if gen % 5 == 0:
                logger.info("  多样性低(div=%.3f)，变异率 → %.3f", diversity, adaptive_mutation)

        # 多样性极低时注入随机个体
        if diversity < 0.05 and gen > 3:
            n_rand = max(1, config.population_size // 10)
            if gen % 3 == 0:
                logger.info("  多样性极低，注入 %d 个随机个体", n_rand)

        # 最优跟踪
        if best_overall is None or best.fitness > best_overall.fitness:
            best_overall = Individual(best.tree)
            best_overall.fitness = best.fitness
            best_overall.ic = best.ic
            best_overall.rank_ic = best.rank_ic
            best_overall.gen = gen
            best_fitness_stagnation = 0
        else:
            best_fitness_stagnation += 1

        if best_fitness_stagnation >= config.early_stop_generations:
            logger.info("早停：最优适应度连续 %d 代未改进", best_fitness_stagnation)
            break

        if gen == config.generations - 1:
            break

        # 下一代
        next_gen: list[Individual] = []

        # 精英保留
        for i in range(min(config.elitism_count, len(population))):
            ind = population[i]
            next_gen.append(Individual(ind.tree, gen=gen + 1))

        # 剩余通过选择 → 交叉 → 变异 生成
        while len(next_gen) < config.population_size:
            parents = tournament_select(population, config.tournament_size, 2)
            if random.random() < config.crossover_rate:
                c1, c2 = crossover(parents[0], parents[1], max_depth=config.max_tree_depth)
                children = [c1, c2]
            else:
                children = [
                    Individual(parents[0].tree, gen=gen + 1),
                    Individual(parents[1].tree, gen=gen + 1),
                ]

            for child in children:
                if random.random() < adaptive_mutation:
                    child = mutate(
                        child,
                        max_depth=config.max_tree_depth,
                        mutation_rate=config.mutation_rate,
                        variables=variables,
                    )
                child.gen = gen + 1
                if len(next_gen) < config.population_size:
                    next_gen.append(child)

        population = next_gen

        # 注入随机个体（多样性极低时）
        if diversity < 0.05 and gen > 3 and gen % 3 == 0:
            n_rand = max(1, config.population_size // 10)
            for _ in range(n_rand):
                if len(population) < config.population_size:
                    tree = generate_random_tree(
                        max_depth=config.max_tree_depth, variables=variables
                    )
                    population.append(Individual(tree, gen=gen + 1))
                else:
                    idx = random.randint(config.elitism_count, len(population) - 1)
                    tree = generate_random_tree(
                        max_depth=config.max_tree_depth, variables=variables
                    )
                    population[idx] = Individual(tree, gen=gen + 1)

        # checkpoint
        if checkpoint_dir and gen % 5 == 0 and gen > 0:
            _save_checkpoint(population, history, Path(checkpoint_dir), gen)

    total_elapsed = clock.wall_sec() - t_start
    if best_overall is None:
        population = evaluate_population(population, data, forward_returns)
        population.sort(key=lambda x: x.fitness, reverse=True)
        best_overall = population[0]

    logger.info(
        "演化完成: %.1fs, best=%s  ic=%+.4f  rank_ic=%+.4f",
        total_elapsed,
        best_overall.expression[:80],
        best_overall.ic,
        best_overall.rank_ic,
    )

    return EvolutionResult(
        best_individual=best_overall,
        final_population=population,
        history=history,
        total_elapsed_s=total_elapsed,
        config=config,
    )


def _save_checkpoint(
    population: list[Individual], history: list[GenerationStats], ckpt_dir: Path, gen: int
) -> None:
    ckpt_dir.mkdir(parents=True, exist_ok=True)
    top_n = 50
    payload = {
        "generation": gen,
        "top_expressions": [
            {
                "expr": ind.expression,
                "ic": ind.ic,
                "rank_ic": ind.rank_ic,
                "fitness": ind.fitness,
                "gen": ind.gen,
            }
            for ind in population[:top_n]
        ],
        "last_stats": {
            "best_fitness": history[-1].best_fitness,
            "best_ic": history[-1].best_ic,
            "best_expression": history[-1].best_expression,
        },
    }
    fpath = ckpt_dir / f"checkpoint_gen{gen:04d}.json"
    fpath.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
    )
    logger.info("checkpoint → %s", fpath)


# ═══════════════════════════════════════════════════════════════════════════
# CLI
# ═══════════════════════════════════════════════════════════════════════════


def _parse_args() -> Any:
    import argparse

    p = argparse.ArgumentParser("factor_generator")
    p.add_argument("--provider-uri", required=True, help="Qlib bin 数据目录")
    p.add_argument("--train-start", required=True)
    p.add_argument("--train-end", required=True)
    p.add_argument("--market", default="all")
    p.add_argument("--pop-size", type=int, default=200)
    p.add_argument("--gens", type=int, default=50)
    p.add_argument("--max-depth", type=int, default=7)
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--checkpoint-dir", type=Path, default=None)
    p.add_argument("--output", type=Path, default=None, help="JSON 输出路径")
    return p.parse_args()


def main() -> int:
    ensure_basic_logging(
        level=logging.INFO, fmt="%(asctime)s [%(levelname)s] %(message)s", datefmt=None
    )
    args = _parse_args()

    try:
        import qlib
        from qlib.data import D
    except ImportError:
        logger.error("pyqlib 未安装；请 uv sync --extra research")
        return 1

    qlib.init(provider_uri=str(Path(args.provider_uri).resolve()), region="cn")

    instruments = D.instruments(market=args.market)
    logger.info("加载行情数据: market=%s, instruments=%d", args.market, len(instruments))
    fields = ["$open", "$high", "$low", "$close", "$volume", "$vwap"]

    raw = D.features(
        instruments,
        fields,
        start_time=args.train_start,
        end_time=args.train_end,
        freq="day",
    )

    data: EvalContext = {}
    for f, qf in [
        ("open", "$open"),
        ("high", "$high"),
        ("low", "$low"),
        ("close", "$close"),
        ("volume", "$volume"),
        ("vwap", "$vwap"),
    ]:
        if qf in raw.columns:
            panel = raw[qf].unstack(level="instrument")
            panel.index = pd.to_datetime(panel.index)
            data[f] = panel.astype(np.float64)

    data["amount"] = data.get("volume", pd.DataFrame()) * data.get("vwap", pd.DataFrame())

    # forward returns: T+1 → T+2
    if "close" in data:
        close = data["close"]
        forward_returns = close.shift(-2) / close.shift(-1) - 1.0
    else:
        logger.error("缺少 close 数据")
        return 2

    logger.info("数据就绪: %d 字段, shape=%s", len(data), data.get("close", pd.DataFrame()).shape)

    config = EvolutionConfig(
        population_size=args.pop_size,
        generations=args.gens,
        max_tree_depth=args.max_depth,
        parallel_workers=args.workers,
        seed=args.seed,
    )

    result = evolve(data, forward_returns, config=config, checkpoint_dir=args.checkpoint_dir)

    output = {
        "best_expression": result.best_individual.expression,
        "best_ic": result.best_individual.ic,
        "best_rank_ic": result.best_individual.rank_ic,
        "best_fitness": result.best_individual.fitness,
        "total_elapsed_s": result.total_elapsed_s,
        "generations_ran": len(result.history),
        "config": {
            "pop_size": config.population_size,
            "gens": config.generations,
            "max_depth": config.max_tree_depth,
        },
    }
    print(json.dumps(output, ensure_ascii=False, indent=2, allow_nan=False))
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(
            json.dumps(output, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
        )
    return 0


__all__ = [
    "FIELD_VARS",
    "EvolutionConfig",
    "EvolutionResult",
    "GenerationStats",
    "Individual",
    "ParetoFront",
    "_compute_pareto_front",
    "_daily_cross_sectional_ic",
    "_daily_cross_sectional_rank_ic",
    "_population_diversity",
    "crossover",
    "evaluate_fitness",
    "evaluate_multi_objective",
    "evaluate_population",
    "evolve",
    "generate_random_tree",
    "initialize_population",
    "mutate",
    "tournament_select",
]

if __name__ == "__main__":
    raise SystemExit(main())
