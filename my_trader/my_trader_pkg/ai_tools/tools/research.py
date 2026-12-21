"""研究 / 模型查询 AI 工具集 (Phase 1 S1.4 + Sprint 4-A 扩展).

将 ``research/model_registry.py`` 已有的模型注册中心 + 训练记录暴露为 LLM 可查工具.
工具以只读查询为主. P0-04 (2026-11-03) qlib 回测泳道退役: ``run_walkforward`` /
``optimize_hyperparams`` 写队列工具已删除 (NT BacktestEngine 是唯一回测引擎,
Qlib 仅保留离线特征/信号生成); ``get_backtest_result`` 保留为历史任务只读查询.

工具清单 (8 = 原 5 + Sprint 4-A 新 2 + get_backtest_result; generate_factor_idea 已随 DSH 迁移退役)
======================================
1. ``list_models``                —— 列出模型家族 (alpha / portfolio / risk 等)
2. ``get_model_detail``           —— 单个模型的完整元信息
3. ``list_model_versions``        —— 某个模型的所有版本
4. ``list_training_runs``         —— 训练 / 验证 / 测试运行历史 (含 IC / RankIC)
5. ``get_model_champion``         —— 当前 champion 版本 + 部署元信息
6. ``evaluate_factor`` (Sprint 4-A) —— 因子 IC / RankIC / 单调性快速评估
7. ``compare_strategies`` (Sprint 4-A) —— 多策略综合指标对比 (Sharpe / 回撤 / 胜率)
8. ``get_backtest_result`` —— 历史异步回测任务查询 (原与 research_worker 配对, 现为存量行只读)

为何不直接做 run_backtest
========================
NT 端到端回测由 web_monitor /api/backtest/run 走 NT BacktestEngine; AI 工具层
不做回测提交 (历史 qlib walkforward/hyperopt 队列路径已随 P0-04 退役).

红线对应
========
- R1: 仅读 SQLite, 不进 NT 框架; 不阻塞 HFT 热路径
- R2: 工具可在 AI 进程内或 HFT 进程内运行 (model_registry SQLite 双方可读)
- R3: 与双通道无关 (研究层与交易通道正交)
"""

from __future__ import annotations

import functools
import logging
import math
import threading
from typing import Any, Callable

from ._common import err as _err, ok as _ok

from my_trader_pkg.ai_tools.registry import get_tool_registry
from my_trader_pkg.ai_tools.schema import ToolSchema, p

logger = logging.getLogger("hx.ai_tools.research")


# ──────────────────────────────────────────────────────────────────
# 内部辅助 - ModelRegistry lazy singleton
# ──────────────────────────────────────────────────────────────────


_registry_lock = threading.RLock()
_registry_idle = threading.Condition(_registry_lock)
_registry: Any | None = None
_registry_inflight = 0
_registry_closing = False

# G-018: evaluate_factor 面板数组长度上限 (防超长数组经 IPC/审计日志放大).
_MAX_PANEL_LEN = 50_000


def _get_registry() -> Any | None:
    """获取 ModelRegistry 单例 (默认连 data/model_registry.db; MT_MODEL_REGISTRY_DB 可覆盖)."""
    global _registry
    try:
        with _registry_lock:
            if _registry_closing:
                return None
            if _registry is None:
                from my_trader_pkg.env_utils import env_str
                from my_trader_pkg.research.model_registry import ModelRegistry

                db_path = env_str("MT_MODEL_REGISTRY_DB", "data/model_registry.db")
                _registry = ModelRegistry(db_path)
        return _registry
    except Exception:
        # G-016: 数据源持续不可用时须 warning 留痕 (与 risk_query._load_pnl_series 同口径),
        # 不得 debug 静默 —— 运维在日志里看不到根因.
        logger.warning("ModelRegistry 不可用", exc_info=True)
        return None


def _registry_operation(func: Callable[..., Any]) -> Callable[..., Any]:
    """跟踪研究工具在途调用，使停机可以等待其完成后再关库。"""

    @functools.wraps(func)
    async def wrapped(*args: Any, **kwargs: Any) -> dict[str, Any]:
        global _registry_inflight
        with _registry_lock:
            if _registry_closing:
                return _err("model_registry_unavailable")
            _registry_inflight += 1
        try:
            return await func(*args, **kwargs)
        finally:
            with _registry_lock:
                _registry_inflight -= 1
                if _registry_inflight == 0:
                    _registry_idle.notify_all()

    return wrapped


def close_registry() -> None:
    """释放研究工具持有的 ModelRegistry 单例，供进程停机钩子调用。"""
    global _registry, _registry_closing
    with _registry_lock:
        if _registry_closing:
            _registry_idle.wait_for(lambda: not _registry_closing)
            return
        _registry_closing = True
        while _registry_inflight:
            _registry_idle.wait()
        registry = _registry
        _registry = None
    try:
        if registry is not None:
            close = getattr(registry, "close", None)
            if callable(close):
                close()
    finally:
        with _registry_lock:
            _registry_closing = False
            _registry_idle.notify_all()


# ──────────────────────────────────────────────────────────────────
# 工具实现
# ──────────────────────────────────────────────────────────────────


@_registry_operation
async def _list_models(
    *,
    model_type: str | None = None,
    category: str | None = None,
    limit: int = 50,
    **_: Any,
) -> dict[str, Any]:
    """列出 ``ModelRegistry`` 中已注册的模型家族."""
    reg = _get_registry()
    if reg is None:
        return _err("model_registry_unavailable")
    try:
        rows = reg.list_models(
            model_type=model_type,
            category=category,
            limit=max(1, min(int(limit or 50), 500)),
        )
        return _ok(total=len(rows), models=rows)
    except Exception as e:
        logger.exception("list_models 异常")
        return _err(str(e))


@_registry_operation
async def _get_model_detail(
    *,
    model_id: str | None = None,
    name: str | None = None,
    environment: str = "production",
    **_: Any,
) -> dict[str, Any]:
    """按 ``model_id`` 或 ``name`` 查模型详情. 至少给一个参数."""
    if not model_id and not name:
        return _err("model_id or name is required")
    reg = _get_registry()
    if reg is None:
        return _err("model_registry_unavailable")
    try:
        row = reg.get_model(model_id) if model_id else reg.get_model_by_name(name)
        if row is None:
            return _ok(found=False, model_id=model_id, name=name)
        # 顺手附加最新和 champion 版本概要
        latest = reg.get_latest_version(row["id"])
        champion = reg.get_champion_version(row["id"], environment=environment)
        return _ok(
            found=True,
            model=row,
            latest_version=latest,
            champion_version=champion,
            environment=environment,
        )
    except Exception as e:
        logger.exception("get_model_detail 异常")
        return _err(str(e))


@_registry_operation
async def _list_model_versions(
    *,
    model_id: str,
    status: str | None = None,
    **_: Any,
) -> dict[str, Any]:
    """列出某个模型的所有版本 (DRAFT / SHADOW / CHAMPION / RETIRED 等)."""
    if not model_id:
        return _err("model_id is required")
    reg = _get_registry()
    if reg is None:
        return _err("model_registry_unavailable")
    try:
        rows = reg.list_versions(model_id, status=status)
        return _ok(model_id=model_id, total=len(rows), versions=rows)
    except Exception as e:
        logger.exception("list_model_versions 异常")
        return _err(str(e))


@_registry_operation
async def _list_training_runs(
    *,
    model_version_id: str,
    limit: int = 50,
    **_: Any,
) -> dict[str, Any]:
    """列出某个模型版本的训练运行历史 (含 IC / RankIC 等关键指标)."""
    if not model_version_id:
        return _err("model_version_id is required")
    reg = _get_registry()
    if reg is None:
        return _err("model_registry_unavailable")
    try:
        rows = reg.list_training_run_summaries(model_version_id, limit=limit)
        return _ok(model_version_id=model_version_id, total=len(rows), runs=rows)
    except Exception as e:
        logger.exception("list_training_runs 异常")
        return _err(str(e))


@_registry_operation
async def _get_model_champion(
    *, model_id: str, environment: str = "production", **_: Any
) -> dict[str, Any]:
    """获取某个模型当前 champion 版本 (没有则 found=false)."""
    if not model_id:
        return _err("model_id is required")
    reg = _get_registry()
    if reg is None:
        return _err("model_registry_unavailable")
    try:
        champion = reg.get_champion_version(model_id, environment=environment)
        if champion is None:
            return _ok(found=False, model_id=model_id, environment=environment)
        return _ok(found=True, model_id=model_id, environment=environment, champion=champion)
    except Exception as e:
        logger.exception("get_model_champion 异常")
        return _err(str(e))


# ──────────────────────────────────────────────────────────────────
# Sprint 4-A 新工具
# ──────────────────────────────────────────────────────────────────


def _spearman(x: list[float], y: list[float]) -> float:
    """Spearman rank correlation (RankIC). 用于因子评估."""
    n = min(len(x), len(y))
    if n < 3:
        return 0.0
    # G-031: NaN/Inf 已在入口拒绝, 此处仅防内生产物 (如 0/0 分位) 再兜底一次
    if not all(math.isfinite(v) for v in (*x, *y)):
        return 0.0
    rx = sorted(range(n), key=lambda i: x[i])
    ry = sorted(range(n), key=lambda i: y[i])
    rank_x = [0] * n
    rank_y = [0] * n
    for r, idx in enumerate(rx):
        rank_x[idx] = r
    for r, idx in enumerate(ry):
        rank_y[idx] = r
    mean = (n - 1) / 2.0
    num = sum((rank_x[i] - mean) * (rank_y[i] - mean) for i in range(n))
    var = sum((rank_x[i] - mean) ** 2 for i in range(n))
    if var < 1e-12:
        return 0.0
    return max(-1.0, min(1.0, num / var))


def _pearson(x: list[float], y: list[float]) -> float:
    n = min(len(x), len(y))
    if n < 3:
        return 0.0
    mx = sum(x[:n]) / n
    my = sum(y[:n]) / n
    num = sum((x[i] - mx) * (y[i] - my) for i in range(n))
    sx = sum((x[i] - mx) ** 2 for i in range(n))
    sy = sum((y[i] - my) ** 2 for i in range(n))
    if sx < 1e-12 or sy < 1e-12:
        return 0.0
    import math as _m

    return max(-1.0, min(1.0, num / _m.sqrt(sx * sy)))


@_registry_operation
async def _evaluate_factor(
    *,
    factor_values: list[float] | None = None,
    forward_returns: list[float] | None = None,
    quantile_count: int = 5,
    **_: Any,
) -> dict[str, Any]:
    """因子 IC / RankIC + 分位单调性快评.

    - ``factor_values`` 和 ``forward_returns`` 等长, 一一对应同一时间断面或多日合并面板.
    - ``quantile_count``: 分位数桶数 (3 / 5 / 10 常用).

    返回
    ----
    - ``ic``: Pearson 相关 (因子 vs 收益)
    - ``rank_ic``: Spearman 秩相关
    - ``quantile_returns``: 各分位平均收益 (升序按因子值)
    - ``monotonicity``: 分位收益序列的单调性 (-1 ~ 1, 越接近 1 越单调)
    """
    if factor_values is None or forward_returns is None:
        return _err("factor_values 与 forward_returns 必填")
    # G-018: 数组型入参长度上限 (schema 无 maxItems 运行期校验, handler 侧补).
    if len(factor_values) > _MAX_PANEL_LEN or len(forward_returns) > _MAX_PANEL_LEN:
        return _err(
            "panel_too_large",
            max_len=_MAX_PANEL_LEN,
            factor_n=len(factor_values),
            return_n=len(forward_returns),
        )
    if len(factor_values) != len(forward_returns):
        return _err(
            "factor_values 与 forward_returns 长度不一致",
            factor_n=len(factor_values),
            return_n=len(forward_returns),
        )
    if len(factor_values) < 10:
        return _err("样本不足 10 个, 评估结果不可靠")
    try:
        fv = [float(x) for x in factor_values]
        fr = [float(x) for x in forward_returns]
        q = max(2, min(int(quantile_count or 5), 20))
    except (TypeError, ValueError, OverflowError) as e:
        return _err(f"invalid_param: {e}")
    # G-031: NaN/Inf 拒绝 (round(NaN) 会穿透到返回值, JSON 序列化埋雷).
    if not all(math.isfinite(v) for v in fv) or not all(math.isfinite(v) for v in fr):
        return _err("invalid_param: NaN/Inf 不允许")

    pairs = sorted(zip(fv, fr, strict=False), key=lambda kv: kv[0])
    n = len(pairs)
    bucket_size = max(1, n // q)
    quantile_rets: list[float] = []
    for i in range(q):
        chunk = pairs[i * bucket_size : (i + 1) * bucket_size if i < q - 1 else n]
        if chunk:
            quantile_rets.append(round(sum(r for _, r in chunk) / len(chunk), 6))

    # 单调性: Spearman(分位序号, 分位均值)
    if len(quantile_rets) >= 3:
        idx = list(range(len(quantile_rets)))
        mono = _spearman(list(map(float, idx)), quantile_rets)
    else:
        mono = 0.0

    return _ok(
        ic=round(_pearson(fv, fr), 6),
        rank_ic=round(_spearman(fv, fr), 6),
        quantile_returns=quantile_rets,
        monotonicity=round(mono, 6),
        sample_size=n,
        quantile_count=len(quantile_rets),
    )


@_registry_operation
async def _compare_strategies(
    *,
    strategy_ids: list[str] | None = None,
    metric: str = "sharpe",
    window_days: int = 60,
    **_: Any,
) -> dict[str, Any]:
    """多策略综合指标对比.

    - ``strategy_ids``: 策略 ID 列表. 不传则取 ``StrategyRegistry`` 中所有 active.
    - ``metric``: 排序指标 (sharpe / total_pnl / win_rate / max_drawdown).
    - ``window_days``: 比较窗口.

    数据源: ``research.model_registry`` + ``shadow.shadow_history`` (作为回测代理).
    """
    if metric not in ("sharpe", "total_pnl", "win_rate", "max_drawdown"):
        return _err(f"unknown metric: {metric!r}")

    reg = _get_registry()
    if reg is None:
        return _err("model_registry_unavailable")

    # 获取候选策略
    if strategy_ids:
        targets = [str(s) for s in strategy_ids if s]
    else:
        try:
            rows = reg.list_models(category="strategy", limit=50)
            targets = [str(r.get("id") or r.get("model_id") or "") for r in rows]
            targets = [t for t in targets if t]
        except Exception:
            return _err("无 strategy_ids 时需 ModelRegistry 提供 category=strategy 列表")

    if not targets:
        return _err("没有可比较的策略", strategy_ids=strategy_ids)

    # G-010: window_days 是「比较窗口(自然日)」—— 用 created_at 时间窗过滤,
    # 不得当 SQL LIMIT 行数用; LIMIT 500 仅为体量护栏.
    from datetime import UTC, datetime, timedelta

    cutoff = (datetime.now(UTC) - timedelta(days=window_days)).isoformat(timespec="seconds")

    # 拉每个策略的历史并算指标
    out: list[dict[str, Any]] = []
    for sid in targets[:20]:  # 上限 20
        try:
            runs = reg.list_training_run_summaries(sid, created_after=cutoff, limit=500)
            if not runs:
                out.append({"strategy_id": sid, "error": "no_training_runs_in_window"})
                continue
            # G-010: training_runs 表无 test_pnl 列 —— 旧实现读不存在列恒 0,
            # 指标恒 0/sharpe 语义错位. 表内真实指标列为 sharpe / max_drawdown;
            # 胜率/total_pnl 无列可依 → 置 None 诚实标注 (不再伪算).
            sharpes = [float(r.get("sharpe") or 0.0) for r in runs]
            sharpe = round(sum(sharpes) / len(sharpes), 4)
            max_dd = min((float(r.get("max_drawdown") or 0.0) for r in runs), default=0.0)
            out.append(
                {
                    "strategy_id": sid,
                    "total_pnl": None,
                    "win_rate": None,
                    "sharpe": sharpe,
                    "max_drawdown": round(max_dd, 2),
                    "sample_size": len(runs),
                }
            )
        except Exception as e:
            out.append({"strategy_id": sid, "error": str(e)})

    # 排序: max_drawdown 越大 (绝对值小) 越好, 其他都是越大越好
    def _sort_key(r: dict[str, Any]) -> float:
        v = r.get(metric)
        if v is None:
            return float("-inf")
        return float(v)

    out.sort(key=_sort_key, reverse=True)
    return _ok(
        strategies=out,
        metric=metric,
        window_days=window_days,
        total=len(out),
        note="total_pnl/win_rate 在 training_runs 表无对应列, 恒为 None; "
        "sharpe=窗口内各 run sharpe 均值, max_drawdown=窗口内最差 run 回撤",
    )


@_registry_operation
async def _get_backtest_result(*, job_id: str, **_: Any) -> dict[str, Any]:
    """查询历史异步回测任务状态与结果 (只读 BacktestJobRepo, R1-safe).

    P0-04 (2026-11-03): qlib walkforward/hyperopt 提交工具已退役, 本工具仅服务
    存量任务行 (engine='qlib' 历史数据) 与其他写入 BacktestJobRepo 的任务查询.
    - 完成/失败: status=done/failed, ``result`` 含引擎输出或 error
    """
    if not job_id or not str(job_id).strip():
        return _err("job_id is required")
    job_id = str(job_id).strip()
    try:
        from my_trader_pkg.engine.persistence import BacktestJobRepo

        jobs = BacktestJobRepo.load_jobs()
        job = jobs.get(job_id)
        result = BacktestJobRepo.load_result(job_id)
    except Exception as e:
        logger.exception("get_backtest_result 读取失败")
        return _err(f"repo_unavailable: {e}")

    if job is None and result is None:
        return _err(
            "job_not_found",
            job_id=job_id,
            note="job 不存在或已被清理; 确认 job_id 来自历史任务记录 (qlib 提交工具已随 P0-04 退役)",
        )
    status = str((result or {}).get("status") or (job or {}).get("status") or "unknown")
    return _ok(job_id=job_id, status=status, job=job, result=result)


# ──────────────────────────────────────────────────────────────────
# 注册入口
# ──────────────────────────────────────────────────────────────────


def register_all(dispatcher: Any | None = None) -> None:
    """注册研究查询工具."""
    del dispatcher  # 未使用
    registry = get_tool_registry()

    # ── 1. list_models ───────────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="list_models",
            description=(
                "列出 ModelRegistry 中已注册的模型家族 (alpha / portfolio / risk / 其他). "
                "可按 model_type (lightgbm/xgboost/...) 或 category 过滤. 用于 LLM 复盘历史模型."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "model_type": p("string", "模型类型, 如 lightgbm / xgboost / lr"),
                    "category": p("string", "类别, 如 alpha / portfolio / risk"),
                    "limit": p("integer", "返回上限", minimum=1, maximum=500, default=50),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "total": p("integer"),
                    "models": p("array"),
                },
            },
            category="research",
            latency_class="read_snapshot",
            tags=["模型", "研究", "ModelRegistry"],
            rate_limit="30/min",
        ),
        handler=_list_models,
    )

    # ── 2. get_model_detail ──────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="get_model_detail",
            description=(
                "按 model_id 或 name 查询单个模型的详情, 附加最新版本和 champion 版本概要. "
                "至少给一个参数, model_id 优先."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "model_id": p("string", "模型 ID"),
                    "name": p("string", "模型名称"),
                    "environment": p("string", "部署环境，默认 production", default="production"),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "found": p("boolean"),
                    "model": p("object"),
                    "latest_version": p("object"),
                    "champion_version": p("object"),
                    "environment": p("string"),
                },
            },
            category="research",
            latency_class="read_snapshot",
            tags=["模型", "详情"],
            rate_limit="60/min",
        ),
        handler=_get_model_detail,
    )

    # ── 3. list_model_versions ───────────────────────────────────────
    registry.register(
        ToolSchema(
            name="list_model_versions",
            description=(
                "列出某模型家族的所有版本 (DRAFT / SHADOW / CHAMPION / RETIRED). "
                "可按 status 过滤. 按 version 倒序."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "model_id": p("string", "模型 ID"),
                    "status": p(
                        "string",
                        "状态过滤",
                        enum=["DRAFT", "SHADOW", "CHAMPION", "RETIRED", "ARCHIVED"],
                    ),
                },
                "required": ["model_id"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "model_id": p("string"),
                    "total": p("integer"),
                    "versions": p("array"),
                },
            },
            category="research",
            latency_class="read_snapshot",
            tags=["模型版本"],
            rate_limit="30/min",
        ),
        handler=_list_model_versions,
    )

    # ── 4. list_training_runs ────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="list_training_runs",
            description=(
                "列出某模型版本的训练 / 验证 / 测试运行历史 (IC, RankIC, "
                "训练/验证/测试时间窗口, 创建时间). 用于 LLM 复盘模型迭代效果."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "model_version_id": p("string", "模型版本 ID"),
                    "limit": p("integer", "返回上限", minimum=1, maximum=500, default=50),
                },
                "required": ["model_version_id"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "model_version_id": p("string"),
                    "total": p("integer"),
                    "runs": p("array"),
                },
            },
            category="research",
            latency_class="read_snapshot",
            tags=["训练", "回测", "IC"],
            rate_limit="30/min",
        ),
        handler=_list_training_runs,
    )

    # ── 5. get_model_champion ────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="get_model_champion",
            description=(
                "查询指定部署环境的模型 champion (is_champion=1)，默认 production。"
                "冠军以该环境的活跃部署为准，无匹配返回 found=false。"
            ),
            parameters={
                "type": "object",
                "properties": {
                    "model_id": p("string", "模型 ID"),
                    "environment": p("string", "部署环境，默认 production", default="production"),
                },
                "required": ["model_id"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "found": p("boolean"),
                    "model_id": p("string"),
                    "environment": p("string"),
                    "champion": p("object"),
                },
            },
            category="research",
            latency_class="read_snapshot",
            tags=["champion", "shadow", "部署"],
            rate_limit="60/min",
        ),
        handler=_get_model_champion,
    )

    # ── 6. evaluate_factor (Sprint 4-A) ──────────────────────────────
    registry.register(
        ToolSchema(
            name="evaluate_factor",
            description=(
                "因子 IC / RankIC 快评. 输入 factor_values 与 forward_returns 等长面板, "
                "返回 ic (Pearson) / rank_ic (Spearman) / quantile_returns (按因子值升序分桶平均) / "
                "monotonicity (分位序号 vs 分位均值的 Spearman). "
                "样本不足 10 拒绝, 全只读、本地计算无外部调用."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "factor_values": {
                        "type": "array",
                        "items": {"type": "number"},
                        "maxItems": 50000,
                        "description": "因子值序列 (上限 50000, 超限拒绝)",
                    },
                    "forward_returns": {
                        "type": "array",
                        "items": {"type": "number"},
                        "maxItems": 50000,
                        "description": "对应 forward 收益序列, 与 factor_values 等长 (上限 50000)",
                    },
                    "quantile_count": p(
                        "integer",
                        "分位桶数 2-20",
                        minimum=2,
                        maximum=20,
                        default=5,
                    ),
                },
                "required": ["factor_values", "forward_returns"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "ic": p("number"),
                    "rank_ic": p("number"),
                    "quantile_returns": p("array"),
                    "monotonicity": p("number"),
                    "sample_size": p("integer"),
                    "quantile_count": p("integer"),
                    "error": p("string"),
                },
            },
            category="research",
            latency_class="read_snapshot",
            tags=["因子", "IC", "RankIC", "分位"],
            rate_limit="30/min",
        ),
        handler=_evaluate_factor,
    )

    # ── 7. compare_strategies (Sprint 4-A) ───────────────────────────
    registry.register(
        ToolSchema(
            name="compare_strategies",
            description=(
                "多策略综合指标对比. strategy_ids 不传则取 ModelRegistry category=strategy 全部, "
                "按 metric (sharpe / total_pnl / win_rate / max_drawdown) 排序; "
                "max_drawdown 越靠近 0 越好. 上限 20 个策略. "
                "window_days 为自然日比较窗口 (按 run created_at 过滤). "
                "注意: training_runs 表无 PnL 列, total_pnl/win_rate 恒为 None, "
                "sharpe=窗口内 run sharpe 均值."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "strategy_ids": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "策略 ID 列表; 不传 = 全部 active",
                    },
                    "metric": p(
                        "string",
                        "排序指标",
                        enum=["sharpe", "total_pnl", "win_rate", "max_drawdown"],
                        default="sharpe",
                    ),
                    "window_days": p(
                        "integer",
                        "比较窗口",
                        minimum=5,
                        maximum=500,
                        default=60,
                    ),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "strategies": p("array"),
                    "metric": p("string"),
                    "window_days": p("integer"),
                    "total": p("integer"),
                    "error": p("string"),
                },
            },
            category="research",
            latency_class="read_snapshot",
            tags=["策略", "对比", "Sharpe", "回撤"],
            rate_limit="20/min",
        ),
        handler=_compare_strategies,
    )

    # P0-04 (2026-11-03): run_walkforward / optimize_hyperparams 注册随 qlib 回测泳道退役删除.

    # ── 8. get_backtest_result (2026-07-12; 2026-11-03 起为存量行只读) ──
    registry.register(
        ToolSchema(
            name="get_backtest_result",
            description=(
                "查询历史异步回测任务状态与结果 (qlib 提交工具已随 P0-04 退役, 仅存量行只读). "
                "只读 BacktestJobRepo (hx_state.db). status: queued/running/done/failed."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "job_id": p("string", "任务 ID (历史任务记录)"),
                },
                "required": ["job_id"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "job_id": p("string"),
                    "status": p("string"),
                    "job": p("object"),
                    "result": p("object"),
                    "error": p("string"),
                },
            },
            category="research",
            latency_class="read_snapshot",
            tags=["回测", "任务查询", "异步任务"],
            rate_limit="60/min",
        ),
        handler=_get_backtest_result,
    )

    logger.info("AI 研究工具已注册 (8 个: 5 原始 + 2 Sprint 4-A + get_backtest_result)")


__all__ = ["close_registry", "register_all"]
