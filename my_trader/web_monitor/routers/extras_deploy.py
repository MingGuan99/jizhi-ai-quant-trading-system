"""G-12 策略部署：回测→实盘一键过渡 —— 阈值三层解析 / 安全检查 / 部署与部署历史端点.

自 ``extras.py`` 第一刀拆出（P2-17 大文件拆分第二批, 2026-10-24; 原 G-12 段位于
``extras.py`` 4779-5436 行）; 除本文件头与已登记的函数级缝导入行外逐字平移.
唯一消费入口仍是 ``web_monitor.routers.extras`` 薄壳的 re-export, 外部禁止直连本模块;
``extras_router`` 对象唯一在 ``extras_router`` 载体定义（壳与子模块共用同一
APIRouter 实例, ``app.include_router`` 注册面与 ``extras.extras_router`` 内省面不变）.

缝约定: 测试面大量经 ``extras.<name>`` 做 monkeypatch（``get_bridge`` /
``write_audit_log`` / ``_validate_json_body`` / ``get_backtest_result_with_fallback_async``
/ ``_backtest_results`` / ``_backtest_deployments``）。凡属缝符号, 本模块内调用点一律写成
函数级 ``from web_monitor.routers.extras import <缝>`` —— 调用时取壳属性现值, 补丁可见,
禁止裸名调用（补丁不可见）, 禁止模块级导入壳（回环）. ``_DEPLOY_THRESHOLDS_BY_STRATEGY``
等共享状态经壳 re-export 持有同一对象, 测试原地 clear/赋项可见, 无需缝化.
"""

from __future__ import annotations

import json
import logging
import math
import time
import uuid
from pathlib import Path
from typing import Any

from fastapi import Depends, HTTPException, Request
from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.env_utils import env_str, env_truthy_strict_one

try:
    from ..auth import User, get_current_user, require_admin
    from ..ipc_bridge import COMMAND_TIMEOUT_SEC
    from ..public_error import internal_http, public_error_text
    from ..schemas import DeployStatusOut
    from .backtest_common import _STRATEGY_ID_RE
    from .extras_router import extras_router
except ImportError:
    from web_monitor.auth import User, get_current_user, require_admin
    from web_monitor.ipc_bridge import COMMAND_TIMEOUT_SEC
    from web_monitor.public_error import internal_http, public_error_text
    from web_monitor.schemas import DeployStatusOut
    from web_monitor.routers.backtest_common import _STRATEGY_ID_RE
    from web_monitor.routers.extras_router import extras_router

logger = logging.getLogger(__name__)

# ═══════════════════════════════════════════════════════════════
# G-12 策略部署：回测→实盘一键过渡
# ═══════════════════════════════════════════════════════════════

# 部署安全检查阈值
# L-31 修复 (2026-07-21): 提供三层差异化阈值:
#   1. 默认硬编码 (向后兼容, 旧实现行为).
#   2. 全局 env 覆盖 (MT_DEPLOY_MIN_WIN_RATE / MT_DEPLOY_MIN_SHARPE /
#      MT_DEPLOY_MAX_DRAWDOWN) — 运维侧按机房/账户差异化.
#   3. 每次部署调用 safety_overrides body 字段 — 单笔部署按策略差异化
#      (例如高频策略允许更低 win_rate, 套利策略允许更低 sharpe).
# _resolve_deploy_thresholds 按 strategy_id + overrides 解析最终阈值.
_DEPLOY_MIN_WIN_RATE = 0.40
_DEPLOY_MIN_SHARPE = 0.50
_DEPLOY_MAX_DRAWDOWN = 0.30

# 每策略阈值持久化 (strategy_id -> {min_win_rate, min_sharpe, max_drawdown}).
# 持久化到 backtest_deploy_thresholds 表 (SCHEMA_VERSION=16 迁移).
# 启动期从 DB 加载, 调用 set_strategy_deploy_thresholds 写穿.
_DEPLOY_THRESHOLDS_BY_STRATEGY: dict[str, dict[str, float]] = {}


# P2-39 (J4 batch4b B4b-01): 阈值合法性单一权威 —— NaN/±Inf 与阈值比较恒 False，
# 旧实现 float() + suppress 后裸比较 = 静默 fail-open 放行；必须 isfinite + 范围校验。
_DEPLOY_THRESHOLD_SPECS: dict[str, tuple[float, float]] = {
    "min_win_rate": (0.0, 1.0),
    "min_sharpe": (-10.0, 100.0),
    "max_drawdown": (0.0, 1.0),
}


def _validate_deploy_threshold_value(name: str, value: Any) -> float:
    """阈值必须为有限数值且在既有范围内（与 set_strategy_deploy_thresholds 同口径）.

    NaN/±Inf 与阈值比较恒 False ⇒ 旧实现静默 fail-open；这里统一拒绝并给明确原因。
    """
    try:
        num = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} 必须是数值: {value!r}") from exc
    lo, hi = _DEPLOY_THRESHOLD_SPECS[name]
    if not math.isfinite(num) or not (lo <= num <= hi):
        raise ValueError(f"{name} 必须是 [{lo}, {hi}] 内的有限数值: {value!r}")
    return num


def _load_deploy_thresholds_from_db() -> None:
    """L-31: 启动期从 DB 加载每策略部署阈值."""
    try:
        from my_trader_pkg.engine.persistence import get_pool

        conn = get_pool().get()
        rows = conn.execute(
            "SELECT strategy_id, min_win_rate, min_sharpe, max_drawdown "
            "FROM backtest_deploy_thresholds"
        ).fetchall()
        for r in rows:
            _DEPLOY_THRESHOLDS_BY_STRATEGY[r["strategy_id"]] = {
                "min_win_rate": float(r["min_win_rate"]),
                "min_sharpe": float(r["min_sharpe"]),
                "max_drawdown": float(r["max_drawdown"]),
            }
    except Exception as e:
        # 表可能未创建 (旧库未迁移), 静默回退到默认阈值
        logger.warning(f"_load_deploy_thresholds_from_db: 加载失败 (回退默认): {e}")


def set_strategy_deploy_thresholds(
    strategy_id: str,
    *,
    min_win_rate: float | None = None,
    min_sharpe: float | None = None,
    max_drawdown: float | None = None,
) -> dict[str, float]:
    """L-31: 写入每策略部署阈值 (内存 + DB 双写).

    任何 None 字段保留原值 (覆盖时未指定字段不重置).
    """
    if not _STRATEGY_ID_RE.match(strategy_id):
        raise ValueError(f"Invalid strategy_id: {strategy_id!r}")
    cur = _DEPLOY_THRESHOLDS_BY_STRATEGY.setdefault(
        strategy_id,
        {
            "min_win_rate": _DEPLOY_MIN_WIN_RATE,
            "min_sharpe": _DEPLOY_MIN_SHARPE,
            "max_drawdown": _DEPLOY_MAX_DRAWDOWN,
        },
    )
    if min_win_rate is not None:
        cur["min_win_rate"] = _validate_deploy_threshold_value("min_win_rate", min_win_rate)
    if min_sharpe is not None:
        cur["min_sharpe"] = _validate_deploy_threshold_value("min_sharpe", min_sharpe)
    if max_drawdown is not None:
        cur["max_drawdown"] = _validate_deploy_threshold_value("max_drawdown", max_drawdown)

    # DB 写穿 (best-effort, 失败不阻断内存更新)
    try:
        from my_trader_pkg.engine.persistence import get_pool

        get_pool().get().execute(
            "INSERT INTO backtest_deploy_thresholds"
            "(strategy_id, min_win_rate, min_sharpe, max_drawdown, updated_at) "
            "VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT(strategy_id) DO UPDATE SET "
            "min_win_rate=excluded.min_win_rate, min_sharpe=excluded.min_sharpe, "
            "max_drawdown=excluded.max_drawdown, updated_at=excluded.updated_at",
            (
                strategy_id,
                cur["min_win_rate"],
                cur["min_sharpe"],
                cur["max_drawdown"],
                int(time.time() * 1000),
            ),
        )
    except Exception as e:
        logger.warning(f"set_strategy_deploy_thresholds DB 写穿失败: {e}")

    return dict(cur)


def _resolve_deploy_thresholds(
    strategy_id: str | None = None,
    overrides: dict[str, float] | None = None,
    *,
    issues: list[str] | None = None,
) -> dict[str, float]:
    """L-31: 按 (env → 每策略 → 调用方 overrides) 优先级解析最终阈值.

    优先级 (后者覆盖前者):
      1. 默认硬编码 _DEPLOY_MIN_WIN_RATE / _DEPLOY_MIN_SHARPE / _DEPLOY_MAX_DRAWDOWN
      2. 环境变量 MT_DEPLOY_MIN_WIN_RATE / MT_DEPLOY_MIN_SHARPE / MT_DEPLOY_MAX_DRAWDOWN
      3. 每策略 _DEPLOY_THRESHOLDS_BY_STRATEGY[strategy_id] (DB 加载)
      4. 调用方 overrides (safety_overrides body 字段)

    P2-39 (B4b-01): 每层值都必须过 _validate_deploy_threshold_value（isfinite + 范围）:
      - env / DB 非法值 → 回退**安全默认**并把原因写 issues（不静默恒真）；
      - 调用方 overrides 非法 → 抛 ValueError（端点转 400，属用户输入错误）。
    """
    thresholds = {
        "min_win_rate": _DEPLOY_MIN_WIN_RATE,
        "min_sharpe": _DEPLOY_MIN_SHARPE,
        "max_drawdown": _DEPLOY_MAX_DRAWDOWN,
    }

    def _apply(name: str, raw: Any, source: str, *, strict: bool) -> None:
        try:
            thresholds[name] = _validate_deploy_threshold_value(name, raw)
        except ValueError:
            if strict:
                raise
            issue = f"{source}:{name} 非法({raw!r}) 已回退默认 {thresholds[name]}"
            logger.warning("部署安全阈值 %s", issue)
            if issues is not None:
                issues.append(issue)

    # 2. env 覆盖（走 env_utils 单一入口: 先 raw env, 缺失/空白回退 default）
    _env_pairs = (
        ("min_win_rate", "MT_DEPLOY_MIN_WIN_RATE"),
        ("min_sharpe", "MT_DEPLOY_MIN_SHARPE"),
        ("max_drawdown", "MT_DEPLOY_MAX_DRAWDOWN"),
    )
    for name, env_name in _env_pairs:
        raw_env = env_str(env_name)
        if raw_env:
            _apply(name, raw_env, f"env {env_name}", strict=False)
    # 3. 每策略覆盖
    if strategy_id and strategy_id in _DEPLOY_THRESHOLDS_BY_STRATEGY:
        for name, _bounds in _DEPLOY_THRESHOLD_SPECS.items():
            if name in _DEPLOY_THRESHOLDS_BY_STRATEGY[strategy_id]:
                _apply(
                    name,
                    _DEPLOY_THRESHOLDS_BY_STRATEGY[strategy_id][name],
                    f"strategy={strategy_id}",
                    strict=False,
                )
    # 4. 调用方 overrides（非法即 ValueError → 端点 400）
    if overrides and isinstance(overrides, dict):
        for name, _bounds in _DEPLOY_THRESHOLD_SPECS.items():
            value = overrides.get(name)
            if value is not None:
                _apply(name, value, "safety_overrides", strict=True)
    return thresholds


# 部署记录（进程内内存表, FIFO 上限防无界增长; 审计留痕走 write_audit_log）
# soak 审计 2026-09-16 (SOAK-4): 旧注释虚标「SQLite 持久化」—— persistence.py
# 无部署表实现, 重启即失, 注释按实现诚实化; 上限淘汰按 deployed_at 字典序取最旧。
_MAX_DEPLOYMENT_RECORDS = 200
_backtest_deployments: dict[str, dict[str, Any]] = {}


def _record_deployment(deployment_id: str, deployment_record: dict[str, Any]) -> None:
    """写入内存部署表, 超过 _MAX_DEPLOYMENT_RECORDS 淘汰最旧一条 (FIFO)."""
    from web_monitor.routers.extras import _backtest_deployments

    _backtest_deployments[deployment_id] = deployment_record
    if len(_backtest_deployments) > _MAX_DEPLOYMENT_RECORDS:
        oldest = min(
            _backtest_deployments,
            key=lambda k: _backtest_deployments[k].get("deployed_at", ""),
        )
        _backtest_deployments.pop(oldest, None)


def _deploy_metric_value(raw: Any, *, present: bool) -> tuple[float | None, str | None]:
    """把回测指标提取为有限 float；不可用时返回 (None, 原因).

    P2-39 (J4 batch4b B4b-01): NaN/±Inf/None/非数值不得落成 0.0 参与阈值比较。
    旧实现 NaN 使三项不等式恒 False ⇒ passed=True 静默 fail-open 放行部署。
    """
    if not present:
        return None, "缺失"
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        return None, "非数值"
    value = float(raw)
    if not math.isfinite(value):
        return None, "非有限值(NaN/Inf)"
    return value, None


def _check_deploy_safety(
    result: dict[str, Any],
    *,
    strategy_id: str | None = None,
    safety_overrides: dict[str, float] | None = None,
) -> dict[str, Any]:
    """对回测结果执行部署前安全检查，返回检查报告。

    检查项：
      - 胜率 >= min_win_rate (默认 40%, 可按策略差异化)
      - Sharpe >= min_sharpe (默认 0.5, 可按策略差异化)
      - 最大回撤 <= max_drawdown (默认 30%, 可按策略差异化)

    L-31 修复 (2026-07-21): 阈值不再硬编码. 通过 _resolve_deploy_thresholds
    按 (默认 → env → 每策略 DB → 调用方 overrides) 四层优先级解析.

    P2-39 (J4 batch4b B4b-01, 2026-10-20) fail-closed:
      - 指标缺失/非数值/NaN/±Inf ⇒ 记入 unavailable_metrics + warning 且 passed=False
        （旧实现 NaN 使比较恒 False，直接静默 passed=True fail-open）；
      - 阈值 env/DB 非法 ⇒ 回退安全默认并记 threshold_issues；调用方 overrides 非法
        ⇒ ValueError（端点转 400）。阈值问题同样 passed=False，须 confirm_override。

    不满足条件时返回警告但不会在此处阻断——阻断由调用方（F-063 confirm_override）处理。
    """
    checks: dict[str, Any] = {
        "passed": True,
        "warnings": [],
        "details": {},
        "thresholds": {},
        "unavailable_metrics": [],
        "threshold_issues": [],
    }
    threshold_issues: list[str] = []
    thresholds = _resolve_deploy_thresholds(strategy_id, safety_overrides, issues=threshold_issues)
    checks["thresholds"] = dict(thresholds)
    if threshold_issues:
        checks["threshold_issues"] = list(threshold_issues)
        checks["passed"] = False
        checks["warnings"].append(
            "部署安全阈值配置非法已回退默认（fail-closed，需确认）: " + "; ".join(threshold_issues)
        )

    metrics = result.get("metrics", {})
    if not isinstance(metrics, dict):
        metrics = {}

    metric_labels = {
        "win_rate": "胜率",
        "sharpe_ratio": "Sharpe Ratio",
        "max_drawdown": "最大回撤",
    }

    def _mark_unavailable(metric: str, reason: str) -> None:
        checks["unavailable_metrics"].append({"metric": metric, "reason": reason})
        checks["passed"] = False
        checks["warnings"].append(
            f"{metric_labels[metric]}指标不可用（{reason}），安全检查按 fail-closed 处理"
        )

    # 胜率 —— BUG-BT-605 (审计 2026-08-19): win_rate_pct 为权威百分数键
    # (0-100, NT PortfolioAnalyzer 唯一产出), 直接 /100 换算; 旧启发式
    # 「>1 才除以 100」把合法低胜率 (如 0.8%) 误判为比例 80% fail-open 放行。
    # 旧别名键 win_rate (生产已不产出) 保留历史启发式兼容。
    win_rate_raw = metrics.get("win_rate_pct", metrics.get("win_rate"))
    win_rate_present = "win_rate_pct" in metrics or "win_rate" in metrics
    win_rate_val, win_reason = _deploy_metric_value(win_rate_raw, present=win_rate_present)
    if win_rate_val is None:
        checks["details"]["win_rate"] = None
        _mark_unavailable("win_rate", str(win_reason))
    else:
        if "win_rate_pct" in metrics:
            win_rate_val = win_rate_val / 100.0
        else:
            win_rate_val = win_rate_val / 100.0 if win_rate_val > 1 else win_rate_val
        checks["details"]["win_rate"] = round(win_rate_val, 4)
        if win_rate_val < thresholds["min_win_rate"]:
            checks["passed"] = False
            checks["warnings"].append(
                f"胜率 {win_rate_val:.1%} 低于建议阈值 {thresholds['min_win_rate']:.0%}"
            )

    # Sharpe
    sharpe_val, sharpe_reason = _deploy_metric_value(
        metrics.get("sharpe_ratio"), present="sharpe_ratio" in metrics
    )
    if sharpe_val is None:
        checks["details"]["sharpe_ratio"] = None
        _mark_unavailable("sharpe_ratio", str(sharpe_reason))
    else:
        checks["details"]["sharpe_ratio"] = round(sharpe_val, 4)
        if sharpe_val < thresholds["min_sharpe"]:
            checks["passed"] = False
            checks["warnings"].append(
                f"Sharpe Ratio {sharpe_val:.2f} 低于建议阈值 {thresholds['min_sharpe']}"
            )

    # 最大回撤 —— 权威键为 max_drawdown_pct（_backtest_helpers / backtest_common）；
    # max_drawdown 仅作历史别名兼容。修复前只读 max_drawdown → 生产结果恒缺键 →
    # dd_val=0 → 回撤门永不触发（AI 屎山 S5）。
    # BUG-BT-605: 权威键为百分数 (0-100) 直接 /100; 旧启发式 abs<1 判比例把
    # 合法小回撤 (如 0.5%) 误判为 50% 触发狼来了警告 (训练用户无脑 confirm_override)。
    dd_pct_present = "max_drawdown_pct" in metrics
    max_dd = metrics.get("max_drawdown_pct", metrics.get("max_drawdown"))
    dd_present = dd_pct_present or "max_drawdown" in metrics
    dd_val, dd_reason = _deploy_metric_value(max_dd, present=dd_present)
    if dd_val is None:
        checks["details"]["max_drawdown"] = None
        _mark_unavailable("max_drawdown", str(dd_reason))
    else:
        dd_val = dd_val / 100.0 if dd_pct_present else dd_val if abs(dd_val) < 1 else dd_val / 100.0
        checks["details"]["max_drawdown"] = round(dd_val, 4)
        # 回撤值常为负 (如 -0.35 / -35)，阈值 max_drawdown 为正 (0.30)；用 abs 比幅度.
        if abs(dd_val) > thresholds["max_drawdown"]:
            checks["passed"] = False
            checks["warnings"].append(
                f"最大回撤 {dd_val:.1%} 超过建议阈值 {thresholds['max_drawdown']:.0%}"
            )

    return checks


@extras_router.get(
    "/api/strategy/deploy/status", summary="查询实盘交易门控状态", response_model=DeployStatusOut
)
async def strategy_deploy_status(
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """返回 MT_LIVE_TRADING_ALLOW 门控状态，供部署面板前置展示。"""
    # 与运行时门控同口径（env_truthy_strict_one：strip 后严格 == "1"），
    # 否则 " 1 " 会被面板误报 dry-run（2026-08-14 审计修复 #3313 遗留）。
    allow_live = env_truthy_strict_one("MT_LIVE_TRADING_ALLOW")
    return {
        "allow_live_trading": allow_live,
        "dry_run": not allow_live,
    }


@extras_router.get(
    "/api/strategy/deploy/thresholds",
    summary="查询部署安全阈值 (L-31)",
    response_model=dict[str, Any],
)
async def strategy_deploy_thresholds_get(
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    """L-31: 返回所有策略的部署安全阈值 + 默认/env 阈值."""
    return {
        "by_strategy": dict(_DEPLOY_THRESHOLDS_BY_STRATEGY),
        "defaults": {
            "min_win_rate": _DEPLOY_MIN_WIN_RATE,
            "min_sharpe": _DEPLOY_MIN_SHARPE,
            "max_drawdown": _DEPLOY_MAX_DRAWDOWN,
        },
        "env_overrides": {
            "min_win_rate": env_str("MT_DEPLOY_MIN_WIN_RATE") or None,
            "min_sharpe": env_str("MT_DEPLOY_MIN_SHARPE") or None,
            "max_drawdown": env_str("MT_DEPLOY_MAX_DRAWDOWN") or None,
        },
    }


@extras_router.put(
    "/api/strategy/deploy/thresholds/{strategy_id}",
    summary="设置单策略部署安全阈值 (L-31)",
    response_model=dict[str, Any],
)
async def strategy_deploy_thresholds_set(
    strategy_id: str,
    req: Request,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    """L-31: 设置单个策略的部署安全阈值 (写穿内存 + DB).

    Body: ``{"min_win_rate": float | None, "min_sharpe": float | None,
              "max_drawdown": float | None}``
    任意字段为 None 表示保留原值 (部分更新).
    """
    from web_monitor.routers.extras import _validate_json_body, write_audit_log

    if not _STRATEGY_ID_RE.match(strategy_id):
        raise HTTPException(
            status_code=400,
            detail="strategy_id must match [a-zA-Z0-9_-]{1,64}",
        )
    # L-30 修复 (2026-07-21): 走 wire schema helper.
    body = await _validate_json_body(req, endpoint_name="/api/strategy/deploy/thresholds/PUT")
    try:
        result = set_strategy_deploy_thresholds(
            strategy_id,
            min_win_rate=body.get("min_win_rate"),
            min_sharpe=body.get("min_sharpe"),
            max_drawdown=body.get("max_drawdown"),
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    write_audit_log(
        "DEPLOY_THRESHOLDS_SET",
        {"strategy_id": strategy_id, "thresholds": result, "operator": user.username},
    )
    return {"strategy_id": strategy_id, "thresholds": result}


@extras_router.post(
    "/api/strategy/deploy",
    summary="策略部署：回测→实盘一键过渡",
    response_model=dict[str, Any],
)
async def strategy_deploy(req: Request, user: User = Depends(require_admin)) -> dict[str, Any]:
    """将回测验证好的策略参数部署到实盘。

    安全措施：
      - ``MT_LIVE_TRADING_ALLOW`` 环境变量必须为 "1"
      - 部署前自动检查回测指标（胜率 ≥ 40%、Sharpe ≥ 0.5、最大回撤 ≤ 30%）
      - 不满足条件时返回警告但仍允许部署（需前端二次确认）
      - 所有部署操作记录到审计日志

    Body:
      ``{"strategy_id": str, "parameters": dict, "source_job_id": str,
         "symbol": str, "risk_limits": dict | None}``

    Returns:
      ``{"deployment_id": str, "status": str, "safety_checks": dict}``
    """
    from web_monitor.routers.extras import (
        _backtest_results,
        _validate_json_body,
        get_backtest_result_with_fallback_async,
        get_bridge,
        write_audit_log,
    )

    # 1. 解析 body — L-30 修复 (2026-07-21): 走 wire schema helper 做 JSON 解析 + dict 校验.
    body = await _validate_json_body(req, endpoint_name="/api/strategy/deploy")

    strategy_id = str(body.get("strategy_id", "")).strip()
    if not _STRATEGY_ID_RE.match(strategy_id):
        raise HTTPException(
            status_code=400,
            detail="strategy_id must match [a-zA-Z0-9_-]{1,64}",
        )

    parameters = body.get("parameters") or {}
    if not isinstance(parameters, dict):
        raise HTTPException(status_code=400, detail="parameters must be a dict")

    source_job_id = str(body.get("source_job_id", "")).strip()
    symbol = str(body.get("symbol", "")).strip()
    # BUG-BT-610 (审计 2026-08-19): source_job_id 必填 —— 旧实现空值时静默跳过
    # 全部回测指标安全检查 (safety_checks 保持默认 passed=True), 直接调 API
    # 可部署未经任何验证的参数 (F-063 同一威胁模型的残留洞); 前端
    # backtestDeployApi 契约本就必填 (source_job_id: string), 后端补齐校验。
    if not source_job_id:
        raise HTTPException(
            status_code=400,
            detail="source_job_id 为必填: 部署必须绑定产生该参数的回测任务",
        )

    risk_limits = body.get("risk_limits") or {}
    if not isinstance(risk_limits, dict):
        raise HTTPException(status_code=400, detail="risk_limits must be a dict")

    # L-31 修复 (2026-07-21): safety_overrides 让单笔部署按策略差异化阈值
    # (例如套利策略允许更低 sharpe, 高频策略允许更低 win_rate).
    # 字段名 min_win_rate / min_sharpe / max_drawdown, 与 _resolve_deploy_thresholds 对齐.
    safety_overrides = body.get("safety_overrides") or {}
    if not isinstance(safety_overrides, dict):
        raise HTTPException(status_code=400, detail="safety_overrides must be a dict")

    # 2. 实盘门控：MT_LIVE_TRADING_ALLOW 必须为 "1"
    if not env_truthy_strict_one("MT_LIVE_TRADING_ALLOW"):
        raise HTTPException(
            status_code=403,
            detail=(
                "实盘交易未启用。请设置环境变量 MT_LIVE_TRADING_ALLOW=1 "
                "后再执行部署操作。当前仅支持 dry-run 模式。"
            ),
        )

    # 3. 回测结果安全检查 —— 先读热内存，未命中再 DB fallback（跨进程 / 重启）；
    # 修复前仅查内存且缺结果仍默认 passed=True（S5 fail-open）。
    # 注意：fallback 内 _maybe_refresh 会 clear+reload 内存表，故有热数据时勿先 refresh。
    safety_checks: dict[str, Any] = {"passed": True, "warnings": [], "details": {}}
    if source_job_id:
        backtest_result = _backtest_results.get(source_job_id)
        if backtest_result is None:
            backtest_result = await get_backtest_result_with_fallback_async(source_job_id)
        if backtest_result is not None:
            try:
                safety_checks = _check_deploy_safety(
                    backtest_result,
                    strategy_id=strategy_id,
                    safety_overrides=safety_overrides,
                )
            except ValueError as e:
                # P2-39 (B4b-01): 调用方 safety_overrides 非法（NaN/Inf/越界/非数值）
                # 一律 400，不再静默接受后让比较恒 False fail-open。
                raise HTTPException(status_code=400, detail=f"部署安全阈值非法: {e}") from e
        else:
            logger.warning(
                "strategy_deploy: source_job_id=%s 无回测结果（内存+DB），安全检查失败",
                source_job_id,
            )
            safety_checks = {
                "passed": False,
                "warnings": ["未找到回测结果，无法完成安全检查"],
                "details": {},
                "unavailable_metrics": [],
                "threshold_issues": [],
            }

    # 3.5 F-063 修复 (2026-08-16): 安全阈值失败时要求服务端可验证的二次确认。
    # 修复前仅把 safety_checks_passed=False 写进配置, 之后无条件落盘 + 热加载;
    # 「需前端二次确认」服务端不可验证, 直接调 API 可部署回撤 60% 的策略。
    if not safety_checks.get("passed", False) and body.get("confirm_override") is not True:
        raise HTTPException(
            status_code=400,
            detail={
                "message": (
                    "安全阈值未通过, 需二次确认: body 携带 confirm_override=true 显式声明已知风险"
                ),
                "safety_checks": safety_checks,
            },
        )

    # 4. 写入 live config 文件
    data_dir = Path(
        env_str("MT_STRATEGY_DATA_DIR", str(Path(__file__).resolve().parent.parent.parent / "data"))
    )
    live_strategies_dir = data_dir / "live_strategies"
    try:
        live_strategies_dir.mkdir(parents=True, exist_ok=True)
    except OSError as e:
        raise internal_http(500, "live_strategies_dir_error", e, logger) from e

    deployment_id = uuid.uuid4().hex
    config = {
        "deployment_id": deployment_id,
        "strategy_id": strategy_id,
        "parameters": parameters,
        "source_job_id": source_job_id,
        "symbol": symbol,
        "risk_limits": risk_limits,
        "deployed_at": now_cn().isoformat(),
        "deployed_by": user.username,
        "safety_checks_passed": safety_checks.get("passed", False),
        "safety_warnings": safety_checks.get("warnings", []),
        # P2-39 (B4b-01): 审计如实反映不可用指标与阈值问题，不冒充 passed。
        "safety_unavailable_metrics": safety_checks.get("unavailable_metrics", []),
        "safety_threshold_issues": safety_checks.get("threshold_issues", []),
    }

    config_path = live_strategies_dir / f"{strategy_id}.json"
    try:
        config_path.write_text(
            json.dumps(config, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
        )
        logger.info(f"strategy_deploy: 配置已写入 {config_path} (deployment_id={deployment_id})")
    except (OSError, ValueError) as e:
        # ValueError = allow_nan=False 拒绝 NaN/Inf 配置（非法 JSON），与写盘失败同走统一 500 格式
        raise internal_http(500, "live_strategies_write_failed", e, logger) from e

    # 5. 通知 StrategyBridgeActor 热加载（通过 IPC 桥转 Engine）
    bridge = get_bridge()
    hot_reload_result: dict[str, Any] = {"notified": False}
    if bridge is not None:
        try:
            ack: Any = await bridge.send_command(
                "cmd_strategy_hot_reload",
                {
                    "strategy_id": strategy_id,
                    "config_path": str(config_path),
                    "deployment_id": deployment_id,
                },
                timeout=COMMAND_TIMEOUT_SEC,
            )
            if isinstance(ack, dict):
                if ack.get("success"):
                    hot_reload_result = {"notified": True, "ack": ack}
                else:
                    # 债-17 (2026-09-14): 旧实现 isinstance(dict) 即 notified=True ——
                    # 引擎对未知命令(如 cmd_strategy_hot_reload 无 handler)回
                    # {"success": False, "error": ...} 也被报 deployed, 前端/审计/
                    # DB 三处假绿。按 success 判定, 失败保留 error 可见。
                    hot_reload_result = {
                        "notified": False,
                        "error": public_error_text(
                            str(ack.get("error") or "engine rejected hot reload")
                        ),
                    }
            else:
                # 债-53 (2026-09-14 二轮审计): 非 dict ack 无法判 success ——
                # 旧实现仍 notified=True, 是保留的假绿洞。一律 not confirmed。
                hot_reload_result = {
                    "notified": False,
                    "error": f"engine ack 形状异常({type(ack).__name__}), 未确认热加载",
                }
        except Exception as e:
            logger.warning(f"strategy_deploy: IPC 热加载通知失败（非致命）: {e}")
            hot_reload_result = {"notified": False, "error": public_error_text(str(e))}
    else:
        logger.warning("strategy_deploy: IPC bridge 不可用，配置已写入磁盘但未通知 Engine 热加载")
        hot_reload_result = {"notified": False, "error": "IPC bridge not initialized"}

    # 6. 记录到内存部署表
    deployment_record = {
        "deployment_id": deployment_id,
        "strategy_id": strategy_id,
        "parameters": parameters,
        "source_job_id": source_job_id,
        "symbol": symbol,
        "risk_limits": risk_limits,
        "deployed_at": config["deployed_at"],
        "deployed_by": user.username,
        "safety_checks": safety_checks,
        "status": "deployed",
        "hot_reload": hot_reload_result,
    }
    _record_deployment(deployment_id, deployment_record)

    # 7. 审计日志
    write_audit_log(
        "STRATEGY_DEPLOY",
        {
            "deployment_id": deployment_id,
            "strategy_id": strategy_id,
            "source_job_id": source_job_id,
            "symbol": symbol,
            "operator": user.username,
            "safety_checks_passed": safety_checks.get("passed", False),
            "safety_unavailable_metrics": [
                item.get("metric") for item in safety_checks.get("unavailable_metrics", [])
            ],
            "safety_threshold_issues": safety_checks.get("threshold_issues", []),
            "hot_reload_notified": hot_reload_result.get("notified", False),
        },
    )

    return {
        "deployment_id": deployment_id,
        "status": "deployed",
        "config_path": str(config_path),
        "safety_checks": safety_checks,
        "hot_reload": hot_reload_result,
    }


@extras_router.get(
    "/api/strategy/deployments",
    summary="查询部署历史",
    response_model=dict[str, Any],
)
async def strategy_deployments(
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """返回所有部署记录（按时间倒序）。"""
    from web_monitor.routers.extras import _backtest_deployments

    deployments = sorted(
        _backtest_deployments.values(),
        key=lambda d: d.get("deployed_at", ""),
        reverse=True,
    )
    if not user.is_admin:
        deployments = [d for d in deployments if d.get("deployed_by") == user.username]
    return {"deployments": deployments, "count": len(deployments)}
