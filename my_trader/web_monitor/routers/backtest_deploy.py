"""回测实验部署。"""

from __future__ import annotations

import logging
import time
import uuid
from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

try:
    from my_trader_pkg.ipc import messages as ipc_msgs
    from my_trader_pkg.engine.persistence import BacktestJobRepo

    from ..audit_log import write_audit_log
    from ..auth import User, get_current_user, require_admin
    from ..ipc_bridge import COMMAND_TIMEOUT_SEC, get_bridge
    from .backtest_common import (
        _backtest_experiments,
        _backtest_jobs,
        _delete_experiment,
        _filter_jobs_by_owner,
        _persist_experiment,
    )
except ImportError:
    from web_monitor.audit_log import write_audit_log
    from web_monitor.auth import User, get_current_user, require_admin
    from web_monitor.routers.backtest_common import (
        _backtest_experiments,
        _backtest_jobs,
        _delete_experiment,
        _filter_jobs_by_owner,
        _persist_experiment,
    )

logger = logging.getLogger(__name__)

backtest_deploy_router = APIRouter(tags=["backtest_deploy"])


# ── 响应模型（response_model_debt 清偿 2026-10-18 批）────────────────────────
# 逐站按处理器真实返回键集建模；行结构来自 _backtest_experiments 内存/DB payload。


class BacktestExperimentOut(BaseModel):
    """实验分组行（来源：实验创建端点字面量 + BacktestExperimentRepo payload，6 键）。

    job_ids/created_at/updated_at 给默认值只为兼容 Repo 序列化失败时的降级占位行
    （缺这三键）—— 不能因此让实验列表整体 500。
    """

    id: str = Field(description="实验 id（uuid4().hex）")
    name: str = Field(description="实验名")
    job_ids: list[str] = Field(default_factory=list, description="组内 job id 列表")
    operator: str = Field(description="创建者用户名")
    created_at: int = Field(default=0, description="创建时间 epoch 秒")
    updated_at: int = Field(default=0, description="最后更新时间 epoch 秒")


class BacktestExperimentsListOut(BaseModel):
    """GET /api/backtest/experiments 响应（来源：端点字面量，非 admin 仅自己的实验）。"""

    experiments: list[BacktestExperimentOut] = Field(description="实验分组列表")


class BacktestExperimentEnvelopeOut(BaseModel):
    """创建 / 加任务 / 移出任务三个端点的共同响应体（来源：端点字面量）。"""

    experiment: BacktestExperimentOut = Field(description="变更后的实验分组")


class BacktestExperimentDeleteOut(BaseModel):
    """DELETE /api/backtest/experiments/{id} 响应（来源：端点字面量）。"""

    deleted: str = Field(description="被删除的实验 id")


@backtest_deploy_router.get("/api/backtest/experiments", response_model=BacktestExperimentsListOut)
async def backtest_experiments_list(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """列出所有实验。"""
    # HIGH-02 修复: 非 admin 仅返回 operator==username 的实验.
    return {"experiments": _filter_jobs_by_owner(list(_backtest_experiments.values()), user)}


@backtest_deploy_router.post(
    "/api/backtest/experiments", response_model=BacktestExperimentEnvelopeOut
)
async def backtest_experiments_create(
    payload: dict[str, Any], user: User = Depends(require_admin)
) -> dict[str, Any]:
    """创建实验。"""
    # BUG-BT-609 (审计 2026-08-19): payload.get("name", "") 在键存在但值为
    # None 时返回 None (默认值只兜键缺失), None.strip() 抛 AttributeError → 500;
    # 与其他端点统一为 str(... or "") 口径。
    name = str(payload.get("name") or "").strip()
    if not name:
        raise HTTPException(status_code=400, detail="实验名称不能为空")
    # LOW-11 修复 (2026-07-16): 改用 uuid4().hex (32 字符), 防 8 字符 UUID 碰撞
    # (生日悖论: ~65k 实验后 50% 碰撞概率).
    # L-27 修复 (2026-07-21): 同步写穿到 BacktestExperimentRepo, web 进程重启后
    # 实验分组不再丢失 (旧实现仅写内存).
    exp_id = uuid.uuid4().hex
    now = int(time.time())
    experiment = {
        "id": exp_id,
        "name": name,
        "job_ids": [],
        "operator": user.username,
        "created_at": now,
        "updated_at": now,
    }
    _backtest_experiments[exp_id] = experiment
    # I2-018 (2026-08-16): 落库失败显式 503 (与 baseline/schedule 口径一致)
    if not _persist_experiment(exp_id, experiment):
        _backtest_experiments.pop(exp_id, None)
        raise HTTPException(status_code=503, detail="实验持久化失败 (详见服务端日志)")
    # I2-034 (2026-08-16): 补审计 (与 schedule/jobs 口径一致)
    write_audit_log(
        "BACKTEST_EXPERIMENT_CREATE",
        {"experiment_id": exp_id, "name": name, "operator": user.username},
    )
    return {"experiment": experiment}


@backtest_deploy_router.delete(
    "/api/backtest/experiments/{exp_id}", response_model=BacktestExperimentDeleteOut
)
async def backtest_experiments_delete(
    exp_id: str, user: User = Depends(require_admin)
) -> dict[str, Any]:
    """删除实验。"""
    if exp_id not in _backtest_experiments:
        raise HTTPException(status_code=404, detail="实验不存在")
    # B2-05 (J4 batch2A 2026-10-24): 先留底再删 —— DB 删除失败时把原对象放回
    # 内存表（与 create(:117) / add_job / remove_job 的回滚对称）。旧实现 del 后
    # 失败仅 503 不回滚，进程重启实验由 DB 复活，与「持久化失败」语义矛盾。
    _prev_experiment = _backtest_experiments[exp_id]
    del _backtest_experiments[exp_id]
    # L-27 修复 (2026-07-21): 同步删除 DB 行, 与内存表保持一致.
    # I2-018: 删除失败 503 (内存/DB 分叉会重启复活)
    if not _delete_experiment(exp_id):
        _backtest_experiments[exp_id] = _prev_experiment
        raise HTTPException(status_code=503, detail="实验删除持久化失败 (详见服务端日志)")
    write_audit_log(
        "BACKTEST_EXPERIMENT_DELETE",
        {"experiment_id": exp_id, "operator": user.username},
    )
    return {"deleted": exp_id}


@backtest_deploy_router.post(
    "/api/backtest/experiments/{exp_id}/jobs", response_model=BacktestExperimentEnvelopeOut
)
async def backtest_experiments_add_job(
    exp_id: str, payload: dict[str, Any], user: User = Depends(require_admin)
) -> dict[str, Any]:
    """向实验添加任务。"""
    if exp_id not in _backtest_experiments:
        raise HTTPException(status_code=404, detail="实验不存在")
    job_id = payload.get("job_id", "")
    if job_id not in _backtest_jobs:
        raise HTTPException(status_code=404, detail="任务不存在")
    exp = _backtest_experiments[exp_id]
    if job_id not in exp["job_ids"]:
        exp["job_ids"].append(job_id)
        exp["updated_at"] = int(time.time())
        # L-27 修复 (2026-07-21): job_ids 变更同步写穿 DB.
        # I2-018: 落库失败 503 (内存/DB 分叉会重启复活)
        if not _persist_experiment(exp_id, exp):
            exp["job_ids"].remove(job_id)
            raise HTTPException(status_code=503, detail="实验持久化失败 (详见服务端日志)")
        write_audit_log(
            "BACKTEST_EXPERIMENT_ADD_JOB",
            {"experiment_id": exp_id, "job_id": job_id, "operator": user.username},
        )
    return {"experiment": exp}


@backtest_deploy_router.delete(
    "/api/backtest/experiments/{exp_id}/jobs/{job_id}",
    response_model=BacktestExperimentEnvelopeOut,
)
async def backtest_experiments_remove_job(
    exp_id: str, job_id: str, user: User = Depends(require_admin)
) -> dict[str, Any]:
    """从实验移出任务 (实验组移出端点, 2026-08-05 补口).

    此前仅有 POST .../jobs 加入端点, 误分组的任务只能删整组重建;
    本端点与 add 端点同风格: require_admin 权限 + 写穿 DB.

    边界:
    - 404: 实验不存在
    - 409: 任务不在该实验组内 (幂等语义不选 200/404, 明确告知调用方
      目标状态不匹配, 避免误删其它组时的静默成功假象)
    """
    if exp_id not in _backtest_experiments:
        raise HTTPException(status_code=404, detail="实验不存在")
    exp = _backtest_experiments[exp_id]
    if job_id not in exp["job_ids"]:
        raise HTTPException(status_code=409, detail="任务不在该实验组内")
    _prev_job_ids = list(exp["job_ids"])
    _prev_updated = exp["updated_at"]
    exp["job_ids"].remove(job_id)
    exp["updated_at"] = int(time.time())
    # 与 add 端点一致: job_ids 变更同步写穿 DB, 重启不复活已移出任务.
    if not _persist_experiment(exp_id, exp):
        # A-02 (2026-08-16): 落库失败回滚内存变更 (与 add_job 路径回滚对称, 防重启后已移除 job 复活).
        exp["job_ids"] = _prev_job_ids
        exp["updated_at"] = _prev_updated
        raise HTTPException(status_code=503, detail="实验持久化失败 (详见服务端日志)")
    write_audit_log(
        "BACKTEST_EXPERIMENT_REMOVE_JOB",
        {"experiment_id": exp_id, "job_id": job_id, "operator": user.username},
    )
    return {"experiment": exp}
