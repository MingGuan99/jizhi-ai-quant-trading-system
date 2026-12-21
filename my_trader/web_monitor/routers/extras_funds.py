"""资金调拨 —— 出入金/银证转账 + 资金余额/调拨历史/交割单导出端点.

自 ``extras.py`` 第四刀拆出（P2-17 大文件拆分第四批, 2026-10-25; 原资金调拨段位于
``extras.py`` 2244-2660 行）; 除本文件头与已登记的函数级缝导入行外逐字平移. 唯一
消费入口是 ``web_monitor.routers.extras`` 薄壳的位置化 re-export（名称在壳内原位
绑定, 路由经共用 ``extras_router`` 载体按原注册位置挂载）, 外部禁止直连本模块.

缝约定: 测试面经 ``extras.<name>`` 对 ``get_bridge`` / ``write_audit_log`` 做
monkeypatch（``test_risk_rules_funds_route_gaps`` / ``test_deploy_safety_20260723``
等）。凡属缝符号, 本模块内调用点一律在函数体首行写成函数级
``from web_monitor.routers.extras import <缝>`` —— 调用时取壳属性现值, 补丁可见,
禁止裸名调用（补丁不可见）, 禁止模块级导入壳（回环）.
缝导入行登记: ``funds_transfer`` / ``funds_balance`` / ``funds_history`` /
``funds_settlement_export`` 四处 get_bridge（其中 ``funds_transfer`` /
``funds_settlement_export`` 两处与 write_audit_log 合并行）—— 共 4 行 6 缝.
``_norm_yyyymmdd_web`` 经壳 re-export 供驻留壳内的 ``corporate_actions`` 共用同一
函数对象（随迁配方）; ``_FUNDS_TRANSFER_DEDUP`` 去重表与锁经壳 re-export 持有
同一对象（进程内有界状态, 双名同体）.
"""

from __future__ import annotations

import logging
import math
import re as _re
import threading
import time
from datetime import timedelta
from pathlib import Path
from typing import Any

from fastapi import Depends, HTTPException, Query as _query, Request
from fastapi.responses import FileResponse
from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.ipc import messages as ipc_msgs

try:
    from ..auth import User, get_current_user, require_admin
    from ..ipc_bridge import COMMAND_TIMEOUT_SEC
    from ..public_error import internal_http
    from .extras_router import extras_router
except ImportError:
    from web_monitor.auth import User, get_current_user, require_admin
    from web_monitor.ipc_bridge import COMMAND_TIMEOUT_SEC
    from web_monitor.public_error import internal_http
    from web_monitor.routers.extras_router import extras_router

logger = logging.getLogger(__name__)

# ═══════════════════════════════════════════════════════════════
# 资金调拨（出入金 / 银证转账）
# ═══════════════════════════════════════════════════════════════

# F-062 修复 (2026-08-16): 资金调拨幂等去重。资金操作无业务幂等键,
# 双击/网络重试 = 两次独立 HTTP 请求 = 重复调拨。去重表为进程内
# 有界 dict (key -> (monotonic_ts, ttl_sec)), 仅防「重复提交」窗口,
# 不作为跨进程/跨重启的持久幂等源 (引擎侧持久幂等移交 G 组)。
_FUNDS_TRANSFER_DEDUP: dict[str, tuple[float, float]] = {}
_FUNDS_TRANSFER_DEDUP_LOCK = threading.Lock()
_FUNDS_TRANSFER_REQ_ID_TTL_SEC = 86400.0
_FUNDS_TRANSFER_SIGNATURE_WINDOW_SEC = 3.0


def _funds_transfer_check_dedup(
    username: str, direction: str, amount: float, client_req_id: str
) -> str:
    """检查重复调拨; 返回去重键. 命中则抛 409. 调用方持锁外调用即可."""
    if client_req_id:
        key = f"req:{username}:{client_req_id}"
        ttl = _FUNDS_TRANSFER_REQ_ID_TTL_SEC
    else:
        key = f"sig:{username}:{direction}:{amount}"
        ttl = _FUNDS_TRANSFER_SIGNATURE_WINDOW_SEC
    now = time.monotonic()
    with _FUNDS_TRANSFER_DEDUP_LOCK:
        for k in list(_FUNDS_TRANSFER_DEDUP):
            ts, k_ttl = _FUNDS_TRANSFER_DEDUP[k]
            if now - ts > k_ttl:
                _FUNDS_TRANSFER_DEDUP.pop(k, None)
        if key in _FUNDS_TRANSFER_DEDUP:
            if client_req_id:
                raise HTTPException(status_code=409, detail="client_req_id 重复提交, 已拒绝")
            raise HTTPException(
                status_code=409,
                detail=(
                    "疑似重复资金调拨(3 秒内同账户同方向同金额), 已拒绝; "
                    "如需连续同参调拨请携带 client_req_id 区分"
                ),
            )
        _FUNDS_TRANSFER_DEDUP[key] = (now, ttl)
    return key


def _funds_transfer_release_dedup(key: str) -> None:
    """引擎失败时释放去重键, 允许操作员重试."""
    with _FUNDS_TRANSFER_DEDUP_LOCK:
        _FUNDS_TRANSFER_DEDUP.pop(key, None)


@extras_router.post(
    "/api/funds/transfer", summary="资金调拨（出入金）", response_model=dict[str, Any]
)
async def funds_transfer(req: Request, user: User = Depends(require_admin)) -> dict[str, Any]:
    """提交资金调拨请求（入金/出金）。

    华鑫柜台通过 Engine 持有的 FundsTransferManager 执行实际操作。
    本端点负责参数校验和审计记录。

    Body 字段：
      - ``amount``: 调拨金额（CNY），必须 > 0
      - ``direction``: "in"（入金/银行→证券）或 "out"（出金/证券→银行）
      - ``password``: 资金密码（可选）
      - ``bank_no``: 银行编号（可选，R11-B-1）；留空则引擎侧适配器读 ``XT_BANK_NO``
      - ``bank_account``: 银行账号（可选，R11-B-1）；留空则读 ``XT_BANK_ACCOUNT``
      - ``bank_pwd``: 银行资金密码（可选，R11-B-1）；密码类字段，绝不入审计明文

    未提供银行参数且引擎侧 env 也未配置时，本次调拨会 fail-closed 拒绝，并在
    错误信息中给出「银行编号 / 银行账号」填写指引（见 FundsTransferManager）。
    """
    from web_monitor.routers.extras import get_bridge, write_audit_log

    try:
        body = await req.json()
    except Exception as exc:
        raise HTTPException(status_code=422, detail="请求体不能为空或JSON格式无效") from exc
    if body is None:
        raise HTTPException(status_code=422, detail="请求体不能为空")
    # F3 (独立审计 2026-09-15): 非 dict body(如 [1,2,3]) 此前直达 body.get →
    # AttributeError 500; 与 W-3 同型, 入口拦截 → 422。
    if not isinstance(body, dict):
        raise HTTPException(status_code=422, detail="请求体必须是 JSON 对象")

    direction = str(body.get("direction", "")).strip().lower()
    if direction not in {"in", "out"}:
        raise HTTPException(
            status_code=422,
            detail=f"无效的调拨方向: {direction!r}，仅支持 'in'（入金）或 'out'（出金）",
        )

    raw_amount = body.get("amount", 0)
    # bool 是 int 子类, float(True)=1.0 会静默逃逸金额校验 (2026-08-08 巡检收尾)。
    if isinstance(raw_amount, bool):
        raise HTTPException(status_code=422, detail="金额格式无效: 布尔值不是合法金额")
    try:
        amount = float(raw_amount)
    except (TypeError, ValueError, OverflowError) as e:
        raise HTTPException(status_code=422, detail=f"金额格式无效: {e}") from e

    if amount <= 0:
        raise HTTPException(status_code=422, detail=f"金额必须 > 0，收到 {amount}")

    if not math.isfinite(amount):
        raise HTTPException(status_code=422, detail=f"金额必须为有限数值，收到 {amount}")

    password = str(body.get("password", "")).strip()

    # R11-B-1 (2026-09-22) 银证转账银行参数打通：银行编号 / 银行账号 / 银行资金密码
    # （均可选）随请求下传引擎 → Manager → 适配器 —— 此前路由三字段口径把银行参数
    # 挡在门外，界面填了也无效，未配置 env 的客户第一笔入金必然失败且无自救路径。
    # 账号类字段必须是 JSON 字符串：数字形态会丢前导零（6222… 变 6222…），
    # 静默改号 = 转错账户，故非字符串一律 422 而非 str() 强转。
    bank_params: dict[str, str] = {}
    for _bk, _bk_max in (("bank_no", 64), ("bank_account", 64), ("bank_pwd", 128)):
        _bv = body.get(_bk)
        if _bv is None or _bv == "":
            continue
        if not isinstance(_bv, str):
            raise HTTPException(
                status_code=422,
                detail=f"{_bk} 必须为字符串（数字形态会丢账号前导零）",
            )
        _bv = _bv.strip()
        if not _bv:
            continue
        if len(_bv) > _bk_max:
            raise HTTPException(status_code=422, detail=f"{_bk} 长度超过上限 {_bk_max}")
        bank_params[_bk] = _bv

    # F-062: 幂等去重 (校验通过后、转发引擎前)
    client_req_id = str(body.get("client_req_id") or "").strip()
    if client_req_id and (
        len(client_req_id) > 64 or not _re.fullmatch(r"[A-Za-z0-9_\-]+", client_req_id)
    ):
        raise HTTPException(
            status_code=422,
            detail="client_req_id 仅允许 [A-Za-z0-9_-]{1,64}",
        )
    dedup_key = _funds_transfer_check_dedup(user.username, direction, amount, client_req_id)

    bridge = get_bridge()
    if bridge is None:
        _funds_transfer_release_dedup(dedup_key)
        raise HTTPException(status_code=503, detail="IPC bridge not initialized")

    try:
        ack: Any = await bridge.send_command(
            ipc_msgs.CMD_FUNDS_TRANSFER,
            {"amount": amount, "direction": direction, "password": password, **bank_params},
            timeout=COMMAND_TIMEOUT_SEC,
        )
    except TimeoutError:
        # F-A01 修复 (2026-08-16): 超时 = 结果未知 —— 命令已送达引擎、仅 ack 未回,
        # 引擎侧 on_funds_transfer 收到即执行调拨。此前该分支与未送达同路径释放幂等键,
        # 操作员按 503 语义带同一 client_req_id 重试 → 键已不在 → 双重调拨。
        # 现改为: 结果未知时保留键(直至 TTL 过期), 明示先对账; 引擎侧持久幂等移交 G 组。
        raise HTTPException(
            status_code=504,
            detail=(
                "Engine funds_transfer ack 超时: 调拨结果未知, 已保留幂等键防重复提交; "
                "请先核对资金流水确认未成, 再以新的 client_req_id 重试"
            ),
        ) from None
    except Exception as e:
        # 二轮修复 (F-A07 同族): 未送达类异常原文只进服务端日志, 不进响应体。
        _funds_transfer_release_dedup(dedup_key)
        logger.warning("funds_transfer 转发失败(未送达): %s", e)
        raise HTTPException(
            status_code=503,
            detail="Engine funds_transfer 转发失败(未送达), 幂等键已释放可重试",
        ) from e

    write_audit_log(
        "FUNDS_TRANSFER",
        {
            "amount": amount,
            "direction": direction,
            "operator": user.username,
            "client_req_id": client_req_id or None,
            "result": ack.get("success", False) if isinstance(ack, dict) else False,
        },
    )

    if isinstance(ack, dict):
        if not ack.get("success"):
            # G4-3 (执行域审计 2026-09-15): 引擎返回「结果未知」(转账 RPC 超时/
            # 异常, 资金可能已在途) —— 绝不释放幂等键(旧实现一律释放, 操作员
            # 重试即双倍出金), 对齐 F-A01 超时分支的保键语义; 引擎侧另有同额
            # 同向 24h 保护闸。
            if ack.get("uncertain") is True:
                raise HTTPException(
                    status_code=409,
                    detail=(
                        (ack.get("error") or "资金调拨结果未知")
                        + "；幂等键已保留防重复提交，请先与银行/柜台对账确认未成——"
                        "同金额同方向调拨已被引擎侧 24h 保护性拒绝，确认后如需重试请变更金额"
                        "或联系运维解除闸"
                    ),
                )
            _funds_transfer_release_dedup(dedup_key)
            raise HTTPException(status_code=400, detail=ack.get("error") or "资金调拨失败")
        return ack

    return {"success": True, "transfer_id": str(ack)}


@extras_router.get(
    "/api/funds",
    summary="查询账户资金余额（/api/funds/balance 别名）",
    response_model=dict[str, Any],
)
@extras_router.get("/api/funds/balance", summary="查询账户资金余额", response_model=dict[str, Any])
async def funds_balance(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """查询当前账户的资金余额（可用资金 / 总资产 / 冻结资金）。"""
    from web_monitor.routers.extras import get_bridge

    bridge = get_bridge()
    if bridge is None:
        raise HTTPException(status_code=503, detail="IPC bridge not initialized")

    try:
        ack: Any = await bridge.send_command(
            ipc_msgs.CMD_FUNDS_BALANCE, {}, timeout=COMMAND_TIMEOUT_SEC
        )
    except Exception as e:
        raise internal_http(503, "engine_unavailable", e, logger) from e

    if isinstance(ack, dict):
        # G9 修复 (2026-08): Engine 侧 funds manager 未接线时返回
        # {"success": False, "error": ...} —— 旧实现 200 透传, 前端拿不到
        # available_fund 字段显示恒「—」且无任何提示. 改 503 让前端 catch
        # 分支明确降级 (显示"余额不可用"而非假数据).
        if not ack.get("success"):
            raise HTTPException(
                status_code=503, detail=ack.get("error") or "Engine 资金余额查询不可用"
            )
        return ack
    return {"success": True, "raw": str(ack)}


# R11-B-2 / R11-B-3 (2026-09-23): 日期归一为 8 位数字日（``2024-11-25`` 与
# ``20241125`` 同源）；非法返回 ``None`` 由调用方 fail-closed 拒绝。
def _norm_yyyymmdd_web(value: Any) -> str | None:
    digits = "".join(ch for ch in str(value or "") if ch.isdigit())
    return digits if len(digits) == 8 else None


@extras_router.get("/api/funds/history", summary="查询资金调拨历史", response_model=dict[str, Any])
async def funds_history(
    limit: int = 50,
    direction: str | None = None,
    source: str = "local",
    start: str | None = None,
    end: str | None = None,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """查询历史资金调拨记录。

    Query params:
      - ``limit``: 最大返回条数，默认 50（仅 ``source=local``）
      - ``direction``: 过滤方向 ("in" / "out")（仅 ``source=local``）
      - ``source``: ``local``（默认，本地台账：内存 + 用户目录 JSONL 落盘）或
        ``counter``（R11-B-2：柜台侧流水，权威账）
      - ``start`` / ``end``: ``source=counter`` 时的查询区间（``YYYYMMDD`` / ``YYYY-MM-DD``），
        缺省为近 30 个自然日

    返回形状：``{"success": bool, "records": [...], "source": ...}``。``source=local``
    时行为与改造前逐字相同（默认本地，兼容既有前端）。
    """
    from web_monitor.routers.extras import get_bridge

    src = str(source or "local").strip().lower()
    if src not in ("local", "counter"):
        raise HTTPException(status_code=422, detail="source 仅支持 'local' 或 'counter'")

    bridge = get_bridge()
    if bridge is None:
        raise HTTPException(status_code=503, detail="IPC bridge not initialized")

    if src == "counter":
        # R11-B-2 ②：柜台流水（只读）。本地台账只记本终端动作，柜台侧才是权威账。
        end_d = _norm_yyyymmdd_web(end) or now_cn().strftime("%Y%m%d")
        start_d = _norm_yyyymmdd_web(start) or (now_cn() - timedelta(days=30)).strftime("%Y%m%d")
        if start_d > end_d:
            raise HTTPException(status_code=422, detail=f"start({start_d}) 晚于 end({end_d})")
        try:
            ack: Any = await bridge.send_command(
                ipc_msgs.CMD_FUNDS_BANK_STREAM,
                {"start_date": start_d, "end_date": end_d},
                timeout=COMMAND_TIMEOUT_SEC,
            )
        except Exception as e:
            raise internal_http(503, "engine_unavailable", e, logger) from e
        if isinstance(ack, dict):
            records = ack.get("records")
            return {
                "success": bool(ack.get("success")),
                "records": records if isinstance(records, list) else [],
                "error": ack.get("error"),
                "source": "counter",
                "window": {"start": start_d, "end": end_d},
            }
        return {
            "success": False,
            "records": [],
            "error": f"柜台流水返回格式异常（{type(ack).__name__}）",
            "source": "counter",
        }

    payload: dict[str, Any] = {"limit": max(1, min(limit, 1000))}
    if direction:
        payload["direction"] = direction.strip().lower()

    try:
        ack = await bridge.send_command(
            ipc_msgs.CMD_FUNDS_HISTORY, payload, timeout=COMMAND_TIMEOUT_SEC
        )
    except Exception as e:
        raise internal_http(503, "engine_unavailable", e, logger) from e

    if isinstance(ack, dict):
        return ack
    # 退化返回（非 dict ack）：records 为权威字段，transfers 保留供旧消费方兼容。
    return {"success": True, "records": [], "transfers": []}


# response_model=None：本端点直接返回 FileResponse（CSV 二进制流），无 JSON 响应体。
# FastAPI 官方对「处理器直接返回 Response」的声明方式 —— 显式禁止自动推导响应模型。
# 同时补 response_class=FileResponse：仅 response_model=None 时 FastAPI 仍沿用默认
# JSONResponse，OpenAPI 会把该端点错列进 200.content.application/json；显式声明响应类
# 后 200 不再带 JSON content（与「CSV 下载流」事实一致）。
@extras_router.get(
    "/api/funds/settlement/export",
    summary="交割单/对账单导出（admin）",
    response_model=None,
    response_class=FileResponse,
)
async def funds_settlement_export(
    start: str | None = None,
    end: str | None = None,
    data_type: str = _query("deal", alias="type", max_length=32),
    user: User = Depends(require_admin),
) -> Any:
    """R11-B-3 (2026-09-23): 导出交割单 / 对账单（官方 ``export_data`` 封装）。

    Query params:
      - ``start`` / ``end``: 查询区间（``YYYYMMDD`` / ``YYYY-MM-DD``，可缺省）
      - ``type``: 数据类型（默认 ``deal``；仅允许 ``[A-Za-z0-9_]``，防文件名逃逸）

    导出物由引擎侧**固定**写入用户可写状态根 ``<state_root>/exports/settlement/``，
    本端点把生成的文件流式回给管理员浏览器。响应体**不含绝对路径** —— 只经
    ``Content-Disposition`` 给出文件名，且服务前校验解析后的真实路径仍在导出目录内
    （防目录穿越 / 符号链接逃逸）。
    """
    from web_monitor.routers.extras import get_bridge, write_audit_log

    dtype = str(data_type or "").strip() or "deal"
    if not _re.fullmatch(r"[A-Za-z0-9_]{1,32}", dtype):
        raise HTTPException(status_code=422, detail=f"type 非法: {data_type!r}")

    start_d = _norm_yyyymmdd_web(start) if start else None
    end_d = _norm_yyyymmdd_web(end) if end else None
    if (start and start_d is None) or (end and end_d is None):
        raise HTTPException(status_code=422, detail="start/end 须为 8 位日期（YYYYMMDD）")
    if start_d and end_d and start_d > end_d:
        raise HTTPException(status_code=422, detail=f"start({start_d}) 晚于 end({end_d})")

    bridge = get_bridge()
    if bridge is None:
        raise HTTPException(status_code=503, detail="IPC bridge not initialized")

    payload: dict[str, Any] = {"data_type": dtype}
    if start_d:
        payload["start_date"] = start_d
    if end_d:
        payload["end_date"] = end_d

    try:
        # 导出比普通命令慢（柜台侧生成 CSV），给比常规命令更宽的上限。
        ack: Any = await bridge.send_command(
            ipc_msgs.CMD_FUNDS_SETTLEMENT_EXPORT,
            payload,
            timeout=max(COMMAND_TIMEOUT_SEC, 25.0),
        )
    except TimeoutError:
        raise HTTPException(
            status_code=504,
            detail="交割单导出超时（区间过大？请缩小起止日期后重试）",
        ) from None
    except Exception as e:
        raise internal_http(503, "engine_unavailable", e, logger) from e

    if not isinstance(ack, dict) or not ack.get("success"):
        err = ack.get("error") if isinstance(ack, dict) else f"返回格式异常（{type(ack).__name__}）"
        raise HTTPException(status_code=400, detail=str(err or "交割单导出失败"))

    file_name = ack.get("file_name")
    if not file_name:
        files = ack.get("files")
        file_name = Path(str(files[0])).name if isinstance(files, list) and files else None
    if not file_name or Path(str(file_name)).name != str(file_name):
        # 只接受纯文件名 —— 引擎返回带目录形态说明上游被篡改，拒绝服务。
        raise HTTPException(status_code=500, detail="导出结果异常：文件名非法")

    from my_trader_pkg.common.runtime_paths import terminal_state_root

    exports_dir = terminal_state_root() / "exports" / "settlement"
    target = (exports_dir / str(file_name)).resolve()
    try:
        exports_root = exports_dir.resolve()
    except OSError as e:
        raise internal_http(500, "internal_error", e, logger) from e
    if exports_root != target.parent or not target.is_file():
        # 目录穿越 / 文件已被清理 —— 一律 404，不泄露真实路径。
        raise HTTPException(status_code=404, detail="导出文件不存在或不可访问")

    write_audit_log(
        "FUNDS_SETTLEMENT_EXPORT",
        {
            "operator": user.username,
            "data_type": dtype,
            "start": start_d,
            "end": end_d,
            "file_name": str(file_name),
        },
    )
    return FileResponse(target, media_type="text/csv", filename=str(file_name))
