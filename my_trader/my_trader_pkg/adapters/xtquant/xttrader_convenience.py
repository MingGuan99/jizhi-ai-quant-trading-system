"""xttrader 便捷下单/撤单接口（A-5 从 xttrader_client 迁出）."""

# Mixin 挂到 ExecClient：属性在宿主类上，mypy 无法静态看见 —— 见下方类级类型声明.

from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
import math
import re
import time
from collections import OrderedDict
from pathlib import Path
from typing import Any, cast

from my_trader_pkg.adapters.xtquant.xttrader_converter import (
    DEFAULT_MARKET_KIND,
    FINAL_STATES,
    FIX_PRICE,
    # W11-B-6 (2026-09-24): 市价单类型扩展 —— 五型常量在本命名空间 import 绑定,
    # 保持既有 monkeypatch 契约（tests 以
    # ``patch("...xttrader_convenience.MARKET_SH_CONVERT_5_CANCEL", ...)`` 拦截）。
    MARKET_KIND_CONFLICT,
    MARKET_MINE_PRICE_FIRST,
    MARKET_PEER_PRICE_FIRST,
    MARKET_SH_CONVERT_5_CANCEL,
    MARKET_SH_CONVERT_5_LIMIT,
    MARKET_SZ_CONVERT_5_CANCEL,
    MARKET_SZ_FULL_OR_CANCEL,
    MARKET_SZ_INSTBUSI_RESTCANCEL,
    ORDER_CANCEL_SUCCEEDED,
    ORDER_JUNK,
    ORDER_PART_CANCEL,
    ORDER_SUCCEEDED,
    PENDING_STATES,
    STOCK_BUY,
    STOCK_SELL,
    build_xt_strategy_name,
    market_of_xt_code,
    market_price_type_for_xt_code,
    validate_a_share_buy_lot,
    validate_a_share_submit_cap,
)

logger = logging.getLogger(__name__)


def _coerce_int_quantity(quantity: Any) -> tuple[int | None, str | None]:
    """数量收敛为正整数（D6，申报数量契约差集审计 2026-09-28）.

    拒绝 bool / 非有限值 / 带小数 float / 非正数；接受整值 float（200.0）
    与数字字符串（"200"）。旧实现裸 ``int(quantity)`` 会把 200.5 静默截断
    为 200 继续下单（主路径有截断告警，便捷链连告警都没有）—— 意图漂移，
    逐层丢失原始类型证据，改为 fail-closed 拒绝。
    """
    if isinstance(quantity, bool):
        return None, f"非法 quantity: {quantity!r} (bool 不是数量)"
    try:
        qty_f = float(quantity)
    except (TypeError, ValueError, OverflowError):
        return None, f"非法 quantity: {quantity!r}"
    if not math.isfinite(qty_f):
        return None, f"非法 quantity: {quantity!r} (必须为有限数)"
    if qty_f <= 0:
        return None, f"非法 quantity: {qty_f} (必须>0)"
    if qty_f != int(qty_f):
        return None, f"非法 quantity: {quantity!r} (必须为整数股)"
    return int(qty_f), None


# LIVE-B2 (真机坐实 2026-07-26): 非交易时段 order_stock 返回正 oid 假成功
# （柜台实际未入册, query_stock_orders 查无此单）。oid>0 后必须经 RPC 池
# 复查入册可见性；查询允许短暂延迟（柜台登记异步），故有界重试。
# 测试可 monkeypatch 加速；运行期保持保守默认值。
_BOOKED_CONFIRM_ATTEMPTS = 3
_BOOKED_CONFIRM_INTERVAL_SEC = 0.3

# P3-B3 (2026-08-11): 改单撤旧后等待原单终态确认的有界轮询参数.
_MODIFY_TERMINAL_POLLS = 10
_MODIFY_TERMINAL_INTERVAL_SEC = 0.2

# B-3 (2026-08-15): 替换单 coid 长度上限 —— 对齐华鑫 modify_via_cancel_replace
# 的 _MAX_CLIENT_ORDER_ID_LENGTH（柜台 remark 有长度约束，超长会截断破坏
# coid 反查，见 B 组预审 S-1 链条）。
_MAX_CLIENT_ORDER_ID_LENGTH = 64


def _build_modified_client_order_id(original_coid: str, mod_ts_ns: int) -> str:
    """B-3: 撤旧下新的替换单 coid —— ``{原前缀}-MOD-{纳秒时间戳}``，总长 ≤64.

    预算反推口径对齐华鑫 ``_build_modified_client_order_id``：原 coid 过长时
    截断前缀而非让拼接结果超长，保留 ``-MOD-<ts>`` 审计后缀完整性。
    """
    _suffix = f"-MOD-{int(mod_ts_ns)}"
    return f"{original_coid[: _MAX_CLIENT_ORDER_ID_LENGTH - len(_suffix)]}{_suffix}"


# P1-2 修复 (静态审查 2026-07-26): SDK 同步 RPC 无超时 (xttrader.py
# common_op_sync_with_seq 裸 future.result()), 断连时 query_stock_orders 永久
# 挂起 → 1-worker RPC 池被占死。入册确认查询必须 wait_for 有界等待;
# 默认值对齐 schema ``xtquant.recovery_rpc_timeout_sec``, 运行期真值由
# client 实例属性 (ConfigManager 单源) 提供, getattr 兜底兼容测试替身。
_RECOVERY_RPC_TIMEOUT_DEFAULT_SEC = 8.0

# OR-06 (2026-09-06): StockAccount 无 SDK 桩收敛到 xttrader_types 单源。
from .xttrader_types import StockAccount


def _query_pool_for(client: Any) -> Any:
    """XA-G7-02 (适配层审计 20260915): 柜台**查询** RPC 走独立查询池。

    MS-B-07 (2026-09-13) 把对账/查询下沉 ``_xt_query_pool`` 时, 便捷链 4 个查询
    调用点(入册确认/撤单前查单/打新额度/打新列表)未同步 —— 它们与下单/撤单共用
    1-worker ``_xt_rpc_pool``: SDK 半死态下一次挂死的查询(入册确认每单必经,
    最多 3×8s)即占死唯一 worker, 下单/撤单全排队, 直到心跳 miss 重连重建池前
    交易全瘫。鸭子替身(未建查询池)回退下单池, 既有测试语义零变化
    (对齐 reconcile._run_rpc_query 协议)。
    """
    import concurrent.futures as _cf

    from my_trader_pkg.adapters.xtquant.xttrader_query_adapter import (
        _client_attr_or_none,
    )

    pool = _client_attr_or_none(client, "_xt_query_pool")
    if isinstance(pool, _cf.Executor):
        return pool
    return client._xt_rpc_pool


# ── R11-B-2 / R11-B-3 (2026-09-23): 柜台流水 · 交割单导出 支撑 ──────────────
# R11-B-3: data_type 参与导出文件名拼接 —— 白名单化防其逃逸出导出目录。
_SETTLEMENT_DATA_TYPE_RE = re.compile(r"[A-Za-z0-9_]{1,32}")

# 官方 transfer_direction: '1' 银行转证券(入金) / '2' 证券转银行(出金) / '5' 查询。
# 未识别码原样保留（不猜方向 —— 猜错方向比显示原始码更危险）。
_BANK_TRANSFER_DIRECTION_MAP = {"1": "in", "2": "out", "5": "query"}


def _has_xt_trader(client: Any) -> bool:
    """``_xt_trader`` 是否就绪（软探测，禁三参 getattr 裸读私有名 —— 棘轮口径）."""
    from my_trader_pkg.adapters.xtquant.xttrader_query_adapter import (
        _client_attr_or_none,
    )

    return _client_attr_or_none(client, "_xt_trader") is not None


def _norm_yyyymmdd(value: Any) -> str | None:
    """日期归一为 8 位数字日（``2024-11-25`` / ``20241125`` 同源）；非法返回 ``None``."""
    digits = "".join(ch for ch in str(value or "") if ch.isdigit())
    return digits if len(digits) == 8 else None


def _mask_account_tail4(value: Any) -> str:
    """银行账号脱敏：仅保留末 4 位（与 funds_transfer._mask_tail4 同口径）."""
    s = str(value or "")
    return s if len(s) <= 4 else "****" + s[-4:]


def _map_bank_transfer_record(item: Any) -> dict[str, Any] | None:
    """柜台流水单条 → 与本地台账同形的记录（只回传脱敏账号）.

    官方返回的是带属性的对象；对 dict 形态同样兼容（部分 SDK 版本/桩返回 dict）。
    单条 ``success=False`` / 带 ``error_msg`` 的失败项返回 ``None`` 由调用方剔除。
    """

    def _g(name: str) -> Any:
        if isinstance(item, dict):
            return item.get(name)
        return getattr(item, name, None)

    if _g("success") is False or _g("error_msg"):
        return None
    raw_dir = str(_g("transfer_direction") or "").strip()
    try:
        amount_f: float | None = float(_g("balance"))
    except (TypeError, ValueError):
        amount_f = None
    return {
        "transfer_no": str(_g("transfer_no") or ""),
        "date": str(_g("date") or ""),
        "time": str(_g("time") or ""),
        "direction": _BANK_TRANSFER_DIRECTION_MAP.get(raw_dir, raw_dir or "unknown"),
        "amount": amount_f,
        "bank_no": str(_g("bank_no") or ""),
        "bank_name": str(_g("bank_name") or ""),
        "bank_account_masked": _mask_account_tail4(_g("bank_account")),
        "money_type": str(_g("money_type") or ""),
        "remark": str(_g("remark") or ""),
        "source": "counter",
    }


def _settlement_exports_dir() -> Path:
    """交割单导出目录 —— 用户可写状态根 ``<state_root>/exports/settlement/``.

    绝不用安装目录（Program Files 只读）或服务端临时目录（客户拿不走）。
    惰性 import ``runtime_paths`` 以便测试 monkeypatch ``terminal_state_root``。
    """
    from my_trader_pkg.common.runtime_paths import terminal_state_root

    return terminal_state_root() / "exports" / "settlement"


def _write_audit_safe(client: Any, event: str, payload: dict, ok: bool, err: Any) -> None:
    """XA-G7-04: 失败分支留痕不因鸭子替身缺 ``_write_audit`` 二次抛错。"""
    with contextlib.suppress(Exception):
        client._write_audit(event, payload, ok, err)


_JUNK_STATUS_WORDS = frozenset({"REJECTED", "JUNK", "ORDER_JUNK", "废单"})


def _is_junk_order(order: Any) -> bool:
    """废单判定：BigQMT 查询返回状态名串，直连 SDK 返回整数 ORDER_JUNK。"""
    status = getattr(order, "order_status", None)
    return status in (ORDER_JUNK, 57) or (
        isinstance(status, str) and status.strip().upper() in _JUNK_STATUS_WORDS
    )


async def _query_order_booked(client: Any, acc: Any, oid: int) -> bool | None:
    """LIVE-B2: oid>0 后复查柜台入册可见性（过滤非交易时段假成功）.

    三态返回（MS-S0-03，2026-09-13 钱侧审计）:
    - ``True`` ：确认已入册（查到该 oid 且非废单）；
    - ``False``：确认未入册 —— 最近一次查询成功但柜台无此单（闭市假成功
      的权威判死依据）；
    - ``None`` ：结果未知 —— 重试耗尽后最近一次查询仍失败/超时，订单可能
      已入册。调用方**不得**按「未送达柜台」善后，须按结果未知口径
      （登记 uncertain 等，对齐 submit_timeout / stale generation）。
    """
    from my_trader_pkg.adapters.xtquant.bigqmt_rpc.execution_facade import ExecutionFacade

    trader = client._xt_trader
    if isinstance(trader, ExecutionFacade) and trader.is_order_confirmed(
        str(trader._account_id(acc)), oid
    ):
        return True
    # P1-2: 单次查询 RPC 上限 (秒); 超时与异常按「未知」进入下一次重试,
    # 有界返回, 绝不永久阻塞 (SDK 断连时同步 RPC 无人 resolve)。
    # isinstance 数值兜底: 裸 MagicMock 鸭子客户端属性访问返回 Mock 会致
    # wait_for TypeError (已实测), 兜底后按默认上限有界重试。
    # private_getattr 清偿: 跨对象（鸭子 client 可能缺该属性）⇒ hasattr 显式分支,
    # 缺失时默认值与旧 getattr 逐字相同。
    _rpc_timeout = (
        client._RECOVERY_RPC_TIMEOUT_SEC
        if hasattr(client, "_RECOVERY_RPC_TIMEOUT_SEC")
        else _RECOVERY_RPC_TIMEOUT_DEFAULT_SEC
    )
    if not isinstance(_rpc_timeout, (int, float)):
        _rpc_timeout = _RECOVERY_RPC_TIMEOUT_DEFAULT_SEC
    _last_conclusive = False  # 最近一次查询是否成功返回结果列表（无论命中与否）
    for _attempt in range(_BOOKED_CONFIRM_ATTEMPTS):
        try:
            orders = await asyncio.wait_for(
                client._loop.run_in_executor(
                    _query_pool_for(client),
                    functools.partial(client._xt_trader.query_stock_orders, acc),
                ),
                timeout=_rpc_timeout,
            )
            # ``None`` means the SDK could not provide a result; only a real
            # list (including ``[]``) is conclusive for the three-state check.
            if orders is None:
                _last_conclusive = False
                logger.warning(
                    "xtquant 入册确认查询返回 None(重试 %s), 按「未知」继续",
                    _attempt + 1,
                )
            else:
                _last_conclusive = True
            # P2 (独立审计 2026-08-13): 入册确认须排除废单 —— 柜台定性拒单
            # (ORDER_JUNK) 同样出现在 query_stock_orders 结果里, 仅按 order_id
            # 匹配会把「已废单」误确认成「已入册」→ 假成功映射 + 假 success 返回
            # (真实终态靠 JUNK 回调异步纠偏, 但本地不应把它当已入册登记).
            if orders is not None and any(
                str(getattr(o, "order_id", "")) == str(oid) and not _is_junk_order(o)
                for o in orders
            ):
                return True
        except TimeoutError:
            _last_conclusive = False
            logger.warning("xtquant 入册确认查询超时(重试 %s), 按「未知」继续", _attempt + 1)
        except Exception as e:
            _last_conclusive = False
            logger.warning("xtquant 入册确认查询异常(重试 %s): %s", _attempt + 1, e)
        if _attempt + 1 < _BOOKED_CONFIRM_ATTEMPTS:
            await asyncio.sleep(_BOOKED_CONFIRM_INTERVAL_SEC)
    # MS-S0-03: 只有最近一次查询成功返回（未见该单）才是「确认未入册」；
    # 最后仍失败/超时 = 结果未知 → None（不得与「未入册」合流）。
    return False if _last_conclusive else None


async def confirm_booked_or_reject_nt(
    client: Any, acc: Any, oid: int, order: Any, client_order_id: Any
) -> bool:
    """LIVE-B2: NT ``_submit_order`` 路径入册确认；未入册按「未送达柜台」拒单善后.

    善后语义对齐 order_stock 异常路径（BUG-001）：回滚 dedup 登记允许合法
    重试、清在途占位、释放 EPG 预扣、generate_order_rejected + 审计 + metric。
    返回 True = 已入册，调用方继续成功登记；False = 已拒单或结果未知，调用方
    直接 return。结果未知（MS-S0-03）：查询失败按不确定单登记（uncertain），
    不按未入册善后。
    """
    _booked = await _query_order_booked(client, acc, oid)
    if _booked:
        return True
    coid_val = client_order_id.value if client_order_id is not None else ""
    instrument_id_str = str(order.instrument_id)
    # private_getattr 清偿: 跨对象 ⇒ hasattr 显式分支（缺失时同旧默认 None）。
    _inflight = client._inflight_submits if hasattr(client, "_inflight_submits") else None
    if isinstance(_inflight, dict):
        _evt = _inflight.pop(coid_val, None)
        if _evt is not None:
            with contextlib.suppress(Exception):
                _evt.set()
    if _booked is None:
        # MS-S0-03 (2026-09-13 钱侧审计): 入册确认查询失败 = 结果未知 ——
        # 订单可能已入册柜台, **不得**按「未送达柜台」善后（拒单/回滚 dedup/
        # 清恢复台账/释放 EPG 会让策略误判单已死 → 同标的重投重复下单）。
        # 对齐 submit_timeout / stale generation 口径: 保留 dedup 防同 coid
        # 重发、保留恢复台账留待对账重建、登记 uncertain 防同标的重投、
        # 不释放 EPG（敞口可能真实存在）; 权威终态由柜台回调/重连对账兜底。
        with contextlib.suppress(Exception):
            client._register_xtquant_uncertain(
                client_order_id, instrument_id_str, kind="booked_query_unknown"
            )
        client._write_audit(
            "xtquant_submit_order_booked_unknown",
            {
                "coid": coid_val,
                "inst": instrument_id_str,
                "oid": oid,
                "stage": "booked_query_unknown",
            },
            False,
            "入册确认查询失败: 结果未知 (可能已入册), 不按未入册善后",
        )
        logger.critical(
            "xtquant 入册确认查询失败 (结果未知, 订单可能已入册): coid=%s inst=%s oid=%s"
            " — 不拒单/不清台账/不释放预扣, 登记 uncertain 待柜台回调或对账兜底",
            coid_val,
            instrument_id_str,
            oid,
        )
        # R3-3 同口径: 资金安全级事件必须主动运维告警 (对齐 submit_timeout).
        # private_getattr 清偿: 跨对象账户号 ⇒ hasattr 显式分支（缺失时同旧默认 '?'）。
        _client_account_id = client._account_id if hasattr(client, "_account_id") else "?"
        try:
            from my_trader_pkg.adapters.alert_notifier import send_alert

            send_alert(
                title="xtquant 入册确认查询失败 (结果未知)",
                message=(
                    f"账户 {_client_account_id} 订单 coid={coid_val} "
                    f"inst={instrument_id_str} oid={oid} 入册确认查询重试失败: "
                    f"订单可能已入册柜台, 本地未拒单/未清台账, 已登记 uncertain 防同标的"
                    f"重投; 请人工核对柜台委托状态, 终态由柜台回调/对账兜底."
                ),
                level="critical",
                category="xtquant_trader",
            )
        except Exception as _alert_e:
            logger.error(f"xtquant 入册确认未知告警发送失败: {_alert_e}")
        return False
    # private_getattr 清偿: 跨对象 ⇒ hasattr 显式分支（缺失时同旧默认 None）。
    _dedup = client._submitted_coids if hasattr(client, "_submitted_coids") else None
    if coid_val and isinstance(_dedup, OrderedDict):
        _dedup.pop(coid_val, None)
    client._release_epg_on_local_reject(instrument_id_str, client_order_id)
    client.generate_order_rejected(
        strategy_id=order.strategy_id,
        instrument_id=order.instrument_id,
        client_order_id=client_order_id,
        reason="xttrader 柜台未入册 (oid 假成功, 非交易时段?)",
        ts_event=client._clock.timestamp_ns(),
    )
    # C-T-04 (prelive 2026-08-10): 柜台未入册 = 权威拒单，清崩溃恢复持久化记录。
    _upd = getattr(client, "update_persisted_status", None)
    if callable(_upd):
        with contextlib.suppress(Exception):
            _upd(client_order_id, status="REJECTED")
    client._write_audit(
        "xtquant_submit_order_not_booked",
        {"coid": coid_val, "inst": instrument_id_str, "oid": oid, "stage": "not_booked"},
        False,
        "order_stock 假成功: 柜台未入册",
    )
    with contextlib.suppress(Exception):
        from my_trader_pkg.adapters.xtquant.xttrader_client import _inc_metric

        _inc_metric("xttrader_order_submit_total", "error")
    return False


def _check_convenience_uncertain_gate(client: Any, symbol: str, side_norm: str) -> tuple[bool, str]:
    """P2 (独立审计 2026-08-13): 便捷下单与主路径风控口径对齐 —— 同标的
    uncertain 单在册时拒新单 (fail-closed).

    主路径 (_submit_order) 经 ``_check_xtuncertain_gate`` 拒绝与「结果未知」
    订单同标的的新单, 防重复下单/敞口失真; 便捷接口 (Web/IPC 直发) 此前
    绕过该门控。getattr + try/except 兜底兼容测试替身 (与主路径同口径:
    spec 型 MagicMock 返回不可解包视为未阻断).
    """
    # private_getattr 清偿: 跨对象钩子 ⇒ hasattr 显式分支（缺失时同旧默认 None）。
    gate = client._check_xtuncertain_gate if hasattr(client, "_check_xtuncertain_gate") else None
    if not callable(gate):
        return False, ""
    try:
        res = gate(symbol, side_norm, None)
    except Exception as e:
        # DQ-3 (SED 移交缺陷 2026-08-17): 真实门控抛 TypeError/ValueError 时旧实现
        # 当「未阻断」放行（fail-open），与主路径「查询异常 fail-closed 拒新单」
        # 口径相反。现在 gate 调用异常一律 fail-closed；spec 型替身返回不可解包
        # Mock 仍视为无真实门控状态放行（下方 isinstance 检查），测试兼容不变。
        logger.error("xtquant 便捷 uncertain 门控调用异常 (fail-closed 拒新单): %s", e)
        return True, f"uncertain 门控调用异常 (fail-closed): {e}"
    if not isinstance(res, (tuple, list)) or len(res) != 2:
        return False, ""
    blocked, reason = res
    return bool(blocked), str(reason or "")


def _register_convenience_uncertain(
    client: Any, coid: Any, symbol: str, kind: str = "submit_timeout"
) -> None:
    """P2 (独立审计 2026-08-13): 便捷下单 RPC 超时/入册确认未知 = 结果未知 →
    登记 uncertain, 与主路径超时善后对齐 (后续同标的新单被 uncertain 门控拒绝,
    等待柜台权威回报/对账解除)。getattr 兜底兼容测试替身; 失败不阻断热路径.
    """
    # private_getattr 清偿: 跨对象钩子 ⇒ hasattr 显式分支（缺失时同旧默认 None）。
    reg = (
        client._register_xtquant_uncertain
        if hasattr(client, "_register_xtquant_uncertain")
        else None
    )
    if callable(reg):
        with contextlib.suppress(Exception):
            reg(coid, symbol, kind=kind)


class XtQuantConvenienceMixin:
    """挂到 ``XtQuantLiveExecClient`` 的便捷接口 mixin（Web/IPC/风控急停）."""

    # 宿主 client（XtQuantLiveExecClient）接口 —— 本 mixin 仅在混入宿主后使用，
    # 以下声明仅供 mypy 静态检查，实现由宿主提供，不在此重复定义（对齐
    # ``XtQuantRecoveryMixin`` 同款「类级注解声明宿主属性」模式）。
    _account_id: str
    _cache: Any
    # _clock 由 Nautilus 基类 Component 的 Cython getset 描述符提供（实例 __dict__ 无该键），
    # 本 mixin 在宿主 MRO 首位：加类级默认会**遮蔽基类时钟**（实测 shadowed=True，见 PR
    # 「P0 发现与修复」）⇒ 保持纯注解，使用处改 hasattr 显式分支。
    _clock: Any
    _loop: Any
    _order_id_map: dict
    _pending_submit_by_remark: dict
    _replacement_orders: dict[str, Any]
    _xt_rpc_pool: Any
    _xt_trader: Any
    _write_audit: Any
    _is_live_trading_allowed: Any
    _is_trader_ready: Any
    # RPC 有界等待超时: 类级默认 8s, 宿主可按部署覆盖(实例属性优先);
    # 取代散点 getattr(self, ..., DEFAULT) 防御形态(private_getattr 棘轮).
    # 类型写 Any 而非 float（审计 2026-10-18 P1）：鸭子/测试替身可写非数值，
    # 使用处的 isinstance(..., (int, float)) 兜底必须保持**可达**；若标注 float，
    # mypy 判 isinstance 恒真、兜底赋值成 unreachable（L1 增量 mypy 硬门禁红）。
    _RECOVERY_RPC_TIMEOUT_SEC: Any = _RECOVERY_RPC_TIMEOUT_DEFAULT_SEC
    # private_getattr 清偿（2026-10-18 批）：下列宿主属性的类级默认 == 旧
    # ``getattr(self, "_x", 默认)`` 的默认值，收敛为类级声明后使用处直接访问。
    # 生产实例由宿主 ``__init__`` 赋值覆盖（实例属性优先，值不变）；桩/测试残缺
    # 实例读到同一默认 → 逐字等价。**只放不可变默认**（R4：可变容器类级默认会跨
    # 实例共享，``_oid_to_coid``/``_pending_*``/``_inflight_submits`` 等容器站点
    # 改用 hasattr 显式分支，见各站注释）。
    _rpc_generation: int = 0
    # 同 _RECOVERY_RPC_TIMEOUT_SEC：类型 Any 保留鸭子桩非数值兜底可达性（见上）。
    _ORDER_RPC_TIMEOUT_SEC: Any = 10.0
    _cancel_guard_enabled: bool = False
    _circuit_breaker: Any = None
    _live_gate_block_cause: Any
    _check_price_for_convenience_order: Any
    _pre_trade_risk_check: Any
    _resolve_symbol_to_code: Any
    _opposite_price: Any
    _submit_order: Any
    with_data_lock: Any

    async def submit_limit_order(
        self,
        symbol: str,
        side: str,
        quantity: int,
        price: float,
        strategy_id: str = "submit-limit-XT",
        *,
        allow_no_quote: bool = False,
        lot_unit: int | None = None,
        allow_when_halted: bool = False,
        order_kind: str = "limit",
    ) -> dict[str, Any]:
        """单腿限价单 (C-03: 等价 huaxin submit_limit_order 接口).

        与 ``_submit_order`` 不同, 本方法不经 NT Strategy 层 SubmitOrder,
        直接调 ``_xt_trader.order_stock``. 用于 Web/IPC 直发场景.

        BUG-HX-401 (2026-08-17 第三轮审计): strategy_id 缺省 "submit-limit-XT"
        并对齐华鑫 simple_order_api 透传 —— 旧实现不传, SelfTrade guard 同策略
        pending 维度 (target_strategy="") 恒空转.

        G4-2 (执行域审计 2026-09-15): ``allow_no_quote`` —— IPO/新债申购单
        显式豁免 Gate2 缺行情 fail-close（未上市标的无买一卖一行情，申购价=
        发行价不可议价）。仅 ipo_subscription 传入，常规下单禁用。

        M1 (单位契约审计 2026-09-16): ``lot_unit`` —— 申购路径传入官方申购单位
        （``query_ipo_data`` 的 ``minPurchaseNum``），整手校验改按该权威单位做
        倍数校验，不再按代码前缀猜（申购码族不在交易代码段内，官方样例
        ``754810.SH`` 沪发债 =10 张、``301208.SZ`` 深新股 =500 与股票同码）。
        仅 ipo_subscription 传入，常规下单禁用。

        BS-S10（业务状态专项 20260928）: ``allow_when_halted`` —— 急停豁免仅限
        **风险缩减**的应急平仓链（Web 一键全平编排的阶段 3）。急停的本义是
        拦新风险，不是拦离场；旧实现阶段 1 置 halt 后阶段 3 的平仓单被自己
        拦截，一键全平在首要发行通道永远平不掉仓。豁免须显式传入并审计留痕。

        D4 (申报数量契约差集审计 2026-09-28): ``order_kind`` —— 单笔申报
        上限按真实申报类型取档（默认 "limit" = 竞价限价 ≤100,000 科创）；
        盘后收盘定价链路（after_hours_trading）传 "after_hours"（≤1,000,000），
        不得拿竞价限价上限冒用。
        """
        # B-3 (audit 2026-06-21): 急停常驻拦截 —— 便捷接口与 _submit_order 对齐.
        # emergency_stop / 日亏·回撤熔断触发后, 所有新单一律 fail-closed 拒绝
        # (在 Gate 0 之前的纵深防御, 与 _submit_order:1636-1657 对齐).
        # BS-S10: allow_when_halted=True 的应急平仓单豁免本闸（risk-reducing）.
        from my_trader_pkg.risk.trading_halt import is_trading_halted

        # T-4: 便捷接口审计 attempt（与 _submit_order M-10 对齐）
        self._write_audit(
            "xtquant_submit_limit_order_attempt",
            {"symbol": symbol, "side": side, "qty": quantity, "price": price},
            True,
        )
        _halted, _halt_reason = is_trading_halted()
        if _halted and not allow_when_halted:
            logger.warning(
                "[B-3] xtquant 便捷限价单被急停拦截: symbol=%s reason=%s",
                symbol,
                _halt_reason,
            )
            err = f"交易已急停(emergency_stop): {_halt_reason}"
            self._write_audit(
                "xtquant_submit_limit_order_rejected",
                {"symbol": symbol, "stage": "halt"},
                False,
                err,
            )
            return {"success": False, "error": err}
        if _halted and allow_when_halted:
            # BS-S10: 应急平仓豁免必须可观测（谁在急停态下发了单）。
            logger.warning(
                "[B-3][BS-S10] xtquant 便捷限价单急停豁免（应急平仓链）: "
                "symbol=%s side=%s halt_reason=%s",
                symbol,
                side,
                _halt_reason,
            )
            self._write_audit(
                "xtquant_submit_limit_order_halt_exempt",
                {"symbol": symbol, "side": side, "reason": _halt_reason},
                True,
                "应急平仓链急停豁免 (BS-S10)",
            )

        if not self._is_live_trading_allowed():
            # audit I-1: 拒因经单源 verdict 短语区分 flag 拒/白名单拒
            err = f"dry-run: 真实下单已禁用(安全门控) — {self._live_gate_block_cause()}"
            self._write_audit(
                "xtquant_submit_limit_order_rejected",
                {"symbol": symbol, "stage": "dry_run"},
                False,
                err,
            )
            return {"success": False, "error": err}
        if not self._is_trader_ready():
            err = "xttrader 未连接"
            self._write_audit(
                "xtquant_submit_limit_order_rejected",
                {"symbol": symbol, "stage": "not_ready"},
                False,
                err,
            )
            return {"success": False, "error": err}

        side_norm = (side or "").upper().strip()
        if side_norm not in ("BUY", "SELL"):
            return {"success": False, "error": f"非法 side: {side!r} (应为 BUY/SELL)"}
        # D6（2026-09-28）：拒 bool/小数/非有限，不再裸 int() 静默截断。
        qty_int, qty_err = _coerce_int_quantity(quantity)
        if qty_int is None:
            return {"success": False, "error": qty_err}
        # XT-09 (2026-08-16): 买入整手校验 —— 与主路径同口径的共享唯一实现
        # （converter.validate_a_share_buy_lot），防非整手买单烧柜台 RPC。
        # M1 (2026-09-16): 申购路径传 lot_unit → 按官方申购单位校验（见该函数）。
        if side_norm == "BUY":
            _lot_ok, _lot_reason = validate_a_share_buy_lot(symbol, qty_int, lot_unit=lot_unit)
            if not _lot_ok:
                self._write_audit(
                    "xtquant_submit_limit_order_rejected",
                    {"symbol": symbol, "stage": "qty_lot_size"},
                    False,
                    _lot_reason,
                )
                return {"success": False, "error": _lot_reason}
        # D4（2026-09-28）：单笔申报上限（BUY/SELL 双向；盘后链路传
        # order_kind="after_hours" 取 1,000,000 档）。
        _cap_ok, _cap_reason = validate_a_share_submit_cap(symbol, qty_int, order_kind)
        if not _cap_ok:
            self._write_audit(
                "xtquant_submit_limit_order_rejected",
                {"symbol": symbol, "stage": "qty_max_submit"},
                False,
                _cap_reason,
            )
            return {"success": False, "error": _cap_reason}
        try:
            px = float(price)
        except (TypeError, ValueError):
            return {"success": False, "error": f"非法 price: {price!r}"}
        if px <= 0:
            return {"success": False, "error": f"非法 price: {px} (限价单 price 必须>0)"}

        # N-7 修复 (audit 2026-05-29): 便捷下单接口(AlgoExecutor 子单 / Web / IPC
        # 直发)必须经 _pre_trade_risk_check 全套风控, 对齐华鑫 submit_basic_order
        # (simple_order_api.py:146); 否则 fat_finger / 价格涨跌停 / DLG / EPG /
        # NEG / Compliance 在便捷接口路径全部绕过(xtquant 相对华鑫的回归).
        # BUG-T2 修复: 便捷接口补充 Gate 2 价格涨跌停校验（_validate_order_price 的纯函数版本）
        _price_ok, _price_reason = self._check_price_for_convenience_order(
            symbol, px, side_norm, "LIMIT", allow_no_quote=allow_no_quote
        )
        if not _price_ok:
            self._write_audit(
                "xtquant_submit_limit_order_rejected",
                {"symbol": symbol, "stage": "price_check"},
                False,
                _price_reason,
            )
            return {"success": False, "error": _price_reason}
        _passed, _reason = self._pre_trade_risk_check(
            instrument_id_str=symbol,
            side=side_norm,
            qty_int=qty_int,
            limit_price=px,
            order_type_str="LIMIT",
            # BUG-HX-401 (2026-08-17): strategy_id 透传 (SelfTrade 同策略 pending 维度).
            strategy_id=strategy_id,
            # 便捷接口无 NT order + 占位 coid 无 NT 生命周期配对 release → check-only
            # 不预扣, 避免占位 coid 碰撞/泄漏 (audit miniqmt round2 follow-up, 2026-05-29;
            # R3-T8 修正注释 2026-07-25: NT 标准路径已有完整 EPG release 接线, 便捷
            # 接口 check-only 的真实理由是占位 coid 无法配对 release).
            reserve_position=False,
        )
        if not _passed:
            logger.warning(
                "xtquant submit_limit_order 风控拦截: %s %s %s @ %s — %s",
                symbol,
                side_norm,
                qty_int,
                px,
                _reason,
            )
            err = f"风控拦截: {_reason}"
            self._write_audit(
                "xtquant_submit_limit_order_rejected",
                {"symbol": symbol, "stage": "risk"},
                False,
                err,
            )
            return {"success": False, "error": err}

        # P2 (独立审计 2026-08-13): uncertain 同标的门控 (对齐主路径 B5 ④) ——
        # 同标的存「结果未知」订单时拒新单, 防便捷路径绕过主路径的 fail-closed.
        _u_blocked, _u_reason = _check_convenience_uncertain_gate(self, symbol, side_norm)
        if _u_blocked:
            err = f"风控拦截: {_u_reason}"
            self._write_audit(
                "xtquant_submit_limit_order_rejected",
                {"symbol": symbol, "stage": "uncertain_gate"},
                False,
                err,
            )
            return {"success": False, "error": err}

        code = self._resolve_symbol_to_code(symbol)
        xt_side = STOCK_BUY if side_norm == "BUY" else STOCK_SELL
        acc = StockAccount(self._account_id, "STOCK")
        # T-2 Phase 0: 占位 coid 提前生成并预登记，order_remark 用其 .value
        import uuid as _uuid

        from nautilus_trader.model import ClientOrderId

        _placeholder_coid = ClientOrderId(f"XTCONV-{_uuid.uuid4().hex[:12]}")
        self._pending_submit_by_remark[_placeholder_coid.value] = _placeholder_coid
        # ND-1 修复 (audit round4): 代际快照 —— 与 _submit_order R3-T5 守卫对齐,
        # RPC 在途期间断连/重连升代清表后, 丢弃陈旧登记（见下方 stale 分支）.
        _gen = self._rpc_generation
        try:
            # T-2 Phase 1+2: 便捷限价单 order_stock 走专用 RPC 池
            # P1-2 对齐: 主下单路径 (_submit_order / xttrader_submit.py) 与撤单
            # 路径 (xttrader_orders.py) 均已 wait_for 有界等待 (_ORDER_RPC_TIMEOUT_SEC),
            # 便捷下单此前漏加 —— SDK 同步 RPC 无超时, 断连/卡死时裸
            # run_in_executor 会永久占死 1-worker RPC 池 (后续下单/撤单全排队)
            # 并永久挂起本协程。isinstance 数值兜底对齐 xttrader_submit.py:507。
            _order_rpc_timeout = self._ORDER_RPC_TIMEOUT_SEC
            if not isinstance(_order_rpc_timeout, (int, float)):
                _order_rpc_timeout = 10.0
            oid = await asyncio.wait_for(
                self._loop.run_in_executor(
                    self._xt_rpc_pool,
                    functools.partial(
                        self._xt_trader.order_stock,
                        acc,
                        code,
                        xt_side,
                        qty_int,
                        FIX_PRICE,
                        px,
                        build_xt_strategy_name("mixin.submit_limit_order"),
                        _placeholder_coid.value,
                    ),
                ),
                timeout=_order_rpc_timeout,
            )
        except TimeoutError:
            # P1-2: 下单 RPC 超时 = 「结果未知」—— 结果未知 ≠ 失败, 绝不可按
            # 下方通用异常善后误判为「未送达柜台」; 也 ≠ 成功, 不登记假映射。
            # 便捷接口返回错误让调用方感知, 订单终态由柜台回调 / 重连对账兜底,
            # 与主路径超时语义 (xttrader_submit.py:535) 对齐。
            # P2 (独立审计 2026-08-13): 同时登记 uncertain (对齐主路径
            # _register_xtquant_uncertain), 让同标的后继新单被门控拒绝.
            _register_convenience_uncertain(self, _placeholder_coid, symbol)
            logger.critical(
                "xtquant submit_limit_order order_stock RPC 超时 (结果未知, 可能已入册): "
                "symbol=%s qty=%s px=%s",
                symbol,
                qty_int,
                px,
            )
            err = f"order_stock RPC 超时 (> {_order_rpc_timeout}s, 结果未知, 可能已入册)"
            self._write_audit(
                "xtquant_submit_limit_order_rejected",
                {"symbol": symbol, "stage": "order_stock_timeout"},
                False,
                err,
            )
            # G2-2 (执行域审计 2026-09-15): 结构化 uncertain 标志 —— 让 overnight
            # 等上层调用方区分「结果未知」与「确定被拒」, 前者须保持 SUBMITTING
            # 对账态而非标 ERROR 误导重新下单。
            return {"success": False, "error": err, "uncertain": True}
        except Exception as e:
            logger.warning("xtquant submit_limit_order order_stock 异常: %s", e)
            _register_convenience_uncertain(self, _placeholder_coid, symbol)
            err = f"order_stock 异常: {e}"
            self._write_audit(
                "xtquant_submit_limit_order_rejected",
                {"symbol": symbol, "stage": "order_stock_exception"},
                False,
                err,
            )
            # G2-2: 异常发生在 RPC 派发处, 订单是否送达柜台不可判定 —— 按结果未知善后。
            return {"success": False, "error": err, "uncertain": True}
        finally:
            self._pending_submit_by_remark.pop(_placeholder_coid.value, None)
        if oid is None or oid < 0:
            err = f"order_stock 返回 {oid}"
            self._write_audit(
                "xtquant_submit_limit_order_rejected",
                {"symbol": symbol, "stage": "neg_oid", "oid": oid},
                False,
                err,
            )
            return {"success": False, "error": err}
        # ND-1 修复 (audit round4): 代际守卫 —— 与 _submit_order R3-T5 对齐.
        # RPC 在途期间断连/重连已升代清表 → 丢弃陈旧登记; 订单可能已到旧柜台,
        # 仍返回 success, 权威映射由重连恢复的柜台查询重建.
        if self._rpc_generation != _gen:
            logger.warning(
                "xtquant 便捷限价单 RPC 返回时代际已变更 (断连/重连), 丢弃陈旧登记: coid=%s oid=%s",
                _placeholder_coid.value,
                oid,
            )
            self._write_audit(
                "xtquant_submit_limit_order_stale_generation",
                {
                    "symbol": symbol,
                    "oid": oid,
                    "client_order_id": _placeholder_coid.value,
                },
                False,
                "stale generation, registration dropped",
            )
            return {
                "success": True,
                "order_id": oid,
                "client_order_id": _placeholder_coid.value,
                "symbol": symbol,
                "side": side_norm,
                "qty": qty_int,
                "price": px,
            }
        # LIVE-B2: oid>0 ≠ 已入册（闭市假成功）—— 未入册按「未送达柜台」拒绝登记;
        # MS-S0-03: 查询失败(结果未知) 不得按未入册误报 —— 登记 uncertain 防同标的重投。
        _booked = await _query_order_booked(self, acc, oid)
        if _booked is None:
            _register_convenience_uncertain(
                self, _placeholder_coid, symbol, kind="booked_query_unknown"
            )
            logger.critical(
                "xtquant submit_limit_order 入册确认查询失败 (结果未知, 可能已入册): "
                "symbol=%s oid=%s",
                symbol,
                oid,
            )
            err = f"入册确认查询失败 (结果未知, 可能已入册, oid={oid})"
            self._write_audit(
                "xtquant_submit_limit_order_booked_unknown",
                {"symbol": symbol, "oid": oid, "stage": "booked_query_unknown"},
                False,
                err,
            )
            # G2-2 (执行域审计 2026-09-15): 结构化 uncertain 标志, 语义同超时分支。
            return {"success": False, "error": err, "uncertain": True}
        if not _booked:
            err = "xttrader 柜台未入册（oid 假成功, 非交易时段?）"
            self._write_audit(
                "xtquant_submit_limit_order_not_booked",
                {"symbol": symbol, "oid": oid, "stage": "not_booked"},
                False,
                err,
            )
            # XT-13 (2026-08-16): 便捷链核心风险场景补 metric（监控面板可见）
            with contextlib.suppress(Exception):
                from my_trader_pkg.adapters.xtquant.xttrader_client import _inc_metric

                _inc_metric("xttrader_order_submit_total", "not_booked")
            return {"success": False, "error": err}
        # BUG-T4 修复: 登记占位映射，支持后续撤单和回调 coid 还原
        self._order_id_map[_placeholder_coid] = oid
        # private_getattr 清偿: 容器属性不加类级可变默认（R4 跨实例共享）⇒ hasattr 显式分支,
        # 缺失时与旧 getattr 默认 None 逐字等价.
        _omap = self._oid_to_coid if hasattr(self, "_oid_to_coid") else None
        if isinstance(_omap, dict):
            _omap[str(oid)] = _placeholder_coid
        # T-1: 返回 client_order_id，供 AlgoExecutor 注册子单（对齐华鑫 simple_order_api）
        self._write_audit(
            "xtquant_submit_limit_order_success",
            {
                "symbol": symbol,
                "oid": oid,
                "client_order_id": _placeholder_coid.value,
                "qty": qty_int,
                "price": px,
            },
            True,
        )
        # P2-17 (2026-08-11, T17 闭环): 便捷限价单成功入册 → algo 在途节流计数 +1
        # （终态回调经 _release_algo_pending 减 1）; callable 守卫兼容鸭子客户端.
        _reg_algo = self._register_algo_pending if hasattr(self, "_register_algo_pending") else None
        if callable(_reg_algo):
            _reg_algo(str(symbol), side_norm, _placeholder_coid.value)
        return {
            "success": True,
            "order_id": oid,
            "client_order_id": _placeholder_coid.value,
            "symbol": symbol,
            "side": side_norm,
            "qty": qty_int,
            "price": px,
        }

    def _register_algo_pending(self, symbol: str, side: str, coid_value: str) -> None:
        """P2-17 (2026-08-11): algo 在途计数登记（供 run_hft_engine 切片节流）."""
        _pc = self._pending_count_by_key if hasattr(self, "_pending_count_by_key") else None
        _algo = self._pending_algo_by_coid if hasattr(self, "_pending_algo_by_coid") else None
        if not isinstance(_pc, dict) or not isinstance(_algo, dict):
            return
        _key = (str(symbol), "submit-limit-HX", str(side).upper().strip())
        with self.with_data_lock():
            # 锁纪律 P3 (锁分析报告 2026-08-15, N-3): _pending_algo_by_coid 由
            # 下单线程写、SDK 回调线程读+删，与 _pending_count_by_key 一并纳入
            # _state_lock 覆盖，消除锁外读写窗口。
            _pc[_key] = _pc.get(_key, 0) + 1
            _algo[str(coid_value)] = (str(symbol), str(side).upper().strip())

    async def submit_market_order(
        self,
        symbol: str,
        side: str,
        quantity: int,
        strategy_id: str = "submit-market-XT",
        market_kind: str | None = None,
    ) -> dict[str, Any]:
        """单腿市价单 (C-03: 等价 huaxin submit_market_order 接口).

        SH/SZ 各自的"五档即时成交剩余撤销"市价单类型由 symbol 后缀推断.
        BUG-HX-401 (2026-08-17): strategy_id 缺省 "submit-market-XT" 透传
        (SelfTrade 同策略 pending 维度).
        **W11-B-6 (2026-09-24)**: ``market_kind`` 缺省 ``None`` = 保持
        「五档即时成交剩余撤销」（扩展前行为逐字不变）；显式传
        ``PEER_FIRST`` / ``MINE_FIRST`` / ``CONVERT_5_LIMIT``（沪）/
        ``INSTBUSI_RESTCANCEL`` / ``FULL_OR_CANCEL``（深）时按该类型下单，
        该市场无此类型则 fail-close（不静默降级）。kind 取值常量见
        ``xttrader_converter.MARKET_KIND_*``。

        **申购不经此入口**（M1, 2026-09-17）: 新股/新债申购一律走
        ``submit_limit_order``（价格=发行价, ``_SUBSCRIBE_PRICE_TYPE="LIMIT"``）
        并带 ``lot_unit=官方 minPurchaseNum``。本方法**未接** ``lot_unit`` ——
        若将来新增市价申购路径, 会回落代码前缀规则, 申购码族（沪发债 754xxx /
        科创 787xxx）将被误拒。届时须同步补该参数。
        """
        # T-4: 便捷市价单审计 attempt
        self._write_audit(
            "xtquant_submit_market_order_attempt",
            {"symbol": symbol, "side": side, "qty": quantity},
            True,
        )
        # B-3 (audit 2026-06-21): 急停常驻拦截 —— 便捷接口与 _submit_order 对齐.
        from my_trader_pkg.risk.trading_halt import is_trading_halted

        _halted, _halt_reason = is_trading_halted()
        if _halted:
            logger.warning(
                "[B-3] xtquant 便捷市价单被急停拦截: symbol=%s reason=%s",
                symbol,
                _halt_reason,
            )
            err = f"交易已急停(emergency_stop): {_halt_reason}"
            self._write_audit(
                "xtquant_submit_market_order_rejected",
                {"symbol": symbol, "stage": "halt"},
                False,
                err,
            )
            return {"success": False, "error": err}

        if not self._is_live_trading_allowed():
            # audit I-1: 拒因经单源 verdict 短语区分 flag 拒/白名单拒
            err = f"dry-run: 真实下单已禁用(安全门控) — {self._live_gate_block_cause()}"
            self._write_audit(
                "xtquant_submit_market_order_rejected",
                {"symbol": symbol, "stage": "dry_run"},
                False,
                err,
            )
            return {"success": False, "error": err}
        if not self._is_trader_ready():
            err = "xttrader 未连接"
            self._write_audit(
                "xtquant_submit_market_order_rejected",
                {"symbol": symbol, "stage": "not_ready"},
                False,
                err,
            )
            return {"success": False, "error": err}

        side_norm = (side or "").upper().strip()
        if side_norm not in ("BUY", "SELL"):
            return {"success": False, "error": f"非法 side: {side!r}"}
        # D6（2026-09-28）：拒 bool/小数/非有限，不再裸 int() 静默截断。
        qty_int, qty_err = _coerce_int_quantity(quantity)
        if qty_int is None:
            return {"success": False, "error": qty_err}
        # XT-09 (2026-08-16): 市价入口同口径整手校验（见限价入口注释）
        if side_norm == "BUY":
            _lot_ok, _lot_reason = validate_a_share_buy_lot(symbol, qty_int)
            if not _lot_ok:
                self._write_audit(
                    "xtquant_submit_market_order_rejected",
                    {"symbol": symbol, "stage": "qty_lot_size"},
                    False,
                    _lot_reason,
                )
                return {"success": False, "error": _lot_reason}
        # D4（2026-09-28）：市价单笔申报上限（科创 ≤50,000，BUY/SELL 双向）。
        _cap_ok, _cap_reason = validate_a_share_submit_cap(symbol, qty_int, "market")
        if not _cap_ok:
            self._write_audit(
                "xtquant_submit_market_order_rejected",
                {"symbol": symbol, "stage": "qty_max_submit"},
                False,
                _cap_reason,
            )
            return {"success": False, "error": _cap_reason}

        # N-7 修复: 市价单同样经全套风控 (limit_price=0 → ctx price=None, 价格
        # guard 用对手价校验, 对齐 _submit_order 市价单路径).
        # BUG-T2 修复: 便捷接口补充 Gate 2 价格涨跌停校验
        _price_ok, _price_reason = self._check_price_for_convenience_order(
            symbol, 0.0, side_norm, "MARKET"
        )
        if not _price_ok:
            # R3-T7 修复 (audit round3): 市价单 Gate2 价格拒绝补 reject 审计,
            # 与限价单 submit_limit_order 同分支对齐 (M-10 关键路径必须留痕).
            self._write_audit(
                "xtquant_submit_market_order_rejected",
                {"symbol": symbol, "stage": "price_check"},
                False,
                _price_reason,
            )
            return {"success": False, "error": _price_reason}
        _passed, _reason = self._pre_trade_risk_check(
            instrument_id_str=symbol,
            side=side_norm,
            qty_int=qty_int,
            limit_price=0.0,
            order_type_str="MARKET",
            # BUG-HX-401 (2026-08-17): strategy_id 透传 (SelfTrade 同策略 pending 维度).
            strategy_id=strategy_id,
            # 便捷接口 check-only 不预扣 (同 submit_limit_order, audit round2 follow-up).
            reserve_position=False,
        )
        if not _passed:
            logger.warning(
                "xtquant submit_market_order 风控拦截: %s %s %s — %s",
                symbol,
                side_norm,
                qty_int,
                _reason,
            )
            err = f"风控拦截: {_reason}"
            # DQ-8 (SED 移交缺陷 2026-08-17): 风控拦截补 reject 审计 —— 限价入口同
            # 分支已有留痕, 市价入口此前只 logger.warning（M-10 关键路径必须留痕）。
            self._write_audit(
                "xtquant_submit_market_order_rejected",
                {"symbol": symbol, "stage": "risk"},
                False,
                err,
            )
            return {"success": False, "error": err}

        # P2 (独立审计 2026-08-13): uncertain 同标的门控 (对齐主路径 B5 ④ 与
        # 便捷限价单同口径) —— 同标的存「结果未知」订单时拒新单.
        _u_blocked, _u_reason = _check_convenience_uncertain_gate(self, symbol, side_norm)
        if _u_blocked:
            err = f"风控拦截: {_u_reason}"
            self._write_audit(
                "xtquant_submit_market_order_rejected",
                {"symbol": symbol, "stage": "uncertain_gate"},
                False,
                err,
            )
            return {"success": False, "error": err}

        code = self._resolve_symbol_to_code(symbol)
        # T-5: 仅 SH/SZ 映射五档市价；.BJ 等显式 fail-close（勿 else→SZ）。
        if market_of_xt_code(code) is None:
            return {
                "success": False,
                "error": f"北交所/未知交易所市价单不支持 (code={code})，请改限价单",
            }
        # W11-B-6 (2026-09-24): market_kind 透传 —— 缺省 None 时 kind 取
        # DEFAULT_MARKET_KIND 且不构造扩展表 ⇒ 走 sh/sz 旧路径（扩展前行为逐字
        # 不变）；显式指定时按 (市场, kind) 解析，该市场无此类型返回 None →
        # 本地 fail-close（静默降级会给出与意图不同的撮合方式）。
        # W11-B-6 复审修订 (2026-09-24): 本方法契约是「恒返回 dict、不抛异常」
        # （调用方多为 UI / Agent 链路，异常会穿透成 500）。入参非字符串
        # （int/bool/float/list 等误传）必须先本地定性拒单，不得让
        # ``.strip()`` 抛 AttributeError —— 故显式类型校验而非直接链式调用。
        # mypy 只按注解 ``str | None`` 判定本分支永假（unreachable），但防御面是为
        # **运行期误传**而设（注解挡不住 Python 动态调用）。⇒ 不写行内的未可达抑制注释
        # （那会被棘轮 `python_type_ignore`（per_file=locked）记成债务），改为**经
        # object 局部量做判定**：mypy 无法对 `object` 变量收窄成字面量，分支即可达；
        # 运行期语义与原写法逐字等价（判的还是同一个值，只是多一次本地绑定）。
        # ⚠ 本注释刻意不写出「井号+type: ignore」的字面形态（棘轮的 type-ignore 正则会照数）。
        _market_kind_raw: object = market_kind
        if _market_kind_raw is not None and not isinstance(_market_kind_raw, str):
            return {
                "success": False,
                "error": (
                    f"market_kind 必须是字符串或 None，收到 {type(_market_kind_raw).__name__}"
                    f"（值={_market_kind_raw!r}）"
                ),
            }
        # W11-B-6 复审修订 (2026-09-24): 便捷链不消费 ``Order.tags``，正常不会
        # 收到 ``__conflict__``；但作为对外 API 应语义闭合 —— 若调用方把
        # ``extract_market_kind`` 的结果直接喂进来，必须给出「冲突」文案而非
        # 误导性的「该类型不支持」。
        # ⚠ G3 合并后独立审计 (2026-09-29) 修复：哨兵 ``MARKET_KIND_CONFLICT`` 是
        # **小写**标记（``extract_market_kind`` 原样返回 ``"__conflict__"``），必须
        # 在 ``.upper()`` 归一化**之前**判定 —— 原写法先归一化 ⇒
        # ``"__CONFLICT__" != "__conflict__"`` 恒假，本分支出生即死；且哨兵值会被
        # 当类型名回显给调用方（``市价类型 __CONFLICT__ 在当前市场不支持``）。
        _market_kind_text = (market_kind or DEFAULT_MARKET_KIND).strip()
        if _market_kind_text == MARKET_KIND_CONFLICT:
            return {
                "success": False,
                "error": (
                    "market_kind 标记冲突（同一订单多个 market_kind tag），"
                    "无法判定撮合方式，请只保留一条"
                ),
            }
        _market_kind = _market_kind_text.upper()
        price_type = market_price_type_for_xt_code(
            code,
            sh=MARKET_SH_CONVERT_5_CANCEL,
            sz=MARKET_SZ_CONVERT_5_CANCEL,
            kind=_market_kind,
            extended=(
                {
                    "MARKET_SH_CONVERT_5_LIMIT": MARKET_SH_CONVERT_5_LIMIT,
                    "MARKET_PEER_PRICE_FIRST": MARKET_PEER_PRICE_FIRST,
                    "MARKET_MINE_PRICE_FIRST": MARKET_MINE_PRICE_FIRST,
                    "MARKET_SZ_INSTBUSI_RESTCANCEL": MARKET_SZ_INSTBUSI_RESTCANCEL,
                    "MARKET_SZ_FULL_OR_CANCEL": MARKET_SZ_FULL_OR_CANCEL,
                }
                if market_kind
                else None
            ),
        )
        if price_type is None:
            return {
                "success": False,
                "error": (
                    f"市价类型 {_market_kind} 在当前市场不支持 (code={code})，"
                    f"请改限价单或改用默认市价类型"
                ),
            }
        # BUG-T1 修复: price_type <= 0 说明 SDK 缺少市价类型常量(fallback=-1)
        if price_type <= 0:
            return {
                "success": False,
                "error": f"市价单价格类型常量缺失 (price_type={price_type})，拒绝下单",
            }
        if market_kind:
            # W11-B-6 可观测性：显式指定类型才留痕（默认路径不新增 I/O）。
            self._write_audit(
                "xtquant_market_kind_resolved",
                {"symbol": symbol, "market_kind": _market_kind, "price_type": price_type},
                True,
            )
        xt_side = STOCK_BUY if side_norm == "BUY" else STOCK_SELL

        acc = StockAccount(self._account_id, "STOCK")
        # T-2 Phase 0: 占位 coid 提前生成并预登记，order_remark 用其 .value
        import uuid as _uuid

        from nautilus_trader.model import ClientOrderId

        _placeholder_coid = ClientOrderId(f"XTCONV-{_uuid.uuid4().hex[:12]}")
        self._pending_submit_by_remark[_placeholder_coid.value] = _placeholder_coid
        # ND-1 修复 (audit round4): 代际快照 —— 与限价单/主路径 R3-T5 守卫对齐.
        _gen = self._rpc_generation
        try:
            # T-2 Phase 1+2: 便捷市价单 order_stock 走专用 RPC 池
            # P1-2 对齐: 与限价单同款 wait_for 有界等待 (_ORDER_RPC_TIMEOUT_SEC),
            # 防 SDK 卡死时永久占死 1-worker RPC 池并永久挂起本协程。
            _order_rpc_timeout = self._ORDER_RPC_TIMEOUT_SEC
            if not isinstance(_order_rpc_timeout, (int, float)):
                _order_rpc_timeout = 10.0
            oid = await asyncio.wait_for(
                self._loop.run_in_executor(
                    self._xt_rpc_pool,
                    functools.partial(
                        self._xt_trader.order_stock,
                        acc,
                        code,
                        xt_side,
                        qty_int,
                        price_type,
                        0.0,  # 市价单 price 不校验
                        build_xt_strategy_name("mixin.submit_market_order"),
                        _placeholder_coid.value,
                    ),
                ),
                timeout=_order_rpc_timeout,
            )
        except TimeoutError:
            # P1-2: 下单 RPC 超时 = 「结果未知」(可能已入册), 与限价单同语义。
            # P2 (独立审计 2026-08-13): 登记 uncertain (对齐主路径超时善后).
            _register_convenience_uncertain(self, _placeholder_coid, symbol)
            logger.critical(
                "xtquant submit_market_order order_stock RPC 超时 (结果未知, 可能已入册): "
                "symbol=%s qty=%s",
                symbol,
                qty_int,
            )
            err = f"order_stock RPC 超时 (> {_order_rpc_timeout}s, 结果未知, 可能已入册)"
            self._write_audit(
                "xtquant_submit_market_order_rejected",
                {"symbol": symbol, "stage": "order_stock_timeout"},
                False,
                err,
            )
            return {"success": False, "error": err, "uncertain": True}
        except Exception as e:
            logger.warning("xtquant submit_market_order order_stock 异常: %s", e)
            _register_convenience_uncertain(self, _placeholder_coid, symbol)
            # R3-T7 修复 (audit round3): 异常分支补 reject 审计 (与限价单 submit_limit_order 异常分支对齐).
            err = f"order_stock 异常: {e}"
            self._write_audit(
                "xtquant_submit_market_order_rejected",
                {"symbol": symbol, "stage": "order_stock_exception"},
                False,
                err,
            )
            return {"success": False, "error": err, "uncertain": True}
        finally:
            self._pending_submit_by_remark.pop(_placeholder_coid.value, None)
        if oid is None or oid < 0:
            # R3-T7 修复 (audit round3): oid<0 分支补 reject 审计 (与限价单 :193-201 对齐).
            err = f"order_stock 返回 {oid}"
            self._write_audit(
                "xtquant_submit_market_order_rejected",
                {"symbol": symbol, "stage": "neg_oid", "oid": oid},
                False,
                err,
            )
            return {"success": False, "error": err}
        # ND-1 修复 (audit round4): 代际守卫 —— 与限价单/主路径 R3-T5 对齐.
        if self._rpc_generation != _gen:
            logger.warning(
                "xtquant 便捷市价单 RPC 返回时代际已变更 (断连/重连), 丢弃陈旧登记: coid=%s oid=%s",
                _placeholder_coid.value,
                oid,
            )
            self._write_audit(
                "xtquant_submit_market_order_stale_generation",
                {
                    "symbol": symbol,
                    "oid": oid,
                    "client_order_id": _placeholder_coid.value,
                },
                False,
                "stale generation, registration dropped",
            )
            return {
                "success": True,
                "order_id": oid,
                "client_order_id": _placeholder_coid.value,
                "symbol": symbol,
                "side": side_norm,
                "qty": qty_int,
            }
        # LIVE-B2: oid>0 ≠ 已入册（闭市假成功）—— 未入册按「未送达柜台」拒绝登记;
        # MS-S0-03: 查询失败(结果未知) 不得按未入册误报 —— 登记 uncertain 防同标的重投。
        _booked = await _query_order_booked(self, acc, oid)
        if _booked is None:
            _register_convenience_uncertain(
                self, _placeholder_coid, symbol, kind="booked_query_unknown"
            )
            logger.critical(
                "xtquant submit_market_order 入册确认查询失败 (结果未知, 可能已入册): "
                "symbol=%s oid=%s",
                symbol,
                oid,
            )
            err = f"入册确认查询失败 (结果未知, 可能已入册, oid={oid})"
            self._write_audit(
                "xtquant_submit_market_order_booked_unknown",
                {"symbol": symbol, "oid": oid, "stage": "booked_query_unknown"},
                False,
                err,
            )
            return {"success": False, "error": err}
        if not _booked:
            err = "xttrader 柜台未入册（oid 假成功, 非交易时段?）"
            self._write_audit(
                "xtquant_submit_market_order_not_booked",
                {"symbol": symbol, "oid": oid, "stage": "not_booked"},
                False,
                err,
            )
            # XT-13: 同限价入口（not_booked metric）
            with contextlib.suppress(Exception):
                from my_trader_pkg.adapters.xtquant.xttrader_client import _inc_metric

                _inc_metric("xttrader_order_submit_total", "not_booked")
            return {"success": False, "error": err}
        # BUG-T4 修复: 登记占位映射，支持后续撤单和回调 coid 还原
        self._order_id_map[_placeholder_coid] = oid
        # private_getattr 清偿: 容器属性不加类级可变默认（R4 跨实例共享）⇒ hasattr 显式分支,
        # 缺失时与旧 getattr 默认 None 逐字等价.
        _omap = self._oid_to_coid if hasattr(self, "_oid_to_coid") else None
        if isinstance(_omap, dict):
            _omap[str(oid)] = _placeholder_coid
        # T-1: 返回 client_order_id，供 AlgoExecutor 注册子单
        self._write_audit(
            "xtquant_submit_market_order_success",
            {
                "symbol": symbol,
                "oid": oid,
                "client_order_id": _placeholder_coid.value,
                "qty": qty_int,
            },
            True,
        )
        # DQ-8 (SED 移交缺陷 2026-08-17): 市价单成功入册 → algo 在途节流计数 +1,
        # 对齐限价入口 P2-17 口径（市价子单同样占 HFT 引擎切片节流额度）;
        # callable 守卫兼容鸭子客户端.
        _reg_algo = self._register_algo_pending if hasattr(self, "_register_algo_pending") else None
        if callable(_reg_algo):
            _reg_algo(str(symbol), side_norm, _placeholder_coid.value)
        return {
            "success": True,
            "order_id": oid,
            "client_order_id": _placeholder_coid.value,
            "symbol": symbol,
            "side": side_norm,
            "qty": qty_int,
        }

    async def close_position(
        self,
        symbol: str,
        side: str,
        quantity: int | None = None,
        price: float | None = None,
        *,
        allow_when_halted: bool = False,
    ) -> dict[str, Any]:
        """平仓: 按对手方向限价单平掉指定标的持仓 (C-03: 等价 huaxin close_position).

        - ``side`` = "LONG" / "SHORT" (NETTING 账户实际只支持 LONG).
        - ``quantity=None``: 由调用方按真实持仓决定; 本实现要求显式 quantity,
          因为 NETTING 账户的"可平持仓"应由上层 PositionGuard 提供, 不在
          紧急路径里再查持仓加额外失败模式. 不传则返回 error.
        - ``price=None``: 走 ``_opposite_price`` 取对手价(走 xtdata 快照).
        - ``allow_when_halted`` (BS-S10 20260928): 急停豁免 —— 仅应急平仓编排
          （Web 一键全平阶段 3）显式传入；A 股现金账户平仓恒为 SELL 存量持仓
          （风险缩减），豁免不产生新增敞口。
        """
        # T-4: 平仓入口审计（终态由 submit_limit_order 审计承接）
        self._write_audit(
            "xtquant_close_position_attempt",
            {"symbol": symbol, "side": side, "qty": quantity, "price": price},
            True,
        )
        if not self._is_live_trading_allowed():
            return {
                "success": False,
                "error": f"dry-run: 真实平仓已禁用(安全门控) — {self._live_gate_block_cause()}",
            }
        if not self._is_trader_ready():
            return {"success": False, "error": "xttrader 未连接"}

        side_norm = (side or "").upper().strip()
        if side_norm not in ("LONG", "SHORT"):
            return {"success": False, "error": f"非法 side: {side!r} (应为 LONG/SHORT)"}
        # P2-9 修复 (audit 2026-07-26): A 股现金账户无空头持仓——SHORT 显式拒绝,
        # 不再按 else 分支误传 BUY 开仓（反向操作成加仓）。
        if side_norm == "SHORT":
            return {
                "success": False,
                "error": "close_position 不支持 SHORT（A 股现金账户无空头持仓）",
            }
        order_side = "SELL"

        if quantity is None:
            return {
                "success": False,
                "error": "close_position 当前要求显式 quantity (NETTING 持仓查询应由上层完成)",
            }
        try:
            qty_int = int(quantity)
        except (TypeError, ValueError):
            return {"success": False, "error": f"非法 quantity: {quantity!r}"}
        if qty_int <= 0:
            return {"success": False, "error": f"非法 quantity: {qty_int} (必须>0)"}
        # XT-17 (2026-08-16): 小数数量静默截断告警 —— 对齐主路径 T-6 口径
        # （卖出零股合法使差异更隐蔽，必须可观测）。
        try:
            _qty_raw = float(quantity)
        except (TypeError, ValueError):
            _qty_raw = float(qty_int)
        if abs(_qty_raw - float(qty_int)) > 1e-9:
            logger.warning(
                "xtquant close_position 数量小数静默截断: symbol=%s raw=%s → qty_int=%s",
                symbol,
                _qty_raw,
                qty_int,
            )

        if price is None:
            limit_px = self._opposite_price(symbol, order_side)
            if limit_px is None or limit_px <= 0:
                return {
                    "success": False,
                    "error": f"无可用行情确定平仓限价 (need {order_side} 对手价)",
                }
        else:
            try:
                limit_px = float(price)
            except (TypeError, ValueError):
                return {"success": False, "error": f"非法 price: {price!r}"}
            if limit_px <= 0:
                return {"success": False, "error": f"非法 price: {limit_px} (必须>0)"}

        return await self.submit_limit_order(
            symbol, order_side, qty_int, limit_px, allow_when_halted=allow_when_halted
        )

    async def reverse_position(
        self,
        symbol: str,
        current_side: str,
        quantity: int | None = None,
        price: float | None = None,
    ) -> dict[str, Any]:
        """反手: XT-08（2026-08-16）起 A 股现金账户恒显式拒绝，不执行任何一腿.

        无融券语境下 LONG 反手第二腿实为同向 SELL（语义错误），故直接拒绝并
        建议分两步（close_position 后手动开仓）；华鑫有融券语境保留两腿实现
        （见 huaxin execution_algo）。旧两腿实现已随死代码删除（vulture 桶）。
        """
        # T-4: 反手入口审计
        self._write_audit(
            "xtquant_reverse_position_attempt",
            {
                "symbol": symbol,
                "current_side": current_side,
                "qty": quantity,
                "price": price,
            },
            True,
        )
        if not self._is_live_trading_allowed():
            return {
                "success": False,
                "error": f"dry-run: 真实反手已禁用(安全门控) — {self._live_gate_block_cause()}",
                "close": {"success": False, "error": "dry-run"},
                "open": {"success": False, "error": "dry-run"},
            }
        if not self._is_trader_ready():
            return {
                "success": False,
                "error": "xttrader 未连接",
                "close": {"success": False, "error": "xttrader 未连接"},
                "open": {"success": False, "error": "xttrader 未连接"},
            }
        # XT-08 前置：入参 price 预检（与二腿区 2026-08-13 守卫同文案同语义，
        # 保证非法入参仍按既有契约优先拒绝，先于现金账户断言拦截）。
        if price is not None:
            try:
                _pre_px = float(price)
            except (TypeError, ValueError):
                _pre_px = None
            if _pre_px is None or _pre_px <= 0:
                _pre_err = (
                    f"非法 price: {price!r}"
                    if _pre_px is None
                    else f"非法 price: {_pre_px} (必须>0)"
                )
                return {
                    "success": False,
                    "error": _pre_err,
                    "close": {"success": False, "error": "not started"},
                    "open": {"success": False, "error": "非法 price"},
                }
        # XT-08 (2026-08-16): A 股现金账户无融券 —— LONG 反手的第二腿实为同向
        # SELL：全仓反手被可卖冻结拦成废单（功能不可用），部分持仓反手则两腿
        # 均在可卖额度内、成交即净卖出非意图持仓（反手 1000 变清仓 2000）。与
        # 本文件 close_position 拒 SHORT 的现金账户断言对齐，显式拒绝且不执行
        # 平仓腿（防半途状态）。华鑫有融券语境保留两腿（C1 决策），xtquant 无。
        self._write_audit(
            "xtquant_reverse_position_rejected",
            {"symbol": symbol, "current_side": current_side, "qty": quantity},
            False,
            "A 股现金账户不支持反手（无融券）",
        )
        return {
            "success": False,
            "error": (
                "reverse_position 不支持 A 股现金账户（无融券，反手第二腿无法开反向仓）；"
                "请分两步：close_position 平仓后手动开仓"
            ),
            "close": {"success": False, "error": "not started"},
            "open": {"success": False, "error": "不支持"},
        }

    async def query_ipo_purchase_limit(self) -> dict[str, int]:
        """R8 G4 裁决接线 (2026-09-08): 新股申购额度 —— 柜台权威值.

        包装官方 ``query_new_purchase_limit(account)`` → ``{SH/SZ/KCB: 可申购股数}``
        (含 T-2 日前 20 交易日日均市值与多账户合并认定, 供 IPOSubscriptionManager
        quota_query_cb 消费; 官方备注: 债券申购额度固定 10000 张, 不经此接口)。
        """
        try:
            acc = StockAccount(self._account_id, "STOCK")
            # 同步 query 走专用 RPC 池 + 有界等待 (与 query_stock_orders 同口径,
            # SDK 同步 RPC 裸调用无超时, 断连挂起会占死 1-worker RPC 池)。
            raw = await asyncio.wait_for(
                self._loop.run_in_executor(
                    _query_pool_for(self), self._xt_trader.query_new_purchase_limit, acc
                ),
                self._RECOVERY_RPC_TIMEOUT_SEC,
            )
        except Exception as e:
            logger.warning("query_new_purchase_limit 失败: %s", e)
            return {}
        if not isinstance(raw, dict):
            return {}
        out: dict[str, int] = {}
        for k, v in raw.items():
            try:
                out[str(k)] = int(v)
            except (TypeError, ValueError):
                logger.debug("额度字段非法跳过: %r=%r", k, v)
                continue
        return out

    async def query_ipo_list(self) -> list[dict[str, Any]]:
        """R8 G4 裁决接线 (2026-09-08): 当日新股新债列表 (官方 ``query_ipo_data``).

        官方返回 ``{code: {name, type, minPurchaseNum, maxPurchaseNum,
        purchaseDate, issuePrice}}`` —— 本方法摊平为 ``[{instrument_id: code, **info}]``,
        供 IPOSubscriptionManager data_client.query_ipo_list 消费
        (_parse_ipo_dict 已兼容官方字段名)。
        """
        try:
            raw = await asyncio.wait_for(
                self._loop.run_in_executor(_query_pool_for(self), self._xt_trader.query_ipo_data),
                self._RECOVERY_RPC_TIMEOUT_SEC,
            )
        except Exception as e:
            logger.warning("query_ipo_data 失败: %s", e)
            return []
        if not isinstance(raw, dict):
            return []
        return [
            {"instrument_id": str(code), **info}
            for code, info in raw.items()
            if isinstance(info, dict)
        ]

    async def _query_available_cash(self) -> float | None:
        """查询账户**可取资金**（B1-C07，2026-09-16；R8-B-2，2026-09-21 口径订正）.

        供银证转账**出金**前置校验使用；余额不可知（无 trader / RPC 失败 /
        字段缺失 / 非有限值）一律返回 ``None``，调用侧 fail-closed 拒转。

        R8-B-2: 读 ``XtAsset.fetch_balance``（柜台可取/可提现），不再读 ``cash``
        —— A 股 T+1 下当日卖出回款「可用不可取」，用 cash 作闸会高估出金上限
        （BUG-XTA-205 / DQ-XTA-5）。方法名保留（多处 monkeypatch 引用），语义以
        docstring 为准。字段缺失 → None → 拒转（拿到不可知即不放行）。
        """
        # 私有属性经查询适配器统一软探测（棘轮 code_debt_private_getattr 口径:
        # 三参 getattr 裸读私有名属债务形态; vars().get 对无 __dict__ 的鸭子替身
        # 同样得 None, 与原默认值判据逐位等价）。
        from my_trader_pkg.adapters.xtquant.xttrader_query_adapter import (
            _client_attr_or_none,
        )

        if _client_attr_or_none(self, "_xt_trader") is None:
            return None
        asset: Any = None
        try:
            acc = StockAccount(self._account_id, "STOCK")
            asset = await asyncio.wait_for(
                self._loop.run_in_executor(
                    self._xt_rpc_pool, self._xt_trader.query_stock_asset, acc
                ),
                self._RECOVERY_RPC_TIMEOUT_SEC,
            )
        except Exception as e:
            # 查询失败 → 余额不可知（asset 保持 None），由下方统一早返 None
            # （棘轮 code_debt_fail_open_returns 口径: 不在 except 内裸 return；
            # 语义逐位等价 —— 调用侧一律 fail-closed 拒转）。
            logger.warning(f"银证转账出金前置: query_stock_asset 失败: {e}")
        if asset is None:
            return None
        val: float | None = None
        try:
            # None 直接视为不可知（不调 float(None) 再靠 TypeError 兜）—— 与旧
            # 形态同结论, 同时满足 strict mypy 的 arg-type（getattr 带默认值为
            # ``Any | None``, 直传 float 会被判不兼容）。
            # R8-B-2: fetch_balance = 柜台可取资金（官方 XtAsset 字段，
            # 同 fund_query.py 口径）；缺失 → None → 调用侧 fail-closed 拒转。
            withdrawable = getattr(asset, "fetch_balance", None)
            val = float(withdrawable) if withdrawable is not None else None
        except (TypeError, ValueError) as e:
            # 字段非数值 → 余额不可知，由下方统一早返 None（同上口径）。
            logger.warning(f"银证转账出金前置: query_stock_asset 字段不可解析: {e}")
        if val is None:
            return None
        # NaN / Inf 视为不可知（不 import math，就地判据）
        if val != val or val in (float("inf"), float("-inf")):
            return None
        return val

    async def funds_transfer(
        self,
        amount: float,
        direction: str,
        password: str = "",
        *,
        bank_no: str | None = None,
        bank_account: str | None = None,
        bank_pwd: str = "",
    ) -> dict[str, Any]:
        """R8 G4 裁决接线 (2026-09-08): 银证转账 —— 官方 ``bank_transfer_in/out``.

        - direction "in"=银行转证券(入金) / "out"=证券转银行(出金);
        - bank_no / bank_account 缺省读 ``XT_BANK_NO`` / ``XT_BANK_ACCOUNT``,
          未配置 fail-closed 拒转(真实资金动作不猜参数); 银行编号可经
          ``query_bank_info`` 回查;
        - 真实转账走 live 门控(dry-run 一律拒), 与下单同口径。
        """
        from my_trader_pkg.env_utils import env_str

        self._write_audit(
            "xtquant_funds_transfer_attempt",
            {"amount": amount, "direction": direction},
            True,
        )
        if not self._is_live_trading_allowed():
            err = f"dry-run: 银证转账已禁用(安全门控) — {self._live_gate_block_cause()}"
            self._write_audit("xtquant_funds_transfer_rejected", {"stage": "live_gate"}, False, err)
            return {"success": False, "error": err}

        direction_norm = str(direction).strip().lower()
        if direction_norm not in ("in", "out"):
            return {"success": False, "error": f"direction 须为 'in'/'out', 收到 {direction!r}"}
        try:
            amount_f = float(amount)
        except (TypeError, ValueError):
            return {"success": False, "error": f"金额格式无效: {amount!r}"}
        if amount_f <= 0:
            return {"success": False, "error": f"金额必须 > 0, 收到 {amount}"}

        bank_no_eff = (bank_no or env_str("XT_BANK_NO")).strip()
        bank_account_eff = (bank_account or env_str("XT_BANK_ACCOUNT")).strip()
        if not bank_no_eff or not bank_account_eff:
            err = (
                "银证转账参数未配置: 须提供 bank_no/bank_account 或设置 "
                "XT_BANK_NO / XT_BANK_ACCOUNT (银行编号可经 query_bank_info 回查)"
            )
            self._write_audit("xtquant_funds_transfer_rejected", {"stage": "config"}, False, err)
            return {"success": False, "error": err}

        # B1-C07 (2026-09-16): 出金前置校验可取资金 —— 与 FundsTransferManager
        # B-18 清偿同口径（余额不可知 / 不足一律 fail-closed 拒转），防超额出金。
        # 本通道此前仅 live 门控 + 金额>0，出金无余额前置。
        # R8-B-2 (2026-09-21): 口径由 cash(可用) 订正为 fetch_balance(可取)。
        if direction_norm == "out":
            _avail = await self._query_available_cash()
            if _avail is None:
                err = "出金前置检查失败: 无法获取可取资金(fetch_balance), fail-closed 拒转"
                self._write_audit(
                    "xtquant_funds_transfer_rejected", {"stage": "balance_check"}, False, err
                )
                return {"success": False, "error": err}
            if amount_f > _avail + 1e-6:
                err = f"出金金额 {amount_f:,.2f} 超过可取资金 {_avail:,.2f}, 拒绝调拨"
                self._write_audit(
                    "xtquant_funds_transfer_rejected", {"stage": "insufficient"}, False, err
                )
                return {"success": False, "error": err}

        try:
            acc = StockAccount(self._account_id, "STOCK")
            fn = (
                self._xt_trader.bank_transfer_in
                if direction_norm == "in"
                else self._xt_trader.bank_transfer_out
            )
            result = await asyncio.wait_for(
                self._loop.run_in_executor(
                    self._xt_rpc_pool,
                    fn,
                    acc,
                    bank_no_eff,
                    bank_account_eff,
                    amount_f,
                    bank_pwd,
                    password,
                ),
                self._RECOVERY_RPC_TIMEOUT_SEC,
            )
        except TimeoutError as e:
            # G4-3 (执行域审计 2026-09-15): 转账 RPC 超时 = 「结果未知」—— 银行可能
            # 已受理、回包未达，绝不可与「柜台明确拒绝」混流（上层会释放幂等键
            # 诱导重试 → 双倍出金）。返回结构化 uncertain 标志，对齐下单路径语义。
            err = f"银证转账 RPC 超时 (结果未知, 可能已在途): {e}"
            self._write_audit(
                "xtquant_funds_transfer_unknown", {"stage": "rpc_timeout"}, False, err
            )
            logger.critical("xtquant funds_transfer RPC 超时 (结果未知, 可能已在途): %s", err)
            return {"success": False, "error": err, "uncertain": True}
        except Exception as e:
            # G4-3: RPC 派发处异常 —— 转账是否送达柜台不可判定, 同按结果未知善后。
            err = f"银证转账异常 (结果未知, 可能已在途): {e}"
            self._write_audit(
                "xtquant_funds_transfer_unknown", {"stage": "rpc_exception"}, False, err
            )
            return {"success": False, "error": err, "uncertain": True}

        ok = bool(result[0]) if isinstance(result, tuple) and result else bool(result)
        msg = str(result[1]) if isinstance(result, tuple) and len(result) > 1 else ""
        self._write_audit(
            "xtquant_funds_transfer_result",
            {"amount": amount_f, "direction": direction_norm, "ok": ok, "msg": msg},
            ok,
            None if ok else msg,
        )
        return {
            "success": ok,
            "amount": amount_f,
            "direction": direction_norm,
            "error": None if ok else (msg or "柜台返回失败"),
        }

    async def query_bank_transfer_stream(
        self,
        start_date: str,
        end_date: str,
        bank_no: str | None = None,
        bank_account: str | None = None,
    ) -> dict[str, Any]:
        """R11-B-2 (2026-09-23): 柜台侧银证转账流水 —— 官方 ``query_bank_transfer_stream``.

        本地台账（``FundsTransferManager._history`` + JSONL 落盘）只记「本终端发起的
        动作」，客户换机 / 重装 / 在柜台或网银侧发起的转账都不在本地 —— 柜台流水才是
        权威账。本方法把官方接口收敛为 ``{"success", "records", "error"}``，字段命名
        与本地台账对齐（``direction`` / ``amount``），并**只回传脱敏后的银行账号**
        （``bank_account_masked``，尾 4 位）。

        与其它只读查询同口径（``query_ipo_list`` / ``query_new_purchase_limit``）：
        走专用查询池 + 有界等待，不设 live 门控（读操作不改资金状态）。

        ``start_date`` / ``end_date`` 必须是 8 位数字日（``YYYYMMDD``）；非法形态
        fail-closed 拒绝，不把未校验串透传给 SDK。
        """
        s = _norm_yyyymmdd(start_date)
        e = _norm_yyyymmdd(end_date)
        if s is None or e is None:
            return {
                "success": False,
                "records": [],
                "error": (
                    f"日期格式非法: start_date={start_date!r} end_date={end_date!r}，"
                    "须为 8 位数字日 YYYYMMDD"
                ),
            }
        if s > e:
            return {
                "success": False,
                "records": [],
                "error": f"起始日 {s} 晚于截至日 {e}",
            }
        if not _has_xt_trader(self) or not self._is_trader_ready():
            return {"success": False, "records": [], "error": "xttrader 未连接"}

        from my_trader_pkg.env_utils import env_str

        bank_no_eff = (bank_no or env_str("XT_BANK_NO") or "").strip()
        bank_account_eff = (bank_account or env_str("XT_BANK_ACCOUNT") or "").strip()
        try:
            acc = StockAccount(self._account_id, "STOCK")
            # 官方签名把 bank_no/bank_account 列为可选（示例仅传 account+日期），
            # 未配置时不传，交由柜台按资金账号默认账户返回。
            args: list[Any] = [acc, s, e]
            if bank_no_eff:
                args.append(bank_no_eff)
            if bank_account_eff:
                if not bank_no_eff:
                    # 官方签名是位置参数，只给 bank_account 无法表达 —— fail-closed。
                    return {
                        "success": False,
                        "records": [],
                        "error": "仅提供 bank_account 无法调用（官方签名需 bank_no 在前），请补 bank_no",
                    }
                args.append(bank_account_eff)
            raw = await asyncio.wait_for(
                self._loop.run_in_executor(
                    _query_pool_for(self),
                    self._xt_trader.query_bank_transfer_stream,
                    *args,
                ),
                self._RECOVERY_RPC_TIMEOUT_SEC,
            )
        except Exception as ex:
            logger.warning("query_bank_transfer_stream 失败: %s", ex)
            return {"success": False, "records": [], "error": f"柜台流水查询失败: {ex}"}

        if isinstance(raw, dict):
            # 部分 SDK 版本把单条结果直接返回为 dict（成功/失败反馈）。
            if raw.get("error_msg") or raw.get("success") is False:
                return {
                    "success": False,
                    "records": [],
                    "error": str(raw.get("error_msg") or raw.get("error") or "柜台返回失败"),
                }
            raw = [raw]
        if not isinstance(raw, (list, tuple)):
            return {"success": False, "records": [], "error": "柜台流水返回格式异常"}

        records = [_map_bank_transfer_record(it) for it in raw]
        records = [r for r in records if r is not None]
        self._write_audit(
            "xtquant_bank_transfer_stream_query",
            {"start": s, "end": e, "count": len(records)},
            True,
        )
        return {"success": True, "records": records, "error": None}

    async def export_settlement_data(
        self,
        data_type: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> dict[str, Any]:
        """R11-B-3 (2026-09-23): 交割单 / 对账单导出 —— 官方 ``export_data``.

        ``result_path`` **固定**落在用户可写状态根 ``<state_root>/exports/settlement/``
        （``runtime_paths.terminal_state_root()``）—— 安装目录（Program Files）只读、
        服务端临时目录客户找不到也拿不走，导出物必须落在客户自己的用户目录。

        只回传**文件名**（``file_name``）与绝对路径仅供本机内部消费（IPC/web 层不把
        绝对路径透给客户端）；``data_type`` 白名单化为 ``[A-Za-z0-9_]{1,32}``，
        防其经文件名拼接逃逸出导出目录。

        与其它只读查询同口径：走查询池 + 有界等待，不设 live 门控。
        """
        dtype = str(data_type or "").strip()
        if not _SETTLEMENT_DATA_TYPE_RE.fullmatch(dtype):
            return {
                "success": False,
                "files": [],
                "error": f"data_type 非法: {data_type!r}（仅允许 [A-Za-z0-9_]{{1,32}}）",
            }
        s = _norm_yyyymmdd(start_date) if start_date else None
        e = _norm_yyyymmdd(end_date) if end_date else None
        if (start_date and s is None) or (end_date and e is None):
            return {
                "success": False,
                "files": [],
                "error": "日期格式非法：start/end 须为 8 位数字日 YYYYMMDD",
            }
        if not _has_xt_trader(self) or not self._is_trader_ready():
            return {"success": False, "files": [], "error": "xttrader 未连接"}

        out_dir = _settlement_exports_dir()
        try:
            out_dir.mkdir(parents=True, exist_ok=True)
        except OSError as ex:
            return {"success": False, "files": [], "error": f"导出目录不可写: {ex}"}

        stamp = f"{s or 'all'}_{e or 'all'}_{time.time_ns()}"
        result_path = out_dir / f"{dtype}_{stamp}.csv"
        try:
            acc = StockAccount(self._account_id, "STOCK")
            raw = await asyncio.wait_for(
                self._loop.run_in_executor(
                    _query_pool_for(self),
                    self._xt_trader.export_data,
                    acc,
                    str(result_path),
                    dtype,
                    s,
                    e,
                ),
                self._RECOVERY_RPC_TIMEOUT_SEC,
            )
        except Exception as ex:
            logger.warning("export_data 失败: %s", ex)
            return {"success": False, "files": [], "error": f"交割单导出失败: {ex}"}

        # 官方成功返回 {'msg': 'export success'}，失败 {'error': {...}}。
        ok = True
        err: str | None = None
        if isinstance(raw, dict):
            if raw.get("error"):
                ok = False
                err_val = raw.get("error")
                err = (
                    str(err_val.get("errorMsg") or err_val)
                    if isinstance(err_val, dict)
                    else str(err_val)
                )
            else:
                msg = str(raw.get("msg") or "")
                ok = "success" in msg.lower() or not msg
        elif raw is None:
            ok = False
            err = "柜台未返回结果（export_data 返回 None）"
        if not ok:
            return {"success": False, "files": [], "error": err or "柜台返回失败"}
        if not result_path.is_file():
            return {
                "success": False,
                "files": [],
                "error": "柜台报告导出成功但文件不存在（不伪造下载）",
            }
        self._write_audit(
            "xtquant_settlement_export",
            {"data_type": dtype, "file_name": result_path.name, "start": s, "end": e},
            True,
        )
        return {
            "success": True,
            "files": [str(result_path)],
            "file_name": result_path.name,
            "data_type": dtype,
            "error": None,
        }

    async def cancel_all_pending(self) -> dict[str, Any]:
        """撤销所有未成交订单 (C-03: 等价 huaxin cancel_all_pending).

        风控紧急停机走此接口,**绝对不能抛 NotImplementedError**.
        - dry-run gate 拦 → 返回 canceled_count=0
        - trader 未连接 → 返回 errors
        - query_stock_orders / cancel_order_stock 抛异常 → 收集到 errors 不向上传
        - P1-1 (2026-07-26): cancel_order_stock 返回 0=成功 / -1=拒撤, 逐笔校验,
          仅 ==0 计入 canceled_count; 拒提笔进 errors, 失败笔数经 failed 键暴露.
        """
        # T-4: 风控紧急全撤必须有 commands.log 留痕
        self._write_audit("xtquant_cancel_all_pending_attempt", {}, True)
        if not self._is_live_trading_allowed():
            logger.info(
                "xtquant cancel_all_pending dry-run: 真单门控未放行, 不真撤 — %s",
                self._live_gate_block_cause(),
            )
            err = f"dry-run: 真实撤单已禁用 — {self._live_gate_block_cause()}"
            self._write_audit(
                "xtquant_cancel_all_pending_rejected",
                {"stage": "dry_run"},
                False,
                err,
            )
            return {"canceled_count": 0, "errors": [err], "failed": 1}
        if not self._is_trader_ready():
            err = "xttrader 未连接"
            self._write_audit(
                "xtquant_cancel_all_pending_rejected",
                {"stage": "not_ready"},
                False,
                err,
            )
            return {"canceled_count": 0, "errors": [err], "failed": 1}

        # P0 移植 (2026-08-11): 批量全撤同样过时段/竞价/熔断前置检查
        # （对齐华鑫 cancel_all_pending 经 cancel_pre_checks 语义）。
        if self._cancel_guard_enabled is True:
            from my_trader_pkg.adapters.xtquant.xttrader_cancel_guards import (
                xtquant_cancel_batch_precheck as _xt_batch_pre,
            )

            _b_ok, _b_reason = _xt_batch_pre(self)
            if not _b_ok:
                err = f"全撤被前置守卫拦截: {_b_reason}"
                self._write_audit(
                    "xtquant_cancel_all_pending_rejected",
                    {"stage": "guard"},
                    False,
                    err,
                )
                return {"canceled_count": 0, "errors": [err], "failed": 1}

        try:
            acc = StockAccount(self._account_id, "STOCK")
            # T-2: 同步 query 走专用 RPC 池，与下单/撤单串行化
            # P1-2 修复 (资金安全, 2026-07-26): query_stock_orders 必须 wait_for
            # 有界等待 —— SDK 同步 RPC 无超时 (裸 future.result()), 断连时挂起会
            # 占死 1-worker RPC 池并泄漏本 task。风控急停全撤走此路径, 挂起=急停
            # 失效=敞口失真, 与 _query_order_booked 同口径 (超时按失败返回)。
            _query_rpc_timeout = self._RECOVERY_RPC_TIMEOUT_SEC
            if not isinstance(_query_rpc_timeout, (int, float)):
                _query_rpc_timeout = _RECOVERY_RPC_TIMEOUT_DEFAULT_SEC
            orders = await asyncio.wait_for(
                self._loop.run_in_executor(
                    _query_pool_for(self), self._xt_trader.query_stock_orders, acc
                ),
                timeout=_query_rpc_timeout,
            )
        except Exception as e:
            logger.warning("xtquant cancel_all_pending query_stock_orders 异常/超时: %s", e)
            err = f"query_stock_orders 失败: {e}"
            self._write_audit(
                "xtquant_cancel_all_pending_rejected",
                {"stage": "query_failed"},
                False,
                err,
            )
            return {"canceled_count": 0, "errors": [err], "failed": 1}

        if not orders:
            self._write_audit(
                "xtquant_cancel_all_pending_success",
                {"canceled_count": 0},
                True,
            )
            return {"canceled_count": 0, "errors": [], "failed": 0}

        canceled = 0
        errors: list[str] = []
        _guard_on = self._cancel_guard_enabled is True
        for order in orders:
            status = getattr(order, "order_status", None)
            if status not in PENDING_STATES:
                continue
            order_id = getattr(order, "order_id", None)
            if order_id is None:
                continue
            # P0 移植 (2026-08-11): 全撤逐笔同样过撤单频率/日限额预扣
            # （对齐 _cancel_order 的 acquire/revert 原子语义）。
            _slot_ts: float | None = None
            if _guard_on:
                from my_trader_pkg.adapters.xtquant.xttrader_cancel_guards import (
                    acquire_xtquant_cancel_slot as _xt_acq_slot,
                )

                _slot_ts = _xt_acq_slot(self)
                if _slot_ts is None:
                    msg = f"order_id={order_id}: 撤单频率/日限额超限"
                    logger.warning("xtquant cancel_all_pending %s", msg)
                    errors.append(msg)
                    continue
            try:
                # P1-2 修复 (资金安全, 2026-07-26): cancel_order_stock 必须 wait_for
                # 有界等待 —— 与 _cancel_order 撤单 RPC 同口径 (P1-2 曾只修了
                # NT _cancel_order, 便捷全撤路径漏掉)。断连挂起会占死 1-worker RPC
                # 池并泄漏本 task; 风控急停走此路径, 超时按「拒撤」进 errors 不挂死。
                _cancel_rpc_timeout = self._ORDER_RPC_TIMEOUT_SEC
                if not isinstance(_cancel_rpc_timeout, (int, float)):
                    _cancel_rpc_timeout = 10.0
                cancel_ret = await asyncio.wait_for(
                    self._loop.run_in_executor(
                        self._xt_rpc_pool, self._xt_trader.cancel_order_stock, acc, order_id
                    ),
                    timeout=_cancel_rpc_timeout,
                )
            except Exception as e:
                if _slot_ts is not None:
                    from my_trader_pkg.adapters.xtquant.xttrader_cancel_guards import (
                        revert_xtquant_cancel_slot as _xt_revert_slot,
                    )

                    _xt_revert_slot(
                        self,
                        f"cancel_all_pending 异常/超时: {e}",
                        acquired_ts=_slot_ts,
                    )
                cb_inst = self._circuit_breaker if hasattr(self, "_circuit_breaker") else None
                if cb_inst is not None:
                    with contextlib.suppress(Exception):
                        cb_inst.record_failure()
                msg = f"order_id={order_id}: {e}"
                logger.warning("xtquant cancel_all_pending cancel_order_stock 异常/超时: %s", msg)
                errors.append(msg)
                # P3-B2: 全撤遇超时/异常 → 即时对账一次.
                if _guard_on:
                    from my_trader_pkg.adapters.xtquant.xttrader_cancel_guards import (
                        schedule_immediate_reconcile as _sched_recon,
                    )

                    _sched_recon(self)
                continue
            # P1-1 修复 (资金安全, 2026-07-26): cancel_order_stock 返回 0=成功 /
            # -1=柜台拒撤 (xttrader.py:520-536). 旧实现不看返回一律 canceled += 1,
            # 风控急停拿到假清零. 只有 ==0 才计入, 拒提笔进 errors.
            if cancel_ret == 0:
                canceled += 1
                cb_inst = self._circuit_breaker if hasattr(self, "_circuit_breaker") else None
                if cb_inst is not None:
                    with contextlib.suppress(Exception):
                        cb_inst.record_success()
            else:
                if _slot_ts is not None:
                    from my_trader_pkg.adapters.xtquant.xttrader_cancel_guards import (
                        revert_xtquant_cancel_slot as _xt_revert_slot,
                    )

                    _xt_revert_slot(
                        self,
                        f"cancel_all_pending 柜台拒撤 ({cancel_ret})",
                        acquired_ts=_slot_ts,
                    )
                cb_inst = self._circuit_breaker if hasattr(self, "_circuit_breaker") else None
                if cb_inst is not None:
                    with contextlib.suppress(Exception):
                        cb_inst.record_failure()
                msg = f"order_id={order_id}: 柜台拒撤 (cancel_result={cancel_ret})"
                logger.warning("xtquant cancel_all_pending %s", msg)
                errors.append(msg)
        failed = len(errors)
        logger.info("xtquant cancel_all_pending: 已发送撤单 %s 笔, 错误 %s 笔", canceled, failed)
        self._write_audit(
            "xtquant_cancel_all_pending_success",
            {"canceled_count": canceled, "error_count": failed},
            not errors,
            ";".join(errors[:5]) if errors else "",
        )
        # P1-1: 保持既有 canceled_count/errors 键向后兼容, 新增 failed 笔数便于调用方直读.
        return {"canceled_count": canceled, "errors": errors, "failed": failed}

    def _record_replacement_order(self, coid_str: str, order: object) -> None:
        """rc7 本地替换单留痕（替代已删除的 ``Cache.add_order`` 写面）.

        只做诊断/审计用的本地台账，不改变 NT 生命周期；订单对象进入 cache 由
        ExecutionEngine 的 SubmitOrder 事件处理负责（rc7 Cache 不再暴露写 API）。
        """
        if hasattr(self, "_replacement_orders"):
            ledger = self._replacement_orders
        else:
            ledger = {}
            self._replacement_orders = ledger
        ledger[coid_str] = order

    async def modify_order_by_id(
        self,
        order_id: str,
        *,
        price: float | None = None,
        quantity: int | float | None = None,
        new_price: float | None = None,
        new_quantity: float | None = None,
    ) -> dict[str, Any]:
        """协调器未接入时明确拒绝改单，不保留旧命令构造回退。"""
        return {
            "success": False,
            "state": "REJECTED",
            "result_kind": "UNSUPPORTED",
            "error": "rc7 撤单重挂协调器尚未接入，改单请求被拒绝",
            "client_order_id": str(order_id),
        }

    async def _r03_relist_after_failed_replacement(
        self,
        *,
        cached: Any,
        iid_str: str,
        oid: Any,
        oid_str: str,
        filled_after: int,
        failure_reason: str,
    ) -> dict[str, Any]:
        """R-03 由正式协调器拥有；便捷入口不得直连执行客户端重挂。"""
        # 保留 ABI 入参并显式消费，便于 vulture 区分「待接线」与误留死参。
        _ = (filled_after, failure_reason)
        return {
            "recovered": False,
            "result_kind": "UNSUPPORTED",
            "r03_detail": "rc7 撤单重挂协调器尚未接入，禁止 adapter 内 R-03 重挂",
        }

    # 第八轮 C1b-4: _wait_order_terminal bool 薄壳已删（生产只调
    # _wait_order_terminal_state; 测试改绑 state 版）。

    async def _wait_order_terminal_state(
        self,
        coid: Any,
        oid: Any,
        *,
        polls: int | None = None,
        interval_s: float | None = None,
    ) -> str | None:
        """XT-02 (2026-08-16): 轮询原单终态并**分类**.

        返回 None（未确认终态）或终态类别：
        ``"CANCELED"``（撤成/部成部撤，可下替换单）/ ``"JUNK"``（柜台废单）/
        ``"FILLED"``（全部成交）/ ``"REJECTED"``（拒单）/ ``"UNKNOWN"``（不可归类，
        按中止处理）。旧 bool 版把 ORDER_SUCCEEDED(全成) 与 REJECTED(废单) 也当
        「撤旧完成」→ 撤旧竞态期间原单全成仍照下替换单（双倍持仓，P1）。
        """
        _polls = polls if polls is not None else _MODIFY_TERMINAL_POLLS
        _interval = interval_s if interval_s is not None else _MODIFY_TERMINAL_INTERVAL_SEC
        for _ in range(max(1, int(_polls))):
            try:
                cached = self._cache.order(coid)
                if cached is not None and not getattr(cached, "is_open", True):
                    # XT-02: cache 终态按 NT OrderStatus 分类（不能只看「非 open」）
                    from ._nt_compat import OrderStatus as _OS

                    _st = getattr(cached, "status", None)
                    if _st == _OS.CANCELED or _st == _OS.EXPIRED:
                        return "CANCELED"
                    if _st == _OS.FILLED:
                        return "FILLED"
                    if _st == _OS.REJECTED or _st == _OS.DENIED:
                        return "REJECTED"
                    return "UNKNOWN"
            except Exception:
                # XT-15: 探测异常不得静默 pass（零观测排障困难）
                logger.debug("xtquant 改单终态 cache 探测异常 coid=%s", coid, exc_info=True)
            # private_getattr 清偿: _query_stock_orders_sync 是 ReconcileMixin 方法 (MRO 遮蔽风险同 2639 站),
            # 用 hasattr 显式分支保持桩客户端「未接线即跳过」语义.
            _query = (
                self._query_stock_orders_sync if hasattr(self, "_query_stock_orders_sync") else None
            )
            if callable(_query):
                try:
                    _timeout = self._RECOVERY_RPC_TIMEOUT_SEC
                    if not isinstance(_timeout, (int, float)):
                        _timeout = 8.0
                    # P2 (独立审计 2026-08-13): 走专用 RPC 池 (与下单/撤单串行,
                    # 断连挂起不占死进程级默认执行器线程), 见 reconcile 模块 docstring.
                    from .xttrader_reconcile import _run_rpc_query

                    orders = await asyncio.wait_for(
                        _run_rpc_query(self, _query),
                        timeout=_timeout,
                    )
                    for o in orders or []:
                        if (
                            getattr(o, "order_id", None) == oid
                            or str(getattr(o, "order_remark", "") or "") == str(coid)
                        ) and getattr(o, "order_status", None) in FINAL_STATES:
                            # XT-02: 柜台终态分类（SUCCEEDED=全成 ≠ 撤成）
                            _cs = getattr(o, "order_status", None)
                            if _cs == ORDER_SUCCEEDED:
                                return "FILLED"
                            if _cs == ORDER_JUNK:
                                return "JUNK"
                            if _cs in (ORDER_CANCEL_SUCCEEDED, ORDER_PART_CANCEL):
                                return "CANCELED"
                            return "UNKNOWN"
                except Exception:
                    # XT-15: 同上 —— 柜台探测异常须可观测
                    logger.debug(
                        "xtquant 改单终态柜台探测异常 coid=%s oid=%s", coid, oid, exc_info=True
                    )
            await asyncio.sleep(max(0.0, float(_interval)))
        return None

    async def cancel_single_pending(self, order_id: str) -> dict[str, Any]:
        """单笔撤单便捷接口（P2-10，等价华鑫 cancel_single_pending）.

        走与 ``_cancel_order`` 同口径的守卫链（uncertain/时段/竞价/熔断）与
        撤单限速预扣；柜台拒撤/超时返回 error，不抛异常.
        """
        self._write_audit(
            "xtquant_cancel_single_pending_attempt",
            {"order_id": str(order_id)},
            True,
        )
        if not self._is_live_trading_allowed():
            err = f"dry-run: 真实撤单已禁用 — {self._live_gate_block_cause()}"
            return {"success": False, "error": err}
        if not self._is_trader_ready():
            return {"success": False, "error": "xttrader 未连接"}
        oid_str = str(order_id or "")
        if not oid_str or not oid_str.isascii() or len(oid_str) > _MAX_CLIENT_ORDER_ID_LENGTH:
            return {"success": False, "error": f"非法 order_id: {order_id!r}"}

        from nautilus_trader.model import ClientOrderId

        coid = ClientOrderId(oid_str)
        oid = self._order_id_map.get(coid)
        if oid is None:
            return {"success": False, "error": f"未找到柜台订单号: {order_id}"}

        if self._cancel_guard_enabled is True:
            from my_trader_pkg.adapters.xtquant.xttrader_cancel_guards import (
                xtquant_cancel_pre_checks as _pre,
            )

            _ok, _reason = _pre(
                self,
                client_order_id=coid,
                strategy_id="",
                instrument_id="",
                ts_init=self._clock.timestamp_ns() if self._clock else 0,
            )
            if not _ok:
                return {"success": False, "error": _reason}

        _slot_ts: float | None = None
        if self._cancel_guard_enabled is True:
            from my_trader_pkg.adapters.xtquant.xttrader_cancel_guards import (
                acquire_xtquant_cancel_slot as _acq_slot,
            )

            _slot_ts = _acq_slot(self)
            if _slot_ts is None:
                return {"success": False, "error": "撤单频率/日限额超限"}
        try:
            acc = StockAccount(self._account_id, "STOCK")
            _rpc_timeout = self._ORDER_RPC_TIMEOUT_SEC
            if not isinstance(_rpc_timeout, (int, float)):
                _rpc_timeout = 10.0
            cancel_ret = await asyncio.wait_for(
                self._loop.run_in_executor(
                    self._xt_rpc_pool,
                    functools.partial(self._xt_trader.cancel_order_stock, acc, oid),
                ),
                timeout=_rpc_timeout,
            )
        except Exception as e:
            if _slot_ts is not None:
                from my_trader_pkg.adapters.xtquant.xttrader_cancel_guards import (
                    revert_xtquant_cancel_slot as _rev_slot,
                )

                _rev_slot(self, f"cancel_single_pending 异常: {e}", acquired_ts=_slot_ts)
            if self._cancel_guard_enabled is True:
                from my_trader_pkg.adapters.xtquant.xttrader_cancel_guards import (
                    schedule_immediate_reconcile as _sched_recon,
                )

                _sched_recon(self)
            # XA-G7-04 (适配层审计 20260915): 撤单超时/异常 = 结果未知资金安全级
            # 事件 —— 补齐 M-10 留痕(审计+metric)、熔断失败样本与 critical 告警,
            # 对齐 `_cancel_order` 超时分支与 cancel_all_pending 异常分支口径。
            from my_trader_pkg.adapters.xtquant.xttrader_query_adapter import (
                _client_attr_or_none,
            )

            _cb = _client_attr_or_none(self, "_circuit_breaker")
            if _cb is not None:
                with contextlib.suppress(Exception):
                    _cb.record_failure()
            _write_audit_safe(
                self,
                "xtquant_cancel_single_pending_failed",
                {"order_id": oid_str, "oid": oid, "stage": "rpc_exception"},
                False,
                f"撤单异常/超时 (结果未知): {e}",
            )
            try:
                from my_trader_pkg.adapters.alert_notifier import send_alert

                send_alert(
                    title="xtquant 单笔撤单 RPC 异常/超时 (结果未知)",
                    message=(
                        f"账户 {self._account_id} cancel_single_pending "
                        f"oid={oid} 异常: {e}。订单撤单状态未知(可能仍活跃), "
                        "已触发即时对账兜底, 请人工核对。"
                    ),
                    level="critical",
                    category="xtquant_trader",
                )
            except Exception as _alert_e:
                logger.debug(f"xtquant 单笔撤单告警发送失败: {_alert_e}")
            return {"success": False, "error": f"撤单异常/超时: {e}"}
        if cancel_ret != 0:
            if _slot_ts is not None:
                from my_trader_pkg.adapters.xtquant.xttrader_cancel_guards import (
                    revert_xtquant_cancel_slot as _rev_slot,
                )

                _rev_slot(
                    self,
                    f"cancel_single_pending 柜台拒撤 ({cancel_ret})",
                    acquired_ts=_slot_ts,
                )
            # XA-G7-04: 柜台拒撤为终态性失败(非结果未知) —— 补审计留痕对齐主路径。
            _write_audit_safe(
                self,
                "xtquant_cancel_single_pending_rejected",
                {"order_id": oid_str, "oid": oid, "cancel_result": cancel_ret},
                False,
                f"柜台拒绝撤单 (cancel_result={cancel_ret})",
            )
            return {
                "success": False,
                "error": f"柜台拒绝撤单 (cancel_result={cancel_ret})",
            }
        self._write_audit(
            "xtquant_cancel_single_pending_success",
            {"order_id": oid_str, "oid": oid},
            True,
        )
        return {"success": True, "order_id": oid}
