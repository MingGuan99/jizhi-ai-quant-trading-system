"""撤单重挂耐久协调器的 adapter 候选装配接线（G4 剩余缺口）。

默认关闭（与 G2 耐久交付同款候选装配姿态）：只有环境变量
``XTQUANT_DURABLE_CANCEL_REPLACE`` **严格等于字符串 "1"** 时，
:func:`install_cancel_replace` 才会在客户端上挂 ``_durable_cancel_replace``；
否则**不安装、不写任何属性**，adapter 现行撤单/改单路径逐字节不变。

为什么本次未在 ``xttrader_orders._cancel_order`` 内部硬接线（如实说明）
--------------------------------------------------------------------
1. NT 的 ``CancelOrder`` 命令只携带 ``client_order_id`` / ``venue_order_id`` /
   ``strategy_id`` / ``instrument_id``，**没有** operation_id / attempt_id。
   SPEC §7.2 要求「首次撤单前耐久保存」的身份由**调用方**（协调器/命令网关）
   持有；adapter 内部按 coid 伪造 operation_id 会破坏同 ID 幂等与谱系唯一性，
   属于把耐久身份降级成「猜出来的键」，不可接受。
2. ``_cancel_order`` 的所有分支（dry-run/守卫/未连接/映射缺失/RPC 超时/异常）
   最终都 ``return None``，返回值无法区分「已发送 / 未发送 / 结果未知」；
   若在 adapter 内依据返回值记录事实，会制造假终态（SPEC §7.3-2 明确
   「SDK 返回 0、seq、函数返回都不算撤完」）。
3. 因此本模块提供**显式接入 API** :func:`run_durable_cancel`：调用方给出耐久
   operation_id / attempt_id 与「至多一次 SDK 调用」的可调用对象，本函数保证
   「先耐久 record_cancel_attempt → 至多一次 SDK → 返回值不转终态 →
   异常按 UNKNOWN 冻结」的顺序与语义。将来若 NT 命令能携带 operation_id /
   attempt_id，可在 ``xttrader_orders._cancel_order`` 的 RPC 调用块
   （``cancel_order_stock`` / ``cancel_order_stock_sysid`` 的 ``functools.partial``
   之前）直接调用本函数，替换现有 SDK 调用块即可，插入点见
   :data:`ADAPTER_INSERTION_POINT`。

约束：不 import xtquant / NautilusTrader；初始化失败**不抛异常**打断客户端构造，
只把 readiness 置假（fail-closed），行为对齐 G2 ``delivery_bridge``。
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable, Mapping
from typing import Any

from my_trader_pkg.execution.cancel_replace import (
    CancelReplaceCoordinator,
)
from my_trader_pkg.execution.cancel_replace_support import (
    TERMINAL_OPERATION_STATES,
    OperationState,
)

logger = logging.getLogger(__name__)

#: 候选装配开关：严格 "1" 才启用（``"true"`` / ``"yes"`` 一律不启用）。
XTQUANT_CANCEL_REPLACE_ENV = "XTQUANT_DURABLE_CANCEL_REPLACE"

#: adapter 侧将来接线的精确插入点（供后续 G5/接线迭代使用，勿在无身份时硬接）。
ADAPTER_INSERTION_POINT = (
    "my_trader_pkg/adapters/xtquant/xttrader_orders.py::_cancel_order 的 RPC 调用块前"
    "（cancel_order_stock / cancel_order_stock_sysid 的 functools.partial 之前，"
    "所有前置守卫之后）；改单路径同理位于 _modify_order 的 SDK 调用前。"
)

_CLIENT_ATTR = "_durable_cancel_replace"
_CLIENT_ROUTER_ATTR = "_durable_cancel_router"
_CLIENT_READY_ATTR = "_durable_cancel_replace_ready"
_CLIENT_ERROR_ATTR = "_durable_cancel_replace_error"


def cancel_replace_enabled(env: Mapping[str, str] | None = None) -> bool:
    """开关判定：显式 env 映射按严格 "1" 判；缺省读进程环境（严格 "1"）。"""
    if env is not None:
        return str(env.get(XTQUANT_CANCEL_REPLACE_ENV, "")).strip() == "1"
    from my_trader_pkg.env_utils import env_truthy_strict_one

    return bool(env_truthy_strict_one(XTQUANT_CANCEL_REPLACE_ENV))


def installed_cancel_replace(client: Any) -> CancelReplaceCoordinator | None:
    """读取客户端已安装的协调器（未安装/测试替身属性缺失均返回 None）。"""
    coordinator = None
    try:
        coordinator = client.__dict__[_CLIENT_ATTR]
    except (AttributeError, KeyError) as exc:  # 未安装属正常路径
        logger.debug("客户端未安装撤单重挂协调器: %s", exc)
    if isinstance(coordinator, CancelReplaceCoordinator):
        return coordinator
    return None


def _set_client_flags(client: Any, *, ready: bool, error: str) -> None:
    """写 readiness 标记；只读替身写失败只留 debug（不打断构造）。"""
    try:
        client.__dict__[_CLIENT_READY_ATTR] = ready
        client.__dict__[_CLIENT_ERROR_ATTR] = error
    except (AttributeError, TypeError) as exc:  # 只读替身
        logger.debug("写撤单重挂 readiness 标记失败: %s", exc)


def _attach(client: Any, coordinator: CancelReplaceCoordinator) -> str:
    """挂载协调器：返回空串=成功；非空=失败原因（不抛异常，也不折叠成假值静默）。"""
    try:
        client.__dict__[_CLIENT_ATTR] = coordinator
    except (AttributeError, TypeError) as exc:  # 只读替身
        logger.debug("挂载撤单重挂协调器失败: %s", exc)
        return f"attach_failed:{type(exc).__name__}"
    return ""


class DurableCancelRouter:
    """adapter SDK 调用点的统一耐久网关入口（coid → operation/attempt 身份）。

    身份来源：调用方在发 NT ``CancelOrder`` **之前**调用 :meth:`bind` 登记
    ``client_order_id → (operation_id, attempt_id)``；adapter 在 RPC 前
    :meth:`prepare` 先耐久 ``record_cancel_attempt``，RPC 后
    :meth:`record_sdk_return` 耐久 SDK 映射，异常 :meth:`mark_unknown` 冻结。

    未绑定/未安装时 adapter 保持现行路径（零行为变化）；绑定但 op 已
    UNKNOWN/终态时 :meth:`prepare` 返回非 READY 且 **零 SDK 调用**（fail-closed）。
    """

    def __init__(self, coordinator: CancelReplaceCoordinator) -> None:
        self._coordinator = coordinator
        self._lock = threading.Lock()
        self._bindings: dict[str, tuple[str, str, str]] = {}

    def bind(
        self,
        client_order_id: str,
        *,
        operation_id: str,
        attempt_id: str,
        request_payload: str = "",
    ) -> bool:
        """登记绑定；同 coid 同绑定幂等，异绑定拒绝（不覆盖已耐久身份）。"""
        for name, value in (
            ("client_order_id", client_order_id),
            ("operation_id", operation_id),
            ("attempt_id", attempt_id),
        ):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} 必须是非空字符串，收到 {value!r}")
        op = self._coordinator.operation(operation_id)
        if op is None:
            raise ValueError(f"operation_id={operation_id} 未耐久登记，拒绝绑定")
        with self._lock:
            existing = self._bindings.get(client_order_id)
            if existing is not None:
                return existing[:2] == (operation_id, attempt_id)
            self._bindings[client_order_id] = (operation_id, attempt_id, request_payload)
        return True

    def resolve(self, client_order_id: str) -> tuple[str, str] | None:
        with self._lock:
            binding = self._bindings.get(client_order_id)
        if binding is None:
            return None
        return binding[0], binding[1]

    def prepare(self, client_order_id: str) -> dict[str, Any]:
        """RPC 前耐久撤单尝试；返回 kind=READY / NO_BINDING / FROZEN / RECORD_FAILED。"""
        with self._lock:
            binding = self._bindings.get(client_order_id)
        result: dict[str, Any] = {
            "kind": "NO_BINDING",
            "client_order_id": client_order_id,
            "operation_id": "",
            "attempt_id": "",
            "state": "",
            "reason": "",
        }
        if binding is None:
            result["reason"] = "cancel_replace_no_binding"
            return result
        operation_id, attempt_id, request_payload = binding
        result["operation_id"] = operation_id
        result["attempt_id"] = attempt_id
        op = self._coordinator.operation(operation_id)
        if op is None:
            result["kind"] = "RECORD_FAILED"
            result["reason"] = "operation_missing"
            return result
        if (
            op.state in TERMINAL_OPERATION_STATES
            or op.state == OperationState.OUTCOME_UNKNOWN.value
        ):
            result["kind"] = "FROZEN"
            result["state"] = op.state
            result["reason"] = f"operation_not_sendable:{op.state}"
            return result
        if self._coordinator.is_frozen(account_id=op.account_id, instrument_id=op.instrument_id):
            result["kind"] = "FROZEN"
            result["state"] = op.state
            result["reason"] = "scope_frozen"
            return result
        try:
            recorded = self._coordinator.record_cancel_attempt(
                operation_id, attempt_id, request_payload=request_payload
            )
        except Exception as exc:  # 耐久失败不得降级为直接发
            result["kind"] = "RECORD_FAILED"
            result["reason"] = f"record_cancel_attempt_error:{type(exc).__name__}"
            return result
        if not recorded:
            result["kind"] = "RECORD_FAILED"
            result["reason"] = "cancel_attempt_not_durable"
            return result
        view = self._coordinator.operation(operation_id)
        result["kind"] = "READY"
        result["state"] = "" if view is None else view.state
        return result

    def record_sdk_return(self, binding: tuple[str, str], returned: object) -> bool:
        """RPC 返回后耐久映射（seq/broker_order_id）；仅记录可追溯值。"""
        _operation_id, attempt_id = binding
        if not isinstance(returned, Mapping):
            data: dict[str, Any] = {}
        else:
            data = {str(k): v for k, v in returned.items()}
        seq_value = data.get("seq", "")
        broker_value = data.get("broker_order_id", "")
        seq = "" if seq_value is None else str(seq_value)
        broker_order_id = "" if broker_value is None else str(broker_value)
        if not seq and not broker_order_id:
            return False
        try:
            return bool(
                self._coordinator.record_cancel_sdk_returned(
                    attempt_id, seq=seq, broker_order_id=broker_order_id
                )
            )
        except Exception as exc:
            logger.error("[G4] 撤单 SDK 映射耐久失败（对账将缺映射）: %s", exc)
            raise RuntimeError("撤单 SDK 映射耐久失败") from exc

    def mark_unknown(self, binding: tuple[str, str], reason: str) -> bool:
        operation_id, attempt_id = binding
        try:
            return bool(
                self._coordinator.mark_cancel_outcome_unknown(
                    operation_id, attempt_id=attempt_id, reason=reason
                )
            )
        except Exception as exc:
            logger.error("[G4] 撤单 UNKNOWN 登记失败（fail-closed 信息缺失）: %s", exc)
            raise RuntimeError("撤单 UNKNOWN 登记失败") from exc

    def execute(self, client_order_id: str, sdk_call: Callable[[], Any]) -> dict[str, Any]:
        """同步便捷入口（测试/离线）：prepare → 至多一次 SDK → 映射/UNKNOWN。"""
        prep = self.prepare(client_order_id)
        if prep["kind"] != "READY":
            prep["sdk_calls"] = 0
            return prep
        binding = (prep["operation_id"], prep["attempt_id"])
        try:
            returned = sdk_call()
        except Exception as exc:
            reason = f"adapter_sdk_exception:{type(exc).__name__}"
            self.mark_unknown(binding, reason)
            return {
                **prep,
                "kind": "OUTCOME_UNKNOWN",
                "state": "OUTCOME_UNKNOWN",
                "reason": reason,
                "sdk_calls": 1,
            }
        self.record_sdk_return(binding, returned)
        return {
            **prep,
            "kind": "CANCEL_REQUESTED",
            "state": "CANCEL_REQUESTED",
            "sdk_calls": 1,
            "sdk_returned": returned,
        }


def install_cancel_replace(
    client: Any,
    *,
    coordinator: CancelReplaceCoordinator | None = None,
    env: Mapping[str, str] | None = None,
) -> CancelReplaceCoordinator | None:
    """给执行客户端安装撤单重挂协调器（候选装配，幂等）。

    - 未启用（开关缺省/非 "1"）⇒ 返回 ``None``，**不写任何属性**，现行行为不变。
    - 已安装 ⇒ 返回原协调器（重复安装不重复注册）。
    - 初始化失败 ⇒ 返回 ``None``，readiness 置假并留错误，**绝不抛异常**。
    """
    if not cancel_replace_enabled(env):
        return None
    existing = installed_cancel_replace(client)
    if existing is not None:
        return existing
    candidate: CancelReplaceCoordinator | None = None
    init_error: Exception | None = None
    try:
        candidate = coordinator if coordinator is not None else CancelReplaceCoordinator()
        snapshot = candidate.schema_snapshot()
        if not isinstance(snapshot, dict):
            raise TypeError("协调器 schema_snapshot 未返回 dict，装配中止")
    except Exception as exc:  # 初始化失败必须 fail-closed 不抛
        init_error = exc
        logger.critical("xtquant 撤单重挂协调器初始化失败（ready=False，不安装）: %s", exc)
    if init_error is not None or candidate is None:
        _set_client_flags(
            client,
            ready=False,
            error=f"{type(init_error).__name__}:{init_error}",
        )
        return None
    attach_error = _attach(client, candidate)
    if attach_error:
        _set_client_flags(client, ready=False, error=attach_error)
        return None
    _set_client_flags(client, ready=True, error="")
    try:
        client.__dict__[_CLIENT_ROUTER_ATTR] = DurableCancelRouter(candidate)
    except (AttributeError, TypeError) as exc:  # 只读替身：仍保留 coordinator 安装结果
        logger.debug("挂载撤单重挂 router 失败: %s", exc)
    logger.info(
        "xtquant 撤单重挂协调器已装配（开关=1；adapter SDK 调用点经 DurableCancelRouter 统一入口）"
    )
    return candidate


def uninstall_cancel_replace(client: Any) -> None:
    """卸载协调器（回滚/测试用）；共享连接池不在此关闭。"""
    coordinator = installed_cancel_replace(client)
    if coordinator is not None:
        try:
            coordinator.close()
        except Exception as exc:  # 卸载失败不得打断调用方
            logger.debug("关闭撤单重挂协调器失败: %s", exc)
    try:
        client.__dict__[_CLIENT_ATTR] = None
    except (AttributeError, TypeError) as exc:  # 只读替身
        logger.debug("清除撤单重挂协调器引用失败: %s", exc)
    try:
        client.__dict__[_CLIENT_ROUTER_ATTR] = None
    except (AttributeError, TypeError) as exc:  # 只读替身
        logger.debug("清除撤单重挂 router 引用失败: %s", exc)
    _set_client_flags(client, ready=False, error="uninstalled")


def run_durable_cancel(
    client: Any,
    *,
    operation_id: str,
    attempt_id: str,
    sdk_call: Callable[[], Any],
    request_payload: str = "",
) -> dict[str, Any]:
    """按 SPEC §7.3-2 执行一次「耐久撤单尝试 + 至多一次 SDK 调用」。

    语义（调用方必须提供**已耐久**的 operation_id / attempt_id）：

    1. 未安装协调器 ⇒ 不调 SDK、返回 ``NOT_INSTALLED``（adapter 现行路径不变）。
    2. 先 ``record_cancel_attempt``（SDK 调用前耐久）；已安装但耐久失败（抛异常或
       返回 None）⇒ **不调 SDK**、返回 ``RECORD_FAILED``（fail-closed）。
    3. ``sdk_call`` 只调用一次；异常/超时 ⇒ ``mark_outcome_unknown`` + 冻结，
       返回 ``OUTCOME_UNKNOWN``。
    4. 成功返回 ``CANCEL_REQUESTED``；**SDK 返回值（0/seq）只作为事实回传给
       调用方，不写终态**——撤单完成只认委托状态 53/54 回报或查询结果。
    """
    result: dict[str, Any] = {
        "kind": "NOT_INSTALLED",
        "operation_id": operation_id,
        "attempt_id": attempt_id,
        "recorded": False,
        "sdk_calls": 0,
        "sdk_returned": None,
        "state": "",
        "reason": "",
    }
    coordinator = installed_cancel_replace(client)
    if coordinator is None:
        result["reason"] = "cancel_replace_not_installed"
        return result
    try:
        recorded = coordinator.record_cancel_attempt(
            operation_id, attempt_id, request_payload=request_payload
        )
    except Exception as exc:  # 耐久失败不得降级为直接发
        result["kind"] = "RECORD_FAILED"
        result["reason"] = f"record_cancel_attempt_error:{type(exc).__name__}"
        return result
    result["recorded"] = bool(recorded)
    if not recorded:
        result["kind"] = "RECORD_FAILED"
        result["reason"] = "cancel_attempt_not_durable"
        return result
    view = coordinator.operation(operation_id)
    if view is not None:
        result["state"] = view.state
    try:
        sdk_returned = sdk_call()
    except Exception as exc:  # 异常可能已发出，按结果未知处理
        reason = f"adapter_sdk_exception:{type(exc).__name__}"
        try:
            mark_cancel_unknown = getattr(coordinator, "mark_cancel_outcome_unknown", None)
            if callable(mark_cancel_unknown):
                mark_cancel_unknown(operation_id, attempt_id=attempt_id, reason=reason)
            else:  # 兼容仅实现新单未知登记的旧协调器
                coordinator.mark_outcome_unknown(operation_id, attempt_id=attempt_id, reason=reason)
        except Exception as unknown_exc:  # 未知登记失败不掩盖原始未知
            logger.error("撤单结果未知登记失败: %s", unknown_exc)
        frozen_view = coordinator.operation(operation_id)
        result.update(
            {
                "kind": "OUTCOME_UNKNOWN",
                "sdk_calls": 1,
                "sdk_returned": None,
                "state": "" if frozen_view is None else frozen_view.state,
                "reason": reason,
            }
        )
        return result
    result.update({"kind": "CANCEL_REQUESTED", "sdk_calls": 1, "sdk_returned": sdk_returned})
    if isinstance(sdk_returned, Mapping):
        seq_raw = sdk_returned.get("seq", "")
        broker_raw = sdk_returned.get("broker_order_id", "")
        seq = "" if seq_raw is None else str(seq_raw)
        broker_order_id = "" if broker_raw is None else str(broker_raw)
        if seq or broker_order_id:
            try:
                coordinator.record_cancel_sdk_returned(
                    attempt_id, seq=seq, broker_order_id=broker_order_id
                )
            except Exception as record_exc:  # 映射缺失不改变本次发送事实
                logger.error("[G4] 撤单 SDK 映射耐久失败（对账将缺映射）: %s", record_exc)
    return result


def durable_cancel_router_for(client: Any) -> DurableCancelRouter | None:
    """读取客户端已安装的 router（未安装/只读替身返回 None）。"""
    if not hasattr(client, "__dict__"):
        logger.debug("客户端无 __dict__，视为未安装撤单重挂 router")
        return None
    router = client.__dict__.get(_CLIENT_ROUTER_ATTR)
    if router is None:
        logger.debug("客户端未安装撤单重挂 router")
        return None
    return router if isinstance(router, DurableCancelRouter) else None


def bind_cancel_attempt(
    client: Any,
    client_order_id: str,
    *,
    operation_id: str,
    attempt_id: str,
    request_payload: str = "",
) -> bool:
    """调用方在发 NT ``CancelOrder`` 前绑定耐久身份；未安装/只读替身返回 False。"""
    router = durable_cancel_router_for(client)
    if router is None:
        return False
    return bool(
        router.bind(
            client_order_id,
            operation_id=operation_id,
            attempt_id=attempt_id,
            request_payload=request_payload,
        )
    )


__all__ = [
    "ADAPTER_INSERTION_POINT",
    "DurableCancelRouter",
    "XTQUANT_CANCEL_REPLACE_ENV",
    "bind_cancel_attempt",
    "cancel_replace_enabled",
    "durable_cancel_router_for",
    "install_cancel_replace",
    "installed_cancel_replace",
    "run_durable_cancel",
    "uninstall_cancel_replace",
]
