"""NT 内核只读快照 —— 诊断采集唯一权威源（rc8 双路径）。

1.231 ``TradingNode`` 仍走旧 ``node.kernel`` 模型；rc8 ``LiveNode`` 无 ``kernel``
公开面（只有 ``environment/trader_id/instance_id/is_running/cache/portfolio`` +
``handle().state``），组件/MessageBus/Live 队列在 rc8 无可读等价物，一律标
``reason="rc8_unavailable"`` 而非伪造「健康」或「故障」。
供 ``cmd_kernel_snapshot`` 与 ``GET /api/diagnostics/summary.kernel`` 共用。

铁律
----
- 只读：禁止调用 stop / start / dispose / flush_db / set_trading_state 等写面。
- 子段独立 try/except：一处 AttributeError 不得拖垮整包，也不得填默认「健康」。
- 组件状态用 ``state.name``（如 ``"RUNNING"``），禁止把 ``state.value``（int）当字符串。
- ``_clients`` 只 ``dict(...)`` 取 key，禁止 mutate。
- 禁止把 rc8 上不存在的组件/MessageBus/队列读面编造成假数据。
"""

from __future__ import annotations

import inspect
import logging
from typing import Any
from my_trader_pkg.errors import MyTraderError

logger = logging.getLogger(__name__)

SCHEMA_VERSION: int = 2

#: rc8 ``LiveNode`` 无该段公开读面时的降级标记（区别于「故障」的 available=False）。
RC8_UNAVAILABLE_REASON = "rc8_unavailable"


class KernelSnapshotError(MyTraderError):
    """内核快照无法采集（例如 ``node is None``）。"""


def empty_snapshot() -> dict[str, Any]:
    """所有子段 ``available=False``，键齐全，前端少写空判断。"""
    return {
        "schema_version": SCHEMA_VERSION,
        "node": {"available": False, "node_state": None},
        "kernel": {"available": False},
        "components": {
            "data_engine": {"available": False, "reason": None},
            "exec_engine": {"available": False, "reason": None},
            "risk_engine": {"available": False, "reason": None},
            "emulator": {"available": False, "reason": None},
            "trader": {"available": False, "reason": None},
        },
        "trader": {"available": False},
        "cache": {"available": False},
        "clients": {"available": False, "data": [], "exec": []},
        "live_queues": {
            "available": False,
            "data_engine": None,
            "exec_engine": None,
            "reason": None,
        },
        "msgbus": {"available": False, "reason": None},
    }


def collect_kernel_snapshot(node: Any, *, cache: Any = None) -> dict[str, Any]:
    """采集主 HFT Engine 的 NT 内核只读快照。

    Parameters
    ----------
    node
        活 ``TradingNode``（1.231）或 ``LiveNodeAssembly``（rc8）。``None`` 时抛
        ``KernelSnapshotError("node_missing")``。
    cache
        ``run_async()`` **之前**捕获的 ``node.cache``。rc8 的 ``LiveNode.cache``
        在运行期读取会抛 ``RuntimeError``（官方要求用 run 前捕获的对象读状态）；
        不传时退回读 ``node`` 属性，并把该异常降级为 cache 段不可用。
    """
    if node is None:
        raise KernelSnapshotError("node_missing")
    out = empty_snapshot()
    out["schema_version"] = SCHEMA_VERSION
    if _is_rc8_node(node):
        return _collect_rc8_snapshot(out, node, cache)

    # ── 1.231 旧路径（回测 / FakeNode 测试）──
    out["node"] = _safe_node(node)
    kernel = getattr(node, "kernel", None)
    out["kernel"] = _safe_kernel(kernel)
    out["components"]["data_engine"] = _safe_component(
        None if kernel is None else getattr(kernel, "data_engine", None)
    )
    out["components"]["exec_engine"] = _safe_component(
        None if kernel is None else getattr(kernel, "exec_engine", None)
    )
    out["components"]["risk_engine"] = _safe_component(
        None if kernel is None else getattr(kernel, "risk_engine", None),
        include_trading_state=True,
    )
    out["components"]["emulator"] = _safe_component(
        None if kernel is None else getattr(kernel, "emulator", None)
    )
    trader = getattr(node, "trader", None)
    if trader is None and kernel is not None:
        trader = getattr(kernel, "trader", None)
    out["components"]["trader"] = _safe_component(trader)
    out["trader"] = _safe_trader(trader)
    out["cache"] = _safe_cache(_resolve_cache(node, cache))
    out["clients"] = _safe_clients(kernel)
    out["live_queues"] = _safe_live_queues(kernel)
    out["msgbus"] = _safe_msgbus(None if kernel is None else getattr(kernel, "msgbus", None))
    return out


def _resolve_cache(node: Any, cache: Any) -> Any:
    """cache 段统一兜底：优先 run 前捕获的 cache，否则读 node 属性（运行期读抛错即降级）。"""
    if cache is not None:
        return cache
    try:
        resolved = getattr(node, "cache", None)
    except Exception:
        logger.debug("kernel_snapshot: node.cache 运行期不可读，cache 段降级", exc_info=True)
        resolved = None
    return resolved


def _is_rc8_node(node: Any) -> bool:
    """版本探针：rc8 ``LiveNode`` 无 ``kernel``、带应用层 client 注册表。

    用 ``inspect.getattr_static`` 而非 ``hasattr``：后者触发 ``__getattr__``，
    使 MagicMock 等测试替身对任意名字恒真，把版本探针变成误报源（与
    ``common.nt_compat.assert_public_client_enumeration_gap`` 同口径）。
    """
    has_kernel = inspect.getattr_static(node, "kernel", None) is not None
    has_exec = inspect.getattr_static(node, "runtime_exec_clients", None) is not None
    has_data = inspect.getattr_static(node, "runtime_data_clients", None) is not None
    return (not has_kernel) and (has_exec or has_data)


def _collect_rc8_snapshot(out: dict[str, Any], node: Any, cache: Any) -> dict[str, Any]:
    """rc8 路径：如实读公开面，无公开面的段标 ``rc8_unavailable``（不伪造、不画健康）。"""
    out["node"] = _safe_rc8_node(node)
    out["kernel"] = _safe_rc8_kernel(node)
    for key in ("data_engine", "exec_engine", "risk_engine", "emulator", "trader"):
        out["components"][key] = {"available": False, "reason": RC8_UNAVAILABLE_REASON}
    out["trader"] = _safe_rc8_trader(node)
    out["cache"] = _safe_cache(_resolve_cache(node, cache))
    out["clients"] = _safe_rc8_clients(node)
    out["live_queues"] = {
        "available": False,
        "data_engine": None,
        "exec_engine": None,
        "reason": RC8_UNAVAILABLE_REASON,
    }
    out["msgbus"] = {"available": False, "reason": RC8_UNAVAILABLE_REASON}
    return out


def _safe_rc8_node(node: Any) -> dict[str, Any]:
    """rc8 LiveNode 公开面：environment/trader_id/instance_id/is_running/handle().state。

    逐字段降级：任一属性运行态抛错只置该字段 None，不塌整段（rc8 运行期
    ``cache``/``portfolio`` 会抛 RuntimeError；其余字段应可读，仍逐字段兜底）。
    """
    out: dict[str, Any] = {
        "available": True,
        "machine_id": None,
        "is_built": None,
        "ts_created_ns": None,
        "ts_started_ns": None,
        "ts_shutdown_ns": None,
    }
    degraded: list[str] = []

    def _read(field: str, fn: Any) -> None:
        try:
            out[field] = fn()
        except Exception:
            logger.debug("rc8 node.%s 读取失败，按未知降级", field, exc_info=True)
            out[field] = None
            degraded.append(field)

    _read("trader_id", lambda: _ident_str(getattr(node, "trader_id", None)))
    _read("instance_id", lambda: _ident_str(getattr(node, "instance_id", None)))
    _read("environment", lambda: _rc8_enum_name(getattr(node, "environment", None)))
    _read("is_running", lambda: _safe_bool_call(node, "is_running"))
    _read("node_state", lambda: _rc8_node_state(node))
    if degraded:
        out["degraded"] = degraded
    return out


def _rc8_enum_name(state: Any) -> str | None:
    """rc8 pyo3 枚举归一（NodeState/ComponentState 无 ``.name``）。

    rc8 的 Rust 枚举经 pyo3 暴露后没有 ``.name``/``.value`` 属性，``str()`` 形如
    ``NodeState.RUNNING``；本函数优先取 ``.name``（兼容仍为 Python 枚举的形态），
    否则取 ``str()`` 的点号后段：``NodeState.RUNNING`` → ``RUNNING``。
    """
    name = _enum_name(state)
    if name is not None:
        return name
    if state is None:
        return None
    text = str(state)
    if not text:
        return None
    return text.rsplit(".", 1)[-1]


def _rc8_node_state(node: Any) -> str | None:
    """rc8 节点生命周期态：``node.handle().state``（IDLE/STARTING/RUNNING/…）。"""
    handle = None
    try:
        handle = node.handle()
    except Exception:
        logger.debug("rc8 node.handle() 不可读，node_state 降级", exc_info=True)
    if handle is None:
        return None
    state = None
    try:
        state = getattr(handle, "state", None)
    except Exception:
        logger.debug("rc8 handle.state 不可读，node_state 降级", exc_info=True)
    if state is None:
        return None
    if callable(state):
        try:
            state = state()
        except Exception:
            logger.debug("rc8 handle.state() 调用失败，node_state 降级", exc_info=True)
            state = None
    return _rc8_enum_name(state)


def _safe_rc8_kernel(node: Any) -> dict[str, Any]:
    """rc8 无独立 kernel 对象；``is_running`` 由 ``node.is_running`` 推出，持久化开关无公开面。"""
    return {
        "available": True,
        "is_running": _safe_bool_call(node, "is_running"),
        "load_state": None,
        "save_state": None,
    }


def _rc8_obj_key(obj: Any, idx: int) -> str:
    """稳定对象键：按类型取 ``strategy_id/actor_id/exec_algorithm_id``（rc8 公开面）再回退 ``id``。

    rc8 的 Strategy/DataActor/ExecutionAlgorithm 公开面是各自的 ``*_id`` 属性而非
    ``id``；逐个尝试避免同类多实例键碰撞（回退类名会互相覆盖、快照丢项）。
    """
    for attr in ("strategy_id", "actor_id", "exec_algorithm_id", "id"):
        sid = getattr(obj, attr, None)
        value = getattr(sid, "value", None)
        if isinstance(value, str) and value:
            return value
    return type(obj).__name__ or str(idx)


def _rc8_state_map(items: Any) -> dict[str, str]:
    """装配层对象序列 → ``{key: state 名}``（rc8 ``.state`` 是方法、枚举无 ``.name``）。"""
    out: dict[str, str] = {}
    if not items:
        return out
    for idx, obj in enumerate(items):
        try:
            state_attr = getattr(obj, "state", None)
            if callable(state_attr):
                state_attr = state_attr()
            state = _rc8_enum_name(state_attr)
        except Exception:
            logger.debug("rc8 状态对象读取失败，跳过该项", exc_info=True)
            continue  # nosec B112 —— 逐项降级：单项状态读取失败只跳过该项，不塌整段（无安全面）
        if state is None:
            continue
        out[_rc8_obj_key(obj, idx)] = state
    return out


def _safe_rc8_trader(node: Any) -> dict[str, Any]:
    """rc8 无 ``node.trader``；策略/Actor/ExecAlgo 状态读装配层注册对象 ``.state``。

    访问器缺失（非抛错）同样按「读不到」降级为 ``None`` + ``degraded``，前端据此显示
    「未知」而非「无策略」—— 静默空 dict 会把「读不到」伪装成「没有策略」。
    """
    out: dict[str, Any] = {"available": True}
    degraded: list[str] = []
    for attr, out_key in (
        ("strategies", "strategy_states"),
        ("actors", "actor_states"),
        ("exec_algorithms", "exec_algorithm_states"),
    ):
        try:
            fn = getattr(node, attr, None)
            if fn is None or not callable(fn):
                out[out_key] = None
                degraded.append(out_key)
                continue
            out[out_key] = _rc8_state_map(fn())
        except Exception:
            logger.debug("rc8 装配层 %s 读取失败，按未知降级", attr, exc_info=True)
            out[out_key] = None
            degraded.append(out_key)
    if degraded:
        out["degraded"] = degraded
    return out


def _rc8_client_rows(registry: dict[Any, Any]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for cid, client in registry.items():
        rows.append(
            {
                "client_id": _client_id_str(cid),
                "connected": _client_connected(client),
                "state": None,
            }
        )
    return rows


def _safe_rc8_clients(node: Any) -> dict[str, Any]:
    """rc8 客户端对象读应用层注册表 ``node_client_registry``；组件状态无公开面，只留连接灯。"""
    try:
        from my_trader_pkg.common.nt_compat import node_client_registry

        data_rows = _rc8_client_rows(node_client_registry(node, kind="data"))
        exec_rows = _rc8_client_rows(node_client_registry(node, kind="exec"))
    except Exception:
        logger.warning("rc8 客户端注册表读取失败，clients 段按不可用降级", exc_info=True)
        return {"available": False, "data": [], "exec": []}
    return {"available": True, "data": data_rows, "exec": exec_rows}


def _text_or_none(value: Any, *, what: str) -> str | None:
    """``str()`` 投影失败 ⇒ None（字段级降级，不伪造值）。"""
    text: str | None = None
    degraded = False
    try:
        text = str(value)
    except Exception:
        logger.debug(
            "%s 投影失败（type=%s），按未知降级", what, type(value).__name__, exc_info=True
        )
        degraded = True
    if degraded:
        return None
    return text


def _ident_str(obj: Any) -> str | None:
    if obj is None:
        return None
    value = getattr(obj, "value", None)
    if value is not None and not isinstance(value, (int, float)):
        return _text_or_none(value, what="标识值")
    return _text_or_none(obj, what="对象标识")


def _enum_name(obj: Any) -> str | None:
    """取枚举 ``.name``。``value`` 可能是 int，绝不当状态字符串。"""
    if obj is None:
        return None
    if isinstance(obj, str):
        return obj
    name = getattr(obj, "name", None)
    if isinstance(name, str) and name:
        return name
    return None


def _ns(value: Any) -> int | None:
    if value is None:
        return None
    n = 0
    degraded = False
    try:
        n = int(value)
    except (TypeError, ValueError):
        logger.debug(
            "ns 时间戳解析失败（type=%s），按未知降级", type(value).__name__, exc_info=True
        )
        degraded = True
    if degraded:
        return None
    return n if n > 0 else None


def _safe_bool_call(obj: Any, method: str) -> bool | None:
    fn = getattr(obj, method, None)
    if fn is None:
        return None
    if callable(fn):
        result: bool | None = None
        degraded = False
        try:
            result = bool(fn())
        except Exception:
            logger.debug("组件方法 %s() 调用失败，按未知降级", method, exc_info=True)
            degraded = True
        if degraded:
            return None
        return result
    # NT 1.231 Component.is_running 是 getset 描述符属性：实例上 getattr 直接
    # 拿到 bool 本体（非 callable），旧实现只认方法 → 五组件恒 null（2026-08-24）。
    if isinstance(fn, bool):
        return fn
    return None


def _safe_node(node: Any) -> dict[str, Any]:
    try:
        kernel = getattr(node, "kernel", None)
        env = getattr(kernel, "environment", None) if kernel is not None else None
        instance = getattr(node, "instance_id", None)
        if instance is None and kernel is not None:
            instance = getattr(kernel, "instance_id", None)
        machine = getattr(kernel, "machine_id", None) if kernel is not None else None
        return {
            "available": True,
            "trader_id": _ident_str(getattr(node, "trader_id", None)),
            "instance_id": _ident_str(instance),
            "machine_id": _ident_str(machine),
            "is_running": _safe_bool_call(node, "is_running"),
            "is_built": _safe_bool_call(node, "is_built"),
            "node_state": None,
            "environment": _enum_name(env),
            "ts_created_ns": _ns(
                getattr(kernel, "ts_created", None) if kernel is not None else None
            ),
            "ts_started_ns": _ns(
                getattr(kernel, "ts_started", None) if kernel is not None else None
            ),
            "ts_shutdown_ns": _ns(
                getattr(kernel, "ts_shutdown", None) if kernel is not None else None
            ),
        }
    except Exception:
        return {"available": False}


def _safe_kernel(kernel: Any) -> dict[str, Any]:
    if kernel is None:
        return {"available": False}
    try:
        return {
            "available": True,
            "is_running": _safe_bool_call(kernel, "is_running"),
            "load_state": bool(getattr(kernel, "load_state", False)),
            "save_state": bool(getattr(kernel, "save_state", False)),
        }
    except Exception:
        return {"available": False}


def _safe_component(comp: Any, *, include_trading_state: bool = False) -> dict[str, Any]:
    if comp is None:
        return {"available": False}
    try:
        out: dict[str, Any] = {
            "available": True,
            "state": _enum_name(getattr(comp, "state", None)),
            "is_running": _safe_bool_call(comp, "is_running"),
        }
        if include_trading_state:
            ts = getattr(comp, "trading_state", None)
            if ts is not None:
                out["trading_state"] = _enum_name(ts)
        return out
    except Exception:
        return {"available": False}


def _state_map(raw: Any) -> dict[str, str]:
    if not isinstance(raw, dict):
        return {}
    out: dict[str, str] = {}
    for key, value in raw.items():
        if isinstance(value, str):
            out[str(key)] = value
        else:
            name = _enum_name(value)
            out[str(key)] = name if name is not None else str(value)
    return out


def _safe_trader(trader: Any) -> dict[str, Any]:
    """G3-7 字段级降级 (2026-09-06): 段内单点方法失败(NT 版本漂移改名/
    抛错)只置该字段 None + 进 degraded 列表, 同段其余健康字段保留 ——
    旧实现任一方法抛错整段塌成 available=False。"""
    if trader is None:
        return {"available": False}
    out: dict[str, Any] = {"available": True}
    degraded: list[str] = []
    for name in ("strategy_states", "actor_states", "exec_algorithm_states"):
        try:
            out[name] = _state_map(getattr(trader, name)())
        except Exception:
            out[name] = None
            degraded.append(name)
    if degraded:
        out["degraded"] = degraded
    return out


def _cache_count(cache: Any, method: str) -> int | None:
    """G3-7 字段级降级: 单计数器读取失败返回 None, 不拖塌整段。"""
    count = 0
    degraded = False
    try:
        count = int(getattr(cache, method)())
    except Exception:
        logger.debug("Cache 计数器 %s 读取失败，按未知降级", method, exc_info=True)
        degraded = True
    if degraded:
        return None
    return count


def _len_call(obj: Any, method: str) -> int | None:
    """G3-7 字段级降级: len(x.method()) 失败返回 None。"""
    length = 0
    degraded = False
    try:
        length = len(getattr(obj, method)())
    except Exception:
        logger.debug("Cache 集合 %s 长度读取失败，按未知降级", method, exc_info=True)
        degraded = True
    if degraded:
        return None
    return length


def _safe_cache(cache: Any) -> dict[str, Any]:
    if cache is None:
        return {"available": False}
    try:
        backing = getattr(cache, "has_backing", None)
        if callable(backing):
            has_backing = bool(backing())
        elif backing is None:
            has_backing = False
        else:
            has_backing = bool(backing)
        # G3-7 字段级降级: 计数器逐个兜底, 单点漂移不整段塌。
        counts: dict[str, int | None] = {
            "orders_total": _cache_count(cache, "orders_total_count"),
            "orders_open": _cache_count(cache, "orders_open_count"),
            "orders_closed": _cache_count(cache, "orders_closed_count"),
            "orders_inflight": _cache_count(cache, "orders_inflight_count"),
            "orders_emulated": _cache_count(cache, "orders_emulated_count"),
            "positions_total": _cache_count(cache, "positions_total_count"),
            "positions_open": _cache_count(cache, "positions_open_count"),
            "positions_closed": _cache_count(cache, "positions_closed_count"),
            "instruments": _len_call(cache, "instruments"),
            "accounts": _len_call(cache, "accounts"),
        }
        out: dict[str, Any] = {"available": True, "has_backing": has_backing, **counts}
        degraded = [k for k, v in counts.items() if v is None]
        if degraded:
            out["degraded"] = degraded
        return out
    except Exception:
        # 段级兜底网保留: cache 本身是奇形对象(连 has_backing 都读不出)才降级。
        return {"available": False}


def _client_id_str(cid: Any) -> str:
    ident = _ident_str(cid)
    return ident if ident is not None else ""


def _client_connected(client: Any) -> bool | None:
    """每客户端连接灯。NT 1.231 读 ``client.is_connected`` 属性。

    ``DataEngine.check_connected()`` / ``ExecutionEngine.check_connected()``
    是无参聚合（全部 client 已连接），**不能** ``check_connected(ClientId)``，
    带参调用会 TypeError，诊断行 ``connected`` 恒为 null。
    """
    if client is None:
        return None
    flag: Any = None
    readable = True
    try:
        flag = client.is_connected
    except AttributeError:
        logger.debug("客户端无 is_connected 属性（NT 版本漂移？），按未知降级")
        readable = False
    except Exception:
        logger.warning("客户端 is_connected 读取失败，按未知降级", exc_info=True)
        readable = False
    if not readable:
        return None
    if isinstance(flag, bool):
        return flag
    if callable(flag):
        connected: bool | None = None
        degraded = False
        try:
            connected = bool(flag())
        except Exception:
            logger.warning("客户端 is_connected() 调用失败，按未知降级", exc_info=True)
            degraded = True
        if degraded:
            return None
        return connected
    coerced: bool | None = None
    degraded = False
    try:
        coerced = bool(flag)
    except Exception:
        logger.warning("客户端 is_connected 布尔化失败，按未知降级", exc_info=True)
        degraded = True
    if degraded:
        return None
    return coerced


def _client_rows(engine: Any) -> list[dict[str, Any]] | None:
    if engine is None:
        return None
    raw: Any = None
    registry_failed = False
    try:
        from my_trader_pkg.common.nt_compat import execution_client_registry

        raw = execution_client_registry(engine)
    except Exception:
        logger.warning("NT 客户端注册表读取失败，客户端段按不可用降级", exc_info=True)
        registry_failed = True
    if registry_failed:
        return None
    rows: list[dict[str, Any]] = []
    for cid, client in raw.items():
        rows.append(
            {
                "client_id": _client_id_str(cid),
                "connected": _client_connected(client),
                "state": _enum_name(getattr(client, "state", None)),
            }
        )
    return rows


def _safe_clients(kernel: Any) -> dict[str, Any]:
    if kernel is None:
        return {"available": False, "data": [], "exec": []}
    try:
        data_rows = _client_rows(getattr(kernel, "data_engine", None))
        exec_rows = _client_rows(getattr(kernel, "exec_engine", None))
        if data_rows is None and exec_rows is None:
            return {"available": False, "data": [], "exec": []}
        return {
            "available": True,
            "data": data_rows if data_rows is not None else [],
            "exec": exec_rows if exec_rows is not None else [],
        }
    except Exception:
        return {"available": False, "data": [], "exec": []}


def _queue_sizes(engine: Any, methods: tuple[str, ...]) -> dict[str, int | None] | None:
    if engine is None:
        return None
    out: dict[str, int | None] = {}
    hit = False
    for name in methods:
        fn = getattr(engine, name, None)
        if not callable(fn):
            continue
        hit = True
        key = name.removesuffix("_qsize")
        try:
            out[key] = int(fn())
        except Exception:
            out[key] = None
    return out if hit else None


def _safe_live_queues(kernel: Any) -> dict[str, Any]:
    if kernel is None:
        return {"available": False, "data_engine": None, "exec_engine": None}
    try:
        data_q = _queue_sizes(
            getattr(kernel, "data_engine", None),
            ("data_qsize", "req_qsize", "res_qsize"),
        )
        exec_q = _queue_sizes(
            getattr(kernel, "exec_engine", None),
            ("cmd_qsize", "exec_qsize", "evt_qsize", "data_qsize"),
        )
        if data_q is None and exec_q is None:
            return {"available": False, "data_engine": None, "exec_engine": None}
        return {"available": True, "data_engine": data_q, "exec_engine": exec_q}
    except Exception:
        return {"available": False, "data_engine": None, "exec_engine": None}


def _len_of(obj: Any, name: str) -> int | None:
    attr = getattr(obj, name, None)
    if attr is None:
        return None
    length = 0
    degraded = False
    try:
        items = attr() if callable(attr) else attr
        length = len(items)
    except Exception:
        logger.debug("msgbus 集合 %s 长度读取失败，按未知降级", name, exc_info=True)
        degraded = True
    if degraded:
        return None
    return length


def _safe_msgbus(msgbus: Any) -> dict[str, Any]:
    if msgbus is None:
        return {"available": False}
    try:
        topic_count = _len_of(msgbus, "topics")
        sub_count = _len_of(msgbus, "subscriptions")
        if topic_count is None or sub_count is None:
            return {"available": False}
        return {
            "available": True,
            "topic_count": int(topic_count or 0),
            "subscription_count": int(sub_count or 0),
        }
    except Exception:
        return {"available": False}


__all__ = [
    "KERNEL_SNAPSHOT_SCHEMA_VERSION",
    "KernelSnapshotError",
    "SCHEMA_VERSION",
    "collect_kernel_snapshot",
    "empty_snapshot",
]

KERNEL_SNAPSHOT_SCHEMA_VERSION = SCHEMA_VERSION
