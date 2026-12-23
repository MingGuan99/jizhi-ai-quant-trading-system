"""运行期策略控制器（NT rc8 ``Controller``）：引擎运行中新建策略的唯一入口.

rc8 ``LiveNode.add_strategy`` 在 ``run_async`` 期间被拒；建节点时经
``LiveNodeBuilder.with_controller`` 挂一个 ``Controller``，运行中即可经
``create_strategy_from_config`` 新建策略。设计见
``docs/architecture/策略市场免重启部署网格模板_方案_20261220.md`` §1.4 / §2.1。

- :class:`RuntimeStrategyController`：``on_start`` 把自身与事件循环线程登记为活动
  控制器，``on_stop`` 注销；不订阅任何数据、不新建任何策略——无部署时零行为。
- :class:`PrebuiltStrategyShim`：``create_strategy_from_config`` 只收配置；shim 的
  ``__new__`` 从单槽交接位取走**现有策略工厂预建好的实例**，从而复用启动期同一套
  工厂与 ``ensure_strategy_assemblable``，不另写构造路径。rc8 ``StrategyConfig`` 会丢弃
  未知字段，无法经配置携带 token；新建只允许在事件循环线程同步进行，单槽不会并发。
- :func:`create_prebuilt_strategy`：硬闸——只接受**纸交易路由已就绪**的策略
  （``adapters/common/paper_pinned_strategies.paper_routing_unready_reason`` 为 ``None``：
  已钉定、钉定的 Sandbox 客户端确实在本节点装配、实盘端最后一跳拒单已装好），否则一律
  拒绝；只允许在活动控制器的事件循环线程调用。本 PR 无任何装配方声明就绪，生产中
  新建恒被拒（fail-closed），由后续 PR 接线后才可用。
- NT 已登记但新建/启动中途抛错时尽力停并移除该策略，不留受限入口管不到的孤儿。
- 启停只经本模块的受限包装（只作用于经本模块新建的策略），不对外暴露裸 ``Controller``，
  避免任何调用方借控制器停/删/市价退出启动期的实盘策略。停过的策略经 ``resume()``
  重启（rc8 不允许 STOPPED→START），**不会重跑 ``on_start``**：运行期策略须实现
  ``on_resume`` 恢复订阅与布单。

本模块只提供挂载、新建与受限启停；钉定包装、风控补挂、范围校验由部署器负责。
"""

from __future__ import annotations

import logging
import threading
from importlib import import_module
from typing import Any

from nautilus_trader.trading import Controller

from my_trader_pkg.adapters.common.paper_pinned_strategies import paper_routing_unready_reason

logger = logging.getLogger(__name__)

#: ``ImportableControllerConfig`` 的类路径（NT 按路径导入并实例化）。
CONTROLLER_PATH = "my_trader_pkg.engine.runtime_strategy_controller:RuntimeStrategyController"
#: Controller 配置类路径（无自定义字段，用 NT 公共 ``DataActorConfig``）。
CONTROLLER_CONFIG_PATH = "nautilus_trader.common:DataActorConfig"
#: shim 类路径与其配置类路径（配置为空，实例经单槽交接）。
SHIM_PATH = "my_trader_pkg.engine.runtime_strategy_controller:PrebuiltStrategyShim"
SHIM_CONFIG_PATH = "nautilus_trader.trading:StrategyConfig"

_lock = threading.Lock()
_active: dict[str, Any] = {}
#: 单槽交接位：``create_prebuilt_strategy`` 放入、shim 取走；调用返回后必为空。
_handoff: dict[str, Any] = {}
_SLOT = "pending"
#: 经本模块新建的策略（strategy_id → 实例）；受限启停只认这里的条目。
_created: dict[str, Any] = {}


class RuntimeStrategyControllerUnavailable(RuntimeError):
    """活动控制器不存在，或调用不在其事件循环线程。"""


class RuntimeStrategyController(Controller):
    """引擎运行期新建策略的控制器；自身不处理任何数据。"""

    def on_start(self) -> None:
        self._register()
        logger.info("运行期策略控制器已就绪（无部署时不新建任何策略）")

    def on_resume(self) -> None:
        self._register()

    def _register(self) -> None:
        with _lock:
            previous = _active.get("controller")
            _active["controller"] = self
            _active["thread_ident"] = threading.get_ident()
            if previous is not self:
                # 换了节点：上一个节点新建的策略不归本控制器管。
                _created.clear()
        if previous is not None and previous is not self:
            logger.warning("运行期策略控制器被新节点覆盖（同进程不应有两个挂控制器的节点）")

    def on_stop(self) -> None:
        with _lock:
            if _active.get("controller") is self:
                _active.clear()
                _created.clear()
        logger.info("运行期策略控制器已停止")


class PrebuiltStrategyShim:
    """``create_strategy_from_config`` 的类路径落点：交还预建实例，自身永不实例化。"""

    def __new__(cls, config: Any = None) -> Any:
        with _lock:
            strategy = _handoff.pop(_SLOT, None)
        if strategy is None:
            raise RuntimeError("运行期策略交接位为空：shim 只能经 create_prebuilt_strategy 触发")
        return strategy


def controller_config() -> Any:
    """挂载用的 ``ImportableControllerConfig``；配置类导入失败时给出明确错误。"""

    from nautilus_trader.trading import ImportableControllerConfig

    module_name, _, attr = CONTROLLER_CONFIG_PATH.partition(":")
    if getattr(import_module(module_name), attr, None) is None:
        raise RuntimeError(f"运行期策略控制器配置类不可导入: {CONTROLLER_CONFIG_PATH}")
    return ImportableControllerConfig(
        controller_path=CONTROLLER_PATH,
        config_path=CONTROLLER_CONFIG_PATH,
        config={},
    )


def controller_ready() -> bool:
    """活动控制器是否就绪（节点已启动且挂了控制器）。"""

    with _lock:
        return _active.get("controller") is not None


def _require_loop_thread() -> Any:
    with _lock:
        controller = _active.get("controller")
        thread_ident = _active.get("thread_ident")
    if controller is None:
        raise RuntimeStrategyControllerUnavailable(
            "运行期策略控制器未就绪（引擎未挂载或尚未启动），无法操作运行期策略"
        )
    if thread_ident != threading.get_ident():
        raise RuntimeStrategyControllerUnavailable("运行期策略操作只允许在引擎事件循环线程调用")
    return controller


def create_prebuilt_strategy(strategy: Any, *, start: bool) -> Any:
    """把工厂预建且已钉定纸交易的策略经活动控制器加入运行中的节点，返回 NT ``StrategyId``。

    ``start=False`` 只登记不启动（重启恢复为「已停止」用）。失败时交接位不留残余。
    """

    controller = _require_loop_thread()
    strategy_id = str(getattr(strategy, "strategy_id", "") or "")
    unready = paper_routing_unready_reason(strategy_id)
    if unready is not None:
        raise PermissionError(f"运行期控制器拒绝新建（只允许纸交易策略）：{unready}")
    if not _state_name(strategy).endswith("PRE_INITIALIZED"):
        # 已登记过的实例（如启动期策略本身）不得交给控制器：失败清理会按 id 停/删它。
        raise PermissionError(f"策略 {strategy_id!r} 不是未登记的新实例，运行期控制器拒绝新建")
    from nautilus_trader.trading import ImportableStrategyConfig

    with _lock:
        if _SLOT in _handoff:
            raise RuntimeError("运行期策略交接位被占用（上一次新建未清理），拒绝新建")
        if strategy_id in _created:
            raise ValueError(f"运行期策略 {strategy_id} 已存在，拒绝重复新建")
        _handoff[_SLOT] = strategy
    created_id: Any = None
    try:
        created_id = controller.create_strategy_from_config(
            ImportableStrategyConfig(
                strategy_path=SHIM_PATH,
                config_path=SHIM_CONFIG_PATH,
                config={},
            ),
            start,
        )
        if str(created_id) != strategy_id:
            raise RuntimeError(
                f"NT 登记的策略 id {created_id} 与钉定 id {strategy_id} 不一致，拒绝新建"
            )
    except BaseException:
        _discard_partially_created(controller, strategy, strategy_id, created_id)
        raise
    finally:
        with _lock:
            _handoff.pop(_SLOT, None)
    with _lock:
        _created[strategy_id] = strategy
    return created_id


def _state_name(strategy: Any) -> str:
    """NT 组件状态名（如 ``PRE_INITIALIZED``）；读不到时返回空串（按「非新实例」处理）。"""

    read_state = getattr(strategy, "state", None)
    if not callable(read_state):
        return ""
    state = read_state()
    return str(getattr(state, "name", state))


def _discard_partially_created(
    controller: Any, strategy: Any, strategy_id: str, created_id: Any
) -> None:
    """NT 已登记本实例却在新建/启动中途抛错时，尽力停并移除，避免孤儿策略。

    入口已保证传入的是 PRE_INITIALIZED 新实例，所以状态离开 PRE_INITIALIZED 只可能是本次
    调用里被 NT 登记；同 id 撞上启动期策略时本实例未登记，不得按 id 移除别人的策略。
    移除优先按 NT 返回的 id。清理失败只告警，原异常照常抛出。
    """

    state_name = _state_name(strategy)
    if not state_name:
        logger.warning("运行期策略新建失败且无法读取实例状态，跳过清理: %s", strategy_id)
        return
    if state_name.endswith("PRE_INITIALIZED"):
        return
    target = created_id if created_id is not None else strategy.strategy_id
    try:
        if strategy.is_running():
            controller.stop_strategy(target)
        controller.remove_strategy(target)
    except Exception:
        logger.error(
            "运行期策略 %s 新建失败后清理未完成，可能残留于节点", strategy_id, exc_info=True
        )
        return
    logger.warning("运行期策略 %s 新建失败，已停止并移除", strategy_id)


def _created_strategy(strategy_id: str) -> tuple[Any, Any]:
    controller = _require_loop_thread()
    with _lock:
        strategy = _created.get(str(strategy_id))
    if strategy is None:
        raise PermissionError(f"策略 {strategy_id!r} 不是运行期控制器新建的策略，拒绝操作")
    return controller, strategy


def start_strategy(strategy_id: str) -> None:
    """启动运行期策略：从未启动的走 ``start``，Controller 停过的走 ``resume``。"""

    controller, strategy = _created_strategy(strategy_id)
    if strategy.is_running():
        return
    if strategy.is_stopped():
        strategy.resume()
        return
    state_name = _state_name(strategy)
    if not state_name.endswith("READY"):
        raise RuntimeError(f"运行期策略 {strategy_id} 当前状态 {state_name} 不可启动")
    controller.start_strategy(strategy.strategy_id)


def stop_strategy(strategy_id: str) -> None:
    """停止运行期策略（策略自身 ``on_stop`` 负责撤单/平仓）。"""

    controller, strategy = _created_strategy(strategy_id)
    controller.stop_strategy(strategy.strategy_id)


def remove_strategy(strategy_id: str) -> None:
    """移除运行期策略（须先停止，保证 ``on_stop`` 撤单已执行）；钉定登记保留到进程结束。"""

    controller, strategy = _created_strategy(strategy_id)
    state_name = _state_name(strategy)
    if not (state_name.endswith("STOPPED") or state_name.endswith("READY")):
        raise RuntimeError(
            f"运行期策略 {strategy_id} 当前状态 {state_name or '未知'}，须先停止再移除"
        )
    controller.remove_strategy(strategy.strategy_id)
    with _lock:
        _created.pop(str(strategy_id), None)


__all__ = [
    "CONTROLLER_PATH",
    "PrebuiltStrategyShim",
    "RuntimeStrategyController",
    "RuntimeStrategyControllerUnavailable",
    "controller_config",
    "controller_ready",
    "create_prebuilt_strategy",
    "remove_strategy",
    "start_strategy",
    "stop_strategy",
]
