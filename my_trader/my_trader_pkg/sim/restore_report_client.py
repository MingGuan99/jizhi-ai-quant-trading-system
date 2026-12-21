"""SPEC §8.4 paper/MC 启动报告客户端（rc7 专用；1.231 不启用）。

**定案**（`.trae/rules/single_machine_upgrade_ruling.md` §8.4）：同一节点内，
官方 Sandbox 负责账户初始化与全部模拟交易；每个实际 venue 配一个 Python
**启动报告客户端**（技术 venue ``RESTORE_<VENUE>``），只在启动
``_generate_mass_status`` 返回已验证账本的 ``PositionStatusReport``，由 NT 对账
合成恢复订单、持仓与 Portfolio；执行引擎（仅 paper/MC）需
``generate_missing_orders=True``、``filter_position_reports=False``。

本模块提供：

- 纯逻辑 :func:`build_restore_mass_status`（快照 → ``ExecutionMassStatus``，双栈可测）；
- rc7 动态类（config/client/factory，延迟构造；1.231 上任何构造/注册显式失败）；
- 注册入口 :func:`register_restore_report_clients`：按 venue 调
  ``builder.add_exec_client("RESTORE_<VENUE>", factory, config,
  routing=RoutingConfig(default=False, venues=["RESTORE_<VENUE>"]))``；
- 报告客户端约束（SPEC §8.4 钩子行）：``_handles_order_venue=False``、
  ``_provides_bulk_position_coverage=False``、submit/cancel/modify 抛配置错误、
  不发 AccountState。

**1.231 行为**：wheel 无 ``nautilus_trader.live.clients`` ⇒
:func:`is_rc7_restore_report_client_available` 为 False，注册入口显式
``RuntimeError``；1.231 生产/门禁继续使用 ``sim/restorable_sandbox`` 旧路径。
"""

from __future__ import annotations

import logging
import types
from dataclasses import dataclass
from decimal import Decimal
from importlib import import_module
from importlib.util import find_spec
from typing import Any

from my_trader_pkg.sim.restorable_sandbox import build_position_status_reports

logger = logging.getLogger("paper.restore.report_client")

#: rc7 Python adapter client 协议模块（与 paper 执行客户端/报告客户端共用）。
RC7_PYTHON_CLIENT_MODULE = "nautilus_trader.live.clients"

#: 1.231 上任何构造/注册入口的显式失败文案（不静默降级为旧路径）。
RC7_RESTORE_REPORT_UNAVAILABLE_MESSAGE = (
    "rc7 启动报告客户端不可用：当前 runtime 没有 "
    f"{RC7_PYTHON_CLIENT_MODULE}（1.231 无 Python adapter client 协议）。"
    "SPEC §8.4 报告客户端只在 NT 2.0.0rc7 启用；1.231 继续使用 "
    "sim/restorable_sandbox 旧恢复路径，禁止降级注册。"
)

#: 报告客户端禁止委托的显式错误（SPEC §8.4：任何 submit/cancel/modify 抛配置错误并关闭准入）。
RESTORE_REPORT_SNAPSHOT_NOT_VERIFIED_MESSAGE = (
    "启动报告客户端只接受已验证账本（RestoreSnapshot.status==READY 且 restorable=True）："
    "当前快照未通过验证，拒绝注册/上报（禁止用降级快照冒充恢复真相）。"
)

RESTORE_REPORT_CLIENT_ORDER_FORBIDDEN = (
    "RESTORE_* 启动报告客户端只提供启动对账报告，禁止委托："
    "submit/cancel/modify 显式 fail-closed（撮合归官方 Sandbox，不由报告客户端承担）。"
)


def _is_verified_restore_snapshot(snapshot: Any) -> bool:
    """快照是否已验证（status==READY 且 restorable=True）。"""

    if snapshot is None or not getattr(snapshot, "restorable", False):
        return False
    return str(getattr(snapshot, "status", "")) == "READY"


def is_rc7_restore_report_client_available() -> bool:
    """当前 runtime 是否提供 rc7 Python adapter client 协议（1.231 → False）。"""

    return find_spec(RC7_PYTHON_CLIENT_MODULE) is not None


def _require_rc7_client_module() -> Any:
    if not is_rc7_restore_report_client_available():
        raise RuntimeError(RC7_RESTORE_REPORT_UNAVAILABLE_MESSAGE)
    return import_module(RC7_PYTHON_CLIENT_MODULE)


def _require_rc7_config_base() -> Any:
    live = import_module("nautilus_trader.live")
    config_base = getattr(live, "ExecutionClientConfig", None)
    if config_base is None:
        raise RuntimeError(
            "rc7 启动报告客户端契约漂移：nautilus_trader.live 缺少 ExecutionClientConfig"
        )
    return config_base


# ---------------------------------------------------------------------------
# 纯逻辑：快照 → ExecutionMassStatus（双栈可测，不依赖 rc7 类装配）
# ---------------------------------------------------------------------------
def build_restore_mass_status(
    *,
    snapshot: Any,
    venue: str,
    account_id: str,
    ts: int,
) -> Any:
    """快照 → 本 venue 的 ``ExecutionMassStatus``（顶层 venue=``RESTORE_<venue>``）。

    报告内容按 SPEC §8.4：顶层 venue 为技术 venue ``RESTORE_<VENUE>``；内层
    ``instrument_id`` 保持真实 ``600000.SH``；只含持仓报告，订单/逐笔列表为空；
    持仓数量整数、均价有限且为正（构造失败单标的记 warning，不炸整次对账）。
    """

    from nautilus_trader.model import AccountId, ClientId, ExecutionMassStatus, Venue

    report_venue = f"RESTORE_{venue}".upper()
    mass = ExecutionMassStatus(
        ClientId(report_venue), AccountId(account_id), Venue(report_venue), ts
    )
    reports = build_position_status_reports(
        snapshot=snapshot,
        venue=venue,
        account_id=AccountId(account_id),
        ts=ts,
    )
    if reports:
        mass.add_position_reports(reports)
    logger.info(
        "启动报告客户端: venue=%s 上报 %d 条持仓报告 (快照 %d 条)",
        report_venue,
        len(reports),
        len(getattr(snapshot, "positions", ()) or ()),
    )
    return mass


# ---------------------------------------------------------------------------
# rc7 动态类（1.231 不构造；避免导入期依赖 rc7 协议）
# ---------------------------------------------------------------------------
class _RestoreReportClientMixin:
    #: rc7 ExecutionClient 注入，Mixin 仅声明类型供 mypy 识别。
    account_id: Any
    clock: Any

    """报告客户端骨架行为（与 rc7 ``ExecutionClient`` 按 MRO 组合）。"""

    def __init__(self, *, restore_snapshot: Any, real_venue: str, **kwargs: Any) -> None:
        self._restore_snapshot = restore_snapshot
        self._real_venue = str(real_venue).upper()
        super().__init__(**kwargs)

    @property
    def restore_snapshot(self) -> Any:
        return self._restore_snapshot

    async def _connect(self) -> None:
        logger.info(
            "启动报告客户端已连接（本地、无网络）: venue=%s account=%s",
            self._real_venue,
            getattr(self, "account_id", None),
        )

    async def _disconnect(self) -> None:
        logger.info("启动报告客户端已断开: venue=%s", self._real_venue)

    def _handles_order_venue(self, venue: Any) -> bool:
        """报告客户端不接管任何订单 venue（SPEC §8.4 固定为 False）。"""

        return False

    def _provides_bulk_position_coverage(self, instrument_id: Any) -> bool:
        """报告客户端只在启动对账上报一次，不声称持续持仓覆盖。"""

        return False

    async def _generate_mass_status(self, lookback_mins: Any) -> Any:
        """启动对账入口：返回快照持仓报告（NT 据此合成恢复订单/持仓/Portfolio）。"""

        return build_restore_mass_status(
            snapshot=self._restore_snapshot,
            venue=self._real_venue,
            account_id=str(self.account_id),
            ts=self.clock.timestamp_ns(),
        )

    async def _submit_order(self, command: Any) -> None:
        raise RuntimeError(RESTORE_REPORT_CLIENT_ORDER_FORBIDDEN)

    async def _submit_order_list(self, command: Any) -> None:
        raise RuntimeError(RESTORE_REPORT_CLIENT_ORDER_FORBIDDEN)

    async def _modify_order(self, command: Any) -> None:
        raise RuntimeError(RESTORE_REPORT_CLIENT_ORDER_FORBIDDEN)

    async def _cancel_order(self, command: Any) -> None:
        raise RuntimeError(RESTORE_REPORT_CLIENT_ORDER_FORBIDDEN)

    async def _cancel_all_orders(self, command: Any) -> None:
        raise RuntimeError(RESTORE_REPORT_CLIENT_ORDER_FORBIDDEN)

    async def _generate_order_status_reports(self, command: Any) -> Any:
        return []

    async def _generate_fill_reports(self, command: Any) -> Any:
        return []

    async def _generate_position_status_reports(self, command: Any) -> Any:
        return []


def _create_factory_mixin() -> type[Any]:
    """rc7 工厂 mixin（``create`` 晚绑定 client 类与 model 类型）。"""

    class _RestoreReportFactoryMixin:
        @staticmethod
        def create(
            *,
            name: str,
            config: Any,
            cache: Any,
            clock: Any,
            trader_id: Any,
        ) -> Any:
            model = import_module("nautilus_trader.model")
            client_cls = get_restore_report_client_classes()[1]
            return client_cls(
                name=name,
                config=config,
                cache=cache,
                clock=clock,
                trader_id=trader_id,
                venue=model.Venue(str(config.report_venue)),
                account_id=model.AccountId(str(config.restore_account_id)),
                account_type=model.AccountType.CASH,
                oms_type=model.OmsType.NETTING,
                restore_snapshot=config.restore_snapshot,
                real_venue=str(config.real_venue),
            )

    return _RestoreReportFactoryMixin


_CLASSES: tuple[type[Any], type[Any], type[Any]] | None = None


def get_restore_report_client_classes() -> tuple[type[Any], type[Any], type[Any]]:
    """返回 rc7 动态类 ``(Config, Client, Factory)``；1.231 → 显式 RuntimeError。"""

    global _CLASSES
    if _CLASSES is not None:
        return _CLASSES
    module = _require_rc7_client_module()
    config_base = _require_rc7_config_base()
    exec_client_base = getattr(module, "ExecutionClient", None)
    exec_factory_base = getattr(module, "ExecutionClientFactory", None)
    if exec_client_base is None or exec_factory_base is None:
        raise RuntimeError(
            "rc7 启动报告客户端契约漂移：live.clients 缺少 ExecutionClient / ExecutionClientFactory"
        )

    def _config_body(namespace: dict[str, Any]) -> None:
        def _init(
            self: Any,
            *,
            restore_snapshot: Any,
            real_venue: str,
            restore_account_id: str,
            report_venue: str,
            **kwargs: Any,
        ) -> None:
            config_base.__init__(self, **kwargs)
            self.restore_snapshot = restore_snapshot
            self.real_venue = str(real_venue).upper()
            self.restore_account_id = str(restore_account_id)
            self.report_venue = str(report_venue).upper()

        namespace["__init__"] = _init

    config_cls = types.new_class("RestoreReportClientConfig", (config_base,), {}, _config_body)
    client_cls = types.new_class(
        "RestoreReportExecutionClient", (_RestoreReportClientMixin, exec_client_base), {}
    )
    factory_cls = types.new_class(
        "RestoreReportClientFactory", (_create_factory_mixin(), exec_factory_base), {}
    )
    _CLASSES = (config_cls, client_cls, factory_cls)
    return _CLASSES


@dataclass(frozen=True)
class RestoreReportRegistration:
    """一个 venue 的报告客户端装配单元（name/factory/config/routing）。"""

    name: str
    real_venue: str
    factory: Any
    config: Any
    routing: Any


def build_restore_report_registrations(
    snapshot: Any,
    *,
    venues: list[str] | None = None,
) -> list[RestoreReportRegistration]:
    """按快照持仓 venue 构造 ``RESTORE_<VENUE>`` 报告客户端注册单元；1.231 → RuntimeError。"""

    if not _is_verified_restore_snapshot(snapshot):
        # SPEC §8.4「只返回已验证账本」：客户端/注册入口自身 fail-closed，
        # 不依赖调用方（run_paper_portfolio）的门控（审计 P2-1）。
        raise RuntimeError(RESTORE_REPORT_SNAPSHOT_NOT_VERIFIED_MESSAGE)
    if not is_rc7_restore_report_client_available():
        raise RuntimeError(RC7_RESTORE_REPORT_UNAVAILABLE_MESSAGE)
    holdings = [p for p in (getattr(snapshot, "positions", ()) or ())]
    if not holdings:
        return []
    # 业务账户仅用于 manifest（snapshot.account_id）；报告客户端账户**逐 venue**
    # 与 Sandbox 相同（E2E F1：统一业务账户会被 rc7 归一为单账户，禁止）。
    for venue in venues or ():
        if not str(venue).strip():
            raise RuntimeError("启动报告客户端 venue 为空")
    if venues is None:
        venues = sorted({str(p.venue).upper() for p in holdings if getattr(p, "venue", "")})
    config_cls, _client_cls, factory_cls = get_restore_report_client_classes()
    routing_cls: Any = import_module("nautilus_trader.live").RoutingConfig

    registrations: list[RestoreReportRegistration] = []
    for venue in venues:
        venue = str(venue).upper()
        if not venue:
            continue
        name = f"RESTORE_{venue}"
        config = config_cls(
            restore_snapshot=snapshot,
            real_venue=venue,
            restore_account_id=f"{venue}-001",
            report_venue=name,
        )
        registrations.append(
            RestoreReportRegistration(
                name=name,
                real_venue=venue,
                factory=factory_cls(),
                config=config,
                routing=routing_cls(default=False, venues=[name]),
            )
        )
    return registrations


def register_restore_report_clients(
    builder: Any,
    snapshot: Any,
    *,
    venues: list[str] | None = None,
) -> list[str]:
    """在 rc7 ``LiveNodeBuilder`` 上注册 ``RESTORE_*`` 报告客户端（只登记，不 start）。

    SPEC §8.4 固定接线：``add_exec_client("RESTORE_SH", factory, config,
    routing=RoutingConfig(default=False, venues=["RESTORE_SH"]))``；禁止用
    ``add_simulated_exec_client``（那只接受原生 sandbox 工厂）。
    """

    if not is_rc7_restore_report_client_available():
        raise RuntimeError(RC7_RESTORE_REPORT_UNAVAILABLE_MESSAGE)
    registrations = build_restore_report_registrations(snapshot, venues=venues)
    for reg in registrations:
        builder.add_exec_client(reg.name, reg.factory, reg.config, routing=reg.routing)
        logger.info(
            "启动报告客户端已注册: name=%s real_venue=%s account=%s",
            reg.name,
            reg.real_venue,
            reg.config.restore_account_id,
        )
    return [reg.name for reg in registrations]


def quantize_starting_cash(value: Decimal) -> Decimal:
    """装配值量化（与报告/合成单同一 tick 口径由调用方保证；此处只做两位小数）。"""

    return value.quantize(Decimal("0.01"))


__all__ = [
    "RC7_PYTHON_CLIENT_MODULE",
    "RC7_RESTORE_REPORT_UNAVAILABLE_MESSAGE",
    "RESTORE_REPORT_CLIENT_ORDER_FORBIDDEN",
    "RestoreReportRegistration",
    "build_restore_mass_status",
    "build_restore_report_registrations",
    "get_restore_report_client_classes",
    "is_rc7_restore_report_client_available",
    "quantize_starting_cash",
    "register_restore_report_clients",
]
