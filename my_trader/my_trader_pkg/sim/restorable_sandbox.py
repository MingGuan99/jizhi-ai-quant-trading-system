"""R2-02 T02 · 可恢复 Sandbox 执行客户端 + 装配工厂.

设计依据：``docs/R2-02_paper跨日恢复方案设计_20260918.md`` §3.3 / §3.7 / §7 T02。

机制（方案 B，**不伪造 OrderFilled**）：把 carryover 账本当作「venue 真相」，
在 NT 官方**启动对账**通道上返回 ``PositionStatusReport``；执行引擎在
``LiveExecEngineConfig.generate_missing_orders=True`` 时自行合成 RECONCILIATION
对账单落 cache/Portfolio（NT ``live/execution_engine.py:3563`` 打
``tags=["RECONCILIATION"]``、:3608 置 ``reconciliation=True``）。

**继承基线必须是 ``TolerantSandboxExecutionClient``**（``engine/sandbox_guard.py:199``），
不是裸 ``SandboxExecutionClient`` —— 后者是「全推安全开闸」前的形态，直接继承会
丢掉「未注册标的行情不进撮合」的容错闸，回退成全推池外标的秒杀引擎的旧事故
（2026-08-28）。本模块只**追加** ``generate_position_status_reports`` 一个覆写点，
提交/撮合/容错行为全部继承。
"""

from __future__ import annotations

import asyncio
import logging
import time
from decimal import Decimal, InvalidOperation
from importlib import import_module
from typing import Any

# NT model/report symbols are resolved at runtime (layout differs between the
# pinned 1.231 wheel and rc7); the explicit ``Any`` declarations keep them
# usable in annotations below.
UUID4: Any
PositionStatusReport: Any
PositionSide: Any
InstrumentId: Any
Quantity: Any
try:  # NT 1.x module layout
    UUID4 = import_module("nautilus_trader.core").UUID4
    PositionStatusReport = import_module("nautilus_trader.execution.reports").PositionStatusReport
    PositionSide = import_module("nautilus_trader.model").PositionSide
    InstrumentId = import_module("nautilus_trader.model").InstrumentId
    Quantity = import_module("nautilus_trader.model").Quantity
except ModuleNotFoundError:  # NT 2.x public flat model API
    # rc7 flat model API (these top-level exports do not exist on the pinned
    # 1.231 wheel); resolved dynamically to keep the probe a runtime check.
    _nt_core_mod = import_module("nautilus_trader.core")
    _nt_model_mod = import_module("nautilus_trader.model")
    UUID4 = _nt_core_mod.UUID4
    PositionSide = _nt_model_mod.PositionSide
    PositionStatusReport = _nt_model_mod.PositionStatusReport
    InstrumentId = _nt_model_mod.InstrumentId
    Quantity = _nt_model_mod.Quantity

from my_trader_pkg.engine.sandbox_guard import TolerantSandboxExecutionClient
from my_trader_pkg.engine.sandbox_compat import (
    native_factory,
    restorable_factory_unavailable_reason,
    supports_python_restorable_factory,
)
from my_trader_pkg.paper_restore import RestoreSnapshot

logger = logging.getLogger("paper.restore.sandbox")


def _avg_px_open(avg_px: Any) -> Decimal | None:
    """账本加权成本 → ``avg_px_open``：非有限/<=0 一律 None（让 NT 回退 last-quote）。

    与 ``adapters/xtquant/xttrader_reconcile.py:952-963`` 同款纪律：回退是**降级**，
    用 0 当成本是**错误数据**（未实现盈亏 / NAV / DailyLossGuard 全失真）。
    """
    try:
        value = float(avg_px)
    except (TypeError, ValueError, OverflowError):
        return None
    if not (value > 0) or value == float("inf"):
        return None
    try:
        return Decimal(str(value))
    except InvalidOperation:
        return None


def build_position_status_reports(
    *,
    snapshot: RestoreSnapshot | None,
    venue: str,
    account_id: Any,
    ts: int,
) -> list[PositionStatusReport]:
    """快照 → 本 venue 的 ``PositionStatusReport`` 列表（纯逻辑，可脱离 NT 装配环境测）。

    基类返回 ``[]``（Sandbox 无 venue 侧持仓），这正是「冷启动恒空仓」的根因；
    恢复态下改报账本净仓，引擎据此合成对账单把持仓落回 cache/Portfolio。
    非本 venue 标的不上报（跨所上报会让别的所的引擎收到本所持仓）。
    """
    if snapshot is None or not snapshot.positions:
        return []
    reports: list[PositionStatusReport] = []
    for pos in snapshot.positions:
        if pos.venue != venue:
            continue
        try:
            qty = abs(float(pos.open_qty))
        except (TypeError, ValueError):
            logger.warning("恢复对账跳过非法持仓量: %s", pos.instrument_id)
            continue
        if not qty > 0:
            continue
        try:
            reports.append(
                PositionStatusReport(
                    account_id=account_id,
                    instrument_id=InstrumentId.from_str(pos.instrument_id),
                    position_side=PositionSide.LONG,
                    quantity=Quantity.from_int(int(qty)),
                    report_id=UUID4(),
                    ts_last=ts,
                    ts_init=ts,
                    avg_px_open=_avg_px_open(pos.avg_px),
                )
            )
        except Exception as e:  # 单标的构造失败不炸整次对账（BLE001 已全局 ignore）
            logger.warning("恢复对账报告构造失败 (%s): %s", pos.instrument_id, e)
    logger.info(
        "启动对账: venue=%s 上报 %d 条持仓报告 (快照持仓 %d 条)",
        venue,
        len(reports),
        len(snapshot.positions),
    )
    return reports


class RestorableSandboxExecutionClient(TolerantSandboxExecutionClient):
    """可恢复 Sandbox 执行客户端：启动对账时以上报账本持仓作为 venue 真相。"""

    def __init__(self, *, snapshot: RestoreSnapshot | None = None, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self._restore_snapshot = snapshot

    @property
    def restore_snapshot(self) -> RestoreSnapshot | None:
        return self._restore_snapshot

    def _venue_name(self) -> str:
        venue = getattr(self, "venue", None)
        return str(getattr(venue, "value", venue) or "")

    async def generate_position_status_reports(self, command: Any) -> list[PositionStatusReport]:
        """NT 启动对账入口：返回账本持仓报告（逻辑在 :func:`build_position_status_reports`）。"""
        return build_position_status_reports(
            snapshot=self._restore_snapshot,
            venue=self._venue_name(),
            account_id=self.account_id,
            ts=self._clock.timestamp_ns(),
        )


# Declared ``Any``: the base is either the NT 1.x Sandbox factory class or the
# rc7 native factory (exposed through the compat layer), never a static type.
# rc7 原生工厂不向 Python 暴露可继承类型：本类族仅作 fail-closed 文案载体
_FactoryBase: Any = object


class RestorableSandboxExecClientFactory(_FactoryBase):
    """装配可恢复客户端的工厂（``snapshot`` 由 :func:`build_restorable_factory` 绑定）.

    **继承 NT 的 Sandbox 工厂而非裸 ``LiveExecClientFactory``** —— NT
    ``live/node_builder.py:246`` 用**类名精确匹配**决定是否注入 ``portfolio``：

        if factory.__name__ == "SandboxLiveExecClientFactory":
            factory_kws["portfolio"] = self._portfolio

    Sandbox 客户端构造必需 ``portfolio`` 参数，故本类族必须同时满足
    ① ``isinstance(factory, SandboxLiveExecClientFactory)``（继承保证）、
    ② ``factory.__name__ == "SandboxLiveExecClientFactory"``（``build_restorable_factory``
    派生类时名字对齐）—— 只满足其一都会在 ``node.build()`` 期报
    ``create() missing 1 required positional argument: 'portfolio'``（2026-09-19 实测）。
    """

    #: 由 ``build_restorable_factory`` 绑定的快照（类属性注入，NT 收「类」不收实例）
    snapshot: RestoreSnapshot | None = None

    @classmethod
    def create(
        cls,
        loop: Any,
        name: str,
        config: Any,
        portfolio: Any,
        msgbus: Any,
        cache: Any,
        clock: Any,
    ) -> RestorableSandboxExecutionClient:
        """签名与 ``SandboxLiveExecClientFactory.create`` 逐参对齐（NT 按关键字调用）。

        用 ``classmethod`` 而非 ``staticmethod``：绑定快照在**子类**上（
        ``build_restorable_factory`` 派生），静态方法会写死读基类 → 绑不上。
        """
        return RestorableSandboxExecutionClient(
            snapshot=cls.snapshot,
            loop=loop,
            clock=clock,
            portfolio=portfolio,
            msgbus=msgbus,
            cache=cache,
            config=config,
        )


def build_restorable_factory(snapshot: RestoreSnapshot) -> type:
    """把快照绑进工厂**类**（``TradingNode.add_exec_client_factory`` 收类）.

    - 用 ``type(...)`` 派生绑定类而非模块级全局：同进程两条泳道/多次重启互不串味；
    - **派生类名必须仍为 ``SandboxLiveExecClientFactory``**：NT 按类名决定是否注入
      ``portfolio``（见本文件 ``RestorableSandboxExecClientFactory`` docstring），
      改名会让 ``node.build()`` 直接失败；
    - ``_restore_bound=True`` 作为「这是自研可恢复工厂」的可识别标记（日志/审计用，
      NT 不读该属性）。
    """
    if not supports_python_restorable_factory():
        # rc7：原生 Rust 工厂既不能派生，也无法注入 Python 子类；恢复态若落回
        # 原生工厂就会「静默空仓」（cache 冷启动、账本持仓丢失），故必须显式
        # fail-closed。1.231 生产/门禁路径不受影响。
        raise RuntimeError(restorable_factory_unavailable_reason())
    return type(
        "SandboxLiveExecClientFactory",
        (RestorableSandboxExecClientFactory,),
        {"snapshot": snapshot, "_restore_bound": True},
    )


def select_restore_factory(snapshot: RestoreSnapshot | None) -> type:
    """恢复态 → 快照绑定工厂；其余 → NT 原生 ``SandboxLiveExecClientFactory``。

    **两条泳道（paper 组合 / MC 五户）共用这一份选择实现**（2026-09-29 N4 下沉）：
    工厂选择的判据只有一个 —— ``RestoreSnapshot.restorable``（``status == READY``），
    而逃生口 / 空账本 / 降级三种非恢复态**必须**落到 NT 原生工厂，否则
    「非激活态逐字段等于现状」就无从谈起（原生工厂没有 ``_restore_bound`` 标记，
    是这条等价关系最直观的判据）。paper 侧保留
    ``run_paper_portfolio.resolve_restore_factory`` 同名入口作为薄委托。

    注意 ``getattr(snapshot, "restorable", False)`` 而非 ``snapshot.restorable``：
    调用方（paper 侧历史签名）允许传 ``Any``，None 与「非快照对象」都要安全落回
    原生工厂，不在装配期抛异常。
    """
    if snapshot is not None and getattr(snapshot, "restorable", False):
        return build_restorable_factory(snapshot)
    return native_factory()


async def await_restore_reconciliation(
    node: Any, snapshot: RestoreSnapshot | None, *, timeout_sec: float = 30.0
) -> tuple[bool, str]:
    """等启动对账把快照持仓落回 cache（全部到位 → ``(True, "")``）。

    判据：``len(cache.positions_open()) >= len(snapshot.positions)`` —— 用「不少于」
    而非「等于」是因为组合里可能本来就有对账之前落下的持仓（例如盘中重启），
    少一只才是真缺口。

    超时/不足 → ``(False, "restore_applied_incompletely")``：恢复不完整必须在
    日报/心跳显式降级（D4 口径，不给「大部分连续」的模糊结论）。

    **两条泳道共用**（2026-09-29 N4 下沉，原实现内联在
    ``run_paper_portfolio._await_restore_reconciliation``）：触发对账的是 exec client
    的 ``generate_position_status_reports``（本模块上半部分），时序与超时口径与泳道
    无关；paper 侧保留同名入口作为薄委托，行为逐字段不变。

    ``snapshot=None`` / 无持仓 → 立刻 ``(True, "")``：没有恢复诉求不算失败
    （逃生口关闭或 EMPTY 快照时调用方根本不该走到这里，此处只是防御性收敛）。
    """
    want = len(getattr(snapshot, "positions", []) or [])
    if want <= 0:
        return True, ""
    deadline = time.monotonic() + max(0.0, timeout_sec)
    while True:
        try:
            # node.cache.positions_open 是 NT 公开读面；老版本/测试替身只有
            # positions()，故按能力回退（与 paper 侧历史实现同款防御）。
            fn = getattr(node.cache, "positions_open", None)
            positions = fn() if callable(fn) else node.cache.positions()
            got = len(positions)
        except Exception as e:  # cache 未就绪按未到位处理（BLE001 已全局 ignore）
            logger.debug("恢复校验读 cache 持仓失败: %s", e)
            got = 0
        if got >= want:
            logger.info("跨日恢复校验通过: cache 持仓 %d 只 == 快照 %d 只", got, want)
            return True, ""
        if time.monotonic() >= deadline:
            logger.error(
                "跨日恢复未完整: cache 持仓 %d 只 < 快照 %d 只 (对账未落 or 标的未注册), "
                "本轮降级 CONTINUITY_UNAVAILABLE/restore_applied_incompletely",
                got,
                want,
            )
            return False, "restore_applied_incompletely"
        await asyncio.sleep(0.5)
