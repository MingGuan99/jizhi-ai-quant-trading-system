"""G2 成交耐久交付的适配器接线层（回调快照 → 耐久事实 → 放行 NT 输出）.

设计边界
--------
- **执行客户端 loop 线程专用**：本模块不创建线程、不做 I/O 调度；调用方
  （``_XtQuantCallback``）已在 loop 线程上运行，SDK 线程只投递不可变对象。
- **``ExecutionDeliveryRepo`` 是唯一事实账本**：本模块只把 SDK 成交对象归一成
  ``TradeFact``、把回调阶段映射到账本阶段，并按失败语义决定是否放行 NT 输出。
- **默认不安装**：``install_durable_delivery`` 需显式调用（rc7 候选装配），或由
  ``XTQUANT_DURABLE_DELIVERY`` 显式打开；现行 v1 装配不安装 → 行为零变化，便于回滚。
- **失败闭合**：数据库不可用 / 指纹冲突时抛错，由回调既有 DLQ 重试路径兜底，
  绝不在事实未耐久前调用 ``generate_order_filled``（SPEC §6.4 第 2 条）。

为什么 TradeId 由账本分配
------------------------
SPEC §6.2 要求同一柜台事实在回调、对账报告、DLQ 与重启之间**只分配一个 NT
TradeId**。``ExecutionDeliveryRepo`` 用事实身份键做确定性映射（``XT`` + 32 位
Crockford base32，长度 34），因此重启重放必然得到同一 TradeId；本模块把该
TradeId 交给调用方作为 ``generate_order_filled`` 的 ``trade_id``。
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Mapping

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.engine.execution_delivery_repo import (
    STAGES,
    DeliveryDbUnavailable,
    ExecutionDeliveryRepo,
    FactRecord,
    TradeFact,
)

logger = logging.getLogger("hx.xtquant.delivery_bridge")

#: 环境变量：显式打开耐久交付接线（strict "1"/"true"，与项目 env 口径一致）。
DURABLE_DELIVERY_ENV = "XTQUANT_DURABLE_DELIVERY"

#: A 股交易时区唯一权威源（common/tz_utils.CN_TZ，含 tzdata 缺失回退）。
_CN_TZ = CN_TZ

#: 秒级 epoch 的合理下界（2001-09-09）；低于此值视为无效。
_EPOCH_SECONDS_MIN = 1_000_000_000

#: 秒级 epoch 的合理上界（2286-11-20），高于此值按毫秒/微秒/纳秒逐级归一。
_EPOCH_SECONDS_MAX = 10_000_000_000

_SIDES = ("BUY", "SELL")


class DurableDeliveryUnavailable(RuntimeError):
    """耐久事实写入不可用；调用方不得在事实未耐久时输出 NT 成交。"""


class DurableDeliveryConflict(RuntimeError):
    """同一柜台事实出现字段冲突；事实已隔离，必须人工/对账处置。"""


def canonical_decimal(value: Any, *, field: str = "value") -> str:
    """把数量/价格/费用归一成 Decimal 安全字符串（禁 float 落库、禁指数形式）。

    空串表示“该字段不可用”，返回 ``""``；非有限值/非法值抛 ``ValueError``。
    兼容 NautilusTrader ``Money``/``Price`` 等带 ``as_double()`` 的数值对象：
    回调侧费用是 ``Money``，其 ``str()`` 形如 ``"5.00 CNY"``，不能直接转 Decimal；
    独立盲审 2026-10-27 发现的正是该类型路径（此前会对真实成交静默跳过耐久登记）。
    """
    if value is None:
        return ""
    if isinstance(value, str):
        if not value.strip():
            return ""
        text_value = value
    else:
        as_double = getattr(value, "as_double", None)
        if callable(as_double):
            value = as_double()
        text_value = str(value)
    try:
        parsed = Decimal(text_value)
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError(f"{field} 不是合法十进制: {text_value!r}") from exc
    if not parsed.is_finite():
        raise ValueError(f"{field} 不是有限值: {text_value!r}")
    text = format(parsed.normalize(), "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text or "0"


def trading_day_from_traded_time(value: Any) -> str:
    """柜台 ``traded_time`` → Asia/Shanghai 交易日 ``YYYYMMDD``。

    官方 ``xttrader`` 文档只写“成交时间 int”，真机实证为**秒级 epoch**（见
    ``docs/miniqmt-real-machine-verification.md``）；为防单位漂移，超出合理
    秒级区间时按毫秒/微秒/纳秒逐级取商。无法解析返回空串（调用方必须显式停止，
    不得用接收时间兜底）。
    """
    seconds = 0
    try:
        seconds = int(value)
    except (TypeError, ValueError) as exc:
        logger.debug("traded_time 无法解析为整数: %r (%s)", value, exc)
    if seconds < _EPOCH_SECONDS_MIN:
        return ""
    while seconds > _EPOCH_SECONDS_MAX:
        seconds //= 1000
    parsed_day: str | None = None
    try:
        parsed_day = datetime.fromtimestamp(seconds, tz=_CN_TZ).strftime("%Y%m%d")
    except (OverflowError, OSError, ValueError) as exc:
        logger.debug("traded_time 超出可解析范围: %r (%s)", value, exc)
    if parsed_day is None:
        return ""
    return parsed_day


@dataclass(frozen=True, slots=True)
class TradeSnapshot:
    """成交回调的不可变快照；字段全部来自 SDK 原始事实（不含接收时钟）。"""

    broker_namespace: str
    account_type: str
    account_id: str
    trading_day: str
    venue: str
    broker_order_id: str
    broker_trade_id: str
    instrument_id: str
    side: str
    quantity: int
    price: str
    traded_time_ns: int
    fees: str = "0"
    fees_status: str = "UNVERIFIED"
    fees_source: str = ""
    fee_evidence_ref: str = ""
    synthetic: bool = False
    currency: str = "CNY"

    def __post_init__(self) -> None:
        if not isinstance(self.quantity, int) or isinstance(self.quantity, bool):
            raise ValueError(f"quantity 必须是整数股: {self.quantity!r}")
        if self.quantity <= 0:
            raise ValueError(f"quantity 必须为正: {self.quantity!r}")
        if self.side not in _SIDES:
            raise ValueError(f"side 必须是 BUY/SELL: {self.side!r}")
        if not self.trading_day or len(self.trading_day) != 8 or not self.trading_day.isdigit():
            raise ValueError(f"trading_day 必须是 YYYYMMDD（柜台成交日期）: {self.trading_day!r}")
        if not self.broker_order_id:
            raise ValueError("broker_order_id 不能为空")
        if not self.broker_trade_id:
            raise ValueError("broker_trade_id 不能为空（不得用接收时间/序号合成）")
        if not self.instrument_id:
            raise ValueError("instrument_id 不能为空")
        if not self.price or Decimal(self.price) <= 0:
            raise ValueError(f"price 必须为正十进制字符串: {self.price!r}")
        if not isinstance(self.traded_time_ns, int) or self.traded_time_ns <= 0:
            raise ValueError(f"traded_time_ns 必须是正整数: {self.traded_time_ns!r}")

    def to_fact(self) -> TradeFact:
        return TradeFact(
            broker_namespace=self.broker_namespace,
            account_type=self.account_type,
            account_id=self.account_id,
            trading_day=self.trading_day,
            venue=self.venue,
            broker_order_id=self.broker_order_id,
            broker_trade_id=self.broker_trade_id,
            instrument_id=self.instrument_id,
            side=self.side,
            quantity=self.quantity,
            price=self.price,
            traded_time_ns=self.traded_time_ns,
            fees=self.fees,
            fees_status=self.fees_status,
            fees_source=self.fees_source,
            fee_evidence_ref=self.fee_evidence_ref,
            synthetic=self.synthetic,
            currency=self.currency,
        )


def _fees_status_for(fees: Any) -> str:
    """P0：柜台 commission 缺失或为 0 时费用不可视为最终值（UNVERIFIED）。

    0.0 无法区分「确为零费」与「未填充」（实盘 2026-10-27 恒 0 证据），
    因此 0 一律 UNVERIFIED；非零按 BROKER（opportunistic 柜台直取值）。
    """
    text = canonical_decimal(fees, field="fees")
    if not text:
        return "UNVERIFIED"
    try:
        return "BROKER" if Decimal(text) > 0 else "UNVERIFIED"
    except (InvalidOperation, ValueError):
        return "UNVERIFIED"


def build_trade_snapshot(
    *,
    account_id: str,
    account_type: str,
    venue: str,
    instrument_id: str,
    side: str,
    quantity: Any,
    price: Any,
    traded_time: Any,
    broker_order_id: Any,
    broker_trade_id: Any,
    fees: Any = "0",
    synthetic: bool = False,
    broker_namespace: str = "xtquant",
    currency: str = "CNY",
    trading_day: str | None = None,
) -> TradeSnapshot:
    """从 xtquant 回调字段构造快照；任何字段不合法都抛 ``ValueError``（fail-closed）。

    ``traded_time`` 为秒级 epoch（官方/真机口径），``traded_time_ns`` 由其换算，
    不用接收时钟；``trading_day`` 不传时由 ``traded_time`` 在 Asia/Shanghai 下推导。
    """
    traded_time_ns = int(traded_time) * 1_000_000_000 if traded_time else 0
    day = trading_day or trading_day_from_traded_time(traded_time)
    return TradeSnapshot(
        broker_namespace=str(broker_namespace),
        account_type=str(account_type),
        account_id=str(account_id),
        trading_day=day,
        venue=str(venue),
        broker_order_id=str(broker_order_id or ""),
        broker_trade_id=str(broker_trade_id or ""),
        instrument_id=str(instrument_id),
        side=str(side),
        quantity=int(quantity),
        price=canonical_decimal(price, field="price"),
        traded_time_ns=traded_time_ns,
        fees=canonical_decimal(fees, field="fees") or "0",
        fees_status=_fees_status_for(fees),
        fees_source="xttrade.commission" if _fees_status_for(fees) == "BROKER" else "",
        synthetic=bool(synthetic),
        currency=str(currency or "CNY"),
    )


def durable_delivery_enabled(env: Mapping[str, str] | None = None) -> bool:
    """严格判定 ``XTQUANT_DURABLE_DELIVERY`` 是否打开（缺省关闭）。

    与资金风险门控同口径：只认 ``"1"``（``true``/``yes``/``on`` 一律 False）。
    传入 ``env`` 映射时只读该映射（测试/候选装配注入），否则读进程环境。
    """
    if env is not None:
        return str(env.get(DURABLE_DELIVERY_ENV, "")).strip() == "1"
    parsed: bool | None = None
    try:
        from my_trader_pkg.env_utils import env_truthy_strict_one

        parsed = bool(env_truthy_strict_one(DURABLE_DELIVERY_ENV))
    except Exception as exc:  # pragma: no cover - env_utils 为稳定叶子模块/环境损坏
        logger.warning("读取耐久交付开关失败，按关闭处理（fail-closed）: %s", exc)
    return parsed is True


class DurableDeliveryBridge:
    """把回调快照写入耐久账本，并推进 ``NT_ENQUEUED`` 之后的阶段。"""

    def __init__(
        self,
        repo: ExecutionDeliveryRepo,
        *,
        clock_ns: Callable[[], int] | None = None,
    ) -> None:
        self._repo = repo
        self._clock_ns = clock_ns or time.time_ns
        self._fact_key_by_trade: dict[str, str] = {}
        self._fact_key_by_nt_trade: dict[str, str] = {}
        self._degraded_reason = ""
        self._counters: dict[str, int] = {
            "inbound": 0,
            "duplicate": 0,
            "conflict": 0,
            "unavailable": 0,
            "nt_enqueued": 0,
            "participants_confirmed": 0,
            "complete": 0,
        }

    # ---- 只读状态 ---------------------------------------------------------
    @property
    def repo(self) -> ExecutionDeliveryRepo:
        return self._repo

    @property
    def degraded(self) -> bool:
        return bool(self._degraded_reason)

    @property
    def degraded_reason(self) -> str:
        return self._degraded_reason

    def counters(self) -> dict[str, int]:
        return dict(self._counters)

    def mark_degraded(self, reason: str) -> None:
        if not self._degraded_reason:
            logger.critical("xtquant 耐久交付降级（停止新增风险）: %s", reason)
        self._degraded_reason = str(reason) or "unknown"

    def clear_degraded(self) -> None:
        self._degraded_reason = ""

    # ---- 写入入口 ---------------------------------------------------------
    def record_inbound(
        self, snapshot: TradeSnapshot, *, nt_trade_id: str | None = None
    ) -> FactRecord:
        """耐久记录成交回调快照；``FACT_DURABLE`` 成功后才可向 NT 输出。

        重复事实返回已存在记录（``duplicate=True``，阶段不倒退）；指纹冲突抛
        ``DurableDeliveryConflict``；数据库不可用抛 ``DurableDeliveryUnavailable``。

        ``nt_trade_id``：适配器既有的稳定 NT TradeId（来自柜台成交编号，跨重启
        确定）。传入时账本持久化该 id（首写胜出），保证回调、报告、DLQ 与重启
        共用同一 TradeId；不传时使用账本确定性映射。
        """
        if not isinstance(snapshot, TradeSnapshot):
            raise TypeError(f"snapshot 必须是 TradeSnapshot: {type(snapshot)!r}")
        stable_trade_id = str(nt_trade_id or "").strip()
        if stable_trade_id and (len(stable_trade_id) > 36 or not stable_trade_id.isascii()):
            raise ValueError(f"nt_trade_id 必须是 ≤36 的 ASCII 稳定 id: {stable_trade_id!r}")
        fact = snapshot.to_fact()
        try:
            record = self._repo.record_fact(fact, trade_id=stable_trade_id or None)
        except DeliveryDbUnavailable as exc:
            self._counters["unavailable"] += 1
            self.mark_degraded(f"delivery_db_unavailable:{exc}")
            raise DurableDeliveryUnavailable(str(exc)) from exc
        except Exception as exc:  # 账本缺陷同样不得放行输出
            self._counters["unavailable"] += 1
            self.mark_degraded(f"delivery_repo_error:{type(exc).__name__}:{exc}")
            raise DurableDeliveryUnavailable(str(exc)) from exc

        self._fact_key_by_trade[record.trade_id] = record.fact_key
        if stable_trade_id:
            self._fact_key_by_nt_trade[stable_trade_id] = record.fact_key
        self._counters["inbound"] += 1
        if record.conflict:
            self._counters["conflict"] += 1
            self.mark_degraded(f"fact_fingerprint_conflict:{record.fact_key}")
            raise DurableDeliveryConflict(
                f"成交事实指纹冲突已隔离: fact_key={record.fact_key} trade_id={record.trade_id}"
            )
        if record.duplicate:
            self._counters["duplicate"] += 1
        else:
            self._repo.mark_stage(record.fact_key, "FACT_DURABLE")
            refreshed = self._repo.fact(record.fact_key)
            if refreshed is not None:
                record = refreshed
        return record

    def mark_stage(self, fact_key: str, stage: str, *, detail: str = "") -> bool:
        return self._repo.mark_stage(fact_key, stage, detail=detail)

    def mark_nt_enqueued(self, fact_key: str) -> bool:
        advanced = self._repo.mark_stage(fact_key, "NT_ENQUEUED")
        if advanced:
            self._counters["nt_enqueued"] += 1
        return advanced

    def mark_nt_order_confirmed(self, fact_key: str) -> bool:
        return self._repo.mark_stage(fact_key, "NT_ORDER_CONFIRMED")

    def record_participant(
        self,
        fact_key: str,
        participant: str,
        *,
        payload: str = "",
        write: Callable[[Any], None] | None = None,
    ) -> bool:
        return self._repo.add_participant_receipt(
            fact_key, participant, payload=payload, write=write
        )

    def mark_participants_confirmed(self, fact_key: str) -> bool:
        advanced = self._repo.mark_stage(fact_key, "PARTICIPANTS_CONFIRMED")
        if advanced:
            self._counters["participants_confirmed"] += 1
        return advanced

    def mark_economic_coverage_confirmed(self, fact_key: str) -> bool:
        return self._repo.mark_stage(fact_key, "ECONOMIC_COVERAGE_CONFIRMED")

    def advance_after_participants(self, fact_key: str) -> str | None:
        """推进 ``NT_ORDER_CONFIRMED`` 之后的阶段；返回当前阶段。

        顺序与 SPEC §6.3 一致：``NT_ORDER_CONFIRMED`` → 经济覆盖 → 参与者 receipt
        存在才进 ``PARTICIPANTS_CONFIRMED`` → 预占结算后 ``RESERVES_CONFIRMED`` →
        ``COMPLETE``。每步幂等，绝不回退；参与者 receipt 由确认服务/回调侧登记。
        """
        record = self._repo.fact(fact_key)
        if record is None:
            return None
        if record.stage == "NT_ORDER_CONFIRMED":
            self._repo.mark_stage(fact_key, "ECONOMIC_COVERAGE_CONFIRMED")
        if self._repo.stage_of(fact_key) == "ECONOMIC_COVERAGE_CONFIRMED" and (
            self._repo.participant_receipts(fact_key)
        ):
            self._repo.mark_stage(fact_key, "PARTICIPANTS_CONFIRMED")
        if self._repo.stage_of(fact_key) == "PARTICIPANTS_CONFIRMED" and (
            self._repo.fact_reserves_settled(fact_key)
        ):
            self._repo.mark_stage(fact_key, "RESERVES_CONFIRMED")
            if self._repo.mark_stage(fact_key, "COMPLETE"):
                self._counters["complete"] += 1
        return self._repo.stage_of(fact_key)

    # ---- 查询 / 启动恢复 ---------------------------------------------------
    def fact_key_for_trade_id(self, trade_id: Any) -> str | None:
        """按 NT TradeId 反查事实键（进程重启后映射表为空，走账本扫描）。"""
        key = str(trade_id or "")
        if not key:
            return None
        cached = self._fact_key_by_trade.get(key)
        if cached is not None:
            return cached
        candidates: list[FactRecord] = []
        try:
            # limit=5000：重启后映射表为空时的账本扫描上限——未完成事实的正常日量
            # 远低于该值，超出即视为异常堆积，宁可查不到映射（fail-closed）也不全表扫。
            candidates = self._repo.pending_facts(below="COMPLETE", limit=5000)
        except Exception as exc:  # pragma: no cover - 账本不可用时无映射可比
            logger.debug("按 TradeId 反查事实时账本不可用: %s", exc)
        for record in candidates:
            if record.trade_id == key:
                self._fact_key_by_trade[key] = record.fact_key
                return record.fact_key
        return None

    def fact_key_for_nt_trade_id(self, nt_trade_id: Any) -> str | None:
        """按适配器 NT TradeId 反查事实键（回调/恢复链使用）。"""
        key = str(nt_trade_id or "")
        if not key:
            return None
        cached = self._fact_key_by_nt_trade.get(key)
        if cached is not None:
            return cached
        return self.fact_key_for_trade_id(key)

    def pending_incomplete(
        self, *, account_id: str | None = None, limit: int = 200
    ) -> list[FactRecord]:
        """未完成事实（启动恢复/证券级冻结依据）；不重发 fill。"""
        records = self._repo.pending_facts(below="COMPLETE", limit=limit)
        if account_id is None:
            return records
        keys: list[FactRecord] = []
        for record in records:
            fact = self._repo.trade_fact(record.fact_key)
            if fact is not None and fact.account_id == str(account_id):
                keys.append(record)
        return keys

    def startup_report(self) -> dict[str, Any]:
        """启动核对摘要：未完成阶段、冲突数与降级状态（供 readiness 读取）。"""
        try:
            counts = self._repo.counts_by_stage()
            pending = self._repo.pending_facts(below="COMPLETE", limit=50)
        except Exception as exc:  # pragma: no cover - 仅账本不可用
            self.mark_degraded(f"startup_report_failed:{type(exc).__name__}:{exc}")
            return {"ok": False, "error": str(exc), "degraded": True}
        return {
            "ok": not self.degraded,
            "degraded": self.degraded,
            "degraded_reason": self._degraded_reason,
            "counts_by_stage": counts,
            "pending": [
                {"fact_key": r.fact_key, "trade_id": r.trade_id, "stage": r.stage} for r in pending
            ],
            "schema": self._schema_snapshot_safe(),
        }

    def _schema_snapshot_safe(self) -> dict[str, Any]:
        snapshot = getattr(self._repo, "schema_snapshot", None)
        if not callable(snapshot):
            return {}
        try:
            return dict(snapshot())
        except Exception as exc:  # pragma: no cover - 快照只作观测
            return {"error": f"{type(exc).__name__}:{exc}"}

    def close(self) -> None:
        """释放本层引用（不关闭共享连接池；池生命周期归 persistence）。"""
        self._fact_key_by_trade.clear()


def _installed_bridge(client: Any) -> DurableDeliveryBridge | None:
    """读取客户端已安装的桥（直接属性读，避免三参 getattr 私有属性债务）。"""
    bridge = None
    try:
        bridge = client._durable_delivery_bridge
    except AttributeError as exc:  # 测试替身/未安装时属性缺失属正常路径
        logger.debug("客户端未安装耐久交付桥: %s", exc)
    if isinstance(bridge, DurableDeliveryBridge):
        return bridge
    return None


def _set_client_flags(client: Any, *, ready: bool, error: str) -> None:
    """写 readiness 标记（测试替身可能禁止属性写入，失败只留 debug）。"""
    try:
        client._durable_delivery_ready = ready
        client._durable_delivery_error = error
    except (AttributeError, TypeError) as exc:  # pragma: no cover - 只读替身
        logger.debug("写耐久交付 readiness 标记失败: %s", exc)


def install_durable_delivery(
    client: Any,
    *,
    repo: ExecutionDeliveryRepo | None = None,
    force: bool = False,
    env: Mapping[str, str] | None = None,
) -> DurableDeliveryBridge | None:
    """给执行客户端安装耐久交付桥（幂等）。

    返回已安装的桥；未启用/初始化失败返回 ``None``，并在客户端上留
    ``_durable_delivery_ready`` / ``_durable_delivery_error`` 供 readiness 读取
    （当前为诊断属性，尚未接风控闸；接线后须消费——独立审计 2026-10-27 P3）。
    初始化失败**不**抛异常打断节点构造，但会把 readiness 置假（fail-closed）。
    """
    if not force and not durable_delivery_enabled(env):
        return None
    existing = _installed_bridge(client)
    if existing is not None:
        return existing
    delivery_repo: ExecutionDeliveryRepo | None = None
    init_error: Exception | None = None
    try:
        delivery_repo = repo if repo is not None else ExecutionDeliveryRepo()
        delivery_repo.ensure_schema()
    except Exception as exc:
        init_error = exc
        logger.critical("xtquant 耐久交付账本初始化失败（ready=False，禁止新增风险）: %s", exc)
    if init_error is not None or delivery_repo is None:
        _set_client_flags(
            client,
            ready=False,
            error=f"{type(init_error).__name__}:{init_error}" if init_error else "no_repo",
        )
        return None
    bridge = DurableDeliveryBridge(delivery_repo)
    try:
        client._durable_delivery_bridge = bridge
    except (AttributeError, TypeError) as exc:  # pragma: no cover - 只读替身
        logger.debug("挂载耐久交付桥失败（只读替身）: %s", exc)
        return bridge
    _set_client_flags(client, ready=True, error="")
    logger.info("xtquant 耐久交付已接线（G2 事实先行、NT 后置）")
    return bridge


def uninstall_durable_delivery(client: Any) -> None:
    """卸载耐久交付桥（回滚/测试用）；共享连接池不在此关闭。"""
    bridge = _installed_bridge(client)
    if bridge is not None:
        bridge.close()
    try:
        client._durable_delivery_bridge = None
    except (AttributeError, TypeError) as exc:  # pragma: no cover - 只读替身
        logger.debug("清除耐久交付桥引用失败: %s", exc)
    _set_client_flags(client, ready=False, error="uninstalled")


__all__ = [
    "DURABLE_DELIVERY_ENV",
    "DurableDeliveryBridge",
    "DurableDeliveryConflict",
    "DurableDeliveryUnavailable",
    "STAGES",
    "TradeSnapshot",
    "build_trade_snapshot",
    "canonical_decimal",
    "durable_delivery_enabled",
    "install_durable_delivery",
    "trading_day_from_traded_time",
    "uninstall_durable_delivery",
]
