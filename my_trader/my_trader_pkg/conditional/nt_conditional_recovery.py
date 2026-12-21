"""NT Cache 条件单辅助扫描（已被 2026-08-25 建设权威取代为「非耐久路径」）.

2026-08-25：跨重启身份以 SQLite ``conditional_orders`` 为准
（``ConditionalService.restore``）。本模块只在未注入 Service 时做 Cache
辅助扫描；无 backing 时为空属预期，不得据此宣称需要 Cache backing
（发行终端不装 Redis），也不得再把本模块写成「替代 ConditionalOrderRepo」。

以下为 2026-08-21 NT 1.231 API 考古记录（Cache 扫描实现仍用）：

NT 1.231 API 核实结论（wheel 源码 + 运行时实测，2026-08-21）：

- ``Cache(order_list_id)`` 级 API：``orders_for_list`` **不存在**（1.231 无该方法）；
  替代路径是 ``Cache.order_list(order_list_id) -> AnyList | None``（含 ``.orders``），
  缺 OrderList 时按订单自身的 ``order_list_id`` 字段兜底归组。
- 查询方法签名（``cache/base.pxd``）：``order(client_order_id) -> Any | None``、
  ``orders(...) / orders_open(...) / orders_inflight(...) / orders_emulated(...) ->
  list[Any]``（过滤参数 venue/instrument_id/strategy_id/side/account_id 均可选）。
- 扫描边界 = ``orders_open() ∪ orders_inflight() ∪ orders_emulated()``（按 coid 去重）。
  依据（``model/orders/base.pyx:421`` 实测）：``is_open_c()`` 对
  ``emulation_trigger != NO_TRIGGER`` 恒返回 False；Phase 2 简单触发单默认本地仿真
  触发（``build_simple_trigger_order(emulation_trigger=DEFAULT)``），等待触发期只落在
  ``orders_emulated()`` 索引（``build_index``/``update_order`` 按
  ``emulation_trigger != NO_TRIGGER 且未 closed`` 维护该索引），若只扫 orders_open
  会漏掉全部等待触发的简单条件单。``orders_inflight()`` 覆盖 SUBMITTED /
  PENDING_UPDATE / PENDING_CANCEL 的已提交未确认窗口。
- 归组规则（Phase 2 约定）：OrderListId 前缀 ``OCO-`` → OCO（cond_id = OrderListId
  值）、``BRKT-`` → BRACKET（cond_id = OrderListId 值）；无 order_list_id 的触发型
  订单 → SIMPLE（cond_id = client_order_id 值，对齐 Phase 3 约定），触发型判定取
  双信号：等待期 ``emulation_trigger != NO_TRIGGER``、已释放后按订单类型（NT 在
  OrderReleased 时清空 emulation_trigger，``base.pyx:1040``）。其余
  order_list_id（普通批量单）不归组。
- 通用 KV：**1.231 Cache 存在通用 KV**（``Cache.add(key: str, value: bytes)`` /
  ``Cache.get(key: str) -> bytes | None``，``cache/base.pxd`` 声明、``cache/cache.pyx``
  实现）：有 backing 库（Redis）时 ``add`` 落库（键前缀 ``general:``，见
  ``cache/database.pyx``），重启后须先 ``cache_general()`` 从库加载。因此
  ``persist/load_conditional_meta`` 按真实实现落地，无需 NotImplemented 降级。
- backing 数据库类型：1.231 只有 Redis / Postgres（pyo3 ``RedisCacheDatabase`` /
  ``PostgresCacheDatabase``）；**无 SQLite**——实测 ``DatabaseConfig(type="sqlite")``
  被 Rust 层拒绝（``invalid cache database type selector, expected 'redis'``）。
  测试用无库内存 Cache（``Cache(config=CacheConfig())``，``has_backing=False``）。
- ``persistence/`` 目录（wrangler/loaders/catalog）是回测数据归档（ParquetDataCatalog），
  与订单状态持久化无关；订单状态持久化唯一路径是 Cache + CacheDatabaseAdapter。
- 容错语义对齐旧 ``conditional_order_persist.restore_from_db``（P1-02 恢复失败汇总）：
  单腿缺失/查询失败/OrderList 缺失等一律 WARNING 并降级恢复，绝不抛出阻断启动。
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from typing import Any
from typing import Protocol

from nautilus_trader.common import Cache
from nautilus_trader.model import OrderStatus
from nautilus_trader.model import OrderType
from nautilus_trader.model import TriggerType
from nautilus_trader.model import ClientOrderId
from nautilus_trader.model import OrderListId
from nautilus_trader.model import OrderList

logger = logging.getLogger(__name__)

# 条件单种类常量（对齐 Phase 2 工厂 OrderListId 前缀约定）
KIND_OCO = "OCO"
KIND_BRACKET = "BRACKET"
KIND_SIMPLE = "SIMPLE"

# OrderListId 值前缀（Phase 2 工厂 `_order_list_id` 生成约定：`<prefix>-<uuid12>`）
_OCO_LIST_PREFIX = "OCO-"
_BRKT_LIST_PREFIX = "BRKT-"

# OCO / bracket 的标准腿数（Phase 2 工厂契约）
_OCO_EXPECTED_LEGS = 2
_BRKT_EXPECTED_LEGS = 3

# SIMPLE 触发型订单类型集合（Phase 2 build_simple_trigger_order 四象限产出的类型）
_TRIGGER_ORDER_TYPES = frozenset(
    {OrderType.STOP_MARKET, OrderType.LIMIT_IF_TOUCHED, OrderType.MARKET_IF_TOUCHED}
)

# 活动订单扫描集合：open ∪ inflight ∪ emulated（依次查询，按 coid 去重）
_ACTIVE_QUERY_METHODS = ("orders_open", "orders_inflight", "orders_emulated")

# 通用 KV 键前缀（条件单规格元数据，与 NT 内部 general: 前缀互不冲突）
_META_KEY_PREFIX = "conditional-meta:"

# Phase 3 管理器缺少恢复注入入口时的设计说明（诚实降级，返回给调用方而非抛异常）
_RESTORE_ENTRY_MISSING_NOTE = (
    "Phase 3 NTConditionalManager 未提供 register_recovered 恢复注入入口，本次不注入快照。"
    "推荐接线方式：1) 管理器实现 register_recovered(cond_id, kind, legs)（本模块定义的契约），"
    "登记已存在订单（禁止重复 send_order/send_command）；2) 若管理器仅提供 create_* 构造，"
    "调用方需为 create_* 增加「已存在订单」参数，以快照 legs 直接登记，状态机从腿订单当前"
    "OrderStatus 重建；3) 接线时序：NautilusKernel 冷启动 cache_all()+build_index() → "
    "recover_conditionals(cache) → 构造管理器 → restore_manager(manager, snapshots)，"
    "与旧 restore_from_db 在管理器 __init__ 内调用的时序对齐（conditional_order_persist.py:34）。"
)


@dataclass(frozen=True)
class RecoverySnapshot:
    """单只条件单的恢复快照.

    Attributes
    ----------
    cond_id : str
        条件单 ID：OCO/BRACKET 为 OrderListId 值（``OCO-``/``BRKT-`` 前缀），
        SIMPLE 为订单 client_order_id 值。
    kind : str
        种类：``KIND_OCO`` / ``KIND_BRACKET`` / ``KIND_SIMPLE``。
    order_list_id : OrderListId or None
        条件单 OrderListId（SIMPLE 无列表，为 None）。
    legs : list[Any]
        腿订单（NT Cache 中的真实缓存对象，含当前 OrderStatus）；
        单腿缺失时按现有腿降级恢复（不补齐占位对象）。
    status : str
        状态投影：全腿一致时取腿投影（``OPEN``/``EMULATED``/``CLOSED`` 或
        具体 OrderStatus 名），不一致时为 ``PARTIAL``。
    """

    cond_id: str
    kind: str
    order_list_id: OrderListId | None
    legs: list[Any]
    status: str


class RecoveredConditionalSink(Protocol):
    """Phase 3 NTConditionalManager 须实现的恢复注入入口（本模块定义的契约）.

    管理器实现 ``register_recovered`` 后，``restore_manager`` 逐条把恢复快照注入。
    入口职责：把**已存在**的腿订单登记进管理器登记表并重建索引/监听，
    不重新 send_order / send_command；cond_id 已存在时返回 False（跳过不覆盖）。
    """

    def register_recovered(self, cond_id: str, kind: str, legs: list[Any]) -> bool: ...


def _kind_for_list_id(list_id_value: str) -> str | None:
    """按 OrderListId 值前缀识别条件单种类，非条件单列表返回 None."""
    if list_id_value.startswith(_OCO_LIST_PREFIX):
        return KIND_OCO
    if list_id_value.startswith(_BRKT_LIST_PREFIX):
        return KIND_BRACKET
    return None


def _collect_active_orders(cache: Cache) -> list[Any]:
    """扫描 NT Cache 活动订单（open ∪ inflight ∪ emulated），按 coid 去重.

    每个查询方法独立容错：方法缺失或查询抛异常只 WARNING 并跳过该集合，
    绝不冒泡（对齐旧 restore_from_db 的恢复失败汇总语义）。
    """
    collected: dict[ClientOrderId, Any] = {}
    for method_name in _ACTIVE_QUERY_METHODS:
        query = getattr(cache, method_name, None)
        if query is None:
            logger.warning("NT Cache 缺少查询方法 %s，跳过该活动集合（NT 版本过旧？）", method_name)
            continue
        try:
            orders = query()
        except Exception as e:
            logger.warning("NT Cache %s 查询失败，跳过该活动集合: %s", method_name, e)
            continue
        if not isinstance(orders, list):
            logger.warning(
                "NT Cache %s 返回类型异常（期望 list，got %s），跳过该活动集合",
                method_name,
                type(orders).__name__,
            )
            continue
        for order in orders:
            if not hasattr(order, "client_order_id"):
                logger.warning("NT Cache %s 含非 Order 元素，跳过: %r", method_name, order)
                continue
            collected[order.client_order_id] = order
    return sorted(collected.values(), key=lambda o: (o.ts_init, o.client_order_id.value))


def _leg_projection(order: Any) -> str:
    """单腿状态投影.

    优先级：CLOSED > EMULATED（等待本地仿真触发的触发单）> OPEN（含已释放/已提交
    的触发单）> 其余 OrderStatus 名（如 SUBMITTED 已报未确认窗口）。
    """
    if order.is_closed:
        return "CLOSED"
    if order.emulation_trigger != TriggerType.NO_TRIGGER and order.status in (
        OrderStatus.INITIALIZED,
        OrderStatus.EMULATED,
    ):
        return "EMULATED"
    if order.is_open:
        return "OPEN"
    return order.status.name


def _aggregate_projection(legs: list[Any]) -> str:
    """快照状态投影：全腿投影一致取该值，否则 PARTIAL；无腿为 UNKNOWN."""
    if not legs:
        return "UNKNOWN"
    projections = {_leg_projection(leg) for leg in legs}
    if len(projections) == 1:
        return projections.pop()
    return "PARTIAL"


def _is_simple_candidate(order: Any) -> bool:
    """判断活动订单是否为 SIMPLE 条件单候选（无 order_list_id 的触发型订单）.

    两个信号（wheel 实测）：

    - 等待本地仿真触发：``emulation_trigger != NO_TRIGGER``（EMULATED/INITIALIZED）；
    - 已释放触发单：NT 在 OrderReleased 时把 ``emulation_trigger`` 清为
      ``NO_TRIGGER``（``model/orders/base.pyx:1040``），此后只能按订单类型
      （STOP_MARKET / LIMIT_IF_TOUCHED / MARKET_IF_TOUCHED）识别。

    前提假设（SPEC §三实测口径）：触发型订单当前只由条件单域生产（普通单主路径
    只用 LIMIT/MARKET，算法单不走 NT OMS）；若未来普通单路径引入触发型订单，
    Phase 5/6 接线时应为条件单订单加 tag 标记以彻底区分。
    """
    if order.order_list_id is not None:
        return False
    if order.emulation_trigger != TriggerType.NO_TRIGGER:
        return True
    return order.order_type in _TRIGGER_ORDER_TYPES


def _lookup_legs(
    cache: Cache,
    cond_id: str,
    templates: list[Any],
) -> list[Any]:
    """把 OrderList 腿模板解析为 Cache 中的真实缓存对象（缺失腿 WARNING 跳过）."""
    legs: list[Any] = []
    for template in templates:
        cached = cache.order(template.client_order_id)
        if cached is None:
            logger.warning(
                "条件单恢复 %s: 腿 %s 不在 NT Cache 订单表中，跳过该腿",
                cond_id,
                template.client_order_id.value,
            )
            continue
        legs.append(cached)
    return legs


def recover_conditionals(cache: Cache) -> dict[str, RecoverySnapshot]:
    """扫描 NT Cache 活动订单并重建 cond_id → 腿订单映射.

    Parameters
    ----------
    cache : Cache
        NT Cache 实例（冷启动后应先 ``cache_all()`` / ``build_index()`` 由内核
        完成；本函数对查询失败有独立容错，不依赖索引完备性）。

    Returns
    -------
    dict[str, RecoverySnapshot]
        cond_id → 恢复快照。OCO/BRACKET 的 cond_id = OrderListId 值；SIMPLE 的
        cond_id = client_order_id 值。无关普通单（无关联字段、无仿真触发）不收。

    归组逻辑：

    1. 收集活动订单（open ∪ inflight ∪ emulated），按 ``order_list_id`` 值归组；
    2. ``OCO-``/``BRKT-`` 前缀列表：优先用 ``cache.order_list(order_list_id)`` 的
       ``.orders`` 取腿模板（腿可能已关闭——仍在 ``_orders`` 中，状态投影如实反映
       PARTIAL），OrderList 缺失时按订单 ``order_list_id`` 字段兜底；
    3. 无 order_list_id 且 ``emulation_trigger != NO_TRIGGER`` 的触发单 → SIMPLE；
    4. 其余订单不归组（普通单 / 非识别前缀列表）。

    容错语义：单腿缺失、OrderList 缺失、查询失败、腿数量异常一律 WARNING 并
    降级恢复（快照只含可用腿），绝不抛出；全部腿缺失则该条件单跳过（等价于
    旧 load_active 不恢复无有效腿的记录）。
    """
    active = _collect_active_orders(cache)

    by_list: dict[str, list[Any]] = {}
    for order in active:
        order_list_id = order.order_list_id
        if order_list_id is not None:
            by_list.setdefault(order_list_id.value, []).append(order)

    snapshots: dict[str, RecoverySnapshot] = {}
    grouped_coids: set[ClientOrderId] = set()
    for list_id_value in sorted(by_list):
        kind = _kind_for_list_id(list_id_value)
        if kind is None:
            # 非条件单列表（普通批量单等），不归组、不告警（防噪声）
            continue
        order_list_id = OrderListId(list_id_value)
        active_legs = by_list[list_id_value]
        standard = _OCO_EXPECTED_LEGS if kind == KIND_OCO else _BRKT_EXPECTED_LEGS

        order_list: OrderList | None = None
        templates: list[Any]
        try:
            order_list = cache.order_list(order_list_id)
        except Exception as e:
            logger.warning("条件单恢复 %s: order_list 查询失败: %s", list_id_value, e)
        if order_list is not None:
            # 1.231/测试替身暴露 orders；rc7 OrderList 只有 client_order_ids()，逐 coid 从 Cache 取回。
            orders_attr = getattr(order_list, "orders", None)
            if orders_attr is not None:
                templates = list(orders_attr)
            else:
                cids = order_list.client_order_ids()
                templates = [cached for cid in cids if (cached := cache.order(cid)) is not None]
        else:
            logger.warning(
                "条件单恢复 %s: OrderList 不在 NT Cache（按订单 order_list_id 字段兜底归组）",
                list_id_value,
            )
            templates = list(active_legs)
        expected = len(templates)

        if expected != standard:
            logger.warning(
                "条件单恢复 %s: 腿数量异常（%s 标准 %d，实际 %d），按现有腿恢复",
                list_id_value,
                kind,
                standard,
                expected,
            )
        is_bracket_attr = (
            getattr(order_list, "is_bracket", None) if order_list is not None else None
        )
        if (
            kind == KIND_BRACKET
            and order_list is not None
            and callable(is_bracket_attr)
            and not is_bracket_attr()
        ):
            logger.warning(
                "条件单恢复 %s: BRKT- 前缀但 OrderList.is_bracket() 为 False，按腿原样恢复",
                list_id_value,
            )

        legs = _lookup_legs(cache, list_id_value, templates)
        for leg in legs:
            grouped_coids.add(leg.client_order_id)
        if not legs:
            logger.warning("条件单恢复 %s: 无可用腿（全部缺失），跳过该条件单", list_id_value)
            continue
        if len(legs) < expected:
            logger.warning(
                "条件单恢复 %s: 活动腿缺失（%d/%d），按现有腿降级恢复",
                list_id_value,
                len(legs),
                expected,
            )
        snapshots[list_id_value] = RecoverySnapshot(
            cond_id=list_id_value,
            kind=kind,
            order_list_id=order_list_id,
            legs=legs,
            status=_aggregate_projection(legs),
        )

    for order in active:
        if order.client_order_id in grouped_coids:
            continue
        if not _is_simple_candidate(order):
            # 无关普通单（无关联字段、非触发型订单），不归组
            continue
        snapshots[order.client_order_id.value] = RecoverySnapshot(
            cond_id=order.client_order_id.value,
            kind=KIND_SIMPLE,
            order_list_id=None,
            legs=[order],
            status=_aggregate_projection([order]),
        )

    if snapshots:
        counts: dict[str, int] = {}
        for snapshot in snapshots.values():
            counts[snapshot.kind] = counts.get(snapshot.kind, 0) + 1
        logger.info(
            "NT Cache 条件单恢复完成: OCO=%d BRACKET=%d SIMPLE=%d",
            counts.get(KIND_OCO, 0),
            counts.get(KIND_BRACKET, 0),
            counts.get(KIND_SIMPLE, 0),
        )
    return snapshots


def restore_manager(
    manager: RecoveredConditionalSink,
    snapshots: dict[str, RecoverySnapshot],
) -> list[str]:
    """把恢复快照逐条注入已构造的 Phase 3 NTConditionalManager.

    Parameters
    ----------
    manager : RecoveredConditionalSink
        Phase 3 管理器（本函数运行时按 ``register_recovered`` 入口鸭子类型探测，
        不 import 管理器模块——Phase 4 落地时该管理器尚未合入 master）。
    snapshots : dict[str, RecoverySnapshot]
        ``recover_conditionals`` 的返回值。

    Returns
    -------
    list[str]
        问题/说明消息列表（空列表 = 全部注入成功）。条目语义：
        - 管理器缺少 ``register_recovered`` 入口 → 返回一条设计说明消息
          （见 ``_RESTORE_ENTRY_MISSING_NOTE``，含推荐接线方式，不抛异常）；
        - 管理器对某 cond_id 返回 False（已存在）→ 跳过消息；
        - 注入抛异常 → WARNING + 该条失败消息，继续注入其余快照。

    注意
    ----
    禁止修改 ``nt_conditional_manager.py``：本函数只做调用侧适配。Phase 3 管理器
    若提供 ``register_recovered(cond_id, kind, legs) -> bool`` 即直接可用；若仅有
    create_* 构造，调用方按 ``_RESTORE_ENTRY_MISSING_NOTE`` 的接线方式自行重建。
    """
    messages: list[str] = []
    if not snapshots:
        return messages
    register = getattr(manager, "register_recovered", None)
    if register is None or not callable(register):
        logger.warning("NTConditionalManager 无 register_recovered 入口，恢复注入跳过")
        messages.append(_RESTORE_ENTRY_MISSING_NOTE)
        return messages

    ok_count = 0
    for cond_id in sorted(snapshots):
        snapshot = snapshots[cond_id]
        try:
            registered = register(cond_id, snapshot.kind, list(snapshot.legs))
        except Exception as e:
            logger.warning("条件单恢复注入 %s 失败: %s", cond_id, e)
            messages.append(f"{cond_id}: 注入异常: {e}")
            continue
        if registered:
            ok_count += 1
        else:
            messages.append(f"{cond_id}: 管理器已存在该条件单，跳过覆盖")
    logger.info("条件单恢复注入完成: %d/%d", ok_count, len(snapshots))
    return messages


def persist_conditional_meta(cache: Cache, cond_id: str, meta: dict[str, Any]) -> bool:
    """测试替身：NT Cache 通用 KV。生产创建/恢复禁止再走本函数当耐久路径.

    建设权威 2026-08-25：跨重启身份只认 SQLite 账本。本函数仅供单测往返.

    Parameters
    ----------
    cache : Cache
        NT Cache 实例。
    cond_id : str
        条件单 ID（与 ``recover_conditionals`` 的 cond_id 同口径）。
    meta : dict[str, Any]
        规格元数据（trigger_price / 关联字段等）；JSON 可序列化即可。

    Returns
    -------
    bool
        True = 写入成功；False = 写入异常（WARNING 记录，不抛出）。

    1.231 核实结论：NT Cache **存在**通用 KV（``Cache.add(key: str, value: bytes)``
    / ``Cache.get(key) -> bytes | None``），有 backing 库（Redis）时 ``add`` 落库
    （键前缀 ``general:``），重启后先 ``cache_general()`` 从库加载。故本函数按真实
    实现落地，不做 NotImplemented 降级。补充说明：条件单规格元数据本就依附订单
    字段（trigger_price/关联字段/OrderList），通用 KV 只是可选补充，不是恢复的
    必需前置——``recover_conditionals`` 不依赖本表存在。
    """
    if not cond_id:
        raise ValueError("cond_id 不能为空")
    write_ok = False
    try:
        payload = json.dumps(meta, ensure_ascii=False, sort_keys=True, allow_nan=False).encode(
            "utf-8"
        )
        cache.add(f"{_META_KEY_PREFIX}{cond_id}", payload)
        write_ok = True
    except Exception as e:
        logger.warning("条件单元数据写入失败 (%s): %s", cond_id, e)
        write_ok = False
    if not write_ok:
        return False
    return write_ok


def load_conditional_meta(cache: Cache, cond_id: str) -> dict[str, Any] | None:
    """从 NT Cache 通用 KV 读取条件单规格元数据.

    Parameters
    ----------
    cache : Cache
        NT Cache 实例（重启后须已 ``cache_general()`` 加载通用 KV）。
    cond_id : str
        条件单 ID。

    Returns
    -------
    dict[str, Any] or None
        元数据 dict；不存在返回 None；字节损坏/JSON 非法/非 dict 形态 WARNING 并
        返回 None（容错降级，对齐旧 load_by_id 的 JSON 解析失败语义）。

    Raises
    ------
    ValueError
        cond_id 为空。
    """
    if not cond_id:
        raise ValueError("cond_id 不能为空")
    raw: Any = None
    read_failed = False
    try:
        raw = cache.get(f"{_META_KEY_PREFIX}{cond_id}")
    except Exception as e:
        logger.warning("条件单元数据读取失败 (%s): %s", cond_id, e)
        read_failed = True
    if read_failed:
        return None
    if raw is None:
        return None
    parsed: Any = None
    corrupt = False
    try:
        parsed = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        logger.warning("条件单元数据损坏 (%s): %s", cond_id, e)
        corrupt = True
    if corrupt:
        return None
    if not isinstance(parsed, dict):
        logger.warning(
            "条件单元数据形态非法 (%s): 期望 dict，got %s",
            cond_id,
            type(parsed).__name__,
        )
        return None
    return parsed
