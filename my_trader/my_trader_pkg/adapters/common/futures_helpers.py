"""期货风控横切 helper 层(§11 G0)—— 唯一权威 glue,供后续 A/B/C/D guard 调用。

§11 把 ``CtpPositionLedger``(``adapters/ctp/position_ledger.py``)称作期货持仓**地基**
(分多空×今昨手数账本)。**本模块不是地基、不取代它**,而是它之上/之旁的一层**薄 glue
helper**:把散落在 ctp adapter 各处的「是不是期货 / 取乘数 / 取涨跌停 / 取整手」逻辑
集中成**唯一入口**,让 A(EnginePositionGuard T+1)/ B(NetExposureGuard 多空敞口)/
C(MarginGuard)/ D(DailyLossGuard 空头·涨跌停)四块 guard 改造时直接调用,而非各自重写
横切逻辑(对齐 ``authority_sources.md`` 硬约束 #1「禁止同语义、双实现」)。

每个 helper 都是**薄薄一层委托**,委托既有权威实现,绝不重写:

- :func:`is_futures` —— 委托本模块常量 ``SUPPORTED_FUTURES_EXCHANGES`` + NT ``FuturesContract``
- :func:`get_multiplier` —— 委托 NT ``FuturesContract.multiplier``(引擎 cache)/
  ``InstrumentMetaPayload.multiplier``(Worker 跨进程),**显式依赖注入**,禁伪造单参
- :func:`get_price_limits` —— 委托 ``MarketDataView.get_rich_quote()``,内部统一哨兵/NaN 兜底
- :func:`get_lot_size` —— 按 :func:`is_futures` 分流:期货 1 手 / A 股委托
  ``adapters.common.order_request_builder.get_lot_size``(不改其签名、不重写其规则)
- :func:`gross_notional` —— 纯算术便利函数,供 B 块算「乘数校正后 gross 敞口」原料

**分层与落地位置(§11 G0 决策 Y,2026-08-18 迁移修订)**:本模块原放 ctp adapter 侧,
经 A-25 裁决 B 彻底版迁至 ``adapters/common/``(通道中立共享层,与 fund_query /
risk_pipeline 等同批)。``is_futures`` 的判据 ``SUPPORTED_FUTURES_EXCHANGES`` 定义随迁
本模块;guard(``python/`` 根层)→ adapter 是正常依赖方向。**仍刻意不放 ``python/common/``,
避免为了「通用」而开根层 common→adapters 反向依赖(见 ``code_layering.md``)。

**M0 友好(脱 NT/CTP SDK 可工作)**:模块顶层只 import 标准库 + 本地常量 +
``common.quote_utils``;NT ``FuturesContract`` 用 ``HAS_NAUTILUS`` 标志 + try/except 守卫;
A 股 lot_size 委托同包 ``adapters.common.order_request_builder``(A 股分支内惰性 import)。

**配套 fake(``authority_sources.md`` 硬约束 #3)**:所有 helper 走显式依赖注入,本模块
底部提供 :class:`FakeInstrumentCache` / :class:`FakeRichQuoteView` 供单测注入,脱真实 SDK 运行。
"""

from __future__ import annotations

import logging
import math
from types import SimpleNamespace
from typing import Any, Final

from my_trader_pkg.common.quote_utils import is_valid_price

# 2026-08-18 共享层迁移(A-25 裁决 B 彻底版):本模块自 ``adapters/ctp`` 迁入,以下两常量
# 定义随迁 —— ``SUPPORTED_FUTURES_EXCHANGES`` 是平台级期货交易所清单(非 CTP wire 协议
# 常量);``CTP_PRICE_SENTINEL_THRESHOLD`` 是横切的"无值哨兵"阈值。``adapters/ctp/
# constants.py`` 与 ``quote_tick.py`` 原位 re-export,保持 ctp 包内消费面不变。
SUPPORTED_FUTURES_EXCHANGES: Final[frozenset[str]] = frozenset(
    {"SHFE", "DCE", "CZCE", "CFFEX", "INE", "GFEX"}
)
# CTP 价格哨兵阈值:>= 此值视为"无值"(DBL_MAX ≈ 1.797e308)。用 1e300 作阈值,
# 既能命中 DBL_MAX,也能容忍接近上限的异常大值。
CTP_PRICE_SENTINEL_THRESHOLD: Final[float] = 1e300

logger = logging.getLogger(__name__)

#: NT FuturesContract 类句柄;无 nautilus 时为 None(M0 纯映射最小环境)。
#: 用 Any 变量承载类别名 —— 若直接以 None 覆盖 import 别名, mypy 会按
#: 「对类型名赋值」报 misc/assignment 双重错误。
_FuturesContract: Any = None
try:
    from nautilus_trader.model import FuturesContract as _FuturesContractCls

    _FuturesContract = _FuturesContractCls
    HAS_NAUTILUS = True
except ImportError:  # pragma: no cover - M0 纯映射最小环境
    HAS_NAUTILUS = False

#: 惰性缓存 NT ``InstrumentId`` 类(:func:`resolve_full_instrument_id` 探测用)。
_INSTRUMENT_ID_CLS: Any = None


def _nt_instrument_id_cls() -> Any:
    """惰性取 NT ``InstrumentId`` 类;M0 无 nautilus 时返 ``None``(保持模块可 import)。"""
    global _INSTRUMENT_ID_CLS
    if _INSTRUMENT_ID_CLS is None:
        if not HAS_NAUTILUS:
            return None
        try:  # pragma: no cover - 取决于环境
            from nautilus_trader.model import InstrumentId

            _INSTRUMENT_ID_CLS = InstrumentId
        except ImportError:  # pragma: no cover
            return None
    return _INSTRUMENT_ID_CLS


#: 乘数取不到时的兜底值(A 股 / 无合约元数据时乘数语义即 1.0)。
DEFAULT_MULTIPLIER: Final[float] = 1.0

#: 期货固定按「手」,每手 1(对齐 ``build_ctp_futures_contract`` 的 ``lot_size=1``)。
FUTURES_LOT_SIZE: Final[int] = 1


# ═══════════════════════════════════════════════════════════════════
# is_futures —— 是不是期货标的(多态、脱 NT 可工作)
# ═══════════════════════════════════════════════════════════════════
def _venue_str(venue: Any) -> str | None:
    """从 NT ``Venue`` / 字符串等取出交易所简称字符串。"""
    if venue is None:
        return None
    # NT Venue 有 .value(str);退化用 str()。
    value = getattr(venue, "value", None)
    if isinstance(value, str) and value:
        return value
    text = str(venue).strip()
    return text or None


def _extract_venue(obj: Any) -> str | None:
    """从多态入参提取交易所简称:``InstrumentId`` / ``FuturesContract`` / venue 串 / 全 id 串。

    返回 ``None`` 表示无法判定。
    """
    if obj is None:
        return None
    # 1) 直接带 .venue 的对象(NT InstrumentId / 部分 instrument)
    venue = _venue_str(getattr(obj, "venue", None))
    if venue is not None:
        return venue
    # 2) 带 .id 的 instrument(.id.venue)
    id_attr = getattr(obj, "id", None)
    if id_attr is not None:
        venue = _venue_str(getattr(id_attr, "venue", None))
        if venue is not None:
            return venue
    # 3) 字符串:venue 串("SHFE")或全 id 串("rb2510.SHFE")
    if isinstance(obj, str):
        s = obj.strip()
        if not s:
            return None
        return s.rsplit(".", 1)[-1] if "." in s else s
    return None


def is_futures(obj: Any) -> bool:
    """判定标的是否为期货。

    多态支持:NT ``InstrumentId`` / NT ``FuturesContract`` 实例 / venue 字符串
    (``"SHFE"``)/ 全 instrument_id 字符串(``"rb2510.SHFE"``)。

    判据(任一命中即 True):
      1. NT 可用且入参是 ``FuturesContract`` 实例(``isinstance``);
      2. 提取出的交易所 ∈ :data:`SUPPORTED_FUTURES_EXCHANGES`
         (``SHFE/DCE/CZCE/CFFEX/INE/GFEX``,大小写不敏感)。

    **脱 NT 可工作**:无 nautilus_trader 时跳过 ``isinstance`` 分支,核心逻辑纯靠
    venue 成员判定(M0 友好)。A 股 venue(``SH/SZ/BJ``)及未知 venue 均返回 False。
    """
    if HAS_NAUTILUS and _FuturesContract is not None and isinstance(obj, _FuturesContract):
        return True
    venue = _extract_venue(obj)
    if venue is None:
        return False
    return venue.upper() in SUPPORTED_FUTURES_EXCHANGES


# ═══════════════════════════════════════════════════════════════════
# get_multiplier —— 合约乘数(显式依赖注入,禁伪造单参、禁硬编码)
# ═══════════════════════════════════════════════════════════════════
def _coerce_multiplier(raw: Any) -> float | None:
    """把乘数原料(NT ``Quantity`` / float / int)归一为有效正 float;无效返回 ``None``。"""
    # §11 审计 P3-8:拒 bool(float(True)=1.0 会被误当合法乘数 1;与 _sanitize_limit 对齐)。
    if raw is None or isinstance(raw, bool):
        return None
    # NT Quantity:优先 .as_double() 取 float。
    as_double = getattr(raw, "as_double", None)
    try:
        value = float(as_double()) if callable(as_double) else float(raw)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(value) or value <= 0.0:
        return None
    return value


def get_multiplier(
    instrument_id: Any,
    *,
    cache: Any = None,
    meta: Any = None,
) -> float:
    """取合约乘数(float),**必须显式注入数据源**。

    取值优先级 = ``cache`` → ``meta``(同传时 cache 优先,但 cache **未命中或乘数无效**会
    **回退** ``meta``);两源都取不到有效乘数时按 :func:`is_futures` 分流:

    - **期货** —— **fail-closed,raise** :class:`ValueError`(拒绝按 1.0 估算)。期货合约
      元数据缺失若静默兜底 1.0,会让后续保证金 / 敞口 guard 按乘数 1 计算(IF 实际 300、
      IC 200)→ 最高数百倍**低估**真实头寸。实盘风控必须 fail-closed:把「取不到」上抛给
      调用方 guard 拒单 / 告警,**绝不静默返回 1.0**。
    - **非期货(A 股)** —— 兜底 :data:`DEFAULT_MULTIPLIER`(1.0)并告警(A 股乘数本就是 1)。

    权威源(二选一 / 可同传,对应两个进程):
      - 引擎侧:传 ``cache``(NT ``CacheFacade`` 或 duck-typed,需 ``cache.instrument(iid)``),
        读 ``FuturesContract.multiplier``(``Quantity`` → ``.as_double()``)。该值来自 CTP
        ``VolumeMultiple`` 经 ``build_ctp_futures_contract()`` 用 ``Quantity.from_int`` 构造。
      - 跨进程策略侧:传 ``meta``(``InstrumentMetaPayload`` 或 duck-typed,需 ``.multiplier`` float)。

    Parameters
    ----------
    instrument_id
        合约标识(``cache`` 分支用于查 NT cache;两源皆查无时用于 :func:`is_futures` 分流 + 告警)。
    cache
        引擎侧 NT cache 句柄(关键字参数)。
    meta
        Worker 侧合约元数据(关键字参数)。``cache`` 与 ``meta`` 同传时 cache 优先,但 cache
        **未命中或乘数无效**会回退到 ``meta``(NT ``FuturesContract`` 是首选真值权威,缺失才退而求其次)。

    Raises
    ------
    ValueError
        ① ``cache`` 与 ``meta`` 均未注入 —— **刻意 fail-fast**,杜绝「裸单参 + 偷偷 import
        全局 cache」的反模式(``authority_sources.md`` 乘数权威约束);
        ② **期货**合约从注入源取不到有效乘数 —— **fail-closed**,拒绝按 1.0 估算。

    Notes
    -----
    **禁止**硬编码乘数表,**禁止** import 全局 cache 伪造 ``get_multiplier(iid)`` 单参签名。

    **已知 schema 层局限(本 helper 层不修)**:``InstrumentMetaPayload.multiplier`` 默认
    ``1.0``(``ipc/strategy_protocol.py``),故期货 ``meta`` **漏填**乘数时本函数收到的是合法
    正 float ``1.0`` —— 与「真实乘数恰为 1」无法区分,会静默通过(不 raise、不告警)。根治需
    在 schema 层把默认改成哨兵(如 ``None`` / ``0``)并在 payload 构造侧校验期货必填,属
    schema 层职责,留作后续 chip。本层只保证「期货 + 任何源都取不到有效乘数」时 fail-closed。
    """
    if cache is None and meta is None:
        raise ValueError(
            "get_multiplier 必须显式注入 cache(引擎侧)或 meta(Worker 侧),"
            "禁止裸单参 + 偷偷 import 全局 cache(authority_sources.md 乘数权威约束)"
        )

    value: float | None = None

    # 引擎侧优先:NT cache.instrument(iid).multiplier
    if cache is not None:
        instrument = None
        try:
            instrument = cache.instrument(instrument_id)
        except TypeError:
            # ★真 NT ``Cache.instrument()`` 是 Cython 强类型,**只收 InstrumentId 对象、拒 str**;
            # 而 NEG / DailyLoss / execution 期货敞口校验传的是裸全 id 字符串("rb2510.SHFE")。
            # 修前:真引擎里命中 TypeError → 被吞作「查无」→ 期货 fail-closed 拒掉**每一笔**期货单
            # (NEG)/ 漏算期货浮亏(DailyLoss)。单测用 str-keyed FakeInstrumentCache 测不出,
            # M1b 真 TTS e2e 才暴露。→ 转成 InstrumentId 重试;无 nautilus / 转换失败则视作查无。
            iid_cls = _nt_instrument_id_cls()
            if iid_cls is not None and isinstance(instrument_id, str):
                try:
                    instrument = cache.instrument(iid_cls.from_str(instrument_id))
                except Exception as exc2:
                    logger.debug(
                        "get_multiplier cache.instrument(InstrumentId(%r)) 重试异常: %s",
                        instrument_id,
                        exc2,
                    )
        except Exception as exc:
            logger.debug("get_multiplier cache.instrument(%s) 异常: %s", instrument_id, exc)
        if instrument is not None:
            value = _coerce_multiplier(getattr(instrument, "multiplier", None))
        # cache 未命中 / 乘数无效 → 不终结,fall-through 回退 meta(若同传)

    # 回退跨进程策略侧:InstrumentMetaPayload.multiplier
    if value is None and meta is not None:
        value = _coerce_multiplier(getattr(meta, "multiplier", None))

    if value is not None:
        return value

    # 两源都取不到有效乘数 → 按 is_futures fail-closed 分流
    if is_futures(instrument_id):
        raise ValueError(
            f"get_multiplier 取不到 {instrument_id!r} 的有效乘数,拒绝按 1 估算"
            "(期货合约元数据缺失;静默兜底 1.0 会让保证金 / 敞口按乘数 1 计算→数百倍低估,"
            "实盘风控 fail-closed,请调用方 guard 拒单 / 告警)"
        )
    logger.warning(
        "get_multiplier 取不到 %s 的有效乘数,非期货(A 股)兜底 %.1f",
        instrument_id,
        DEFAULT_MULTIPLIER,
    )
    return DEFAULT_MULTIPLIER


# ═══════════════════════════════════════════════════════════════════
# get_price_limits —— 涨跌停取值唯一入口(内部全量有效性校验)
# ═══════════════════════════════════════════════════════════════════
def _sanitize_limit(raw: Any) -> float | None:
    """涨跌停单侧统一兜底:bool / NaN / 非有限 / ``<=0`` / CTP ``DBL_MAX`` 哨兵 / 华鑫默认 0.0 → ``None``。"""
    # 拒 bool:True/False 经 float 会变 1.0/0.0,与 common.quote_utils.is_non_negative_finite 对齐
    if isinstance(raw, bool):
        return None
    if not is_valid_price(raw):  # 拒 None / NaN / Inf / <=0(含华鑫默认 0.0)
        return None
    value = float(raw)
    if abs(value) >= CTP_PRICE_SENTINEL_THRESHOLD:  # CTP "无值" 哨兵(DBL_MAX≈1.797e308)
        return None
    return value


def get_price_limits(
    instrument_id: Any,
    *,
    view: Any = None,
) -> tuple[float | None, float | None]:
    """取标的涨跌停价 ``(upper, lower)`` —— **涨跌停取值的唯一入口**,内部完成全部有效性校验。

    权威源 = ``MarketDataView.get_rich_quote(instrument_id)``(独立行情通道,不进 NT
    ``cache.quote_tick``)。从 rich quote 对象读 ``upper_limit`` / ``lower_limit``,**任一侧**
    无效(NaN / 非有限 / ``<=0`` / CTP ``DBL_MAX`` 哨兵 / 华鑫默认 0.0)就把**该侧**返回
    ``None``;无 quote 时返回 ``(None, None)``。**绝不向上透传**哨兵 / NaN / 0.0。

    两套行情对象字段同名但默认值不同(华鑫缺值 0.0 / CTP 缺值 NaN),本入口统一兜底语义。

    Parameters
    ----------
    instrument_id
        合约标识(str 或 NT ``InstrumentId``,由 provider 自行处理类型)。
    view
        可注入的 ``MarketDataView``(关键字参数,默认取全局单例);单测注入
        :class:`FakeRichQuoteView` 即可脱真实行情运行。

    Notes
    -----
    本入口只读「涨跌停价数值」并做哨兵/NaN 兜底;**封板状态判定**(is_at_limit_up /
    sealed)仍归 ``price_limit_tracker.py``,本模块不重造。**后续 A/B/C/D guard 禁止**
    再自行读 ``upper_limit`` 字段 + 自做 ``isfinite`` 校验(那是 ``huaxin/execution_algo.py``
    的旧模式,留作后续 chip 迁移目标),统一走本入口。
    """
    if view is None:
        from my_trader_pkg.market.market_data_view import get_market_data_view

        view = get_market_data_view()
    quote = view.get_rich_quote(instrument_id)
    if quote is None:
        return (None, None)
    upper = _sanitize_limit(getattr(quote, "upper_limit", None))
    lower = _sanitize_limit(getattr(quote, "lower_limit", None))
    return (upper, lower)


# ═══════════════════════════════════════════════════════════════════
# get_lot_size —— 按 is_futures 分流的统一只读入口
# ═══════════════════════════════════════════════════════════════════
def get_lot_size(instrument_id: Any, *, client: Any = None) -> int:
    """取整手大小,按 :func:`is_futures` 分流:期货 1 手 / A 股委托 huaxin 既有实现。

    - **期货**(``is_futures`` 命中):固定 :data:`FUTURES_LOT_SIZE`(1 手),无需 ``client``。
      对齐 ``build_ctp_futures_contract`` 的 ``lot_size=Quantity.from_int(1)``。
    - **A 股**:**委托** ``adapters.common.order_request_builder.get_lot_size(client, iid)``
      (主板 100 / 科创 200 / 北交 100 / 债券 10 / ETF 100 等;**不改其签名、不重写其规则**,
      惰性 import 避免 ctp→huaxin 顶层耦合)。该权威实现 client-bound(用 ``client._lot_size_cache``
      + ``MT_EXECUTION_LOT_SIZE_*`` env 覆盖),故 A 股分支**必须**注入 ``client``。

    Parameters
    ----------
    instrument_id
        合约标识(str / NT ``InstrumentId`` / ``FuturesContract``,经 :func:`is_futures` 判定)。
    client
        华鑫执行客户端句柄(关键字参数);仅 A 股分支需要。

    Raises
    ------
    ValueError
        A 股分支但未注入 ``client``(huaxin 权威实现 client-bound,无法脱 client 求值)。

    Notes
    -----
    本入口只提供「期货/A 股」分流,**不接线**任何现有调用方(algo_executor 的 ``lot_size_fn``
    回调机制、fat_finger 等保持原样),供后续 A/B/C/D 改造时统一调用,免各自重写分流。
    """
    if is_futures(instrument_id):
        return FUTURES_LOT_SIZE
    if client is None:
        raise ValueError(
            f"get_lot_size A 股分支需注入 client(huaxin 权威实现 client-bound),"
            f"instrument_id={instrument_id!r}"
        )
    from my_trader_pkg.adapters.common.order_request_builder import get_lot_size as _hx_get_lot_size

    return _hx_get_lot_size(client, str(instrument_id))


# ═══════════════════════════════════════════════════════════════════
# gross_notional —— B 块「乘数校正后 gross 敞口」纯函数原料口子
# ═══════════════════════════════════════════════════════════════════
def gross_notional(
    long_qty: float,
    short_qty: float,
    multiplier: float,
    price: float,
) -> float:
    """单标的乘数校正后 gross 名义敞口 = ``(|long| + |short|) × multiplier × price``。

    供 B 块(NetExposureGuard 多空敞口)算「对冲场景真实 gross 敞口」用:对冲场景
    net=0 但 gross>0,只看 net 会掩盖真实头寸。本函数是**无任何全局/cache/行情依赖的
    纯算术**,乘数与价格由调用侧(B 块 guard)经 :func:`get_multiplier` / 行情注入。

    **刻意只出原料、不接乘数进仓位层**:乘数注入留在调用侧,敞口公式留在 B 块,
    避免仓位层反向依赖行情/合约层。多空手数(``long_qty`` / ``short_qty``)取绝对值,
    防止误传符号量。
    """
    return (abs(float(long_qty)) + abs(float(short_qty))) * float(multiplier) * float(price)


# ═══════════════════════════════════════════════════════════════════
# project_position_after —— 期货「先平反向、余开仓」多空投影(唯一权威)
# ═══════════════════════════════════════════════════════════════════
def project_position_after(
    cur_long: int,
    cur_short: int,
    *,
    is_buy: bool,
    qty: int,
    force_open: bool = False,
) -> tuple[int, int]:
    """模拟一笔报单**成交后**的 ``(多头手数, 空头手数)`` —— 期货多空双向「先平反向、余开仓」。

    BUY 先平**空头**反向持仓、余量开多;SELL 先平**多头**反向持仓、余量开空(与
    :meth:`CtpPositionLedger.plan_offsets` 「先平反向」**同口径**,但**不分今 / 昨**,只算
    多空合计手数 —— 净 / 总敞口前向校验只关心多空合计,不关心平今 / 平昨)。

    供 ``NetExposureGuard`` 净 / 总敞口前向校验(``_check_can_trade_locked`` 期货分支)与
    ``EnginePositionGuard`` 单标的 gross 持仓上限(§11 A 残留修复)**共用同一份投影**,
    对齐 ``authority_sources.md`` #1「禁止同语义、双实现」。纯算术、无任何全局 / 行情 /
    SDK 依赖;入参取绝对值 + 夹非负,防误传符号量 / 负数量。

    Parameters
    ----------
    cur_long, cur_short
        当前多 / 空头**合计手数**(非负;内部对负数夹到 0)。
    is_buy
        本单方向(``True``=BUY 平空余开多;``False``=SELL 平多余开空)。
    qty
        本单手数(非负;内部对负数夹到 0)。
    force_open
        审计 INT-4 补全(NEG/EPG 半边):本单带**强制开仓**语义(CombOffsetFlag=Open,
        如 Web ``reverse_position`` 反手开腿 ``open_only=True``)—— 不平反向、全量直接开
        同方向。缺省 ``False`` 保持「先平反向」既有口径,全部既有调用方零行为变更。
        reverse 场景平腿未成交、账本仍含旧仓,按「先平反向」投影会把强制开腿误判为平仓
        (NEG net/gross 增量算成负、EPG gross 算成降 → 前向校验对该腿失效);
        ``force_open=True`` 按真实 Open 终态投影。

    Returns
    -------
    tuple[int, int]
        ``(成交后多头手数, 成交后空头手数)``,均 ``>= 0``。
    """
    try:
        q = 0 if isinstance(qty, bool) else max(0, int(qty))
    except (TypeError, ValueError, OverflowError):
        q = 0
    try:
        cl = 0 if isinstance(cur_long, bool) else max(0, int(cur_long))
        cs = 0 if isinstance(cur_short, bool) else max(0, int(cur_short))
    except (TypeError, ValueError, OverflowError):
        return (0, 0)
    if force_open:
        # 强制开仓:不平反向,全量开同方向(与柜台 CombOffsetFlag=Open 真实终态一致)。
        return (cl + q, cs) if is_buy else (cl, cs + q)
    if is_buy:
        new_short = max(0, cs - q)
        new_long = cl + max(0, q - cs)
    else:
        new_long = max(0, cl - q)
        new_short = cs + max(0, q - cl)
    return new_long, new_short


# ═══════════════════════════════════════════════════════════════════
# resolve_full_instrument_id —— CTP 裸合约码 → 全 NT id(key 空间归一化唯一入口)
# ═══════════════════════════════════════════════════════════════════
def resolve_full_instrument_id(symbol: Any, *, cache: Any) -> str | None:
    """把 CTP **裸合约码**(``rb2510``)解析为**全 NT id**(``rb2510.SHFE``)。

    §11 B 块接线的 key 空间归一化唯一权威。``CtpPositionLedger`` 以柜台**裸合约码**
    为键(``order_mapping`` / ``connection.on_rsp_qry_position`` 均
    ``str(InstrumentID)``,无交易所后缀),而 ``MarketDataView.get_price_or_none`` /
    :func:`get_multiplier` 都按**全 NT id**(``symbol.venue``)查 NT cache。两者 key
    空间不一致:裸键直接查行情 / cache 必 miss → 期货敞口被静默算成 0(P0 风控形同
    虚设,只多一条 WARNING)。本函数据 NT cache 把裸码补上**正确**交易所后缀。

    解析法:期货裸码的交易所是确定的(``rb`` 只在 SHFE),逐个候选期货交易所
    (:data:`SUPPORTED_FUTURES_EXCHANGES`,**排序后**确定序避免歧义不确定)拼
    ``f"{symbol}.{venue}"`` 查 ``cache.instrument``,首个命中的即真值。**只认 cache
    已加载的合约**:任何交易所都查不到 → 返回 ``None``(调用侧 fail-closed,与
    G0 #436「期货取不到乘数拒单 / 跳过」一致,绝不瞎猜交易所)。

    Parameters
    ----------
    symbol
        裸合约码(``"rb2510"``);或**已含 venue 后缀**的全 id / NT ``InstrumentId``
        —— 此时视作已归一化,直接返回其 ``str``(**幂等**,供调用方统一调用而无需先
        判 key 形态)。
    cache
        NT ``CacheFacade``(或 duck-typed,需 ``cache.instrument(InstrumentId)``)。
        缺失 / 无 nautilus → ``None``。

    Returns
    -------
    str | None
        全 NT id 字符串(``"rb2510.SHFE"``);无 cache / 无 nautilus / 任何交易所都
        查不到 → ``None``。
    """
    s = str(symbol).strip()
    if not s:
        return None
    if "." in s:
        return s  # 已是全 id(或 NT InstrumentId 的 str),幂等返回
    if cache is None:
        return None
    iid_cls = _nt_instrument_id_cls()
    if iid_cls is None:  # M0 无 nautilus:无法构造 InstrumentId 探测
        return None
    for venue in sorted(SUPPORTED_FUTURES_EXCHANGES):
        full = f"{s}.{venue}"
        try:
            iid = iid_cls.from_str(full)
        except Exception:
            logger.debug("构造 InstrumentId 失败跳过该交易所: full=%r", full, exc_info=True)
            continue
        try:
            inst = cache.instrument(iid)
        except Exception:
            inst = None
        if inst is not None:
            return full
    return None


# ═══════════════════════════════════════════════════════════════════
# 配套 fake(authority_sources.md 硬约束 #3:权威源须配套 mock/fake)
# ═══════════════════════════════════════════════════════════════════
class _FakeQuantity:
    """模拟 NT ``Quantity``:仅实现 ``as_double()``,供 :class:`FakeInstrumentCache` 返回乘数。"""

    __slots__ = ("_value",)

    def __init__(self, value: float) -> None:
        self._value = float(value)

    def as_double(self) -> float:
        return self._value


class FakeInstrumentCache:
    """:func:`get_multiplier` 引擎侧可注入 fake:模拟 ``cache.instrument(iid).multiplier``。

    用法::

        cache = FakeInstrumentCache({"rb2510.SHFE": 10.0})
        get_multiplier("rb2510.SHFE", cache=cache)  # → 10.0
    """

    def __init__(self, multipliers: dict[str, float]) -> None:
        self._multipliers = {str(k): float(v) for k, v in multipliers.items()}

    def instrument(self, instrument_id: Any) -> Any:
        value = self._multipliers.get(str(instrument_id))
        if value is None:
            return None
        return SimpleNamespace(multiplier=_FakeQuantity(value))


class FakeRichQuoteView:
    """:func:`get_price_limits` 可注入 fake:模拟 ``MarketDataView.get_rich_quote()``。

    用法::

        view = FakeRichQuoteView({"rb2510.SHFE": SimpleNamespace(upper_limit=3800.0, lower_limit=3200.0)})
        get_price_limits("rb2510.SHFE", view=view)  # → (3800.0, 3200.0)
    """

    def __init__(self, quotes: dict[str, Any]) -> None:
        self._quotes = {str(k): v for k, v in quotes.items()}

    def get_rich_quote(self, instrument_id: Any) -> Any:
        return self._quotes.get(str(instrument_id))

    def get_price_or_none(self, instrument_id: Any) -> Any:
        """模拟 ``MarketDataView.get_price_or_none()`` —— 本 fake 不持中间价快照,统一返回
        ``None``(= 缺价语义:调用方按"该标的未实现盈亏贡献 0"处理,见
        ``daily_loss_guard._compute_unrealized_pnl_unlocked``)。

        补这个方法是为了让 ``FakeRichQuoteView`` 成为**完整的 MarketDataView 替身**:当它
        被某测试设成全局视图(``market_data_view._VIEW`` / ``engine_context.market_data_view``)
        遗留下来时,``DailyLossGuard`` 拒单路径
        ``_evaluate_breach_unlocked → _compute_unrealized_pnl_unlocked`` 会遍历全局
        ``PositionCostLedger`` 并对每个残留持仓调 ``get_price_or_none``。旧 fake 只实现
        ``get_rich_quote`` → 此时抛 ``AttributeError``,让本无关的用例假红(只有门禁按字母
        序整跑、前面的测试碰巧先清空全局账本时才偶然变绿)。返回 ``None`` 既消除崩溃,又与
        "无快照价"语义一致(不伪造价格、不影响判别力)。
        """
        return None


__all__ = [
    "DEFAULT_MULTIPLIER",
    "FUTURES_LOT_SIZE",
    "HAS_NAUTILUS",
    "FakeInstrumentCache",
    "FakeRichQuoteView",
    "get_lot_size",
    "get_multiplier",
    "get_price_limits",
    "gross_notional",
    "is_futures",
    "project_position_after",
    "resolve_full_instrument_id",
]
