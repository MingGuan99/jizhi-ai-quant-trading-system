"""中立历史装载库：1d 收盘序列、财务历史与每股公积金逐期原始行 (审计工单 L-02 第一期)。

本模块由 ``lt.factors`` (行情/财务装载) 与 ``bc.market_loader`` (``jgjj_pit_rows``)
**逐字下沉**而来，取数口径、缺省参数、日志通道一律不变；原位置保留再导出
(``lt.factors.X is history_loaders.X``)，消费者改指本模块属第二期。

- 行情: 本地 1d 经 ``daily_market_data.read_daily_frames`` 只读取数 (``fill_data=False``),
  首尾非有限段截掉保留有效段 (``finite_span`` 为帧管道语义唯一权威)。
- 财务: xtquant ``get_financial_data`` 四表 (Income/CashFlow/PershareIndex/Balance),
  ``report_type='announce_time'`` 披露日口径, ``store_financial`` 做显式披露日 PIT 闸。
  列名以官方字典与实测探针为准, 禁止凭记忆猜测。
- 每股公积金: ``PershareIndex.s_fa_surpluscapitalps`` 逐报告期原始行, 报告期与公告日
  两列都留 (``end_time`` 只按报告期过滤, 不按公告日)。
- 诚实降级: 任一读数不可得 → 缺席或 None, 禁止编造; 批量按批回退, 单票异常不炸全批。

本模块不得导入任何泳道 (lt/mt/ms/st/bc/mc) 模块: 它是泳道共用的中立层。
"""

from __future__ import annotations

import dataclasses
import datetime as _dt
import logging
import math
from collections import Counter
from collections.abc import Iterable
from typing import Any

from my_trader_pkg.intel.daily_market_data import read_daily_frames
from my_trader_pkg.intel.fin_ttm import sdk_tz_corrected
from my_trader_pkg.intel.source_registry import business_day

# 日志通道沿用原模块名 (第一期只搬家, 日志路由与告警检索口径不变)。
logger = logging.getLogger("intel.lt.factors")
_jgjj_logger = logging.getLogger("intel.bc.market_loader")

_FIN_TABLES = ("Income", "CashFlow", "PershareIndex", "Balance")
# 表名大小写不敏感查表键 (2026-09-09 #4910 独立审计 P2): 官方文档
# docs/xtdata.md §「获取财务数据」列举的表名为 'Pershareindex' (小写 i),
# 而本机探针实测可用的是 'PershareIndex'。两者不一致时若做精确键匹配,
# 一旦 SDK 版本/大小写敏感差异就会让每股指标 (eps/bps/roe/gear_ratio/
# inc_gross_profit) 静默全缺 —— 只表现为「诚实降级」而查不到根因。
# 因此解析时统一小写归一, 读取一律走下列常量。
_T_INCOME = "income"
_T_CASHFLOW = "cashflow"
_T_PERSHARE = "pershareindex"
_T_BALANCE = "balance"
# 取 4 年历史: 3y CAGR 需跨年对齐 y-3 行 (财报披露滞后 ~2-3 月, 3 年窗口不够)
_HISTORY_YEARS = 4
# 3 年价格分位窗口 (因子名 price_pctile_3y / SPEC §6.1「PE/PB 3 年分位」):
# 3 年交易日 ≈ 726 根, 折算日历天 ≈ 726×365/243 ≈ 1090, 再加停牌空档余量。
# 2026-09-09 #4910 独立审计 P3: 原值 800 日历天 ≈ 2.19 年 (≈530 交易日),
# 与注释「~3 年交易日」及因子命名均不符 —— 分位口径系统性偏短。
PRICE_LOOKBACK_DAYS = 1100  # C-04 公开化 (2026-09-13): mt.market_gate 跨泳道消费, 走公开名
_BATCH = 100

# docs/xtdata.md 的 Income 字典：营业收入与营业成本同报告期配对，原金额不换算。
# 缺失列按 None 诚实降级，不回退到营业总收入或旧零占位列。
_COL_REVENUE = "revenue_inc"  # Income: 营业收入
_COL_NP_PARENT = "net_profit_excl_min_int_inc"  # Income: 归母净利润
_COL_COGS = "total_expense"  # Income: 营业成本
_COL_OCF = "net_cash_flows_oper_act"  # CashFlow: 经营活动净现金流
_COL_ANNTIME = "m_anntime"  # 披露日 (YYYYMMDD)
_COL_TIMETAG = "m_timetag"  # 报告期末 (YYYYMMDD; 累计口径对齐用)
_COL_EPS = "s_fa_eps_basic"  # PershareIndex: 基本每股收益
_COL_BPS = "s_fa_bps"  # PershareIndex: 每股净资产
_COL_ROE = "net_roe"  # PershareIndex: 净资产收益率
_COL_GEAR = "gear_ratio"  # PershareIndex: 资产负债率 (%)
_COL_GROSS_INC = "inc_gross_profit"  # PershareIndex: 毛利
_COL_GOODWILL = "goodwill"  # Balance: 商誉
_COL_TOTAL_EQUITY = "total_equity"  # Balance: 股东权益合计
_COL_PARENT_EQUITY = "tot_shrhldr_eqy_excl_min_int"  # Balance: 归母股东权益合计

#: 每股公积金 (送转预期加分唯一输入) —— `PershareIndex.s_fa_surpluscapitalps`
_JGJJ_BATCH = 500
_JGJJ_TABLE = "PershareIndex"
_JGJJ_FIELD = "s_fa_surpluscapitalps"


def _xtdata() -> Any:
    """惰性 import (单测/离线环境不因 import 炸模块)."""
    from xtquant import xtdata

    return xtdata


def finite_span(values: list[float]) -> tuple[int, int]:
    """序列有效段 ``[lo, hi)``: 截掉首尾非有限段 (xtquant 帧对齐填充)。

    **帧管道语义唯一权威** (2026-09-12 收敛): lt/ms 两条装载器共用本原语 ——
    此前 ms 侧各自实现 (或缺失), 与 #5058 修好的 close 口径出现「同帧两列两个
    基址」漂移 (实测 187/4176 只长度不一致)。全非有限 → ``(n, n)`` (调用方按
    缺席处理)。中段非有限不在本函数职责内 (调用方按「数据洞整段弃」处理)。
    """
    lo, hi = 0, len(values)
    while lo < hi and not math.isfinite(values[lo]):
        lo += 1
    while hi > lo and not math.isfinite(values[hi - 1]):
        hi -= 1
    return lo, hi


# 2026-10-05：由 _index_date_str 转正为公开名 —— market_state 泳道需跨泳道取该
# 格式化结果，C-04 明禁跨泳道私有 ._xxx import；纯改名，行为零变化。
def index_date_str(ts: Any) -> str:
    """帧 index 项 → ``YYYYMMDD`` (装载元信息用; 不可解析 → 空串)。"""
    d: _dt.date | None
    try:
        d = ts.date() if hasattr(ts, "date") else _dt.date.fromisoformat(str(ts)[:10])
    except (AttributeError, TypeError, ValueError):
        d = None
    return "" if d is None else d.strftime("%Y%m%d")


def _merge_price_frames(
    raw: Any, out: dict[str, list[float]], meta_out: dict[str, Any] | None = None
) -> None:
    """批量帧并入 closes 序列; 首尾非有限段**截掉保留有效尾部**.

    xtquant 批量返回的帧按请求区间**日历对齐**: 标的上市 (或本地数据起点)
    之前的 bar 补 NaN 头, 停牌/未落盘日也可能补 NaN 尾 (2026-09-11 实测:
    2019-06-28 锚点窗口内 000001.SZ 742 根中 493 根 NaN 头; 今日锚点抽样
    300 只可投域标的, 17 只 (5.67%) 含非有限值)。旧口径「任一非有限即整段
    丢弃」把窗口内已上市标的静默剔出横截面 —— 外推全市场约 237 只, 与
    mt_scan 实测缺口 (可投域 4176 → 评分成功 3990) 同阶。截尾后动量/RPS
    语义不变 (取序列末尾 N 根), 序列长度即该标的**有效** bar 数。
    中段非有限 (数据洞, 非对齐填充) 仍整段丢弃: 序列不连续会污染下标语义
    (诚实降级, 禁止编造)。全序列非有限 → 该 code 缺席。
    """
    for sym, frame in (raw or {}).items():
        if frame is None or len(frame) == 0:
            continue
        try:
            closes = [float(x) for x in frame["close"].tolist()]
        except (KeyError, TypeError, ValueError):
            closes = []
        if not closes:
            continue
        n_all = len(closes)
        lo, hi = finite_span(closes)
        closes = closes[lo:hi]
        if not closes or not all(math.isfinite(c) for c in closes):
            continue
        code = str(sym).split(".")[0]
        out[code] = closes
        if meta_out is not None:
            # 末根日期 (有效段末根的**真实** bar 日期; fill_data=False 下不与
            # 批次并集日历对齐, 故可作陈旧判据 —— 2026-09-12 大盘闸实证:
            # 000300.SH 本地止于 08-26 而 anchor=09-11, 旧实现读不出「陈旧」)。
            last = ""
            bar_dates: list[str] = []
            try:
                idx = list(frame.index)
                bar_dates = [index_date_str(value) for value in idx[lo:hi]]
                if 0 <= hi - 1 < len(idx):
                    last = index_date_str(idx[hi - 1])
            except (AttributeError, TypeError, IndexError):
                last = ""
            # **必须同时带 closes** (2026-09-13 修复): 本字段曾漏写, 致
            # load_price_series_meta 返回 {"last_date": ...} 而无 closes →
            # market_gate 读 info.get("closes") 恒空 → 大盘闸恒 insufficient_data
            # → §8.3 弱市档永不生效 (P0 回归)。原钉子全桩该函数故未发现 —— 现由
            # test_meta_returns_closes_via_real_path 走真实路径锁定该契约。
            # ``pre_close`` (2026-12-01): 有效段末根的**交易所前收** (同帧 preClose,
            # 除权日已由数据源复权) —— 跌停判据不得拿上一根未复权收盘充前收
            # (10转10 会被算成 -49% 假跌停)。缺席/非法 → None (消费侧 fail-closed)。
            pre_close: float | None = None
            try:
                pre_values = [float(x) for x in frame["preClose"].tolist()]
            except (KeyError, TypeError, ValueError):
                pre_values = []
            if len(pre_values) == n_all and 0 <= hi - 1 < len(pre_values):
                candidate = pre_values[hi - 1]
                pre_close = candidate if math.isfinite(candidate) and candidate > 0 else None
            meta_out[code] = {
                "closes": closes,
                "last_date": last,
                "bar_dates": bar_dates,
                "pre_close": pre_close,
            }


def load_price_series(
    codes: list[str],
    *,
    lookback_days: int = PRICE_LOOKBACK_DAYS,
    as_of: _dt.date | None = None,
    raise_on_error: bool = False,
) -> dict[str, list[float]]:
    """1d 收盘序列 (时间升序, 含停牌空档原样) → {code: [close,...]}.

    ``as_of`` = PIT 截断日 (业务日): 窗口锤定 [as_of-lookback, as_of],
    缺省今日。**必填语义上由调用方传业务日** —— 不传时回填/补跑
    (``run_batch --date 过去日``) 会把今日行情写进历史快照 = 前视偏差。

    取数失败/空 → 该 code 缺席 (诚实降级); 批量按 _BATCH 分片; 批内单只
    非法代码会炸整批 (invalid stockCode 连坐, 2026-09-08 lt_scan 实证),
    批失败后逐只回退重试, 单票异常不炸全批.
    ``raise_on_error=True`` 时 SDK 不可用或单码回退仍失败会抛出异常，
    供会替换旧结论的消费者区别采集失败与成功空返回。

    **``fill_data=False`` (2026-09-12)**: xtquant 缺省 True 会把帧对齐到**批次
    并集日历** —— 次新码头部补 NaN、**陈旧码尾部补前向填充的合成 bar** (close =
    最后真实收盘, volume = 0, 全非有限值 = 0 故旧口径判不出), 且同一码的序列
    取决于批次组成 (实测 000300.SH: 单独请求 n=718 真实帧, 混入新鲜个股 n=730
    含 12 根合成尾)。仓库既有权威先例 = ``board_series_common`` 同因改 False。
    需要「陈旧可见」的消费方用 ``load_price_series_meta``。
    """
    return _load_series_impl(
        codes,
        lookback_days=lookback_days,
        as_of=as_of,
        meta_out=None,
        raise_on_error=raise_on_error,
    )


def load_price_series_meta(
    codes: list[str],
    *,
    lookback_days: int = PRICE_LOOKBACK_DAYS,
    as_of: _dt.date | None = None,
) -> dict[str, dict[str, Any]]:
    """同 ``load_price_series`` 取数, 每码附带装载元信息.

    返回 ``{code: {"closes": [...], "last_date": "YYYYMMDD"}}``。
    ``last_date`` = 该码**有效段末根的真实 bar 日期** (fill_data=False, 不与批次
    并集日历对齐) —— 消费侧据此判「数据是否新鲜」(如大盘闸指数陈旧检测),
    防把前向填充/陈旧收盘当作 as_of 当日价 (2026-09-12 实证: 000300.SH 陈旧
    12 个交易日而旧实现读不出)。``pre_close`` = 同一末根 bar 的交易所前收
    (除权日已复权; 缺席为 None), 供跌停类判据用 —— 禁拿未复权的上一根收盘充前收。
    """
    meta: dict[str, Any] = {}
    _load_series_impl(codes, lookback_days=lookback_days, as_of=as_of, meta_out=meta)
    return meta


def _load_series_impl(
    codes: list[str],
    *,
    lookback_days: int,
    as_of: _dt.date | None,
    meta_out: dict[str, Any] | None,
    raise_on_error: bool = False,
) -> dict[str, list[float]]:
    """load_price_series / load_price_series_meta 的共同实现 (单一取数路径)。"""
    out: dict[str, list[float]] = {}
    if not codes:
        return out
    try:
        xt = _xtdata()
    except Exception as e:
        logger.warning("xtquant 不可用, 行情因子全缺失: %s", e)
        if raise_on_error:
            raise
        return out

    anchor = business_day(as_of)
    start = (anchor - _dt.timedelta(days=lookback_days)).strftime("%Y%m%d")
    end = anchor.strftime("%Y%m%d")
    for i in range(0, len(codes), _BATCH):
        batch = codes[i : i + _BATCH]
        try:
            raw = read_daily_frames(
                xt,
                [],
                batch,
                period="1d",
                start_time=start,
                end_time=end,
                fill_data=False,
                raise_on_error=raise_on_error,
            )
            _merge_price_frames(raw, out, meta_out)
        except Exception as e:
            logger.warning("1d 批量读取失败 (%s), 逐只回退重试 %d 只", str(e)[:80], len(batch))
            for sym in batch:
                one = None
                try:
                    one = read_daily_frames(
                        xt,
                        [],
                        [sym],
                        period="1d",
                        start_time=start,
                        end_time=end,
                        fill_data=False,
                        raise_on_error=raise_on_error,
                    )
                except Exception as e2:
                    logger.warning("单只回退失败 %s: %s", sym, str(e2)[:80])
                    if raise_on_error:
                        raise
                if one is not None:
                    _merge_price_frames(one, out, meta_out)
    return out


def _safe_float(value: Any) -> float | None:
    f: float | None
    try:
        f = float(value)
    except (TypeError, ValueError):
        f = None
    if f is None or not math.isfinite(f):
        return None
    return f


def _df_series(frame: Any, col: str) -> list[Any]:
    """DataFrame 单列取值 (缺失列 → [])."""
    if frame is None or col not in frame:
        return []
    values: list[Any]
    try:
        values = list(frame[col])
    except Exception:
        values = []
    return values


def _norm_date8(value: Any) -> str:
    """日期归一为 8 位 YYYYMMDD (兼容 SDK 给 2026-04-30 / 2026/04/30 等形态).

    归一是为了**三处口径一致**: ``_by_disclosure`` 的索引键、PIT 截断比较、以及
    下游 ``financial_factors`` 对 timetag 的 8 位校验。不归一时一旦格式带
    分隔符, PIT 闸会把整表行全部丢弃 → 财务因子静默归零 (只表现为降级)。
    """
    s = str(value if value is not None else "").strip()
    for sep in ("-", "/", "."):
        s = s.replace(sep, "")
    return s


def _by_disclosure(
    tables: dict[str, Any], table: str, col: str, *, with_tag: bool
) -> dict[tuple[str, str], Any]:
    """单表按披露身份 (m_anntime, m_timetag) 建列索引, 同身份多行取末行.

    行身份必须是「披露日 + 报告期」: xtdata 四表在同一披露日会同时给出本期与
    上年同期 (可比期) 两行 —— 2026-11-18 复算 11-10 原始表实证 000002.SZ
    披露日 20230429 同时带 2022Q1(20220331) 与 2023Q1(20230331)。旧实现只按
    披露日建键, 同披露日两行互相覆盖, 再把同一身份重复投影成多行 (消费侧
    pool_file_inputs 旧财务校验判「披露日/报告期重复」阻断整批),
    可比期真行同时被吞掉。

    with_tag=False 表示本期表缺报告期列, 退化为披露日单键 (空报告期),
    保持旧口径可解析而不是整表取不到值。
    """
    frame = tables.get(table)
    if frame is None:
        return {}
    anns = _df_series(frame, _COL_ANNTIME)
    vals = _df_series(frame, col)
    tags = _df_series(frame, _COL_TIMETAG) if with_tag else []
    idx: dict[tuple[str, str], Any] = {}
    for i, (a, v) in enumerate(zip(anns, vals, strict=False)):
        if a is None or not str(a).strip():
            continue
        tag = tags[i] if i < len(tags) else ""
        idx[(_norm_date8(a), _norm_date8(tag) if with_tag else "")] = v
    return idx


def _disclosure_value(idx: dict[tuple[str, str], Any], ann: str, tag: str) -> Any:
    """按披露身份取值; 该表缺报告期列时回退披露日单键 (不改取邻行)."""
    if (ann, tag) in idx:
        return idx[(ann, tag)]
    return idx.get((ann, ""))


def _annual_indicator_input(
    idx: dict[tuple[str, str], Any], ann: str, tag: str, *, allow_ann_only: bool
) -> tuple[float | None, float | None]:
    """同一披露日无法唯一对期时，保留未对齐的累计值供审计。"""
    value = _safe_float(_disclosure_value(idx, ann, tag))
    if not allow_ann_only and (ann, tag) not in idx:
        return None, value
    return value, None


def days_in_years(years: int) -> int:
    return years * 366


def _parse_financial_result(result: Any, codes: set[str]) -> dict[str, dict[str, Any]]:
    """解析 {stock: {table: DataFrame}} (本机实测形态 A) → {code: {小写表名: df}}.

    表名键统一小写归一 (官方文档 'Pershareindex' vs 本机实测 'PershareIndex'
    口径不一致, 精确匹配会让每股指标静默全缺)。
    形态 B ({table: DataFrame(index=stock)}) 兜底仅记录告警, 不硬解析
    (本机 SDK 实测不存在该形态; 出现时按全缺失诚实降级)。
    """
    out: dict[str, dict[str, Any]] = {}
    if not isinstance(result, dict):
        return out
    for sym, pack in result.items():
        plain = str(sym).split(".")[0]
        if plain not in codes or not isinstance(pack, dict):
            continue
        out[plain] = {str(k).lower(): v for k, v in pack.items() if v is not None}
    if not out:
        logger.warning("财务返回形态与实测形态 A 不符 (可能为形态 B), 按全缺失降级")
    return out


def load_financial_history(
    codes: list[str],
    *,
    years: int = _HISTORY_YEARS,
    as_of: _dt.date | None = None,
    raise_on_error: bool = False,
) -> dict[str, list[dict[str, Any]]]:
    """财务历史序列 {code: [季度行]} 按披露日 (m_anntime) 升序.

    ``as_of`` = PIT 截断日 (业务日): **披露日 > as_of 的行一律不入因子**
    (SPEC §7.1「财务因子一律按披露日生效, 禁止用报告期回填 —— 前视拦截」)。
    官方文档 docs/xtdata.md 未明确 start_time/end_time 在 report_type=
    'announce_time' 下是按披露日还是报告期过滤, 因此除传 end_time 外
    还在 ``store_financial`` 做一道显式 ann_time 过滤作为权威 PIT 闸。

    每行字段: ann_time/revenue/net_profit/cogs/ocf/eps/bps/roe/gear_ratio/
    goodwill/total_equity; 任一字段缺失 → None (禁止编造)。序列不足/取数
    失败 → 该 code 缺席.
    每股指标的报告期不能唯一对齐时，原值只记在 eps_cum/roe_cum。
    ``raise_on_error=True`` 时仅传播 SDK 不可用或单码回退仍失败的异常；
    成功返回但没有历史仍是合法空结果。
    """
    out: dict[str, list[dict[str, Any]]] = {}
    if not codes:
        return out
    try:
        xt = _xtdata()
    except Exception as e:
        logger.warning("xtquant 不可用, 财务因子全缺失: %s", e)
        if raise_on_error:
            raise
        return out

    anchor = business_day(as_of)
    start = (anchor - _dt.timedelta(days=days_in_years(years))).strftime("%Y%m%d")
    end = anchor.strftime("%Y%m%d")
    plain_set = {str(c).split(".")[0] for c in codes}

    def _call_and_store(batch: list[str]) -> None:
        try:
            result = xt.get_financial_data(
                list(batch),
                table_list=list(_FIN_TABLES),
                start_time=start,
                end_time=end,
                report_type="announce_time",
            )
        except Exception as e:
            logger.warning("财务历史批量失败 (%s), 逐只回退 %d 只", str(e)[:80], len(batch))
            for sym in batch:
                one = None
                try:
                    one = xt.get_financial_data(
                        [sym],
                        table_list=list(_FIN_TABLES),
                        start_time=start,
                        end_time=end,
                        report_type="announce_time",
                    )
                except Exception as e2:
                    logger.warning("单只财务回退失败 %s: %s", sym, str(e2)[:80])
                    if raise_on_error:
                        raise
                if one is not None:
                    store_financial(one, plain_set, out, as_of=anchor)
            return
        store_financial(result, plain_set, out, as_of=anchor)

    for i in range(0, len(codes), _BATCH):
        _call_and_store(codes[i : i + _BATCH])
    return out


def store_financial(
    result: Any,
    plain_set: set[str],
    out: dict[str, list[dict[str, Any]]],
    *,
    as_of: _dt.date | None = None,
) -> None:
    """解析单次 get_financial_data 返回并并入 out (按披露日升序, PIT 截断).

    逐行保留自己的 (披露日, 报告期) 身份: 同一披露日的本期与上年同期可比行
    各投影一行、各取本行报告期的列值; 禁止按披露日单键取值, 否则同披露日
    两行互相覆盖并被投影成同一身份 (见 _by_disclosure)。
    """
    parsed = _parse_financial_result(result, plain_set)
    cutoff = as_of.strftime("%Y%m%d") if as_of is not None else None
    for plain, tables in parsed.items():
        income = tables.get(_T_INCOME)
        ann = _df_series(income, _COL_ANNTIME) if income is not None else []
        if not ann:
            continue
        tags = _df_series(income, _COL_TIMETAG) if income is not None else []
        with_tag = bool(tags)
        disclosures = [
            (_norm_date8(a), _norm_date8(tags[i]) if i < len(tags) else "")
            for i, a in enumerate(ann)
        ]
        income_periods: dict[str, set[str]] = {}
        for ann_day, tag in disclosures:
            income_periods.setdefault(ann_day, set()).add(tag)
        per_share = tables.get(_T_PERSHARE)
        per_share_ann = _df_series(per_share, _COL_ANNTIME)
        per_share_tags = _df_series(per_share, _COL_TIMETAG)
        untagged_per_share = Counter(
            _norm_date8(a)
            for i, a in enumerate(per_share_ann)
            if i >= len(per_share_tags) or not _norm_date8(per_share_tags[i])
        )
        income_idx = _by_disclosure(tables, _T_INCOME, _COL_REVENUE, with_tag=with_tag)
        np_idx = _by_disclosure(tables, _T_INCOME, _COL_NP_PARENT, with_tag=with_tag)
        cogs_idx = _by_disclosure(tables, _T_INCOME, _COL_COGS, with_tag=with_tag)
        ocf_idx = _by_disclosure(tables, _T_CASHFLOW, _COL_OCF, with_tag=with_tag)
        eps_idx = _by_disclosure(tables, _T_PERSHARE, _COL_EPS, with_tag=with_tag)
        bps_idx = _by_disclosure(tables, _T_PERSHARE, _COL_BPS, with_tag=with_tag)
        roe_idx = _by_disclosure(tables, _T_PERSHARE, _COL_ROE, with_tag=with_tag)
        gear_idx = _by_disclosure(tables, _T_PERSHARE, _COL_GEAR, with_tag=with_tag)
        gross_idx = _by_disclosure(tables, _T_PERSHARE, _COL_GROSS_INC, with_tag=with_tag)
        gw_idx = _by_disclosure(tables, _T_BALANCE, _COL_GOODWILL, with_tag=with_tag)
        te_idx = _by_disclosure(tables, _T_BALANCE, _COL_TOTAL_EQUITY, with_tag=with_tag)
        peq_idx = _by_disclosure(tables, _T_BALANCE, _COL_PARENT_EQUITY, with_tag=with_tag)
        rows: list[dict[str, Any]] = []
        for a_str, tag in disclosures:
            # PIT 前视拦截 (SPEC §7.1): 业务日之后才披露的行不得进因子。
            # 披露日缺失/非法时无法自证非未来数据 → 同样排除 (宁缺毋滥)。
            # B-01: SDK 时区平移归正 (报告期吸附季末、披露日同步 +1); 索引键仍用原值。
            ann_fix, tag_fix = sdk_tz_corrected(a_str, tag)
            if cutoff is not None and not (
                len(ann_fix) == 8 and ann_fix.isdigit() and ann_fix <= cutoff
            ):
                continue
            allow_ann_only = len(income_periods[a_str]) == 1 and untagged_per_share[a_str] <= 1
            eps, eps_cum = _annual_indicator_input(
                eps_idx, a_str, tag, allow_ann_only=allow_ann_only
            )
            roe, roe_cum = _annual_indicator_input(
                roe_idx, a_str, tag, allow_ann_only=allow_ann_only
            )
            rows.append(
                {
                    "ann_time": ann_fix,
                    "timetag": tag_fix,
                    "revenue": _safe_float(_disclosure_value(income_idx, a_str, tag)),
                    "net_profit": _safe_float(_disclosure_value(np_idx, a_str, tag)),
                    "cogs": _safe_float(_disclosure_value(cogs_idx, a_str, tag)),
                    "ocf": _safe_float(_disclosure_value(ocf_idx, a_str, tag)),
                    "eps": eps,
                    **({"eps_cum": eps_cum} if eps_cum is not None else {}),
                    "bps": _safe_float(_disclosure_value(bps_idx, a_str, tag)),
                    "roe": roe,
                    **({"roe_cum": roe_cum} if roe_cum is not None else {}),
                    "gear_ratio": _safe_float(_disclosure_value(gear_idx, a_str, tag)),
                    "gross_profit_inc": _safe_float(_disclosure_value(gross_idx, a_str, tag)),
                    "goodwill": _safe_float(_disclosure_value(gw_idx, a_str, tag)),
                    "total_equity": _safe_float(_disclosure_value(te_idx, a_str, tag)),
                    "parent_equity": _safe_float(_disclosure_value(peq_idx, a_str, tag)),
                }
            )
        if rows:
            # 按披露日升序排一道 (2026-09-09 #4910 独立审计 P3): SDK 返回
            # 顺序未承诺, 而 rows[-1] 即 latest、roes[-1]/[-2] 与 by_period
            # 的覆盖语义全依赖此序 —— 不排序则「最新一期」可能取到最旧行。
            # 同披露日按报告期升序: 本期报告期恒大于上年同期, 保证 latest=本期。
            rows.sort(key=lambda r: (str(r.get("ann_time") or ""), str(r.get("timetag") or "")))
            out[plain] = rows


@dataclasses.dataclass
class JgjjReadEvidence:
    """``jgjj_pit_rows`` 历史取证模式的读取证据 (调用计数与异常码集)。"""

    successful_calls: int = 0
    failed_calls: int = 0
    zero_codes: set[str] = dataclasses.field(default_factory=set)
    invalid_codes: set[str] = dataclasses.field(default_factory=set)


def jgjj_pit_rows(
    xtdata: Any,
    syms: list[str],
    start: str,
    end: str,
    *,
    read: JgjjReadEvidence | None = None,
) -> dict[str, list[tuple[str, str, float]]]:
    """每股公积金**逐报告期原始行** → ``{裸码: [(报告期, 公告日, 值), ...]}``。

    ``get_financial_data(PershareIndex)`` 除 ``s_fa_surpluscapitalps``（元/股）外还带
    两个时点列 ``m_timetag``（报告期）/ ``m_anntime``（公告日），**必须两列都留**：
    ``end_time`` 只按 ``m_timetag`` 过滤、**不按 ``m_anntime``** —— 实测
    ``end_time=20260701`` 仍返回报告期 ``20260630``（公告日 ``20260825``）的行，
    照抄「取末行」会吃到**当时尚未公告**的财报（前视）。缺列/取数失败**留痕跳过**，
    常规及基率回放保留逐期有限正值。历史取证按截止选定最新可见报告，只有其正值才加分。
    基率回放同调本函数（禁第二实现）。
    """
    out: dict[str, list[tuple[str, str, float]]] = {}
    historical_bool_types: tuple[type, ...] = ()
    if read is not None:
        from numpy import bool_

        historical_bool_types = (bool, bool_)
    for i in range(0, len(syms), _JGJJ_BATCH):
        batch = syms[i : i + _JGJJ_BATCH]
        try:
            data = xtdata.get_financial_data(
                batch, table_list=[_JGJJ_TABLE], start_time=start, end_time=end
            )
        except Exception as e:  # 留痕非静默
            if read is not None:
                read.failed_calls += 1
            _jgjj_logger.warning("财务取数失败 batch=%d: %r", i, e)
            continue
        if read is not None:
            if not isinstance(data, dict):
                read.failed_calls += 1
                _jgjj_logger.warning("财务取数返回格式错误 batch=%d: %s", i, type(data).__name__)
                continue
            read.successful_calls += 1
        for sym, tables in (data or {}).items():
            code = str(sym).split(".", 1)[0]
            frame = (tables or {}).get(_JGJJ_TABLE) if isinstance(tables, dict) else None
            if frame is None:
                if read is not None and tables is not None and not isinstance(tables, dict):
                    read.invalid_codes.add(code)
                continue
            if not hasattr(frame, "columns"):
                if read is not None:
                    read.invalid_codes.add(code)
                continue
            if len(frame) == 0:
                continue
            if not {_JGJJ_FIELD, "m_timetag", "m_anntime"}.issubset(frame.columns):
                if read is not None:
                    read.invalid_codes.add(code)
                _jgjj_logger.debug("财务面缺时点列, 跳过 %s", sym)
                continue
            records = zip(
                frame["m_timetag"].tolist(),
                frame["m_anntime"].tolist(),
                frame[_JGJJ_FIELD].tolist(),
                strict=False,
            )
            if read is not None:
                row = _select_historical_jgjj(records, end, code, read, historical_bool_types)
                if row is not None:
                    out[code] = [row]
                continue
            rows: list[tuple[str, str, float]] = []
            for timetag, anntime, raw in records:
                val = _safe_float(raw)
                if val is not None and val > 0:
                    rows.append((str(timetag), str(anntime), val))
            if rows:
                out[code] = rows
    return out


def _is_calendar_date(value: str) -> bool:
    if not (len(value) == 8 and value.isdigit()):
        return False
    try:
        _dt.date.fromisoformat(value)
    except ValueError:
        valid = False
    else:
        valid = True
    return valid


def _select_historical_jgjj(
    records: Iterable[tuple[Any, Any, Any]],
    cutoff: str,
    code: str,
    read: JgjjReadEvidence,
    boolean_types: tuple[type, ...],
) -> tuple[str, str, float] | None:
    """先验证期次和可见性，再按（报告期，公告日）确定参与历史加分的一期。"""
    selected: tuple[str, str] | None = None
    value: float | None = None
    invalid_dates = False
    for timetag, anntime, raw in records:
        announcement = str(anntime)
        if not _is_calendar_date(announcement):
            invalid_dates = True
            continue
        if announcement > cutoff:
            continue
        period = str(timetag)
        if not _is_calendar_date(period) or period > announcement:
            invalid_dates = True
            continue
        rank = (period, announcement)
        if selected is not None and rank < selected:
            continue
        parsed = None if isinstance(raw, boolean_types) else _safe_float(raw)
        amount = parsed if parsed is not None and parsed >= 0 else None
        if selected == rank and amount != value:
            value = None
        else:
            selected, value = rank, amount
    if selected is None:
        if invalid_dates:
            read.invalid_codes.add(code)
    elif value is None:
        read.invalid_codes.add(code)
    elif value == 0:
        read.zero_codes.add(code)
    else:
        return selected[0], selected[1], value
    return None


__all__ = [
    "PRICE_LOOKBACK_DAYS",
    "JgjjReadEvidence",
    "days_in_years",
    "finite_span",
    "index_date_str",
    "jgjj_pit_rows",
    "load_financial_history",
    "load_price_series",
    "load_price_series_meta",
    "store_financial",
]
