"""长线池因子提取 (SPEC 20260908 §7.1 数据面).

- 财务: xtquant ``get_financial_data`` 四表 (Income/CashFlow/PershareIndex/
  Balance), ``report_type='announce_time'`` 披露日口径 (PIT: 禁止用报告期
  回填未来). 返回形态以本机 SDK 实测为准: {stock: {table: DataFrame}}
  (官方文档形态 A); 列名以官方字典与实测探针为准 (revenue_inc / total_expense / net_profit_excl_min_int_inc
  / net_cash_flows_oper_act / s_fa_eps_basic / net_roe / gear_ratio /
  goodwill / total_equity), 禁止凭记忆猜测列名.
- pe/pb 不由接口直取 (本机 SDK 无该字段): pe=price/eps, pb=price/bps
  (PershareIndex 每股指标派生), 与评分侧口径一致.
- 行情: 本地 1d (get_market_data_ex 只读), 数据目录候选链走
  ``adapters.xtquant.xtdata_history.resolve_datadir_candidates`` 权威 (禁手解析).
- 诚实降级: 任一因子不可得 → None (评分侧记 missing/needs_review), 禁止编造;
  批量拉取按批 continue, 单票异常不炸全批 (与 universe/thermometer 同纪律).

本模块只负责「取数与粗算」; 0-1 评分函数在 ``lt.scoring`` (纯函数, 可测).
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
from collections import Counter
from typing import Any, Callable
from my_trader_pkg.intel.source_registry import business_day

from my_trader_pkg.intel.daily_market_data import read_daily_frames
from my_trader_pkg.intel.fin_ttm import (
    finite_value,
    normalize_period_value,
    previous_report_period,
    rows_by_period,
    ttm_roe,
    valid_period,
)

logger = logging.getLogger("intel.lt.factors")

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
_PRICE_LOOKBACK_DAYS = PRICE_LOOKBACK_DAYS  # C-04 兼容别名 (旧引用/测试), 归零后退役
# 3 年分位窗口闸 (2026-09-12, #5058 回归修复): 满窗 ≈726 交易日 (1100 日历天
# ≈734 交易日), 取 726 = 「3 年」名义满窗 —— 短于此的序列只有「上市以来分位」,
# 冒充「3 年分位」会污染估值维 (pe_pctile 子因子)。旧装载器「任一非有限即整段
# 丢票」下该闸不可达 (幸存者基本满窗); #5058 截首尾保留有效段后短史标的可入,
# 必须显式挡。阈值与 test_price_lookback_window_really_covers_three_years 的
# 「窗口必须覆盖 3 年」同口径 (取 726 而非更松值, 防口径偏松复发 —— #4910 审计
# P3 即因 800 日历天 ≈2.19 年判「系统性偏短」)。
_PCTILE_3Y_MIN_BARS = 726
_BATCH = 100

# docs/xtdata.md 的 Income 字典：营业收入与营业成本同报告期配对，原金额不换算。
# 缺失列按 None 诚实降级，不回退到营业总收入或旧零占位列。
_COL_REVENUE = "revenue_inc"  # Income: 营业收入
_COL_NP_PARENT = "net_profit_excl_min_int_inc"  # Income: 归母净利润
_COL_COGS = "total_expense"  # Income: 营业成本
_COL_OCF = "net_cash_flows_oper_act"  # CashFlow: 经营活动净现金流
_COL_NP_CF = "net_profit"  # CashFlow 附表: 净利润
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


def index_date_str(ts: Any) -> str:
    """帧 index 项 → ``YYYYMMDD`` (装载元信息用; 不可解析 → 空串)。"""
    try:
        d = ts.date() if hasattr(ts, "date") else _dt.date.fromisoformat(str(ts)[:10])
    except (AttributeError, TypeError, ValueError):
        return ""
    return d.strftime("%Y%m%d")


# 2026-10-05：由 _index_date_str 转正为公开名 —— market_state 泳道需跨泳道取该
# 格式化结果，C-04 明禁跨泳道私有 ._xxx import；纯改名，行为零变化。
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
    lookback_days: int = _PRICE_LOOKBACK_DAYS,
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
    lookback_days: int = _PRICE_LOOKBACK_DAYS,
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
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(f):
        return None
    return f


def _df_series(frame: Any, col: str) -> list[Any]:
    """DataFrame 单列取值 (缺失列 → [])."""
    if frame is None or col not in frame:
        return []
    try:
        return list(frame[col])
    except Exception:
        return []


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
    还在 ``_store_financial`` 做一道显式 ann_time 过滤作为权威 PIT 闸。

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
                    _store_financial(one, plain_set, out, as_of=anchor)
            return
        _store_financial(result, plain_set, out, as_of=anchor)

    for i in range(0, len(codes), _BATCH):
        _call_and_store(codes[i : i + _BATCH])
    return out


def _store_financial(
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
            if cutoff is not None and not (len(a_str) == 8 and a_str.isdigit() and a_str <= cutoff):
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
                    "ann_time": a_str,
                    "timetag": tag,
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


def _tt8(row: dict[str, Any]) -> str:
    tt = valid_period(row.get("timetag"))
    return tt if tt.isascii() and tt[:4] != "0000" else ""


def _latest_period_row(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """最新一期 = **报告期最大**者 (同期取披露更晚的修正), 不是最后披露的一行.

    股票池审计 20261124 LM-09: rows 按披露日升序, 迟披露的旧报告期 (如一季报
    之后才补发/更正的上年年报) 落在末行, ``rows[-1]`` 会把旧期当最新期。
    报告期全缺 (上游无 timetag) 时无从比较, 才退回末行。
    """
    dated = [r for r in rows if _tt8(r)]
    if not dated:
        return rows[-1] if rows else {}
    return max(dated, key=lambda r: (_tt8(r), str(r.get("ann_time") or "")))


def financial_factors(
    rows: list[dict[str, Any]],
) -> dict[str, Any]:
    """历史序列 → 原始因子.

    财务行为**累计口径** (中报含一季报), 同比/加速/CAGR 一律按报告期末
    (timetag) 同 MM-DD 跨年对齐 (今年 H1 vs 去年 H1), 禁止相邻行直比
    (会把 H1 与 Q1 混比); 对齐行缺失 → 对应因子 None (诚实).

    ``eps`` 是**全年口径** (股票池审计 20261124 LM-03): 累计值直接算 PE 会让
    同一只股票一季报季的 PE 约为年报季的 4 倍, 截面排序随披露季节漂移。eps 归一
    走 ``intel.fin_ttm`` (年报原值 / TTM 滚动四季 / 推不动时按月线性年化), 口径写进
    ``eps_basis``, 报告期写进 ``fin_report_period``; 无法归一时不提供全年值, 累计
    原值保留在 ``eps_cum`` 供追溯。

    ``roe`` / ``roe_prev`` 是**真 TTM ROE** (股票池审计 20261209 L-06):
    ``net_roe`` 是比率, 不能丢进累计量归一器 (否则 {9,12,9}→12、Q1 无同比 8→32)。
    真 TTM ROE = TTM 归母净利润 ÷ 平均归母股东权益 × 100 (缺归母权益时回退合计并标
    ``_incl_minority``): 净利润用累计量归一器对
    **利润**字段求 (与 eps 同一权威), 平均股东权益 = (本期期末 + 上年同报告期期末
    total_equity) / 2, 缺上年同期用本期期末并在 basis 里标注; 净利润或股东权益
    缺失 → roe=None, basis 记 ``insufficient_profit`` / ``insufficient_equity``,
    披露原值仍保留在 ``roe_cum`` 供追溯 (禁止用占位数字冒充, SPEC §7.1 PIT + §6.1
    质量维)。
    """
    latest = _latest_period_row(rows)
    by_tt = rows_by_period([row for row in rows if _tt8(row)])
    tt_latest = _tt8(latest)
    eps, eps_basis = normalize_period_value(by_tt, tt_latest, finite_value("eps"))
    # L-06 (股票池审计 20261209): net_roe 是**比率**, 不能丢进累计量归一器
    # (否则 {9,12,9}→12、Q1 无同比 8→32)。真 TTM ROE = TTM 归母净利润 ÷
    # 平均股东权益 × 100, 见 fin_ttm.ttm_roe (净利润与 eps 同一累计量权威)。
    roe, roe_basis = ttm_roe(by_tt, tt_latest)
    roe_cum = _safe_float(latest.get("roe_cum", latest.get("roe")))
    roe_prev = None
    if tt_latest:
        roe_prev, _ = ttm_roe(by_tt, previous_report_period(tt_latest))
    out: dict[str, Any] = {
        "rev_3y_cagr": None,
        "np_yoy": None,
        "np_accel": False,
        "roe": roe,
        "roe_prev": roe_prev,
        "roe_cum": roe_cum,
        "roe_basis": roe_basis,
        "eps": eps,
        "eps_cum": _safe_float(latest.get("eps_cum", latest.get("eps"))),
        "eps_basis": eps_basis,
        "fin_report_period": tt_latest or None,
        "bps": latest.get("bps"),
        "gross_margin": None,
        "ocf_np_ratio": None,
        "goodwill_ratio": None,
        "debt_ratio": None,
    }

    def _same_period(year: int, mmdd: str) -> dict[str, Any] | None:
        return by_period.get((year, mmdd))

    by_period = {(int(tt[:4]), tt[4:]): row for tt, row in by_tt.items()}
    if tt_latest:
        y, mmdd = int(tt_latest[:4]), tt_latest[4:]
        prev_year = _same_period(y - 1, mmdd)
        three_years_ago = _same_period(y - 3, mmdd)
        two_years_ago = _same_period(y - 2, mmdd)
        np_l = _safe_float(latest.get("net_profit"))
        np_p = _safe_float((prev_year or {}).get("net_profit"))
        if np_l is not None and np_p is not None and np_p != 0:
            out["np_yoy"] = round((np_l - np_p) / abs(np_p), 4)
        np_p2 = _safe_float((two_years_ago or {}).get("net_profit"))
        if np_l is not None and np_p is not None and np_p != 0 and np_p2 is not None and np_p2 != 0:
            yoy_now = (np_l - np_p) / abs(np_p)
            yoy_prev = (np_p - np_p2) / abs(np_p2)
            out["np_accel"] = bool(yoy_now > yoy_prev)
        rev_l = _safe_float(latest.get("revenue"))
        rev_3 = _safe_float((three_years_ago or {}).get("revenue"))
        if rev_l is not None and rev_3 is not None and rev_3 != 0:
            ratio = rev_l / rev_3
            # 负比值开立方得 complex, round(complex) 抛 TypeError 会炸掉整批
            # lt_scan (2026-09-09 #4910 独立审计 P2: 单票异常不得炸全批,
            # 与 universe/thermometer 同纪律) → 负比值诚实缺失 None。
            out["rev_3y_cagr"] = round(ratio ** (1.0 / 3.0) - 1.0, 4) if ratio > 0 else None

    rev_l = _safe_float(latest.get("revenue"))
    gp_l = _safe_float(latest.get("gross_profit_inc"))
    cogs_l = _safe_float(latest.get("cogs"))
    if rev_l is not None and rev_l != 0 and gp_l is not None and gp_l > 0:
        out["gross_margin"] = round(gp_l / rev_l, 4)
    elif rev_l is not None and rev_l != 0 and cogs_l is not None and cogs_l > 0:
        out["gross_margin"] = round((rev_l - cogs_l) / rev_l, 4)
    ocf_l = _safe_float(latest.get("ocf"))
    np_l = _safe_float(latest.get("net_profit"))
    if ocf_l is not None and np_l is not None and np_l != 0:
        out["ocf_np_ratio"] = round(ocf_l / abs(np_l), 4)
    gw_l = _safe_float(latest.get("goodwill"))
    te_l = _safe_float(latest.get("total_equity"))
    if gw_l is not None and te_l is not None and te_l != 0:
        out["goodwill_ratio"] = round(gw_l / te_l, 4)
    gear = _safe_float(latest.get("gear_ratio"))
    if gear is not None:
        out["debt_ratio"] = round(
            gear / 100.0, 4
        )  # 百分数 → 小数 (U4; 上游 akshare 资产负债率为百分数)
    return out


def price_factors(closes: list[float]) -> dict[str, float | None]:
    """收盘序列 → 位置因子: 3 年价格分位 (估值分位代理, 一致预期未接入) /
    距 52 周高点回撤 / 现价. 序列 <20 根 → 全 None.

    **3 年分位窗口闸 (2026-09-12, #5058 回归修复)**: 原实现分母是实际
    ``len(closes)``、下限仅 20 根 —— 在「任一 NaN 即整段丢票」的旧装载器下
    该下限不可达 (幸存者基本满窗 ≈726 根); #5058 改「截首尾非有限保留有效段」
    后, 上市不足 3 年的标的以 ~120 根进入, 其「上市以来分位」被当作「3 年
    分位」喂 ``score_valuation`` 的 pe_pctile 子因子 (权重 0.4) —— 短窗分位
    会给出 0/1 极端分并计入权重, 改变入池与排序结论。窗口不足
    ``_PCTILE_3Y_MIN_BARS`` (726 根 ≈3 年满窗) → 诚实 None (子因子缺席, 评分侧
    按可用子因子归一)。``dd_52w_pct`` 的 250 根窗口不设闸: 「上市以来最高」
    对不足 1 年的标的与「52 周最高」语义近似, 无冒充问题。
    """
    if len(closes) < 20:
        return {"price_pctile_3y": None, "dd_52w_pct": None, "price": None}
    price = closes[-1]
    window_52w = closes[-250:] if len(closes) >= 250 else closes
    high_52w = max(window_52w)
    dd = (high_52w - price) / high_52w if high_52w > 0 else 0.0
    pctile: float | None = None
    if len(closes) >= _PCTILE_3Y_MIN_BARS:
        below = sum(1 for c in closes if c <= price)
        pctile = round(below / len(closes), 4)
    return {
        "price_pctile_3y": pctile,
        "dd_52w_pct": round(dd, 4),
        "price": round(price, 4),
    }


def compute_valuation_extra(
    price: float | None,
    eps: float | None,
    bps: float | None,
    growth_cagr: float | None,
) -> dict[str, float | None]:
    """pe/pb 由每股指标派生 (接口无直取字段); PEG 用 3y CAGR 作增速代理
    (一致预期未接入, §14-4 裁决已在权重侧降权)."""
    pe: float | None = None
    if price is not None and price > 0 and eps is not None and eps != 0:
        pe = round(price / eps, 4)
    pb: float | None = None
    if price is not None and price > 0 and bps is not None and bps != 0:
        pb = round(price / bps, 4)
    peg: float | None = None
    if pe is not None and growth_cagr is not None and growth_cagr > 0:
        peg = round(pe / (growth_cagr * 100.0), 4)
    return {"pe": pe, "pb": pb, "peg": peg}


def compute_dims(
    cfg: Any,
    *,
    fin: dict[str, Any],
    pf: dict[str, Any],
    sector_composite: float | None,
    chain_bonus: float,
    policy_bonus: float,
    pos: dict[str, Any] | None = None,
) -> dict[str, float | None]:
    """原始因子 → 五维 0-1 分 (评分函数权威在 lt.scoring).

    fin 允许携带 'peg' (由 compute_valuation_extra 并入) 与排雷子因子
    ('ocf_np_ratio'/'goodwill_ratio'/'debt_ratio', 快照通道补入; 缺失→None).
    pos 为位置筹码面事实 (2026-09-14 解冻接线; 键 ``institution_ratio`` 比例 0-1 /
    ``report_count`` 近窗条数 / ``unlock_penalty`` 绝对扣减), 缺失→Position 维按可用
    子因子归一, 全缺→None (诚实留白)。
    """
    from my_trader_pkg.intel.lt.scoring import (
        score_growth,
        score_industry,
        score_position,
        score_quality,
        score_valuation,
    )

    return {
        "growth": score_growth(
            fin.get("rev_3y_cagr"), fin.get("np_yoy"), bool(fin.get("np_accel") or False)
        ),
        "quality": score_quality(
            fin.get("roe"),
            fin.get("ocf_np_ratio"),
            fin.get("goodwill_ratio"),
            fin.get("debt_ratio"),
        ),
        "industry": score_industry(sector_composite, chain_bonus, policy_bonus),
        "valuation": score_valuation(
            fin.get("peg"), pf.get("price_pctile_3y"), pf.get("dd_52w_pct")
        ),
        "position": score_position(
            cfg,
            institution_ratio=(pos or {}).get("institution_ratio"),
            report_count=(pos or {}).get("report_count"),
            price_pctile_3y=pf.get("price_pctile_3y"),
            unlock_penalty=(pos or {}).get("unlock_penalty"),
        ),
    }


FactorLoader = Callable[[list[str]], dict[str, dict[str, Any]]]

__all__ = [
    "FactorLoader",
    "compute_dims",
    "compute_valuation_extra",
    "days_in_years",
    "financial_factors",
    "load_financial_history",
    "load_price_series",
    "price_factors",
]
