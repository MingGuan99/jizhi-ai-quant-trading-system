"""A 股市场规则唯一权威表（板块分类 / ST 判定 / 涨跌停自算）。

DQ-XTC-046 Phase1（2026-08-19 裁决实施）：xtquant 真机实证
``get_instrument_detail`` 的 ``UpStopPrice`` / ``DownStopPrice`` 恒 None，
导致 xtquant 通道涨跌停保护链整体失效（Gate2 价格校验 B2 WARN 放行 /
LimitBoard guard 跳过 / TWAP 防打板失效 / price_limit_tracker 恒空）。
本模块提供「昨收 × 板块系数」自算的唯一权威表：

- 板块定档：主板 ±10%、创业板/科创板 ±20%、北交所 ±30%、可转债 ±20%、场内基金 ±10%；
- ST 仅主板降 ±5%——创业板/科创板 ST 仍 ±20%（修 limit_up_chaser 先判 ST 的错档）；
- 价格精度：股票 2 位小数、可转债/场内基金 3 位（对齐最小报价单位），四舍五入。

Phase 2（DQ-XTD-2，另行裁决）将在此扩展 tick/lot 精度表并接入 instrument
合成（转债 0.001/lot10、科创板 lot200 等），避免第三套表漂移。
华鑫通道涨跌停价来自 L1 行情原生字段（QuoteTickBinary upper/lower），
不经本表。ST 判定语义 = instrument_provider._is_st（BUG-XTD-309 前缀族）。
"""

from __future__ import annotations

import datetime as _dt
from decimal import ROUND_HALF_UP, Decimal

# 涨跌幅系数（按板块）
_MAIN_LIMIT = Decimal("0.10")
_ST_MAIN_LIMIT = Decimal("0.05")
_GROWTH_LIMIT = Decimal("0.20")  # 创业板 / 科创板
_BJ_LIMIT = Decimal("0.30")  # 北交所
_CB_LIMIT = Decimal("0.20")  # 可转债（不适用 ST 降档）
_FUND_LIMIT = Decimal("0.10")  # 场内基金
_FUND_STAR_LIMIT = Decimal("0.20")  # 科创 ETF（AC-12，见下）

# 沪深主板风险警示股 (ST/*ST) 涨跌幅新规: 2026-07-06 起由 ±5% 放宽至 ±10%
# (沪深北三所 2026-04-24 修订《交易规则》, 2026-07-06 施行, 约 150 只主板 ST
# 受影响). 本表按 ``as_of`` 日期感知该边界 —— 历史回算传 as_of 取当时档位;
# 现行口径 (``as_of=None``) 取新规, 与实盘柜台一致.
MAIN_BOARD_ST_REFORM = _dt.date(2026, 7, 6)

# 创业板注册制改革 (2020-08-24 首批新股挂牌): 此前创业板涨跌幅 ±10%、
# 此后 ±20%。AC-14（本审计 2026-09-15）：``as_of`` 历史回算（如 lt 池
# matching_bridge）跨越该边界时须取当时档位，否则回算涨跌停带窄一倍。
CHINEXT_REFORM = _dt.date(2020, 8, 24)

# 自算涨跌停价的小数位（其余板块 2 位）
_PRICE_DECIMALS: dict[str, int] = {"CB": 3, "FUND": 3}

# 代码后缀 → 交易所（兼容 xt 代码 .SH/.SZ/.BJ 与 NT InstrumentId
# .XSHG/.XSHE/.SZSE；.XSHG 为本系统 NT 沪市标准后缀，漏判会退化为
# 无后缀前缀推断——沪市 5xx 基金/REITs（508xxx 等）会错档 MAIN）
_SUFFIX_EXCHANGE: dict[str, str] = {
    ".SH": "SH",
    ".SS": "SH",
    ".SSE": "SH",
    ".XSHS": "SH",
    ".XSHG": "SH",
    ".SZ": "SZ",
    ".SZSE": "SZ",
    ".XSHE": "SZ",
    ".BJ": "BJ",
    ".BSE": "BJ",
}


def _split_code(code: str) -> tuple[str, str | None]:
    """拆出纯代码段与交易所（无已知后缀时交易所为 None，仅按前缀推断）。"""
    s = (code or "").strip().upper()
    for suffix, exchange in _SUFFIX_EXCHANGE.items():
        if s.endswith(suffix):
            return s[: -len(suffix)], exchange
    if "." in s:
        s = s.split(".", 1)[0]
    return s, None


def split_code_exchange(code: str) -> tuple[str, str | None]:
    """公开只读视图：``(纯代码段, 交易所或 None)`` —— ``_split_code`` 的对外唯一入口。

    消费方（如 ``execution/after_hours_trading.is_eligible``）需要按**同一个**
    后缀权威表判场地；直接复制 ``_SUFFIX_EXCHANGE`` 或另写 ``endswith`` 集会产生
    第二套别名口径（2026-09-29 第四批审计 R4-3 实证：``689009.XSHG/.SSE/.SS``
    在权威判 True、在裸后缀闸判 False，同一请求两级相反）。
    """
    return _split_code(code)


def classify_board(code: str) -> str:
    """标的板块分类：MAIN/STAR/CHINEXT/BJ/CB/FUND。

    兼容 ``600519.SH``（xt 代码）与 ``000001.SZSE``（NT InstrumentId）两种
    形态；无交易所后缀时按代码前缀推断（11x/12x→CB、8/4/92→BJ 等）。
    """
    c, exchange = _split_code(code)
    if exchange == "BJ":
        return "BJ"
    if c.startswith(("688", "689")):
        return "STAR"  # 688 股票 + 689 科创板存托凭证（非整手规则见 is_sse_star_instrument）
    if c.startswith(("300", "301", "302")):
        return "CHINEXT"
    if c.startswith(("11", "12")):
        return "CB"
    if exchange == "SH" and c.startswith("5"):
        return "FUND"
    if exchange == "SZ" and c.startswith(("15", "16", "18")):
        return "FUND"
    if exchange is None:
        # 无后缀沪市 5xxxxx 一律场内基金（含 508 REIT / 510 ETF / 588 科创 ETF）。
        # 旧表只列 51/56/58，508009 会错档 MAIN，涨跌停价精度少一位。
        if c.startswith(("5", "15", "16", "18")):
            return "FUND"
        if c.startswith(("8", "4", "92")):
            return "BJ"
    return "MAIN"


def is_repo_instrument(code: str) -> bool:
    """国债逆回购品种判定（唯一权威，G4-1/G4-4 执行域审计 2026-09-15）。

    品种全集与 ``execution/reverse_repo.py`` 模块 docstring 同口径：
    沪市 204xxx（GC001~GC182） / 深市 1318xx（R-001~R-182）。

    消费方：
    - ``risk/engine_position_guard``：逆回购=融出资金的 SELL，账户对这些品种
      永远零持仓，不得按 A 股「裸卖空」误拒（否则 reverse_repo_auto 生产首单
      必被本地风控拦截，功能整体不可用）；
    - ``adapters/xtquant/xttrader_risk`` Gate2：逆回购价格=利率，日内波动常超
      股票 ±10% 涨跌停带（昨收自算档），价格合法性交柜台。
    """
    c, exchange = _split_code(code)
    if exchange == "SH":
        return c.startswith("204")
    if exchange == "SZ":
        return c.startswith("1318")
    # 无后缀形态：按代码段推断（204/1318 在现有证券编码空间无歧义碰撞）。
    return c.startswith("204") or c.startswith("1318")


# 带交易所后缀的 A 股股票代码段（含科创板存托凭证 689）。不含指数（000xxx.SH /
# 399xxx.SZ / 899xxx.BJ）、B 股（900/200）、场内基金、可转债、逆回购与北交所优先股
# （82x）：这些品种的最小报价单位或计价币种与「2 位小数 / 人民币」合成合约不符。
_STOCK_PREFIXES: dict[str, tuple[str, ...]] = {
    ".SH": ("600", "601", "603", "605", "688", "689"),
    ".SZ": ("000", "001", "002", "003", "300", "301", "302"),
    ".BJ": ("43", "83", "87", "88", "920"),
}


def is_a_share_stock(code: str) -> bool:
    """带 ``.SH`` / ``.SZ`` / ``.BJ`` 后缀的沪深北 A 股股票（含科创板存托凭证）。

    只认这三个大写后缀（引擎合成合约的 venue 口径，大小写敏感）；``.XSHG`` 等别名、
    小写后缀、首尾空白与无后缀一律 False —— 000001 既可能是平安银行也可能是上证指数，不猜。
    """
    raw = code or ""
    digits, _, suffix = raw.rpartition(".")
    prefixes = _STOCK_PREFIXES.get(f".{suffix}")
    if prefixes is None or len(digits) != 6 or not digits.isdigit():
        return False
    return digits.startswith(prefixes)


def is_sse_star_instrument(code: str) -> bool:
    """沪市科创板股票（688）与科创板存托凭证（689）。

    上交所口径（用户 2026-08-23 裁定）：689 限价/市价申报与 688 普通股票相同，
    最低 200 份、超过后按 1 份递增。单位是「份」不是「股」。
    主板存托凭证（100 份起）不在此列。非沪市后缀一律 False。
    """
    raw = (code or "").strip().upper()
    if not raw:
        return False
    _digits, exch = _split_code(raw)
    if exch is not None and exch != "SH":
        return False
    return classify_board(raw) == "STAR"


# 单笔申报数量上限（R-SSE-2026，上证发〔2026〕41 号，2026-04-24 发布 /
# 2026-07-06 生效；申报数量契约差集审计 2026-09-28 判据冻结）：
# - 科创板股票与存托凭证（688/689）：限价 ≤100,000 股/份、市价 ≤50,000、
#   盘后收盘定价 ≤1,000,000（§6.7 第一/二款 + 上交所申报上限披露页）；
# - 沪市主板股票/基金（§3.3.9，O2 已核接入 2026-09-28 双源证实）：
#   竞价单笔申报最大数量 ≤100 万股/份，限价/市价同值。
#     原文：「3.3.9 证券竞价交易单笔申报最大数量应当不超过 100 万股（份）。
#     根据市场需要，本所可以调整证券竞价交易的单笔申报最大数量。」
#     来源：附件1 正文 + 上交所申报上限披露页交叉确认。
#   深市标的（000/300 等）归深交所交易规则，未核原文 —— 本地不设（None）。
#   债券/逆回购不在本规则覆盖面（另有债券交易规则），本地不设。
#   风险警示股票「当日累计买入 ≤50 万股」为累计口径（非单笔），另一套逻辑，
#   未接入（登记台账）。
_MAX_SUBMIT_QTY_STAR: dict[str, int] = {
    "limit": 100_000,
    "market": 50_000,
    "after_hours": 1_000_000,
}
_MAX_SUBMIT_QTY_SSE_MAIN_BOARD = 1_000_000
# 深市档（2026-09-30 O14 双源核验接入）：
# - 深主板/深基金：竞价单笔申报最大数量 ≤100 万股（份），限价/市价同档
#   （深交所投教《证券教室·深市委托上限》官方页 + 《深交所交易规则》
#   「竞价交易单笔申报最大数量不得超过 100 万股（份）」文本双源）。
# - 创业板：按申报类型分档 —— 限价 ≤30 万股 / 市价 ≤15 万股（深交所投教
#   《创业板交易特别规定 ABC（二）》官方页 + 证监会《创业板投资者常见
#   问题解答（一）》双源）；盘后定价 ≤100 万股（证监会同源）。
# - 北交所：未获官方双源原文（检索仅题目/自媒体转述），维持 None 不设
#   （柜台兜底），获官方原文后再接入 —— O14 保守边界。
_MAX_SUBMIT_QTY_SZSE_MAIN_BOARD = 1_000_000
_MAX_SUBMIT_QTY_CHINEXT = {
    "limit": 300_000,
    "market": 150_000,
    "after_hours": 1_000_000,
}


def max_submit_qty(code: str, order_kind: str) -> int | None:
    """单笔申报数量上限（本地 fail-fast 闸的唯一权威；``None`` = 本地不设）。

    ``order_kind`` ∈ {"limit", "market", "after_hours"}：
    - 科创板股票/存托凭证（688/689，沪市，:func:`is_sse_star_instrument`）
      按申报类型分档（限价 10 万 / 市价 5 万 / 盘后 100 万）；
    - 沪市主板股票与基金（60x 主板 / 5xx 基金，O2 接入）限价与市价同档
      100 万（§3.3.9）；盘后收盘定价沿用同值（§3.7.6 盘后适用竞价规定
      —— 本系统盘后链路当前仅科创/创业板可达，主板档仅为判据完备）；
      无已知交易所后缀（裸码 / `.XTQUANT`）时按代码前缀判沪市（5/6/9）。
    - 深市（O14 接入，2026-09-30 双源核验）：主板/基金限价市价同档 100 万
      （深交所官方投教 + 交易规则文本）；创业板分档（限价 30 万 / 市价
      15 万 / 盘后定价 100 万，深交所投教 × 证监会双源）；无已知交易所
      后缀时按代码前缀判深市（0/3 —— 主板 000/001/002/003 与创业板
      300/301/302；2 开头深 B 与 1 开头深基金前缀歧义大不收，柜台兜底）。
    - 北交所/债券/逆回购本地不设（``None``，柜台兜底；北交所未获官方
      双源原文）。
    上限对 BUY/SELL 双向适用（交易所单笔申报上限不分方向）。
    未知 ``order_kind`` 抛 ``ValueError``（fail-closed）。
    """
    if order_kind not in _MAX_SUBMIT_QTY_STAR:
        raise ValueError(
            f"未知 order_kind: {order_kind!r} (合法值: {sorted(_MAX_SUBMIT_QTY_STAR)})"
        )
    if is_sse_star_instrument(code):
        return _MAX_SUBMIT_QTY_STAR[order_kind]
    raw = (code or "").strip().upper()
    _digits, exch = _split_code(raw)
    # 逆回购（204xxx / 1318xx）显式豁免：数量单位是「张」、另有债券交易规则，
    # 套股票 100 万股上限属 SPEC §3.1 禁止的「误套用」；仓内自有更严闸
    # （`execution/reverse_repo._MAX_PER_ORDER`）。第四批盲审复核项：修前
    # `max_submit_qty('204001.SH')` 落 MAIN 档返 1,000,000，与本 docstring 不符。
    if is_repo_instrument(raw):
        return None
    _board = classify_board(raw)
    if exch == "SH" and _board in ("MAIN", "FUND"):
        return _MAX_SUBMIT_QTY_SSE_MAIN_BOARD
    if exch is None and _board in ("MAIN", "FUND") and _digits.startswith(("5", "6", "9")):
        # 无已知交易所后缀（裸码 / `.XTQUANT` 技术 venue）：沿用 ``classify_board``
        # 已有的「无后缀按前缀推断」口径判沪市 —— 前导 5/6/9 = 沪市（基金/股票/B 股）。
        # 必须显式收前缀：深市 000/001/002/003 亦落 MAIN 档，只判板块会把 §3.3.9
        # 的沪市上限套到深市标的（O14 未核深市原文，本地不应设）。
        # 第四批独立审计（2026-09-29，R4-CAP-1）：修前只看 ``exch == "SH"``，于是
        # ``600519.XTQUANT`` 静默返回 None（STAR 档却走前缀推断 ⇒ 同函数两分支
        # 口径不自洽），实测 ``max_submit_qty('600519.XTQUANT','limit') is None``，
        # 1000,100 股超限单经 `.XTQUANT` 形 iid 一路到 ``order_stock``（引擎双注册
        # 该 venue + ``resolve_xt_code`` 归一为 .SH）。
        return _MAX_SUBMIT_QTY_SSE_MAIN_BOARD
    if exch == "SZ":
        if _board == "CHINEXT":
            return _MAX_SUBMIT_QTY_CHINEXT[order_kind]
        if _board in ("MAIN", "FUND"):
            return _MAX_SUBMIT_QTY_SZSE_MAIN_BOARD
    if exch is None and _digits.startswith(("0", "3")):
        # 无已知交易所后缀时的深市前缀推断（与沪市 5/6/9 分支同构）：
        # 0 = 主板 000/001/002/003、3 = 创业板 300/301/302。2（深 B）/1（深基金
        # 与沪债前缀歧义）不收 —— 无后缀歧义大的留给柜台兜底。
        if _board == "CHINEXT":
            return _MAX_SUBMIT_QTY_CHINEXT[order_kind]
        if _board in ("MAIN", "FUND"):
            return _MAX_SUBMIT_QTY_SZSE_MAIN_BOARD
    return None


def is_st_by_name(name: str) -> bool:
    """按证券名称判定 ST（唯一权威实现，语义同 instrument_provider._is_st）。

    前缀族 ST / S*ST / SST（BUG-XTD-309：股改残留风险警示族）+ 名称包含
    ``*ST``；裸 ``S`` 前缀（未股改）不误伤。
    """
    n = (name or "").upper()
    return n.startswith(("ST", "S*ST", "SST")) or "*ST" in n


def limit_coefficient(
    code: str,
    *,
    is_st: bool = False,
    as_of: _dt.date | None = None,
) -> Decimal:
    """涨跌幅系数：板块定档 + 仅主板 ST 降档（按 ``as_of`` 日期感知新规）。

    创业板/科创板/北交所/转债的 ST 标的仍按板块档位（A 股现行规则），
    不因 is_st 降档——消费方传入 is_st 时无需自行预判板块。

    ``as_of`` = 归属交易日：主板 ST 在 2026-07-06（``MAIN_BOARD_ST_REFORM``）
    前 ±5%、当日起 ±10%（沪深北新规）；创业板在 2020-08-24
    （``CHINEXT_REFORM``，AC-14）注册制前 ±10%、当日起 ±20%；``None`` 按现行
    档位（新规后），实盘调用无需传日期，历史回算/回放须显式传当时交易日。
    """
    board = classify_board(code)
    if board == "CB":
        return _CB_LIMIT
    if board == "BJ":
        return _BJ_LIMIT
    if board == "STAR":
        return _GROWTH_LIMIT
    if board == "CHINEXT":
        if as_of is not None and as_of < CHINEXT_REFORM:
            return _MAIN_LIMIT
        return _GROWTH_LIMIT
    if board == "FUND":
        # AC-12（本审计 2026-09-15）：科创 ETF（沪 588/589 段）真实涨跌幅 ±20%，
        # 一律按 10% 会把 Gate2 自算保护带窄一半 → 误拒合法 ETF 限价单。
        # 深市 159 段为混合档（跟踪创业板指数 20% / 其余 10%，需指数成分知识）
        # 与债券 ETF 无涨跌幅限制维持 10% 保守档，登记台账 D-2 待裁决。
        c, _ = _split_code(code)
        if c.startswith(("588", "589")):
            return _FUND_STAR_LIMIT
        return _FUND_LIMIT
    if is_st and as_of is not None and as_of < MAIN_BOARD_ST_REFORM:
        return _ST_MAIN_LIMIT
    return _MAIN_LIMIT


def compute_price_limits(
    code: str,
    pre_close: float,
    *,
    is_st: bool = False,
    as_of: _dt.date | None = None,
) -> tuple[float | None, float | None]:
    """由昨收自算 (涨停价, 跌停价)，四舍五入到板块最小价格位。

    ``as_of`` 语义同 ``limit_coefficient``（主板 ST 新规日期感知；实盘不传 =
    现行档位，历史回放传当时交易日）。

    pre_close 无效（<=0 / 非数值）时返回 (None, None)——消费方保留
    detail 有效侧的柜台真值，不因自算失败覆盖。
    """
    try:
        base = Decimal(str(pre_close))
        if not base.is_finite() or base <= 0:
            return (None, None)
    except Exception:
        return (None, None)
    board = classify_board(code)
    coef = limit_coefficient(code, is_st=is_st, as_of=as_of)
    quantum = Decimal(1).scaleb(-_PRICE_DECIMALS.get(board, 2))
    upper = (base * (Decimal(1) + coef)).quantize(quantum, rounding=ROUND_HALF_UP)
    lower = (base * (Decimal(1) - coef)).quantize(quantum, rounding=ROUND_HALF_UP)
    return (float(upper), float(lower))


__all__ = [
    "CHINEXT_REFORM",
    "MAIN_BOARD_ST_REFORM",
    "classify_board",
    "compute_price_limits",
    "is_a_share_stock",
    "is_repo_instrument",
    "is_sse_star_instrument",
    "is_st_by_name",
    "limit_coefficient",
    "max_submit_qty",
    "split_code_exchange",
]
