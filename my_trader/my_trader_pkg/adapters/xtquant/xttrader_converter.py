"""xttrader 委托回报 → NautilusTrader OrderEvent 状态映射"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping

logger = logging.getLogger(__name__)

from . import bigqmt_backend_selected

if not bigqmt_backend_selected():
    try:
        from xtquant import xtconstant

        _XTTRADER_AVAILABLE = True
    except ImportError:
        xtconstant = None
        _XTTRADER_AVAILABLE = False
else:
    xtconstant = None
    _XTTRADER_AVAILABLE = False


if _XTTRADER_AVAILABLE:
    # xtquant SDK 不同版本对常量命名有差异：旧版用 ORDER_CANCEL_SUCCEEDED，
    # 新版改成 ORDER_CANCELED，部分版本另有 ORDER_PARTSUCC_CANCEL 等过渡
    # 名字。这里逐一 getattr，兼容两种 SDK 命名；缺失时 fallback 用与
    # 本地 ELSE 分支一致的值，确保模块永远能 import 成功.
    def _xt_const(*names: str, default: int) -> int:
        for n in names:
            v = getattr(xtconstant, n, None)
            if v is not None:
                return v
        return default

    ORDER_UNREPORTED = _xt_const("ORDER_UNREPORTED", default=48)
    ORDER_WAIT_REPORTING = _xt_const("ORDER_WAIT_REPORTING", default=49)
    ORDER_REPORTED = _xt_const("ORDER_REPORTED", default=50)
    ORDER_REPORTED_CANCEL = _xt_const("ORDER_REPORTED_CANCEL", default=51)
    # P1 修复 (2026-06-23): 旧 fallback 默认值与 xtquant API 文档定义的枚举值不一致
    # (ORDER_PART_SUCC 52→55, ORDER_SUCCEEDED 53→56, ORDER_JUNK 54→57,
    # ORDER_PART_CANCEL 78→53, ORDER_CANCEL_SUCCEEDED 79→54).
    # 在 SDK 安装时 getattr(xtconstant, ...) 取真实值不受影响, 但 fallback 在 SDK 缺失
    # 环境(测试/离线)下被使用, 错值会污染 FINAL_STATES/PENDING_STATES/状态机分支.
    ORDER_PART_SUCC = _xt_const("ORDER_PART_SUCC", default=55)
    # P2-1 修复 (audit 2026-07-26): ORDER_PARTSUCC_CANCEL=52 (部成待撤 —— 部分
    # 成交后撤单在途, 过渡态非终态) 此前无常量 → 落「未识别」丢弃。SDK 真实常量
    # 见 xtconstant.py:291; 补登记并入 PENDING_STATES / PARTIALLY_FILLED 映射。
    ORDER_PARTSUCC_CANCEL = _xt_const("ORDER_PARTSUCC_CANCEL", default=52)
    ORDER_SUCCEEDED = _xt_const("ORDER_SUCCEEDED", default=56)
    ORDER_JUNK = _xt_const("ORDER_JUNK", default=57)
    # XT-27 (2026-08-16): 移除 ORDER_PARTSUCC_CANCEL 别名 —— 52 是「部成待撤」
    # 过渡态（PENDING_STATES），53 才是「部成部撤」终态；若某 SDK 缺前者存后者，
    # 旧别名链会把 52 赋给 PART_CANCEL → 过渡态入 FINAL_STATES → 撤单在途单被
    # 本地提前终态化。fallback 只用 53 本身。
    ORDER_PART_CANCEL = _xt_const("ORDER_PART_CANCEL", default=53)
    ORDER_CANCEL_SUCCEEDED = _xt_const(
        "ORDER_CANCEL_SUCCEEDED",
        "ORDER_CANCELED",
        default=54,
    )

    STOCK_BUY = _xt_const("STOCK_BUY", default=23)
    STOCK_SELL = _xt_const("STOCK_SELL", default=24)
    FIX_PRICE = _xt_const("FIX_PRICE", default=11)
    # audit/#275 M-01: fallback 不能用 48 (与 ORDER_UNREPORTED 撞车 → 下市价单时
    # 状态机会把 price_type 误识别为订单状态). xtquant SDK 真实常量为 42（沪
    # MARKET_SH_CONVERT_5_CANCEL）/ 47（深 MARKET_SZ_CONVERT_5_CANCEL）—— 实测
    # xtquant 250807（本仓唯一发行版口径，见 rules/xtquant_install_form.md），
    # 全量转储中**不存在** 88/89 这两个值。G3 合并后独立审计 2026-09-29 更正：
    # 原注释写的「真实常量是 88/89」与同文件 W11-B-6 注释（真值 42~48）自相矛盾，
    # 会诱导后人照 88/89「修正」fallback 从而同时打穿 -1 fail-close 与禁 48 两条牙齿。
    # SDK 缺失时回 -1 让上层立即识别为"无法构造市价单"而非默默走错路径.
    MARKET_SH_CONVERT_5_CANCEL = _xt_const("MARKET_SH_CONVERT_5_CANCEL", default=-1)
    MARKET_SZ_CONVERT_5_CANCEL = _xt_const("MARKET_SZ_CONVERT_5_CANCEL", default=-1)
    # W11-B-6 (2026-09-24): A 股市价单类型扩展 —— 官方文档 xttrader.md:430-440
    # 「上交所 北交所 股票」/「深交所 股票」两段列出的其余市价类型。
    # ⚠ fallback 一律 -1，禁用真值兜底：深市 MARKET_SZ_FULL_OR_CANCEL 的 SDK 真值
    #   恰为 48，与 ORDER_UNREPORTED(48) 撞车（同上方 M-01 教训）—— 若拿 48 兜底，
    #   SDK 缺失环境会把「市价类型」误当「订单状态」；-1 让上层立即 fail-close。
    MARKET_SH_CONVERT_5_LIMIT = _xt_const("MARKET_SH_CONVERT_5_LIMIT", default=-1)
    MARKET_PEER_PRICE_FIRST = _xt_const("MARKET_PEER_PRICE_FIRST", default=-1)
    MARKET_MINE_PRICE_FIRST = _xt_const("MARKET_MINE_PRICE_FIRST", default=-1)
    MARKET_SZ_INSTBUSI_RESTCANCEL = _xt_const("MARKET_SZ_INSTBUSI_RESTCANCEL", default=-1)
    MARKET_SZ_FULL_OR_CANCEL = _xt_const("MARKET_SZ_FULL_OR_CANCEL", default=-1)
    # XT-26 (2026-08-16): SDK 明文常量 255（断连重连期间状态未同步的过渡态）。
    # 显式建模：回调热路径按未识别分支观测（metric+warning），区别于「SDK 新增
    # 状态」；恢复路径维持 fail-closed raise。登记后两路径可共享同一判据。
    ORDER_UNKNOWN = _xt_const("ORDER_UNKNOWN", default=255)
else:
    ORDER_UNREPORTED = 48
    ORDER_WAIT_REPORTING = 49
    ORDER_REPORTED = 50
    ORDER_REPORTED_CANCEL = 51
    ORDER_PART_SUCC = 55
    ORDER_PARTSUCC_CANCEL = 52  # P2-1: 部成待撤 (过渡态), 见上方 SDK 分支注释
    ORDER_SUCCEEDED = 56
    ORDER_JUNK = 57
    ORDER_PART_CANCEL = 53
    ORDER_CANCEL_SUCCEEDED = 54

    STOCK_BUY = 23
    STOCK_SELL = 24
    FIX_PRICE = 11
    # audit/#275 M-01: 见上文.
    MARKET_SH_CONVERT_5_CANCEL = -1
    MARKET_SZ_CONVERT_5_CANCEL = -1
    # W11-B-6 (2026-09-24): 见上方 SDK 分支同族注释（fallback 一律 -1，禁用 48）。
    MARKET_SH_CONVERT_5_LIMIT = -1
    MARKET_PEER_PRICE_FIRST = -1
    MARKET_MINE_PRICE_FIRST = -1
    MARKET_SZ_INSTBUSI_RESTCANCEL = -1
    MARKET_SZ_FULL_OR_CANCEL = -1
    ORDER_UNKNOWN = 255  # XT-26: 见上方 SDK 分支注释
    # importlib.reload 从 SDK 分支切回离线时，残留的 _xt_const 必须清掉
    globals().pop("_xt_const", None)


FINAL_STATES = frozenset(
    {
        ORDER_SUCCEEDED,
        ORDER_JUNK,
        ORDER_PART_CANCEL,
        ORDER_CANCEL_SUCCEEDED,
    }
)

PENDING_STATES = frozenset(
    {
        ORDER_UNREPORTED,
        ORDER_WAIT_REPORTING,
        ORDER_REPORTED,
        ORDER_REPORTED_CANCEL,
        ORDER_PART_SUCC,
        # P2-1: 部成待撤 (52) —— 已部分成交但撤单尚未确认, 仍属在途可等终态.
        ORDER_PARTSUCC_CANCEL,
    }
)


def validate_a_share_buy_lot(
    instrument_id_str: str, qty_int: int, *, lot_unit: int | None = None
) -> tuple[bool, str]:
    """A 股买入整手校验（XT-09, 2026-08-16：主路径/便捷链共享唯一实现）.

    主板/创业板买入须 100 股整数倍；沪市科创板股票（688）与科创板存托凭证
    （689）单笔 ≥200 份后可按 1 份递增（上交所口径，与 ``classify_board`` STAR
    对齐）。此前该规则 inline 于 ``xttrader_submit`` 主路径，便捷链
    （submit_limit_order/submit_market_order）无同类校验 → 非整手买单真发柜台
    烧 RPC + 走 not_booked 假成功窗口。
    债券（可转债）数量单位为**张**、10 张整数倍（U6 契约；判定复用板块权威
    ``classify_board`` 的 ``CB`` 段 = 11x/12x，含公司债 111/112 与可交换债
    120/122；与 ``ipo_subscription`` BUG-05 分流取整同口径），不套用股票 100
    股规则。
    **新股/新债申购**（``lot_unit`` 非 None）：申购量由官方 ``query_ipo_data``
    的 ``minPurchaseNum`` 取整得出，本函数按该权威单位做倍数校验，**不套用任何
    代码前缀推断** —— 申购码族不在交易代码段内（官方样例：沪发债 ``754810.SH``
    minPurchaseNum=10；深新股 ``301208.SZ`` 与股票同码 =500），前缀规则对申购段
    必然猜错（M1：``072127.SZ``/``754810.SH`` 的 10 张、330 张曾被 100 股规则
    误拒）。未传 ``lot_unit`` 的普通交易路径行为逐字不变。
    卖出零股合法（A股规则允许零股一次性卖出），不校验 SELL；.BJ 等其他场地
    不本地校验（柜台兜底）。单笔上限 / 盘后固定价 / 碎份必须一次卖出未纳入
    本函数（与 688 现状一致）。
    """
    from my_trader_pkg.adapters.common.a_share_market_rules import (
        classify_board,
        is_sse_star_instrument,
    )

    _is_star = is_sse_star_instrument(instrument_id_str)
    if instrument_id_str.endswith((".SH", ".SZ", ".XSHG", ".XSHE", ".SS")):
        if lot_unit is not None and lot_unit > 0:
            # M1 收口：申购路径声明官方单位后，本函数只做倍数校验（权威源 =
            # query_ipo_data 的 minPurchaseNum，经 ipo_subscription 传入）。
            if qty_int % lot_unit != 0:
                return False, (f"申购数量非申购单位整数倍: {qty_int} (官方申购单位={lot_unit})")
        elif classify_board(instrument_id_str) == "CB":
            # UC-AUDIT-04: 可转债张口径 —— 10 张整数倍 (旧 100 股规则会误拒
            # 90/110/330 张等合法债单)。
            if qty_int % 10 != 0:
                return False, f"可转债买入数量非 10 张整数倍: {qty_int} (债一手=10 张)"
        elif _is_star:
            if qty_int < 200:
                return False, (
                    f"科创板买入数量不足 200 份: {qty_int} "
                    f"(688/689 单笔最低 200 份, ≥200 后可 1 份递增)"
                )
        elif qty_int % 100 != 0:
            return False, f"买入数量非整手: {qty_int} (A股买入须为100股整数倍)"
    return True, ""


def validate_a_share_submit_cap(
    instrument_id_str: str, qty_int: int, order_kind: str
) -> tuple[bool, str]:
    """A 股单笔申报数量上限校验（D4，申报数量契约差集审计 2026-09-28）.

    委托唯一权威 :func:`a_share_market_rules.max_submit_qty`（科创板 688/689：
    及沪深主板、基金、创业板均按该权威表分档）。BUY/SELL 双向适用 —— 交易所单笔申报上限不分方向。
    ``order_kind`` 必须由调用方按真实申报类型给出（盘后链路不得拿竞价限价
    上限冒用，反之亦然）。
    """
    from my_trader_pkg.adapters.common.a_share_market_rules import (
        classify_board,
        max_submit_qty,
        split_code_exchange,
    )

    cap = max_submit_qty(instrument_id_str, order_kind)
    if cap is not None and qty_int > cap:
        _labels = {"limit": "限价", "market": "市价", "after_hours": "盘后定价"}
        # 第四批（2026-09-29）：O2 接入主板/基金 100 万档后，旧文案恒称「科创板」
        # 会把 600519.SH 的超限单报成科创板规则（用户面错误归因）。
        _code, _exchange = split_code_exchange(instrument_id_str)
        _market = {"SH": "沪市", "SZ": "深市"}.get(_exchange or "", "")
        _board_labels = {
            "STAR": "科创板",
            "CHINEXT": "创业板",
            "MAIN": f"{_market}主板",
            "FUND": f"{_market}基金",
        }
        _board = _board_labels.get(classify_board(instrument_id_str), "")
        return False, (
            f"{_board}{_labels[order_kind]}单笔申报上限 {cap} 股/份，当前 {qty_int}"
            f" ({instrument_id_str})"
        )
    return True, ""


# ── 市价单类型（W11-B-6, 2026-09-24：枚举透传 price_type）────────────────────
# 背景：此前 SH/SZ 市价单一律硬映射「五档即时成交剩余撤销」，官方文档列出的
# 其余市价类型（对手方最优价 / 本方最优价 / 最优五档即时成交剩转限价 / 即时
# 成交剩余撤销 / 全额成交或撤销）**无任何入口** —— 策略、AI、客户都无法表达
# 「按对手价挂出」这类意图。本段给出唯一权威映射，缺省值 = ``CONVERT_5_CANCEL``
# （与扩展前行为逐字一致，零行为变化）。
DEFAULT_MARKET_KIND = "CONVERT_5_CANCEL"
MARKET_KIND_CONVERT_5_CANCEL = "CONVERT_5_CANCEL"
MARKET_KIND_CONVERT_5_LIMIT = "CONVERT_5_LIMIT"
MARKET_KIND_PEER_FIRST = "PEER_FIRST"
MARKET_KIND_MINE_FIRST = "MINE_FIRST"
MARKET_KIND_INSTBUSI_RESTCANCEL = "INSTBUSI_RESTCANCEL"
MARKET_KIND_FULL_OR_CANCEL = "FULL_OR_CANCEL"
# G3 合并后独立审计 (2026-09-29) 删除项：此处原有 ``MARKET_ORDER_KINDS`` frozenset
# （6 元 kind 集合）。全树零引用（无消费者 / 未 re-export / 未进 docs 与发行清单）
# ⇒ 死符号，且与下方 ``_MARKET_KIND_CONST_NAMES`` 构成「有哪些 kind」的**第二份
# 权威**（同语义双实现：只改一处时解析层不跟随且无钉子会红）。kind 集合的唯一
# 权威 = 下表；沪 4 / 深 5 的逐项覆盖由
# tests/audit_regression/test_w11_b6_market_kind_20260924.py::TestMarketKindResolution
# 的 test_sh_supported_kinds / test_sz_supported_kinds 钉住。

# NT ``Order.tags`` 中的市价类型标记前缀（本仓 adapters 层此前零使用 tags，
# 无命名冲突）。唯一透传通道：策略 ``order_factory.market(tags=[...])`` /
# 上层订单意图的 ``market_kind`` 字段。
MARKET_KIND_TAG_PREFIX = "market_kind:"

# 同一订单出现 ≥2 条 ``market_kind:*`` = 意图冲突 ⇒ 由解析层判为不可用并拒单，
# 绝不「碰巧选中一种」下真单。
MARKET_KIND_CONFLICT = "__conflict__"

# (市场, kind) → 常量名。**权威单源**：不在表内的组合 = 该市场无此类型 ⇒
# 调用方 fail-close。逐项对齐官方文档 xttrader.md:430-440 沪深股票段
# （沪 4 型 / 深 5 型；PEER_FIRST / MINE_FIRST 为两市共用常量）。
_MARKET_KIND_CONST_NAMES: dict[str, dict[str, str]] = {
    "SH": {
        MARKET_KIND_CONVERT_5_CANCEL: "MARKET_SH_CONVERT_5_CANCEL",
        MARKET_KIND_CONVERT_5_LIMIT: "MARKET_SH_CONVERT_5_LIMIT",
        MARKET_KIND_PEER_FIRST: "MARKET_PEER_PRICE_FIRST",
        MARKET_KIND_MINE_FIRST: "MARKET_MINE_PRICE_FIRST",
    },
    "SZ": {
        MARKET_KIND_CONVERT_5_CANCEL: "MARKET_SZ_CONVERT_5_CANCEL",
        MARKET_KIND_PEER_FIRST: "MARKET_PEER_PRICE_FIRST",
        MARKET_KIND_MINE_FIRST: "MARKET_MINE_PRICE_FIRST",
        MARKET_KIND_INSTBUSI_RESTCANCEL: "MARKET_SZ_INSTBUSI_RESTCANCEL",
        MARKET_KIND_FULL_OR_CANCEL: "MARKET_SZ_FULL_OR_CANCEL",
    },
}


def market_of_xt_code(xt_code: str) -> str | None:
    """xt 代码 → 支持市价单的市场（``SH`` / ``SZ``）；其余场地返回 ``None``.

    北交所（``.BJ``）官方文档虽与沪市同列四种市价类型，但本通道**无实机取证**，
    维持 T-5 的显式 fail-close（行为扩张须先有真机验证单；登记为 B-6 待裁决项）。
    """
    if xt_code.endswith(".SH"):
        return "SH"
    if xt_code.endswith(".SZ"):
        return "SZ"
    return None


def extract_market_kind(tags: Iterable[object] | None) -> str | None:
    """从 NT ``Order.tags`` 解析 ``market_kind:<KIND>``（W11-B-6 透传通道）.

    - 无标记 → ``None``（调用方用 ``DEFAULT_MARKET_KIND``，逐字等价扩展前行为）；
    - 恰好一条 → 返回该 kind（已去空白并大写，未校验合法性 —— 合法性由
      :func:`market_price_type_for_xt_code` 按市场判定，未知 kind 即 fail-close）；
    - ≥2 条 → ``MARKET_KIND_CONFLICT``（意图冲突，解析层拒绝下单）。
    """
    found: list[str] = []
    for tag in tags or ():
        if not isinstance(tag, str):
            continue
        if tag.startswith(MARKET_KIND_TAG_PREFIX):
            value = tag[len(MARKET_KIND_TAG_PREFIX) :].strip().upper()
            if value:
                found.append(value)
    if not found:
        return None
    if len(found) > 1:
        return MARKET_KIND_CONFLICT
    return found[0]


def market_price_type_for_xt_code(
    xt_code: str,
    *,
    sh: int,
    sz: int,
    kind: str = DEFAULT_MARKET_KIND,
    extended: Mapping[str, int] | None = None,
) -> int | None:
    """市价单 price_type 的**唯一权威判定**（主路径 / 便捷链共享）.

    仅 ``.SH`` / ``.SZ`` 有明确柜台口径；北交所等返回 ``None``，由调用方 fail-close。
    ``sh`` / ``sz`` 由调用方传入，保留 ``xttrader_client.MARKET_*`` 的 monkeypatch 契约。

    - ``kind`` 缺省 ``CONVERT_5_CANCEL`` 且未传 ``extended`` 时，只用 ``sh`` / ``sz``
      两个入参 —— 与 W11-B-6 之前的实现语义**逐字一致**（默认路径零行为变化）；
    - 其余 ``kind`` 的常量从 ``extended`` 取（表由调用方从其自身模块命名空间构造，
      以保留既有 monkeypatch 契约）；表内缺该常量 → ``None``（fail-close，
      对齐 BUG-T1「SDK 常量缺失即拒单」口径）；
    - 该市场不支持该 ``kind``（如沪市的 ``FULL_OR_CANCEL``）→ ``None``。
    """
    market = market_of_xt_code(xt_code)
    if market is None:
        return None
    if kind == DEFAULT_MARKET_KIND and not extended:
        return sh if market == "SH" else sz
    const_name = _MARKET_KIND_CONST_NAMES[market].get(kind)
    if const_name is None:
        return None
    if const_name == "MARKET_SH_CONVERT_5_CANCEL":
        return sh
    if const_name == "MARKET_SZ_CONVERT_5_CANCEL":
        return sz
    price_type = (extended or {}).get(const_name)
    return price_type if isinstance(price_type, int) else None


# 柜台 strategy_name 字段硬上限（2026-08-18 真机实证，账户 31600003442801 /
# 华鑫 QMT / xtquant 250516.1.1：下发 58 字符回传 23 字符——超限被柜台静默
# 硬截断，`my_trader:` 前缀占 10 字符后 label 仅剩 13 字符可辨识）。
# 详见 docs/audit-archive/batch-20260930/xtquant_真机验证_增量盲区实证_20260818.md 与
# docs/audit_xtquant_channel_deep_20260724.md §八 B-5。
XT_STRATEGY_NAME_MAX = 23
XT_STRATEGY_NAME_PREFIX = "my_trader:"


def build_xt_strategy_name(label: str) -> str:
    """构造柜台下单 strategy_name：``my_trader:<label>``，超限本地预截断.

    柜台超限为静默硬截断（无告警无拒单），此前主路径直接拼接不自知，
    长 strategy_id 的柜台侧归类标记被无声截坏。本地预截断到同一上限后，
    写入值与柜台回传值逐字节一致，「意外截断」变为显式契约。
    order_remark 通道（64 字符实测无截断）承担 coid 完整还原，与本字段
    职责分离（B-2/R3-9）。
    """
    name = f"{XT_STRATEGY_NAME_PREFIX}{label}"
    if len(name) > XT_STRATEGY_NAME_MAX:
        return name[:XT_STRATEGY_NAME_MAX]
    return name
