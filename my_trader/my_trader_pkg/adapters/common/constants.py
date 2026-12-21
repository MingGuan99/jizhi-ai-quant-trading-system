"""华鑫适配器共享常量与映射表.

集中定义在 `huaxin_factory.py` 与 `execution.py` 之间重复使用的
交易所代码、市场代码、交易常量等纯字符串映射，避免多处定义导致漂移.

**命名约定**
- `suffix`：Nautilus 常用的短后缀，例如 ``"SH"``/``"SZ"``/``"BJ"``
- `full`  ：华鑫柜台使用的长名，例如 ``"SSE"``/``"SZSE"``/``"BJE"``
- `market_id`：华鑫柜台 ExchangeID 的数字形式，``'1'``=上海、``'2'``=深圳、``'3'``=香港、``'4'``=北京

P0-03 修复：交易所映射常量上移到 common.constants，本模块从 common 层导入。
"""

from __future__ import annotations

import logging

# ── 交易所代码映射（P0-03 修复：从 common.constants 导入）──
from typing import Any

from my_trader_pkg.common.constants import (
    DEFAULT_EXCHANGE_SUFFIX,
    EXCHANGE_FULL_TO_SUFFIX,
    EXCHANGE_SUFFIX_TO_FULL,
    EXCHANGE_TO_MARKET_ID,
    MARKET_ID_TO_EXCHANGE,
    MARKET_ID_TO_SUFFIX,
)

logger = logging.getLogger(__name__)

# ── 华鑫柜台交易常量 ──
# 权威定义，execution.py / execution_sender.py / execution_algo.py 均从此导入
# 来源：lib/include/TORATstpUserApiDataType.h

HUAXIN_DIRECTION_BUY = "0"
HUAXIN_DIRECTION_SELL = "1"

# OrderPriceType（TTORATstpOrderPriceTypeType）
# F-01/F-04 修复（2026-05）：补齐六个值，替代之前仅 LIMIT/MARKET 两值
HUAXIN_ORDER_PRICE_TYPE_ANY_PRICE = "1"  # 市价对手方最优
HUAXIN_ORDER_PRICE_TYPE_LIMIT = "2"  # 限价
HUAXIN_ORDER_PRICE_TYPE_BEST_PRICE = "3"  # 本方最优
HUAXIN_ORDER_PRICE_TYPE_FIX_PRICE = "4"  # 盘后定价
HUAXIN_ORDER_PRICE_TYPE_FIVE_LEVEL = "5"  # 五档即成剩转限
HUAXIN_ORDER_PRICE_TYPE_HOME_BEST = "6"  # 本方最优（深市）
# 历史别名：MARKET 默认指 AnyPrice
HUAXIN_ORDER_PRICE_TYPE_MARKET = HUAXIN_ORDER_PRICE_TYPE_ANY_PRICE

# TimeCondition（TTORATstpTimeConditionType）
# F-05 修复（2026-05）：补齐 IOC/GTD/GTC/GFA/GFS
HUAXIN_TIME_CONDITION_IOC = "1"  # 立即成交否则撤单
HUAXIN_TIME_CONDITION_GFS = "2"  # 本节有效
HUAXIN_TIME_CONDITION_GFD = "3"  # 当日有效
HUAXIN_TIME_CONDITION_GTD = "4"  # 指定日期前有效
HUAXIN_TIME_CONDITION_GTC = "5"  # 撤单前有效
HUAXIN_TIME_CONDITION_GFA = "6"  # 集合竞价有效

# VolumeCondition（TTORATstpVolumeConditionType）
# F-05 修复（2026-05）：补齐 MV/CV
HUAXIN_VOLUME_CONDITION_ANY = "1"  # 任意数量
HUAXIN_VOLUME_CONDITION_MIN = "2"  # 最小数量
HUAXIN_VOLUME_CONDITION_ALL = "3"  # 全部数量

HUAXIN_OPERWAY_DEFAULT = " "

# ── NautilusTrader ↔ TORA 映射表 ──
# F-01/F-04/F-05：本节是回报路径与下单路径的权威映射来源；
# 任何缺失的枚举值必须在 import 期 fail-fast，禁止 silent fallback。
#
# 注意：NautilusTrader 的 OrderType / TimeInForce 是 enum，
#   .name 返回如 "MARKET"、"LIMIT"，str(enum) 在新版本一般也是 "MARKET"，
#   但保险起见我们以 .name 为准。

# NT OrderType.name → TORA OrderPriceType
NT_ORDER_TYPE_TO_HUAXIN: dict[str, str] = {
    "MARKET": HUAXIN_ORDER_PRICE_TYPE_ANY_PRICE,
    "LIMIT": HUAXIN_ORDER_PRICE_TYPE_LIMIT,
    "MARKET_TO_LIMIT": HUAXIN_ORDER_PRICE_TYPE_FIVE_LEVEL,
    # 以下为 NT 别名 / 等价类型
    "MOC": HUAXIN_ORDER_PRICE_TYPE_ANY_PRICE,  # market on close
    "MOO": HUAXIN_ORDER_PRICE_TYPE_ANY_PRICE,  # market on open
}

# TORA OrderPriceType → NT OrderType.name（回报路径用）
HUAXIN_TO_NT_ORDER_TYPE: dict[str, str] = {
    HUAXIN_ORDER_PRICE_TYPE_ANY_PRICE: "MARKET",
    HUAXIN_ORDER_PRICE_TYPE_LIMIT: "LIMIT",
    HUAXIN_ORDER_PRICE_TYPE_BEST_PRICE: "MARKET",  # 本方最优 → 市价语义
    HUAXIN_ORDER_PRICE_TYPE_FIX_PRICE: "LIMIT",  # 盘后定价 → 限价语义
    HUAXIN_ORDER_PRICE_TYPE_FIVE_LEVEL: "MARKET_TO_LIMIT",
    HUAXIN_ORDER_PRICE_TYPE_HOME_BEST: "MARKET",
}

# NT TimeInForce.name → (TORA TimeCondition, default VolumeCondition)
# FOK 必须配 ALL；IOC 一般配 ANY；其他配 ANY 即可。
NT_TIF_TO_HUAXIN: dict[str, tuple[str, str]] = {
    "GTC": (HUAXIN_TIME_CONDITION_GTC, HUAXIN_VOLUME_CONDITION_ANY),
    "DAY": (HUAXIN_TIME_CONDITION_GFD, HUAXIN_VOLUME_CONDITION_ANY),
    "GTD": (HUAXIN_TIME_CONDITION_GTD, HUAXIN_VOLUME_CONDITION_ANY),
    "IOC": (HUAXIN_TIME_CONDITION_IOC, HUAXIN_VOLUME_CONDITION_ANY),
    "FOK": (HUAXIN_TIME_CONDITION_IOC, HUAXIN_VOLUME_CONDITION_ALL),
    "AT_THE_OPEN": (HUAXIN_TIME_CONDITION_GFA, HUAXIN_VOLUME_CONDITION_ANY),
    "AT_THE_CLOSE": (HUAXIN_TIME_CONDITION_GFA, HUAXIN_VOLUME_CONDITION_ANY),
}


def normalize_nt_enum_name(value: object) -> str:
    """把 NT Enum / str / fallback 类型统一映射为大写名称.

    对 NT enum：返回 ``.name``（如 ``OrderType.MARKET → "MARKET"``）；
    对 str：去掉 ``"OrderType."`` 前缀、转大写；
    对 None / 空：返回 ``""``.

    F-04 修复关键工具：之前用 ``str(order.order_type)`` 比较得到
    ``"OrderType.MARKET"`` 永远不等于 ``"MARKET"`` 字面量。
    """
    if value is None:
        return ""
    if hasattr(value, "name"):
        try:
            return str(value.name).upper()
        except Exception:
            logger.debug("NT 枚举名转大写失败，回退 str() 继续: %r", value, exc_info=True)
            pass
    s = str(value)
    if "." in s:
        s = s.rsplit(".", 1)[-1]
    return s.upper()


def map_nt_order_type_to_huaxin(order_type: object) -> str:
    """NT OrderType → 华鑫 OrderPriceType. 缺失时 fail-fast.

    F-01/F-04 修复（2026-05）：避免之前 ``str()`` 比较导致全部退化为 LIMIT.
    """
    name = normalize_nt_enum_name(order_type)
    if not name:
        raise ValueError("order_type 为空，无法映射到华鑫 OrderPriceType")
    if name not in NT_ORDER_TYPE_TO_HUAXIN:
        raise ValueError(f"不支持的 NT OrderType={name!r}，请扩展 NT_ORDER_TYPE_TO_HUAXIN")
    return NT_ORDER_TYPE_TO_HUAXIN[name]


def map_huaxin_order_type_to_nt(price_type: str) -> str:
    """华鑫 OrderPriceType → NT OrderType.name. 缺失时 fail-fast.

    F-01 修复：替代 execution_reporter.py 的 ``_HUAXIN_ORDER_TYPE_TO_NAUTILUS = {}``.
    """
    if not price_type:
        raise ValueError("price_type 为空，无法解析为 NT OrderType")
    if price_type not in HUAXIN_TO_NT_ORDER_TYPE:
        raise ValueError(
            f"未知的华鑫 OrderPriceType={price_type!r}，请扩展 HUAXIN_TO_NT_ORDER_TYPE"
        )
    return HUAXIN_TO_NT_ORDER_TYPE[price_type]


def map_nt_tif_to_huaxin(tif: object) -> tuple[str, str]:
    """NT TimeInForce → (华鑫 TimeCondition, 华鑫 VolumeCondition).

    F-05 修复：替代之前硬编码的 GFD/ANY，用 NT 枚举名（GTC/IOC/FOK/...）
    路由到 TORA 对应组合.缺失/未知一律 fail-fast.
    """
    name = normalize_nt_enum_name(tif)
    if not name:
        # 空 / None 视为 DAY（最常见的默认行为，与历史代码一致）
        return NT_TIF_TO_HUAXIN["DAY"]
    if name not in NT_TIF_TO_HUAXIN:
        raise ValueError(f"不支持的 NT TimeInForce={name!r}，请扩展 NT_TIF_TO_HUAXIN")
    return NT_TIF_TO_HUAXIN[name]


def is_market_order_type(order_type: object) -> bool:
    """判断是否为市价类订单（含五档剩转限）.

    F-04 修复：替代 ``str(order_type) in ("MARKET", "MOC", "MOO")`` 这种
    永远 False 的写法.
    """
    name = normalize_nt_enum_name(order_type)
    return name in {"MARKET", "MOC", "MOO", "MARKET_TO_LIMIT"}


# ── 撤单响应状态码 ──

CANCEL_RESPONSE_SUCCESS = "0"
CANCEL_RESPONSE_ALREADY_FILLED = "1"
CANCEL_RESPONSE_ALREADY_CANCELED = "2"
CANCEL_RESPONSE_NOT_FOUND = "3"
CANCEL_RESPONSE_REJECTED = "4"
CANCEL_RESPONSE_TIMEOUT = "5"

# ── 集合竞价不可撤单时间（CST） ──
# H10（ED-A13，2026-09-22）权威对齐：撤单「禁撤窗口」的决策唯一权威 =
# my_trader_pkg.market.trading_session.can_cancel_now（债-25），全窗口口径
# 9:20-9:25（开盘集合竞价冻结）/ 9:25-9:30（集合竞价撮合，不接不撤）/
# 14:57-15:00（沪深收盘集合竞价，只接申报不受理撤单）。
# 本常量只覆盖其中 open_freeze 段（9:20-9:25），保留原因是华鑫冻结区
# adapters/huaxin/order_events.py 与 killers/audit 测试仍以它为消费面；
# 新代码判定禁撤一律走 can_cancel_now，禁止以字面量另立第六处副本
# （tripwire：tests/audit_regression/test_exec_debt_a13_common_20260922.py）。

AUCTION_NO_CANCEL_START = 9 * 3600 + 20 * 60  # CST 09:20，= trading_session._T_OPEN_FREEZE_START
AUCTION_NO_CANCEL_END = 9 * 3600 + 25 * 60  # CST 09:25，= trading_session._T_OPEN_FREEZE_END


# LOW FIX: 添加交易所名称转市场代码的验证函数
def validate_exchange_code(code: str) -> str:
    """验证并归一化交易所代码.

    Args:
        code: 交易所代码（如 'SSE', 'SH', '1' 等）

    Returns:
        归一化后的长名（SSE/SZSE/BJE）

    Raises:
        ValueError: 如果代码无效
    """
    # L-02 FIX: 优先检查 EXCHANGE_SUFFIX_TO_FULL（短后缀 → 长名），
    # 再检查是否已经是长名，最后检查市场代码
    if code in EXCHANGE_SUFFIX_TO_FULL:
        return EXCHANGE_SUFFIX_TO_FULL[code]
    # 已经是长名形式（SSE/SZSE/BJE）
    if code in EXCHANGE_FULL_TO_SUFFIX and code not in EXCHANGE_SUFFIX_TO_FULL:
        return code
    if code in MARKET_ID_TO_EXCHANGE:
        return MARKET_ID_TO_EXCHANGE[code]
    raise ValueError(f"无效的交易所代码: {code!r}")


# ── 证券代码分类 ──

_ClassificationRules: dict[str, Any] | None = None


def _load_classification_rules() -> Any:
    """加载证券分类配置 (惰性初始化, D-11 收敛)."""
    global _ClassificationRules
    if _ClassificationRules is not None:
        return _ClassificationRules

    try:
        import yaml

        try:
            from my_trader_pkg.configs import get_config

            config_dir = get_config().get_str("paths.config_dir", "")
        except (ImportError, RuntimeError):
            config_dir = ""
        if not config_dir:
            import os

            config_dir = os.path.join(os.path.dirname(__file__), "..", "..", "..", "configs")
        config_path = os.path.join(config_dir, "instrument_classification.yaml")
        if os.path.exists(config_path):
            with open(config_path, encoding="utf-8") as fh:
                _ClassificationRules = yaml.safe_load(fh)
            return _ClassificationRules
    except Exception:
        logger.debug("品种分类规则加载失败，回退内置硬编码规则继续", exc_info=True)
        pass
    _ClassificationRules = {}
    return _ClassificationRules


def classify_instrument(security_id: str, market_id: str) -> str:
    """根据证券代码和交易市场分类品种类型.

    分类结果用于佣金费率查询和印花税判断：
    - SSE_STOCK / SZSE_STOCK: 沪深 A 股
    - BSE_STOCK: 北交所股票
    - SSE_ETF / SZSE_ETF: 沪深 ETF
    - SSE_CB / SZSE_CB: 沪深可转债
    - SSE_BOND / SZSE_BOND: 沪深普通债券
    - DEFAULT: 无法识别的品种

    优先加载 ``configs/instrument_classification.yaml`` 中的规则
    (D-11 收敛), 配置文件不可用时 fallback 到内置硬编码规则.
    内置规则与配置文件内容等价.
    """
    rules_cfg = _load_classification_rules()
    if rules_cfg and rules_cfg.get("rules"):
        return _classify_from_config(security_id, market_id, rules_cfg)
    return _classify_builtin(security_id, market_id)


def _classify_from_config(security_id: str, market_id: str, cfg: dict) -> str:
    if not security_id:
        return cfg.get("fallback", {}).get("DEFAULT", "DEFAULT")
    is_sse = market_id in ("1", "SSE")
    is_szse = market_id in ("2", "SZSE")
    market_key = "SSE" if is_sse else ("SZSE" if is_szse else "OTHER")
    for rule in cfg["rules"]:
        prefixes = rule.get("prefixes", [])
        rule_market = rule.get("market", "ANY")
        if (rule_market == "ANY" or rule_market == market_key) and any(
            security_id.startswith(prefix) for prefix in prefixes
        ):
            return rule["type"]
    if market_key == "OTHER":
        return cfg.get("fallback", {}).get("DEFAULT", "DEFAULT")
    return cfg.get("fallback", {}).get(market_key, "DEFAULT")


def _classify_builtin(security_id: str, market_id: str) -> str:
    """内置硬编码规则 (向后兼容, cfg 不可用时的 fallback)."""
    if not security_id:
        return "DEFAULT"
    is_sse = market_id in ("1", "SSE")
    is_szse = market_id in ("2", "SZSE")
    if security_id.startswith(("688", "689")):
        return "SSE_STOCK" if is_sse else "SZSE_STOCK"
    if security_id.startswith(("300", "301")):
        return "SZSE_STOCK"
    if security_id.startswith(("8", "9")):
        return "BSE_STOCK"
    if security_id.startswith(("5",)) and is_sse:
        return "SSE_ETF"
    if security_id.startswith(("15", "16")) and is_szse:
        return "SZSE_ETF"
    if security_id.startswith(("11",)) and is_sse:
        return "SSE_CB"
    if security_id.startswith(("12", "13")) and is_szse:
        return "SZSE_CB"
    if security_id.startswith(("011", "012", "013", "018", "019")) and is_sse:
        return "SSE_BOND"
    if security_id.startswith(("1",)) and is_szse:
        return "SZSE_BOND"
    if is_sse:
        return "SSE_STOCK"
    if is_szse:
        return "SZSE_STOCK"
    return "DEFAULT"


def _resolve_suffix_internal(instrument_id_str: str, exchange: str = "") -> str:
    """从 instrument_id 或柜台 exchange 字段推断交易所短后缀 (SH/SZ/BJ).

    D-15 收敛 (2026-05-09): 本函数是核心解析逻辑, 由
    ``ExchangeResolver.from_instrument_id`` 直接调用 (不触发 deprecation).
    旧 ``infer_exchange_suffix`` 保留为薄 wrapper 触发 DeprecationWarning,
    仅供向后兼容.

    如果提供了 exchange 参数，优先用它解析（MarketID 或长名均可）.
    """
    if exchange:
        result = EXCHANGE_FULL_TO_SUFFIX.get(exchange)
        if result is not None:
            return result
        return MARKET_ID_TO_SUFFIX.get(exchange, exchange)
    if not instrument_id_str or not isinstance(instrument_id_str, str):
        return DEFAULT_EXCHANGE_SUFFIX
    if "." in instrument_id_str:
        suffix = instrument_id_str.rsplit(".", 1)[-1].upper()
        return EXCHANGE_FULL_TO_SUFFIX.get(suffix, suffix)
    # 24h 审计 R8: 北交所新代码段 92xxxx (2025+) 首字符为 '9', 必须先于上交所
    # '9' 段判定 —— 920 是 BJ 而非 SH (与 resolve_xt_code 的 _BJ_PREFIXES_3 同口径)。
    if instrument_id_str.startswith("92"):
        return "BJ"
    if instrument_id_str.startswith(("6", "9", "5")):
        return DEFAULT_EXCHANGE_SUFFIX
    if instrument_id_str.startswith(("0", "3", "2")):
        return "SZ"
    if instrument_id_str.startswith(("4", "8")):
        return "BJ"
    return DEFAULT_EXCHANGE_SUFFIX


def infer_exchange_suffix(instrument_id_str: str, exchange: str = "") -> str:
    """从 instrument_id 或柜台 exchange 字段推断交易所短后缀 (SH/SZ/BJ).

    .. deprecated::
        C-04 收敛（2026-05-08）/ D-15 (2026-05-09): 新代码请使用
        ``exchange_resolver.ExchangeResolver.from_instrument_id(iid).suffix``
        或 ``ExchangeResolver.from_suffix(suffix)``.
        本函数保留向后兼容, 计划 2026-07-01 移除. D-15 起 ExchangeResolver 不再
        通过本函数调用核心逻辑 (直接走 ``_resolve_suffix_internal``), 因此
        modern API 调用不再触发 DeprecationWarning.
    """
    import warnings

    warnings.warn(
        "[C-04/D-15] infer_exchange_suffix 已弃用，请改用 "
        "exchange_resolver.ExchangeResolver.from_instrument_id(iid).suffix "
        "或 ExchangeResolver.from_suffix(suffix)",
        DeprecationWarning,
        stacklevel=2,
    )
    return _resolve_suffix_internal(instrument_id_str, exchange)
