"""公共常量和参数默认值。

所有策略和引擎模块应从此处引用常量，而不是在各文件中硬编码魔法数字。
值来源于 configs/*.yaml，此处提供 Python 代码级别的直接引用。

两类常量：
  1. 交易所/柜台映射常量（P0-03 修复：从 adapters.common.constants 上移到 common 层，消除循环依赖）
  2. 策略参数默认值

C-19 修复（2026-05-08）：删除 ``__getattr__`` 魔法延迟导入。
旧实现通过 ``__getattr__`` 从 ``adapters.common.constants`` 和
``adapters.huaxin.market.errors`` 延迟重导出，引入了 common → adapters
的反向依赖，且 IDE 无法推断。新实现要求调用方直接从源模块导入：

- ``from my_trader_pkg.adapters.common.constants import HUAXIN_DIRECTION_BUY`` 等
- ``from my_trader_pkg.adapters.huaxin.market.errors import FATAL_ERROR_CODES`` 等
"""

from __future__ import annotations

# ── 交易所代码映射（P0-03 修复：上移自 adapters/common/constants.py）──
# 权威定义在此处，adapters/common/constants.py 从本模块导入。
# 命名约定：
#   suffix：Nautilus 常用的短后缀，例如 "SH"/"SZ"/"BJ"
#   full  ：华鑫柜台使用的长名，例如 "SSE"/"SZSE"/"BJE"
#   market_id：华鑫柜台 ExchangeID 的数字形式，'1'=上海、'2'=深圳、'3'=香港、'4'=北京

# 短后缀 → 长名（SH → SSE 等）— 权威映射表 1/3
EXCHANGE_SUFFIX_TO_FULL: dict[str, str] = {
    "SH": "SSE",
    "SZ": "SZSE",
    "BJ": "BJE",
}

# 长名 → 短后缀（SSE → SH 等）— 从 EXCHANGE_SUFFIX_TO_FULL 逆推导出
_EXCHANGE_FULL_TO_SUFFIX_BASE = {v: k for k, v in EXCHANGE_SUFFIX_TO_FULL.items()}
EXCHANGE_FULL_TO_SUFFIX: dict[str, str] = {
    **_EXCHANGE_FULL_TO_SUFFIX_BASE,
    "BJSE": "BJ",
    "BSE": "BJ",
    "HKEX": "HK",
}
# 映射覆盖范围说明：
#   ├─ 已覆盖：SSE → SH / SZSE → SZ / BJE → BJ（基础逆映射）
#   ├─ 已覆盖：BJSE → BJ / BSE → BJ / HKEX → HK（别名/常拼写变体）
#   ├─ identity：SH / SZ / BJ 本身已是短后缀，不在本表中显式列出，
#   │   调用方以 get(key, key) 兜底（见 _resolve_suffix_internal），
#   │   key 本身就是短后缀时原样返回即为正确结果。
#   └─ 未覆盖：XSHG / XSHE / XBJE（NautilusTrader 原生 Venue 标识）
#       → ExchangeResolver / 本表不收录（日历专用，解析不扩面，ADR-20260823-xshg）。
#         条件单沪深整手校验已含 XSHG/XSHE，那是 venue 集合不是解析表，勿回退。

# 交易所代码（长或短） → 华鑫市场代码数字 — 权威映射表 2/3
EXCHANGE_TO_MARKET_ID: dict[str, str] = {
    "SSE": "1",
    "SH": "1",
    "SZSE": "2",
    "SZ": "2",
    "BJE": "4",
    "BJ": "4",
}

# 所有被支持的交易所代码集合
SUPPORTED_EXCHANGE_CODES: frozenset[str] = frozenset({"SSE", "SH", "SZSE", "SZ", "BJE", "BJ"})

# 市场代码(数字) → 交易所长名（1→SSE 等）— 权威映射表 3/3
MARKET_ID_TO_EXCHANGE: dict[str, str] = {
    "1": "SSE",
    "2": "SZSE",
    "3": "HKEX",
    "4": "BJE",
}

# 市场代码(数字) → 交易所短后缀（1→SH 等）— 从 MARKET_ID_TO_EXCHANGE + EXCHANGE_FULL_TO_SUFFIX 推导
MARKET_ID_TO_SUFFIX: dict[str, str] = {
    k: EXCHANGE_FULL_TO_SUFFIX.get(v, v) for k, v in MARKET_ID_TO_EXCHANGE.items()
}


def extract_product_code(instrument_id: object) -> str:
    """取合约代码的品种前缀(前导字母), 如 ``IF2401`` → ``IF``、``rb2510`` → ``rb``。

    保留原大小写(SHFE/DCE 小写、CZCE/CFFEX 大写); 无前导字母返回空串。

    L12 收敛 (NT_REUSE_REDUNDANCY_AUDIT_2026-06-26): 原 ``configs/commission.py``
    与 ``adapters/ctp/instrument_mapping.py`` 各自实现(前者强制大写、后者保留原大小写,
    行为不一致)。本函数为单一权威源, 两处均委托此处; commission 在调用点按需 ``.upper()``
    (因 product_rules 键已 upper)。
    """
    # object 注解：运行时会收到 None/bool；标成 str 时 mypy 会把 bool 检查判 unreachable。
    if instrument_id is None or isinstance(instrument_id, bool):
        return ""
    out: list[str] = []
    for ch in str(instrument_id):
        if ch.isalpha():
            out.append(ch)
        else:
            break
    return "".join(out)


# ── 全局默认交易所后缀 (G-07 收敛, 2026-05-10) ────────────────────────────
# 当所有解析路径均失败时的统一兜底值。
# 全库 11 处硬编码 "SH" 已收敛到此常量；如需全局切换默认交易所，仅改此处。
DEFAULT_EXCHANGE_SUFFIX: str = "SH"

# ── 策略参数默认值 (D-29 收敛, 2026-05-09) ────────────────────────────────
# Source of truth: ``configs/strategy_defaults.yaml``.
# 本节常量在 import 期从 yaml 加载, yaml 缺失/损坏时回落到历史硬编码值,
# 保证模块永远可 import (无 yaml 解析失败级联).
# 调用方继续 ``from common.constants import DEFAULT_MAX_RETRY``, 无须改动.
import logging as _logging
from typing import Any
from pathlib import Path as _Path

_logger_constants = _logging.getLogger(__name__)


def _load_strategy_defaults() -> dict:
    """从 configs/strategy_defaults.yaml 读取一次, 失败返回空 dict."""
    try:
        import yaml
    except ImportError:
        return {}
    # 项目根: python/common/constants.py 上溯 3 层 → my_trader/
    candidates = [
        _Path(__file__).resolve().parents[2] / "configs" / "strategy_defaults.yaml",
    ]
    try:
        from my_trader_pkg.configs import get_config

        project_root = get_config().get_str("paths.project_root", "")
        if project_root:
            candidates.append(_Path(project_root) / "configs" / "strategy_defaults.yaml")
    except (ImportError, RuntimeError):
        from my_trader_pkg.env_utils import env_str

        candidates.append(
            _Path(env_str("MT_PROJECT_ROOT", ".")) / "configs" / "strategy_defaults.yaml"
        )
    for path in candidates:
        if path.exists():
            try:
                with open(path, encoding="utf-8") as f:
                    data = yaml.safe_load(f) or {}
                if isinstance(data, dict):
                    return data
            except Exception as e:
                _logger_constants.warning(
                    "[D-29] strategy_defaults.yaml 解析失败 %s: %s — 回落硬编码默认",
                    path,
                    e,
                )
                return {}
    return {}


_STRATEGY_DEFAULTS = _load_strategy_defaults()


def _sd(section: str, key: str, fallback: Any) -> Any:
    """从 strategy_defaults yaml 取值, 缺则回落到 fallback 硬编码."""
    sec = _STRATEGY_DEFAULTS.get(section, {})
    if isinstance(sec, dict) and key in sec:
        return sec[key]
    return fallback


# 通用默认 (历史命名 DEFAULT_*; 仍走原值, yaml 仅在 ema_cross 等专项 section 内覆盖)
DEFAULT_ATR_PERIOD = 14
DEFAULT_VOLUME_MA_PERIOD = 20
DEFAULT_VOLUME_MULTIPLIER = 1.5
DEFAULT_MAX_RETRY = _sd("ema_cross", "max_retry", 3)
DEFAULT_TIMEOUT_SECS = 60
DEFAULT_TIMEOUT_NS = _sd("ema_cross", "timeout_ns", 60_000_000_000)
DEFAULT_TIME_IN_FORCE = _sd("ema_cross", "order_time_in_force", "GTC")

EMA_CROSS_FAST_PERIOD = 10
EMA_CROSS_SLOW_PERIOD = 20
EMA_CROSS_DEFAULT_ENTRY_TYPE = _sd("ema_cross", "entry_type", "market")
EMA_CROSS_DEFAULT_STOP_TYPE = _sd("ema_cross", "stop_type", "none")

TURNING_POINT_DONCHIAN_PERIOD = _sd("turning_point", "donchian_period", 20)
TURNING_POINT_EMA_FAST = _sd("turning_point", "ema_fast_period", 8)
TURNING_POINT_EMA_SLOW = _sd("turning_point", "ema_slow_period", 21)
TURNING_POINT_COOLDOWN_BARS = _sd("turning_point", "cooldown_bars", 3)
TURNING_POINT_MAX_POSITION = _sd("turning_point", "max_position", 1000)
TURNING_POINT_ORDER_QTY = _sd("turning_point", "order_quantity", 100)

SWING_TP_SWING_LENGTH = _sd("swing_turning_point", "swing_length", 5)
SWING_TP_MAX_SPREAD_PCT = _sd("swing_turning_point", "max_spread_pct", 1.0)

BB_PERIOD = 20
BB_STD_MULT = 2.0

RSI_PERIOD = 14
RSI_OVERSOLD = 30.0
RSI_OVERBOUGHT = 70.0

ORB_MINUTES = 30

GRID_LEVELS = _sd("grid_trading", "grid_levels", 10)
GRID_SPACING_PCT = _sd("grid_trading", "grid_spacing_pct", 0.01)

LIMIT_UP_MAX_POSITIONS = 3
LIMIT_UP_POSITION_PCT = 0.1

# B-01 收敛 (2026-05-09): 无风险利率单源.
# 历史散落: nav_estimator(0.03) / backtest_config(0.015) / risk_analytics(0.02)
# / factor_attribution(0.03) / fof_manager(0.02) / portfolio_optimizer(0.02).
# 业务取值: 1 年期国债收益率口径, 默认 2.0%; 调用方应优先从
# ConfigManager 读取 ``backtest.risk_free_rate`` (env: MT_BACKTEST_RISK_FREE_RATE),
# 仅在配置缺失时回落到本常量, 保证 NAV 估值/回测 Sharpe/组合优化可比.
DEFAULT_RISK_FREE_RATE = 0.02

# Core 事实的结果投影单源；CONTROL 回执校验与唯一账本 writer 共用。
# PASS 只表示业务完成，不表示来源或产物质量 valid。
CORE_RUNTIME_RESULT_STATUSES: dict[str, str] = {
    "PASS": "succeeded",
    "NOOP": "blocked",
    "FAILED": "failed",
    "TIMEOUT": "failed",
    "WAITING": "blocked",
    "DEFERRED": "blocked",
    "MISSED": "blocked",
    "QUARANTINED": "blocked",
    "HOLD_WRITES": "blocked",
}
