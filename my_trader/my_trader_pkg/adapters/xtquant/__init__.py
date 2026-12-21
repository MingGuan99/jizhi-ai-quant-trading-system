"""迅投 QMT / MiniQMT xtquant 适配器。

提供两个独立适配器：
- XtQuantLiveDataClient: xtdata 行情适配器
- XtQuantLiveExecClient: xttrader 交易适配器（仅 Windows）
"""

import logging
import sys
import importlib
from typing import Any
from my_trader_pkg.adapters.common.code_resolver import resolve_xt_code
from my_trader_pkg.env_utils import env_str


logger = logging.getLogger(__name__)


_XTQUANT_AVAILABLE = False  # pragma: no mutate
_XTDATA_AVAILABLE = False  # pragma: no mutate
_XTTRADER_AVAILABLE = False  # pragma: no mutate

# 探测诊断缓存（模块级）：import 失败时记录失败类别/异常 repr/解释器信息，
# 供 Web 层给出可操作的文案（2026-08 误报"xtquant 未安装"事故修复）。
# category 取值: ok / not_installed / dll_load_failed / import_error / other_error
_XTQUANT_IMPORT_DIAGNOSTIC: dict = {}

_BIGQMT_BACKEND_NAMES = frozenset({"bigqmt_rpc", "bigqmt"})


def miniquote_data_profile_selected() -> bool:
    """判断是否显式选择 MiniQMT xtdata 行情 profile。

    双域部署的执行端仍使用 ``xtquant.backend=bigqmt_rpc``，但行情端必须
    明确声明 ``data_profile=miniquote_xtdata``（旧配置的
    ``data_provider=miniquote_xtdata_realtime`` 只作兼容别名）。没有显式
    profile 时保持 BigQMT-only 隔离，禁止因导入适配器包偷偷加载官方 SDK。
    """
    value = ""
    try:
        from my_trader_pkg.configs import get_config

        manager = get_config()
        value = manager.get_str("xtquant.data_profile", "")
        if not value:
            value = manager.get_str("xtquant.data_provider", "")
        if not value:
            value = manager.get_str("data_profile", "")
        if not value:
            value = manager.get_str("data_provider", "")
    except Exception:
        value = ""
    if not value:
        value = env_str("XTQUANT_DATA_PROFILE", "")
    if not value:
        value = env_str("XTQUANT_DATA_PROVIDER", "")
    return str(value).strip().lower() in {
        "miniquote_xtdata",
        "miniquote_xtdata_realtime",
        "miniqmt_xtdata",
    }


def xtquant_backend() -> str:
    """返回 canonical xtquant backend 名称（空值表示历史 direct profile）。

    BigQMT-only 进程不能因为导入适配器包而探测官方 ``xtquant``。优先从
    ``ConfigManager`` 读取 ``xtquant.backend``；在该字段尚未出现在旧配置 schema
    的开发环境中，暂以 ``XTQUANT_BACKEND`` 作为迁移期输入。生产配置接线完成后
    不再依赖环境变量。
    """
    value = ""
    try:
        from my_trader_pkg.configs import get_config

        value = get_config().get_str("xtquant.backend", "")
    except Exception:
        # 导入期 guard 不能因配置自检失败而反向阻断包加载；空值继续走 direct
        # 历史 profile，保持已有 Linux/mock 行为。
        value = ""
    if not value:
        value = env_str("XTQUANT_BACKEND", "")
    return str(value).strip().lower()


def bigqmt_backend_selected() -> bool:
    """判断当前进程是否选择 BigQMT RPC backend。"""
    return xtquant_backend() in _BIGQMT_BACKEND_NAMES


def _make_diagnostic(category: str, exc: BaseException | None) -> dict:
    return {
        "category": category,
        "error_repr": repr(exc) if exc is not None else "",
        "executable": sys.executable,
        "prefix": sys.prefix,
    }


def is_windows() -> bool:
    """平台判定唯一权威（生产 Windows / CI linux）。

    OR-07 (2026-09-06) 收敛: 域内各模块平台守卫一律委托本函数,
    禁止再内联 ``sys.platform`` 判定(写法漂移 ``!= "win32"`` vs
    ``startswith("win")`` 已实证)。抽 helper 防 mypy 静态折叠守卫体。
    """
    return sys.platform.startswith("win")


def _check_xtquant(*, data_only: bool = False) -> None:
    """探测 SDK；显式行情构造可只探测 xtdata，不加载交易 SDK。"""
    global _XTQUANT_AVAILABLE, _XTDATA_AVAILABLE, _XTTRADER_AVAILABLE
    global _XTQUANT_IMPORT_DIAGNOSTIC
    if bigqmt_backend_selected():
        # 保留显式双域 profile 选择；这里只启用只读行情探测，不加载交易 SDK。
        data_only = data_only or miniquote_data_profile_selected()
    if bigqmt_backend_selected() and not data_only:
        # 纯 RPC 导入继续保持零 SDK；显式行情已加载时保留真实数据可用性，
        # 后续执行域探针不得把同进程的 MiniQMT 行情再次清成未安装。
        _XTTRADER_AVAILABLE = False
        if not _XTDATA_AVAILABLE:
            _XTQUANT_AVAILABLE = False
            _XTQUANT_IMPORT_DIAGNOSTIC = _make_diagnostic("skipped_bigqmt_backend", None)
        return
    # 幂等重探：先清零旧结果（首次 import 时本就是 False，行为不变；
    # 重复调用时避免残留上次的 True 与本次失败诊断矛盾）
    _XTQUANT_AVAILABLE = False
    _XTDATA_AVAILABLE = False
    _XTTRADER_AVAILABLE = False
    try:
        from xtquant import xtdata  # pragma: no mutate

        _XTDATA_AVAILABLE = True  # pragma: no mutate
    except ModuleNotFoundError as e:  # 真未安装（当前解释器环境无 xtquant）
        _XTQUANT_IMPORT_DIAGNOSTIC = _make_diagnostic("not_installed", e)  # pragma: no mutate
        return
    except ImportError as e:
        # DLL/原生依赖问题与普通导入错误分开，文案与处置完全不同
        if "DLL load failed" in str(e):
            _XTQUANT_IMPORT_DIAGNOSTIC = _make_diagnostic("dll_load_failed", e)  # pragma: no mutate
        else:
            _XTQUANT_IMPORT_DIAGNOSTIC = _make_diagnostic("import_error", e)  # pragma: no mutate
        return
    except Exception as e:
        _XTQUANT_IMPORT_DIAGNOSTIC = _make_diagnostic("other_error", e)  # pragma: no mutate
        return

    _XTQUANT_IMPORT_DIAGNOSTIC = _make_diagnostic("ok", None)  # pragma: no mutate
    _XTQUANT_AVAILABLE = True  # pragma: no mutate

    if data_only or not is_windows():
        return

    try:
        from xtquant import xttrader as _xtt
        from xtquant.xttrader import XtQuantTrader

        _XTTRADER_AVAILABLE = True  # pragma: no mutate
    except ImportError:
        logger.debug("xttrader 导入失败按仅行情可用继续: %r", _XTTRADER_AVAILABLE, exc_info=True)
        pass


_check_xtquant()


def xtquant_available() -> bool:
    return _XTQUANT_AVAILABLE


def xtdata_available() -> bool:
    return _XTDATA_AVAILABLE


def xttrader_available() -> bool:
    return _XTTRADER_AVAILABLE


def xtquant_import_diagnostic() -> dict:
    """返回 xtquant 导入探测诊断（副本）。

    键：``category``（ok/not_installed/dll_load_failed/import_error/other_error）、
    ``error_repr``（异常 repr，成功为空串）、``executable``（sys.executable）、
    ``prefix``（sys.prefix）。探测尚未执行时返回空 dict 副本。
    """
    return dict(_XTQUANT_IMPORT_DIAGNOSTIC)


def ensure_xtdata_ini() -> None:
    """确保 venv 的 ``xtquant/xtdata.ini`` 存在（venv 重建会丢失此连接配置）。

    实现已迁至 :mod:`my_trader_pkg.common.xtdata_env`（中性模块，研究域可直取）；
    此处保留同名再导出，既有调用点与 monkeypatch 面不变，探测开关按本包口径传入。
    """
    from my_trader_pkg.common.xtdata_env import ensure_xtdata_ini as _impl

    _impl(xtdata_available=_XTDATA_AVAILABLE)


# C-T3-11(2) (2026-09-06): ``xt_stock_code_to_nt_iid_str``（stock_code → ".XTQUANT" 形
# iid, 兼容/测试辅助）生产零调用, 已迁测试层 ``tests/helpers.py`` 并自本模块退役
# （恢复点 = git 历史）。生产全链一律走下方 ``xt_stock_code_to_nt_exchange_iid``
# （保留 .SH/.SZ/.BJ）; 勿再在本模块提供 ``.XTQUANT`` 归一的第二实现。
# 注意: ``code_resolver.resolve_xt_code`` 的 ``.XTQUANT`` **输入路由**（order_request_builder
# / pool_universe_provider / momentum_confirm / pool_chain 以 f"{x}.XTQUANT" 作路由标记）
# 是活接口, 与本退役互不影响。


def xt_stock_code_to_nt_exchange_iid(stock_code: str) -> str:
    """xtquant 柜台 stock_code (``"600000.SH"``) → NT 交易所 venue 形 instrument_id
    字符串 (``"600000.SH"``).

    本函数**保留原始交易所 venue** (.SH/.SZ/.BJ) 而非归一为 .XTQUANT（.XTQUANT 形
    join 键的测试层 helper 见 ``tests/helpers.py::xt_stock_code_to_nt_iid_str``）。
    用于行情 tick 路径:
    1) ``_register_a_share_instruments`` 已注册 SZ/SH/BJ venue instrument 进 cache
    2) NT DataEngine bar 聚合器使用 bar_type.instrument_id.venue 决定 msgbus topic,
       若 QuoteTick 用 .XTQUANT, bar_type 也须 .XTQUANT——但 huaxin 已验证交易所
       venue 路径可正常产出 bar, 保持一致性避免未知 venue 兼容问题
    """
    if not stock_code or not isinstance(stock_code, str):
        return ""
    symbol = stock_code.rsplit(".", 1)[0]
    suffix = stock_code.rsplit(".", 1)[-1] if "." in stock_code else ""
    if not symbol:
        return ""
    if not symbol.isascii() or len(symbol) != 6 or not symbol.isdigit():
        return ""
    if suffix not in ("SH", "SZ", "BJ"):
        return ""  # 未知 venue fail-closed
    return f"{symbol}.{suffix}"


# ── QuoteTick 回调链已退役 (C-T3-10, 2026-09-06) ─────────────────────────
# 原设施(注册表 register_quote_tick_callback + _dispatch_quote_to_callbacks
# + 异常计数节流告警, 2026-08-08 F3 终审形态)生产注册方为零 —— 仅测试注册,
# 行情热路径每 tick 空转一次 dict 查找。K 线聚合已由 market/kline_aggregator
# 权威化, 策略自研 bar 聚合器场景未落地。若未来需要策略级 tick 回调,
# 恢复点 = git 历史(F3 牙齿测试随之恢复)。
