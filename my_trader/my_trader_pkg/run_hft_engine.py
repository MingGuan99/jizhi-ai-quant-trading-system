"""HFT Engine 主入口。

行情接收 + HFT 策略 + 执行/风控 + web 监控 IPC + strategy worker 通道都挂在这个进程里，
中低频策略走 run_strategy_worker.py 单独一个进程。

常用环境变量:
  MT_LIVE_TRADING_ALLOW=1   真实下单开关
  MT_HFT_STRATEGIES         逗号分隔策略名, 如 level2_imbalance,grid_trading
  MT_IPC_STRATEGY_SOCKET        strategy IPC socket 路径(默认 $XDG_RUNTIME_DIR/hx_strategy.sock)
  MT_ENGINE_FAKE_QUOTES=1          合成行情(等价于 --fake-quotes)
  HUAXIN_*_FRONT / HUAXIN_ACCOUNT / HUAXIN_PASSWORD  柜台凭证

"""

from __future__ import annotations

import asyncio
import atexit
import json
import logging
import logging.handlers
import os
import signal
import sys
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable

from my_trader_pkg.common.numa_bind import apply_numa_binding
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn

# 保证脚本直接 python run_hft_engine.py 也能 import 到同目录模块
_CUR = Path(__file__).resolve().parent
_ROOT = _CUR.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from my_trader_pkg.common.nt_compat import node_client_registry
from my_trader_pkg.env_utils import (
    DEFAULT_XTQUANT_ACCOUNT_ID,
    ensure_nautilus_trader_health,
    ensure_xtquant_package,
    env_bool,
    env_enabled,
    env_float,
    env_int,
    env_str,
    env_str_raw,
    env_truthy_strict_one,
    warn_legacy_hx_env_keys,
    xtquant_trader_enabled,
)


def _win32_sigbreak_handler(*_args: Any) -> None:
    """CTRL_BREAK 信号处理（Windows 专属）。

    ENG-004（2026-08-16）：launcher 的 `_kill_all` 在 Windows 上向引擎子进程
    发 CTRL_BREAK_EVENT（CREATE_NEW_PROCESS_GROUP 后跨进程组可发），Python 把
    它转成 SIGBREAK。默认处理是进程直接终止（等效硬杀，跳过优雅关停链）；
    注册本 handler 转成 KeyboardInterrupt，复用 asyncio.run 的取消语义走
    `_run` 的 finally 优雅关停（策略终态快照 / IPC servers / 审计尾部写入）。
    """
    raise KeyboardInterrupt


def register_win32_shutdown_signals() -> None:
    """注册 Windows 优雅停机信号（ENG-004）；非 win32 无操作。"""
    if sys.platform == "win32":
        with contextlib.suppress(AttributeError, ValueError, OSError):
            signal.signal(signal.SIGBREAK, _win32_sigbreak_handler)


# Windows 控制台是 GBK, 打中文日志会 UnicodeEncodeError, 然后被 NT 的
# graceful_shutdown_on_exception 当成致命错误把引擎关了(踩过一次), 这里强制 UTF-8
try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[union-attr]
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[union-attr]
except (AttributeError, OSError):
    logging.getLogger(__name__).debug("stdio 重配置 UTF-8 失败, 沿用当前编码继续", exc_info=True)
    pass

# Linux 上有 uvloop 就用, 没有拉倒
if sys.platform.startswith("linux"):
    try:
        import uvloop

        asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())
    except ImportError:
        logging.getLogger(__name__).debug("uvloop 不可用, 沿用默认事件循环策略", exc_info=True)
        pass


# L14 收敛 (NT_REUSE_REDUNDANCY_AUDIT_2026-06-26): 委托 logging_setup.ensure_basic_logging,
# 与 6 个进程入口统一格式 (含 %(msecs)03d + %H:%M:%S). import 失败回退等价 basicConfig.
# AUD-E2507 (2026-08-26): 日志初始化只许在 main() 内 —— 模块级调用会在 import 期
# dictConfig 重置 root.handlers, 顶掉宿主(pytest caplog 等)已挂的 handler, 使同进程
# 首个 import 本模块的测试丢失后续 warning 断言。钉子:
# tests/audit_regression/test_entry_logging_side_effect_20260826.py
def _init_logging() -> None:
    try:
        from my_trader_pkg.common.logging_setup import ensure_basic_logging

        ensure_basic_logging()
    except Exception:  # pragma: no cover - 防御性回退, logging_setup 为核心模块极少失败
        ensure_basic_logging()

    try:
        from my_trader_pkg.common.logging_setup import setup_logging as _setup_async_logging

        _setup_async_logging()
    except Exception:
        print(
            "[hft.engine] WARNING: logging_setup 初始化失败，回退到默认日志配置",
            file=sys.stderr,
        )


logger = logging.getLogger("hx.hft.engine")


import contextlib

import my_trader_pkg.common.metrics_server as metrics_server
import my_trader_pkg.engine.engine_config as engine_config
from my_trader_pkg.common.cpu_executor import init_cpu_executor, shutdown_cpu_executor
from my_trader_pkg.common.error_reporting import init_sentry
from my_trader_pkg.engine.engine_config import (
    live_trading_allowed,
    load_env_file,
    parse_args,
)
from my_trader_pkg.engine.node_builder import (
    _bigqmt_backend_selected,
    _xtquant_only_mode,
    build_data_clients_config,
    build_exec_clients_config,
    build_risk_engine_config,
    resolve_accounts_for_node,
)
from my_trader_pkg.engine.signal_handler import remove_pid_file, write_pid_file
from my_trader_pkg.ipc.strategy_client import default_strategy_socket_path
from my_trader_pkg.ipc.strategy_server import StrategyIPCServer
from my_trader_pkg.market.market_data_view import get_market_data_view
from my_trader_pkg.strategy_support.strategy_bridge_actor import StrategyBridgeActor


def _nt_model_ids() -> Any:
    """返回承载 NT 标识符类型的模块（rc7 扁平导出 / 1.231 子模块）。

    rc7 把 ``nautilus_trader.model.identifiers``（以及 ``currencies`` /
    ``instruments`` / ``objects``）并入 ``nautilus_trader.model`` 扁平导出，
    旧子模块路径已删除；1.231 只有子模块路径。入口里 9 处惰性
    ``from nautilus_trader.model.identifiers import ClientId`` 与 ``_run`` 开头的
    运行时探测在 rc7 上会抛 ImportError（后者直接 ``RuntimeError:
    nautilus_trader 不可用`` 拒启），故统一经本函数解析。
    """

    from nautilus_trader import model as _nt_model

    if hasattr(_nt_model, "ClientId"):
        return _nt_model
    from importlib import import_module

    return import_module("nautilus_trader.model.identifiers")


def _inject_ctp_margin_guard(node: Any) -> Any:
    """给 CTP exec client 挂开仓保证金守卫。

    CTP client 没继承 ExecutionClientMixin, 进不了 wire_multi_account_guards
    的统一注入循环, 只能在这单独挂一次。没开 CTP 或找不到 client 就跳过,
    别影响纯 A 股节点启动。返回 guard 或 None。
    """
    if not env_bool("CTP_TRADER_ENABLED"):
        return None
    from my_trader_pkg.engine.engine_assembly import _wire_ctp_margin_guard

    ClientId = _nt_model_ids().ClientId

    ctp_ec = node_client_registry(node).get(ClientId("CTP"))
    if ctp_ec is None:
        logger.warning(
            "CTP_TRADER_ENABLED=1 但 node.build() 后找不到 CTP exec client；"
            "CtpMarginGuard 跳过（期货开仓保证金校验未生效）"
        )
        return None
    # 资金不变式 G3b(2026-09-17 审计 / 裁决建议书 §2.1):本路径已确认 client 是
    # ClientId("CTP"),故注入期一律 strict —— 拿不到 set_margin_guard 接口时
    # fail-fast 拒启动,而不是静默 return None 让保证金门槛整场缺席。与 DLG/EPG
    # 注入失败同待遇。_assert_ctp_client_present_if_enabled 只兜底「client 不在场」,
    # 兜不住「在场但无注入接口」这个更隐蔽的缺口,故在此就地收紧。
    return _wire_ctp_margin_guard(ctp_ec, str(getattr(ctp_ec, "account_id", "CTP")), strict=True)


def _inject_ctp_daily_loss_guard(
    node: Any,
    *,
    emergency_stop_cb: Any = None,
    alert_cb: Any = None,
) -> Any:
    """给 CTP exec client 挂日内亏损硬止损(DailyLossGuard)。

    同样是因为 CTP 不进 exec_clients_by_account 循环所以单独搞。
    account_id 用 CTP client 自己的 NT AccountId, 和华鑫账户天然隔离;
    构造失败直接抛 —— 资金守卫宁可不启动也不能带病跑。
    """
    if not env_bool("CTP_TRADER_ENABLED"):
        return None
    from my_trader_pkg.risk.daily_loss_guard import DailyLossGuard

    ClientId = _nt_model_ids().ClientId

    ctp_ec = node_client_registry(node).get(ClientId("CTP"))
    if ctp_ec is None:
        logger.warning(
            "CTP_TRADER_ENABLED=1 但 node.build() 后找不到 CTP exec client；"
            "DailyLossGuard 跳过（期货日内亏损硬止损未生效）"
        )
        return None
    if not hasattr(ctp_ec, "set_daily_loss_guard"):
        logger.warning("CTP exec client 无 set_daily_loss_guard 接口；DailyLossGuard 跳过")
        return None

    # account_id 为空或撞上占位值 "default" 的话, CTP 和华鑫会共写 daily_pnl
    # 同一行, 这里直接拒绝启动
    ctp_account_id = str(getattr(ctp_ec, "account_id", "") or "").strip()
    if not ctp_account_id or ctp_account_id == "default":
        raise RuntimeError(
            f"P1H-017: CTP exec client account_id 非法 ({ctp_account_id!r}):拒绝注入 DailyLossGuard "
            "以免与单账户 HX 共写 daily_pnl 行。请检查 CTP_USER_ID。"
        )

    dlg = DailyLossGuard(
        account_id=ctp_account_id,
        emergency_stop_cb=emergency_stop_cb,
        alert_cb=alert_cb,
    )
    ctp_ec.set_daily_loss_guard(dlg)
    logger.info(
        "CtpExecutionClient 已注入独立 DailyLossGuard（account_id=%s,期货日内亏损硬止损生效;"
        "账本经 _connect 自注入;紧急停机=%s 告警=%s）",
        ctp_account_id,
        emergency_stop_cb is not None,
        alert_cb is not None,
    )
    return dlg


def _inject_ctp_engine_position_guard(node: Any) -> Any:
    """给 CTP exec client 挂单标的持仓上限守卫, 顺带把 NT portfolio 连到 guard
    (纯 CTP 节点时主装配路径可能没做这一步)。"""
    if not env_bool("CTP_TRADER_ENABLED"):
        return None
    ClientId = _nt_model_ids().ClientId

    ctp_ec = node_client_registry(node).get(ClientId("CTP"))
    if ctp_ec is None:
        logger.warning(
            "CTP_TRADER_ENABLED=1 但 node.build() 后找不到 CTP exec client；"
            "EnginePositionGuard 跳过（期货单标的持仓上限未生效）"
        )
        return None
    if not hasattr(ctp_ec, "set_engine_position_guard"):
        logger.warning(
            "CTP exec client 无 set_engine_position_guard，跳过 EnginePositionGuard 注入"
        )
        return None
    try:
        from my_trader_pkg.risk.engine_position_guard import get_engine_position_guard

        epg = get_engine_position_guard()
        # set_nt_portfolio_ref 会同时连 guard 实例和全局 PortfolioAccess
        epg.set_nt_portfolio_ref(lambda: node.trader._portfolio, cache_ref=lambda: node.cache)
        ctp_ec.set_engine_position_guard(epg)
    except Exception as epg_err:
        logger.critical(
            "EnginePositionGuard 注入 CTP exec client 失败，拒绝继续启动以避免单标的"
            "持仓上限对期货整场静默缺席: %s",
            epg_err,
        )
        raise RuntimeError(
            f"EnginePositionGuard 注入 CTP 失败；引擎拒绝启动以避免期货单标的持仓上限"
            f"缺席。原始错误: {epg_err}"
        ) from epg_err
    logger.info("EnginePositionGuard 已注入 CTP exec client（期货单标的持仓上限生效）")
    return epg


def _inject_ctp_position_publisher(node: Any, bridge: Any) -> bool:
    """把 web 持仓发布回调塞给 CTP exec client。

    期货持仓在 web 上按账本驱动展示(逐 side + 今/昨仓), NT 原生 PositionEvent
    对 CTP 账户是抑制掉的, 所以账本这条路需要一个发布出口。这只是展示层,
    注入失败跳过就行, 不碰风控也不拦启动。
    """
    if bridge is None or not env_bool("CTP_TRADER_ENABLED"):
        return False
    ClientId = _nt_model_ids().ClientId

    ctp_ec = node_client_registry(node).get(ClientId("CTP"))
    if ctp_ec is None or not hasattr(ctp_ec, "set_position_publisher"):
        logger.warning(
            "CTP web 持仓发布回调跳过（找不到 CTP exec client 或无 set_position_publisher）；"
            "web 期货持仓展示降级（不影响风控）"
        )
        return False
    try:
        ctp_ec.set_position_publisher(bridge.publish_position_update)
    except Exception:
        logger.exception("CTP web 持仓发布回调注入失败（非致命，web 期货持仓展示降级）")
        return False
    logger.info("CTP web 持仓发布回调已注入（账本驱动逐 side 持仓 → web）")
    return True


def _build_cross_cut_clients(node: Any, exec_clients_by_account: dict[str, Any]) -> dict[str, Any]:
    """exec_clients_by_account 只有华鑫 + XTQUANT, 而紧急停机这类横切逻辑
    必须罩住所有真实通道, 所以这里拼一个带 CTP 的超集 dict 出来。"""
    out: dict[str, Any] = dict(exec_clients_by_account)
    if not env_bool("CTP_TRADER_ENABLED"):
        return out
    ClientId = _nt_model_ids().ClientId

    ctp_ec = node_client_registry(node).get(ClientId("CTP"))
    if ctp_ec is None:
        logger.warning(
            "CTP_TRADER_ENABLED=1 但 node.build() 后找不到 CTP exec client；"
            "紧急停机将不覆盖 CTP 期货挂单"
        )
        return out
    # ENG-003（2026-08-16）：CTP account_id 与既有 exec 账户撞名时 fail-closed
    # 拒启 —— 与 _register_xtquant_exec_for_guards / _register_paper_exec_for_guards
    # 同口径。静默覆盖会使被覆盖账户在紧急停机时撤不掉挂单。
    ctp_account_id = str(getattr(ctp_ec, "account_id", "CTP"))
    if ctp_account_id in exec_clients_by_account:
        raise RuntimeError(
            f"CTP 账户 id {ctp_account_id!r} 与已有 exec 账户 id 撞名，"
            "拒绝启动以免横切超集 dict 静默覆盖该账户（紧急停机将撤不掉其挂单）；"
            "请错开 CTP_USER_ID 或调整已有账户 id 命名"
        )
    out[ctp_account_id] = ctp_ec
    logger.info("CTP exec client 已纳入横切消费方超集（紧急停机 cancel_all）")
    return out


def live_exec_factory_allowed(*, paper: bool, paper_real: bool) -> bool:
    """paper/paper-real 不得注册真实通道 exec 工厂 (P0-1: 防仿真驱动真单)."""
    return not (paper or paper_real)


# ──────────────────────────────────────────────────────────────────
# MC 五户跨日恢复 · 装配接线（N4，2026-09-29）
# ──────────────────────────────────────────────────────────────────
#
# 要解决的问题：MC 五户（``--paper-real``，launcher 注入 ``MT_INTEL_MC_*``）进程重启后
# NT Sandbox 状态清零，策略按 json 账本判定「账本有货、组合无货」→ 走纯账本虚拟
# 卖出，次日 09:35 卖不出真单。装配侧要把三件事接上（账本→快照的映射层已在
# ``intel.momentum_confirm.restore``，本段只做装配消费）：
#   ① 逐 venue 期初现金覆写（值 = 账本现金 + 持仓成本，N3 口径）；
#   ② exec 工厂换成快照绑定工厂（启动对账上报账本持仓）；
#   ③ exec engine 打开 ``generate_missing_orders``（合成本所对账单的唯一合法通道）。
#
# **唯一闸 = ``MT_STRATEGY_MC_ACCOUNTS_DIR`` 非空**：主引擎 / ebb 泳道 / 研究脚本都没有这个
# 键，故本段对它们**零行为变化**（非激活态三处装配产物逐字段等于现状，钉子测试
# ``tests/test_momentum_confirm_restore_wiring_20260929.py``）。逃生口 ``MC_RESTORE``
# 与 paper 泳道的 ``PAPER_RESTORE`` 是两个互不干涉的键（各自独立判定）。

#: MC 跨日恢复终态（**单一状态字段**，仅恢复态会被赋值；未激活恒为空串）。
#: 取值复用 ``paper_restore`` 既有状态词表（``STATUS_READY`` = 启动对账把快照持仓
#: 全部落回 cache；``STATUS_UNAVAILABLE`` = 未完整、降级留痕），**不新建第二套
#: continuity 词表** —— MC 的缺口/连续性判定在策略侧（账本 gap 文件 +
#: ``_virtual_sell_pending``），引擎侧再建一套并行枚举只会两处打架。
_MC_RESTORE_STATUS: str = ""

#: MC **非恢复态**的空装配决策（非沙箱泳道 / 非 MC 泳道 / 各项降级用）——
#: 三处产物全为「现状值」，见 :func:`resolve_mc_restore_assembly`。
_MC_INACTIVE_ASSEMBLY: dict[str, Any] = {
    "use_restore": False,
    "snapshot": None,
    "exec_clients": None,
    "exec_engine": None,
    "exec_factory": None,
}


def mc_restore_status() -> str:
    """MC 跨日恢复终态读面（未激活 = 空串；见 :data:`_MC_RESTORE_STATUS`）。"""
    return _MC_RESTORE_STATUS


def _mc_accounts_dir() -> str:
    """取 MC 恢复的唯一闸键 ``MT_STRATEGY_MC_ACCOUNTS_DIR``（launcher.py:361 注入）。

    与策略侧 ``accounts_dir`` 同源同键（``strategies/__init__.py:574``），禁在引擎
    侧另推目录（两处推导必然分叉，快照读错目录 = 恢复全废且静默）。
    """
    return env_str("MT_STRATEGY_MC_ACCOUNTS_DIR", "").strip()


def build_mc_restore_snapshot_from_env() -> Any | None:
    """读 MC 专属 env 建恢复快照；非 MC 泳道（无 ``MT_STRATEGY_MC_ACCOUNTS_DIR``）→ ``None``。

    闸判在**最前面**：主引擎 / ebb 泳道 / 研究脚本都没有 ``MT_STRATEGY_MC_ACCOUNTS_DIR``，
    先判闸再读其它键，保证「非 MC 泳道零行为变化」不依赖后续任一读取的成败。

    身份三键与 ``strategies/__init__.py:571-589`` 构造成策略 Config 时读的是同一批
    （launcher.py:351-398 注入）：系列号（仅留痕）、账户标识、**初始**资金。
    ``MT_STRATEGY_MC_ACCOUNT_TAG`` 缺失时回落 ``nt_sim_accounts.mc_account_id(k)``（账户命名
    权威唯一家，禁在此另写 ``SIM-MC-%03d``）；``MT_STRATEGY_MC_INITIAL_CASH`` 缺失时回落
    ``PAPER_SIM_INITIAL_CASH`` —— 与策略 ``derive_cash`` 的起点**同源**，否则恢复侧
    现金与策略侧可用现金长期分叉。

    本函数只读账本、不写盘；一切**可判定**的降级都在快照 ``status`` 里表达
    （EMPTY / UNAVAILABLE），由 :func:`plan_mc_restore_wiring` 统一翻译成装配决策。
    账本读取本身的**意外**异常（磁盘/编码/权限）刻意**向上抛**，由调用方
    :func:`resolve_mc_restore_assembly` 兜底成非恢复态 —— 「恢复是增益功能，绝不
    拖死启动」（与 paper 泳道 ``run_paper_portfolio.py:2726-2738`` 同款纪律：那里的
    P1-1 教训是缺兜底分支会让 runner 直接死掉）；兜底写在调用方还让本函数保持
    「纯读取、单一职责」，便于单独测读账本的所有分支。
    """
    accounts_dir = _mc_accounts_dir()
    if not accounts_dir:
        # 主引擎 / ebb / 研究脚本的唯一入口：到此为止，零副作用、零日志。
        return None
    from my_trader_pkg.common.paper_account import PAPER_SIM_INITIAL_CASH
    from my_trader_pkg.intel.momentum_confirm.restore import build_mc_restore_snapshot

    k = env_int("MT_STRATEGY_MC_SERIES", 1)
    account_id = env_str("MT_STRATEGY_MC_ACCOUNT_TAG", "").strip()
    if not account_id:
        from my_trader_pkg.intel.nt_sim_accounts import mc_account_id

        account_id = mc_account_id(k)
    return build_mc_restore_snapshot(
        Path(accounts_dir),
        k=k,
        account_id=account_id,
        initial_cash=env_float("MT_STRATEGY_MC_INITIAL_CASH", PAPER_SIM_INITIAL_CASH),
    )


def resolve_mc_restore_assembly(instruments: list[str]) -> dict[str, Any]:
    """MC 跨日恢复装配决策（读 env + 纯计算，可脱 NT 环境测）。

    与 paper 泳道 ``run_paper_portfolio.resolve_restore_assembly`` 同形，但**一次给全
    三处装配产物**（含工厂），便于「非激活态逐字段等于现状」在单一调用点上被钉住：

    - ``use_restore``：是否恢复态（唯一判定在 ``restore.plan_mc_restore_wiring``）；
    - ``snapshot``：恢复快照（非激活 = ``None``）；
    - ``exec_clients``：Sandbox exec 配置。**非激活态逐字段等于**
      ``build_sandbox_exec_clients_config(instruments)``（``venue_starting_balances=None``
      ⇒ 各 venue 走 ``MT_PAPER_INITIAL_CASH`` 原默认，与恢复功能上线前一致）；
    - ``exec_engine``：exec engine 配置。**非激活态 = ``None``** ——
      ``build_trading_node_config`` 的缺省就是实盘配置（``generate_missing_orders=False``），
      即零变动；
    - ``exec_factory``：**非激活态 = NT 原生 ``SandboxExecutionClientFactory``**；
      恢复态 = 快照绑定派生类（类名仍是 NT 原名，NT ``live/node_builder.py:246``
      按类名精确匹配才注入 ``portfolio``）。

    为什么两分支都不传 ``initial_cash``：恢复态的逐 venue 覆写值（N3 = 账本现金 +
    持仓成本）覆盖全部三所（``RESTORE_VENUES``），未覆写的 venue 根本不在
    ``_a_share_venues_of(instruments)`` 里；而非激活态一旦显式传参就等于**改变现状**
    （现状走 env 缺省）。故两条分支在这一点上完全同形，差异只剩
    ``venue_starting_balances`` 与 ``exec_engine`` 两处。

    逃生口判定放在建快照之前：``MC_RESTORE=0`` 时连账本都不读（省 IO，且避免在
    「已显式关闭恢复」时还打一堆快照降级告警）。账本读取的**意外**异常在此兜底成
    非恢复态 —— 恢复是增益功能，绝不拖死启动链；兜底放在调用方，也让
    ``build_mc_restore_snapshot_from_env`` 保持「纯读取」的单一职责（各分支可单独测）。
    """
    from my_trader_pkg.engine.node_builder import build_sandbox_exec_clients_config
    from my_trader_pkg.intel.momentum_confirm.restore import (
        plan_mc_restore_wiring,
        restore_enabled,
    )
    from my_trader_pkg.sim.restorable_sandbox import select_restore_factory

    snapshot: Any = None
    if restore_enabled():
        try:
            snapshot = build_mc_restore_snapshot_from_env()
        except Exception as e:  # 恢复是增益功能, 绝不拖死启动（BLE001 已全局 ignore）
            logger.error(
                "MC 跨日恢复快照构建异常 (%s: %s): 本轮按现状空启动",
                type(e).__name__,
                e,
            )
    wiring = plan_mc_restore_wiring(snapshot)
    # MC 跨日恢复：rc7 单源优先——装配由 #9820（SPEC §8.4 RESTORE_* 报告客户端 +
    # 逐 venue 账户/全 venue 入金/免佣）接管；#9816 早期「rc7 显式 fail-closed」
    # 已删除，禁止同一语义双实现。
    exec_engine: Any = None
    if wiring["generate_missing_orders"]:
        from my_trader_pkg.engine.engine_assembly import build_restore_exec_engine_config

        exec_engine = build_restore_exec_engine_config()
    return {
        "use_restore": bool(wiring["use_restore"]),
        "snapshot": snapshot,
        "exec_clients": build_sandbox_exec_clients_config(
            instruments,
            venue_starting_balances=wiring["venue_starting_balances"],
            # E2E F1/F2/F3（与 paper 同口径）：逐 venue 账户配对；恢复态快照全部 venue
            # 都要 Sandbox 账户入金；启动对账合成单免佣。
            extra_venues=(
                tuple(sorted(str(v) for v in snapshot.venue_cash_cny))
                if wiring["use_restore"] and snapshot is not None
                else None
            ),
            fee_bps=0.0 if wiring["use_restore"] and snapshot is not None else None,
        ),
        "exec_engine": exec_engine,
        # 工厂按**装配决策**而非 raw 快照选：逃生口关 / 非 READY 时必须落回 NT 原生
        # 工厂，否则「非激活态逐字段等于现状」不成立（原生工厂无 _restore_bound 标记，
        # 是这条等价关系最直观的判据）。
        "exec_factory": select_restore_factory(snapshot if wiring["use_restore"] else None),
    }


async def await_mc_restore_reconciliation(
    node: Any, snapshot: Any, *, timeout_sec: float = 30.0
) -> tuple[bool, str]:
    """等 MC 启动对账把账本持仓落回 cache，并把终态落到单一状态字段（+日志留痕）。

    判据与「等」的实现复用 ``sim.restorable_sandbox.await_restore_reconciliation``
    （与 paper 泳道同一份：``cache 持仓数 ≥ 快照持仓数`` ⇒ 成功；超时/不足 ⇒
    ``restore_applied_incompletely``）。

    MC 侧刻意**轻量**：不新建第二套 continuity 词表、不写新文件 —— 终态只写模块级
    ``_MC_RESTORE_STATUS`` 一个字段（取值复用 ``paper_restore`` 状态词表），缺口与
    连续性判定仍归策略侧（账本 ``gap_*.json`` + ``_virtual_sell_pending``）。理由是
    引擎侧再建一套并行口径，只会与策略侧两处打架。

    降级是**诚实留痕**而非阻断启动：对账未完整时策略随后仍会按账本判定为缺口并走
    虚拟卖出路径，引擎把这一事实明确打出来，避免「静默半恢复」被当成恢复成功。
    """
    global _MC_RESTORE_STATUS
    from my_trader_pkg.paper_restore import STATUS_READY, STATUS_UNAVAILABLE
    from my_trader_pkg.sim.restorable_sandbox import await_restore_reconciliation

    want = len(getattr(snapshot, "positions", []) or [])
    ok, why = await await_restore_reconciliation(node, snapshot, timeout_sec=timeout_sec)
    if ok:
        _MC_RESTORE_STATUS = STATUS_READY
        logger.info(
            "MC 跨日恢复完成: %d 只账本持仓由启动对账落回 cache (status=%s)",
            want,
            _MC_RESTORE_STATUS,
        )
    else:
        _MC_RESTORE_STATUS = STATUS_UNAVAILABLE
        # 刻意与 paper 泳道同词（restore_applied_incompletely），便于跨泳道 grep；
        # 追加对账未落地的标的清单，区分「NT 对账没跑成」与「标的当日不在宇宙」
        # （后者 NT 按 instrument not found 静默跳过，见 live/execution_engine.py:2472）。
        codes = [
            str(getattr(p, "instrument_id", "") or "")
            for p in (getattr(snapshot, "positions", []) or [])
        ]
        logger.error(
            "MC 跨日恢复未完整: cache 持仓 < 快照 %d 只 (reason=%s, status=%s); "
            "待恢复标的=%s —— 账本有货而组合无货的标的仍会走策略侧虚拟卖出路径",
            want,
            why,
            _MC_RESTORE_STATUS,
            codes[:8],
        )
    return ok, why


def _register_ctp_factories(
    node: Any, *, fake_quotes: bool, paper: bool = False, paper_real: bool = False
) -> None:
    """注册 CTP 期货行情/交易工厂。

    CTP 是 env 门控的旁路通道, 不走 edition enabled_channels, 所以在 edition
    正常路径里手动补注册。edition 加载失败的 fallback 分支只给 PAPER, 不会调到这。
    注意 NT 的 add_*_client_factory 同名注册两次会抛, 目前只有这一个调用点所以没事。
    paper/paper-real 只允许行情工厂, 禁止注册 CTP exec (宿主 .env 常带
    CTP_TRADER_ENABLED=1, 注册后 _assert 会因 config 无 CTP 键而拒启)。
    """
    from my_trader_pkg.engine.node_builder import _ctp_factories_importable

    if not _ctp_factories_importable():
        if env_bool("CTP_DATA_ENABLED") or env_bool("CTP_TRADER_ENABLED"):
            logger.warning("CTP_* 已启用但 adapters.ctp 不可导入（发行包已裁），跳过 CTP 工厂注册")
        return
    if env_bool("CTP_DATA_ENABLED") and not fake_quotes:
        from my_trader_pkg.adapters.ctp.factories import CtpLiveDataClientFactory

        node.add_data_client_factory("CTP", CtpLiveDataClientFactory)
        logger.info("CTP 行情工厂已注册 (CTP_DATA_ENABLED=1)")
    if env_bool("CTP_TRADER_ENABLED") and live_exec_factory_allowed(
        paper=paper, paper_real=paper_real
    ):
        from my_trader_pkg.adapters.ctp.factories import CtpLiveExecClientFactory

        node.add_exec_client_factory("CTP", CtpLiveExecClientFactory)
        logger.info("CTP 交易工厂已注册 (CTP_TRADER_ENABLED=1)")


def _assert_ctp_client_present_if_enabled(
    node: Any, *, paper: bool = False, paper_real: bool = False
) -> None:
    """兜底检查: 声明了 CTP_TRADER_ENABLED=1 但 build 完却没有 CTP client, 直接抛。

    放在几个 _inject_ctp_* 之后统一把关。openctp 依赖缺失不在这查
    (那种会推迟到 _connect 阶段自己暴露, 同样是 fail-closed)。
    paper/paper-real 跳过: 仿真路径故意不装配真实 CTP exec。
    """
    if not live_exec_factory_allowed(paper=paper, paper_real=paper_real):
        return
    if not env_bool("CTP_TRADER_ENABLED"):
        return
    from my_trader_pkg.engine.node_builder import _ctp_factories_importable

    if not _ctp_factories_importable():
        logger.warning("CTP_TRADER_ENABLED=1 但 adapters.ctp 不可导入（发行包已裁），跳过在场断言")
        return
    ClientId = _nt_model_ids().ClientId

    if node_client_registry(node).get(ClientId("CTP")) is None:
        raise RuntimeError(
            "CTP_TRADER_ENABLED=1 但 node.build() 后客户端注册表无 CTP exec client。"
            "通常是 CTP 交易工厂未注册(检查 _register_ctp_factories 是否在当前启动路径"
            "被调用)或工厂构造失败被 NT 跳过。期货下单与三道核心风控(保证金/日亏/"
            "单标的上限)将全部缺席,拒绝带病启动。"
        )


def _record_startup_manifest() -> None:
    """把启动元数据落盘（R8-C-1 部署 commit + 策略指纹 / R8-C-5 生效口径快照）。

    策略 id 取 ``MT_HFT_STRATEGIES`` 的**装配点名清单**（与 ``_build_hft_strategy_configs``
    同源），不去猜策略实例的属性形态。本函数是**旁路留痕**：任何异常只告警、
    绝不阻断引擎启动（真金系统的启动可用性优先于留痕完整性）。
    """
    try:
        from my_trader_pkg.strategy_support.startup_manifest import record_startup_manifest

        raw = env_str("MT_HFT_STRATEGIES", "")
        strategy_ids = [
            name.strip()
            for name in raw.split(",")
            if name.strip() and name.strip().lower() != "none"
        ]
        record_startup_manifest(strategy_ids)
    except Exception as exc:  # 留痕旁路: 任何异常都不得影响引擎启动
        logger.warning("启动元数据留痕调用失败（不影响启动）: %r", exc)


def _build_hft_strategy_configs(instruments: list[str]) -> list[Any]:
    """按 MT_HFT_STRATEGIES 加载高频策略实例。

    注意读的是 MT_HFT_STRATEGIES 不是 MT_ENGINE_STRATEGIES —— 后者是中低频那套,
    在 worker 进程加载, 这边读错变量会把中低频策略拖进 HFT 进程。
    """
    # ORCH-2 (2026-09-15 编排链审计): 经 env_utils 单一权威源读 env
    # (旧裸 os.environ.get 属 code_debt_env_bypass, 丢 ConfigManager 回退)。
    raw = env_str("MT_HFT_STRATEGIES", "")
    if not raw or raw.lower() == "none":
        logger.info("MT_HFT_STRATEGIES 为空，HFT 端不加载任何策略 (only BridgeActor)")
        return []

    InstrumentId = _nt_model_ids().InstrumentId

    from strategies import STRATEGY_REGISTRY
    from strategies.registry import ensure_strategy_assemblable

    if not instruments:
        raise RuntimeError(
            "MT_HFT_STRATEGIES 已设置但未提供 instrument；请在命令行追加标的（如 600000.SH）"
        )
    inst = InstrumentId.from_str(instruments[0])
    if len(instruments) > 1:
        logger.info("多标的策略: 主标的=%s, 全部标的=%s", instruments[0], instruments)

    names = [n.strip() for n in raw.split(",") if n.strip()]
    # 与 Worker F-2 同口径：同名重复配置 → fail-fast。
    # 双实例会在同一 instrument 上挂两份路由，同 tick 重复下单。
    seen: set[str] = set()
    for name in names:
        if name in seen:
            raise RuntimeError(
                f"MT_HFT_STRATEGIES 中策略 {name!r} 重复出现；"
                f"策略同名单次只能实例化一次(去重后: {', '.join(dict.fromkeys(names))})"
            )
        seen.add(name)
    out: list[Any] = []
    for name in names:
        # R8-T8 (2026-09-21): 退役/迁移中策略禁止装配 —— 此前装配入口完全不查 status,
        # RETIRED 策略照常被装起来跑真金 (registry.set_strategy_status 只改进程内存,
        # 重启即复活)。显式逃生口 MT_STRATEGY_ALLOW_RETIRED=1 放行 + ERROR 告警 + 审计,
        # 判据与持久化回放见 strategies/registry.py::ensure_strategy_assemblable。
        ensure_strategy_assemblable(name)
        factory = STRATEGY_REGISTRY.get(name)
        if factory is None:
            available = ", ".join(sorted(STRATEGY_REGISTRY.keys()))
            raise RuntimeError(f"未知策略名 {name!r}；已注册：{available}")
        produced = factory(inst, instruments, env_str)
        if produced is None:
            continue
        # 工厂大多返回单个实例, 但 intraday_scalp 开 MT_STRATEGY_SCALP_MULTI=1 时
        # 会按标的 fan-out 返回一个 list, 两种都展平收下
        produced_list = produced if isinstance(produced, (list, tuple)) else [produced]
        for p in produced_list:
            if p is None:
                continue
            # G-M-01 (2026-08-15): 进程内策略统一挂载健康/漂移监控
            # (on_bar→health 计杆 / on_signal→health+drift 喂数; fail-safe)
            from my_trader_pkg.strategy_support.strategy_health_monitor import (
                attach_strategy_monitors,
            )

            out.append(attach_strategy_monitors(p))
    logger.info("HFT 策略已加载: %s", names)
    return out


_A_SHARE_VENUES = frozenset({"SH", "SZ", "BJ"})


def _build_a_share_synthetic_instruments(
    instruments: list[str],
    *,
    paper: bool = False,
    paper_real: bool = False,
    paper_sidecar: bool = False,
) -> list[tuple[Any, Any]]:
    """构造 A 股合成 ``Equity`` 列表，返回 ``[(instrument_id, equity), ...]``。

    华鑫和 xtquant 两条 live 行情通道给 NT 的都是空 InstrumentProvider, 连上之后
    cache 里根本没有 A 股合约元数据, 策略 on_start 拿 instrument 是 None 会直接
    stop。因此在 node.build() 之后、策略启动之前, 按标准 A 股参数(CNY / tick 0.01
    / 整手数取 XT-09 口径: 主板 100 / 沪市科创 688+689 → 200)手工造一个塞进去。

    三条限制: 只补 cache 里没有的(将来真 provider 注册的真值绝不覆盖 —— 由调用方
    在写入前各自判 cache); 只管 A 股 venue SH/SZ/BJ(期货等别的 venue 各走各的
    provider); 单个标的解析失败只告警跳过, 不拦启动。

    本函数只负责**构造**（无 cache 写入、无节点依赖），落 cache 的两条路径：
    1.231 由 :func:`_register_a_share_instruments` 直插 ``Cache.add_instrument``；
    rc7 由 :func:`_register_a_share_instrument_source` 经 DataClient 的
    instrument 事件投递（rc7 ``Cache.add_instrument`` 已移除）。
    """

    # 双分支同名 import 会被 mypy 判 [no-redef]（两支都静态可见），故用
    # if TYPE_CHECKING 让类型检查只走 rc7 扁平导出分支；运行时 TYPE_CHECKING 恒为
    # False，实际执行的仍是下面 else 里原样的 try/except 兜底，行为零变化。
    if TYPE_CHECKING:  # rc7：类型扁平导出（子模块路径 nautilus_trader.model.currencies 等已移除）
        from nautilus_trader.model import Currency, Equity, InstrumentId, Price, Quantity, Symbol
    else:
        try:
            from nautilus_trader.model import (
                Currency,
                Equity,
                InstrumentId,
                Price,
                Quantity,
                Symbol,
            )
        except ImportError:  # 1.231：子模块导出
            from nautilus_trader.model.currencies import Currency
            from nautilus_trader.model.identifiers import InstrumentId, Symbol
            from nautilus_trader.model.instruments import Equity
            from nautilus_trader.model.objects import Price, Quantity

    _CNY = Currency.from_str("CNY")

    # ED-D07（2026-09-28）：合成 Equity 的整手数不再硬编码 100，复用
    # ``xt_a_share_lot_size``（XT-09 整手口径唯一权威：主板 100 / 沪市科创
    # 688+689 → 200）。此前合成口径与柜台 ``validate_a_share_buy_lot`` 分叉，
    # 科创板标的在合成 instrument 上读到 100 会把下单/风控的数量取整带偏。
    from my_trader_pkg.execution.xtquant_algo_bridge import xt_a_share_lot_size

    # paper 模式: NT Sandbox 撮合的佣金走 instrument.maker_fee/taker_fee
    # (MakerTakerFeeModel.get_commission 读这两个字段, 零费率 → commission=0
    # → web orders/journal 成本失明)。2026-08-21 接线补齐: 合成 Equity 带上
    # A 股佣金费率 (与 _sandbox_fee_bps 同源, 印花税由 journal 侧另行核算)。
    # rc7: Equity **已无** maker_fee/taker_fee 字段（费率改在 venue 层
    # ``SandboxExecutionClientConfig(fee_model=MakerTakerFeeModel(...))``，
    # 见 ``engine/node_builder.build_sandbox_exec_clients_config``），rc7 不传。

    built: list[tuple[Any, Any]] = []
    seen: set[str] = set()
    for inst_str in instruments:
        try:
            iid = InstrumentId.from_str(inst_str)
        except Exception as e:
            logger.warning("A 股 instrument 注册跳过：无法解析 %r（%s）", inst_str, e)
            continue
        if iid.venue.value not in _A_SHARE_VENUES:
            continue  # 非 A 股（期货等）由各自 provider 负责
        if str(iid) in seen:
            continue
        seen.add(str(iid))
        equity = Equity(
            instrument_id=iid,
            raw_symbol=Symbol(iid.symbol.value),
            currency=_CNY,
            price_precision=2,
            price_increment=Price.from_str("0.01"),
            lot_size=Quantity.from_int(xt_a_share_lot_size(iid.symbol.value)),
            ts_event=0,
            ts_init=0,
        )
        built.append((iid, equity))

    # 同一批标的再补一份 .XTQUANT venue 的 —— 兼容历史订阅/测试仍用
    # .XTQUANT 形 iid；方案 A 后生产主路径已是交易所 venue（.SH/.SZ/.BJ），
    # 双注册仅为防 cache miss 警告，不是「把行情归一回 XTQUANT」。
    # ENG-018（2026-08-16）：仅 xtquant 通道启用时补注册 —— 纯华鑫部署下
    # 这些 .XTQUANT 合约是死数据冗余（cache 体积/快照噪音）。
    if _bigqmt_backend_selected() or xtquant_trader_enabled() or env_bool("XTQUANT_DATA_ENABLED"):
        for iid, _equity in list(built):
            try:
                xt_iid = InstrumentId.from_str(f"{iid.symbol.value}.XTQUANT")
            except Exception:
                logger.debug("XTQUANT 双注册标的构造失败, 跳过: %r", iid, exc_info=True)
                continue
            if str(xt_iid) in seen:
                continue
            seen.add(str(xt_iid))
            built.append(
                (
                    xt_iid,
                    Equity(
                        instrument_id=xt_iid,
                        raw_symbol=Symbol(iid.symbol.value),
                        currency=_CNY,
                        price_precision=2,
                        price_increment=Price.from_str("0.01"),
                        lot_size=Quantity.from_int(xt_a_share_lot_size(iid.symbol.value)),
                        ts_event=0,
                        ts_init=0,
                    ),
                )
            )
    return built


def runtime_a_share_instrument_builder(
    *,
    paper: bool = False,
    paper_real: bool = False,
    paper_sidecar: bool = False,
) -> Callable[[str], list[Any]]:
    """运行期按需合成合约构造器（供合成合约客户端响应 ``request_instrument``）。

    只收股票代码段：合成合约恒为 2 位小数 / 人民币 / 股票整手，ETF、可转债、
    指数、B 股按此口径注册会把行情精度和下单整手带偏，一律返回空。构造口径与
    启动注册同源（:func:`_build_a_share_synthetic_instruments`）。
    """
    from my_trader_pkg.adapters.common.a_share_market_rules import is_a_share_stock

    def _build(instrument_id: str) -> list[Any]:
        if not is_a_share_stock(instrument_id):
            return []
        built = _build_a_share_synthetic_instruments(
            [instrument_id], paper=paper, paper_real=paper_real, paper_sidecar=paper_sidecar
        )
        return [equity for _iid, equity in built]

    return _build


def _register_a_share_instrument_source(
    node: Any,
    instruments: list[str],
    *,
    paper: bool = False,
    paper_real: bool = False,
    paper_sidecar: bool = False,
) -> bool:
    """rc7 路径：在 ``node.build()`` **之前**登记合成合约投递 data client。

    rc7 ``Cache.add_instrument`` 已移除，``LiveNode`` 也没有公开合约写入口；
    DataEngine 的 instrument 事件是唯一公开落 cache 路径。该事件由本函数登记的
    data client 在 ``_connect`` 时发出，节点连接阶段早于策略 ``on_start``，
    因此策略启动时 ``cache.instrument()`` 已可读（与 1.231 直插等效）。

    为什么必须在 build 之前：rc7 的 client 只能在 ``LiveNodeBuilder`` 阶段注册。

    Returns
    -------
    bool
        是否登记成功（1.231 或无可投递标的时 False）。
    """

    from my_trader_pkg.engine.live_node_compat import (
        add_synthetic_instrument_data_client,
    )

    built = _build_a_share_synthetic_instruments(
        instruments, paper=paper, paper_real=paper_real, paper_sidecar=paper_sidecar
    )
    if not built:
        return False
    # 运行期补注册只在「无华鑫执行栈」时接入：只供行情拦截（xttrader_submit Gate 1.5）
    # 只存在于 xtquant 执行出口，冻结的华鑫出口不可加等价闸。判据取 node_builder 装配
    # 华鑫栈的同一开关（XTQUANT_ONLY / BigQMT），不另立第二真相源；桌面恒设 XTQUANT_ONLY=1。
    registered = add_synthetic_instrument_data_client(
        node,
        [equity for _iid, equity in built],
        build_on_request=runtime_a_share_instrument_builder(
            paper=paper, paper_real=paper_real, paper_sidecar=paper_sidecar
        )
        if _xtquant_only_mode()
        else None,
    )
    if registered:
        logger.info(
            "rc7 合成合约投递源已登记（%d 个 A 股 instrument，含 .XTQUANT 双注册）："
            "节点 connect 期经 DataEngine instrument 事件落 cache",
            len(built),
        )
    return registered


def _register_a_share_instruments(
    node: Any,
    instruments: list[str],
    *,
    paper: bool = False,
    paper_real: bool = False,
    paper_sidecar: bool = False,
) -> int:
    """给 A 股标的往 NT cache 里补合成的 Equity instrument, 返回新注册数量。

    1.231 走 ``Cache.add_instrument`` 直插（rc7 该 API 已移除）；rc7 的等价路径见
    :func:`_register_a_share_instrument_source`（build 前登记的 data client 在
    connect 期投递 instrument 事件）。
    """
    # rc7 没有 Cache.add_instrument 写入口，合约已在 connect 期由
    # _register_a_share_instrument_source 登记的 data client 投递；
    # 此处不得直插，也不重复投递。
    logger.debug("rc7: 合成合约改由 A_SHARE_INSTR data client 在 connect 期投递，跳过 Cache 直插")
    return 0


# S3 缓解：从 _run 抽出的装配 helper（留在本入口模块，避免 engine_assembly
# 触碰 ai_tools / ipc.ai_bridge 违反 R1 AI↔HFT 隔离）。


def build_algo_quote_fn() -> Callable[[str], dict[str, Any] | None]:
    """A 股算法行情回调 —— MarketDataView rich quote（与条件单/风控取价同源）.

    取价选型（B1-xtquant Phase 2，SPEC §4.2 quote_fn）：与条件单 / 下单风控
    RiskPipeline 的 Price / LimitBoard / MarketSlippage guard 同款取价源
    （MarketDataView.get_rich_quote → 各通道 rich_quote_provider；xtquant 侧即
    xttrader_risk._provide_rich_quote 的 xtdata 快照），保证算法定价 / 涨跌停
    跳片与下单风控用的是同一份行情口径，杜绝双源漂移。返回
    ``{"last_price", upper_limit, lower_limit}``（TWAP 防打板用）。
    同时服务旧 AlgoExecutor（华鑫路径）与 xtquant NT 算法路径两个消费方。
    """
    from my_trader_pkg.market.market_data_view import get_market_data_view

    def _algo_get_quote(inst: str) -> dict[str, Any] | None:
        rich = get_market_data_view().get_rich_quote(inst)
        if rich is None:
            return None
        last = getattr(rich, "last_price", None)
        if last is None:
            return None
        try:
            result: dict[str, Any] = {"last_price": float(last)}
        except (TypeError, ValueError):
            return None
        # 涨跌停价也带上, TWAP 那边要用来防打板
        for key, attr in (("upper_limit", "upper_limit"), ("lower_limit", "lower_limit")):
            v = getattr(rich, attr, None)
            if v is not None:
                with contextlib.suppress(TypeError, ValueError):
                    result[key] = float(v)
        return result

    return _algo_get_quote


def setup_algo_executor(
    *,
    bridge: Any,
    dispatcher: Any,
) -> tuple[Any, dict[str, Any]]:
    """创建 AlgoExecutor 并接线到 CommandDispatcher，返回 (executor, submit_holder)。

    抽取自 ``run_hft_engine._run``（原 491-540 行），行为语义不变。

    两个回调
    --------
    - ``_algo_get_quote``：从 MarketDataView 取 rich quote，转成 AlgoExecutor
      要的 ``{"last_price": float}`` 形态；涨跌停价也带上（TWAP 防打板用）。
      （实现收敛至模块级 ``build_algo_quote_fn``，与 xtquant NT 算法路径共用）
    - ``_algo_submit_child``：子单提交回调。真正的下单回调经一个 holder dict
      间接持有 —— 启动早期 ``exec_client`` 还没 ``node.build()`` 出来，
      ``holder["cb"]`` 先是 ``None`` 走 fail-closed 分支返回 success=False
      （B-16 清偿 2026-09-14：旧实现返回 success=True → 算法假绿 DONE、
      UI 进度在涨、实盘一笔未发；与 algo_executor._submit_child 的
      「success 必有 coid」判据双保险）；等调用方在 node 建好后把
      ``exec_client.submit_limit_order`` 回填进 ``holder["cb"]``，切片才
      真正过风控流水线下单。dry-run 部署 cb 恒 None，算法单会如实 FAILED/
      STOPPED 而非假装完成。

    Returns
    -------
    (algo_executor, algo_submit_holder)
        ``algo_submit_holder["cb"]`` 由调用方在 exec_client 就绪后回填。
    """
    from my_trader_pkg.execution.algo_executor import AlgoExecutor

    # AlgoExecutor 的行情回调（与 xtquant NT 算法路径共用 build_algo_quote_fn）
    _algo_get_quote = build_algo_quote_fn()

    _algo_submit_holder: dict[str, Any] = {"cb": None}

    async def _algo_submit_child(
        symbol: str,
        side: str,
        quantity: int,
        price: float | None,
    ) -> dict[str, Any]:
        cb = _algo_submit_holder["cb"]
        if cb is None:
            # B-16 清偿 (2026-09-14): fail-closed —— 回调未接线时不再返回
            # success=True 假装下发（旧行为: [ALGO DRY-RUN] 打 info 后返回
            # success=True, algo_executor 计入 submitted_qty → 假绿 DONE）。
            # 现在如实返回失败, 切片按失败记账, 算法终态 STOPPED + 错误明细。
            # 回滚判据: 恢复 ``return {"success": True, "client_order_id": None}``
            # 后 test_algo_submit_child_dry_run_fails_closed 必红。
            logger.warning(
                "[ALGO DRY-RUN] 子单提交回调未接线，不下真实单: %s %s %d @ %s",
                side,
                symbol,
                quantity,
                price,
            )
            return {
                "success": False,
                "error": "算法子单提交回调未接线（dry-run 不发真实单）",
                "client_order_id": None,
            }
        try:
            result = await cb(symbol=symbol, side=side, quantity=quantity, price=price)
            return (
                result
                if isinstance(result, dict)
                else {"success": bool(result), "client_order_id": None}
            )
        except Exception as e:
            logger.warning("_algo_submit_child failed: %s", e)
            return {"success": False, "error": str(e)}

    algo_executor = AlgoExecutor(
        submit_order_cb=_algo_submit_child,
        get_quote_cb=_algo_get_quote,
        publish_event_cb=bridge.publish_algo_update,
    )
    dispatcher.set_algo_executor(algo_executor)
    return algo_executor, _algo_submit_holder


async def setup_ai_ipc_server(*, ipc_server: Any) -> Any:
    """启动 AIIPCServer 并把业务事件旁路挂到 web IPC 广播流，返回 server 或 None。

    抽取自 ``run_hft_engine._run``（原 548-631 行），行为语义不变。

    AI 进程经 ``AIIPCClient`` 把工具调用投递过来。dispatcher 必须给
    ``ApprovalGate.invoke_with_approval`` 而不是裸 ``registry.invoke``:
    读工具直通, 写/下单工具要进审批队列、web 上人工批了才真执行, 和人工 UI
    共用同一套 PreTradeRiskPipeline + MT_LIVE_TRADING_ALLOW 门控, 不给 AI 开
    绕风控的后门。

    fail-closed 门控
    ----------------
    ``MT_AI_IPC_REQUIRED=1``（或实盘 ``MT_LIVE_TRADING_ALLOW=1`` 默认）时启动
    失败直接 raise, 避免批准后无执行通道的资金断环; 开发/单测默认 WARN 降级
    返回 None。

    事件旁路
    --------
    白名单只放低频业务事件, 行情(quote/kline)一律不转: 一防灌爆, 二守 L2
    数据红线（``L2_RESTRICTED_EVENT_TYPES`` 再查一道, 与 kafka_tap 三重守一致）。

    Returns
    -------
    AIIPCServer | None
        启动失败且非 required 时为 None（AI 订阅通道降级为无事件）。
    """
    # MT_AI_IPC_REQUIRED=1 (或实盘 MT_LIVE_TRADING_ALLOW=1 默认) 时启动失败 fail-closed,
    # 避免批准后无执行通道的资金断环; 开发/单测默认 WARN 降级。
    ai_ipc_server = None
    try:
        from my_trader_pkg.ai_tools.approvals import ApprovalGate, get_approval_queue
        from my_trader_pkg.ai_tools.registry import get_tool_registry

        # env_truthy_strict_one 必须在此 import: 行 735 except 分支的局部 import
        # 会把该名字绑成函数局部作用域, try 内先读即 UnboundLocalError(F823,
        # 2026-09-14 审计修复 —— 债-20 的 CRITICAL 留痕曾反过来炸掉 AI IPC 启动)
        from my_trader_pkg.env_utils import (
            env_bool,
            env_int,
            env_str,
            env_truthy_strict_one,
        )
        from my_trader_pkg.ipc.ai_bridge import AIIPCServer

        _ai_gate = ApprovalGate(get_tool_registry(), get_approval_queue())
        # approval_gate 仅供 Web 人审后 IPC execute_approved (不提供 IPC 批准)
        # H3-001/H3-014 (2026-08-16): invoke_tool 身份白名单 + 连接数/idle 上限 ——
        # source/caller_role 是客户端自报字段, 服务端在此封死 admin 伪造
        # (合法角色: AI="ai" / MCP="trader" / cf 工具="agent", 可经 env 扩展);
        # 白名单外的身份 fail-closed 拒绝.
        ai_ipc_server = AIIPCServer(
            tool_dispatcher=_ai_gate.invoke_with_approval,
            approval_gate=_ai_gate,
            invoke_source_allowlist=frozenset({"ai"}),
            invoke_caller_role_allowlist=frozenset(
                r.strip()
                for r in env_str("MT_AI_INVOKE_CALLER_ROLES", "ai,agent,trader").split(",")
                if r.strip()
            ),
            max_connections=env_int("MT_AI_IPC_MAX_CONNECTIONS", 32),
            # H3-014 (2026-08-16): 认证后静默连接 idle 超时 (AI 心跳 30s /
            # Web 短连接 / 长 agent ≤120s, 300s 留有裕量; 0 关闭)
            idle_timeout_seconds=env_int("MT_AI_IPC_IDLE_TIMEOUT", 300),
            # F-01/XA-005 (2026-08-16): execute_approved 通道独立密钥 —— 配置后
            # 帧须附 MT_IPC_EXEC_SECRET HMAC (仅 Web Monitor 进程持有); 未配置
            # 回退连接级 source 钉死 (开发口径).
            # 债-20 (2026-09-14): 实盘模式且未配置该密钥时, execute_approved 通道
            # 失去独立密钥保护(身份仅靠连接级钉死) —— CRITICAL 留痕, 实盘前必须配置.
            execute_approved_secret=env_str("MT_IPC_EXEC_SECRET", "") or None,
        )
        await ai_ipc_server.start()
        logger.info("AIIPCServer 已就绪 path=%s", ai_ipc_server.socket_path)
        _live_any = env_truthy_strict_one("MT_LIVE_TRADING_ALLOW") or env_truthy_strict_one(
            "XTQUANT_ALLOW_LIVE_TRADING"
        )
        if _live_any and not env_str("MT_IPC_EXEC_SECRET", ""):
            logger.critical(
                "实盘模式(live=1)但未配置 MT_IPC_EXEC_SECRET: execute_approved "
                "人审执行通道回退连接级 source 钉死(身份自报面未闭合), "
                "请实盘前配置该密钥(仅 Web Monitor 进程持有)"
            )
    except Exception as e:
        from my_trader_pkg.env_utils import env_bool, env_truthy_strict_one

        # ENG-211（引擎入口第二轮盲核）：实盘闸默认值走严格 =="1" 语义,
        # 与全库实盘门控口径统一 —— env_bool 会把 true/yes/on 也判成实盘。
        required = env_bool(
            "MT_AI_IPC_REQUIRED",
            default=env_truthy_strict_one("MT_LIVE_TRADING_ALLOW"),
        )
        if required:
            logger.critical(
                "AIIPCServer 启动失败且 MT_AI_IPC_REQUIRED/实盘门控要求通道可用: %s",
                e,
            )
            raise
        logger.warning("AIIPCServer 启动失败（AI Service 将连不上, HFT 不受影响）: %s", e)
        ai_ipc_server = None

    # 把 web IPC 广播流里的业务事件旁路一份给 AI 订阅方, AI Service 就能事件
    # 驱动盯盘而不用轮询。白名单只放低频业务事件, 行情(quote/kline)一律不转:
    # 一防灌爆, 二守 L2 数据红线 —— AI 要行情自己走只读工具查
    if ai_ipc_server is not None:
        try:
            from my_trader_pkg.ipc.wire_schema import (
                EVT_ALERT,
                EVT_ALGO_UPDATE,
                EVT_CONDITIONAL_UPDATE,
                EVT_NAV_UPDATE,
                EVT_ORDER_UPDATE,
                EVT_POSITION_UPDATE,
            )

            _ai_forward_types = frozenset(
                {
                    EVT_ORDER_UPDATE,
                    EVT_POSITION_UPDATE,
                    EVT_ALERT,
                    EVT_ALGO_UPDATE,
                    EVT_CONDITIONAL_UPDATE,
                    EVT_NAV_UPDATE,
                }
            )
            from my_trader_pkg.ipc.constants import L2_RESTRICTED_EVENT_TYPES

            _ai_srv = ai_ipc_server
            _l2_restricted = L2_RESTRICTED_EVENT_TYPES

            def _ai_event_tap(event_type: str, payload: dict) -> None:
                # L2 再查一道。上游 publish_event 拦过、白名单也不含 L2 类型,
                # 但 kafka_tap 那边也是这么三重守的, 保持一致
                if event_type in _l2_restricted:
                    return
                if event_type in _ai_forward_types:
                    _ai_srv.publish_event_threadsafe(event_type, payload)

            ipc_server.set_ai_event_tap(_ai_event_tap)
            logger.info(
                "AI 事件旁路已挂载 (topics=%s)",
                ",".join(sorted(_ai_forward_types)),
            )
        except Exception:
            logger.exception("AI 事件旁路挂载失败 (non-fatal, AI 订阅通道降级为无事件)")

    return ai_ipc_server


def paper_data_factory_keys(
    data_client_keys: Any,
    *,
    fake_quotes: bool,
    paper_real: bool,
) -> list[str]:
    """哪些 data client 键应注册 PaperTradingDataClientFactory.

    paper-real 走真实 xtquant edition 工厂; 若再对 XTQUANT 键注册
    PaperTrading 工厂, NT LiveNodeBuilder.add_data_client_factory 会
    KeyError (name already contained). 合成行情 (--fake-quotes, 含不带
    --paper) 需要 SH/SZ/BJ 的 PaperTrading data factory, 否则 HFT 策略
    SubscribeQuoteTicks(venue=SH) 会报 no data client configured.
    """
    if paper_real or not fake_quotes:
        return []
    return [str(k) for k in data_client_keys]


def attach_synthetic_market_data(
    instruments: list[str], publish_quote: Callable[[dict[str, Any]], None]
) -> dict[str, Any]:
    """--fake-quotes 合成行情：按交易所挂 PaperTrading data client + quote_bus。

    旧实现清空 NT data client、只起独立 SimQuoteSource 推 IPC。Web 有 tick,
    但 TickMomentum 等 HFT 策略走 DataEngine 订阅, 刷
    ``no data client configured for SH`` 且永远吃不到行情。

    Web 扇出只挂 quote_bus（完整 sim dict + source=sim）。NautilusBridgeActor
    在 fake-quotes 下 skip_quotes，避免 NT 派生 wire 再推一路。
    """
    from my_trader_pkg.engine.node_builder import build_paper_trading_data_clients_config
    from my_trader_pkg.sim.quote_bus import subscribe_quotes

    subscribe_quotes(publish_quote)
    return build_paper_trading_data_clients_config(instruments)


class _SyntheticQuoteHeartbeat:
    """fake-quotes 不持独立 SimQuoteSource 时，给 metrics 心跳的占位。"""

    running = True

    async def stop(self) -> None:
        return None


def isolate_paper_state_db(
    *, paper: bool, paper_real: bool, root: Path | None = None
) -> str | None:
    """paper/paper-real 未显式设 MT_STATE_DB 时切到独立库, 防污染实盘 EOD.

    显式 MT_STATE_DB (测试/运维覆盖) 原样保留; 非 paper 路径不改.
    「是否显式设置」以进程环境为唯一事实源 (env_str_raw) —— env_str 的
    ConfigManager 第二优先级会回声 load_all 时快照的陈旧 env.state_db
    镜像, 击穿过「未显式设置」语义 (2026-08-26 conftest autouse 实证).
    """
    if not (paper or paper_real):
        return None
    from my_trader_pkg.env_utils import env_str_raw

    explicit = env_str_raw("MT_STATE_DB", "").strip()
    if explicit:
        return explicit
    isolated = (root or _ROOT) / "data" / "paper_state" / "hx_state_paper.db"
    isolated.parent.mkdir(parents=True, exist_ok=True)
    os.environ.update({"MT_STATE_DB": str(isolated)})
    logger.warning(
        "paper/paper-real 未设 MT_STATE_DB, 已隔离到 %s (防纸面成交写入实盘 hx_state.db)",
        isolated,
    )
    return str(isolated)


def _sandbox_fee_bps() -> tuple[float, float]:
    """paper 仿真费率 —— 委托 ``paper_sandbox.sandbox_fee_bps`` 单源."""
    from my_trader_pkg.common.paper_sandbox import sandbox_fee_bps

    return sandbox_fee_bps()


def _register_paper_exec_for_guards(
    exec_clients_by_account: dict[str, Any],
    paper_ec: Any,
) -> str:
    """把 PAPER 撮合 exec client 注册进 guard 注入 dict, 返回登记账户 id。

    2026-08-21 Sandbox 化: 键从固定字面量 "paper" 改为 client 自身
    account_id (Sandbox = "<venue>-001", 如 HUAXIN-001) —— DLG/EPG/NEG
    三道硬限制与真实账户同口径绑定真实 account id, 不再依赖注入侧命名。

    audit 2026-08-14（盲审发现）同款纪律保留: 撞名即 fail-closed,
    与 ``_register_xtquant_exec_for_guards`` 同口径。

    ⚠️ rc7 原生 Sandbox 是 Rust 客户端，Python 侧**没有** set_daily_loss_guard /
    set_engine_position_guard 注入面（旧 ``install_sandbox_guard_adapter`` 客户端
    方法补丁已退役）。故 2026-11-30 G5-b 起 paper 运行面的三道硬限制**不再**经
    本函数入主 exec dict，改由 :func:`build_paper_run_surface` 的
    ``paper_native_guard.PaperGuardBinding``（``_GuardAttachment`` 账户面）接管；
    本函数保留既有调用契约（当前无生产调用方），不得在新装配路径中回接。
    """
    account_id = str(getattr(paper_ec, "account_id", "paper"))
    if account_id in exec_clients_by_account:
        raise RuntimeError(
            f"paper 撮合账户 id {account_id!r} 与已有 exec 账户 id 撞名，"
            "拒绝启动以免 guard 注入 dict 静默覆盖该账户的三道硬限制；"
            "请错开账户 id 命名"
        )
    exec_clients_by_account[account_id] = paper_ec
    return account_id


def _register_xtquant_exec_for_guards(
    exec_clients_by_account: dict[str, Any],
    xt_ec: Any,
) -> str:
    """把 XTQUANT exec client 注册进 guard 注入 dict，返回登记账户 id。

    audit 2026-08-14（A 组预审 FIX-3）：旧实现撞名时仅告警后继续 dict 赋值 ——
    被覆盖的已有账户（如某华鑫账户 id 恰为同一字面量）将整场缺席
    ``wire_multi_account_guards`` 的 DLG/EPG/NEG 三道硬限制注入。
    撞名即 fail-closed 拒绝启动（与 CTP ``P1H-017`` 撞名拒绝同口径）：
    宁可起不来，也不带"某账户硬限制静默缺席"的病跑。
    """
    # 单源默认 (env_utils.DEFAULT_XTQUANT_ACCOUNT_ID, 装配审计 #5)。
    if _bigqmt_backend_selected():
        from my_trader_pkg.configs import get_config

        _xt_account_id = get_config().get_str(
            "xtquant.bigqmt.account_id", DEFAULT_XTQUANT_ACCOUNT_ID
        )
    else:
        _xt_account_id = env_str("XTQUANT_ACCOUNT_ID", DEFAULT_XTQUANT_ACCOUNT_ID)
    if _xt_account_id in exec_clients_by_account:
        raise RuntimeError(
            f"XTQUANT 账户 id {_xt_account_id!r} 与已有 exec 账户 id 撞名，"
            "拒绝启动以免 guard 注入 dict 静默覆盖该账户的三道硬限制；"
            "请错开 XTQUANT_ACCOUNT_ID 或调整已有账户 id 命名"
        )
    exec_clients_by_account[_xt_account_id] = xt_ec
    return _xt_account_id


# ──────────────────────────────────────────────────────────────────
# G5-b（2026-11-30 用户验收）：HFT/MC 入口 paper 运行面三项接线
# ──────────────────────────────────────────────────────────────────
#
# 2026-11-12 裁决（#9836）曾在本入口 paper/paper-real 装配段设下 fail-closed：
# 「原生 Strategy guard / 位置帽 / 缓存成交观察尚未验收」。本节把三项按 PF/LT
# 已验收样板（``run_paper_portfolio._run``）接到**同一套底座**上，不新造第二套：
#   ① 原生 Strategy 提交守卫 → ``common.paper_native_guard.build_paper_guard_binding``
#      （内部复用 ``engine_assembly.wire_multi_account_guards`` 唯一守卫构造点，
#      把每个 NT Strategy 的 submit_order/submit_order_list 接到统一受控提交边界）；
#   ② 位置帽 → PF/LT 同一 ``PositionCapGate`` / ``compute_caps``（逐标的 notional
#      上限 + 组合总敞口上限 + 原子预留，禁止另写一套 cap 公式）；
#   ③ 缓存成交观察 → ``common.paper_sandbox.wire_sandbox_fill_journal`` 唯一缓存
#      观察绑定，由 ``PaperGuardBinding.poll`` 在主循环消费（成交 → DailyTradeJournal
#      + PositionFeed → 守卫/PositionStore）。
# 任一环节缺失即上抛 ⇒ 启动期 fail-closed，禁止静默降级为无 guard 运行面。

#: 三项接线证据日志前缀。受审契约（``tests/e2e/heavy/harness/stack.py``）据此
#: 断言「G5-b 已验收」；改文案必须同步受审契约与漂移钉子
#: ``tests/test_g5b_paper_run_surface_20261130.py``。
PAPER_RUN_SURFACE_EVIDENCE: tuple[str, ...] = (
    "G5-b paper 运行面已验收: 原生 Strategy 提交守卫已装配",
    "G5-b paper 运行面已验收: 位置帽已接线",
    "G5-b paper 运行面已验收: 缓存成交观察已接线",
)


@dataclass
class PaperRunSurface:
    """paper 运行面三相接线上下文（装配期建、运行期消费、停机期补尾）。"""

    guard_binding: Any
    journal_binding: Any
    funds_projector: Callable[[], bool]
    account_id: str
    venues: tuple[str, ...]
    trade_date: Any
    node: Any
    node_handle: Any
    #: 缓存成交观察 poll 是否失败过（失败会话证据不得清理，须人工对账）。
    journal_loop_failed: bool = False
    #: 启动期资金投影是否已成功灌入 PortfolioAccess（供 /api 观测，不影响关停判定）。
    funds_primed: bool = False


def paper_run_face_account_id() -> str:
    """paper 运行面 L1 业务账户标识（唯一解析点，禁在引擎侧另造号段）。

    优先级（与既有 launcher 注入同源，全部取自 ``ACCOUNT_CATALOG`` 单一权威族）：
    1. ``MT_STRATEGY_MC_ACCOUNT_TAG`` —— MC 五户 launcher 注入；
    2. ``MT_STRATEGY_MC_SERIES`` → ``nt_sim_accounts.mc_account_id`` —— 与恢复快照
       （``build_mc_restore_snapshot_from_env``）同源回落；
    3. ``MT_STRATEGY_EBB_ACCOUNT_TAG`` —— ebb 专用引擎 launcher 注入；
    4. 通用 ``--paper``（重型 E2E / 开发冒烟）无 launcher 注入 ⇒ 回落
       ``ACCOUNT_CATALOG`` 已登记的 paper 组合户（禁写裸字面量）。
    """
    from my_trader_pkg.intel.nt_sim_accounts import FAMILY_PAPER, family_account_id

    mc_tag = env_str("MT_STRATEGY_MC_ACCOUNT_TAG", "").strip()
    if mc_tag:
        return mc_tag
    series_raw = env_str("MT_STRATEGY_MC_SERIES", "").strip()
    if series_raw:
        from my_trader_pkg.intel.nt_sim_accounts import mc_account_id

        try:
            series = int(series_raw)
        except ValueError as exc:
            raise RuntimeError(
                f"MT_STRATEGY_MC_SERIES 非整数（{series_raw!r}），无法解析 paper 运行面"
                "业务账户；拒绝以不明账户身份装配纸面风控"
            ) from exc
        return mc_account_id(series)
    ebb_tag = env_str("MT_STRATEGY_EBB_ACCOUNT_TAG", "").strip()
    if ebb_tag:
        return ebb_tag
    return family_account_id(FAMILY_PAPER)


def _paper_position_cap_gate(
    node: Any, instruments: list[str], cache: Any
) -> tuple[Any, dict[str, Any]]:
    """paper 运行面位置帽：复用 PF/LT 同一 ``PositionCapGate``（禁第二套公式）。

    HFT/MC 入口没有 PF/LT 的池级 ``cap_pct`` 字段，逐标的统一取
    ``PAPER_DEFAULT_CAP_PCT``（与 PF/LT ``compute_caps`` 缺失时同一缺省源）；
    组合总敞口上限沿用 ``PAPER_TOTAL_EXPOSURE_CAP_PCT``（对初始资金比例）。
    返回 ``(gate, 生效口径)``，口径供证据日志/测试断言。
    """
    import math

    from my_trader_pkg.common.paper_account import PAPER_SIM_INITIAL_CASH
    from my_trader_pkg.common.paper_sandbox import quote_fn_from_cache
    from my_trader_pkg.run_paper_portfolio import (
        PositionCapGate,
        _position_qty_fn_for,
        compute_caps,
    )

    initial_cash = env_float("MT_PAPER_INITIAL_CASH", PAPER_SIM_INITIAL_CASH)
    default_pct = env_float("PAPER_DEFAULT_CAP_PCT", 0.1)
    # 显式给 cap_pct：避免 compute_caps 对每个标的各打一条「缺失→默认」INFO
    # （MC 宇宙可达数百标的，启动期日志洪流会掩盖真正的装配证据）。
    caps = compute_caps(
        [{"instrument": str(iid), "cap_pct": default_pct} for iid in instruments],
        initial_cash,
    )
    total_pct = env_float("PAPER_TOTAL_EXPOSURE_CAP_PCT", 1.0)
    total_cap = initial_cash * total_pct if math.isfinite(total_pct) and total_pct > 0 else 0.0
    gate = PositionCapGate(
        caps=caps,
        position_qty_fn=_position_qty_fn_for(node),
        quote_fn=quote_fn_from_cache(cache),
        total_cap=total_cap,
    )
    return gate, {
        "caps_n": len(caps),
        "default_pct": default_pct,
        "total_pct": total_pct,
        "total_cap": total_cap,
        "initial_cash": initial_cash,
    }


def build_paper_run_surface(
    *,
    node: Any,
    strategies: list[Any],
    instruments: list[str],
    simulated_venues: tuple[str, ...],
    risk_config: Any,
    business_source: Any,
) -> PaperRunSurface:
    """G5-b：HFT/MC 入口 paper 运行面三项验收接线（单一构造点）。

    **只做装配，不启动节点、不下单**；调用方必须在 ``node.run_async()`` 前
    注册返回的 denier（本函数内已 ``add_exec_algorithm``），并在停机链里补尾
    （flush + 证明排空后才清理 journal 会话证据）。

    失败一律上抛：装配不出三相证据就不允许以 paper 运行面启动
    （对齐 2026-11-12 裁决「禁止静默降级为无 guard 启动」）。
    """
    from my_trader_pkg.common.paper_account import PAPER_SIM_INITIAL_CASH
    from my_trader_pkg.common.paper_native_guard import build_paper_guard_binding
    from my_trader_pkg.common.paper_sandbox import (
        push_sandbox_funds_to_pa,
        wire_sandbox_fill_journal,
    )
    from types import SimpleNamespace

    from datetime import datetime

    from my_trader_pkg.common.tz_utils import CN_TZ
    from my_trader_pkg.reconciliation.eod_reconciliation import get_daily_journal

    venues = tuple(str(venue) for venue in simulated_venues)
    if not venues:
        raise RuntimeError(
            "paper 运行面缺少 Sandbox exec venue —— 三项验收要求沙箱撮合面已装配"
            "（不对无撮合客户端的 paper 启动放行）"
        )
    if not strategies:
        raise RuntimeError("paper 运行面没有可接管的 NT Strategy —— 拒绝以无策略空转通过验收")
    account_id = paper_run_face_account_id()
    initial_cash = env_float("MT_PAPER_INITIAL_CASH", PAPER_SIM_INITIAL_CASH)
    # journal 成交日必须与**原生成交时间戳**同源：NT LiveClock = 系统墙钟，而
    # ``tz_utils.now_cn()`` 受 ``MT_TEST_NOW_CN`` 测试锚影响（重型 E2E 锚在
    # 2026-04-29）。若按锚定日过滤，真实墙钟日成交会被 ``PaperCacheJournalBinding``
    # 全部丢弃（2026-11-30 单引擎实测：换手成交已 FILLED 但 trades 表 0 行，
    # PositionFeed/守卫也收不到成交）。生产无测试锚时两者同值，行为不变。
    trade_date = datetime.now(CN_TZ).date()
    # rc8 ``LiveNode.cache``/``portfolio`` 是 pyo3 属性，**必须只读一次**再传下游：
    # ``journal_binding.cache is cache`` 是 paper_native_guard 的缓存身份校验，
    # 多次访问属性会拿到不同包装对象而误判「账户或缓存身份不一致」。
    cache = node.cache
    portfolio = node.portfolio
    # rc8 ``LiveNode.cache``/``portfolio`` 是 pyo3 属性：**run_async 运行期读取会
    # 直接抛 RuntimeError**（官方提示「用 run_async 之前捕获的 cache/portfolio」）。
    # 资金投影与位置帽在运行期反复读持仓/行情，必须只认这里的**一次捕获**对象。
    runtime = SimpleNamespace(cache=cache, portfolio=portfolio)
    # 参与事实是 journal 的耐久声明；缓存观察绑定构造时要求「已验证参与范围」。
    get_daily_journal().ensure_participation(venues, str(initial_cash))
    journal_binding = wire_sandbox_fill_journal(cache=cache, trade_date=trade_date)

    def funds_projector() -> bool:
        return push_sandbox_funds_to_pa(
            runtime,
            account_id=account_id,
            expected_venues=venues,
            trade_date=trade_date,
        )

    cap_gate, cap_meta = _paper_position_cap_gate(runtime, instruments, cache)
    guard_binding = build_paper_guard_binding(
        strategies=list(strategies),
        cache=cache,
        portfolio=portfolio,
        caps=cap_gate,
        # HFT/MC 策略自带确认语义，本运行面无 PF/LT 的 D2/d15/d1 外部信号集：
        # 显式声明不挂外部闸（PF/LT 保持缺省 True，拒买口径不变）。
        confirm_gate=None,
        require_external_confirm_gate=False,
        risk_config=risk_config,
        journal_binding=journal_binding,
        account_id=account_id,
        funds_projector=funds_projector,
        delivery_health=lambda: business_source.delivery_healthy,
    )
    node.add_exec_algorithm(guard_binding.denier)
    surface = PaperRunSurface(
        guard_binding=guard_binding,
        journal_binding=journal_binding,
        funds_projector=funds_projector,
        account_id=account_id,
        venues=venues,
        trade_date=trade_date,
        node=runtime,
        # 停机终态核对要用句柄状态（rc7 经 handle().stop() 发停止信号）；
        # 必须在 run_async 之前捕获，避免节点回收后不可读。
        node_handle=node.handle(),
    )
    # 三项验收证据（受审契约据此断言；缺一项即不构成 G5-b 已验收）。
    logger.info(
        "%s（%d 个 NT Strategy，业务账户=%s）",
        PAPER_RUN_SURFACE_EVIDENCE[0],
        len(strategies),
        account_id,
    )
    logger.info(
        "%s（逐标的 %.0f%% 名义上限=%s 只 + 组合总敞口上限 %.0f%% / %.0f 元）",
        PAPER_RUN_SURFACE_EVIDENCE[1],
        float(cap_meta["default_pct"]) * 100.0,
        cap_meta["caps_n"],
        float(cap_meta["total_pct"]) * 100.0,
        float(cap_meta["total_cap"]),
    )
    logger.info(
        "%s（journal venues=%s，交易日=%s，账户=%s）",
        PAPER_RUN_SURFACE_EVIDENCE[2],
        list(venues),
        trade_date.isoformat(),
        account_id,
    )
    return surface


async def paper_journal_loop(surface: PaperRunSurface, stop_event: asyncio.Event) -> None:
    """缓存成交观察主循环：唯一 journal 绑定 poll（成交 → journal + PositionFeed）。

    失败语义与 PF/LT 同款：观察/持久化失败即置停机位并保留会话证据（不静默续跑，
    否则次日重启会被 ``assert_paper_journal_healthy`` 以「未对账」拒启）。
    """
    binding = surface.guard_binding
    while not stop_event.is_set():
        try:
            binding.poll(limit=100)
        except Exception:
            surface.journal_loop_failed = True
            logger.critical("paper 缓存成交观察失败，停机并保留会话证据", exc_info=True)
            stop_event.set()
            return
        if binding.failed:
            surface.journal_loop_failed = True
            logger.critical("paper journal 持久化失败，停止新单并停机（保留会话证据）")
            stop_event.set()
            return
        await asyncio.sleep(0.05)


async def paper_funds_priming_loop(surface: PaperRunSurface) -> None:
    """启动期补灌 Sandbox 资金到 PortfolioAccess（首单前必须就绪）。

    每 0.5s 重试直到成功一次即退出；之后资金新鲜度由 ``PaperGuardBinding`` 的
    下单前投影（``funds_projector``）与心跳循环维持。
    """
    while not surface.funds_primed:
        try:
            if surface.funds_projector():
                surface.funds_primed = True
                logger.info(
                    "paper 资金已灌入 PortfolioAccess（业务账户=%s, venues=%s）",
                    surface.account_id,
                    list(surface.venues),
                )
                return
        except Exception:
            logger.warning("paper 资金投影异常（继续重试）", exc_info=True)
        await asyncio.sleep(0.5)


async def _stop_request_watcher(stop_file: Path, stop_event: asyncio.Event) -> None:
    """轮询外部优雅停机请求文件，命中即置停止位（走同一优雅关停链）。

    launcher 的 ``--stop`` 回收通道：计划任务/pythonw 无控制台，
    ``GenerateConsoleCtrlEvent`` 跨会话不可靠，文件轮询是唯一稳定的外部
    「请优雅停机」通道。实际清理（journal 会话证据）仍由引擎自证排空后执行，
    本条只负责把「外部请求」转成 ``stop_event``，不放宽任何 fail-closed 判据。
    """
    while not stop_event.is_set():
        try:
            if stop_file.exists():
                logger.info("收到外部优雅停机请求 %s，走优雅关停链", stop_file)
                stop_event.set()
                return
        except OSError:
            logger.warning("优雅停机请求文件探测失败（继续轮询）: %s", stop_file, exc_info=True)
        await asyncio.sleep(0.5)


def _paper_end_journal_session(surface: PaperRunSurface, node_task: asyncio.Task) -> None:
    """paper 停机终态：终态补尾，且仅在证明「执行已排空」后清理 journal 会话证据。

    与 PF/LT 同款 fail-closed 纪律：清理失败/观察失败/节点非正常终态时**保留**
    ``.active.*`` 会话证据 —— 下次启动 ``assert_paper_journal_healthy`` 会拒启，
    逼人工对账，绝不以「进程退了」冒充「账已对齐」。
    """
    drained: dict[str, Any] = {"clean": False}
    try:
        drained = surface.guard_binding.flush()
    except Exception:
        logger.error("paper 最终记账补尾失败，保留未清会话证据", exc_info=True)
    node_ok = (
        node_task.done()
        and not node_task.cancelled()
        and not node_task.cancelling()
        and node_task.exception() is None
    )
    clean = bool(drained.get("clean"))
    if not node_ok or surface.journal_loop_failed or not clean:
        logger.warning(
            "paper journal 停机终态未确认（node_ok=%s loop_failed=%s clean=%s），"
            "保留会话证据待人工对账",
            node_ok,
            surface.journal_loop_failed,
            clean,
        )
        return
    from my_trader_pkg.common.paper_sandbox import end_paper_journal_session

    try:
        end_paper_journal_session(
            node_handle=surface.node_handle,
            node_task=node_task,
            journal_binding=surface.journal_binding,
            execution_drained=True,
        )
    except Exception:
        logger.warning("paper journal 会话证据清理异常，保留待人工对账", exc_info=True)


def _validate_xtquant_channel_wiring(
    node: Any, *, fake_quotes: bool, paper_real: bool = False
) -> None:
    """xtquant 装配交叉校验 (装配审计 #1/#2): env 声明启用但 client 未建成时 fail-closed.

    背景: G2(env 启用, node_builder 出 config) 与 G1(edition/license 工厂注册,
    venue_router.load_active_channels) 是两条独立装配线, 无法自动交叉校验。
    若 env 开了 ``XTQUANT_TRADER_ENABLED`` / ``XTQUANT_DATA_ENABLED`` 但 edition
    没注册对应工厂, NT 框架只 ``log error + continue``, 引擎照常启动 —— 运维以为
    xtquant 在跑, 实际 venue alias 静默 fallback 到别的通道 (engine_assembly
    wire_venue_routing 的 fallback), 单/行情落到错误通道或空转。

    paper-real (2026-08-21): 撮合为 NT 原生 Sandbox (nautilus-sandbox),
    exec 侧**故意不装配**真实 xtquant exec client (P0-1 资金安全语义),
    故 exec 校验在 paper_real 下跳过; data 侧仍需真实行情, 校验保留。

    判定:
      - env 声明启用但对应 client 缺失:
          * exec 缺失且 xtquant 是**唯一真实 exec 通道** → ``sys.exit(2)`` fail-closed
            (否则无任何可下单通道, 继续启动等于"以为在跑、实际全 dry-run")。
          * 其余 (有其它 exec 通道 / data 缺失) → ``[ALERT]`` 级 error 日志, 不阻断。
    """
    bigqmt_selected = _bigqmt_backend_selected()
    data_enabled = bigqmt_selected or env_bool("XTQUANT_DATA_ENABLED")
    trader_enabled = (bigqmt_selected or xtquant_trader_enabled()) and not paper_real
    if not data_enabled and not trader_enabled:
        return  # 未声明启用, 无需校验

    # 访问 rc8 应用层客户端注册表（#10109 runtime_*_clients 接缝，工厂 create 期
    # 由 LiveNodeAssembly 登记）。audit 2026-08-14（A 组预审 FIX-5）：
    # 旧实现在此处防御性捕获并静默 return —— 若 NT 升级改动接缝形态，交叉校验
    # 形同虚设，回到"env 声明启用但 client 未建成、引擎照常启动"的原始风险。
    # fail-closed 暴露版本兼容问题（宁可启动失败也不静默失效）；未声明启用
    # 时函数在前面已 return，不受影响。
    try:
        ClientId = _nt_model_ids().ClientId

        _xt_cid = ClientId("XTQUANT")
        _exec_clients = node_client_registry(node)
        _data_clients = node_client_registry(node, kind="data")
        built_exec = _xt_cid in _exec_clients
        built_data = (
            _xt_cid in _data_clients
            if not fake_quotes
            else True  # fake_quotes 模式 data 工厂被跳过, 行情走合成, 不校验
        )
    except Exception as e:
        raise RuntimeError(
            "xtquant 装配交叉校验无法访问客户端注册表"
            f"（rc8 runtime_exec/data_clients 应用层接缝，疑似装配路径未提供）: {e}"
        ) from e

    problems: list[str] = []
    if trader_enabled and not built_exec:
        problems.append("exec(XTQUANT_TRADER_ENABLED)")
    if data_enabled and not built_data:
        problems.append("data(XTQUANT_DATA_ENABLED)")
    if not problems:
        return

    # 判断 xtquant 是否为唯一真实 exec 通道: 若 exec_engine 里除 XTQUANT/PAPER
    # 以及纸交易 sidecar 的 SH/SZ/BJ Sandbox 外没有任何其它 exec client,
    # 则它缺失即"无真实通道可下单" → fail-closed。
    # sidecar 必须排除: 否则 XTQUANT 工厂失败时会被 SH Sandbox 当成
    # 「还有真实通道」而只打 ALERT、引擎继续空转（资金安全误判）。
    _sandbox_ids = frozenset({"XTQUANT", "PAPER", "SH", "SZ", "BJ"})
    _other_real = [
        c
        for c in _exec_clients
        if str(c) not in _sandbox_ids and getattr(c, "value", "") not in _sandbox_ids
    ]
    is_only_real_exec = trader_enabled and not built_exec and not _other_real

    _msg = (
        "xtquant 通道 env 声明启用但 node.build() 后 client 未建成: {}"
        "（venue alias 将静默 fallback 到其它通道或空转）; "
        "请核对 MT_EDITION / MT_LICENSE_KEY 与 env 一致性, 或关闭对应 env"
    ).format(", ".join(problems))
    if is_only_real_exec:
        # ENG-016（2026-08-16）：改 raise RuntimeError —— sys.exit(2) 直接抛
        # SystemExit 出 asyncio.run，绕过 main() 的 finally（pid 文件清理 /
        # cpu_executor 关停）与 _run 的异常可见性。fail-closed 语义不变。
        logger.critical("FATAL: %s (xtquant 是唯一真实 exec 通道, 缺失则无真实单可下)", _msg)
        raise RuntimeError(f"xtquant 装配交叉校验失败: {_msg}")
    logger.error("[ALERT] %s", _msg)


def build_risk_heartbeat_loop(
    bridge: Any,
    node: Any,
    *,
    interval_s: float = 5.0,
    resume_grace_s: float = 120.0,
    monitor: Any = None,
    current_phase_fn: Any = None,
    is_trading_day_fn: Any = None,
) -> Any:
    """构造 E-B1/E-B3 风控心跳协程（monitor/相位函数可注入, 供测试钉住接线）。

    - E-B1 (audit 2026-08-15, E 组预审): ``check_unrealized_breach`` 此前唯一
      驱动点是 publish_quote —— 前端 watch-list 门控会让未关注标的走不到
      那里, headless / 前端未订阅时日亏浮亏 breach 检查彻底停摆。周期兜底
      驱动（guard 内部自带 1s 节流, 5s 周期无额外成本）。
    - E-B3: 盯市行情陈旧度扫描 —— MDV 无陈旧信号, xtquant 断流期间风控
      静默用最后已知价。交易时段内对引擎持仓做 quote 超龄节流告警
      （告警不改守卫取价语义, 只让「盯市价陈旧」可见）。
    - 审计 F-005 (PR#3383 合并后独立审计): 此前本 loop 是 ``_run`` 内闭包,
      任务创建/周期驱动/相位门控/关停 cancel 零测试覆盖 —— 删掉
      ``create_task`` 行测试仍全绿。抽出为模块级工厂使接线可直接测试。
    """

    async def _risk_heartbeat_loop() -> None:
        """日亏浮亏周期兜底 + 盯市行情陈旧度扫描."""

        # BUG-E2-303 (E 组二轮审计 2026-08-17): 拆分 setup 期 import —— 原实现
        # 整条 loop 包单层 try, trading_session / market_data_view / env_utils
        # 任一懒导入失败即 E-B1 与 E-B3 双双静默死亡 (仅一条 non-fatal warning)。
        # E-B1 日亏兜底不依赖这些 import, 必须独立存活; E-B3 依赖失败时降级跳过。
        try:
            from my_trader_pkg.env_utils import env_int
            from my_trader_pkg.market.market_data_view import QuoteStalenessMonitor
            from my_trader_pkg.market.trading_session import (
                SessionPhase,
                current_phase,
                is_trading_day,
            )

            phase_fn = current_phase_fn if current_phase_fn is not None else current_phase
            trading_day_fn = is_trading_day_fn if is_trading_day_fn is not None else is_trading_day
            max_age_ns = max(1, env_int("MT_QUOTE_STALE_ALERT_SEC", 60)) * 1_000_000_000
            mon = monitor if monitor is not None else QuoteStalenessMonitor(max_age_ns=max_age_ns)
            _sweep_phases = {
                SessionPhase.OPEN_CALL,
                SessionPhase.OPEN_FREEZE,
                SessionPhase.OPEN_MATCH,
                SessionPhase.CONTINUOUS,
                SessionPhase.CONTINUOUS2,
                SessionPhase.CLOSE_CALL,
                # 盲审 F-002 残留: AFTER_HOURS 不扫 —— 盘后固定价格交易仅
                # 688/300/301 有行情, 主板持仓盘后无 tick 属正常而非陈旧,
                # 扫了必误报。
            }
            sweep_ready = True
        except Exception as e:
            # AUD-E2-507 (PR #3543 独立复审 2026-08-17): setup 段整体（含
            # env_int / QuoteStalenessMonitor 构造, 原先在守卫外）并入降级
            # 判定 —— 原拆分只覆盖导入失败, 构造抛异常时协程在进 loop 前
            # 死亡, E-B1 随之同死（与修复前同结局）。
            sweep_ready = False
            logger.warning("E-B1/E-B3 风控心跳: E-B3 setup 失败, 降级为仅 E-B1 日亏兜底: %s", e)
        # 盲审 F-002: 监视器内部 grace 只吸收分钟级缺口; 午休 90min / 隔夜 /
        # 盘后这类「会话边界」首扫必对每个持仓误报一次。进入活跃相位后先
        # 等 resume_grace_s 让行情恢复, 再开始扫描。
        _last_phase: Any = None
        _phase_changed_at = 0.0
        while True:
            await asyncio.sleep(interval_s)
            try:
                bridge.check_all_daily_loss_guards()  # E-B1
            except Exception as e:
                logger.debug("E-B1 日亏浮亏周期检查异常: %s", e)
            if not sweep_ready:
                continue
            try:  # E-B3
                phase = phase_fn()
                if phase != _last_phase:
                    _last_phase = phase
                    _phase_changed_at = asyncio.get_running_loop().time()
                if (
                    node is not None
                    and hasattr(node, "cache")
                    and trading_day_fn()
                    and phase in _sweep_phases
                    and (asyncio.get_running_loop().time() - _phase_changed_at) >= resume_grace_s
                ):
                    # BUG-E2-302 (E 组二轮审计 2026-08-17): NT cache.positions()
                    # 仅按 side 过滤不按状态过滤 —— 当日已平仓的 Position 会
                    # 残留 cache, 其标的停牌/断流时每 5min 误告警一次直至收盘。
                    # 盯市只关心在仓持仓, 改用 positions_open()。
                    ids = [str(pos.instrument_id) for pos in node.cache.positions_open()]
                    if ids:
                        mon.sweep(ids)
            except Exception as e:
                # AUD-E2-506 (PR #3543 独立复审 2026-08-17): debug 升 warning ——
                # 持续异常即 E-B3 功能停摆（曾把 f005 桩缺 positions_open 的
                # AttributeError 静默吞掉, 红测试根因不可见）; 与 B13 对账 tick
                # 异常的 warning 口径一致（R2F-305）。
                logger.warning("E-B3 行情陈旧度扫描异常（盯市停摆风险）: %s", e)

    return _risk_heartbeat_loop


def _assert_huaxin_execs_not_missing(
    exec_clients_by_account: dict[str, Any],
    accounts_with_creds: list[dict[str, Any]],
    *,
    live_allowed: bool,
) -> None:
    """华鑫账户 exec client 缺失 fail-closed (ENG-202, 引擎入口第二轮盲核).

    NT ``node.build()`` 内工厂构造失败只有「log error + continue」语义 ——
    xtquant 同场景有 ``_validate_xtquant_channel_wiring`` 的 ``sys.exit(2)``、
    CTP 有 ``_assert_ctp_client_present_if_enabled`` 的 raise, 唯独多账户华鑫
    路径只有 warning。华鑫实盘门控开启时若带凭证账户的 exec client 未建成,
    该账户被静默排除出 ``exec_clients_by_account`` → DailyLossGuard /
    EnginePositionGuard / NetExposureGuard 三道硬限制注入与紧急停机
    cancel_all 全部跳过该账户, 资金守卫静默缺席。dry-run 保持 warning 降级
    （无真实挂单可撤, 无需阻断）。

    XTQUANT_ONLY=1 除外（#3508 追审补修）：该形态下华鑫 exec client
    由 ``build_exec_clients_config`` 有意不构造（华鑫通道整体缺席, 与
    ``_hx_channel_needed`` 的兼容口径一致）, 缺失不属于「工厂失败
    静默缺席」。
    """
    if not live_allowed or _xtquant_only_mode():
        return
    missing = [
        str(acct["id"])
        for acct in accounts_with_creds
        if str(acct["id"]) not in exec_clients_by_account
    ]
    if missing:
        raise RuntimeError(
            "华鑫实盘门控开启但账户 exec client 未建成: "
            f"{', '.join(missing)} —— 该账户的 DailyLossGuard/EnginePositionGuard/"
            "NetExposureGuard 注入与紧急停机 cancel_all 将静默缺席, 拒绝带病启动。"
            "请排查该账户工厂构造失败原因（见上方 warning 日志）。"
        )


def _b13_counterparty_query_kind(exec_client: Any) -> str | None:
    """B13 柜台持仓查询能力探测：'unified'（xtquant D14）/ 'raw'（华鑫 FFI）/ None.

    BUG-XTC-101（XTC 一轮，2026-08-18）：B13 此前只认华鑫私有
    ``query_all_positions``，xtquant-only 实盘下每 30s 静默 continue——而
    xtquant ``XtQuantLiveExecClient`` 其实已实现 D14 统一格式
    ``query_counterparty_positions``（eod_dump 已接线，B13 漏接线），
    「引擎持仓 vs 券商持仓」比对在首要发行通道上从未发生。
    探测用字面 True 类常量 + ``is True``（对齐 eod_dump
    ``_has_unified_counterparty_api`` 的 Mock 防伪语义）。
    """
    if exec_client is None:
        return None
    if getattr(exec_client, "SUPPORTS_UNIFIED_COUNTERPARTY_QUERY", False) is True:
        return "unified"
    if hasattr(exec_client, "query_all_positions"):
        return "raw"
    return None


async def _b13_fetch_counterparty_positions(
    exec_client: Any, kind: str, timeout: float = 10.0
) -> dict[str, float] | None:
    """B13 柜台侧持仓获取（模块级抽出以便单测，对齐 F-005 闭包外提先例）.

    返回 ``{instrument_id: long_volume}``；查询失败 / 未连接等瞬态跳过
    返回 None（调用方 continue 本 tick，绝不编造差异 —— ENG-002 语义保持）。
    xtquant 未连接时 ``query_counterparty_positions`` 按 EOD dump 契约返回
    ``{}``（不写空文件冒充无持仓），盘中对账必须先挡掉这个「假空仓」面，
    否则断连期间每 30s 刷假差异。
    """
    if kind == "unified":
        if str(getattr(exec_client, "_trader_reconnect_state", "CONNECTED")) != "CONNECTED":
            return None
        try:
            unified = await exec_client.query_counterparty_positions(timeout=timeout)
        except Exception as e:
            logger.debug("B13 柜台持仓查询失败(xtquant), 跳过本 tick: %s", e)
            return None
        return {iid: float(v.get("long_volume", 0) or 0) for iid, v in (unified or {}).items()}
    if kind == "raw":
        try:
            raw = await exec_client.query_all_positions(timeout=timeout)
        except Exception as e:
            logger.debug("B13 柜台持仓查询失败, 跳过本 tick: %s", e)
            return None
        from my_trader_pkg.reconciliation.eod_dump import convert_position_records

        return {
            iid: float(v.get("long_volume", 0) or 0)
            for iid, v in convert_position_records(raw or []).items()
        }
    return None


def _startup_backup_allows_purge(backup_result: Any, verify: dict[str, Any] | None) -> bool:
    """启动期 purge 闸（与 persistence.run_scheduled 的 B1 闸同口径）。

    ``DatabaseMaintenance.backup()`` 在「备份落盘但可恢复性校验未过」时诚实返回
    非 None 的 dest_path（B1 契约：本轮跳过轮转、文件保留）——只判 ``is None``
    会在「备份存在但不可恢复」的启动轮照常删过期数据，此时不存在任何已验证的
    恢复点，违反「无有效备份不删数据」不变式（24h 审计 2026-10-01：不变式
    此前只接到 run_scheduled 一个消费方，启动期消费方漏接）。

    判定：备份结果非 None **且** 最近一次 ``last_backup_verify["ok"]`` 为真；
    verify 缺失时保守拦截（无法证明可恢复 ⇒ 不删）。
    """
    if backup_result is None:
        return False
    return bool((verify or {}).get("ok"))


async def _run(
    instruments: list[str],
    env_name: str,
    *,
    fake_quotes: bool,
    paper: bool = False,
    paper_real: bool = False,
    edition_factories: dict[str, Any] | None = None,
) -> None:
    try:
        ClientId = _nt_model_ids().ClientId
    except ImportError as e:
        raise RuntimeError("nautilus_trader 不可用，HFT Engine 无法启动") from e

    from my_trader_pkg.engine.engine_assembly import (
        build_rc7_live_node_config,
        clock_drift_guard_loop,
        conditional_quote_health_loop,
        create_xtquant_algo_bridge,
        start_db_maintenance_worker,
        eod_dump_loop,
        instrument_name_refresh_loop,
        metrics_tick_loop,
        persist_hft_strategy_states,
        power_guard_loop,
        resource_guard_loop,
        restore_hft_strategy_states,
        restore_nt_conditionals,
        setup_ipc_and_bridge,
        strategy_state_snapshot_loop,
        wire_backtest_callbacks,
        wire_conditional_order_actor,
        wire_corporate_action_conditional_invalidation,
        wire_emergency_stop_and_alert,
        wire_event_driven_actors,
        wire_execution_callbacks,
        wire_multi_account_guards,
        wire_nav_actor,
        wire_nt_conditional_bridge_actor,
        wire_nt_exec_algo,
        wire_position_feed_to_bridge,
        wire_quote_degradation_provider,
        wire_strategy_marketplace,
    )
    from my_trader_pkg.engine.live_node_compat import (
        LiveNodeAssembly,
        split_sandbox_exec_clients,
    )
    from my_trader_pkg.strategy_support.nav_actor import NAVActorConfig

    metrics_server.start()

    # web 监控 IPC: EngineIPCServer + EventBridge + Dispatcher 一起起
    # ENG-001: 路径经 engine_config 模块属性惰性解析（load_env_file() 之后求值）
    strategies_by_name: dict[str, Any] = {}
    # 第 5 个返回值为 NTConditionalBridgeActor（由 ConditionalService 持有）。
    # 需在 node.build() 前经 wire_nt_conditional_bridge_actor 注册。
    ipc_server, bridge, dispatcher, cond_mgr, nt_bridge_actor = await setup_ipc_and_bridge(
        events_path=engine_config.EVENTS_SOCK,
        cmds_path=engine_config.CMDS_SOCK,
        audit_log_path=engine_config.AUDIT_LOG,
        strategies_by_name=strategies_by_name,
        instruments=instruments,
    )

    # AlgoExecutor 创建 + 行情/子单回调接线 + dispatcher.set_algo_executor,
    # 整段抽到模块级 setup_algo_executor。_algo_submit_holder["cb"]
    # 等 node.build() 出 exec_client 后在下面回填(见 AlgoExecutor 子单回调接线段)。
    algo_executor, _algo_submit_holder = setup_algo_executor(
        bridge=bridge,
        dispatcher=dispatcher,
    )

    # strategy worker 进程从这个 socket 连进来
    strategy_socket = (
        env_str("MT_IPC_STRATEGY_SOCKET", "").strip() or default_strategy_socket_path()
    )
    strategy_server = StrategyIPCServer(strategy_socket)
    await strategy_server.start()
    logger.info("StrategyIPCServer 已就绪 path=%s", strategy_socket)

    # AI Service 的 IPC server + AI 事件旁路 tap 整段抽到
    # 模块级 setup_ai_ipc_server(含 MT_AI_IPC_REQUIRED / 实盘
    # fail-closed 门控、L2 白名单事件旁路)。
    ai_ipc_server = await setup_ai_ipc_server(ipc_server=ipc_server)

    # --fake-quotes 现已挂 PaperTradingMarketDataClient（见 attach_synthetic_market_data），
    # BridgeActor / HFT 策略都必须真实 SubscribeQuoteTicks，否则策略吃不到 tick。
    bridge_actor = StrategyBridgeActor(strategy_server, skip_nt_subscribe=False)

    # B1-xtquant Phase 2: xtquant 算法 NT 路径桥（XtQuantExecAlgo + XtQuantAlgoBridge，
    # 已注入 dispatcher）。算法实例在 node.build() 后经 wire_nt_exec_algo 注册进
    # trader（ExecAlgorithm 陷阱时序）；运行期回调（quote/lot/inflight/SelfTrade
    # exec_client/cache）在 exec client 解析后经 xt_algo_bridge.configure 注入。
    # BigQMT RPC 当前只承诺普通订单/撤单与账户回报能力；旧的
    # ``XtQuantAlgoBridge`` 是 MiniQMT 专用算法通道，不能在 BigQMT-only
    # 进程中创建，否则会把算法母单重新绑定到旧直连客户端语义。
    if _bigqmt_backend_selected():
        logger.info("BigQMT-only：跳过 MiniQMT 专用 XtQuantAlgoBridge")
        xt_algo_bridge = None
    else:
        # 创建失败不阻断启动 —— IPC 创建入口 fail-closed 返回「未接线」说明。
        xt_algo_bridge = create_xtquant_algo_bridge(
            bridge=bridge,
            dispatcher=dispatcher,
            bridge_actor=bridge_actor,
        )

    accounts = resolve_accounts_for_node(env_name)
    accounts_with_creds = [a for a in accounts if a["has_credentials"]]
    if (
        not accounts_with_creds
        and not fake_quotes
        and not paper_real
        and not env_truthy_strict_one("XTQUANT_ALLOW_LIVE_TRADING")
    ):
        logger.warning("未找到任何带完整凭证的账户；HFT Engine 将在 dry-run 模式启动")
    primary = accounts_with_creds[0] if accounts_with_creds else (accounts[0] if accounts else None)

    # LiveNodeConfig 装配。fake_quotes 挂 PaperTrading data client（按 SH/SZ/BJ），
    # 不挂华鑫/xtquant 真实行情 —— HuaxinLiveDataClient.__init__ 硬要
    # HUAXIN_PASSWORD, dry-run 没凭证会 ValueError。
    hx_risk_cfg = build_risk_engine_config(instruments=instruments)
    # MC 五户跨日恢复装配（N4）：三处产物（exec clients / exec engine / exec 工厂）
    # 只在沙箱泳道内解析 —— 真实通道部署若残留 MT_STRATEGY_MC_ACCOUNTS_DIR，本段必须完全
    # 惰性（恢复接线的三处产物都是 Sandbox 专属，真实通道上没有对应语义）。
    _mc_assembly: dict[str, Any] = dict(_MC_INACTIVE_ASSEMBLY)
    if paper or paper_real:
        # paper 模式 (2026-08-21 Sandbox 化裁决): 撮合一律走 NT 原生
        # Sandbox (nautilus_trader.adapters.sandbox) 本地撮合引擎 —— 替代
        # 自研 sim 撮合; 行情源二选一:
        #   - --fake-quotes: 合成行情 (PaperTradingMarketDataClient)
        #   - 真实模式: xtquant 实时 L1 行情 (订阅 callback 全推 / snapshot
        #     轮询双模式, 经 NT DataEngine 喂 Sandbox L1_MBP 撮合)
        # 独立审计 P0-1 (2026-07-26) 依然成立: paper 模式**不得** merge
        # 真实 exec clients —— 真实账户一律不装配, 防仿真行情驱动真单。
        if accounts_with_creds:
            logger.warning(
                "paper 模式：忽略 %d 个带凭证账户（不装配真实 exec client，防仿真行情驱动真单）",
                len(accounts_with_creds),
            )
        if fake_quotes and not paper_real:
            _data_clients = attach_synthetic_market_data(instruments, bridge.publish_quote)
        else:
            # 真实行情模式: 数据客户端走真实通道配置 (xtquant L1),
            # Web 行情扇出由 NautilusBridgeActor (data.quotes.* →
            # EventBridge) 承担, 不挂 quote_bus 扇出 (避免双路重复)。
            _data_clients = build_data_clients_config()
        # 非 MC 泳道 = 非激活装配：exec_clients 逐字段等于
        # build_sandbox_exec_clients_config(instruments)，exec_engine=None，
        # 工厂=NT 原生（见 resolve_mc_restore_assembly docstring）。
        _mc_assembly = resolve_mc_restore_assembly(instruments)
        _exec_clients = _mc_assembly["exec_clients"]
    else:
        if fake_quotes:
            _data_clients = attach_synthetic_market_data(instruments, bridge.publish_quote)
        else:
            _data_clients = build_data_clients_config()
        _exec_clients = build_exec_clients_config(accounts_with_creds)
    # 非 --paper 独占：并入 SH/SZ/BJ Sandbox，供 UI 运行时切「纸交易」。
    # 独占 paper/paper-real 已走上方 Sandbox 主路径，不再重复并入。
    # MT_PAPER_SIDECAR=0 可关（测试 / 极简装配）。
    _paper_sidecar_keys: list[str] = []
    if not paper and not paper_real and env_bool("MT_PAPER_SIDECAR", True):
        try:
            from my_trader_pkg.engine.node_builder import merge_paper_sidecar_exec_clients

            _exec_clients, _paper_sidecar_keys = merge_paper_sidecar_exec_clients(
                _exec_clients, instruments
            )
            if _paper_sidecar_keys:
                logger.info(
                    "纸交易 sidecar 已并入 exec 配置 venues=%s（运行时 switch_to paper）",
                    _paper_sidecar_keys,
                )
        except Exception as e:
            logger.warning("纸交易 sidecar 未装配（UI 切纸交易将不可用）: %s", e)
    # 注意: STRATEGY_REGISTRY 给出来的是 Strategy 实例, 不是
    # ImportableStrategyConfig。config.strategies 只吃后者 —— NautilusKernel
    # __init__ 会对每项调 StrategyFactory.create() 做类型断言, 塞实例进去
    # TradingNode 构造期就 TypeError 崩。所以 config.strategies 留空,
    # 实例等 node 建好后走 add_strategy(和 bridge_actor 一个路子, 见下面)。
    _hft_strategies = _build_hft_strategy_configs(instruments)
    # R8-C-1 + R8-C-5 (2026-09-21): 启动元数据留痕 —— 部署 commit + 已装配策略指纹 +
    # 关键生效口径快照 (MT_ACCOUNTS 解析结果 / env-only 限额族 / live_strategy_params
    # 内容哈希)。两件事合并在**同一处**启动路径落地, 避免为留痕再改一次真金启动路径。
    # 刻意非致命: record_startup_manifest 内部吞异常返回 None, 留痕失败绝不阻断启动。
    _record_startup_manifest()
    # rc7 装配：Sandbox client 配置不能留在 ``LiveNodeConfig.exec_clients``（rc7
    # 只认普通 exec factory），先按配置真实类型摘出，稍后经
    # ``LiveNodeAssembly.add_simulated_exec_client``（内部走
    # ``build_rc7_live_node_builder(..., simulated_exec_clients=...)``）注册。
    _simulated_exec_clients: dict[str, Any] = {}
    _config_exec_clients, _simulated_exec_clients = split_sandbox_exec_clients(_exec_clients)
    logger.info(
        "rc7 装配：Sandbox exec 配置已从 node config 摘出（%s），"
        "改经 add_simulated_exec_client 注册；普通 exec=%s",
        list(_simulated_exec_clients),
        list(_config_exec_clients),
    )
    config = build_rc7_live_node_config(
        trader_id="HFT-NODE-001",
        instruments=instruments,
        hx_risk_cfg=hx_risk_cfg,
        data_clients=_data_clients,
        exec_clients=_config_exec_clients,
        # 不传 strategies：rc8 LiveNodeConfig 已删该字段（经 **overrides 直通会
        # TypeError），且本装配约定策略实例在 node 建好后走下方 add_strategy 装载。
        # MC 恢复态才有值（generate_missing_orders=True + 关盘中持续对账）；
        # 其余泳道为 None = build_rc7_live_node_config 的缺省 = 实盘配置（零变动）。
        exec_engine=_mc_assembly["exec_engine"],
    )

    # 实盘 + 配了华鑫通道的话 huaxin_adapter 必须能加载, 否则拒绝启动。
    # XTQUANT-only 部署(没配 HUAXIN_*_FRONT 和华鑫账户)不受这条约束。
    _hx_channel_needed = ("HUAXIN" in _data_clients) or ("HUAXIN" in _exec_clients)
    if live_trading_allowed() and _hx_channel_needed:
        try:
            from my_trader_pkg.adapters.huaxin.market.adapter_check import (
                _HUAXIN_ADAPTER_AVAILABLE,
                _huaxin_adapter_import_error,
            )
        except ImportError as exc:
            logger.error(
                "FATAL: MT_LIVE_TRADING_ALLOW=1 且检测到华鑫通道配置，"
                "但 adapters.huaxin 不可导入（单通道包已剔除华鑫目录）.\n"
                "原因: %s\n"
                "建议: 若仅使用 XTQUANT 通道，请移除 HUAXIN_*_FRONT / HUAXIN_ACCOUNT "
                "等华鑫专属环境变量，或设 XTQUANT_ONLY=1.",
                exc,
            )
            sys.exit(2)

        if not _HUAXIN_ADAPTER_AVAILABLE:
            logger.error(
                "FATAL: MT_LIVE_TRADING_ALLOW=1 且检测到华鑫通道配置，"
                "但 huaxin_adapter 未加载.\n"
                "原因: %s\n"
                "建议: 运行 'cargo build --release' 构建 Rust FFI 扩展；"
                "若仅使用 XTQUANT 通道，请移除 HUAXIN_*_FRONT / HUAXIN_ACCOUNT 等"
                "华鑫专属环境变量.",
                _huaxin_adapter_import_error or "未知",
            )
            sys.exit(2)

    node = LiveNodeAssembly("HFT-NODE-001", config)

    # 一个节点只有一个业务事实交付源；正式回调和公开历史补交汇入同一入口。
    # 源必须在 build 前登记为 actor，才能覆盖节点连接期和策略启动期的事件。
    from my_trader_pkg.engine.business_event_source import install_business_event_source

    business_source = install_business_event_source(node)

    # 合成行情 data client 按标的交易所 venue 注册 (SH/SZ/BJ)，必须同步挂
    # LiveDataClientFactory —— 否则 NT build 报
    # "No LiveDataClientFactory registered for SH"。--fake-quotes 不带 --paper
    # 同样要挂（2026-08-23：否则 HFT 策略 SubscribeQuoteTicks 失败）。
    if fake_quotes or paper or paper_real:
        from my_trader_pkg.sim.factories import PaperTradingDataClientFactory

        for _v in paper_data_factory_keys(
            _data_clients, fake_quotes=fake_quotes, paper_real=paper_real
        ):
            node.add_data_client_factory(_v, PaperTradingDataClientFactory)

    # 按 edition 注册通道工厂。edition_factories 来自 bootstrap_edition(),
    # 形如 {channel_id: callable}, callable() 返回 {"data": 工厂类, "exec": 工厂类}。
    #
    # 坑: 项目里有两个同名的 HuaxinLiveDataClientFactory ——
    # adapters.huaxin.factories 里的才是正式 NT 适配器工厂(继承
    # LiveDataClientFactory), python/huaxin_factory.py 那个是监控辅助工具,
    # 不能给 add_*_client_factory 用。edition_factories 这条路装载的是正式版。
    _channel_to_nt_client = {
        "huaxin": "HUAXIN",
        "xtquant_miniqmt": "XTQUANT",
        "ctp": "CTP",  # 期货通道（技术通道名 CTP 作 ClientId）
    }
    if edition_factories:
        for channel_id, factory_builder in edition_factories.items():
            nt_client_id = _channel_to_nt_client.get(channel_id, channel_id.upper())
            clients = factory_builder()
            data_factory = clients.get("data")
            exec_factory = clients.get("exec")
            if data_factory is not None and not fake_quotes:
                node.add_data_client_factory(nt_client_id, data_factory)
                logger.info(
                    "edition factory: %s (channel=%s) data 工厂已注册",
                    nt_client_id,
                    channel_id,
                )
            # 华鑫 exec 要求有带凭证的账户; xtquant 由 XTQUANT_TRADER_ENABLED
            # 自己守门, 所以这里允许无账户注册。
            # paper/paper-real: 不得注册真实通道 exec 工厂 (P0-1);
            # 撮合只走下方 Sandbox 工厂。
            if exec_factory is not None and live_exec_factory_allowed(
                paper=paper, paper_real=paper_real
            ):
                if nt_client_id == "HUAXIN" and not accounts_with_creds:
                    logger.info("HUAXIN exec 工厂未注册 (accounts_with_creds 为空)")
                else:
                    node.add_exec_client_factory(nt_client_id, exec_factory)
                    logger.info(
                        "edition factory: %s (channel=%s) exec 工厂已注册",
                        nt_client_id,
                        channel_id,
                    )
        # CTP 不在 edition enabled_channels 里, 单独补注册
        _register_ctp_factories(node, fake_quotes=fake_quotes, paper=paper, paper_real=paper_real)
    else:
        # edition 没加载出来, 最小权限只给 PAPER (Sandbox 本地撮合), 真实通道一个都不注册
        logger.critical(
            "edition_factories 为空（edition 未正确加载），fallback 仅注册 PAPER (Sandbox) 工厂；"
            "生产环境请检查 MT_LICENSE_KEY 配置"
        )
        # rc7 无旧 "PAPER" 通道工厂语义：沙箱按 venue 经 add_simulated_exec_client
        # 注册（paper / sidecar 分支），此处不注册。
        logger.warning(
            "edition 未加载：跳过 1.231 的固定 PAPER 工厂注册；"
            "沙箱仅由 paper/sidecar 泳道按 venue 模拟 exec client 注册"
        )

    # paper 模式（--paper）：撮合 exec 工厂 = NT 原生 Sandbox; 合成行情
    # data 工厂仅在 --fake-quotes 时注册 (真实行情走 edition 通道注册的
    # xtquant 数据客户端)。
    # 2026-08-21 接线补齐: Sandbox client 与合成行情 client 按标的交易所
    # venue (SH/SZ/BJ) 注册 —— NT build 按 config 键精确匹配 factory,
    # 旧固定 "PAPER" 键报 "No LiveExecClientFactory registered for SH"。
    if paper or paper_real:
        # 工厂来自装配决策：MC 恢复态是快照绑定派生类（**类名仍是 NT 原名**，
        # 否则 NT live/node_builder.py:246 的按名注入 portfolio 不生效），
        # 其余泳道是 NT 原生工厂（逐字段等于现状）。注册键必须与
        # `_exec_clients` 的键同源，否则 NT build 报
        # "No LiveExecClientFactory registered for <VENUE>"。
        # rc7 沙箱不是普通 exec factory：config 已摘出（见上方拆分），这里经
        # add_simulated_exec_client 注册；只登记、由 build() 统一构造。
        from my_trader_pkg.engine.sandbox_compat import native_factory

        _native_sandbox_factory = native_factory()
        _simulated_factory_obj = (
            _native_sandbox_factory()
            if isinstance(_native_sandbox_factory, type)
            else _native_sandbox_factory
        )
        for _v, _cfg in _simulated_exec_clients.items():
            node.add_simulated_exec_client(_v, _simulated_factory_obj, _cfg)
        logger.info(
            "rc7 paper 沙箱模拟 exec client 已注册: venues=%s factory=%s",
            list(_simulated_exec_clients),
            type(_simulated_factory_obj).__name__,
        )
    elif _paper_sidecar_keys:
        from my_trader_pkg.engine.sandbox_compat import native_factory

        _native_sandbox_factory = native_factory()
        _simulated_factory_obj = (
            _native_sandbox_factory()
            if isinstance(_native_sandbox_factory, type)
            else _native_sandbox_factory
        )
        for _v in _paper_sidecar_keys:
            node.add_simulated_exec_client(_v, _simulated_factory_obj, _simulated_exec_clients[_v])
        logger.info("rc7 纸交易 sidecar 沙箱模拟 exec client 已注册: %s", _paper_sidecar_keys)

    # StrategyBridgeActor 虽然干的是 actor 的活, 但它继承 NT Strategy(要用
    # submit_order / order_factory), 必须走 add_strategy。之前试过 add_actor:
    # Strategy._start 里调 self.order_factory.set_client_order_id_count(...) 时
    # order_factory 是 None, AttributeError 直接卡死 Trader.start。
    business_source.bind_strategy(bridge_actor)
    # Worker 重连后按 pending intent 查询耐久订单事实；必须接正式业务事实源，
    # 否则 ``_handle_query_position`` 恒返回 unknown，Worker 重连后永久暂停。
    bridge_actor.set_business_events(business_source.delivery)
    node.add_strategy(bridge_actor)

    # HFT 策略实例也走 add_strategy(不能进 config.strategies, 原因见上面
    # config 构造处), 且必须在 node.build() 之前加完
    for _hft_strat in _hft_strategies:
        business_source.bind_strategy(_hft_strat)
        node.add_strategy(_hft_strat)
    if _hft_strategies:
        logger.info(
            "HFT 策略已注入 TradingNode: %s",
            [getattr(getattr(s, "id", None), "value", str(s)) for s in _hft_strategies],
        )

    # NautilusBridgeActor 负责把 msgbus 上的 data.quotes.* / data.book.* /
    # events.order.* / events.position.* 桥到 EventBridge → IPC → web。
    # 少了它, xtdata 推进来的 QuoteTick 出不了 DataEngine, 前端 /api/quotes
    # 永远是空的(修过一次, 别删)。
    from my_trader_pkg.ipc.uds_connector import build_bridge_actors

    _bridge_instances = max(1, min(env_int("MT_NAUTILUS_BRIDGE_INSTANCES", 1), 16))
    for _bridge_actor in build_bridge_actors(
        bridge, num_instances=_bridge_instances, skip_quotes=fake_quotes
    ):
        _bridge_actor.set_business_events(business_source.delivery)
        node.add_actor(_bridge_actor)
    logger.info(
        "NautilusBridgeActor 已注入 (instances=%d, msgbus data.quotes.* → EventBridge)",
        _bridge_instances,
    )

    # 启动时把账户里已有持仓的行情也订上。以前只订策略标的, 隔夜底仓 / 其它
    # 策略遗留 / web 手动建的仓没行情, DailyLossGuard 和 NAVActor 算浮亏都按 0,
    # 深度浮亏风控根本看不见。默认开, MT_AUTO_SUBSCRIBE_POSITIONS=0 可关。
    # ENG-006: 走 env_enabled（TRUE/FALSE 全集，含 off），替代手工 "0"/"false"/"no"
    # 三元组（后者漏 "off"，显式 off 仍被启用）。
    if env_enabled("MT_AUTO_SUBSCRIBE_POSITIONS"):
        from my_trader_pkg.position.held_position_subscriber import HeldPositionSubscriber

        held_position_actor = HeldPositionSubscriber()
        held_position_actor.set_business_events(business_source.delivery)
        node.add_actor(held_position_actor)
        logger.info(
            "HeldPositionSubscriber 已注入（启动自动订阅持仓行情，消除非策略持仓的风控浮亏盲区）"
        )

    # #4739 对账产物审计（2026-09-05）：generate_missing_orders=False 只门控 position
    # 对账路径，订单/成交对账仍可能合成 strategy_id=EXTERNAL 的 FILLED 订单 + 推断
    # 成交写进 cache（上游修复仅在 NT 2.0.0rc4）。此 Actor 订阅 events.order.* 做
    # 侦测告警，不改引擎行为；默认开，MT_NT_RECON_ARTIFACT_AUDIT=0 可关。
    if env_enabled("MT_NT_RECON_ARTIFACT_AUDIT"):
        from my_trader_pkg.engine.reconciliation_audit import ReconciliationAuditActor

        reconciliation_actor = ReconciliationAuditActor()
        reconciliation_actor.set_business_events(business_source.delivery)
        node.add_actor(reconciliation_actor)
        logger.info(
            "ReconciliationAuditActor 已注入（#4739 对账产物实时审计：EXTERNAL 合成单成交即告警）"
        )

    # K 线聚合器从 SQLite 恢复上次的 bucket 状态: 同 bucket_ts 的 quote 接着
    # 累积, 跨边界自然滚到下个 bucket。metrics loop 每 30s 反向落一次盘。
    # 这段哪一步挂了都不影响引擎启动。
    try:
        from my_trader_pkg.market.kline_bar_aggregator import get_default_aggregator
        from my_trader_pkg.engine.persistence import KlineBarBucketRepo

        _records = KlineBarBucketRepo.load_all()
        if _records:
            _restored = get_default_aggregator().restore_from_records(_records)
            logger.info(
                "KlineBarAggregator 已从 SQLite 恢复 %d 个 (instrument, period) bucket",
                _restored,
            )
        # 顺手清掉 3 天前的旧 bucket(1d 的跨日就不会再命中, 1m/5m 作废更早)
        import time as _time

        _three_days_ago = int(_time.time()) - 3 * 86400
        _pruned = KlineBarBucketRepo.prune_older_than(_three_days_ago)
        if _pruned > 0:
            logger.info("kline_bar_buckets 已 prune %d 条 > 3 天的旧记录", _pruned)
    except Exception as e:
        logger.warning("KlineBarAggregator 启动期 restore 失败 (engine 继续): %s", e)

    # P-01（2026-09-15 持久化审计）: 维护清理接线 —— run_scheduled/purge_old_data
    # 此前全仓零生产调用方，nav/attribution/tca/daily_pnl 保留策略只存在于死代码
    # 链 → nav_snapshots 实测 315MB 无界增长。启动期清一次过期热数据（daily_pnl
    # 保留期在 purge_old_data 内独立为 max(keep, 365)，防误删 risk_query 252
    # 交易日默认回撤窗口（#5507 独立审计清偿后口径）。
    # 存储生命周期运行验收 2026-09-28 FIX-4: 启动期先备份再清理 —— 生产实证
    # 5 个 mc 引擎 09:28 启动各删 ~2000 行 nav（早于当日 15:35 备份），隔离
    # 演练亦证实备份失败时 purge 照删。统一不变式: 无有效备份不删数据。
    # 挂了不拦启动（与 kline restore 同容错语义）。
    try:
        from my_trader_pkg.engine.persistence import DatabaseMaintenance

        _startup_backup = DatabaseMaintenance.backup()
        _startup_verify = getattr(DatabaseMaintenance, "last_backup_verify", None)
        if not _startup_backup_allows_purge(_startup_backup, _startup_verify):
            logger.error(
                "启动期备份失败/可恢复性校验未过, 跳过启动期 purge "
                "(无有效备份不删数据; 15:35 维护窗重试)"
            )
        else:
            _purge_report = DatabaseMaintenance.purge_old_data()
            _purged_total = sum(_purge_report.values())
            if _purged_total > 0:
                logger.info("启动期持久化清理完成 (备份 %s): %s", _startup_backup, _purge_report)
    except Exception as e:
        logger.warning("启动期备份/清理失败 (engine 继续): %s", e)

    nav_actor = wire_nav_actor(
        node,
        bridge,
        enabled=NAVActorConfig().enabled,
        label="HFT NAV 估算",
    )

    # 条件单管理器接进 NT MessageBus, 移动止损 / 价格时间条件单 / OCO /
    # Bracket 才收得到行情和回报。add_actor 必须在 node 启动前做。
    conditional_actor = wire_conditional_order_actor(node, cond_mgr)
    if conditional_actor is not None:
        conditional_actor.set_business_events(business_source.delivery)

    # Phase 6（条件单 NT 迁移）：NT 侧桥 actor 注册。桥继承 NT Strategy
    # （submit_order/cancel_order/modify_order 原语 + events.order.* 事件流），
    # 必须走 add_strategy 且在 node.build() 之前；注册失败不拦启动——IPC
    # 创建入口 fail-closed 返回「未接线」说明。
    if nt_bridge_actor is not None:
        nt_bridge_actor.set_business_events(business_source.delivery)
        business_source.bind_strategy(nt_bridge_actor)
    wire_nt_conditional_bridge_actor(node, nt_bridge_actor)

    # 事件驱动 actor 组, MT_EVENT_DRIVEN_ENABLED=1 才真启用
    # ORCH-2 (2026-09-15 编排链审计): 裸 os.environ.get 统一收敛 env_str
    # (env_str 内部已 strip)。当前严格等价 —— 这 5 个 HX_* 推导键均未注册
    # ConfigSchema, get_str 原样回退 default; 未来注册进 schema 后 yaml 回退
    # 生效, 属 env_utils 契约语义而非行为回归。
    wire_event_driven_actors(
        node,
        enabled=env_str("MT_EVENT_DRIVEN_ENABLED", "") == "1",
        instruments_csv=env_str(
            "MT_EVENT_DRIVEN_INSTRUMENTS",
            env_str("MT_INSTRUMENTS", instruments[0] if instruments else ""),
        ),
        bar_type_str=env_str(
            "MT_EVENT_DRIVEN_BAR_TYPE",
            "1-MINUTE-LAST-INTERNAL",
        ),
        actors_csv=env_str(
            "MT_EVENT_DRIVEN_ACTORS",
            "price_breakout,volume_surge,indicator_cross",
        ).lower(),
        # 数值参数走 env_utils 解析, 环境变量填错不至于启动就 ValueError
        pb_lookback=env_int("MT_ED_PB_LOOKBACK", 20),
        vs_multiplier=env_float("MT_ED_VS_MULTIPLIER", 2.0),
        ic_fast=env_int("MT_ED_IC_FAST", 10),
        ic_slow=env_int("MT_ED_IC_SLOW", 30),
    )

    # rc7 合成合约投递源：必须在 node.build() **之前**登记（rc7 的 data client
    # 只能在 builder 阶段挂上）；节点 connect 期把 A 股 instrument 送入
    # DataEngine 落 cache，等价于 1.231 在 build 后的 Cache 直插。1.231 返回
    # False（走下方 _register_a_share_instruments 的 Cache.add_instrument）。
    _register_a_share_instrument_source(
        node,
        instruments,
        paper=paper,
        paper_real=paper_real,
        paper_sidecar=bool(_paper_sidecar_keys),
    )

    node.build()
    business_source.set_cache(node.cache)
    logger.info("HFT TradingNode build OK")

    get_market_data_view().set_cache(node.cache)

    # 条件单冷启动恢复：账本为主路径（ConditionalService.restore），
    # NT Cache 扫描仅作辅助对账。无 Redis backing 是正确默认。
    _cond_svc = getattr(dispatcher, "conditional_service", None)
    if _cond_svc is not None or nt_bridge_actor is not None:
        try:
            restore_nt_conditionals(
                manager=getattr(nt_bridge_actor, "manager", None),
                cache=node.cache,
                service=_cond_svc,
            )
        except Exception as _nt_restore_err:
            logger.warning(
                "条件单恢复接线调用异常（不阻断启动）: %s",
                _nt_restore_err,
            )

    # A 股合成 instrument 落 cache：1.231 在此直插 Cache.add_instrument；
    # rc7 已在 build 前登记投递客户端（见上方 _register_a_share_instrument_source），
    # 本调用在 rc7 上为 no-op（rc7 Cache 无 add_instrument 写入口）。
    # paper 模式带费率 (Sandbox 撮合佣金依赖 instrument.maker_fee/taker_fee)。
    _register_a_share_instruments(
        node,
        instruments,
        paper=paper,
        paper_real=paper_real,
        paper_sidecar=bool(_paper_sidecar_keys),
    )

    # 热配置 watcher。guard 们在 __init__ 里注册的回调靠它轮询触发, 这里补一次
    # 调用, 幂等; configs 不可用返回 False 也不拦启动
    from my_trader_pkg.engine.engine_assembly import wire_hot_config_reload

    wire_hot_config_reload()

    # A 股 venue alias(SH/SZ/BJ → 当前激活通道)。要等 node.build() 之后
    # _clients 填好了才能接; 运行时切通道走 CMD_TRADE_CHANNEL_SWITCH
    from my_trader_pkg.engine.engine_assembly import wire_venue_routing

    _venue_router = wire_venue_routing(node)
    if _paper_sidecar_keys and (
        _venue_router is None or "paper" not in getattr(_venue_router, "known_channels", ())
    ):
        logger.error(
            "纸交易 sidecar 已并入 exec 配置 %s，但 venue_router 未注册 paper；"
            "UI 切纸交易将被标灰。请检查 Sandbox 工厂是否在 node.build() 后建成。",
            _paper_sidecar_keys,
        )

    # 把 NT build 出的策略推到 dispatcher
    from my_trader_pkg.engine.engine_assembly import strategy_registry_key

    for strat in node.strategies():
        key = strategy_registry_key(strat)
        if key in strategies_by_name:
            base = key
            n = 2
            while key in strategies_by_name:
                key = f"{base}-{n}"
                n += 1
        strategies_by_name[key] = strat
    if strategies_by_name:
        logger.info("已注册策略到 dispatcher: %s", list(strategies_by_name.keys()))

    wire_strategy_marketplace(dispatcher)

    from my_trader_pkg.engine.kernel_snapshot import collect_kernel_snapshot

    # rc8 ``LiveNode.cache`` 在 ``run_async()`` 运行期读取直接抛 RuntimeError（官方要求
    # 用 run 前捕获的对象读状态）。provider 是运行期回调，必须绑此处捕获的 cache；
    # 否则内核页整页「采集失败 / 内核内省失败」（2026-12-09 现场）。
    try:
        _kernel_snapshot_cache = node.cache
    except Exception:
        _kernel_snapshot_cache = None
        logger.warning("启动期捕获 NT cache 失败，内核快照 cache 段将不可用", exc_info=True)
    dispatcher.set_kernel_snapshot_provider(
        lambda: collect_kernel_snapshot(node, cache=_kernel_snapshot_cache)
    )

    # 按账户捞 exec client
    exec_clients_by_account: dict[str, Any] = {}
    if accounts_with_creds:
        for acct in accounts_with_creds:
            cid = ClientId(acct["client_id"])
            ec = node_client_registry(node).get(cid)
            if ec is None:
                logger.warning(
                    "node.build() 后找不到 %s exec client；该账户跳过 wire",
                    acct["client_id"],
                )
                continue
            exec_clients_by_account[acct["id"]] = ec

    _assert_huaxin_execs_not_missing(
        exec_clients_by_account,
        accounts_with_creds,
        live_allowed=live_trading_allowed(),
    )

    # XTQUANT 开了的话也塞进去, 让它吃同一套 guard
    # _xt_ec 提到块外 —— B1-xtquant Phase 2 的算法 NT 路径回调注入
    # （SelfTrade 上下文 / max_inflight）复用同一客户端引用。
    _xt_ec: Any = None
    if _bigqmt_backend_selected() or xtquant_trader_enabled():
        _xt_cid = ClientId("XTQUANT")
        _xt_ec = node_client_registry(node).get(_xt_cid)
        if _xt_ec is not None:
            _xt_account_id = _register_xtquant_exec_for_guards(exec_clients_by_account, _xt_ec)
            logger.info(
                "XTQUANT exec client 已加入 guard 注入列表 (account_id=%s)",
                _xt_account_id,
            )
        # else: env 声明启用但 client 未建成 —— 由下方 _validate_xtquant_channel_wiring
        # 统一做 fail-closed / [ALERT] 处理 (装配审计 #1), 这里不再单独告警。

    # paper 模式（G5-b，2026-11-30 用户验收）：原生纸面运行面三相接线。
    # 【受审契约】tests/e2e/heavy/harness/stack.py 以 PAPER_RUN_SURFACE_EVIDENCE
    # 三条日志断言本运行面「已验收」；不再接受旧 fail-closed 拒启终态。
    # 边界（2026-11-12 裁决）：条件只含显式 paper / paper-real。
    # `_paper_sidecar_keys` 非空仅表示「注册了可在运行时切纸交易的 Sandbox exec
    # 配置」，启动期并未把 PAPER client 并入主 exec 集合，不构成 paper 运行面；
    # 而官方入口 run_xtquant_launcher 强制 MT_PAPER_SIDECAR=1 且不带 --paper，
    # 把 sidecar 计入会让发行版引擎必然拒启（#9853 收敛时扩大化的回归）。
    _paper_surface: PaperRunSurface | None = None
    if paper or paper_real:
        # 接管全部 NT Strategy（HFT 策略 + StrategyBridgeActor + 条件单桥）：paper
        # 运行面的下单路径不止策略本体，Worker/Web 的 intent 也经桥实例 submit_order，
        # 只接策略会留下无 guard 的旁路。
        _paper_surface = build_paper_run_surface(
            node=node,
            strategies=list(node.strategies()),
            instruments=instruments,
            simulated_venues=tuple(_simulated_exec_clients),
            risk_config=hx_risk_cfg,
            business_source=business_source,
        )
    # xtquant 装配交叉校验 (#1/#2): env 声明启用但 client 未建成时 fail-closed /
    # [ALERT]，把「以为在跑、实际没有」的静默失效在启动期暴露出来。
    _validate_xtquant_channel_wiring(node, fake_quotes=fake_quotes, paper_real=paper_real)

    # 这里不能直接 exec_clients_by_account[primary["id"]] —— XTQUANT_ONLY=1 时
    # 华鑫没账户, primary 落空, exec_client 变 None, 下面 AlgoExecutor 的 cb
    # 接不上, 算法切片全体静默 dry-run(踩过)。pick_primary_exec_client 会在
    # primary 不命中时 fallback 到 dict 里第一个可用的。
    from my_trader_pkg.engine.engine_assembly import pick_primary_exec_client

    exec_client = pick_primary_exec_client(
        exec_clients_by_account,
        primary["id"] if primary else None,
    )

    # AlgoExecutor 子单提交回调。历史 bug: _algo_submit_holder["cb"] 从 #69
    # 引入后一直没人赋值, TWAP/VWAP/ICEBERG/POV 每一片都走 cb is None 分支打
    # "[ALGO DRY-RUN]" 还返回 success=True —— web 上进度在涨、像在跑, 实际一笔
    # 真单都没发。现在接到 exec_client.submit_limit_order(过全套风控流水线 +
    # 实盘门控); dry-run 部署 exec_client 本来就是 None, cb 保持 None 不变。
    if exec_client is not None and hasattr(exec_client, "submit_limit_order"):
        _algo_submit_holder["cb"] = exec_client.submit_limit_order
        _set_algo_ready = getattr(dispatcher, "set_algorithm_submission_ready", None)
        if callable(_set_algo_ready):
            _set_algo_ready(True)
        logger.info("AlgoExecutor 子单提交回调已接线 → exec_client.submit_limit_order")
        # 切片节流: 算法切片都用同一个 strategy_id, 在 _pending_count_by_key
        # 里落同一个键, 给 AlgoExecutor 一个读数回调, 在途切片没消化完就先别发下一片
        if hasattr(exec_client, "_pending_count_by_key"):
            # submit_limit_order 内对算法切片硬编码 strategy_id="submit-limit-HX"
            _ALGO_PENDING_STRATEGY_ID = "submit-limit-HX"
            _ec_for_inflight = exec_client

            def _algo_get_inflight(symbol: str, side: str) -> int:
                key = (str(symbol), _ALGO_PENDING_STRATEGY_ID, str(side).upper().strip())
                try:
                    with _ec_for_inflight.with_data_lock():
                        return int(_ec_for_inflight._pending_count_by_key.get(key, 0))
                except Exception:
                    return 0

            _algo_max_inflight = int(getattr(exec_client, "_max_self_trade_pending", 3) or 3)
            algo_executor.configure_inflight_throttle(
                get_inflight_cb=_algo_get_inflight,
                max_inflight=_algo_max_inflight,
            )
            logger.info("AlgoExecutor 切片节流已接线（max_inflight=%d）", _algo_max_inflight)
        # 整手数来源: 入口拒非整手的 total_qty/display_qty, submitted_qty
        # 按整手取整后的实际受理量记账
        if hasattr(exec_client, "_get_lot_size"):
            try:
                algo_executor.configure_lot_size(exec_client._get_lot_size)
                logger.info("AlgoExecutor 整手数来源已接线（非整手拒单 + 实际量记账）")
            except Exception as e:
                logger.warning("AlgoExecutor configure_lot_size 接线失败（非致命）: %s", e)
    else:
        _set_algo_ready = getattr(dispatcher, "set_algorithm_submission_ready", None)
        if callable(_set_algo_ready):
            _set_algo_ready(False)
        logger.warning(
            "AlgoExecutor 子单提交回调未接线（exec_client 缺失或无 submit_limit_order），"
            "算法切片将继续 dry-run、不发真实子单"
        )

    # B1-xtquant Phase 2: xtquant 算法 NT 路径回调注入 + 算法注册。
    # 时序（ExecAlgorithm 陷阱清单，.venv 1.231 wheel 实证）：add_exec_algorithm
    # 须在 trader start 之前（trader 已启动只记 error 并 return）；此处位于
    # node.build() 之后、node.run_async()（内部 kernel.start → trader.start）之前，
    # 满足时序。母单由 BridgeActor 运行时提交（IPC cmd_algo_start 在引擎运行期
    # 到达），无 on_start 提交被 FSM 未 RUNNING 静默丢弃的竞态。
    # 回调选型见各注入项注释与 xtquant_algo_bridge 模块 docstring：
    #   quote_fn —— MarketDataView rich quote（与条件单/风控取价同源）；
    #   lot_size_fn —— XT-09 整手口径（主板 100 / 科创板 688 → 200）；
    #   inflight_fn —— NT Cache 中 ASHARE_EXEC 未了结子单计数（业务级节流，
    #                  系统级下单频率由 NT RiskEngine 双 Throttler 兜底）；
    #   exec_client —— 母单 SelfTrade 上下文（与普通单风险管线同源）。
    if xt_algo_bridge is not None:
        from my_trader_pkg.execution.xtquant_algo_bridge import (
            build_inflight_fn,
            xt_a_share_lot_size,
        )

        # max_inflight 对齐 xtquant 客户端 SelfTrade 同向挂单上限（C2-R 同款理由：
        # 切片在途数超过该上限会被 guard 拒单，节流上限必须与之同源）；
        # 客户端未接线时用默认 3。hasattr + 直读私有槽（避免棘轮 private_getattr
        # 债务：三参 getattr(x, "_私有名", 默认) 属跨对象裸读，禁止新增）
        _xt_algo_max_inflight = 3
        if _xt_ec is not None and hasattr(_xt_ec, "_max_self_trade_pending"):
            with contextlib.suppress(TypeError, ValueError):
                _xt_algo_max_inflight = int(_xt_ec._max_self_trade_pending or 3)
        xt_algo_bridge.configure(
            quote_fn=build_algo_quote_fn(),
            lot_size_fn=xt_a_share_lot_size,
            inflight_fn=build_inflight_fn(node.cache),
            max_inflight=_xt_algo_max_inflight,
            exec_client=_xt_ec,
            cache=node.cache,
        )
        logger.info(
            "xtquant 算法 NT 路径回调已接线（quote=MarketDataView rich quote / "
            "lot=XT-09 整手 / inflight=NT Cache 子单计数 / max_inflight=%d / "
            "SelfTrade exec_client=%s）",
            _xt_algo_max_inflight,
            "已注入" if _xt_ec is not None else "未注入(dry-run)",
        )
        wire_nt_exec_algo(node, xt_algo_bridge.algo)

    # 全局 PortfolioAccess 注入
    if exec_client is not None:
        try:
            from my_trader_pkg.position.portfolio_access import PortfolioAccess

            # NT Trader 没有公开的 portfolio 属性, 只能取 _portfolio
            PortfolioAccess.get_instance().set_portfolio_ref(lambda: node.trader._portfolio)
            # cache 也要给(和 Portfolio 内部是同一个实例),
            # 不然 _iter_portfolio_positions 拿不到
            PortfolioAccess.get_instance().set_cache_ref(lambda: node.cache)
        except Exception as e:
            logger.warning("PortfolioAccess 注入失败: %s", e)

    # PortfolioAccess 默认账户 + NAVActor 主账户绑定
    if exec_clients_by_account:
        _primary_acct_id = ""
        try:
            from my_trader_pkg.position.portfolio_access import PortfolioAccess

            if primary and isinstance(primary, dict) and primary.get("id"):
                _pid = str(primary["id"])
                # XTQUANT_ONLY 下 primary["id"] 可能是占位的 "default",
                # 不在 dict 里就别用
                if _pid in exec_clients_by_account:
                    _primary_acct_id = _pid
            if not _primary_acct_id:
                _primary_acct_id = next(iter(exec_clients_by_account))
            PortfolioAccess.get_instance().register_default_account(_primary_acct_id)
            if nav_actor is not None and hasattr(nav_actor, "update_account_id"):
                nav_actor.update_account_id(_primary_acct_id)
                logger.info("NAVActor 已绑定主账户 account_id=%s", _primary_acct_id)
        except Exception as _r34_err:
            logger.warning("NAVActor 主账户注入失败: %s", _r34_err)
    # DQ-XTA-6 追修 (24h 审计 2026-08-21): 护栏无条件化 —— 原实现挂在
    # nav_actor 装配分支内, NAVActor 禁用/装配失败正是「无通道/降级」场景,
    # 此时默认 Mock provider (is_available=True) 仍是全局 provider, 假 100 万
    # 余额穿透写 PA 槽污染所有 NAV 消费方。与 run_ai_service 同款无条件调用;
    # 幂等 (真实通道 provider 已注册则 no-op), dry-run 下资金视图显示
    # 「未就绪」而非伪造余额。
    try:
        from my_trader_pkg.adapters.common.fund_query import ensure_no_fake_default_provider

        ensure_no_fake_default_provider()
    except Exception as _dq6_e:
        logger.warning("DQ-XTA-6 护栏失败 (non-fatal): %s", _dq6_e)
    if nav_actor is not None and hasattr(nav_actor, "update_channel"):
        try:
            # 装配审计 #6: 通道改由 venue 路由的当前激活通道驱动, 而非按 env 布尔
            # 推导 —— 双通道(huaxin primary + xtquant)下旧逻辑绑
            # (华鑫账户, channel=XTQUANT) 会造成账户×通道错位, NAV 现金取空。
            from my_trader_pkg.execution.venue_router import current_channel as _current_channel

            _nav_ch = ""
            _active_ch = _current_channel()
            if _active_ch:
                _nav_ch = {
                    "huaxin": "HUAXIN",
                    "xtquant_miniqmt": "XTQUANT",
                    "ctp": "CTP",
                    "paper": "PAPER",
                }.get(_active_ch, _active_ch.upper())
            if not _nav_ch:
                # router 未就绪(无通道 client)时退到 env 推导, 保持原行为不作废。
                # ENG-009: 覆盖 CTP-only 部署 —— 无华鑫无 xtquant 时错绑 HUAXIN
                # 会导致 NAV 现金取空。
                _nav_ch = (
                    "XTQUANT"
                    if _bigqmt_backend_selected() or xtquant_trader_enabled()
                    else ("CTP" if env_bool("CTP_TRADER_ENABLED") else "HUAXIN")
                )
            nav_actor.update_channel(_nav_ch)
            # 账户与通道一致：XTQUANT 通道 → xtquant 账户 id (资金走 PA 共享缓存,
            # 槽键与 xttrader_callback._owning_account_id 同源)。
            if _nav_ch == "XTQUANT" and hasattr(nav_actor, "update_account_id"):
                if _bigqmt_backend_selected():
                    from my_trader_pkg.configs import get_config

                    _xt_acct = get_config().get_str(
                        "xtquant.bigqmt.account_id", DEFAULT_XTQUANT_ACCOUNT_ID
                    )
                else:
                    _xt_acct = env_str("XTQUANT_ACCOUNT_ID", DEFAULT_XTQUANT_ACCOUNT_ID)
                nav_actor.update_account_id(_xt_acct)
                logger.info("NAVActor 账户同步为 xtquant 账户 %s", _xt_acct)
            logger.info("NAVActor 已绑定通道 %s", _nav_ch)
        except Exception as _r35_err:
            logger.warning("NAVActor 通道注入失败: %s", _r35_err)

    # 横切消费方用的 client 超集(多一个 CTP)。per-account guard 还是走
    # exec_clients_by_account 子集, CTP 的 guard 由下面 _inject_ctp_* 单独挂。
    cross_cut_clients = _build_cross_cut_clients(node, exec_clients_by_account)

    # 紧急停机对所有 exec client 并发 cancel_all_pending —— 只传 primary 的话
    # 双通道时另一边的挂单会残留, 所以传整张 dict(含 CTP)。
    emerg_cb = None
    alert_cb = None
    if cross_cut_clients:
        emerg_cb, alert_cb = wire_emergency_stop_and_alert(
            node,
            bridge,
            cross_cut_clients,
            getattr(metrics_server, "registry", None),
        )
    # R8 工程债三项 §1（2026-09-07）：捕获守卫装配返回值供快照接线收集
    # （每账户 DLG/EPG 实例 + NEG 单例的家就在这里，EngineContext 生产从未 set）。
    _guards_by_account: dict[str, dict[str, Any]] | None = None
    if exec_clients_by_account:
        _guards_by_account = wire_multi_account_guards(
            node,
            exec_clients_by_account,
            hx_risk_cfg,
            bridge,
            dispatcher,
            algo_executor,
            emergency_stop_cb=emerg_cb,
            alert_cb=alert_cb,
            cond_order_manager=cond_mgr,
        )
    # execution callbacks 解锁 web 上的 close/reverse/cancel_all_orders,
    # 同样要喂含 CTP 的超集。注意 bridge 不再从这里透传 —— backtest 回调
    # 拆到下面无条件装配, 不受 cross_cut_clients 守卫约束。
    if cross_cut_clients:
        wire_execution_callbacks(cross_cut_clients, dispatcher)

    # R8-A-2 (2026-09-21): 公司行为 → 条件单自动失效接线。除权成功后同标的活跃
    # 条件单须失效（绝对触发价/成交锚点按除权前口径定价, 除权日会误触发或失效）。
    # 宿主 invalidate_instrument 此前全仓零生产调用方 —— 不接线则该保护形同虚设。
    wire_corporate_action_conditional_invalidation(
        cross_cut_clients, dispatcher.conditional_service
    )

    # 2026-08-04 P0 修复: backtest_run/backtest_cancel 回调必须无条件注入
    # dispatcher。此前它藏在 wire_execution_callbacks 内部且被上面的
    # `if cross_cut_clients:` 守卫罩住 —— fake-quotes/无券商凭证 dev 模式下
    # cross_cut_clients 为空 dict → 整段跳过 → web 回测提交立即 FAILED
    # (「回测暂不可用：理论上 dispatcher 启动时已注入此回调」)。
    # backtest 回调只依赖 bridge 不依赖任何 exec client, 故移出守卫
    # (仅保留 bridge is not None 判空)。
    wire_backtest_callbacks(dispatcher, bridge)

    # CTP 的三道风控 + web 持仓发布, 单独挂(原因见各函数 docstring)
    _inject_ctp_margin_guard(node)
    _inject_ctp_daily_loss_guard(node, emergency_stop_cb=emerg_cb, alert_cb=alert_cb)
    _inject_ctp_engine_position_guard(node)
    _inject_ctp_position_publisher(node, bridge)
    # 都挂完了再统一兜底: 说好启用 CTP 但 client 不在就 fail-fast
    _assert_ctp_client_present_if_enabled(node, paper=paper, paper_real=paper_real)
    # CTP 连接健康快照接 cmd_infra_health, web 能看断线计数和降级状态
    _ctp_ec_for_health = node_client_registry(node).get(ClientId("CTP"))
    if _ctp_ec_for_health is not None:
        from my_trader_pkg.engine.engine_assembly import wire_ctp_connection_health_provider

        wire_ctp_connection_health_provider(dispatcher, _ctp_ec_for_health)

    # 各守卫装配会重绑PA引用；完成这些接线后才为替换式持仓同步提供成熟证明。
    # trader运行表示kernel已越过启动对账/初始化，不代表券商重连全量水位。
    from my_trader_pkg.position.portfolio_access import PortfolioAccess

    # rc8 ``LiveNode.cache``/``portfolio`` 是 pyo3 属性：**run_async 运行期读取直接
    # 抛 RuntimeError**（官方提示「用 run_async 之前捕获的 cache/portfolio 读状态」）。
    # PA 引用是在运行期被 NAVActor/metrics/守卫**反复求值**的回调，必须绑到此处
    # （run 前）捕获的同一对象，不能在闭包里延迟读 node 属性 —— 否则 G5-b paper
    # 守卫在首单检查读 PA 持仓时拿到 RuntimeError，全天下单被拒（2026-11-30 实测）。
    _pa_cache = node.cache
    _pa_portfolio = node.portfolio
    PortfolioAccess.get_instance().set_portfolio_ref(
        lambda: _pa_portfolio,
        # rc7 LiveNodeAssembly.is_running（``LiveNode.is_running`` 单路径），
        # 保持 R2F 桩契约 ``SimpleNamespace(is_running=...)`` 不变。
        snapshot_ready=lambda: node.is_running,
        cache_ref=lambda: _pa_cache,
    )

    if exec_client is not None:
        wire_position_feed_to_bridge(bridge)
        wire_quote_degradation_provider(dispatcher, exec_client)

    # O-2 (audit 2026-09-17): xtquant 行情通道健康快照接 cmd_infra_health(新段
    # xtdata_channel)。xtquant 无 tier 分级降级语义, 故走独立段而非 quote_degradation;
    # 纯可观测、失败不拦启动。合成行情(--fake-quotes)下 data 工厂被跳过, 不注入。
    _xt_dc_for_health = None
    if not fake_quotes:
        _xt_dc_for_health = node_client_registry(node, kind="data").get(ClientId("XTQUANT"))
        if _xt_dc_for_health is not None:
            _bind_data_port = getattr(exec_client, "bind_data_port", None)
            if callable(_bind_data_port):
                _bind_data_port(_xt_dc_for_health)
            from my_trader_pkg.engine.engine_assembly import (
                wire_xtdata_channel_health_provider,
            )

            wire_xtdata_channel_health_provider(dispatcher, _xt_dc_for_health)

    from my_trader_pkg.strategy_support.attribution import (
        engine as _attr_engine,
    )  # metrics_tick_loop 要用

    # fake-quotes 合成行情改由 PaperTradingMarketDataClient 内部 SimQuoteSource
    # 供给 NT DataEngine + quote_bus → Web。不再另起独立 SimQuoteSource
    # （双源会让 Web 与策略看到两套随机游走）。metrics 心跳用占位 running=True，
    # 与 --fake-quotes --paper 同口径（sim_source 恒 None 时由 paper 分支判定）。
    sim_source: Any = None
    if fake_quotes and not paper:
        sim_source = _SyntheticQuoteHeartbeat()
        logger.info(
            "fake-quotes: SimQuoteSource 已启动，合成行情经 NT DataEngine + IPC 推送 (%d 标的)",
            len(instruments) or 1,
        )

    # G3-5 (2026-09-06): 引擎主循环每轮经 metrics_tick_loop 确认 PIM 存活
    # （心跳 ack）。单例幂等 —— 与 B20 启动点 get_process_integrity_monitor()
    # 返回同一实例；PIM 未启动时 ack 只重置计时器, 无副作用。
    try:
        from my_trader_pkg.engine.process_integrity_monitor import (
            get_process_integrity_monitor as _get_pim_for_ack,
        )

        _pim_liveness_ack = _get_pim_for_ack().heartbeat_ack
    except Exception as _ack_e:
        logger.debug(f"PIM heartbeat_ack 注入失败 (non-fatal): {_ack_e}")
        _pim_liveness_ack = None

    # R10-A-3 方案 A（2026-09-22 第十轮复核）：盘前「今日数据就绪」汇总 ——
    # EOD 漂移闸 + 池快照新鲜度 + 开盘基线存在性 + 行情连通，四项聚合成一条
    # WARNING + 主动告警。**只补信息不拦启动**（方案 A 与 fail-closed 的分界：
    # 先积累客户机真实数据，再决定是否升级为 B/C 档）。汇总自身异常不阻断启动。
    try:
        from my_trader_pkg.engine.readiness_summary import log_readiness_summary

        log_readiness_summary(data_client=_xt_dc_for_health)
    except Exception as _ready_e:
        logger.debug(f"盘前就绪汇总接线失败 (non-fatal): {_ready_e}")

    # 周期任务们
    metrics_task = asyncio.create_task(
        metrics_tick_loop(
            bridge=bridge,
            strategies_by_name=strategies_by_name,
            exec_client=exec_client,
            sim_source=sim_source,
            attribution_engine=_attr_engine,
            fake_quotes=fake_quotes,
            paper_trading=paper,
            paper_real=paper_real,
            liveness_ack=_pim_liveness_ack,
        ),
        name="hft_metrics_loop",
    )

    # EOD dump: 收盘后(14:55+)把 query_trades / query_all_positions 落盘给
    # 对账脚本用, 只在真实盘开。live 判定要取三通道并集 ——
    # live_trading_allowed() 只认华鑫, XTQUANT_ONLY / CTP-only 实盘得另查
    # （ENG-014: 与启动互斥闸三通道口径一致）。
    eod_dump_live = (
        live_trading_allowed()
        or env_truthy_strict_one("XTQUANT_ALLOW_LIVE_TRADING")
        or env_truthy_strict_one("CTP_ALLOW_LIVE_TRADING")
    )
    eod_dump_task: asyncio.Task[None] | None = None
    if exec_client is not None and not fake_quotes and eod_dump_live:
        eod_dump_task = asyncio.create_task(
            eod_dump_loop(exec_client=exec_client),
            name="hft_eod_dump_loop",
        )
    else:
        logger.info(
            "eod_dump_loop 未启用 (exec_client=%s, fake_quotes=%s, live=%s)",
            exec_client is not None,
            fake_quotes,
            eod_dump_live,
        )

    # P-1 (2026-09-15): SQLite 日度维护（backup/purge/vacuum/integrity）进引擎
    # 主循环 —— DatabaseMaintenance.run_scheduled 此前零生产调用方，单通道
    # Windows 发行终端无外部调度器，nav_snapshots 等表无限增长。默认开启，
    # MT_DB_MAINTENANCE_ENABLED=0 可关（与交易模式无关，dry-run 也要维护）。
    db_maint_worker: threading.Thread | None = None
    db_maint_stop: threading.Event | None = None
    if env_bool("MT_DB_MAINTENANCE_ENABLED", True):
        # S1-F1（存储生命周期运行验收 2026-09-28）: 维护触发器独立线程化 ——
        # 生产实证引擎事件循环冻结 3.5h+ 时, 寄生 asyncio 任务的 15:35 维护窗口
        # 全数静默丢失。线程内直接执行 run_scheduled（同步 SQLite IO）。
        # 2026-09-29 独立审计 P2-1: 必须把 stop_event 交出去 —— 此前生产调用不传，
        # worker 内部自建 Event 无人置位 ⇒ 关停 join 必然超时，守护线程继续在
        # node.stop()/atexit 期间跑维护轮（备份已改原子发布，无截断残片风险）。
        db_maint_stop = threading.Event()
        db_maint_worker = start_db_maintenance_worker(stop_event=db_maint_stop)
    else:
        logger.info("db_maintenance_worker 未启用 (MT_DB_MAINTENANCE_ENABLED=0)")

    # R10-C-1（2026-09-22 第十轮复核）：宿主电源守夜 —— 启动即阻止系统空闲睡眠，
    # 并周期以 wall/monotonic 增量差检测「刚睡醒」（客户机交易时段睡眠会让条件单
    # TIME_AT 迟到静默触发、行情断流窗口无追平、批任务错过即跳）。dry-run 也开
    # （睡眠约束与交易模式无关，纯本机行为）。MT_PREVENT_SYSTEM_SLEEP=0 只关约束，
    # 睡醒检测仍生效。
    power_guard_task = asyncio.create_task(
        power_guard_loop(),
        name="hft_power_guard_loop",
    )

    # R10-C-2（2026-09-22 第十轮复核）：条件单行情盲区守望 —— 断流期间没有回调可等，
    # 「行情断了」只能由定时器发现（ConditionalOrderManager.on_quote 记账 + 本循环判
    # 跳变）。进入/退出盲区各发一次告警：客户此前看到「条件单还在」，实际保护已在盲区。
    # 阈值 MT_CONDITIONAL_QUOTE_STALE_SEC（默认 60s，<=0 关闭监视）。
    cond_quote_health_task = asyncio.create_task(
        conditional_quote_health_loop(),
        name="hft_conditional_quote_health_loop",
    )

    # R10-B-2 / R10-C-5（2026-09-22 第十轮复核）：主机资源水位守护 —— 覆盖 state_db/
    # 日志/EOD 盘 + **QMT 行情缓存盘**（此前完全不在监控面内）+ 运行期内存。
    # 进入低水位/恢复各一次告警（跳变语义）；MT_RESOURCE_GUARD_ENABLED=0 可关。
    resource_guard_task = asyncio.create_task(
        resource_guard_loop(),
        name="hft_resource_guard_loop",
    )

    # R10-C-4（2026-09-22 第十轮复核）：本机时钟漂移守望 —— 以交易所最新 tick
    # ts_event 与本地墙钟之差的最小值逼近钟差，连续超阈值才判「疑似漂移」
    # （防把行情积压误报成钟漂）。探测样本取订阅标的前 10 个。
    clock_drift_task = asyncio.create_task(
        clock_drift_guard_loop(
            instruments=list(instruments or ()),
            data_client=_xt_dc_for_health,
        ),
        name="hft_clock_drift_guard_loop",
    )

    # R6-02/R6-03（2026-09-21 第六轮功能缺口）：合规报备自检 + 审计流异常检测接线。
    # 二者此前均「实现完整但零生产调用」（孤儿资产），此处最小侵入接入引擎生命周期。
    # 全部 fail-safe：接线自身异常只记日志、绝不阻断引擎；enforce/关闭语义在各模块内部。
    compliance_loop_task: asyncio.Task[None] | None = None
    audit_stream_analyzer = None

    def _r6_send_alert(category: str, message: str, *, level: str = "warning") -> None:
        with contextlib.suppress(Exception):
            from my_trader_pkg.adapters.alert_notifier import send_alert

            send_alert(
                title=f"[{category}] 运行时自检告警",
                message=message,
                level=level,
                category=category,
            )

    from my_trader_pkg.engine.audit_stream_watch import start_audit_stream_analyzer
    from my_trader_pkg.engine.compliance_watch import (
        ComplianceFilingBlocked,
        compliance_reminder_loop,
        run_startup_compliance_check,
    )

    # R6-02：启动合规报备自检（默认非阻断；HX_COMPLIANCE_FILING_ENFORCE=1 才 fail-closed）
    r6_startup_blocking: list[str] = []
    try:
        _r6_startup = run_startup_compliance_check(emit=lambda c, m: _r6_send_alert(c, m))
        r6_startup_blocking = list(_r6_startup.get("blocking") or [])
    except ComplianceFilingBlocked:
        raise  # enforce=1 fail-closed 必须传播以阻断启动（默认关，正常不触发）
    except Exception as e:  # BLE001 已在 ruff ignore 列表
        logger.warning("R6-02 合规报备自检异常 (non-fatal): %s", e)
    if env_bool("MT_COMPLIANCE_WATCH_ENABLED", True):
        compliance_loop_task = asyncio.create_task(
            compliance_reminder_loop(
                interval_seconds=float(env_int("MT_COMPLIANCE_WATCH_INTERVAL_SEC", 3600)),
                emit=lambda c, m: _r6_send_alert(c, m),
                # 启动自检已 emit 过的条目传给 loop 当基线（防双发 + 周期不重发；
                # 2026-09-21 独立审计修复：恒定 blocking 每小时轰炸 6 通道的问题）
                initial_blocking=r6_startup_blocking,
            ),
            name="hft_compliance_reminder_loop",
        )

    # R6-03：审计流分析器（报撤单频率/下单节奏异常检测），tail dyn_audit JSONL；
    # MT_AUDIT_STREAM_ANALYZER_ENABLED=0 可关，启动失败返回 None（fail-safe）。
    try:
        audit_stream_analyzer = start_audit_stream_analyzer(
            on_alert=lambda a: _r6_send_alert(
                "audit_anomaly",
                f"审计流异常: rule={a.get('rule')} window={a.get('window', '')} detail={a}",
            ),
        )
    except Exception as e:  # BLE001 已在 ruff ignore 列表
        logger.warning("R6-03 审计流分析器接线异常 (non-fatal): %s", e)

    # R6-07：数据保留 fail-visible 闸——quotes 录制 / lakehouse 启用但未配保留策略时
    # 告警（把“启用即踩”变成“启用即告警”）；sweep_quotes_retention / 巡检原语已备。
    try:
        from my_trader_pkg.market.data_retention import retention_guard_warnings

        for _r6_w in retention_guard_warnings(
            quotes_recording=env_bool("MT_RECORD_QUOTES", False),
            quotes_keep_days=env_int("MT_LAKEHOUSE_QUOTES_KEEP_DAYS", 0) or None,
            lakehouse_enabled=env_bool("MT_LAKEHOUSE_ENABLED", False),
            lakehouse_retention_configured=env_int("MT_LAKEHOUSE_RETENTION_DAYS", 0) > 0,
        ):
            logger.warning("[R6-07] 数据保留闸: %s", _r6_w)
            _r6_send_alert("data_retention", _r6_w)
    except Exception as e:  # BLE001 已在 ruff ignore 列表
        logger.warning("R6-07 数据保留闸接线异常 (non-fatal): %s", e)

    # R8 工程债三项 §1.4/§1.5（2026-09-07）：守卫易失态快照接线（v2，审计
    # blocker 修复：EngineContext 生产从未 set，改从装配真实家收集 ——
    # 每账户 DLG/EPG（wire_multi_account_guards 返回值）+ NEG/FF 单例 +
    # 每 exec client 的 CB，账户后缀键）—— wire（guard: 前缀键空间，单写方
    # 一律走 snapshot_all 带代际单事务）+ startup_restore（分级：熔断器键
    # 恢复失败=拒启、其余守卫=告警降级继续，§1.5c）+ SnapshotDaemon 周期
    # 快照（MT_GUARD_SNAPSHOT_INTERVAL_SEC，默认 15s，§1.5b 独立 env）。
    # 熔断器拒启 = 资金安全红线（防「重启洗熔断」），故该路径 fail-fast；
    # 拒启时不得再 snapshot_all（防用全新态覆盖 DB 拒启证据，审计 B2）；
    # 接线基础设施自身的意外异常 non-fatal（守卫态按全新启动，日志暴露）。
    guard_snapshot_daemon: Any | None = None
    if env_bool("MT_GUARD_SNAPSHOT_ENABLED", True):
        try:
            from my_trader_pkg.engine.engine_snapshot import get_engine_snapshot
            from my_trader_pkg.engine.engine_snapshot_wiring import (
                SnapshotDaemon,
                build_guard_snapshot_entries,
                mark_guard_snapshot_active,
                startup_restore,
                wire_guard_entries,
            )

            _guard_snap = get_engine_snapshot()
            _guard_entries = build_guard_snapshot_entries(
                _guards_by_account, exec_clients_by_account
            )
            _guard_providers = wire_guard_entries(_guard_snap, _guard_entries)
            _guard_restore_ok = startup_restore(_guard_providers, _guard_snap)
            if _guard_providers and not _guard_restore_ok:
                logger.critical("守卫快照恢复失败(熔断器键) —— 按分级恢复策略拒绝启动")
                raise RuntimeError(
                    "guard snapshot restore failed on critical key (circuit_breaker)"
                )
            if _guard_providers:
                _guard_interval = env_float("MT_GUARD_SNAPSHOT_INTERVAL_SEC", 15.0)
                guard_snapshot_daemon = SnapshotDaemon(
                    _guard_snap, _guard_providers, interval_s=_guard_interval
                )
                guard_snapshot_daemon.start()
                mark_guard_snapshot_active()
                logger.info(
                    "守卫快照已接线并启动周期快照 (%d providers, interval=%ss, restore=%s)",
                    len(_guard_providers),
                    _guard_interval,
                    "ok" if _guard_restore_ok else "degraded",
                )
            else:
                logger.info("守卫快照接线: 装配无可快照守卫(全新启动, 无历史恢复)")
        except RuntimeError:
            raise
        except Exception as e:
            logger.error("守卫快照接线失败 (non-fatal, 守卫态按全新启动): %s", e)

    # 策略状态持久化。NT 自带的 save_state/load_state 要 Redis CacheDatabase,
    # 本部署没配(内存 cache 重启就没了), 改用 EngineSnapshot(SQLite)直连策略的
    # on_save/on_load: 启动恢复当日快照, 30s 一存, 优雅关停再补一存。
    strategy_state_task: asyncio.Task[None] | None = None
    if _hft_strategies:
        try:
            _restored = restore_hft_strategy_states(_hft_strategies)
            if _restored:
                logger.info("盘中重启: 已恢复 %d 个策略的当日状态", _restored)
        except Exception as e:
            logger.error("策略状态恢复异常, 全部按全新启动: %s", e)
        strategy_state_task = asyncio.create_task(
            strategy_state_snapshot_loop(_hft_strategies),
            name="hft_strategy_state_loop",
        )

    # B13 日内持续对账：每 30s 比对引擎持仓与券商持仓
    async def _intraday_reconcile_loop() -> None:
        """B13 日内对账周期任务."""
        try:
            from my_trader_pkg.common.dyn_audit import get_dyn_audit_emitter
            from my_trader_pkg.reconciliation.intraday_position_reconcile import (
                IntradayPositionReconciler,
            )

            reconciler = IntradayPositionReconciler(emitter=get_dyn_audit_emitter())
            # R2F-305（2026-08-17）：日志与实际对齐——核对周期由本外层
            # async 循环 30s 驱动（reconciler 自身后台循环未启动）。
            logger.info("B13 IntradayPositionReconciler 已启动 (tick=30s, 外层循环驱动)")
            # BUG-XTC-101（XTC 一轮，2026-08-18）：柜台侧取数通道探测 ——
            # xtquant 走 D14 统一格式 query_counterparty_positions（已是
            # EodReconciler 口径，eod_dump 同源），华鑫走 query_all_positions
            # + convert_position_records。两者皆无（dry-run/paper/fake 预期
            # 形态）时显式登记降级，不再每 30s 静默 continue。
            _cp_kind = _b13_counterparty_query_kind(exec_client)
            if _cp_kind is None:
                logger.info(
                    "B13 盘中对账降级: exec_client=%s 无柜台持仓查询能力 "
                    "(dry-run/paper/fake 预期形态)，本会话跳过柜台比对",
                    type(exec_client).__name__ if exec_client is not None else "None",
                )
            # BUG-XTC-105（XTC 一轮 / XTCS-037）：查询连续失败计数 —— 盘中对账
            # 停摆（如断连整天）此前零观测（debug 静默）。每 10 连败 warning、
            # 30 连败（15min）critical 告警一次，成功即复位。
            _b13_fail_streak = 0
            while True:
                await asyncio.sleep(30)
                try:
                    # 从 NT cache 获取引擎侧持仓（同 iid 多仓位按净额累加，
                    # ENG-002 伴随修复：覆盖写会把跨策略多仓读成单个仓位的量）
                    engine_positions: dict[str, float] = {}
                    if node is not None and hasattr(node, "cache"):
                        for pos in node.cache.positions():
                            iid = str(pos.instrument_id)
                            engine_positions[iid] = engine_positions.get(iid, 0) + int(pos.quantity)
                    # ENG-002（2026-08-16）：柜台侧接线 —— 旧实现恒传空 dict
                    # 对空气对账，threshold=0 下本地任何非零持仓每 30s 刷一条
                    # ERROR 级 POSITION_MISMATCH 假差异。现改为：按探测到的
                    # 通道查询真实柜台持仓比对；查询能力缺失（dry-run/paper/
                    # fake）或查询失败时跳过本 tick，绝不编造差异。
                    if _cp_kind is None:
                        continue
                    counterparty = await _b13_fetch_counterparty_positions(
                        exec_client, _cp_kind, timeout=10.0
                    )
                    if counterparty is None:
                        _b13_fail_streak += 1
                        if _b13_fail_streak % 10 == 0:
                            logger.warning(
                                "B13 盘中对账查询连续失败 %d 次（对账停摆风险）",
                                _b13_fail_streak,
                            )
                        if _b13_fail_streak == 30:
                            with contextlib.suppress(Exception):
                                from my_trader_pkg.adapters.alert_notifier import send_alert

                                send_alert(
                                    title="B13 盘中持仓对账停摆 (15 分钟无成功查询)",
                                    message=(
                                        f"exec_client={type(exec_client).__name__} "
                                        f"连续 {_b13_fail_streak} 次 30s tick 查询失败，"
                                        "盘中持仓核对覆盖为 0，请排查柜台连接/查询链路。"
                                    ),
                                    level="critical",
                                    category="reconcile",
                                )
                        continue
                    _b13_fail_streak = 0
                    reconciler.reconcile_once(engine_positions, counterparty)
                except Exception as e:
                    # R2F-305（2026-08-17）：tick 级异常从 debug 提到 warning——
                    # 盘中对账持续失败属功能停摆，默认日志级别必须可见（查询
                    # 失败跳过属有意行为，保持 debug 不变）。
                    logger.warning("B13 reconcile tick 异常（对账停摆风险）: %s", e)
        except Exception as e:
            logger.warning("B13 日内对账启动失败 (non-fatal): %s", e)

    # B14 运行时不变量检查：每 10s 检查核心不变量
    async def _runtime_invariant_loop() -> None:
        """B14 运行时不变量检查周期任务."""
        try:
            from my_trader_pkg.common.dyn_audit import get_dyn_audit_emitter
            from my_trader_pkg.engine.runtime_invariant_checker import RuntimeInvariantChecker

            emitter = get_dyn_audit_emitter()
            checker = RuntimeInvariantChecker(emitter=emitter)
            # 注册核心不变量。ENG-017（2026-08-16）：旧实现 `emit_count >= 0` /
            # `current_seq >= 0` 对非负计数器恒真（占位凑数）；改为带状态的
            # 单调性检查 —— 两次观测之间计数器不得倒退（倒退=审计流异常）。
            _prev_emit = [emitter.emit_count]
            _prev_seq = [emitter.current_seq]

            def _emit_count_monotonic() -> bool:
                cur = emitter.emit_count
                ok = cur >= _prev_emit[0]
                _prev_emit[0] = cur
                return ok

            def _seq_monotonic() -> bool:
                cur = emitter.current_seq
                ok = cur >= _prev_seq[0]
                _prev_seq[0] = cur
                return ok

            checker.register("emit_count_monotonic", _emit_count_monotonic)
            checker.register("write_fail_bounded", lambda: emitter.write_fail_count < 1000)
            checker.register("seq_monotonic", _seq_monotonic)
            logger.info("B14 RuntimeInvariantChecker 已启动 (3 invariants, interval=10s)")
            while True:
                await asyncio.sleep(10)
                try:
                    checker.check_all()
                except Exception as e:
                    logger.debug("B14 invariant check error: %s", e)
        except Exception as e:
            logger.warning("B14 运行时不变量检查启动失败 (non-fatal): %s", e)

    # D-2 (audit 2026-08-15, D 组预审): NEG 事后硬限制周期检查 —— check_all_limits
    # 此前全库无生产调用方（死接线），盘中被动越线（回撤/敞口超限不伴随新单）无
    # 任何评估与告警路径。周期调用让"被动越线 → breach 评估 → 告警"链路复活；
    # NEG 单例未启用时 zero-cost 早退。
    async def _neg_periodic_check_loop() -> None:
        """NEG 事后硬限制周期检查（30s）。"""
        try:
            from my_trader_pkg.risk.net_exposure_guard import get_net_exposure_guard

            _neg = get_net_exposure_guard()
            while True:
                await asyncio.sleep(30)
                try:
                    _neg.check_all_limits()
                except Exception as e:
                    logger.warning("D-2 NEG check_all_limits 周期检查异常: %s", e)
        except Exception as e:
            logger.warning("D-2 NEG 周期检查启动失败 (non-fatal): %s", e)

    neg_check_task = asyncio.create_task(_neg_periodic_check_loop(), name="hft_d2_neg_check")
    instrument_names_task = asyncio.create_task(
        instrument_name_refresh_loop(instruments), name="hft_instrument_names"
    )

    # B-20 清偿 (2026-09-14): 执行质量指标周期落盘 —— 修复 ExecQualityAggregator
    # 零消费（flush_once 全库无生产调用方, audit_daily_metrics 的 EXEC_QUALITY
    # 行恒空、日报滑点/撤单率空行）。每 300s 聚合一次（UPSERT 日级行, 开销可忽略;
    # 无有效滑点样本时 flush_once 内部跳过落盘, 不写假绿 0.00）。
    # 与 B3 审计 SQLite 双写接线 (#2775/#2817 写入端漏接线) 同型教训。
    async def _exec_quality_agg_loop() -> None:
        """B20 执行质量指标周期落盘 (300s)."""
        try:
            from my_trader_pkg.execution.exec_quality_aggregator import (
                get_exec_quality_aggregator,
            )

            agg = get_exec_quality_aggregator()
            while True:
                await asyncio.sleep(300)
                try:
                    agg.flush_once()
                except Exception as e:
                    logger.warning("B20 exec quality agg 周期落盘异常: %s", e)
        except Exception as e:
            logger.warning("B20 执行质量聚合器启动失败 (non-fatal): %s", e)

    exec_quality_agg_task = asyncio.create_task(
        _exec_quality_agg_loop(), name="hft_exec_quality_agg"
    )

    # E-B1/E-B3 风控心跳（工厂实现与可注入参数说明见 build_risk_heartbeat_loop；
    # 审计 F-005: 闭包抽出为模块级工厂, 接线可测）。
    # 工厂返回异步函数（测试侧同为 loop_fn() 契约），此处须调用取协程——
    # 漏 () 会把普通函数交给 create_task，引擎启动即 TypeError 崩溃。
    risk_heartbeat_task = asyncio.create_task(
        build_risk_heartbeat_loop(bridge, node)(), name="hft_e_risk_heartbeat"
    )

    reconcile_task = asyncio.create_task(_intraday_reconcile_loop(), name="hft_b13_reconcile")
    invariant_task = asyncio.create_task(_runtime_invariant_loop(), name="hft_b14_invariant")

    # B3 审计 SQLite 双写接线（2026-08-28 审计 B1）：#2775/#2817 上线时写入端
    # 漏接线（install_sqlite_sink 无任何生产调用方），audit_events 表恒空 →
    # /api/audit/events|stats 静默恒空。引擎侧一次性安装；失败 non-fatal
    # （emitter 仍写 JSONL）。atexit 兜底 flush 缓冲尾量。
    try:
        from my_trader_pkg.common.dyn_audit import get_dyn_audit_emitter
        from my_trader_pkg.common.dyn_audit_sqlite import install_sqlite_sink

        _audit_sink = install_sqlite_sink(get_dyn_audit_emitter())
        atexit.register(_audit_sink.flush)
        logger.info("B3 审计 SQLite 双写已接线 (audit_events 表)")
    except Exception as e:
        logger.warning("B3 审计 SQLite 双写接线失败 (audit API 将恒空): %s", e)

    # B20 进程运行时完整性监控（R2F-401，2026-08-17）：接线 #2815 引入后
    # 从未运行的本体——心跳丢失（CRITICAL）/内存超限/线程爆炸检测 +
    # 进程退出审计。daemon 线程自管周期，不占 async 任务槽；启动失败
    # non-fatal（监控缺席不得阻断引擎启动）。
    # 双计时器（R8 工程债三项设计稿 §2，2026-09-07）：seq 侧（事件流停滞）
    # 与 ack 侧（主循环 stall）独立超时；单例 emitter 缺位补挂见
    # get_process_integrity_monitor docstring（ack 注入点先建单例的 P2 修复）。
    try:
        from my_trader_pkg.common.dyn_audit import get_dyn_audit_emitter
        from my_trader_pkg.engine.process_integrity_monitor import get_process_integrity_monitor

        _seq_timeout = env_float("MT_PIM_SEQ_TIMEOUT_SEC", 90.0)
        _loop_timeout = env_float("MT_PIM_LOOP_TIMEOUT_SEC", 90.0)
        _pim = get_process_integrity_monitor(
            emitter=get_dyn_audit_emitter(),
            seq_timeout_sec=_seq_timeout,
            loop_timeout_sec=_loop_timeout,
        )
        _pim.start()
        logger.info(
            "B20 ProcessIntegrityMonitor 已启动 (seq_timeout=%ss, loop_timeout=%ss, check=15s)",
            _seq_timeout,
            _loop_timeout,
        )
    except Exception as e:
        logger.warning("B20 进程完整性监控启动失败 (non-fatal): %s", e)

    stop_event = asyncio.Event()

    def _on_signal(*_args: Any) -> None:
        logger.info("收到停机信号，准备关停 HFT Engine")
        stop_event.set()

    if sys.platform != "win32":
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(NotImplementedError, RuntimeError):
                loop.add_signal_handler(sig, _on_signal)

    # G5-b：paper 运行面后台两腿必须在 node.run_async() 之前建任务 —— 与 PF/LT
    # 同序（策略首单前资金投影/缓存成交观察已就绪）。资金补灌成功一次即退出；
    # 缓存观察常驻到停机（失败即置停机位并保留会话证据）。
    _paper_journal_task: asyncio.Task[None] | None = None
    _paper_funds_task: asyncio.Task[None] | None = None
    if _paper_surface is not None:
        _paper_journal_task = asyncio.create_task(
            paper_journal_loop(_paper_surface, stop_event), name="hft_paper_journal"
        )
        _paper_funds_task = asyncio.create_task(
            paper_funds_priming_loop(_paper_surface), name="hft_paper_funds_priming"
        )

    # 外部优雅停机请求文件（launcher --stop 的唯一稳定通道，见 _stop_request_watcher）：
    # 启动时先清陈旧请求，防上一轮遗留导致「拉起即停」；本进程只轮询、不消费。
    # 路径优先取 ``MT_ENGINE_STOP_FILE``；launcher 未显式注入时按 pid 文件同目录
    # 约定推导（``<pid stem>.stop.request``），保证「写了请求就一定有引擎认领」。
    _stop_file_task: asyncio.Task[None] | None = None
    _stop_file_raw = env_str("MT_ENGINE_STOP_FILE", "").strip()
    if not _stop_file_raw:
        _pid_file_raw = env_str("MT_ENGINE_PID_FILE", "").strip()
        if _pid_file_raw:
            _pid_path = Path(_pid_file_raw)
            _stop_file_raw = str(_pid_path.with_name(_pid_path.stem + ".stop.request"))
    if _stop_file_raw:
        _stop_file = Path(_stop_file_raw)
        with contextlib.suppress(OSError):
            _stop_file.unlink(missing_ok=True)
        _stop_file_task = asyncio.create_task(
            _stop_request_watcher(_stop_file, stop_event), name="hft_stop_request_watcher"
        )

    node_task = asyncio.create_task(node.run_async())

    # run_async 有几条路径会静默死掉(reconcile / portfolio init / trader.start
    # 内部抛异常), 没人 await 的话异常被 task 吞掉, 表面上 metrics_loop 还在跳,
    # 看着像健康的。挂个 done callback 第一时间把堆栈打出来。
    def _node_task_done(task: asyncio.Task) -> None:
        if task.cancelled():
            logger.info("node_task 已取消 (正常关停路径)")
            return
        exc = task.exception()
        if exc is not None:
            logger.error("node.run_async 抛异常并退出: %r", exc, exc_info=exc)
        else:
            logger.warning(
                "node.run_async 已结束 (无异常). 通常意味着 NT 内部某条 _await_* 返回 False, start_async 已 return"
            )
        # 不 set 的话主协程还傻等 stop_event, 引擎永远关不掉
        stop_event.set()

    node_task.add_done_callback(_node_task_done)

    # MC 五户跨日恢复：启动对账在 exec client connect() 内跑（node_task 已起），
    # 此处等 cache 持仓补齐再定终态（与 paper 泳道 run_paper_portfolio.py:2171-2186
    # 同一时序）。未完整只降级留痕、不阻断启动 —— 恢复是增益功能，且策略侧随后
    # 会按账本判定缺口走虚拟卖出，引擎把事实打清楚比拒启更符合「不静默半恢复」。
    if _mc_assembly["use_restore"] and _mc_assembly["snapshot"] is not None:
        await await_mc_restore_reconciliation(node, _mc_assembly["snapshot"])

    shutdown_failure: BaseException | None = None
    try:
        await stop_event.wait()
    except asyncio.CancelledError:
        logger.debug("stop_event 等待被取消 (停机路径)", exc_info=True)
    finally:
        # 关停顺序: 周期任务 → node → 终态快照 → IPC servers
        logger.info("HFT Engine 关停中…")
        try:
            # 独立审计 P2-5：paper 模式的 quote_bus 订阅（bridge.publish_quote
            # 与撮合 feed）显式清退，防同进程重启残留订阅（幂等 clear）。
            if paper or fake_quotes:
                from my_trader_pkg.sim.quote_bus import shutdown as _paper_bus_shutdown

                _paper_bus_shutdown()
        except (ImportError, AttributeError) as _qb_exc:
            logger.warning("quote_bus 清理异常（忽略）: %s", _qb_exc)
        try:
            metrics_task.cancel()
            await asyncio.wait_for(metrics_task, timeout=2.0)
        except (TimeoutError, asyncio.CancelledError):
            logger.debug("metrics_task 关停超时/取消 (预期终态)", exc_info=True)
        except Exception as e:
            logger.warning("metrics_task 关停异常: %s", e)
        # B13/B14/D-2/E-B1/E-B3/B20 后台任务关停
        instrument_names_task.cancel()
        try:
            await asyncio.wait_for(instrument_names_task, timeout=6.0)
        except (TimeoutError, asyncio.CancelledError):
            logger.debug("名称刷新任务已停止或回收等待到期")
        except Exception as e:
            logger.warning("名称刷新任务关停异常: %s", e)
        for _t in (
            reconcile_task,
            invariant_task,
            neg_check_task,
            risk_heartbeat_task,
            exec_quality_agg_task,
        ):
            try:
                _t.cancel()
                await asyncio.wait_for(_t, timeout=2.0)
            except (TimeoutError, asyncio.CancelledError):
                logger.debug("B13/B14 task 关停超时/取消 (预期终态)", exc_info=True)
            except Exception as e:
                logger.warning("B13/B14 task 关停异常: %s", e)
        if sim_source is not None:
            try:
                await sim_source.stop()
            except Exception as e:
                logger.warning("sim_source.stop 关停异常: %s", e)
        if eod_dump_task is not None:
            try:
                eod_dump_task.cancel()
                await asyncio.wait_for(eod_dump_task, timeout=2.0)
            except (TimeoutError, asyncio.CancelledError):
                logger.debug("eod_dump_task 关停超时/取消 (预期终态)", exc_info=True)
            except Exception as e:
                logger.warning("eod_dump_task 关停异常: %s", e)
        if db_maint_worker is not None:
            # S1-F1: worker 为守护线程 — 关停先置 stop_event（让等待中的 tick 立即
            # 退出），再做有界 join；仍在跑一轮维护时 join 会超时，随进程退出
            # （备份已原子发布，强杀不留截断残片）。
            if db_maint_stop is not None:
                db_maint_stop.set()
            db_maint_worker.join(timeout=2.0)
            if db_maint_worker.is_alive():
                logger.warning("db_maint_worker 未在关停预算内退出 (可能在跑一轮维护, 随进程退出)")
        # R10-C-1/C-2 关停：电源守夜与条件单行情守望（纯观测循环，取消即终态）
        for _night_task, _night_name in (
            (power_guard_task, "power_guard_task"),
            (cond_quote_health_task, "cond_quote_health_task"),
            (resource_guard_task, "resource_guard_task"),
            (clock_drift_task, "clock_drift_task"),
        ):
            try:
                _night_task.cancel()
                await asyncio.wait_for(_night_task, timeout=2.0)
            except (TimeoutError, asyncio.CancelledError):
                logger.debug("%s 关停超时/取消 (预期终态)", _night_name, exc_info=True)
            except Exception as e:
                logger.warning("%s 关停异常: %s", _night_name, e)
        # R6-02/R6-03 关停：合规巡检 loop 取消 + 审计流分析器 tail 线程停止
        if compliance_loop_task is not None:
            try:
                compliance_loop_task.cancel()
                await asyncio.wait_for(compliance_loop_task, timeout=2.0)
            except (TimeoutError, asyncio.CancelledError):
                logger.debug("compliance_loop_task 关停超时/取消 (预期终态)", exc_info=True)
            except Exception as e:
                logger.warning("compliance_loop_task 关停异常: %s", e)
        if audit_stream_analyzer is not None:
            with contextlib.suppress(Exception):
                audit_stream_analyzer.stop()
        # 快照 loop 的 cancel 路径里自己会存一份终态
        if strategy_state_task is not None:
            try:
                strategy_state_task.cancel()
                await asyncio.wait_for(strategy_state_task, timeout=2.0)
            except (TimeoutError, asyncio.CancelledError):
                logger.debug("strategy_state_task 关停超时/取消 (预期终态)", exc_info=True)
            except Exception as e:
                logger.warning("strategy_state_task 关停异常: %s", e)
        if _stop_file_task is not None:
            try:
                _stop_file_task.cancel()
                await asyncio.wait_for(_stop_file_task, timeout=2.0)
            except (TimeoutError, asyncio.CancelledError):
                logger.debug("stop_request_watcher 关停超时/取消 (预期终态)", exc_info=True)
            except Exception as e:
                logger.warning("stop_request_watcher 关停异常: %s", e)
        # G5-b：paper 运行面停机前段 —— 先停观察轮询并在 cache 仍可读时补尾，
        # 再停节点；终态证据清理在 node_task 完成后（见下方 _paper_end_journal_session）。
        if _paper_surface is not None:
            for _pt_name, _pt in (
                ("paper_journal", _paper_journal_task),
                ("paper_funds_priming", _paper_funds_task),
            ):
                if _pt is None:
                    continue
                try:
                    _pt.cancel()
                    await asyncio.wait_for(_pt, timeout=2.0)
                except (TimeoutError, asyncio.CancelledError):
                    logger.debug("%s task 关停超时/取消 (预期终态)", _pt_name, exc_info=True)
                except Exception as e:
                    logger.warning("%s task 关停异常: %s", _pt_name, e)
            try:
                _paper_surface.guard_binding.flush()
            except Exception:
                logger.error("paper 停机前记账补尾失败（继续关停节点）", exc_info=True)
        try:
            await node.stop_async()
        except Exception as e:
            logger.warning("node.stop_async 异常: %s", e)
        # 盲审 F-005 + 审计 F-001/B1-2 (PR#3383 合并后独立审计): 行情录制器关停
        # 补最后一刷。位置约束（源码级断言钉死, 见 audit_regression B2-2）:
        # ① 在 node.stop_async() 之后 —— 早于此有数秒「recorder 已停、quote
        # 仍流入」窗口, 尾窗数据进死 buffer 永不落盘;
        # ② 在 wait_for(node_task) 之前，保证录制尾窗先刷盘。
        # stop_quote_recorder 同时复位模块级实例, 极端竞态下残余 quote 会
        # 重建活实例续录而非丢写。
        try:
            from my_trader_pkg.market.tick_diff_suppressor import stop_quote_recorder

            stop_quote_recorder()
        except Exception as e:
            logger.warning("行情录制器关停异常: %s", e)
        snapshot_interruption: BaseException | None = None
        try:
            try:
                # 关停超时时长走 ConfigManager, 别在这写死
                from my_trader_pkg.configs.execution_config import execution_config as _exec_cfg

                _node_shutdown_timeout = _exec_cfg.engine_shutdown_node_timeout()
                if _paper_surface is not None:
                    # paper 运行面要等 NT 优雅停机把最后成交排空并回写 cache 后才能
                    # 清理 journal 会话证据；默认 10s 预算在停止握手稍慢时会超时走
                    # cancel，node_task 被取消 ⇒ 终态判「未确认」保留 .active 证据 ⇒
                    # 次日启动被 assert_paper_journal_healthy 拒启（2026-11-30 实测）。
                    # 仅 paper 放宽容忍度，非 paper 路径预算逐字段不变。
                    _node_shutdown_timeout = max(float(_node_shutdown_timeout), 30.0)
                await asyncio.wait_for(node_task, timeout=_node_shutdown_timeout)
            except TimeoutError as exc:
                # 节点任务自身抛出的超时仍是原始失败，等待预算耗尽则走取消。
                if node_task.done() and not node_task.cancelled() and node_task.exception() is exc:
                    raise
                node_task.cancel()
            except asyncio.CancelledError:
                node_task.cancel()
        finally:
            try:
                # 节点停机仍可能收到成交，因此先补存终态快照再关闭服务。
                if strategy_state_task is not None:
                    with contextlib.suppress(Exception):
                        persist_hft_strategy_states(_hft_strategies)
            except BaseException as exc:
                snapshot_interruption = exc
                logger.exception("终态策略快照被中断，继续清理 IPC 和业务事实源")
            finally:
                # G5-b：paper 缓存成交观察终态补尾 —— 节点已停、执行已排空后必须
                # 再 flush 一次并核对终态，才允许清理 journal 会话证据。
                if _paper_surface is not None:
                    _paper_end_journal_session(_paper_surface, node_task)
                # 节点运行异常仍须完成客户端及业务交付清理，再交还原异常。
                try:
                    await strategy_server.stop()
                except Exception as e:
                    logger.warning("StrategyIPCServer.stop 异常: %s", e)
                if ai_ipc_server is not None:
                    try:
                        await ai_ipc_server.stop()
                    except Exception as e:
                        logger.warning("AIIPCServer.stop 异常: %s", e)
                try:
                    await ipc_server.stop()
                except Exception as e:
                    logger.warning("EngineIPCServer.stop 异常: %s", e)
                try:
                    business_source.drain()
                except Exception as exc:
                    shutdown_failure = exc
                    logger.exception("停机尾部业务事实未排空，保留恢复证据")
                finally:
                    try:
                        business_source.close()
                    except Exception as exc:
                        if shutdown_failure is None:
                            shutdown_failure = exc
                        logger.exception("业务事实源关闭前未证明排空，保留失败证据")
        # 正在传播的节点异常会跳过此处，快照异常仅在没有节点异常时上抛。
        if snapshot_interruption is not None:
            raise snapshot_interruption
    if shutdown_failure is not None:
        raise RuntimeError("HFT 停机业务事实交付未完成") from shutdown_failure


def _load_explicit_bigqmt_profile() -> dict[str, Any] | None:
    """按显式 ``BIGQMT_CONFIG`` 入口把 TOML 注入当前 ConfigManager。"""
    profile_path = env_str_raw("BIGQMT_CONFIG", "").strip()
    if not profile_path:
        return None
    try:
        from my_trader_pkg.run_bigqmt_launcher import (
            BigQmtConfigError,
            validate_config,
        )
        from my_trader_pkg.run_bigqmt_launcher import (
            load_config as _load_bigqmt_config,
        )

        profile = _load_bigqmt_config(profile_path)
        profile_errors = validate_config(profile)
        if profile_errors:
            raise BigQmtConfigError("；".join(profile_errors))
        return profile
    except Exception as profile_exc:
        logger.critical("BigQMT canonical profile 加载失败，拒绝启动: %s", profile_exc)
        raise SystemExit(2) from profile_exc


def _acquire_bigqmt_hft_lease(
    profile: dict[str, Any] | None,
    *,
    paper: bool = False,
    paper_real: bool = False,
    fake_quotes: bool = False,
) -> Any | None:
    """为 BigQMT HFT 进程取得并续租单实例身份；direct profile 不接线。"""
    if paper or paper_real or fake_quotes or not _bigqmt_backend_selected():
        return None
    if profile is None:
        raise RuntimeError("BigQMT HFT 必须通过 BIGQMT_CONFIG 提供 canonical profile")
    from my_trader_pkg.run_bigqmt_launcher import build_lease

    lease = build_lease(profile)
    lease.acquire()
    try:
        lease.start_heartbeat()
    except Exception:
        lease.release()
        raise
    logger.info("BigQMT HFT 租约已取得: %s", lease.settings.path)
    return lease


# ── T-03 就绪心跳：两段式契约 + 失败清理（2026-11-16 MC 假就绪修复）──────────
# 写入点在 asyncio.run(_run(...)) 之前，此刻尚未 node.build()/trader.start()（不能接单），
# 且本入口没有「装配完成可接单」的明确 hook ⇒ 不挪写入点，只做最小增强：
# ① 落盘显式 status="starting"/ready=false；② 非 0 退出按 pid 归属清理，堵住
# 「_run 立刻失败仍留就绪文件、下游按 mtime≤30min 判就绪」的 30 分钟假就绪窗口。
# schema 保持 v1（现网消费方只读 mtime，加字段不破坏）。真 ready 需另立工作包。
_MC_ENGINE_READY_SCHEMA = "mc_engine_ready.v1"


def _write_mc_engine_ready_heartbeat(*, mode: str, edition: str) -> Path | None:
    """写 T-03 就绪心跳（status=starting）；不适用返回 None，写失败向上抛。

    MC 多户仿真泳道专用：``MT_STRATEGY_MC_SERIES`` 与 ready dir 缺一即跳过。
    写失败**不删既有文件**（可能属于另一个存活实例）；原子写不留半截文件。
    """
    series = env_str("MT_STRATEGY_MC_SERIES", "").strip()
    if not series:
        return None
    ready_dir = env_str("MT_INTEL_MC_ENGINE_READY_DIR", "").strip()
    if not ready_dir:
        pool_dir = env_str("MT_STRATEGY_MC_POOL_DIR", "").strip()
        if not pool_dir:
            return None
        ready_dir = str(Path(pool_dir).parent / "heartbeat")
    ready_path = Path(ready_dir) / f"mc_engine_{series}.ready.json"
    from datetime import UTC, datetime

    from my_trader_pkg.common.atomic_io import atomic_write_json

    atomic_write_json(
        ready_path,
        {
            "ts": _project_as_cn(datetime.now(tz=UTC)).isoformat(),
            "pid": os.getpid(),
            "k": series,
            "mode": mode,
            "edition": edition,
            "strategies": env_str("MT_HFT_STRATEGIES", "(none)"),
            "schema": _MC_ENGINE_READY_SCHEMA,
            "status": "starting",
            "ready": False,
        },
    )
    logger.info("T-03 就绪心跳已落盘 (status=starting, 启动前段): %s", ready_path)
    return ready_path


def _clear_mc_engine_ready_heartbeat_on_exit(ready_path: Path | None, exit_code: int) -> bool:
    """非 0 退出时撤掉本进程写的就绪心跳；返回是否真的删除了文件。

    ``0`` = 优雅关停，保持既有行为（文件留原地，下游 mtime 兜底）——本轮不扩面改
    关停时序。非 0 = 启动失败/崩溃：文件留着会被下游当就绪 30 分钟，必须先撤。
    只删 ``pid`` 归属本进程的文件：同 series 双实例已被 PID 所有权互斥挡在前面，
    但清理路径不得越权删除别人的就绪信号（损坏/异 pid ⇒ 保留并留给下游超时兜底）。
    """
    if ready_path is None or exit_code == 0:
        return False
    path = Path(ready_path)
    payload: Any = None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        payload = None
    if not isinstance(payload, dict) or payload.get("pid") != os.getpid():
        return False
    cleaned = False
    try:
        path.unlink(missing_ok=True)
        cleaned = True
    except OSError as exc:
        logger.warning("T-03 就绪心跳清理失败 (non-fatal): %s", exc)
    if cleaned:
        logger.info("T-03 就绪心跳已清理 (exit_code=%d, 非就绪退出): %s", exit_code, path)
    return cleaned


def main() -> None:
    load_env_file()
    # AUD-E2507: 日志初始化移入 main (load_env_file 后, .env 的 MT_LOG_CONFIG
    # 也能生效); import 期零日志副作用。
    _init_logging()
    # BigQMT-only 的 TOML 只能通过显式入口注入当前进程；普通引擎启动不设
    # ``BIGQMT_CONFIG`` 时继续由 ConfigManager 的 YAML/env 机制决定，保持
    # direct 默认。launcher 不会隐式修改子进程环境，部署层如需启动引擎应
    # 显式传入该路径（例如 ``BIGQMT_CONFIG=...``）。
    _bigqmt_profile = _load_explicit_bigqmt_profile()
    # J3C-02: 启动期扫描已迁移的 HX_* 旧键（只列键名、不读值、零行为变化）。
    # 放在 .env 加载与日志初始化之后，保证 .env 里的旧键也能被看见、告警可落盘。
    warn_legacy_hx_env_keys()
    # ── T-01 (2026-09-24 P0 止血·判活有据): 进程入口即写 pid ──────────────
    # 事故实证 (2026-09-24): 原 write_pid_file 位于主函数**末尾** (98% 处,
    # 本节之后 149 行), 而引擎实测启动耗时 13–17.6 min (import ≈4.5min +
    # guard 装配 + 锁重试)。启动期 pid 文件恒为 0 字节 ⇒ watchdog 的空 pid
    # 宽限窗 (EMPTY_RESERVE_GRACE_S=60s) 在 60 秒后即把**在途引擎**判为
    # 「死残留」并清理重拉, 四轮枪杀 (11:54/12:07/12:08/12:19) 致就绪延迟
    # 至 12:26。根因 = 「判活」与「就绪」压进同一 pid 文件而语义相反。
    #
    # 修复: 在 main 入口最早可写点 (load_env_file 后, 此时 env 已解析、
    # PID_FILE 惰性属性可求值) 立即写 pid —— 判活有据, watchdog 不再误杀;
    # 就绪判定移交独立 ready 心跳 (T-03), 两语义彻底分离 (P5 原则)。
    # 幂等: 末尾的原调用保留 (同进程幂等, 复用入口已登记的所有权);
    # write_pid_file 内含「拒绝覆盖仍存活外进程」守卫, 双实例抢文件仍 fail-fast。
    _owned_pid_file = engine_config.PID_FILE
    _bigqmt_lease: Any | None = None
    # T-03 就绪心跳路径（仅 MC 多户仿真泳道有值）与退出码账本：两者都要在**最外层**
    # finally 可读（早拒启路径也走同一 finally），故在 try 之前初始化。
    _ready_hb_path: Path | None = None
    _exit_code = 0
    try:
        _early_pid_registered = False
        try:
            write_pid_file(_owned_pid_file)
            _early_pid_registered = True
        except Exception as _early_pid_e:
            # PID 所有权已升级为生命周期准入；失败不能继续预热/恢复共享状态。
            logger.error("引擎生命周期所有权获取失败，拒绝继续装配: %s", _early_pid_e)
            raise
        if _early_pid_registered:
            logger.info("T-01 判活锚点已就位: pid=%d → %s", os.getpid(), _owned_pid_file)
        # 四进程统一留存 dependency-health.v1。profile 选择规则（见
        # emit_startup_dependency_health）：显式参数/MT_DEPENDENCY_HEALTH_PROFILE
        # 优先；否则按 MT_ENV 与 live 门控判定 —— launcher 子进程注入 MT_ENV=dev
        # 且 dry-run 姿态下会选 research（python_runtime 恒真占位）；要落盘真实
        # 探针须显式传 release 或设 MT_DEPENDENCY_HEALTH_PROFILE=release
        # （2026-10-01 G10 审计 F-1：原文「自动选择 release」与实际选择规则不符）。
        from my_trader_pkg.common.dependency_health import emit_startup_dependency_health

        emit_startup_dependency_health("hft_engine")
        # ENG-004: Windows 优雅停机信号（launcher 发 CTRL_BREAK → SIGBREAK →
        # KeyboardInterrupt 走优雅关停链）；非 win32 无操作
        register_win32_shutdown_signals()

        # nautilus_trader 健康校验（2026-08-15 核心库保护）：NT 是引擎底座且为
        # uv.lock 主依赖 —— uv sync 不会卸它，失败模式是版本漂移 / Rust 核心 .pyd
        # 缺失或 ABI 不匹配（不抛裸 ImportError, 静默出怪行为）。版本钉 vs uv.lock
        # 单源 + nautilus_pyo3 加载探针, 失败 fail-closed 拒启。
        # 必须在 bootstrap_edition 之前：通道装载会 import adapters，底座坏了再装无意义。
        _nt_ok, _nt_msg = ensure_nautilus_trader_health()
        if not _nt_ok:
            logger.critical("FATAL: %s", _nt_msg)
            sys.exit(2)
        logger.info("nautilus_trader 自检: %s", _nt_msg)

        # xtquant 包自愈（2026-08-15 真机事故预防）：uv sync 卸包 / venv 重建后
        # 首次启动自动接回本地真包源（.pth + 当前进程 sys.path）；本地源也不可用
        # 则 fail-closed 拒绝启动 —— 实盘机器上 xtquant 缺包绝不能等到装配期
        # ImportError 甚至静默 mock 才发现。
        # 必须在 bootstrap_edition 之前：load_active_channels 会首次 import
        # adapters.xtquant，把 _XTQUANT_AVAILABLE 钉成 False，此后自愈对当前进程无效。
        if (
            sys.platform == "win32"
            and not _bigqmt_backend_selected()
            and (env_bool("XTQUANT_DATA_ENABLED") or xtquant_trader_enabled())
        ):
            _xt_ok, _xt_msg = ensure_xtquant_package()
            if not _xt_ok:
                logger.critical("FATAL: xtquant 包不可用: %s", _xt_msg)
                sys.exit(2)
            logger.info("xtquant 包自检: %s", _xt_msg)

        # Edition / License, 装配期 fail-closed
        from my_trader_pkg.engine.edition_bootstrap import bootstrap_edition

        boot = bootstrap_edition(
            require_channels=True,
            forbid_editions=(),
            process_name="hft_engine",
        )
        edition_factories = boot["factories"]

        init_sentry("hx-hft-engine")
        init_cpu_executor()
        apply_numa_binding()

        env_name, front_address, instruments, fake_quotes, paper = parse_args(sys.argv)
        # paper-real (退潮分歧日子系统, 2026-08-21): 真实行情 + PAPER 纸面撮合。
        # 与 --paper 的区别: 行情源是真实通道 (xtquant 等) 而非 SimQuoteSource 合成;
        # 撮合仍仅 PAPER —— 永不装配真实 exec client (P0-1 资金安全语义延伸)。
        paper_real = "--paper-real" in sys.argv or env_bool("MT_ENGINE_PAPER_REAL_QUOTES")
        if paper_real and paper:
            logger.critical("--paper-real 与 --paper 互斥 (行情源语义冲突: 合成 vs 真实), 拒绝启动")
            sys.exit(2)
        if paper_real and fake_quotes:
            logger.critical("--paper-real 与 --fake-quotes 互斥 (真实行情 vs 合成行情), 拒绝启动")
            sys.exit(2)
        if paper_real:
            os.environ.update({"MT_ENGINE_PAPER_REAL_QUOTES": "1"})
        isolate_paper_state_db(paper=paper, paper_real=paper_real)
        if (
            paper
            or paper_real
            or (not paper and not paper_real and env_bool("MT_PAPER_SIDECAR", True))
        ):
            from my_trader_pkg.common.paper_sandbox import assert_paper_journal_healthy

            try:
                assert_paper_journal_healthy()
            except RuntimeError as exc:
                logger.critical("paper journal 降级未完成人工对账，拒绝 HFT 启动: %s", exc)
                sys.exit(2)

        # BigQMT 租约只保护真实执行 HFT；paper/paper-real/fake-quotes 不装配
        # 真实执行 client，因此不得抢占或续租真实账户身份。
        if not paper and not paper_real and not fake_quotes:
            _bigqmt_lease = _acquire_bigqmt_hft_lease(
                _bigqmt_profile,
                paper=paper,
                paper_real=paper_real,
                fake_quotes=fake_quotes,
            )

        # ── P1-03（2026-09-25 平台总谱）：启动期 DB 预热**单点** ──────────────────
        # 装配期多个 guard/Repo 各自惰性 `get_pool().get()` —— 谁先调谁触发 `_open()` ＋
        # 一次性 schema 迁移（含 `PRAGMA journal_mode` 这类需短暂排他的写）。**并发首开 ＋
        # 并发迁移**正是「启动期 SQLite 写锁风暴」的窗口（`MC启动编排重设计_SPEC_20260924.md`
        # §3.2-4：现场串 `database is locked` → `FATAL: edition`）。本调用把「首开 ＋ 迁移」
        # 收敛到**主线程单点**，之后再放并发取用（早于引擎交接/装配）。
        # **fail-soft**：预热失败只记 ERROR 并继续 —— 不得新增启动阻断点；fail-closed 判定
        # 仍由 guard 层既有分级负责（SPEC §3.5）。
        # ★ 必须在 ``isolate_paper_state_db`` **之后**（G6 审计 C-2，2026-10-01）：
        # paper/paper-real 模式下隔离函数会切换 ``MT_STATE_DB`` —— 预热若在其前，
        # ① 先按默认路径打开+迁移**生产路径库**（池随后因路径变化静默重建，预热对
        # paper 库失效，锁风暴窗口原样复活）；② paper 进程对生产库留下迁移足迹
        # （旧引擎重启触发「schema version 高于本端代码」fail-closed 拒启）。
        from my_trader_pkg.engine.persistence import warmup_state_db

        if not warmup_state_db():
            logger.warning(
                "P1-03 启动期 DB 预热未完成（fail-soft）—— 首次并发取用可能撞锁，已记 ERROR"
            )

        # 资金安全互斥闸（独立审计 P0-1，2026-07-26）：仿真模式（fake/paper 的
        # 行情都是合成的）与任一实盘门控同开 → 拒绝启动。否则策略吃合成行情、
        # intent 经 venue 路由直达真实柜台（合成驱动真单，语义反转）。
        # paper-real 同入闸 (2026-08-21): 虽行情真实, 但撮合是纸面 —— 与实盘门控
        # 同开时 venue 路由存在真实柜台歧义风险, 一律 fail-fast。
        if (fake_quotes or paper or paper_real) and (
            live_trading_allowed()
            or env_truthy_strict_one("XTQUANT_ALLOW_LIVE_TRADING")
            or env_truthy_strict_one("CTP_ALLOW_LIVE_TRADING")
        ):
            logger.critical(
                "互斥闸：仿真模式 (fake_quotes=%s, paper=%s, paper_real=%s) 与实盘门控同开，拒绝启动"
                "（防仿真/纸面模式与真实柜台共存产生路由歧义）。请移除 MT_LIVE_TRADING_ALLOW / "
                "XTQUANT_ALLOW_LIVE_TRADING / CTP_ALLOW_LIVE_TRADING。",
                fake_quotes,
                paper,
                paper_real,
            )
            sys.exit(2)

        # DQ-XTC-039（2026-08-19 裁决实施）: EOD critical 漂移次日开仓闸 ——
        # 上一交易日 EOD 对账 critical 且无人工 ACK 时, 拒绝以实盘模式启动
        # （dry-run 不受影响; MT_EOD_DRIFT_GATE=off 逃生门; ACK =
        #  python my_trader_pkg/tools/eod_reconcile.py --ack <YYYYMMDD>）。
        if (
            live_trading_allowed()
            or env_truthy_strict_one("XTQUANT_ALLOW_LIVE_TRADING")
            or env_truthy_strict_one("CTP_ALLOW_LIVE_TRADING")
        ):
            from my_trader_pkg.reconciliation.eod_drift_gate import (
                evaluate_startup_gate,
                passage_log_level,
            )

            _drift_blocked, _drift_reason = evaluate_startup_gate()
            if _drift_blocked:
                logger.critical(
                    "EOD 漂移闸: %s —— 拒绝实盘启动（dry-run 不受影响）。", _drift_reason
                )
                try:
                    from my_trader_pkg.adapters import alert_notifier

                    alert_notifier.send_alert(
                        title="EOD 漂移闸阻断实盘启动",
                        message=_drift_reason,
                        level="critical",
                        category="eod_drift_gate",
                    )
                except Exception as _alert_e:
                    logger.error("漂移闸告警发送失败 (non-fatal): %s", _alert_e)
                sys.exit(2)
            # missing/stale = 「EOD 未跑, 仅告警不拦」承诺 —— WARNING 级防静默失效
            logger.log(
                passage_log_level(_drift_reason),
                "EOD 漂移闸: 放行 (%s)",
                _drift_reason,
            )

        if not (
            front_address
            or fake_quotes
            or paper
            or _bigqmt_backend_selected()
            or env_bool("XTQUANT_DATA_ENABLED")
            or xtquant_trader_enabled()
        ):
            logger.error(
                "前置地址未配置，请设置 HUAXIN_*_FRONT / XTQUANT_DATA_ENABLED=1 / 加 --fake-quotes"
            )
            sys.exit(1)

        live_info = (
            "LIVE"
            if (live_trading_allowed() or env_truthy_strict_one("XTQUANT_ALLOW_LIVE_TRADING"))
            else "DRY-RUN"
        )
        logger.info(
            "HFT Engine 启动 | env=%s mode=%s edition=%s strategies=%s",
            env_name,
            live_info,
            boot["edition"],
            env_str("MT_HFT_STRATEGIES", "(none)"),
        )
        # ENG-001: PID 文件路径经惰性属性解析（load_env_file() 已执行）
        write_pid_file(_owned_pid_file)
        # ── T-03 (2026-09-24 P0 止血·活/就绪分离): 就绪心跳 ──────────────────
        # 与 T-01 的 pid (liveness) 构成**双探针两文件** (本机双探针约定, 设计原则 P5):
        #   liveness  = pid@入口 (T-01, 判「进程活着」)
        #   readiness = 本心跳     (启动前段只能表示「已过 import/guard 前段」)
        # 事故根因是两语义压进同一 pid 文件且解释相反 (引擎「写到 pid 才算就绪」vs
        # watchdog「没写到 pid 就是死了」)。分离后: 启动期 pid 有新 (T-01) ⇒ 不再
        # 误杀; 就绪与否由本文件独立表达 ⇒ 下游可精确等待而非猜时钟。
        # 路径约定: 与 intel 心跳同族 —— <data_dir 父>/heartbeat/。引擎无 McConfig
        # 依赖, 故由 MT_INTEL_MC_ENGINE_READY_DIR (launcher 注入) 或 MT_STRATEGY_MC_SERIES 推导;
        # 两键皆缺 (主引擎/其他通道) 时静默跳过 —— 本机制只服务多户仿真泳道。
        # 2026-11-16（MC 假就绪修复）: 写入点在 asyncio.run(_run(...)) **之前**, 彼时
        # node.build()/trader.start() 都未跑, **不能接单**; 本入口也没有「装配完成可
        # 接单」的明确 hook（_run 是单条长协程）。故不挪写入点，只落
        # status="starting"/ready=false, 并在最外层 finally 按 pid 归属清理非 0 退出;
        # 真 ready 需在 _run 内接可接单 hook —— 另立工作包。
        # 写入点排到 asyncio.run 之前**最后一步**（pid 写入已前置）：此后任何失败都落进
        # 下面的退出码账本，清理路径才覆盖得到。
        try:
            _ready_hb_path = _write_mc_engine_ready_heartbeat(
                mode=live_info,
                edition=boot["edition"],
            )
        except Exception as _ready_hb_e:
            # 就绪心跳失败不阻断启动 (观测路径 fail-open, 平台不变量 I5):
            # 最坏退化为「下游按超时兜底」, 不应因观测面故障拒启资金路径。
            logger.warning("T-03 就绪心跳写入失败 (non-fatal, 观测路径 fail-open): %s", _ready_hb_e)

        # G3-5 (2026-09-06): 退出码账本 —— KeyboardInterrupt/SIGBREAK 属 ENG-004
        # 优雅关停记 0; fail-fast SystemExit(2)/未捕获异常记实际码, PROCESS_EXIT
        # 审计按码定级(0=INFO / 非0=CRITICAL)。放 finally 覆盖全部退出路径。
        try:
            asyncio.run(
                _run(
                    instruments,
                    env_name,
                    fake_quotes=fake_quotes,
                    paper=paper,
                    paper_real=paper_real,
                    edition_factories=edition_factories,
                )
            )
        except KeyboardInterrupt:
            raise
        except SystemExit as _se:
            # SystemExit.code: int 直接用; None(sys.exit()) 记 0; 字符串(错误消息)记 1。
            _exit_code = _se.code if isinstance(_se.code, int) else 0 if _se.code is None else 1
            raise
        except BaseException:
            _exit_code = 1
            raise
        finally:
            shutdown_cpu_executor()
            # R8 工程债三项 §1.4：优雅关停补一存守卫快照（周期快照最坏丢一个
            # interval 的变化；审计失败不得阻断退出）。**仅在快照守护确实启动过
            # 才补存**——拒启路径（熔断器键恢复失败 raise）必须保留 DB 拒启证据，
            # 不得用全新守卫态覆盖（审计 B2：防拒启证据被洗白=变相重启洗熔断）。
            with contextlib.suppress(Exception):
                from my_trader_pkg.engine.engine_snapshot_wiring import (
                    guard_snapshot_was_active,
                )

                if guard_snapshot_was_active():
                    from my_trader_pkg.engine.engine_snapshot import get_engine_snapshot

                    get_engine_snapshot().snapshot_all()
            # G3-5: 进程退出审计 —— 审计失败不得阻断退出。
            with contextlib.suppress(Exception):
                from my_trader_pkg.engine.process_integrity_monitor import (
                    get_process_integrity_monitor,
                )

                get_process_integrity_monitor().record_exit(_exit_code, reason="main_exit")

    finally:
        # 最终快照和退出审计结束后才释放；早拒启同样可在本进程重试。
        if _bigqmt_lease is not None:
            with contextlib.suppress(Exception):
                _bigqmt_lease.release()
        remove_pid_file(_owned_pid_file)
        # T-03: 非 0 退出（启动失败/崩溃）立即撤掉本进程写的就绪心跳。文件若留着，
        # 下游「mtime ≤ 30min 即就绪」会把死进程当成就绪 —— 正是本轮要堵的窗口。
        # 0 = 优雅关停保持既有行为（文件留原地，mtime 兜底），本轮不扩面改关停时序。
        with contextlib.suppress(Exception):
            _clear_mc_engine_ready_heartbeat_on_exit(_ready_hb_path, _exit_code)


if __name__ == "__main__":

    # 解释器守卫 fail-fast：非权威 venv（my_trader/.venv）直接退出，
    # 防止用错解释器启动导致 xtquant 等依赖误报（逃生口 MT_ALLOW_NON_VENV=1）
    from my_trader_pkg.common.interpreter_guard import ensure_project_venv_or_exit

    ensure_project_venv_or_exit("my_trader_pkg/run_hft_engine.py")
    main()
