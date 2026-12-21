# mypy: ignore-errors
"""xttrader 连接/重连/心跳管理 Mixin.

从 ``xttrader_client.py`` 提取的生命周期方法:
- _connect / _disconnect
- _next_session_id / _register_initial_account_state
- _start_heartbeat / _heartbeat_loop / _stop_heartbeat
- _reconnect_trader / _recover_order_state_after_reconnect

运行时靠 MRO 继承主类 (XtQuantLiveExecClient) 的属性与方法。
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

from my_trader_pkg.common.quote_utils import is_non_negative_finite
from my_trader_pkg.common.retry import RetryPolicy
from my_trader_pkg.env_utils import env_truthy_strict_one

from .xttrader_converter import (
    FINAL_STATES,
    ORDER_CANCEL_SUCCEEDED,
    ORDER_JUNK,
    ORDER_PART_CANCEL,
    ORDER_PART_SUCC,
    ORDER_PARTSUCC_CANCEL,
    ORDER_REPORTED,
    ORDER_REPORTED_CANCEL,
    ORDER_SUCCEEDED,
    ORDER_UNREPORTED,
    ORDER_WAIT_REPORTING,
    STOCK_BUY,
    STOCK_SELL,
)
from . import bigqmt_backend_selected

if not bigqmt_backend_selected():
    try:
        from xtquant.xttrader import XtQuantTrader
    except ImportError:  # pragma: no cover
        XtQuantTrader = None
else:
    XtQuantTrader = None

# R8-B-3 账户类型探测用命名常量源（无 SDK 环境置 None → 判「探测不可用」，
# 与上方 XtQuantTrader 同一形态；**不回落硬编码 int**）。
if not bigqmt_backend_selected():
    try:
        from xtquant import xtconstant
    except ImportError:  # pragma: no cover
        xtconstant = None
else:
    xtconstant = None

# OR-06 (2026-09-06): StockAccount 无 SDK 桩收敛到 xttrader_types 单源。
from .xttrader_types import StockAccount

if TYPE_CHECKING:
    # OR-14: _open_trader_session 注解用; 运行时延迟 import 防环。
    from my_trader_pkg.adapters.xtquant.xttrader_callback import _XtQuantCallback


logger = logging.getLogger(__name__)  # pragma: no mutate


def _private_attr(owner: Any, name: str, default: Any = None) -> Any:
    """读取实例私有状态，避免跨对象三参 ``getattr`` 形成隐式回退。"""
    return vars(owner).get(name, default)


# G5-1 (执行域审计 2026-09-15): 账户连接状态事件发布钩子 —— 由 engine_assembly
# 在创建 EventBridge 后注入 ``bridge.publish_account_status``（镜像 TCA
# ``set_publish(bridge.publish_tca)`` 模式）。心跳侧据此把「柜台已上报
# connected」同步给 Web 进程镜像（EVT_ACCOUNT_STATUS → web _ingest_account_status
# → set_account_connected），接活 accounts 切换闸的数据源（此前
# publish_account_status 零调用方、状态恒种子 False、MT_ACCOUNTS 显式配置下
# set_active_account 四条入口恒被拒）。
_ACCOUNT_STATUS_PUBLISHER: Any = None


_xtquant_version_logged = False


def _log_xtquant_version_once() -> None:
    """xtquant 版本运行期探测（R10-C-6，2026-09-22 第十轮复核）。

    发行链在构建期钉死 xtquant（期望 250807、禁用 250516.1.1），但客户机 QMT 可能
    自动升级导致 SDK 行为漂移；此前运行期对版本零感知，故障表现为「玄学报错」。
    这里每个进程读一次分发版本：期望版本 INFO、禁版 ERROR、其它版本 WARNING
    （提示可能是自动升级，便于排障第一时间看到线索）。探测失败只 debug，不阻断。
    """
    global _xtquant_version_logged
    if _xtquant_version_logged:
        return
    _xtquant_version_logged = True
    expected = {"250807"}
    forbidden = {"250516.1.1"}
    try:
        import importlib.metadata as _md

        ver = _md.version("xtquant")
    except Exception:
        logger.debug("xtquant 版本探测失败（分发元数据不可读），跳过", exc_info=True)
        return
    if ver in forbidden:
        logger.error(
            "xtquant 版本 %s 属发行链**禁用**版本（历史接口缺陷），请立即回退到 %s",
            ver,
            sorted(expected),
        )
    elif ver in expected:
        logger.info("xtquant 版本 %s（发行链钉版）", ver)
    else:
        logger.warning(
            "xtquant 版本 %s 非发行链钉版（预期 %s）—— QMT 可能已自动升级；"
            "若出现接口异常请优先核对 SDK 版本",
            ver,
            sorted(expected),
        )


def set_account_status_publisher(publisher: Any) -> None:
    """注入账户状态事件发布回调（签名 ``cb(dict) -> None``）."""
    global _ACCOUNT_STATUS_PUBLISHER
    _ACCOUNT_STATUS_PUBLISHER = publisher


def _maybe_note_sdk_hang(client: Any, ctx: str) -> None:
    """桩客户端（SimpleNamespace）无 _note_sdk_hang 方法时安全跳过.

    第八轮 C1b-4: 第八轮 C1b-3 的四站点直调在 killers 桩上 AttributeError
    （全量回归抓到）—— 计数仅对完整客户端有意义, 桩面静默跳过。
    """
    if hasattr(client, "_note_sdk_hang"):
        client._note_sdk_hang(ctx)


def _stop_timeout_sec(client: Any) -> float:
    """trader.stop() 有界等待秒数 (OR-15 单源读取, 2026-09-06).

    鸭子测试替身（SimpleNamespace）无该公有属性时兜底默认 10.0,
    与 schema ``xtquant.stop_timeout_sec`` 默认对齐。isinstance 数值兜底
    同 _recovery_rpc_timeout_sec: spec'd MagicMock 替身访问公有属性返回 Mock,
    float() 即 TypeError (master 存量红 test_old_trader_stop_is_bounded…
    实证, 2026-09-06)。

    private_getattr 清偿 (2026-11-14): 改读客户端公有只读属性
    ``stop_timeout_sec``（XtQuantLiveExecClient 暴露，实现仍读同一私有槽并
    兜底 10.0），不再跨对象直读私有名。
    """
    _timeout = getattr(client, "stop_timeout_sec", 10.0)
    if not isinstance(_timeout, (int, float)):
        return 10.0
    return float(_timeout)


# 公司行为对账的除权因子回看天数 (含当日, 24h 审计增量 2026-09-15): 覆盖终端
# 停机/晚启动错过除权日的场景。幂等由 event_id 保证 (C3 修复后键不含数量派生值)。
_CORPORATE_ACTION_LOOKBACK_DAYS = 3


def _recovery_rpc_timeout_sec(client: Any) -> float:
    """重连恢复查询 RPC wait_for 上限秒数 (P1-2 单源读取, 2026-09-06).

    既有测试替身未跑 __init__ 时无该公有属性, 兜底默认 8.0 对齐 schema
    ``xtquant.recovery_rpc_timeout_sec``; isinstance 数值兜底: 裸 MagicMock
    鸭子客户端属性访问返回 Mock, 直接进 wait_for 会 TypeError (已实测)。

    private_getattr 清偿 (2026-11-14): 改读客户端公有只读属性
    ``recovery_rpc_timeout_sec``（客户端属性实现仍读同一私有槽并兜底 8.0）。
    """
    _timeout = getattr(client, "recovery_rpc_timeout_sec", 8.0)
    if not isinstance(_timeout, (int, float)):
        return 8.0
    return float(_timeout)


def _crash_recovery_enabled() -> bool:
    """崩溃恢复开关单源读取 (XA-G3-03 门控前移与 guard 本体共用同一判据)。"""
    try:
        from my_trader_pkg.configs import get_config as _cfg

        return bool(_cfg().get_bool("xtquant.crash_recovery_enabled", True))
    except Exception:
        return True


# =============================================================================
# R8-B-3 (2026-09-21): 连接后账户类型探测 —— 平台只支持普通现货（现金）账户
# =============================================================================
# 产品裁决依据：本平台只跑普通现货（现金）账户、**无信用建模** —— 全链路
# ``StockAccount(account_id, "STOCK")``（``xttrader_types.py:21``）与 NT 侧
# ``AccountType.CASH``（``xttrader_client.py:608``），融资买入/融券卖出/担保品/
# 维持担保比例等语义在本地全链路缺失。而 ``_connect`` 此前**从不**校验柜台账号
# 类型 ⇒ 客户用信用（两融）户登录时照常跑、行为不可预期（R8-B-3 缺口；R8 清单
# 建议「连接后校验账户类型非现金户启动即拒」）。
#
# SDK 面：``query_account_infos()``（API 权威文档 ``.trae/rules/xtquant_xttrader_api.md:1742``；
# 字段表 ``:766`` ``XtAccountInfo.account_type``；账号类型数据字典 ``:331-338`` 给出
# **命名常量** ``xtconstant.SECURITY_ACCOUNT`` / ``xtconstant.CREDIT_ACCOUNT``）。
# 本仓此前零调用该接口（首次引入）。
#
# 判据纪律：一律**命名常量判等**、禁止硬编码 int（各 SDK 版本枚举值不保证一致，
# 文档是唯一权威）；常量缺失（无 SDK / 旧版无常量）时判「不可用」并跳过 ——
# 绝不拿猜出来的值硬拦启停。
ACCOUNT_TYPE_CASH = "cash"
ACCOUNT_TYPE_CREDIT = "credit"
ACCOUNT_TYPE_UNKNOWN = "unknown"

# 审计留痕 cmd 名（与 ``xtquant_connect`` 同族，便于运维 grep 启动期账户定性）。
ACCOUNT_TYPE_AUDIT_CMD = "xtquant_account_type_check"


def resolve_account_type_constants() -> tuple[Any, Any] | None:
    """SDK 命名常量单源解析：``(SECURITY_ACCOUNT, CREDIT_ACCOUNT)``，缺则 ``None``.

    无 SDK（``xtconstant is None``）或该 SDK 版本未定义常量时回 ``None`` —— 调用方
    据此判「探测不可用」并跳过（三态之第三态），**绝不回落硬编码 int**（各版本枚举值
    不保证一致，SDK 文档数据字典是唯一权威）。
    """
    if xtconstant is None:
        return None
    security_account = getattr(xtconstant, "SECURITY_ACCOUNT", None)
    credit_account = getattr(xtconstant, "CREDIT_ACCOUNT", None)
    if security_account is None or credit_account is None:
        return None
    return security_account, credit_account


def classify_account_type(
    infos: Any,
    account_id: str,
    *,
    security_account: Any,
    credit_account: Any,
) -> tuple[str, Any]:
    """按命名常量判等给出**本户**定性，返回 ``(定性 token, account_type 原值|None)``.

    为什么先按 ``account_id`` 定位本户：``query_account_infos()`` 返回的是**该终端上
    全部资金账号**（不止本进程配置的那个）。若对整张列表做「见到信用即拒」，同终端上
    他户信用账户会把合法现货客户误伤成拒启。故逐条全等（strip 后）匹配本户，再只看
    本户的 ``account_type``。

    非股票/非信用（期货、期权、港通……）回「未知」：平台不支持这些类型，但**不用未经
    验证的判据硬拦启停**（brief ③：不可用/未知 → 不猜），原值随返回带上供留痕取证。
    """
    wanted = str(account_id).strip()
    for info in infos:
        if str(getattr(info, "account_id", "")).strip() != wanted:
            continue
        account_type = getattr(info, "account_type", None)
        if account_type == credit_account:
            return ACCOUNT_TYPE_CREDIT, account_type
        if account_type == security_account:
            return ACCOUNT_TYPE_CASH, account_type
        return ACCOUNT_TYPE_UNKNOWN, account_type
    return ACCOUNT_TYPE_UNKNOWN, None


def _write_account_type_audit(
    client: Any, payload: dict[str, Any], success: bool, error: str = ""
) -> None:
    """账户类型探测审计留痕（桩客户端无该入口时安全跳过，镜像 ``_maybe_note_sdk_hang``）."""
    if not hasattr(client, "_write_audit"):
        return
    try:
        client._write_audit(ACCOUNT_TYPE_AUDIT_CMD, payload, success, error)
    except Exception as exc:  # 留痕失败不得改变门控决策
        logger.warning("xtquant 账户类型探测审计留痕失败: %s", exc)


def _account_type_not_probed(client: Any, account_id: str, reason: str) -> str:
    """未知态：告警 + 留痕后跳过（不猜，**不硬拦启停**）."""
    logger.warning(
        "xtquant 账户类型探测不可用/未知（%s）—— 不猜、跳过账户类型门控，按既有流程继续（账户 %s）",
        reason,
        account_id,
    )
    _write_account_type_audit(
        client,
        {
            "account_id": account_id,
            "account_type_verdict": ACCOUNT_TYPE_UNKNOWN,
            "reason": reason,
        },
        False,
        reason,
    )
    return ACCOUNT_TYPE_UNKNOWN


def _notify_credit_account(account_id: str, message: str) -> None:
    """信用账户 = 真金路径上的产品级不支持，best-effort 外发告警（通道未配不影响启动决策）."""
    try:
        from my_trader_pkg.adapters.alert_notifier import send_alert

        send_alert(
            title=f"xtquant 账户 {account_id} 是信用（两融）账户 —— 平台不支持",
            message=message,
            level="critical",
            category="xtquant_trader",
        )
    except Exception as exc:
        logger.error("xtquant 信用账户告警发送失败: %s", exc)


def probe_account_type(client: Any) -> str:
    """连接后账户类型探测 + 门控（R8-B-3 三态），返回定性 token.

    调用点：``_connect`` 连接成功之后、置 CONNECTED 与账户注册/心跳/恢复**之前**
    （必须在任何「已连接/可交易」宣称之前拒启）；仅在**启动/首次连接期**跑一次，
    与下单热路径无关（热路径零新增开销）。

    三态语义（brief ③）：
    - **信用** → 明示「不支持」：严格模式 ``MT_LIVE_TRADING_STRICT=1``（与
      ``adapters/huaxin/live_trading_guard`` 同族严格 ``"1"`` 语义，借
      ``env_utils.env_truthy_strict_one`` 单源）**fail-closed 拒进入交易**（抛
      ``RuntimeError`` 让启动 fail-fast）；默认档 ERROR 级告警 + 审计留痕后继续。
    - **股票（现金）** → info 留一行，正常继续。
    - **不可用/未知** → 告警 + 留痕后跳过（不猜）。

    阻塞式 SDK 查询由调用方放线程池并**有界等待**（XTAUD-D-01 同款）；本函数自身不
    吞异常 —— 唯一会抛出的是上面的严格模式拒启（fail-closed），SDK 查询异常在函数内
    收敛为「未知」态。
    """
    account_id = str(client._account_id)
    constants = resolve_account_type_constants()
    if constants is None:
        return _account_type_not_probed(
            client,
            account_id,
            "SDK 未提供账号类型命名常量（xtconstant.SECURITY_ACCOUNT/CREDIT_ACCOUNT 缺失）",
        )
    security_account, credit_account = constants
    try:
        infos = client._xt_trader.query_account_infos()
        verdict, raw_type = classify_account_type(
            infos,
            account_id,
            security_account=security_account,
            credit_account=credit_account,
        )
    except Exception as exc:
        return _account_type_not_probed(
            client, account_id, f"query_account_infos 调用/解析失败: {exc!r}"
        )

    payload = {
        "account_id": account_id,
        "account_type_verdict": verdict,
        "account_type_raw": repr(raw_type),
    }
    if verdict == ACCOUNT_TYPE_CASH:
        logger.info(
            "xtquant 账户类型探测: 账户 %s 为普通现货（现金）账户（account_type=%r），正常继续",
            account_id,
            raw_type,
        )
        _write_account_type_audit(client, payload, True)
        return verdict

    if verdict == ACCOUNT_TYPE_CREDIT:
        message = (
            f"账户 {account_id} 是信用（两融）账户（account_type={raw_type!r} = "
            "xtconstant.CREDIT_ACCOUNT）：平台只支持普通现货（现金）账户、无信用建模"
            "（融资买入/融券卖出/担保品/维持担保比例等语义全链路缺失）—— 不支持。"
        )
        strict = env_truthy_strict_one("MT_LIVE_TRADING_STRICT")
        if strict:
            message += " 严格模式 MT_LIVE_TRADING_STRICT=1 → fail-closed 拒绝进入交易（中止启动）。"
        else:
            message += (
                " 未启用严格模式（MT_LIVE_TRADING_STRICT≠1）：ERROR 告警 + 审计留痕后继续启动；"
                "请改用普通现货账户，或设 MT_LIVE_TRADING_STRICT=1 改为拒启。"
            )
        logger.error("%s", message)
        _notify_credit_account(account_id, message)
        _write_account_type_audit(client, payload, False, message)
        if strict:
            raise RuntimeError(message)
        return verdict

    reason = (
        "query_account_infos 返回列表内无本户（account_id 不匹配）"
        if raw_type is None
        else f"账号类型 {raw_type!r} 既非 xtconstant.SECURITY_ACCOUNT 也非 xtconstant.CREDIT_ACCOUNT"
    )
    return _account_type_not_probed(client, account_id, reason)


def _open_trader_session(client: Any, *, phase: str) -> tuple[Any, _XtQuantCallback]:
    """建/重建 MiniQMT 交易会话（OR-14 单实现, 2026-09-06）.

    ``_connect._sync_connect`` 与 ``_reconnect_trader._sync_reconnect`` 原为
    两份逐字同构闭包（epoch 快照 → 新 session → 构造/注册 → start/connect/
    subscribe → 宽松时序 → 代际失配 ghost 自停 → 半启动失败 stop 防线程泄漏），
    同源双实现漂移面大。收敛为本函数, 两闭包名保留为薄转发
    （``run_in_executor`` 调用形态与源码文本断言不变）。

    ``phase`` 仅进 stale 标记文案（"connect" / "reconnect"）。
    """
    from my_trader_pkg.adapters.xtquant.xttrader_callback import _XtQuantCallback

    # R10-C-6（2026-09-22 第十轮复核）：建连前做一次 xtquant 版本运行期探测 ——
    # 客户机 QMT 自动升级会带来 SDK 行为漂移，而此前只在构建期校验（发行链钉
    # 250807 / 禁 250516.1.1），运行期静默。失败不阻断建连。
    _log_xtquant_version_once()
    epoch = getattr(client, "connect_epoch", 0)
    session_id = client._next_session_id()
    trader = XtQuantTrader(client._userdata_dir, session_id)  # pragma: no mutate
    cb = _XtQuantCallback(client)  # R3-5: 存储回调实例,供心跳推PA使用
    trader.register_callback(cb)
    try:
        trader.start()
        if trader.connect() != 0:
            raise RuntimeError("xttrader 连接 MiniQMT 失败")
        acc = StockAccount(client._account_id, "STOCK")  # pragma: no mutate
        if trader.subscribe(acc) != 0:
            raise RuntimeError(f"xttrader 订阅账户 {client._account_id} 失败")
        # 开启宽松时序：subscribe 后 MiniQMT 持续推送回调，未开启则
        # order_stock 同步返回值排队在回调之后，永远等不到 → 死锁。
        trader.set_relaxed_response_order_enabled(True)
        if getattr(client, "connect_epoch", 0) != epoch:
            # 24h 审计 R9: 等待方已超时/放弃 (stop 或下一轮尝试) 而本线程
            # 慢成功 —— 迟到的已连 trader 无人持柄 = ghost。自停清理。
            with contextlib.suppress(Exception):
                trader.stop()
            raise RuntimeError(f"stale {phase} (epoch changed)")
    except Exception:
        # P3 (独立审计 2026-08-13): start 后 connect/subscribe 失败时
        # 必须 stop 半启动实例 —— 否则每次失败重试泄漏一个 SDK 后台线程.
        with contextlib.suppress(Exception):
            trader.stop()
        raise
    return trader, cb


def probe_trader_session(userdata_dir: str, account: str, *, timeout: float = 30.0) -> bool:
    """轻量交易通道就绪探针：``connect()==0`` 且 ``subscribe(account)==0`` 才就绪（``docs/xttrader.md``）。

    只 ``start/connect/subscribe``，不下单、不注册回调，副作用最小；有界线程超时兜底
    （对齐引擎 ``_connect_timeout_sec=30``），构造/连接/订阅任一失败或超时一律按未就绪返回。
    """
    from concurrent.futures import ThreadPoolExecutor

    if XtQuantTrader is None:
        return False
    session_id = int(time.time() * 1000) % 2_000_000_000
    trader = None
    ready = False
    ex = ThreadPoolExecutor(max_workers=1)
    try:
        trader = XtQuantTrader(userdata_dir, session_id)
        acc = StockAccount(account, "STOCK")

        def _probe() -> bool:
            trader.start()
            if int(trader.connect()) != 0:
                return False
            return int(trader.subscribe(acc)) == 0

        ready = bool(ex.submit(_probe).result(timeout=timeout))
    except TimeoutError:
        logger.info("xttrader 交易通道探针超时（%.0fs），视为未就绪", timeout)
    except Exception:
        logger.info("xttrader 交易通道探针失败（视为未就绪）", exc_info=True)
    finally:
        ex.shutdown(wait=False, cancel_futures=True)
        if trader is not None:
            with contextlib.suppress(Exception):
                trader.stop()
    return ready


class XtQuantLifecycleMixin:
    # 急停/停机软关闭超时 (秒) —— 原 getattr(self, '_STOP_TIMEOUT_SEC', 10.0)
    # 防御式默认 (属性从未在别处赋值, 恒 10.0), 类常量化后语义不变。
    _STOP_TIMEOUT_SEC: float = 10.0
    # G5-1 (执行域审计 2026-09-15) 属性类级声明 —— 装配期注入(_register_owning_
    # account_id)或运行期翻转, 未注入时取类默认(空=单账户部署无需上报; None=
    # 尚无状态), 取代散点防御 getattr(code_debt_private_getattr 棘轮只减不增)。
    _owning_account_id: str = ""
    _account_status_last: bool | None = None

    """连接/重连/心跳生命周期管理 Mixin (从 xttrader_client.py 提取)."""

    _rich_quote_provider_handle: Any | None = None

    def _register_rich_quote_provider(self) -> None:
        """注册现有取价回调，不探测、连接或切换行情来源。"""
        try:
            from my_trader_pkg.market.market_data_view import get_market_data_view

            if self._rich_quote_provider_handle is None:
                self._rich_quote_provider_handle = self._provide_rich_quote
            get_market_data_view().set_rich_quote_provider(
                self._rich_quote_provider_handle, venues=("SH", "SZ", "BJ")
            )
            self._log.info("xttrader rich_quote_provider 已注册 (venues=SH/SZ/BJ)")
        except Exception as exc:
            self._log.error(f"注册 xttrader rich_quote_provider 失败 (全天拒单风险): {exc}")

    def _unregister_rich_quote_provider(self) -> None:
        """仅注销本实例的 venue 槽，保留其他实例的有效注册。"""
        if self._rich_quote_provider_handle is None:
            return
        try:
            from my_trader_pkg.market.market_data_view import get_market_data_view

            get_market_data_view().unregister_rich_quote_provider(
                self._rich_quote_provider_handle, venues=("SH", "SZ", "BJ")
            )
            self._rich_quote_provider_handle = None
        except Exception as exc:
            self._log.debug(f"注销 xttrader rich_quote_provider 失败 (non-fatal): {exc}")

    async def _connect(self) -> None:
        from my_trader_pkg.adapters.xtquant.xttrader_client import (
            _XTDATA_AVAILABLE,
            _ensure_xtdata_connected,
        )

        # BigQMT backend 的工厂已注入 ExecutionPort/Facade；此分支只走
        # bridge RPC，不触达 MiniQMT XtQuantTrader 生命周期。
        execution_port = _private_attr(self, "_execution_port")
        execution_facade = _private_attr(self, "_execution_facade")
        if execution_port is not None and execution_facade is not None:
            self._shutting_down = False
            self._xt_trader = execution_facade
            await asyncio.wait_for(
                self._loop.run_in_executor(
                    None,
                    lambda: execution_facade.connect(
                        required_capabilities=tuple(
                            getattr(_private_attr(self, "_config"), "required_capabilities", ())
                            or ()
                        )
                    ),
                ),
                timeout=float(_private_attr(self, "_connect_timeout_sec", 30.0) or 30.0),
            )
            # BigQMT 事件通过 RPC stream 投递，必须把端口回报接到现有
            # XtQuantCallback；否则 poll_events 即使读到事件也无人消费。
            if _private_attr(self, "_xt_callback") is None:
                from my_trader_pkg.adapters.xtquant.xttrader_callback import _XtQuantCallback

                self._xt_callback = _XtQuantCallback(self)
            for event_name, handler_name in (
                ("on_stock_order", "_on_bigqmt_order"),
                ("on_stock_trade", "_on_bigqmt_trade"),
            ):
                register = getattr(execution_facade, event_name, None)
                handler = getattr(self, handler_name)
                if callable(register):
                    register(handler)
                else:
                    register = getattr(execution_port, event_name, None)
                    if callable(register):
                        register(handler)
            self._start_bigqmt_event_polling()
            self._trader_reconnect_state = "CONNECTED"
            self._trader_connected.set()
            self._set_connected(True)
            self._register_rich_quote_provider()
            # 复用现有启动期账户注册、心跳、DLQ/对账和崩溃恢复接线，
            # 仅替换底层会话建立方式；这些步骤不能因 BigQMT 快速返回而跳过。
            if hasattr(self, "_run_restart_recovery_guarded") and _crash_recovery_enabled():
                self._trader_reconnect_state = "RECONCILING"
            # hasattr 探测 + 直调: 这三步是类方法, ``vars()`` 只能读实例属性,
            # 用实例字典探测会静默跳过 (BigQMT 连接后账户注册/心跳/恢复门控全失效)。
            if hasattr(self, "_register_initial_account_state"):
                await self._register_initial_account_state()
            if hasattr(self, "_start_heartbeat"):
                self._start_heartbeat()
            # 大QMT 无 on_stock_position 推送: 连接返回前把柜台持仓投影到 PA,
            # 否则 dashboard 的持仓数/市值/浮动盈亏要等 mass status, 而 mass
            # status 在委托/成交报告阶段失败时到不了持仓阶段。
            await self._refresh_bigqmt_position_snapshot()
            for starter_name in ("_start_dlq_retry_worker", "_start_periodic_reconciliation"):
                starter = getattr(self, starter_name, None)
                if callable(starter):
                    starter()
            recovered_ok = True
            if hasattr(self, "_run_restart_recovery_guarded"):
                recovered_ok = bool(await self._run_restart_recovery_guarded())
            else:
                recover = getattr(self, "recover_xtquant_after_restart", None)
                if callable(recover):
                    await recover()
            # 2026-12-09 现场：BigQMT **初始连接**从不调用 complete_recovery（只有
            # _reconnect_bigqmt_execution 路径调），而 ExecutionPort.connect() 把 health
            # 置 CONNECTING；在没有 order/trade 事件可回放的空闲通道上（夜间/重启后
            # 无成交），健康态永远停在 CONNECTING → execution_admission 拒绝**所有**
            # 委托（含平仓），报 `execution_health_not_healthy (exec=CONNECTING)`。
            # 恢复屏障成功后再解除，与重连路径同口径；恢复未完成（RECONCILING）仍拒单。
            if recovered_ok:
                complete = getattr(execution_port, "complete_recovery", None)
                if callable(complete):
                    complete()
            self._log.info("BigQMT ExecutionPort connected")
            return

        # NT ``reconcile_execution_state`` 启动期调
        # ``LiveExecutionClient.generate_mass_status``, 构造
        # ``ExecutionMassStatus(account_id=self.account_id, ...)``. 但
        # xttrader_client 从未给 NT 基类 ``self.account_id`` 赋值——只在自己
        # ``self._account_id`` 持配置. 后续 ``mass_status.to_pyo3()`` 跑
        # ``self.account_id.value`` → ``AttributeError: 'NoneType'``, 沉没在
        # ``run_async`` 的 task 异常里, ``Trader.start`` 永不点火, on_start 不跑,
        # msgbus 订阅不生效, 前端 K 线/分时丢实时.
        #
        # 这里最早期把配置中的 ``XTQUANT_ACCOUNT_ID`` 注入 NT 基类,
        # dry-run / 真连 都走得通; 真实 ``on_stock_asset`` 回调后会再
        # ``generate_account_state`` 覆盖余额, AccountId 一致不冲突.
        if self._account_id:
            try:
                from nautilus_trader.model import AccountId

                # NT AccountId 强制 ``<issuer>-<number>`` 格式且 issuer 必须
                # 等于 ``self.id`` (client_id). 用 ``XTQUANT-<acct>`` 拼.
                acc_id_str = self._account_id  # pragma: no mutate
                if "-" not in acc_id_str:
                    acc_id_str = f"{self.id.value}-{self._account_id}"  # pragma: no mutate
                self._set_account_id(AccountId(acc_id_str))
                self._log.info(
                    f"xttrader: NT account_id 已注入 ({acc_id_str}); "
                    f"reconcile_execution_state 不再因 None account_id 抛 AttributeError"
                )
            except Exception as e:
                self._log.warning(f"xttrader: _set_account_id({self._account_id!r}) 失败: {e}")

        if not self._userdata_dir or not self._account_id:
            logger.warning("xttrader: userdata_dir 或 account_id 为空，跳过交易登录 (dry-run)")
            self._trader_connected.set()
            return

        # pyright 交叉审计 (2026-08-15): xtquant 未安装时 XtQuantTrader 置 None,
        # 修复前会一路走到 _sync_connect 里 ``None(...)`` → TypeError, 经 3 次
        # 重试后以晦涩报错 fail-fast. 入口即检, 报错语义明确且不浪费重试.
        if XtQuantTrader is None:
            raise RuntimeError(
                "xtquant SDK 未安装（import xtquant.xttrader 失败），无法建立 MiniQMT 交易连接"
            )

        self._shutting_down = False  # pragma: no mutate
        self._log.info("Connecting xttrader...")

        # T-2: 阻塞式 SDK connect/subscribe 下线程，避免冻住唯一事件循环
        def _sync_connect() -> tuple[Any, _XtQuantCallback]:
            # OR-14: 与 _sync_reconnect 同源 —— 会话开建单实现见 _open_trader_session。
            return _open_trader_session(self, phase="connect")

        # P2-15 (2026-08-11, T12 闭环): 初始连接失败重试 —— 对齐
        # _reconnect_trader 的 RetryPolicy 退避；全部失败才向上抛（引擎
        # fail-fast，不再「晚启动 MiniQMT 即整场死亡」）.
        _conn_max = max(1, int(getattr(self, "_RECONNECT_MAX_ATTEMPTS", 3) or 3))
        _last_conn_err: Exception | None = None
        # XTAUD-D-01 (上线前终审 2026-08-21): 生命周期 SDK 调用有界等待 ——
        # SDK start/connect/subscribe 在半死态可无限挂起, 裸 run_in_executor
        # 会让 _connect 永不返回 (引擎启动挂死)。wait_for 超时抛 TimeoutError
        # 被下方 except Exception 捕获进入重试; 挂死线程留在后台 (同
        # fund_query B-1 取舍), 事件循环不再被永久冻结。
        _lc_timeout = float(self._connect_timeout_sec or 30.0)

        for _attempt in range(1, _conn_max + 1):
            # 24h 审计 R9: 每轮尝试升代 (ghost 回收单机制 = 代际守卫; 超时/失败
            # 路径在 except 另升代, 覆盖退避窗口 —— 见下方).
            self.connect_epoch = getattr(self, "connect_epoch", 0) + 1
            try:
                self._xt_trader, self._xt_callback = await asyncio.wait_for(
                    self._loop.run_in_executor(None, _sync_connect),
                    timeout=_lc_timeout,
                )
                _last_conn_err = None
                break
            except Exception as _ce:
                # 24h 审计 S9+R9 收敛 (对齐 _reconnect_trader XP-018 盲核 A1, #3837):
                # 失败/超时即升代 —— 退避 sleep 期间/末次 attempt 后慢成功的线程据此
                # 代际失配自停, 覆盖原 S9 done-callback reaper 的退避窗口; reaper
                # 已删除, ghost 回收收敛为代际守卫单机制。
                self.connect_epoch = getattr(self, "connect_epoch", 0) + 1
                _last_conn_err = _ce
                self._log.warning(f"xttrader 初始连接第 {_attempt}/{_conn_max} 次失败: {_ce}")
                if _attempt < _conn_max:
                    _delay = RetryPolicy(
                        base_delay=getattr(self, "_RECONNECT_BASE_DELAY", 1.0),
                        backoff_factor=2.0,
                        max_delay=getattr(self, "_RECONNECT_MAX_DELAY", 30.0),
                        jitter=False,
                    ).delay_for_attempt(_attempt)
                    await asyncio.sleep(_delay)
        if _last_conn_err is not None:
            raise RuntimeError(f"xttrader 初始连接 {_conn_max} 次全部失败: {_last_conn_err}")

        # R8-B-3 (2026-09-21) 账户类型探测/门控：必须挂在**会话已活、但尚未宣称
        # 「已连接/可交易」之前** —— 命中信用账户且严格模式时在此 fail-closed 拒启，
        # 此时 `_set_connected`/账户注册/心跳/崩溃恢复/worker 全未发生（否则「已连接」
        # 已对外可见、交易相关动作已起步，再拒就成了半启动态）。探测只在启动/首次
        # 连接期跑一次，与下单热路径无关：热路径零新增判据、零新增开销。
        # 有界等待（XTAUD-D-01 同款）：SDK 半死态下 query 可无限挂起，超时即判
        # 「探测不可用」→ 告警后跳过（不猜）；探针自身只在「信用 + 严格模式」时抛
        # RuntimeError（fail-closed），故此处**只**接超时，不吞其余异常。
        # 24h 审计清偿（2026-09-22，F-C-02）：严格模式下超时不能「跳过」——
        # wait_for 只取消包装 future，迟到线程若判出信用账户，其 RuntimeError 只能
        # 落在被遗弃线程（未检索异常），主流程已宣称 CONNECTED，fail-closed 被
        # 整体绕过。严格模式 = 宁可错杀：超时即拒启（与 pre_flight_check 的
        # 「生产必须 MT_LIVE_TRADING_STRICT=1」同语义）。shield 让迟到的线程结果
        # 可观测（XA-G5-03 同款），避免「线程异常从未被检索」的噪音。
        _probe_fut = self._loop.run_in_executor(None, probe_account_type, self)
        try:
            await asyncio.wait_for(
                asyncio.shield(_probe_fut),
                timeout=_recovery_rpc_timeout_sec(self),
            )
        except TimeoutError as _probe_to:
            if env_truthy_strict_one("MT_LIVE_TRADING_STRICT"):
                raise RuntimeError(
                    "xtquant 账户类型探测超时（SDK 查询挂起）—— 严格模式 "
                    "MT_LIVE_TRADING_STRICT=1 不猜、不越过账户类型门控：拒绝进入交易（中止启动）。"
                ) from _probe_to
            logger.warning(
                "xtquant 账户类型探测超时（SDK 查询挂起）—— 不猜、跳过账户类型门控，"
                "按既有流程继续: %s",
                _probe_to,
            )

            def _log_late_probe_result(f: Any) -> None:
                """迟到探测异常可观测化（已被超时旁路，不改变已继续的启动）。"""
                try:
                    exc = f.exception()
                except asyncio.CancelledError:
                    return
                if exc is not None:
                    logger.warning("账户类型探测迟到结果异常（超时旁路）: %s", exc)

            _probe_fut.add_done_callback(_log_late_probe_result)

        self._trader_investor_id = self._account_id  # pragma: no mutate
        self._trader_reconnect_state = "CONNECTED"  # pragma: no mutate
        self._set_connected(True)  # pragma: no mutate
        self._log.info("xttrader connected")
        # P3-B4 (2026-08-11): 注册 xtquant 资金查询 provider（自动注入全局单源，
        # NAV/EOD/Web 统一经 get_fund_query_provider 查询）.
        try:
            from my_trader_pkg.adapters.xtquant.fund_query import XtQuantFundQueryProvider

            self._fund_provider = XtQuantFundQueryProvider(client=self)
            self._log.info("xtquant FundQueryProvider 已注册")
        except Exception as _fpe:
            self._log.warning(f"xtquant FundQueryProvider 注册失败: {_fpe}")
        # M-10: 连接成功审计.
        self._write_audit(
            "xtquant_connect",
            {"account": self._account_id, "userdata_dir": self._userdata_dir},
            True,
        )

        if _XTDATA_AVAILABLE:
            # XP-017 (24h 审计 2026-08-21): 注册先行 —— provider 注册只占
            # MarketDataView 槽位, 不依赖行情连接成功。原实现注册与
            # wait_for(_ensure_xtdata_connected) 同处一个 try: xtdata.connect
            # 半死态超时即跳过注册, 且重连不补 → 全天所有订单 (含平仓卖单)
            # 被 order_validators fail-close 拒绝。注册独立 try 后, 连接等待
            # 超时仅 warn 不阻断交易主链; 行情恢复后 quotes 即经槽位供给。
            self._register_rich_quote_provider()
            try:
                # XTAUD-D-01: _ensure_xtdata_connected 有界等待 —— rich-quote 是
                # 增强路径, 超时仅 warn 不阻断交易主链 (xtdata.connect 半死态
                # 可挂起)。
                await asyncio.wait_for(
                    self._loop.run_in_executor(None, _ensure_xtdata_connected),
                    timeout=_lc_timeout,
                )
            except Exception as e:
                self._log.warning(f"xtdata 行情连接等待失败/超时 (非阻断): {e}")

        # 启动竞争修复 (2026-06-26): 在 _connect 返回前**同步**注册账户 AccountState,
        # 确保后续 NT reconcile_execution_state(generate_mass_status)处理对账持仓 fill
        # 时账户已在 NT cache。否则账户仅由心跳首个 tick 异步注册,与对账存在毫秒级竞争:
        # 对账抢先 → ExecEngine "Cannot handle order fill: no account found" → 隔夜底仓
        # fill 被丢弃 → net_position=0 → require_base_position 的策略全天空转。
        # XA-G3-03 (适配层审计 20260915): 崩溃恢复门控**前移** —— 旧时序先置
        # CONNECTED(:233) 再经账户注册/心跳/worker 启动(最坏 ~65s)才进
        # _run_restart_recovery_guarded 置 RECONCILING, 窗口内 _is_trader_ready()
        # ==True, Web/IPC 便捷链可对未对账的本地未决单下真单(与恢复判死竞态可
        # 双开, 即 XT-07 威胁模型本身)。恢复入口存在且未显式关闭时先行拒单,
        # 恢复完成/跳过由 guard 正常回落 CONNECTED。
        if hasattr(self, "_run_restart_recovery_guarded") and _crash_recovery_enabled():
            self._trader_reconnect_state = "RECONCILING"  # pragma: no mutate
            self._log.info("xttrader 连接后先置 RECONCILING (恢复门控前移, 恢复完成前便捷链拒新单)")
        await self._register_initial_account_state()

        self._start_heartbeat()

        # P1 移植 (2026-08-11): DLQ 重试 worker + 定时对账 worker 接线.
        # callable 守卫兼容既有鸭子测试（SimpleNamespace 只绑部分方法）.
        _s_dlq = getattr(self, "_start_dlq_retry_worker", None)
        if callable(_s_dlq):
            _s_dlq()
        _s_pr = getattr(self, "_start_periodic_reconciliation", None)
        if callable(_s_pr):
            _s_pr()

        # P0-B B5 ① (2026-08-09): 登录成功后触发崩溃恢复（venue=XTQUANT）。
        # 从本地 BrokerOrderRepo 读未决订单 → 通用 recover_after_restart 向柜台
        # 对账重建终态（补发缺失的 Accepted/Filled、标 REJECTED 超时单、解除
        # uncertain 登记）。crash_recovery_enabled 默认 True；显式关闭时跳过
        # （fail-close 场景需人工确认）。断言等异常由 Mixin 内部捕获并审计留痕，
        # 不阻断 _connect 后续返回。
        # callable 守卫兼容既有鸭子测试桩（只绑部分方法的 SimpleNamespace）
        _s_rr = getattr(self, "_run_restart_recovery_guarded", None)
        if callable(_s_rr):
            await _s_rr()
        else:
            await self.recover_xtquant_after_restart()

    async def _run_restart_recovery_guarded(self) -> bool:
        """XT-07 (2026-08-16): 崩溃恢复窗口门控 —— 恢复期间置 RECONCILING 拒新单.

        旧实现 ``_connect`` 先置 CONNECTED 再跑恢复（读本地未决单→柜台对账→逐单
        补发/判死）：恢复期间 NT 路径因 Trader 未 start 不下单，但便捷接口
        （Web/IPC 直发 submit_limit_order，仅查 _is_trader_ready）可下单 —— 与恢复
        随后把同标的旧单判 REJECTED 的竞态可双开（华鑫 Phase -1 三态拒单挡住此
        场景，xtquant 此前缺失）。RECONCILING 态下 Gate1/_is_trader_ready/权威
        风控入口 pre_trade_risk_check Phase -1 均拒单。恢复异常/仍有未决单时保持
        RECONCILING（fail-closed 待人工）并置 ``_crash_recovery_incomplete``，否则回
        CONNECTED。返回 True 表示可以接单，False 表示必须继续拒单。
        """
        _cr_enabled = _crash_recovery_enabled()
        if not _cr_enabled:
            # 显式关闭崩溃恢复 = 放弃 RECONCILING 门控；清未完成旗标以免重连误拒。
            self._crash_recovery_incomplete = False  # pragma: no mutate
            return True
        self._trader_reconnect_state = "RECONCILING"  # pragma: no mutate
        self._log.info("xttrader 崩溃恢复中（RECONCILING：Gate1/便捷接口/风控 Phase -1 拒单）")
        _keep_reconciling = False
        try:
            _res = await self.recover_xtquant_after_restart()
            # MS-S0-02 (2026-09-13 钱侧审计): 恢复彻底失败返回
            # {recovered:0, still_pending:0, errors:1}（入口级连续异常/最终失败），
            # 门控须与 still_pending 同维拦 errors —— 否则「恢复失败」被判
            # 「完成」置 CONNECTED 在未对清柜台状态下接单。XT-07 钉子只覆盖
            # 异常上抛形态，dict 形态此前无钉。
            # 成功、未决、错误分别逐单计数；已有成功单不能放行其余未决或错误单。
            if isinstance(_res, dict) and (
                _res.get("still_pending", 0) > 0 or _res.get("errors", 0) > 0
            ):
                _keep_reconciling = True
                self._log.error(
                    f"xtquant 崩溃恢复未完成（recovered={_res.get('recovered')} "
                    f"still_pending={_res.get('still_pending')} errors={_res.get('errors')}），"
                    "保持 RECONCILING 拒单待人工"
                )
        except Exception as _rec_e:
            _keep_reconciling = True
            logger.warning("xtquant 崩溃恢复入口异常 (保持 RECONCILING 拒单): %s", _rec_e)
        if _keep_reconciling:
            # 心跳 miss>=3 会先把 RECONCILING 改成 RECONNECTING；旗标跨过这次覆盖，
            # 让 _reconnect_trader 成功路径重跑恢复而不是无条件升 CONNECTED。
            self._crash_recovery_incomplete = True  # pragma: no mutate
            try:
                from my_trader_pkg.adapters.alert_notifier import send_alert

                send_alert(
                    title="xtquant 崩溃恢复未完成（通道保持拒单）",
                    message=(
                        f"账户 {getattr(self, '_account_id', '?')} 崩溃恢复失败/未完成，"
                        f"通道保持 RECONCILING 拒单（fail-closed）。本地未决单未完成对账重建，"
                        f"请人工核对柜台委托后重启引擎或手动恢复。"
                    ),
                    level="critical",
                    category="xtquant_trader",
                )
            except Exception as _alert_e:
                logger.error(f"xtquant 恢失败告警发送失败: {_alert_e}")
            return False
        self._crash_recovery_incomplete = False  # pragma: no mutate
        self._trader_reconnect_state = "CONNECTED"  # pragma: no mutate
        self._log.info("xttrader 崩溃恢复完成（CONNECTED，恢复接单）")
        return True

    def _start_bigqmt_event_polling(self) -> None:
        """启动 BigQMT 交易回报事件泵（幂等）。"""
        task = _private_attr(self, "_bigqmt_event_task")
        if task is not None and not task.done():
            return
        self._bigqmt_event_task = asyncio.ensure_future(self._bigqmt_event_loop())

    async def _stop_bigqmt_event_polling(self) -> None:
        task = _private_attr(self, "_bigqmt_event_task")
        if task is None:
            return
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        self._bigqmt_event_task = None

    async def _bigqmt_event_loop(self) -> None:
        """在 executor 中轮询 BigQMT order/trade stream，避免阻塞 event loop。"""
        port = _private_attr(self, "_execution_port")
        while not _private_attr(self, "_shutting_down", False) and port is not None:
            try:
                poll_events = getattr(port, "poll_events", None)
                if callable(poll_events):
                    await self._loop.run_in_executor(
                        None,
                        lambda fn=poll_events: fn(count=100, block_ms=0, claim=False),
                    )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                mark_error = getattr(getattr(port, "health", None), "mark_error", None)
                if callable(mark_error):
                    with contextlib.suppress(Exception):
                        mark_error(exc)
                with contextlib.suppress(Exception):
                    self._log.warning(f"BigQMT ExecutionPort 事件泵异常：{exc}")
                await asyncio.sleep(0.1)
            else:
                await asyncio.sleep(0.05)

    @staticmethod
    def _bigqmt_event_value(
        event: Any, raw: dict[str, Any], *names: str, default: Any = None
    ) -> Any:
        for name in names:
            value = getattr(event, name, None)
            if value not in (None, ""):
                return value
            value = raw.get(name)
            if value not in (None, ""):
                return value
        return default

    def _on_bigqmt_order(self, event: Any) -> None:
        """把 BigQMT OrderDTO 映射成旧 callback 需要的 SDK 兼容字段。"""
        callback = _private_attr(self, "_xt_callback")
        if callback is None:
            return
        raw = dict(getattr(event, "raw", {}) or {})
        order_id = XtQuantLifecycleMixin._bigqmt_event_value(
            event, raw, "order_id", "sysid", default=""
        )
        try:
            order_id = int(order_id)
        except (TypeError, ValueError):
            order_id = str(order_id)
        side = str(
            XtQuantLifecycleMixin._bigqmt_event_value(event, raw, "side", default="")
        ).upper()
        status = XtQuantLifecycleMixin._bigqmt_event_value(
            event, raw, "order_status", "status", default=""
        )
        status_map = {
            "ACCEPTED": ORDER_REPORTED,
            "UNREPORTED": ORDER_UNREPORTED,
            "WAIT_REPORTING": ORDER_WAIT_REPORTING,
            "REPORTED": ORDER_REPORTED,
            "REPORTED_CANCEL": ORDER_REPORTED_CANCEL,
            "PART_SUCC_CANCEL": ORDER_PARTSUCC_CANCEL,
            "PART_CANCELED": ORDER_PART_CANCEL,
            "PART_SUCCEEDED": ORDER_PART_SUCC,
            "FILLED": ORDER_SUCCEEDED,
            "SUCCEEDED": ORDER_SUCCEEDED,
            "CANCELED": ORDER_CANCEL_SUCCEEDED,
            "CANCELLED": ORDER_CANCEL_SUCCEEDED,
            "REJECTED": ORDER_JUNK,
        }
        sdk_status = status_map.get(str(status).upper(), status)
        compat = SimpleNamespace(
            stock_code=XtQuantLifecycleMixin._bigqmt_event_value(
                event, raw, "symbol", "stock_code", default=""
            ),
            order_id=order_id,
            order_sysid=XtQuantLifecycleMixin._bigqmt_event_value(
                event, raw, "order_sysid", "sysid", default=order_id
            ),
            order_status=sdk_status,
            order_type=XtQuantLifecycleMixin._bigqmt_event_value(
                event, raw, "order_type", default=""
            ),
            side=STOCK_BUY if side == "BUY" else STOCK_SELL if side == "SELL" else side,
            # Port 已归一为非空数值；真实零直接消费，非法值在回调投递前拒绝。
            order_volume=int(event.volume),
            traded_volume=int(event.traded_volume),
            order_remark=XtQuantLifecycleMixin._bigqmt_event_value(
                event, raw, "client_order_id", "order_remark", default=""
            ),
            strategy_id=XtQuantLifecycleMixin._bigqmt_event_value(
                event, raw, "strategy_id", default=""
            ),
            trade_ids=XtQuantLifecycleMixin._bigqmt_event_value(
                event, raw, "trade_ids", default=[]
            ),
            status_msg=XtQuantLifecycleMixin._bigqmt_event_value(
                event, raw, "message", "status_msg", default=""
            ),
        )
        callback.on_stock_order(compat)

    def _on_bigqmt_trade(self, event: Any) -> None:
        """把 BigQMT TradeDTO 映射成旧 callback 需要的 SDK 兼容字段。"""
        callback = _private_attr(self, "_xt_callback")
        if callback is None:
            return
        raw = dict(getattr(event, "raw", {}) or {})
        order_id = XtQuantLifecycleMixin._bigqmt_event_value(
            event, raw, "order_id", "sysid", default=""
        )
        try:
            order_id = int(order_id)
        except (TypeError, ValueError):
            order_id = str(order_id)
        side = str(
            XtQuantLifecycleMixin._bigqmt_event_value(event, raw, "side", default="")
        ).upper()
        compat = SimpleNamespace(
            stock_code=XtQuantLifecycleMixin._bigqmt_event_value(
                event, raw, "symbol", "stock_code", default=""
            ),
            order_id=order_id,
            order_sysid=XtQuantLifecycleMixin._bigqmt_event_value(
                event, raw, "order_sysid", "sysid", default=order_id
            ),
            traded_id=XtQuantLifecycleMixin._bigqmt_event_value(
                event, raw, "trade_id", "traded_id", default=""
            ),
            trade_id=XtQuantLifecycleMixin._bigqmt_event_value(
                event, raw, "trade_id", "traded_id", default=""
            ),
            # 数量与价格使用 Port 的归一字段；raw 仍保留时间等辅助元数据。
            traded_volume=int(event.volume),
            traded_price=float(event.price),
            traded_time=(
                int(
                    XtQuantLifecycleMixin._bigqmt_event_value(event, raw, "traded_time", default=0)
                    or 0
                )
                or int(
                    XtQuantLifecycleMixin._bigqmt_event_value(event, raw, "trade_ts_ns", default=0)
                    or 0
                )
                // 1_000_000_000
            ),
            order_remark=XtQuantLifecycleMixin._bigqmt_event_value(
                event, raw, "client_order_id", "order_remark", default=""
            ),
            order_type=STOCK_BUY if side == "BUY" else STOCK_SELL if side == "SELL" else side,
        )
        callback.on_stock_trade(compat)

    def _note_sdk_hang(self, ctx: str) -> None:
        """XTAUD-D-01 取舍观测: SDK wait_for 超时后挂死线程留后台, 计数留痕.

        第八轮 C1b-3: 旧实现零计数 —— 反复超时+重连周期会在 SDK 线程池
        遗留永久挂起的非 daemon 工作线程, 进程内累积泄漏无任何观测;
        此处累计计数并达阈值 critical 告警（人工核查/重启引擎）。
        """
        try:
            n = self._sdk_hang_count + 1
        except AttributeError:
            n = 1
        self._sdk_hang_count = n
        if n >= 3:
            self._log.error(
                f"xtquant SDK 调用累计挂死 {n} 次（最近: {ctx}）—— 挂死工作线程可能"
                "已在进程内累积泄漏, 建议人工核查/重启引擎"
            )

    async def _disconnect(self) -> None:
        from my_trader_pkg.adapters.xtquant.xttrader_client import (
            _XTDATA_AVAILABLE,
            _disconnect_xtdata,
            _reset_xt_hb_pool,
            _reset_xt_query_pool,
            _reset_xt_rpc_pool,
        )

        self._log.info("Disconnecting xttrader...")
        self._shutting_down = True  # pragma: no mutate
        execution_port = _private_attr(self, "_execution_port")
        execution_facade = _private_attr(self, "_execution_facade")
        if execution_port is not None and execution_facade is not None:
            await self._stop_bigqmt_event_polling()
            await self._stop_heartbeat()
            for event_name, handler_name in (
                ("unregister_callback", "_on_bigqmt_order"),
                ("unregister_callback", "_on_bigqmt_trade"),
            ):
                unregister = getattr(execution_port, event_name, None)
                if callable(unregister):
                    kind = "order" if "order" in handler_name else "trade"
                    with contextlib.suppress(Exception):
                        unregister(kind, getattr(self, handler_name))
            with contextlib.suppress(Exception):
                await self._loop.run_in_executor(None, execution_facade.disconnect)
            self._xt_trader = None
            self._trader_reconnect_state = "DISCONNECTED"
            self._trader_connected.clear()
            self._set_connected(False)
            self._unregister_rich_quote_provider()
            return
        # 24h 审计 R9: stop 升代 —— 在途 connect/reconnect 线程慢成功时发现
        # 代际失配 → 自停清理, 防 ghost trader (无人持柄的已连实例)。
        self.connect_epoch = getattr(self, "connect_epoch", 0) + 1
        # M-10: 审计 disconnect 触发 (生产合规可追溯).
        self._write_audit(
            "xtquant_disconnect",
            {"account": self._account_id},
            True,
        )

        await self._stop_heartbeat()

        # BUG-XTA-101 (XTA round1 审计 2026-08-19): 断连不再注入 MockFundQueryProvider。
        # 旧逻辑「恢复默认」把 Mock（is_available 恒 True + query_fund_balance 返回
        # timestamp=wall_ns>0 的假 100 万）注入全局单源 —— 引擎停止后 PA TTL 过期
        # 穿透即把假余额写进资金槽（实验实证：真实 5 万被覆盖为 100 万），
        # NAV/EOD/AI 工具/前端在窗口内全部呈现假资金。改为保留本实例占槽：
        # 下方 shutdown 软关闭后 _bounded_call 快速返回 None、is_available=False
        # （DISCONNECTED）阻断 PA 穿透，消费方回退 cached 真实旧值 —— 与华鑫通道
        # 行为对齐（华鑫断连从不换 Mock）。MockFundQueryProvider 全局默认单例
        # 形态（get_fund_query_provider 惰性回退）另行 DQ-XTA-6 裁决。
        if getattr(self, "_fund_provider", None) is not None:
            self._log.info(
                "xtquant FundQueryProvider 保留占槽（已 shutdown，断连窗口回退缓存真值，不换 Mock）"
            )

        # audit 2026-08-14（B 组预审 B-1 盲审二轮）：断连时软关闭 provider，
        # 让在飞查询快速失败（挂死 daemon 线程不阻塞进程退出）。
        _fund_prov = getattr(self, "_fund_provider", None)
        if _fund_prov is not None:
            with contextlib.suppress(Exception):
                _fund_prov.shutdown()

        # P1 移植 (2026-08-11): 对称停止后台 worker.
        _x_dlq = getattr(self, "_stop_dlq_retry_worker", None)
        if callable(_x_dlq):
            _x_dlq()
        _x_pr = getattr(self, "_stop_periodic_reconciliation", None)
        if callable(_x_pr):
            _x_pr()

        if self._xt_trader is not None:
            try:
                # R3-T4/T5: stop 仍走默认池 —— 排队 RPC 由下方 _reset_xt_rpc_pool
                # (cancel_futures=True) 取消; 个别正在运行的 RPC 线程无法抢占取消,
                # 其恢复后的登记由 _rpc_generation 代际守卫丢弃, 不会污染新 session.
                # XTAUD-D-01: stop 有界等待 —— SDK 半死态 stop 可挂起, 超时后
                # 置 None 继续断开流程 (挂死线程留后台, 不阻塞停机)。
                _stop_to = _stop_timeout_sec(self)
                await asyncio.wait_for(
                    self._loop.run_in_executor(None, self._xt_trader.stop),
                    timeout=_stop_to,
                )
            except TimeoutError:
                _maybe_note_sdk_hang(self, "stop")
                self._log.warning(
                    f"xttrader stop 超时 (>{_stop_to:.0f}s, SDK 疑半死), 置空句柄继续断开流程"
                )
            except Exception as e:
                self._log.warning(f"xttrader stop 异常: {e}")
            self._xt_trader = None  # pragma: no mutate

        self._trader_reconnect_state = "DISCONNECTED"  # pragma: no mutate
        # M-08: 清理 _order_id_map —— 重连后会建立新 session 的映射, 旧 coid
        # 若残留, 撤旧 coid 走 cancel_order_stock 会用上一个 session 的 oid,
        # 最坏导致误撤新 session 上同 oid 的真实订单.
        self._order_id_map.clear()
        self._coid_to_void.clear()  # N-2: 同步清理 venue_order_id 映射 (新 session 旧 coid 失效)
        # R3-9: 同步清理委托编号→coid 反查表 (新 session 旧映射失效). getattr 守卫兼容测试替身.
        _omap = getattr(self, "_oid_to_coid", None)
        if isinstance(_omap, dict):
            _omap.clear()
        # T-2 Phase 0: 断开时清 remark 预登记, 避免残留占用/误命中.
        _pending = getattr(self, "_pending_submit_by_remark", None)
        if isinstance(_pending, dict):
            _pending.clear()
        # R3-T3/T5: 释放在途 submit 的 cancel 等待者 (事件置位让其有界等待立即
        # 返回并回退原 NO_MAPPING 行为), 随后关闭旧 RPC 池 + 升代 + 重建 ——
        # 在途 RPC 恢复后的陈旧登记由代际守卫丢弃, 不再重写上面刚清空的映射表.
        _inflight = getattr(self, "_inflight_submits", None)
        if isinstance(_inflight, dict):
            for _evt in _inflight.values():
                with contextlib.suppress(Exception):
                    _evt.set()
            _inflight.clear()
        _reset_xt_rpc_pool(self)
        _reset_xt_hb_pool(self)  # R3-T2/ND-3: 心跳已停 (_stop_heartbeat 先行), 对称重置
        _reset_xt_query_pool(self)  # 审计 2026-09-13 (MS-B-07): 查询池对称重置
        # A-1: 对称注销 venue 专属 rich-quote，避免断开后死 provider 占槽（Gate2 全拒）
        if _XTDATA_AVAILABLE:
            self._unregister_rich_quote_provider()
        _disconnect_xtdata()
        self._log.info("xttrader disconnected")

    def _next_session_id(self) -> int:
        """R3-6 修复 (audit round3 2026-05-29): 单调递增的 xttrader session_id.

        旧实现 ``int(time.time())`` 在 1 秒内双重连会碰撞(同 session_id + 同
        userdata_dir 可能扰动 SDK 会话状态). 迅投官方重连范式即"新建实例 + session_id
        自增". 此处保证严格递增且不重复(同秒内也 +1).
        """
        # 锁纪律 P3 (锁分析报告 2026-08-15, N-4): 读-改-写加锁原子化，
        # 防御未来并发重连场景的 session_id 碰撞。
        with self._session_id_lock:
            sid = int(time.time())
            if sid <= self._last_session_id:
                sid = self._last_session_id + 1
            self._last_session_id = sid
        return sid

    async def _refresh_bigqmt_position_snapshot(self) -> bool:
        """BigQMT 执行域专用: 查询柜台持仓并原子投影到 PA 展示快照.

        大QMT 没有 MiniQMT 的 ``on_stock_position`` 推送; 此前 PA 快照只依赖 NT
        mass status 内的 ``_generate_position_status_reports``, 该阶段排在委托/
        成交报告之后, 任一前序阶段失败即整轮中止 ⇒ 持仓永远到不了 dashboard。
        这里在连接建立与 30s 周期对账时直接查柜台并投影, 与 mass status 解耦。

        仅当工厂注入了 BigQMT ``_execution_facade`` 时执行; MiniQMT 直连 / paper /
        华鑫客户端没有该槽 ⇒ 直接返回 ``False``, 行为零变化。查询失败/结果未知时
        ``refresh_position_snapshot`` 保留旧快照, 不阻断连接或对账。
        """
        if _private_attr(self, "_execution_facade") is None:
            return False
        # 测试替身 / 未接对账 Mixin 的探针可能没有查询方法; 缺失即不刷新。
        if not hasattr(self, "_query_stock_positions_sync"):
            return False
        from .xttrader_position_projection import refresh_position_snapshot

        return await refresh_position_snapshot(
            self._query_stock_positions_sync,
            executor=_private_attr(self, "_xt_query_pool"),
            timeout_s=_recovery_rpc_timeout_sec(self),
        )

    async def _register_initial_account_state(self) -> bool:
        """启动竞争修复 (2026-06-26): _connect 返回前**同步**查资产并注册账户。

        NT ``reconcile_execution_state`` 在 ``_connect`` 完成后立即跑
        ``generate_mass_status`` 处理对账持仓 fill,但账户(AccountState)此前只由
        心跳首个 tick 异步 ``query_stock_asset → _on_asset_safe → generate_account_state``
        注册。两者相差毫秒级:对账抢先则 ExecEngine ``Cannot handle order fill: no account
        found`` → 隔夜底仓 fill 被丢弃 → ``net_position=0`` → ``require_base_position`` 的
        策略全天空转。这里在 ``_connect`` 返回前同步注册账户,使对账时账户已就绪。

        返回 True=已注册(真实余额);False=已兜底注册(零余额)或未注册(无 xt_trader)。
        复用心跳同款路径(``query_stock_asset`` → ``_xt_callback._on_asset_safe``),
        ``generate_account_state`` 幂等、AccountId 一致,与后续心跳推送不冲突。

        2026-06-29 加固: subscribe 后 MiniQMT 账户状态可能尚未就绪,
        ``query_stock_asset`` 立即调用常返回 None。加入重试 (间隔 0.5s/1.0s/2.0s),
        总预算 ~3.5s, 与 ``generate_position_status_reports`` 的持仓重试对齐。

        2026-06-30 兜底加固 (P0): 重试耗尽后仍以零余额注册最小 AccountState,
        确保对账时账户已在 Portfolio — 否则 ``reconcile_execution_state`` 的
        fill 全部被 "no account registered" 丢弃, net_position 恒 0,
        依赖底仓的策略全天静默空转。后续心跳拿到真余额后覆盖零值,不影响正确性。
        """
        if self._xt_trader is None or self._xt_callback is None:
            return False

        _MAX_RETRIES = 4  # pragma: no mutate
        _RETRY_DELAYS = (0.5, 1.0, 2.0)  # pragma: no mutate
        _last_err: str | None = None

        for _attempt in range(1, _MAX_RETRIES + 1):
            try:
                acc = StockAccount(self._account_id, "STOCK")
                # T-2: 资产查询与下单/撤单共用 RPC 池，降低 SDK 并发风险
                # P1-2 修复 (资金安全, 2026-08-08): SDK 同步 RPC 无超时 —— 裸
                # await 挂死会让 _connect 永不返回/Trader 不点火; wait_for
                # 有界等待, 超时按本次尝试失败进入重试/零余额兜底 (与异常同语义).
                _recovery_rpc_timeout = _recovery_rpc_timeout_sec(self)
                asset = await asyncio.wait_for(
                    self._loop.run_in_executor(
                        self._xt_rpc_pool, self._xt_trader.query_stock_asset, acc
                    ),
                    timeout=_recovery_rpc_timeout,
                )
                if asset is not None:
                    self._xt_callback.apply_asset(asset)
                    self._log.info(
                        f"xttrader: 启动期已同步注册账户 AccountState(attempt={_attempt})"
                    )
                    return True
                _last_err = "query_stock_asset 返回 None"
            except Exception as e:  # 重试期内不停,留待心跳兜底
                _last_err = str(e)

            if _attempt < _MAX_RETRIES:
                delay = _RETRY_DELAYS[_attempt - 1]
                self._log.info(
                    f"xttrader: 启动期 query_stock_asset 未就绪 "
                    f"(attempt={_attempt}/{_MAX_RETRIES}, "
                    f"err={_last_err}), {delay:.1f}s 后重试"
                )
                await asyncio.sleep(delay)

        # 兜底 (2026-06-30): 重试耗尽 query_stock_asset 仍返回 None 时,
        # 以零余额注册最小 AccountState,确保账户在 Portfolio 中存在。
        # 否则 reconcile_execution_state 产生的隔夜底仓 fill 被全量丢弃。
        self._log.warning(
            f"xttrader: 启动期 query_stock_asset 未就绪 "
            f"({_MAX_RETRIES} 次重试均空/失败, err={_last_err}), "
            f"以零余额兜底注册账户 (以防对账 fill 因缺账户被丢弃)"
        )
        try:
            from nautilus_trader.model import AccountBalance, Currency, Money

            _ccy = Currency.from_str("CNY")
            _balance = AccountBalance(
                total=Money(0.0, _ccy),
                locked=Money(0.0, _ccy),
                free=Money(0.0, _ccy),
            )
            self.generate_account_state(
                balances=[_balance],
                margins=[],
                reported=True,
                ts_event=self._clock.timestamp_ns(),
            )
            self._log.info("xttrader: 已以零余额兜底注册 AccountState, 后续心跳将覆盖真实余额")
            return False  # 兜底注册成功, 但余额非真实(False 语义)
        except Exception as _fallback_err:
            self._log.error(
                f"xttrader: 启动期兜底注册账户也失败: {_fallback_err} (对账持仓 fill 必将被丢弃)"
            )
            return False

    def _start_heartbeat(self):
        self._heartbeat_miss_count = 0  # pragma: no mutate
        self._heartbeat_task = asyncio.ensure_future(self._heartbeat_loop())  # pragma: no mutate

    async def _heartbeat_loop(self):
        from my_trader_pkg.adapters.xtquant.xttrader_client import _inc_metric

        while not self._shutting_down and self._xt_trader is not None:
            try:
                acc = StockAccount(self._account_id, "STOCK")  # pragma: no mutate
                # R3-T2 修复 (audit round3): 心跳资产查询与下单 RPC 池解耦 —— 心跳
                # 是通道活性探测器, 与被探测对象共用 1-worker 串行池会被挂死的
                # order_stock 饿死 (miss 永不递增 → 不重连不告警, 通道静默全瘫).
                # 改走专用 1-worker 心跳池 + wait_for 超时; 超时/None/异常均计 miss.
                asset = await asyncio.wait_for(
                    self._loop.run_in_executor(
                        self._xt_hb_pool, self._xt_trader.query_stock_asset, acc
                    ),
                    timeout=self._HEARTBEAT_RPC_TIMEOUT_SEC,
                )  # pragma: no mutate
                if asset is None:
                    self._heartbeat_miss_count += 1  # pragma: no mutate
                    _inc_metric("xttrader_heartbeat_miss_total")
                else:
                    self._heartbeat_miss_count = 0  # pragma: no mutate
                    # N-2 修复 (2026-08-15 并发防护专项): 心跳成功证明连接实际
                    # 健康, 任何误翻(旧 session 迟到断开回调/偶发 miss 抖动)在
                    # 下一心跳周期内自愈回 CONNECTED, 防长期 RECONNECTING
                    # 拒单。真实死连接下心跳不会成功, 不会误自愈。
                    if self._trader_reconnect_state == "RECONNECTING":
                        self._trader_reconnect_state = "CONNECTED"
                        self._log.warning("xttrader 心跳恢复健康, RECONNECTING 自愈回 CONNECTED")
                    # R3-5 修复 (2026-06-23): on_stock_asset 回调不触发时,
                    # 用心跳 query_stock_asset 同步拿到的资产数据推 PortfolioAccess.
                    # 此前心跳只查资产状态不推 PA → dashboard 资金永久 '—'.
                    # A-6: 须经 _xt_callback.apply_asset（公开契约；非 self 上方法）.
                    self._xt_callback.apply_asset(asset)
            except Exception:
                self._heartbeat_miss_count += 1  # pragma: no mutate
                _inc_metric("xttrader_heartbeat_miss_total")

            if self._heartbeat_miss_count >= 3:
                self._log.warning("xttrader 心跳丢失，触发重连")
                if self._trader_reconnect_state == "RECONCILING":
                    self._crash_recovery_incomplete = True  # pragma: no mutate
                self._trader_reconnect_state = "RECONNECTING"  # pragma: no mutate
                await self._reconnect_trader()

            # G5-1 (执行域审计 2026-09-15): 账户连接状态同步 —— 心跳健康且通道
            # CONNECTED 即视为该账户已连接。幂等（状态未变不重发）。suppress 而非
            # 裸 except-pass（XP-008/B110）: 上报属观测面, 失败不阻断心跳主流程;
            # 深层失败已由 _sync_account_status 内部 warning 留痕。
            with contextlib.suppress(Exception):
                self._sync_account_status(
                    self._heartbeat_miss_count == 0 and self._trader_reconnect_state == "CONNECTED"
                )

            await asyncio.sleep(self._HEARTBEAT_INTERVAL_SEC)

    def _sync_account_status(self, connected: bool) -> None:
        """G5-1: 引擎侧 accounts 状态写入 + EVT_ACCOUNT_STATUS 事件（仅状态翻转时）.

        账户 id 取装配登记的 ``_owning_account_id``（与 MT_ACCOUNTS 逻辑 id 同源，
        未登记时跳过 —— 单账户部署不设 MT_ACCOUNTS、切换闸整体跳过，无需上报）。
        """
        try:
            if self._account_status_last == connected:
                return
            account_id = str(self._owning_account_id or "")
            if not account_id:
                return
            from my_trader_pkg.execution.accounts import set_account_connected

            set_account_connected(account_id, connected)
            publisher = _ACCOUNT_STATUS_PUBLISHER
            if publisher is not None:
                publisher(
                    {
                        "account_id": account_id,
                        "is_connected": bool(connected),
                        "reason": "xttrader heartbeat",
                    }
                )
            # 只有本地状态与事件发布都成功后才推进去重游标；发布失败必须在
            # 下一次心跳重试，否则 Web 镜像会永久停留在旧连接状态。
            self._account_status_last = connected
            # XP-001: NT Logger 不支持 %-风格多参（运行期 TypeError）, f-string 单参
            self._log.info(f"账户连接状态上报: account_id={account_id} connected={connected}")
        except Exception as e:
            with contextlib.suppress(Exception):
                self._log.warning(f"账户连接状态上报失败(不阻断心跳): {e}")

    async def _stop_heartbeat(self):
        if self._heartbeat_task is not None:
            self._heartbeat_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._heartbeat_task
            self._heartbeat_task = None  # pragma: no mutate

    # ────────────────────────────────────────────────────────────────────
    # P1 移植 (2026-08-11): DLQ 重试 worker + 定时对账 worker
    # ────────────────────────────────────────────────────────────────────

    def _start_dlq_retry_worker(self) -> None:
        """启动共享 EventDLQ 重试 worker（幂等防双开）.

        对齐华鑫 execution_init_helpers.start_dlq_retry_worker: xtquant 回调
        解析失败的事件此前只入队无人消费（P1-8 缺口闭环）.
        """
        if getattr(self, "_dlq_retry_task", None) is not None:
            return
        try:
            from my_trader_pkg.adapters.common.event_dlq import run_event_dlq_retry_loop

            self._dlq_retry_running = True
            self._dlq_retry_task = asyncio.get_running_loop().create_task(
                run_event_dlq_retry_loop(self)
            )
            self._log.info("xttrader DLQ 重试 worker 已启动")
        except Exception as e:
            self._log.error(f"xttrader DLQ 重试 worker 启动失败: {e}")
            self._dlq_retry_running = False

    def _stop_dlq_retry_worker(self) -> None:
        """停止 DLQ 重试 worker（幂等）."""
        self._dlq_retry_running = False
        _task = getattr(self, "_dlq_retry_task", None)
        if _task is not None:
            _task.cancel()
            self._dlq_retry_task = None

    def _start_periodic_reconciliation(self) -> None:
        """启动定时对账 loop（幂等防双开）."""
        if getattr(self, "_periodic_reconcile_task", None) is not None:
            return
        try:
            self._periodic_reconcile_running = True
            self._periodic_reconcile_task = asyncio.get_running_loop().create_task(
                self._periodic_reconcile_loop()
            )
            self._log.info(
                f"xttrader 定时对账已启动: interval={getattr(self, '_periodic_reconcile_interval_sec', 30.0)}s"
            )
        except Exception as e:
            self._log.error(f"xttrader 定时对账启动失败: {e}")
            self._periodic_reconcile_running = False

    def _stop_periodic_reconciliation(self) -> None:
        """停止定时对账 loop（幂等）."""
        self._periodic_reconcile_running = False
        _task = getattr(self, "_periodic_reconcile_task", None)
        if _task is not None:
            _task.cancel()
            self._periodic_reconcile_task = None

    async def _periodic_reconcile_loop(self) -> None:
        """定时对账主循环：间隔可配（xtquant.periodic_reconcile_interval_sec）."""
        _interval = getattr(self, "_periodic_reconcile_interval_sec", 30.0)
        if not isinstance(_interval, (int, float)) or _interval <= 0:
            _interval = 30.0
        while getattr(self, "_periodic_reconcile_running", False):
            try:
                await asyncio.sleep(_interval)
            except asyncio.CancelledError:
                break
            try:
                await self._run_periodic_reconciliation()
            except Exception as e:
                self._log.warning(f"xttrader 定时对账异常 (non-fatal): {e}")

    async def _run_periodic_reconciliation(self) -> dict[str, Any]:
        """P1 移植 (2026-08-11): 定时对账 —— 终态缺口回放 + 三层一致性审计.

        1) query_stock_orders / query_stock_trades 有界查询（柜台权威源）;
        2) NT cache 中仍 open 的终态订单补发终态事件（缺口回放，先补成交
           再补撤单，满足 P1-01 fill-before-cancel 顺序约束）;
        3) coid→oid / coid→VenueOrderId / NT cache 三层一致性审计。
        任何单点失败只告警不阻断，绝不静默放行.
        """
        from my_trader_pkg.adapters.xtquant.xttrader_client import _inc_metric

        if getattr(self, "_trader_reconnect_state", "") != "CONNECTED":
            return {"ok": False, "reason": "not_connected"}
        trader = getattr(self, "_xt_trader", None)
        cb = getattr(self, "_xt_callback", None)
        if trader is None or cb is None:
            return {"ok": False, "reason": "no_trader"}
        # BigQMT: 每轮对账顺手刷新 PA 展示快照（非 BigQMT 客户端直接空转）。
        # 持仓刷新独立于下方委托/成交查询: 后者失败时不丢持仓可视性。
        if hasattr(self, "_refresh_bigqmt_position_snapshot"):
            await self._refresh_bigqmt_position_snapshot()
        _query = getattr(self, "_query_stock_orders_sync", None)
        if not callable(_query):
            return {"ok": False, "reason": "no_query"}
        # F-01 同型扫全 (2026-09-15 审计 M2): 本 30s 周期对账函数的**全部**柜台
        # 查询（委托/成交/资产）下沉 `_xt_query_pool`，与同族的
        # `_reconcile_corporate_actions` 一致。修前共用 `_xt_rpc_pool` —— 下单/
        # 撤单 1-worker 串行池（xttrader_client.py:708），一次挂死查询即把后续
        # 下单 RPC 全排在其后，而心跳在 `_xt_hb_pool` 仍「正常」→ 通道静默全瘫。
        # 注: `asyncio.wait_for` 超时只取消 asyncio future，**不能抢占正在运行的
        # 执行器线程**（见 xttrader_client.py:421 / 本文件重连段），故池隔离是唯一
        # 有效防线。`_xt_query_pool` 在 client __init__ 必建（同 :722 注释）。
        _query_pool = self._xt_query_pool
        _loop = asyncio.get_running_loop()
        _timeout = _recovery_rpc_timeout_sec(self)
        try:
            orders = await asyncio.wait_for(
                _loop.run_in_executor(_query_pool, _query),
                timeout=_timeout,
            )
        except Exception as e:
            self._log.warning(f"xttrader 定时对账 query_stock_orders 失败: {e}")
            return {"ok": False, "reason": f"query_failed: {e}"}
        if orders is None:
            self._log.warning("xttrader 定时对账 query_stock_orders 返回 None: 查询结果未知")
            return {"ok": False, "reason": "query_failed: query_stock_orders returned None"}

        # 1) 补成交（先于终态事件，P1-01 fill-before-cancel 顺序）.
        _query_trades = getattr(self, "_query_stock_trades_sync", None)
        if callable(_query_trades):
            try:
                trades = await asyncio.wait_for(
                    _loop.run_in_executor(_query_pool, _query_trades),
                    timeout=_timeout,
                )
                if trades is None:
                    raise RuntimeError("query_stock_trades returned None")
                for trade in trades:
                    try:
                        cb.apply_trade(trade)
                    except Exception as _te:
                        self._log.warning(f"xttrader 定时对账补成交失败(单条): {_te}")
            except Exception as _te:
                self._log.warning(f"xttrader 定时对账 query_stock_trades 失败: {_te}")
                return {"ok": False, "reason": f"query_failed: query_stock_trades: {_te}"}

        # 2) 终态缺口回放（NT cache 仍 open 才补发；SUCCEEDED 由成交补发覆盖）.
        from my_trader_pkg.adapters.xtquant.xttrader_client import _recover_client_order_id

        replayed = 0
        for xt_order in orders:
            try:
                status = getattr(xt_order, "order_status", None)
                if status not in FINAL_STATES or status == ORDER_SUCCEEDED:
                    continue
                coid = _recover_client_order_id(
                    self,
                    getattr(xt_order, "order_id", None),
                    getattr(xt_order, "order_remark", None),
                )
                cached = self._cache.order(coid) if coid is not None else None
                if cached is None or not getattr(cached, "is_open", False):
                    continue
                cb.apply_order(xt_order)
                replayed += 1
            except Exception as _oe:
                self._log.warning(f"xttrader 定时对账终态回放失败(单条): {_oe}")

        # 3) 三层一致性审计（本地映射 ↔ NT cache）.
        _mismatch = self._audit_reconcile_consistency()
        _inc_metric(
            "xttrader_reconcile_consistency_total",
            "ok" if _mismatch == 0 else "mismatch",
        )
        if replayed or _mismatch:
            self._log.info(
                f"xttrader 定时对账完成: replayed={replayed} consistency_mismatch={_mismatch}"
            )
        # 4) DQ-XTA-9 (2026-08-19 用户裁决实施): 资金字段周期比对 —— 此前 30s 对账
        # 只碰订单/成交/持仓, 柜台 cash/frozen 与 PA 槽的偏差无任何周期检测。
        # 只读比对只告警不改状态 (fail-open 观测优先); 阈值 1 元 或 0.1% 取大。
        try:
            _asset = await asyncio.wait_for(
                _loop.run_in_executor(
                    _query_pool,
                    trader.query_stock_asset,
                    StockAccount(self._account_id, "STOCK"),
                ),
                timeout=_timeout,
            )
            if _asset is not None:
                # P1-21（2026-10-18）：假值默认收敛为「默认 None + ``or 0.0`` 显式兜底」，
                # 缺失/None → 0.0 与历史逐字节等价；资金字段 None 不穿透到对账比较。
                _cp_cash = float(getattr(_asset, "cash", 0.0) or 0.0)
                _cp_frozen = float(getattr(_asset, "frozen_cash", None) or 0.0)
                from my_trader_pkg.position.portfolio_access import PortfolioAccess

                _pa = PortfolioAccess.get_instance()
                _slot_bal = _pa._read_fund_slot(self._account_id or "")
                _pa_cash = (
                    float(getattr(_slot_bal, "available_fund", None) or 0.0)
                    if _slot_bal is not None
                    else -1.0
                )
                _pa_frozen = (
                    float(getattr(_slot_bal, "frozen_fund", None) or 0.0)
                    if _slot_bal is not None
                    else -1.0
                )
                _fund_values = (_cp_cash, _cp_frozen)
                if _slot_bal is not None:
                    _fund_values += (_pa_cash, _pa_frozen)
                # 无槽的 -1 仅为缺席标记；已有资金值不能以非有限数绕过偏差比较。
                if any(not is_non_negative_finite(value) for value in _fund_values):
                    _inc_metric("xttrader_fund_reconcile_total", "invalid")
                    self._log.warning("xttrader 资金对账遇到非有限或负值金额，未作成功比较")
                    raise ValueError("资金对账金额无效")
                _tol_cash = max(1.0, abs(_cp_cash) * 0.001)
                _tol_frozen = max(1.0, abs(_cp_frozen) * 0.001)
                if (
                    abs(_cp_cash - _pa_cash) > _tol_cash
                    or abs(_cp_frozen - _pa_frozen) > _tol_frozen
                ):
                    self._log.warning(
                        f"DQ-XTA-9: 盘中资金对账偏差 — 柜台 cash={_cp_cash:.2f} "
                        f"frozen={_cp_frozen:.2f} vs PA槽 available={_pa_cash:.2f} "
                        f"frozen={_pa_frozen:.2f} (阈值 1元/0.1%)"
                    )
                    _inc_metric("xttrader_fund_reconcile_total", "drift")
                else:
                    _inc_metric("xttrader_fund_reconcile_total", "ok")
        except Exception as _fe:
            self._log.debug(f"xttrader 定时对账资金比对失败 (non-fatal): {_fe}")
        try:
            await self._reconcile_corporate_actions()
        except Exception as _cae:
            # XP-001 (xt-bug-patterns): NT Logger 不支持 %-风格多参（运行期 TypeError，
            # Bug 库 P5 #1223/#890），一律 f-string 单参。
            self._log.warning(f"xttrader 公司行为对账失败 (non-fatal): {_cae}")
        return {"ok": True, "replayed": replayed, "mismatch": _mismatch}

    def set_conditional_order_invalidator(self, invalidator: Any | None) -> None:
        """注入公司行为后的条件单失效回调 (R8-A-2, 2026-09-21).

        由装配层在 ``ConditionalOrderManager`` 构造后调用
        （``invalidate_instrument(instrument_id, reason)``）；缺省未注入时
        ``_reconcile_corporate_actions`` 不接线，本类可脱离条件单子系统单独运行。
        """
        self._corporate_action_conditional_invalidator = invalidator

    async def _reconcile_corporate_actions(self) -> int:
        """通过官方 xtdata.get_divid_factors 接入公司行为事件。"""
        # F-08 (2026-09-15 审计): import 目标权威家 = ``adapters.xtquant`` 包
        # (`__init__.py:90` 定义), 修前写 ``.connection_hub`` —— 该模块只在函数内
        # 惰性 import 本名, 模块级并无该属性 ⇒ 每次调用恒 ImportError, 被
        # `_run_periodic_reconciliation` 的 except 吞成一条 30s 周期的
        # 「公司行为对账失败 (non-fatal)」warning。结果: 本函数在生产**从未执行过**
        # （同族正确写法见 connection_hub.py:204）。
        from my_trader_pkg.adapters.xtquant import xtdata_available

        from my_trader_pkg.position.corporate_actions import (
            CorporateActionService,
            apply_xtdata_factors,
        )
        from my_trader_pkg.reconciliation.eod_reconciliation import get_daily_journal

        service = CorporateActionService(
            get_daily_journal(),
            # R8-A-2 (2026-09-21): 除权成功后让同标的活跃条件单自动失效 ——
            # 绝对触发价/成交锚点按除权前口径定价, 除权日会误触发或失效。
            conditional_invalidator=getattr(
                self, "_corporate_action_conditional_invalidator", None
            ),
        )
        service.retry_pending_conditionals()
        _data_port = _private_attr(self, "_data_port")
        if (
            _data_port is not None
            and _private_attr(self, "_data_profile", "")
            in {
                "miniquote_xtdata",
                "miniquote_xtdata_realtime",
                "miniqmt_xtdata",
            }
            and getattr(_data_port, "source_profile", "") != "miniquote_xtdata"
        ):
            self._log.error("双域公司行为拒绝使用 BigQMT DataPort（缺少 MiniQMT xtdata 行情源）")
            _data_port = None
        if not xtdata_available() and _data_port is None:
            return 0
        # 直取 (棘轮 code_debt_private_getattr 清偿): _query_stock_positions_sync
        # 是 reconcile mixin 方法、_xt_rpc_pool 在 client __init__ 必建 (:708,
        # 同文件 :577 已有直取先例) —— 防御性三参 getattr 属误用。
        query_positions = self._query_stock_positions_sync
        if not callable(query_positions):
            return 0
        loop = asyncio.get_running_loop()
        # F-01 (2026-09-15 审计): 查询下沉 `_xt_query_pool`（MS-B-07 专设的对账/
        # 查询 1-worker 池）。修前走 `_xt_rpc_pool` —— 那正是下单/撤单串行池,
        # 一次挂死的持仓查询会把后续下单 RPC 全部排在它后面, 而心跳在独立池仍
        # 「正常」→ 通道静默全瘫（同目录 xttrader_reconcile.py:93 已有同族改法）。
        # 本函数由 `_periodic_reconcile_loop` 以 30s 周期驱动, 挂死代价是分钟级累积。
        # 复核 2026-09-15 (24h 审计增量): F-01 只换了池未加超时 —— 挂死查询仍会
        # 冻结整条 periodic 对账循环 (与同函数 orders/trades 查询的 wait_for 口径
        # 对齐, 取 _recovery_rpc_timeout_sec 单源; 超时按本文件惯例函数内吞成
        # warning + 空返回, 不打断对账循环的其余阶段)。
        try:
            positions = await asyncio.wait_for(
                loop.run_in_executor(self._xt_query_pool, query_positions),
                timeout=_recovery_rpc_timeout_sec(self),
            )
        except Exception as e:
            self._log.warning(f"xttrader 公司行为对账 query_positions 失败: {e}")
            return 0
        if not positions:
            return 0
        # F-02 (2026-09-15 审计): 除权因子按**交易所除权日**（A 股民用日界）发布,
        # 修前用 `datetime.now(UTC)` 取日 —— CN 00:00–08:00 窗口 UTC 仍是前一日,
        # 会取到前一日因子并对已完成除权（柜台持仓已是除权后数量）的仓位再施加
        # 一次 → 数量与 FIFO 成本虚增; 当日因子在 08:00 前也取不到。本模块三处
        # 权威口径（eod_dump._resolve_date_str / _trade_date_window_ns /
        # tools.eod_reconcile._default_trade_date）一致要求 CN 日界。
        from my_trader_pkg.common.tz_utils import now_cn

        # 复核 2026-09-15 (24h 审计增量): F-02 只修了日界, 仍只查「当日」——
        # 除权日终端停机/晚启动即永久错过该事件 (无历史回补窗口)。改为回看
        # N 天 (含当日); 幂等由 event_id 保证 (C3: 键已剔除数量派生值, 同一
        # 除权日因子跨轮/跨日重复查询安全收敛同一事件)。
        from datetime import timedelta

        days = [
            (now_cn() - timedelta(days=offset)).strftime("%Y%m%d")
            for offset in range(_CORPORATE_ACTION_LOOKBACK_DAYS)
        ]

        def _fetch_and_apply() -> int:
            """逐持仓取因子并施加 —— 放 executor。

            `xtdata.get_divid_factors` 是同步 SDK 调用, 修前直接在协程体内逐持仓
            调用 = 阻塞事件循环（同「async 内同步重依赖调用」族）; 与持仓查询同在
            查询池内串行执行, 也使本函数天然不与下单/撤单争用。
            """
            _xtdata = None
            if _data_port is None:
                from xtquant import xtdata as _xtdata

            from my_trader_pkg.position.position_source_of_truth import get_position_store

            _applied = 0
            for position in positions:
                instrument = str(
                    getattr(position, "stock_code", getattr(position, "instrument_id", "")) or ""
                )
                # R8-A-1 (2026-09-21) 基线取源订正: 除权因子语义 =「作用于除权日
                # 前一交易日收盘持仓」⇒ 基线必须是**本地账本**未调整数量。
                # 修前取柜台当日 `position.volume`: 深市红股除权日同日到账等口径下
                # 该量已是除权后数量 → (a) 撞基线守卫致事件永久卡死; 或 (b) 本地已被
                # NT 组合同步为除权后数量时二次施加 → 数量/FIFO 成本虚增。
                # 柜台量保留为 `counter_quantity` 仅作日志对照 —— 其权威用途是
                # EOD 绝对持仓对账 (reconciliation/eod_reconciliation.py), 不在本处。
                counter_quantity = int(
                    float(getattr(position, "volume", getattr(position, "volume_long", 0)) or 0)
                )
                local_snapshot = get_position_store().get(instrument) if instrument else None
                quantity = int(local_snapshot.net_quantity) if local_snapshot is not None else 0
                if not instrument or quantity <= 0:
                    if instrument and counter_quantity > 0:
                        self._log.warning(
                            f"公司行为跳过 (本地无持仓基线): instrument={instrument} "
                            f"柜台量={counter_quantity} —— 不猜基线 (fail-closed), "
                            "先由 EOD 对账确认真实数量再定补账"
                        )
                    continue
                for day in days:
                    try:
                        if _data_port is not None:
                            factors = _data_port.get_dividend_factors(instrument, day, day).raw
                        else:
                            factors = _xtdata.get_divid_factors(instrument, day, day)
                    except Exception as e:
                        self._log.warning(
                            f"公司行为因子取用失败 (instrument={instrument}, day={day}): {e}"
                        )
                        continue
                    _applied += apply_xtdata_factors(
                        service,
                        account_id=str(self._account_id),
                        instrument_id=instrument,
                        event_date=day,
                        factors=factors,
                        quantity_before=quantity,
                    )
            return _applied

        # 复核 2026-09-15 (24h 审计增量): 因子循环同样可能挂死 SDK 调用,
        # 与持仓查询同口径 wait_for 截断, 不让挂死冻结 periodic 对账循环。
        return await asyncio.wait_for(
            loop.run_in_executor(self._xt_query_pool, _fetch_and_apply),
            timeout=_recovery_rpc_timeout_sec(self) * _CORPORATE_ACTION_LOOKBACK_DAYS,
        )

    def _audit_reconcile_consistency(self) -> int:
        """P1 移植 (2026-08-11): coid→oid / coid→VenueOrderId / NT cache 三方审计.

        返回不一致条数（异常返回 -1）; 只告警不改状态（可观测性优先）.
        """
        mismatch = 0
        try:
            cache = getattr(self, "_cache", None)
            oid_map = getattr(self, "_order_id_map", None)
            void_map = getattr(self, "_coid_to_void", None)
            if not isinstance(oid_map, dict) or not isinstance(void_map, dict):
                return 0
            for coid, oid in list(oid_map.items()):
                try:
                    cached = cache.order(coid) if cache is not None else None
                except Exception:
                    cached = None
                if cached is None:
                    mismatch += 1
                    self._log.warning(
                        f"[三层一致性] coid={coid} 在 NT cache 缺失但本地映射存在 oid={oid}"
                    )
                    continue
                cached_void = getattr(cached, "venue_order_id", None)
                local_void = void_map.get(coid)
                if (
                    local_void is not None
                    and cached_void is not None
                    and str(local_void) != str(cached_void)
                ):
                    mismatch += 1
                    self._log.warning(
                        f"[三层一致性] coid={coid} venue_order_id 不一致: "
                        f"本地={local_void} cache={cached_void}"
                    )
        except Exception as e:
            self._log.warning(f"xttrader 三层一致性审计异常: {e}")
            return -1
        return mismatch

    async def _reconnect_bigqmt_execution(self, execution_port: Any, execution_facade: Any) -> None:
        """独立重建 BigQMT ExecutionPort，不触发 MiniQMT SDK 会话。"""
        self._trader_reconnect_state = "RECONNECTING"
        max_attempts = int(_private_attr(self, "_RECONNECT_MAX_ATTEMPTS", 3) or 3)
        timeout = float(_private_attr(self, "_connect_timeout_sec", 30.0) or 30.0)
        required = tuple(getattr(_private_attr(self, "_config"), "required_capabilities", ()) or ())
        for attempt in range(1, max_attempts + 1):
            if _private_attr(self, "_shutting_down", False):
                return
            try:
                await self._stop_bigqmt_event_polling()
                await self._loop.run_in_executor(None, execution_facade.disconnect)
                await asyncio.wait_for(
                    self._loop.run_in_executor(
                        None,
                        lambda: execution_facade.connect(required_capabilities=required),
                    ),
                    timeout=timeout,
                )
                # 先完成只读快照屏障，再允许恢复交易。查询失败时保持
                # RECOVERING/不可交易，由下一轮退避重试，不把“已连接”冒充“已恢复”。
                barrier = await asyncio.wait_for(
                    self._loop.run_in_executor(
                        None,
                        lambda: (
                            execution_facade.query_stock_asset(),
                            execution_facade.query_stock_positions(),
                            execution_facade.query_stock_orders(),
                            execution_facade.query_stock_trades(),
                        ),
                    ),
                    timeout=timeout,
                )
                # 复用屏障内已经完成的持仓查询投影 PA（不额外发 RPC）；投影失败
                # 只告警、不回滚连接恢复，旧快照保留。
                try:
                    from .xttrader_position_projection import apply_position_rows

                    apply_position_rows(barrier[1])
                except Exception as _projection_e:
                    self._log.warning(f"BigQMT 重连后持仓快照投影失败(保留旧快照): {_projection_e}")
                complete = getattr(execution_port, "complete_recovery", None)
                if callable(complete):
                    complete()
                self._start_bigqmt_event_polling()
                self._trader_reconnect_state = "CONNECTED"
                self._heartbeat_miss_count = 0
                self._set_connected(True)
                self._write_audit("bigqmt_reconnect_success", {"attempt": attempt}, True)
                self._log.info("BigQMT ExecutionPort 重连与恢复屏障完成")
                return
            except Exception as exc:
                self._trader_reconnect_state = "RECONNECTING"
                self._set_connected(False)
                mark_error = getattr(getattr(execution_port, "health", None), "mark_error", None)
                if callable(mark_error):
                    mark_error(exc)
                self._log.warning(
                    f"BigQMT ExecutionPort 重连失败 ({attempt}/{max_attempts}): {exc}"
                )
                if attempt < max_attempts:
                    delay = RetryPolicy(
                        base_delay=float(_private_attr(self, "_RECONNECT_BASE_DELAY", 1.0) or 1.0),
                        backoff_factor=2.0,
                        max_delay=float(_private_attr(self, "_RECONNECT_MAX_DELAY", 30.0) or 30.0),
                        jitter=False,
                    ).delay_for_attempt(attempt)
                    await asyncio.sleep(delay)
        self._trader_reconnect_state = "FATAL_ERROR"
        self._xt_trader = None
        self._set_connected(False)
        self._write_audit(
            "bigqmt_reconnect_exhausted",
            {"max_attempts": max_attempts},
            False,
            "all attempts failed",
        )
        self._log.error("[CRITICAL] BigQMT ExecutionPort 重连耗尽，保持不可交易")

    async def _reconnect_trader(self):
        from my_trader_pkg.adapters.xtquant.xttrader_client import (
            _XTDATA_AVAILABLE,
            _ensure_xtdata_connected,
            _inc_metric,
            _reset_xt_hb_pool,
            _reset_xt_query_pool,
            _reset_xt_rpc_pool,
        )

        # BigQMT-only 运行态不得进入下方 MiniQMT ``_open_trader_session``
        # 重连路径；该路径会创建官方 XtQuantTrader。桥接端重连只重建
        # ExecutionFacade/consumer，并完成账户/持仓/委托/成交恢复屏障。
        execution_port = _private_attr(self, "_execution_port")
        execution_facade = _private_attr(self, "_execution_facade")
        if execution_port is not None and execution_facade is not None:
            await self._reconnect_bigqmt_execution(execution_port, execution_facade)
            return

        # 心跳会先把 RECONCILING 改成 RECONNECTING；入口处快照未完成旗标/原态，
        # 成功尾不得无条件升 CONNECTED（未决单未重建即可双开）。
        try:
            _resume_crash_recovery = bool(self._crash_recovery_incomplete)
        except AttributeError:
            _resume_crash_recovery = False
        if self._trader_reconnect_state == "RECONCILING":
            _resume_crash_recovery = True
        # M-10: 重连启动审计.
        self._write_audit(
            "xtquant_reconnect_start",
            {"max_attempts": self._RECONNECT_MAX_ATTEMPTS},
            True,
        )
        # L-06: reconnect 进入计数 (每次重连周期+1).
        _inc_metric("xttrader_reconnect_total")
        _stopped_handle: Any = None
        for attempt in range(1, self._RECONNECT_MAX_ATTEMPTS + 1):
            if self._shutting_down:
                return

            self._log.info(f"xttrader 重连尝试 {attempt}/{self._RECONNECT_MAX_ATTEMPTS}")

            # 24h 审计 R9: 每轮重连尝试升代 (同 _connect 侧 ghost 防线)。
            self.connect_epoch = getattr(self, "connect_epoch", 0) + 1
            # XP-019 (24h 审计 2026-08-21): 旧 trader stop 移出 _sync_reconnect ——
            # SDK 半死态 stop 可挂起, 原实现塞进 30s 重连总预算且每次重试对同一
            # trader 重复 stop, 单点挂死必然耗尽重试进 FATAL_ERROR。改为循环顶
            # 对「本周期未 stop 过的 handle」一次有界 stop (10s, 与 _disconnect
            # 同口径), 挂死线程留后台。盲核 A2: 身份去重还必须覆盖中途 attempt
            # 成功赋值后恢复查询失败换会话的路径 —— 前任完整会话不得泄漏。
            _prev = self._xt_trader
            if _prev is not None and _prev is not _stopped_handle:
                _stopped_handle = _prev
                _stop_to = _stop_timeout_sec(self)
                try:
                    await asyncio.wait_for(
                        self._loop.run_in_executor(None, _prev.stop),
                        timeout=_stop_to,
                    )
                except TimeoutError:
                    _maybe_note_sdk_hang(self, "reconnect-stop")
                    self._log.warning(
                        f"重连前旧 trader stop 超时 (>{_stop_to:.0f}s, SDK 疑半死), 继续建新会话"
                    )
                except Exception as _stop_e:
                    self._log.warning(f"重连前旧 trader stop 异常: {_stop_e}")
            try:
                # R3-T5: 重连前重置 RPC 池 —— 取消排队 RPC + 升代 (旧 session 在途
                # RPC 恢复后的登记由代际守卫丢弃); 重建的新池供下方恢复查询
                # (R3-T4) 与后续下单使用, 保持串行不变式语义自洽.
                _reset_xt_rpc_pool(self)
                _reset_xt_hb_pool(self)  # ND-3: 心跳池对称重置 (挂死则重连后心跳排队超时).
                _reset_xt_query_pool(self)  # 审计 2026-09-13 (MS-B-07): 查询池对称重置

                # T-2: 重连路径的 stop/start/connect/subscribe 全部下 executor
                def _sync_reconnect() -> tuple[Any, _XtQuantCallback]:
                    # OR-14: 与 _sync_connect 同源 —— 会话开建单实现见 _open_trader_session。
                    return _open_trader_session(self, phase="reconnect")

                self._xt_trader, self._xt_callback = await asyncio.wait_for(
                    self._loop.run_in_executor(None, _sync_reconnect),
                    timeout=float(self._connect_timeout_sec or 30.0),
                )

                await self._recover_order_state_after_reconnect()

                # P0-4 (2026-08-11): 重连后重建持仓快照 —— PortfolioAccess 直销
                # 快照与 T+1 can_use 不再依赖下一次 SDK 推送；失败不阻断重连。
                try:
                    await self._rebuild_position_snapshot_after_reconnect()
                except Exception as _rebuild_e:
                    self._log.warning(f"重连后持仓快照重建异常: {_rebuild_e}")

                self._heartbeat_miss_count = 0  # pragma: no mutate
                self._set_connected(True)  # pragma: no mutate
                if _resume_crash_recovery:
                    _opened = await self._run_restart_recovery_guarded()
                    if _opened is False or self._crash_recovery_incomplete:
                        self._trader_reconnect_state = "RECONCILING"  # pragma: no mutate
                        self._log.error(
                            "xttrader 重连会话已建立但崩溃恢复未完成，保持 RECONCILING 拒单"
                        )
                    else:
                        self._trader_reconnect_state = "CONNECTED"  # pragma: no mutate
                        self._crash_recovery_incomplete = False  # pragma: no mutate
                        self._log.info("xttrader 重连成功")
                else:
                    self._trader_reconnect_state = "CONNECTED"  # pragma: no mutate
                    self._log.info("xttrader 重连成功")
                # M-10: 重连成功审计.
                self._write_audit(
                    "xtquant_reconnect_success",
                    {"attempt": attempt},
                    True,
                )

                if _XTDATA_AVAILABLE:
                    self._register_rich_quote_provider()
                    try:
                        # XTAUD-D-01: 同 _connect 侧 —— _ensure_xtdata_connected
                        # 有界等待, 超时仅 warn 不阻断重连收尾。
                        await asyncio.wait_for(
                            self._loop.run_in_executor(
                                None,
                                _ensure_xtdata_connected,
                            ),
                            timeout=float(self._connect_timeout_sec or 30.0),
                        )
                    except Exception as _xtdata_e:
                        self._log.warning(f"重连后 xtdata 连接失败: {_xtdata_e}")
                return

            except Exception as e:
                self._log.warning(f"重连失败 (尝试 {attempt}): {e}")
                # XP-018 补 (盲核 A1): 超时即升代 —— 退避 sleep 期间/末次
                # attempt 后慢成功的线程据此自停 (升代若只绑循环顶, 退避窗口
                # 内完成的线程看不到代际变化而放行 → 僵尸会话)。
                self.connect_epoch = getattr(self, "connect_epoch", 0) + 1
                # M3 收敛 (NT_REUSE_REDUNDANCY_AUDIT_2026-06-26): 自写指数退避改用
                # common.retry.RetryPolicy(jitter=False) 单源；语义等价
                # (base_delay * 2^(attempt-1) capped at max_delay)，确定性不变.
                delay = RetryPolicy(  # pragma: no mutate
                    base_delay=self._RECONNECT_BASE_DELAY,
                    backoff_factor=2.0,
                    max_delay=self._RECONNECT_MAX_DELAY,
                    jitter=False,
                ).delay_for_attempt(attempt)
                await asyncio.sleep(delay)

        self._trader_reconnect_state = "FATAL_ERROR"  # pragma: no mutate
        self._xt_trader = None  # BUG-T8 修复: 置 None 让心跳 while 退出，防止无限重连循环
        # NT Logger 无 critical 方法,误用会在此重连耗尽路径抛 AttributeError,令
        # 下游耗尽审计 + FATAL 运维告警 send_alert(通道死亡响铃)不可达;改用 error
        # 并以 [CRITICAL] 前缀保留严重度语义(gate_remediation 2026-06-17)。
        self._log.error(
            f"[CRITICAL] xttrader 重连全部失败 ({self._RECONNECT_MAX_ATTEMPTS} 次)，心跳循环将退出"
        )
        # M-10: 重连耗尽审计 (合规可追溯, 触发上游紧急停机后能查链路).
        self._write_audit(
            "xtquant_reconnect_exhausted",
            {"max_attempts": self._RECONNECT_MAX_ATTEMPTS},
            False,
            "all attempts failed → FATAL_ERROR",
        )
        # R3-3 修复 (audit round3 2026-05-29): 重连耗尽必须主动 send_alert 运维告警 ——
        # 旧实现只写审计日志(被动留痕), 实盘交易通道死亡运维无响铃. 对齐华鑫
        # client_lifecycle 的 FATAL 处理. AlertNotifier 自带 category:title dedup, heartbeat
        # 循环再次重入耗尽时不会刷屏. 订单/撤单层已由 _is_trader_ready gate 安全拒绝.
        try:
            from my_trader_pkg.adapters.alert_notifier import send_alert

            send_alert(
                title="xtquant 交易通道重连耗尽 (FATAL_ERROR)",
                message=(
                    f"账户 {self._account_id} 的 xttrader 连续 "
                    f"{self._RECONNECT_MAX_ATTEMPTS} 次重连全部失败, 已进入 FATAL_ERROR; "
                    f"下单/撤单已被门控拒绝, 持仓敞口无法操作. 请立即人工介入排查柜台连通性."
                ),
                level="critical",
                category="xtquant_trader",
            )
        except Exception as _alert_e:
            self._log.error(f"xtquant 重连耗尽告警发送失败: {_alert_e}")

    async def _rebuild_position_snapshot_after_reconnect(self) -> bool:
        """T11 闭环（P0-4，2026-08-11）：重连后重建持仓快照.

        ``query_stock_positions → _on_position_safe``：PortfolioAccess 直销快照
        （volume/can_use/avg_price/market_value）与 PositionStatusReport 同步重建，
        不再依赖下一次 SDK 推送。失败不阻断重连，仅告警；由后续推送兜底。
        """
        from my_trader_pkg.adapters.xtquant.xttrader_client import _inc_metric

        trader = getattr(self, "_xt_trader", None)
        cb = getattr(self, "_xt_callback", None)
        if trader is None or cb is None:
            return False
        _query = getattr(self, "_query_stock_positions_sync", None)
        if not callable(_query):
            return False
        _rpc_pool = getattr(self, "_xt_rpc_pool", None)
        _loop = asyncio.get_running_loop()
        _timeout = _recovery_rpc_timeout_sec(self)
        positions: list[Any] | None = None
        try:
            positions = await asyncio.wait_for(
                _loop.run_in_executor(_rpc_pool, _query),
                timeout=_timeout,
            )
        except Exception as e:
            # 查询失败/超时 → 快照未重建（非致命: 失败不阻断重连, 由后续 SDK 推送
            # 兜底）。不在此 ``return False`` —— 「读炸」(None) 与「柜台无持仓」
            # ([] = 确定空) 保持可区分, 由下方统一收口早返（棘轮
            # code_debt_fail_open_returns 清偿方向: 不在 except 里把读炸折叠成确定
            # 空值）; 并补发 failed 指标 —— 修前本路径漏发, 监控看不到重建失败。
            self._log.warning(f"重连后持仓快照重建查询失败: {e}")
            _inc_metric("xttrader_position_rebuild_total", "failed")
        if positions is None:
            return False
        if not positions:
            self._log.info("重连后持仓快照重建: 柜台无持仓")
            return True
        applied = 0
        for pos in positions:
            try:
                cb._on_position_safe(pos)
                applied += 1
            except Exception as e:
                self._log.warning(f"重连后持仓快照重建失败(单条): {e}")
        _inc_metric("xttrader_position_rebuild_total", "ok" if applied else "failed")
        self._log.info(f"重连后持仓快照重建完成: {applied}/{len(positions)}")
        return applied > 0

    async def _recover_order_state_after_reconnect(self):
        from my_trader_pkg.adapters.xtquant.xttrader_callback import _XtQuantCallback
        from my_trader_pkg.adapters.xtquant.xttrader_client import _recover_client_order_id

        # F-T2-4 (audit round4-tier2): 清三表与 _disconnect 对称 —— 心跳重连(_reconnect_trader)
        # 建了新 XtQuantTrader(session_id), 柜台委托编号 order_id 可能随新 session 重置; 旧
        # _order_id_map 残留 → _cancel_order(取 oid → cancel_order_stock)用**旧
        # oid** 撤单, 最坏**误撤新 session 同号不同含义的订单**(M-08 已为 _disconnect 修, 本处
        # 是遗漏的对称路径)。清后紧接从 query_stock_orders 用 R3-9 还原的真实 coid 重建。
        # fail-safe: 重建/查询失败 → _cancel_order 找不到 oid → cancel_rejected(**安全拒撤**,
        # 非误撤); cancel_all_pending(应急全撤)直查柜台、不依赖本表, 不受影响。
        self._order_id_map.clear()
        self._coid_to_void.clear()
        if isinstance(getattr(self, "_oid_to_coid", None), dict):
            self._oid_to_coid.clear()

        try:
            acc = StockAccount(self._account_id, "STOCK")
        except Exception:
            return

        # ── 1. 恢复未完成订单状态 (R3-9 还原 coid / F-T2-4 重建 oid 映射 / H-02 跳过活订单) ──
        # R3-T4 修复 (audit round3): 恢复路径柜台查询同样下 RPC 池 —— 此前在事件循环
        # 线程裸同步调用, 柜台慢时秒级冻结 loop 且绕开自立串行不变式. 本协程必然运行
        # 在 client 自身 loop 上 (生产由 _reconnect_trader await), 故直接
        # asyncio.get_running_loop(); getattr 兜底默认池兼容既有测试替身.
        _rpc_pool = getattr(self, "_xt_rpc_pool", None)
        _loop = asyncio.get_running_loop()
        # P1-2 修复 (静态审查 2026-07-26): 恢复查询 RPC wait_for 上限 (秒);
        # getattr 兜底兼容未跑 __init__ 的既有测试替身, 默认值对齐 schema
        # xtquant.recovery_rpc_timeout_sec. isinstance 数值兜底: 裸 MagicMock
        # 鸭子客户端属性访问返回 Mock, 直接进 wait_for 会 TypeError (已实测).
        _recovery_rpc_timeout = _recovery_rpc_timeout_sec(self)
        try:
            # P1-2: wait_for 有界等待 —— SDK 同步 RPC 无超时, 新 session 若已
            # 卡死, 裸 run_in_executor 会让 _reconnect_trader 永不返回 → 心跳
            # 循环冻结 → 不重连不告警 (通道静默全瘫, 绕过 R3-3)。
            orders = await asyncio.wait_for(
                _loop.run_in_executor(_rpc_pool, self._xt_trader.query_stock_orders, acc),
                timeout=_recovery_rpc_timeout,
            )
        except TimeoutError:
            # P1-2: 恢复查询超时 = 本次重连失败 —— 新 session 的 RPC 已疑似卡死,
            # 绝不能按下方「查询失败容忍」继续 (那会把疑似死通道标记 CONNECTED)。
            # 抛出让 _reconnect_trader 捕获后进入下一 attempt (全量重建 session)。
            _maybe_note_sdk_hang(self, "reconnect-orders")
            self._log.warning(
                f"xtquant 重连恢复 query_stock_orders 超时 (>{_recovery_rpc_timeout}s), "
                "视为本次重连失败, 进入下一 attempt"
            )
            raise
        except Exception as _oe:
            # R1 (审计 2026-08-08): 恢复查询非超时异常与超时对齐 —— 新 session 半死
            # (SDK 直接 ConnectionError/RuntimeError) 时, 旧「容忍」会让 orders=None
            # 继续走, 随后 _reconnect_trader 照常标记 CONNECTED, 造成「重连成功但订单
            # 终态对齐/断线窗口成交补回整体静默缺席」的假象。抛出让 _reconnect_trader
            # 捕获后进入下一 attempt (全量重建 session); 重试耗尽走既有 FATAL_ERROR +
            # send_alert 告警 (R3-3), 运维可感知。
            self._log.warning(
                f"xtquant 重连恢复 query_stock_orders 失败: {_oe}, "
                "视为本次重连失败, 进入下一 attempt"
            )
            raise
        if orders is None:
            self._log.warning(
                "xtquant 重连恢复 query_stock_orders 返回 None, 视为本次重连失败, 进入下一 attempt"
            )
            raise RuntimeError("query_stock_orders returned None")

        # A-6: 复用已注册 callback，禁止每次 new（私有契约/双实例漂移）
        # getattr：兼容首次 connect 前 / 测试桩未挂属性的路径，避免 AttributeError
        cb = getattr(self, "_xt_callback", None) or _XtQuantCallback(self)
        # P1-01 (2026-07-24): PART_CANCEL 必须先补 fill 再发 canceled。
        # 若 step1 先 generate_order_canceled，step2 再补 fill，NT 对 CANCELED
        # 单 apply OrderFilled → InvalidStateTrigger 静默丢成交 → 持仓少计。
        deferred_part_cancels: list[Any] = []
        for xt_order in orders:
            if xt_order.order_status in FINAL_STATES:
                # T1 修复 (audit 2026-06-21): 终态订单若 NT cache 仍 is_open
                # (断线窗口内终态回调丢失), 需补发 _on_order_safe 对齐 NT 状态机.
                # ORDER_SUCCEEDED 由下方 query_stock_trades 补 fill, 此处不重复.
                if xt_order.order_status == ORDER_SUCCEEDED:
                    continue
                if xt_order.order_status == ORDER_PART_CANCEL:
                    deferred_part_cancels.append(xt_order)
                    continue
                try:
                    coid = _recover_client_order_id(
                        self,
                        xt_order.order_id,
                        getattr(xt_order, "order_remark", None),
                    )
                except Exception:
                    coid = None
                try:
                    cached = self._cache.order(coid) if coid is not None else None
                except Exception:
                    cached = None
                if cached is None or not getattr(cached, "is_open", False):
                    continue
                # cache 仍 is_open → 断线窗口内终态回调丢失, 补发
                cb.apply_order(xt_order)
                continue
            # R3-9 修复: 用还原的 NT client_order_id 查 cache, 否则此查询恒 miss →
            # cached 恒 None → H-02 "跳过已活跃订单" 守卫失效 → 对已 ACCEPTED 订单
            # 重复补发 _on_order_safe 触发非法状态机迁移.
            try:
                coid = _recover_client_order_id(
                    self,
                    xt_order.order_id,
                    getattr(xt_order, "order_remark", None),
                )
            except Exception:
                coid = None
            # F-T2-4: 用 R3-9 还原的**真实 coid** 重建 oid 映射(对所有活订单, 含下方 H-02 跳过的
            # —— 否则重连清表后活订单无映射 → _cancel_order 永远拒撤)。**绝不能**用
            # ClientOrderId(str(xt_order.order_id)): order_id 是柜台委托编号≠NT coid, 那会重开 R3-9。
            if coid is not None and xt_order.order_id is not None:
                # 第八轮 C1b-3: order_id 为 None 时（ORDER_UNREPORTED 占位）禁止
                # 登记 None 映射 —— 旧实现 map[coid]=None 使撤单误走 venue 回退,
                # 且 _oid_to_coid[str(None)]="None" 污染反查表; 无映射单走
                # fail-closed 路径, 待柜台回报 R3-9 重建映射。
                self._order_id_map[coid] = xt_order.order_id
                if isinstance(getattr(self, "_oid_to_coid", None), dict):
                    self._oid_to_coid[str(xt_order.order_id)] = coid
            # H-02 修复 (audit/#275): FINAL_STATES 不含 ORDER_REPORTED_CANCEL, 也不识别 NT cache
            # 中订单已 ACCEPTED 的活订单. 重连后对 NT cache 中已 is_open / is_closed 的订单再走
            # _on_order_safe 会触发非法状态机迁移. 此处只对真正没进 cache(或 cache 在
            # INITIALIZED / SUBMITTED 早期状态)的订单补发, 已经活跃或终态的 skip 让 NT cache 权威.
            try:
                cached = self._cache.order(coid) if coid is not None else None
            except Exception:
                cached = None
            if cached is not None and (
                getattr(cached, "is_open", False) or getattr(cached, "is_closed", False)
            ):
                continue
            # XT-37 (2026-08-16): 外部/手工单（MiniQMT 客户端直接下单）—— coid 还原
            # 落入柜台编号 fallback 且 cache miss：apply_order 只会产生 ExecEngine
            # 未知 coid 的丢弃噪音（本通道单要么命中 cache、要么 remark 带 O-/XTCONV-
            # 可信前缀）。跳过 + debug 留痕。
            _coid_str = str(coid)
            if cached is None and not _coid_str.startswith(("O-", "XTCONV-")):
                self._log.debug(
                    "xtquant 重连恢复跳过外部/手工单（非本通道 coid）: "
                    f"order_id={getattr(xt_order, 'order_id', None)!r} "
                    f"remark={getattr(xt_order, 'order_remark', None)!r}"
                )
                continue
            cb.apply_order(xt_order)

        # ── 2. P1 修复 (audit round5, 2026-05-31): 补回断线窗口内的成交 ──
        # 旧实现只恢复订单态: 全成交订单 (SUCCEEDED ∈ FINAL_STATES) 被上方 `continue` 跳过、
        # 部分成交走 _on_order_safe 但 P0-4 让其不补 fill → 心跳重连窗口内柜台发生的成交在 NT
        # 侧丢失 (Position/Portfolio/T+1/EOD 全不更新)。对照华鑫 execution_cond.
        # _process_qry_order_reconciliation(:374) 重连补发成交。xtquant 是逐笔成交模型:
        # query_stock_trades 返回每笔 XtTrade(带 traded_id), 走 _on_trade_safe → 由其内
        # trade_id 去重总闸保证幂等 (重连前已 apply 的成交重推被跳过, 仅补回断线窗口的新成交)。
        # 本段查询若失败, 已完成的订单恢复不在此回滚 (订单态已在上面恢复)。
        # R1 (审计 2026-08-08): 非超时异常不再容忍 —— 与超时对齐, 抛出让 _reconnect_trader
        # 进下一 attempt; 否则断线窗口成交补回静默缺席且仍标记 CONNECTED。
        # R3-T4: 与上方 query_stock_orders 同走 RPC 池 (串行不变式 + 不冻结 loop).
        try:
            # P1-2: 同上方 query_stock_orders —— wait_for 有界等待, 超时视为
            # 本次重连失败抛出 (不卡死 _reconnect_trader / 心跳循环).
            trades = await asyncio.wait_for(
                _loop.run_in_executor(_rpc_pool, self._xt_trader.query_stock_trades, acc),
                timeout=_recovery_rpc_timeout,
            )
        except TimeoutError:
            _maybe_note_sdk_hang(self, "reconnect-trades")
            self._log.warning(
                f"xtquant 重连补成交 query_stock_trades 超时 (>{_recovery_rpc_timeout}s), "
                "视为本次重连失败, 进入下一 attempt"
            )
            raise
        except Exception as _qe:
            # R1 (审计 2026-08-08): 补成交查询非超时异常与超时对齐 —— 抛出让
            # _reconnect_trader 进下一 attempt; 否则断线窗口成交补回静默缺席且仍标记
            # CONNECTED (B13 日内对账第二参恒 {} 无兜底, 窗口=本次重连→当日 EOD 对账)。
            self._log.warning(
                f"xtquant 重连补成交 query_stock_trades 失败: {_qe}, "
                "视为本次重连失败, 进入下一 attempt"
            )
            raise
        if trades is None:
            self._log.warning(
                "xtquant 重连补成交 query_stock_trades 返回 None, "
                "视为本次重连失败, 进入下一 attempt"
            )
            raise RuntimeError("query_stock_trades returned None")
        for xt_trade in trades:
            try:
                cb.apply_trade(xt_trade)
            except Exception as _te:
                self._log.warning(f"xtquant 重连补成交 apply_trade 异常: {_te}")

        # ── 3. P1-01 (2026-07-24): 补成交后再对齐 PART_CANCEL 撤单终态 ──
        for xt_order in deferred_part_cancels:
            try:
                coid = _recover_client_order_id(
                    self,
                    xt_order.order_id,
                    getattr(xt_order, "order_remark", None),
                )
            except Exception:
                coid = None
            try:
                cached = self._cache.order(coid) if coid is not None else None
            except Exception:
                cached = None
            if cached is None or not getattr(cached, "is_open", False):
                continue
            try:
                cb.apply_order(xt_order)
            except Exception as _ce:
                self._log.warning(f"xtquant 重连 PART_CANCEL 对齐异常: {_ce}")
