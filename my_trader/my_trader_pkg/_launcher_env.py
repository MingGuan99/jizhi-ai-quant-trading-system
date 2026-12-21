"""发行终端 launcher 环境构造面 (自 run_xtquant_launcher 抽出)。

抽取背景 (2026-09-30, 独立审计 #6710 合并清偿): 同 ``_launcher_web_supervisor``
—— master #6705 内容并入后 launcher 重新越过 1000 行棘轮阈值。本模块把
「子进程 env 构造」这一簇 (QMT 自动探测 / 安全运行时 env / 原子写值)
**逐字搬迁**至此, 语义/判据/顺序/日志文案零改动; launcher 侧保留同名再导出
(``launcher.<name>`` 访问入口不变, 既有测试直调 ``launcher._build_secure_runtime_env``
与函数内 ``from ... import _resolve_qmt_env`` 两种形态都继续可用)。

logger 名沿用 "hx.launcher" —— 与父模块同一 Logger 对象 (getLogger 单例),
日志过滤与断言口径不变。
"""

from __future__ import annotations

import contextlib
import logging
import os
import re
import socket
import subprocess
import sys
import time
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from my_trader_pkg import _launcher_env_diag
from my_trader_pkg._launcher_license import _license_file_path
from my_trader_pkg._terminal_bootstrap import _terminal_config_dir
from my_trader_pkg.common.miniqmt_launch import DEFAULT_AUTO_ATTEMPTS, MiniQmtProbeError
from my_trader_pkg.common.xtquant_selfheal import XtquantSelfHeal, resolve_data_enabled
from my_trader_pkg.common.xtquant_selfheal_io import (
    MT_INTEL_DATA_DIR_ENV,
    detect_userdata_dir,
    persist_user_env,
)
from my_trader_pkg.env_utils import env_str_raw, env_truthy_strict_one

logger = logging.getLogger("hx.launcher")


def _build_bigqmt_engine_env(profile: str = "") -> dict[str, str]:
    """显式配置 BigQMT 执行，保留 MiniQMT 行情订阅。

    ``profile`` 缺省时按 ``BIGQMT_CONFIG`` 环境变量（运维显式入口，2026-12-02 前
    的唯一路径）；传入路径用于启动器按终端 STATE 根约定发现到的 canonical profile
    （见 :func:`resolve_bigqmt_config`），两条来源共用同一份 env 口径，避免第二套
    BigQMT 分支语义漂移。
    """
    profile = (profile or env_str_raw("BIGQMT_CONFIG")).strip()
    if not profile:
        return {}
    # 屏蔽行情探测和宿主环境遗留的 direct 配置，由引擎校验并加载 profile。
    return {
        "BIGQMT_CONFIG": profile,
        "XTQUANT_USERDATA_DIR": "",
        "XTQUANT_ACCOUNT_ID": "",
        "XTQUANT_ONLY": "0",
        "XTQUANT_DATA_ENABLED": "0",
        "XTQUANT_TRADER_ENABLED": "0",
        "XTQUANT_EXEC_ENABLED": "0",
    }


def _atomic_write_value(path: Path, value: str) -> None:
    """原子写单个值文件（tmp + os.replace），失败抛 OSError 由调用方处置。

    LV-B2-01 (2026-09-16): tmp 名此前固定为 ``<name>.tmp``, 双 launcher 并发
    首启时跨进程共享同一 tmp → 交错截断 + replace 竞态 (双进程探针 400 轮:
    FileNotFound/OSError 245~330 次、写后内容被对手覆盖 20~28 次)。改走
    common.atomic_io 权威 (tmp 名含 pid+线程 id, 原子替换)。
    """
    from my_trader_pkg.common.atomic_io import atomic_write_text

    atomic_write_text(path, value + "\n")


def _miniqmt_quote_port_ready() -> bool:
    """安装目录在终端启动前就存在，先验证本地行情端口可连接。"""
    from my_trader_pkg.adapters.xtquant.port import resolve_xtdata_port

    port = resolve_xtdata_port()
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=1.0):
            pass
    except (ConnectionRefusedError, TimeoutError):
        logger.info("MiniQMT 行情端口尚未就绪（%d）", port)
    else:
        return True
    return False


def _miniqmt_trader_ready(env: Mapping[str, str], account: str) -> bool:
    """xttrader 直连就绪判定（仅直连后调用）：无 userdata fail-closed，先 ensure_xtquant_package 自愈再探针。"""
    userdata_dir = str(env.get("XTQUANT_USERDATA_DIR", "")).strip()
    if not userdata_dir:
        logger.warning("XTQUANT_USERDATA_DIR 缺失，无法判定交易通道就绪")
        return False
    from my_trader_pkg.env_utils import ensure_xtquant_package

    ok, guidance = ensure_xtquant_package()
    if not ok:
        logger.error("xtquant SDK 不可用（快速失败，不重试）：%s", guidance)
        return False
    from my_trader_pkg.adapters.xtquant.xttrader_lifecycle import probe_trader_session

    return probe_trader_session(userdata_dir, account)


def _build_env_from_qmt_finder() -> dict[str, str]:
    """调用 qmt_finder 自动探测 QMT, 返回应注入的环境变量 dict。

    2026-12-03 xtquant 数据自愈接线：常规四源探测**正常返回空**（未抛错）时，
    转入 ``qmt_finder.detect_and_configure_env_fallback`` 的 userdata_mini 兜底
    候选链（env → 常见路径 → 运行中进程 → 注册表 InstallLocation），命中即返回
    三键 env 并 best-effort 持久化用户环境变量。常规探测**自身异常**（注册表拒绝、
    进程查询超时等「探测未完成」）保持原有上抛口径，不把探测故障当「未安装」。
    """
    if not _miniqmt_quote_port_ready():
        return {}
    from my_trader_pkg.adapters.xtquant import qmt_finder as finder

    try:
        installs = finder.find_qmt_installations(raise_on_failure=True)
    except Exception as exc:
        # 探测源不完整时交由外层重试层处置（既有口径，链路异常链保持原样上抛）。
        logger.warning("MiniQMT 常规探测未完成: %s", exc)
        raise
    print(finder.format_qmt_findings(installs))
    print()

    result = finder.detect_and_configure_env(installs)
    if result is None:
        fallback = finder.detect_and_configure_env_fallback()
        if fallback is not None:
            return fallback
        logger.warning(
            "未检测到 MiniQMT 安装。如需手动配置，请设置环境变量:\n"
            "  XTQUANT_USERDATA_DIR=<迅投QMT目录>\\userdata_mini\n"
            "  XTQUANT_ACCOUNT_ID=<资金账号>\n"
            "  XTQUANT_DATA_ENABLED=1\n"
            "  XTQUANT_ONLY=1\n"
        )
        return {}
    return result


def launch_mode_text(*, safe: bool, account: str = "") -> str:
    """启动横幅「模式」段的唯一实现（默认 dry-run / ``--safe`` 强制 / opt-in 真单）。

    2026-12-07 审计 P1-2：横幅必须与实际门控一致，不得在 opt-in 真单时仍打印
    「绝不下真单」。放在本模块而非 launcher，是为了守住 launcher 的
    ``python_large_files`` 行数棘轮（launcher 只保留一次调用）。
    """
    if safe:
        mode = "dry-run（--safe 强制，绝不下真单）"
    elif env_truthy_strict_one("MT_TERMINAL_LIVE_ORDERS"):
        mode = "人工实盘门控已开启——xtquant 将真实报单/平仓"
    else:
        mode = "dry-run（发行版默认，绝不下真单；实盘请显式设 MT_TERMINAL_LIVE_ORDERS=1）"
    return f"  [模式] {mode}" + (f" · 交易账号: {account}" if account else "")


def apply_safe_mode_env(secure_env: dict[str, str], plan: dict[str, Any]) -> dict[str, str]:
    """把安全模式的**热配置隔离**注入子进程 env 块（就地改并返回，幂等）。

    从 ``run_xtquant_launcher.main()`` 抽出来是为了让「--safe 启动路径」可被单测
    直接断言（否则只能起真进程才能验），非安全模式原样返回 —— 生产行为零变化。
    2026-12-03 从 launcher 逐字搬入本模块（launcher 侧保留同名再导出，调用点与
    ``launcher.apply_safe_mode_env`` 入口不变；搬移只为守住 ``python_large_files``
    行数棘轮，语义零改动）。
    """
    if plan.get("safe") and plan.get("hot_dir"):
        secure_env["MT_HOT_CONFIG_DIR"] = str(plan["hot_dir"])
    if plan.get("safe"):
        # 2026-12-07 审计 P1-2：--safe 的**强制 dry-run** 标记（经 secure_env 注入
        # 引擎子进程，`_start_hft_engine` 先 env.update(secure_env) 再解析通道 env，
        # 因此 apply_engine_channel_env 一定看得到）。语义：safe 永不允许真单。
        secure_env["MT_TERMINAL_SAFE_MODE"] = "1"
    return secure_env


#: SPA（桌面壳内嵌前端）构建产物子目录：``<代码根>/web_frontend/dist``。
#: 与 ``web_monitor/app.py::_FRONTEND_DIST`` **同一路径**（服务端自己也只在
#: 该目录存在时才 mount）。2026-12-03 从 launcher 逐字搬入（同上，launcher 保留
#: 同名再导出）；代码根 = 本文件所在包根的上一级（与 launcher ``_ROOT`` 同值）。
_SPA_DIST_REL = ("web_frontend", "dist")


def _spa_dist_dir() -> Path:
    """SPA 构建产物目录（开发态 = ``my_trader/web_frontend/dist``）。"""
    return Path(__file__).resolve().parents[1].joinpath(*_SPA_DIST_REL)


def _resolve_qmt_env(skip_detect: bool) -> dict[str, str]:
    """返回注入子进程的 QMT 环境 dict。

    audit 2026-08-14（A 组预审 FIX-4）：旧实现 ``--skip-detect`` 分支把
    qmt_env 置空 dict，而引擎启动条件 ``if not args.no_engine and qmt_env``
    对空 dict 恒为 False —— 用户已配好 ``XTQUANT_USERDATA_DIR`` 环境变量时
    引擎仍被静默跳过，与帮助文案「跳过 QMT 自动探测 (用已有环境变量)」
    语义矛盾。现 skip 分支改为拾取已有环境变量。
    """
    if skip_detect:
        # R8 P3 收敛: 机器路径家显式覆盖 → env_str_raw 直读白名单 (内部已 strip)
        _ud = env_str_raw("XTQUANT_USERDATA_DIR")
        if not _ud:
            return {}
        return {
            "XTQUANT_USERDATA_DIR": _ud,
            "XTQUANT_ONLY": "1",
            "XTQUANT_DATA_ENABLED": "1",
        }
    return _build_env_from_qmt_finder()


def resolve_qmt_env_with_retry(
    skip_detect: bool,
    *,
    attempts: int = DEFAULT_AUTO_ATTEMPTS,
    delay_sec: float = 10.0,
) -> dict[str, str]:
    """在桌面启动竞态下有界重试 MiniQMT 探测（数据端口就绪），约 5 分钟；交易通道就绪由 _miniqmt_trader_ready 单独门控。"""
    if skip_detect:
        return _resolve_qmt_env(skip_detect=True)
    rounds = max(1, int(attempts))
    pause = max(0.0, float(delay_sec))
    for index in range(rounds):
        try:
            env = _resolve_qmt_env(skip_detect=False)
        except Exception as exc:
            logger.warning("MiniQMT 探测异常（第 %s/%s 次）", index + 1, rounds, exc_info=True)
            if index + 1 == rounds:
                raise MiniQmtProbeError("MiniQMT 探测失败") from exc
            env = {}
        if env:
            if index:
                logger.info("MiniQMT 延迟探测成功（第 %s/%s 次）", index + 1, rounds)
            return env
        if index + 1 < rounds and pause:
            logger.warning(
                "暂未探测到 MiniQMT，%ss 后重试（第 %s/%s 次）",
                pause,
                index + 1,
                rounds,
            )
            time.sleep(pause)
    return {}


# ── 交易账户来源解析（2026-12-02）──────────────────────────────────────────
#
# 事故背景：本机实盘交易走**大QMT**（bigqmt_rpc），账户身份只配置在
# ``BIGQMT_ACCOUNT_ID`` / ``MT_ACCOUNTS`` 里，**没有** ``XTQUANT_ACCOUNT_ID``。
# 旧 ``_start_hft_engine`` 只认 ``XTQUANT_ACCOUNT_ID`` → 判定「无交易账号」→
# 强置 ``XTQUANT_TRADER_ENABLED=0`` 起成 data-only 引擎：没有执行客户端、
# 没有资产回调，PortfolioAccess 资金槽恒空，仪表盘总权益/可用资金/持仓/浮动
# 盈亏全显示 "—"，前端也无法说明原因。
#
# 这里只做**账户归属判定**，不猜执行桥是否在线：``BIGQMT_ACCOUNT_ID`` 是券商
# 资金账号，但与 ``XTQUANT_ACCOUNT_ID``（MiniQMT 直连资金账号）不是同一个部署
# 通道；用 大QMT 的账号去开 MiniQMT 直连会以错误账号登录、进而拖垮整个
# LiveNode（2026-11-15 实证）。因此必须把「账户」与「通道」分开表达，
# 大QMT 执行只认显式 ``BIGQMT_CONFIG``（引擎侧 fail-closed 校验 profile）。
XTQUANT_ACCOUNT_ENV = "XTQUANT_ACCOUNT_ID"
BIGQMT_ACCOUNT_ENV = "BIGQMT_ACCOUNT_ID"

#: 账户来源：决定该账户能否用于 MiniQMT 直连（xttrader）执行通道。
ACCOUNT_SOURCE_EXPLICIT = "explicit"
ACCOUNT_SOURCE_XTQUANT = "xtquant"
ACCOUNT_SOURCE_BIGQMT = "bigqmt"


def _env_lookup(env: Mapping[str, str] | None, name: str) -> str:
    """读解析用环境值：显式 env 映射优先，缺省走进程环境（与 env_str_raw 同口径）。"""
    if env is None:
        return env_str_raw(name)
    return str(env.get(name, "") or "").strip()


def _normalized_account(value: Any) -> str:
    """账户 id 归一：空串/占位值一律视为未配置。"""
    from my_trader_pkg.env_utils import DEFAULT_XTQUANT_ACCOUNT_ID

    account = str(value or "").strip()
    if not account or account.upper() == DEFAULT_XTQUANT_ACCOUNT_ID.upper():
        return ""
    return account


def resolve_trading_account(
    explicit: str | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> tuple[str, str]:
    """解析交易账户 id 与来源；无法确定时返回 ``("", "")``。

    优先级（首个非空且非占位值）：
    1. 显式 ``--account`` → ``ACCOUNT_SOURCE_EXPLICIT``；
    2. ``XTQUANT_ACCOUNT_ID``（MiniQMT 直连口径）→ ``ACCOUNT_SOURCE_XTQUANT``；
    3. ``BIGQMT_ACCOUNT_ID``（大QMT 执行口径）→ ``ACCOUNT_SOURCE_BIGQMT``。

    ``MT_ACCOUNTS`` **不参与资金账号解析**：那里的 id 是平台多账户逻辑标识
    （如 ``sim`` / ``a247``，``execution.accounts.client_id_for`` 会映射成
    ``HUAXIN-*``），拿它去登录 xttrader 必然失败。旧实现把它当资金账号的兜底
    会重演 #10631「无可用执行通道仍挂执行端」。

    调用方只允许前两种来源进入 MiniQMT 直连；第 3 种仅用于提示「已配置大QMT
    账户但未接入执行域」，不得据此打开 xttrader。
    """
    for candidate, source in (
        (explicit, ACCOUNT_SOURCE_EXPLICIT),
        (_env_lookup(env, XTQUANT_ACCOUNT_ENV), ACCOUNT_SOURCE_XTQUANT),
        (_env_lookup(env, BIGQMT_ACCOUNT_ENV), ACCOUNT_SOURCE_BIGQMT),
    ):
        account = _normalized_account(candidate)
        if account:
            return account, source
    return "", ""


ACCOUNT_SOURCE_DIRECT = frozenset({ACCOUNT_SOURCE_EXPLICIT, ACCOUNT_SOURCE_XTQUANT})


def apply_engine_channel_env(env: dict[str, str], account: str | None) -> str:
    """按账户来源写入引擎执行通道 env；返回最终 MiniQMT 直连账号（无则空串）。

    - 显式 ``BIGQMT_CONFIG`` → 大QMT 掩码（引擎侧校验 profile，本函数不探活）；
    - ``--account`` / ``XTQUANT_ACCOUNT_ID`` → MiniQMT 直连；
    - 仅 ``BIGQMT_ACCOUNT_ID``（或没账号）→ data-only，**不**回退直连。
    非 bigqmt 分支统一把 ``XTQUANT_BACKEND`` 钉回 direct 并清执行 profile 别名，
    防宿主 .env 残留的 bigqmt 配置让 node_builder 仍构造执行端。

    实盘门控（2026-12-07 现场 + 审计 P1-2）：
    - 默认 ``XTQUANT_ALLOW_LIVE_TRADING="0"``（dry-run，发行版默认姿态）；
    - 仅显式 ``MT_TERMINAL_LIVE_ORDERS=1``（严格 "1"）时打开 **xtquant 单通道**真单门
      （平仓/卖出需要它）；华鑫 ``MT_LIVE_TRADING_ALLOW`` 与 CTP 开关由 launcher 恒置 0；
    - ``--safe`` 经 ``apply_safe_mode_env`` 注入 ``MT_TERMINAL_SAFE_MODE=1`` **覆盖**上述
      opt-in：恒 "0"、不打实盘 CRITICAL 横幅，只打一条 info 说明 safe 覆盖 ——
      ``--safe`` 的语义是「排障安全模式」，绝不允许被 .env 里的 opt-in 变成真单。
    """
    # 2026-12-07 现场（人工实盘门控）：默认姿态逐字不变（xtquant 恒 "0" = dry-run）。
    # 仅当用户显式 ``MT_TERMINAL_LIVE_ORDERS=1``（可写在安装目录 .env）时打开
    # **xtquant 单通道**真单门（平仓/卖出需要它）；华鑫 ``MT_LIVE_TRADING_ALLOW`` 与
    # CTP 开关由 launcher 恒置 0，不随本开关，冻结边界不越。
    _live_opt_in = env_truthy_strict_one("MT_TERMINAL_LIVE_ORDERS")
    _safe_mode = env.get("MT_TERMINAL_SAFE_MODE", "") == "1"
    _terminal_live_orders = _live_opt_in and not _safe_mode
    env["XTQUANT_ALLOW_LIVE_TRADING"] = "1" if _terminal_live_orders else "0"
    if _safe_mode and _live_opt_in:
        logger.info(
            "安全模式(--safe)覆盖人工实盘门控 MT_TERMINAL_LIVE_ORDERS=1："
            "本次强制 dry-run（XTQUANT_ALLOW_LIVE_TRADING=0，绝不下真单）"
        )
    if _terminal_live_orders:
        logger.critical(
            "已启用终端人工实盘门控 MT_TERMINAL_LIVE_ORDERS=1：xtquant 通道将真实报单/平仓"
            "（XTQUANT_ALLOW_LIVE_TRADING=1）；华鑫 MT_LIVE_TRADING_ALLOW 与 CTP 仍恒 0。"
            "撤下该开关后重启即恢复 dry-run。"
        )
        print(
            "[安全提示] 人工实盘门控已开启：xtquant 将真实报单/平仓。"
            "如需恢复 dry-run，请移除 MT_TERMINAL_LIVE_ORDERS 后重启。"
        )
    bigqmt_env = _build_bigqmt_engine_env()
    if bigqmt_env:
        env.update(bigqmt_env)
        # launcher 默认真单门关闭（``--safe`` 强制 dry-run；仅 MT_TERMINAL_LIVE_ORDERS=1
        # 时 xtquant 真单）。冷启动若柜台已有持仓而本地执行缓存为空，NT 严格启动对账
        # 会中止整套行情/账户面板 ⇒ 仅本入口跳过**启动**对账
        # （持续对账仍开）。直接运行 run_hft_engine.py 的实盘路径不经本函数，语义不放松。
        env["MT_NT_STARTUP_RECONCILIATION"] = "0"
        logger.info("实盘执行通道=大QMT(bigqmt_rpc): profile=%s", bigqmt_env["BIGQMT_CONFIG"])
        return ""
    account, source = resolve_trading_account(account)
    env["XTQUANT_BACKEND"] = "direct"
    env["XTQUANT_EXECUTION_PROFILE"] = ""
    # F-9（2026-12-03 审计）：非 bigqmt 档必须显式压回严格启动对账，防宿主残留
    # ``MT_NT_STARTUP_RECONCILIATION=0`` 让 data-only/直连引擎静默跳过对账。
    env["MT_NT_STARTUP_RECONCILIATION"] = "1"
    if source in ACCOUNT_SOURCE_DIRECT:
        env["XTQUANT_ACCOUNT_ID"] = account
        logger.info("实盘执行通道=MiniQMT 直连(xttrader): account=%s", account)
        return account
    # data-only：显式关闭执行端（防宿主 .env 的 setdefault 复活），行情照跑。
    env["XTQUANT_TRADER_ENABLED"] = "0"
    env["XTQUANT_EXEC_ENABLED"] = "0"
    if source == ACCOUNT_SOURCE_BIGQMT:
        logger.warning(
            "已配置大QMT资金账号 %s 但未设置 BIGQMT_CONFIG（执行域未接入）："
            "本次 data-only，仪表盘将提示「实盘交易账户未接入」",
            account,
        )
    else:
        logger.warning("未解析到交易账号：本次 data-only，仪表盘将提示「实盘交易账户未接入」")
    return ""


# ── launcher 运行时环境继承自愈（2026-12-03，task-8 / 现场事故）────────────
#
# 现场根因：HKCU\Environment 已持久化 ``BIGQMT_CONFIG=…\bigqmt_profile_316.toml``
# （注册表 21:28 写入），但 Tauri 壳在 21:35 启动 launcher 时进程 env 是**陈旧**的
# ——没有继承到该键 ⇒ main() 判定 bigqmt_profile=false ⇒ engine 落 data-only
# （``XTQUANT_TRADER_ENABLED=0``）⇒ trader_attached=false，仪表盘资金/持仓无数据源。
# 修复：启动时对关键运行期 env 做「进程/.env 显式值优先 → HKCU\Environment 只读回退」，
# 并对大QMT profile 做「环境变量 → 终端 STATE 根 canonical profile」解析（账户校验）。
# 安全边界：只补缺失键、不覆盖显式值；只读注册表（绝不写 HKCU）；不改变 dry-run
# 三置零（MT_LIVE_TRADING_ALLOW / XTQUANT_ALLOW_LIVE_TRADING / CTP_*）与 secure_env。

#: 用户环境变量注册表根键（只读回退源；与 xtquant_selfheal_io 持久化目标同一键）。
HKCU_ENVIRONMENT_KEY = r"HKCU\Environment"
#: 允许从 HKCU 回退的关键运行期键（仅缺失时回退，不覆盖进程/.env 显式值）。
LAUNCHER_ENV_FALLBACK_KEYS: tuple[str, ...] = (
    "BIGQMT_CONFIG",
    "BIGQMT_ACCOUNT_ID",
    "BIGQMT_REDIS_PASSWORD",
    "BIGQMT_REDIS_HOST",
    "BIGQMT_REDIS_PORT",
    "BIGQMT_REDIS_DB",
    "BIGQMT_BRIDGE_ID",
    "BIGQMT_CLIENT_ID",
    "BIGQMT_RPC_ALLOW_ORDER_METHODS",
    "XTQUANT_ACCOUNT_ID",
    "XTQUANT_USERDATA_DIR",
    "XTQUANT_DATA_ENABLED",
    "MT_ACCOUNTS",
)
#: 最近一次回退命中记录（供启动留痕状态文件使用；唯一写点 = 启动期单线程）。
_LAST_ENV_FALLBACK_HITS: dict[str, str] = {}
#: 最近一次大QMT profile 来源：env / hkcu / state_profile / none（启动留痕用）。
_LAST_BIGQMT_PROFILE_SOURCE = "none"
#: 最近一次回退读取时 HKCU 中「存在但为空串」的回退键名（2026-12-04 诊断留痕；只存名字）。
_LAST_HKCU_EMPTY_KEYS: list[str] = []
#: 最近一次 data-only 的具体原因（就绪时为空串；取值见 ``_launcher_env_diag.DATA_ONLY_*``）。
_LAST_DATA_ONLY_CAUSE = ""
#: 启动留痕里需要脱敏的 env 键片段（2026-12-03 独立审计 F-4：禁止明文落状态文件）。
_SECRET_ENV_HINTS = ("PASSWORD", "TOKEN", "SECRET", "CREDENTIAL", "PRIVATE_KEY")
#: 自愈重启后新引擎「持续存活」确认窗口（秒）：窗口内任一拍退出即判重启失败，
#: 防 spawn 首拍恒 alive 造成假回执（2026-12-03 复审计 F-1b 阻断项）。
_RESTART_ALIVE_CONFIRM_SEC = 8.0
#: 最近一次从 STATE 根发现的 profile 路径（用于幂等区分「发现注入」与「显式 env」）。
_LAST_STATE_DISCOVERED_PROFILE = ""
#: 大QMT canonical profile 文件名 glob（终端 STATE 根约定）。
_BIGQMT_PROFILE_GLOB = "bigqmt_profile*.toml"
#: reg.exe 只读查询统一不弹控制台窗口（pythonw 宿主约束；与 finder 同口径）。
_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)


def _read_hkcu_environment() -> dict[str, str]:
    """只读 ``HKCU\\Environment`` 全量用户环境变量；非 Windows/失败返回 ``{}``（不抛）。

    只调用 ``reg query <key>``（无写操作）；解码按中文 Windows 的 GBK 口径
    + ``errors="replace"``（与 qmt_finder 读取 reg 的既有配方一致）。任何失败都只
    warning 后按「无回退来源」继续启动。
    """
    if sys.platform != "win32":
        logger.info("launcher 环境回退：非 Windows 平台，跳过 HKCU 读取")
        return {}
    completed: subprocess.CompletedProcess[bytes] | None = None
    try:
        completed = subprocess.run(  # nosec B603 B607 —— 固定系统命令 reg 的只读查询
            ["reg", "query", HKCU_ENVIRONMENT_KEY],
            capture_output=True,
            check=False,
            timeout=5.0,
            creationflags=_NO_WINDOW,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        logger.warning(
            "launcher 环境回退：读取 HKCU\\Environment 失败（跳过；不影响启动）: %s", exc
        )
    # 读取失败（completed 仍为 None）按「无回退来源」处理；统一在 handler 外返回。
    if completed is None:
        return {}
    if completed.returncode != 0:
        logger.warning(
            "launcher 环境回退：读取 HKCU\\Environment 失败（reg rc=%s；跳过）",
            completed.returncode,
        )
        return {}
    text = completed.stdout.decode("gbk", errors="replace")
    values: dict[str, str] = {}
    for line in text.splitlines():
        # 典型行：``    BIGQMT_CONFIG    REG_SZ    D:\...\bigqmt_profile_316.toml``；
        # 空串值的行在 REG_SZ 后可能没有任何字符（2026-12-04：须识别「存在但为空」的键）。
        match = re.match(r"^\s{2,}(\S+)\s+REG_(?:SZ|EXPAND_SZ)(?:\s+(.*))?$", line)
        if match:
            values[match.group(1)] = (match.group(2) or "").strip()
    return values


def apply_launcher_env_fallbacks(env: dict[str, str] | None = None) -> dict[str, str]:
    """关键运行期 env 缺失时从 ``HKCU\\Environment`` 只读回退。

    - 进程 env / ``.env``（load_channel_env 之后调用）已有非空值 ⇒ 保留，绝不覆盖；
    - 命中回退键写入 ``env``（缺省 ``os.environ``，子进程 ``_run_subprocess`` 继承）；
    - **不抛**：注册表读取失败只 warning，按「没有回退来源」继续启动（既有 data-only
      语义保留）。

    Returns:
        回退命中 ``{key: value}``（未命中/非 Windows/失败 = 空 dict）。
    """
    global _LAST_ENV_FALLBACK_HITS, _LAST_HKCU_EMPTY_KEYS
    target = env if env is not None else os.environ
    missing = [
        key for key in LAUNCHER_ENV_FALLBACK_KEYS if not str(target.get(key, "") or "").strip()
    ]
    hits: dict[str, str] = {}
    empty_keys: list[str] = []
    if missing:
        try:
            user_env = _read_hkcu_environment()
        except Exception as exc:  # 回退面故障只降级为「无回退来源」，不影响启动
            logger.warning("launcher 环境回退：HKCU 读取异常（跳过；不影响启动）: %s", exc)
            user_env = {}
        # 诊断留痕（只存键名）：HKCU 有该键但值为空串 —— 2026-12-04 现场 9 个 BIGQMT_* 被置空。
        try:
            empty_keys = _launcher_env_diag.hkcu_empty_keys(user_env, missing)
        except Exception as exc:  # 诊断线索缺失不影响回退与启动
            logger.warning("launcher 接入诊断：HKCU 空值键统计失败（忽略）: %s", exc)
        for key in missing:
            value = str(user_env.get(key, "") or "").strip()
            if not value:
                continue
            target[key] = value
            hits[key] = value
    _LAST_ENV_FALLBACK_HITS = dict(hits)
    _LAST_HKCU_EMPTY_KEYS = empty_keys
    if hits:
        logger.warning(
            "launcher 运行时环境缺失已从 HKCU\\Environment 回退: %s（进程显式值优先，不覆盖）",
            ", ".join(sorted(hits)),
        )
    else:
        logger.info("launcher 运行时环境回退：无需回退（进程/.env 已有值或 HKCU 无对应键）")
    return hits


def _read_bigqmt_profile_account(path: Path) -> str:
    """读大QMT profile 的 ``account_id``（支持 [xtquant.bigqmt]/[profile]/顶层）；失败空串。"""
    payload: Any = None
    try:
        import tomllib

        with path.open("rb") as fh:
            payload = tomllib.load(fh)
    except (OSError, ValueError) as exc:
        logger.debug("launcher 环境自愈：大QMT profile 解析失败（忽略）: %s (%s)", path, exc)
    # 解析失败（payload 仍为 None）统一在 handler 外按「无 account_id」返回空串。
    if payload is None:
        return ""
    for section in (("xtquant", "bigqmt"), ("profile",), ()):
        node: Any = payload
        for part in section:
            node = node.get(part) if isinstance(node, dict) else None
        if isinstance(node, dict):
            value = str(node.get("account_id", "") or "").strip()
            if value:
                return value
    return ""


def _profile_path_ok(value: str) -> bool:
    """profile 路径必须真实存在且为文件（2026-12-03 独立审计 F-2：坏路径不得按 bigqmt 注入）。

    用 ``os.path.isfile``（内部已把 OSError 折叠为 False），不引入 except-return 债务形态。
    """
    return bool(value) and os.path.isfile(value)


def resolve_bigqmt_config(explicit_account: str | None = None) -> str:
    """解析大QMT执行 profile 路径（BIGQMT_CONFIG 环境变量优先 → STATE 根 canonical 发现）。

    - ``BIGQMT_CONFIG``（进程/.env/HKCU 回退后）非空 ⇒ 原样返回（既有契约：引擎侧
      fail-closed 校验 profile，启动器不探活）；
    - 否则在 ``terminal_state_root()/bigqmt_profile*.toml`` 中找 ``account_id`` 与
      ``explicit_account`` / ``BIGQMT_ACCOUNT_ID`` 一致的 profile；命中即回写进程 env
      ``BIGQMT_CONFIG``（后续 ``_build_bigqmt_engine_env`` 同源读取）并返回路径；
    - 无账户/无匹配/读取失败 ⇒ ``""``（调用方保持 data-only 语义）。

    返回 ``""`` 时同步记录具体原因到 ``_LAST_DATA_ONLY_CAUSE``（只读诊断，不改判定）：
    配置路径不存在 ⇒ ``profile_path_missing``；无账户 ⇒ ``no_account_configured``；
    有账户无匹配 ⇒ ``no_matching_profile_in_state_root``。
    """
    global _LAST_BIGQMT_PROFILE_SOURCE, _LAST_STATE_DISCOVERED_PROFILE, _LAST_DATA_ONLY_CAUSE
    _LAST_DATA_ONLY_CAUSE = ""
    profile_path_missing = False
    hkcu_profile = _LAST_ENV_FALLBACK_HITS.get("BIGQMT_CONFIG", "")
    if hkcu_profile:
        if _profile_path_ok(hkcu_profile):
            _LAST_BIGQMT_PROFILE_SOURCE = "hkcu"
            return hkcu_profile
        logger.warning(
            "launcher 环境自愈：HKCU 回退的 BIGQMT_CONFIG 指向的 profile 不存在"
            "（按未配置处理，保持 data-only）: %s",
            hkcu_profile,
        )
        _LAST_ENV_FALLBACK_HITS.pop("BIGQMT_CONFIG", None)
        os.environ.pop("BIGQMT_CONFIG", None)
        profile_path_missing = True
    explicit = env_str_raw("BIGQMT_CONFIG").strip()
    if explicit:
        if not _profile_path_ok(explicit):
            logger.warning(
                "launcher 环境自愈：BIGQMT_CONFIG 指向的 profile 不存在"
                "（按未配置处理，保持 data-only）: %s",
                explicit,
            )
            if explicit != _LAST_STATE_DISCOVERED_PROFILE:
                os.environ.pop("BIGQMT_CONFIG", None)
            _LAST_BIGQMT_PROFILE_SOURCE = "none"
            _LAST_DATA_ONLY_CAUSE = _launcher_env_diag.DATA_ONLY_PROFILE_PATH_MISSING
            return ""
        # 区分「显式 env」与「本函数上次从 STATE 根发现后回写」——后者必须仍记
        # state_profile，否则第二次解析会把发现来源误报成 env（Web 面板归因失真）。
        _LAST_BIGQMT_PROFILE_SOURCE = (
            "state_profile" if explicit == _LAST_STATE_DISCOVERED_PROFILE else "env"
        )
        return explicit
    account = _normalized_account(explicit_account) or _normalized_account(
        env_str_raw("BIGQMT_ACCOUNT_ID")
    )
    if not account:
        _LAST_BIGQMT_PROFILE_SOURCE = "none"
        _LAST_DATA_ONLY_CAUSE = (
            _launcher_env_diag.DATA_ONLY_PROFILE_PATH_MISSING
            if profile_path_missing
            else _launcher_env_diag.DATA_ONLY_NO_ACCOUNT
        )
        return ""
    profile_paths: list[Path] = []
    try:
        from my_trader_pkg.common.runtime_paths import terminal_state_root

        profile_paths = sorted(terminal_state_root().glob(_BIGQMT_PROFILE_GLOB))
    except (OSError, RuntimeError) as exc:
        logger.warning("launcher 环境自愈：大QMT profile 发现失败（按未配置处理）: %s", exc)
        _LAST_BIGQMT_PROFILE_SOURCE = "none"
    # 发现失败时 profile_paths 为空列表：下方循环不命中，统一落到「未配置」出口。
    for path in profile_paths:
        if not path.is_file():
            continue
        if _normalized_account(_read_bigqmt_profile_account(path)) != account:
            continue
        # 写进程 env（子进程继承），不是读取绕行：按 env_utils.scoped_env 同一
        # pop/update 映射操作形态写，随后各消费方仍经 env_str_raw 唯一读取入口取值。
        os.environ.update({"BIGQMT_CONFIG": str(path)})
        _LAST_STATE_DISCOVERED_PROFILE = str(path)
        _LAST_BIGQMT_PROFILE_SOURCE = "state_profile"
        logger.warning(
            "launcher 环境自愈：大QMT 执行 profile 按账户 %s 从 STATE 根发现并接入: %s",
            account,
            path,
        )
        return str(path)
    _LAST_BIGQMT_PROFILE_SOURCE = "none"
    _LAST_DATA_ONLY_CAUSE = (
        _launcher_env_diag.DATA_ONLY_PROFILE_PATH_MISSING
        if profile_path_missing
        else _launcher_env_diag.DATA_ONLY_NO_MATCHING_PROFILE
    )
    return ""


def _redact_env_hits(hits: Mapping[str, str]) -> dict[str, str]:
    """启动留痕脱敏（2026-12-03 独立审计 F-4）：密钥类键只留键名，绝不落明文。"""
    return {
        key: ("<redacted>" if any(token in key.upper() for token in _SECRET_ENV_HINTS) else value)
        for key, value in hits.items()
    }


def write_launcher_env_status(
    *, bigqmt_config: str, preflight: Mapping[str, str] | None = None
) -> None:
    """启动期环境自愈留痕：原子写 ``<data>/xtquant/launcher_env_status.json``（best-effort）。

    Web 面板可只读该文件解释「为何交易执行通道未接入」（``trader_reason``）与本次
    启动实际用了哪些回退来源（``hkcu_fallback_hits`` / ``bigqmt_source``）。
    失败只 warning，不影响启动。

    2026-12-04 诊断增补（只读、只含名字、不含密钥值）：``data_only_cause`` /
    ``renamed_profile_candidates`` / ``empty_env_keys``（就绪时为空）、``bigqmt_preflight``
    （Redis 体检分类）；三元组 ``trader_reason/bigqmt_source/bigqmt_config`` 变化时追加
    同目录 ``launcher_env_history.jsonl``（见 ``_launcher_env_diag``）。
    """
    from my_trader_pkg.common.atomic_io import atomic_write_json
    from my_trader_pkg.common.runtime_paths import runtime_data_dirs
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.common.xtquant_selfheal_io import SCHEMA_VERSION, XTQUANT_STATE_SUBDIR

    bigqmt_source = _LAST_BIGQMT_PROFILE_SOURCE if bigqmt_config else "none"
    payload = {
        "schema": SCHEMA_VERSION,
        "checked_at": now_cn().isoformat(timespec="seconds"),
        "process_env_keys": sorted(
            key for key in LAUNCHER_ENV_FALLBACK_KEYS if env_str_raw(key).strip()
        ),
        "hkcu_fallback_hits": _redact_env_hits(_LAST_ENV_FALLBACK_HITS),
        "bigqmt_config": str(bigqmt_config or ""),
        "bigqmt_source": bigqmt_source,
        "trader_reason": (
            "bigqmt_profile_ready" if bigqmt_config else "data_only_no_bigqmt_profile"
        ),
    }
    payload.update(_attach_diagnostics_fields(bool(bigqmt_config), preflight))
    # 落点刻意用**规范 STATE 根**而非 ``resolve_xtquant_state_dir()`` 的 env 优先解析：
    # Web 子进程拿到的是 secure_env 注入的 canonical ``MT_INTEL_DATA_DIR``，而 launcher
    # 自身进程 env 可能是陈旧继承值；两者必须同源，否则 Web 读不到本文件（静默降级）。
    path = runtime_data_dirs()["intel"] / XTQUANT_STATE_SUBDIR / "launcher_env_status.json"
    previous: dict[str, Any] | None = None
    try:
        previous = _launcher_env_diag.read_previous_status(path)
    except Exception as exc:  # 读上一份失败按「无历史」处理，不影响本次留痕
        logger.warning("启动环境上一份状态读取异常（按无历史处理）: %s", exc)
    status_written = False
    try:
        atomic_write_json(path, payload)
        status_written = True
    except (OSError, TypeError, ValueError) as exc:
        logger.warning("启动环境自愈状态写入失败（不影响启动）: %s (%s)", path, exc)
    if not status_written:
        # 状态没落盘时不追加历史：否则下次读到的「上一份」仍是旧值，每次启动重复记同一变化。
        return
    try:
        _launcher_env_diag.record_status_transition(path, previous, payload)
    except Exception as exc:  # 历史留痕是诊断面，任何异常都不得影响启动
        logger.warning("启动环境状态变化历史追加失败（不影响启动）: %s", exc)


def _attach_diagnostics_fields(ready: bool, preflight: Mapping[str, str] | None) -> dict[str, Any]:
    """状态文件的 2026-12-04 诊断字段（best-effort：异常降级为空线索，不影响启动）。"""
    fields: dict[str, Any] = {
        "data_only_cause": "",
        "renamed_profile_candidates": [],
        "empty_env_keys": [],
    }
    try:
        fields = _launcher_env_diag.build_attach_diagnostics(
            ready=ready,
            data_only_cause=_LAST_DATA_ONLY_CAUSE,
            empty_env_keys=_LAST_HKCU_EMPTY_KEYS,
        )
    except Exception as exc:  # 诊断字段缺失不影响接入判定与启动
        logger.warning("launcher 接入诊断字段生成失败（按空线索写入）: %s", exc)
    fields["bigqmt_preflight"] = (
        dict(preflight)
        if preflight
        else {
            "redis": _launcher_env_diag.PREFLIGHT_SKIPPED,
            "detail": "no_profile" if not ready else "not_run",
            "checked_at": "",
        }
    )
    return fields


def bootstrap_bigqmt_channel(web_only: bool, explicit_account: str | None = None) -> bool:
    """启动期执行通道自愈入口：解析大QMT profile + 写启动留痕，返回是否接入 bigqmt。

    ``web_only``（纯 Web 模式，不拉起交易栈）直接 False 且不写留痕。launcher 侧只调
    本函数（一行接线）；dry-run 三置零与 secure_env 由既有 ``_start_hft_engine`` 负责，
    本函数不触碰。
    """
    if web_only:
        return False
    profile = resolve_bigqmt_config(explicit_account)
    preflight: dict[str, str] | None = None
    if profile:
        # Redis 只读体检：只分类留痕，不阻断启动（引擎仍是唯一 fail-closed 权威）。
        try:
            preflight = _launcher_env_diag.run_redis_preflight(profile)
        except Exception as exc:  # run_redis_preflight 自身已兜底；此处防御接线层异常
            logger.warning("launcher Redis 体检接线异常（不影响启动）: %s", type(exc).__name__)
    try:
        write_launcher_env_status(bigqmt_config=profile, preflight=preflight)
    except Exception as exc:  # 留痕是诊断面：任何异常不得改变接入返回值
        logger.warning("启动环境自愈留痕异常（不影响启动）: %s", exc)
    return bool(profile)


def _build_secure_runtime_env(web_creds: dict[str, str]) -> dict[str, str]:
    """发行终端安全姿态 env 块（web/engine 两子进程共享的鉴权与 IPC 密钥面）。

    - Web 开鉴权：MT_WEB_REQUIRE_AUTH=true + 显式 JWT secret + admin 初始密码
      （config._validate 要求显式 secret 才启用鉴权，否则 fail-open）；
    - IPC 走 HMAC：每次启动随机 IPC secret + launch token。**launch token 必须
      同值注入 web/engine 两子进程** —— 引擎侧 ensure_ipc_launch_token 会把它
      混入 get_ipc_secret，两端取值不一致则 HMAC 握手必败（本函数单点计算、
      main() 只算一次并传给两个 _start_*，签名强制显式传入，杜绝各进程自生成）。
    - 文件权威源一致（独立审计 B-2 修复）：密钥对同时落盘到用户目录
      （%LOCALAPPDATA%\\hx-terminal\\，发行下 Program Files 非管理员不可写）并经
      MT_IPC_SECRET_FILE / MT_IPC_LAUNCH_TOKEN_FILE 注入两子进程 —— 引擎自举
      (ensure_ipc_secret/ensure_ipc_launch_token) 读到与 env 同值，不会生成第二个
      token 造成同源进程 HMAC 分歧。独立启动的 Worker/AI 需设置相同两个文件 env
      才可与 launcher 引擎互通（部署约束，SPEC §6 F-1）。
    """
    ipc_secret = os.urandom(32).hex()
    ipc_launch_token = os.urandom(32).hex()
    cfg_dir = _terminal_config_dir()
    secret_file = cfg_dir / "ipc_secret"
    token_file = cfg_dir / "ipc_launch_token"
    # R10-B-1（2026-09-22 第十轮复核 P0）：运行时数据资产与凭证同源落用户目录 ——
    # state_db 缺省锚定 <安装目录>/data/hx_state.db、四进程日志缺省锚定
    # <安装目录>/logs/、EOD 产物三件套（report/baseline/journal）缺省锚定
    # 继承 CWD 的相对 "logs"（发行下 Program Files 非管理员不可写，与上方 :413
    # 凭证落点同根）。注入后：persistence._resolved_db_path 经 MT_STATE_DB 覆盖、
    # 在线备份默认跟随 db 父目录、logging_setup / run_server 经 MT_WEB_LOG_DIR
    # 落用户日志目录、DiskSpaceCheck 改查真实落点；EOD 三键走
    # eod_reconciliation 早已注册的 env 覆盖层（读写两侧同源，零新增语义）。
    # R9-A-1（2026-09-22）：布局本体抽到 common.runtime_paths 唯一权威 ——
    # 批次计划任务链（schtasks→bat）不经过本 launcher，两侧必须同源；且新增
    # MT_INTEL_DATA_DIR：web_monitor/routers/api.py 六处读同一键，批次写用户目录
    # 而 Web 读安装目录会让 PoolsView 恒空（R9-A-1 原始症状）。
    from my_trader_pkg.common.runtime_paths import (
        assert_writable_runtime_path,
        ensure_runtime_dirs,
        runtime_data_env,
    )

    # G-W1 写闸：凭证/IPC 文件无论客户态还是独立 STATE 模式都落在用户目录；
    # 先于任何 mkdir / 原子写统一校验，避免 runtime 分支漏检 cfg_dir。
    assert_writable_runtime_path(cfg_dir, context="launcher:credential_root")
    data_env = runtime_data_env(cfg_dir)
    ensure_runtime_dirs(cfg_dir)
    try:
        cfg_dir.mkdir(parents=True, exist_ok=True)
        _atomic_write_value(secret_file, ipc_secret)
        _atomic_write_value(token_file, ipc_launch_token)
    except OSError as e:
        logger.warning(
            "IPC 密钥/运行时数据目录落盘失败 (%s)：仅注入本次进程 env，"
            "独立启动的 Worker/AI 将无法握手",
            e,
        )
    return {
        "MT_WEB_REQUIRE_AUTH": "true",
        "MT_WEB_JWT_SECRET": web_creds["JWT_SECRET"],
        "MT_ADMIN_PASSWORD": web_creds.get("ADMIN_PASSWORD", ""),
        # P1-27：首启改密状态（哈希 + must_change）落点，web 进程据此覆盖明文引导密码。
        "MT_AUTH_STATE_FILE": str(cfg_dir / "auth_state.json"),
        "MT_IPC_SECRET": ipc_secret,
        "MT_IPC_LAUNCH_TOKEN": ipc_launch_token,
        "MT_IPC_SECRET_FILE": str(secret_file),
        "MT_IPC_LAUNCH_TOKEN_FILE": str(token_file),
        "MT_IPC_STRICT_AUTH": "1",
        # R10-D-1 方案 B：授权文件同步给 web/worker/ai（引擎侧才是强制门）
        **(
            {"MT_LICENSE_FILE": str(_license_file_path())} if _license_file_path().is_file() else {}
        ),
        **data_env,
    }


def tick_selfheal_quietly(selfheal: Any, engine_exit_code: int | None) -> None:
    """自愈监督拍异常不得掀翻 launcher 主循环（2026-12-03 现场：控制面动作异常曾致 launcher 退出）。

    与 launcher 既有「监督拍异常不得外溢」同口径：只记录告警，主循环继续推进；
    ``selfheal`` 为 ``None``（如 web-only/未构造）时静默跳过。
    """
    if selfheal is None:
        return
    try:
        selfheal.tick(engine_exit_code)
    except Exception:  # 自愈监督是兜底面，任何异常都不允许终止交易栈主循环
        logger.warning("xtquant 自愈监督拍异常（已吞，不影响主循环）", exc_info=True)


def build_launcher_selfheal(
    engine: Any,
    resolve_qmt_env: Any,
    spawn_engine: Any,
    secure_env: Mapping[str, str] | None,
    qmt_env: Mapping[str, str] | None,
    args: Any,
) -> XtquantSelfHeal:
    """按 launcher 运行时对象构造 xtquant 数据自愈监督器（唯一接线口）。

    2026-12-03 数据自愈接线：launcher 侧只调本工厂，判定/调度/状态读写在
    ``common.xtquant_selfheal``，候选探测与持久化在 ``common.xtquant_selfheal_io``；
    本函数只负责把 launcher 的运行时对象（``MiniQmtLaunch`` / resolve 闭包 /
    spawn 闭包 / secure_env / ``--skip-detect`` 等）绑成回调，避免 launcher 出现
    第二套自愈语义。

    - ``engine``：``MiniQmtLaunch``（需 ``process`` 属性与 ``start(env, spawn)``）——
      重启统一经它发起，Web ``/api/health`` 的 ``miniqmt_launch`` 状态才同步；
    - ``resolve_qmt_env(attempts)``：launcher 的 ``resolve_qmt`` 闭包（``--skip-detect``
      分支语义保持不变）；
    - ``secure_env`` / ``qmt_env``：与首次启动同一份安全 env / QMT env（IPC 密钥单源）；
    - ``args``：argparse 命名空间，需 ``no_web`` / ``web_port`` / ``skip_detect``。
    """
    web_enabled = not bool(getattr(args, "no_web", False))
    web_port = int(getattr(args, "web_port", 0) or 0)
    health_url = f"http://127.0.0.1:{web_port}/api/health" if web_enabled and web_port > 0 else None
    data_dir = (secure_env or {}).get(MT_INTEL_DATA_DIR_ENV)
    skip_detect = bool(getattr(args, "skip_detect", False))

    def _engine_process() -> Any:
        return getattr(engine, "process", None)

    def _engine_alive() -> bool:
        proc = _engine_process()
        return proc is not None and proc.poll() is None

    def _restart(env: dict[str, str]) -> bool:
        # F-1（2026-12-03 独立审计阻断项）：先终止旧实例再拉起。旧实现只 spawn，
        # 新引擎被单实例 PID 锁拒绝秒退，自愈却按 spawn 成功记 last_repair_at →
        # Web 误报「自动修复已确认」。终止失败不阻断（继续尝试，最坏由 spawn 判定失败）。
        try:
            terminated = bool(engine.terminate()) if hasattr(engine, "terminate") else False
        except Exception:  # 终止动作异常只降级为「未终止」，由 spawn 结果裁决
            logger.warning("xtquant 自愈：终止旧 HFT 引擎实例失败（继续尝试启动）", exc_info=True)
            terminated = False
        if terminated:
            logger.warning("xtquant 自愈：已终止旧 HFT 引擎实例，准备拉起新实例")
        spawn_failed = False
        try:
            engine.start(env, spawn_engine)
        except Exception as exc:  # 重启失败由监督器计入次数并留痕，不掀翻主循环
            logger.warning("xtquant 自愈：经 MiniQmtLaunch 重启引擎失败: %s", exc, exc_info=True)
            spawn_failed = True
        if spawn_failed:
            return False
        # 新实例必须**持续存活**到确认窗口结束才算重启成功：spawn 返回后首拍
        # poll() 必然为 None（进程刚创建），旧实现首拍即 True → 假进程 1.5s 后死亡
        # 仍写 last_repair_at（Web 误报已修复）。确认窗口内任一拍退出即判失败。
        deadline = time.monotonic() + _RESTART_ALIVE_CONFIRM_SEC
        while time.monotonic() < deadline:
            if not _engine_alive():
                logger.warning("xtquant 自愈：新引擎实例在确认窗口内退出，按重启失败记")
                return False
            time.sleep(0.25)
        return True

    def _resolve() -> dict[str, str]:
        return resolve_qmt_env(1)

    return XtquantSelfHeal(
        resolve_engine_env=_resolve,
        restart_engine=_restart,
        engine_alive=_engine_alive,
        data_dir=data_dir,
        data_enabled=resolve_data_enabled(qmt_env),
        health_url=health_url,
        detect_enabled=not skip_detect,
        # --skip-detect 语义：不探测候选路径、不写用户环境变量，只用已有 env。
        detect_userdata=None if skip_detect else detect_userdata_dir,
        persist_user_env_fn=None if skip_detect else persist_user_env,
    )
