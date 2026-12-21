"""Engine 启动引导配置与凭证管理。

**角色边界（架构收敛—commit 审计报告 P1-1）**：
本模块负责 **进程级引导配置**（.env、CLI 参数、凭证、socket 路径），
在引擎启动的最早期阶段（config_manager 尚未初始化时）运行。

**运行时运营配置**（阈值、超时、队列容量、风控参数）统一由
``config_manager.get_config()`` 管理，不要再在本模块中添加运营参数。

从 run_engine_with_node.py 拆出的模块，负责：
- .env 文件加载
- 命令行参数解析
- 交易凭证解析
- dry-run 门控
- 运行时目录/路径常量
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

from my_trader_pkg.env_utils import (
    env_bool,
    env_str,
    env_truthy_strict_one,
    load_channel_env,
    paper_mode_from_env,
)

# 华鑫 CLI 环境旗标。parse_args 用来把它们排除出 instruments。
# 华鑫配置模块被发行包剔除时仍要认识这些旗标，避免 ``--24a`` 被当成标的。
_HUAXIN_CLI_FLAGS: frozenset[str] = frozenset(
    {
        "--sim",
        "--prod",
        "--sh",
        "--sz",
        "--shenzhen",
        "--24a",
        "--24b",
        "--l2-sh",
        "--l2-sz",
    }
)

logger = logging.getLogger(__name__)

# 本文件在 my_trader_pkg/engine/，_CUR 指向包目录（.env 文件锚点，不是导入根）
_CUR = Path(__file__).resolve().parent.parent


def _default_runtime_dir() -> str:
    """D-09 收敛（2026-05-08）：委托到 ``ipc.socket_utils._runtime_dir``
    权威实现.``engine_config`` / ``ipc/engine_server`` / ``ipc/web_client``
    三处此前各自维护一份 XDG_RUNTIME_DIR + /run/user/<uid> + tempfile fallback
    逻辑，是典型复制粘贴重复.``socket_utils._runtime_dir`` 是唯一权威源.
    """
    from my_trader_pkg.ipc.socket_utils import _runtime_dir

    return _runtime_dir()


# A-03 架构审计：以下路径在引擎启动最早期阶段使用，此时 ConfigManager 尚未
# 初始化，直读环境变量是设计决策而非绕过。
# ENG-001（2026-08-16）：原实现为模块级常量，import 期读 os.environ —— 而
# .env / .env.<channel> 由 main() 里的 load_env_file() 才注入，.env.example
# 引导的 MT_IPC_EVENTS_SOCK / MT_IPC_CMDS_SOCK / MT_ENGINE_PID_FILE / MT_AUDIT_LOG
# 写进 .env 后 100% 静默失效。改为模块 __getattr__ 惰性解析：属性访问发生在
# load_env_file() 之后；消费方须按模块属性访问，不得 import 期 from-import
# 绑定快照（见 run_hft_engine.py 的接线）。


def _resolve_pid_file() -> Path:
    return Path(
        env_str(
            "MT_ENGINE_PID_FILE",
            str(Path(_default_runtime_dir()) / "hx_engine.pid"),
        )
    )


def _resolve_events_sock() -> str:
    return env_str("MT_IPC_EVENTS_SOCK", str(Path(_default_runtime_dir()) / "hx_events.sock"))


def _resolve_cmds_sock() -> str:
    return env_str("MT_IPC_CMDS_SOCK", str(Path(_default_runtime_dir()) / "hx_cmds.sock"))


def _resolve_audit_log() -> Path:
    return Path(env_str("MT_AUDIT_LOG", str(_CUR.parent / "logs" / "commands.log")))


_LAZY_RUNTIME_PATHS: dict[str, Any] = {
    "PID_FILE": _resolve_pid_file,
    "EVENTS_SOCK": _resolve_events_sock,
    "CMDS_SOCK": _resolve_cmds_sock,
    "AUDIT_LOG": _resolve_audit_log,
}


def __getattr__(name: str) -> Any:
    """引擎运行时路径惰性解析（ENG-001）：属性访问时才读 os.environ。

    ``from engine_config import EVENTS_SOCK`` 与 ``engine_config.EVENTS_SOCK``
    都经本函数实时求值，保证 load_env_file() 注入的 .env 配置生效。
    """
    resolver = _LAZY_RUNTIME_PATHS.get(name)
    if resolver is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    return resolver()


def load_env_file() -> None:
    """委托 ``env_utils.load_channel_env`` 加载 ``.env`` 与 ``.env.<channel>`` overlay。

    audit 2026-08-14（A 组预审 FIX-1）：旧实现只 ``load_dotenv`` 两个基础 ``.env``
    路径，通道 overlay（``.env.xtquant`` 等）在引擎主入口无加载路径。现改为
    多 root 调用 ``load_channel_env``：未设 ``MT_CHANNEL`` 时行为与旧实现完全等价
    （加载 ``_CUR/.env`` 与 ``_CUR.parent/.env`` 中第一个存在的文件，setdefault）；
    设置 ``MT_CHANNEL`` 时先加载通道 overlay 再加载基础 .env，overlay 优先。
    """
    load_channel_env(_CUR, _CUR.parent)


def parse_args(argv: list[str]) -> tuple[str, str, list[str], bool, bool]:
    env_name = "sh"
    front_address = ""
    huaxin_flags: set[str] = set(_HUAXIN_CLI_FLAGS)
    try:
        from my_trader_pkg.configs.huaxin_md_config import HuaxinMdConfig, huaxin_md_config

        env_name, preset = huaxin_md_config.resolve_from_cli(argv)
        front_address = preset.md_front()
        huaxin_flags = set(HuaxinMdConfig.CLI_FLAG_TO_ENV)

        if not front_address:
            sim_fallback = env_str(HuaxinMdConfig.SIM_MD_FRONT_ENV)
            if sim_fallback:
                logger.warning(
                    "前置地址 %s 为空，回退到 HUAXIN_SIM_MD_FRONT。"
                    "请确认是否为仿真环境。如果 MT_LIVE_TRADING_ALLOW=1，"
                    "则实盘开关已开但连的是模拟柜台，请检查配置！",
                    preset.md_front_env,
                )
                front_address = sim_fallback
    except ImportError:
        logger.info("华鑫行情配置不可用，按无华鑫前置解析 CLI（单通道发行包预期）")

    fake_quotes = "--fake-quotes" in argv or env_bool("MT_ENGINE_FAKE_QUOTES")
    # G-L1/L2（2026-10-03）：env 面判据走单源 paper_mode_from_env()，与 xtquant
    # 真单闸（paper × live 互斥）共用同一实现，避免两处各自 env_bool 漂移。
    # 命令行面 --paper 仍在本处组合（argv 只在这里可得）。
    paper_trading = "--paper" in argv or paper_mode_from_env()
    # ENG-007（2026-08-16）：未知带值参数的"值"不得被收进 instruments ——
    # 已知布尔 flag（--fake-quotes/--paper/--paper-real + CLI_FLAG_TO_ENV 全量）之后的
    # token 是标的保留；未知 --flag 之后的 token 视为其参数值排除。
    # 单横线 token（-x）沿用旧行为保留为 instrument。
    _boolean_cli_flags = {"--fake-quotes", "--paper", "--paper-real", "--ebb"} | huaxin_flags
    positional: list[str] = []
    for _i, _tok in enumerate(argv[1:]):
        if _tok.startswith("--"):
            continue
        _prev = argv[_i]  # argv[1:][i] 的前一个 token = argv[i]
        if _prev.startswith("--") and _prev not in _boolean_cli_flags:
            continue
        positional.append(_tok)
    instruments = positional  # 不加标的则空列表，HFT 策略会 fail-fast 提示补标的
    instruments = _merge_universe_file(instruments)
    return env_name, front_address, instruments, fake_quotes, paper_trading


def _merge_universe_file(instruments: list[str]) -> list[str]:
    """把 ``MT_UNIVERSE_FILE`` 里的标的并入命令行标的（去重保序）。

    Windows CreateProcess 命令行上限 32767 字符，装不下全市场标的；而 NT Sandbox
    只在 ``connect()`` 时把 cache 里的 instrument 灌进撮合引擎（运行期补注册进不去），
    所以「启动时未注册」＝「该标的当日不可交易」。多账户仿真拉起器需要把完整宇宙
    经文件传入（每行一个标的，`#` 开头为注释）。

    未设该 env 或文件不存在时原样返回，行为零变化。
    """
    # 走 env_str：configs 域外 os.environ.get 计 env_bypass。宇宙文件是启动期
    # 引导参数（Windows 命令行装不下全市场），不是运营配置，权威仍是本函数。
    path_str = env_str("MT_UNIVERSE_FILE", "").strip()
    if not path_str:
        return instruments
    path = Path(path_str)
    if not path.exists():
        logger.warning("MT_UNIVERSE_FILE=%s 不存在，仅用命令行标的", path_str)
        return instruments
    merged = list(instruments)
    seen = set(merged)
    added = 0
    try:
        for line in path.read_text(encoding="utf-8").splitlines():
            tok = line.strip()
            if not tok or tok.startswith("#") or tok in seen:
                continue
            seen.add(tok)
            merged.append(tok)
            added += 1
    except OSError as e:
        logger.warning("MT_UNIVERSE_FILE 读取失败 (%r)，仅用命令行标的", e)
        return instruments
    logger.info(
        "宇宙文件并入 %d 只标的 (命令行 %d 只 → 合计 %d 只)", added, len(instruments), len(merged)
    )
    return merged


def resolve_trader_credentials(env_name: str) -> tuple[str, str, str]:
    """按 env_name 解析交易凭证（front + account + password）.

    委托到权威源 ``configs.huaxin_md_config.HuaxinMdConfig.resolve_trader_credentials``.
    单通道发行包剔除该模块时返回空凭证，调用方不得把它当成华鑫已配置。
    """
    try:
        from my_trader_pkg.configs.huaxin_md_config import huaxin_md_config
    except ImportError:
        return "", "", ""

    return huaxin_md_config.resolve_trader_credentials(env_name)


def live_trading_allowed() -> bool:
    """华鑫实盘开关。模块在则委托 ``HuaxinMdConfig.allow_live_trading``；
    发行包剔除后回退 ``env_truthy_strict_one("MT_LIVE_TRADING_ALLOW")``。
    """
    try:
        from my_trader_pkg.configs.huaxin_md_config import huaxin_md_config
    except ImportError:
        return env_truthy_strict_one("MT_LIVE_TRADING_ALLOW")

    return huaxin_md_config.allow_live_trading()
