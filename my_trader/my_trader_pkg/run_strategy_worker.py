"""Strategy Worker 进程主入口（步 B Phase 4a）.

定位
----
Strategy Worker 进程承载所有中低频 RemoteStrategy.它通过 ``StrategyIPCClient``
连接到 HFT Engine 进程的 ``StrategyIPCServer``，订阅 Bar / Position / OrderResult
事件，发起 OrderIntent，**不触碰** NautilusTrader 任何模块.

启动流程
--------
1. 加载 ``logging_setup`` / ``cpu_executor``
2. 解析 ``MT_WORKER_STRATEGIES`` 环境变量（逗号分隔策略名）
3. 从注册表装配策略，启动时给当日初次缺失的细分池一次有界发布窗口
4. 创建 ``StrategyIPCClient`` 连接 HFT Engine
5. 实例化 ``WorkerEngine`` + 注入策略列表
6. 注册信号处理（SIGINT/SIGTERM）→ 优雅停机
7. ``await engine.run()``

使用示例
--------
::

    MT_WORKER_STRATEGIES=multi_factor_remote,factor_signal_remote \\
    MT_STRATEGY_FSR_INSTRUMENTS=600000.SH,600519.SH \\
    MT_STRATEGY_FSR_FACTOR_IDS=alpha158 \\
    python my_trader_pkg/run_strategy_worker.py

环境变量
--------
- ``MT_WORKER_STRATEGIES``    逗号分隔的远程策略名（必填，否则进程不启动）
- ``MT_IPC_STRATEGY_SOCKET``      连接 HFT Engine 的 socket 路径
                              （默认 ``$XDG_RUNTIME_DIR/hx_strategy.sock``）
- ``MT_WORKER_PID_FILE``      Worker 进程 PID 文件路径
                              （默认 ``$XDG_RUNTIME_DIR/hx_strategy_worker.pid``）
- ``MT_NUMA_NODE``           NUMA node 绑定（可选，见 ``my_trader_pkg/common/numa_bind.py``）
- ``MT_NUMA_CPU_SET``        CPU set 绑定（可选）
- ``MT_NUMA_MEMPOLICY``      内存分配策略：``preferred``（默认）或 ``membind``
- ``MT_POOL_HORIZON``        intel 细分池 universe（short|mid|long，2026-08-21）；
                              未设置时各策略使用自身静态 instruments env；
                              设置后 remote 策略 factory
                              经统一池接口 ``intel/pool_universe_provider.py``（策略库 SPEC §5）
                              按当前时点读取对应细分池 admitted 标的作 instruments。
                              取值非法、池缺失/过期/降级/非法或有效空时 factory 返回 None，
                              该策略不构造，绝不回落静态 instruments env 去交易
- 各策略自身的环境变量（见各 ``_remote.py`` 的 _factory）
"""

from __future__ import annotations

import asyncio
import logging
import logging.handlers
import os
import signal
import sys
from datetime import datetime, timedelta
from pathlib import Path
from time import sleep
from typing import Any

# --- 路径注入 ---
_CUR = Path(__file__).resolve().parent
_ROOT = _CUR.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

# Windows GBK 终端无法打印中文日志，会导致 UnicodeEncodeError → 进程异常退出
# Linux/macOS 默认 UTF-8，无影响.
try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[union-attr]
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[union-attr]
except (AttributeError, OSError):
    logging.getLogger(__name__).debug("stdio 重配置 UTF-8 失败, 沿用当前编码继续", exc_info=True)
    pass

# 步 A：Linux 启用 uvloop（Worker 与 HFT Engine 行为一致）
if sys.platform.startswith("linux"):
    try:
        import uvloop

        asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())
    except ImportError:
        logging.getLogger(__name__).debug("uvloop 不可用, 沿用默认事件循环策略", exc_info=True)
        pass


# L14 收敛 (NT_REUSE_REDUNDANCY_AUDIT_2026-06-26): 委托 logging_setup.ensure_basic_logging,
# 与 6 个进程入口统一格式 (含 %(msecs)03d + %H:%M:%S). import 失败回退等价 basicConfig.
# AUD-E2507 (2026-08-26): 日志初始化只许在 main() 内, import 期零日志副作用
# (模块级调用会顶掉宿主已挂的 root handler)。钉子:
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
        logger.debug("asyncio 日志 setup 失败, 沿用基础日志配置继续", exc_info=True)
        pass


logger = logging.getLogger("hx.strategy.worker")


import contextlib

import my_trader_pkg.common.metrics_server as metrics_server
from my_trader_pkg.common.clock import clock
from my_trader_pkg.common.cpu_executor import init_cpu_executor, shutdown_cpu_executor
from my_trader_pkg.env_utils import env_str, warn_legacy_hx_env_keys
from my_trader_pkg.common.error_reporting import init_sentry
from my_trader_pkg.ipc.strategy_client import StrategyIPCClient, default_strategy_socket_path
from my_trader_pkg.common.numa_bind import apply_numa_binding
from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.strategy_support.strategy_runtime import RemoteStrategy, WorkerEngine

# 触发各 _remote.py 模块的 register() 副作用
from strategies.remote.registry import (
    REMOTE_STRATEGY_REGISTRY,
    RemoteStrategyFactory,
    observe_startup_pool,
)

# 发行 launcher 只拉起子进程，IPC 握手超时从连接开始计算。
# 启动补读共用一个窗口，上限取 provider 主链的一次轮询间隔。
_STARTUP_POOL_WAIT_SEC = 10.0
_STARTUP_POOL_POLL_SEC = 1.0


def _load_strategies() -> list[RemoteStrategy]:
    """根据 ``MT_WORKER_STRATEGIES`` 环境变量从 registry 实例化策略."""
    raw = env_str("MT_WORKER_STRATEGIES", "").strip()
    if not raw:
        return []
    names = [n.strip() for n in raw.split(",") if n.strip()]
    # F-2 修复 (2026-08-09): 同名策略重复配置 → fail-fast。同名单次实例若被
    # 实例化多份, WorkerEngine 会为同一 bar/instrument 挂多份路由, 同一策略逻辑
    # 被重复执行(重复下单/重复建仓), 属配置错误。与项目 fail-closed 原则一致,
    # 直接报错而非静默执行。
    seen: set[str] = set()
    for name in names:
        if name in seen:
            raise RuntimeError(
                f"MT_WORKER_STRATEGIES 中策略 {name!r} 重复出现；"
                f"策略同名单次只能实例化一次(去重后: {', '.join(dict.fromkeys(names))})"
            )
        seen.add(name)
    startup_day = now_cn().date()
    instances: dict[str, RemoteStrategy] = {}
    pending: dict[str, RemoteStrategyFactory] = {}

    def build(name: str, factory: RemoteStrategyFactory, as_of: datetime) -> bool:
        with observe_startup_pool(as_of) as pool_read:
            instance = factory(env_str)  # type: ignore[arg-type]
        if instance is None:
            if pool_read.missing and as_of.date() == startup_day:
                return False
            logger.info("[%s] 当前配置或池状态不允许构造，跳过", name)
        elif not isinstance(instance, RemoteStrategy):
            raise TypeError(
                f"策略 {name!r} 的 factory 返回 {type(instance).__name__}，应为 RemoteStrategy 子类"
            )
        else:
            instances[name] = instance
        return True

    for name in names:
        factory = REMOTE_STRATEGY_REGISTRY.get(name)
        if factory is None:
            available = ", ".join(sorted(REMOTE_STRATEGY_REGISTRY.keys()))
            raise RuntimeError(f"未知 remote strategy: {name!r}；已注册：{available}")
        if not build(name, factory, now_cn()):
            pending[name] = factory

    # 只在 WorkerEngine 构造前补读。订单恢复键由最终组装的策略和账户集合决定。
    cutoff = now_cn() + timedelta(seconds=_STARTUP_POOL_WAIT_SEC)
    deadline = clock.monotonic_sec() + _STARTUP_POOL_WAIT_SEC
    while pending and now_cn().date() == startup_day:
        remaining = deadline - clock.monotonic_sec()
        if remaining > 0:
            sleep(min(_STARTUP_POOL_POLL_SEC, remaining))
        # 末轮也检查一次。宿主晚唤醒时仍按原截止取证，不能接入超窗发布。
        as_of = min(now_cn(), cutoff)
        final_probe = clock.monotonic_sec() >= deadline
        for name, factory in tuple(pending.items()):
            if now_cn().date() != startup_day or as_of.date() != startup_day:
                break
            if build(name, factory, as_of):
                del pending[name]
        if final_probe:
            break
    if pending:
        logger.warning("启动补读结束，细分池仍缺失或已跨日，跳过策略 %s", ", ".join(pending))
    return [instances[name] for name in names if name in instances]


def _resolve_pid_file() -> Path:
    explicit = env_str("MT_WORKER_PID_FILE", "").strip()
    if explicit:
        return Path(explicit)
    if sys.platform.startswith("linux"):
        xdg = env_str("XDG_RUNTIME_DIR")
        if xdg:
            return Path(xdg) / "hx_strategy_worker.pid"
        try:
            uid = os.getuid()
        except AttributeError:
            uid = 0
        fallback = Path(f"/run/user/{uid}")
        if fallback.is_dir():
            return fallback / "hx_strategy_worker.pid"
    import tempfile

    return Path(tempfile.gettempdir()) / "hx_strategy_worker.pid"


def _write_pid(path: Path) -> None:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"{os.getpid()}\n", encoding="utf-8")
    except OSError as e:
        logger.warning("写 PID 文件 %s 失败: %s", path, e)


def _remove_pid(path: Path) -> None:
    try:
        path.unlink()
    except FileNotFoundError:
        logger.debug("PID 文件不存在，按已清理继续: %r", path, exc_info=True)
        pass
    except OSError as e:
        logger.debug("删除 PID 文件 %s 失败: %s", path, e)


async def _run(strategies: list[RemoteStrategy], socket_path: str) -> None:
    client = StrategyIPCClient(socket_path)
    from my_trader_pkg.engine.engine_snapshot import get_engine_snapshot

    engine = WorkerEngine(client, strategies, recovery_store=get_engine_snapshot())

    from my_trader_pkg.adapters.common.metric_helper import set_worker_strategies_active

    set_worker_strategies_active(len(strategies))

    stop_event = asyncio.Event()

    def _on_signal(*_args: Any) -> None:
        logger.info("收到停机信号，准备关停 Strategy Worker")
        stop_event.set()

    if sys.platform != "win32":
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(NotImplementedError, RuntimeError):
                loop.add_signal_handler(sig, _on_signal)

    run_task = asyncio.create_task(engine.run())
    # 审计修复(GLM5.2 BUG-002): engine.run() 启动期立即抛异常(配置错误 /
    # IPC 连接失败 / 策略装配异常)时,run_task 进入异常完成态,但主流程仍
    # 阻塞在 `await stop_event.wait()` —— stop_event 只由信号 handler set,
    # 故进程挂死、不响应 SIGTERM,需外部 SIGKILL。用 done 回调把 run_task 的
    # 任何终止(正常返回 / 异常)转成 stop_event.set(),保证 finally 清理路径
    # 可达;异常会在 finally 的 wait_for(run_task) 处重新抛出 → 进程 fail-fast 退出。
    run_task.add_done_callback(lambda _t: stop_event.set())
    try:
        await stop_event.wait()
    except asyncio.CancelledError:
        logger.debug("Strategy Worker 主循环被取消, 按正常关停继续", exc_info=True)
        pass
    finally:
        logger.info("Strategy Worker 关停中…")
        try:
            await engine.shutdown()
        except Exception as e:
            logger.warning("engine.shutdown 异常: %s", e)
        try:
            await asyncio.wait_for(run_task, timeout=5.0)
        except (TimeoutError, asyncio.CancelledError):
            run_task.cancel()


def main() -> None:
    # 与 run_hft_engine.main 对齐：先注入 .env / .env.<channel>，再做 license。
    # 否则用户把 MT_LICENSE_* / MT_WORKER_STRATEGIES 只写在 .env 时，
    # Worker 会静默读不到（HFT 已接线，Worker 是唯一漏网入口）。
    from my_trader_pkg.engine.engine_config import load_env_file

    load_env_file()
    # AUD-E2507: 日志初始化移入 main (load_env_file 后), import 期零日志副作用。
    _init_logging()
    # J3C-02: 启动期扫描已迁移的 HX_* 旧键（只列键名、不读值、零行为变化）。
    warn_legacy_hx_env_keys()
    from my_trader_pkg.common.dependency_health import emit_startup_dependency_health

    emit_startup_dependency_health("strategy_worker")

    # ── Edition / License 装载 (装配期 fail-closed, 架构 §6) ────────────
    # Strategy Worker 服务全部三个 edition; 不直接挂 NT data/exec client,
    # 因此 require_channels=False — 只做 license 校验, 不加载 adapter factories.
    from my_trader_pkg.engine.edition_bootstrap import bootstrap_edition

    bootstrap_edition(
        require_channels=False,
        process_name="strategy_worker",
    )

    init_cpu_executor()
    apply_numa_binding()
    init_sentry("hx-strategy-worker")

    metrics_server.start()

    raw_names = env_str("MT_WORKER_STRATEGIES", "").strip()
    if not raw_names:
        available = ", ".join(sorted(REMOTE_STRATEGY_REGISTRY.keys()))
        logger.error(
            "未设置 MT_WORKER_STRATEGIES（可选：%s）；Strategy Worker 不启动",
            available,
        )
        sys.exit(1)

    socket_path = env_str("MT_IPC_STRATEGY_SOCKET", "").strip() or default_strategy_socket_path()

    try:
        strategies = _load_strategies()
    except (RuntimeError, TypeError) as e:
        logger.error("加载策略失败: %s", e)
        sys.exit(1)

    if not strategies:
        logger.error(
            "MT_WORKER_STRATEGIES=%s 但所有 factory 返回 None（环境变量未配置）",
            raw_names,
        )
        sys.exit(1)

    logger.info(
        "Strategy Worker 启动 | strategies=%s socket=%s",
        [s.name for s in strategies],
        socket_path,
    )

    pid_file = _resolve_pid_file()
    _write_pid(pid_file)
    try:
        asyncio.run(_run(strategies, socket_path))
    finally:
        _remove_pid(pid_file)
        shutdown_cpu_executor()
        metrics_server.stop()


if __name__ == "__main__":

    main()
