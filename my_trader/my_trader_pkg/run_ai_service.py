"""AI Service 进程主入口 (Phase 1 S1.0, 2026-05-14; DSH 迁移缩身 2026-08-17).

定位
----
"AI 域"的独立进程入口, 与 ``run_hft_engine.py`` (HFT 域) / ``run_strategy_worker.py``
(中低频域) 并列。

DSH 迁移后职责收敛 (2026-08-17)
------------------------------
自研 Agent Runtime / LLM Gateway / 多智能体编排 / RLHF / 多模态已随 DSH 迁移
退役 (LLM 能力移交 dsh, 工具面经 ``ai_tools.mcp_server`` 供研究侧 dsh 消费),
本进程收敛为 **ML 推理服务**:

1. InferenceGateway (LightGBM champion 推理) + ShadowRunner (影子对照) +
   CF predictor (反事实) 装配
2. ``AIIPCClient`` 连接 HFT Engine, 心跳健康检查 (Web /api/health 的 ai 段观测)
3. 可选启动期知识库 ingest (``MT_KNOWLEDGE_INGEST_ON_START=1``)
4. Prometheus 指标 (MT_AI_METRICS_PORT, 默认 9203)
5. SIGINT / SIGTERM 优雅停机

红线对应 (AI_NATIVE_PLATFORM_ARCHITECTURE.md 红线 R1/R2)
========================================================
- **R1 HFT 延迟**: 本文件 **绝不 import** ``nautilus_trader`` / ``bridge_actor`` /
  ``run_hft_engine`` / 任何 HFT 域内部模块. CI 守卫 (S1.8) 会 fail-fast 验证.
- **R2 进程隔离**: AI Service 进程独立, 崩溃不影响 HFT/Worker. 通过 ``MT_AI_SOCKET``
  IPC 唯一通道与 HFT Engine 通信.
- AI 进程**不能**拉起或重启 HFT 进程 (人工 本机进程 才行).

环境变量
--------
- ``MT_AI_SOCKET``            连接 HFT Engine 的 AI socket 路径
                              (默认 ``$XDG_RUNTIME_DIR/hx_ai.sock``, Windows TCP 19881)
- ``MT_AI_PORT``              Windows TCP 端口 (默认 19881)
- ``MT_AI_NUMA_NODE``         AI 进程的 NUMA node 绑定 (与 HFT 不同 node)
- ``MT_AI_CPU_SET``           AI 进程的 CPU 集合 (例 "8-15", 应**排除** HFT 占用核)
- ``MT_AI_CALLER_ROLE``       AI 端默认 RBAC 角色 (默认 "ai", 与 InvocationSource 一致)
- ``MT_AI_HEALTHCHECK_SEC``   心跳间隔秒 (默认 30)
- ``MT_AI_METRICS_PORT``      Prometheus exporter 端口 (默认 9203, 0 禁用)
- ``MT_WEB_LOG_LEVEL``            日志级别 (默认 INFO)

启动示例
--------
::

    # Linux, 把 AI 跑在与 HFT 不同的 NUMA node
    MT_AI_SOCKET=/run/user/1000/hx_ai.sock \\
    MT_AI_NUMA_NODE=1 \\
    MT_AI_CPU_SET=8-15 \\
    .venv/bin/python my_trader_pkg/run_ai_service.py

    # Windows
    set MT_AI_PORT=19881
    .venv\\Scripts\\python.exe my_trader_pkg\\run_ai_service.py

部署
----
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import os
import signal
import sys
from pathlib import Path
from typing import Any

# ── 路径注入 ──────────────────────────────────────────────────
_CUR = Path(__file__).resolve().parent
_ROOT = _CUR.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))


def _resolve_pid_file() -> Path:
    """返回 AI Service 进程 PID 文件路径，供发行看门狗判活。"""
    from my_trader_pkg.env_utils import env_str

    explicit = env_str("MT_AI_PID_FILE", "").strip()
    if explicit:
        return Path(explicit)
    if sys.platform.startswith("linux"):
        xdg = env_str("XDG_RUNTIME_DIR", "").strip()
        if xdg:
            return Path(xdg) / "hx_ai_service.pid"
    import tempfile

    return Path(tempfile.gettempdir()) / "hx_ai_service.pid"


def _write_pid(path: Path) -> None:
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"{os.getpid()}\n", encoding="utf-8")
    except OSError:
        logger.debug("AI Service PID 文件写入失败: %s", path, exc_info=True)


def _remove_pid(path: Path) -> None:
    try:
        path.unlink()
    except FileNotFoundError:
        logger.debug("ai_service: PID 文件不存在, 无需删除: %r", path, exc_info=True)
    except OSError:
        logger.debug("AI Service PID 文件删除失败: %s", path, exc_info=True)


# 启动早期加载 .env (与 web_launcher / engine_config 对齐; setdefault 语义,
# 不覆盖已存在的 OS 环境变量).
try:
    from my_trader_pkg.env_utils import load_dotenv

    load_dotenv(_ROOT / ".env", _CUR / ".env")
except Exception:
    logging.getLogger(__name__).debug("ai_service: .env 加载失败, 用默认环境", exc_info=True)

# L8 收敛 (NT_REUSE_REDUNDANCY_AUDIT): 心跳退避改用 common.retry.RetryPolicy 权威源.
from my_trader_pkg.common.retry import RetryPolicy as _CommonRetryPolicy

# Windows GBK 终端无法打印中文日志 → 强制 stdout/stderr UTF-8
try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[union-attr]
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[union-attr]
except (AttributeError, OSError):
    logging.getLogger(__name__).debug("ai_service: 标准输出改 UTF-8 失败, 忽略", exc_info=True)

# Linux 启用 uvloop (与 HFT/Worker 一致)
if sys.platform.startswith("linux"):
    try:
        import uvloop

        asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())
    except ImportError:
        logging.getLogger(__name__).debug("ai_service: uvloop 不可用, 用默认循环", exc_info=True)


# 基础日志配置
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

    # 异步日志 (与 HFT/Worker 一致)
    try:
        from my_trader_pkg.common.logging_setup import setup_logging as _setup_async_logging

        _setup_async_logging()
    except Exception:
        logger.debug("ai_service: 异步日志初始化失败, 退回同步日志", exc_info=True)


logger = logging.getLogger("hx.ai.service")

# healthcheck 连续 ping 失败多少次后主动断开连接触发重连 (半开 TCP 兜底).
# 单次失败可能是瞬时抖动 (对端忙碌/GC), 连续 2 次 (间隔 healthcheck_seconds)
# 才判定连接僵死, 避免误杀健康连接.
_PING_FAIL_CLOSE_THRESHOLD = 2


def _ai_ipc_metric_inc(counter_attr: str, *labels: str) -> None:
    """安全 inc hx_ai_ipc_* Counter (metrics_server 未启动/导入失败时静默跳过)."""
    try:
        import my_trader_pkg.common.metrics_server as metrics_server

        counter = getattr(metrics_server.registry, counter_attr, None)
        if counter is not None:
            counter.inc(*labels)
    except Exception:
        logger.debug("ai_service: IPC 指标 inc 失败, 跳过计数: %r", counter_attr, exc_info=True)


def _ai_ipc_connected_set(connected: bool) -> None:
    """安全 set hx_ai_ipc_connected Gauge (同上容错)."""
    try:
        import my_trader_pkg.common.metrics_server as metrics_server

        metrics_server.registry.hx_ai_ipc_connected.set(1.0 if connected else 0.0)
    except Exception:
        logger.debug("ai_service: IPC 指标 gauge 设置失败, 跳过: %r", connected, exc_info=True)


def _ai_production_env() -> bool:
    """是否视为生产环境 (与 IPC HMAC 生产判定同源)."""
    try:
        from my_trader_pkg.env_utils import env_str
        from my_trader_pkg.ipc.constants import PRODUCTION_ENV_NAMES
    except Exception:
        return False
    name = env_str("MT_ENV", "").strip() or env_str("ENV_NAME", "").strip()
    try:
        from my_trader_pkg.configs import get_config

        name = (get_config().get_str("env.name", name) or name).strip()
    except Exception:
        logger.debug("ai_service: 配置读取失败, 用环境变量判定: %r", name, exc_info=True)
    return name.lower() in PRODUCTION_ENV_NAMES


# ──────────────────────────────────────────────────────────────────
# R1 守卫: 强校验本进程**不**意外引入 HFT 域模块
# ──────────────────────────────────────────────────────────────────

# 这些模块如果被 import 进 AI Service 进程, 说明依赖图泄漏, 视为 R1 红线违规.
# CI 静态检查 (S1.8) 会扫描本文件依赖树确保不出现下列符号; 运行时本守卫做最后兜底.
# D-008 (2026-08-16): 清单唯一权威源 = check_ai_isolation.FORBIDDEN_HFT_MODULES
# (静态守卫与运行时兜底共用同一对象, 杜绝双份字面量手工维护漂移).
from my_trader_pkg.common.check_ai_isolation import FORBIDDEN_HFT_MODULES as _FORBIDDEN_HFT_MODULES


def _enforce_r1_isolation() -> None:
    """启动期校验: 本进程不应已 import 任何 HFT 域核心模块.

    若发现, 立即 raise RuntimeError. CI 守卫会先于线上发现这种泄漏.
    """
    leaked = [m for m in _FORBIDDEN_HFT_MODULES if m in sys.modules]
    if leaked:
        msg = (
            f"R1 红线违规: AI Service 进程意外加载了 HFT 域模块 {leaked}; "
            "请检查 import 树; CI 应已拦截, 这是兜底."
        )
        # 不只是 log, 直接 exit, 让 本机进程 看到失败
        logger.critical(msg)
        raise RuntimeError(msg)


# ──────────────────────────────────────────────────────────────────
# AI Service 主体 (DSH 迁移后 = ML 推理服务)
# ──────────────────────────────────────────────────────────────────


class AIService:
    """AI Service 进程主体.

    DSH 迁移 (2026-08-17) 后收敛为 ML 推理服务: InferenceGateway (champion
    推理) + ShadowRunner (影子对照) + CF predictor (反事实) 装配, HFT IPC
    心跳通道, 可选知识库 ingest, Prometheus 指标.
    """

    def __init__(
        self,
        *,
        ipc_socket_path: str | None = None,
        caller_role: str = "ai",
        healthcheck_seconds: float = 30.0,
    ) -> None:
        self._ipc_socket_path = ipc_socket_path
        self._caller_role = caller_role
        self._healthcheck_seconds = healthcheck_seconds

        self._stop = asyncio.Event()
        self._ipc_client: Any | None = None  # AIIPCClient, 延迟导入
        self._healthcheck_task: asyncio.Task | None = None
        self._shadow_runner: Any | None = None  # 进程级 ShadowRunner (持续写 shadow jsonl)
        self._last_health_summary: dict[str, Any] = {}
        # ── IPC 健康计数 (建议3 可观测性, 2026-08-08) ──────────────────
        # healthcheck loop 更新; 经 metrics 镜像. 纯内存 int, 单 event loop 读写, 无需锁.
        self._ipc_ping_failures_total = 0  # 心跳 ping 失败累计
        self._ipc_halfopen_close_total = 0  # 连续失败主动断开 (半开熔断动作) 累计
        self._ipc_reconnect_success_total = 0  # 重连成功累计
        self._ipc_reconnect_error_total = 0  # 重连失败累计

    async def start(self) -> None:
        """启动 AI Service.

        步骤:
        1. R1 隔离自检
        2. InferenceGateway (champion) + ShadowRunner + CF predictor 装配
        3. 可选启动期知识库 ingest (fire-and-forget)
        4. 建立 IPC 连接到 HFT Engine (允许失败, 离线模式继续运行)
        5. metrics + 健康检查后台 task
        """
        _enforce_r1_isolation()

        # ── InferenceGateway + ModelRegistry + champion 加载 (2026-07-13) ──
        # 必须在 ShadowRunner / CF predictor 之前, 否则两者锁死空壳 gateway.
        self._bootstrap_inference_gateway()

        # 可选启动期拉知识 (默认关; 日常靠 hx-knowledge-ingest.timer);
        # D-011: 线程化执行, 不阻塞事件循环 (embedding 秒级~分钟级);
        # F-002 (2026-08-16): fire-and-forget, 不阻塞启动装配.
        self._schedule_startup_knowledge_ingest()

        # ── ShadowRunner 进程级单例 (持续写 shadow_predictions.jsonl) ──
        # predict_with_shadow 优先复用本单例 (线程池 + 持久化 journal);
        # 失败不阻断启动 (影子观测非资金硬路径).
        self._bootstrap_shadow_runner()

        # ── CF predictor (lgbm_champion) ──────────────────────────
        self._bootstrap_cf_predictor()

        # ── IPC 连接 ────────────────────────────────────────────
        from my_trader_pkg.ipc.ai_bridge import AIIPCClient, default_ai_socket_path

        socket_path = self._ipc_socket_path or default_ai_socket_path()
        client = AIIPCClient(
            socket_path=socket_path,
            caller_role=self._caller_role,
            source="ai",
        )
        try:
            await client.connect(timeout=10.0)
            logger.info("AI Service: 已连接 HFT Engine via %s", socket_path)
        except Exception as e:
            from my_trader_pkg.env_utils import env_bool, env_truthy_strict_one

            # 与 HFT 侧 MT_AI_IPC_REQUIRED 对称: 生产/实盘要求写路径通道可用
            # 实盘判定严格 "1"（audit/#275 M-03/M-04；drift 审计 CD-4 20260915 收编）
            require_hft = env_bool(
                "MT_AI_REQUIRE_HFT_IPC",
                default=_ai_production_env() or env_truthy_strict_one("MT_LIVE_TRADING_ALLOW"),
            )
            if require_hft:
                logger.critical(
                    "AI Service: 连接 HFT Engine 失败且 MT_AI_REQUIRE_HFT_IPC/实盘门控要求通道可用: %s",
                    e,
                )
                raise RuntimeError(f"AI Service 无法连接 HFT Engine ({socket_path}): {e}") from e
            logger.warning(
                "AI Service: 连接 HFT Engine 失败 (%s); 离线模式继续运行, 后台将重连",
                e,
            )
        self._ipc_client = client
        # 初始连接状态进 metrics (后续由 healthcheck loop 维护)
        _ai_ipc_connected_set(bool(getattr(client, "is_connected", False)))

        # ── metrics /healthz (MT_AI_METRICS_PORT, 默认 9203; 0 禁用) ──
        self._bootstrap_metrics_server()

        # ── 健康检查后台 ────────────────────────────────────────
        self._healthcheck_task = asyncio.create_task(
            self._healthcheck_loop(),
            name="ai_service_healthcheck",
        )

        logger.info(
            "AI Service: 启动完成 (socket=%s, role=%s, healthcheck=%.0fs)",
            socket_path,
            self._caller_role,
            self._healthcheck_seconds,
        )
        self._log_startup_health_summary()
        self._publish_metrics_readiness()

    def _bootstrap_metrics_server(self) -> None:
        """启动 AI 进程独立 metrics HTTP (/metrics + /healthz)."""
        from my_trader_pkg.env_utils import env_int

        port = env_int("MT_AI_METRICS_PORT", 9203)
        if port <= 0:
            logger.info("AI Service: MT_AI_METRICS_PORT<=0, 跳过 metrics")
            return

        # metrics_server 读 MT_METRICS_PORT; AI 默认 9203 避免与 HFT 9100 冲突
        os.environ.setdefault("MT_METRICS_PORT", str(port))
        if env_int("MT_METRICS_PORT", port) != port:
            os.environ["MT_METRICS_PORT"] = str(port)
        try:
            import my_trader_pkg.common.metrics_server as metrics_server

            ok = metrics_server.start()
            logger.info(
                "AI Service: metrics_server start=%s port=%s",
                ok,
                os.environ.get("MT_METRICS_PORT"),
            )
        except Exception:
            logger.exception("AI Service: metrics_server 启动失败 (non-fatal)")

    def _log_startup_health_summary(self) -> None:
        """聚合启动健康摘要: ML 推理域 (gateway / shadow / cf) 是否退化."""
        summary: dict[str, Any] = {
            "ipc_client": self._ipc_client is not None,
            "shadow_runner": self._shadow_runner is not None,
        }
        # InferenceGateway
        try:
            from my_trader_pkg.ml.inference_gateway import get_default_gateway

            gw = get_default_gateway()
            models = [str(m.get("version_id", "")) for m in gw.list_registered()]
            summary["inference_loaded_models"] = models
            summary["inference_degraded"] = not models
        except Exception as e:
            summary["inference_error"] = str(e)
            summary["inference_degraded"] = True
        # Shadow
        if self._shadow_runner is not None:
            try:
                enabled, src = self._shadow_runner.enabled_source
                summary["shadow_enabled"] = enabled
                summary["shadow_source"] = src
            except Exception:
                summary["shadow_enabled"] = "unknown"
        else:
            summary["shadow_degraded"] = True

        degraded = []
        if summary.get("inference_degraded"):
            degraded.append("inference_no_champion")
        if summary.get("shadow_degraded"):
            degraded.append("no_shadow_runner")
        summary["degraded"] = degraded
        summary["healthy"] = len(degraded) == 0
        level = logger.info if summary["healthy"] else logger.warning
        level("AI Service: 启动健康摘要 %s", summary)
        self._last_health_summary = summary

    def _publish_metrics_readiness(self) -> None:
        """把启动健康摘要写入 metrics ``engine_ready`` / 模块级 AI 摘要.

        ``/readyz`` 读 ``engine_ready``; ``/healthz`` 可附带 ``degraded`` 列表,
        避免探活假绿但读不到启动期已发现的退化项.
        """
        summary = getattr(self, "_last_health_summary", None) or {}
        healthy = bool(summary.get("healthy", False))
        try:
            import my_trader_pkg.common.metrics_server as metrics_server

            metrics_server.registry.engine_ready.set(1.0 if healthy else 0.0)
            metrics_server.set_ai_health_summary(summary)
        except Exception:
            logger.debug("AI Service: 发布 metrics readiness 失败", exc_info=True)

    async def stop(self) -> None:
        """优雅停机."""
        self._stop.set()
        if self._healthcheck_task is not None and not self._healthcheck_task.done():
            self._healthcheck_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._healthcheck_task
            self._healthcheck_task = None
        if self._ipc_client is not None:
            try:
                await self._ipc_client.close()
            except Exception:
                logger.exception("AI Service: 关闭 IPC client 异常")
            self._ipc_client = None
        if self._shadow_runner is not None:
            try:
                from my_trader_pkg.shadow.runner import reset_default_runner

                reset_default_runner(shutdown=True)
            except Exception:
                logger.exception("AI Service: 关闭 ShadowRunner 异常")
            self._shadow_runner = None
        try:
            from my_trader_pkg.ml.inference_gateway import reset_default_gateway

            reset_default_gateway(shutdown=True)
        except Exception:
            logger.exception("AI Service: 重置 InferenceGateway 单例异常")
        try:
            from my_trader_pkg.ai_tools.tools.research import close_registry

            close_registry()
        except Exception:
            logger.exception("AI Service: 关闭研究工具 ModelRegistry 单例异常")
        logger.info("AI Service: 已停止")

    async def run_forever(self) -> None:
        """阻塞直到 stop() 被调用 (信号或异常)."""
        await self._stop.wait()

    def _bootstrap_inference_gateway(self) -> None:
        """启动期绑定 ModelRegistry + 加载 champion artifact (2026-07-13)."""
        from my_trader_pkg.env_utils import env_bool, env_str

        if not env_bool("MT_INFERENCE_GATEWAY_ENABLED", default=True):
            logger.info("AI Service: MT_INFERENCE_GATEWAY_ENABLED=0, 跳过 InferenceGateway 装配")
            return
        try:
            from my_trader_pkg.ml.inference_gateway import (
                InferenceGateway,
                load_lgbm_booster_artifact,
                set_default_gateway,
            )
            from my_trader_pkg.research.model_registry import ModelRegistry

            db = env_str("MT_MODEL_REGISTRY_DB", "data/model_registry.db").strip()
            ids_raw = env_str("MT_INFERENCE_CHAMPION_MODEL_IDS", "").strip()
            if not ids_raw:
                ids_raw = env_str("MT_CF_CHAMPION_MODEL_ID", "alpha158_lgbm").strip()
            model_ids = [x.strip() for x in ids_raw.split(",") if x.strip()]

            reg = ModelRegistry(db)
            # 服务现行部署合同固定 production，与网关缓存环境一致。
            gw = InferenceGateway(
                model_registry=reg,
                owns_model_registry=True,
                environment="production",
            )
            loaded: list[str] = []
            for mid in model_ids:
                champ = reg.get_champion_version(mid, environment=gw.environment)
                if champ is None:
                    logger.warning(
                        "AI Service: model_id=%s 无 champion deployment "
                        "(python -m research.champion deploy-latest --model-id %s --confirm)",
                        mid,
                        mid,
                    )
                    continue
                vid = champ.get("id") or ""
                path = champ.get("model_artifact_path") or ""
                if not vid or not path:
                    logger.warning(
                        "AI Service: champion %s 缺 id/artifact_path, 跳过加载",
                        mid,
                    )
                    continue
                try:
                    gw.load_from_registry(
                        vid,
                        artifact_loader=load_lgbm_booster_artifact,
                        replace=True,
                    )
                    loaded.append(f"{mid}:{vid}")
                except Exception:
                    logger.exception(
                        "AI Service: 加载 champion artifact 失败 model=%s version=%s",
                        mid,
                        vid,
                    )
            set_default_gateway(gw)
            logger.info(
                "AI Service: InferenceGateway 已装配 registry=%s environment=%s loaded=%s",
                db,
                gw.environment,
                loaded or "(无 champion)",
            )
        except Exception:
            if "gw" in locals():
                try:
                    gw.close()
                except Exception:
                    logger.exception("AI Service: InferenceGateway 装配失败后的资源释放异常")
            elif "reg" in locals():
                try:
                    reg.close()
                except Exception:
                    logger.exception("AI Service: ModelRegistry 装配失败后的资源释放异常")
            logger.exception("AI Service: InferenceGateway 装配失败 (non-fatal)")

    def _bootstrap_cf_predictor(self) -> None:
        """注册 lgbm_champion 到 CFSimulator (对齐 web_monitor lifespan)."""
        from my_trader_pkg.env_utils import env_bool, env_str

        if not env_bool("MT_CF_ENABLED", default=True):
            logger.info("AI Service: MT_CF_ENABLED=0, 跳过 CF predictor 注册")
            return
        try:
            from my_trader_pkg.counterfactual import get_default_simulator
            from my_trader_pkg.counterfactual.predictors import build_lgbm_champion_predictor

            cf_model_id = env_str("MT_CF_CHAMPION_MODEL_ID", "alpha158_lgbm").strip()
            get_default_simulator().register_predictor(
                "lgbm_champion",
                build_lgbm_champion_predictor(model_id=cf_model_id),
            )
            logger.info(
                "AI Service: CF predictor 已注册 lgbm_champion (model_id=%s)",
                cf_model_id,
            )
        except Exception:
            logger.exception("AI Service: CF predictor 注册失败 (non-fatal)")

    def _bootstrap_shadow_runner(self) -> None:
        """启动期装配进程级 ShadowRunner (持续写影子对照日志, 2026-07-13).

        语义
        ----
        - 绑定 ``get_default_gateway()`` + 持久化 ``ShadowJournal``
          (``logs/shadow_predictions.jsonl``).
        - 经 ``set_default_runner`` 注入, 供 ``predict_with_shadow`` 复用.
        - ``MT_SHADOW_ENABLED=0`` 时仍装配 (enabled 由 runner 运行时判定,
          关了只跳过影子路径, journal/线程池仍可热开).
        - 任何失败只 log 不抛 (影子观测非资金硬路径).
        """
        try:
            from my_trader_pkg.ml.inference_gateway import get_default_gateway
            from my_trader_pkg.shadow.journal import ShadowJournal
            from my_trader_pkg.shadow.runner import ShadowRunner, set_default_runner

            gateway = get_default_gateway()
            runner = ShadowRunner(
                gateway=gateway,
                journal=ShadowJournal(persistent=True),
            )
            set_default_runner(runner)
            self._shadow_runner = runner
            enabled, src = runner.enabled_source
            logger.info(
                "AI Service: ShadowRunner 已装配 (enabled=%s source=%s journal=persistent)",
                enabled,
                src,
            )
        except Exception:
            logger.exception("AI Service: ShadowRunner 装配失败 (non-fatal)")

    def _schedule_startup_knowledge_ingest(self) -> asyncio.Task[Any]:
        """F-002 (2026-08-16): fire-and-forget 调度启动期 ingest, 不 await.

        慢 ingest (embedding 分钟级) 不再把 start() 装配链 (IPC 连接/健康检查)
        卡到 MT_KNOWLEDGE_INGEST_TIMEOUT_S (默认 900s); Task 持强引用防 GC,
        失败/超时仍由 _startup_knowledge_ingest_async 内 log (不阻断启动).
        """
        task: asyncio.Task[Any] = asyncio.create_task(self._startup_knowledge_ingest_async())
        tasks = getattr(self, "_startup_ingest_tasks", None)
        if tasks is None:
            tasks = set()
            self._startup_ingest_tasks = tasks
        tasks.add(task)
        task.add_done_callback(tasks.discard)
        return task

    async def _startup_knowledge_ingest_async(self) -> None:
        """D-011 (2026-08-16): 启动期 ingest 线程化 + 墙钟超时."""
        from my_trader_pkg.env_utils import env_float

        timeout = env_float("MT_KNOWLEDGE_INGEST_TIMEOUT_S", 900.0)
        try:
            await asyncio.wait_for(
                asyncio.to_thread(self._maybe_startup_knowledge_ingest),
                timeout=timeout,
            )
        except TimeoutError:
            logger.warning(
                "AI Service: 启动期 knowledge ingest 超 %.0fs, 不再等待 (后台线程继续)",
                timeout,
            )

    @staticmethod
    def _maybe_startup_knowledge_ingest() -> None:
        """``MT_KNOWLEDGE_INGEST_ON_START=1`` 时同步跑一次 ``knowledge.cli ingest``.

        日常生产仍以 ``hx-knowledge-ingest.timer`` 为准; 本钩子用于冷启动补库.
        失败只 log, 不阻断启动 (知识增强非资金硬路径).
        """
        from my_trader_pkg.env_utils import env_bool, env_str

        if not env_bool("MT_KNOWLEDGE_INGEST_ON_START", default=False):
            return
        try:
            from my_trader_pkg.knowledge.cli import main as knowledge_main

            argv = ["ingest", "--since", "yesterday"]
            # 2026-08-18 24h 审计发现⑦: 探测须含 MT_QDRANT_PATH —— 仅配本地嵌入
            # 库路径(研究侧单机形态)时漏判会落 --backend memory, 摄入写内存库
            # 进程退出即丢, 而检索侧(rag.py)读本地库, 摄入与检索指向两个库。
            backend = env_str("MT_RAG_BACKEND", "").strip() or (
                "qdrant"
                if (
                    env_str("MT_QDRANT_URL", "").strip()
                    or env_str("MT_QDRANT_HOST", "").strip()
                    or env_str("MT_QDRANT_PATH", "").strip()
                )
                else "memory"
            )
            # 生产知识检索必须可跨重启复读。缺少显式 Qdrant profile 时，
            # 启动期 ingest 不得把文档写进进程内 memory 后以成功结束。
            if _ai_production_env() and backend != "qdrant":
                logger.error(
                    "AI Service: 生产 RAG 未绑定持久后端，阻止启动期 ingest (backend=%s)",
                    backend,
                )
                return
            argv.extend(["--backend", backend])
            if env_bool("MT_KNOWLEDGE_LIVE", default=True):
                argv.append("--live")
            rc = knowledge_main(argv)
            logger.info("AI Service: 启动期 knowledge ingest 结束 rc=%s backend=%s", rc, backend)
        except Exception:
            logger.exception("AI Service: 启动期 knowledge ingest 失败 (non-fatal)")

    # ── 内部 ────────────────────────────────────────────────────

    async def _healthcheck_loop(self) -> None:
        """每隔 ``healthcheck_seconds`` 调用 IPC ping, 断线则尝试重连.

        失败重试策略: 指数退避 (1s, 2s, 4s, 8s, 最多 30s), 永不放弃.
        L8 收敛 (NT_REUSE_REDUNDANCY_AUDIT): 退避时延统一由
        ``common.retry.RetryPolicy.delay_for_attempt`` 计算 (jitter=False
        保持确定性序列), 替代自写 ``min(backoff*2, max)``.
        """
        retry_policy = _CommonRetryPolicy(
            base_delay=1.0, backoff_factor=2.0, max_delay=30.0, jitter=False
        )
        fail_count = 0
        # 连续 ping 失败计数: 半开 TCP 连接 (对端静默消失, 无 RST) 下 read loop
        # 仍阻塞在 read, ``is_connected`` 保持 True, 只告警不重连会永久卡死
        # (Windows 生产走 TCP 模式, 该场景真实可达). 连续失败达阈值主动 close,
        # 下一轮循环走重连分支.
        ping_fail_count = 0
        try:
            while not self._stop.is_set():
                client = self._ipc_client
                if client is None:
                    await asyncio.wait_for(self._stop.wait(), timeout=self._healthcheck_seconds)
                    continue

                if not getattr(client, "is_connected", False):
                    # 尝试重连
                    try:
                        await client.connect(timeout=10.0)
                        logger.info("AI Service: IPC 重连成功")
                        fail_count = 0
                        ping_fail_count = 0
                        self._ipc_reconnect_success_total += 1
                        _ai_ipc_metric_inc("hx_ai_ipc_reconnect_total", "success")
                        _ai_ipc_connected_set(True)
                    except Exception as e:
                        fail_count += 1
                        self._ipc_reconnect_error_total += 1
                        _ai_ipc_metric_inc("hx_ai_ipc_reconnect_total", "error")
                        _ai_ipc_connected_set(False)
                        delay = retry_policy.delay_for_attempt(fail_count)
                        logger.warning(
                            "AI Service: IPC 重连失败 (%s); %.1fs 后重试",
                            e,
                            delay,
                        )
                        with contextlib.suppress(TimeoutError):
                            await asyncio.wait_for(self._stop.wait(), timeout=delay)
                        continue

                # 心跳
                try:
                    result = await client.health_check(timeout=5.0)
                except Exception:
                    logger.exception("AI Service: health_check 异常")
                    result = {"alive": False, "error": "exception"}

                if result.get("alive"):
                    ping_fail_count = 0
                    logger.debug("AI Service: ping ok rtt=%dns", result.get("rtt_ns", 0))
                else:
                    ping_fail_count += 1
                    self._ipc_ping_failures_total += 1
                    _ai_ipc_metric_inc("hx_ai_ipc_ping_failures_total")
                    logger.warning(
                        "AI Service: ping 失败 (%d/%d) %s",
                        ping_fail_count,
                        _PING_FAIL_CLOSE_THRESHOLD,
                        result,
                    )
                    if ping_fail_count >= _PING_FAIL_CLOSE_THRESHOLD:
                        # 半开连接兜底: 主动断开 (is_connected → False),
                        # 下一轮循环进入重连分支.
                        logger.warning("AI Service: ping 连续失败, 主动断开连接触发重连")
                        self._ipc_halfopen_close_total += 1
                        _ai_ipc_metric_inc("hx_ai_ipc_halfopen_close_total")
                        _ai_ipc_connected_set(False)
                        with contextlib.suppress(Exception):
                            await client.close()
                        ping_fail_count = 0

                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._stop.wait(), timeout=self._healthcheck_seconds)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("AI Service: healthcheck loop 异常")


# ──────────────────────────────────────────────────────────────────
# 入口
# ──────────────────────────────────────────────────────────────────


def _setup_signal_handlers(service: AIService, loop: asyncio.AbstractEventLoop) -> None:
    # 审计修复(GLM5.2 BUG-001): 强引用持有停机 task,防 CPython GC 在
    # service.stop() 完成前回收它(asyncio 仅以 WeakSet 持有 task)。此 set
    # 随 _shutdown handler 闭包存活,handler 注册期 = 进程生命周期。
    _shutdown_tasks: set[asyncio.Task] = set()

    def _shutdown(signum: int) -> None:
        sig_name = signal.Signals(signum).name if hasattr(signal, "Signals") else str(signum)
        logger.info("AI Service: 收到 %s, 进入优雅停机", sig_name)
        task = loop.create_task(service.stop())
        _shutdown_tasks.add(task)
        task.add_done_callback(_shutdown_tasks.discard)

    if sys.platform.startswith("win"):
        # Windows 上 signal handler 必须在主线程, 仅支持 SIGINT/SIGBREAK
        signal.signal(signal.SIGINT, lambda s, f: _shutdown(s))
        with contextlib.suppress(AttributeError):
            signal.signal(signal.SIGBREAK, lambda s, f: _shutdown(s))
    else:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, _shutdown, sig)


async def _amain(socket_path: str | None) -> int:
    # ── NUMA 绑定 ───────────────────────────────────────────────
    # 沿用 numa_bind.py 的环境变量约定, 但用 AI 专属变量名避免与 HFT 冲突.
    # 把 MT_AI_NUMA_NODE/CPU_SET 透传到 numa_bind 用的环境变量.
    _apply_ai_numa_binding()

    from my_trader_pkg.env_utils import env_float, env_str

    socket_path = socket_path or env_str("MT_AI_SOCKET", "") or None
    caller_role = env_str("MT_AI_CALLER_ROLE", "ai") or "ai"
    hc_sec = env_float("MT_AI_HEALTHCHECK_SEC", 30.0)

    service = AIService(
        ipc_socket_path=socket_path,
        caller_role=caller_role,
        healthcheck_seconds=hc_sec,
    )
    loop = asyncio.get_running_loop()
    _setup_signal_handlers(service, loop)

    try:
        await service.start()
        await service.run_forever()
    except Exception:
        logger.exception("AI Service: 主循环异常")
        return 2
    finally:
        await service.stop()
    return 0


def _apply_ai_numa_binding() -> None:
    """把 ``MT_AI_*`` NUMA/CPU 变量翻译为 ``numa_bind`` 用的 ``HX_*``, 然后调用.

    隔离原因: HFT Engine 与 AI Service 在同一台机器并存时, 需要各自独立的
    NUMA / CPU 设置, 不能共用 ``MT_NUMA_NODE`` 全局变量.
    """
    from my_trader_pkg.env_utils import env_str

    ai_node = env_str("MT_AI_NUMA_NODE", "")
    ai_cpus = env_str("MT_AI_CPU_SET", "")
    ai_mempolicy = env_str("MT_AI_NUMA_MEMPOLICY", "")

    if ai_node:
        os.environ["MT_NUMA_NODE"] = ai_node
    if ai_cpus:
        os.environ["MT_NUMA_CPU_SET"] = ai_cpus
    if ai_mempolicy:
        os.environ["MT_NUMA_MEMPOLICY"] = ai_mempolicy

    # 即使没有 AI 专属变量, 也允许沿用 MT_NUMA_* 全局变量, numa_bind 会自处理空
    try:
        from my_trader_pkg.common.numa_bind import apply_numa_binding

        apply_numa_binding()
    except Exception:
        logger.exception("AI Service: NUMA 绑定异常 (忽略)")


def main() -> int:
    # AUD-E2507: 日志初始化移入 main, import 期零日志副作用。
    _init_logging()
    # J3C-02: 启动期扫描已迁移的 HX_* 旧键（只列键名、不读值、零行为变化）。
    from my_trader_pkg.env_utils import warn_legacy_hx_env_keys

    warn_legacy_hx_env_keys()
    from my_trader_pkg.common.dependency_health import emit_startup_dependency_health

    emit_startup_dependency_health("ai_service")
    # ── Edition / License 装载 (装配期 fail-closed, 架构 §6) ────────────
    # AI Service 服务全部三个 edition; 不挂 NT factories, require_channels=False.
    # License Gate 会被 ToolRegistry.register() 用作 AI 工具白名单过滤.
    # 必须在 _enforce_r1_isolation 之前调用, 以便 R1 守卫前 license 就绪.
    from my_trader_pkg.engine.edition_bootstrap import bootstrap_edition

    bootstrap_edition(
        require_channels=False,
        process_name="ai_service",
    )
    # DQ-XTA-6 (2026-08-19 用户裁决实施): AI Service 独立进程无通道 provider,
    # 默认 Mock 置不可用 —— 本进程 PA 资金读口 (MCP 直连 read 工具) 不得把
    # 假 100 万当真实余额供给 LLM; 引擎转发路径不受影响。
    from my_trader_pkg.adapters.common.fund_query import ensure_no_fake_default_provider

    ensure_no_fake_default_provider()

    ap = argparse.ArgumentParser(description="AI Service 进程入口 (ML 推理服务)")
    ap.add_argument(
        "--socket",
        default="",
        help="AI IPC socket 路径 (UDS 或 'tcp:HOST:PORT'); 留空读 MT_AI_SOCKET",
    )
    args = ap.parse_args()
    pid_file = _resolve_pid_file()
    _write_pid(pid_file)
    try:
        return asyncio.run(_amain(args.socket or None))
    except KeyboardInterrupt:
        return 130
    finally:
        _remove_pid(pid_file)


if __name__ == "__main__":

    sys.exit(main())
