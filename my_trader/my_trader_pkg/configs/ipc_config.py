"""配置管理领域访问器 —— IPC 配置 (D-06 收敛, 2026-05-07)"""

from __future__ import annotations

from ._accessor import current_config as _get_config


class IPCConfig:
    """进程间通信配置 (类型化便捷访问器)."""

    @staticmethod
    def engine_ready_timeout() -> float:
        return _get_config().get_float("ipc.engine_ready_timeout", 15.0)

    @staticmethod
    def worker_ready_timeout() -> float:
        return _get_config().get_float("ipc.worker_ready_timeout", 10.0)

    @staticmethod
    def heartbeat_interval() -> float:
        return _get_config().get_float("ipc.heartbeat_interval", 5.0)

    @staticmethod
    def max_strategies() -> int:
        return _get_config().get_int("ipc.max_strategies", 32)

    @staticmethod
    def events_ring_size() -> int:
        return _get_config().get_int("ipc.events_ring_size", 4096)

    # ── A-16 收敛 (2026-05-09): IPC 帧读写/握手超时统一 ConfigManager 单源 ──

    @staticmethod
    def frame_read_timeout() -> float:
        return _get_config().get_float("ipc.frame_read_timeout", 10.0)

    @staticmethod
    def send_drain_timeout() -> float:
        return _get_config().get_float("ipc.send_drain_timeout", 10.0)

    @staticmethod
    def ws_auth_timeout() -> float:
        return _get_config().get_float("ipc.ws_auth_timeout", 10.0)

    # ── 建议3 收敛 (2026-08-08): 心跳 / ACK / 命令健康 / 重试参数统一经
    #    ConfigManager 单源读取，消除 web_client 直达 get_config().get_float("ipc.*")
    #    的散落调用点。调用方如需 clamp 语义，在访问器返回值上自行 max/min。 ──

    @staticmethod
    def heartbeat_timeout() -> float:
        return _get_config().get_float("ipc.heartbeat_timeout", 15.0)

    @staticmethod
    def ack_interval() -> float:
        return _get_config().get_float("ipc.ack_interval", 1.0)

    @staticmethod
    def ack_keepalive_interval() -> float:
        return _get_config().get_float("ipc.ack_keepalive_interval", 5.0)

    @staticmethod
    def cmd_health_interval() -> float:
        return _get_config().get_float("ipc.cmd_health_interval", 30.0)

    @staticmethod
    def cmd_retry() -> int:
        return _get_config().get_int("ipc.cmd_retry", 3)

    @staticmethod
    def cmd_retry_backoff() -> float:
        return _get_config().get_float("ipc.cmd_retry_backoff", 0.5)

    # ── 建议3 续审收敛 (2026-08-08): Strategy 通道心跳/队列参数统一经
    #    ConfigManager 单源读取，消除 strategy_server / strategy_client 直达
    #    env_float/env_int 的散落调用点 (env 映射与默认值不变, 语义不变)。
    #    访问器在实例构造时解析 (替代原模块级 import 时快照), 配置热重载后
    #    新建的 server/client 即可取到新值。 ──

    @staticmethod
    def strategy_ping_interval() -> float:
        return _get_config().get_float("ipc.strategy_ping_interval", 10.0)

    @staticmethod
    def strategy_idle_timeout() -> float:
        return _get_config().get_float("ipc.strategy_idle_timeout", 45.0)

    @staticmethod
    def strategy_heartbeat_timeout() -> float:
        return _get_config().get_float("ipc.strategy_heartbeat_timeout", 45.0)

    @staticmethod
    def strategy_per_worker_queue() -> int:
        return _get_config().get_int("ipc.strategy_per_worker_queue", 2048)


ipc_config = IPCConfig()
