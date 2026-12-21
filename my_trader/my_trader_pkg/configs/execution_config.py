"""配置管理领域访问器 —— 执行交易配置 (D-06 收敛, 2026-05-07)"""

from __future__ import annotations

from ._accessor import current_config as _get_config

from .commission import DEFAULT_COMMISSION_RATE, DEFAULT_MIN_COMMISSION


class ExecutionConfig:
    """交易执行配置 (类型化便捷访问器)."""

    # ── A-16 收敛 (2026-05-09): 柜台 RPC / 引擎关停 / 持久化超时 ──

    @staticmethod
    def huaxin_query_position_timeout() -> float:
        return _get_config().get_float("huaxin.query_position_timeout", 10.0)

    @staticmethod
    def huaxin_query_account_timeout() -> float:
        return _get_config().get_float("huaxin.query_account_timeout", 10.0)

    @staticmethod
    def huaxin_query_shareholders_timeout() -> float:
        return _get_config().get_float("huaxin.query_shareholders_timeout", 10.0)

    @staticmethod
    def huaxin_submit_order_timeout() -> float:
        return _get_config().get_float("huaxin.submit_order_timeout", 10.0)

    @staticmethod
    def max_concurrent_orders() -> int:
        """P0-F (2026-05-20): 并发订单提交数闸门.

        默认 1 = _submit_order 完全串行执行, 作为仓位 race condition
        (见 P0-B engine_position_guard 原子化)的纵深防御. 低频策略
        建议保持 1; 需要更高吞吐的场景可调高(上限 64).
        env HUAXIN_MAX_CONCURRENT_ORDERS 优先于 config.
        """
        raw = _get_config().get_int("huaxin.max_concurrent_orders", 1)
        try:
            return max(1, min(int(raw), 64))
        except (ValueError, TypeError):
            return 1

    @staticmethod
    def huaxin_cancel_order_timeout() -> float:
        return _get_config().get_float("huaxin.cancel_order_timeout", 10.0)

    @staticmethod
    def huaxin_reconnect_attempt_timeout() -> float:
        return _get_config().get_float("huaxin.reconnect_attempt_timeout", 10.0)

    @staticmethod
    def engine_shutdown_node_timeout() -> float:
        return _get_config().get_float("engine.shutdown_node_timeout", 10.0)

    @staticmethod
    def persistence_sqlite_busy_timeout() -> float:
        """SQLite 忙等待超时 (秒).

        T-05 (2026-09-24, P0 七件套): 默认 10.0 → 60.0。

        事故背景: 引擎冷启动 + 多进程 (watchdog / pool_chain / 引擎自身) 在
        同一 ``persistence.db`` 上并发读写，10s 的 busy_timeout 在多进程争抢
        (尤其 WAL checkpoint) 时不够 —— 每次 ``database is locked`` 都被上层
        当作**持久**错误 fail-fast，而实际只需再等几秒即可拿到锁。60s 给足
        排队余量；仍可用 ``MT_PERSISTENCE_SQLITE_BUSY_TIMEOUT`` 覆盖。
        """
        return _get_config().get_float("persistence.sqlite_busy_timeout", 60.0)

    @staticmethod
    def cached_stale_timeout() -> int:
        return _get_config().get_int("execution.cached_stale_timeout", 300)

    # ── P1-20 回灌 (#642 三方合并遗漏): #636 (DeepSeek-V4-Pro 审计) 新增访问器 ──
    # 与上方 huaxin_* 访问器是并集关系 (#613 删 huaxin_* + #636 加下列方法,
    # #642 只回灌了 huaxin_* 半边)。缺失会致 test_execution_config_all_methods 红,
    # 且条件单 / 撤改单 / 手续费消费者 (待 #613 恢复) 调用时 AttributeError。

    @staticmethod
    def cancel_wait_timeout() -> float:
        return _get_config().get_float("execution.cancel_wait_timeout", 10.0)

    @staticmethod
    def qry_order_timeout() -> float:
        return _get_config().get_float("execution.qry_order_timeout", 30.0)

    @staticmethod
    def metadata_clean_interval() -> int:
        return _get_config().get_int("execution.metadata_clean_interval", 200)

    @staticmethod
    def max_order_ref() -> int:
        return _get_config().get_int("execution.max_order_ref", 2_000_000_000)

    @staticmethod
    def cancel_replace_enabled() -> bool:
        return _get_config().get_bool("execution.cancel_replace.enabled", True)

    @staticmethod
    def cancel_replace_timeout() -> float:
        return _get_config().get_float("execution.cancel_replace.timeout", 15.0)

    @staticmethod
    def auto_resubmit_enabled() -> bool:
        return _get_config().get_bool("execution.auto_resubmit.enabled", True)

    @staticmethod
    def commission_rate() -> float:
        return _get_config().get_float("execution.commission.rate", DEFAULT_COMMISSION_RATE)

    @staticmethod
    def commission_min() -> float:
        return _get_config().get_float("execution.commission.min", DEFAULT_MIN_COMMISSION)

    @staticmethod
    def order_metadata_max() -> int:
        return _get_config().get_int("trader.order_metadata_max", 50000)

    @staticmethod
    def cond_max_retries() -> int:
        return _get_config().get_int("conditional.max_retries", 3)

    @staticmethod
    def cond_retry_delay() -> float:
        return _get_config().get_float("conditional.retry_delay", 1.0)

    @staticmethod
    def cond_clean_interval() -> int:
        return _get_config().get_int("conditional.clean_interval", 60)


execution_config = ExecutionConfig()
