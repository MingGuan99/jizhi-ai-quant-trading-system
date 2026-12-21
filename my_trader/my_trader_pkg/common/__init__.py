"""my_trader 基础公共层

本目录承载 `adapters/huaxin/` 和 `huaxin/` 双方共同依赖的基础设施组件，
消除二者之间的交叉循环导入。

模块架构（D-06/D-15 收敛, 2026-05-07）
--------------------------------------
- retry:         统一的指数退避重试策略 (RetryPolicy + @retryable)
- errors:        统一异常层次 (HuaxinError 基类)
- audit:         统一审计日志基础设施 (AuditWriter + InMemoryAuditLog)
- serialization: 统一序列化接口 (JsonFormat / MsgPackFormat)
- singleton:     线程安全懒加载单例工厂 (threadsafe_lazy)
- guard_result:  统一风控守卫检查结果 (GuardResult)
- abstract_guard: 风控守卫抽象基类 (AbstractGuard)
- cache:         泛型 TTL 缓存 (TtlCache)
- quote_utils:   行情数据安全转换工具
- constants:     统一业务常量（交易所代码/错误码分类/交易时段）
- bounded_executor: 有界并发执行器

Domain Config Accessors (D-06)
------------------------------
详见 `python/configs/` 目录:
  from configs import market_data_config, risk_config, execution_config
"""

from __future__ import annotations

# AI 原生 Phase 1 S1.0 (2026-05-14): 把 NT UUID4 import 改为 lazy.
# 原因: ``run_ai_service.py`` 通过 ``env_utils → configs → common`` 间接 import
# 此模块, 而顶层 ``from nautilus_trader.core import UUID4`` 会拉入整个 NT
# 框架 (39 个子模块), 违反 R1 红线 (AI Service 进程零 NT 依赖).
# Lazy 化后: ``uuid_hex()`` 真正被调用时才决定走 NT 还是 stdlib, 其他从 ``common``
# 拿 EXCHANGE_* 常量的路径不再触发 NT 加载.
_UUID_FACTORY: type | None = None


def _resolve_uuid_factory() -> type:
    """惰性解析 UUID 工厂; 首次调用后缓存."""
    global _UUID_FACTORY
    if _UUID_FACTORY is not None:
        return _UUID_FACTORY
    try:
        from nautilus_trader.core import UUID4 as _NT_UUID4

        _UUID_FACTORY = _NT_UUID4
    except ImportError:
        import uuid as _stdlib_uuid

        class _Fallback:
            """stdlib uuid fallback. 提供与 NT UUID4 兼容的 .value 属性."""

            __slots__ = ("value",)

            def __init__(self) -> None:
                self.value = str(_stdlib_uuid.uuid4())

        _UUID_FACTORY = _Fallback
    return _UUID_FACTORY


def uuid_hex() -> str:
    """生成无连字符的 32 位十六进制 UUID 字符串.

    nautilus_trader 可用时委托其 Rust UUID4（零 GIL 开销），
    不可用时 fallback 到 stdlib uuid.uuid4().
    """
    return _resolve_uuid_factory()().value.replace("-", "")


from my_trader_pkg.common.constants import (
    EXCHANGE_FULL_TO_SUFFIX,
    EXCHANGE_SUFFIX_TO_FULL,
    EXCHANGE_TO_MARKET_ID,
    MARKET_ID_TO_EXCHANGE,
    MARKET_ID_TO_SUFFIX,
    SUPPORTED_EXCHANGE_CODES,
    extract_product_code,
)

__all__ = [
    "EXCHANGE_FULL_TO_SUFFIX",
    "EXCHANGE_SUFFIX_TO_FULL",
    "EXCHANGE_TO_MARKET_ID",
    "MARKET_ID_TO_EXCHANGE",
    "MARKET_ID_TO_SUFFIX",
    "SUPPORTED_EXCHANGE_CODES",
    "extract_product_code",
    "uuid_hex",
]
