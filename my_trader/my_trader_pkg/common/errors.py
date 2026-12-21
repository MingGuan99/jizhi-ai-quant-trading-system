"""便捷异常重导出模块.

P-05 修复（架构审计）：消除 common → adapters 反向依赖.

异常体系权威源已全部上移到 ``errors.py``：
    - ``MyTraderError`` 基类 + 全部业务异常 + AdapterError/HuaxinError
    - ``HuaxinConnectionError`` / ``HuaxinAuthenticationError`` / ``HuaxinApiError`` / ``HuaxinTimeoutError``
    - 错误码分类常量 + 工具函数

本模块是一个便捷重导出层（非架构层），从 ``errors.py`` 汇聚全部符号，
避免调用方需要记忆多个导入路径.

推荐用法::

    from my_trader_pkg.common.errors import MyTraderError, HuaxinError, RiskRuleError

等价于::

    from errors import MyTraderError, RiskRuleError, HuaxinError

调用方也可以直接从权威源导入以获得更明确的依赖声明.
"""

from __future__ import annotations

from my_trader_pkg.errors import (
    BUSINESS_REJECT_CODES,
    CIRCUIT_BREAKER_ERROR_CODES,
    FATAL_ERROR_CODES,
    RECOVERABLE_ERROR_CODES,
    AdapterError,
    AlgoExecutorError,
    BusinessRuleError,
    ConfigurationError,
    CredentialError,
    FundsTransferError,
    HuaxinApiError,
    HuaxinAuthenticationError,
    HuaxinConnectionError,
    HuaxinError,
    HuaxinTimeoutError,
    InvalidStateTransition,
    IPOSubscriptionError,
    MtConnectionError,
    MtTimeoutError,
    MyTraderError,
    ParseError,
    PersistenceError,
    ReverseRepoError,
    RiskRuleConfigError,
    RiskRuleError,
    RiskRuleEvalError,
    RiskViolationError,
    classify_fault_severity,
    is_fatal_error,
    map_huaxin_error_code,
)

__all__ = [
    "BUSINESS_REJECT_CODES",
    "CIRCUIT_BREAKER_ERROR_CODES",
    "FATAL_ERROR_CODES",
    "RECOVERABLE_ERROR_CODES",
    "AdapterError",
    "AlgoExecutorError",
    "BusinessRuleError",
    "ConfigurationError",
    "CredentialError",
    "FundsTransferError",
    "HuaxinApiError",
    "HuaxinAuthenticationError",
    "HuaxinConnectionError",
    "HuaxinError",
    "HuaxinTimeoutError",
    "IPOSubscriptionError",
    "InvalidStateTransition",
    "MtConnectionError",
    "MtTimeoutError",
    "MyTraderError",
    "ParseError",
    "PersistenceError",
    "ReverseRepoError",
    "RiskRuleConfigError",
    "RiskRuleError",
    "RiskRuleEvalError",
    "RiskViolationError",
    "classify_fault_severity",
    "is_fatal_error",
    "map_huaxin_error_code",
]
