"""项目级统一异常基类与错误码体系.

解决以下问题：
- _CredentialError (execution.py)、LoginCredentialError (trader_login.py)、
  HuaxinAuthenticationError (huaxin/errors.py) 三者语义重叠
- 各业务模块错误类（FundsTransferError, ReverseRepoError, IPOSubscriptionError 等）
  直接继承 Exception，无统一基类，上层代码无法用单一 except 捕获
- 缺乏统一的错误码字段

使用方式：
  from errors import MyTraderError, CredentialError

  try:
      ...
  except MyTraderError as e:
      # 捕获所有本系统错误
      logger.error("交易系统错误: %s (code=%s)", e, e.error_code)
"""

from __future__ import annotations

import logging
from enum import Enum

logger = logging.getLogger(__name__)


class ErrorCode(str, Enum):
    CREDENTIAL = "CREDENTIAL"
    CONNECTION = "CONNECTION"
    TIMEOUT = "TIMEOUT"
    BUSINESS_RULE = "BUSINESS_RULE"
    RISK_VIOLATION = "RISK_VIOLATION"
    CONFIGURATION = "CONFIGURATION"
    PERSISTENCE = "PERSISTENCE"
    RISK_RULE = "RISK_RULE"
    RISK_RULE_CONFIG = "RISK_RULE_CONFIG"
    RISK_RULE_EVAL = "RISK_RULE_EVAL"
    FUNDS_TRANSFER = "FUNDS_TRANSFER"
    IPO_SUBSCRIPTION = "IPO_SUBSCRIPTION"
    REVERSE_REPO = "REVERSE_REPO"
    ALGO_EXECUTOR = "ALGO_EXECUTOR"
    INVALID_STATE_TRANSITION = "INVALID_STATE_TRANSITION"
    PARSE = "PARSE"
    ADAPTER_BASE = "ADAPTER_BASE"
    HUAXIN_BASE = "HUAXIN_BASE"
    HUAXIN_CONNECTION = "HUAXIN_CONNECTION"
    HUAXIN_AUTHENTICATION = "HUAXIN_AUTHENTICATION"
    HUAXIN_TIMEOUT = "HUAXIN_TIMEOUT"


class MyTraderError(Exception):
    """项目级统一异常基类.

    所有本系统业务错误应继承此类，使上层代码可用
    ``except MyTraderError`` 统一捕获.

    Attributes
    ----------
    error_code : str | int | None
        错误码，用于日志分类和监控告警路由.
    """

    error_code: str | int | None = None

    def __init__(self, message: str = "", error_code: str | int | None = None):
        self.error_code = error_code or self.error_code
        super().__init__(message)


class CredentialError(MyTraderError):
    error_code = ErrorCode.CREDENTIAL


class MtConnectionError(MyTraderError):
    error_code = ErrorCode.CONNECTION


class MtTimeoutError(MyTraderError):
    error_code = ErrorCode.TIMEOUT


class BusinessRuleError(MyTraderError):
    error_code = ErrorCode.BUSINESS_RULE


class RiskViolationError(MyTraderError):
    error_code = ErrorCode.RISK_VIOLATION


class ConfigurationError(MyTraderError):
    error_code = ErrorCode.CONFIGURATION


class PersistenceError(MyTraderError):
    error_code = ErrorCode.PERSISTENCE


class RiskRuleError(MyTraderError):
    error_code = ErrorCode.RISK_RULE


class RiskRuleConfigError(RiskRuleError):
    error_code = ErrorCode.RISK_RULE_CONFIG


class RiskRuleEvalError(RiskRuleError):
    error_code = ErrorCode.RISK_RULE_EVAL


class FundsTransferError(MyTraderError):
    error_code = ErrorCode.FUNDS_TRANSFER


class IPOSubscriptionError(MyTraderError):
    error_code = ErrorCode.IPO_SUBSCRIPTION


class ReverseRepoError(MyTraderError):
    error_code = ErrorCode.REVERSE_REPO


class AlgoExecutorError(MyTraderError):
    error_code = ErrorCode.ALGO_EXECUTOR


class InvalidStateTransition(MyTraderError):
    error_code = ErrorCode.INVALID_STATE_TRANSITION


class ParseError(MyTraderError):
    error_code = ErrorCode.PARSE


# ── 适配器异常基类（P0-02 修复：上移自 adapters/huaxin/market/errors.py）──
# AdapterError / HuaxinError 放在 common 层，避免 common -> adapters 循环依赖


class AdapterError(MyTraderError):
    error_code = ErrorCode.ADAPTER_BASE


class HuaxinError(AdapterError):
    error_code = ErrorCode.HUAXIN_BASE


class HuaxinConnectionError(HuaxinError):
    error_code = ErrorCode.HUAXIN_CONNECTION


class HuaxinAuthenticationError(HuaxinError):
    error_code = ErrorCode.HUAXIN_AUTHENTICATION


class HuaxinApiError(HuaxinError):
    """华鑫API调用错误"""

    def __init__(self, error_code: int, message: str = ""):
        # 存华鑫柜台返回的整数错误码; 基类 error_code 被中间类窄化为 ErrorCode 枚举,
        # 这里存 int 是本类合法用法(基 MyTraderError 字段本就是 str | int | None)。
        self.error_code = error_code  # type: ignore[assignment]
        super().__init__(f"华鑫API错误 (code={error_code}): {message}")


class HuaxinTimeoutError(HuaxinError):
    error_code = ErrorCode.HUAXIN_TIMEOUT


# ── 华鑫 tora SDK 错误码分类 ──
# M-10 对照确认（2026-06-28）：对照华鑫官方 SDK 文档两件：
#   L2 行情 API 开发指南 v4.0.8（lev2mdapi_C++_开发指南）
#   交易 API 开发指南 td+v4.1.6（现货系统API开发指南）
#
# SDK 文档确认的通用返回值（交易 API §附录）：
#   所有 Req* 函数返回: 0=成功, -1=未连接/未登录, -2=超出流控, -3/-5=网络写失败
#   OnRsp* 回调 pRspInfo.ErrorID: 0=成功, 非0=失败（SDK 均未枚举具体非零码）
#   OnFrontDisconnected nReason: -3~-9, -10/-11/-12（仅交易API）, -15/-16
# 注: 下文 FATAL/RECOVERABLE/BUSINESS_REJECT/CIRCUIT_BREAKER 四组仍为
# 实盘经验值——OnRsp* ErrorID 的非零枚举 SDK 未文档化，无法从 SDK 逐码核对。
# classify_fault_severity() 的兜底规则 (error_code<0→recoverable, >=9000→circuit_breaker)
# 确保未知码安全降级; 同时记录 unknown_code 指标供运维补字典。

FATAL_ERROR_CODES = frozenset(
    {
        1,
        2,
        3,
        4,
        5,
        6,
        7,
        8,
        1001,
        1002,
        1003,
        1004,
        2001,
        2002,
        3001,
        3002,
        3003,
    }
)

RECOVERABLE_ERROR_CODES = frozenset(
    {
        100,
        101,
        102,
        103,
        104,
        105,
        200,
        201,
        202,
        400,
        401,
        402,
        403,
        500,
        501,
        502,
        503,
        504,
        505,
        600,
        601,
    }
)

BUSINESS_REJECT_CODES = frozenset(
    {
        10001,
        10002,
        10003,
        10004,
        10010,
        10011,
        10012,
        10013,
        10020,
        10021,
        10030,
        10031,
        10032,
        10033,
        20001,
        20002,
        20003,
    }
)

CIRCUIT_BREAKER_ERROR_CODES = frozenset(
    {
        -9999,
        -9998,
        -9997,
        9001,
        9002,
        9003,
    }
)

# M-15 修复（2026-05-08）：订阅级别"永久拒绝"错误码集合.
# 这类错误（合约不存在 / 暂停交易 / 订阅超限）重连后重试无意义，
# 应从 _subscribed_instruments 中移除，避免无限重试占用调用次数.
#
# M-10 对照确认（2026-06-28）：对照华鑫 L2 行情 API 开发指南 v4.0.8
# （F:/mynautilustrader/L2技术文档/lev2mdapi_C++_开发指南_v4.0.8_20251126.md）:
#
# ── SDK 文档确认的返回值 ──
# - Subscribe* 函数直接返回: 0=成功, -1=未连接, -3=未登录, -5=网络写失败
#   （§3.3.5 订阅响应 + 各 Subscribe* 返回说明）
# - OnRspSub~ 回调 pRspInfo.ErrorID: 0=成功, 非0=失败（SDK 未列出具体非零码）
# - OnFrontDisconnected nReason: -1=长时间未收数据, -3=连接断开,
#   -4=网络读失败, -5=网络写失败, -6=订阅流错误, -7=流序号错误,
#   -8=错误心跳报文, -9=错误数据报文, -15=网络读失败, -16=网络写失败
#
# ── 修正 ──
# 保留 -3: subscribe() 返回值含义"未登录", M-15 语义下重连后不应重试;
# quote_subscription.py 中 validate_instrument_id 失败也返回 -3（本地语义）.
# 移除 -4/-6: 仅出现在 OnFrontDisconnected nReason, 不在 subscribe() 返回值
# （死代码，永不会命中 quote_subscription.py 的 rc in PERMANENT_REJECT 检查）.
# 移除 -5: subscribe() 返回含义为"网络写失败"（可恢复），不应永久拒绝;
# classify_fault_severity(error_code<0)→"recoverable" 兜底已覆盖.
# 注: OnRspSub~ ErrorID 的非零枚举 SDK 未文档化, 若实盘出现新永久拒绝码需补充.
SUBSCRIBE_PERMANENT_REJECT_CODES = frozenset(
    {
        -3,  # 未登录（SDK 文档 §3.3.5 确认 subscribe() 返回码含义）
        # 同时复用于 validate_instrument_id 失败（本地语义，非 SDK 均一）
    }
)


def classify_fault_severity(error_code: int) -> str:
    if error_code in FATAL_ERROR_CODES:
        return "fatal"
    if error_code in RECOVERABLE_ERROR_CODES:
        return "recoverable"
    if error_code in BUSINESS_REJECT_CODES:
        return "business_reject"
    if error_code in CIRCUIT_BREAKER_ERROR_CODES:
        return "circuit_breaker"
    if error_code < 0:
        return "recoverable"
    if error_code >= 9000:
        return "circuit_breaker"
    # M-11 修复（2026-05-08）：未知严重级别一律降级为 "recoverable" 走重连路径，
    # 同时记 critical 日志 + Prometheus 指标，让运维补错误码字典.
    # 旧实现返回 "unknown_severe"，map_huaxin_error_code 把它映射为 HuaxinApiError，
    # 既不熔断也不重连，业务侧悄无声息丢失.
    try:
        import logging as _logging

        _logging.getLogger(__name__).error(
            "未知错误码 %d 被分类为 recoverable；请补充到 errors.py 错误码字典",
            error_code,
        )
    except Exception:
        logger.debug(
            "补错误码日志失败，仍按 recoverable 继续: error_code=%r", error_code, exc_info=True
        )
        pass
    from my_trader_pkg.adapters.common.metric_helper import inc_unknown_error_code

    inc_unknown_error_code()
    return "recoverable"


def is_fatal_error(error_code: int) -> bool:
    return error_code in FATAL_ERROR_CODES


def map_huaxin_error_code(error_code: int, reason_text: str = "") -> HuaxinError:
    severity = classify_fault_severity(error_code)
    if severity == "fatal":
        return HuaxinAuthenticationError(
            f"致命错误 (code={error_code}): {reason_text or '认证/授权失败，不可自动重连'}",
            error_code=error_code,
        )
    if severity == "recoverable":
        return HuaxinConnectionError(
            f"可恢复错误 (code={error_code}): {reason_text or '网络连接异常，可自动重连'}",
            error_code=error_code,
        )
    if severity == "circuit_breaker":
        return HuaxinConnectionError(
            f"严重异常-需熔断 (code={error_code}): {reason_text or '系统级严重异常，建议暂停交易'}",
            error_code=error_code,
        )
    # M-11：classify_fault_severity 不再返回 "unknown_severe"；
    # 此处仅作为防御兜底（极端 race 下 severity 为意外值时仍构造 HuaxinApiError）。
    return HuaxinApiError(error_code, reason_text or f"未知API错误(严重级别={severity})")


def create_adapter_error_bridge(
    name: str,
    project_error_cls: type,
    adapter_error_cls: type | None = None,
) -> type:
    """创建项目异常与适配器异常的桥接类.

    避免各模块重复定义多继承桥接类（P2-01 收敛）。

    Parameters
    ----------
    name : str
        桥接类名称（如 ``"LoginCredentialError"``）。
    project_error_cls : type
        项目级异常类（``MyTraderError`` 子类，如 ``CredentialError``）。
    adapter_error_cls : type, optional
        适配器异常类（如 ``HuaxinError``）。默认为 ``HuaxinError``。

    Returns
    -------
    type
        同时继承 ``project_error_cls`` 和 ``adapter_error_cls`` 的新类，
        ``error_code`` 取自 ``project_error_cls``。

    示例
    -----
    之前（各模块重复定义）::

        class LoginCredentialError(CredentialError, HuaxinError):
            error_code = "LOGIN_CREDENTIAL"

    之后（统一调用）::

        LoginCredentialError = create_adapter_error_bridge(
            "LoginCredentialError", CredentialError,
        )
    """
    if adapter_error_cls is None:
        adapter_error_cls = HuaxinError

    return type(
        name,
        (project_error_cls, adapter_error_cls),
        {
            "__module__": project_error_cls.__module__,
            "__qualname__": name,
            # project_error_cls 是 MyTraderError 子类(类级 error_code 类属性存在),
            # 但形参标注为泛 type, mypy 不知其有 error_code。
            "error_code": project_error_cls.error_code,  # type: ignore[attr-defined]
        },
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
    "ErrorCode",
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
    "create_adapter_error_bridge",
    "is_fatal_error",
    "map_huaxin_error_code",
]
