"""Glitchtip / Sentry 错误上报接入

项目规则 7.3 落地：未捕获异常上报到 Glitchtip（Sentry 协议兼容）.

设计要点：
- DSN 通过 ``GLITCHTIP_DSN`` 环境变量注入，未设置时记录 info 并跳过初始化（开发/无网环境无副作用）.
- 默认 BackgroundWorker（异步），不阻塞行情/下单热路径.
- ``before_send`` 钩子复用 ``adapters.huaxin.utils`` 的 sanitize_* 系列，确保
  上报 payload 中的 account_id / cl_ord_id / front_address 与日志脱敏要求一致（7.1）.
- 多次调用幂等.
"""

from __future__ import annotations

import json
import logging
import re
import socket
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    # sentry_sdk 为可选依赖, 仅类型检查时导入; Event 是 TypedDict,
    # dict[str, Any] 不是其超类型, before_send 形参必须标注为 Event.
    from sentry_sdk._types import Event as _SentryEvent
else:
    _SentryEvent = dict[str, Any]

# D-08 收敛 (2026-05-08): 脱敏函数与字段集合统一委托到 ``common.sanitization``.
from my_trader_pkg.common.sanitization import (
    sanitize_account,
)
from my_trader_pkg.common.sanitization import (
    sanitize_value as _scrub_value,
)
from my_trader_pkg.common.tz_utils import now_cn as _project_now_cn

# 2026-09-26（棘轮清债）：本文件原 4 处 env 裸读收敛到仓内「显式 env 覆盖」直读白名单
# ``env_utils.env_str_raw``（语义与 ``os.environ.get(name, "")`` 逐字等价，零行为变更）——
# 棘轮 ``code_debt_env_bypass`` / ``code_debt_json_no_allow_nan`` 对该文件按文件锁定。
from my_trader_pkg.env_utils import env_str_raw

logger = logging.getLogger(__name__)

_initialized = False

_QUERY_SCRUB_RE = re.compile(
    r"(account_id|account|cl_ord_id|client_order_id|clord_id|huaxin_account)=[^&\s#]+",
    re.IGNORECASE,
)
_PATH_SEGMENT_SCRUB_RE = re.compile(
    r"(C-[A-Z]+-\d+|\b\d{8,}\b)",
)
_DROP_HEADERS = frozenset({"authorization", "cookie", "x-api-key", "x-jwt-token"})


def _scrub_dict(d: Any) -> None:
    if not isinstance(d, dict):
        return
    for k, v in list(d.items()):
        if isinstance(v, dict):
            _scrub_dict(v)
        elif isinstance(v, str):
            d[k] = _scrub_value(k, v)


def _scrub_query_string(s: Any) -> Any:
    if not isinstance(s, str):
        return s
    return _QUERY_SCRUB_RE.sub(lambda m: f"{m.group(1)}=***", s)


def _scrub_url_path(s: Any) -> Any:
    if not isinstance(s, str):
        return s
    return _PATH_SEGMENT_SCRUB_RE.sub("***", s)


def _scrub_request(req: Any) -> None:
    """脱敏 FastAPI/HTTP 上下文：body / headers / cookies / url / query.

    - body data（dict）：复用 ``_scrub_dict`` 递归扫描敏感 key
    - headers：``authorization`` / ``cookie`` / ``x-api-key`` / ``x-jwt-token`` 整体替换为 ``[scrubbed]``
    - cookies：整体替换为 ``[scrubbed]``
    - url / query_string：query 参数值按 ``_QUERY_SCRUB_RE`` 替换为 ``***``
    - URL 路径段：匹配 ``C-XXX-NNN``（cl_ord_id）或 8+ 位纯数字（account_id）替换为 ``***``
    """
    if not isinstance(req, dict):
        return
    _scrub_dict(req.get("data"))
    headers = req.get("headers")
    if isinstance(headers, dict):
        for k in list(headers):
            if isinstance(k, str) and k.lower() in _DROP_HEADERS:
                headers[k] = "[scrubbed]"
    if "cookies" in req:
        req["cookies"] = "[scrubbed]"
    if isinstance(req.get("url"), str):
        req["url"] = _scrub_url_path(_scrub_query_string(req["url"]))
    if isinstance(req.get("query_string"), str):
        req["query_string"] = _scrub_query_string(req["query_string"])


def _before_send(event: _SentryEvent, hint: dict[str, Any]) -> _SentryEvent | None:
    request = event.get("request")
    # 凭据提交失败时，原始请求体和异常帧都可能含密钥，整条事件不外发。
    if (
        isinstance(request, dict)
        and "/api/settings/review-credentials/" in str(request.get("url", "")).partition("?")[0]
    ):
        return None
    for slot in ("tags", "extra", "contexts"):
        _scrub_dict(event.get(slot))
    _scrub_request(event.get("request"))
    user = event.get("user")
    if isinstance(user, dict):
        for k in ("id", "email", "ip_address"):
            user.pop(k, None)
        username = user.get("username")
        if isinstance(username, str):
            user["username"] = sanitize_account(username)
    # D-32 收敛 (2026-05-08): 把当前 ContextVar 的 trace_id 注入 Sentry tag,
    # 让 Sentry 事件、Prometheus 指标、commands.log 三通道可以通过
    # trace_id 关联起来.
    try:
        from my_trader_pkg.common.tracing import get_trace_id

        tid = get_trace_id()
        if tid:
            tags = event.setdefault("tags", {})
            if isinstance(tags, dict):
                tags.setdefault("trace_id", tid)
    except Exception:
        logger.debug("trace_id 标签注入失败，按原标签继续: %r", type(event).__name__, exc_info=True)
        pass
    return event


# ── T-08（2026-09-24 平台总谱）：观测不可用的**降级路径** ──────────────────────
#
# 现场（MC SPEC §1.2 逐字串）：`error_reporting.dsn` **配了但目标不可达** ⇒ sentry_sdk 的
# 后台发送线程反复重试 ⇒ `SYN_SENT` 风暴 + urllib3 重试告警刷日志。既有实现只在
# 「DSN 为空 / SDK 缺失」两条路径优雅跳过 —— **「配了但连不上」这条完全没有防护**。
#
# 本件按裁决口径落三件事（**不去拉起外部服务** —— 已实测本仓**无 8001 资产**：
# releases/ 只有 README、本机无监听、全仓无端口绑定；强行编排 = 制造幽灵依赖）：
#   ① **有界可达性预检**：对 DSN 的 host:port 做 TCP 探测（默认 1.5s 超时）—— 不可达则
#      **不初始化**：把重试风暴**掐在源头**，而不是放它发出去再重试；
#   ② **降级落盘**：写 `<log_dir>/observability_degraded.json`（原因 / 时刻 / 处置建议），
#      供「关于页 / 诊断包」读；**恢复后自动清除**（不靠人记得删）；
#   ③ **恢复补投入口** `retry_init_sentry()`：带冷却，可达即初始化并清标记。
#
# ⚠ 边界：本件**只提供入口与冷却语义**，**不**在生产路径上擅自新增周期动作 ——
# 「挂到哪个周期点」与 T-08 原「8001 编排」同属集成决策（同 MC 决策参考对触发点的一贯口径）。
_DSN_PROBE_TIMEOUT_S = 1.5
_RETRY_COOLDOWN_S = 300.0
_last_probe_monotonic = 0.0
DEGRADED_MARKER_NAME = "observability_degraded.json"


def _log_dir() -> Path:
    """观测降级标记的落点（CMNB-06: 委托 ``runtime_paths.log_dir()`` 单源）.

    旧实现是第二份日志根解析（MT_WEB_LOG_DIR → 缺省代码根 logs/），与唯一权威
    ``runtime_paths.log_dir()``（缺省 %LOCALAPPDATA%\\hx-terminal\\logs）分叉 ——
    发行态未注入 env 时降级标记写 Program Files 只读目录必败，「关于页/诊断包」
    读不到标记。runtime_paths 模块 docstring 明令「禁止第二份」。
    """
    from my_trader_pkg.common.runtime_paths import log_dir as _authoritative_log_dir

    return _authoritative_log_dir()


def degraded_marker_path() -> Path:
    """降级标记文件路径（供钉子与诊断面读取）。"""
    return _log_dir() / DEGRADED_MARKER_NAME


def _dsn_host_port(dsn: str) -> tuple[str, int] | None:
    """从 DSN 解析 ``(host, port)``；解析不出返回 ``None``。

    DSN 形如 ``https://<key>@<host>[:port]/<project>``（Sentry 协议）。
    """
    m = re.match(r"^[a-zA-Z][a-zA-Z0-9+.-]*://(?:[^@/]*@)?([^/:?#]+)(?::(\d+))?", dsn.strip())
    if not m:
        return None
    host = m.group(1)
    if m.group(2):
        return host, int(m.group(2))
    return host, 443 if dsn.lower().startswith("https") else 80


def _dsn_reachable(dsn: str, *, timeout: float = _DSN_PROBE_TIMEOUT_S) -> tuple[bool, str]:
    """**有界** TCP 可达性探测 ⇒ ``(可达?, 原因串)``。

    · 解析不出 host ⇒ ``(True, "unparsed_dsn")`` **放行**（交给 SDK 自己判）——
      防「解析失败就静默禁用观测」这种过激行为（宁可多花一次 SDK 初始化，也不要悄悄失去观测）；
    · 连接失败（拒绝/超时/无路由）⇒ ``(False, "<类型>: <详情>")``。
    """
    target = _dsn_host_port(dsn)
    if target is None:
        return True, "unparsed_dsn"
    host, port = target
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True, "ok"
    except OSError as exc:
        return False, f"{type(exc).__name__}: {exc}"


def _write_degraded_marker(service_name: str, reason: str) -> None:
    """降级落盘（**不丢**：观测不可用这件事本身要留痕，且只留一次/一态）。"""
    path = degraded_marker_path()
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps(
                {
                    "degraded": True,
                    "service": service_name,
                    "reason": reason,
                    "at": _project_now_cn().strftime("%Y-%m-%d %H:%M:%S"),
                    "action": "durable_state",  # 对外契约：降级态是持续状态 + 恢复需重试
                    "hint": (
                        "观测服务不可达；错误上报未初始化（防重试风暴）。错误仍落本地日志。"
                        "恢复后由 error_reporting.retry_init_sentry() 补投。"
                    ),
                },
                ensure_ascii=False,
                indent=2,
                # 2026-09-26（棘轮清债）：显式 allow_nan=False —— NaN/Infinity 不是合法
                # JSON（Python 默认写裸 NaN，其它语言解析器会炸）。本 payload 全为
                # str/bool（无浮点）⇒ 不会在运行期触发 ValueError（同族先例：
                # ``common/atomic_io.py`` / ``common/json_registry.py``）。
                allow_nan=False,
            )
            + "\n",
            encoding="utf-8",
        )
    except OSError as exc:
        logger.warning("[T-08] 降级标记落盘失败（不影响主流程）: %s", exc)


def _clear_degraded_marker() -> None:
    """恢复后清标记（幂等；清不掉只告警，不影响启用观测）。"""
    try:
        degraded_marker_path().unlink(missing_ok=True)
    except OSError as exc:
        logger.warning("[T-08] 降级标记清除失败: %s", exc)


def _resolve_dsn() -> str:
    """解析 DSN：优先配置项 ``error_reporting.dsn``，ConfigManager 不可用时回落到 ``GLITCHTIP_DSN``。

    抽成独立函数是为了**可确定性测试**（钉子可注入固定 DSN，不必依赖真实配置/环境）。
    """
    try:
        from my_trader_pkg.configs import get_config

        return get_config().get_str("error_reporting.dsn", "").strip()
    except ImportError:
        return env_str_raw("GLITCHTIP_DSN").strip()


def init_sentry(service_name: str) -> bool:
    """初始化 Glitchtip/Sentry 客户端.

    Returns
    -------
    bool
        ``True``：已初始化（本次或之前）；
        ``False``：跳过（DSN 未配置 / SDK 未安装 / 初始化抛错）.
    """
    global _initialized, _last_probe_monotonic
    if _initialized:
        return True

    dsn = _resolve_dsn()
    if not dsn:
        logger.info(
            "GLITCHTIP_DSN 未设置，跳过错误上报初始化 (service=%s)",
            service_name,
        )
        return False

    try:
        import sentry_sdk
    except ImportError:
        logger.warning(
            "sentry-sdk 未安装，无法初始化错误上报 (service=%s)；"
            "请运行 `uv sync` / `pip install sentry-sdk`",
            service_name,
        )
        return False

    # T-08：**有界可达性预检** —— 不可达就不初始化（把重试风暴掐在源头）。
    reachable, reason = _dsn_reachable(dsn)
    _last_probe_monotonic = time.monotonic()
    if not reachable:
        _write_degraded_marker(service_name, reason)
        logger.warning(
            "[T-08] 观测目标不可达（DSN host 连接失败: %s）—— **不初始化**错误上报"
            "（防 SYN_SENT 重试风暴与日志污染）；错误仍落本地日志（不丢）。"
            "恢复后由 retry_init_sentry() 补投。service=%s",
            reason,
            service_name,
        )
        return False
    _clear_degraded_marker()

    try:
        try:
            from my_trader_pkg.configs import get_config

            _cfg = get_config()
            _release = _cfg.get_str("error_reporting.release", "") or None
            _env = _cfg.get_str("env.name", "") or "production"
        except ImportError:
            _release = env_str_raw("MT_ERROR_REPORTING_RELEASE") or None
            _env = env_str_raw("MT_ENV", "production")
        sentry_sdk.init(
            dsn=dsn,
            release=_release,
            environment=_env,
            traces_sample_rate=0.0,
            send_default_pii=False,
            before_send=_before_send,
            max_breadcrumbs=50,
            attach_stacktrace=False,
        )
        sentry_sdk.set_tag("service", service_name)
    except Exception as exc:
        logger.warning("Glitchtip 初始化失败 (service=%s): %s", service_name, exc)
        return False

    _initialized = True
    logger.info(
        "Glitchtip 错误上报已启用 (service=%s, env=%s)",
        service_name,
        _env,
    )
    return True


def retry_init_sentry(service_name: str = "unknown") -> bool:
    """**恢复补投入口**（T-08）：带冷却地重试初始化；可达即启用并清降级标记。

    · 已初始化 ⇒ 直接 ``True``（幂等）；
    · 距上次探测不足 ``_RETRY_COOLDOWN_S`` ⇒ 直接 ``False`` 且**不探测**
      （防「每次心跳都 connect 一次」——那只是把「重试风暴」换成「慢泄漏」）；
    · 否则重走 ``init_sentry()``：可达即初始化 + 清标记（**恢复补投**）。

    ⚠ 为什么只给入口、不给调用点：挂到哪个周期点属**集成决策**
    （同 MC 决策参考对「触发点归谁」的一贯口径）—— 本件**不擅自**在生产路径上新增周期动作。
    接入方可直接 ``from my_trader_pkg.common.error_reporting import retry_init_sentry``。
    """
    if _initialized:
        return True
    if time.monotonic() - _last_probe_monotonic < _RETRY_COOLDOWN_S:
        return False
    return init_sentry(service_name)


def _reset_for_test() -> None:
    """单元测试专用：重置初始化状态.生产代码禁止调用."""
    global _initialized
    _initialized = False
