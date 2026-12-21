"""launcher 大QMT 交易通道接入诊断面（只读诊断，2026-12-04 现场事故）。

事故背景：终端大QMT 交易 profile ``<STATE>/bigqmt_profile_316.toml`` 被人工改名为
``*.toml.bak-…-quarantined``，同时 HKCU 的 ``BIGQMT_*`` 变量被置空，均无留痕。终端静默
降级 data-only，``launcher_env_status.json`` 只有 ``trader_reason=data_only_no_bigqmt_profile``，
看不出「原来是接着的、何时没的、缺的是什么」；恢复时又因 Redis 口令填错，引擎只报
``readiness timeout``。

本模块只补**可追溯与可诊断**，不改变任何接入判定：

1. 降级原因具体化（``data_only_cause``）+ 只含名字的线索列表（被改名的 profile 文件名、
   HKCU 中存在但为空串的键名）；
2. 状态变化追加到同目录 ``launcher_env_history.jsonl``（有界、原子重写），由「就绪」变为
   data-only 时打 WARNING；
3. profile 就绪时对 Redis 做一次有界只读 ``PING`` 体检（``bigqmt_preflight``），只分类、
   不阻断启动——引擎仍是唯一 fail-closed 权威。

纪律：全部 best-effort（异常只 warning），绝不记录/落盘任何密钥值；redis 惰性导入。
logger 名沿用 ``hx.launcher``（与 ``_launcher_env`` 同一 Logger）。
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from typing import Any

logger = logging.getLogger("hx.launcher")

#: ``trader_reason`` 就绪取值（与 ``_launcher_env.write_launcher_env_status`` 同一口径）。
TRADER_REASON_READY = "bigqmt_profile_ready"

#: data-only 具体原因：无 BIGQMT_CONFIG 且无大QMT/显式账户。
DATA_ONLY_NO_ACCOUNT = "no_account_configured"
#: data-only 具体原因：BIGQMT_CONFIG（进程/.env/HKCU）有值但指向的文件不存在。
DATA_ONLY_PROFILE_PATH_MISSING = "profile_path_missing"
#: data-only 具体原因：有账户但终端 STATE 根下没有 account_id 匹配的 profile。
#: 注：STATE 根扫描失败、或匹配文件 TOML 损坏读不出 account_id，也归入本原因（见 runbook §11.1）。
DATA_ONLY_NO_MATCHING_PROFILE = "no_matching_profile_in_state_root"

#: 被改名/备份的 profile（如 ``bigqmt_profile_316.toml.bak-20261203-quarantined``）。
RENAMED_PROFILE_GLOB = "bigqmt_profile*.toml.*"
RENAMED_PROFILE_LIMIT = 10

#: 状态变化历史：与 ``launcher_env_status.json`` 同目录，保留最近 N 行。
HISTORY_FILE_NAME = "launcher_env_history.jsonl"
HISTORY_MAX_LINES = 200
#: 判定「状态变化」的三元组字段。
TRACKED_STATUS_KEYS: tuple[str, ...] = ("trader_reason", "bigqmt_source", "bigqmt_config")

#: 恢复指引（日志与文档同一指针）。
RUNBOOK_HINT = "my_trader/docs/bigqmt-rpc-runbook.md「11. 恢复交易配置 / 实盘账户未接入排查」"

PREFLIGHT_OK = "ok"
PREFLIGHT_AUTH_FAILED = "auth_failed"
PREFLIGHT_UNREACHABLE = "unreachable"
PREFLIGHT_SKIPPED = "skipped"
#: Redis 体检单次 socket 操作（连接 / 读）超时（秒），且关闭 redis-py 默认重试，保证启动期
#: 有界：对端假死约 2s（连接 1s + 首次读 1s）；对端慢响应时每次往返各计 1s，最坏数秒
#: （握手 AUTH/CLIENT SETINFO/SELECT 与 PING；host 写主机名且多地址解析时每个地址各计连接超时）。
REDIS_PREFLIGHT_TIMEOUT_SEC = 1.0
#: profile 未写 redis 端点时的缺省值（与 configs/schema.py 的 xtquant.bigqmt.* 默认同值）。
_DEFAULT_REDIS_HOST = "127.0.0.1"
_DEFAULT_REDIS_PORT = 6379
_DEFAULT_REDIS_DB = 0

_AUTH_ERROR_TYPES = frozenset({"AuthenticationError", "AuthenticationWrongNumberOfArgsError"})
_AUTH_ERROR_MARKERS = ("NOAUTH", "WRONGPASS", "INVALID PASSWORD", "INVALID USERNAME-PASSWORD")
_UNREACHABLE_ERROR_TYPES = frozenset({"ConnectionError", "TimeoutError", "OSError"})

RedisClientFactory = Callable[..., Any]


def _now_cn_iso() -> str:
    from my_trader_pkg.common.tz_utils import now_cn

    return now_cn().isoformat(timespec="seconds")


# ── 1. 降级原因与线索列表 ─────────────────────────────────────────────────


def scan_renamed_profiles(state_root: Path | None = None) -> list[str]:
    """列出 STATE 根下被改名/备份的 profile **文件名**（最多 ``RENAMED_PROFILE_LIMIT`` 个）。"""
    names: list[str] = []
    try:
        if state_root is None:
            from my_trader_pkg.common.runtime_paths import terminal_state_root

            state_root = terminal_state_root()
        names = sorted(
            path.name for path in state_root.glob(RENAMED_PROFILE_GLOB) if path.is_file()
        )
    except (OSError, RuntimeError, ValueError) as exc:
        logger.warning("launcher 接入诊断：扫描改名 profile 失败（忽略）: %s", exc)
    return names[:RENAMED_PROFILE_LIMIT]


def hkcu_empty_keys(user_env: Mapping[str, str], keys: Iterable[str]) -> list[str]:
    """``keys`` 中在 HKCU 用户环境里**存在但值为空串**的键名（只返回名字）。"""
    return [key for key in keys if key in user_env and not str(user_env[key] or "").strip()]


def build_attach_diagnostics(
    *,
    ready: bool,
    data_only_cause: str,
    empty_env_keys: Iterable[str],
    state_root: Path | None = None,
) -> dict[str, Any]:
    """状态文件的诊断字段；就绪时一律空值/空列表（只在 data-only 时给线索）。"""
    if ready:
        return {"data_only_cause": "", "renamed_profile_candidates": [], "empty_env_keys": []}
    return {
        "data_only_cause": str(data_only_cause or ""),
        "renamed_profile_candidates": scan_renamed_profiles(state_root),
        "empty_env_keys": sorted({str(key) for key in empty_env_keys}),
    }


# ── 2. 状态变化历史 ───────────────────────────────────────────────────────


def read_previous_status(path: Path) -> dict[str, Any] | None:
    """读上一份状态文件；不存在/损坏一律 ``None``（按无历史处理，不影响启动）。"""
    payload: Any = None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        logger.debug("launcher 接入诊断：上一份状态文件不存在（首启）: %s", path)
    except (OSError, ValueError) as exc:
        logger.warning(
            "launcher 接入诊断：上一份状态文件不可读（按无历史处理）: %s (%s)", path, exc
        )
    return payload if isinstance(payload, dict) else None


def _status_triple(status: Mapping[str, Any]) -> dict[str, str]:
    return {key: str(status.get(key, "") or "") for key in TRACKED_STATUS_KEYS}


def _read_history_lines(path: Path) -> list[str] | None:
    """读历史行；文件不存在 = 空历史；其它读取失败返回 ``None``（不覆盖写，防丢历史）。"""
    lines: list[str] | None = None
    try:
        lines = [
            line
            for line in path.read_text(encoding="utf-8", errors="replace").splitlines()
            if line.strip()
        ]
    except FileNotFoundError:
        lines = []
    except OSError as exc:
        logger.warning(
            "launcher 接入诊断：历史文件不可读，本次不追加（防覆盖）: %s (%s)", path, exc
        )
    return lines


def record_status_transition(
    status_path: Path,
    previous: Mapping[str, Any] | None,
    current: Mapping[str, Any],
) -> bool:
    """三元组变化（或无上一份）时向历史文件追加一行；返回是否追加。

    由「就绪」变为 data-only 时额外打 WARNING（疑似原因 + 恢复指引）。只落三元组、
    ``data_only_cause`` 与两个**名字**列表，不含任何密钥值。
    """
    before = _status_triple(previous) if previous is not None else None
    after = _status_triple(current)
    if before == after:
        return False
    cause = str(current.get("data_only_cause", "") or "")
    renamed = list(current.get("renamed_profile_candidates", []) or [])
    empty_keys = list(current.get("empty_env_keys", []) or [])
    if (
        before is not None
        and before["trader_reason"] == TRADER_REASON_READY
        and after["trader_reason"] != TRADER_REASON_READY
    ):
        logger.warning(
            "大QMT 交易通道由「就绪」降级为 data-only：原 profile=%s，疑似原因=%s，"
            "改名 profile 候选=%s，HKCU 空值键=%s；恢复指引见 %s",
            before["bigqmt_config"] or "-",
            cause or "-",
            renamed or "-",
            empty_keys or "-",
            RUNBOOK_HINT,
        )
    entry = {
        "changed_at": _now_cn_iso(),
        "before": before,
        "after": after,
        "data_only_cause": cause,
        "renamed_profile_candidates": renamed,
        "empty_env_keys": empty_keys,
    }
    history_path = status_path.with_name(HISTORY_FILE_NAME)
    lines = _read_history_lines(history_path)
    if lines is None:
        return False
    from my_trader_pkg.common.atomic_io import atomic_write_text

    lines.append(json.dumps(entry, ensure_ascii=False, allow_nan=False, sort_keys=True))
    atomic_write_text(history_path, "\n".join(lines[-HISTORY_MAX_LINES:]) + "\n")
    return True


# ── 3. Redis 接入体检（只读、有界）────────────────────────────────────────


def classify_redis_error(exc: BaseException) -> str:
    """把 PING 异常分类为 ``auth_failed`` / ``unreachable`` / ``skipped``。

    按类名（含 MRO）判定以免在分类时导入 redis：redis-py 的 ``AuthenticationError``
    继承自其 ``ConnectionError``，故必须先判鉴权。
    """
    type_names = {cls.__name__ for cls in type(exc).__mro__}
    text = f"{type(exc).__name__}: {exc}".upper()
    if type_names & _AUTH_ERROR_TYPES or any(marker in text for marker in _AUTH_ERROR_MARKERS):
        return PREFLIGHT_AUTH_FAILED
    if type_names & _UNREACHABLE_ERROR_TYPES:
        return PREFLIGHT_UNREACHABLE
    return PREFLIGHT_SKIPPED


def _profile_redis_values(profile_path: str) -> Mapping[str, Any] | None:
    """按 canonical 映射（``run_bigqmt_launcher._profile_config_values``）读 profile 的 Redis 字段。

    只解析 TOML，不调用 ``load_config``（后者会写当前进程 ConfigManager，launcher 不应有此副作用）。
    """
    import tomllib

    from my_trader_pkg.run_bigqmt_launcher import _profile_config_values

    payload: Any = None
    try:
        payload = tomllib.loads(Path(profile_path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.warning(
            "launcher Redis 体检：profile 无法解析（跳过体检）: %s (%s)", profile_path, exc
        )
    if not isinstance(payload, dict):
        return None
    return _profile_config_values(payload)


def _default_redis_client_factory() -> RedisClientFactory | None:
    """redis 可用时返回有界客户端工厂（单次操作超时 1s、零重试）；不可用返回 ``None``。"""
    redis_module: Any = None
    try:
        import redis as redis_module
    except ImportError:
        logger.info("launcher Redis 体检：redis 包不可用（跳过体检）")
    if redis_module is None:
        return None

    def _factory(*, host: str, port: int, db: int, password: str, timeout: float) -> Any:
        from redis.backoff import NoBackoff
        from redis.retry import Retry

        return redis_module.Redis(
            host=host,
            port=port,
            db=db,
            password=password,
            socket_timeout=timeout,
            socket_connect_timeout=timeout,
            retry=Retry(NoBackoff(), 0),
        )

    return _factory


def _redis_preflight_outcome(
    profile_path: str, client_factory: RedisClientFactory | None
) -> tuple[str, str]:
    """返回 ``(分类, 细节)``；细节只含固定标签/异常类名，绝不含口令。"""
    from my_trader_pkg.common.bigqmt_redis_auth import resolve_bigqmt_redis_password

    values = _profile_redis_values(profile_path)
    if values is None:
        return PREFLIGHT_SKIPPED, "profile_unparsable"
    password_ref = str(values.get("xtquant.bigqmt.redis_password_ref", "") or "").strip()
    if not password_ref:
        return PREFLIGHT_SKIPPED, "password_ref_empty"
    endpoint: tuple[str, int, int] | None = None
    try:
        endpoint = (
            str(values.get("xtquant.bigqmt.redis_host") or _DEFAULT_REDIS_HOST),
            int(values.get("xtquant.bigqmt.redis_port", _DEFAULT_REDIS_PORT)),
            int(values.get("xtquant.bigqmt.redis_db", _DEFAULT_REDIS_DB)),
        )
    except (TypeError, ValueError) as exc:
        logger.warning("launcher Redis 体检：profile 的 Redis 端点非法（跳过体检）: %s", exc)
    if endpoint is None:
        return PREFLIGHT_SKIPPED, "redis_endpoint_invalid"
    password: str | None = None
    try:
        password = resolve_bigqmt_redis_password(password_ref, None)
    except RuntimeError as exc:
        # 报错文案为固定字面量（不含口令值）。
        logger.warning("launcher Redis 体检：口令引用无法解析（跳过体检）: %s", exc)
    if password is None:
        return PREFLIGHT_SKIPPED, "password_ref_unresolved"
    factory = client_factory or _default_redis_client_factory()
    if factory is None:
        return PREFLIGHT_SKIPPED, "redis_unavailable"
    host, port, db = endpoint
    client = factory(
        host=host, port=port, db=db, password=password, timeout=REDIS_PREFLIGHT_TIMEOUT_SEC
    )
    outcome = (PREFLIGHT_SKIPPED, "ping_not_run")
    try:
        reply = client.ping()
        outcome = (PREFLIGHT_OK, "") if reply else (PREFLIGHT_SKIPPED, "unexpected_ping_reply")
    except Exception as exc:  # 体检只分类，任何 PING 异常都不外溢
        outcome = (classify_redis_error(exc), type(exc).__name__)
    finally:
        _close_quietly(client)
    return outcome


def _close_quietly(client: Any) -> None:
    close = getattr(client, "close", None)
    if not callable(close):
        return
    try:
        close()
    except Exception as exc:  # 关闭失败不影响体检结论
        logger.debug("launcher Redis 体检：关闭客户端失败（忽略）: %s", type(exc).__name__)


def run_redis_preflight(
    profile_path: str, *, client_factory: RedisClientFactory | None = None
) -> dict[str, str]:
    """profile 就绪时的 Redis 只读体检（一次 PING）；永不抛、不阻断启动、不写 Redis。

    返回 ``{"redis": ok|auth_failed|unreachable|skipped, "detail": …, "checked_at": 北京时间}``。
    """
    checked_at = _now_cn_iso()
    try:
        status, detail = _redis_preflight_outcome(profile_path, client_factory)
    except Exception as exc:  # 体检是纯诊断面，异常一律降级为 skipped
        logger.warning(
            "launcher Redis 体检异常（按 skipped 记，不影响启动）: %s", type(exc).__name__
        )
        status, detail = PREFLIGHT_SKIPPED, f"preflight_error:{type(exc).__name__}"
    if status == PREFLIGHT_AUTH_FAILED:
        logger.warning(
            "launcher Redis 体检：口令与 Redis 不一致（%s）。BIGQMT_REDIS_PASSWORD 须与 Redis "
            "requirepass 一致，权威口令见 Redis 运行目录 password.txt；恢复指引见 %s",
            detail,
            RUNBOOK_HINT,
        )
    elif status == PREFLIGHT_UNREACHABLE:
        logger.warning(
            "launcher Redis 体检：Redis 不可达（%s）；引擎接入将失败，先确认 Redis 服务已启动",
            detail,
        )
    else:
        logger.info("launcher Redis 体检：%s（%s）", status, detail or "-")
    return {"redis": status, "detail": detail, "checked_at": checked_at}
