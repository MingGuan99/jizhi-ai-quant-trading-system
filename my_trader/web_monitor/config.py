"""Web Monitor 服务配置（基础设施层）

所有配置通过 `config_manager.ConfigManager` 集中管理，
不再直接读取 ``os.environ`` 或使用本地 ``_env_*`` 函数。

环境变量命名约定（详见 docs/ENVIRONMENT.md）：
- 基础设施 / Web 监控：``HX_*``（本模块）
- 业务 / 华鑫柜台凭证：``HUAXIN_*``（不在本模块；见 huaxin_factory.py / trader_login.py）

2026-04-27 一步切换：删除 _env_*_migrated 兼容层，所有 HX_* 直接读，
旧 HUAXIN_* 基础设施变量不再支持，请同步更新 .env / 本机进程 EnvironmentFile。
"""

import hashlib
from typing import Any, Self
import hmac
import logging
import re
import secrets
import threading

from my_trader_pkg.env_utils import env_int, env_str

# C-19 修复：使用 configs 权威源，修复导入路径
from my_trader_pkg.configs import get_config

logger = logging.getLogger(__name__)


def _env_str(key: str, default: str) -> str:
    return get_config().get_str(key, default)


def _env_int(key: str, default: int, min_val: int | None = None, max_val: int | None = None) -> int:
    val = get_config().get_int(key, default)
    if min_val is not None and val < min_val:
        return default
    if max_val is not None and val > max_val:
        return default
    return val


class ServerConfig:
    _instance: Any = None
    # 类级声明: __new__ 动态挂到单例上的旗标, 供 mypy 识别 (原先 has-type
    # 行内豁免注释的成因); 运行时实例属性总在 __new__ 首建时赋值, 行为不变。
    _initialized: bool = False
    _init_lock = threading.Lock()

    def __new__(cls) -> Self:
        with cls._init_lock:
            if cls._instance is None:
                cls._instance = super().__new__(cls)
                cls._instance._initialized = False
        return cls._instance

    def __init__(self) -> None:
        with self._init_lock:
            if self._initialized:
                return

            self._load_from_env()
            self._validate()
            self._initialized = True

    def _load_from_env(self) -> None:
        """从当前 env / configs 重新读取所有字段并赋值。

        供 ``__init__`` 首次加载与 ``reload()`` 主动重载共用。本身不跑
        ``_validate()``——校验时机由上层决定，便于 reload 路径在锁内统一处理。

        幂等：重复调用会覆盖所有 ``self.xxx`` 字段（含
        ``_cors_allow_credentials`` / ``_api_key_hash`` / ``_jwt_secret_explicitly_set``
        等中间态），不依赖前一次的状态残留。
        """
        self.host = _env_str("web.host", "127.0.0.1")
        if self.host not in ("127.0.0.1", "localhost", "::1"):
            logger.warning(
                f"Server binding to non-loopback address: {self.host}. "
                f"Ensure firewall rules restrict access."
            )
        self.port = _env_int("web.port", 8000, min_val=1, max_val=65535)

        # 与 IPC 侧 (peer_auth/HMAC) 共用五名权威源, 消除"是否生产"口径漂移:
        # 只认 prod/production 时, env.name=live 的部署会被 Web 层按开发处理
        # (匿名 admin 分支) 而 IPC 层按生产严格 —— 2026-08-28 90 天审计裁决统一
        from my_trader_pkg.ipc.constants import PRODUCTION_ENV_NAMES

        self.is_production = _env_str("env.name", "").lower() in PRODUCTION_ENV_NAMES

        self._cors_allow_credentials = True
        self.cors_origins = self._parse_cors_origins(_env_str("web.cors_origins", ""))
        # dev 环境 (MT_ENV != production) 默认放开 localhost / 127.0.0.1 任意端口 +
        # tauri origin, 避免 Vite/Tauri 端口飘 (1420 被占→1422) 一去就 403/400.
        # 显式 MT_WEB_CORS_ORIGIN_REGEX 可覆盖; 生产环境默认 None(必须走 MT_WEB_CORS_ORIGINS 白名单).
        self.cors_origin_regex = self._parse_cors_origin_regex(
            _env_str("web.cors_origin_regex", "")
        )
        self._cors_origin_regex_compiled: re.Pattern[str] | None = (
            re.compile(self.cors_origin_regex) if self.cors_origin_regex else None
        )

        _api_key_raw = _env_str("web.auth.api_key", "")
        self._api_key_hash: str | None = None
        self.has_api_key: bool = False
        if _api_key_raw:
            self._api_key_hash = hashlib.sha256(_api_key_raw.encode()).hexdigest()
            self.has_api_key = True
        self.api_key_role = _env_str("web.api_key_role", "viewer").lower()
        if self.api_key_role not in ("viewer", "admin", "trader", "operator"):
            logger.warning(f"MT_WEB_API_KEY_ROLE='{self.api_key_role}' 非法，回退为 viewer")
            self.api_key_role = "viewer"
        self.require_auth = _env_str("web.auth.enabled", "true").lower() in (
            "true",
            "1",
            "yes",
        )

        jwt_secret_env = _env_str("web.auth.jwt_secret", "")
        self._jwt_secret_explicitly_set = bool(jwt_secret_env)
        if jwt_secret_env:
            if len(jwt_secret_env) < 32:
                if self.is_production:
                    logger.error(
                        f"MT_WEB_JWT_SECRET is too short ({len(jwt_secret_env)} chars). "
                        f"Minimum 32 characters required for HS256 security in production. "
                        f"Refusing to start with insecure JWT secret."
                    )
                    raise ValueError(
                        f"MT_WEB_JWT_SECRET must be at least 32 characters in production "
                        f"(got {len(jwt_secret_env)}). Set a secure secret or change MT_ENV=dev."
                    )
                logger.warning(
                    f"MT_WEB_JWT_SECRET is too short ({len(jwt_secret_env)} chars). "
                    f"Minimum 32 characters recommended for HS256 security. "
                    f"Short secrets are vulnerable to brute-force attacks."
                )
            self.jwt_secret = jwt_secret_env
        else:
            self.jwt_secret = secrets.token_urlsafe(32)
            logger.warning(
                "MT_WEB_JWT_SECRET not set, using auto-generated secret. "
                "Sessions will be invalidated on server restart. "
                "CRITICAL: Do NOT use multiple workers (e.g., uvicorn --workers N) "
                "with auto-generated secrets; each worker generates a different secret, "
                "causing random session invalidation. "
                "Please set MT_WEB_JWT_SECRET for production use."
            )

        self.jwt_expire_minutes = _env_int(
            "web.auth.jwt_expire_minutes", 60, min_val=1, max_val=480
        )

        # P0-16 (audit/Claude-Opus-4.5): 登录速率限制配置
        self.login_max_attempts = _env_int("web.auth.login_max_attempts", 5, min_val=1, max_val=100)
        self.login_lockout_minutes = _env_int(
            "web.auth.login_lockout_minutes", 15, min_val=1, max_val=1440
        )

        # E-13（冗余消除第三批 RD-807）：两键在 configs/schema.py 声明了 env 通道
        # （MT_WEB_MAX_UNAUTH_WS / MT_WEB_UNAUTH_TIMEOUT）与 yaml 通道，但此前**全仓零读者** ——
        # app.py 构造 WebSocketManager 只传 max_connections/heartbeat/cleanup 三项，
        # 这两项一直吃构造函数硬编码默认值 30 ⇒「看起来能配、配了没用」的虚假保障。
        # 此处接上。schema 默认 / yaml 值 / 构造默认三处同为 30，默认配置下行为零变化。
        self.max_unauthenticated_ws = _env_int(
            "web.auth.max_unauthenticated_ws", 30, min_val=1, max_val=10000
        )
        self.unauth_timeout_seconds = _env_int(
            "web.auth.unauth_timeout_seconds", 30, min_val=1, max_val=86400
        )

        self.heartbeat_interval = _env_int("web.heartbeat_interval", 30, min_val=5, max_val=3600)
        self.cleanup_interval = _env_int("web.cleanup_interval", 60, min_val=10, max_val=86400)
        self.max_connections = _env_int("web.max_connections", 100, min_val=1, max_val=10000)
        self.rate_limit_per_minute = _env_int(
            "web.rate_limit_per_minute", 120, min_val=1, max_val=100000
        )
        self.ws_max_message_size = _env_int(
            "web.ws_max_message_size", 65536, min_val=1024, max_val=10485760
        )
        self.max_token_length = _env_int("web.max_token_length", 4096, min_val=64, max_val=65536)

        self.log_level = _env_str("web.log_level", "INFO").upper()

        self.ticker_interval = (
            _env_int("web.ticker_interval_ms", 1000, min_val=100, max_val=60_000) / 1000.0
        )

        self.news_rss_feeds = [
            s.strip() for s in _env_str("web.news_rss_feeds", "").split(",") if s.strip()
        ]
        self.news_max_items = _env_int("web.news_max_items", 100, min_val=10, max_val=500)
        self.news_fetch_timeout = _env_int("web.news_fetch_timeout", 5, min_val=1, max_val=30)

    def reload(self) -> None:
        """主动重载配置——重新读 env 并跑 ``_validate``。

        适用场景：
        - 单测 ``setenv`` / ``delenv`` 后想看到新值生效，无需销毁
          ``module-level`` 的 ``config`` 单例，调用方持有的引用仍然有效。
        - SIGHUP / 管理端口手动触发热重载。
        - 配置文件热更新（仅 env 路径生效；YAML 层另有 ``_yaml_cache``，
          若需热更 yaml 须另行清理）。

        与 ``_reset_instance()`` 的区别：
        - ``_reset_instance``：销毁单例对象，下次 ``ServerConfig()`` 重建；
          已被调用方持有的 ``config`` 引用仍指向旧对象（旧字段）。
        - ``reload``：复用 module-level 单例对象，调用方持有的 ``config``
          引用仍然有效，字段值随之更新；推荐路径。

        注意：``ConfigManager.get()`` 为保证热重载回滚一致性以 ``_values``
        缓存优先（2026-06-13 回归修复后不再每次直查 ``os.environ``），故
        reload 必须先让底层 ConfigManager 走带值域校验的 ``load_all()``
        重读 env/yaml，否则本方法"重新读 env"的契约失效（setenv / SIGHUP
        后 reload 读到陈旧缓存）。runtime_overrides 键在 ``load_all()``
        中保留，不会被刷掉。

        线程安全：复用 ``_init_lock`` 与 ``__init__`` 串行。
        """
        with self._init_lock:
            get_config().load_all()
            self._load_from_env()
            self._validate()

    _DEFAULT_CORS_ORIGINS = [
        "http://localhost:3000",
        "http://127.0.0.1:3000",
        "http://localhost:5173",
        "http://127.0.0.1:5173",
        "http://localhost:8000",
        "http://127.0.0.1:8000",
        # Tauri dev: src-tauri/tauri.conf.json -> devUrl = http://localhost:1420
        "http://localhost:1420",
        "http://127.0.0.1:1420",
        # Tauri prod: Windows uses HTTP scheme via asset protocol (http://tauri.localhost)
        # macOS/Linux uses custom tauri:// scheme; older builds may surface https://tauri.localhost.
        # 漏 http://tauri.localhost 会让 Win 上打包后的 Tauri preflight 全 400，登录直接失败。
        "http://tauri.localhost",
        "https://tauri.localhost",
        "tauri://localhost",
    ]

    # Dev 环境兜底 regex: localhost / 127.0.0.1 任意端口 + tauri origin.
    # 仅 MT_ENV != production 时启用; 生产环境必须显式配 MT_WEB_CORS_ORIGIN_REGEX.
    _DEV_CORS_REGEX = (
        r"^(https?://(localhost|127\.0\.0\.1)(:\d+)?"
        r"|https?://tauri\.localhost"
        r"|tauri://localhost)$"
    )

    def _parse_cors_origin_regex(self, env_value: str) -> str | None:
        if env_value:
            try:
                re.compile(env_value)
            except re.error as exc:
                logger.error(
                    f"MT_WEB_CORS_ORIGIN_REGEX 编译失败 ({exc}), 忽略此设置. "
                    f"生产环境请检查正则语法; dev 环境会回退到默认 localhost 放行规则."
                )
                # 编译失败时, dev 仍走默认放行(尽量不影响开发); prod 直接 None(严格)
                return None if self.is_production else self._DEV_CORS_REGEX
            return env_value
        if self.is_production:
            return None
        return self._DEV_CORS_REGEX

    def _parse_cors_origins(self, env_value: str) -> list[str]:
        if not env_value:
            if self.is_production:
                logger.error(
                    "MT_WEB_CORS_ORIGINS not set in production! "
                    "Frontend will NOT be able to connect. "
                    "Set MT_WEB_CORS_ORIGINS to the frontend origin (e.g. 'http://localhost:5173')"
                )
                return []
            return list(self._DEFAULT_CORS_ORIGINS)
        origins = [o.strip() for o in env_value.split(",") if o.strip()]
        if not origins:
            if self.is_production:
                logger.warning("MT_WEB_CORS_ORIGINS is empty in production, using empty list")
                return []
            logger.warning("MT_WEB_CORS_ORIGINS is empty, using defaults")
            return list(self._DEFAULT_CORS_ORIGINS)
        if "*" in origins:
            logger.warning(
                "MT_WEB_CORS_ORIGINS contains wildcard '*'. "
                "CORS allow_credentials will be disabled because browsers reject "
                "allow_credentials=True + allow_origins=['*']. "
                "For production, specify explicit origins instead."
            )
            self._cors_allow_credentials = False
        return origins

    @staticmethod
    def _detect_multi_worker() -> bool:
        if env_int("WEB_CONCURRENCY", 0) > 1:
            return True
        return bool(env_str("GUNICORN_PID"))

    def _validate(self) -> None:
        if self.require_auth and not self.has_api_key and not self._jwt_secret_explicitly_set:
            raise RuntimeError(
                "安全配置错误：认证已启用 (MT_WEB_REQUIRE_AUTH=true)，"
                "但未配置 MT_WEB_API_KEY 或 MT_WEB_JWT_SECRET 环境变量。"
                "请设置其中之一，或显式设置 MT_WEB_REQUIRE_AUTH=false 禁用认证。"
            )
        # H5 修复（收紧版）：默认禁止自动生成 JWT secret，仅当 MT_ENV 显式
        # 在 {dev,test,ci,local} 白名单内才允许。
        #
        # 旧实现仅在 ``is_production`` 时拒绝自动生成，但 ``MT_ENV`` 留空、
        # staging、prod-canary 等场景都会绕过检查——同样会让重启 = 全员
        # 强制登出，错过交易时段的紧急干预窗口（平仓 / 反手 / 急停）。
        #
        # 即使 MT_WEB_API_KEY 已设，JWT 仍会被 ``/api/auth/login`` 流程使用，
        # 故必须独立要求 JWT_SECRET 显式持久化。
        _dev_envs = {"dev", "development", "test", "testing", "ci", "local"}
        _env_label = _env_str("env.name", "").lower()
        _is_dev_like = _env_label in _dev_envs
        if self.require_auth and not self._jwt_secret_explicitly_set and not _is_dev_like:
            raise RuntimeError(
                "安全配置错误：未显式配置 MT_WEB_JWT_SECRET 环境变量。"
                f"当前 MT_ENV={_env_label!r}（非开发环境白名单）。"
                "若使用自动生成的随机密钥，重启会让所有 session 失效，"
                "用户在交易时段会被强制登出、可能错过紧急干预窗口（平仓/反手/急停）。"
                "请设置 MT_WEB_JWT_SECRET 环境变量（≥32 字符）以保证 session 跨重启稳定，"
                "或显式将 MT_ENV 设置为 dev/test/ci/local 之一以承认风险（仅限非生产用途）。"
            )
        if not self._jwt_secret_explicitly_set and self._detect_multi_worker():
            raise RuntimeError(
                "安全配置错误：检测到多 worker 部署（WEB_CONCURRENCY 或 GUNICORN_PID 已设置），"
                "但未配置 MT_WEB_JWT_SECRET 环境变量。"
                "多 worker 环境下每个 worker 会生成不同的 JWT 密钥，"
                "导致会话随机失效。请设置 MT_WEB_JWT_SECRET 环境变量。"
            )
        if self.is_production and not self.require_auth:
            allow_no_auth = _env_str("web.allow_no_auth_in_prod", "").lower() in (
                "true",
                "1",
                "yes",
            )
            if not allow_no_auth:
                raise RuntimeError(
                    "安全配置错误：生产环境 (MT_ENV=production) 禁用了认证 "
                    "(MT_WEB_REQUIRE_AUTH=false)。所有写操作（平仓、反手、紧急停止）"
                    "将无需任何凭证即可执行。如确需禁用，请设置 "
                    "MT_WEB_ALLOW_NO_AUTH_IN_PROD=true 显式确认。"
                )
            logger.warning(
                "生产环境认证已禁用 (MT_WEB_REQUIRE_AUTH=false)。"
                "所有写操作（平仓、反手、紧急停止）将无需任何凭证即可执行。"
                "请确认这是预期行为。"
            )

    @property
    def auth_enabled(self) -> bool:
        return self.require_auth and (self.has_api_key or self._jwt_secret_explicitly_set)

    def verify_api_key(self, provided_key: str) -> bool:
        if not self._api_key_hash or not provided_key:
            return False
        provided_hash = hashlib.sha256(provided_key.encode()).hexdigest()
        return hmac.compare_digest(provided_hash, self._api_key_hash)

    @property
    def api_key_fingerprint(self) -> str | None:
        """当前 API key 的 SHA256 指纹（F-032）。

        供 WS 长连接周期 re-auth 比对建链时指纹：reload() 轮换 API key 后,
        旧 key 建成的 api_client 会话在 ≤ re-auth 间隔内被判定失效。
        """
        return self._api_key_hash

    @property
    def cors_allow_credentials(self) -> bool:
        return self._cors_allow_credentials

    @property
    def cors_origin_regex_compiled(self) -> re.Pattern[str] | None:
        return self._cors_origin_regex_compiled

    def is_origin_allowed(self, origin: str) -> bool:
        """同时考虑 cors_origins 白名单和 cors_origin_regex 兜底.

        WebSocket Origin 校验 (app.py) 和单测用. CORSMiddleware 内部自己处理 HTTP 流.
        """
        if not origin:
            return False
        if "*" in self.cors_origins:
            return True
        if origin in self.cors_origins:
            return True
        rx = self._cors_origin_regex_compiled
        return bool(rx is not None and rx.fullmatch(origin))

    @classmethod
    def _reset_instance(cls) -> None:
        with cls._init_lock:
            cls._instance = None


config = ServerConfig()
