import asyncio
import hashlib
import hmac
import logging
import os
import secrets
import threading
import time
import weakref
from collections import deque
from dataclasses import dataclass, field
from typing import Any, ClassVar

from my_trader_pkg import terminal_auth_state
from my_trader_pkg.env_utils import env_int, env_str

from fastapi import Depends, HTTPException, Request
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware

pyjwt: Any
try:
    import jwt as _pyjwt

    pyjwt = _pyjwt
except ImportError:
    pyjwt = None

try:
    from .config import config
except ImportError:
    from web_monitor.config import config

logger = logging.getLogger(__name__)

try:
    import bcrypt

    BCRYPT_AVAILABLE = True
except ImportError:
    BCRYPT_AVAILABLE = False
    # BUG-11 复核 (2026-06-12): fallback 是 PBKDF2-HMAC-SHA256 600k 轮
    # (恰为 OWASP 当前推荐), 不是裸 SHA-256; 旧文案误导运维以为存在安全降级。
    # 算法由"服务器是否装了 bcrypt"在启动期决定 + 验证按存储哈希前缀分派,
    # 攻击者无法诱导走任一路径; 哈希每次启动从环境变量重算, 无持久化错配。
    logger.warning(
        "bcrypt 未安装，回退到 PBKDF2-HMAC-SHA256 (600k 轮，OWASP 推荐强度)。"
        "如需 bcrypt: pip install bcrypt"
    )


_SHA256_ITERATIONS = 600000


def _verify_password(password: str, password_hash: str) -> bool:
    if BCRYPT_AVAILABLE and password_hash.startswith("$2"):
        return bcrypt.checkpw(password.encode(), password_hash.encode())
    if password_hash.startswith("pbkdf2:"):
        parts = password_hash.split(":", 2)
        if len(parts) != 3:
            logger.error("PBKDF2 密码哈希格式非法：预期 pbkdf2:salt:hash")
            return False
        _, salt, h = parts
        computed = hashlib.pbkdf2_hmac(
            "sha256", password.encode(), salt.encode(), _SHA256_ITERATIONS
        ).hex()
        return hmac.compare_digest(computed, h)
    logger.error("密码哈希格式不受支持，必须使用 bcrypt 或 pbkdf2 格式")
    return False


@dataclass
class User:
    username: str
    role: str = "viewer"
    permissions: set[str] = field(default_factory=lambda: {"read"})
    # P1-27：发行态首启 admin 必须改密；True 时中间件只放行改密/登出/me 等白名单。
    must_change: bool = False

    @property
    def can_write(self) -> bool:
        return "write" in self.permissions

    @property
    def can_trade(self) -> bool:
        return "trade" in self.permissions

    @property
    def can_control_strategy(self) -> bool:
        return "strategy_control" in self.permissions

    @property
    def is_admin(self) -> bool:
        return self.role == "admin"


_KNOWN_ROLES = {"admin", "trader", "operator", "viewer"}

ROLE_PERMISSIONS: dict[str, set[str]] = {
    "admin": {"read", "write", "trade", "strategy_control", "admin"},
    "trader": {"read", "write", "trade"},
    "operator": {"read", "strategy_control"},
    "viewer": {"read"},
}


USERS: dict[str, dict] = {}
_USERS_LOCK = threading.Lock()
# P1-27（审计 C-2）：auth_state.json 存在但损坏/版本不符时的 fail-closed 标记；
# 置位后拒绝登录、对既有会话按 must_change 处理，绝不回落明文引导密码。
_AUTH_STATE_ERROR: str | None = None


def _validate_password(password: object, *, source: str) -> str | None:
    """校验发行凭证最低强度，避免首启使用可猜短口令。"""
    if not isinstance(password, str):
        logger.warning("%s 密码不是字符串，跳过用户", source)
        return None
    min_length = max(12, env_int("MT_PASSWORD_MIN_LENGTH", 12))
    if len(password) < min_length or not password.strip():
        logger.warning("%s 密码长度不足（至少 %d 个字符），跳过用户", source, min_length)
        return None
    return password


def _hash_password(password: str) -> str:
    """计算密码哈希。**不缓存**。

    曾经的实现把 `sha256(password)` 作为 cache key、原 hash 作为 value 存在模块字典里：
      1. 破坏 bcrypt 的 per-password 随机 salt —— 跨用户相同密码会产生相同 hash，
         一次离线暴破即可命中多账户。
      2. 攻击者 dump 进程内存即可拿到所有曾经使用过的密码 sha256 + 对应 bcrypt hash，
         弱密码可被 rainbow table 反推。
      3. 无锁的 check-then-set 在多线程下还会 race。
    本函数只在 _init_default_users / reload_users 这种启动/热加载路径上跑，
    总共只调用 2~N 次（admin/viewer），bcrypt 慢是设计目的，不需要任何缓存。
    """
    if BCRYPT_AVAILABLE:
        return bcrypt.hashpw(password.encode(), bcrypt.gensalt(rounds=12)).decode()
    salt = secrets.token_hex(16)
    h = hashlib.pbkdf2_hmac("sha256", password.encode(), salt.encode(), _SHA256_ITERATIONS).hex()
    return f"pbkdf2:{salt}:{h}"


def _build_users_table() -> dict[str, dict]:
    """从环境变量构造用户表。不获取锁，由调用方负责。

    环境变量:
    - MT_ADMIN_PASSWORD / MT_WEB_TRADER_PASSWORD / MT_WEB_OPERATOR_PASSWORD / MT_WEB_VIEWER_PASSWORD
      定义内置用户的密码。密码为空或未设置则跳过对应用户。
    - MT_WEB_USERS_JSON: 可选 JSON 字符串，定义额外用户:
      ``'{"user1": {"password": "pw", "role": "trader"}}'``
      角色必须是 admin/trader/operator/viewer 之一。
    """
    new_users: dict[str, dict] = {}
    builtin_roles = [
        ("admin", "MT_ADMIN_PASSWORD"),
        ("trader", "MT_WEB_TRADER_PASSWORD"),
        ("operator", "MT_WEB_OPERATOR_PASSWORD"),
        ("viewer", "MT_WEB_VIEWER_PASSWORD"),
    ]
    # P1-14 修复 (2026-06-12): extra_json 在循环外读取一次,
    # 避免每次迭代重复访问环境变量, 也防止 builtin_roles 为空时 NameError.
    extra_json = env_str("MT_WEB_USERS_JSON", "")
    for username, env_key in builtin_roles:
        # 环境原值与校验结果分用两名：校验返回 ``str | None``，若复用同一变量，
        # mypy 会按首次赋值（``env_str`` → ``str``）定型，于是 ``else`` 分支被判
        # unreachable、赋值本身报 [assignment]（两个症状同一根因）。
        pw_env = env_str(env_key, "")
        pw = _validate_password(pw_env, source=env_key)
        if pw is not None:
            new_users[username] = {
                "password_hash": _hash_password(pw),
                "role": username,
                "permissions": ROLE_PERMISSIONS.get(username, {"read"}),
            }
        else:
            logger.info("%s 未设置，%s 用户不可用", env_key, username)

    if extra_json.strip():
        try:
            extra = _json.loads(extra_json)
        except _json.JSONDecodeError as e:
            logger.error("MT_WEB_USERS_JSON 解析失败: %s", e)
        else:
            for username, cfg in extra.items():
                if not isinstance(username, str) or not username.strip():
                    continue
                if not isinstance(cfg, dict):
                    continue
                pw_raw = cfg.get("password", "")
                pw_raw = _validate_password(pw_raw, source=f"MT_WEB_USERS_JSON:{username}")
                if pw_raw is None:
                    logger.warning("MT_WEB_USERS_JSON 用户 %s 无密码，跳过", username)
                    continue
                role = cfg.get("role", "viewer")
                if role not in _KNOWN_ROLES:
                    logger.warning(
                        "MT_WEB_USERS_JSON 用户 %s 角色 %s 无效，回退为 viewer", username, role
                    )
                    role = "viewer"
                new_users[username] = {
                    "password_hash": _hash_password(pw_raw),
                    "role": role,
                    "permissions": ROLE_PERMISSIONS.get(role, {"read"}),
                }
    # 已配置的发行状态必须可信；构建失败显式抛给锁内安装入口，不冒空用户表。
    state_users = terminal_auth_state.load_users()
    state_path = terminal_auth_state.state_file_path()
    if state_path is not None and "admin" in new_users and "admin" not in state_users:
        raise terminal_auth_state.AuthStateCorruptError(
            f"首启改密状态缺少 admin 记录: {state_path}"
        )

    # P1-27：首启改密状态覆盖明文引导密码（auth_state.json 是改密后的权威源）：
    # - 有 password_hash → 用它（并带 must_change 标记），credentials.env 旧明文不再有效；
    # - 无 hash 但有 must_change → 只标记既有用户，密码仍取环境/预设引导值。
    for username, rec in state_users.items():
        current = new_users.get(username)
        role = str(rec.get("role") or (current or {}).get("role") or "viewer")
        if role not in _KNOWN_ROLES:
            role = str((current or {}).get("role") or "viewer")
        password_hash = rec.get("password_hash")
        if isinstance(password_hash, str) and password_hash.strip():
            new_users[username] = {
                "password_hash": password_hash.strip(),
                "role": role,
                "permissions": ROLE_PERMISSIONS.get(role, {"read"}),
                "must_change": bool(rec.get("must_change")),
            }
        elif current is not None and rec.get("must_change"):
            current["must_change"] = True
    return new_users


def _install_users_locked() -> None:
    """调用者持用户锁；失败原子清空旧表并保留错误状态，不能回落引导凭据。"""
    global USERS, _users_initialized, _AUTH_STATE_ERROR
    try:
        new_users = _build_users_table()
    except terminal_auth_state.AuthStateCorruptError as e:
        USERS = {}
        _AUTH_STATE_ERROR = str(e)
        logger.critical("首启改密状态不可用，禁用用户表（fail-closed）: %s", e)
    else:
        USERS = new_users
        _AUTH_STATE_ERROR = None
    _users_initialized = True


def _init_default_users() -> None:
    """构建并原子安装用户表，自带锁。可独立调用（如显式重载）。"""
    with _USERS_LOCK:
        _install_users_locked()


def reload_users() -> None:
    """运行时重新加载用户配置（从环境变量）。

    线程安全，可在 SIGHUP 信号处理器中调用。
    """
    _init_default_users()
    logger.info(f"用户配置已重新加载，共 {len(USERS)} 个用户")


_users_initialized = False


def _ensure_users_initialized() -> None:
    """首次调用时初始化用户表。线程安全，避免重复构建。

    注意：必须在持锁状态下完成构建+写入，否则两个线程会同时构建。
    共用锁内安装入口，避免重入 _init_default_users() 的锁及错误状态安装分叉。
    """
    with _USERS_LOCK:
        if _users_initialized:
            return
        _install_users_locked()


def _create_jwt_token(payload: dict, secret: str, expire_minutes: int) -> str:
    """使用 PyJWT 库创建 JWT 令牌。PyJWT 是必须依赖。"""
    now = int(time.time())
    payload = {
        **payload,
        "jti": secrets.token_urlsafe(16),
        "iat": now,
        "nbf": now,
        "exp": now + expire_minutes * 60,
        "iss": "huaxin-monitor",
        "aud": "huaxin-monitor",
    }

    if pyjwt is None:
        raise RuntimeError("PyJWT is required for JWT token creation but not installed")

    return pyjwt.encode(payload, secret, algorithm="HS256")


# JTI 撤销列表（仅记录被显式撤销的 token）。
# 旧实现把"看到过"等同于"已使用"，结果合法的 session token 第一次请求后
# 就被自己加入缓存、第二次请求被判作 replay 拒掉，整个会话挂掉。Session JWT 的
# 重放保护应当依赖 ``exp`` + HTTPS + 短 TTL，而不是单次使用。
# 这里改成"显式撤销列表"语义：only `revoke_jti()` 才会写入；`is_jti_revoked()`
# 在已撤销时返回 True；正常的 verify_jwt_token 不再每次写缓存。
#
# 持久化：内存 dict 作为热路径缓存，SQLite (hx_state.db) 作为持久化后端。
# Web 进程重启后从 SQLite 恢复，已注销 token 继续生效。
_JTI_REVOKED: dict[str, float] = {}
_JTI_REVOKED_LOCK = threading.Lock()
_JTI_REVOKED_MAX_SIZE = 10000
# W-07 修复：SQLite 写入失败时的内存兜底，_load_revoked_jtis 启动时会从中恢复
_JTI_REVOKED_FALLBACK: dict[str, float] = {}
_JTI_PERSISTENCE_ERROR: str | None = None
# W-08 修复：JTI 撤销记录最小保留期（30 天），即使旧 token 缺 exp 也至少保留此时长
_JTI_RETENTION_SECONDS = 30 * 86400
# 24H-003 (2026-08-17)：驱逐仍有效(未过期)撤销条目的累计计数 ——
# 上限驱逐意味着「已登出 token 在自然过期前复活」, 属安全事件必须可观测。
_JTI_EVICTED_LIVE_TOTAL = 0

import contextlib
import json as _json

_JTI_LOADED = False
_JTI_LOAD_LOCK = threading.Lock()


class AuthPersistenceError(RuntimeError):
    """高风险认证状态无法持久化时的 fail-closed 错误。"""


def _auth_persistence_required() -> bool:
    """生产且启用认证时，撤销状态不可退化为内存模式。"""

    return bool(getattr(config, "is_production", False) and getattr(config, "auth_enabled", False))


def _get_revoked_jti_repo() -> Any:
    """获取 RevokedJtiRepo.

    A-23 收敛 (2026-05-09): 项目导入约定是 ``persistence`` (python/ 已在 sys.path),
    禁止用 ``python.persistence`` 前缀 (这会导致 python/ 被识别为顶层包, 与 import
    约定冲突). 若 sys.path 未包含 python/, 兜底注入再走 ``persistence`` 单一路径.
    """
    try:
        from my_trader_pkg.engine.persistence import RevokedJtiRepo as Repo

        return Repo
    except ImportError:
        logger.debug("RevokedJtiRepo 导入 persistence 失败，注入 sys.path 重试", exc_info=True)
        pass
    # 兜底: 把 python/ 注入 sys.path 后重试 ``persistence``, 不再尝试 python.persistence.
    try:
        import sys

        _project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        _python_dir = _project_root
        if _python_dir not in sys.path:
            sys.path.insert(0, _python_dir)
        from my_trader_pkg.engine.persistence import RevokedJtiRepo as Repo

        return Repo
    except ImportError:
        logger.debug("RevokedJtiRepo 注入 sys.path 后仍导入失败，按无仓储返回 None", exc_info=True)
        pass
    return None


def _load_revoked_jtis(force: bool = False) -> None:
    """从 SQLite 加载所有活跃的 JTI 撤销记录到内存缓存。

    替代旧实现中基于 JSON 文件的 ``jti_revoked.json``。
    SQLite 使用 WAL + fsync，比 JSON 文件写入更可靠。

    Parameters
    ----------
    force : bool
        若为 True，即使已加载过也会强制从 SQLite 重新加载。
        用于测试模拟进程重启场景。
    """
    global _JTI_REVOKED, _JTI_LOADED, _JTI_PERSISTENCE_ERROR
    if _JTI_LOADED and not force:
        return
    _JTI_PERSISTENCE_ERROR = None
    Repo = _get_revoked_jti_repo()
    if Repo is None:
        _JTI_PERSISTENCE_ERROR = "RevokedJtiRepo unavailable"
        logger.warning(
            "无法导入 persistence.RevokedJtiRepo，JTI 撤销持久化不可用。"
            "已注销 token 在重启后将恢复有效。"
        )
        _JTI_LOADED = True
        return
    try:
        loaded = Repo.load_all_active()
        with _JTI_REVOKED_LOCK:
            _JTI_REVOKED.update(loaded)
        if loaded:
            logger.info(f"已从 SQLite 加载 {len(loaded)} 条 JTI 撤销记录")
        else:
            logger.debug("SQLite 中无活跃 JTI 撤销记录")
    except Exception as e:
        _JTI_PERSISTENCE_ERROR = f"load revoked JTI failed: {e}"
        logger.warning(
            f"从 SQLite 加载 JTI 撤销记录失败: {e}。"
            f"已注销 token 在重启后将恢复有效。请检查数据库文件权限和路径。"
        )
    # W-07 修复：从内存兜底 dict 恢复上次 SQLite 写入失败的撤销记录
    with _JTI_REVOKED_LOCK:
        if _JTI_REVOKED_FALLBACK and not (_auth_persistence_required() and _JTI_PERSISTENCE_ERROR):
            recovered = {k: v for k, v in _JTI_REVOKED_FALLBACK.items() if v > time.time()}
            if recovered:
                _JTI_REVOKED.update(recovered)
                logger.info(f"已从 _JTI_REVOKED_FALLBACK 恢复 {len(recovered)} 条 JTI 撤销记录")
            _JTI_REVOKED_FALLBACK.clear()
    _JTI_LOADED = True


def _ensure_jtis_loaded() -> None:
    """确保 JTI 撤销记录已从 SQLite 加载（懒加载，线程安全）。"""
    global _JTI_LOADED
    if _JTI_LOADED:
        return
    with _JTI_LOAD_LOCK:
        if not _JTI_LOADED:
            _load_revoked_jtis()


def _persist_revoked_jtis() -> None:
    """持久化所有 JTI 撤销记录。旧实现写 JSON 文件，现在仅作兼容性保留。
    实际持久化已经通过 :func:`revoke_jti` → ``RevokedJtiRepo.add`` 完成，
    此函数为空操作以避免双重写入。
    """


_PURGE_INTERVAL = 3600.0  # 每小时清理一次过期撤销记录
_last_jti_purge: float = time.time()


def _maybe_purge_expired_jtis() -> None:
    """定期清理 SQLite 中已过期的 JTI 撤销记录。"""
    global _last_jti_purge
    now = time.time()
    if now - _last_jti_purge < _PURGE_INTERVAL:
        return
    _last_jti_purge = now
    try:
        Repo = _get_revoked_jti_repo()
        if Repo is not None:
            purged = Repo.purge_expired()
            if purged > 0:
                logger.debug(f"清理了 {purged} 条过期 JTI 撤销记录")
        # 同步清理内存中已过期的
        with _JTI_REVOKED_LOCK:
            expired = [k for k, v in _JTI_REVOKED.items() if v < now]
            for k in expired:
                _JTI_REVOKED.pop(k, None)
    except Exception as e:
        logger.debug(f"JTI 定时清理异常: {e}")


def is_jti_revoked(jti: str) -> bool:
    """token 是否已被显式撤销（如 logout / 管理员强制下线）。"""
    if not jti:
        return False
    _ensure_jtis_loaded()
    _maybe_purge_expired_jtis()
    now = time.time()
    with _JTI_REVOKED_LOCK:
        # 顺手清理已过期撤销记录，避免无限增长
        if len(_JTI_REVOKED) > _JTI_REVOKED_MAX_SIZE:
            expired = [k for k, v in _JTI_REVOKED.items() if v < now]
            for k in expired:
                _JTI_REVOKED.pop(k, None)
            # F-031: 只清过期条目封不住 —— 30 天保留期内批量 refresh 可让
            # 未过期条目持续累积, dict 无界。清完过期仍超上限时按 effective_exp
            # 从早到晚淘汰(对被撤销 token 的影响最小), 使上限成为真实硬上限。
            if len(_JTI_REVOKED) > _JTI_REVOKED_MAX_SIZE:
                oldest = sorted(_JTI_REVOKED.items(), key=lambda kv: kv[1])[
                    : len(_JTI_REVOKED) - _JTI_REVOKED_MAX_SIZE
                ]
                # 24H-003 (2026-08-17): 驱逐仍有效的撤销条目 = 对应 token 在
                # 自然过期前复活, 必须计数 + 告警可观测, 不得静默。
                _live_evicted = [k for k, v in oldest if v > now]
                if _live_evicted:
                    global _JTI_EVICTED_LIVE_TOTAL
                    _JTI_EVICTED_LIVE_TOTAL += len(_live_evicted)
                    logger.warning(
                        "JTI 撤销表超限: 驱逐了 %d 条仍有效的撤销记录, "
                        "对应 token 在自然过期前恢复有效 (累计 %d) —— "
                        "请检查 jwt 刷新频率或调大 _JTI_REVOKED_MAX_SIZE",
                        len(_live_evicted),
                        _JTI_EVICTED_LIVE_TOTAL,
                    )
                for k, _ in oldest:
                    _JTI_REVOKED.pop(k, None)
        return jti in _JTI_REVOKED


def revoke_jti(jti: str, exp: float) -> None:
    """把指定 jti 标记为已撤销，TTL 对齐 token exp 声明。

    写入 SQLite（持久化）+ 内存 dict（热路径缓存）。调用路径：
    - logout → POST /api/auth/logout
    - refresh token → 旧 jti 撤销换新

    W-07 修复：SQLite 写入失败后等待 0.5s 重试 1 次，重试仍失败则
    记录到 _JTI_REVOKED_FALLBACK dict，日志级别升级到 error。
    W-08 修复：撤销记录至少保留 30 天（_JTI_RETENTION_SECONDS），
    即使旧 token 缺 exp 也不会过短。
    """
    if not jti:
        return
    now = time.time()
    # 24H-003 (2026-08-17)：带 exp 的 token 在自然过期后已不可能通过 exp 校验,
    # 撤销条目强制保留 30 天只会无谓占表 —— 高频 refresh 下 30 天内必然突破
    # _JTI_REVOKED_MAX_SIZE 并驱逐仍有效的撤销条目(已登出 token 复活)。
    # 改为: 带 exp → 按 token exp 过期(撤销只需覆盖 token 有效窗口);
    # 缺 exp → 保持 W-08 的 30 天下限不变。
    effective_exp = (
        min(exp, now + _JTI_RETENTION_SECONDS) if exp > 0 else now + _JTI_RETENTION_SECONDS
    )
    with _JTI_REVOKED_LOCK:
        _JTI_REVOKED[jti] = effective_exp
    # SQLite 持久化：保证 Web 进程重启后已注销 token 仍然被拒绝
    try:
        Repo = _get_revoked_jti_repo()
        if Repo is not None:
            Repo.add(jti, effective_exp)
        else:
            if _auth_persistence_required():
                raise AuthPersistenceError("生产认证启用但 RevokedJtiRepo 不可用")
            logger.warning(f"JTI {jti[:8]}... 撤销仅内存（重启后丢失）：无法导入 RevokedJtiRepo")
    except Exception as e:
        # W-07 修复：首次写入失败后重试 1 次
        # BUG-004 修复（2026-06-14）：移除 time.sleep(0.5)，改为立即重试。
        # revoke_jti 是同步函数，若被 logout / refresh 等 async 路由直接调用
        # （未经 to_thread），time.sleep(0.5) 会阻塞调用线程乃至事件循环 0.5s。
        # 注：本进程内的撤销有效性不依赖 SQLite —— 上方已无条件先写 _JTI_REVOKED
        # （is_jti_revoked 即读它），SQLite 仅作重启后持久化。SQLite WAL 下写入
        # 冲突通常是短暂锁竞争，立即重试成功率较高；若仍失败则落 fallback dict。
        logger.warning(f"JTI 撤销 SQLite 写入失败，立即重试: {e}")
        try:
            Repo = _get_revoked_jti_repo()
            if Repo is not None:
                Repo.add(jti, effective_exp)
            else:
                if _auth_persistence_required():
                    raise AuthPersistenceError("生产认证启用但 RevokedJtiRepo 不可用")
                logger.error(f"JTI {jti[:8]}... 撤销仅内存（重启后丢失）：无法导入 RevokedJtiRepo")
                with _JTI_REVOKED_LOCK:
                    _JTI_REVOKED_FALLBACK[jti] = effective_exp
        except Exception as e2:
            # W-07 修复：重试仍失败，记录到 fallback dict，日志升级到 error
            if _auth_persistence_required():
                raise AuthPersistenceError(f"生产认证 JTI 撤销持久化失败: {e2}") from e2
            logger.error(f"JTI 撤销 SQLite 写入重试仍失败: {e2}，已记录到 _JTI_REVOKED_FALLBACK")
            with _JTI_REVOKED_LOCK:
                _JTI_REVOKED_FALLBACK[jti] = effective_exp


def init_auth() -> bool:
    """显式初始化认证模块（应在 Web Monitor 启动时调用）。

    执行：
    1. 从 SQLite 加载 JTI 撤销记录（懒加载的显式触发点）
    2. 初始化用户表

    Returns True 表示 JTI 持久化可用，False 表示仅内存模式。
    """
    _ensure_jtis_loaded()
    _ensure_users_initialized()

    Repo = _get_revoked_jti_repo()
    if Repo is not None and _JTI_PERSISTENCE_ERROR is None:
        logger.info("认证模块已初始化（JTI 撤销持久化可用）")
        return True
    else:
        logger.warning("认证模块已初始化（JTI 撤销仅内存模式——重启后已注销 token 将恢复有效）")
        return False


def _report_auth_failure(username: str, reason: str) -> None:
    """R5-01 (2026-09-20): 登录失败上报 SecurityEventAuditor（fail-safe，惰性装配）。

    不携带密码/哈希等任何秘密；auditor 自带滑动窗口暴力破解检测（超阈值升 CRITICAL）。
    """
    try:
        from my_trader_pkg.audit import get_security_event_auditor

        get_security_event_auditor().report_auth_failure(
            source="web_login", username=username, reason=reason
        )
    except Exception:
        logger.debug("security_audit report_auth_failure error", exc_info=True)


def _report_jwt_event(event_type: str, username: str, detail: str) -> None:
    """R5-01 (2026-09-20): JWT 校验失败上报 SecurityEventAuditor（fail-safe，惰性装配）。"""
    try:
        from my_trader_pkg.audit import get_security_event_auditor

        get_security_event_auditor().report_jwt_event(
            event_type=event_type, username=username, detail=detail
        )
    except Exception:
        logger.debug("security_audit report_jwt_event error", exc_info=True)


def verify_jwt_token(token: str) -> dict | None:
    """验证 JWT 令牌。PyJWT 是必须依赖。"""
    if not config.jwt_secret:
        # audit v6 B-07: jwt_secret 为空时记录 CRITICAL 告警（仅首次）
        if not getattr(verify_jwt_token, "_empty_secret_warned", False):
            logger.critical(
                "JWT secret 未配置！所有认证请求将被拒绝。"
                "请在 web_monitor.yaml 中设置 jwt_secret 或通过环境变量 MT_WEB_JWT_SECRET 提供。"
            )
            verify_jwt_token._empty_secret_warned = True  # type: ignore[attr-defined]
        return None

    if pyjwt is None:
        logger.error("PyJWT is required for JWT verification but not installed")
        return None

    try:
        payload = pyjwt.decode(
            token,
            config.jwt_secret,
            algorithms=["HS256"],
            issuer="huaxin-monitor",
            audience="huaxin-monitor",
        )
        jti = payload.get("jti")
        if jti and is_jti_revoked(jti):
            logger.warning(f"JWT jti revoked: {jti}")
            _report_jwt_event("revoked", payload.get("sub", ""), f"jti={jti}")
            return None
        return payload
    except pyjwt.ExpiredSignatureError:
        logger.warning("JWT token expired (401)")
        _report_jwt_event("expired", "", "signature expired")
        return None
    except pyjwt.InvalidTokenError as e:
        logger.warning(f"JWT token invalid (401): {e}")
        _report_jwt_event("invalid", "", type(e).__name__)
        return None
    except Exception as e:
        logger.warning(f"JWT decode failed (401): {type(e).__name__}: {e}")
        _report_jwt_event("decode_failed", "", type(e).__name__)
        return None


_DUMMY_HASH: str | None = None


def _get_dummy_hash() -> str:
    global _DUMMY_HASH
    if _DUMMY_HASH is None:
        _DUMMY_HASH = _hash_password("dummy_password_never_used")
    return _DUMMY_HASH


class AccountLockedError(Exception):
    """登录被拒**只因账号锁定**（≠ 凭据错误）。

    携带剩余锁定秒数，供 app 级异常处理器回 429 并让前端展示真实原因。
    """

    def __init__(self, username: str, remaining_sec: int) -> None:
        self.username = username
        self.remaining_sec = max(1, int(remaining_sec))
        super().__init__(f"account locked: {self.username} ({self.remaining_sec}s)")


def authenticate_user(username: str, password: str) -> User | None:
    _ensure_users_initialized()
    if _AUTH_STATE_ERROR is not None:
        logger.error("首启改密状态损坏：拒绝所有登录（fail-closed），等待删除状态文件重走首启")
        return None

    if not password or not password.strip():
        return None

    # 关键：先做 lockout 检查，再做 bcrypt verify。
    # 旧实现把 lockout 检查放在 user_record 之后，所以未知用户的请求每次
    # 都要跑一次 ~250ms 的 bcrypt（防时序探测，方向是对的），但完全
    # 不受锁定保护 —— 攻击者用大量随机用户名持续打 /login 可耗光 CPU。
    # 把锁定检查前置后，未知用户也在锁定窗口内被拒。
    lockout = _account_lockout_status(username)
    if lockout is not None:
        remaining = int(lockout)
        logger.warning(f"Account locked for {remaining}s due to too many failed attempts")
        # 仍然消耗一次 dummy hash，避免"锁定状态"在响应时间上可被探测。
        _verify_password(password, _get_dummy_hash())
        _report_auth_failure(username, "account_locked")
        # 2026-12-02 现场：旧实现与「密码错误」一样返回 None，上层只能回 401
        # Invalid credentials，把「账号被锁」伪装成「密码错」，用户反复试错直到锁更久。
        # 这里改为抛出可区分的异常，由 app 级异常处理器映射成 429 + 剩余秒数
        # （不改 web_monitor/routers/api.py —— 它是契约闭环来源，改它会触发
        #  SOURCE_SHA_DRIFT 的已审核刷新流程）。
        raise AccountLockedError(username, remaining)

    with _USERS_LOCK:
        user_record = USERS.get(username)
    if not user_record:
        _verify_password(password, _get_dummy_hash())
        _record_failed_login(username)
        _report_auth_failure(username, "unknown_user")
        return None

    stored_hash = user_record.get("password_hash")
    if not stored_hash or not stored_hash.strip():
        logger.warning("用户密码哈希未配置，拒绝登录（请设置环境变量）")
        return None

    if not _verify_password(password, stored_hash):
        _record_failed_login(username)
        _report_auth_failure(username, "bad_password")
        return None

    _clear_failed_logins(username)

    return User(
        username=username,
        role=user_record["role"],
        permissions=user_record["permissions"],
        must_change=bool(user_record.get("must_change")),
    )


def auth_state_error() -> str | None:
    """P1-27：状态文件损坏时的可操作错误文案（None 表示状态正常）。"""
    _ensure_users_initialized()
    return _AUTH_STATE_ERROR


def must_change_required(username: str) -> bool:
    """P1-27：该用户当前是否处于「首登必须改密」状态（登录/刷新响应给前端信号）。

    状态文件损坏时返回 True（fail-closed：既有会话也按需改密处理，业务面 403）。
    """
    _ensure_users_initialized()
    if _AUTH_STATE_ERROR is not None:
        return True
    with _USERS_LOCK:
        return bool(USERS.get(username, {}).get("must_change"))


def change_password(username: str, old_password: str, new_password: str) -> str | None:
    """P1-27 改密（首启强制改密与普通改密共用）。

    返回 None 表示成功；否则返回错误码（unauthorized / bad_old_password /
    same_password / weak_password / persist_failed），由路由层映射为 4xx/5xx。
    成功后新哈希落 auth_state.json（**不存明文**）并清 must_change；内存用户表同步更新。
    **残余（审计 R-1）**：改密不撤销已签发的 JWT，也不主动断开已建立的 WS 连接 —— 旧 token/
    旧连接在过期或 logout 前仍可访问（本轮不做 token 撤销/强制下线，必要时另立需求）。
    """
    _ensure_users_initialized()
    with _USERS_LOCK:
        record = USERS.get(username)
    if record is None:
        return "unauthorized"
    stored_hash = record.get("password_hash")
    if not stored_hash or not _verify_password(old_password, stored_hash):
        _report_auth_failure(username, "bad_old_password")
        return "bad_old_password"
    if new_password == old_password:
        return "same_password"
    if _validate_password(new_password, source="change_password") is None:
        return "weak_password"
    new_hash = _hash_password(new_password)
    try:
        terminal_auth_state.record_password(username, new_hash)
    except (OSError, RuntimeError) as e:
        logger.error("改密状态持久化失败（旧密码保持有效）: %s", e)
        return "persist_failed"
    with _USERS_LOCK:
        current = USERS.get(username)
        if current is None:
            return "unauthorized"
        current["password_hash"] = new_hash
        current["must_change"] = False
    logger.info("用户 %s 改密成功（must_change 已清除）", username)
    return None


# 账户锁定状态（L10）：内存 dict（热缓存）+ SQLite 持久化。
#
# 旧实现用 ``time.monotonic`` + 内存 dict，服务器重启后锁定丢失——
# 攻击者只要能触发重启即可重置失败计数；后改为 ``time.time()``（wall-clock）
# + JSON 文件落盘。2026-08-08 安全审计残余风险修复：JSON 方案弱于 SQLite
# （无事务/并发安全/原子性仅由 os.replace 兜底），且与 JWT 撤销的 SQLite
# 持久化不一致。现将锁定状态写入 ``persistence.AccountLockoutRepo``
# （v18 schema，``account_lockout`` 表），Web 进程重启锁定状态不丢，
# 与 jti_revoked 同一致。
#
# 内存 dict 仅作热缓存（避免每次登录都查库），写穿仍同步到 SQLite。
# 多 worker / 多进程：无跨进程锁——LoginPage 经反代到单 worker 的部署
# 没问题；多 worker 时不同 worker 状态会短暂不一致（攻击者要在 N 个
# worker 上各失败 5 次才能锁满），属于"weakly consistent"——比纯内存好。
_ACCOUNT_FAILED_LOGINS: dict[str, tuple[int, float]] = {}
_ACCOUNT_FAILED_LOGINS_LOCK = threading.Lock()
_ACCOUNT_LOCKOUT_THRESHOLD = 5
_ACCOUNT_LOCKOUT_DURATION = 900.0


def _get_account_lockout_repo() -> Any:
    """获取 AccountLockoutRepo（与 RevokedJtiRepo 同导入约定，见 ``_get_revoked_jti_repo``）."""
    try:
        from my_trader_pkg.engine.persistence import AccountLockoutRepo as Repo

        return Repo
    except ImportError:
        logger.debug("AccountLockoutRepo 导入 persistence 失败，注入 sys.path 重试", exc_info=True)
        pass
    try:
        import sys

        _project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        _python_dir = _project_root
        if _python_dir not in sys.path:
            sys.path.insert(0, _python_dir)
        from my_trader_pkg.engine.persistence import AccountLockoutRepo as Repo

        return Repo
    except ImportError:
        logger.debug("AccountLockoutRepo 注入 sys.path 后仍失败，按无仓储返回 None", exc_info=True)
        pass
    return None


def _load_lockout_state() -> None:
    """启动时从 SQLite 读回未过期的锁定状态。失败则保持空 dict。"""
    Repo = _get_account_lockout_repo()
    if Repo is None:
        logger.warning("无法导入 persistence.AccountLockoutRepo，账户锁定状态将不跨重启保持。")
        return
    try:
        now = time.time()
        loaded = Repo.load_all_active(now, _ACCOUNT_LOCKOUT_DURATION)
        with _ACCOUNT_FAILED_LOGINS_LOCK:
            _ACCOUNT_FAILED_LOGINS.update(loaded)
    except Exception as e:
        logger.warning(f"加载账户锁定状态失败: {e}")


_load_lockout_state()


def _record_failed_login(username: str) -> None:
    now = time.time()
    # 定期清理 SQLite 过期锁定行（防表无界增长），节流见 _maybe_purge_expired_lockouts
    _maybe_purge_expired_lockouts()
    Repo = _get_account_lockout_repo()
    with _ACCOUNT_FAILED_LOGINS_LOCK:
        if len(_ACCOUNT_FAILED_LOGINS) > 1000:
            stale = [
                k
                for k, (c, t) in _ACCOUNT_FAILED_LOGINS.items()
                if now - t > _ACCOUNT_LOCKOUT_DURATION
            ]
            for k in stale:
                _ACCOUNT_FAILED_LOGINS.pop(k, None)
                if Repo is not None:
                    try:
                        Repo.delete(k)
                    except Exception as e:
                        logger.warning(f"删除账户锁定状态失败 ({k}): {e}")
            # audit 修复 (2026-06-18): 仅清过期条目封不住——攻击者用大量不同用户名在锁定
            # 窗口(900s)内连发登录时无条目过期，dict 会无界增长。故清完过期仍超阈值时，
            # 按 last_ts 淘汰最旧条目，使 1000 成为真实硬上限（保留最近的——对在途攻击
            # 最相关）。淘汰到 999，给本次紧接着写入的条目留出名额，确保插入后仍 <= 1000。
            # 落盘改为 SQLite 后无 O(n^2) JSON 写放大，但硬上限仍保留以防热缓存膨胀。
            if len(_ACCOUNT_FAILED_LOGINS) > 999:
                for k in sorted(_ACCOUNT_FAILED_LOGINS, key=lambda u: _ACCOUNT_FAILED_LOGINS[u][1])[
                    : len(_ACCOUNT_FAILED_LOGINS) - 999
                ]:
                    _ACCOUNT_FAILED_LOGINS.pop(k, None)
                    if Repo is not None:
                        try:
                            Repo.delete(k)
                        except Exception as e:
                            logger.warning(f"删除账户锁定状态失败 ({k}): {e}")
        count, last_ts = _ACCOUNT_FAILED_LOGINS.get(username, (0, now))
        if now - last_ts > _ACCOUNT_LOCKOUT_DURATION:
            count = 0
        count += 1
        _ACCOUNT_FAILED_LOGINS[username] = (count, now)
        if count >= _ACCOUNT_LOCKOUT_THRESHOLD:
            logger.warning(
                f"Account locked after {count} failed attempts for {_ACCOUNT_LOCKOUT_DURATION}s"
            )
        if Repo is not None:
            try:
                Repo.upsert(username, count, now)
            except Exception as e:
                logger.warning(f"持久化账户锁定状态失败 ({username}): {e}")


def _account_lockout_status(username: str) -> float | None:
    Repo = _get_account_lockout_repo()
    with _ACCOUNT_FAILED_LOGINS_LOCK:
        count, last_ts = _ACCOUNT_FAILED_LOGINS.get(username, (0, 0))
        if count < _ACCOUNT_LOCKOUT_THRESHOLD:
            return None
        # 自愈（2026-12-02 现场）：锁定状态是「进程内存 + SQLite」双份，运维按口径
        # 只清了 SQLite 行（或换了数据根）时，内存里的旧计数会让「删了库还是被锁」
        # 一直复现，必须重启后端才生效。这里在**内存判锁**的分支上回读一次事实源：
        # 库中已无该用户的有效锁定 ⇒ 以库为准立即解锁。
        if Repo is not None:
            try:
                active = Repo.load_all_active(time.time(), _ACCOUNT_LOCKOUT_DURATION)
            except Exception as e:  # 读失败不得假装已解锁（保持锁，方向保守）
                logger.warning("回读账户锁定事实源失败，保持内存判锁: %s", e)
            else:
                if username not in active:
                    _ACCOUNT_FAILED_LOGINS.pop(username, None)
                    count = 0
                    logger.info("账户锁定事实源已无该用户记录，内存锁解除: %s", username)
                else:
                    count = active[username][0]
                    last_ts = active[username][1]
        if count < _ACCOUNT_LOCKOUT_THRESHOLD:
            return None
        elapsed = time.time() - last_ts
        if elapsed > _ACCOUNT_LOCKOUT_DURATION:
            _ACCOUNT_FAILED_LOGINS.pop(username, None)
            if Repo is not None:
                try:
                    Repo.delete(username)
                except Exception as e:
                    logger.warning(f"删除账户锁定状态失败 ({username}): {e}")
            return None
        return _ACCOUNT_LOCKOUT_DURATION - elapsed


def account_lockout_remaining(username: str) -> float | None:
    """该账号当前是否被锁定：返回剩余秒数，未锁定返回 ``None``。

    公开给路由层用（2026-12-02 现场）：登录失败时必须能区分「密码错」与「账号被锁」，
    否则锁定窗口内一律回 401「用户名或密码不正确」，运维/客户会反复试错（并且每次
    继续累加计数），现场表现为「密码明明对却进不去」。
    """
    return _account_lockout_status(username)


def _clear_failed_logins(username: str) -> None:
    Repo = _get_account_lockout_repo()
    with _ACCOUNT_FAILED_LOGINS_LOCK:
        _ACCOUNT_FAILED_LOGINS.pop(username, None)
    if Repo is not None:
        try:
            Repo.delete(username)
        except Exception as e:
            logger.warning(f"删除账户锁定状态失败 ({username}): {e}")


_last_lockout_purge: float = time.time()


def _maybe_purge_expired_lockouts() -> None:
    """定期清理 SQLite 中已过期的账户锁定行，防止 account_lockout 表无界增长.

    2026-08-08 独立审计 (PR #3166) 补口：AccountLockoutRepo.purge_expired 此前为死代码，
    迁移 SQLite 后低计数/过期用户的历史行只增不删，随攻击者以大量不同用户名分散失败
    可持续累积。复用 JTI 的 _PURGE_INTERVAL 节流，每小时清理一次；与 _maybe_purge_expired_jtis
    语义一致。内存热缓存已有 1000 硬上限 + 过期淘汰，此处仅兜底 SQLite 落盘行。
    """
    global _last_lockout_purge
    now = time.time()
    if now - _last_lockout_purge < _PURGE_INTERVAL:
        return
    _last_lockout_purge = now
    try:
        Repo = _get_account_lockout_repo()
        if Repo is not None:
            purged = Repo.purge_expired(now, _ACCOUNT_LOCKOUT_DURATION)
            if purged > 0:
                logger.debug(f"清理了 {purged} 条过期账户锁定状态")
    except Exception as e:
        logger.debug(f"账户锁定定时清理异常: {e}")


def create_access_token(username: str) -> str | None:
    _ensure_users_initialized()

    if not config.jwt_secret:
        logger.warning("JWT secret not configured, cannot create token")
        return None

    with _USERS_LOCK:
        user_record = USERS.get(username)
    if not user_record:
        return None

    payload = {
        "sub": username,
        "role": user_record["role"],
    }
    return _create_jwt_token(payload, config.jwt_secret, config.jwt_expire_minutes)


def refresh_access_token(token: str) -> tuple[str | None, dict | None]:
    """刷新 JWT token：用有效的旧 token 换取新 token。

    旧 token 的 jti 会被撤销（防止继续使用），新 token 获得新的 jti 和完整 TTL。

    Returns:
        (new_token, payload) — 成功时返回新 token 和 payload。
        (None, None) — token 无效、已过期或已被撤销。
    """
    if not config.jwt_secret:
        logger.warning("JWT secret not configured, cannot refresh token")
        return None, None

    payload = verify_jwt_token(token)
    if not payload:
        return None, None

    username = payload.get("sub")
    if not username:
        return None, None

    with _USERS_LOCK:
        user_record = USERS.get(username)
    if not user_record:
        return None, None

    old_jti = payload.get("jti")
    old_exp = float(payload.get("exp", 0))
    if old_jti:
        revoke_jti(old_jti, old_exp)

    new_payload = {
        "sub": username,
        "role": user_record["role"],
    }
    new_token = _create_jwt_token(new_payload, config.jwt_secret, config.jwt_expire_minutes)
    if not new_token:
        return None, None

    decoded = verify_jwt_token(new_token)
    return new_token, decoded


def get_current_user_identity(request: Request) -> str:
    auth_header = request.headers.get("Authorization", "")
    if auth_header.startswith("Bearer "):
        token = auth_header[7:]
        payload = verify_jwt_token(token)
        if payload:
            return payload.get("sub", "unknown")
    api_key = request.headers.get("X-API-Key", "")
    if api_key and config.verify_api_key(api_key):
        return "api_client"
    return "anonymous"


def get_user_role(user_identity: str) -> str:
    with _USERS_LOCK:
        user_record = USERS.get(user_identity)
    if user_record:
        return user_record.get("role", "viewer")
    if user_identity == "api_client":
        return config.api_key_role
    return "viewer"


def unauthenticated_session_user() -> User:
    """关鉴权时的影子会话身份，与 ``get_current_user`` / ``/api/auth/me`` 共用。

    - 非生产（本阶段开发调试）：与默认登录账号 admin 同权，避免前端跳过
      LoginPage 后策略启停 / 切纸交易 / 股票池部署被当成 viewer 卡死。
    - 生产：仍 viewer 只读。生产关鉴权须 ``MT_WEB_ALLOW_NO_AUTH_IN_PROD``，
      写操作不随开发便利放开。
    """
    if config.is_production:
        return User(username="anonymous", role="viewer", permissions={"read"})
    return User(
        username="anonymous",
        role="admin",
        permissions=set(ROLE_PERMISSIONS["admin"]),
    )


# WC-1 (2026-09-15 核心层审计): 关鉴权告警一次性化 —— 默认开发姿态（关鉴权）下
# get_current_user 每个请求都打 WARNING，高频轮询（dashboard 5s + 前端多 tab）
# 把关键告警淹没。对齐同文件 verify_jwt_token._empty_secret_warned 先例，
# 进程生命周期内只告警一次；姿态语义不变（生产 viewer / 非生产 admin 同权，
# 豁免见规则库 web_auth_posture.md）。
_auth_disabled_warned = False


def get_current_user(request: Request) -> User:
    """FastAPI Depends 依赖：获取当前认证用户。

    当 auth_enabled=False 时走 ``unauthenticated_session_user``：
    非生产与登录后 admin 同权；生产仍 viewer。
    """
    global _auth_disabled_warned
    if not config.auth_enabled:
        if not _auth_disabled_warned:
            _auth_disabled_warned = True
            if config.is_production:
                logger.warning("生产环境认证已禁用，匿名用户仅拥有 viewer 权限")
            else:
                logger.warning("非生产环境认证已禁用，匿名会话按 admin 同权（与登录后一致）")
        return unauthenticated_session_user()
    user_state = getattr(request, "state", None)
    user = getattr(user_state, "user", None) if user_state else None
    if user is None:
        raise HTTPException(status_code=401, detail="Not authenticated")
    return user


def require_admin(user: User = Depends(get_current_user)) -> User:
    """FastAPI Depends 依赖：要求当前用户具有 admin 角色。"""
    if user.role != "admin":
        raise HTTPException(status_code=403, detail="Admin role required")
    return user


def require_admin_or_open_read(user: User = Depends(get_current_user)) -> User:
    """只读端点鉴权依赖（G1 修复, 2026-08）：与全局鉴权策略对齐。

    - ``MT_WEB_REQUIRE_AUTH=false``（config.auth_enabled=False）：匿名 viewer
      也放行 —— 与其余 get_current_user 只读端点行为一致；旧实现直接
      require_admin 导致无鉴权模式下审计等只读视图恒 403。
    - 开启鉴权时：保持 Admin-only，安全不降级。
    """
    if not config.auth_enabled:
        return user
    if user.role != "admin":
        raise HTTPException(status_code=403, detail="Admin role required")
    return user


def require_trade(user: User = Depends(get_current_user)) -> User:
    """FastAPI Depends 依赖：要求当前用户具有 trade 权限（trader 或 admin 角色）。"""
    if not user.can_trade and user.role != "admin":
        raise HTTPException(status_code=403, detail="Trade permission required")
    return user


def require_trade_or_open(user: User = Depends(get_current_user)) -> User:
    """通道切换等「非下单写」鉴权依赖，与 ``require_admin_or_open_read`` 对齐。

    - ``MT_WEB_REQUIRE_AUTH=false`` 非生产：放行（``get_current_user`` 已是 admin
      同权，2026-08-24 用户裁决的开发便利；本守卫再兜一层，避免身份回退
      viewer 时切纸交易再 403）。
    - ``MT_WEB_REQUIRE_AUTH=false`` 生产（须 ``MT_WEB_ALLOW_NO_AUTH_IN_PROD`` 三重
      显式开启）：匿名会话按 viewer 只读，**写操作不随开发便利放开**——
      trade-channel 等端点一律 403（2026-09-07 用户裁决修复 P2-1：旧实现
      放行匿名 POST /api/trade-channel，与本 docstring 承诺矛盾）。
    - 开启鉴权时：保持 trader/admin，安全不降级（切实盘通道仍要 trade）。
    """
    if not config.auth_enabled:
        if config.is_production:
            raise HTTPException(
                status_code=403,
                detail="Trade permission required (production no-auth: viewer read-only)",
            )
        return user
    if not user.can_trade and user.role != "admin":
        raise HTTPException(status_code=403, detail="Trade permission required")
    return user


def require_operator(user: User = Depends(get_current_user)) -> User:
    """FastAPI Depends 依赖：要求当前用户具有 strategy_control 权限（operator 或 admin 角色）。"""
    if not user.can_control_strategy and user.role != "admin":
        raise HTTPException(status_code=403, detail="Operator permission required")
    return user


class APIKeyAuthMiddleware(BaseHTTPMiddleware):
    PUBLIC_PATHS = {
        "/api/auth/login",
        "/api/auth/logout",
        # 2026-07-24：前端启动探测后端是否启用鉴权（MT_WEB_REQUIRE_AUTH）；必须公开，
        # 否则 auth on 时前端永远无法得知「需要登录」而卡在探测失败保守路径。
        "/api/auth/config",
        "/api/health",
        # P1-8: 本机进程健康探针；必须无 auth、轻量、独立于 /api/* 路由
        "/healthz",
        "/livez",
        "/readyz",
        # F-3: Prometheus scrape 端点，无鉴权（Prometheus 自身不带 JWT）
        "/metrics",
        # C-D6（清账 SPEC 20260917 §2.2#9，ED-A10 2026-09-22）：原
        # "/api/alertmanager/webhook"（BUG-005 引入的鉴权豁免）随零生产者 FastAPI
        # webhook 接收端下线而摘除 —— Alertmanager 告警接收单源收敛到 9094
        # （scripts/alertmanager_webhook.py，自带 Bearer token 校验）。
        # intel 晨报 (1D-⑩, 2026-08-19)：只读研究产物（候选池/利空清单不含
        # 账户或订单数据），本地单机研究场景公开可看，降日常使用摩擦。
        "/api/intel/morning",
        "/api/intel/morning/raw",
        "/api/intel/morning/page",
        # S 级盘中实时事件 (只读研究产物, 同晨报口径)
        "/api/intel/s_level",
        # 题材库只读端点 (SPEC G2, 2026-08-24): 题材/成分/强度曲线均为
        # 研究产物, 不含账户或订单数据, 与晨报同口径公开可看.
        "/api/intel/themes",
        "/api/intel/themes/status-counts",
    }

    # P1-27：must_change=True 时仍放行的端点（改密、登出、身份读取、token 续期）。
    # refresh 只换 token、不暴露业务数据，且强制改密页停留期间前端需要续期，故放行。
    MUST_CHANGE_ALLOWED_PATHS = frozenset(
        {
            "/api/auth/change-password",
            "/api/auth/logout",
            "/api/auth/me",
            "/api/auth/config",
            "/api/auth/refresh",
        }
    )

    # 前缀白名单（path 已 lower + 去尾斜杠）。公开分享查看：端点自身做 token+密码校验。
    PUBLIC_PATH_PREFIXES = ("/api/backtest/shared/", "/api/intel/theme/")

    # F-056 修复 (2026-08-16)：非 /api 前缀但承载业务数据的 Web 路由
    # (layouts / workspaces / accounts / risk / journal / compliance / replay)
    # 此前不在 "/api/" 判断内 → 中间件不解析凭证、不设 request.state.user →
    # auth on 时这些路由对合法 JWT 也恒 401 (生产功能死路)；
    # auth off 时匿名 viewer 放行只读端点 (与 /api/* 口径不一致)。
    # 现将它们纳入与 /api/* 同口径的凭证解析；其余非 /api 路径
    # (根路径 / 静态资源 / /ws 等自有鉴权通道) 维持公开。
    AUTHED_NON_API_PREFIXES = (
        "/layouts",
        "/workspaces",
        "/accounts",
        "/risk/dashboard",
        "/journal",
        "/compliance",
        "/replay",
    )

    DOCS_PATHS = {
        "/docs",
        "/openapi.json",
        "/redoc",
    }

    async def dispatch(self, request: Request, call_next: Any) -> Any:
        if not config.auth_enabled:
            return await call_next(request)

        # CORS preflight 请求不带 Authorization header（浏览器规范），
        # 必须豁免认证 —— 否则跨域请求的 preflight 全被拒 401，整个跨域 API 不可用。
        # 2026-11-16 起 CORS 已移到中间件栈最外层（`app.py` 最后 add），预检由它
        # 直接应答、通常到不了本层；本豁免保留为**防御**（CORS 缺失/栈位被改回时
        # 仍不拦预检），不再承担主路径。
        if request.method == "OPTIONS":
            return await call_next(request)

        # D-001 修复：规范化 path（小写 + 去尾部斜杠），防止大小写变体 / URL 编码绕过白名单
        path = request.url.path.rstrip("/").lower()

        if path in self.PUBLIC_PATHS or any(
            path.startswith(prefix) for prefix in self.PUBLIC_PATH_PREFIXES
        ):
            return await call_next(request)

        if path in self.DOCS_PATHS:
            # 缺省 "" 与全仓其余 MT_ENV 读点及 schema env.name 对齐（drift D-5, 2026-09-17
            # 裁决: "development" 是唯一异类缺省, 行为等价但口径分裂）。
            # 2026-09-24 口径收敛：原实现**自行直读 MT_ENV** 并只与**字面量** "production"
            # 比较（漏 prod/live/trading/real），与 config.is_production（认
            # PRODUCTION_ENV_NAMES 五名）不一致 ⇒ 生产部署若用 live/prod/... 命名，
            # /docs 会被放行（暴露 API 文档面）。现统一取 config.is_production
            # （其源 env.name 的权威定义即该环境变量，见 configs/schema.py）。
            if config.is_production:
                # BaseHTTPMiddleware 里 raise HTTPException 会被 Starlette 的
                # ServerErrorMiddleware 当作未处理异常打 traceback；直接返回
                # JSONResponse 才是 Starlette 推荐做法，stderr 也干净。
                return JSONResponse(status_code=404, content={"detail": "Not found"})
            return await call_next(request)

        if path.startswith("/api/") or any(
            path.startswith(prefix) for prefix in self.AUTHED_NON_API_PREFIXES
        ):
            auth_header = request.headers.get("Authorization", "")
            api_key = request.headers.get("X-API-Key")

            token = None
            if auth_header.startswith("Bearer "):
                token = auth_header[7:].strip()
                if not token:
                    token = None
            if token is None:
                token = request.cookies.get("hx_token")

            if token:
                payload = verify_jwt_token(token)
                if not payload:
                    return JSONResponse(
                        status_code=401, content={"detail": "Invalid or expired token"}
                    )
                username = payload.get("sub", "unknown")
                with _USERS_LOCK:
                    user_exists = username in USERS
                    user_role = USERS.get(username, {}).get("role", "viewer")
                    user_perms = USERS.get(username, {}).get("permissions", {"read"})
                if not user_exists:
                    logger.warning(f"JWT valid but user '{username}' not in USERS table (401)")
                    return JSONResponse(
                        status_code=401, content={"detail": "User no longer exists"}
                    )
                request.state.user = User(
                    username=username,
                    role=user_role,
                    permissions=user_perms,
                    must_change=bool(USERS.get(username, {}).get("must_change")),
                )
                if request.state.user.must_change and path not in self.MUST_CHANGE_ALLOWED_PATHS:
                    # P1-27：未改密用户只放行改密/登出/身份读取；业务面一律 403，
                    # 前端据 must_change_password 信号跳转强制改密页。
                    return JSONResponse(
                        status_code=403,
                        content={
                            "detail": "password_change_required",
                            # 改密状态布尔值，不是口令。
                            "must_change_password": True,  # nosec B105
                        },
                    )
            elif api_key:
                if not self._verify_api_key(api_key):
                    logger.warning(
                        f"Invalid API key attempt from {request.client.host if request.client else 'unknown'}"
                    )
                    return JSONResponse(status_code=403, content={"detail": "Invalid API key"})
                # API key 角色由 MT_WEB_API_KEY_ROLE 环境变量控制，支持 admin/trader/operator/viewer。
                api_role = getattr(config, "api_key_role", "viewer")
                perms = ROLE_PERMISSIONS.get(api_role, {"read"})
                request.state.user = User(username="api_client", role=api_role, permissions=perms)
            else:
                cookie_present = request.cookies.get("hx_token") is not None
                auth_header_present = bool(request.headers.get("Authorization", ""))
                logger.warning(
                    f"No auth credentials for {request.method} {path} "
                    f"(cookie={'present' if cookie_present else 'missing'}, "
                    f"auth_header={'present' if auth_header_present else 'missing'}, "
                    f"api_key={'present' if api_key else 'missing'})"
                )
                return JSONResponse(
                    status_code=401,
                    content={
                        # WC-3 (2026-09-15 核心层审计): 文案对齐实现 —— HTTP 路径只
                        # 收 Authorization/X-API-Key header 与 hx_token cookie；
                        # query 参数 api_key 仅 WS 校验器支持，旧文案误导集成方。
                        "detail": "Authentication required. Provide Bearer token "
                        "(Authorization header), X-API-Key header, or hx_token cookie."
                    },
                )

        response = await call_next(request)
        return response

    @staticmethod
    def _verify_api_key(provided_key: str) -> bool:
        return config.verify_api_key(provided_key)


class RateLimitMiddleware(BaseHTTPMiddleware):
    """速率限制中间件

    Note: 使用 threading.Lock 保护 _request_counts 和 _login_counts，
    确保在多线程 ASGI 服务器下也能安全运行。
    """

    # 存活实例弱引用登记（http_test_helpers._reset_rate_limiters 消费）：
    # 代替 gc.get_objects() 全堆扫描——audit_regression 后期堆对象巨大时
    # 全堆 isinstance 单次可达分钟级（2026-10-13 L3 pytest-5y 批超时根因）。
    _instances: ClassVar[list["weakref.ReferenceType[RateLimitMiddleware]"]] = []

    def __init__(self, app: Any, **kwargs: Any) -> None:
        super().__init__(app, **kwargs)
        self._lock = threading.Lock()
        self._request_counts: dict[str, deque[float]] = {}
        self._max_requests = config.rate_limit_per_minute
        self._window = 60.0
        # 用 monotonic：NTP 调时不会影响窗口计算
        self._last_cleanup = time.monotonic()
        self._cleanup_interval = 60.0
        self._max_entries = 1000
        self._login_max_requests = 5
        self._login_window = 300.0
        self._login_counts: dict[str, deque[float]] = {}
        self._login_max_entries = 500
        self._trusted_proxies = set(env_str("MT_WEB_TRUSTED_PROXIES", "").split(",")) - {""}
        # W-03 修复：生产环境监听 0.0.0.0 但未配置可信反代时发出警告
        if config.is_production and not self._trusted_proxies:
            # 缺省 "127.0.0.1" 与 schema web.host 对齐（drift D-7, 2026-09-17 裁决）;
            # 仅与 ("0.0.0.0","::") 比较, "" 与 "127.0.0.1" 行为等价（零差异对齐）。
            web_host = env_str("MT_WEB_HOST", "127.0.0.1")
            if web_host in ("0.0.0.0", "::"):
                logger.warning(
                    "SEC-W03: 生产环境监听 0.0.0.0 但 MT_WEB_TRUSTED_PROXIES 未配置，"
                    "所有用户将共享反代 IP 限速桶。请设置 MT_WEB_TRUSTED_PROXIES 环境变量。"
                )
        RateLimitMiddleware._instances.append(weakref.ref(self))

    def _get_client_id(self, request: Request) -> str:
        ip_part = self._get_ip(request)
        user_state = getattr(request, "state", None)
        user = getattr(user_state, "user", None) if user_state else None
        if user is not None:
            user_key = getattr(user, "username", "") or "authenticated"
            return f"{user_key}@{ip_part}"
        return f"anon@{ip_part}"

    def _get_ip(self, request: Request) -> str:
        forwarded_for = request.headers.get("X-Forwarded-For", "")
        if forwarded_for and self._trusted_proxies:
            remote_host = request.client.host if request.client else ""
            if remote_host in self._trusted_proxies:
                # 审计修复(GLM-5.1 #767, P1): 取 rightmost-untrusted(从右往左跳过
                # 我方可信代理后的第一个非可信 IP),与 api.py:_get_client_ip 一致。
                # 原 leftmost(split(",")[0])在 nginx $proxy_add_x_forwarded_for 追加
                # 配置下是客户端可控值,可逐请求轮换头部绕过全局限速。
                for hop in reversed(forwarded_for.split(",")):
                    ip = hop.strip()
                    if ip and ip not in self._trusted_proxies:
                        return ip
        if request.client:
            return request.client.host
        return f"conn_{id(request)}"

    @staticmethod
    def _is_private_or_loopback(host: str) -> bool:
        if host in ("127.0.0.1", "::1", "localhost"):
            return True
        try:
            import ipaddress

            addr = ipaddress.ip_address(host)
            return addr.is_private or addr.is_loopback
        except (ValueError, TypeError):
            return False

    def _cleanup_stale_entries(self, now: float) -> None:
        if now - self._last_cleanup < self._cleanup_interval:
            return
        # 对字典做快照后再迭代，避免并发 dispatch 在 _request_counts 上做 set/del
        # 引起 "dictionary changed size during iteration"；删除阶段用 pop 容忍失败。
        snapshot = list(self._request_counts.items())
        stale_keys = [k for k, v in snapshot if not v or now - v[-1] > self._window * 2]
        for k in stale_keys:
            self._request_counts.pop(k, None)
        if len(self._request_counts) > self._max_entries:
            snapshot2 = list(self._request_counts.items())
            sorted_keys = sorted(
                (k for k, _ in snapshot2), key=lambda k: (self._request_counts.get(k) or [0])[-1]
            )
            overflow = len(self._request_counts) - self._max_entries // 2
            for k in sorted_keys[:overflow]:
                self._request_counts.pop(k, None)
        login_snapshot = list(self._login_counts.items())
        login_stale = [
            k for k, v in login_snapshot if not v or now - v[-1] > self._login_window * 2
        ]
        for k in login_stale:
            self._login_counts.pop(k, None)
        if len(self._login_counts) > self._login_max_entries:
            oldest = sorted(
                self._login_counts.keys(), key=lambda k: (self._login_counts.get(k) or [0])[-1]
            )
            for k in oldest[: len(self._login_counts) - self._login_max_entries // 2]:
                self._login_counts.pop(k, None)
        self._last_cleanup = now

    async def dispatch(self, request: Request, call_next: Any) -> Any:
        if request.url.path.startswith("/api/"):
            # Dev 环境 loopback 来源完全免限: 本地多 tab / 多 session / 前端轮询
            # 共享一个 anon@127.0.0.1 桶, 120/min 默认值在开发时几乎必爆 (登录接口
            # 5/300s 也会一起卡死, 用户连重新登录都不行). 生产环境严格保留.
            if not config.is_production:
                ip = self._get_ip(request)
                if self._is_private_or_loopback(ip):
                    return await call_next(request)

            client_id = self._get_client_id(request)
            now = time.monotonic()

            with self._lock:
                # F-030: 登录桶路径口径与 APIKeyAuthMiddleware 对齐
                # (lowercase + 去尾斜杠),防尾斜杠/大小写变体绕开登录专用桶。
                if (
                    request.url.path.rstrip("/").lower() == "/api/auth/login"
                    and request.method == "POST"
                ):
                    if client_id not in self._login_counts:
                        self._login_counts[client_id] = deque(maxlen=self._login_max_requests)
                    dq = self._login_counts[client_id]
                    while dq and now - dq[0] >= self._login_window:
                        dq.popleft()
                    if len(dq) >= self._login_max_requests:
                        logger.warning(f"Login rate limit exceeded for {client_id}")
                        return JSONResponse(
                            status_code=429,
                            content={
                                "detail": f"Too many login attempts. Max {self._login_max_requests} per {int(self._login_window)}s."
                            },
                        )
                    dq.append(now)

                self._cleanup_stale_entries(now)

                if client_id not in self._request_counts:
                    self._request_counts[client_id] = deque(maxlen=self._max_requests)

                dq = self._request_counts[client_id]
                while dq and now - dq[0] >= self._window:
                    dq.popleft()

                if len(dq) >= self._max_requests:
                    logger.warning(f"Rate limit exceeded for {client_id}")
                    return JSONResponse(
                        status_code=429,
                        content={
                            "detail": f"Rate limit exceeded. Max {self._max_requests} requests per minute."
                        },
                    )

                dq.append(now)

        response = await call_next(request)
        return response


def _timeout_request_id(scope: Any) -> str:
    """从 ASGI scope 取请求关联 id（TraceId 中间件已写 state.trace_id）.

    只用于响应/日志关联，不携带路径或异常原文；取不到时用随机 16 hex。
    """
    state = scope.get("state")
    if isinstance(state, dict):
        trace_id = state.get("trace_id")
        if isinstance(trace_id, str) and trace_id:
            return trace_id
    for header_name in (b"x-trace-id", b"x-request-id"):
        for key, value in scope.get("headers") or ():
            if key != header_name or not value:
                continue
            text = value.decode("ascii", "ignore").strip()
            if text:
                return text[:128]
    return secrets.token_hex(8)


async def _send_timeout_json(send: Any, status_code: int, payload: dict[str, Any]) -> None:
    """直接经 ASGI send 发 JSON 超时响应（纯 ASGI 中间件不经过 Response 对象）."""
    body = _json.dumps(payload, ensure_ascii=False).encode("utf-8")
    headers = [
        (b"content-type", b"application/json"),
        (b"content-length", str(len(body)).encode("ascii")),
    ]
    await send({"type": "http.response.start", "status": status_code, "headers": headers})
    await send({"type": "http.response.body", "body": body, "more_body": False})


def _consume_timeout_task_result(task: Any) -> None:
    """吞掉 504 之后下游 task 的迟到异常，避免 exception was never retrieved 噪声."""
    if task.cancelled():
        return
    exc = task.exception()
    if exc is not None:
        logger.warning("请求超时返回 504 后，下游任务异常结束：%s", type(exc).__name__)


class RequestTimeoutMiddleware:
    """请求墙钟超时（纯 ASGI 实现；P2-36 重写，语义与旧 BaseHTTPMiddleware 版不同）。

    旧实现（BaseHTTPMiddleware + asyncio.wait_for(call_next(...))）有两个缺陷：

    1. **非真实截止**：call_next 在 BaseHTTPMiddleware 的 task group 里跑下游，
       wait_for 超时只取消外层 await，下游继续执行，504 要等下游结束才返回
       （实测 timeout=0.2s + 下游 await sleep(1.0) ⇒ 504@~1.0s；
       生产 J4-25 实测 timeout=1s + 写锁 3s ⇒ 504@3.07s）；
    2. **冒充 504**：except TimeoutError 同时接住下游自己抛的 TimeoutError
       （实测 0.007s 返回 504），把「下游内部超时」伪装成「请求墙钟超时」。

    新实现直接 race 下游 ASGI app task 与 deadline：

    - **仅对能在 await 点让出事件循环的下游生效**：到点立即回 504（不等待下游
      完成），并 cancel 下游 task —— 尽力截断。若下游在事件循环线程内**同步阻塞**
      （time.sleep / 同步 IO / 锁等待），超时无法被投递：本中间件会等下游完成后
      按其原响应返回（实测 sync-block 0.5s + timeout=0.2 ⇒ 200@~0.53s，超时被
      忽略）——这正是 P2-37 要消除的形态，修法是下游把同步阻塞卸载到
      asyncio.to_thread（参见 intel_morning.intel_s_level）；
    - cancel 是**尽力**：不可取消的同步/线程下游即使被 cancel 也可能继续跑。
      响应字段 downstream_cancelled 的语义 = 下游任务**是否已结束**（尽力取消后的
      观测值，不保证线程可取消）；
    - 下游在 deadline 前自行抛 TimeoutError ⇒ 503 + timeout_source=downstream，
      不再冒充 504；
    - 响应 detail 为结构化元数据（request_id/phase/elapsed_ms 等），不含路径与异常原文。

    不改超时默认值/MT_REQUEST_TIMEOUT_SECONDS 语义（默认 30s 与接线处不变）。
    """

    def __init__(self, app: Any, timeout_seconds: float = 30.0) -> None:
        self.app = app
        self._timeout = float(timeout_seconds)

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        started = time.monotonic()
        timeout_s = max(0.0, self._timeout)
        timeout_ms = max(1, int(self._timeout * 1000))
        request_id = _timeout_request_id(scope)
        response_started = False
        timed_out = False

        async def _guarded_send(message: dict) -> None:
            nonlocal response_started
            if timed_out:
                # 已决定返回 504：丢弃下游迟到响应帧，避免二次 http.response.start
                return
            if message.get("type") == "http.response.start":
                response_started = True
            await send(message)

        task = asyncio.create_task(self.app(scope, receive, _guarded_send))
        try:
            done, _pending = await asyncio.wait({task}, timeout=timeout_s)
        except asyncio.CancelledError:
            # O1（复审判定）: 外层取消时也要消费下游 task 的迟到异常，
            # 否则会留下 "Task exception was never retrieved" 告警。
            task.cancel()
            task.add_done_callback(_consume_timeout_task_result)
            raise

        if task in done:
            if task.cancelled():
                return  # 下游自行取消（如客户端断开）：不再写响应
            exc = task.exception()
            if exc is None:
                return
            if isinstance(exc, TimeoutError):
                elapsed_ms = max(0, int((time.monotonic() - started) * 1000))
                if response_started:
                    raise exc  # 响应已开始无法改状态码，交由上层/服务器收尾
                logger.warning(
                    "下游自行抛 TimeoutError（非请求墙钟超时）：request_id=%s "
                    "phase=downstream elapsed_ms=%d timeout_ms=%d",
                    request_id,
                    elapsed_ms,
                    timeout_ms,
                )
                await _send_timeout_json(
                    send,
                    503,
                    {
                        "detail": "Downstream timeout",
                        "timeout_source": "downstream",
                        "phase": "downstream",
                        "request_id": request_id,
                        "elapsed_ms": elapsed_ms,
                        "timeout_ms": timeout_ms,
                    },
                )
                return
            raise exc

        # 请求墙钟到点：立即返回，不等待下游完成
        timed_out = True
        task.cancel()
        await asyncio.sleep(0)  # 让取消尽快投递，并观测下游是否已结束
        # C2（复审判定）: 字段名沿用 downstream_cancelled，语义 = 下游任务是否
        # 已结束（尽力取消后的观测值，不保证同步/线程下游真被取消）。
        downstream_ended = task.done()
        if not downstream_ended:
            task.add_done_callback(_consume_timeout_task_result)
        elapsed_ms = max(0, int((time.monotonic() - started) * 1000))
        logger.warning(
            "请求墙钟超时：request_id=%s phase=downstream elapsed_ms=%d timeout_ms=%d "
            "downstream_cancelled=%s",
            request_id,
            elapsed_ms,
            timeout_ms,
            downstream_ended,
        )
        if response_started:
            # 响应已开始，无法改写为 504（旧实现同样不可）——截断保留已发状态，
            # 发空 body 收尾防连接悬挂。
            with contextlib.suppress(Exception):
                await send({"type": "http.response.body", "body": b"", "more_body": False})
            return
        await _send_timeout_json(
            send,
            504,
            {
                "detail": "Request timeout",
                "timeout_source": "request_deadline",
                "phase": "downstream",
                "request_id": request_id,
                "elapsed_ms": elapsed_ms,
                "timeout_ms": timeout_ms,
                "downstream_cancelled": downstream_ended,
            },
        )


class RequestBodyLimitMiddleware(BaseHTTPMiddleware):
    """V3-M11 FIX: REST API 请求体大小限制（默认 1MB），防止内存耗尽攻击。

    W-01 修复：支持 chunked 传输编码。当 Transfer-Encoding 包含 chunked
    或 Content-Length 不存在时，流式读取 body 并限制累计字节数；
    超过 MAX_BODY_BYTES 返回 413，已读取的 body 写回 ``request._body``
    缓存供下游读取（WC-4：``_receive`` 覆盖在 starlette>=0.36 不再生效）。
    """

    MAX_BODY_BYTES = 1 * 1024 * 1024

    async def dispatch(self, request: Request, call_next: Any) -> Any:
        if request.method in ("POST", "PUT", "PATCH"):
            content_length = request.headers.get("content-length")
            transfer_encoding = request.headers.get("transfer-encoding", "").lower()

            # 有 Content-Length 且非 chunked：直接比较
            if content_length and "chunked" not in transfer_encoding:
                # F-034: 非法 Content-Length(非数字)必须 400 拒绝 —— 旧实现
                # int() 抛 ValueError → 500 + traceback,可被批量触发刷日志。
                try:
                    declared = int(content_length)
                except ValueError:
                    logger.warning(f"非法 Content-Length: {content_length!r}, 拒绝请求")
                    return JSONResponse(
                        status_code=400, content={"detail": "Invalid Content-Length header"}
                    )
                if declared > self.MAX_BODY_BYTES:
                    return JSONResponse(
                        status_code=413, content={"detail": "Request body too large"}
                    )
            else:
                # chunked 编码或无 Content-Length：流式读取并限制累计字节数
                body = bytearray()
                async for chunk in request.stream():
                    body.extend(chunk)
                    if len(body) > self.MAX_BODY_BYTES:
                        return JSONResponse(
                            status_code=413, content={"detail": "Request body too large"}
                        )
                # WC-4 (2026-09-15 核心层审计): BaseHTTPMiddleware 在 starlette
                # >=0.36（现 1.3.1）经 ``_CachedRequest.wrapped_receive`` 给下游送
                # body —— dispatch 里 ``request.stream()`` 消费完毕后下游只会拿到
                # 空 body（starlette base.py 注释: "send an empty body so that
                # downstream things don't hang"）。旧实现覆盖 ``request._receive``
                # 的重注入不在下游 receive 链上，恒为死代码 → chunked/无 CL 的
                # POST/PUT/PATCH 端点恒收空载荷（动态探针实测 250B → 0B）。
                # 唯一生效的缓存通道是 ``_body`` 属性（wrapped_receive 的 _body
                # 分支送全量），把已读 body 写回该属性。
                request._body = bytes(body)
        return await call_next(request)


class TraceIdMiddleware(BaseHTTPMiddleware):
    """每个 HTTP 请求注入 ``request.state.trace_id`` + 响应头 ``X-Trace-Id``。

    优先用客户端 ``X-Trace-Id`` 头（若提供），否则新生成。后端命令 → IPC → 审计
    全程透传，前端 Diagnostics 可输入 trace_id 反查整条调用链。

    K-007 (2026-08-16): 客户端自报 id 一律加 ``c-`` 命名空间前缀 —— 服务端
    生成的 id 为 16-hex 无前缀, 前缀隔离使客户端无法把本请求内的写事件
    (下单/审批/工具调用) 归因挂到他人服务端 trace 上 (审计归因污染/嫁祸);
    Diagnostics 反查仍可用完整前缀 id。
    """

    _CLIENT_TID_PREFIX = "c-"

    async def dispatch(self, request: Request, call_next: Any) -> Any:
        client_tid = request.headers.get("X-Trace-Id", "").strip()
        if (
            client_tid
            # 留出前缀长度: c- + ≤61 字符 ≤ 64 (explain 路由正则上限)
            and len(client_tid) <= 61
            and all(c.isalnum() or c in "-_" for c in client_tid)
        ):
            if client_tid.startswith(self._CLIENT_TID_PREFIX):
                tid = client_tid
            else:
                tid = f"{self._CLIENT_TID_PREFIX}{client_tid}"
        else:
            try:
                from my_trader_pkg.common.tracing import new_trace_id

                tid = new_trace_id()
            except Exception:
                import secrets

                tid = secrets.token_hex(4)
        request.state.trace_id = tid
        try:
            from my_trader_pkg.common.tracing import use_trace_id

            ctx = use_trace_id(tid)
            ctx.__enter__()
        except Exception:
            ctx = None
        try:
            response = await call_next(request)
        finally:
            if ctx is not None:
                with contextlib.suppress(Exception):
                    ctx.__exit__(None, None, None)
        response.headers["X-Trace-Id"] = tid
        return response


# validate_connection 在"完全未提供任何凭证"时返回的确切文案。提取为常量,
# 供主 /ws 端点区分"无凭证"(可放行到首条消息认证)与"凭证无效"(必须立即拒绝)。
WS_AUTH_NO_CREDENTIALS = "Authentication required: provide token or api_key"


def ws_auth_error_is_no_credentials(auth_error: str | None) -> bool:
    """auth_error 是否表示"完全未提供任何凭证"(而非凭证存在但无效/过期)。

    仅当为该确切语义时返回 True。主 /ws 端点据此把"无凭证"放行到"首条消息认证"
    分支(Tauri 桌面端:不带 cookie/query,靠 onopen 首条 ``{action:"auth"}`` 发 token)。
    ``"Invalid or expired token"`` / ``"Invalid API key"`` / 服务器未正确配置 等均返回
    False —— 这些情形凭证已提供但无效、或服务器异常,必须立即拒绝,安全不可削弱。
    """
    return auth_error == WS_AUTH_NO_CREDENTIALS


class WebSocketAuthValidator:
    @staticmethod
    def validate_connection(params: dict, cookie_token: str | None = None) -> str | None:
        if not config.auth_enabled:
            return None

        if not config.jwt_secret and not config.has_api_key:
            return "Server authentication not properly configured"

        token = params.get("token")
        api_key = params.get("api_key")

        # P1 修复 (2026-06-15): 把 HttpOnly cookie ``hx_token`` 纳入"是否提供凭证"的判断。
        # 浏览器同源 WS 握手只会自动附带 cookie、不带 query;旧实现仅看 query 参数,
        # 导致 cookie-only 的合法登录用户在此被判"未提供凭证" → 上游 close(4001),
        # 后续读取/校验 cookie 的分支彻底不可达(见 app.py websocket_endpoint)。
        # 安全不打折:cookie 里的 JWT 仍必须经 verify_jwt_token 真正校验,无效/过期照样拒;
        # 这里只负责"有合法 cookie 时放行到下游真正校验",不降低校验强度。
        if cookie_token:
            if verify_jwt_token(cookie_token):
                return None
            # cookie 存在但无效/过期:若 query 也无其他凭证,则确定性拒绝。
            if not token and not api_key:
                return "Invalid or expired token"

        if token:
            payload = verify_jwt_token(token)
            if payload:
                return None
            if not api_key:
                return "Invalid or expired token"

        if api_key:
            if not config.verify_api_key(api_key):
                return "Invalid API key"
            return None

        return WS_AUTH_NO_CREDENTIALS
