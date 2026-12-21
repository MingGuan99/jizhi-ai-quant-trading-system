"""P1-27 首启改密状态（单一权威源）：密码哈希 + must_change 标记。

背景（R9 §2 C-4 / SPEC P1-27）：发行态首启 admin 密码由 launcher 写入
`credentials.env`（明文，仅作首启引导源）并展示在 `首启登录信息.txt`；旧实现没有
「首登必须改密」概念，初始凭据长期有效，提示文件靠用户手工删除。

本模块落**用户私有目录**的 `auth_state.json`（路径由 launcher 经
`MT_AUTH_STATE_FILE` 注入 web 进程；web 进程直接读该文件，不经 env 传哈希）：
- `must_change`：首登必须改密标记（布尔）；
- `password_hash`：改密后的新密码哈希（bcrypt / pbkdf2，与 `web_monitor.auth` 同格式），
  **绝无明文密码**。

设计取舍：
- 状态文件是改密后的权威源：一旦存在 `password_hash`，`web_monitor.auth` 用哈希覆盖
  `MT_ADMIN_PASSWORD` 明文引导值（防止 credentials.env 清理失败时旧密码仍可用）。
- **存在但损坏 / 版本不符 ⇒ fail-closed**（`AuthStateCorruptError`）：不得回落成
  「空状态 + 包内预设密码重新可用」；由登录侧拒绝并指引删除状态文件重走首启。
  launcher 显式初始化入口才允许为真缺失创建状态；web 已配置路径缺失同样拒登。
- 未配置 `MT_AUTH_STATE_FILE`（源码直跑 / 开发形态）时读取空状态：dev 匿名/普通登录
  行为不变；改密写入仍须显式配置落点，不做无落点的隐式写盘。
- 文件用原子写（`atomic_write_text`），版本号显式。
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_text
from my_trader_pkg.env_utils import env_str_raw

logger = logging.getLogger(__name__)

STATE_ENV = "MT_AUTH_STATE_FILE"
STATE_VERSION = 1
HINT_FILENAME = "首启登录信息.txt"
CREDS_FILENAME = "credentials.env"
# credentials.env 中的键名，不含口令值；改密成功后回收该键，其它键保留。
_BOOTSTRAP_PASSWORD_KEY = "ADMIN_PASSWORD"  # nosec B105

INTEGRITY_MISSING = "missing"
INTEGRITY_OK = "ok"
INTEGRITY_CORRUPT = "corrupt"


class AuthStateCorruptError(RuntimeError):
    """已配置的 auth_state.json 不可可信读取（缺失/损坏/版本不符/结构非法）。

    fail-closed 语义：调用侧必须拒绝登录并给出可操作指引，**不得**回落到
    credentials.env / 包内预设明文密码。
    """


class MustChangeWriteError(RuntimeError):
    """must_change 标记写入失败（P1-27 fail-closed，2026-10-22）。

    执行层的 must_change 完全来自 auth_state.json（登录侧 USERS 表）；写失败若被
    吞掉，预设凭据即永久免强制改密。故写失败**上抛**由 launcher 拒绝启动（下次
    启动重试写入；Web 进程从未起，不存在无标记登录窗口）。与损坏态分工：
    损坏 = 本模块拒绝重写 + 登录侧拒绝全部登录；写失败 = 上抛 + launcher 终止。
    """


@dataclass(frozen=True)
class CleanupResult:
    """改密后首启痕迹回收结果（失败项用于审计留痕，不阻断改密成功）。"""

    changed: bool
    failed: tuple[str, ...] = ()


def state_file_path() -> Path | None:
    """web 进程可见的状态文件路径；未配置返回 None（dev 形态，保持零行为变化）。"""
    raw = env_str_raw(STATE_ENV, "")
    if not raw:
        return None
    return Path(raw).expanduser()


def _read_users_strict(path: Path) -> dict[str, dict[str, Any]]:
    """web 已配置的状态必须可读；缺失、坏编码或结构非法均显式拒绝。"""
    try:
        raw = path.read_text(encoding="utf-8")
    except (OSError, UnicodeError) as e:
        raise AuthStateCorruptError(f"首启改密状态文件不可读或缺失: {path}") from e
    try:
        data = json.loads(raw)
    except (json.JSONDecodeError, ValueError) as e:
        raise AuthStateCorruptError(f"首启改密状态文件损坏: {path}") from e
    if (
        not isinstance(data, dict)
        or type(data.get("version")) is not int
        or data["version"] != STATE_VERSION
    ):
        raise AuthStateCorruptError(f"首启改密状态版本不受支持: {path}")
    users = data.get("users")
    if not isinstance(users, dict):
        raise AuthStateCorruptError(f"首启改密状态 users 结构非法: {path}")
    out: dict[str, dict[str, Any]] = {}
    for username, rec in users.items():
        if not isinstance(username, str) or not username.strip() or not isinstance(rec, dict):
            raise AuthStateCorruptError(f"首启改密状态用户记录非法: {path}")
        must_change = rec.get("must_change")
        if not isinstance(must_change, bool):
            raise AuthStateCorruptError(f"首启改密状态 must_change 必须为布尔值: {path}")
        password_hash = rec.get("password_hash")
        if password_hash is not None and (
            not isinstance(password_hash, str) or not password_hash.strip()
        ):
            raise AuthStateCorruptError(f"首启改密状态 password_hash 非法: {path}")
        if not must_change and not password_hash:
            raise AuthStateCorruptError(f"已改密状态缺少密码哈希: {path}")
        role = rec.get("role")
        if not isinstance(role, str) or not role.strip():
            raise AuthStateCorruptError(f"首启改密状态 role 非法: {path}")
        out[username] = dict(rec)
    return out


def state_integrity(config_dir: Path | None = None) -> str:
    """返回 missing / ok / corrupt；显式目录优先（launcher 在 env 注入前用）。"""
    path = (config_dir / "auth_state.json") if config_dir is not None else state_file_path()
    if path is None:
        return INTEGRITY_MISSING
    try:
        if not path.exists():
            return INTEGRITY_MISSING
        _read_users_strict(path)
    except (OSError, AuthStateCorruptError):
        return INTEGRITY_CORRUPT
    return INTEGRITY_OK


def _write_users(path: Path, users: dict[str, dict[str, Any]]) -> None:
    payload = {
        "version": STATE_VERSION,
        "users": {name: dict(rec) for name, rec in users.items()},
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_text(
        path,
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False) + "\n",
        durable=True,
    )


def load_users() -> dict[str, dict[str, Any]]:
    """读取状态（web 进程口径）；未配置返回空；已配置但缺失/损坏均显式失败。"""
    path = state_file_path()
    if path is None:
        return {}
    return _read_users_strict(path)


def load_users_from(path: Path) -> dict[str, dict[str, Any]]:
    """launcher 显式初始化入口：真缺失可建首启状态，已有坏状态必须显式失败。"""
    if not path.exists():
        return {}
    return _read_users_strict(path)


def has_changed_password(config_dir: Path, *, username: str = "admin") -> bool:
    """该用户是否已设置新密码哈希（launcher 用于判断 credentials.env 是否还需明文）。

    状态损坏时抛 AuthStateCorruptError —— launcher 必须 fail-closed，不得按预设重新生成。
    """
    rec = load_users_from(config_dir / "auth_state.json").get(username, {})
    return bool(rec.get("password_hash"))


def get_user_state(username: str) -> dict[str, Any]:
    return dict(load_users().get(username, {}))


def record_password(username: str, password_hash: str) -> None:
    """改密成功后落新哈希并清 must_change（web 进程唯一写入口）。

    状态文件未配置（dev 形态）/损坏时抛异常：调用侧不能假装持久化成功，
    否则重启后旧密码复活或状态继续不可信。上层把异常转 500（失败留痕，不改内存态）。
    """
    path = state_file_path()
    if path is None:
        raise RuntimeError("MT_AUTH_STATE_FILE 未配置，无法持久化改密结果")
    users = _read_users_strict(path)
    rec = dict(users.get(username, {}))
    rec["password_hash"] = password_hash
    rec["must_change"] = False
    rec.setdefault("role", "admin" if username == "admin" else "viewer")
    users[username] = rec
    _write_users(path, users)
    logger.info("首启改密状态已更新（用户 %s）: %s", username, path)


def ensure_must_change(config_dir: Path, *, username: str = "admin") -> bool:
    """launcher 首启/升级时写「必须改密」标记（已有新哈希则不动）。

    返回是否写入/更新了状态文件。损坏状态不重写，读取失败显式抛给调用方；
    写入失败上抛 MustChangeWriteError，穿透 launcher 的 OSError 兜底并终止启动。
    真缺失或正常状态才允许初始化，不把失败伪装成无需更新。
    """
    path = config_dir / "auth_state.json"
    try:
        users = load_users_from(path)
    except AuthStateCorruptError as e:
        logger.critical("首启改密状态损坏，拒绝重写（fail-closed）: %s", e)
        raise
    rec = dict(users.get(username, {}))
    if rec.get("password_hash"):
        # 客户已改过密码：不得用首启预设重置。
        return False
    rec["must_change"] = True
    rec.setdefault("role", "admin" if username == "admin" else "viewer")
    users[username] = rec
    try:
        _write_users(path, users)
    except OSError as e:
        # P1-27 fail-closed（2026-10-22）：写失败不再吞掉返回 False——静默失败等于
        # 预设凭据永久免强制改密。上抛由 launcher 拒绝启动，下次启动重走本函数重试。
        logger.critical(
            "首启改密状态写入失败 (%s)：拒绝以未标记 must_change 的凭据继续: %s", path, e
        )
        raise MustChangeWriteError(
            f"auth_state.json 写入失败，无法标记首登必须改密（{path}）；"
            "请检查磁盘/权限后重启终端重试（fail-closed）"
        ) from e
    logger.info("首启必须改密标记已写入: %s", path)
    return True


def cleanup_first_run_artifacts(config_dir: Path | None = None) -> CleanupResult:
    """改密成功后回收首启明文痕迹：删提示文件 + 清 credentials.env 的密码行。

    - 提示文件（首启登录信息.txt）存在则删除；
    - credentials.env 保留其它键，仅删 ADMIN_PASSWORD；
    - 任一步异常（含非 OSError，如解码错误）都只记录进 failed，不抛、不误删其它键，
      改密本身已成功（O-2：调用侧据此写 CLEANUP_FAILED 审计，不把 500 抛给客户端）。
    """
    root = config_dir
    if root is None:
        path = state_file_path()
        root = path.parent if path is not None else None
    if root is None:
        return CleanupResult(changed=False, failed=("state_file_path_unset",))
    changed = False
    failed: list[str] = []
    hint = root / HINT_FILENAME
    try:
        if hint.is_file():
            hint.unlink()
            changed = True
            logger.info("首启登录信息文件已随改密删除: %s", hint)
    except Exception as e:
        failed.append(f"hint:{type(e).__name__}")
        logger.warning("首启登录信息文件删除失败 (保留原文件): %s: %s", hint, e)
    creds = root / CREDS_FILENAME
    try:
        if creds.is_file():
            lines = creds.read_text(encoding="utf-8").splitlines()
            kept = [
                line for line in lines if line.partition("=")[0].strip() != _BOOTSTRAP_PASSWORD_KEY
            ]
            if len(kept) != len(lines):
                atomic_write_text(creds, "\n".join(kept) + ("\n" if kept else ""), durable=True)
                changed = True
                logger.info("首启凭证明文密码行已随改密清理: %s", creds)
    except Exception as e:
        failed.append(f"credentials:{type(e).__name__}")
        logger.warning("credentials.env 密码行清理失败 (保留原文件): %s: %s", creds, e)
    return CleanupResult(changed=changed, failed=tuple(failed))
