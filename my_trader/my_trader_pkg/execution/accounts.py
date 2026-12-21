"""多账户配置解析（Engine 和 Web 共用）

格式：``MT_ACCOUNTS=id1:name1[:env1],id2:name2[:env2]``
  - ``id``：内部唯一标识（仅字母数字下划线短横；进 ClientId 后缀）
  - ``name``：UI 显示名（中文 OK）
  - ``env``：可选；对应 ``--sim/--24a/--24b`` 之一，决定凭证查找路径

示例：``MT_ACCOUNTS=sim:仿真账户:sim,a247:7×24A:24a``

未设 → 返回单账户 ``[{"id":"default","name":"default"}]``，向后兼容.

运行时热改语义 (2026-08-15, A-1 / M-2 收敛)
--------------------------------------------
``MT_ACCOUNTS`` 可经 os.environ 或 ConfigManager 运行时覆盖路径热改
(``env_str`` 优先级链: os.environ > ConfigManager > default), 本模块以
**配置指纹 + 入口同步**统一处理 reconfig (见 ``_sync_config_view``):

  - 指纹变化 → 连接状态整体重置为全 False 种子: 旧配置(含 backcompat 路径)
    写入的记录不得在新配置下复活为切换门禁, 柜台必须重新上报 connected
    才允许切换 (fail-closed);
  - 活跃账户自动归一化: 残留已注销 id 时回退 default / 配置序首个, 告警
    并触发变更回调 —— ``get_active_account()`` 恒返回当前配置内有效 id。
"""

from __future__ import annotations

import contextlib
import logging
import threading
from collections.abc import Callable
from typing import Any

from my_trader_pkg.env_utils import env_str

logger = logging.getLogger(__name__)


def _is_safe_id(s: str) -> bool:
    return bool(s) and all(c.isalnum() or c in "_-" for c in s)


def parse_accounts() -> list[dict[str, str]]:
    """解析 ``MT_ACCOUNTS``.返回非空 list（无效条目被丢弃 + log）."""
    raw = env_str("MT_ACCOUNTS", "")
    if not raw:
        return [{"id": "default", "name": "default"}]
    accounts: list[dict[str, str]] = []
    seen_ids: set[str] = set()
    for entry in raw.split(","):
        entry = entry.strip()
        if not entry:
            continue
        parts = entry.split(":")
        if len(parts) < 2:
            logger.warning(f"MT_ACCOUNTS 条目格式错: {entry!r}（需 id:name[:env]）")
            continue
        aid, name = parts[0].strip(), parts[1].strip()
        env = parts[2].strip() if len(parts) > 2 else ""
        if not _is_safe_id(aid):
            logger.warning(f"MT_ACCOUNTS id={aid!r} 含非法字符（仅允许 [A-Za-z0-9_-]）→ 丢弃")
            continue
        if not name:
            logger.warning(f"MT_ACCOUNTS id={aid!r} name 为空 → 丢弃")
            continue
        if aid in seen_ids:
            logger.warning(f"MT_ACCOUNTS id={aid!r} 重复 → 丢弃后续")
            continue
        seen_ids.add(aid)
        item: dict[str, str] = {"id": aid, "name": name}
        if env:
            if env not in ("sim", "24a", "24b", "sh", "sz", "l2_sh", "l2_sz"):
                logger.warning(
                    f"MT_ACCOUNTS env={env!r} 未识别（应为 sim/24a/24b/sh/sz/l2_sh/l2_sz）"
                )
            item["env"] = env
        accounts.append(item)
    if not accounts:
        logger.warning("MT_ACCOUNTS 全部条目无效 → 退回单账户 default")
        return [{"id": "default", "name": "default"}]
    return accounts


def client_id_for(account_id: str) -> str:
    """把账户 id 映射到 NT ClientId 字符串.

    单账户 default → "HUAXIN"（向后兼容）
    多账户       → "HUAXIN-{id}"
    """
    if account_id == "default":
        return "HUAXIN"
    return f"HUAXIN-{account_id.upper()}"


def account_id_from_client_id(client_id: str) -> str:
    """ClientId 字符串 → account_id（反向映射）."""
    if client_id == "HUAXIN":
        return "default"
    if client_id.startswith("HUAXIN-"):
        return client_id[len("HUAXIN-") :].lower()
    return "default"


_ACTIVE_ACCOUNT: str = "default"
_ACTIVE_LOCK = threading.Lock()

_ACCOUNT_CONNECTION_STATE: dict[str, bool] = {}
_CONNECTION_STATE_LOCK = threading.Lock()

# 配置指纹缓存 —— 上一次同步时 ``parse_accounts()`` 的**有序 id 元组**。
# 任何公开入口先经 ``_sync_config_view()`` 比对; 指纹变化即 reconfig
# (MT_ACCOUNTS 可经 os.environ 或 ConfigManager 运行时覆盖路径热改,
# 见 env_utils.env_str 的优先级链), 此时:
#   ① 连接状态整体重置为全 False 种子 —— 旧配置下写入的记录(含 backcompat
#      路径的任意 id 记录)不得在新配置下复活为切换门禁; 柜台必须重新上报
#      connected 才允许切换(fail-closed);
#   ② 活跃账户归一化 —— 残留已注销 id 时回退 default / 配置序首个并触发
#      变更回调(A-1 修复)。
_LAST_ACCOUNTS_VIEW: tuple[str, ...] | None = None

_ACTIVE_CHANGE_CALLBACKS: list[Callable[[str, str], None]] = []
_CALLBACKS_LOCK = threading.Lock()


def _current_valid_ids() -> tuple[str, ...]:
    """当前配置的有序 id 元组(parse_accounts 保证非空)."""
    return tuple(a["id"] for a in parse_accounts())


def _fallback_active_id(valid_ids: tuple[str, ...]) -> str:
    """活跃账户归一化的回退目标: default 优先, 否则配置序首个."""
    if "default" in valid_ids:
        return "default"
    return valid_ids[0]


def _fire_active_change_callbacks(old_id: str, new_id: str) -> None:
    """在锁外逐回调分发 (old_id, new_id); 单回调异常不阻断其余回调."""
    with _CALLBACKS_LOCK:
        cbs = list(_ACTIVE_CHANGE_CALLBACKS)
    for cb in cbs:
        try:
            cb(old_id, new_id)
        except Exception as e:
            logger.warning(f"账户变更回调异常: {e}")


def _normalize_active(valid_ids: tuple[str, ...]) -> None:
    """A-1 修复: 活跃账户不在当前配置时回退并告警 + 发变更回调(锁外)."""
    global _ACTIVE_ACCOUNT
    with _ACTIVE_LOCK:
        if _ACTIVE_ACCOUNT in valid_ids:
            return
        old_id, new_id = _ACTIVE_ACCOUNT, _fallback_active_id(valid_ids)
        _ACTIVE_ACCOUNT = new_id
        logger.warning(
            "活跃账户 %r 不在当前配置 %r 中(MT_ACCOUNTS 热改), 自动回退 %r",
            old_id,
            list(valid_ids),
            new_id,
        )
    _fire_active_change_callbacks(old_id, new_id)


def _sync_config_view() -> tuple[tuple[str, ...], bool]:
    """检测配置变更并同步模块级状态; 返回 ``(valid_ids, changed)``.

    所有公开入口必须首先调用本函数 —— 它是 reconfig 语义的唯一落点:
    指纹变化 → 连接状态全 False 种子 + 活跃账户归一化。
    幂等且线程安全: 并发首见同一新指纹时只归一化一次(_ACTIVE_LOCK 串行)。
    """
    global _LAST_ACCOUNTS_VIEW
    valid_ids = _current_valid_ids()
    changed = valid_ids != _LAST_ACCOUNTS_VIEW  # 首次调用(None)亦视为 reconfig
    if not changed:
        return valid_ids, False
    # F3 (24h 审计 2026-08-15): 指纹写入与连接状态重置必须原子 —— 此前指纹
    # 先落(无锁)、重置后做, 并发线程可在重置前读到新指纹(changed=False)
    # 并跳过重置, 短暂读到旧配置的 connected=True, 绕过「柜台须重新上报
    # connected」的 fail-closed 语义。指纹与重置同锁后, 读者要么见旧指纹
    # (changed=True → 自己串行重跑一次幂等重置), 要么见新指纹且状态已清空。
    with _CONNECTION_STATE_LOCK:
        _LAST_ACCOUNTS_VIEW = valid_ids
        _ACCOUNT_CONNECTION_STATE.clear()
        for aid in valid_ids:
            _ACCOUNT_CONNECTION_STATE[aid] = False
    _normalize_active(valid_ids)
    return valid_ids, True


def get_active_account() -> str:
    """获取当前活跃账户 ID —— 恒为当前配置内有效 id(读取路径自动归一化)."""
    _sync_config_view()
    with _ACTIVE_LOCK:
        return _ACTIVE_ACCOUNT


def set_active_account(account_id: str) -> bool:
    """设置当前活跃账户.返回 True 表示成功.

    设置成功后会调用所有注册的变更回调，传入 (old_id, new_id).

    audit/#275 06 M-3: 当 ``MT_ACCOUNTS`` 显式配置 时必须校验目标账户当前已
    连接 —— 否则下单路径会把单子送到未连账户. 连接状态经
    ``_sync_config_view()`` 以全 False 种子初始化(reconfig 时重置), 因此
    "柜台已上报 connected" 是切换的必要条件(fail-closed): 未上报前任何
    显式配置下的切换都被拒. 若 ``MT_ACCOUNTS`` 未配置 (legacy / 单元测试
    路径), 跳过连接性校验保持向后兼容.
    """
    valid_ids, _ = _sync_config_view()
    if account_id not in valid_ids:
        logger.warning(f"set_active_account: 无效账户 id={account_id!r}")
        return False

    # 仅当 MT_ACCOUNTS 显式配置时走连接性严校验
    if env_str("MT_ACCOUNTS", ""):
        with _CONNECTION_STATE_LOCK:
            has_any_state = bool(_ACCOUNT_CONNECTION_STATE)
        if has_any_state and not is_account_connected(account_id):
            logger.warning(
                f"set_active_account: 账户 {account_id!r} 当前未连接, 拒绝切换 "
                f"(柜台尚未上报 connected=True)"
            )
            return False

    with _ACTIVE_LOCK:
        global _ACTIVE_ACCOUNT
        old_id = _ACTIVE_ACCOUNT
        _ACTIVE_ACCOUNT = account_id
    logger.info(f"活跃账户已切换: {old_id} → {account_id}")

    _fire_active_change_callbacks(old_id, account_id)
    return True


def get_account_info(account_id: str) -> dict[str, str] | None:
    """获取指定账户的完整信息."""
    accounts = parse_accounts()
    for a in accounts:
        if a["id"] == account_id:
            return a
    return None


def set_account_connected(account_id: str, connected: bool) -> None:
    """设置指定账户的连接状态.

    audit/#275 06 M-2 语义升级(2026-08-15): 连接状态在 reconfig 时由
    ``_sync_config_view()`` 整体重置为全 False 种子, 旧配置残留不可能再
    复活为门禁; 本方法在 ``MT_ACCOUNTS`` 显式配置时**拒绝写入**未配置
    id(堵死"未配置期写入 → 后续配置复活"的最后一条路径), 未配置
    (legacy / 单元测试路径) 时保留任意 id 写入的向后兼容习惯.
    """
    valid_ids, _ = _sync_config_view()
    if env_str("MT_ACCOUNTS", "") and account_id not in valid_ids:
        logger.warning(
            f"set_account_connected: 忽略未配置账户 {account_id!r} 的连接状态 "
            f"(当前配置 {list(valid_ids)})"
        )
        return
    with _CONNECTION_STATE_LOCK:
        _ACCOUNT_CONNECTION_STATE[account_id] = connected


def is_account_connected(account_id: str) -> bool:
    """查询指定账户是否已连接.

    audit/#275 06 M-2: 当 ``MT_ACCOUNTS`` 显式配置时, 校验 id 在当前
    ``parse_accounts()`` 返回里, 否则即便 dict 残留 True 也返回 False —
    避免 MT_ACCOUNTS 改后路由层把单子送到已注销账户.
    若 ``MT_ACCOUNTS`` 未配置 (legacy / 单元测试路径), 保留 dict 原值,
    向后兼容 ``set_account_connected("任意 id")`` 的 unit-test 习惯.
    """
    valid_ids, _ = _sync_config_view()
    if env_str("MT_ACCOUNTS", "") and account_id not in valid_ids:
        return False
    with _CONNECTION_STATE_LOCK:
        return _ACCOUNT_CONNECTION_STATE.get(account_id, False)


def get_all_account_connection_states() -> dict[str, bool]:
    """获取所有账户的连接状态快照."""
    _sync_config_view()
    accounts = parse_accounts()
    with _CONNECTION_STATE_LOCK:
        return {a["id"]: _ACCOUNT_CONNECTION_STATE.get(a["id"], False) for a in accounts}


def register_account_change_callback(cb: Callable[[str, str], None]) -> None:
    """注册账户切换回调.回调签名: (old_account_id, new_account_id)."""
    with _CALLBACKS_LOCK:
        if cb not in _ACTIVE_CHANGE_CALLBACKS:
            _ACTIVE_CHANGE_CALLBACKS.append(cb)


def unregister_account_change_callback(cb: Callable[[str, str], None]) -> None:
    """注销账户切换回调."""
    with _CALLBACKS_LOCK, contextlib.suppress(ValueError):
        _ACTIVE_CHANGE_CALLBACKS.remove(cb)


def get_account_status(account_id: str) -> dict[str, Any]:
    """获取指定账户的综合状态摘要."""
    info = get_account_info(account_id)
    connected = is_account_connected(account_id)
    active = get_active_account() == account_id
    return {
        "account_id": account_id,
        "name": info["name"] if info else account_id,
        "env": info.get("env", "") if info else "",
        "client_id": client_id_for(account_id),
        "is_connected": connected,
        "is_active": active,
        "enabled": True,
    }


def get_all_account_statuses() -> list[dict[str, Any]]:
    """获取所有账户的状态摘要列表."""
    return [get_account_status(a["id"]) for a in parse_accounts()]


__all__ = [
    "account_id_from_client_id",
    "client_id_for",
    "get_account_info",
    "get_account_status",
    "get_active_account",
    "get_all_account_connection_states",
    "get_all_account_statuses",
    "is_account_connected",
    "parse_accounts",
    "register_account_change_callback",
    "set_account_connected",
    "set_active_account",
    "unregister_account_change_callback",
]
