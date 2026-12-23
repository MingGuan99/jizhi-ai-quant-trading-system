"""钉死纸交易的策略登记表与纸交易路由就绪声明（进程内，只增不删）.

策略市场运行期部署的策略只允许走纸交易撮合（2026-12-19 用户裁决）。部署器在把策略交给
运行期控制器之前登记「strategy_id → 钉定的 Sandbox ClientId」；运行期控制器只接受已登记、
且钉定目标**纸交易路由已就绪**的策略。设计见
``docs/architecture/策略市场免重启部署网格模板_方案_20261220.md`` §3。

纸交易路由就绪 = 下面两件事都由引擎装配方显式声明；未声明一律视为未就绪，新建 fail-closed：

1. :func:`declare_sandbox_clients`：节点里**实际装配成功**的 Sandbox 执行客户端。sidecar
   被关或装配失败时节点里没有 ClientId ``SH``，带 ``client_id=SH`` 的单会退回按 venue
   路由到实盘端——只钉名字不够，必须钉到确实存在的 Sandbox 客户端。
2. :func:`mark_live_last_hop_guard_installed`：实盘执行端「按登记表拒绝钉定策略命令」的
   最后一跳拒单已装好（方案 §3.2，后续 PR 落地；本模块此时尚无消费方）。

只增不删：策略被移除后登记仍保留到进程结束，宁可多拦。
"""

from __future__ import annotations

import threading
from collections.abc import Iterable

#: 允许钉定的 ClientId —— 纸交易 sidecar / paper 模式的 Sandbox 执行客户端键。
PAPER_PIN_CLIENT_IDS = frozenset({"SH", "SZ", "BJ"})

_lock = threading.Lock()
_pinned: dict[str, str] = {}
_sandbox_clients: set[str] = set()
_last_hop_guard: dict[str, bool] = {"installed": False}


def pin(strategy_id: str, client_id: str) -> None:
    """登记钉定；同值重复登记幂等，改钉到别的 client 或非 Sandbox client 一律拒绝。"""

    sid = str(strategy_id).strip()
    cid = str(client_id).strip().upper()
    _, sep, tag = sid.rpartition("-")
    if not sep or not tag or tag == "None":
        raise ValueError(f"纸交易钉定需要确定的 strategy_id（显式 order_id_tag），收到 {sid!r}")
    if cid not in PAPER_PIN_CLIENT_IDS:
        raise ValueError(
            f"纸交易钉定只允许 Sandbox 执行客户端 {sorted(PAPER_PIN_CLIENT_IDS)}，收到 {cid!r}"
        )
    with _lock:
        existing = _pinned.get(sid)
        if existing is not None and existing != cid:
            raise ValueError(f"策略 {sid} 已钉定到 {existing}，拒绝改钉到 {cid}")
        _pinned[sid] = cid


def pinned_client_id(strategy_id: str) -> str | None:
    """已登记策略的钉定 ClientId；未登记返回 ``None``。"""

    with _lock:
        return _pinned.get(str(strategy_id).strip())


def is_paper_pinned(strategy_id: str) -> bool:
    """该策略是否已登记钉死纸交易。"""

    return pinned_client_id(strategy_id) is not None


def declare_sandbox_clients(client_ids: Iterable[str]) -> None:
    """引擎装配方声明节点里实际存在的 Sandbox 执行客户端（只增不删）。"""

    ids = {str(c).strip().upper() for c in client_ids}
    unknown = ids - PAPER_PIN_CLIENT_IDS
    if unknown:
        raise ValueError(
            f"只能声明 Sandbox 执行客户端 {sorted(PAPER_PIN_CLIENT_IDS)}，收到 {sorted(unknown)}"
        )
    with _lock:
        _sandbox_clients.update(ids)


def mark_live_last_hop_guard_installed() -> None:
    """实盘执行端的钉定策略拒单已装好（只置位不复位）。"""

    with _lock:
        _last_hop_guard["installed"] = True


def paper_routing_unready_reason(strategy_id: str) -> str | None:
    """该策略纸交易路由未就绪的原因；就绪返回 ``None``（运行期新建前必须为 ``None``）。"""

    sid = str(strategy_id).strip()
    with _lock:
        cid = _pinned.get(sid)
        present = cid in _sandbox_clients
        guarded = _last_hop_guard["installed"]
    if cid is None:
        return f"策略 {sid!r} 未登记纸交易钉定"
    if not present:
        return (
            f"策略 {sid!r} 钉定的 Sandbox 执行客户端 {cid} 未在本节点装配"
            "（纸交易 sidecar 关闭或装配失败）"
        )
    if not guarded:
        return "实盘执行端尚未装好钉定策略拒单（最后一跳），不允许新建纸交易策略"
    return None


__all__ = [
    "PAPER_PIN_CLIENT_IDS",
    "declare_sandbox_clients",
    "is_paper_pinned",
    "mark_live_last_hop_guard_installed",
    "paper_routing_unready_reason",
    "pin",
    "pinned_client_id",
]
