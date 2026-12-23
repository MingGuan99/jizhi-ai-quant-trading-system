"""盘后即时生成**下一交易日**短线作战清单（2026-12-10 用户裁决）。

观察池（``st_review`` 19:07）生成后，用户要求“作战清单也第一时间生成”，而不是
等次日 08:30。本模块在 ``st_review`` 成功后立即：

1. 复制生产库到临时副本（``sqlite3`` backup，WAL 一致），用副本跑
   ``run_st_core(target=下一交易日)`` —— 计算与发布都在副本，**常驻
   ``st_pool_entries`` 一行不写**；产物仍落生产 ``st_dir``（只落文件）；
2. 对刚发布的 ``st_core_<下一交易日>.json`` 走既有 ``sign_published_core``
   自动二签，使页面当晚即可见；
3. 次日 08:30 的正式 ``st_core`` 仍负责提交常驻表（用户裁决“只落文件，
   08:30 再提交常驻表”），并沿用晚间清单的 ``entered_ts`` 让前端“新”徽章
   只标刷新新进股票。

失败边界：非交易日/下一日非交易日跳过；会话窗口（D 15:00 至次一交易日 09:15）外
跳过（2026-12-12 全泳道统一编排 ``next_session_publish``）；``run_st_core`` 降级或失败只返回
状态，不写生产表；二签失败只标记 ``signed=false``，次日 08:30 仍会再签。
"""

from __future__ import annotations

import logging
import sqlite3
import tempfile
from contextlib import closing
from datetime import date
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.intel.next_session_publish import attach_next_session, session_gate
from my_trader_pkg.intel.st.portfolio import run_st_core
from my_trader_pkg.intel.st.second_sign import sign_published_core
from my_trader_pkg.market.trading_session import is_trading_day, next_trading_day

logger = logging.getLogger("intel.st.next_day")

CoreRunner = Callable[..., dict[str, Any]]
Signer = Callable[[Any, Path], dict[str, Any]]


class _CfgWithDb:
    """只替换 ``db_path`` 的 cfg 代理：其余属性（st_dir/配置）全部委托生产 cfg。"""

    def __init__(self, cfg: Any, db_path: Path) -> None:
        object.__setattr__(self, "_cfg", cfg)
        object.__setattr__(self, "_db_path", db_path)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._cfg, name)

    @property
    def db_path(self) -> Path:
        return self._db_path


def _copy_database(source: Path, target: Path) -> None:
    """SQLite 在线备份到临时副本（含 WAL 已提交页），失败不返回半成品。"""
    target.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(str(source))) as src, closing(sqlite3.connect(str(target))) as dst:
        src.backup(dst)


def with_next_day(ctx: Any, result: dict[str, Any]) -> dict[str, Any]:
    """st_review 结果后置：成功且非 dry-run 时立刻发布次日清单（统一编排）。"""
    return attach_next_session(
        ctx,
        result,
        batch="st_review",
        stats_key="next_day_core",
        label="次日清单",
        publisher=publish_next_day_core,
        skip_degraded=True,
    )


def publish_next_day_core(
    cfg: Any,
    day: date,
    *,
    runner: CoreRunner | None = None,
    signer: Signer | None = None,
    now: Any = None,
) -> dict[str, Any]:
    """在 ``day`` 收盘评审成功后发布 ``day+1`` 的作战清单（只落文件）。"""
    if not is_trading_day(day):
        return {"ok": False, "status": "skip_non_trading_day", "day": day.isoformat()}
    target = next_trading_day(day)
    if target <= day or not is_trading_day(target):
        return {
            "ok": False,
            "status": "skip_next_non_trading_day",
            "day": day.isoformat(),
            "target_day": target.isoformat(),
        }
    clock = now or now_cn()
    # 统一日期闸：只在 D 的会话窗口（D 15:00 至次一交易日 09:15）内发布，不放宽跨日补录。
    gated, gate = session_gate(day, now=clock)
    if gated is None:
        return gate
    run = runner or run_st_core
    with tempfile.TemporaryDirectory(prefix="st-core-next-") as tmp:
        db_copy = Path(tmp) / "intel.sqlite"
        _copy_database(Path(cfg.db_path), db_copy)
        result = run(_CfgWithDb(cfg, db_copy), today=target, preview_next_day=True)
        if not result.get("ok"):
            return {
                "ok": False,
                "status": "core_failed",
                "day": day.isoformat(),
                "target_day": target.isoformat(),
                "message": str(result.get("message") or "")[:300],
            }
        if result.get("degraded"):
            return {
                "ok": False,
                "status": "core_degraded",
                "day": day.isoformat(),
                "target_day": target.isoformat(),
                "message": str(result.get("message") or "")[:300],
            }
        stats = result.get("stats")
        path_raw = stats.get("path") if isinstance(stats, dict) else None
        if not isinstance(path_raw, str) or not path_raw:
            return {
                "ok": False,
                "status": "core_path_missing",
                "day": day.isoformat(),
                "target_day": target.isoformat(),
            }
        path = Path(path_raw)
        signed: dict[str, Any] = {"ok": False, "reason": "not_attempted"}
        try:
            signed = (signer or sign_published_core)(cfg, path)
        except Exception as exc:  # 二签失败不撤回清单，次日 08:30 会再签
            logger.warning("次日清单二签失败 (day=%s): %r", day, exc)
            signed = {"ok": False, "reason": f"{type(exc).__name__}: {exc}"[:200]}
        return {
            "ok": True,
            "status": "published",
            "day": day.isoformat(),
            "target_day": target.isoformat(),
            "path": str(path),
            "signed": bool(signed.get("ok")),
            "signature": signed,
            "generated_at": clock.isoformat(),
        }
