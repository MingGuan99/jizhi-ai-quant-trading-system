"""运行拓扑只读路由 —— P2-10「运行拓扑屏」的**数据源层**（2026-09-26）。

出处：`平台架构落地执行总谱_20260924.md` §3 P2-10（HMI 三件套①）——
「workload 状态机 / 池链新鲜度 / 引擎双探针(liveness+readiness) / 重拉循环 一屏判读」。

**过渡期口径（本件 = P2-10 的①半步）**：数据源 = heartbeat 文件 +
`configs/workload_manifest.toml`。正式态由 orchestrator 状态机供给（P2-01）——
响应体的 ``source`` / ``state_source`` **如实标注当次数据来自哪一层**，前端据此显口径，
**不静默切换**（防「过渡态被读成权威态」）。

**复用（禁止另写第二份读法 —— 仓规 `authority_sources.md`）**：
- 池链段级新鲜度 → ``pool_chain.read_chain_stages`` / ``stale_chain_stages``（P2-02 / #6257）；
- 引擎 readiness → ``watchdog.ready_probe``（同日提为公共）；liveness → ``launcher.pid_file``
  + ``launcher.pid_alive``（**本就是公共函数**，不另立副本）；
- 重拉循环 → ``watchdog.pool_rerun_state``（同日提为公共）；
- workload 身份/开关 → ``configs/workload_manifest.toml``（P1-05 / #6347）。

**纪律**（与 ``gate_health.py`` 同款；该文件有前科：裸 import 非发行包模块
⇒ 客户机一开页即 500，且前端把 500 渲染成一句与真因无关的话）：
全部 GET 只读；依赖不可用 / 文件缺失 / 内容损坏 ⇒ **一律降级**
（``available=false`` / ``state=UNKNOWN``），**绝不抛**；过渡期**不猜** —— 无证据即 UNKNOWN。
"""

from __future__ import annotations

import contextlib
import datetime as _dt
import logging
import tomllib
from pathlib import Path
from typing import Any

from fastapi import APIRouter

from my_trader_pkg.common.tz_utils import CN_TZ

topology_router = APIRouter(tags=["topology"])

logger = logging.getLogger("web.topology")

_MY = Path(__file__).resolve().parents[2]  # my_trader/
_WORKLOAD_MANIFEST = _MY / "configs" / "workload_manifest.toml"

#: workload 状态取值。过渡期由心跳**推断** ⇒ 响应必带 ``state_source`` 声明其非权威。
STATE_DISABLED = "DISABLED"
STATE_READY = "READY"
STATE_STALE = "STALE"
STATE_DOWN = "DOWN"
STATE_UNKNOWN = "UNKNOWN"


class _Unavailable(Exception):
    """某层数据不可用（含惰性 import 缺失）—— 端点在**一处**统一降级并点名。

    刻意不用「except 里 return None / []」表达失败：那与「确定为空」不可区分，
    且会被 code_debt_fail_open_returns 计为 fail-open 债务（本文件是 Web 只读面，
    允许降级，但要求**显式**降级而非静默默认值）。
    """

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def _now() -> _dt.datetime:
    # 时区走唯一权威 my_trader_pkg.common.tz_utils.CN_TZ（authority_sources.md：
    # 禁「同语义、双实现」）。原实现 _dt.timezone(_dt.timedelta(hours=8)) 是自建
    # 固定偏移时区，被 code_debt_selfmade_tz 计为债务（且与权威源可能不一致）。
    return _dt.datetime.now(CN_TZ)


def _mc() -> Any | None:
    """惰性 import 动量确认模块；Web 可能跑在无该依赖的机器上 ⇒ 失败即降级。

    ``bootstrap_gate_env`` 的前科（见 `gate_health.py::_gate_home` docstring）表明这类
    模块**不保证随发行包** ⇒ 一律惰性 import + 兜底，绝不让本路由在 import 期炸。
    """
    try:
        from my_trader_pkg.intel.momentum_confirm import pool_chain, watchdog
        from my_trader_pkg.intel.momentum_confirm.config import McConfig

        return pool_chain, watchdog, McConfig.from_env()
    except Exception as exc:  # pragma: no cover - 取决于部署面
        logger.warning("momentum_confirm 不可用（运行拓扑降级渲染）", exc_info=True)
        raise _Unavailable("momentum_confirm_unavailable") from exc


def _workloads() -> list[dict[str, Any]]:
    """读 workload SSOT（P1-05）。缺失/损坏 ⇒ 空列表（degraded，不抛）。"""
    try:
        with _WORKLOAD_MANIFEST.open("rb") as fh:
            doc = tomllib.load(fh)
    except (OSError, tomllib.TOMLDecodeError) as exc:
        logger.debug("workload_manifest 缺失/损坏: %s", _WORKLOAD_MANIFEST)
        raise _Unavailable("workload_manifest_unavailable") from exc
    out: list[dict[str, Any]] = []
    rows = doc.get("workload", [])
    if not isinstance(rows, list) or any(not isinstance(item, dict) for item in rows):
        raise _Unavailable("workload_manifest_unavailable")
    for item in rows:
        out.append(
            {
                "id": item.get("id"),
                "family": item.get("family"),
                "kind": item.get("kind"),
                "enabled": bool(item.get("enabled")),
                "takeover": bool(item.get("takeover")),
                "entry": item.get("entry"),
                "task": item.get("task"),
            }
        )
    return out


def _pool_chain_snapshot(mods: Any, today: _dt.date) -> dict[str, Any]:
    """池链段级新鲜度（复用 P2-02 权威实现；失败即降级）。"""
    pool_chain, _watchdog, mc_cfg = mods
    try:
        stages = pool_chain.read_chain_stages(mc_cfg, today)
        stale_raw = pool_chain.stale_chain_stages(mc_cfg, today)
    except Exception:
        logger.warning("池链段级读数失败（降级）", exc_info=True)
        return {"available": False, "stages": {}, "stale": [], "reason": "read_failed"}

    # ``stale_chain_stages`` 的返回形态按实现可为 dict/mapping；两种都吃下，不猜。
    stale: list[str] = []
    if isinstance(stale_raw, dict):
        stale = sorted(str(k) for k, v in stale_raw.items() if v)
    elif isinstance(stale_raw, (list, tuple, set)):
        stale = sorted(str(x) for x in stale_raw)
    rollup = (stages or {}).get("__rollup__", {}) if isinstance(stages, dict) else {}
    return {"available": True, "stages": stages, "stale": stale, "rollup": rollup, "reason": None}


def _probes_snapshot(mods: Any) -> dict[str, Any]:
    """引擎双探针：liveness（pid 文件 + 进程活）与 readiness（``mc_engine_{k}.ready.json``）。

    P5「活与就绪分离」：两者**两个探针、两个文件**，本函数只读不推断（推断在 `_infer_states`）。
    """
    _pool_chain, watchdog, mc_cfg = mods
    try:
        from my_trader_pkg.intel.momentum_confirm.config import SERIES
        from my_trader_pkg.intel.momentum_confirm.launcher import pid_alive, pid_file
    except Exception:
        logger.warning("探针依赖不可用（降级）", exc_info=True)
        return {"available": False, "engines": [], "reason": "module_unavailable"}

    engines: list[dict[str, Any]] = []
    probes_known = True
    for k in SERIES:
        try:
            pf = pid_file(mc_cfg, k)
            alive = bool(pf.exists()) and bool(pid_alive(pf))
        except Exception:
            logger.debug("liveness 读数失败 k=%d（按未知处理）", k, exc_info=True)
            alive = None
            probes_known = False
        try:
            ready, ready_age = watchdog.ready_probe(mc_cfg, k)
        except Exception:
            logger.debug("readiness 读数失败 k=%d（按未知处理）", k, exc_info=True)
            ready, ready_age = None, None
            probes_known = False
        engines.append(
            {
                "series": k,
                "liveness": {"ok": alive},
                "readiness": {"ok": None if ready is None else bool(ready), "age_sec": ready_age},
            }
        )
    return {
        "available": probes_known,
        "engines": engines,
        "reason": None if probes_known else "read_failed",
    }


def _rerun_snapshot(mods: Any, today: _dt.date) -> dict[str, Any]:
    """重拉循环：当日补跑计数 / 上次时刻（复用 watchdog 公共读出）。

    读出可能返回 ``Unknown`` ⇒ **如实标 ``known=false``**，绝不折叠成 0
    （exec-20260926 已定的反例：折叠成 ``{}`` 会让三护栏全失效）。
    """
    _pool_chain, watchdog, mc_cfg = mods
    try:
        from my_trader_pkg.common.unknown import is_unknown
    except Exception:
        return {"available": False, "known": False, "reason": "module_unavailable"}

    try:
        st = watchdog.pool_rerun_state(mc_cfg, today)
    except Exception:
        logger.warning("补跑状态读数失败（降级）", exc_info=True)
        return {"available": False, "known": False, "reason": "read_failed"}

    if is_unknown(st):
        return {"available": True, "known": False, "reason": "state_unreadable"}

    same_day = st.get("date") == today.isoformat()
    try:
        count_today = int(st.get("count", 0)) if same_day else 0
    except (TypeError, ValueError, OverflowError):
        logger.warning("补跑计数损坏（降级），不能伪报为零", exc_info=True)
        return {"available": True, "known": False, "reason": "state_unreadable"}
    return {
        "available": True,
        "known": True,
        "present": bool(st),
        "date": st.get("date"),
        "count_today": count_today,
        "last_epoch": st.get("last_epoch"),
        "reason": None,
    }


def _infer_states(
    workloads: list[dict[str, Any]],
    pool: dict[str, Any],
    probes: dict[str, Any],
    rerun: dict[str, Any],
) -> list[dict[str, Any]]:
    """把 manifest 声明 + 心跳证据合成每负载状态。

    ⚠ **这是推断，不是权威**（响应 ``state_source`` 已如实声明）。判据刻意保守：
    无证据 ⇒ ``UNKNOWN`` —— **绝不**用「看起来还行」充 ``READY``。
    只有 ``kind=="engine"`` 且有探针数据时才给 READY/STALE/DOWN，其余一律 UNKNOWN
    并附 ``evidence`` 供人读（前端显示原始证据，不替人下结论）。
    """
    engines = probes.get("engines") or []
    ready_n = sum(1 for e in engines if e.get("readiness", {}).get("ok"))
    alive_n = sum(1 for e in engines if e.get("liveness", {}).get("ok"))

    out: list[dict[str, Any]] = []
    for w in workloads:
        entry: dict[str, Any] = {
            "id": w.get("id"),
            "family": w.get("family"),
            "kind": w.get("kind"),
            "enabled": w.get("enabled"),
            "takeover": w.get("takeover"),
            "state": STATE_UNKNOWN,
            "evidence": [],
        }
        if not w.get("enabled"):
            entry["state"] = STATE_DISABLED
            entry["evidence"].append("manifest.enabled=false")
        elif w.get("kind") == "engine" and w.get("family") == "mc":
            if not probes.get("available") or not engines:
                entry["evidence"].append("probes_unavailable")
            elif ready_n > 0:
                entry["state"] = STATE_READY
                entry["evidence"].append(f"readiness_ok={ready_n}/{len(engines)}")
            elif alive_n > 0:
                entry["state"] = STATE_STALE
                entry["evidence"].append(f"alive_but_not_ready={alive_n}/{len(engines)}")
            else:
                entry["state"] = STATE_DOWN
                entry["evidence"].append(f"no_alive_no_ready=0/{len(engines)}")
            entry["evidence"].append(f"pool_stale={pool.get('stale')}")
            entry["evidence"].append(f"rerun_count_today={rerun.get('count_today')}")
        else:
            # 非 MC 引擎（watchdog/service/worker/…）的判定源尚未接线 ⇒ 明说 UNKNOWN。
            entry["evidence"].append("state_source_not_wired")
        out.append(entry)
    return out


@topology_router.get("/api/topology/snapshot", response_model=dict[str, Any])
def topology_snapshot() -> dict[str, Any]:
    """运行拓扑一屏快照（**过渡期口径**：心跳 + manifest）。

    只读；任何一层拿不到数据都降级并在 ``degraded`` 里点名，**不抛**。
    """
    now = _now()
    today = now.date()
    degraded: list[str] = []

    workloads: list[dict[str, Any]] = []
    # 读不到 ⇒ 仍走既有降级契约（空清单 + degraded 点名），不抛给 FastAPI。
    with contextlib.suppress(_Unavailable):
        workloads = _workloads()
    if not workloads:
        degraded.append("workload_manifest_unavailable")

    try:
        mods: Any | None = _mc()
    except _Unavailable:
        mods = None
    if mods is None:
        degraded.append("momentum_confirm_unavailable")
        pool: dict[str, Any] = {
            "available": False,
            "stages": {},
            "stale": [],
            "reason": "module_unavailable",
        }
        probes: dict[str, Any] = {"available": False, "engines": [], "reason": "module_unavailable"}
        rerun: dict[str, Any] = {"available": False, "known": False, "reason": "module_unavailable"}
    else:
        pool = _pool_chain_snapshot(mods, today)
        probes = _probes_snapshot(mods)
        rerun = _rerun_snapshot(mods, today)
        if not pool.get("available"):
            degraded.append("pool_chain_unavailable")
        if not probes.get("available"):
            degraded.append("probes_unavailable")
        if rerun.get("available") and not rerun.get("known"):
            degraded.append("rerun_state_unreadable")

    return {
        "generated_at": now.isoformat(),
        "source": "heartbeat",
        "source_note": "过渡期口径：heartbeat 文件 + workload_manifest；正式态由 orchestrator 供给（P2-01）",
        "state_source": "inferred_from_heartbeat",
        "degraded": degraded,
        "workloads": _infer_states(workloads, pool, probes, rerun),
        "pool_chain": pool,
        "probes": probes,
        "rerun": rerun,
    }


__all__ = ["topology_router"]
