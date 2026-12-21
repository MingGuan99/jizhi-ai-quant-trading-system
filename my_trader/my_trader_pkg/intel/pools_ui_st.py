"""ST 正式件与显式补件的共用只读校验。"""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import date, datetime
from pathlib import Path
from typing import Any

from my_trader_pkg.common.unknown import is_unknown
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.historical_pool_artifacts import historical_available_time
from my_trader_pkg.intel.pool_read_contract import PoolContractError, read_close_scan_artifact
from my_trader_pkg.intel.pools_ui_registry import _verify_dated_projection

logger = logging.getLogger("intel.pools_ui")


def _verify_close_environment(
    cfg: IntelConfig, d: date, meta: dict[str, Any], digest: Callable[[list[Any]], str]
) -> None:
    from my_trader_pkg.intel.store import IntelStore

    if not cfg.db_path.is_file():
        raise PoolContractError("扫描环境缺失或错日")
    with IntelStore.open_read_only(cfg.db_path) as store:
        env = store.st_env_by_date(d.isoformat())
    _, proof = read_close_scan_artifact(Path(meta["source_path"]), d, env, digest)
    if proof["sha256"] != meta.get("raw_sha256"):
        raise PoolContractError("扫描质量证明与首次读取字节不一致")


def _degrade_by_scan_failure_receipt(cfg: IntelConfig, d: date, meta: dict[str, Any]) -> None:
    """若当日有 st_scan 硬降级故障收据, 把保留的旧结论显式降级并封执行。

    P1-3 (2026-12-03 审计): 硬降级重跑不替换旧日文件, 但读侧不得把保留件当
    「最新有效新鲜数据」。本函数只从 ``st.scan`` 日文件读面 (本模块
    :func:`st_projection_matches`) 进入, ``st.watch`` / ``st.core`` 读面不走本函数,
    不把扫描故障误扩散到下游常驻池节点。成员身份保留 (DS-5 口径: DEGRADED 可携带
    仍有效的旧事实及身份, 只封新增执行)。
    """
    from my_trader_pkg.intel.st.pool_artifacts import read_scan_failure_receipt

    receipt = read_scan_failure_receipt(cfg, d)
    if receipt is None:
        return
    reasons = receipt.get("reasons")
    reason_list = (
        [str(reason).strip() for reason in reasons if str(reason).strip()]
        if isinstance(reasons, list)
        else []
    )
    meta.update(
        degraded=True,
        read_status="DEGRADED",
        execution_blocked=True,
        promotion_eligible=False,
        note=meta.get("note") or "st_scan_degraded_attempt",
        degrade_reasons=reason_list,
    )


def st_projection_matches(
    cfg: IntelConfig, d: date, meta: dict[str, Any], *, cutoff: datetime | None = None
) -> bool:
    """短线盘后日文件匹配库扫描，功能观察快照匹配原 CONTROL 用途证明。

    RD-V2-01：请求时点显式传入时按请求截止判定补件可见性，不用查看时墙钟。
    """
    from my_trader_pkg.intel.pools_ui import _st_preopen_result_proof, now_cn
    from my_trader_pkg.intel.st.pool_artifacts import payload_hash
    from my_trader_pkg.common.tz_utils import as_cn

    cutoff = as_cn(cutoff) if cutoff is not None else as_cn(now_cn())

    if not meta.get("exists"):
        _verify_dated_projection(meta, d, cutoff)
        return True
    from my_trader_pkg.intel.st import historical_artifacts as st_hist

    if st_hist.is_historical_document(meta):
        valid = st_hist.apply_historical_meta(d, meta)
        available = historical_available_time(meta.get("historical_available_at"))
        if valid and not is_unknown(available) and available <= cutoff:
            status = "VALID_EMPTY" if meta["empty"] else "VALID_NONEMPTY"
            if meta["degraded"]:
                status = "DEGRADED"
            meta.update(
                read_status=status,
                empty=status == "VALID_EMPTY",
                source_biz_date=d.isoformat(),
                source_sha256=meta.get("raw_sha256"),
                read_as_of=cutoff.isoformat(),
            )
            return True
        if valid and not is_unknown(available) and available > cutoff:
            # 补件晚于请求截止：PIT 视图不得看到未来数据，保留回补标签待研究视图读取。
            meta.update(
                note="st_historical_not_available",
                read_status="STALE",
                degraded=True,
                empty=True,
                execution_blocked=True,
                read_as_of=cutoff.isoformat(),
            )
            return False
        meta.update(read_status="STALE" if valid else "INVALID", degraded=True, empty=False)
        return False
    raw_payload = meta.get("payload")
    payload = raw_payload if isinstance(raw_payload, dict) else {}
    payload_meta = payload.get("meta")
    payload_meta = payload_meta if isinstance(payload_meta, dict) else {}
    preopen = payload_meta.get("purpose") in (
        "st_preopen_functional",
        "st_functional_observation",
    ) or payload_meta.get("snapshot_phase") in ("preopen", "daily_observation")
    if not _verify_dated_projection(meta, d, cutoff, payload_hash, require_digest=not preopen):
        meta["execution_blocked"] = True
        return False
    env_quality = payload.get("env") if isinstance(payload, dict) else None
    env_quality = env_quality if isinstance(env_quality, dict) else {}
    if payload_meta.get("shadow") is True or any(
        env_quality.get(key) is True
        for key in ("daily_observation", "stage_uncertain", "stage_score_is_lower_bound")
    ):
        meta.update(execution_blocked=True, promotion_eligible=False)
    meta.update(
        snapshot_id=payload.get("snapshot_id") or meta.get("scan_id"),
        snapshot_payload_hash=payload.get("payload_hash"),
        snapshot_as_of=payload.get("generated_at"),
    )
    if payload_meta.get("engine", "st.scoring") != "st.scoring" or (
        isinstance(payload, dict)
        and payload.get("snapshot_id", "close") != "close"
        and payload_meta.get("snapshot_phase") not in ("preopen", "daily_observation")
    ):
        meta.update(
            read_status="INVALID",
            degraded=True,
            empty=False,
            execution_blocked=True,
            load_error="短线正式快照泳道或层身份不匹配",
        )
        return False
    if meta.get("read_status") == "DEGRADED":
        # 合法降级发布：旧事实与来源身份保留，只封新增执行；降级件不要求
        # 「有效收盘结论」质量证明（该证明只对非降级发布成立）。
        meta.update(execution_blocked=True, promotion_eligible=False)
        if not preopen:
            # 同日故障收据若更晚出现, 补降级原因 (状态已是 DEGRADED, 只增强可解释性)。
            _degrade_by_scan_failure_receipt(cfg, d, meta)
        return True
    degraded_publication = False
    try:
        if preopen:
            if meta.get("note") != "stale" and not meta.get("load_error"):
                proof = _st_preopen_result_proof(meta)
                if proof is not None:
                    return True
        else:
            _verify_close_environment(cfg, d, meta, payload_hash)
            # 旧文件已通过同次发布核验, 但当日最近一次收盘尝试是硬降级 (故障收据):
            # 保留观测成员, 显式降级并封执行, 不得再当「最新有效新鲜数据」。
            _degrade_by_scan_failure_receipt(cfg, d, meta)
            return True
    except PoolContractError as exc:
        reason = str(exc)
        meta["read_rejection_reason"] = reason
        # 「不是有效收盘结论」= 未证明非降级的发布：这是合法降级结论，记
        # DEGRADED 而非 INVALID（坏载荷/身份不符才记 INVALID）。
        degraded_publication = reason == "扫描产物不是有效收盘结论"
        if not degraded_publication and not (
            reason.startswith("扫描环境") or reason == "扫描产物与环境不属于同次扫描"
        ):
            meta["read_status"] = "INVALID"
    except Exception as exc:
        logger.warning("短线池投影版本核验失败: %r", exc)
        meta["read_rejection_reason"] = "扫描质量证明不可用"
    # 投影失配 = fail-closed 拒读 (数据在盘但未通过版本核验), 与「读盘失败」
    # 语义不同: 旧实现写 load_error 被前端渲染成「加载失败 + 重试」(A-B06-3),
    # 误导为故障; 改走 degraded + note, 前端按降级态诚实标注 (G7 降级落 UI).
    # 既有 load_error (真实读盘错误) 不覆盖, 仍按加载失败渲染.
    if not meta.get("load_error"):
        meta["note"] = "st_publication_degraded" if degraded_publication else "st_snapshot_mismatch"
    meta.update(
        degraded=True,
        empty=False,
        read_status="INVALID" if meta.get("read_status") == "INVALID" else "DEGRADED",
        execution_blocked=True,
    )
    return False


def st_snapshot_fields(
    payload: dict[str, Any], payload_meta: dict[str, Any], source_biz_date: Any
) -> dict[str, str | None]:
    """st.scan 节点的快照日期与阶段字段：只认原产物显式值，盘后件缺项按文件业务日补。

    盘后（snapshot_id=close）件不带盘前观察字段；执行日/行情截至/来源日即文件业务日，
    阶段即盘后，缺失只补不覆盖（含生成端补写前已落盘的旧文件）。目标可投域日等盘前
    概念不造值，读侧按「不适用」展示。
    """
    out: dict[str, str | None] = {}
    for key in ("execution_date", "market_asof", "target_universe_date", "source_date"):
        value = payload_meta.get(key)
        if key == "source_date" and value is None:
            value = source_biz_date
        try:
            ok = isinstance(value, str) and date.fromisoformat(value).isoformat() == value
        except ValueError:
            ok = False
        out[key] = value if ok else None
    phase = payload_meta.get("snapshot_phase")
    out["snapshot_phase"] = (
        phase if phase in ("preopen", "daily_observation", "midday", "close") else None
    )
    stamp = payload.get("date")
    if payload.get("snapshot_id") == "close" and isinstance(stamp, str):
        for key in ("execution_date", "market_asof", "source_date"):
            out[key] = out[key] or stamp
        out["snapshot_phase"] = out["snapshot_phase"] or "close"
    return out
