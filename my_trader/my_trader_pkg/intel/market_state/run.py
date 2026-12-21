"""MSAS 日频批入口 (16:45) + CLI —— SPEC §10/§12 (M1 影子期).

run_batch --batch market_state 分派至此 (心跳由 run_batch 统一写); CLI 供:
- 查看或首次生成日快照: --date YYYYMMDD
- PIT 历史回放重建: --rebuild-history --days N --end YYYYMMDD (M1 验收)
- 人工降档: --manual-lower R0|R1|R2|R3 --reason ... (只降不升, §8.3)
- 覆盖率闸: --coverage
- 回标定复验报告: --calibration (SPEC §5.4.5 遗留项的可复跑入口)
- 只读查看: --show

影子期纪律: 只落盘 + 注记, 零行为消费 (任何下游接线须用户裁决, SPEC §7/§13)。
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import logging
import sys
from pathlib import Path
from typing import Any

from my_trader_pkg.common.audit import exclusive_file_lock
from my_trader_pkg.common.tz_utils import CN_TZ, cn_trading_day, now_cn
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.market_state import adapt as _adapt
from my_trader_pkg.intel.market_state import chaos as _chaos
from my_trader_pkg.intel.market_state import center as _center
from my_trader_pkg.intel.market_state import constants as _C
from my_trader_pkg.intel.market_state import faces as _faces
from my_trader_pkg.intel.market_state import formal_recovery as _recovery
from my_trader_pkg.intel.market_state import layers as _layers
from my_trader_pkg.intel.market_state import stock as _stock
from my_trader_pkg.intel.market_state import store as _store
from my_trader_pkg.intel.market_state.store import with_manual_lower
from my_trader_pkg.intel.market_state.temperature import (
    FORMAL_MOMENTUM_CUTOFF,
    load_temperature_market_input,
    publish_momentum_readings,
    verified_momentum_summary,
)

logger = logging.getLogger("intel.market_state")

_MANUAL_BANDS = ("R0", "R1", "R2", "R3")


def _momentum_layer(
    cfg: Any, day: _dt.date, *, cutoff: _dt.datetime | None = None
) -> dict[str, Any]:
    existing = _store.read_state(cfg, day)
    if existing is not None:
        return verified_momentum_summary(Path(cfg.market_state_dir), existing) or {}
    cutoff = cutoff or min(_dt.datetime.combine(day, FORMAL_MOMENTUM_CUTOFF), now_cn())
    try:
        market = load_temperature_market_input(day, cutoff)
        return publish_momentum_readings(cfg, day, market, cutoff, clock=now_cn)
    except Exception as exc:  # 只读附注的失败不阻断五面快照。
        logger.warning("逐证券动量不可用 %s: %s", day, exc)
        return {
            "status": "insufficient",
            "source_date": day.isoformat(),
            "available_at": None,
            "cutoff": cutoff.isoformat(),
            "reason": "market_input_or_publication_unavailable",
            "detail_reason": str(exc),
        }


def thermometer_readiness(cfg: Any, biz_date: _dt.date) -> dict[str, Any]:
    """当日 thermometer 读数就绪度 (上游批序闸的显式标注, 2026-09-29).

    2026-09-28 实机批序倒置: ``state_20260928.json`` 的 ``faces.E`` 于 **17:06:30**
    落为 ``status="missing"`` (note「温度计连续缺失」), 而当日 thermometer 读数
    **19:09:45** 才出 (``logs/run_batch_thermometer_20260928.log:5``)。读数本体
    没错 —— ``center.fuse_r`` 按 §5.3.3 对 E 缺失置 ``r_e=0.0`` (最保守), 叠加
    ``chaos_type=['C']`` 把 ``r_eff`` 钉 0; 错在**心跳 message 把兜底 0 与真实 r
    打印在同一格** (「状态 R0 r_eff 0.0 (r 0.0) u_state chaotic」), 极易被读成
    「市场瓦解」。

    本函数只做**就绪度标注**: 判据 = 当日温度计文件在场 **且** ``ok is True``
    (温度计自身契约: 失败读数也照落盘并记 ``ok=false``, 故「文件存在」不等于
    「读数可用」)。**不改任何数值语义** —— r_e 兜底保留、``chaos_discount`` 不动,
    也**不**把就绪度塞进 ``degraded`` (后者语义是混沌态/面缺失的业务读数)。
    """
    from my_trader_pkg.intel.thermometer import read_thermo

    t = read_thermo(cfg, biz_date)
    ready = bool(isinstance(t, dict) and t.get("ok") is True)
    return {
        "upstream": "thermometer",
        "expected_date": biz_date.isoformat(),
        "ready": ready,
        "reading_date": (t or {}).get("date"),
        "stage": (t or {}).get("stage"),
        "score": (t or {}).get("score"),
        "note": (
            "当日温度计读数在场 (E 面直取当日)"
            if ready
            else "当日温度计读数未就绪 (缺失/损坏/日期不符/读数 ok=false) ⇒ "
            "E 面走上一交易日读数 (stale) 或 missing, r_e 按 §5.3.3 代入兜底档"
        ),
    }


def _readiness_annotation(cfg: Any, biz_date: _dt.date, snapshot: dict[str, Any]) -> dict[str, Any]:
    """快照里的上游就绪度标注 (只增字段); **绝不因标注失败拖垮中枢落盘**.

    与 M4/M5/四层注记同款纪律 (``run_market_state`` 里各自的 try/except): 就绪度
    是附加诚实层, 读不到 (缺配置/IO 异常) 时记 warning + 标注 ``status="unknown"``,
    快照照落 —— 2026-09-14 加固钉的同一取向 (注记异常不得丢日快照)。
    """
    try:
        face_e = snapshot.get("faces", {}).get("E") or {}
        r_e = snapshot.get("R", {}).get("r_e")
        # 兜底判据 (2026-09-29 盲审 B1-3 修): 看 ``center.fuse_r`` 是否真的走了
        # 「E 面 stage 不在系数表」的 fail-closed 分支 (center.py:64-73), 而**不是**
        # 看数值是否恰为 0.0 —— 「瓦解」档的**真实**系数就是 0.0 (constants.py:13),
        # 上一交易日瓦解时 status="stale" + r_e=0.0 是**真实读数**, 按数值判会把真实
        # 值标成兜底值 (与本层自身注释、faces.py:84-92、constants.py:13 三处矛盾),
        # 而 r_e_fallback 的用途正是判别「市场瓦解 vs 数据缺失」。
        # 只做**系数表成员判定** (与 center 同一张 C.R_E_COEFF 权威表, 不重写数值规则)。
        stage = face_e.get("stage")
        r_e_fallback = bool(
            (stage if isinstance(stage, str) else "") not in _C.R_E_COEFF
            and isinstance(r_e, (int, float))
            and float(r_e) == 0.0
        )
        return {
            "upstream": "thermometer",
            "gate": "upstream_batch_order",
            "thermometer": thermometer_readiness(cfg, biz_date),
            "e_face": {
                "status": face_e.get("status"),
                "date": face_e.get("date"),
                "r_e": r_e,
                # 兜底 = E 面 stage 不在 center 系数表 (fuse_r 走 else 分支置 0.0);
                # stale 走的是上一交易日**真实**系数 —— 含「瓦解」档的真实 0.0 ——
                # 属「非当日读数」而非兜底 0, 故不得标 fallback。
                "r_e_fallback": r_e_fallback,
            },
        }
    except Exception as e:  # 附加标注层绝不炸中枢 (同 M4/M5 纪律)
        logger.warning("上游就绪度标注失败 (中枢照常落盘): %r", e)
        return {
            "upstream": "thermometer",
            "gate": "upstream_batch_order",
            "status": "unknown",
            "note": f"就绪度标注失败: {e!r}",
        }


def _e_face_annotation(snapshot: dict[str, Any]) -> str:
    """心跳 message 的 E 面诚实后缀 (兜底 0 不得与真实 r 混显).

    只对 ``status != "ok"`` 的两个形态加话术 (二者语义不同, 必须可判别):
    - ``missing`` → ``r_e=0.0`` 是**兜底值**, 不是市场读数;
    - ``stale`` → 沿用上一交易日读数, 不是当日真实读数。
    """
    face_e = snapshot.get("faces", {}).get("E") or {}
    status = str(face_e.get("status") or "")
    r_e = snapshot.get("R", {}).get("r_e")
    if status == "missing":
        return (
            f" · E 面缺失(当日温度计读数未就绪) → r_e={r_e} 与下游 r 为**兜底值**, "
            "非市场判断, 勿按「瓦解」解读"
        )
    if status == "stale":
        return f" · E 面陈旧(当日温度计读数未就绪) → 沿用 {face_e.get('date')} 读数, 非当日真实读数"
    return ""


def run_market_state(cfg: Any, *, biz_date: _dt.date | None = None) -> dict[str, Any]:
    """状态中枢日频快照 (PIT): 五面 → 混沌 → R → 迟滞 → 人工降档 → 落盘."""
    if not cfg.msas_enabled:
        return {"ok": True, "degraded": False, "message": "MSAS_ENABLED=0 跳过", "stats": {}}
    if biz_date is None:
        biz_date = business_day()
    # 写盘前交易日闸 (2026-10-06 收口, 权威单源): 非交易日**无当日截面** (亦无上游批
    # 可聚合), 落快照只会污染 U4 历史与迟滞链 (C 型 → r=0 → 节后被 +0.2/日限幅压制)。
    # 原闸只拦缺省当日路径, 显式 ``biz_date`` (手工 ``--date`` 与**历史回填循环**)
    # 一律照写 —— 2026-09-11 06:00 一次性回填实证: 回填循环按 ``weekday() < 5`` 近似
    # 判日 (产出 179 枚 = 01-05..09-10 全部工作日), 把 11 枚**工作日型假日**
    # (02-16..02-23 / 04-06 / 05-01 / 05-04 / 05-05 / 06-19) 当历史日写盘, 后被归档
    # 到 ``market_state/archive_reversed_20260911/``。此处是**所有**生成端 (日频批 /
    # ``--date`` / ``--rebuild-history`` / 未来任何回填归档脚本) 写盘前的唯一闸门,
    # 与 ``_rebuild_history`` 的日列表过滤**同源同判据** (后者避免无谓计算并单独报
    # ``skipped_non_session`` 计数, 不构成第二套日历)。
    #
    # 返回契约 (2026-10-06 独立审计条件④ 登记): 非交易日路径的 ``stats`` 由 master 的
    # ``{}`` 变为 ``{"skipped": "non_trading_day", "biz_date": <ISO>}``, message 同步变为
    # 含机器可读标记 ``skipped=non_trading_day`` (旧文案无该标记)。全仓**唯一生产消费者**
    # = ``intel/run_batch.py`` 的 market_state 分派 (把 ``r["message"]`` / ``r.get("stats")
    # or {}`` 原样透传进 ``BatchResult`` 与心跳; 无任何按旧文案或空 ``stats`` 分支者);
    # ``scripts/intel_batch_watchdog.py`` 对 market_state 只判 ``ok is False`` (不进退化族)。
    # 批内本路径仅当 ``--date`` 绕过 run_batch 入口闸时到达 (缺省当日已被入口闸先行拦下)。
    from my_trader_pkg.intel.trading_day_gate import is_trading_day_for_gate

    if not is_trading_day_for_gate(biz_date):
        logger.warning(
            "MSAS 非交易日跳过 skipped=non_trading_day (biz_date=%s): 无当日截面, 不落快照",
            biz_date.isoformat(),
        )
        return {
            "ok": True,
            "degraded": False,
            "message": (
                f"非交易日跳过 skipped=non_trading_day (biz_date={biz_date.isoformat()}; "
                "cn_trading_day=自然日, schtasks 周中假期照触发)"
            ),
            "stats": {"skipped": "non_trading_day", "biz_date": biz_date.isoformat()},
        }
    path = _store.state_path(cfg, biz_date)
    try:
        authority = _recovery.running_authority(biz_date, now_cn())
    except _recovery.EVIDENCE_ERRORS as exc:
        return {
            "ok": False,
            "degraded": True,
            "message": f"市场状态原槽授权不可核：{exc}",
            "stats": {"reason": "market_state_invocation_unverified"},
        }
    path.parent.mkdir(parents=True, exist_ok=True)
    with exclusive_file_lock(path.with_suffix(".lock")):
        if path.exists():
            result = _reuse_formal_snapshot(cfg, biz_date, path)
        else:
            observed = now_cn()
            if observed < _dt.datetime.combine(biz_date, FORMAL_MOMENTUM_CUTOFF):
                return {
                    "ok": False,
                    "degraded": True,
                    "message": "正式截点尚未到达，不生成当日首版",
                    "stats": {"reason": "formal_cutoff_not_reached"},
                }
            result = _publish_formal_snapshot(cfg, biz_date, authority=authority)
    if authority is not None and result["ok"]:
        try:
            result["stats"]["recovery"] = _recovery.recover_until(cfg, biz_date, authority, now_cn)
        except _recovery.EVIDENCE_ERRORS as exc:
            logger.warning("市场状态 %s 补发读写证据不可核: %s", biz_date, exc)
            result["stats"]["recovery"] = {"status": "blocked", "reason": str(exc)}
    return result


def _reuse_formal_snapshot(cfg: Any, biz_date: _dt.date, path: Path) -> dict[str, Any]:
    snapshot = _store.read_state(cfg, biz_date)
    if snapshot is None or not all(
        isinstance(snapshot.get(key), dict) for key in ("faces", "R", "data_quality", "uncertainty")
    ):
        return {
            "ok": False,
            "degraded": True,
            "message": f"{biz_date} 市场状态首版不可读或业务日不符",
            "stats": {"path": str(path), "reason": "formal_snapshot_invalid"},
        }
    if snapshot.get("availability_evidence") == "kernel_creation_marker_v1":
        from my_trader_pkg.intel.market_state.formal_versions import commit_first_snapshot

        try:
            commit_first_snapshot(path)
        except _recovery.EVIDENCE_ERRORS as exc:
            return {
                "ok": False,
                "degraded": True,
                "message": str(exc),
                "stats": {"reason": "first_commit_missing"},
            }
    momentum = verified_momentum_summary(path.parent, snapshot) or {}
    valid = momentum.get("status") != "unreadable"
    stats = {
        "path": str(path),
        "reused": valid,
        "momentum": _momentum_status(momentum),
    }
    if not valid:
        logger.warning("市场状态 %s 正式动量明细复核失败: %s", biz_date, momentum["detail_reason"])
        return {
            "ok": False,
            "degraded": True,
            "message": f"{biz_date} 正式动量明细复核失败：{momentum['detail_reason']}",
            "stats": stats,
        }
    quality = snapshot["data_quality"]
    state = snapshot["uncertainty"].get("u_state")
    stats.update(u_state=state, r_eff=with_manual_lower(cfg, snapshot)["R"].get("r_eff"))
    return {
        "ok": True,
        "degraded": bool(
            state != "clear" or quality.get("stale_faces") or quality.get("missing_faces")
        ),
        "message": f"复用 {biz_date} 市场状态首版{_e_face_annotation(snapshot)}",
        "stats": stats,
    }


def _momentum_status(momentum: dict[str, Any]) -> dict[str, Any]:
    return {key: momentum[key] for key in ("status", "reason", "detail_reason") if key in momentum}


def _publish_formal_snapshot(
    cfg: Any, biz_date: _dt.date, *, authority: dict[str, Any] | None
) -> dict[str, Any]:
    input_cutoff = min(_dt.datetime.combine(biz_date, FORMAL_MOMENTUM_CUTOFF), now_cn())
    faces = _faces.read_all_faces(cfg, biz_date)
    hist_tuples = _store.history_tuples(cfg, biz_date, limit=250)
    chaos = _chaos.classify_chaos(faces, hist_tuples)
    r_ctx = _center.fuse_r(
        faces, boundary_faces=list(chaos.get("details", {}).get("u2_boundary_faces") or [])
    )
    cand = _center.chaos_discount(r_ctx["r"], chaos)
    prev = _store.read_prev_state(cfg, biz_date)
    hyst = _center.apply_hysteresis(prev, cand, chaos["u_state"])
    manual = _store.latest_manual(cfg, biz_date)
    r_eff_before_manual = hyst["r_eff"]
    r_eff, manual_ctx = _center.apply_manual_lower(r_eff_before_manual, manual)
    hyst["r_eff"] = r_eff
    hyst["stage"] = _center.r_band(r_eff)
    snapshot = _center.assemble_snapshot(
        biz_date,
        faces,
        chaos,
        r_ctx,
        hyst,
        manual_ctx,
        generated_at=now_cn().isoformat(),
    )
    snapshot["R"]["r_eff_before_manual"] = r_eff_before_manual
    if manual is not None and manual_ctx is not None:
        manual_ctx["at"] = manual.get("at")
    # 上游就绪度标注 (2026-09-29, 只增字段): 当日 thermometer 读数是否在场 —— E 面
    # 缺失时 center.fuse_r 的 r_e=0.0 是**兜底值**而非市场读数 (2026-09-28 实机
    # 17:06 落盘 / 19:09 温度计才出读数)。落进工件使快照自证就绪度 (不只靠日志与
    # message); 既有 schema 字段 (faces/R/uncertainty/data_quality/...) 语义值域不变。
    snapshot["data_readiness"] = _readiness_annotation(cfg, biz_date, snapshot)
    # M4 个股层冷热特征逐日沉淀 (SPEC §6.5, 只落盘不消费) —— 先于注记装配, 使
    # layers.stock 读到当日工件; 同注记层纪律: 异常只留痕不炸中枢 (快照照落,
    # 特征序列缺当日工件 → 注记诚实 insufficient, 禁写空工件顶掉已有序列)
    try:
        _stock_res = _stock.accumulate_stock_features(cfg, biz_date)
        logger.info(
            "M4 个股特征沉淀: %s (%s 码)", _stock_res["status"], _stock_res.get("n_codes", 0)
        )
    except Exception as e:
        logger.warning("M4 个股特征沉淀失败 (中枢照常落盘): %r", e)
        _stock_res = {"status": "error", "note": f"个股特征沉淀异常: {e!r}"}
    try:
        # 注记装配整体兜底: 该调用在 write_state **之前**, 冒泡即丢掉整份日快照
        # (2026-09-14 加固; 层内已有各自守卫, 此处防装配层自身的意外)
        snapshot["layers"] = _layers.build_layer_notes(cfg, biz_date)
    except Exception as e:
        logger.warning("四层注记装配失败 (中枢照常落盘): %r", e)
        snapshot["layers"] = {"status": "error", "note": f"注记装配异常: {e!r}"}
    momentum = _momentum_layer(cfg, biz_date, cutoff=input_cutoff)
    snapshot["layers"]["momentum"] = momentum
    if authority is not None:
        snapshot["market_state_invocation"] = authority
        snapshot["market_state_recovery_blocks"] = _recovery.layer_blocks(snapshot)
    snapshot["momentum_input_cutoff"] = input_cutoff.isoformat()
    snapshot["available_at"] = now_cn().isoformat()
    snapshot["availability_evidence"] = "kernel_creation_marker_v1"
    path = _store.write_state(cfg, snapshot)
    from my_trader_pkg.intel.market_state.formal_versions import commit_first_snapshot

    commit_first_snapshot(path)
    # M5 第一步影子注记 (§14-13 第一层, 零行为): 只落 r_eff 建议值对照时序;
    # 异常只留痕不炸中枢 (快照照落, 同注记层纪律)。
    try:
        _adapt.paper_cap_shadow(cfg, biz_date)
    except Exception as e:  # 影子失败不炸中枢 (消费侧时序次日续补)
        logger.warning("M5 影子注记失败: %r", e)
    degraded = bool(
        chaos["u_state"] != "clear"
        or snapshot["data_quality"]["stale_faces"]
        or snapshot["data_quality"]["missing_faces"]
    )
    return {
        "ok": True,
        "degraded": degraded,
        "message": (
            f"状态 {snapshot['R']['stage']} r_eff {snapshot['R']['r_eff']} "
            f"(r {snapshot['R']['r']}) u_state {chaos['u_state']} "
            f"chaos {chaos['chaos_type'] or '无'}"
            f"{_e_face_annotation(snapshot)}"
        ),
        "stats": {
            "path": str(path),
            "u_state": chaos["u_state"],
            "r_eff": r_eff,
            "stock_features": _stock_res["status"],
            "momentum": _momentum_status(momentum),
        },
    }


def _rebuild_history(cfg: Any, *, days: int, end: _dt.date) -> dict[str, Any]:
    """PIT 历史回放重建 (M1 验收): 自 end 回溯 days 自然日, 跳非交易日,
    **升序**逐日落快照。

    升序是迟滞/U4 的正确性前提 (原倒序实现逐日 prev=None + 历史空 →
    250 日全程无迟滞、U4 恒 insufficient, 快照系统性偏离 PIT 语义):
    - apply_hysteresis 读 read_prev_state = 已落的**前一交易日**快照;
    - history_tuples (U4 经验外) 以已落历史为样本集, 逐日自增。
    跳非交易日 (交易日历权威): 法定节假日无批可回放, 落垃圾快照只会
    污染迟滞链 (C 型 → r=0 → 节后被 +0.2/日限幅压制)。
    """
    from my_trader_pkg.market.trading_session import is_trading_day

    written = reused = invalid_days = 0
    degraded_days = 0
    skipped_non_session = 0
    days_list: list[_dt.date] = []
    d = end
    scanned = 0
    while len(days_list) < days and scanned < days * 3 + 10:
        if is_trading_day(_dt.datetime(d.year, d.month, d.day, tzinfo=CN_TZ)):
            days_list.append(d)
        else:
            skipped_non_session += 1
        d -= _dt.timedelta(days=1)
        scanned += 1
    for biz_date in reversed(days_list):  # 升序回放: 迟滞/U4 依赖已落历史
        r = run_market_state(cfg, biz_date=biz_date)
        if not r["ok"]:
            invalid_days += 1
        elif (r.get("stats") or {}).get("reused"):
            reused += 1
        else:
            written += 1
        if r["degraded"]:
            degraded_days += 1
    coverage = _store.compute_coverage(cfg, before=end)
    return {
        "ok": invalid_days == 0,
        "degraded": degraded_days > 0,
        "message": (
            f"回放新写 {written} 日、复用 {reused} 日、失败 {invalid_days} 日 "
            f"(跳过非交易日 {skipped_non_session}), "
            f"降级 {degraded_days} 日, 覆盖率闸 {coverage}"
        ),
        "stats": {
            "written": written,
            "reused": reused,
            "invalid_days": invalid_days,
            "degraded_days": degraded_days,
            "skipped_non_session": skipped_non_session,
            "coverage": coverage,
        },
    }


def _parse_date(s: str) -> _dt.date:
    return _dt.datetime.strptime(s, "%Y%m%d").replace(tzinfo=CN_TZ).date()


def main(argv: list[str] | None = None) -> int:
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_LOG_FORMAT, ensure_basic_logging
    from my_trader_pkg.intel.config import IntelConfig

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    parser = argparse.ArgumentParser(prog="market_state", description="MSAS 状态中枢日频批")
    parser.add_argument("--date", help="业务日 YYYYMMDD (缺省 = CN 今日)")
    parser.add_argument("--rebuild-history", action="store_true", help="PIT 历史回放重建")
    parser.add_argument("--days", type=int, default=250, help="回放天数 (自然日, 默认 250)")
    parser.add_argument("--end", help="回放终点 YYYYMMDD (缺省 = CN 今日)")
    parser.add_argument("--manual-lower", choices=_MANUAL_BANDS, help="人工降档 (只降不升)")
    parser.add_argument("--reason", default="人工裁决", help="人工降档理由")
    parser.add_argument("--show", action="store_true", help="打印最新快照 JSON")
    parser.add_argument("--coverage", action="store_true", help="打印混沌覆盖率闸")
    parser.add_argument(
        "--archive-late-temperature",
        metavar="PACK_SHA256",
        help="按明确的日期和包摘要封存盘后迟到温度计研究版",
    )
    parser.add_argument(
        "--calibration",
        action="store_true",
        help="回标定复验报告 (影子窗口进度 / 覆盖率闸 / U2 暴露归因 / U1 面齐度; SPEC §5.4.5)",
    )
    args = parser.parse_args(argv)

    cfg = IntelConfig.from_env()
    if args.archive_late_temperature:
        from my_trader_pkg.intel.market_state.research_temperature import archive_late_temperature

        if not args.date or any(
            (
                args.calibration,
                args.coverage,
                args.show,
                args.rebuild_history,
                args.manual_lower,
            )
        ):
            parser.error("迟到温度研究归档必须明确 --date，且为独立操作")
        try:
            version = archive_late_temperature(
                cfg,
                _parse_date(args.date),
                args.archive_late_temperature,
            )
        except (OSError, ValueError, TypeError, KeyError) as exc:
            logger.warning("市场温度研究版本无法归档: %s", exc)
            return 2
        print(json.dumps(version, ensure_ascii=False, indent=2, allow_nan=False))
        return 0
    if args.calibration:
        from my_trader_pkg.intel.market_state import calibration as _cal

        report = _cal.build_calibration_report(cfg)
        report["as_of"] = now_cn().isoformat()
        print(json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False))
        return 0
    if args.coverage:
        print(json.dumps(_store.compute_coverage(cfg), ensure_ascii=False, allow_nan=False))
        return 0
    if args.show:
        d = _parse_date(args.date) if args.date else business_day()
        snap = _store.read_state(cfg, d)
        if snap is None:
            logger.warning("无快照: %s", d.isoformat())
            return 1
        from my_trader_pkg.intel.market_state.formal_versions import read_formal_view

        try:
            path = _store.state_path(cfg, d)
            raw = path.read_bytes()
            view = read_formal_view(path.parent, json.loads(raw), raw)
            if view is None:
                return 1
            shown = view.snapshot()
        except _recovery.EVIDENCE_ERRORS as exc:
            logger.warning("正式市场状态不可读: %s", exc)
            return 1
        momentum = (shown.get("layers") or {}).get("momentum") or {}
        print(
            json.dumps(with_manual_lower(cfg, shown), ensure_ascii=False, indent=2, allow_nan=False)
        )
        return 1 if momentum.get("status") == "unreadable" else 0
    if args.rebuild_history:
        r = _rebuild_history(
            cfg, days=args.days, end=_parse_date(args.end) if args.end else business_day()
        )
        logger.info("回放完成: %s", r["message"])
        return 0 if r["ok"] else 1
    if args.manual_lower:
        # 有意语义 (2026-10-06 独立审计条件② 登记): 交易日闸**只拦快照落盘**
        # (``run_market_state`` 的写盘前闸), **不拦人工降档记录** —— 本分支在
        # ``run_market_state`` **之前**调 ``_store.append_manual``, 故假日
        # ``--manual-lower`` 仍会在 ``manual_override.jsonl`` 落一条人工裁决留痕
        # (非快照、非截面, 不改任何 U4/迟滞数据)。理由: 人工降档是 operator 的
        # **裁决留痕** (谁/何时/为何), 与「非交易日无当日截面」无关; 且
        # ``latest_manual`` 只对**同 biz_date** 生效 (不跨日继承, §8.3), 假日那条
        # 不会被任何交易日的快照装配读到 ⇒ 不构成污染。若后续要求闸一并拦,
        # 属行为变更, 须单独裁决 (不得在本 PR 顺手改)。
        biz_date = _parse_date(args.date) if args.date else business_day()
        if not args.reason or args.reason == "人工裁决":
            parser.error("人工降档必须提供 --reason")
        _store.append_manual(cfg, biz_date, args.manual_lower, by="human", reason=args.reason)
        logger.info(
            "已登记人工降档 %s@%s: %s", args.manual_lower, biz_date.isoformat(), args.reason
        )
    biz_date = _parse_date(args.date) if args.date else business_day()
    r = run_market_state(cfg, biz_date=biz_date)
    if args.manual_lower and r["ok"] and (r.get("stats") or {}).get("reused"):
        try:
            _adapt.paper_cap_shadow(cfg, biz_date)
        except Exception as exc:
            logger.warning("M5 影子注记刷新失败: %r", exc)
    logger.info("%s", r["message"])
    return 0 if r["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
