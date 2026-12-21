"""ms 引擎 C: 事件脉冲型人工立项评分链 (SPEC 20260909 §5.3/§6.3, 2026-09-10 补缺).

事件脉冲型 (event_pulse) 不由双引擎机械扫描产出 —— 由情报事件流 + 人工 cli
立项 (``ms.cli event``), 但入 ms.core 前**必须**过五维评分 (§6.2 门槛 ≥75) 与
排雷否决闸 (§6.1). 本模块承载该通道的机械半边:

- ``event_candidate_codes``: active 事件假设的候选码 (PIT: 只取当时已存在的版本);
- ``score_event_candidates``: 五维评分 + 准入留痕 → ``ms_scores(engine=event)``
  (与双引擎同日同码各留一行, 互不覆盖; 单点 upsert 不撤回 —— 人工通道候选集
  稀疏, 「当日无立项」不等于「取数失败」);
- ``run_event_score``: 装配 (cli 立项即时评分 / ms_scan 日批逐日补评).

不改变任何池成员: 入池仍走 DSH 复核 + 人工 approve 第二签 (§8.1).

从 ``ms.catalyst`` 拆出 (2026-09-10 门禁: 单文件 >1000 行触发 python_large_files
棘轮, 拆分是唯一出路); 函数体与语义原样搬迁, 无行为变更.
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from typing import Any, Callable

from my_trader_pkg.intel.market_data_sync import feed_freshness

logger = logging.getLogger("intel.ms.event")


def event_candidate_codes(st: Any, *, biz_date: _dt.date | None = None) -> list[str]:
    """事件脉冲型候选码 (active event_pulse 人工假设; 去重升序, 裸码).

    ``biz_date`` 传入时只取当时已存在的假设版本 —— PIT 判定复用唯一权威
    ``review._hypothesis_visible`` (``created <= updated <= biz_date``); 旧实现
    只查 ``created_at``, 假设当日修订 (``updated_at > biz_date``) 时评分侧会评、
    复核侧不可见, 声明与行为不一致 (2026-09-11 审计 A2). 不传 biz_date 则取
    全部 active.
    """
    from my_trader_pkg.intel.ms.review import _hypothesis_visible

    out: set[str] = set()
    for h in st.ms_hypotheses_list(status="active"):
        if str(h.get("path_type") or "") != "event_pulse":
            continue
        if biz_date is not None and not _hypothesis_visible(h, biz_date):
            continue
        code = str(h.get("code") or "").split(".")[0]
        if len(code) == 6 and code.isdigit():
            out.add(code)
    return sorted(out)


def score_event_candidates(
    cfg: Any,
    st: Any,
    packs: dict[str, Any],
    *,
    biz_date: _dt.date,
) -> dict[str, Any]:
    """§5.3 引擎 C 机械评分 (2026-09-10 补缺): 事件候选五维评分落 ms_scores
    (engine="event", 与双引擎同日同码各留一行, 互不覆盖).

    事件候选由人工立项产出 (``event_candidate_codes``), 但入 ms.core 前**必须**
    过五维评分与排雷闸 (§5.3/§6.2) —— 本函数只落评分与准入留痕, **不改变任何
    池成员** (入池仍走 DSH 复核 + 人工 approve 第二签). 单点 upsert 不撤回:
    人工通道候选集稀疏, 「当日无立项」不等于「取数失败」.
    """
    from my_trader_pkg.intel.ms.scoring import DIMS, five_dim_score, watch_gate

    rows_written = 0
    admissions: list[tuple[str, str, str, str, str, str]] = []
    scored: list[dict[str, Any]] = []
    for code in sorted(packs):
        pack = packs.get(code) or {}
        dims = pack.get("dims") or {}
        scored_dims, total, missing = five_dim_score(cfg, dims, "event_pulse")
        if total is None:
            admissions.append(
                (
                    biz_date.isoformat(),
                    "ms_scan",
                    code,
                    "rejected",
                    "insufficient_factors",
                    # engine 归因 (2026-09-13 审计 F-07): 本引擎全部留痕同口径带
                    # engine —— 三引擎同写 pool_layer="ms_scan" 而自然键不含 engine
                    # 维, 同码同决策后写覆盖先写后靠本键归因 (裁决见
                    # store.log_admissions docstring)。
                    json.dumps(
                        {"missing": missing, "path": "event_pulse", "engine": "event"},
                        ensure_ascii=False,
                        allow_nan=False,
                    ),
                )
            )
            scored.append({"code": code, "total_score": None, "missing": missing})
            continue
        _ok, reason = watch_gate(cfg, total)
        factors = pack.get("factors") or {}
        payload = {
            "dims": {dim: scored_dims.get(dim) for dim in DIMS},
            "missing": missing,
            "path": "event_pulse",
            "engine": "event",
            # 顶层 theme_id 与双引擎评分行同键同口径 (连板/趋势行 payload 顶层均有):
            # 审批期读顶层 theme_id 做单题材帽与缺失闸, 缺键会让事件候选入 core 恒判
            # theme_missing (2026-09-10 盲审 D1 死路).
            "theme_id": str(factors.get("theme_id") or ""),
            "factors": factors,
        }
        st.ms_score_upsert(
            biz_date,
            code,
            path_type="event_pulse",
            dims={k: v for k, v in scored_dims.items()},
            total_score=total,
            # 盘后占位系数: 情绪环境档/系数由审批期读当日 ms_scan env 文件
            # (与 trend 行同口径, 不把占位值当闸读数)
            env_coeff=0.2,
            payload=payload,
            engine="event",
        )
        rows_written += 1
        admissions.append(
            (
                biz_date.isoformat(),
                "ms_scan",
                code,
                "admitted" if _ok else "rejected",
                "event_manual_score" if _ok else reason,
                json.dumps(
                    {"score": total, "path": "event_pulse", "engine": "event"},
                    ensure_ascii=False,
                    allow_nan=False,
                ),
            )
        )
        scored.append({"code": code, "total_score": total, "missing": missing})
    if admissions:
        st.log_admissions(admissions)
    return {
        "scored_n": rows_written,
        "event_n": len(packs),
        "scored": scored,
    }


def run_event_stage(
    *,
    cfg: Any,
    st: Any,
    biz_date: _dt.date,
    event_codes: list[str],
    packs: dict[str, Any],
    landmine_hits: dict[str, Any],
    codes: list[str],
    degrade: Callable[[str, BaseException], None],
) -> dict[str, Any]:
    """ms_scan 批内事件候选评分/留痕 (从 pools 下沉, A2-04 降级不冒泡)."""
    event_out = {"scored_n": 0, "event_n": 0}
    if event_codes:
        lm_events = [c for c in event_codes if c in landmine_hits]
        event_packs = {c: packs[c] for c in event_codes if c in packs and c not in landmine_hits}
        if lm_events:
            st.log_admissions(
                [
                    (
                        biz_date.isoformat(),
                        "ms_scan",
                        c,
                        "rejected",
                        (landmine_hits[c].get("reasons") or ("landmine",))[0],
                        json.dumps(
                            {
                                "path": "event_pulse",
                                "landmine_reasons": list(landmine_hits[c].get("reasons") or ()),
                                "engine": "event",
                            },
                            ensure_ascii=False,
                            allow_nan=False,
                        ),
                    )
                    for c in lm_events
                ]
            )
        missing_pack = [c for c in event_codes if c not in packs and c not in landmine_hits]
        if missing_pack:
            st.log_admissions(
                [
                    (
                        biz_date.isoformat(),
                        "ms_scan",
                        c,
                        "rejected",
                        "insufficient_factors",
                        json.dumps(
                            {
                                "path": "event_pulse",
                                "reason": "factor_pack_missing",
                                "engine": "event",
                            },
                            ensure_ascii=False,
                            allow_nan=False,
                        ),
                    )
                    for c in missing_pack
                ]
            )
        if event_packs:
            try:
                event_out = score_event_candidates(cfg, st, event_packs, biz_date=biz_date)
            except Exception as e:
                degrade("事件候选评分", e)
    try:
        outside = [c for c in event_candidate_codes(st, biz_date=biz_date) if c not in codes]
    except Exception as e:
        degrade("事件候选域外读", e)
        outside = []
    if outside:
        st.log_admissions(
            [
                (
                    biz_date.isoformat(),
                    "ms_scan",
                    c,
                    "rejected",
                    "not_investable",
                    json.dumps(
                        {"path": "event_pulse", "engine": "event"},
                        ensure_ascii=False,
                        allow_nan=False,
                    ),
                )
                for c in outside
            ]
        )
    event_out["outside_n"] = len(outside)
    return event_out


def run_event_score(
    cfg: Any,
    st: Any,
    biz_date: _dt.date,
    *,
    codes: list[str] | None = None,
    universe_codes: list[str] | None = None,
    factor_loader: Callable[..., dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """事件候选评分装配 (cli 立项即时反馈 / 日批刷新; 事件候选不经双引擎扫描).

    ``universe_codes`` 缺省从当日可投域快照取 (短窗动量/RPS 横截面分位口径需
    全市场基准); 无快照且未注入 → 拒绝空跑 (与 ms_scan/ms_trend 同纪律).
    域外候选不过评分: §6.1 可投性硬闸一票否决, 显式留痕 ``rejected/not_investable``
    (2026-09-11 审计 A1 —— cli 即时评分路径原先直接送评, 域外码会落
    ``ms_scores(engine=event)`` 并记 admitted, 污染准入台账与 cohort 验证).
    """
    candidates = list(codes) if codes is not None else event_candidate_codes(st, biz_date=biz_date)
    if not candidates:
        return {"scored_n": 0, "event_n": 0, "scored": [], "message": "无事件候选"}
    if universe_codes is None:
        universe_codes = [
            str(r["code"]) for r in st.universe_rows(biz_date) if r.get("in_investable")
        ]
    if not universe_codes:
        return {
            "scored_n": 0,
            "event_n": len(candidates),
            "scored": [],
            "message": f"无可投域快照 ({biz_date.isoformat()}), 事件评分拒绝空跑",
        }
    univ = set(universe_codes)
    inside = [c for c in candidates if c in univ]
    outside = [c for c in candidates if c not in univ]
    if outside:
        # §6.1 可投性硬闸一票否决 (2026-09-11 审计 A1): 域外候选与 ms_scan 同口径
        # 显式留痕, 不静默消失、不落评分行。
        st.log_admissions(
            [
                (
                    biz_date.isoformat(),
                    "ms_scan",
                    c,
                    "rejected",
                    "not_investable",
                    json.dumps(
                        {"path": "event_pulse", "engine": "event"},
                        ensure_ascii=False,
                        allow_nan=False,
                    ),
                )
                for c in outside
            ]
        )
    if not inside:
        return {
            "scored_n": 0,
            "event_n": len(candidates),
            "scored": [],
            "outside_n": len(outside),
            "message": (
                f"事件候选 {len(candidates)} 只全在可投域外 ({biz_date.isoformat()}), "
                "已留痕 rejected/not_investable, 不评分"
            ),
        }
    if factor_loader is not None:
        loader = factor_loader
    else:
        # 双引擎共享因子装载器 (catalyst 单实现): 懒导入防模块级循环引用
        from my_trader_pkg.intel.ms.catalyst import _default_ms_factor_loader

        loader = _default_ms_factor_loader
    loaded = loader(
        cfg,
        st,
        universe_codes,
        inside,
        biz_date=biz_date,
        forced_path={code: "event_pulse" for code in inside},
    )
    packs = (loaded or {}).get("packs") or {}
    if not packs:
        return {
            "scored_n": 0,
            "event_n": len(candidates),
            "scored": [],
            "outside_n": len(outside),
            "message": "事件候选因子取数全失败, 不撤回既有评分",
        }
    # 数据面新鲜度闸 (2026-09-13, 与引擎 A/B 同一判据实现 ``feed_freshness``):
    # cli 立项即时评分走默认装载器**真实取数**, 此前只有「取数有无」判据 —— 陈旧但非空
    # 的行情会写 ms_scores(engine=event) 并盖当日戳 (与引擎 B 同型缺口, 同日收口)。
    # 材料**键在场** (含空 dict = 可投域为空/路由全失败) 一律过判据 (空 → 不 ok → 拒写);
    # 只有**键缺席** (测试注入 fake loader) 才跳过 —— 生产路径恒有键 (见引擎 B 同款注释
    # 与 ``test_default_loader_supplies_feed_day_counts`` 材料钉)。
    feed_counts = (loaded or {}).get("feed_day_counts")
    if feed_counts is not None:
        fresh = feed_freshness(
            feed_counts, biz_date.strftime("%Y%m%d"), expected_n=len(set(universe_codes))
        )
        if not fresh["ok"]:
            return {
                "scored_n": 0,
                "event_n": len(candidates),
                "scored": [],
                "outside_n": len(outside),
                "feed_day": fresh["feed_day"],
                "fresh_n": fresh["fresh_n"],
                "coverage_n": fresh["sample_n"],
                "coverage_ratio": fresh["coverage"],
                "message": (f"{fresh['message']} ({biz_date.isoformat()}), 事件评分不撤回既有评分"),
            }
    out = score_event_candidates(cfg, st, packs, biz_date=biz_date)
    out["outside_n"] = len(outside)
    out["message"] = (
        f"事件候选评分完成: {out['scored_n']}/{out['event_n']} 只落 ms_scores(engine=event)"
    )
    return out


__all__ = [
    "event_candidate_codes",
    "run_event_score",
    "score_event_candidates",
]
