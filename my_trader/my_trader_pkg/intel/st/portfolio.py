"""st 组合约束引擎 + 盘前作战清单批 (SPEC 20260909 v1.1 §8.3/§9/§12 P5).

组合约束 (§9.1, 2026-09-10 §14-1/§14-2/§14-6 已裁决按建议档):
- 头部 ≤8 只 (§8.2 辨识度唯一性, 按五维总分截断);
- 单笔风险 ≤1% 账户 (尾险口径: 仓位 × 15% 悲观两日缺口 ≤1% → 单票上限
  ≈6.67%, v1 初值标定域);
- 追涨类敞口合计 ≤50% (追涨类 = 接力/骑乘/启动 + 首板族保守计入 — P5 无
  逐笔买点数据, 按 §9.1 v1.1「买点性质」口径诚实从宽; 回调类 = 低吸族);
- 涨跌幅档位缩放 (§9.1 v1.1): 20cm 仓位减半、30cm 再减半 (复用
  momentum_entry.limit_pct_for 权威分档), 破位闸百分比阈值按档位等比放宽;
- 总仓位 = 情绪环境闸系数 (st.env env_coeff, 可空仓 — 空仓也是输出).

run_st_core (盘前 08:30): 昨日盘后 st.watch (双签第一签 fit) + 最新 st.env
+ 隔夜监管信号 → 组合约束 → st.core 作战清单 (observe_only=True, 永不执行;
双签第二签 = 人工审批通道, §14-1 裁决: paper 仿真 ≥1 季度后作 D1/人工上游
参考输入)。
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import logging
import math
import re
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.pool_enums import STAGE_ORDER
from my_trader_pkg.market.trading_session import is_trading_day_strict, previous_trading_day

logger = logging.getLogger("intel.st.portfolio")

# 单票基础仓位 (v1 初值, 标定域; 骑乘族基础仓更高但同受单笔 ≤1% 尾险帽)
_BASE_CAP = {"骑乘族": 6.0, "接力族": 5.0, "首板族": 5.0, "启动族": 4.0, "低吸族": 5.0}
_CAP_DEFAULT = 5.0
# 追涨类合计敞口帽 (§9.1)
_CHASE_CAP_TOTAL = 50.0
# 单笔尾险帽: 仓位 × 15% (悲观两日缺口) ≤ 1% 账户 → 仓位 ≤ 6.67%
_RISK_CAP = 6.67
# 头部容量 (§8.2)
_CORE_MAX = 8
#: 环境闸空集档 (§6.4/§8.3 env_retreat): 退潮/冰点=空仓档; 高潮=满攻档但实证
#: 是准入 5 日期望最差的档 (2026-12-09 用户裁决「改，不新增」: 高潮不新增,
#: 满攻仅作用于存量持仓; 依据 docs/research/短线池复盘_入池后表现与顶部识别_20261209.md §3.5)。
_ENV_BLOCKED_STAGES = ("退潮", "冰点", "高潮")
# 破位闸基础阈值 (10cm 档, 标定域; 20/30cm 按档位等比放宽)
_BREAK_BASE_PCT = 8.0
#: 交易日回溯防护（日历异常时停止计数并按超限处理）
_CARRY_SCAN_GUARD = 400
#: 不得作为沿用来源的产物类别
_NON_PRODUCTION_RUN_KINDS = frozenset({"backfill", "posthoc", "sandbox", "replay"})


def chase_class(play_type: str) -> str:
    """买点性质分「追涨类/回调类」(§9.1 v1.1).

    追涨类 = 接力/骑乘/启动 + 首板族 (P5 无逐笔买点数据, 首板按追入式从宽
    计入, 防敞口帽低估); 回调类 = 低吸族; 其余 (不可判/空) 按追涨类保守。
    """
    if play_type == "低吸族":
        return "pullback"
    return "chase"


def limit_pct_of(code: str, name: str = "") -> float:
    """涨跌幅档位 (10/20/30cm, momentum_entry 单一权威; 缺失落 10cm)."""
    from my_trader_pkg.intel.momentum_entry import limit_pct_for

    return float(limit_pct_for(code, name))


def scaled_cap_pct(base_cap: float, limit_pct: float) -> float:
    """档位缩放仓位 (§9.1 v1.1): 20cm 减半、30cm 再减半."""
    if limit_pct >= 0.25:
        return round(base_cap * 0.25, 2)
    if limit_pct >= 0.15:
        return round(base_cap * 0.5, 2)
    return round(base_cap, 2)


def break_pct_for(limit_pct: float) -> float:
    """破位闸百分比阈值按档位等比放宽 (10cm -8% → 20cm -16% → 30cm -24%)."""
    return round(_BREAK_BASE_PCT * limit_pct / 0.10, 2)


def portfolio_suggest(
    entries: list[dict[str, Any]],
    env_coeff: float,
    *,
    core_max: int = _CORE_MAX,
    chase_cap_total: float = _CHASE_CAP_TOTAL,
) -> dict[str, Any]:
    """组合约束引擎: 头部截断 + 单票/追涨帽 + 档位缩放 + 总仓位帽.

    ``entries`` = [{code, name, play_type, total_score}]; 返回
    {"suggestions": [{code, play_type, chase, cap_pct, limit_pct,
    break_pct, notes}], "total_exposure", "chase_exposure", "truncated_n",
    "empty"}。排序: 总分离者优先; 总仓位超 env_coeff 帽时按序缩减
    (追涨类先缩, 回调类优先保留)。
    """
    if env_coeff <= 0:
        return {
            "suggestions": [],
            "total_exposure": 0.0,
            "chase_exposure": 0.0,
            "truncated_n": len(entries),
            "empty": True,
        }
    ordered = sorted(entries, key=lambda e: -float(e.get("total_score") or 0))[:core_max]
    truncated_n = max(0, len(entries) - len(ordered))
    suggestions: list[dict[str, Any]] = []
    for e in ordered:
        play_type = str(e.get("play_type") or "")
        base = _BASE_CAP.get(play_type, _CAP_DEFAULT)
        limit_pct = limit_pct_of(str(e.get("code") or ""), str(e.get("name") or ""))
        cap = min(scaled_cap_pct(base, limit_pct), _RISK_CAP)
        notes = ""
        # profit_surge 降档 ≥50% (§8.3, 2026-09-12 裁决 §1.8): 骑乘族回撤铁律
        # 触发后该标的建议仓恒减半 (减仓非清仓), 直到退出/再入自然清零。
        if e.get("profit_surge_reduced"):
            cap = round(cap * 0.5, 2)
            notes = "profit_surge 降档 ≥50% (§8.3)"
        chase = chase_class(play_type) == "chase"
        suggestions.append(
            {
                "code": str(e["code"]),
                "play_type": play_type,
                "chase": chase,
                "cap_pct": cap,
                "limit_pct": limit_pct,
                "break_pct": break_pct_for(limit_pct),
                "notes": notes,
            }
        )
    total = sum(s["cap_pct"] for s in suggestions)
    chase_exposure = sum(s["cap_pct"] for s in suggestions if s["chase"])
    env_cap = env_coeff * 100.0
    # 追涨类敞口帽: 超帽先缩追涨类 (按总分序缩至帽内)
    if chase_exposure > chase_cap_total:
        over = chase_exposure - chase_cap_total
        for s in suggestions:
            if s["chase"] and over > 0:
                cut = min(s["cap_pct"], round(over, 2))
                s["cap_pct"] = round(s["cap_pct"] - cut, 2)
                s["notes"] = "追涨类敞口帽缩仓"
                over = round(over - cut, 2)
    total = sum(s["cap_pct"] for s in suggestions)
    # 总仓位帽: 超帽缩减, 追涨类先缩、回调类优先保留 (§9.1 风险序 —— 追涨类
    # 赔率差/隔夜缺口大, 回调类低吸赔率优; 2026-09-10 独立审计修复: 旧实现按
    # 总分序缩减, 高分回调类会先于低分追涨类被砍, 与本行注释及 docstring 相悖)
    if total > env_cap:
        over = round(total - env_cap, 2)
        shrink_order = [s for s in suggestions if s["chase"]] + [
            s for s in suggestions if not s["chase"]
        ]
        for s in shrink_order:
            if over <= 0:
                break
            cut = min(s["cap_pct"], over)
            if cut <= 0:
                continue
            s["cap_pct"] = round(s["cap_pct"] - cut, 2)
            s["notes"] = f"{s['notes']} 总仓位帽缩仓".strip()
            over = round(over - cut, 2)
    total = round(sum(s["cap_pct"] for s in suggestions), 2)
    # 追涨敞口须在总仓位帽缩减后重算 (2026-09-10 独立审计修复: 旧实现只重算
    # total, chase_exposure 停留在总仓位帽缩减前, 缩到追涨类时上报值虚高)
    chase_exposure = round(sum(s["cap_pct"] for s in suggestions if s["chase"]), 2)
    return {
        "suggestions": suggestions,
        "total_exposure": total,
        "chase_exposure": chase_exposure,
        "truncated_n": truncated_n,
        "empty": total <= 0,
    }


def _close_publication(cfg: Any, env: dict[str, Any], day: _dt.date) -> dict[str, Any]:
    """核 expected_day 收盘扫描与评审是否同次发布完成 (审计 ST-03, 2026-11-24)。

    st_scan 写后失败会留下「环境行新、评分/日文件旧」的半发布; st_review 失败或未跑时
    watch 第一签停在旧日。两者都不得被 st_core 当作有效结论消费 (不二签、不调样退出)。
    复用 ``read_close_scan_artifact`` 唯一合同核扫描, 再核评审产物绑定同一扫描身份。
    """
    from my_trader_pkg.intel.pool_read_contract import PoolContractError, read_close_scan_artifact
    from my_trader_pkg.intel.st.pool_artifacts import payload_hash, st_pool_file_path
    from my_trader_pkg.intel.st.review import st_review_failure_path

    try:
        _, proof = read_close_scan_artifact(
            st_pool_file_path(cfg, "st.scan", day), day, env, payload_hash
        )
    except (OSError, ValueError, KeyError, TypeError, PoolContractError) as exc:
        return {"error": f"收盘扫描未证实同次发布: {exc}"}
    try:
        failure = json.loads(st_review_failure_path(cfg, day).read_text(encoding="utf-8"))
        failed_scan = failure.get("scan") if isinstance(failure, dict) else None
        failure_reason = failure.get("reason") if isinstance(failure, dict) else None
        scan_id = failed_scan.get("scan_id") if isinstance(failed_scan, dict) else None
        scan_hash = failed_scan.get("sha256") if isinstance(failed_scan, dict) else None
        valid_receipt = (
            isinstance(scan_id, str)
            and bool(scan_id.strip())
            and isinstance(scan_hash, str)
            and re.fullmatch(r"[0-9a-fA-F]{64}", scan_hash) is not None
            and isinstance(failure_reason, str)
            and bool(failure_reason.strip())
        )
        if not valid_receipt:
            return {
                "error": "首签故障收据缺少有效扫描身份或故障原因",
                "scan": proof,
                "review_unavailable": True,
            }
        if (scan_id, str(scan_hash).lower()) == (
            proof["scan_id"],
            str(proof["sha256"]).lower(),
        ):
            return {
                "error": str(failure_reason).strip(),
                "scan": proof,
                "review_unavailable": True,
            }
    except FileNotFoundError:
        logger.debug("st_review %s 无首签故障收据，按同日评审产物判定", day)
    except (OSError, ValueError, KeyError, TypeError):
        return {"error": "首签故障收据无法校验", "scan": proof, "review_unavailable": True}
    review_path = cfg.st_dir / "reviews" / f"st_review_{day:%Y%m%d}.json"
    try:
        raw = review_path.read_bytes()
        review = json.loads(raw)
        scan = review["meta"]["scan"]
        entries = review.get("entries") or []
        all_failed = bool(entries) and all(e["reviews"]["st_review"]["failed"] for e in entries)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        return {"error": f"同日评审产物缺失或非法: {exc!r}", "scan": proof}
    if not isinstance(scan, dict) or (scan.get("scan_id"), scan.get("sha256")) != (
        proof["scan_id"],
        proof["sha256"],
    ):
        return {"error": "评审产物未绑定同次收盘扫描", "scan": proof}
    if all_failed:
        return {"error": "同日评审全部未产出结论", "scan": proof, "review_unavailable": True}
    # ST-N08: 同日全部评审通过才走 carry; 单码首签失败必须在条目级保真 —— 这类码
    # 既不是「真实拒绝」也不是「正常调样」, 不得被 seasonal_review 当常规淘汰移出 core。
    review_failed_codes: set[str] = set()
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        reviews = entry.get("reviews")
        st_review = reviews.get("st_review") if isinstance(reviews, dict) else None
        code = entry.get("code")
        if (
            isinstance(st_review, dict)
            and st_review.get("failed") is True
            and isinstance(code, str)
            and code
        ):
            review_failed_codes.add(code)
    return {
        "scan": proof,
        "review_sha256": hashlib.sha256(raw).hexdigest(),
        "review_failed_codes": sorted(review_failed_codes),
    }


def _carry_source_is_production(payload: Any) -> bool:
    """沿用来源只认当日真实生产结论；回补件、事后补评件与沿用件本身一律拒收。"""
    if not isinstance(payload, dict):
        return False
    meta = payload.get("meta")
    meta = meta if isinstance(meta, dict) else {}
    if payload.get("historical_backfill") is True or meta.get("historical_backfill") is True:
        return False
    if str(payload.get("run_kind") or meta.get("run_kind") or "") in _NON_PRODUCTION_RUN_KINDS:
        return False
    return meta.get("carried_forward") is not True and payload.get("posthoc") is not True


def _trading_days_since(source_day: _dt.date, day: _dt.date) -> int | None:
    """``source_day`` 之后到 ``day``（含）的交易日数；日历无法导航时返回 None。"""
    count = 0
    cursor = day
    while cursor > source_day:
        if count > _CARRY_SCAN_GUARD:
            return None
        cursor = previous_trading_day(cursor)
        count += 1
    return count


def _carry_message(retained: dict[str, Any]) -> str:
    if retained["source_biz_date"] is not None:
        return (
            f"沿用 {retained['source_biz_date']} 的核心池"
            f"（已沿用 {retained['carried_trading_days']} 个交易日），待复核。 "
        )
    if retained["stale_source_biz_date"] is not None:
        return (
            f"最近有效核心池 {retained['stale_source_biz_date']} 超过沿用上限 "
            f"{retained['carry_limit_trading_days']} 个交易日，暂无有效池。 "
        )
    return "暂无有效池。 "


def _retained_core(
    cfg: Any, day: _dt.date, active_codes: set[str]
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """从最新有效生产发布沿用待复核条目，已退出成员不随历史快照恢复。

    首签不可用与上一业务日初筛缺失共用本实现（裁决 r130）。沿用超过
    ``cfg.st_core_carry_limit_trading_days`` 个交易日（裁决 r134）即给空池并如实披露，
    不再向更旧版本回退。
    """
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.pool_read_contract import PoolReadStatus
    from my_trader_pkg.intel.pool_universe_provider import load_universe

    limit = int(cfg.st_core_carry_limit_trading_days)
    empty: dict[str, Any] = {
        "source_biz_date": None,
        "source_snapshot_id": None,
        "carried_trading_days": None,
        "carry_limit_trading_days": limit,
        "stale_source_biz_date": None,
    }
    days: set[_dt.date] = set()
    for path in cfg.st_dir.glob("st_core_*.json"):
        match = re.fullmatch(r"st_core_(\d{8})(?:__r\d+)?\.json", path.name)
        if match is None:
            continue
        try:
            source_day = _dt.date.fromisoformat(match[1])
        except ValueError:
            logger.debug("st_core 文件名日期非法，不作保留来源: %s", path.name)
            continue
        if source_day <= day:
            days.add(source_day)
    as_of = now_cn()
    for source_day in sorted(days, reverse=True):
        source = load_universe(
            "st_core", source_day, as_of=as_of, selection="as_of", data_dir=cfg.data_dir
        )
        if source.status in {PoolReadStatus.INVALID, PoolReadStatus.UNREADABLE}:
            break  # 损坏版本可能就是应读版本，无法证实更旧结论仍有效。
        if not source.usable and not (
            source.status is PoolReadStatus.DEGRADED and source.selected_conclusion_valid is True
        ):
            continue
        if not _carry_source_is_production(source.payload):
            logger.debug(
                "st_core %s 非生产结论，不作沿用来源", source.provenance.get("snapshot_id")
            )
            continue
        carried = _trading_days_since(source_day, day)
        if carried is None or carried > limit:
            return {**empty, "stale_source_biz_date": source.provenance["biz_date"]}, []
        return {
            **empty,
            "source_biz_date": source.provenance["biz_date"],
            "source_snapshot_id": source.provenance["snapshot_id"],
            "carried_trading_days": carried,
        }, [
            {
                "code": entry["code"],
                "final": {
                    "admitted": False,
                    "needs_review": True,
                    "notes": "最后有效核心池，待复核",
                    **(
                        {"position_cap": entry["final"]["position_cap"]}
                        if isinstance(entry.get("final", {}).get("position_cap"), str)
                        else {}
                    ),
                },
            }
            for entry in source.entries
            if entry.get("final", {}).get("admitted") is True
            if entry["code"] in active_codes
        ]
    return empty, []


#: 影子实验分型配额（S3）：与生产排序并行计算，只落盘、不生效（SPEC §10.4）
_SHADOW_QUOTA = {"首板族": 4, "低吸族": 4, "接力族": 3, "骑乘族": 2}
#: 影子实验替代权重（S4）：Emotion 归闸不占权重，其余按 2026-12-09 复核建议
_SHADOW_WEIGHTS = {"theme": 15.0, "leader": 25.0, "capital": 22.0, "position": 28.0}


def shadow_top_flags(entry: dict[str, Any]) -> int:
    """顶部信号计数（S6 影子口径）：pos60≥0.95 / pre5≥25% / 量比≥2 / 3 板+。"""
    payload = entry.get("payload") or {}
    pos60 = float(payload.get("pos60") or 0.0)
    pre5 = float(payload.get("pre5") or 0.0)
    vol_ratio = float(payload.get("vol_ratio") or 0.0)
    board_count = int(payload.get("board_count") or 0)
    return int(pos60 >= 0.95) + int(pre5 >= 0.25) + int(vol_ratio >= 2.0) + int(board_count >= 3)


def _shadow_row(entry: dict[str, Any], score: float) -> dict[str, Any]:
    return {
        "code": str(entry.get("code") or ""),
        "play_type": str(entry.get("play_type") or ""),
        "total_score": round(float(entry.get("total_score") or 0.0), 2),
        "shadow_score": round(float(score), 2),
    }


def shadow_lists(
    entries: list[dict[str, Any]], *, core_max: int = _CORE_MAX
) -> dict[str, list[dict[str, Any]]]:
    """S3/S4/S6 影子清单：与生产清单并行计算，只落盘，不参与任何约束。

    - ``quota``：分型配额（首板/低吸 ≤4、接力 ≤3、骑乘 ≤2）按总分取；
    - ``weights``：替代权重（Theme 15 / Leader 25 / Capital 22 / Position 28，
      Emotion 归闸）重算影子分后取前 core_max；
    - ``veto``：剔除顶部信号 ≥2 的标的（不足则退回原序）。
    三者都只读 ``entries``，无副作用；生产名单永不由本函数决定。
    """
    ordered = sorted(entries, key=lambda e: -float(e.get("total_score") or 0))
    quota: list[dict[str, Any]] = []
    for play_type, cap in _SHADOW_QUOTA.items():
        same = [e for e in ordered if str(e.get("play_type") or "") == play_type]
        quota.extend(_shadow_row(e, float(e.get("total_score") or 0)) for e in same[:cap])

    def _weighted(e: dict[str, Any]) -> float:
        dims = e.get("dims") or (e.get("payload") or {}).get("dims") or {}
        return sum(float(dims.get(key) or 0.0) * weight for key, weight in _SHADOW_WEIGHTS.items())

    weights = [
        _shadow_row(e, _weighted(e))
        for e in sorted(ordered, key=lambda e: -_weighted(e))[:core_max]
    ]
    vetoed = [e for e in ordered if shadow_top_flags(e) < 2]
    veto = [
        _shadow_row(e, float(e.get("total_score") or 0)) for e in (vetoed or ordered)[:core_max]
    ]
    return {"quota": quota, "weights": weights, "veto": veto}


def run_st_core(cfg: Any, today: _dt.date | None = None, *, store: Any = None) -> dict[str, Any]:
    """同日核心池生成与二签共用发布锁，防旧版本审核覆盖新核心池。"""
    from my_trader_pkg.common.audit import exclusive_file_lock
    from my_trader_pkg.common.tz_utils import now_cn

    day = business_day(today, now=None if today is not None else now_cn())
    cfg.st_dir.mkdir(parents=True, exist_ok=True)
    with exclusive_file_lock(cfg.st_dir / f"st_core_{day:%Y%m%d}.sign.lock"):
        return _run_st_core_locked(cfg, today=day, store=store)


def _run_st_core_locked(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
) -> dict[str, Any]:
    """st_core 盘前批 (SPEC §7.3/§9, 08:30): 作战清单建议 (双签第二签人工).

    输入 = **严格早于当日**的最新 st.env (昨日盘后, PIT 口径) + st.watch active
    (第一签有效 fit) + 隔夜监管信号; 退潮/冰点档 → 空集 (空仓能力输出, §9.1);
    零仓建议 (缩仓到 0) 不入 core 池 (只留 cap_zero 拒绝留痕); 产出
    st_core_YYYYMMDD.json (observe_only=True, suggest_only) + st_pool_entries
    core upsert + 留痕。
    """
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.st.exits import REENTRY_THEME
    from my_trader_pkg.intel.st.regulatory import regulatory_hits
    from my_trader_pkg.intel.store import IntelStore

    biz_date = business_day(today, now=None if today is not None else now_cn())
    own = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        # 导航函数可能近似回退；严格判定候选日后才允许消费该日环境。
        expected_day = previous_trading_day(biz_date)
        calendar_known = expected_day < biz_date and is_trading_day_strict(expected_day)
        latest = st.st_env_latest(before=biz_date - _dt.timedelta(days=1))
        env_candidate_date = (latest or {}).get("biz_date")
        env = st.st_env_by_date(expected_day.isoformat()) if calendar_known else None
        env_status = "calendar_unknown" if not calendar_known else "missing" if not env else "valid"
        if env:
            try:
                raw_coeff = env.get("env_coeff")
                coeff = math.nan if raw_coeff is None else float(raw_coeff)
                valid = env.get("stage") in STAGE_ORDER and math.isfinite(coeff) and 0 <= coeff <= 1
            except (TypeError, ValueError):
                valid = False
            if not valid:
                env_status = "invalid"
        publication: dict[str, Any] = {}
        if env_status == "valid" and env is not None:
            # ST-03: 环境行合法不代表收盘扫描与评审同次发布完成 (写后失败留半发布)。
            publication = _close_publication(cfg, env, expected_day)
            if publication.get("error") and not publication.get("review_unavailable"):
                env_status = "unpublished"
        review_unavailable = publication.get("review_unavailable") is True
        review_failed_codes = set(publication.get("review_failed_codes") or ())
        env_missing = env_status != "valid"
        degraded = env_missing or review_unavailable
        # 裁决 r130：上一业务日初筛无有效结论与首签全失败同语义，同走沿用路径。
        carry = env_missing or review_unavailable
        carry_reason = "review_unavailable" if review_unavailable else f"env_{env_status}"
        if env_missing:
            env = None
        stage = str((env or {}).get("stage") or "冰点")
        env_coeff = float(env["env_coeff"]) if env is not None else 0.3
        env_source_date = env.get("biz_date") if env is not None else None
        env_evidence = {
            "env_expected_date": expected_day.isoformat() if calendar_known else None,
            "env_source_date": env_source_date,
            "env_candidate_date": env_candidate_date if env_missing else None,
            "env_status": env_status,
            "review_unavailable": review_unavailable,
            "close_publication": publication,
        }
        source_payload = (env or {}).get("payload") or {}
        source_payload = source_payload if isinstance(source_payload, dict) else {}
        observation_source = {
            key: source_payload[key]
            for key in (
                "daily_observation",
                "stage_uncertain",
                "stage_score_is_lower_bound",
                "zt_source",
                "zt_prev_source",
            )
            if key in source_payload
        }
        if observation_source:
            observation_source["env_source_date"] = (env or {}).get("biz_date")
        watch = st.st_pool_entries(layer="watch", active_only=True)
        reg_codes = {str(e["code"]) for e in watch}
        reg_hits = {h["code"]: h for h in regulatory_hits(st, biz_date, reg_codes)}
        entries: list[dict[str, Any]] = []
        cooldown_skipped: list[str] = []
        stale_review: list[str] = []
        # 假设链接随迁 (2026-09-12): core 行原恒 hypothesis_id=None —— 而 SPEC
        # §1「每标的入池必带 st_hypotheses」+ 四闸扫描按行取 id 流转状态, 丢链接
        # 使 core 层退出/落出全部静默无流转 (watch 层有链, core 层断链)。
        hyp_by_code: dict[str, str] = {}
        first_review_date_by_code: dict[str, str] = {}
        first_review_hash_by_code: dict[str, str] = {}
        for e in [] if carry else watch:
            code = str(e["code"])
            payload = e.get("payload") or {}
            if payload.get("review_fit") is not True:
                # 第一签未有效 fit 不入作战清单。口径 = **严格 True**
                # (2026-09-11 独立审计 A-B04-1 P1 修复): 失效回写 False、无结论写
                # None 之后, 真值判定会把 None/缺字段一律当第一签放行 → 必须 `is True`
                # (与 mt/portfolio 同款), 防字段漂移。
                continue
            if payload.get("reviewed_at") != expected_day.isoformat():
                stale_review.append(code)  # ST-03: 第一签须来自 expected_day 当日评审
                continue
            first_review_date_by_code[code] = str(payload.get("reviewed_at") or "")
            try:
                review_day = _dt.date.fromisoformat(first_review_date_by_code[code])
                review_path = cfg.st_dir / "reviews" / f"st_review_{review_day:%Y%m%d}.json"
                first_review_hash_by_code[code] = hashlib.sha256(
                    review_path.read_bytes()
                ).hexdigest()
            except (OSError, ValueError):
                # 未能绑定首签时仍可产出待审研究建议，二签入口必须拒绝猜测。
                first_review_hash_by_code[code] = ""
            if code in reg_hits:
                continue  # 隔夜监管命中 → 逻辑闸否决 (§8.3)
            if st.reentry_blocked(code, REENTRY_THEME, biz_date.isoformat(), as_of=biz_date):
                # 冷却再入闸 (§8.2): 断板/破位/回撤退出后 5 交易日内不得再入 core
                # (独立审计 P1 修复: 原实现只写冷却台账、无消费方, 退出次日即被
                # 重新登记为 core, 四闸退出口径形同虚设)
                cooldown_skipped.append(code)
                continue
            hyp_id = str(e.get("hypothesis_id") or "")
            if hyp_id:
                hyp_by_code[code] = hyp_id
            entries.append(
                {
                    "code": code,
                    "name": "",
                    "play_type": str(payload.get("play_type") or ""),
                    "total_score": float(payload.get("total_score") or 0),
                    "profit_surge_reduced": bool(payload.get("profit_surge_reduced")),
                }
            )
        # S1/S2 组合语义 (2026-12-09 裁决「高潮不新增」): 「高潮原始条件成立 +
        # 炸板率不可测」被 env 保守降档为发酵后，不得当成普通发酵档放行新开仓。
        # 标记由 pools 单源写入（climax_conditions_met），此处只消费。
        climax_unconfirmed = source_payload.get("climax_unconfirmed") is True
        env_blocked = stage in _ENV_BLOCKED_STAGES or climax_unconfirmed
        if env_blocked:
            env_coeff = 0.0  # 环境闸一票否决: 新开仓关闭 (§6.4/§8.3 env_retreat)
        # 头部容量 (§8.2): 配置旋钮 st_core_max 接线 (2026-09-11 独立审计 A-B04-5
        # P2 修复: 旧实现未传 core_max, 恒用模块默认 _CORE_MAX=8, 配置调了不生效)
        suggestion = portfolio_suggest(entries, env_coeff, core_max=cfg.st_core_max)
        # 影子实验（S3/S4/S6，SPEC §10.4）: 与生产并行计算, 只落盘不生效
        shadow = shadow_lists(entries, core_max=int(cfg.st_core_max))
        # seasonal_review (§8.3): 日频重排落出头部容量/总分截断 → 旧 core 条目移除.
        # 环境闸档 (退潮/冰点/高潮/不可确认高潮) 除外 —— 此时清单为空是 env_retreat
        # 所致 (动作 = 新开仓关闭 + 持仓降仓, 非「移除」), 不得把环境否决记成调样移除
        # (独立审计 P1 修复; 与 st.exits 诚实边界「env_retreat 不写 exited_at」一致)
        env_gate = env_blocked
        prev_core_rows = st.st_pool_entries(layer="core", active_only=True)
        prev_core = {str(e["code"]) for e in prev_core_rows}
        # 入池日 = 首次入 core 之日, 连续在册不随日频重排刷新 (独立审计 P1 修复:
        # 原实现每日重置 entered_at → t1_state 恒判 t1 档, 四闸永不进入可执行档)
        prev_core_entered = {str(e["code"]): str(e.get("entered_at") or "") for e in prev_core_rows}
        # 既有链接兜底 (2026-09-12): watch 行缺 id 时保留 core 原链接 ——
        # INSERT OR REPLACE 整行重写, 传 None 即抹掉已建链接 (与「数据源失败
        # 不撤回已有结论」同纪律)。
        prev_core_hyp = {str(e["code"]): str(e.get("hypothesis_id") or "") for e in prev_core_rows}
        kept_codes = {s["code"] for s in suggestion["suggestions"] if s["cap_pct"] > 0}
        core_entries: list[dict[str, Any]] = []
        zero_cap_codes: list[str] = []
        core_admission_rows: list[tuple[str, str, str, str, str, str]] = []
        # S-4 (2026-12-03 审计): 台账提交晚于快照文件发布 —— 文件写失败时不得
        # 留下「库内已准入/退出而规范件未发布」的半提交。块内各写入口的自带提交
        # 由 publication_transaction 推迟到块尾: 先成功写规范件 (失败即整体回滚),
        # 再统一提交台账, 库/发布件同态; 提交失败时文件已发布, 读侧以发布件为
        # 权威 (RD-N04), 重跑可重建台账。
        with st.publication_transaction():
            for s in suggestion["suggestions"]:
                code = s["code"]
                if s["cap_pct"] <= 0:
                    # 零仓建议 (总仓位帽/追涨敞口帽缩至 0) 不入 core (2026-09-11 独立
                    # 审计 A-B04-2 P1 修复): 旧实现照常 upsert + 记 admitted, 同一条目
                    # 又落出 kept_codes 被 seasonal_review 淘汰 → 同日 admitted+rejected
                    # 双记, 且 INSERT OR REPLACE 使其次日复活。现只留一条独立 reason
                    # (cap_zero) 的 rejected 留痕, 不污染 admitted 统计; 若该码同时在
                    # stale_core 内, 下游 seasonal_review 留痕按自然键覆盖本行 (终态仍是
                    # 单条 rejected, 无双记)。
                    zero_cap_codes.append(code)
                    st.log_admissions(
                        [
                            (
                                biz_date.isoformat(),
                                "st_core",
                                code,
                                "rejected",
                                "cap_zero",
                                json.dumps(
                                    {"cap_pct": 0.0, "chase": s["chase"]},
                                    ensure_ascii=False,
                                    allow_nan=False,
                                ),
                            )
                        ]
                    )
                    continue
                st.st_pool_upsert(
                    code,
                    "core",
                    hypothesis_id=hyp_by_code.get(code) or prev_core_hyp.get(code),
                    entered_at=prev_core_entered.get(code) or biz_date.isoformat(),
                    entry_ref=None,
                    next_review=biz_date.isoformat(),  # 次日盘后重评
                    payload={
                        "play_type": s["play_type"],
                        "cap_pct": s["cap_pct"],
                        "chase": s["chase"],
                        "limit_pct": s["limit_pct"],
                        "break_pct": s["break_pct"],
                        # ST-N11: 新入 core 行显式记信号日作退出时钟锚 (entered_at 仍是生效日);
                        # 连续在册行不写 (merge 保留原值), 历史行无此键则沿用 entered_at 时钟。
                        **(
                            {}
                            if prev_core_entered.get(code)
                            else {"signal_day": expected_day.isoformat()}
                        ),
                        "observe_only": True,  # 研究域只读 + 双签第二签人工审批 (§14-1)
                        "suggest_only": True,
                        "env_stage": stage,
                        "env_coeff": env_coeff,
                        **observation_source,
                    },
                    # 只更新本批拥有的键, 保留 T+1 扫描写入的 pending_exit (B04 补批)
                    payload_merge=True,
                )
                core_admission_rows.append(
                    (
                        biz_date.isoformat(),
                        "st_core",
                        code,
                        "admitted",
                        "core_suggestion",
                        json.dumps(
                            {"cap_pct": s["cap_pct"], "chase": s["chase"]},
                            ensure_ascii=False,
                            allow_nan=False,
                        ),
                    )
                )
                core_entries.append(
                    {
                        "code": code,
                        "reviews": {
                            "st_core": {
                                "play_type": s["play_type"],
                                "cap_pct": s["cap_pct"],
                                "chase": s["chase"],
                                "break_pct": s["break_pct"],
                                "notes": s["notes"],
                                "first_review_date": first_review_date_by_code.get(code, ""),
                                "first_review_sha256": first_review_hash_by_code.get(code, ""),
                                **observation_source,
                            }
                        },
                        "final": {
                            "admitted": True,  # 零仓建议已在上方过滤, 此处恒为真
                            "needs_review": True,  # 双签第二签: 人工审批 (四眼)
                            "position_cap": f"{s['cap_pct']}%",
                            "notes": "作战清单建议 (双签第二签人工审批; paper ≥1 季度后 D1/人工上游参考, §14-1)",
                        },
                    }
                )
            # SM-2（2026-12-01）：台账写与同日重跑撤回同一事务 —— 撤回本轮建议集合外的
            # 当日旧 st_core admitted（自然键含 decision，码被移出清单时旧准入行会残留并
            # 被 cohort 计入）。降级/沿用路径不撤回（数据故障 ≠ 空结论，见
            # pool_write_retract_guard §0）。
            rerun_retracted: list[str] = []
            with st._immediate_tx():
                if core_admission_rows:
                    st.log_admissions(core_admission_rows, _commit=False)
                if not degraded:
                    rerun_retracted = st.retract_rerun_admissions(
                        biz_date,
                        "st_core",
                        {str(row[2]) for row in core_admission_rows},
                        reason="rerun_not_reproduced",
                        trace={"retracted_at": _dt.datetime.now(tz=_dt.UTC).isoformat()},
                        _commit=False,
                    )
            if rerun_retracted:
                logger.info(
                    "st_core 同日重跑撤回上一轮旧准入 %d 只: %s",
                    len(rerun_retracted),
                    rerun_retracted,
                )
            cfg.st_dir.mkdir(parents=True, exist_ok=True)
            # seasonal_review 落实 (§8.3): 落出头部容量/总分截断的旧 core 条目移除
            # (常规调样, 不入冷却族 §8.2); 环境闸档不执行移除 (env_retreat = 降仓)
            from my_trader_pkg.intel.st.exits import EXIT_SEASONAL_REVIEW

            seasonal_exits: list[str] = []
            # ST-N08: 首签失败的既有 core 成员保留待审, 不按常规调样移除; 新准入仍只由
            # 有效首签产生 (失败码不在 entries/kept_codes 中), 保留行继续 observe_only。
            review_failed_held = sorted(prev_core & review_failed_codes)
            if review_failed_held:
                logger.warning(
                    "st_core 首签失败的既有核心成员保留待审, 不新增准入并继续禁执行: %s",
                    review_failed_held,
                )
            stale_core = (
                set() if env_gate or carry else (prev_core - kept_codes) - review_failed_codes
            )
            for code in sorted(stale_core):
                st.st_pool_exit(code, "core", EXIT_SEASONAL_REVIEW, exited_at=biz_date.isoformat())
                # core 层调样落出**不**流转假设状态 (2026-09-12)：与 watch 层「连续落出
                # ≥ st_watch_lapse_days 且过 T+2 窗口」的**持久性**口径不对称 —— 本层是
                # 一日容量/总分轮换即落出 (常规调样)，照搬会过早把仍在册的假设判到期。
                # 「core 落出是否/何时 → expired」属判定权与触发条件待裁决项，见
                # ``docs/audit-archive/batch-20260930/短线股票池假设状态机流转_裁决建议_20260912.md`` §2 D-4；
                # 本批不预实现（链接已随迁，将来接线只需在此处加一次 set_status）。
                st.log_admissions(
                    [
                        (
                            biz_date.isoformat(),
                            "st_core",
                            code,
                            "rejected",
                            EXIT_SEASONAL_REVIEW,
                            json.dumps({"layer": "core"}, ensure_ascii=False, allow_nan=False),
                        )
                    ]
                )
                seasonal_exits.append(code)
            path = cfg.st_dir / f"st_core_{biz_date.strftime('%Y%m%d')}.json"
            from my_trader_pkg.intel.pool_read_contract import attach_pool_envelope
            from my_trader_pkg.intel.pool_snapshot_immutability import next_snapshot_path

            retained: dict[str, Any] = {}
            diagnostic_entries = core_entries
            if carry:
                retained, diagnostic_entries = _retained_core(cfg, biz_date, prev_core)
                env_evidence.update(
                    execution_blocked=True,
                    retained_core=retained,
                    carried_forward=retained["source_biz_date"] is not None,
                    carry_reason=carry_reason,
                    carry_source_date=retained["source_biz_date"],
                    carried_trading_days=retained["carried_trading_days"],
                    carry_limit_trading_days=retained["carry_limit_trading_days"],
                )
                if review_unavailable:
                    env_evidence["review_failure_reason"] = publication["error"]
            path = next_snapshot_path(
                path,
                conclusion_valid=not degraded,
                is_valid=lambda document: (
                    document.get("conclusion_valid") is True
                    if isinstance(document, dict)
                    else False
                ),
            )

            atomic_write_json(
                path,
                attach_pool_envelope(
                    {
                        "date": biz_date.isoformat(),
                        "snapshot_phase": "overnight",  # pool_contract C1: S0 隔夜书阶段
                        "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
                        "meta": {
                            "engine": "st.portfolio",
                            "llm_enabled": False,
                            "shadow": bool(cfg.st_shadow),
                            "shadow_lists": shadow,
                            "suggest_only": True,
                            "env_stage": stage,
                            "env_coeff": env_coeff,
                            "env_missing": env_missing,
                            **env_evidence,
                        },
                        "entries": diagnostic_entries,
                    },
                    source="st_core",
                    snapshot_id=path.stem,
                    as_of=_dt.datetime.now(tz=_dt.UTC),
                    conclusion_valid=not degraded,
                ),
            )
        return {
            "ok": True,
            # 缺读数才降级; 真冰点/退潮档是市场事实 (空清单 = 空仓能力输出),
            # 不降级 (2026-09-11 B03 审计 P3: 两者不得同形)。
            "degraded": degraded,
            "message": (
                # 降级时 message 首段明示缺失原因, watchdog 告警文本可自解释
                (
                    f"st_env {env_status}"
                    + (f"({publication['error']})" if publication.get("error") else "")
                    + f", 期望日 {env_evidence['env_expected_date']}, 候选日 {env_candidate_date}, 按冰点保守产出: "
                    if env_missing
                    else ""
                )
                + (f"首签不可用({publication['error']})，" if review_unavailable else "")
                + ("暂停新增准入与部署。 " + _carry_message(retained) if carry else "")
                + (
                    f"首签失败保留待审 {len(review_failed_held)} 只 "
                    f"({', '.join(review_failed_held)}; 不新增准入, 继续禁执行)。 "
                    if review_failed_held
                    else ""
                )
                + f"st_core 完成: watch 候选 {len(watch)} 只, 情绪档 {stage} "
                f"(系数 {env_coeff}), 作战清单 {len(core_entries)} 只 "
                f"(零仓跳过 {len(zero_cap_codes)} 只, 追涨敞口 {suggestion['chase_exposure']}%) "
                f"→ {path} (双签第二签人工审批, 永不自动执行)"
            ),
            "stats": {
                "watch_n": len(watch),
                "core_n": len(core_entries),
                "rerun_retracted": rerun_retracted,
                "zero_cap_n": len(zero_cap_codes),
                "stage": stage,
                "env_coeff": env_coeff,
                "env_missing": env_missing,
                **env_evidence,
                "total_exposure": suggestion["total_exposure"],
                "chase_exposure": suggestion["chase_exposure"],
                "truncated_n": suggestion["truncated_n"],
                "empty": suggestion["empty"],
                "seasonal_exits_n": len(seasonal_exits),
                "first_review_failed_held_n": len(review_failed_held),
                "env_gate_held_n": len(prev_core) if env_gate else 0,  # 环境闸降仓承接 (不写退出)
                "cooldown_skipped_n": len(cooldown_skipped),
                "stale_review_n": len(stale_review),
                "path": str(path),
            },
        }
    finally:
        if own:
            st.close()


__all__ = [
    "break_pct_for",
    "chase_class",
    "limit_pct_of",
    "portfolio_suggest",
    "run_st_core",
    "scaled_cap_pct",
]
