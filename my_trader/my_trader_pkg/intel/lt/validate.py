"""长线池验证周批 (SPEC 20260908 §10.1 / REQ-L-038, 周五 17:35): 分层 cohort
(admitted vs rejected 前向 1/3/6/12 月收益 + 错杀率) / 随机基线 / 五维 IC /
翻倍兑现率 + 分型抽检闭环.

- 期限全部交易日口径 (T+1 开盘 → 收盘): 20/60/120/250 (SPEC §10.1 的
  1/3/6/12 月) + 480 (24 月, 仅供翻倍兑现率); 默认取数端口按报告日封顶
  (bounded), 未成熟不读未来.
- 样本不足一律 insufficient_sample 诚实标记 (不产出结论, 不占位数字);
  长线样本积累慢, 前 12 个月全部不足属正常设计 (§10.1 诚实标记).
- 随机基线同可投域随机抽同规模 (=admitted 事件数), 种子固定 (20260908)
  保证可重算.
- 分型抽检落 lt_dir/validation/lt_path_audit_YYYYMMDD.json: 从最近一期带
  path_type 的 lt_scores 确定性抽 ≥20% 供人工填 actual_path (七类受控枚举);
  同日重跑按 code 合并且保留人工已填字段 (幂等), 全填出 accuracy.
- 产物 lt_dir/validation/lt_validate_YYYYMMDD.json (含 payload_hash 幂等哈希).
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import math
import random
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.intel.daily_market_data import read_daily_frames
from my_trader_pkg.intel.lt.pools import payload_hash
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.stats_common import spearman
from my_trader_pkg.intel.validation_common import (
    dimension_ic,
    optional_market_sdk,
    random_baseline,
    sdk_heartbeat_health,
    validation_state,
)

logger = logging.getLogger("intel.lt.validate")

# 分层统计覆盖的池层 (SPEC §10.1: lt.primary/watch/core 各层, 生产库
# pool_admission_log 已有真实行)
_LT_LAYERS = ("lt_primary", "lt_watch", "lt_core")

# 随机基线固定种子 (§10.1: 同可投域随机抽同规模, 种子固定保证可重算)
_BASELINE_SEED = 20260908

# §10.1 期限口径 (交易日; T+1 开盘 → 收盘): 1/3/6/12 月 + 24 月 (翻倍专用)
_LT_HORIZONS = (("fwd20", 20), ("fwd60", 60), ("fwd120", 120), ("fwd250", 250), ("fwd480", 480))
# 分层 cohort 口径 = 1/3/6/12 月 (fwd480 只供翻倍兑现率, 不进分层对比)
_COHORT_KEYS = ("fwd20", "fwd60", "fwd120", "fwd250")
# 五维 IC 口径 (§10.1: 各维分数 vs 前向 3/12 月收益 Spearman)
_IC_KEYS = ("fwd60", "fwd250")
_IC_DIMS = ("dim_growth", "dim_quality", "dim_industry", "dim_valuation", "dim_position")

# 五维 IC 样本门槛 (§10.1: ≥10 个季度重评样本)
_IC_MIN_SAMPLES = 10
# 翻倍兑现率样本门槛 (§10.1: 满 24 月样本 ≥10 才出结论)
_DOUBLE_MIN_SAMPLES = 10
# 翻倍成熟判定: 24 个月 ≈ 730 日历日 (与 mt「满 12 月 = 365 日」同口径)
_DOUBLE_MATURITY_DAYS = 730

# 分型抽检 (§10.1: 每季度抽检 ≥20%, 人工填真值)
_PATH_AUDIT_RATIO = 0.20
_PATH_AUDIT_SEED = 20260908
_PATH_AUDIT_TARGET = 0.80
# 抽检候选来源 = 最近期 lt_scores (PIT: 只取 ≤ 报告日的评分快照)
_SCORE_DATES_LIMIT = 260

# 前向取数日历窗口: 480 交易日 ≈ 2 年, 取 3 年留足节假日余量
# (窗口不足 → 该期限按缺失处理, 不产伪值)
_FORWARD_WINDOW_DAYS = 365 * 3


def _default_returns_fn(
    xtdata: Any, *, as_of: _dt.date | None = None
) -> Callable[[str, _dt.date], dict[str, Any]]:
    """前向收益默认装载 (20/60/120/250/480 交易日 T+1 开盘→收盘口径).

    取数端口按报告日 (as_of) 封顶: 未成熟期限自然缺失, 不读未来;
    当日/未来业务日直接返回空 (与 mt_validate 同款 PIT 纪律)。
    取数异常按数据缺失 (不炸批)。
    """
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

    anchor = business_day(as_of)
    cutoff = anchor.strftime("%Y%m%d")

    def get_bounded_market_data(*args: Any, **kwargs: Any) -> Any:
        # 只限制报告的可见业务日; 其余参数原样透传 (与 mt_validate 同构)。
        requested_end = str(kwargs.get("end_time") or cutoff)
        kwargs["end_time"] = min(requested_end, cutoff)
        return read_daily_frames(xtdata, *args, **kwargs)

    bounded_xtdata = SimpleNamespace(get_market_data_ex=get_bounded_market_data)

    def fn(code: str, biz_date: _dt.date) -> dict[str, Any]:
        out: dict[str, Any] = {}
        if biz_date >= anchor:
            return out
        # 已带合法 XT 后缀 (指数/北交所等) → 直接用, 不剥后缀按个股前缀重路由
        _c = str(code)
        sym: str | None
        if _c.upper().endswith((".SH", ".SZ", ".BJ")):
            sym = _c
        else:
            try:
                sym = route_plain_to_xt_symbol(code)
            except Exception:
                return out
        if not sym:
            return out
        try:
            start = (biz_date + _dt.timedelta(days=1)).strftime("%Y%m%d")
            end = (biz_date + _dt.timedelta(days=_FORWARD_WINDOW_DAYS)).strftime("%Y%m%d")
            # 前向收益消歧: 下游 read_daily_frames 默认已 False 且带硬闸, 此处显式声明
            # —— 填充柱会以平价假 bar 满足「T+1 开盘 >0」与「N 日根数成熟」判据。
            data = bounded_xtdata.get_market_data_ex(
                [], [sym], period="1d", start_time=start, end_time=end, fill_data=False
            )
        except Exception as e:
            logger.debug("lt_validate 前向取数异常 (按缺失): %s %r", code, e)
            return out
        df = (data or {}).get(sym)
        if df is None or len(df) == 0:
            return out
        bars = [r for r in df.itertuples() if getattr(r, "Index", None) is not None]
        if not bars:
            return out
        op = float(getattr(bars[0], "open", 0) or 0)
        if not math.isfinite(op) or op <= 0:
            return out
        for key, h in _LT_HORIZONS:
            if len(bars) >= h:
                c = float(getattr(bars[h - 1], "close", 0) or 0)
                if math.isfinite(c) and c > 0:
                    out[key] = round(c / op - 1.0, 6)
        return out

    return fn


def _mean(vals: list[float]) -> float | None:
    finite = [v for v in vals if math.isfinite(v)]
    return round(sum(finite) / len(finite), 6) if finite else None


_spearman = spearman  # C-05 收敛 (2026-09-13): 权威 = intel.stats_common.spearman, 内部消费点不迁移


def _random_baseline(
    events: list[tuple[_dt.date, str]],
    universe_fn: Callable[[_dt.date], list[str]],
    returns_fn: Callable[[str, _dt.date], dict[str, Any]],
) -> dict[str, Any]:
    """同日同规模随机基线；保留本泳道的期限、固定种子及均值清洗规则。"""
    return random_baseline(
        events, universe_fn, returns_fn, keys=_COHORT_KEYS, seed=_BASELINE_SEED, aggregate=_mean
    )


def _cohort_layers(
    st: Any,
    rfn: Callable[[str, _dt.date], dict[str, Any]],
    ufn: Callable[[_dt.date], list[str]],
    biz_date: _dt.date,
    min_events: int,
) -> list[dict[str, Any]]:
    """分层 cohort (§10.1): 各层 admitted vs rejected 各期限均值 + 错杀率."""
    layers: list[dict[str, Any]] = []
    from my_trader_pkg.intel.cohort import admission_events  # 债-34: 同日同码去重单一权威

    for layer in _LT_LAYERS:
        admitted: list[tuple[_dt.date, str]] = []
        rejected: list[tuple[_dt.date, str]] = []
        # 债-34 (2026-09-14): 旧实现直读 admission_rows 逐行 append —— 同日同码
        # 双决策(admitted+rejected)同时进两侧分母, 错杀率被拉向 1 且 min_events
        # 门槛可被重复行顶过(实测 311 组)。改走 cohort.admission_events 单一权威
        # (同日同码去重 + admitted 优先, 与 ms/mt 已收敛口径一致)。
        for event, decision in admission_events(st, pool_layer=layer, until=biz_date).items():
            (admitted if decision == "admitted" else rejected).append(event)
        stat: dict[str, Any] = {
            "pool_layer": layer,
            "n_admitted": len(admitted),
            "n_rejected": len(rejected),
            "conclusion": "insufficient_sample",
        }
        if len(admitted) < min_events or len(rejected) < min_events:
            stat["reason"] = (
                f"事件数不足 (admitted {len(admitted)} / rejected {len(rejected)} "
                f"< {min_events}), 不结论"
            )
            stat["baseline"] = _random_baseline(admitted, ufn, rfn) if admitted else None
            layers.append(stat)
            continue
        per_h: dict[str, list[float]] = {k: [] for k in _COHORT_KEYS}
        for d, code in sorted(admitted):
            for k, v in rfn(code, d).items():
                if k in _COHORT_KEYS and v is not None:
                    value = float(v)
                    if math.isfinite(value):
                        per_h[k].append(value)
        for k in _COHORT_KEYS:
            stat[f"admitted_{k}"] = _mean(per_h[k])
        per_h_r: dict[str, list[float]] = {k: [] for k in _COHORT_KEYS}
        for d, code in sorted(rejected):
            for k, v in rfn(code, d).items():
                if k in _COHORT_KEYS and v is not None:
                    value = float(v)
                    if math.isfinite(value):
                        per_h_r[k].append(value)
        for k in _COHORT_KEYS:
            stat[f"rejected_{k}"] = _mean(per_h_r[k])
        # 错杀率 = rejected 均值 / admitted 均值 (§10.1: ≥1 即错杀); 分母非正时
        # 比值语义失真 → 记 None (不编造). 主口径取最短期限 fwd20 (与共享 cohort
        # 模块 kill_ratio 取 fwd1 同构), 另附各期限同式比值供迁移观察。
        by_h: dict[str, float | None] = {}
        for k in _COHORT_KEYS:
            a, r = stat[f"admitted_{k}"], stat[f"rejected_{k}"]
            by_h[k] = round(r / a, 4) if a is not None and r is not None and a > 0 else None
        stat["kill_ratio"] = by_h["fwd20"]
        stat["kill_ratio_by_horizon"] = by_h
        stat["baseline"] = _random_baseline(admitted, ufn, rfn)
        stat["n_evaluable"] = {
            k: {"admitted": len(per_h[k]), "rejected": len(per_h_r[k])} for k in _COHORT_KEYS
        }
        # 二次判定 (§10.1 诚实标记): 事件数够但各期限可评估收益样本仍稀少时
        # 不得伪报 ok (未成熟期限前向缺失属正常, 不占位数字)。
        if any(len(per_h[k]) >= min_events and len(per_h_r[k]) >= min_events for k in _COHORT_KEYS):
            stat["conclusion"] = "ok"
        else:
            stat["reason"] = "各期限可评估收益样本均不足，不结论"
        layers.append(stat)
    return layers


def _doubling_rate(
    st: Any,
    rfn: Callable[[str, _dt.date], dict[str, Any]],
    biz_date: _dt.date,
) -> dict[str, Any]:
    """翻倍兑现率 (§10.1): 入池满 24 个月的 watch/core 条目, 前向 480 交易日
    (T+1 开盘→收盘, bounded 口径) 累计 ≥100% 计翻倍; 有效样本 <10 不结论。

    头部为 watch+core 汇总口径 (与 mt 同款), 并按层附分层统计 (§10.1
    「分层统计」); 各层样本不足时该层同样 insufficient_sample 不占位数字。
    """
    from my_trader_pkg.intel.store_pool_segments import EXIT_SUPERSEDED

    per_layer: dict[str, list[float]] = {}
    for layer in ("watch", "core"):
        vals = per_layer.setdefault(layer, [])
        # 主表只剩当前段: 再入池前的历史段 (LM-08 在池段历史表) 同样是一次入池样本;
        # superseded 段为连续在池中被改写入池时点, 不另计样本 (防同一段重复计数)
        history = [
            e
            for e in st.lt_pool_entry_segments(layer=layer)
            if e.get("exit_reason") != EXIT_SUPERSEDED
        ]
        for e in [*st.lt_pool_entries(layer=layer, active_only=False), *history]:
            entered_s = str(e.get("entered_at") or "")[:10]
            try:
                entered = _dt.date.fromisoformat(entered_s)
            except ValueError:
                logger.debug("入池条目 entered_at 不可解析, 跳过: %r", e.get("entered_at"))
                continue
            if biz_date - entered < _dt.timedelta(days=_DOUBLE_MATURITY_DAYS):
                continue
            v = rfn(str(e["code"]), entered).get("fwd480")
            if v is not None:
                vals.append(float(v))

    def _stats(vals: list[float]) -> dict[str, Any]:
        out: dict[str, Any] = {"n": len(vals), "conclusion": "insufficient_sample"}
        if len(vals) < _DOUBLE_MIN_SAMPLES:
            out["reason"] = f"满 24 月样本 {len(vals)} < {_DOUBLE_MIN_SAMPLES}, 不结论"
        else:
            out["double_rate"] = round(sum(1 for v in vals if v >= 1.0) / len(vals), 4)
            out["conclusion"] = "ok"
        return out

    pooled = [v for layer in ("watch", "core") for v in per_layer[layer]]
    out = _stats(pooled)
    out["by_layer"] = {layer: _stats(per_layer[layer]) for layer in ("watch", "core")}
    return out


def _ic_5dim(
    st: Any,
    rfn: Callable[[str, _dt.date], dict[str, Any]],
    biz_date: _dt.date,
) -> dict[str, Any]:
    """五维 IC (§10.1)：季度重评各维分数与前向 3/12 月收益配对。"""
    ic_samples: list[tuple[str, _dt.date, dict[str, float | None]]] = []
    # 上界必须在取数前收口: 先 LIMIT 会被「新增更近评分日」挤出历史窗口 (LM-V2-14)
    for d in st.lt_score_dates(limit=_SCORE_DATES_LIMIT, before=biz_date):
        if d > biz_date:
            continue
        for row in st.lt_scores_rows(d):
            code = str(row.get("code") or "")
            if not code:
                continue
            ic_samples.append((code, d, {k: row.get(k) for k in _IC_DIMS}))
    return dimension_ic(
        ic_samples, rfn, dims=_IC_DIMS, horizons=_IC_KEYS, min_pairs=_IC_MIN_SAMPLES
    )


def _path_audit(
    cfg: Any,
    st: Any,
    biz_date: _dt.date,
) -> tuple[dict[str, Any], Path]:
    """分型准确率抽检 (§10.1: 路径分型 vs 实际兑现路径一致性, 人工抽检 ≥20%)。

    - 候选 = 最近一期带 path_type 的 lt_scores (PIT: 只取 ≤ 报告日);
    - 确定性抽样 ≥20% (固定种子 20260908), 落
      lt_dir/validation/lt_path_audit_YYYYMMDD.json 供人工填 actual_path;
    - 同日重跑按 code 合并: 已存在条目原样保留 (人工填写永不覆盖, 幂等);
    - 全填 → accuracy, ≥80% 记 ok 否则 below_target; 未填 → pending_manual;
      无候选 → insufficient_sample (不占位数字)。
    返回 (报告用摘要, 抽检文件路径); 摘要不含 items/运行期时间戳/机器路径,
    保 payload_hash 幂等。
    """
    audit_path = cfg.lt_dir / "validation" / f"lt_path_audit_{biz_date.strftime('%Y%m%d')}.json"
    score_date: _dt.date | None = None
    candidates: list[tuple[str, str]] = []
    for d in reversed(st.lt_score_dates(limit=_SCORE_DATES_LIMIT, before=biz_date)):  # 最近期优先
        if d > biz_date:
            continue
        rows = [
            (str(r.get("code") or ""), str(r.get("path_type") or "")) for r in st.lt_scores_rows(d)
        ]
        cand = sorted((c, p) for c, p in rows if c and p)
        if cand:
            score_date = d
            candidates = cand
            break

    n_take = max(1, math.ceil(len(candidates) * _PATH_AUDIT_RATIO)) if candidates else 0
    rng = random.Random(_PATH_AUDIT_SEED)
    picked = sorted(rng.sample([c for c, _p in candidates], n_take)) if n_take else []
    path_type_of = dict(candidates)

    existing: dict[str, dict[str, Any]] = {}
    if audit_path.exists():
        try:
            old = json.loads(audit_path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            old = {}
            logger.warning("lt_path_audit 旧文件不可解析, 按空基线重建: %s", audit_path)
        for item in (old or {}).get("items") or []:
            if isinstance(item, dict) and item.get("code"):
                existing[str(item["code"])] = item
    items: list[dict[str, Any]] = []
    for code in sorted(set(picked) | set(existing)):
        if code in existing:
            # 同日重跑保留人工填写 (actual_path/note), 但机器产物 path_type 必须
            # 跟随本次声明的 score_date —— 整行照抄会让 path_type 与 score_date
            # 错配, 分型准确率分母随之失真 (2026-12-09 长线池专项审计 L-05)。
            refreshed = dict(existing[code])
            refreshed["path_type"] = path_type_of.get(
                code, str(existing[code].get("path_type") or "")
            )
            items.append(refreshed)
            continue
        items.append(
            {"code": code, "path_type": path_type_of.get(code, ""), "actual_path": None, "note": ""}
        )

    filled = [i for i in items if str(i.get("actual_path") or "").strip()]
    audit: dict[str, Any] = {
        "date": biz_date.isoformat(),
        "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
        "score_date": score_date.isoformat() if score_date else None,
        "n_candidates": len(candidates),
        "n_sampled": len(picked),
        "sample_ratio": _PATH_AUDIT_RATIO,
        "seed": _PATH_AUDIT_SEED,
        "n_items": len(items),
        "n_filled": len(filled),
        "manual_note": (
            "人工抽检: 逐项填写 actual_path (七类路径受控枚举: growth_boom/turnaround/"
            "policy/tech_cycle/restructuring/cycle_price/supply_clear) 与 note; "
            "全填后重跑本批即出 accuracy (未填满不结论)"
        ),
        "items": items,
    }
    if not items:
        audit["conclusion"] = "insufficient_sample"
        audit["reason"] = "无带 path_type 的 lt_scores 候选 (尚无评分快照), 不结论"
    elif len(filled) < len(items):
        audit["conclusion"] = "pending_manual"
        audit["reason"] = f"人工抽检未完成 ({len(filled)}/{len(items)}), 不结论"
    else:
        matched = sum(
            1
            for i in filled
            if str(i["actual_path"]).strip() == str(i.get("path_type") or "").strip()
        )
        audit["accuracy"] = round(matched / len(items), 4)
        audit["conclusion"] = "ok" if audit["accuracy"] >= _PATH_AUDIT_TARGET else "below_target"
    atomic_write_json(audit_path, audit)
    summary = {
        "n_candidates": audit["n_candidates"],
        "n_sampled": audit["n_sampled"],
        "n_items": audit["n_items"],
        "n_filled": audit["n_filled"],
        "accuracy": audit.get("accuracy"),
        "conclusion": audit["conclusion"],
        "reason": audit.get("reason", ""),
    }
    return summary, audit_path


def run_lt_validate(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    xtdata: Any = None,
    returns_fn: Callable[[str, _dt.date], dict[str, Any]] | None = None,
    universe_fn: Callable[[_dt.date], list[str]] | None = None,
) -> dict[str, Any]:
    """lt_validate 周批 (SPEC §10.1): 分层 cohort + 随机基线 + 五维 IC +
    翻倍兑现率 + 分型抽检, 样本不足 insufficient_sample 诚实标记.

    returns_fn(code, biz_date) -> {fwd20/fwd60/fwd120/fwd250/fwd480}
    (测试注入点); universe_fn(biz_date) -> [code] 可投域 (随机基线用)。
    返回 {ok, degraded, message, stats} 与既有批同形态。
    """
    from my_trader_pkg.intel.store import IntelStore

    biz_date = business_day(today)
    own = store is None
    st = store or IntelStore(cfg.db_path)
    sdk_state: str | None = None
    try:
        # 注入 returns_fn 时不依赖 xtquant (测试/回归可离线跑), 仅在需要默认
        # 装载器时才解析可选 SDK; 缺失/损坏属独立分态, 不炸批也不得报成样本不足。
        if xtdata is None and returns_fn is None:
            xtdata, sdk_state = optional_market_sdk()
        if returns_fn is not None:
            rfn = returns_fn
        elif xtdata is None:
            rfn = lambda _code, _day: {}
        else:
            rfn = _default_returns_fn(xtdata, as_of=biz_date)
        ufn = universe_fn or (
            lambda d: [str(r["code"]) for r in st.universe_rows(d) if r.get("in_investable")]
        )
        min_events = int(cfg.cohort_min_events)

        layers = _cohort_layers(st, rfn, ufn, biz_date, min_events)
        doubling = _doubling_rate(st, rfn, biz_date)
        ic_out = _ic_5dim(st, rfn, biz_date)
        path_audit, audit_path = _path_audit(cfg, st, biz_date)

        degraded = bool(layers) and all(l["conclusion"] == "insufficient_sample" for l in layers)
        if sdk_state is not None:
            # SDK 不可用 = 未取数降级, 与「样本不足」是两个分态 (LM-V2-P3-02)
            degraded = True
        state = validation_state(sdk_state=sdk_state, degraded=degraded)
        report = {
            "date": biz_date.isoformat(),
            "min_events": min_events,
            "data_state": state,
            "sdk_state": sdk_state,
            "layers": layers,
            "doubling_rate": doubling,
            "ic_5dim": ic_out,
            "path_audit": path_audit,
            "payload_hash": payload_hash([layers, doubling, ic_out, path_audit]),
        }
        vdir = cfg.lt_dir / "validation"
        vdir.mkdir(parents=True, exist_ok=True)
        path = vdir / f"lt_validate_{biz_date.strftime('%Y%m%d')}.json"
        atomic_write_json(path, report)
        sdk_note = (
            "可选行情 SDK 不可用 (xtquant 缺失或导入损坏): 前向收益按未取数降级, 与样本不足分态;"
            if sdk_state is not None
            else ""
        )
        return {
            "ok": True,
            "degraded": degraded,
            "message": (
                f"lt_validate 完成{sdk_note}: 分层 cohort 3 层 / 随机基线 / 五维 IC (fwd60+fwd250) / "
                f"翻倍兑现率 / 分型抽检 → {path} "
                f"(样本不足层已 insufficient_sample 诚实标记, 抽检结果见 {audit_path})"
            ),
            "stats": {
                "path": str(path),
                "data_state": state,
                "sdk_state": sdk_state,
                "source_health": sdk_heartbeat_health(sdk_state) if sdk_state else [],
                "layers": {l["pool_layer"]: l["conclusion"] for l in layers},
                "doubling_rate": doubling["conclusion"],
                "ic_5dim": ic_out["conclusion"],
                "path_audit": path_audit["conclusion"],
                "path_audit_file": str(audit_path),
            },
        }
    finally:
        if own:
            st.close()


__all__ = ["run_lt_validate"]
