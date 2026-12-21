"""长线池 PIT 序列与收益/撮合三段桥 (SPEC 20260908 §10.2/§10.1, 批次 B5 / REQ-L-017).

三段桥
------
① **PIT 序列** (``rebuild_lt_pit``): 按业务日重建 lt 三层
   (``lt_primary``/``lt_watch``/``lt_core``) 成员序列 —— 成员**只用当日及之前
   已留痕的证据**(``pool_admission_log`` 的 lt_* 层 + ``lt_pool_entries`` 的
   ``entered_at``/``exited_at``), 禁止用当前状态反推历史 (这正是审计指出的
   「现有重建不构成完整 lt/mt PIT」的根因)。可投域底座取
   ``universe_snapshots``(``in_investable``, §10.2「历史重放用 universe_snapshots
   重建可投域」), 不可投成员**标注不剔除**(保留原因字段)。
   日文件 ``cfg.lt_dir/pit/lt_pit_<start>_<end>.json``, 同日重跑载荷哈希一致。
② **收益桥** (``bridge_lt_returns``): 序列成员等权/固定规模组合, 前向收益复用
   ``cohort.fwd_returns`` 口径 (T+1 开盘→收盘 fwd1 / T+1 开盘→T+5 收盘 fwd5),
   ``as_of`` 限制可见行情日 (不读未来)。输出净值曲线 + 每段可评估样本数;
   样本不足一律 ``insufficient_history`` / ``insufficient_sample`` 诚实标记。
③ **撮合桥**: **未实现**(完整撮合 = 涨跌停/一字板/量能约束/费用与滑点, 属回测
   系统域), 经 ``bridge_status.matching`` 显式登记未实现清单 —— 本模块只提供
   信号日可见的成交风险标注 (``fill_risk``: 信号日快照里的停牌天数/ADV),
   供消费方自行判断, **不冒充成交仿真**。

PIT 成员可见性规则 (可机械复核, ``assert_no_lookahead`` 强制)
------------------------------------------------------------
对层 ``L`` / 标的 ``C`` / 业务日 ``d``:

- **A 台账通道**: ``pool_admission_log`` 中业务日和实际写入日均不晚于 ``d`` 的记录，
  按层和标的取 ``biz_date`` 最大的一条 (同业务日取可见的最大 ``id``; 批可重跑，同日多写
  属常态，修订数记入每日 ``trace.same_day_revisions``)。
  ``decision == "admitted"`` 为真 / 其余为假; 无可见行 → 未知 (``None``)。
  窗前最后可见行作为基准，写入时间缺失或不可解析的记录只计入诊断。
- **B 条目通道**: ``lt_pool_entries(code=C, layer=<L 去 lt_ 前缀>)`` 存在且
  ``entered_at`` 所在日 ``<= d`` (更晚创建的条目当日**不可见**, 不引用) 且
  (``exited_at`` 为空 或 ``d < exited_at`` 所在日) 为真; 无可见条目 → 未知。
  区间端点 ``exited_at`` 只回答「截止 ``d`` 退出留痕是否已发生」——该判断在 ``d``
  当日即成立 («尚未退出»), 与 A 通道取最后可见行同口径; **载荷里的成员依据一律
  as-of 登记**: 端点晚于当日时写 ``still_alive_as_of``(「截止当日仍在池」), 不带
  未来日期字段 (否则本模块自产的 ``assert_no_lookahead`` 必抛; 审计 F-01, 2026-09-12)。
- **C 在池判定**: 任一通道为真且无通道为假 → 在池; 单真单假 = 留痕矛盾 →
  **判不在池(保守)且矛盾显式登记到当日 ``conflicts``**; 双未知 → 不在池
  (「无证据」不等于「在池」)。
- **退出日当日起不再在池**(退出留痕当日已知, 保守口径; 证据全程不引用任何未来留痕)。

仅当**正面可投证据**(当日 ``universe_snapshots`` 行 ``in_investable=True``)
成立才进可投成员集; 快照缺行 → ``investability_unknown``(不静默当作可投)。
可投域按 ``biz_date`` 口径取用 (与主链 ``run_lt_scan`` 同口径); 快照写入时刻晚于
当日 (回填/补写) 的行记 ``pit_visible=False`` 并披露原因，严格 PIT 投资名单跳过该日快照。

已知源局限 (诚实登记, 不掩盖)
----------------------------
- ``lt_pool_entries`` 主键 ``(code, layer)`` 只存当前段; 2026-11-24 (LM-08) 起再入池前的
  旧段追加进 ``lt_pool_entry_segments``, B 通道按段读取 (主表 ∪ 历史段)。历史表上线前
  已被 ``INSERT OR REPLACE`` 覆盖的旧段**不可恢复**, 因此 A 台账通道 (append-only)
  仍是历史成员的主证据, B 通道用于台账稀疏层 (如 lt.watch 种子期) 的成员补齐。
- 长线留痕自 2026-09-08 起 (``lt_scores`` 三个业务日 / ``pool_admission_log``
  的 lt_* 层自 2026-09-08): **不存在 2019 起的真实样本**, 请求长区间一律返
  ``insufficient_history``, 禁止编造历史。
- 观测不到留痕的业务日不进序列 (缺日诚实空); 不按自然日历填充成员。
"""

from __future__ import annotations

import datetime as _dt
import logging
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import CN_TZ, parse_iso_cn

logger = logging.getLogger("intel.lt.pit_series")

from my_trader_pkg.intel.lt._pit_common import (
    _RETURN_BASIS,
    LANE,
    LAYERS,
    SCHEMA,
    LookaheadError,
    PitSeriesError,
    _biz_date,
    _canon_layer,
    _series_path,
    _ts_date,
    payload_hash,
)

# 收益桥 (2026-09-11 拆出, __all__ 保持 bridge_lt_returns 公共 API; F401 已全局豁免)
from my_trader_pkg.intel.lt.returns_bridge import bridge_lt_returns

_ENTRY_LAYER = {"lt_primary": "primary", "lt_watch": "watch", "lt_core": "core"}
HORIZONS: tuple[str, ...] = ("fwd1", "fwd5")
_DECISION_ADMITTED = "admitted"
_MIN_HISTORY_DAYS = 20
_MAX_SCAN_DAYS = 5200
_EMPTY_LIST: tuple[Any, ...] = ()


def _admission_order(ref: dict[str, Any]) -> tuple[str, int]:
    return ref["biz_date"], ref["row_id"] or 0


def _load_admission(
    st: Any, start: _dt.date, end: _dt.date
) -> dict[str, dict[str, list[dict[str, Any]]]]:
    """读取各层准入留痕，保留窗前最后可见状态和窗内才可见的变化。"""
    out: dict[str, dict[str, list[dict[str, Any]]]] = {layer: {} for layer in LAYERS}
    for layer in LAYERS:
        rows = st.admission_rows(pool_layer=layer) or []
        baselines: dict[str, dict[str, Any]] = {}
        for row in rows:
            day = _biz_date(row.get("biz_date"))
            code = str(row.get("code") or "").strip()
            if day is None or day > end or not code:
                continue
            ts = str(row.get("ts") or "").strip()
            written_at = parse_iso_cn(ts)
            visible_day = max(day, written_at.date()) if written_at is not None else None
            if visible_day is not None and visible_day > end:
                continue
            ref = {
                "row_id": row.get("id"),
                "biz_date": day.isoformat(),
                "decision": str(row.get("decision") or ""),
                "reason": str(row.get("reason") or ""),
                "ts": ts,
                "visible_day": visible_day,
            }
            if visible_day is not None and visible_day < start:
                previous = baselines.get(code)
                if previous is None or _admission_order(ref) > _admission_order(previous):
                    baselines[code] = ref
                continue
            out[layer].setdefault(code, []).append(ref)
        for code, ref in baselines.items():
            out[layer].setdefault(code, []).append(ref)
    return out


def _load_entries(
    st: Any, start: _dt.date, end: _dt.date
) -> dict[str, dict[str, list[dict[str, Any]]]]:
    """lt 池条目生命周期 → {layer: {code: [段]}}(与区间无交集的段直接不参与).

    段 = 主表当前段 ∪ 在池段历史表 (股票池审计 20261124 LM-08: 再入池不再覆盖丢段),
    按 entered_day 升序; 某日只看「该日及之前入池的最近一段」(``_segment_for_day``)。
    """
    out: dict[str, dict[str, list[dict[str, Any]]]] = {layer: {} for layer in LAYERS}
    for layer in LAYERS:
        entry_layer = _ENTRY_LAYER[layer]
        try:
            rows = [
                *(st.lt_pool_entries(layer=entry_layer, active_only=False) or []),
                *(st.lt_pool_entry_segments(layer=entry_layer) or []),
            ]
        except Exception as exc:
            # 非静默吞异常(棘轮 code_debt_silent_swallow): 条目表读取失败 → 该层
            # B 通道整体未知 (A 台账仍可独立判定), 留痕便于排障, 不炸批
            logger.warning("lt_pool_entries 读取失败, 层 %s 条目通道未知: %r", layer, exc)
            continue
        for row in rows:
            code = str(row.get("code") or "").strip()
            if not code:
                continue
            entered_day = _ts_date(row.get("entered_at"))
            exited_day = _ts_date(row.get("exited_at"))
            # 区间外条目一律不引用 (entered 晚于 end = 窗口内尚不可见;
            # exited 早于 start = 窗口内早已不在池)
            if entered_day is not None and entered_day > end:
                continue
            if exited_day is not None and exited_day < start:
                continue
            out[layer].setdefault(code, []).append(
                {
                    "layer": entry_layer,
                    "entered_at": str(row.get("entered_at") or ""),
                    "entered_day": entered_day,
                    "exited_at": str(row.get("exited_at") or ""),
                    "exited_day": exited_day,
                }
            )
    for codes in out.values():
        for segments in codes.values():
            # 同日退池又再入池时两段入池时刻并列: 已闭合段在前、未退池段 (当前段) 排最后,
            # 否则稳定排序保留「主表在前」的拼接序, 按日选段会取到已退池的旧段 (#11150 复核)
            segments.sort(
                key=lambda e: (
                    e["entered_day"] or _dt.date.min,
                    e["entered_at"],
                    e["exited_day"] is None,
                    e["exited_day"] or _dt.date.max,
                )
            )
    return out


def _segment_for_day(segments: list[dict[str, Any]] | None, day: _dt.date) -> dict[str, Any] | None:
    """优先选当日在池的最近一段, 否则保留最近可见段供退出留痕."""
    if not segments:
        return None
    visible = [e for e in segments if e["entered_day"] is not None and e["entered_day"] <= day]
    # 旧段的时分秒与新段的纯日期不能决定当日成员资格，需先核实际退池日。
    for entry in reversed(visible):
        exited_day = entry["exited_day"]
        if exited_day is None or day < exited_day:
            return entry
    return visible[-1] if visible else segments[0]


def _compact_universe(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """可投域快照行 → {code: 紧凑口径}(原样行用完即弃, 控内存)."""
    out: dict[str, dict[str, Any]] = {}
    for row in rows:
        code = str(row.get("code") or "").strip()
        if not code:
            continue
        reasons = row.get("excluded_reasons")
        out[code] = {
            "in_investable": bool(row.get("in_investable")),
            "excluded_reasons": [str(x) for x in (reasons or _EMPTY_LIST)],
            "suspension_days": int(row.get("suspension_days") or 0),
            "adv_20d": row.get("adv_20d"),
        }
    return out


def _snapshot_at(rows: list[dict[str, Any]]) -> str:
    return max((str(r.get("snapshot_at") or "") for r in rows), default="")


def _admission_state(
    visible: list[dict[str, Any]],
) -> tuple[bool | None, dict[str, Any] | None]:
    """A 台账通道：取截至当日可见的最新业务决策。"""
    if not visible:
        return None, None
    latest = max(visible, key=_admission_order)
    return latest["decision"] == _DECISION_ADMITTED, latest


def _entry_state(
    entry: dict[str, Any] | None, day: _dt.date
) -> tuple[bool | None, dict[str, Any] | None]:
    """B 条目通道: entered_at 起 / exited_at 止为在池; 更晚创建的条目当日不可见.

    ``day < exited_day`` 与 A 通道 as-of 口径**结果等价**, 非前视 (模块 docstring
    B 条 + F-01 裁决收口, 2026-09-13): 退出写入口唯一 (`lt_pool_exit`) 以批自身
    biz_date 落 ``exited_at``, 退出永不回填 —— 「截止 d 尚未退出」在 d 当日即
    成立; 未来日期字段只出现在载荷依据时才违规 (``_entry_evidence`` 已改
    ``still_alive_as_of``, 由 ``assert_no_lookahead`` 强制)。生产探针
    (2026-09-13, 只读): lt_pool_entries 48 行 exited_at 全空, 该分支当前无
    数据面差异; 若未来出现回填退出日, 此判定须改按退出记录当日可见性。
    """
    if entry is None:
        return None, None
    entered_day = entry.get("entered_day")
    if entered_day is None or entered_day > day:
        # 无 entered_at 的脏行 或 未来才创建的条目 → 当日不可见 (未知, 不引用)
        return None, None
    exited_day = entry.get("exited_day")
    return (exited_day is None or day < exited_day), entry


def _admission_evidence(ref: dict[str, Any], *, with_reason: bool = False) -> dict[str, Any]:
    out = {
        "source": "pool_admission_log",
        "row_id": ref.get("row_id"),
        "biz_date": ref.get("biz_date"),
        "decision": ref.get("decision"),
        "ts": ref.get("ts"),
    }
    if with_reason:
        out["reason"] = ref.get("reason")
    return out


def _entry_evidence(entry: dict[str, Any], day: _dt.date) -> dict[str, Any]:
    """B 通道成员依据 (**as-of 口径**: 只登记当日及之前可见的留痕事实).

    条目生命周期 ``[entered_at, exited_at)`` 的终止端点是区间边界: 端点晚于当日时
    「截止当日仍在池」为当日可知事实, 但端点**日期字段本身是未来留痕** —— 登记它
    会让 ``assert_no_lookahead`` 的「不得引用未来留痕」必抛 (审计 F-01, 2026-09-12:
    本模块自产序列在自产断言下必抛, 收益桥 ``bridge_lt_returns`` 因此整链不可用)。
    故端点可见 (``exited_day <= day``, 仅矛盾登记路径可达) 才写 ``exited_at``;
    否则写 ``still_alive_as_of`` 表达同一 as-of 事实。
    """
    out: dict[str, Any] = {
        "source": "lt_pool_entries",
        "layer": entry.get("layer"),
        "entered_at": entry.get("entered_at"),
    }
    exited_day = entry.get("exited_day")
    if exited_day is not None and exited_day <= day:
        out["exited_at"] = entry.get("exited_at") or None
    else:
        out["still_alive_as_of"] = day.isoformat()
    return out


def _member_state(
    refs: list[dict[str, Any]], entry: dict[str, Any] | None, day: _dt.date
) -> tuple[bool, list[dict[str, Any]], dict[str, Any] | None]:
    """(在池?, 成员依据 refs, 矛盾登记) —— 规则见模块 docstring 的 A/B/C 三条。"""
    adm_state, adm_ref = _admission_state(refs)
    entry_state, entry_ref = _entry_state(entry, day)
    conflict: dict[str, Any] | None = None
    if adm_state is not None and entry_state is not None and adm_state != entry_state:
        conflict = {
            "admission": _admission_evidence(adm_ref or {}, with_reason=True),
            "entry": _entry_evidence(entry or {}, day),
        }
    in_pool = (
        (adm_state is not False)
        and (entry_state is not False)
        and (adm_state is True or entry_state is True)
    )
    if not in_pool:
        return False, [], conflict
    refs_out: list[dict[str, Any]] = []
    if adm_state is True and adm_ref is not None:
        refs_out.append(_admission_evidence(adm_ref))
    if entry_state is True and entry_ref is not None:
        refs_out.append(_entry_evidence(entry_ref, day))
    return True, refs_out, None


def _build_day(
    day: _dt.date,
    refs_by_code: dict[str, list[dict[str, Any]]],
    entries_by_code: dict[str, list[dict[str, Any]]],
    universe: dict[str, dict[str, Any]],
    snapshot: dict[str, Any],
) -> dict[str, Any]:
    """单层单日 payload: 成员 + 依据 + 不可投/可投未知标注 + 成交风险标注 + 矛盾."""
    members: list[str] = []
    evidence: dict[str, list[dict[str, Any]]] = {}
    non_investable: list[dict[str, Any]] = []
    unknown: list[dict[str, Any]] = []
    fill_risk: dict[str, dict[str, Any]] = {}
    conflicts: list[dict[str, Any]] = []
    seen_entries = 0
    adm_rows_visible = 0
    adm_codes_visible = 0
    adm_unknown_write_time_rows = 0
    same_day_revisions = 0
    decisions: dict[str, int] = {}
    day_text = day.isoformat()
    for code in sorted(set(refs_by_code) | set(entries_by_code)):
        entry = _segment_for_day(entries_by_code.get(code), day)
        if (
            entry is not None
            and entry.get("entered_day") is not None
            and entry["entered_day"] <= day
        ):
            seen_entries += 1
        visible = []
        for ref in refs_by_code.get(code, []):
            visible_day = ref["visible_day"]
            if visible_day is None:
                if ref["biz_date"] <= day_text:
                    adm_unknown_write_time_rows += 1
            elif visible_day <= day:
                visible.append(ref)
        if visible:
            adm_codes_visible += 1
            adm_rows_visible += len(visible)
            if len({ref["biz_date"] for ref in visible}) < len(visible):
                # 同日多写 (批可重跑): 最后一条为准, 修订数在此披露, 不静默
                same_day_revisions += 1
            for ref in visible:
                key = ref["decision"] or "(空)"
                decisions[key] = decisions.get(key, 0) + 1
        in_pool, member_refs, conflict = _member_state(visible, entry, day)
        if conflict is not None:
            conflicts.append({"code": code, **conflict})
        if not in_pool:
            continue
        members.append(code)
        evidence[code] = member_refs
        row = universe.get(code)
        if row is None:
            unknown.append(
                {
                    "code": code,
                    "reason": "当日可投域快照无该标的"
                    if snapshot.get("available")
                    else "当日无可投域快照",
                }
            )
            continue
        if not row["in_investable"]:
            non_investable.append(
                {
                    "code": code,
                    "excluded_reasons": row["excluded_reasons"],
                    "suspension_days": row["suspension_days"],
                    "adv_20d": row["adv_20d"],
                }
            )
        if row["suspension_days"] > 0:
            fill_risk[code] = {
                "suspension_days": row["suspension_days"],
                "adv_20d": row["adv_20d"],
            }
    investable_n = len(members) - len(non_investable) - len(unknown)
    return {
        "members": members,
        "evidence": evidence,
        "non_investable": non_investable,
        "investability_unknown": unknown,
        "fill_risk": fill_risk,
        "conflicts": conflicts,
        "trace": {
            "admission_rows": adm_rows_visible,
            "admission_codes": adm_codes_visible,
            "admission_unknown_write_time_rows": adm_unknown_write_time_rows,
            "admission_decisions": dict(sorted(decisions.items())),
            "same_day_revisions": same_day_revisions,
            "entry_rows": seen_entries,
        },
        "snapshot": snapshot,
        "coverage": {
            "in_pool_n": len(members),
            "investable_n": investable_n,
            "non_investable_n": len(non_investable),
            "investability_unknown_n": len(unknown),
            "conflicts_n": len(conflicts),
        },
    }


def _snapshot_block(
    day: _dt.date,
    compact: dict[str, dict[str, Any]] | None,
    *,
    snapshot_at: str = "",
) -> dict[str, Any]:
    """当日可投域快照引用块 (PIT 可见性作为**披露事实**, 不静默当可投)。

    口径: ``universe_snapshots`` 按 ``biz_date`` 标注当日生效可投域 (生产写入时刻
    为**上一交易日 16:10**, 故 ``snapshot_at`` 通常早于 ``biz_date``) —— 可投域
    按 ``biz_date`` 口径使用 (与主链 ``run_lt_scan`` 同口径, 不做同语义双实现);
    ``snapshot_at`` 晚于当日的行 (回填/补写) 记 ``pit_visible=False`` 并保留分类诊断，
    收益与撮合组合均跳过。
    """
    if not compact:
        return {
            "available": False,
            "biz_date": day.isoformat(),
            "reason": "当日无可投域快照 (universe_snapshots 缺日)",
        }
    stamp_day = _ts_date(snapshot_at)
    pit_visible = stamp_day is None or stamp_day <= day
    block: dict[str, Any] = {
        "available": True,
        "biz_date": day.isoformat(),
        "rows_n": len(compact),
        "investable_n": sum(1 for row in compact.values() if row["in_investable"]),
        "pit_visible": pit_visible,
    }
    if snapshot_at:
        block["snapshot_at"] = snapshot_at
    if not pit_visible:
        block["reason"] = (
            f"快照写入时刻 {snapshot_at} 晚于当日 {day.isoformat()} (回填/补写): "
            "按 biz_date 保留分类诊断，严格 PIT 投资名单跳过该快照"
        )
    return block


def _witness_days(
    st: Any, start: _dt.date, end: _dt.date
) -> tuple[set[_dt.date], dict[_dt.date, tuple[dict[str, dict[str, Any]], str]], bool]:
    """业务日见证 = 有可投域快照的自然日 (``universe_snapshots`` 只按业务日写入)。

    返回 (见证日集合, 顺带取到的 {day: (紧凑可投域, snapshot_at)}, 是否截断)。
    优先走 ``universe_snapshot_exists`` 存在性探针 (只探存在性, 不取行, 控内存);
    无该方法的 store 退回读行 (拿到即存紧凑口径, 主循环不再二次取数)。
    """
    days: set[_dt.date] = set()
    preloaded: dict[_dt.date, tuple[dict[str, dict[str, Any]], str]] = {}
    probe = getattr(st, "universe_snapshot_exists", None)
    truncated = False
    scanned = 0
    cur = start
    while cur <= end:
        scanned += 1
        if scanned > _MAX_SCAN_DAYS:
            truncated = True
            logger.warning("可投域探针扫描达上限 %d 日, 区间尾部截断 (%s)", _MAX_SCAN_DAYS, cur)
            break
        try:
            if callable(probe):
                if probe(cur):
                    days.add(cur)
            else:
                rows = st.universe_rows(cur)
                if rows:
                    days.add(cur)
                    preloaded[cur] = (_compact_universe(rows), _snapshot_at(rows))
        except Exception as exc:
            # 非静默吞异常(棘轮 code_debt_silent_swallow): 探针失败按「该日未知」处理
            logger.debug("可投域探针异常 (按未知跳过) %s: %r", cur, exc)
        cur += _dt.timedelta(days=1)
    return days, preloaded, truncated


def _is_biz_day(day: _dt.date) -> bool:
    """业务日判定 (交易日历权威 ``market.trading_session.is_trading_day``).

    留痕可能落在非交易日 (人工在周末跑 ``lt cli exit``): 这类日期不进**日网格**
    (序列自称业务日序列), 但其 ``entered_at``/``exited_at`` 边界仍参与成员判定
    —— 事件不丢, 只是不冒充交易日。日历不可用 → 不阻断 (fail-open, 与主链
    ``theme_intensity`` 同口径), 保持「有留痕即业务日」。
    """
    try:
        from my_trader_pkg.market.trading_session import is_trading_day

        return bool(is_trading_day(_dt.datetime(day.year, day.month, day.day, 12, 0, tzinfo=CN_TZ)))
    except Exception as exc:
        # 非静默吞异常(棘轮 code_debt_silent_swallow): 日历异常按业务日照收但留痕
        logger.debug("交易日历不可用 (按业务日照收) %s: %r", day, exc)
        return True


def rebuild_lt_pit(
    cfg: Any,
    start: _dt.date | str,
    end: _dt.date | str,
    *,
    store: Any = None,
) -> dict[str, Any]:
    """按业务日重建 lt 三层 PIT 成员序列并落盘 (幂等: 同日重跑载荷哈希一致)。

    - 序列业务日 = 请求区间内观测到留痕/可投域快照的日期 (不按自然日历填充);
    - 成员只用当日及之前已留痕的证据 (见模块 docstring A/B/C 规则);
    - 不可投/可投未知成员**标注不剔除**; 矛盾留痕显式登记 ``conflicts``;
    - ``store`` 缺省自开 ``cfg.db_path`` (IntelStore), 传入则不关 (调用方持有)。
    """
    day_start = _biz_date(start)
    day_end = _biz_date(end)
    if day_start is None or day_end is None:
        raise PitSeriesError(f"start/end 非法业务日: {start!r} / {end!r}")
    if day_end < day_start:
        raise PitSeriesError(f"end ({day_end}) 早于 start ({day_start})")

    own_store = store is None
    st = store
    if own_store:
        from my_trader_pkg.intel.store import IntelStore

        st = IntelStore(cfg.db_path)
    try:
        admission = _load_admission(st, day_start, day_end)
        entries = _load_entries(st, day_start, day_end)
        witness, preloaded, truncated = _witness_days(st, day_start, day_end)

        base_days: set[_dt.date] = set(witness)
        for codes in admission.values():
            for refs in codes.values():
                for ref in refs:
                    ref_day = ref["visible_day"]
                    if ref_day is not None and day_start <= ref_day <= day_end:
                        base_days.add(ref_day)
        for layer_codes in entries.values():
            for segments in layer_codes.values():
                for entry in segments:
                    for key in ("entered_day", "exited_day"):
                        endpoint = entry.get(key)
                        if endpoint is not None and day_start <= endpoint <= day_end:
                            base_days.add(endpoint)
        off_grid = [d for d in sorted(base_days) if not _is_biz_day(d)]
        off_grid_set = set(off_grid)
        biz_days = [d for d in sorted(base_days) if d not in off_grid_set]

        layers_payload: dict[str, dict[str, Any]] = {layer: {} for layer in LAYERS}
        snapshot_days = 0
        snapshot_missing_n = 0
        for day in biz_days:
            cached = preloaded.get(day)
            if cached is not None:
                universe, stamp = cached
            elif day in witness:
                rows = st.universe_rows(day)
                universe, stamp = _compact_universe(rows), _snapshot_at(rows)
                if not universe:
                    universe, stamp = {}, ""
            else:
                universe, stamp = {}, ""
            block = _snapshot_block(day, universe, snapshot_at=stamp)
            if block["available"]:
                snapshot_days += 1
            else:
                snapshot_missing_n += 1
            for layer in LAYERS:
                layers_payload[layer][day.isoformat()] = _build_day(
                    day,
                    admission[layer],
                    entries[layer],
                    universe,
                    block,
                )
        payload: dict[str, Any] = {
            "schema": SCHEMA,
            "lane": LANE,
            "start": day_start.isoformat(),
            "end": day_end.isoformat(),
            "biz_dates": [d.isoformat() for d in biz_days],
            "layers": layers_payload,
            "stats": _series_stats(
                biz_days,
                layers_payload,
                snapshot_days,
                snapshot_missing_n,
                day_start,
                off_grid,
            ),
            "meta": {
                "module": "my_trader_pkg.intel.lt.pit_series",
                "layers": list(LAYERS),
                "entry_layer_map": dict(_ENTRY_LAYER),
                "visibility_rule": (
                    "成员 = 当日(d)及之前已可见留痕: "
                    "A 台账(pool_admission_log 中业务日和实际写入日均不晚于 d 的最后决策) / "
                    "B 条目(lt_pool_entries entered_at<=d<exited_at); 任一为真且无假 → 在池; "
                    "单真单假 → 保守判不在池并登记 conflicts; 双未知 → 不在池"
                ),
                "investability_source": "universe_snapshots.in_investable (当日生效快照)",
                "return_basis": dict(_RETURN_BASIS),
                "llm_enabled": False,
                "source_limits": [
                    "lt_pool_entries 主表每 (code, layer) 只存当前段; 再入池前的旧段自 LM-08 起追加进 "
                    "lt_pool_entry_segments 并入 B 通道, 但该表上线前已被覆盖的旧段不可恢复 → "
                    "历史成员仍以 append-only 的准入台账为主证据",
                    "准入台账同日可多写 (批可重跑): 同日以**最后一条可见留痕决策**为准 (id 最大), "
                    "同日修订数在每日 trace.same_day_revisions 披露 — 生产库 2026-09-08/09 日均存在重跑",
                    "长线留痕自 2026-09-08 起: 无 2019 起真实样本, 请求长区间一律 insufficient_history",
                    "观测不到留痕的业务日不进序列 (缺日诚实空)",
                ],
            },
            "notes": [],
            "path": str(_series_path(cfg, day_start, day_end)),
        }
        if truncated:
            payload["notes"].append(
                f"可投域探针扫描达上限 {_MAX_SCAN_DAYS} 自然日, 区间尾部未扫描 (不伪造缺日)"
            )
        if off_grid:
            payload["notes"].append(
                f"{len(off_grid)} 个留痕日非交易日 (人工周末操作): 已排除出日网格, 其 "
                "entered_at/exited_at 边界仍参与成员判定 (事件不丢): "
                + ", ".join(d.isoformat() for d in off_grid[:5])
            )
        # 哈希只覆盖业务载荷 (排除 generated_at/payload_hash), 保证同日重跑一致
        payload["payload_hash"] = payload_hash(payload)
        payload["generated_at"] = _dt.datetime.now(tz=CN_TZ).isoformat(timespec="seconds")
        atomic_write_json(Path(payload["path"]), payload)
        return payload
    finally:
        if own_store and st is not None:
            st.close()


def _series_stats(
    biz_days: list[_dt.date],
    layers_payload: dict[str, dict[str, Any]],
    snapshot_days: int,
    snapshot_missing_n: int,
    requested_start: _dt.date,
    off_grid: list[_dt.date] | None = None,
) -> dict[str, Any]:
    """序列统计 + 诚实状态 (``history_status``: 样本不足不结论)。"""
    reasons: list[str] = []
    if not biz_days:
        reasons.append("区间内无任何 lt 留痕/可投域快照")
    else:
        if len(biz_days) < _MIN_HISTORY_DAYS:
            reasons.append(f"观测业务日 {len(biz_days)} < 门槛 {_MIN_HISTORY_DAYS}")
        if biz_days[0] > requested_start:
            reasons.append(
                f"留痕自 {biz_days[0].isoformat()} 起, 请求起点 {requested_start.isoformat()} "
                "之前无留痕 (不伪造历史)"
            )
    layer_stats: dict[str, dict[str, int]] = {}
    for layer, days in layers_payload.items():
        layer_stats[layer] = {
            "member_day_observations": sum(len(p["members"]) for p in days.values()),
            "days_non_empty": sum(1 for p in days.values() if p["members"]),
            "non_investable_observations": sum(len(p["non_investable"]) for p in days.values()),
            "investability_unknown_observations": sum(
                len(p["investability_unknown"]) for p in days.values()
            ),
            "conflicts": sum(len(p["conflicts"]) for p in days.values()),
        }
    return {
        "observed_biz_days": len(biz_days),
        "first_biz_date": biz_days[0].isoformat() if biz_days else "",
        "last_biz_date": biz_days[-1].isoformat() if biz_days else "",
        "snapshot_days": snapshot_days,
        "snapshot_missing_days": snapshot_missing_n,
        "non_trading_evidence_days": [d.isoformat() for d in (off_grid or [])],
        "min_history_days": _MIN_HISTORY_DAYS,
        "layers": layer_stats,
        "history_status": "ok" if not reasons else "insufficient_history",
        "insufficient_history_reasons": reasons,
        "return_basis": dict(_RETURN_BASIS),
    }


def lt_pit_day(
    series: dict[str, Any], biz_date: _dt.date | str, layer: Any
) -> dict[str, Any] | None:
    """单层单日 payload; 缺日/缺层返回 None (不推断, 不填充)."""
    key = _canon_layer(layer)
    day = _biz_date(biz_date)
    if day is None:
        raise PitSeriesError(f"biz_date 非法: {biz_date!r}")
    days = (series.get("layers") or {}).get(key) or {}
    return days.get(day.isoformat())


def lt_pit_members(series: dict[str, Any], biz_date: _dt.date | str, layer: Any) -> list[str]:
    """业务日在池成员 (PIT 全量, **含不可投**, 不静默剔除); 缺日诚实空."""
    payload = lt_pit_day(series, biz_date, layer)
    if payload is None:
        return []
    return list(payload.get("members") or [])


def lt_pit_non_investable(
    series: dict[str, Any], biz_date: _dt.date | str, layer: Any
) -> list[dict[str, Any]]:
    """在池但当日不可投的成员标注 (含 excluded_reasons, 不剔除只是标出)."""
    payload = lt_pit_day(series, biz_date, layer)
    if payload is None:
        return []
    return list(payload.get("non_investable") or [])


def lt_pit_investable_members(
    series: dict[str, Any], biz_date: _dt.date | str, layer: Any
) -> list[str]:
    """可投成员 (PIT 在池 ∧ 当日正面可投证据): 组合构造只认这一档.

    可投未知 (快照缺行/快照不可见) 同样不入选 —— 无正面证据不得当可投。
    """
    payload = lt_pit_day(series, biz_date, layer)
    if payload is None or (payload.get("snapshot") or {}).get("pit_visible") is False:
        return []
    blocked = {row.get("code") for row in payload.get("non_investable") or []}
    blocked |= {row.get("code") for row in payload.get("investability_unknown") or []}
    return [code for code in payload.get("members") or [] if code not in blocked]


_DATE_FIELDS = ("biz_date", "ts", "entered_at", "exited_at", "snapshot_at")


def _ref_dates(ref: dict[str, Any]) -> list[tuple[str, _dt.date]]:
    out: list[tuple[str, _dt.date]] = []
    for field in _DATE_FIELDS:
        if field not in ref:
            continue
        raw = ref.get(field)
        if not raw:
            continue
        parsed = _ts_date(raw)
        if parsed is not None:
            out.append((field, parsed))
    return out


def assert_no_lookahead(series: dict[str, Any]) -> None:
    """前视拦截: 任何业务日的成员不得引用 ``biz_date > 当日`` 的留痕 (违者抛)。

    同时拦截两类「伪 PIT」形态 (阻断式, 不降级):

    1. 成员证据引用了晚于当日的留痕 (日期字段: ``biz_date``/``ts``/``entered_at``/
       ``exited_at``/``snapshot_at`` 任一超界即抛);
    2. 成员**无任何来源留痕** (无法证明当日可见 —— 这正是「用当前状态反推历史」
       的形态, 与引用未来同样不可审计)。

    序列结构破损 (层/日非法) 同样抛 :class:`LookaheadError`。
    """
    layers = series.get("layers")
    if not isinstance(layers, dict):
        raise LookaheadError("序列结构破损: 缺 layers 段")
    for layer, days in layers.items():
        if not isinstance(days, dict):
            raise LookaheadError(f"序列结构破损: 层 {layer} 不是「日 → payload」映射")
        for day_text, payload in days.items():
            day = _biz_date(day_text)
            if day is None:
                raise LookaheadError(f"序列结构破损: 层 {layer} 出现非法业务日 {day_text!r}")
            if not isinstance(payload, dict):
                raise LookaheadError(f"序列结构破损: {layer}/{day_text} payload 不是 dict")
            evidence = payload.get("evidence")
            if not isinstance(evidence, dict):
                raise LookaheadError(f"{layer}/{day_text} 缺 evidence 段 (成员不可溯源)")
            for code in payload.get("members") or []:
                refs = evidence.get(code) or []
                if not refs:
                    raise LookaheadError(
                        f"前视违规: {layer}/{day_text} 成员 {code} 无来源留痕 "
                        "(PIT 要求成员可溯源到当日及之前已可见留痕)"
                    )
                for ref in refs:
                    for field, ref_day in _ref_dates(ref):
                        if ref_day > day:
                            raise LookaheadError(
                                f"前视违规: {layer}/{day_text} 成员 {code} 引用未来留痕 "
                                f"{field}={ref.get(field)!r} (>{day_text})"
                            )
            snapshot = payload.get("snapshot") or {}
            if snapshot.get("available"):
                snap_day = _biz_date(snapshot.get("biz_date"))
                if snap_day != day:
                    raise LookaheadError(
                        f"可投域引用错位: {layer}/{day_text} 快照 biz_date="
                        f"{snapshot.get('biz_date')!r}"
                    )
                if snapshot.get("pit_visible") and snapshot.get("snapshot_at"):
                    stamp_day = _ts_date(snapshot["snapshot_at"])
                    if stamp_day is not None and stamp_day > day:
                        raise LookaheadError(
                            f"可投域引用未来快照: {layer}/{day_text} snapshot_at="
                            f"{snapshot['snapshot_at']!r}"
                        )


__all__ = [
    "HORIZONS",
    "LANE",
    "LAYERS",
    "SCHEMA",
    "LookaheadError",
    "PitSeriesError",
    "assert_no_lookahead",
    "bridge_lt_returns",
    "lt_pit_day",
    "lt_pit_investable_members",
    "lt_pit_members",
    "lt_pit_non_investable",
    "payload_hash",
    "rebuild_lt_pit",
]
