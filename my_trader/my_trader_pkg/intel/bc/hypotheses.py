"""bc 入池假设登记表 (SPEC 20260912 §5.3 bc_hypotheses / §10.1 交易计划四要素)。

镜像 st_hypotheses 登记制：每标的入池必带 **四要素**（博弈什么 / 兑现节点 /
成功目标 / 失败止损），证伪条件 = 五闸机械映射（§6.6）。假设状态机
``open → validated/falsified/expired``；**核心逻辑消失**即触发逻辑闸（最高优先）。

纯函数 + store 写入分离：本模块产出「假设行/证伪判据」，落库走
``IntelStore.bc_hypothesis_*``（访问器收敛，批内不打裸 SQL）。
"""

from __future__ import annotations

import datetime as _dt
from collections.abc import Iterable
from typing import Any

import json

from my_trader_pkg.intel.bc import bars as bcbars
from my_trader_pkg.intel.bc import exits as bcexits
from my_trader_pkg.intel.bc.params import BcParams
from my_trader_pkg.market.trading_session import previous_trading_day

#: 假设状态受控枚举（§5.3）
STATUS_OPEN = "open"
STATUS_VALIDATED = "validated"
STATUS_FALSIFIED = "falsified"
STATUS_EXPIRED = "expired"
#: 同日重跑撤回 (BC-05): 上一轮登记、本轮不再产出的当日 open 假设
STATUS_RETRACTED = "retracted"

#: 撤回前置覆盖不足的受控保留原因 (BC-N05): 本轮无该码业务日可判读日线 → 旧结论保旧
RETAIN_REASON_INPUT_INCOMPLETE = "rerun_input_incomplete"

#: 机械证伪原因受控枚举
FALSIFY_LEADER_BROKEN = "leader_broken"
FALSIFY_NODE_EXPIRED = "node_expired"
FALSIFY_SYMBOL_LIMIT_DOWN = "symbol_limit_down"

#: 节点过期宽限（交易日计数由调用方给定；此处为自然日兜底口径）
_FALSIFY_NOTES = {
    FALSIFY_LEADER_BROKEN: "对标龙头断板（核心逻辑消失）",
    FALSIFY_NODE_EXPIRED: "兑现节点过期未兑现（时间止损）",
    FALSIFY_SYMBOL_LIMIT_DOWN: "标的跌停（承接结构破坏）",
}


def make_hypothesis_id(biz_date: _dt.date, code: str) -> str:
    """确定性假设 ID（同日同码幂等覆盖，重跑不产生重复行）。"""
    return f"bc-{biz_date.strftime('%Y%m%d')}-{code}"


def build_plan(
    p: BcParams,
    *,
    entry_price: float | None,
    play_type: str,
    driver: str,
    node: str,
) -> dict[str, Any]:
    """四要素计划（§10.1）：驱动 / 节点 / 成功目标 / 失败止损（全机械，不预测点位）。"""
    stop = None
    if entry_price is not None and entry_price > 0:
        stop = round(entry_price * (1.0 + p.hard_stop_pct / 100.0), 4)
    return {
        "driver": driver,
        "node": node,
        "play_type": play_type,
        "entry_ref": entry_price,
        "stop_ref": stop,
        "note": "目标与止损均为机械口径（-5% 硬止损 / 破 10 日线），禁点位预测（§3.2-4）",
    }


def build_hypothesis_row(
    p: BcParams,
    *,
    biz_date: _dt.date,
    code: str,
    name: str,
    play_type: str,
    driver: str,
    node: str,
    falsify: list[str],
    entry_price: float | None,
    leader_code: str = "",
) -> dict[str, Any]:
    """bc_hypotheses 行（调用方 → ``bc_hypothesis_upsert``）。

    ``leader_code`` = 对标龙头（同题材内连板最高者，机械可算）；空串 = 同题材无更高板
    标的（此时逻辑闸的「龙头断板」判据不适用，非接线缺口）。
    """
    return {
        "hypothesis_id": make_hypothesis_id(biz_date, code),
        "code": code,
        "biz_date": biz_date.isoformat(),
        "play_type": play_type,
        "driver": driver or f"{name} {play_type}",
        "node": node,
        "leader_code": leader_code,
        "falsify": list(falsify),
        "plan": build_plan(
            p, entry_price=entry_price, play_type=play_type, driver=driver, node=node
        ),
        "status": STATUS_OPEN,
    }


def default_falsify(play_type: str, leader_code: str | None) -> list[str]:
    """五闸机械映射的默认证伪条件（§6.6 逻辑闸；无人工语义输入，全部机械）。"""
    items = [
        f"浮亏达硬止损 {play_type or 'bc'}",
        "收盘破 10 日线",
        "T+1 开盘无溢价（隔日纪律了结）",
    ]
    if leader_code:
        items.append(f"对标龙头 {leader_code} 断板")
    return items


def _normalize_date(value: Any) -> _dt.date | None:
    """日期归一 helper：兼容 ``YYYY-MM-DD`` 与 ``YYYYMMDD``（ISO-8601 取日期段）。

    审计 2026-12-02 P3-21/P3-22：行情 bar 的 ``biz_date`` 与假设 ``node`` 存在双格式
    （生产路径 ISO、基率回放/登记侧可能为紧凑格式）。裸字符串比较会把同日判成异日
    （陈旧 bar 守卫误跳、节点过期永不触发），故所有日期比较/解析统一走本函数。
    """
    text = str(value or "").strip()
    if not text:
        return None
    head = text[:10]
    if len(head) == 10 and head[4] == "-" and head[7] == "-":
        candidate = head
    elif len(text) >= 8 and text[:8].isdigit():
        candidate = f"{text[:4]}-{text[4:6]}-{text[6:8]}"
    else:
        return None
    try:
        return _dt.date.fromisoformat(candidate)
    except ValueError:
        return None


def _date_key(value: Any) -> str:
    """日期比较键（``YYYYMMDD``）；无法解析 → 空串（与任何合法日期都不等）。"""
    parsed = _normalize_date(value)
    return parsed.strftime("%Y%m%d") if parsed is not None else ""


def _bar_on(bars: list[bcbars.Bar], iso: str) -> bcbars.Bar | None:
    """取业务日恰为 ``iso`` 的那根（``YYYY-MM-DD`` 与 ``YYYYMMDD`` 两种写法同视）。"""
    key = _date_key(iso)
    if not key:
        return None
    for bar in reversed(bars):
        if _date_key(bar.biz_date) == key:
            return bar
    return None


def evaluate_falsify(
    p: BcParams,
    *,
    hyp: dict[str, Any],
    biz_date: _dt.date,
    bars_by_code: dict[str, list[bcbars.Bar]],
    bars: list[bcbars.Bar] | None = None,
) -> tuple[str | None, dict[str, Any]]:
    """机械证伪判定（逻辑闸输入）：龙头断板 / 节点过期 / 标的跌停。

    读数缺失 → 该判据跳过（不误杀，与退出闸同纪律）。行情类判据只认**业务日当根**
    有效日线：末根早于业务日（停牌、断档、行情未到）属读数未知，旧日跌停不得当作
    当日证伪（BC-V2-03）；龙头断板另须前一交易日那根，跨缺口不拼接。节点过期只看
    日期，与行情能否读到无关。返回 ``(reason|None, detail)``。
    """
    detail: dict[str, Any] = {"skipped": []}
    code = str(hyp.get("code") or "")
    iso = biz_date.isoformat()
    own = bars if bars is not None else bars_by_code.get(code) or []
    if own:
        today = _bar_on(own, iso)
        if today is None or not today.valid:
            detail["skipped"].append("symbol_bar_not_current")
        elif today.is_limit_down:
            detail[FALSIFY_SYMBOL_LIMIT_DOWN] = today.biz_date
            return FALSIFY_SYMBOL_LIMIT_DOWN, detail
    node = str(hyp.get("node") or "")
    node_date = _parse_iso(node)
    if node_date is not None and biz_date > node_date:
        detail[FALSIFY_NODE_EXPIRED] = node
        return FALSIFY_NODE_EXPIRED, detail
    leader = str(hyp.get("leader_code") or "")
    if leader and leader != code:
        leader_bars = bars_by_code.get(leader) or []
        if not leader_bars:
            detail["skipped"].append("leader_bars_missing")
            return None, detail
        leader_today = _bar_on(leader_bars, iso)
        leader_prev = _bar_on(leader_bars, previous_trading_day(biz_date).isoformat())
        if leader_today is None or leader_prev is None or not leader_today.valid:
            detail["skipped"].append("leader_bars_not_current")
        elif not leader_today.is_limit_up and leader_prev.board_count >= 2:
            # 断板日 board_count 已归 0 (consecutive_boards 断链即清零) —— 判据须看
            # 前一交易日连板段: 昨日 ≥2 板、当日不再涨停 = 龙头断板 (2026-09-12 24h 审计:
            # 原「当日不涨停 且 当日 board_count ≥ 2」互斥, 龙头证伪恒不触发)
            detail[FALSIFY_LEADER_BROKEN] = leader
            return FALSIFY_LEADER_BROKEN, detail
    return None, detail


def _parse_iso(value: str) -> _dt.date | None:
    """节点日期解析（兼容 ``YYYY-MM-DD`` 与 ``YYYYMMDD``；非法 → None）。"""
    return _normalize_date(value)


def register(store: Any, rows: list[dict[str, Any]]) -> int:
    """批量登记（幂等：hypothesis_id 主键覆盖；状态保留由 store 侧口径决定）。"""
    n = 0
    for row in rows:
        # C-06（按 R 建议裁决，已由用户采纳）：本轮重新准入的同日行若旧状态是 retracted
        # （上一轮同日重跑被撤回），显式复活为 open，否则 store 保留旧状态会让「准入→拒→准入」
        # 的假设永远停在 retracted；falsified / expired 是终态，不复活。
        existing = store.bc_hypothesis_get(row["hypothesis_id"])
        revive = (
            existing is not None
            and str(existing.get("status")) == STATUS_RETRACTED
            and str(existing.get("biz_date")) == str(row["biz_date"])
        )
        store.bc_hypothesis_upsert(
            row["hypothesis_id"],
            row["code"],
            biz_date=row["biz_date"],
            play_type=row["play_type"],
            driver=row["driver"],
            node=row["node"],
            falsify=row["falsify"],
            plan=row["plan"],
            # 对标龙头必须落库：`evaluate_falsify` 的「龙头断板」判据读本字段，
            # 漏传即该判据恒不触发（2026-09-13 深检：原实现恒空串 + default_falsify
            # 硬编码 None，属「恒 None 接线缺口」同型第 4 处）
            leader_code=str(row.get("leader_code") or ""),
            status=STATUS_OPEN if revive else None,
        )
        n += 1
    return n


def apply_falsify(
    store: Any,
    *,
    p: BcParams,
    biz_date: _dt.date,
    bars_by_code: dict[str, list[bcbars.Bar]],
) -> dict[str, Any]:
    """对在册 open 假设做机械证伪扫描 → 流转状态（§6.6 逻辑闸最高优先）。

    open 存量受证伪链约束（登记 T → node T+1 → T+2 证伪），必须**全量扫描**；
    带扫描上限会按 biz_date DESC 截断，最旧 open 假设永久逃逸证伪
    （2026-09-13 24h 审计 RE-3 实测: 单日留痕 86 行, 第 3 日起存量 >200）。

    当日新登记的假设不进逻辑闸（T+0 不证伪，与 ``_scan_exit_gates`` 同纪律）：否则
    zt 池与日线涨停标志口径不一致时，本批刚入池的标的会被当批证伪，日文件记 admitted
    而假设表已死，盘前清单丢四要素（G-07）。跳过数计入 ``skipped_same_day_n``。
    """
    hits: list[dict[str, Any]] = []
    skipped_same_day = 0
    iso_today = biz_date.isoformat()
    for hyp in store.bc_hypotheses_list(status=STATUS_OPEN):
        if _date_key(hyp.get("biz_date")) == _date_key(iso_today):
            skipped_same_day += 1
            continue
        reason, detail = evaluate_falsify(p, hyp=hyp, biz_date=biz_date, bars_by_code=bars_by_code)
        if reason is None:
            continue
        store.bc_hypothesis_set_status(str(hyp["hypothesis_id"]), STATUS_FALSIFIED)
        hits.append(
            {
                "hypothesis_id": hyp["hypothesis_id"],
                "code": hyp["code"],
                "reason": reason,
                "note": _FALSIFY_NOTES.get(reason, reason),
                "detail": detail,
            }
        )
    return {"falsified_n": len(hits), "hits": hits, "skipped_same_day_n": skipped_same_day}


# ── 五闸价格类扫描 (2026-09-13 纯搬迁自 bc/pools.py; 退出域与假设状态机同属一个闭环) ──


def _scan_exit_gates(
    store: Any,
    *,
    p: BcParams,
    biz_date: _dt.date,
    bars_by_code: dict[str, list[bcbars.Bar]],
    float_mv: dict[str, float],
    top_table: dict[str, Any],
    overload_index: float | None,
    prev_bd: _dt.date,
) -> list[tuple[str, str, str, str, str, str]]:
    """五闸价格类扫描（作顶/隔日/破位）→ pool_admission_log 行（decision='exited'）。

    只扫在册 ``open`` 假设（逻辑闸已由 ``apply_falsify`` 先行处置）；某闸读数缺失
    即跳过该闸（不误杀）。
    """
    rows: list[tuple[str, str, str, str, str, str]] = []
    iso_today = biz_date.isoformat()
    # 接不住阈值随作顶校准表下发（同文件、同 PIT 闸）；缺失 → evaluate_exits 跳过并留痕
    overload_threshold = bcexits.overload_threshold_from_table(top_table, biz_date)
    # 全量扫描 open（与 apply_falsify 同纪律）: 带上限会截断最旧假设, 使其永久
    # 逃逸退出闸扫描（2026-09-13 24h 审计 RE-3 同款截断）。
    for hyp in store.bc_hypotheses_list(status=STATUS_OPEN):
        # 当日新建的假设不进退出域（T+0 不入）：否则「入池当日收盘破 10 日线」会让
        # 低吸/断板族当天即 expired，日文件声称 admitted 而假设表已死、盘前清单四要素全丢
        # （2026-09-13 深检：三方口径打架）
        if _date_key(hyp.get("biz_date")) == _date_key(iso_today):
            continue
        code = str(hyp["code"])
        bars = bars_by_code.get(code) or []
        if not bars:
            continue
        # 陈旧 bar 守卫：末根不是目标交易日 → 价格类判据不可判（不误杀）。
        # 业务日双格式（ISO/YYYYMMDD）统一归一后比较（审计 2026-12-02 P3-21）。
        if _date_key(bars[-1].biz_date) != _date_key(iso_today):
            continue
        plan = hyp.get("plan_json") or {}
        entry_price = plan.get("entry_ref")
        bucket = p.bucket_of(float(float_mv.get(code) or float("nan")))
        cell = top_table.get(bucket) or {}
        top_value = None
        if isinstance(cell.get("turnover"), (int, float)) and float_mv.get(code):
            top_value = float(cell["turnover"]) * float(float_mv[code])
        next_day_check = None
        hyp_day = str(hyp.get("biz_date") or "")
        if (
            _date_key(hyp_day) == _date_key(prev_bd.isoformat())
            and _date_key(bars[-1].biz_date) == _date_key(iso_today)
            and bars[-1].valid
        ):
            next_day_check = (bars[-1].open, _close_on(bars, hyp_day))
        reason, detail = bcexits.evaluate_exits(
            p,
            entry_price=entry_price if isinstance(entry_price, (int, float)) else None,
            bars=bars,
            hyp_falsified=False,
            top_turnover_value=top_value,
            overload_index=overload_index,
            overload_threshold=overload_threshold,
            next_day_check=next_day_check,
        )
        if reason is None:
            continue
        # 价格类闸 = 交易按规则了结（expired）；逻辑闸 = 逻辑消失（falsified，见 apply_falsify）
        store.bc_hypothesis_set_status(str(hyp["hypothesis_id"]), STATUS_EXPIRED)
        rows.append(
            (
                biz_date.isoformat(),
                "bc_scan",
                code,
                "exited",
                reason,
                json.dumps(detail, ensure_ascii=False, allow_nan=False),
            )
        )
    return rows


def _prior_admitted_codes(store: Any, biz_date: _dt.date) -> set[str]:
    """本业务日 ``bc_scan`` 层已落库的旧 admitted 码（真库 ``admission_rows`` / 测试桩 ``admissions``）。

    只影响「因缺本轮覆盖而保旧」清单的完整度，不参与保旧判定：无覆盖证明的码无论是否
    旧准入都不会进入撤回集。访问器缺失/形状不符时返回空集（不伪造清单）。
    """
    reader = getattr(store, "admission_rows", None)
    if callable(reader):
        rows = reader(biz_date, "bc_scan") or []
        return {str(r["code"]) for r in rows if str(r.get("decision") or "") == "admitted"}
    legacy = getattr(store, "admissions", None)
    if isinstance(legacy, list):
        iso = biz_date.isoformat()
        return {
            str(row[2])
            for row in legacy
            if isinstance(row, tuple)
            and len(row) >= 4
            and row[0] == iso
            and row[1] == "bc_scan"
            and row[3] == "admitted"
        }
    return set()


def retract_rerun_leftovers(
    store: Any,
    *,
    biz_date: _dt.date,
    admission: list[tuple[str, str, str, str, str, str]],
    hyp_rows: list[dict[str, Any]],
    scan_id: str,
    investable: Iterable[str],
    covered_codes: Iterable[str],
) -> dict[str, Any]:
    """bc_scan 同日重跑成功后撤回上一轮残留 (BC-05; BC-N05 收口).

    撤回只在**本轮有完整覆盖证明**的码上执行：``covered_codes`` = 本轮拿到业务日可判读
    日线的码，``investable`` = 本轮可投域。``investable − covered_codes``（缺 bars / 末根
    无效 / 停牌旧根）的旧 admitted 行与 open 假设一律**保旧**并留痕
    （``retain_reason=rerun_input_incomplete``），**禁止把少数据与明确未准入等同**
    （数据源失败 ≠ 空结论，见 ``pool_write_retract_guard``）；完整覆盖下本轮不再准入的码
    仍按本轮结论撤回（有效空结论可撤）。其他引擎/业务日不动；首跑（当日无旧行）空操作。
    留痕含撤回时间、上一轮 scan_id（库内当日 bc_env，须在本轮环境行写入前调用）与原因。
    """
    prev_env = store.bc_env_by_date(biz_date)
    trace = {
        "retracted_at": _dt.datetime.now(tz=_dt.UTC).isoformat(),
        "orig_scan_id": str(((prev_env or {}).get("payload") or {}).get("scan_id") or ""),
        "scan_id": scan_id,
    }
    universe = {str(code) for code in investable}
    covered = {str(code) for code in covered_codes}
    uncovered = universe - covered
    retry_admitted = {str(row[2]) for row in admission if row[3] == "admitted"}
    # 保旧集 = 本轮 admitted ∪ 无覆盖证明的可投域码：后者本轮无从判读，不得当作未准入。
    keep_codes = retry_admitted | uncovered
    retained = sorted((_prior_admitted_codes(store, biz_date) & uncovered) - retry_admitted)
    codes = store.retract_rerun_admissions(
        biz_date,
        "bc_scan",
        keep_codes,
        reason="rerun_not_reproduced",
        trace=trace,
    )
    keep_ids = {str(r["hypothesis_id"]) for r in hyp_rows}
    keep_ids |= {
        str(hyp["hypothesis_id"])
        for hyp in store.bc_hypotheses_list(status=STATUS_OPEN)
        if str(hyp.get("biz_date") or "") == biz_date.isoformat()
        and str(hyp.get("code") or "") in uncovered
    }
    hyps = store.bc_hypotheses_retract(biz_date, keep_ids)
    return {
        "admissions": codes,
        "hypotheses": hyps,
        "retained_uncovered_codes": retained,
        "retain_reason": RETAIN_REASON_INPUT_INCOMPLETE if retained else "",
        **trace,
    }


def falsify_exit_rows(
    biz_date: _dt.date, report: dict[str, Any]
) -> list[tuple[str, str, str, str, str, str]]:
    """逻辑闸证伪命中 → ``pool_admission_log`` exited 留痕行 (自 bc/pools.py 搬迁)。"""
    return [
        (
            biz_date.isoformat(),
            "bc_scan",
            str(h["code"]),
            "exited",
            str(h["reason"]),
            json.dumps(h["detail"], ensure_ascii=False, allow_nan=False),
        )
        for h in report["hits"]
    ]


def _close_on(bars: list[bcbars.Bar], iso: str) -> float | None:
    """取业务日恰为 ``iso`` 的收盘（``YYYY-MM-DD`` 与 ``YYYYMMDD`` 两种写法同视）。"""
    bar = _bar_on(bars, iso)
    return bar.close if bar is not None and bar.valid else None


__all__ = [
    "FALSIFY_LEADER_BROKEN",
    "FALSIFY_NODE_EXPIRED",
    "FALSIFY_SYMBOL_LIMIT_DOWN",
    "STATUS_EXPIRED",
    "STATUS_FALSIFIED",
    "STATUS_OPEN",
    "STATUS_RETRACTED",
    "STATUS_VALIDATED",
    "apply_falsify",
    "build_hypothesis_row",
    "build_plan",
    "default_falsify",
    "evaluate_falsify",
    "falsify_exit_rows",
    "make_hypothesis_id",
    "register",
    "retract_rerun_leftovers",
]
