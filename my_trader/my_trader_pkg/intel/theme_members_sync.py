"""概念成分 → 题材成员名册日更（#11085 设计性缺口，2026-11-23）.

背景
====
题材库 ``theme_members`` 的唯一仓内常规写入点 ``obs_pool.add_theme`` 只在
DSH-goal 新建观察池条目时触发；``sector_sync`` 每交易日把 QMT 概念板块成分写进
``concept_members`` 后，没有任何批把它派生成 ``theme_members``。生产实测
（2026-11-23 只读体检）：成员最后 ``updated_at`` = 2026-09-14，``added_at`` 只有
2026-08-24（种子）与 2026-09-08（P6 一次性补员）两批；而最新概念快照已到
2026-11-20（93 板 / 17,535 行），两者之间约 3,277 个（题材, 股票）对缺口。
本模块即该缺口的**确定性派生批**，不是另造第二套题材权威：成员仍落
``theme_members``，受益分级仍归该表人工/种子行。

口径
====
1. **来源单一**：只读 ``concept_members`` 的 ``provider='xtdata_sector'`` 且
   ``biz_date == 目标业务日`` 的快照；不接受「最新可用」旧快照，防止把昨日成分
   打上今日戳（PIT 污染）。快照缺失只跳过并显式留痕，不静默停更。
2. **挂接单一**：概念名 → 题材只经 ``theme_aliases``（与 ``sector_sync`` 选择面、
   ``attribution`` 挂接同源），不按名称相似度二次推断。
3. **受益分级不抬升**（2026-09-15 裁决 D-1=A）：派生行恒
   ``relevance='沾边'`` / ``verified=0`` / ``weight=0``，``segment='概念补员'``
   （与 2026-09-08 遗留补员行同族）。已有 active 行一律不覆盖 —— 人工/种子的
   核心/主要分级、主营占比、证据链保持权威。同日可投域快照有该码时一并带
   ``name`` / ``liquidity``：避免新行空名称，也避免批尾 enrich 在同一秒批量补
   3k+ 行触发单秒重写检测器。
4. **去重 + 双形态归一**：同一 (题材, 股票) 由多个概念命中时合并为一行，evidence
   记录全部 board；``chain_map.norm_code`` 归一为 6 位裸码后再比较/落库。若目标
   键已有带后缀 active 行，视为已存在并跳过（不制造 TH2-E-01 双形态）。
5. **对账只动自己**：仅当某题材**当日仍有概念映射**时，才软退役
   ``segment='概念补员'`` 且 ``relevance='沾边'`` 的 active 行；无当前映射的题材
   （别名失效/板块改名）整题跳过并列入 ``unmapped_auto_themes``，绝不把
   「本轮没扫到」当成「成员应删除」。人工/种子行、已升级档位的行不参与退役。
   **部分板块失败时禁退**：``sector_sync`` 失败率 <50% 仍会写快照，失败板成员
   「自然缺席」不等于「成分移除」；故只有当日 ``source_health`` 的
   ``xtdata_sector/market_data_sync`` 行 ``ok=1`` 且 note 明示「失败 0」才允许
   退役，否则只新增/复活并在 ``retire_gate`` / ``retire_suppressed`` 留痕。
   **单题材闸**：一个题材自动成员一次退役 >80% 且存量 >=20 行，优先按
   「概念别名/板块改名」处理，整题禁退并记 ``theme_retire_suppressed``。
6. **失败可见**：非交易日 → ``skipped='non_trading_day'``（正常跳过）；当日无快照
   → ``ok=False, skipped='snapshot_missing'``；单次退役超过 50% 存量 → 只报不写
   （``skipped='retire_guard'``），防坏快照一次清空名册。
7. **幂等**：同日重跑新增/复活/退役均为 0；写入逐行走公开写入口
   （``upsert_member`` / 复活/退役守卫），名册自身不伪造单秒批量时间戳
   （批尾 liquidity 回填的时戳回溯错峰见 ``theme_liquidity``）。

调度
====
``run_batch --batch intensity`` 前置阶段（17:50，晚于 ``market_data_sync`` 15:40
主批 / 16:05 重试批）：先刷新名册，再算当日强度并落 chain_map 切片，当日切片即
包含刷新后的成员结构。历史 ``--date`` 与 ``--backfill`` 不执行（研究回补不得用
当前快照改写历史名册）。CLI 手动补跑/预演：

    python -m my_trader_pkg.intel.theme_members_sync --date YYYYMMDD --dry-run
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import sys
import time
from dataclasses import dataclass, replace
from datetime import date
from typing import Any

from my_trader_pkg.intel.store_support import (
    THEME_MEMBER_DERIVED_RELEVANCE,
    THEME_MEMBER_DERIVED_SEGMENT,
)

logger = logging.getLogger("intel.theme_members_sync")

_PROVIDER = "xtdata_sector"
_ACTOR = "theme_members_sync"
# 单次退役占存量 active 成员的比例上限：坏快照一次清空名册时只报不写。
_MAX_RETIRE_RATIO = 0.5
# 单题材退役闸：一个题材的自动成员若一次退役 >80% 且存量 >=20 行，通常是
# 该题材的某个概念别名/板块改名（而非个股真实调出），只报不写以免整板误删。
_THEME_RETIRE_RATIO = 0.8
_THEME_RETIRE_MIN_ROWS = 20
# 只有正式库/休眠库参与派生；observed/candidate 是 DSH-goal 草案，archived 是终态。
_DERIVABLE_STATUSES = frozenset({"active", "dormant"})


@dataclass(frozen=True)
class DerivedMember:
    """一条待新增/复活的派生成员（boards 为命中该股的概念名并集）。"""

    theme_id: str
    code: str
    boards: tuple[str, ...]
    name: str = ""
    liquidity: float | None = None


@dataclass(frozen=True)
class MemberSyncPlan:
    """纯读计划；apply=False 时即为 dry-run 的完整结果。"""

    biz_date: str
    provider: str
    snapshot_rows: int
    mapped_concepts: int
    desired_pairs: int
    keeps: int
    inserts: tuple[DerivedMember, ...]
    revives: tuple[DerivedMember, ...]
    retires: tuple[tuple[str, str], ...]
    conflicts: tuple[tuple[str, str], ...]
    unmapped_auto_themes: tuple[str, ...]
    active_members_before: int
    theme_retire_suppressed: tuple[tuple[str, int], ...] = ()

    @property
    def retire_ratio(self) -> float:
        if self.active_members_before <= 0:
            return 0.0
        return len(self.retires) / self.active_members_before

    def summary(self) -> dict[str, Any]:
        return {
            "biz_date": self.biz_date,
            "provider": self.provider,
            "snapshot_rows": self.snapshot_rows,
            "mapped_concepts": self.mapped_concepts,
            "desired_pairs": self.desired_pairs,
            "kept": self.keeps,
            "inserted": len(self.inserts),
            "revived": len(self.revives),
            "retired": len(self.retires),
            "skipped_writes": 0,
            "conflicts": len(self.conflicts),
            "unmapped_auto_themes": list(self.unmapped_auto_themes),
            "retire_ratio": round(self.retire_ratio, 4),
            "theme_retire_suppressed": sum(n for _, n in self.theme_retire_suppressed),
            "theme_retire_suppressed_themes": [t for t, _ in self.theme_retire_suppressed],
        }


def _empty_stats(biz_date: str, provider: str = _PROVIDER) -> dict[str, Any]:
    """稳定的心跳/CLI 字段面：跳过与失败也返回同一组键，消费方无需猜。"""
    return {
        "ok": True,
        "skipped": "",
        "reason": "",
        "dry_run": False,
        "biz_date": biz_date,
        "provider": provider,
        "snapshot_rows": 0,
        "mapped_concepts": 0,
        "desired_pairs": 0,
        "kept": 0,
        "inserted": 0,
        "revived": 0,
        "retired": 0,
        "skipped_writes": 0,
        "conflicts": 0,
        "unmapped_auto_themes": [],
        "retire_ratio": 0.0,
        "retire_gate": "",
        "retire_suppressed": 0,
        "theme_retire_suppressed": 0,
        "theme_retire_suppressed_themes": [],
        "elapsed_s": 0.0,
    }


def _sector_health_verdict(st: Any, biz_date: str, provider: str) -> tuple[bool, str]:
    """当日 ``sector_sync`` 健康度是否允许**退役**（不是允许新增）.

    部分板块失败时 ``sector_sync`` 仍会写快照（失败率 <50%），失败板的成员在
    当日快照里"自然缺席"——若直接据此退役，会把「抓取失败」误判成「成分被移除」。
    故只有健康行 ``ok=1`` 且 note 明示「失败 0」时才允许退役；健康行缺失/部分
    失败/整体失败一律保守禁退（新增与复活仍安全，不受此闸影响）。返回
    ``(allowed, reason)``。
    """
    rows = st.source_health_for(biz_date)
    matches = [
        r
        for r in rows
        if str(r.get("source_id") or "") == provider
        and str(r.get("run_kind") or "") == "market_data_sync"
    ]
    if not matches:
        return False, "sector_health_missing"
    row = matches[0]
    if int(row.get("ok") or 0) != 1:
        return False, "sector_health_failed"
    if "失败 0" not in str(row.get("note") or ""):
        return False, "sector_health_partial"
    return True, ""


def _evidence(biz_date: str, boards: tuple[str, ...], provider: str) -> str:
    """evidence 与 2026-09-08 补员遗留行同形（board/source/date），另带 boards 并集。"""
    ordered = sorted(boards)
    return json.dumps(
        [
            {
                "board": ordered[0],
                "boards": ordered,
                "source": provider,
                "date": biz_date,
            }
        ],
        ensure_ascii=False,
        allow_nan=False,
    )


def _finish(stats: dict[str, Any], started: float) -> dict[str, Any]:
    stats["elapsed_s"] = round(time.perf_counter() - started, 3)
    return stats


def build_plan(
    st: Any,
    biz_date: date,
    *,
    provider: str = _PROVIDER,
) -> MemberSyncPlan:
    """纯读扫描：概念快照 + 别名 + 现有成员 → 新增/复活/退役计划（零写入）。

    调用方负责先确认快照存在且业务日为交易日；本函数不做日期闸，便于单测直接
    构造边界数据。所有判定都基于**归一裸码**，与消费侧 ``themes_of`` 同口径。
    """
    from my_trader_pkg.intel.chain_map import norm_code

    day = biz_date.isoformat()
    concept_rows = st.concept_members_rows(day, provider=provider)
    theme_status = {str(t["theme_id"]): str(t.get("status") or "") for t in st.get_themes()}
    alias_map = {
        str(a.get("alias") or "").strip(): str(a.get("theme_id") or "") for a in st.list_aliases()
    }
    # 同日可投域快照提供 name/liquidity：插入时一次带齐，避免新行落空名称，
    # 也避免随后 enrich_theme_members 在同一秒批量补 3k+ 行（单秒重写检测器误报）。
    universe: dict[str, tuple[str, float | None]] = {}
    for row in st.universe_rows(biz_date):
        code = norm_code(str(row.get("code") or "").strip())
        if not code:
            continue
        adv = row.get("adv_20d")
        liquidity = (
            float(adv) if isinstance(adv, (int, float)) and math.isfinite(float(adv)) else None
        )
        universe[code] = (str(row.get("name") or ""), liquidity)

    desired: dict[tuple[str, str], set[str]] = {}
    mapped_concepts: set[str] = set()
    for row in concept_rows:
        concept = str(row.get("concept_name") or "").strip()
        theme_id = alias_map.get(concept, "")
        if not theme_id or theme_status.get(theme_id) not in _DERIVABLE_STATUSES:
            continue
        code = norm_code(str(row.get("code") or "").strip())
        if not code:
            continue
        mapped_concepts.add(concept)
        desired.setdefault((theme_id, code), set()).add(concept)

    existing: dict[tuple[str, str], list[dict[str, Any]]] = {}
    active_before = 0
    for row in st._conn.execute(
        "SELECT theme_id, code, segment, relevance, status FROM theme_members"
    ).fetchall():
        theme_id = str(row["theme_id"] or "")
        code = norm_code(str(row["code"] or "").strip())
        if not theme_id or not code:
            continue
        existing.setdefault((theme_id, code), []).append(dict(row))
        if str(row["status"] or "") == "active":
            active_before += 1

    mapped_themes = {theme_id for theme_id, _ in desired}
    inserts: list[DerivedMember] = []
    revives: list[DerivedMember] = []
    keeps = 0
    conflicts: list[tuple[str, str]] = []
    for (theme_id, code), boards in sorted(desired.items()):
        rows = existing.get((theme_id, code), [])
        if any(str(r["status"] or "") == "active" for r in rows):
            keeps += 1
            continue
        exact_auto_removed = [
            r
            for r in rows
            if str(r["status"] or "") == "removed"
            and str(r["segment"] or "") == THEME_MEMBER_DERIVED_SEGMENT
            and str(r["relevance"] or "") == THEME_MEMBER_DERIVED_RELEVANCE
            and norm_code(str(r["code"] or "").strip()) == code
            and str(r["code"] or "").strip() == code
        ]
        name, liquidity = universe.get(code, ("", None))
        if exact_auto_removed:
            revives.append(
                DerivedMember(theme_id, code, tuple(sorted(boards)), name=name, liquidity=liquidity)
            )
        elif rows:
            # 人工/种子 removed 行，或仅带后缀形态的 removed 行：不复活、不另插，
            # 避免覆盖人工取舍或制造双形态。
            conflicts.append((theme_id, code))
        else:
            inserts.append(
                DerivedMember(theme_id, code, tuple(sorted(boards)), name=name, liquidity=liquidity)
            )

    active_derived_by_theme: dict[str, int] = {}
    for (theme_id, _code), rows in existing.items():
        active_derived_by_theme[theme_id] = active_derived_by_theme.get(theme_id, 0) + sum(
            1
            for r in rows
            if str(r["status"] or "") == "active"
            and str(r["segment"] or "") == THEME_MEMBER_DERIVED_SEGMENT
            and str(r["relevance"] or "") == THEME_MEMBER_DERIVED_RELEVANCE
        )

    retires_by_theme: dict[str, list[tuple[str, str]]] = {}
    unmapped_auto: set[str] = set()
    for (theme_id, code), rows in existing.items():
        active_auto = [
            r
            for r in rows
            if str(r["status"] or "") == "active"
            and str(r["segment"] or "") == THEME_MEMBER_DERIVED_SEGMENT
            and str(r["relevance"] or "") == THEME_MEMBER_DERIVED_RELEVANCE
        ]
        if not active_auto:
            continue
        if (theme_id, code) in desired:
            continue
        if theme_id not in mapped_themes:
            # 本轮该题材没有任何概念映射（别名失效/板块改名）：不把「没扫到」
            # 当「应删除」，整题跳过并让诊断面可见。
            if theme_status.get(theme_id) in _DERIVABLE_STATUSES:
                unmapped_auto.add(theme_id)
            continue
        for row in active_auto:
            retires_by_theme.setdefault(theme_id, []).append((theme_id, str(row["code"] or "")))

    # 单题材闸：某题材自动成员一次退役 >80% 且存量 >=20 行，优先怀疑
    # 概念别名/板块改名（整板成员换名后仍应属于该题材），只报不写；个股
    # 真实调出/小题材清理仍正常退役。该闸与全表 retire_guard 独立叠加。
    retires: list[tuple[str, str]] = []
    theme_retire_suppressed: list[tuple[str, int]] = []
    for theme_id, items in sorted(retires_by_theme.items()):
        total = active_derived_by_theme.get(theme_id, 0)
        if total >= _THEME_RETIRE_MIN_ROWS and len(items) / total > _THEME_RETIRE_RATIO:
            theme_retire_suppressed.append((theme_id, len(items)))
            continue
        retires.extend(items)

    return MemberSyncPlan(
        biz_date=day,
        provider=provider,
        snapshot_rows=len(concept_rows),
        mapped_concepts=len(mapped_concepts),
        desired_pairs=len(desired),
        keeps=keeps,
        inserts=tuple(inserts),
        revives=tuple(revives),
        retires=tuple(sorted(retires)),
        conflicts=tuple(sorted(conflicts)),
        unmapped_auto_themes=tuple(sorted(unmapped_auto)),
        active_members_before=active_before,
        theme_retire_suppressed=tuple(theme_retire_suppressed),
    )


def apply_plan(st: Any, plan: MemberSyncPlan) -> dict[str, int]:
    """按计划逐行走公开写入口；返回实际写入计数（幂等重跑为 0）。

    新增走 ``IntelStore.upsert_member``（题材成员唯一常规写入口，保留码归一/
    权重口径/aware 时戳）；复活/退役走 store 的自动派生行守卫。逐行写入使
    ``updated_at`` 逐行走秒，不触发「单秒批量重写」检测器（该指纹专门用于
    识别仓外一次取秒的裸 SQL 批量重写）。
    """
    inserted = revived = retired = skipped_writes = 0
    per_theme: dict[str, dict[str, int]] = {}

    def _bump(theme_id: str, key: str) -> None:
        slot = per_theme.setdefault(theme_id, {"inserted": 0, "revived": 0, "retired": 0})
        slot[key] += 1

    for row in plan.inserts:
        # 计划与落库之间若有人工写入，保守让位（不覆盖人工行）。
        exists = st._conn.execute(
            "SELECT 1 FROM theme_members WHERE theme_id=? AND code=? AND status='active'",
            (row.theme_id, row.code),
        ).fetchone()
        if exists is not None:
            skipped_writes += 1
            continue
        evidence = [
            {
                "board": row.boards[0],
                "boards": list(row.boards),
                "source": plan.provider,
                "date": plan.biz_date,
            }
        ]
        st.upsert_member(
            row.theme_id,
            {
                "code": row.code,
                "name": row.name,
                "segment": THEME_MEMBER_DERIVED_SEGMENT,
                "relevance": THEME_MEMBER_DERIVED_RELEVANCE,
                "liquidity": row.liquidity,
                "evidence": evidence,
                "verified": 0,
            },
        )
        inserted += 1
        _bump(row.theme_id, "inserted")

    for row in plan.revives:
        if st.revive_derived_member(
            row.theme_id, row.code, _evidence(plan.biz_date, row.boards, plan.provider)
        ):
            revived += 1
            _bump(row.theme_id, "revived")
        else:
            skipped_writes += 1

    for theme_id, code in plan.retires:
        if st.retire_derived_member(theme_id, code):
            retired += 1
            _bump(theme_id, "retired")
        else:
            skipped_writes += 1

    for theme_id in sorted(per_theme):
        counts = per_theme[theme_id]
        st.log_theme_audit(
            theme_id,
            "members_derive",
            json.dumps(
                {
                    "biz_date": plan.biz_date,
                    "provider": plan.provider,
                    **counts,
                },
                ensure_ascii=False,
                allow_nan=False,
            ),
            _ACTOR,
        )
    return {
        "inserted": inserted,
        "revived": revived,
        "retired": retired,
        "skipped_writes": skipped_writes,
    }


def run_theme_members_sync(
    st: Any,
    *,
    biz_date: date | None = None,
    today: date | None = None,
    apply: bool = True,
    allow_historical: bool = False,
    max_retire_ratio: float = _MAX_RETIRE_RATIO,
    provider: str = _PROVIDER,
) -> dict[str, Any]:
    """日更入口：日期闸 → 快照闸 → 计划 → 退役比例闸 → 落库/预演。

    返回稳定字段面（见 ``_empty_stats``）；``ok=False`` 只表示本次未能完成派生
    （快照缺失/坏快照守卫），由批侧转 degraded 可见，不抛出替代留痕。

    ``allow_historical=False``（默认）时，**历史业务日只允许 dry-run**：实盘快照
    与当前别名/题材表混用会把旧成分写进当前名册，PIT 风险不可逆；研究回补须显式
    传 ``allow_historical=True`` 并自行承担数据隔离。
    """
    from my_trader_pkg.intel.source_registry import business_day
    from my_trader_pkg.market.trading_session import is_trading_day

    started = time.perf_counter()
    bd = business_day(biz_date)
    stats = _empty_stats(bd.isoformat(), provider)
    if not is_trading_day(bd):
        stats.update(skipped="non_trading_day", reason="非交易日不派生 (日历权威)")
        return _finish(stats, started)
    if apply and not allow_historical and bd != business_day(today):
        stats.update(
            ok=False,
            skipped="historical_date",
            reason=(
                f"{bd.isoformat()} 不是当前业务日; 历史日落库会混用当前名册, "
                "默认只允许 --dry-run (确需回补请显式 --allow-historical)"
            ),
        )
        return _finish(stats, started)
    if not st.concept_members_snapshot_exists(bd.isoformat(), provider):
        stats.update(
            ok=False,
            skipped="snapshot_missing",
            reason=f"当日 {provider} 概念快照不存在 (market_data_sync 未完成或未落库)",
        )
        return _finish(stats, started)

    health_ok, health_reason = _sector_health_verdict(st, bd.isoformat(), provider)
    if health_reason == "sector_health_failed":
        stats.update(
            ok=False,
            skipped="sector_health_failed",
            reason="当日 sector_sync 健康行为失败, 快照不可信, 拒绝派生",
        )
        return _finish(stats, started)

    plan = build_plan(st, bd, provider=provider)
    if not health_ok:
        # 部分板块失败/健康行缺失: 新增与复活仍安全（只写缺席项），但退役依据
        # 不完整 —— 失败板的成员会在快照里"自然缺席"，直接退役即把抓取失败
        # 误判成成分移除。故本日只禁退，并显式留痕被暂缓的行数。
        suppressed = len(plan.retires)
        if suppressed:
            stats.update(retire_gate=health_reason, retire_suppressed=suppressed)
            plan = replace(plan, retires=())
    stats.update(plan.summary())
    if plan.active_members_before > 0 and plan.retire_ratio > max_retire_ratio:
        stats.update(
            ok=False,
            skipped="retire_guard",
            reason=(
                f"计划退役 {len(plan.retires)}/{plan.active_members_before} 行 "
                f"({plan.retire_ratio:.1%}) 超过 {max_retire_ratio:.0%} 闸, 拒绝落库"
            ),
        )
        return _finish(stats, started)
    if not apply:
        stats.update(ok=True, dry_run=True)
        return _finish(stats, started)

    applied = apply_plan(st, plan)
    stats.update(applied)
    stats["ok"] = True
    if applied["inserted"] or applied["revived"] or applied["retired"]:
        logger.info(
            "theme_members_sync: %s +%d 新 / +%d 复活 / -%d 退役 (%d 对已存在, %d 冲突, 禁退=%s/%d)",
            bd.isoformat(),
            applied["inserted"],
            applied["revived"],
            applied["retired"],
            plan.keeps,
            len(plan.conflicts),
            stats.get("retire_gate") or "-",
            int(stats.get("retire_suppressed") or 0),
        )
    return _finish(stats, started)


def _parse_date(value: str) -> date:
    if len(value) != 8 or not value.isdigit():
        raise ValueError(f"--date 须为 YYYYMMDD: {value}")
    try:
        return date(int(value[:4]), int(value[4:6]), int(value[6:8]))
    except ValueError as exc:
        raise ValueError(f"--date 不是有效日期: {value}") from exc


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="题材成员名册日更 (概念成分派生)")
    parser.add_argument("--data-dir", default="", help="数据目录 (默认 env MT_INTEL_DATA_DIR)")
    parser.add_argument("--date", default="", help="业务日 YYYYMMDD (默认北京今日)")
    parser.add_argument("--dry-run", action="store_true", help="只出计划, 不落库")
    parser.add_argument(
        "--allow-historical",
        action="store_true",
        help="显式允许历史业务日落库 (默认历史日只允许 dry-run)",
    )
    parser.add_argument(
        "--max-retire-ratio", type=float, default=_MAX_RETIRE_RATIO, help="退役比例闸 (0~1)"
    )
    args = parser.parse_args(argv)
    if args.date:
        try:
            biz_date = _parse_date(args.date)
        except ValueError as exc:
            parser.error(str(exc))
    else:
        from my_trader_pkg.intel.source_registry import business_day

        biz_date = business_day()
    if not 0 <= args.max_retire_ratio <= 1:
        parser.error("--max-retire-ratio 须在 [0, 1]")

    def _body() -> int:
        from my_trader_pkg.intel.config import IntelConfig
        from my_trader_pkg.intel.store import IntelStore

        cfg = IntelConfig.from_env()
        st = IntelStore(cfg.db_path)
        try:
            stats = run_theme_members_sync(
                st,
                biz_date=biz_date,
                apply=not args.dry_run,
                allow_historical=args.allow_historical,
                max_retire_ratio=args.max_retire_ratio,
            )
        finally:
            st.close()
        print(json.dumps(stats, ensure_ascii=False, indent=2, allow_nan=False))
        return 0 if stats.get("ok") else 1

    if args.data_dir:
        from my_trader_pkg.env_utils import scoped_env

        with scoped_env("MT_INTEL_DATA_DIR", args.data_dir):
            return _body()
    return _body()


if __name__ == "__main__":
    sys.exit(main())


__all__ = [
    "DerivedMember",
    "MemberSyncPlan",
    "apply_plan",
    "build_plan",
    "run_theme_members_sync",
]
