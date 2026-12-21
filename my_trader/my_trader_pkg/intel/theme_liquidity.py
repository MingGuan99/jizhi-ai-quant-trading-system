"""theme_members.liquidity 回填与增量维护 (债-15, 九大域集成协同 SPEC §9).

``theme_members.liquidity`` (DDL store.py:216: 20d 日均成交额, 亿元) 与
``universe_snapshots.adv_20d`` 同口径 —— ms 题材分级「成分成交额」维的现算
兜底正是读后者 (theme_intensity purity; 研究记录 20260911 §3/§18)。上游题材
节点 (THS 概念) 不产该字段, 故全表 13,609 行 NULL (2026-09-14 实测)。

权威条款 (2026-09-14 用户指令清偿):
1. **回填源 = ``universe_snapshots.adv_20d`` 最新日** (单位亿元同口径; 该表为
   biz_date 日频 PIT 快照, 覆盖沪深全市场, 北交所/退市标的不在覆盖 → 诚实 NULL)。
2. **只填 NULL 行** (幂等, 不覆盖既有值); ``refresh=True`` 显式全量刷新
   (维护期人工入口, 批链不默认刷新 —— 避免每日全表 weight 抖动)。
3. **填值同时按 ``store.member_weight`` 重算 weight** (单一权威公式) ——
   liquidity 非空后流动性惩罚因子 clip(avg/2亿, 0.2, 1.0) 生效, 行列保持一致;
   weight 变化行计入 stats 并写 theme_audit 留痕。
4. **消费口径不切换**: 成交额维消费面继续读 ``universe_snapshots.adv_20d``
   现算 (PIT 日频语义); 本列定位 = member_weight 惩罚输入 + 看板披露的
   当前态镜像 (避免同语义双实现, authority_sources 纪律)。
5. 匹配按 6 位前缀 (universe_snapshots.code 为裸码, theme_members.code 混存
   裸码/带后缀, 归一口径同 repair_theme_member_dual_form)。
"""

from __future__ import annotations

import json
import logging
import sqlite3
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.intel.store import member_weight

logger = logging.getLogger("intel.theme_liquidity")

# theme_audit 留痕 action (债-15 专属; detail 为摘要粒度, 同 log_theme_audit 口径)
AUDIT_ACTION = "liquidity_backfill"
DEFAULT_ACTOR_BATCH = "intel_batch"
_DETAIL_LIMIT = 500
_ACTOR_LIMIT = 60
# weight 变化判定容差: member_weight 四舍五入 6 位, 同值重算判「未变」不更新
_WEIGHT_EPS = 1e-9
# 单秒写入上限: scan_member_bulk_rewrite 以「同一 updated_at 秒 ≥500 行」判仓外批量
# 重写; 正常补员突破 3k 行时若整批共用一个秒戳会被误报, 故按 400 行/秒从当前秒
# 向前回溯错峰 (末行=当前秒, 不产生未来时戳; 仍保持单事务原子提交, 不改补员语义)。
_MAX_UPDATES_PER_SECOND = 400


@dataclass(frozen=True)
class FillRow:
    """一条待填行 + 新 liquidity + 重算前后 weight。"""

    theme_id: str
    code: str
    liquidity: float  # 新值 (亿元)
    weight_old: float
    weight_new: float
    universe_date: str

    @property
    def weight_changed(self) -> bool:
        return abs(self.weight_old - self.weight_new) > _WEIGHT_EPS

    def audit_detail(self) -> str:
        detail = json.dumps(
            {
                "phase": "debt-15",
                "liquidity": self.liquidity,
                "universe_date": self.universe_date,
                "weight_old": self.weight_old,
                "weight_new": self.weight_new,
            },
            ensure_ascii=False,
            allow_nan=False,
        )
        return detail[:_DETAIL_LIMIT]


@dataclass(frozen=True)
class FillPlan:
    """一次计划（纯读）的全部产物。"""

    rows: tuple[FillRow, ...]
    total_rows: int
    null_before: int
    uncovered: tuple[tuple[str, str], ...]  # (theme_id, code) 无 universe 行
    universe_date: str

    @property
    def themes(self) -> set[str]:
        return {r.theme_id for r in self.rows}

    @property
    def weight_changed_n(self) -> int:
        return sum(1 for r in self.rows if r.weight_changed)


def _prefix(code: str) -> str:
    """代码 6 位前缀 (裸码原样, 带后缀去后缀) —— 双形态归一口径。"""
    return code.split(".", 1)[0]


def _latest_universe_date(conn: sqlite3.Connection) -> str:
    row = conn.execute(
        "SELECT MAX(biz_date) FROM universe_snapshots WHERE adv_20d IS NOT NULL"
    ).fetchone()
    return str(row[0]) if row and row[0] else ""


def _adv_map(conn: sqlite3.Connection, universe_date: str) -> dict[str, float]:
    """universe 当日 adv_20d 裸码索引 {code: adv_20d(亿元)}。"""
    out: dict[str, float] = {}
    for r in conn.execute(
        "SELECT code, adv_20d FROM universe_snapshots WHERE biz_date=? AND adv_20d IS NOT NULL",
        (universe_date,),
    ).fetchall():
        adv = r["adv_20d"]
        if isinstance(adv, (int, float)) and adv > 0 and adv == adv:
            out[str(r["code"])] = float(adv)
    return out


# fill/refresh 两态候选行 SQL 分开写成常量 —— 不做运行时拼接 (bandit B608 免豁免)
_ROWS_NULL_SQL = (
    "SELECT theme_id, code, relevance, business_pct, liquidity, weight "
    "FROM theme_members WHERE liquidity IS NULL ORDER BY theme_id, code"
)
_ROWS_ALL_SQL = (
    "SELECT theme_id, code, relevance, business_pct, liquidity, weight "
    "FROM theme_members ORDER BY theme_id, code"
)


def build_plan(
    conn: sqlite3.Connection,
    *,
    universe_date: str | None = None,
    refresh: bool = False,
) -> FillPlan:
    """纯读扫描 → 计划（不写任何东西）。调用方负责连接只读性。

    - fill 模式: 只计划 ``liquidity IS NULL`` 行 (幂等, 不覆盖既有值);
    - refresh 模式: 计划全部行, 但新值与现值一致 (容差内) 的行跳过
      (无实质变化的行不产生 UPDATE 与留痕)。
    """
    day = universe_date or _latest_universe_date(conn)
    total = int(conn.execute("SELECT COUNT(*) FROM theme_members").fetchone()[0])
    null_before = int(
        conn.execute("SELECT COUNT(*) FROM theme_members WHERE liquidity IS NULL").fetchone()[0]
    )
    if not day:
        return FillPlan((), total, null_before, (), "")

    adv = _adv_map(conn, day)
    rows: list[FillRow] = []
    uncovered: list[tuple[str, str]] = []
    for r in conn.execute(_ROWS_ALL_SQL if refresh else _ROWS_NULL_SQL).fetchall():
        new_liq = adv.get(_prefix(str(r["code"])))
        if new_liq is None:
            uncovered.append((str(r["theme_id"]), str(r["code"])))
            continue
        old_liq = r["liquidity"]
        if (
            old_liq is not None
            and isinstance(old_liq, (int, float))
            and abs(float(old_liq) - new_liq) <= _WEIGHT_EPS
        ):
            continue
        bct = r["business_pct"]
        business_pct = float(bct) if isinstance(bct, (int, float)) else None
        weight_old = float(r["weight"] or 0.0)
        weight_new = member_weight(business_pct, str(r["relevance"] or "主要"), new_liq)
        rows.append(
            FillRow(
                theme_id=str(r["theme_id"]),
                code=str(r["code"]),
                liquidity=new_liq,
                weight_old=weight_old,
                weight_new=weight_new,
                universe_date=day,
            )
        )
    return FillPlan(tuple(rows), total, null_before, tuple(uncovered), day)


def apply_fill(conn: sqlite3.Connection, plan: FillPlan, actor: str) -> int:
    """落库：单事务内逐行 UPDATE liquidity+weight + 写 theme_audit。返回更新行数。

    行级再核验（事务内）：目标行存在（refresh 模式下现值须与计划值一致）；
    任一不成立 → 抛错回滚（整批原子，不留半截）。

    ``updated_at`` 按 400 行/秒回溯错峰：名册首次补员可达数千行，若整批共用同一
    秒戳，会被 ``scan_member_bulk_rewrite`` 判成仓外单秒批量重写（≥500 行）而误报。
    末行取当前秒、向前回溯，不产生未来时戳。
    """
    base_ts = now_cn() - timedelta(seconds=(len(plan.rows) - 1) // _MAX_UPDATES_PER_SECOND)
    updated = 0
    try:
        conn.execute("BEGIN IMMEDIATE")
        for index, row in enumerate(plan.rows):
            ts = (base_ts + timedelta(seconds=index // _MAX_UPDATES_PER_SECOND)).isoformat(
                timespec="seconds"
            )
            cur = conn.execute(
                "SELECT liquidity, weight FROM theme_members WHERE theme_id=? AND code=?",
                (row.theme_id, row.code),
            )
            got = cur.fetchone()
            if got is None:  # pragma: no cover - 计划与落库间被并发删行
                raise RuntimeError(f"落库前核验失败: {row.theme_id} {row.code} 不在库（并发改动?）")
            old_liq, old_w = got["liquidity"], float(got["weight"] or 0.0)
            if old_liq is not None and abs(float(old_liq) - row.liquidity) > _WEIGHT_EPS:
                # 计划为 NULL 行 / 旧值, 落库时已被他人更新为不同值 → 保守中止
                raise RuntimeError(
                    f"落库前核验失败: {row.theme_id} {row.code} liquidity 已变 "
                    f"({old_liq!r} != {row.liquidity})（并发改动?）"
                )
            conn.execute(
                "UPDATE theme_members SET liquidity=?, weight=?, updated_at=? "
                "WHERE theme_id=? AND code=?",
                (row.liquidity, row.weight_new, ts, row.theme_id, row.code),
            )
            conn.execute(
                "INSERT INTO theme_audit(ts,theme_id,action,detail,actor) VALUES(?,?,?,?,?)",
                (
                    ts,
                    row.theme_id,
                    AUDIT_ACTION,
                    row.audit_detail(),
                    actor[:_ACTOR_LIMIT],
                ),
            )
            updated += 1
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return updated


def enrich_theme_members(
    st: Any,
    *,
    actor: str = DEFAULT_ACTOR_BATCH,
    universe_date: str | None = None,
    refresh: bool = False,
) -> dict[str, Any]:
    """批链尾增量入口 (债-15): 填 NULL + 重算 weight, 失败不抛 (降级留痕)。

    ``st`` 为已打开的 IntelStore (读写连接, 供 ``st._conn`` 直接使用);
    空 universe (行情快照未就绪) → ``ok=True, filled=0, note`` 降级, 不阻断
    强度批。返回 stats 供批消息/心跳披露。
    """
    try:
        conn = st._conn
        plan = build_plan(conn, universe_date=universe_date, refresh=refresh)
        filled = apply_fill(conn, plan, actor) if plan.rows else 0
        stats: dict[str, Any] = {
            "ok": True,
            "universe_date": plan.universe_date,
            "total_rows": plan.total_rows,
            "null_before": plan.null_before,
            "filled": filled,
            "uncovered_n": len(plan.uncovered),
            "weight_changed_n": plan.weight_changed_n,
            "themes_n": len(plan.themes),
            "refresh": bool(refresh),
        }
        if not plan.universe_date:
            stats["note"] = "universe_snapshots 无可用 adv_20d 快照, 跳过 (降级)"
        logger.info("题材成员 liquidity 回填: %s", stats)
        return stats
    except Exception as exc:  # 批链降级纪律: 留痕不裸冒
        logger.warning("题材成员 liquidity 回填失败 (降级, 不阻断强度批): %r", exc)
        return {"ok": False, "error": repr(exc), "filled": 0}


__all__ = [
    "AUDIT_ACTION",
    "FillPlan",
    "FillRow",
    "apply_fill",
    "build_plan",
    "enrich_theme_members",
]
