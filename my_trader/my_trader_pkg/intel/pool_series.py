"""intel 池序列产物 (股票池 × NT 回测整合 SPEC 20260825 §7).

逐日池成员的 PIT 时间序列: T 日盘后池 (as_of=15:45 快照) 约束 T+1 交易。
trade_date = 池生效日 (信号日), 与回放 replay_backtest 的「当日池 → day+1
表现」语义一致。

存储独立于生产库 (默认 data/intel_replay/pool_series.sqlite), 幂等
INSERT OR REPLACE; 重建编排 (三级降级路径) 见 scripts/rebuild_pool_series.py
—— 本模块不 import scripts, 维持 my_trader_pkg → scripts 单向依赖不反向
(import-linter 契约 9)。

确定性: 纯存储无 LLM; 同 (trade_date, code, layer) 重写即覆盖。
"""

from __future__ import annotations

import datetime as _dt
import json
import sqlite3
from pathlib import Path
from typing import Any

_SCHEMA = """
CREATE TABLE IF NOT EXISTS pool_series (
  trade_date   TEXT NOT NULL,   -- 交易日 (池生效日, 约束 T+1 交易)
  code         TEXT NOT NULL,   -- 6 位代码
  layer        TEXT NOT NULL,   -- primary/mid/high/horizon_*/d1/auction_watch/deployed/universe/池 tag
  grade        TEXT NOT NULL DEFAULT '',
  theme_ids    TEXT NOT NULL DEFAULT '[]',  -- JSON 数组 (payload 原文)
  position_cap TEXT NOT NULL DEFAULT '',
  universe_ok  INTEGER NOT NULL DEFAULT 0,  -- 当日可投域重建成功=1 (fail-visible)
  source       TEXT NOT NULL DEFAULT '',    -- 回放、准入录播或可投域回补的来源身份
  PRIMARY KEY (trade_date, code, layer)
);
"""


def _cn_date_str(d: _dt.date | str) -> str:
    return d.isoformat() if isinstance(d, _dt.date) else d


# 真池口径 (最高优先级源) 的公开锚点: 消费侧判「该日是否降级重建」的唯一依据
TRUE_POOL_SOURCE = "replay_chain"
APPROXIMATE_REPLAY_SOURCE = "replay_chain_approximate"

# 缺历史决策输入的近似回放优先于全可投域，低于当日准入留痕。
_SOURCE_RANK = {
    TRUE_POOL_SOURCE: 4,
    "admission_replay": 3,
    APPROXIMATE_REPLAY_SOURCE: 2,
    "universe_backfill": 1,
}


def is_approximate_replay(row: dict[str, Any]) -> bool:
    """池行来自缺少可信历史决策输入的回放。"""
    return row.get("source") == APPROXIMATE_REPLAY_SOURCE


class SourceDowngradeError(ValueError):
    """replace_date 拒绝低级源覆盖已有高级源当日序列 (重建方应视为跳过, 非失败)."""


class PoolSeriesStore:
    """池序列表存取 (独立 sqlite 文件, 不回写生产库)."""

    def __init__(self, db_path: str | Path) -> None:
        self._conn = sqlite3.connect(str(db_path))
        self._conn.row_factory = sqlite3.Row
        # 存储纪律对齐同域权威 IntelStore (store.py:719,723): WAL 让「16:35 重建批
        # (run_batch subprocess → scripts/rebuild_pool_series.py) 写」与「回测
        # pool_backtest / portfolio_simulator / pool_gate 读」不互斥; busy_timeout
        # 兜住与手动重建的短争抢 (审计 POOL-P5-02)。原实现裸 connect 两者都无 ——
        # 而 replace_date 的 docstring 自己就在防「16:35 批与手动重建并发」, 却只挡了
        # 源优先级竞态、没挡锁形态: rollback journal 下读者会撞 database is locked。
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA busy_timeout=30000")
        self._conn.execute(_SCHEMA)
        self._conn.commit()

    def _insert_rows(
        self, rows: list[dict[str, Any]], *, td: str, source: str, universe_ok: bool
    ) -> int:
        n = 0
        for r in rows:
            code = str(r.get("code") or "").strip()
            if not code:
                continue
            layer = str(r.get("layer") or "unknown")
            theme_ids = r.get("theme_ids")
            if isinstance(theme_ids, (list, tuple)):
                theme_ids = json.dumps(
                    [str(t) for t in theme_ids], ensure_ascii=False, allow_nan=False
                )
            elif not theme_ids:
                theme_ids = "[]"
            self._conn.execute(
                "INSERT OR REPLACE INTO pool_series(trade_date,code,layer,grade,theme_ids,"
                "position_cap,universe_ok,source) VALUES(?,?,?,?,?,?,?,?)",
                (
                    td,
                    code,
                    layer,
                    str(r.get("grade") or ""),
                    str(theme_ids),
                    str(r.get("position_cap") or ""),
                    1 if universe_ok else 0,
                    source,
                ),
            )
            n += 1
        return n

    def upsert_rows(
        self,
        rows: list[dict[str, Any]],
        *,
        trade_date: _dt.date | str,
        source: str,
        universe_ok: bool,
    ) -> int:
        """批量写入某日池序列 (INSERT OR REPLACE). 返回写入行数."""
        n = self._insert_rows(
            rows, td=_cn_date_str(trade_date), source=source, universe_ok=universe_ok
        )
        self._conn.commit()
        return n

    def replace_date(
        self,
        rows: list[dict[str, Any]],
        *,
        trade_date: _dt.date | str,
        source: str,
        universe_ok: bool,
        force: bool = False,
    ) -> int:
        """原子替换某日全部行 (单事务 DELETE+INSERT). 返回写入行数.

        clear+upsert 两段提交在两次 commit 之间硬杀 (subprocess 超时 kill/
        断电) 会把当日序列清成空 —— 重建路径一律走本方法, 旧 clear_date 已删.

        源优先级护栏: 已有更高优先级 source 的当日序列拒绝被低级源覆盖
        (防 16:35 批与手动重建并发时 admission 近似静默顶掉 replay 同口径,
        空集守卫只防「0 行覆盖非 0」防不了本形态); force=True 显式越过.
        """
        td = _cn_date_str(trade_date)
        try:
            self._conn.execute("BEGIN IMMEDIATE")
            if rows and not force:  # 空 rows = 纯清空管理动作, 放行
                # 检查在 BEGIN IMMEDIATE 事务内, 消两进程同时过检查的交叉写窗口
                existing = self._conn.execute(
                    "SELECT source FROM pool_series WHERE trade_date=? LIMIT 1", (td,)
                ).fetchone()
                if existing is not None:
                    old_rank = _SOURCE_RANK.get(str(existing["source"]), 0)
                    new_rank = _SOURCE_RANK.get(source, 0)
                    if new_rank < old_rank:
                        raise SourceDowngradeError(
                            f"refuse source downgrade on {td}: "
                            f"{existing['source']!r} -> {source!r} (force=True to override)"
                        )
            self._conn.execute("DELETE FROM pool_series WHERE trade_date=?", (td,))
            n = self._insert_rows(rows, td=td, source=source, universe_ok=universe_ok)
            self._conn.commit()
            return n
        except BaseException:
            self._conn.rollback()
            raise

    def members(self, trade_date: _dt.date | str) -> list[dict[str, Any]]:
        """某日全部池成员行 (layer 展开, 同 code 多 layer 多行)."""
        rows = self._conn.execute(
            "SELECT * FROM pool_series WHERE trade_date=? ORDER BY code, layer",
            (_cn_date_str(trade_date),),
        ).fetchall()
        return [dict(r) for r in rows]

    def member_codes(
        self, trade_date: _dt.date | str, *, layers: list[str] | None = None
    ) -> set[str]:
        """某日池成员代码集合 (默认全层)."""
        sql = "SELECT DISTINCT code FROM pool_series WHERE trade_date=?"
        params: list[Any] = [_cn_date_str(trade_date)]
        if layers:
            marks = ",".join("?" for _ in layers)
            sql += f" AND layer IN ({marks})"
            params.extend(layers)
        return {str(r[0]) for r in self._conn.execute(sql, params).fetchall()}

    def dates(
        self,
        *,
        start: _dt.date | str | None = None,
        end: _dt.date | str | None = None,
        limit: int = 1000,
    ) -> list[_dt.date]:
        """有池序列的交易日列表 (升序).

        start/end 给定时按范围过滤且不受 limit 截断 (范围查询天然有界);
        无范围调用保留升序 LIMIT 旧行为 —— 调用方需要全量窗口时必须显式
        传范围, 防止升序截断把最新日期静默吃掉 (窗口缺日 / pool_missing 误标).
        """
        sql = "SELECT DISTINCT trade_date FROM pool_series"
        params: list[Any] = []
        if start is not None or end is not None:
            conds = []
            if start is not None:
                conds.append("trade_date >= ?")
                params.append(_cn_date_str(start))
            if end is not None:
                conds.append("trade_date <= ?")
                params.append(_cn_date_str(end))
            sql += " WHERE " + " AND ".join(conds)
            rows = self._conn.execute(sql + " ORDER BY trade_date", params).fetchall()
        else:
            rows = self._conn.execute(
                sql + " ORDER BY trade_date LIMIT ?", (*params, limit)
            ).fetchall()
        return [_dt.date.fromisoformat(r[0]) for r in rows]

    def summary(self) -> dict[str, Any]:
        """全景统计: 日数/行数/按 source 与 layer 分布 + **逐日口径构成**.

        审计 POOL-P5-01: universe_ok 列自陈 fail-visible (schema 注释), 且
        《股票池NT回测整合建设方案 SPEC 20260825》§7.2「任一降级路径都必须写清
        source 与 universe_ok, **报告层汇总时逐日列示口径构成**」/§13 与
        《回测系统总装 SPEC 20260826》§274/§299 三处明文要求逐日列示; 但本方法
        (报告层唯一聚合入口 —— research/pool_backtest.py:816 直接把
        store.summary() 嵌进报告) 修复前只按 source/layer 聚合, 完全不含
        universe_ok 维度 → 全仓 universe_ok **零读点** (M-11 写而不读),
        「历史池 ≠ 当时真实池」这条 SPEC 已识别风险的对策无从落地。

        新增三键 (纯追加, 既有键与类型不变, 既有消费方不受影响):

        - by_universe_ok: {0/1: 行数} —— 降级行占比一眼可见;
        - days_universe_not_ok: [trade_date, ...] 升序 —— 可投域重建失败/缺失的
          日期清单, 报告须据此声明「重建口径, 非生产历史照片」;
        - per_day: [{trade_date, source, universe_ok, n}, ...] 升序 ——
          SPEC 要求的**逐日**口径构成 (source + universe_ok + 行数)。
        """
        n_days = self._conn.execute(
            "SELECT COUNT(DISTINCT trade_date) FROM pool_series"
        ).fetchone()[0]
        n_rows = self._conn.execute("SELECT COUNT(*) FROM pool_series").fetchone()[0]
        by_source = {
            str(r[0]): r[1]
            for r in self._conn.execute(
                "SELECT source, COUNT(*) FROM pool_series GROUP BY source"
            ).fetchall()
        }
        by_layer = {
            str(r[0]): r[1]
            for r in self._conn.execute(
                "SELECT layer, COUNT(*) FROM pool_series GROUP BY layer"
            ).fetchall()
        }
        by_universe_ok = {
            str(r[0]): r[1]
            for r in self._conn.execute(
                "SELECT universe_ok, COUNT(*) FROM pool_series GROUP BY universe_ok"
            ).fetchall()
        }
        days_universe_not_ok = [
            str(r[0])
            for r in self._conn.execute(
                "SELECT DISTINCT trade_date FROM pool_series WHERE universe_ok=0 "
                "ORDER BY trade_date"
            ).fetchall()
        ]
        # 逐日口径构成: 同一天由一次 replace_date 单事务写入, source/universe_ok
        # 全日一致, 故 MAX() 即该日口径 (不是跨源混合的近似)。
        per_day = [
            {
                "trade_date": str(r[0]),
                "source": str(r[1] or ""),
                "universe_ok": bool(r[2]),
                "n": int(r[3]),
            }
            for r in self._conn.execute(
                "SELECT trade_date, MAX(source), MAX(universe_ok), COUNT(*) "
                "FROM pool_series GROUP BY trade_date ORDER BY trade_date"
            ).fetchall()
        ]
        return {
            "n_days": n_days,
            "n_rows": n_rows,
            "by_source": by_source,
            "by_layer": by_layer,
            "by_universe_ok": by_universe_ok,
            "days_universe_not_ok": days_universe_not_ok,
            "per_day": per_day,
        }

    def close(self) -> None:
        self._conn.close()


def payload_to_row(payload: dict[str, Any], layer: str) -> dict[str, Any]:
    """pool_entries 快照 payload → pool_series 行 (层由调用方定, 见重建编排)."""
    theme_id = payload.get("theme_id")
    return {
        "code": str(payload.get("code") or ""),
        "layer": layer,
        "grade": str(payload.get("event_grade") or ""),
        "theme_ids": [str(theme_id)] if theme_id else [],
        "position_cap": str(payload.get("position_cap") or ""),
    }


__all__ = [
    "TRUE_POOL_SOURCE",
    "APPROXIMATE_REPLAY_SOURCE",
    "PoolSeriesStore",
    "SourceDowngradeError",
    "is_approximate_replay",
    "payload_to_row",
]
