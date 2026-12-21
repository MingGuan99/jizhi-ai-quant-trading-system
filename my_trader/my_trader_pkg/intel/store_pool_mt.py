"""intel 中线条族 — IntelStore 的 mt 池方法 mixin (P2-17 S2 平移).

唯一消费入口是 :mod:`my_trader_pkg.intel.store` 薄壳, 外部禁止直连本模块.

平移合同 (方案 store_split_plan_20261024.md S2, 逐字平移不改逻辑):
- ``_lt_hypothesis_out`` 从 :mod:`my_trader_pkg.intel.store_pool_lt` 单源引用
  (lt→mt 无反向依赖, 无回环);
- ``_now_iso`` 时间缝留壳, 调用点函数级经壳延迟导入;
- ``self._conn`` / ``self._immediate_tx`` 等由壳内核经 MRO 提供;
- 类级方法缝 (``setattr(IntelStore, ...)``) 落在最终类上, 遮蔽 mixin 同名方法,
  MRO 语义与拆分前一致.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator
from contextlib import AbstractContextManager, contextmanager, nullcontext
from datetime import date
from typing import TYPE_CHECKING, Any, Mapping

from my_trader_pkg.common.tz_utils import cn_trading_day
from my_trader_pkg.intel.store_lt_hypothesis import _lt_hypothesis_out, lt_hypothesis_version
from my_trader_pkg.intel.store_pool_segments import (
    begin_segment,
    pool_entry_rows,
    pool_segment_rows,
    resolve_entered_ts,
)


class StorePoolMtMixin:
    """mt 池方法簇 (原 IntelStore F 簇, 2026-10-24 方案 S2 整体平移)."""

    MT_MANUAL_HYPOTHESIS_PREFIX = "mt-manual-"
    _conn: sqlite3.Connection

    if TYPE_CHECKING:

        def _immediate_tx(self) -> AbstractContextManager[None]: ...

        def log_admissions(
            self, rows: list[tuple[str, str, str, str, str, str]], *, _commit: bool = True
        ) -> int: ...

    @contextmanager
    def mt_publication_transaction(self) -> Iterator[sqlite3.Connection]:
        """在既有即时写事务内执行中线池发布，沿用外层事务及回滚语义。"""
        with self._immediate_tx():
            yield self._conn

    # ---- 中线股票池 (SPEC 20260908 §7.2) ----
    def mt_score_upsert(
        self,
        biz_date: date,
        code: str,
        *,
        dims: dict[str, float | None],
        total_score: float,
        path_type: str,
        template_8: str = "",
        rps_250: float | None = None,
        upside: dict[str, float | None],
        env_coeff: float = 0.5,
        payload: dict[str, Any],
    ) -> None:
        """初筛评分快照 upsert (同 biz_date+code 重跑覆盖, 幂等)."""
        from my_trader_pkg.intel.store import _now_iso

        now = _now_iso()
        self._conn.execute(
            "INSERT OR REPLACE INTO mt_scores(biz_date,code,dim_momentum,dim_earnings,"
            "dim_catalyst,dim_valuation,dim_flow,total_score,path_type,template_8,"
            "rps_250,upside_neutral,upside_bull,downside_bear,env_coeff,payload,snapshot_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                biz_date.isoformat(),
                code,
                dims.get("momentum"),
                dims.get("earnings"),
                dims.get("catalyst"),
                dims.get("valuation"),
                dims.get("flow"),
                total_score,
                path_type,
                template_8,
                rps_250,
                upside.get("neutral"),
                upside.get("bull"),
                upside.get("bear"),
                env_coeff,
                json.dumps(payload, ensure_ascii=False, allow_nan=False),
                now,
            ),
        )
        self._conn.commit()

    # ---- 发布感知读面 (2026-11-16): 有 active pointer 的日期只读 batch 快照 ----
    def _mt_published_snapshot(self, biz_date: date) -> Any:
        """按 (mt, day) 的 active pointer 读取同一代；无 pointer 返回 None。"""
        from my_trader_pkg.intel.mt import publication

        return publication.read_active(
            self,
            pool=publication.POOL_MT,
            biz_date=biz_date,
            verify_artifact=False,
        )

    def _mt_publication_dates(self, *, before: date | None = None) -> list[str]:
        from my_trader_pkg.intel.mt import publication

        return publication.list_active_dates(self, pool=publication.POOL_MT, before=before)

    def _mt_publication_pending_only(self, *, before: date | None = None) -> set[str]:
        from my_trader_pkg.intel.mt import publication

        return set(
            publication.list_pending_only_dates(self, pool=publication.POOL_MT, before=before)
        )

    def _mt_legacy_date_allowed(self, day: str, active_dates: list[str]) -> bool:
        """无 pointer 的旧日期只在首个 active 代之前可读，防旧 writer 掺新。"""
        if not active_dates:
            return True
        return day < active_dates[-1]

    def _mt_legacy_score_rows(self, biz_date: date) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT * FROM mt_scores WHERE biz_date=?", (biz_date.isoformat(),)
        ).fetchall()
        out: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            try:
                item["payload"] = json.loads(item.get("payload") or "{}")
            except json.JSONDecodeError:
                item["payload"] = {}
            out.append(item)
        return out

    def mt_scores_rows(self, biz_date: date) -> list[dict[str, Any]]:
        published = self._mt_published_snapshot(biz_date)
        if published is not None:
            return published.score_rows
        pending_only = self._mt_publication_pending_only()
        if biz_date.isoformat() in pending_only:
            return []
        active_dates = self._mt_publication_dates()
        if not self._mt_legacy_date_allowed(biz_date.isoformat(), active_dates):
            return []
        return self._mt_legacy_score_rows(biz_date)

    def mt_score_dates(self, *, limit: int = 10, before: date | None = None) -> list[date]:
        """可见评分业务日 (升序)。``before`` 在取数前收口上界，防近日期挤占历史窗口
        （同向 ms/lt 口径，LM-V2-14）。"""
        from my_trader_pkg.intel.mt import publication

        if limit <= 0:
            return []
        active_dates = self._mt_publication_dates(before=before)
        pending_only = self._mt_publication_pending_only(before=before)
        sql = "SELECT DISTINCT biz_date FROM mt_scores"
        params: list[Any] = []
        if before is not None:
            sql += " WHERE biz_date<=?"
            params.append(before.isoformat())
        sql += " ORDER BY biz_date DESC"
        legacy = [str(r["biz_date"]) for r in self._conn.execute(sql, params).fetchall()]
        merged: set[str] = set(active_dates)
        for day in legacy:
            if day in pending_only:
                continue
            if self._mt_legacy_date_allowed(day, active_dates):
                merged.add(day)
        ordered = sorted(merged, reverse=True)[:limit]
        return [date.fromisoformat(r) for r in reversed(ordered)]

    def mt_latest_score(
        self,
        code: str,
        *,
        before: date | None = None,
        written_by: date | None = None,
    ) -> dict[str, Any] | None:
        """最新一期评分 (≤before; 发布日只读 batch, 旧日期按代前窗口回退).

        ``written_by`` = 历史查询的真实提交上界（与 ``lt_latest_score`` 同口径）：
        只认在该日（含）前已发布/写入的数据 —— 发布批按 ``published_at``、legacy
        行按 ``snapshot_at`` 过滤；缺省不设上界（实时/当日读取行为不变）。
        不设上界时，历史回放会读到「业务日相同但写入更晚」的重跑覆盖值。
        """
        cutoff = written_by.isoformat() if written_by is not None else None
        active_dates = self._mt_publication_dates(before=before)
        for day_text in active_dates:
            day = date.fromisoformat(day_text)
            published = self._mt_published_snapshot(day)
            if published is None:
                continue
            if cutoff is not None and str(published.published_at)[:10] > cutoff:
                continue
            for row in published.scores:
                if str(row.get("code")) == code:
                    return dict(row)
        pending_only = self._mt_publication_pending_only(before=before)
        sql = "SELECT * FROM mt_scores WHERE code=?"
        params: list[Any] = [code]
        if before is not None:
            sql += " AND biz_date<=?"
            params.append(before.isoformat())
        if cutoff is not None:
            sql += " AND substr(snapshot_at,1,10)<=?"
            params.append(cutoff)
        sql += " ORDER BY biz_date DESC"
        for row in self._conn.execute(sql, params).fetchall():
            day_text = str(row["biz_date"])[:10]
            if day_text in pending_only:
                continue
            if not self._mt_legacy_date_allowed(day_text, active_dates):
                continue
            item = dict(row)
            try:
                item["payload"] = json.loads(item.get("payload") or "{}")
            except json.JSONDecodeError:
                item["payload"] = {}
            return item
        return None

    def _mt_publication_admission_rows(self, biz_date: date | None) -> list[dict[str, Any]] | None:
        """mt_scan 准入的发布感知读面；返回 None 表示交回 legacy 查询。"""
        from my_trader_pkg.intel.mt import publication

        active_dates = self._mt_publication_dates(before=biz_date)
        pending_only = self._mt_publication_pending_only(before=biz_date)
        if biz_date is not None:
            published = self._mt_published_snapshot(biz_date)
            if published is not None:
                return published.admission_rows
            day = biz_date.isoformat()
            if day in pending_only:
                return []
            if not self._mt_legacy_date_allowed(day, active_dates):
                return []
            return None
        if not active_dates and not pending_only:
            return None
        out: list[dict[str, Any]] = []
        for day_text in reversed(active_dates):
            published = self._mt_published_snapshot(date.fromisoformat(day_text))
            if published is not None:
                out.extend(published.admission_rows)
        earliest = active_dates[-1] if active_dates else ""
        sql = "SELECT * FROM pool_admission_log WHERE pool_layer='mt_scan'"
        params: list[Any] = []
        if earliest:
            sql += " AND biz_date<?"
            params.append(earliest)
        sql += " ORDER BY biz_date, id"
        for row in self._conn.execute(sql, params).fetchall():
            day = str(row["biz_date"])
            if day in pending_only:
                continue
            item = dict(row)
            try:
                item["payload"] = json.loads(item.get("payload") or "{}")
            except json.JSONDecodeError:
                item["payload"] = {}
            out.append(item)
        out.sort(key=lambda item: (str(item.get("biz_date") or ""), int(item.get("id") or 0)))
        return out

    def _mt_publication_admission_dates(self, *, limit: int = 10) -> list[date] | None:
        """mt_scan 准入日期并集；返回 None 表示交回 legacy 查询。"""
        if limit <= 0:
            return []
        active_dates = self._mt_publication_dates()
        pending_only = self._mt_publication_pending_only()
        if not active_dates and not pending_only:
            return None
        # 该入口无 pool_layer 维 (cohort 窗口): 必须并上所有层的旧日期,
        # 否则 mt_watch/mt_core 的窗口会被 mt 发布日裁掉。mt_scan 的
        # “首个 active 之后旧行不可信”由 admission_rows 逐层判定。
        legacy = [
            str(r["biz_date"])
            for r in self._conn.execute(
                "SELECT DISTINCT biz_date FROM pool_admission_log ORDER BY biz_date DESC"
            ).fetchall()
        ]
        merged: set[str] = set(active_dates)
        merged.update(legacy)
        ordered = sorted(merged, reverse=True)[:limit]
        return [date.fromisoformat(r) for r in reversed(ordered)]

    def mt_hypothesis_upsert(
        self,
        hypothesis_id: str,
        code: str,
        thesis: str,
        *,
        catalysts: list[str] | None = None,
        falsify: list[str] | None = None,
        eps_bull: float | None = None,
        eps_neutral: float | None = None,
        eps_bear: float | None = None,
        pe_target: float | None = None,
        pe_bear: float | None = None,
        stop_price: float | None = None,
        horizon_months: int = 18,
        status: str | None = None,
        _commit: bool = True,
    ) -> None:
        """逻辑假设 upsert (EPS 三情景人工录入, 禁止自动预测 — SPEC §6.3).

        status=None (缺省) 时修订保留既有状态 (防人工修订把 falsified 静默
        复活为 active); 新建缺省 active.
        """
        from my_trader_pkg.intel.store import _now_iso

        now = _now_iso()
        existing = self._conn.execute(
            "SELECT status FROM mt_hypotheses WHERE hypothesis_id=?", (hypothesis_id,)
        ).fetchone()
        manual = hypothesis_id.startswith(self.MT_MANUAL_HYPOTHESIS_PREFIX)
        if manual and (existing is not None or status != "draft"):
            raise ValueError("人工假设版本不可覆盖，修订须另起草稿")
        final_status = status or (str(existing["status"]) if existing else "active")
        insert = "INSERT" if manual else "INSERT OR REPLACE"
        self._conn.execute(
            f"{insert} INTO mt_hypotheses(hypothesis_id,code,thesis,catalysts,"
            "falsify,eps_bull,eps_neutral,eps_bear,pe_target,pe_bear,stop_price,"
            "horizon_months,created_at,status) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                hypothesis_id,
                code,
                thesis,
                json.dumps(catalysts or [], ensure_ascii=False, allow_nan=False),
                json.dumps(falsify or [], ensure_ascii=False, allow_nan=False),
                eps_bull,
                eps_neutral,
                eps_bear,
                pe_target,
                pe_bear,
                stop_price,
                horizon_months,
                now,
                final_status,
            ),
        )
        if _commit:
            self._conn.commit()

    def mt_hypothesis_get(self, hypothesis_id: str) -> dict[str, Any] | None:
        row = self._conn.execute(
            "SELECT * FROM mt_hypotheses WHERE hypothesis_id=?", (hypothesis_id,)
        ).fetchone()
        return self._mt_hypothesis_out(row) if row else None

    def mt_hypotheses_list(
        self, *, code: str | None = None, status: str | None = None
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM mt_hypotheses WHERE 1=1"
        params: list[Any] = []
        if code:
            sql += " AND code=?"
            params.append(code)
        if status:
            sql += " AND status=?"
            params.append(status)
        sql += " ORDER BY created_at"
        return [self._mt_hypothesis_out(r) for r in self._conn.execute(sql, params).fetchall()]

    # 两泳道同款 JSON 行转换直接绑定同一实现，保留静态入口。
    _mt_hypothesis_out = staticmethod(_lt_hypothesis_out)

    def mt_hypothesis_set_status(
        self, hypothesis_id: str, status: str, *, _commit: bool = True
    ) -> None:
        with self._immediate_tx() if _commit else nullcontext():
            if hypothesis_id.startswith(self.MT_MANUAL_HYPOTHESIS_PREFIX):
                hypothesis = self.mt_hypothesis_get(hypothesis_id)
                old = hypothesis["status"] if hypothesis else None
                if status == "active" and old != "draft":
                    raise ValueError("只有人工草稿可签认")
                if status != "active" and (
                    old != "active" or status not in {"falsified", "realized", "expired"}
                ):
                    raise ValueError("中线人工假设生命周期结论无效")
                if status != "active" and hypothesis is not None:
                    self.log_admissions(
                        [
                            (
                                cn_trading_day().isoformat(),
                                "mt_hypothesis",
                                hypothesis["code"],
                                f"lifecycle:{hypothesis_id}",
                                "manual_lifecycle",
                                json.dumps({"status": status}, allow_nan=False),
                            )
                        ],
                        _commit=False,
                    )
            self._conn.execute(
                "UPDATE mt_hypotheses SET status=? WHERE hypothesis_id=?", (status, hypothesis_id)
            )

    def mt_hypothesis_receipt(
        self, code: str, decision: str, *, as_of: date
    ) -> dict[str, Any] | None:
        """读取已发生的指定草稿凭据或该股票最后一笔签认凭据。"""
        row = self._conn.execute(
            "SELECT payload FROM pool_admission_log WHERE pool_layer='mt_hypothesis' "
            "AND code=? AND (decision=? OR (? AND decision LIKE 'sign:%')) AND biz_date<=? "
            "ORDER BY biz_date DESC, id DESC LIMIT 1",
            (code, decision, decision == "sign:%", as_of.isoformat()),
        ).fetchone()
        return dict(json.loads(row["payload"])) if row else None

    def mt_signed_hypothesis(
        self, code: str, *, as_of: date, hypothesis_id: str | None = None
    ) -> dict[str, Any] | None:
        """签认凭据绑定版本内容，日回放只读截至当天签过的版本。"""
        decision = "sign:%" if hypothesis_id is None else f"sign:{hypothesis_id}"
        receipt = self.mt_hypothesis_receipt(code, decision, as_of=as_of)
        if receipt is None:
            return None
        hypothesis = receipt["hypothesis"]
        if hypothesis["code"] != code:
            return None
        version = lt_hypothesis_version(hypothesis)
        if version != receipt["version"]:
            return None
        cycle = self.mt_hypothesis_receipt(
            code, f"lifecycle:{hypothesis['hypothesis_id']}", as_of=as_of
        )
        return {
            **hypothesis,
            "status": cycle["status"] if cycle else "active",
            "evidence": receipt["evidence"],
        }

    def mt_hypothesis_review_fit(
        self, code: str, hypothesis_id: str, entered_at: str, *, as_of: date
    ) -> bool | None:
        """复用观察复核审计，按在池段、假设版本和业务日恢复当时结论。"""
        row = self._conn.execute(
            "SELECT payload FROM pool_admission_log "
            "WHERE pool_layer IN ('mt_watch', 'mt_hypothesis_review') "
            "AND code=? AND biz_date<=? AND json_valid(payload) "
            "AND json_extract(payload, '$.review_state.entered_at')=? "
            "AND json_extract(payload, '$.review_state.payload.review_hypothesis_id')=? "
            "ORDER BY biz_date DESC, id DESC LIMIT 1",
            (code, as_of.isoformat(), entered_at, hypothesis_id),
        ).fetchone()
        if row is None:
            return None
        fit = json.loads(row["payload"]).get("fit")
        return fit if isinstance(fit, bool) else None

    def mt_pool_upsert(
        self,
        code: str,
        layer: str,
        *,
        hypothesis_id: str | None = None,
        entered_at: str | None = None,
        entered_ts: str | None = None,
        entry_price: float | None = None,
        next_review: str,
        payload: dict[str, Any] | None = None,
        _commit: bool = True,
    ) -> None:
        """池条目 upsert (code+layer 当前段唯一; 再入时重置 exited_at/exit_reason;
        活跃行缺省 entered_at 时沿用库内入池时刻).

        换段前旧段追加进 mt_pool_entry_segments (LM-08, 保 PIT 成员查询不丢段);
        ``_commit=False`` 由调用方事务统一提交 (mt_core 库与文件同一事务边界)。
        """
        from my_trader_pkg.intel.store import _now_iso

        payload_json = json.dumps(payload or {}, ensure_ascii=False, allow_nan=False)
        row = self._conn.execute(
            "SELECT entered_at, exited_at, entered_ts FROM mt_pool_entries "
            "WHERE code=? AND layer=?",
            (code, layer),
        ).fetchone()
        stamp_now = _now_iso()
        default_ts = entered_at if entered_at and len(entered_at) > 10 else stamp_now
        final_ts = resolve_entered_ts(
            dict(row) if row is not None else None, entered_at, entered_ts, default_ts
        )
        with self._immediate_tx() if _commit else nullcontext():
            now = begin_segment(self._conn, "mt", code, layer, entered_at=entered_at, now=stamp_now)
            self._conn.execute(
                "INSERT OR REPLACE INTO mt_pool_entries(code,layer,hypothesis_id,entered_at,"
                "entered_ts,entry_price,exited_at,exit_reason,next_review,payload) "
                "VALUES(?,?,?,?,?,?,NULL,NULL,?,?)",
                (
                    code,
                    layer,
                    hypothesis_id,
                    now,
                    final_ts,
                    entry_price,
                    next_review,
                    payload_json,
                ),
            )

    def mt_pool_exit(
        self,
        code: str,
        layer: str,
        exit_reason: str,
        *,
        exited_at: str | None = None,
        _commit: bool = True,
    ) -> bool:
        """池条目退出. 返回**是否真的命中行** (rowcount>0), 照 ``lt_pool_exit`` 口径。

        20261003 审计 F-12 (IB-10 同型): 原 UPDATE 无 ``exited_at IS NULL``
        守卫且不返回 rowcount —— 重复/跨日重跑会把已退池行的 exited_at
        漂移到新日期, 且调用方零感知; 只命中**活跃行**, 重复退出诚实地
        返回 False (与 lt 泳道三态一致)。
        """
        from my_trader_pkg.intel.store import _now_iso

        cur = self._conn.execute(
            "UPDATE mt_pool_entries SET exited_at=?, exit_reason=? "
            "WHERE code=? AND layer=? AND exited_at IS NULL",
            (exited_at or _now_iso(), exit_reason, code, layer),
        )
        if _commit:
            self._conn.commit()
        return cur.rowcount > 0

    def mt_pool_entries(
        self,
        *,
        layer: str | None = None,
        active_only: bool = True,
        as_of: date | None = None,
    ) -> list[dict[str, Any]]:
        """池条目查询; ``as_of`` 时点窗口口径同 ``lt_pool_entries`` (含历史段, LM-08).

        不给 ``as_of`` 时只读当前段, 行为与历史版本一致 (生产前向零变化)。
        """
        return pool_entry_rows(self._conn, "mt", layer=layer, active_only=active_only, as_of=as_of)

    def mt_pool_entry_segments(self, *, layer: str | None = None) -> list[dict[str, Any]]:
        """已归档的历史在池段 (LM-08; 不含当前段), 全历史统计 / PIT 序列用."""
        return pool_segment_rows(self._conn, "mt", layer=layer)

    def mt_signal_upsert(
        self,
        biz_date: date,
        code: str,
        signal_type: str,
        *,
        strength: float = 1.0,
        payload: dict[str, Any] | None = None,
    ) -> None:
        """启动信号落库 (SPEC 20260908 §7.2/§7.3): 主键 (biz_date, code,
        signal_type) INSERT OR REPLACE, 同日重跑覆盖不重复 (幂等)."""
        self._conn.execute(
            "INSERT OR REPLACE INTO mt_signals(biz_date,code,signal_type,strength,payload) "
            "VALUES(?,?,?,?,?)",
            (
                biz_date.isoformat(),
                code,
                signal_type,
                strength,
                json.dumps(payload or {}, ensure_ascii=False, allow_nan=False),
            ),
        )
        self._conn.commit()

    def mt_signals_delete(self, biz_date: date, signal_types: list[str]) -> int:
        """按日清理启动信号 (ms_scan 重跑前调用, 2026-09-11 ms 第二轮审计:
        只 upsert 不清理, 信号集收缩时旧行残留会虚增信号命中率分母).

        只删指定 signal_type (ms 四型), 不动 mt 泳道同日信号.
        """
        if not signal_types:
            return 0
        marks = ",".join("?" * len(signal_types))
        cur = self._conn.execute(
            f"DELETE FROM mt_signals WHERE biz_date=? AND signal_type IN ({marks})",  # nosec B608 —— 占位符参数化 (marks 仅由问号占位组成), 非拼接注入
            [biz_date.isoformat(), *signal_types],
        )
        self._conn.commit()
        return cur.rowcount

    def mt_signals_replace(
        self,
        biz_date: date,
        signal_types: list[str],
        signals: list[dict[str, Any]],
        *,
        _commit: bool = True,
    ) -> None:
        """原子替换指定日期和类型的信号。由发布事务调用时交由外层提交。"""
        if not signal_types:
            return
        marks = ",".join("?" * len(signal_types))
        with self._conn if _commit else nullcontext():
            self._conn.execute(
                f"DELETE FROM mt_signals WHERE biz_date=? AND signal_type IN ({marks})",  # nosec B608 —— 占位符参数化 (marks 仅由问号占位组成), 非拼接注入
                [biz_date.isoformat(), *signal_types],
            )
            for sig in signals:
                self._conn.execute(
                    "INSERT OR REPLACE INTO mt_signals(biz_date,code,signal_type,strength,payload) "
                    "VALUES(?,?,?,?,?)",
                    (
                        biz_date.isoformat(),
                        str(sig["code"]),
                        str(sig["signal_type"]),
                        float(sig.get("strength") or 0.0),
                        json.dumps(sig.get("payload") or {}, ensure_ascii=False, allow_nan=False),
                    ),
                )

    def mt_signals_rows(
        self,
        *,
        code: str | None = None,
        signal_type: str | None = None,
        since: date | None = None,
    ) -> list[dict[str, Any]]:
        """启动信号行查询 (验证批信号命中率 §10.1 用): 可按 code/signal_type/
        起始日过滤, payload 已解析; 按 biz_date 升序."""
        sql = "SELECT * FROM mt_signals WHERE 1=1"
        params: list[Any] = []
        if code:
            sql += " AND code=?"
            params.append(code)
        if signal_type:
            sql += " AND signal_type=?"
            params.append(signal_type)
        if since is not None:
            sql += " AND biz_date>=?"
            params.append(since.isoformat())
        sql += " ORDER BY biz_date"
        out: list[dict[str, Any]] = []
        for row in self._conn.execute(sql, params).fetchall():
            item = dict(row)
            try:
                item["payload"] = json.loads(item.get("payload") or "{}")
            except json.JSONDecodeError:
                item["payload"] = {}
            out.append(item)
        return out
