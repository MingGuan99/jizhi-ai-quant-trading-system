"""intel 长线条族 — IntelStore 的 lt 池方法 mixin (P2-17 S2 平移).

唯一消费入口是 :mod:`my_trader_pkg.intel.store` 薄壳, 外部禁止直连本模块.

平移合同 (方案 store_split_plan_20261024.md S2, 逐字平移不改逻辑):
- 模块级 ``_lt_hypothesis_out`` / ``_LT_VERSION_FIELDS`` / ``lt_hypothesis_version``
  随族拆出, 壳 re-export 保持 import 面;
- ``_now_iso`` 时间缝留壳, 调用点函数级经壳延迟导入 (setattr patch 落壳命名空间可见);
- ``self._conn`` / ``self._immediate_tx`` 等由壳内核经 MRO 提供;
- 类级方法缝 (``setattr(IntelStore, ...)``) 落在最终类上, 遮蔽 mixin 同名方法,
  MRO 语义与拆分前一致.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import AbstractContextManager, nullcontext
from datetime import UTC, date, datetime, timedelta
from typing import TYPE_CHECKING, Any, Iterable, Mapping

from my_trader_pkg.intel.store_lt_hypothesis import (
    _LT_VERSION_FIELDS,
    _lt_hypothesis_out,
    lt_hypothesis_version,
)
from my_trader_pkg.intel.store_lt_second_sign import second_signature_status
from my_trader_pkg.intel.store_pool_segments import (
    begin_segment,
    pool_entry_rows,
    pool_segment_rows,
)


_LT_ACTIVE_GENERATION = (
    "(SELECT a.generation FROM lt_score_active a "
    "WHERE a.lane=lt_scores.lane AND a.biz_date=lt_scores.biz_date)"
)


def _lt_score_out(row: sqlite3.Row) -> dict[str, Any]:
    item = dict(row)
    try:
        item["payload"] = json.loads(item.get("payload") or "{}")
    except json.JSONDecodeError:
        item["payload"] = {}
    return item


class StorePoolLtMixin:
    """lt 池方法簇 (原 IntelStore E 簇, 2026-10-24 方案 S2 整体平移)."""

    _conn: sqlite3.Connection

    if TYPE_CHECKING:

        def _immediate_tx(self) -> AbstractContextManager[None]: ...

    # ---- 长线股票池 (SPEC 20260908 §7.2) ----
    def lt_score_upsert(
        self,
        biz_date: date,
        code: str,
        *,
        dims: Mapping[str, float | None],
        total_score: float,
        path_type: str,
        upside: dict[str, float | None],
        payload: dict[str, Any],
        snapshot_at: str | None = None,
        lane: str = "lt_scan",
        generation: int = 0,
    ) -> None:
        """初筛评分快照 upsert (同 biz_date+code 重跑覆盖, 幂等).

        ``snapshot_at`` (pit-repro F-1③ 配套): 显式声明写入时刻 (测试/历史
        回填用 —— 模拟「T 晚批写 T 的评分」); 缺省取当前时刻。生产调用方
        一律不传, 与历史行为一致。
        """
        from my_trader_pkg.intel.store import _now_iso

        now = snapshot_at or _now_iso()
        self._conn.execute(
            "INSERT OR REPLACE INTO lt_scores(lane,biz_date,generation,code,dim_growth,dim_quality,"
            "dim_industry,dim_valuation,dim_position,total_score,path_type,"
            "upside_neutral,upside_bull,downside_bear,payload,snapshot_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                lane,
                biz_date.isoformat(),
                int(generation),
                code,
                dims.get("growth"),
                dims.get("quality"),
                dims.get("industry"),
                dims.get("valuation"),
                dims.get("position"),
                total_score,
                path_type,
                upside.get("neutral"),
                upside.get("bull"),
                upside.get("bear"),
                json.dumps(payload, ensure_ascii=False, allow_nan=False),
                now,
            ),
        )
        self._conn.commit()

    def _lt_active_pointer(self, lane: str, biz_date: date) -> sqlite3.Row | None:
        return self._conn.execute(
            "SELECT lane,biz_date,generation,activated_at,conclusion FROM lt_score_active WHERE lane=? AND biz_date=?",
            (lane, biz_date.isoformat()),
        ).fetchone()

    def lt_scores_rows(
        self, biz_date: date, *, lane: str = "lt_scan", generation: int | None = None
    ) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT * FROM lt_scores WHERE lane=? AND biz_date=? "
            f"AND generation=COALESCE(?, {_LT_ACTIVE_GENERATION}, 0) ORDER BY code",  # nosec B608
            (lane, biz_date.isoformat(), generation),
        )
        return [_lt_score_out(row) for row in rows]

    def lt_score_batch_committed(
        self, lane: str, biz_date: date, *, generation: int | None = None
    ) -> dict[str, Any] | None:
        params: list[Any] = [lane, biz_date.isoformat()]
        sql = (
            "SELECT lane,biz_date,generation,status,created_at,committed_at "
            "FROM lt_score_batches WHERE lane=? AND biz_date=? AND status='committed'"
        )
        if generation is not None:
            sql += " AND generation=?"
            params.append(int(generation))
        sql += " ORDER BY generation DESC LIMIT 1"
        row = self._conn.execute(sql, params).fetchone()
        return dict(row) if row is not None else None

    def lt_score_batch_rows(
        self, lane: str, biz_date: date, *, generation: int | None = None
    ) -> list[dict[str, Any]]:
        committed = self.lt_score_batch_committed(lane, biz_date, generation=generation)
        if committed is None:
            return []
        return self.lt_scores_rows(biz_date, lane=lane, generation=int(committed["generation"]))

    @staticmethod
    def _lt_score_batch_row(
        biz_date: date, row: Mapping[str, Any], *, snapshot_at: str
    ) -> tuple[Any, ...]:
        dims = row.get("dims")
        dims = dims if isinstance(dims, Mapping) else {}
        upside = row.get("upside")
        upside = upside if isinstance(upside, Mapping) else {}
        payload = row.get("payload")
        if isinstance(payload, str):
            try:
                payload = json.loads(payload)
            except json.JSONDecodeError:
                payload = {}
        if not isinstance(payload, Mapping):
            payload = {}
        return (
            biz_date.isoformat(),
            str(row.get("code") or ""),
            row.get("dim_growth", dims.get("growth")),
            row.get("dim_quality", dims.get("quality")),
            row.get("dim_industry", dims.get("industry")),
            row.get("dim_valuation", dims.get("valuation")),
            row.get("dim_position", dims.get("position")),
            row.get("total_score"),
            str(row.get("path_type") or ""),
            upside.get("neutral"),
            upside.get("bull"),
            upside.get("bear"),
            json.dumps(dict(payload), ensure_ascii=False, allow_nan=False),
            str(row.get("snapshot_at") or snapshot_at),
        )

    def lt_score_batch_stage(
        self,
        lane: str,
        biz_date: date,
        generation: int,
        rows: Iterable[Mapping[str, Any]],
        *,
        snapshot_at: str | None = None,
    ) -> int:
        from my_trader_pkg.intel.store import _now_iso

        if not isinstance(lane, str) or not lane.strip():
            raise ValueError("lane 必须为非空字符串")
        if int(generation) < 1:
            raise ValueError("generation 必须为正整数")
        stamp = snapshot_at or _now_iso()
        normalized = [self._lt_score_batch_row(biz_date, row, snapshot_at=stamp) for row in rows]
        codes = [str(value[1]) for value in normalized]
        if any(not code for code in codes):
            raise ValueError("评分批次 code 不能为空")
        if len(codes) != len(set(codes)):
            raise ValueError("评分批次 code 不得重复")
        with self._immediate_tx():
            existing = self._conn.execute(
                "SELECT 1 FROM lt_score_batches WHERE lane=? AND biz_date=? AND generation=? "
                "AND (status='committed' OR committed_at IS NOT NULL)",
                (lane, biz_date.isoformat(), int(generation)),
            ).fetchone()
            if existing is not None:
                raise ValueError("已提交代次不可重新暂存")
            self._conn.execute(
                "INSERT INTO lt_score_batches(lane,biz_date,generation,status,created_at,committed_at) "
                "VALUES(?,?,?,?,?,NULL) ON CONFLICT(lane,biz_date,generation) DO UPDATE SET "
                "status='staging',created_at=excluded.created_at,committed_at=NULL",
                (lane, biz_date.isoformat(), int(generation), "staging", stamp),
            )
            self._conn.execute(
                "DELETE FROM lt_score_staging WHERE lane=? AND biz_date=? AND generation=?",
                (lane, biz_date.isoformat(), int(generation)),
            )
            self._conn.executemany(
                "INSERT INTO lt_score_staging(lane,biz_date,generation,code,dim_growth,dim_quality,"
                "dim_industry,dim_valuation,dim_position,total_score,path_type,upside_neutral,"
                "upside_bull,downside_bear,payload,snapshot_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                [(lane, biz_date.isoformat(), int(generation), *value[1:]) for value in normalized],
            )
        return len(normalized)

    def lt_score_batch_unchanged(
        self,
        lane: str,
        biz_date: date,
        generation: int,
        rows: Iterable[Mapping[str, Any]],
        *,
        snapshot_at: str | None = None,
    ) -> bool:
        """本批业务内容是否与已提交代次逐行等价（忽略写入墙钟；同日同内容重跑不新开代次）。"""

        def _key(value: tuple[Any, ...]) -> tuple[Any, ...]:
            try:
                payload = json.loads(value[12] or "{}")
            except (json.JSONDecodeError, TypeError):
                payload = {}
            return (value[1], *value[2:12], payload)

        incoming = sorted(
            _key(self._lt_score_batch_row(biz_date, row, snapshot_at=snapshot_at or ""))
            for row in rows
        )
        existing = sorted(
            _key((biz_date.isoformat(), *tuple(row)))
            for row in self._conn.execute(
                "SELECT code,dim_growth,dim_quality,dim_industry,dim_valuation,dim_position,"
                "total_score,path_type,upside_neutral,upside_bull,downside_bear,payload,snapshot_at "
                "FROM lt_scores WHERE lane=? AND biz_date=? AND generation=?",
                (lane, biz_date.isoformat(), int(generation)),
            )
        )
        return incoming == existing

    def lt_score_batch_replace(
        self,
        lane: str,
        biz_date: date,
        rows: Iterable[Mapping[str, Any]],
        *,
        generation: int | None = None,
        snapshot_at: str | None = None,
    ) -> int:
        from my_trader_pkg.intel.store import _now_iso

        stamp = snapshot_at or _now_iso()
        values = list(rows)
        day = biz_date.isoformat()
        with self._immediate_tx():
            if generation is None:
                # 幂等判定与写面同在 BEGIN IMMEDIATE 快照内，防并发写者把「内容已变」判成同内容
                committed = self.lt_score_batch_committed(lane, biz_date)
                if committed is not None and self.lt_score_batch_unchanged(
                    lane, biz_date, int(committed["generation"]), values, snapshot_at=stamp
                ):
                    # 同日同内容重跑：沿用当前已提交代次（幂等，零新增行、零代次漂移）
                    return int(committed["generation"])
                current = self._conn.execute(
                    "SELECT COALESCE(MAX(generation),0) FROM lt_score_batches WHERE lane=? AND biz_date=?",
                    (lane, day),
                ).fetchone()[0]
                generation = int(current) + 1
            active = self._lt_active_pointer(lane, biz_date)
            if active is not None and int(generation) <= int(active["generation"]):
                raise ValueError("提交代次必须晚于当前活动代次")
            self.lt_score_batch_stage(lane, biz_date, generation, values, snapshot_at=stamp)
            self._conn.execute(
                "INSERT OR REPLACE INTO lt_scores(lane,biz_date,generation,code,dim_growth,dim_quality,dim_industry,"
                "dim_valuation,dim_position,total_score,path_type,upside_neutral,upside_bull,"
                "downside_bear,payload,snapshot_at) SELECT lane,biz_date,generation,code,dim_growth,dim_quality,"
                "dim_industry,dim_valuation,dim_position,total_score,path_type,upside_neutral,"
                "upside_bull,downside_bear,payload,snapshot_at FROM lt_score_staging "
                "WHERE lane=? AND biz_date=? AND generation=?",
                (lane, day, int(generation)),
            )
            # 活动代次被替代后保留提交时点，历史空批也需要这一凭证。
            self._conn.execute(
                "UPDATE lt_score_batches SET status='aborted' "
                "WHERE lane=? AND biz_date=? AND status='committed'",
                (lane, day),
            )
            # 批次在当前事务提交，回填的快照时点不能提前它的可见时间。
            committed_at = _now_iso()
            self._conn.execute(
                "UPDATE lt_score_batches SET status='committed',committed_at=? "
                "WHERE lane=? AND biz_date=? AND generation=?",
                (committed_at, lane, day, int(generation)),
            )
            conclusion = "empty" if not values else "ok"
            self._conn.execute(
                "INSERT INTO lt_score_active(lane,biz_date,generation,activated_at,conclusion) "
                "VALUES(?,?,?,?,?) ON CONFLICT(lane,biz_date) DO UPDATE SET "
                "generation=excluded.generation,activated_at=excluded.activated_at,"
                "conclusion=excluded.conclusion "
                "WHERE excluded.generation > lt_score_active.generation",
                (lane, day, int(generation), committed_at, conclusion),
            )
            self._conn.execute(
                "UPDATE lt_score_batches SET status='aborted',committed_at=NULL "
                "WHERE lane=? AND biz_date=? AND status='staging' AND generation<>?",
                (lane, day, int(generation)),
            )
            self._conn.execute(
                "DELETE FROM lt_score_staging WHERE lane=? AND biz_date=?",
                (lane, day),
            )
        return int(generation)

    def lt_score_batch_active(self, lane: str, biz_date: date) -> dict[str, Any] | None:
        row = self._lt_active_pointer(lane, biz_date)
        return dict(row) if row is not None else None

    def lt_score_batch_recover(self, lane: str, biz_date: date, generation: int) -> bool:
        row = self._conn.execute(
            "SELECT status FROM lt_score_batches WHERE lane=? AND biz_date=? AND generation=?",
            (lane, biz_date.isoformat(), int(generation)),
        ).fetchone()
        if row is None or str(row["status"]) != "staging":
            return False
        rows = self._conn.execute(
            "SELECT code,dim_growth,dim_quality,dim_industry,dim_valuation,dim_position,"
            "total_score,path_type,upside_neutral,upside_bull,downside_bear,payload,snapshot_at "
            "FROM lt_score_staging WHERE lane=? AND biz_date=? AND generation=? ORDER BY code",
            (lane, biz_date.isoformat(), int(generation)),
        ).fetchall()
        mapped = []
        for raw in rows:
            item = dict(raw)
            item["upside"] = {
                "neutral": item.pop("upside_neutral"),
                "bull": item.pop("upside_bull"),
                "bear": item.pop("downside_bear"),
            }
            mapped.append(item)
        self.lt_score_batch_replace(lane, biz_date, mapped, generation=int(generation))
        return True

    def lt_score_batch_abort(self, lane: str, biz_date: date, generation: int) -> bool:
        """放弃暂存批并回收其行；不会改动已提交评分。"""
        with self._conn:
            cur = self._conn.execute(
                "UPDATE lt_score_batches SET status='aborted' WHERE lane=? AND biz_date=? "
                "AND generation=? AND status='staging'",
                (lane, biz_date.isoformat(), int(generation)),
            )
            self._conn.execute(
                "DELETE FROM lt_score_staging WHERE lane=? AND biz_date=? AND generation=?",
                (lane, biz_date.isoformat(), int(generation)),
            )
        return cur.rowcount == 1

    def lt_score_batch_cleanup(self, *, max_age_seconds: float = 86400.0) -> int:
        """回收陈旧 staging/aborted 批（julianday 按绝对时点比较，CT-5），返回删除的暂存行数。"""
        from my_trader_pkg.intel.store import _now_iso

        try:
            cutoff = (
                datetime.now(UTC) - timedelta(seconds=max(0.0, float(max_age_seconds)))
            ).isoformat(timespec="seconds")
        except (TypeError, ValueError):
            cutoff = _now_iso()
        with self._conn:
            cur = self._conn.execute(
                "DELETE FROM lt_score_staging WHERE (lane,biz_date,generation) IN ("
                "SELECT lane,biz_date,generation FROM lt_score_batches WHERE status!='committed' "
                "AND committed_at IS NULL "
                "AND julianday(created_at) < julianday(?))",
                (cutoff,),
            )
            self._conn.execute(
                "DELETE FROM lt_score_batches WHERE status!='committed' AND committed_at IS NULL "
                "AND julianday(created_at) < julianday(?)",
                (cutoff,),
            )
        return cur.rowcount

    def lt_score_dates(self, *, limit: int = 10, before: date | None = None) -> list[date]:
        """可见评分业务日 (升序)。

        ``before`` 非空时在 SQL 内先按业务日上界过滤再 LIMIT —— 与 ms 同口径。
        先 LIMIT 后过滤会让「新增更近的评分日」把更早的验证窗口整体挤出
        （历史 IC/分型抽检取不到仍在的原快照，LM-V2-14）。
        """
        sql = (
            "SELECT DISTINCT biz_date FROM lt_scores WHERE lane='lt_scan' "
            f"AND generation=COALESCE({_LT_ACTIVE_GENERATION}, 0) "  # nosec B608
        )
        params: list[Any] = []
        if before is not None:
            sql += "AND biz_date<=? "
            params.append(before.isoformat())
        sql += "ORDER BY biz_date DESC LIMIT ?"
        params.append(limit)
        rows = self._conn.execute(sql, params).fetchall()
        return [date.fromisoformat(r["biz_date"]) for r in reversed(rows)]

    def lt_latest_score(
        self,
        code: str,
        *,
        before: date | None = None,
        written_by: date | None = None,
    ) -> dict[str, Any] | None:
        """取不晚于 before 的最近有效评分（日粒度）。

        written_by 同时约束批次提交与行写入日期。按整代确定历史可见性，
        有活动记录的业务日只认已提交代次（含空批）；缺历史提交凭证时不猜测。
        """
        row = self._conn.execute(
            "SELECT * FROM lt_scores WHERE code=:code AND lane='lt_scan' AND biz_date<=:before "
            "AND generation=CASE "  # nosec B608 —— 只插入固定活动代次子查询，输入值全绑定。
            f"WHEN :cutoff IS NULL THEN COALESCE({_LT_ACTIVE_GENERATION}, 0) "
            f"WHEN {_LT_ACTIVE_GENERATION} IS NULL THEN 0 "
            "ELSE (SELECT MAX(b.generation) FROM lt_score_batches b WHERE b.lane=lt_scores.lane "
            "AND b.biz_date=lt_scores.biz_date AND substr(b.committed_at,1,10)<=:cutoff) END "
            "AND (:cutoff IS NULL OR substr(snapshot_at,1,10)<=:cutoff) "
            "ORDER BY biz_date DESC LIMIT 1",
            {
                "code": code,
                "before": (before or date.max).isoformat(),
                "cutoff": written_by.isoformat() if written_by is not None else None,
            },
        ).fetchone()
        return _lt_score_out(row) if row is not None else None

    def lt_hypothesis_upsert(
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
        horizon_months: int = 36,
        status: str | None = None,
        now: str | None = None,
    ) -> None:
        """逻辑假设 upsert (EPS 三情景人工录入, 禁止自动预测 — SPEC §6.3).

        status=None (缺省) 时修订保留既有状态 (防人工修订把 falsified 静默
        复活为 active); 新建缺省 active。
        created_at 同样修订保留 (2026-09-09 #4910 独立审计 P2: 原实现每次
        INSERT OR REPLACE 都写 now, 使建立时点永久丢失、且 lt_hypotheses_list
        的 ORDER BY created_at 会因修订而重排); 修订时点另记 updated_at。
        ``now`` (pit-repro F-1② 配套): 显式声明写入时刻 (测试/历史回填模拟
        「T 日录入的假设」); 缺省取当前时刻, 生产行为不变。
        """
        from my_trader_pkg.intel.store import _now_iso

        now = now or _now_iso()
        existing = self._conn.execute(
            "SELECT status, created_at FROM lt_hypotheses WHERE hypothesis_id=?",
            (hypothesis_id,),
        ).fetchone()
        final_status = status or (str(existing["status"]) if existing else "active")
        created_at = str(existing["created_at"]) if existing else now
        self._conn.execute(
            "INSERT OR REPLACE INTO lt_hypotheses(hypothesis_id,code,thesis,catalysts,"
            "falsify,eps_bull,eps_neutral,eps_bear,pe_target,pe_bear,horizon_months,"
            "created_at,updated_at,status) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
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
                horizon_months,
                created_at,
                now if existing else None,
                final_status,
            ),
        )
        # 版本史追加: 摘要取自落库后回读行（列类型会归一数值），与签署侧
        # ``lt_hypothesis_version`` canonical 口径一致；入参直算会 30 vs 30.0 漂移。
        persisted = self._conn.execute(
            "SELECT * FROM lt_hypotheses WHERE hypothesis_id=?", (hypothesis_id,)
        ).fetchone()
        persisted_row = _lt_hypothesis_out(persisted)
        content = {key: persisted_row.get(key) for key in _LT_VERSION_FIELDS}
        digest = hashlib.sha256(
            json.dumps(
                content, ensure_ascii=False, sort_keys=True, default=str, allow_nan=False
            ).encode("utf-8")
        ).hexdigest()[:8]
        max_v = self._conn.execute(
            "SELECT COALESCE(MAX(version), 0) FROM lt_hypothesis_versions WHERE hypothesis_id=?",
            (hypothesis_id,),
        ).fetchone()[0]
        self._conn.execute(
            "INSERT INTO lt_hypothesis_versions(hypothesis_id,version,changed_at,"
            "eps_bull,eps_neutral,eps_bear,pe_target,pe_bear,status,content_sha8) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                hypothesis_id,
                int(max_v) + 1,
                now,
                eps_bull,
                eps_neutral,
                eps_bear,
                pe_target,
                pe_bear,
                final_status,
                digest,
            ),
        )
        self._conn.commit()

    def lt_hypothesis_get(
        self, hypothesis_id: str, *, as_of: date | None = None
    ) -> dict[str, Any] | None:
        """按 id 取假设; ``as_of`` (pit-repro-20260928 F-1②) 为历史时点口径:

        - 取 ``changed_at <= as_of`` (日粒度, 盘后批语义) 的最新版本行, 用其
          eps/pe/status 覆盖当前行 (历史重放只见当时版本);
        - 版本行路径绑定 ``changed_at`` + ``content_sha8``（双签历史指纹），thesis/
          催化剂/证伪/期限正文不可重建 → 显式未知（``body_unknown``），不拿当前值冒充；
        - 无版本行 (存量旧数据) 且 ``updated_at|created_at <= as_of`` → 当前行
          即当时值 (自 as_of 后零修订, 自证成立);
        - 无版本行且修订时刻晚于 as_of → None (旧值不可证, 诚实缺失)。
        """
        row = self._conn.execute(
            "SELECT * FROM lt_hypotheses WHERE hypothesis_id=?", (hypothesis_id,)
        ).fetchone()
        if row is None:
            return None
        if as_of is not None:
            day = as_of.isoformat()
            vrow = self._conn.execute(
                "SELECT * FROM lt_hypothesis_versions WHERE hypothesis_id=? "
                "AND substr(changed_at,1,10)<=? ORDER BY changed_at DESC, version DESC LIMIT 1",
                (hypothesis_id, day),
            ).fetchone()
            if vrow is not None:
                item = _lt_hypothesis_out(row)
                for key in (
                    "eps_bull",
                    "eps_neutral",
                    "eps_bear",
                    "pe_target",
                    "pe_bear",
                    "status",
                ):
                    item[key] = vrow[key]
                # 双签版本绑定 = 版本行 changed_at + 当时 content_sha8；正文不可重建则显式未知。
                item["updated_at"] = item["created_at"] = vrow["changed_at"]
                item["content_sha8"] = vrow["content_sha8"]
                item["thesis"] = item["horizon_months"] = None
                item["catalysts"] = item["falsify"] = []
                item["body_unknown"] = ["thesis", "catalysts", "falsify", "horizon_months"]
                return item
            stamped = ""
            for key in ("updated_at", "created_at"):
                value = row[key]
                if isinstance(value, str) and value.strip():
                    stamped = value.strip()
                    break
            if not stamped or stamped[:10] > day:
                return None
        return _lt_hypothesis_out(row)

    def lt_hypotheses_list(
        self, *, code: str | None = None, status: str | None = None
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM lt_hypotheses WHERE 1=1"
        params: list[Any] = []
        if code:
            sql += " AND code=?"
            params.append(code)
        if status:
            sql += " AND status=?"
            params.append(status)
        sql += " ORDER BY created_at"
        return [_lt_hypothesis_out(r) for r in self._conn.execute(sql, params).fetchall()]

    def lt_hypothesis_set_status(
        self, hypothesis_id: str, status: str, *, now: str | None = None
    ) -> None:
        """状态变更 (闸相关字段) —— 同步追加版本行 (pit-repro F-1②).

        状态直接决定 inactive_hypothesis 拒绝, 不写版本行会被 as-of 覆盖
        掩盖 (v1 的旧状态倒灌历史重放)。``now`` 同 upsert: 测试/回填声明写时。
        """
        from my_trader_pkg.intel.store import _now_iso

        now = now or _now_iso()
        self._conn.execute(
            "UPDATE lt_hypotheses SET status=? WHERE hypothesis_id=?", (status, hypothesis_id)
        )
        row = self._conn.execute(
            "SELECT * FROM lt_hypotheses WHERE hypothesis_id=?", (hypothesis_id,)
        ).fetchone()
        if row is not None:
            content = {key: row[key] for key in _LT_VERSION_FIELDS}
            digest = hashlib.sha256(
                json.dumps(
                    content, ensure_ascii=False, sort_keys=True, default=str, allow_nan=False
                ).encode("utf-8")
            ).hexdigest()[:8]
            max_v = self._conn.execute(
                "SELECT COALESCE(MAX(version), 0) FROM lt_hypothesis_versions"
                " WHERE hypothesis_id=?",
                (hypothesis_id,),
            ).fetchone()[0]
            self._conn.execute(
                "INSERT INTO lt_hypothesis_versions(hypothesis_id,version,changed_at,"
                "eps_bull,eps_neutral,eps_bear,pe_target,pe_bear,status,content_sha8) "
                "VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    hypothesis_id,
                    int(max_v) + 1,
                    now,
                    row["eps_bull"],
                    row["eps_neutral"],
                    row["eps_bear"],
                    row["pe_target"],
                    row["pe_bear"],
                    status,
                    digest,
                ),
            )
        self._conn.commit()

    def lt_pool_upsert(
        self,
        code: str,
        layer: str,
        *,
        hypothesis_id: str | None = None,
        entered_at: str | None = None,
        next_review: str,
        payload: dict[str, Any] | None = None,
        _commit: bool = True,
    ) -> None:
        """池条目 upsert (code+layer 当前段唯一; 再入时重置 exited_at/exit_reason;
        活跃行缺省 entered_at 时沿用库内入池时刻).

        换段前旧段追加进 lt_pool_entry_segments (LM-08, 保 PIT 成员查询不丢段);
        ``_commit=False`` 由调用方事务统一提交 (lt_core 库与文件同一事务边界)。
        """
        from my_trader_pkg.intel.store import _now_iso

        payload_json = json.dumps(payload or {}, ensure_ascii=False, allow_nan=False)
        with self._immediate_tx() if _commit else nullcontext():
            now = begin_segment(
                self._conn, "lt", code, layer, entered_at=entered_at, now=_now_iso()
            )
            self._conn.execute(
                "INSERT OR REPLACE INTO lt_pool_entries(code,layer,hypothesis_id,entered_at,"
                "exited_at,exit_reason,next_review,payload) VALUES(?,?,?,?,NULL,NULL,?,?)",
                (code, layer, hypothesis_id, now, next_review, payload_json),
            )

    def research_pool_review_update(
        self,
        lane: str,
        expected: dict[str, Any],
        *,
        next_review: str,
        payload: dict[str, Any],
        admission: tuple[str, str, str, str, str, str] | None = None,
    ) -> bool:
        """复核只更新读取时的活跃观察条目；退出、换假设或并发改写后拒绝迟到结果。

        条件更新原子比较候选版本，不使用会清除退出状态的入池 upsert。
        仅写复核字段，保留入场时间、成本和假设身份。
        """
        from my_trader_pkg.intel.store import _now_iso

        statements = {
            "lt": "UPDATE lt_pool_entries SET next_review=?,payload=?",
            "mt": "UPDATE mt_pool_entries SET next_review=?,payload=?",
        }
        statement = statements[lane] + (
            " WHERE code=? AND layer='watch' AND exited_at IS NULL"
            " AND entered_at IS ? AND hypothesis_id IS ? AND next_review IS ? AND payload=?"
        )
        # 决策留痕与到期日同事务提交；日志失败必须连同条目更新一起回滚。
        with self._conn:
            cur = self._conn.execute(
                statement,
                (
                    next_review,
                    json.dumps(payload, ensure_ascii=False, allow_nan=False),
                    expected["code"],
                    expected.get("entered_at"),
                    expected.get("hypothesis_id"),
                    expected.get("next_review"),
                    json.dumps(expected.get("payload") or {}, ensure_ascii=False, allow_nan=False),
                ),
            )
            if cur.rowcount == 1 and admission is not None:
                previous = self._conn.execute(
                    "SELECT decision,reason,payload FROM pool_admission_log "
                    "WHERE biz_date=? AND pool_layer=? AND code=? ORDER BY id DESC LIMIT 1",
                    admission[:3],
                ).fetchone()
                # 相同决定重试不重复计样本；结论改变仍追加，保留历史审计顺序。
                if previous is None or tuple(previous) != admission[3:]:
                    self._conn.execute(
                        "INSERT INTO pool_admission_log"
                        "(biz_date,pool_layer,code,decision,reason,payload,ts) VALUES(?,?,?,?,?,?,?)",
                        (*admission, _now_iso()),
                    )
        return cur.rowcount == 1

    def lt_pool_exit(
        self,
        code: str,
        layer: str,
        exit_reason: str,
        *,
        exited_at: str | None = None,
        _commit: bool = True,
    ) -> bool:
        """池条目退出. 返回**是否真的命中行** (rowcount>0).

        2026-09-09 #4910 独立审计 P2: UPDATE 零行受影响时原实现静默成功,
        调用方 (lt cli exit) 会打印「已退出」并往准入台账写 rejected ——
        对从未入池的标的构成假绿 + 台账污染。调用方必须校验本返回值。
        2026-09-15 增量审计 IB-10: WHERE 补 ``exited_at IS NULL`` —— 只命中
        **活跃行**, 已退出行重复执行不再重写退出时刻/重复登冷却 (record_reentry)
        与准入台账 (append 型, 非幂等); 重复退出诚实地返回 False。
        """
        from my_trader_pkg.intel.store import _now_iso

        cur = self._conn.execute(
            "UPDATE lt_pool_entries SET exited_at=?, exit_reason=? "
            "WHERE code=? AND layer=? AND exited_at IS NULL",
            (exited_at or _now_iso(), exit_reason, code, layer),
        )
        if _commit:
            self._conn.commit()
        return cur.rowcount > 0

    def lt_pool_entries(
        self,
        *,
        layer: str | None = None,
        active_only: bool = True,
        as_of: date | None = None,
    ) -> list[dict[str, Any]]:
        """池条目查询。

        ``as_of`` (pit-repro-20260928 F-1①): 历史 biz_date 时点窗口 ——
        ``entered_at <= as_of`` 且 (未退池 或 ``exited_at > as_of``)。
        给定 ``as_of`` 时窗口语义取代 ``active_only`` 的今日视图
        (今日已退池但当时在池的条目按当时态可见, 历史重放不漏成员);
        不给 ``as_of`` 时行为与历史版本逐字节一致 (生产前向零变化)。
        entered_at/exited_at 为 ISO8601 带时区字符串, 窗口比较取日期前缀。
        LM-08: ``as_of`` 窗口并入 lt_pool_entry_segments 历史段 (再入池不丢上一段)。
        """
        return pool_entry_rows(self._conn, "lt", layer=layer, active_only=active_only, as_of=as_of)

    def lt_pool_entry_segments(self, *, layer: str | None = None) -> list[dict[str, Any]]:
        """已归档的历史在池段 (LM-08; 不含当前段), 全历史统计 / PIT 序列用."""
        return pool_segment_rows(self._conn, "lt", layer=layer)

    def lt_sector_upsert(
        self,
        review_date: date,
        sector_id: str,
        sector_name: str,
        *,
        space_score: float,
        certainty_score: float,
        valuation_score: float,
        composite: float,
        tier: str,
        catalysts: list[str] | None = None,
        notes: str = "",
    ) -> None:
        self._conn.execute(
            "INSERT OR REPLACE INTO lt_sector_ratings(review_date,sector_id,sector_name,"
            "space_score,certainty_score,valuation_score,composite,tier,catalysts,notes) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                review_date.isoformat(),
                sector_id,
                sector_name,
                space_score,
                certainty_score,
                valuation_score,
                composite,
                tier,
                json.dumps(catalysts or [], ensure_ascii=False, allow_nan=False),
                notes,
            ),
        )
        self._conn.commit()

    def lt_sector_ratings(self, review_date: date | None = None) -> list[dict[str, Any]]:
        if review_date is not None:
            rows = self._conn.execute(
                "SELECT * FROM lt_sector_ratings WHERE review_date=?",
                (review_date.isoformat(),),
            ).fetchall()
        else:
            rows = self._conn.execute(
                "SELECT * FROM lt_sector_ratings r WHERE review_date="
                "(SELECT MAX(review_date) FROM lt_sector_ratings)"
            ).fetchall()
        out: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            try:
                item["catalysts"] = json.loads(item.get("catalysts") or "[]")
            except json.JSONDecodeError:
                item["catalysts"] = []
            out.append(item)
        return out

    def lt_sector_ratings_asof(self, as_of: date) -> list[dict[str, Any]]:
        """PIT 取 review_date ≤ as_of 的**最近一期**赛道评级 (无则空).

        与 ``lt_sector_ratings(review_date)`` 的精确匹配语义不同: 评级是季度批
        产物 (1/4/7/10 月 2 日), 周度 lt_scan 的业务日几乎不可能精确命中 ——
        回填/补跑历史日时需要「当时生效的那一期」, 既不能取最新一期
        (前视偏差), 也不能因为精确匹配不中而全缺 (产业维集体 None)。
        """
        rows = self._conn.execute(
            "SELECT * FROM lt_sector_ratings r WHERE review_date="
            "(SELECT MAX(review_date) FROM lt_sector_ratings WHERE review_date<=?)",
            (as_of.isoformat(),),
        ).fetchall()
        out: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            try:
                item["catalysts"] = json.loads(item.get("catalysts") or "[]")
            except json.JSONDecodeError:
                item["catalysts"] = []
            out.append(item)
        return out

    def lt_sector_dates(self, *, limit: int = 10) -> list[date]:
        rows = self._conn.execute(
            "SELECT DISTINCT review_date FROM lt_sector_ratings ORDER BY review_date DESC LIMIT ?",
            (limit,),
        ).fetchall()
        return [date.fromisoformat(r["review_date"]) for r in reversed(rows)]

    # ---- 长线池审批留痕 (SPEC 20260908 §5.3/§8.1, REQ-L-011) ----
    def lt_approval_add(
        self,
        code: str,
        *,
        hypothesis_id: str,
        hypothesis_version: str,
        stage: str,
        decision: str,
        signer: str,
        layer: str = "",
        note: str = "",
        approval_id: str | None = None,
        created_at: str | None = None,
    ) -> str:
        """登记一条审批签 (第一签=研究结论 / 第二签=人工 sign), 返回 approval_id.

        幂等: 同 (code, hypothesis_id, hypothesis_version, stage, decision, signer)
        重复写入**不新增行** (返回既有 id, 保留首次留痕时点) —— 批重跑与人工
        重复点签都不会把审批台账刷成噪声; note 差异同样不覆盖 (如需改写留痕,
        换 decision/signer 或另附说明, 保证「已签即不可静默改写」).
        版本绑定语义见模块函数 ``lt_hypothesis_version``: 绑定旧版本的签,
        在假设修订后一律失效 (调用方经 ``lt_second_signature_ok`` 校验)。
        """
        from my_trader_pkg.intel.store import _now_iso

        if decision not in ("approve", "reject"):
            raise ValueError("decision 须为受控枚举 approve/reject")
        if decision == "reject" and stage == "second" and not str(note or "").strip():
            raise ValueError("第二签 reject 必须在 note 写明拒绝原因")
        existing = self._conn.execute(
            "SELECT approval_id FROM lt_approvals WHERE code=? AND hypothesis_id=? "
            "AND hypothesis_version=? AND stage=? AND decision=? AND signer=?",
            (code, hypothesis_id, hypothesis_version, stage, decision, signer),
        ).fetchone()
        if existing is not None:
            return str(existing["approval_id"])
        now = created_at or _now_iso()
        # approval_id 含 (版本, 登记时点) 摘要: 同码同阶段同署名人的**不同版本**
        # 签不会撞 PK (仅用秒级时点会撞: 修订后同秒重签 → IntegrityError)
        digest = hashlib.sha256(f"{hypothesis_version}|{now}".encode()).hexdigest()[:8]
        aid = approval_id or f"ltapp-{code}-{stage}-{decision}-{signer}-{digest}"
        self._conn.execute(
            "INSERT INTO lt_approvals(approval_id,code,hypothesis_id,hypothesis_version,"
            "layer,stage,decision,signer,note,created_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                aid,
                code,
                hypothesis_id,
                hypothesis_version,
                layer,
                stage,
                decision,
                signer,
                note,
                now,
            ),
        )
        self._conn.commit()
        return aid

    def lt_approvals_list(
        self,
        *,
        code: str | None = None,
        stage: str | None = None,
        hypothesis_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """审批留痕查询 (按登记顺序; code/stage/hypothesis_id 可选过滤)."""
        sql = "SELECT * FROM lt_approvals WHERE 1=1"
        params: list[Any] = []
        if code:
            sql += " AND code=?"
            params.append(code)
        if stage:
            sql += " AND stage=?"
            params.append(stage)
        if hypothesis_id:
            sql += " AND hypothesis_id=?"
            params.append(hypothesis_id)
        sql += " ORDER BY created_at, rowid"
        return [dict(r) for r in self._conn.execute(sql, params).fetchall()]

    def lt_second_signature_status(
        self,
        code: str,
        hypothesis_id: str,
        hypothesis_version: str | None = None,
        *,
        as_of: date | None = None,
    ) -> dict[str, Any]:
        """人工第二签的生效状态与冲突留痕; 判定实体见 store_lt_second_sign。"""
        return second_signature_status(
            self._conn,
            self.lt_hypothesis_get,
            code,
            hypothesis_id,
            hypothesis_version,
            as_of=as_of,
        )

    def lt_second_signature_ok(
        self,
        code: str,
        hypothesis_id: str,
        hypothesis_version: str | None = None,
        *,
        as_of: date | None = None,
    ) -> bool:
        """人工第二签是否齐备且绑定当前版本 (REQ-L-011 转正闸唯一判定).

        = ``lt_second_signature_status(...)["state"] == "approved"``; 同版本
        reject 撤回旧 approve、异签署人冲突置待人工 (LM-N16–N21 形态四)。
        ``as_of`` 为历史时点窗口 (pit-repro-20260928 F-1④): 只认登记日不晚于
        该日的签, 免把之后补签追认到历史回放。
        """
        status = self.lt_second_signature_status(
            code, hypothesis_id, hypothesis_version, as_of=as_of
        )
        return bool(status["ok"])
