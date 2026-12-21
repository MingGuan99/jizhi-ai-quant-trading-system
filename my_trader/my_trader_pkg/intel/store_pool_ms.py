"""intel 中短线股票池族 — IntelStore 的 ms 池方法 mixin (P2-17 S3 平移).

唯一消费入口是 :mod:`my_trader_pkg.intel.store` 薄壳, 外部禁止直连本模块.

平移合同 (方案 store_split_plan_20261024.md S3, 逐字平移不改逻辑):
- ``_now_iso`` 时间缝留壳, 调用点函数级经壳延迟导入 (setattr patch 落壳命名空间可见);
- ``self._conn`` 等由壳内核经 MRO 提供;
- 类级方法缝 (``setattr(IntelStore, ...)``) 落在最终类上, 遮蔽 mixin 同名方法,
  MRO 语义与拆分前一致.
"""

from __future__ import annotations

import hashlib
import json
import logging
import sqlite3
from pathlib import Path
from datetime import date
from typing import TYPE_CHECKING, Any

from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.intel.store_pool_segments import resolve_entered_ts

logger = logging.getLogger(__name__)


def _ms_row_out(row: Any) -> dict[str, Any]:
    """把 ms 业务表原始行转成公开读面: payload 统一解码为对象 (幂等)."""
    item = dict(row)
    payload = item.get("payload")
    if isinstance(payload, dict):
        return item
    try:
        item["payload"] = json.loads(payload or "{}")
    except (json.JSONDecodeError, TypeError):
        item["payload"] = {}
    return item


class StorePoolMsMixin:
    """ms 池方法簇 (原 IntelStore G 簇, 2026-10-24 方案 S3 整体平移)."""

    _conn: sqlite3.Connection

    if TYPE_CHECKING:

        def log_admissions(
            self,
            rows: list[tuple[str, str, str, str, str, str]],
            *,
            _commit: bool = True,
        ) -> int: ...

        def retract_rerun_admissions(
            self,
            biz_date: date,
            pool_layer: str,
            keep_codes: set[str],
            *,
            reason: str,
            trace: dict[str, Any],
            engine: str | None = None,
            _commit: bool = True,
        ) -> list[str]: ...

    # ---- 中短线股票池 (SPEC 20260909 §7.2): 涨停序列 / 评分 / 假设 / 池条目 ----
    def ms_board_series_upsert(
        self,
        biz_date: date,
        code: str,
        *,
        is_limit_up: bool,
        board_count: int,
        limit_pct: float | None = None,
        turnover: float | None = None,
        amount: float | None = None,
        first_seal: str | None = None,
        break_times: int | None = None,
        seal_amount: float | None = None,
        theme_id: str = "",
        payload: dict[str, Any] | None = None,
    ) -> None:
        """涨停序列行 upsert (同 biz_date+code 重跑覆盖, 幂等). 盘中字段
        (first_seal/break_times/seal_amount) 缺席为 None, 诚实降级."""
        self._ms_board_write(
            biz_date,
            code,
            is_limit_up=is_limit_up,
            board_count=board_count,
            limit_pct=limit_pct,
            turnover=turnover,
            amount=amount,
            first_seal=first_seal,
            break_times=break_times,
            seal_amount=seal_amount,
            theme_id=theme_id,
            payload=payload,
        )
        self._conn.commit()

    def _ms_board_write(
        self,
        biz_date: date,
        code: str,
        *,
        is_limit_up: bool,
        board_count: int,
        limit_pct: float | None = None,
        turnover: float | None = None,
        amount: float | None = None,
        first_seal: str | None = None,
        break_times: int | None = None,
        seal_amount: float | None = None,
        theme_id: str = "",
        payload: dict[str, Any] | None = None,
    ) -> None:
        """涨停序列单行 SQL 唯一实现；事务边界由公开写入口负责。"""
        self._conn.execute(
            "INSERT OR REPLACE INTO ms_board_series(biz_date,code,is_limit_up,board_count,"
            "limit_pct,turnover,amount,first_seal,break_times,seal_amount,theme_id,payload) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                biz_date.isoformat(),
                code,
                1 if is_limit_up else 0,
                board_count,
                limit_pct,
                turnover,
                amount,
                first_seal,
                break_times,
                seal_amount,
                theme_id,
                json.dumps(payload or {}, ensure_ascii=False, allow_nan=False),
            ),
        )

    def ms_board_replace(
        self,
        biz_date: date,
        *,
        rows: list[dict[str, Any]],
        _commit: bool = True,
    ) -> None:
        """原子替换当日涨停全量，空批撤回旧行，坏行使整批回滚。"""
        if _commit:
            with self._conn:
                self._ms_board_replace_write(biz_date, rows)
            return
        self._ms_board_replace_write(biz_date, rows)

    def _ms_board_replace_write(self, biz_date: date, rows: list[dict[str, Any]]) -> None:
        self._conn.execute("DELETE FROM ms_board_series WHERE biz_date=?", (biz_date.isoformat(),))
        for row in rows:
            self._ms_board_write(biz_date, **row)

    def _ms_data_root(self) -> Path:
        """data 根 (envelope_relpath 相对基准) = SQLite main 库文件父目录."""
        try:
            rows = self._conn.execute("PRAGMA database_list").fetchall()
        except sqlite3.Error:
            return Path.cwd()
        for row in rows:
            try:
                name = str(row["name"])
                file = str(row["file"] or "")
            except (IndexError, KeyError, TypeError):
                logger.warning("PRAGMA database_list 行不可解析: %r", row)
                continue
            if name == "main" and file:
                return Path(file).resolve().parent
        return Path.cwd()

    def _ms_envelope_relpath(self, path: Path) -> str:
        """envelope 落库路径: 相对 data 根 (A5-09); 不在 data 根内才退回绝对路径."""
        resolved = path.resolve()
        try:
            return str(resolved.relative_to(self._ms_data_root()))
        except ValueError:
            return str(resolved)

    def _ms_envelope_path(self, active: dict[str, Any]) -> Path:
        """active 行的 envelope 实际路径: 新相对路径按 data 根解析, 旧绝对路径兼容."""
        path = Path(str(active.get("envelope_relpath") or ""))
        return path if path.is_absolute() else self._ms_data_root() / path

    def _ms_require_envelope(self, active: dict[str, Any]) -> dict[str, Any]:
        """active 在而 envelope 不可读 = 显式失败 (A5-09), 不再静默 ``[]``."""
        envelope = self._read_ms_generation_envelope(active)
        if is_unknown(envelope):
            raise RuntimeError(
                f"ms active generation envelope 不可读 ({envelope.reason}): "
                f"{active.get('envelope_relpath')}"
            )
        return envelope

    def ms_board_series_rows(self, biz_date: date) -> list[dict[str, Any]]:
        active = self.ms_active_generation(biz_date)
        if active is not None:
            envelope = self._ms_require_envelope(active)
            if isinstance(envelope.get("board_rows"), list):
                return [dict(row) for row in envelope["board_rows"] if isinstance(row, dict)]
            # 合法 envelope 未携带 board_rows = 确定空; 不回退 raw (避免半批暴露)。
            return []
        rows = self._conn.execute(
            "SELECT * FROM ms_board_series WHERE biz_date=?", (biz_date.isoformat(),)
        ).fetchall()
        return [_ms_row_out(row) for row in rows]

    def ms_board_series_dates(self, *, limit: int = 10) -> list[date]:
        rows = self._conn.execute(
            "SELECT DISTINCT biz_date FROM ms_board_series ORDER BY biz_date DESC LIMIT ?", (limit,)
        ).fetchall()
        return [date.fromisoformat(r["biz_date"]) for r in reversed(rows)]

    def ms_score_upsert(
        self,
        biz_date: date,
        code: str,
        *,
        path_type: str,
        dims: dict[str, float | None],
        total_score: float | None,
        upside_u: float | None = None,
        downside_d: float | None = None,
        odds_ratio: float | None = None,
        env_coeff: float = 0.2,
        payload: dict[str, Any],
        engine: str = "board",
        _commit: bool = True,
    ) -> None:
        """初筛评分快照 upsert (同 biz_date+code 重跑覆盖, 幂等).

        ``engine`` 为引擎身份主键维 (board/trend/event; 2026-09-10 补缺: 事件
        脉冲型机械评分与双引擎同日同码各留一行, 互不覆盖)。事件候选走单点
        upsert 而非 ``ms_scores_replace`` 的全量替换 —— 人工通道候选集稀疏,
        「当日无立项」不等于「取数失败」, 不适用空批撤回语义。
        """
        self._ms_score_write(
            biz_date,
            code,
            engine=engine,
            path_type=path_type,
            dims=dims,
            total_score=total_score,
            upside_u=upside_u,
            downside_d=downside_d,
            odds_ratio=odds_ratio,
            env_coeff=env_coeff,
            payload=payload,
        )
        if _commit:
            self._conn.commit()

    def _ms_score_write(
        self,
        biz_date: date,
        code: str,
        *,
        engine: str = "board",
        path_type: str,
        dims: dict[str, float | None],
        total_score: float | None,
        upside_u: float | None = None,
        downside_d: float | None = None,
        odds_ratio: float | None = None,
        env_coeff: float = 0.2,
        payload: dict[str, Any],
    ) -> None:
        """评分单行写入的唯一 SQL；事务提交由公开入口负责。"""
        from my_trader_pkg.intel.store import _now_iso

        if engine not in ("board", "trend", "event"):
            raise ValueError(f"ms 评分 engine 非法: {engine!r}")
        now = _now_iso()
        self._conn.execute(
            "INSERT OR REPLACE INTO ms_scores(biz_date,engine,code,path_type,dim_rhythm,"
            "dim_identity,dim_momentum,dim_catalyst,dim_flow,total_score,upside_u,downside_d,"
            "odds_ratio,env_coeff,payload,snapshot_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                biz_date.isoformat(),
                engine,
                code,
                path_type,
                dims.get("rhythm"),
                dims.get("identity"),
                dims.get("momentum"),
                dims.get("catalyst"),
                dims.get("flow"),
                total_score,
                upside_u,
                downside_d,
                odds_ratio,
                env_coeff,
                json.dumps(payload, ensure_ascii=False, allow_nan=False),
                now,
            ),
        )

    def ms_scores_replace(
        self,
        biz_date: date,
        *,
        engine: str,
        rows: list[dict[str, Any]],
        _commit: bool = True,
    ) -> None:
        """原子替换某日某引擎的评分全量，空批次也撤回旧候选。

        payload.engine 为引擎身份权威；旧数据缺该字段时按 board_leader
        归 board、其余归 trend。旧行无法还原历史引擎身份，只能沿此分型兼容。
        主键含 engine 维 (2026-09-10 修复): 双引擎同码同日各留一行,
        DELETE 只清本引擎行, INSERT OR REPLACE 按 (biz_date, engine, code)
        顶掉同引擎旧行, 不再覆盖另一引擎当日评分。
        """
        if engine not in ("board", "trend"):
            raise ValueError(f"ms 评分 engine 非法: {engine!r}")
        if _commit:
            with self._conn:
                self._ms_scores_replace_write(biz_date, engine, rows)
            return
        self._ms_scores_replace_write(biz_date, engine, rows)

    def _ms_scores_replace_write(
        self, biz_date: date, engine: str, rows: list[dict[str, Any]]
    ) -> None:
        self._conn.execute(
            "DELETE FROM ms_scores WHERE biz_date=? AND COALESCE("
            "CASE WHEN json_valid(payload) THEN json_extract(payload,'$.engine') END,"
            "CASE WHEN path_type='board_leader' THEN 'board' ELSE 'trend' END)=?",
            (biz_date.isoformat(), engine),
        )
        for row in rows:
            score = dict(row)
            score["payload"] = {**score.get("payload", {}), "engine": engine}
            self._ms_score_write(biz_date, engine=engine, **score)

    def ms_publish_batch(
        self,
        biz_date: date,
        *,
        board_rows: list[dict[str, Any]],
        score_rows: list[dict[str, Any]],
        admission_rows: list[tuple[str, str, str, str, str, str]],
        summary_path: Any = None,
        summary_payload: Any = None,
        scan_id: str | None = None,
    ) -> dict[str, Any]:
        """将 MS 板块、评分、准入及可选摘要作为一个批次提交。

        返回本批落库后的板块/评分行 (与公开读面同形, payload 已解码): 代际
        envelope 必须以真实落库行为快照, 不能用写前内存行 —— 后者缺
        biz_date/engine/snapshot_at 等列, 读面按 engine 归因即失明。

        ``scan_id`` 非空 = 本轮板型引擎成功产出新结论 (调用方已过全部前置闸): 同事务
        撤回本业务日板型引擎上一轮 admitted、本轮不再出现的行 (审计 MS-05, 2026-11-24
        用户裁决; 与 BC-05 同写法 ``retract_rerun_admissions``: 原地改写不删行, 留撤回
        时间 / 原 scan_id / 本轮 scan_id / 原因)。趋势/事件引擎与他日的行不动。
        """
        old_summary = None
        summary_target = None
        if summary_path is not None and summary_payload is not None:
            from pathlib import Path

            summary_target = Path(summary_path)
            if summary_target.exists():
                old_summary = summary_target.read_bytes()
        try:
            self._conn.execute("BEGIN")
            self._ms_board_replace_write(biz_date, board_rows)
            self._ms_scores_replace_write(biz_date, "board", score_rows)
            if admission_rows:
                self.log_admissions(admission_rows, _commit=False)
            retracted: list[str] = []
            if scan_id:
                retracted = self._ms_board_rerun_retract(biz_date, admission_rows, scan_id)
            if summary_target is not None:
                from my_trader_pkg.common.atomic_io import atomic_write_json

                atomic_write_json(summary_target, summary_payload)
            self._conn.commit()
        except Exception:
            self._conn.rollback()
            if summary_target is not None:
                try:
                    if old_summary is None:
                        summary_target.unlink(missing_ok=True)
                    else:
                        summary_target.write_bytes(old_summary)
                except OSError as exc:
                    logger.debug("ms 摘要回滚失败 (%r)，保留当前文件", exc)
            raise
        day = biz_date.isoformat()
        return {
            "rerun_retracted": retracted,
            "board_rows": [
                _ms_row_out(row)
                for row in self._conn.execute(
                    "SELECT * FROM ms_board_series WHERE biz_date=?", (day,)
                ).fetchall()
            ],
            "score_rows": [
                _ms_row_out(row)
                for row in self._conn.execute(
                    # board 代际 envelope 只拥有 board 键域；其他引擎同日行由各自读面提供，
                    # 混入会把 trend/event 行重复记为 board（重跑撤回场景会读回旧码）。
                    "SELECT * FROM ms_scores WHERE biz_date=? AND engine='board'",
                    (day,),
                ).fetchall()
            ],
        }

    def _ms_board_rerun_retract(
        self,
        biz_date: date,
        admission_rows: list[tuple[str, str, str, str, str, str]],
        scan_id: str,
    ) -> list[str]:
        """板型引擎同日重跑撤回 (MS-05): 本轮 admitted 码之外的旧板型 admitted 行."""
        import datetime as _dt

        keep = {row[2] for row in admission_rows if row[1] == "ms_scan" and row[3] == "admitted"}
        trace = {
            "retracted_at": _dt.datetime.now(tz=_dt.UTC).isoformat(),
            "scan_id": scan_id,
        }
        return self.retract_rerun_admissions(
            biz_date,
            "ms_scan",
            keep,
            reason="rerun_not_reproduced",
            trace=trace,
            engine="board",
            _commit=False,
        )

    def ms_publish_generation(
        self,
        biz_date: date,
        *,
        envelope_path: Any,
        envelope_payload: dict[str, Any],
        lane: str = "ms",
        engine: str = "board",
        generation_id: int | None = None,
        crash_hook: Any = None,
    ) -> dict[str, Any]:
        """发布 MS 跨表同代 envelope，并 CAS 切换 active pointer。

        旧业务表仍保留；envelope 是 board/scores/admissions 的同代读面。
        文件先经 durable atomic rename，再在 SQLite 事务内切 pointer；崩溃在
        任一步都只保留旧 pointer，重跑可继续生成新代。
        """
        from my_trader_pkg.common.atomic_io import atomic_write_json
        from my_trader_pkg.intel.store import _now_iso

        if not lane or not engine:
            raise ValueError("lane/engine 不能为空")
        day = biz_date.isoformat()
        target = Path(envelope_path)
        payload = dict(envelope_payload)
        with self._conn:
            # 复用已有事务；独立发布先取 SQLite 写锁，再分配代号。
            if not self._conn.in_transaction:
                self._conn.execute("BEGIN IMMEDIATE")
            if generation_id is None:
                row = self._conn.execute(
                    "SELECT COALESCE(MAX(generation_id),0) AS g FROM ms_publication_batches "
                    "WHERE lane=? AND engine=? AND biz_date=?",
                    (lane, engine, day),
                ).fetchone()
                generation_id = int(row["g"] or 0) + 1
            generation_id = int(generation_id)
            if generation_id < 1:
                raise ValueError("generation_id 必须为正整数")
            payload["metadata"] = {
                **dict(payload.get("metadata") or {}),
                "lane": lane,
                "engine": engine,
                "biz_date": day,
                "generation_id": generation_id,
            }
            encoded = json.dumps(
                payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
            )
            manifest_hash = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
            final_path = target.with_name(f"{target.stem}.g{generation_id}{target.suffix}")
            # A5-09: 落库相对 data 根, data 根迁移后仍可解析 (旧绝对路径读侧兼容)。
            stored_relpath = self._ms_envelope_relpath(final_path)
            self._conn.execute(
                "INSERT INTO ms_publication_batches "
                "(lane,engine,biz_date,generation_id,status,manifest_hash,envelope_relpath,envelope_json,created_at,published_at,abort_reason) "
                "VALUES(?,?,?,?,?,?,?,?,?,NULL,'')",
                (
                    lane,
                    engine,
                    day,
                    generation_id,
                    "staging",
                    manifest_hash,
                    stored_relpath,
                    encoded,
                    _now_iso(),
                ),
            )
            if crash_hook is not None:
                crash_hook("after_staging")
            atomic_write_json(final_path, payload, durable=True)
            if crash_hook is not None:
                crash_hook("after_rename")
            self._conn.execute(
                "INSERT INTO ms_publication_active "
                "(lane,engine,biz_date,generation_id,manifest_hash,envelope_relpath,activated_at) "
                "VALUES(?,?,?,?,?,?,?) ON CONFLICT(lane,engine,biz_date) DO UPDATE SET "
                "generation_id=excluded.generation_id,manifest_hash=excluded.manifest_hash, "
                "envelope_relpath=excluded.envelope_relpath,activated_at=excluded.activated_at "
                "WHERE excluded.generation_id > ms_publication_active.generation_id",
                (lane, engine, day, generation_id, manifest_hash, stored_relpath, _now_iso()),
            )
            self._conn.execute(
                "UPDATE ms_publication_batches SET status='published',published_at=? "
                "WHERE lane=? AND engine=? AND biz_date=? AND generation_id=?",
                (_now_iso(), lane, engine, day, generation_id),
            )
            if crash_hook is not None:
                crash_hook("after_pointer")
        return {
            "lane": lane,
            "engine": engine,
            "biz_date": day,
            "generation_id": generation_id,
            "manifest_hash": manifest_hash,
            "envelope_path": str(final_path),
        }

    def ms_active_generation(
        self, biz_date: date, *, lane: str = "ms", engine: str = "board"
    ) -> dict[str, Any] | None:
        row = self._conn.execute(
            "SELECT * FROM ms_publication_active WHERE lane=? AND engine=? AND biz_date=?",
            (lane, engine, biz_date.isoformat()),
        ).fetchone()
        return dict(row) if row is not None else None

    def ms_generation_envelope(
        self, biz_date: date, *, lane: str = "ms", engine: str = "board"
    ) -> dict[str, Any] | None:
        active = self.ms_active_generation(biz_date, lane=lane, engine=engine)
        if active is None:
            return None
        envelope = self._read_ms_generation_envelope(active)
        return None if is_unknown(envelope) else envelope

    def _read_ms_generation_envelope(self, active: dict[str, Any]) -> dict[str, Any] | Unknown:
        path = self._ms_envelope_path(active)
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(payload, dict):
                return Unknown("生效发布内容不是对象")
            metadata = payload.get("metadata")
            if not isinstance(metadata, dict) or (
                metadata.get("lane") != active["lane"]
                or metadata.get("engine") != active["engine"]
                or metadata.get("biz_date") != active["biz_date"]
                or int(metadata.get("generation_id", -1)) != int(active["generation_id"])
            ):
                return Unknown("生效发布身份不匹配")
            encoded = json.dumps(
                payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
            )
            digest = hashlib.sha256(encoded.encode("utf-8")).hexdigest()
        except (OSError, TypeError, ValueError, OverflowError) as exc:
            logger.warning("MS 生效发布无法读取 %s: %s", path, exc)
            return Unknown(str(exc))
        if digest != str(active["manifest_hash"]):
            return Unknown("生效发布摘要不匹配")
        return payload

    def ms_scores_rows(self, biz_date: date) -> list[dict[str, Any]]:
        return self._ms_score_rows_for_day(biz_date)

    def _ms_score_rows_for_day(
        self, biz_date: date, *, code: str | None = None
    ) -> list[dict[str, Any]]:
        day = biz_date.isoformat()
        sql = "SELECT * FROM ms_scores WHERE biz_date=?"
        params = [day]
        if code is not None:
            sql += " AND code=?"
            params.append(code)
        out: list[dict[str, Any]] = []
        active = self.ms_active_generation(biz_date)
        if active is not None:
            # board active 只拥有 board 键域；坏信封也不回退 raw board，其他引擎仍独立有效。
            sql += " AND engine!='board'"
            envelope = self._read_ms_generation_envelope(active)
            score_rows = None if is_unknown(envelope) else envelope.get("score_rows")
            if isinstance(score_rows, list):
                for raw in score_rows:
                    if not isinstance(raw, dict) or (code is not None and raw.get("code") != code):
                        continue
                    row = _ms_row_out(raw)
                    payload = row.get("payload")
                    if not isinstance(payload, dict):
                        payload = {}
                    out.append(
                        {
                            **row,
                            "biz_date": day,
                            "engine": "board",
                            "snapshot_at": row.get("snapshot_at") or active["activated_at"],
                            "payload": {**payload, "engine": "board"},
                        }
                    )
        for row in self._conn.execute(sql, params):
            out.append(_ms_row_out(row))
        return out

    def ms_score_dates(self, *, limit: int = 10, before: date | None = None) -> list[date]:
        sql = "SELECT DISTINCT biz_date FROM ms_scores"
        params: list[Any] = []
        if before is not None:
            sql += " WHERE biz_date<=?"
            params.append(before.isoformat())
        sql += " ORDER BY biz_date DESC LIMIT ?"
        params.append(limit)
        rows = self._conn.execute(sql, params).fetchall()
        return [date.fromisoformat(r["biz_date"]) for r in reversed(rows)]

    def ms_latest_score(
        self, code: str, *, before: date | None = None, path_type: str | None = None
    ) -> dict[str, Any] | None:
        """最新一期评分 (≤before 的最近 biz_date; 周度重评取最近快照, PIT 安全).

        path_type 传入时只在该路径分型内取最新 (双引擎同码同日各留一行,
        2026-09-10 修复: 不传过滤会取到错误引擎的行)。
        """
        # 与按日读取共用引擎归属：board 从 active 读，其他引擎保持自己的评分事实。
        day_sql = (
            "SELECT biz_date FROM (SELECT biz_date FROM ms_scores UNION "
            "SELECT biz_date FROM ms_publication_active WHERE lane='ms' AND engine='board')"
        )
        day_params: list[Any] = []
        if before is not None:
            day_sql += " WHERE biz_date<=?"
            day_params.append(before.isoformat())
        day_sql += " ORDER BY biz_date DESC"
        days = self._conn.execute(day_sql, day_params).fetchall()
        for day_row in days:
            day = date.fromisoformat(str(day_row["biz_date"]))
            matches = [
                row
                for row in self._ms_score_rows_for_day(day, code=code)
                if path_type is None or row.get("path_type") == path_type
            ]
            if matches:
                return max(
                    matches,
                    key=lambda row: (
                        str(row.get("snapshot_at") or ""),
                        row.get("engine") != "board",
                    ),
                )
        return None

    def ms_review_upsert(self, biz_date: date, code: str, *, verdict: dict[str, Any]) -> None:
        """按日保存复核事实；失败只写诊断。A4-05: 有效→有效不覆盖首签。"""
        from my_trader_pkg.intel.store import _now_iso

        if verdict.get("failed") is not True:
            existing = self._conn.execute(
                "SELECT verdict FROM ms_reviews WHERE biz_date=? AND code=?",
                (biz_date.isoformat(), code),
            ).fetchone()
            if existing is not None:
                try:
                    old = json.loads(existing["verdict"])
                except (json.JSONDecodeError, TypeError):
                    logger.warning("既有 ms 复核 verdict 不可解析: %s %s", biz_date, code)
                    old = {}
                if not isinstance(old, dict) or old.get("failed") is not True:
                    logger.warning(
                        "ms 复核首签已存在, 保留不覆盖 (A4-05): %s %s",
                        biz_date,
                        code,
                    )
                    return
        self._conn.execute(
            "INSERT INTO ms_reviews(biz_date,code,verdict,created_at) SELECT ?,?,?,? WHERE ? "
            "ON CONFLICT(biz_date,code) DO UPDATE SET "
            "verdict=excluded.verdict,created_at=excluded.created_at",
            (
                biz_date.isoformat(),
                code,
                json.dumps(verdict, ensure_ascii=False, allow_nan=False),
                _now_iso(),
                verdict.get("failed") is not True,
            ),
        )
        self._conn.commit()

    def ms_latest_review(self, code: str, *, before: date | None = None) -> dict[str, Any] | None:
        """返回截至业务日最新复核事实，历史查询拒绝未来签名。"""
        sql = "SELECT * FROM ms_reviews WHERE code=?"
        params: list[Any] = [code]
        if before is not None:
            sql += " AND biz_date<=?"
            params.append(before.isoformat())
        row = self._conn.execute(sql + " ORDER BY biz_date DESC LIMIT 1", params).fetchone()
        if row is None:
            return None
        item = dict(row)
        try:
            item["verdict"] = json.loads(item["verdict"])
        except (json.JSONDecodeError, TypeError):
            # 坏行降级为空判词 (同文件其它 reader 同款), 不让单行脏数据击穿读取
            item["verdict"] = {}
        return item

    def ms_hypothesis_upsert(
        self,
        hypothesis_id: str,
        code: str,
        path_type: str,
        thesis: str,
        *,
        catalysts: list[str] | None = None,
        falsify: list[str] | None = None,
        board_h_path: int | None = None,
        board_h_now: int | None = None,
        eps_bull: float | None = None,
        eps_neutral: float | None = None,
        eps_bear: float | None = None,
        stop_price: float | None = None,
        horizon_days: int = 60,
        status: str | None = None,
        payload: dict[str, Any] | None = None,
    ) -> None:
        """逻辑假设 upsert (三情景人工录入, 禁止自动预测 — SPEC §6.3).

        status=None 时修订保留既有状态 (防人工修订把 falsified 静默复活);
        新建缺省 active. ``payload`` 存事件型空间参数等结构化扩展字段
        (2026-09-10 ms 泳道补缺, SPEC 20260909 §7.2).
        """
        from my_trader_pkg.intel.store import _now_iso

        now = _now_iso()
        existing = self._conn.execute(
            "SELECT status,created_at FROM ms_hypotheses WHERE hypothesis_id=?", (hypothesis_id,)
        ).fetchone()
        final_status = status or (str(existing["status"]) if existing else "active")
        merged_payload: dict[str, Any] = {}
        try:
            merged_payload = json.loads(
                self._conn.execute(
                    "SELECT payload FROM ms_hypotheses WHERE hypothesis_id=?", (hypothesis_id,)
                ).fetchone()["payload"]
                or "{}"
            )
        except (TypeError, ValueError):
            merged_payload = {}
        merged_payload.update(payload or {})
        self._conn.execute(
            "INSERT OR REPLACE INTO ms_hypotheses(hypothesis_id,code,path_type,thesis,catalysts,"
            "falsify,board_h_path,board_h_now,eps_bull,eps_neutral,eps_bear,stop_price,"
            "horizon_days,created_at,updated_at,status,payload) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                hypothesis_id,
                code,
                path_type,
                thesis,
                json.dumps(catalysts or [], ensure_ascii=False, allow_nan=False),
                json.dumps(falsify or [], ensure_ascii=False, allow_nan=False),
                board_h_path,
                board_h_now,
                eps_bull,
                eps_neutral,
                eps_bear,
                stop_price,
                horizon_days,
                existing["created_at"] if existing else now,
                now if existing else None,
                final_status,
                json.dumps(merged_payload, ensure_ascii=False, allow_nan=False),
            ),
        )
        self._conn.commit()

    def ms_hypothesis_get(self, hypothesis_id: str) -> dict[str, Any] | None:
        row = self._conn.execute(
            "SELECT * FROM ms_hypotheses WHERE hypothesis_id=?", (hypothesis_id,)
        ).fetchone()
        return self._ms_hypothesis_out(row) if row else None

    def ms_hypotheses_list(
        self, *, code: str | None = None, status: str | None = None
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM ms_hypotheses WHERE 1=1"
        params: list[Any] = []
        if code:
            sql += " AND code=?"
            params.append(code)
        if status:
            sql += " AND status=?"
            params.append(status)
        sql += " ORDER BY created_at"
        return [self._ms_hypothesis_out(r) for r in self._conn.execute(sql, params).fetchall()]

    @staticmethod
    def _ms_hypothesis_out(row: Any) -> dict[str, Any]:
        item = dict(row)
        for key in ("catalysts", "falsify"):
            try:
                item[key] = json.loads(item.get(key) or "[]")
            except json.JSONDecodeError:
                item[key] = []
        try:
            item["payload"] = json.loads(item.get("payload") or "{}")
        except json.JSONDecodeError:
            item["payload"] = {}
        return item

    def ms_hypothesis_set_status(self, hypothesis_id: str, status: str) -> None:
        self._conn.execute(
            "UPDATE ms_hypotheses SET status=? WHERE hypothesis_id=?", (status, hypothesis_id)
        )
        self._conn.commit()

    def ms_pool_upsert(
        self,
        code: str,
        layer: str,
        *,
        path_type: str = "",
        hypothesis_id: str | None = None,
        entered_at: str | None = None,
        entry_price: float | None = None,
        next_review: str,
        payload: dict[str, Any] | None = None,
        _commit: bool = True,
    ) -> None:
        """池条目 upsert (code+layer 唯一; 再入时重置 exited_at/exit_reason).
        ``_commit=False`` 供调用方把本写与台账写并入同一事务；单独调用仍即时提交。
        """
        from my_trader_pkg.intel.store import _now_iso

        row = self._conn.execute(
            "SELECT entered_at, exited_at, entered_ts FROM ms_pool_entries "
            "WHERE code=? AND layer=?",
            (code, layer),
        ).fetchone()
        now = entered_at or _now_iso()
        default_ts = entered_at if entered_at and len(entered_at) > 10 else now
        existing = dict(row) if row is not None else None
        final_ts = resolve_entered_ts(existing, entered_at, None, default_ts)
        self._conn.execute(
            "INSERT OR REPLACE INTO ms_pool_entries(code,layer,path_type,hypothesis_id,"
            "entered_at,entered_ts,entry_price,exited_at,exit_reason,next_review,payload) "
            "VALUES(?,?,?,?,?,?,?,NULL,NULL,?,?)",
            (
                code,
                layer,
                path_type,
                hypothesis_id,
                now,
                final_ts,
                entry_price,
                next_review,
                json.dumps(payload or {}, ensure_ascii=False, allow_nan=False),
            ),
        )
        if _commit:
            self._conn.commit()

    def ms_pool_upsert_and_log(
        self,
        code: str,
        layer: str,
        *,
        path_type: str = "",
        hypothesis_id: str | None = None,
        entered_at: str | None = None,
        entry_price: float | None = None,
        next_review: str,
        payload: dict[str, Any] | None = None,
        admission_rows: list[tuple[str, str, str, str, str, str]] | None = None,
    ) -> None:
        """池成员写与准入台账写同一事务 (MS-N07): 台账失败则成员一并回滚,
        人工命令失败时库内保持旧态; 台账自然键幂等, 重试不重复入账."""
        with self._conn:
            self.ms_pool_upsert(
                code,
                layer,
                path_type=path_type,
                hypothesis_id=hypothesis_id,
                entered_at=entered_at,
                entry_price=entry_price,
                next_review=next_review,
                payload=payload,
                _commit=False,
            )
            if admission_rows:
                self.log_admissions(admission_rows, _commit=False)

    def ms_pool_exit(
        self, code: str, layer: str, exit_reason: str, *, exited_at: str | None = None
    ) -> None:
        from my_trader_pkg.intel.store import _now_iso

        # 20261004 24h 审计（#7112 F-12 修复不完整）: 补 ``exited_at IS NULL``
        # 守卫（对齐 lt/mt/st_pool_exit 已修形态）—— 重复/跨日重跑不再把
        # 已退池行的 exited_at 漂移到新日期。
        self._conn.execute(
            "UPDATE ms_pool_entries SET exited_at=?, exit_reason=? "
            "WHERE code=? AND layer=? AND exited_at IS NULL",
            (exited_at or _now_iso(), exit_reason, code, layer),
        )
        self._conn.commit()

    def ms_pool_exit_and_log(
        self,
        code: str,
        layer: str,
        exit_reason: str,
        *,
        exited_at: str,
        admission_biz_date: str,
        admission_reason: str,
        admission_payload: str,
        theme_id: str = "",
        reenterable_at: str | None = None,
    ) -> None:
        """退出 + 冷却 + 台账三写单事务 (2026-09-11 ms 第二轮审计: 原
        ms_pool_exit/record_reentry/log_admissions 各自 commit, 进程中断时
        退出生效但台账缺行、冷却与台账不一致 —— §15-3「三快闸退出枚举 100%
        落台账」要求同事务).

        20261004 24h 审计: 退出 UPDATE 补 ``exited_at IS NULL`` 守卫 ——
        生产主链（ms/cli 四闸）重复/跨日重跑不再漂移已退池行的 exited_at;
        冷却/台账两写在守卫命中 0 行时仍执行（自然键幂等, 不灌水）。
        """
        from my_trader_pkg.intel.store import _now_iso

        with self._conn:
            self._conn.execute(
                "UPDATE ms_pool_entries SET exited_at=?, exit_reason=? "
                "WHERE code=? AND layer=? AND exited_at IS NULL",
                (exited_at, exit_reason, code, layer),
            )
            if reenterable_at is not None:
                self._conn.execute(
                    "INSERT INTO pool_reentry_log(code,theme_id,exit_reason,exited_at,reenterable_at) "
                    "VALUES(?,?,?,?,?) "
                    "ON CONFLICT(code,theme_id,exited_at) DO UPDATE SET "
                    "reenterable_at=MAX(reenterable_at, excluded.reenterable_at), "
                    "exit_reason=CASE WHEN excluded.reenterable_at > reenterable_at "
                    "THEN excluded.exit_reason ELSE exit_reason END",
                    (code, theme_id, exit_reason, exited_at, reenterable_at),
                )
            self._conn.execute(
                "DELETE FROM pool_admission_log "
                "WHERE biz_date=? AND pool_layer=? AND code=? AND decision='rejected'",
                (admission_biz_date, f"ms_{layer}", code),
            )
            self._conn.execute(
                "INSERT INTO pool_admission_log(biz_date,pool_layer,code,decision,reason,payload,ts) "
                "VALUES(?,?,?,?,?,?,?)",
                (
                    admission_biz_date,
                    f"ms_{layer}",
                    code,
                    "rejected",
                    admission_reason,
                    admission_payload,
                    _now_iso(),
                ),
            )
            self._conn.commit()

    def ms_pool_entries(
        self, *, layer: str | None = None, active_only: bool = True
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM ms_pool_entries WHERE 1=1"
        params: list[Any] = []
        if layer:
            sql += " AND layer=?"
            params.append(layer)
        if active_only:
            sql += " AND exited_at IS NULL"
        sql += " ORDER BY layer, entered_at"
        out: list[dict[str, Any]] = []
        for row in self._conn.execute(sql, params).fetchall():
            item = dict(row)
            try:
                item["payload"] = json.loads(item.get("payload") or "{}")
            except json.JSONDecodeError:
                item["payload"] = {}
            out.append(item)
        return out
