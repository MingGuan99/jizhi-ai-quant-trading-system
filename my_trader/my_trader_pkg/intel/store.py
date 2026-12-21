"""intel 存储 — SQLite 单文件 (documents/events/pool/cost/watermarks).

与 v11 §7 数据模型对齐:
- documents: 原始文档 + 规则分类结果 (doc_id 主键天然幂等, INSERT OR IGNORE)
- events: 事件簇 Phase 0 近似为 (标的, event_kind) 键; Phase 1 换 embedding 聚簇
- pool_entries: v7 附录 C 初级池契约字段 (只增不删)
- cost_ledger: LLM 记账先行 (Phase 0 规则版恒为 0 行, schema 就位)
- watermarks: 各源增量水位

WAL 模式; 短命批进程模型 (akshare 孤儿线程免疫, 见 v11 §3.2).
"""

from __future__ import annotations

import hashlib
import json
import math
import re
import sqlite3
import uuid
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any, ClassVar, Literal, Mapping, cast

from my_trader_pkg.intel import theme_intensity_lineage
from my_trader_pkg.intel.store_pool_lt import (
    StorePoolLtMixin,
    _LT_VERSION_FIELDS,
    _lt_hypothesis_out,
    lt_hypothesis_version,
)
from my_trader_pkg.intel.store_pool_mt import StorePoolMtMixin
from my_trader_pkg.intel.store_pool_ms import StorePoolMsMixin
from my_trader_pkg.intel.store_lhb_postmove import ensure_lhb_postmove_schema
from my_trader_pkg.intel.store_policy_turn import ensure_policy_turn_schema
from my_trader_pkg.intel.store_pool_segments import ensure_pool_segment_schema, resolve_entered_ts
from my_trader_pkg.intel.store_schema import _SCHEMA, ensure_schema
from my_trader_pkg.intel.store_support import (
    PoolEntry,
    ST_HYPOTHESIS_STATUSES,
    THEME_MEMBER_DERIVED_RELEVANCE,
    THEME_MEMBER_DERIVED_SEGMENT,
    _FAILED_WINDOW_DAYS,
    _LEGACY_SOURCE_LABEL_SID,
    _LEGACY_URL_SID,
    _MEMBER_BULK_REWRITE_MIN,
    _MEMBER_FORM_DEFAULT_LIMIT,
    _NER_SOURCES,
    _RELEVANCE_FACTOR,
    _THEME_ALIAS_AUTO_SOURCES,
    _finite_member_field,
    _ner_augment_symbols,
    _to_float,
    _to_int,
    _valid_intensity_day,
    effective_source_id,
    insert_document_tracked,
    lhb_reason_window,
    logger,
    member_weight,
    normalize_member_code_forms as _normalize_member_code_forms,
    scan_member_bulk_rewrite,
    scan_member_code_forms,
)


# ---------------------------------------------------------------------------
# bc 泳道准入留痕受控枚举的机械钉（2026-12-02 审计 #8）
# ---------------------------------------------------------------------------
#: bc 只使用这两个 pool_layer（机制 §6.1）；其他泳道不在此扩展。
_BC_POOL_LAYERS: frozenset[str] = frozenset({"bc_scan", "bc_watch"})
#: bc 受控 decision；``retracted_prior#<id>`` 由撤回机制按行号改名归档，单独正则放行。
_BC_ADMISSION_DECISIONS: frozenset[str] = frozenset(
    {"admitted", "rejected", "exited", "pending", "retracted"}
)
_BC_RETRACTED_PRIOR_RE: re.Pattern[str] = re.compile(r"^retracted_prior#\d+$")


def _validate_bc_admission(layer: str, decision: str) -> None:
    """bc 留痕 decision 越界即拒绝（文档 §6.1 受控枚举的机械面）。

    reason 维持文档受控口径（值域宽、部分由消费侧裁决），此处只钉 decision；
    非 bc 泳道不受影响（其余泳道枚举未登记，不代其裁决）。
    """
    if layer not in _BC_POOL_LAYERS:
        return
    if decision in _BC_ADMISSION_DECISIONS or _BC_RETRACTED_PRIOR_RE.match(str(decision)):
        return
    raise ValueError(f"bc 留痕 decision 越界: {decision!r}（layer={layer}）")


# ---------------------------------------------------------------------------
# 归因处理状态 (2026-10-15) —— `doc_attribution_state` 的受控枚举与判据
#
# 受控枚举唯一源在此 (**禁**调用方另造状态字符串字面量); 表 DDL 见 `_SCHEMA`。
# 语义边界 (任务边界: 只治归因补处理, 不改归因算法/词典/题材映射/评分):
#   · `ATTRIBUTION_STATE_DONE` 是「归因**按契约完成**」的唯一事实, **不是**
#     「doc_attribution 有行」—— 噪声过滤与合法零命中同样记 done (doc_attribution
#     零行**不得**判失败, 否则噪声条目会被无限重试);
#   · 可恢复面 = `ATTRIBUTION_STATES_RETRYABLE`; `exhausted` 只**可见**不再自动重试;
#   · 行不存在 = 历史遗留、处理状态未知 ⇒ 不计入任何自动补处理面 (只计数)。
# ---------------------------------------------------------------------------

ATTRIBUTION_STATE_PENDING = "pending"
ATTRIBUTION_STATE_DONE = "done"
ATTRIBUTION_STATE_FAILED = "failed"
ATTRIBUTION_STATE_EXHAUSTED = "exhausted"

#: 状态值域 (写入前校验; 非法即 ValueError —— 与 `ST_HYPOTHESIS_STATUSES` 同纪律)。
ATTRIBUTION_STATES: tuple[str, ...] = (
    ATTRIBUTION_STATE_PENDING,
    ATTRIBUTION_STATE_DONE,
    ATTRIBUTION_STATE_FAILED,
    ATTRIBUTION_STATE_EXHAUSTED,
)

#: 允许被恢复流程**自动**重试的状态 (done 不重加工; exhausted 交人工)。
ATTRIBUTION_STATES_RETRYABLE: tuple[str, ...] = (
    ATTRIBUTION_STATE_PENDING,
    ATTRIBUTION_STATE_FAILED,
)

#: `last_error` 落库上限 (只留类型与摘要, 防长 traceback 撑大状态行)。
_ATTRIBUTION_ERROR_MAX = 200

#: 可恢复状态查询模板 —— `marks` 仅由问号占位组成, 值经 execute 参数绑定;
#: 禁 f-string 拼接 (与 `documents_event_kinds_sql` 同款参数化纪律)。
_ATTRIBUTION_RETRYABLE_SQL = (
    "SELECT s.doc_id FROM doc_attribution_state s "
    "LEFT JOIN documents d ON d.doc_id=s.doc_id WHERE s.status IN ({marks}) "
    "ORDER BY (d.doc_id IS NULL), s.updated_at, s.doc_id LIMIT ?"
)


class _DeferredCommitConnection:
    """``publication_transaction`` 内的连接代理: 提交推迟到事务尾, 其余透传。"""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._real = conn

    def __getattr__(self, name: str) -> Any:
        return getattr(self._real, name)

    def commit(self) -> None:
        """块内写入口的提交不生效, 由事务尾统一提交。"""

    def __enter__(self) -> _DeferredCommitConnection:
        return self

    def __exit__(self, *exc: object) -> Literal[False]:
        return False  # 异常原样上抛, 由外层事务回滚


def read_only_rows(db_path: Path | str, sql: str, params: tuple = ()) -> list[sqlite3.Row]:
    """intel.sqlite 只读查询授权入口 (I 系列收敛, 2026-08-29).

    生产批只读场景免实例化 IntelStore (其 __init__ 带 ensure_schema/_migrate
    写副作用); 短命连接即查即关, 禁写入。schema 知识权威仍是 ensure_schema。
    """
    # 先编码路径中的 URI 保留字符，避免 # 截断 mode=ro。
    conn = sqlite3.connect(Path(db_path).resolve().as_uri() + "?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        return list(conn.execute(sql, params).fetchall())
    finally:
        conn.close()


@contextmanager
def intensity_read_snapshot(conn: sqlite3.Connection) -> Iterator[None]:
    """值、逐日资格共用一个读快照；已有事务仍由调用者持有。"""
    owned = not conn.in_transaction
    if owned:
        conn.execute("BEGIN")
    try:
        yield
    finally:
        if owned:
            conn.rollback()


@contextmanager
def read_only_intensity_snapshot(db_path: Path | str) -> Iterator[sqlite3.Connection]:
    """研究读方只读连接，禁止通过 IntelStore 初始化产生写副作用。"""
    conn = sqlite3.connect(Path(db_path).resolve().as_uri() + "?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        with intensity_read_snapshot(conn):
            yield conn
    finally:
        conn.close()


def intensity_available_at(value: object, as_of: datetime) -> bool:
    """可得时间缺失或非法时，不给精确回放和严格就绪证明。"""
    from my_trader_pkg.common.tz_utils import parse_iso_cn

    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError("as_of 必须是 aware datetime")
    stamp = parse_iso_cn(value) if isinstance(value, str) and len(value) > 10 else None
    return stamp is not None and stamp <= as_of


# ---------------------------------------------------------------------------
# 题材强度截面血缘可用性 (WO-33 下游接线, 2026-11-20)
#
# 主控裁决: 缺失血缘行 = 视为可用 (只有最近 50 天有血缘行, 更早无行不能全废),
# 但必须计数并暴露 `lineage_unknown`; `promotion_eligible=False` 或
# `execution_blocked=True` 的截面不得参与研究/回测/晋级。
# 原因码值域固定, 消费方按串机械判定 (禁另造同义串)。
# ---------------------------------------------------------------------------

LINEAGE_ELIGIBLE = "eligible"
LINEAGE_BLOCKED_BACKFILL = "blocked_backfill"
LINEAGE_BLOCKED_REBUILD = "blocked_rebuild"
LINEAGE_UNKNOWN = "lineage_unknown"
#: 人工通道阻断 (审计 20261124 UP-05 / UP-06): 当日裸跑无题材输入契约 / 来源含人工补跑发布。
#: 此前都落 blocked_backfill, 诊断上与补算混淆; 只拆原因码, 放行判据不变。
LINEAGE_BLOCKED_MANUAL_NO_CONTRACT = "blocked_manual_no_contract"
LINEAGE_BLOCKED_MANUAL_SOURCE = "blocked_manual_source"

#: 固定原因码值域 (与主控裁决口径一致; 新增码须先改裁决).
LINEAGE_REASONS: tuple[str, ...] = (
    LINEAGE_ELIGIBLE,
    LINEAGE_BLOCKED_BACKFILL,
    LINEAGE_BLOCKED_REBUILD,
    LINEAGE_BLOCKED_MANUAL_NO_CONTRACT,
    LINEAGE_BLOCKED_MANUAL_SOURCE,
    LINEAGE_UNKNOWN,
)
#: run_kind → 阻断原因码 (未列出的阻断 run_kind 按补算 blocked_backfill)。
_LINEAGE_BLOCKED_BY_RUN_KIND: dict[str, str] = {
    "rebuild": LINEAGE_BLOCKED_REBUILD,
    "manual_no_contract": LINEAGE_BLOCKED_MANUAL_NO_CONTRACT,
    "manual_source": LINEAGE_BLOCKED_MANUAL_SOURCE,
}

_LINEAGE_ELIGIBILITY_SQL = (
    "SELECT date, run_kind, execution_blocked, promotion_eligible, written_at "
    "FROM theme_intensity_lineage WHERE date IN (SELECT value FROM json_each(?))"
)


def _intensity_publications_by_day(
    conn: sqlite3.Connection, days: Iterable[str]
) -> dict[str, set[str]]:
    """有资格身份的批次名单；空集合表示已绑定但无法证明任何成员。"""
    # 缺表属旧库形态，按“无批次身份”处理；其余 OperationalError 继续上抛。
    # return 放在 except 之外，避免被 fail-open-returns 债务棘轮误计为吞错。
    rows: list[sqlite3.Row] | None = None
    try:
        rows = conn.execute(
            "SELECT p.date, m.theme_id FROM theme_intensity_publication p "
            "LEFT JOIN theme_intensity_publication_member m "
            "ON m.date=p.date AND m.publication_id=p.publication_id "
            "AND length(p.publication_id)>0 "
            "WHERE p.date IN (SELECT value FROM json_each(?))",
            (json.dumps(sorted(set(days)), allow_nan=False),),
        ).fetchall()
    except sqlite3.OperationalError as exc:
        if str(exc) != "no such table: theme_intensity_publication":
            raise
    if rows is None:
        return {}
    known: dict[str, set[str]] = {}
    for row in rows:
        members = known.setdefault(str(row["date"]), set())
        if row["theme_id"] is not None:
            members.add(str(row["theme_id"]))
    return known


def _unpublished_intensity_members(
    conn: sqlite3.Connection, days: Iterable[str]
) -> set[tuple[str, str]]:
    try:
        rows = conn.execute(
            "SELECT date, theme_id FROM theme_intensity_publication_member WHERE publication_id='' "
            "AND date IN (SELECT value FROM json_each(?))",
            (json.dumps(sorted(set(days)), allow_nan=False),),
        ).fetchall()
    except sqlite3.OperationalError as exc:
        if str(exc) != "no such table: theme_intensity_publication_member":
            raise
        return set()
    return {(str(row["date"]), str(row["theme_id"])) for row in rows}


def _intensity_member_verdict(
    row: sqlite3.Row,
    verdict: tuple[bool, str],
    publications: Mapping[str, set[str]],
    unpublished: set[tuple[str, str]],
) -> tuple[bool, str]:
    day, theme_id = str(row["date"]), str(row["theme_id"])
    if verdict[0] and (
        (day, theme_id) in unpublished
        or (day in publications and theme_id not in publications[day])
    ):
        return False, "publication_mismatch"
    return verdict


def _lineage_verdict(row: sqlite3.Row | Mapping[str, Any]) -> tuple[bool, str]:
    """血缘行 → (是否可用, 原因码); 阻断原因按 run_kind 区分补算/重建/人工通道."""
    if bool(row["promotion_eligible"]) and not bool(row["execution_blocked"]):
        return True, LINEAGE_ELIGIBLE
    return False, _LINEAGE_BLOCKED_BY_RUN_KIND.get(str(row["run_kind"]), LINEAGE_BLOCKED_BACKFILL)


def _lineage_rows_by_day(conn: sqlite3.Connection, days: Iterable[str]) -> dict[str, sqlite3.Row]:
    """一日血缘行批量读取; 旧库缺表按「无血缘行」处理 (未知但放行)."""
    wanted = sorted({str(d) for d in days})
    if not wanted:
        return {}
    try:
        rows = conn.execute(
            _LINEAGE_ELIGIBILITY_SQL, (json.dumps(wanted, allow_nan=False),)
        ).fetchall()
    except sqlite3.OperationalError as exc:
        if "no such table" not in str(exc):
            raise
        logger.debug("库内无 theme_intensity_lineage 表, 血缘按未知放行")
        return {}
    return {str(r["date"]): r for r in rows}


def read_lineage_eligibility(
    db_path: Path | str, days: Iterable[str], *, connection: sqlite3.Connection | None = None
) -> dict[str, tuple[bool, str]]:
    """只读口径的逐日血缘判定 (缺表/缺行 → (True, lineage_unknown)).

    供无 IntelStore 实例的取数层 (回测接口 / 研究聚合) 复用同一判据,
    避免各调用方各写一份「promotion_eligible + execution_blocked」判断。
    """
    wanted = sorted({str(d) for d in days})
    if not wanted:
        return {}
    if connection is None:
        with read_only_intensity_snapshot(db_path) as conn:
            return read_lineage_eligibility(db_path, wanted, connection=conn)
    found = _lineage_rows_by_day(connection, wanted)
    publications = _intensity_publications_by_day(connection, wanted)
    unpublished = _unpublished_intensity_members(connection, wanted)
    # 不以更早的截面替代指定日；已绑定日必须有对应同批事实。
    constrained = set(publications) | {day for day, _ in unpublished}
    valid_days = set()
    if constrained:
        for row in connection.execute(
            "SELECT date, theme_id FROM theme_intensity "
            "WHERE date IN (SELECT value FROM json_each(?))",
            (json.dumps(sorted(constrained), allow_nan=False),),
        ):
            if _intensity_member_verdict(row, (True, LINEAGE_ELIGIBLE), publications, unpublished)[
                0
            ]:
                valid_days.add(str(row["date"]))
    verdicts = {}
    for day in wanted:
        verdict = _lineage_verdict(found[day]) if day in found else (True, LINEAGE_UNKNOWN)
        if verdict[0] and day in constrained and day not in valid_days:
            verdict = (False, "publication_mismatch")
        verdicts[day] = verdict
    return verdicts


def read_intensity_day_eligibility(db_path: Path | str, day: str | date) -> tuple[bool, str]:
    """单日只读血缘判定: (是否可用, 原因码); 缺血缘行按可用放行 (lineage_unknown)."""
    iso = day.isoformat() if isinstance(day, date) else str(day)
    return read_lineage_eligibility(db_path, (iso,))[iso]


def read_published_intensity_day(
    db_path: Path | str, day: str | date
) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    """以一个快照只返回该日当前正式发布的绑定成员和原始血缘。"""
    iso = day.isoformat() if isinstance(day, date) else str(day)
    with read_only_intensity_snapshot(db_path) as conn:
        published = _intensity_publications_by_day(conn, (iso,)).get(iso, set())
        if not published:
            return [], None
        lineage = theme_intensity_lineage.read(conn, iso)
        if lineage is None or not _lineage_verdict(lineage)[0]:
            return [], lineage
        rows = conn.execute(
            "SELECT * FROM theme_intensity WHERE date=? "
            "AND theme_id IN (SELECT value FROM json_each(?)) "
            "ORDER BY composite DESC,theme_id",
            (iso, json.dumps(sorted(published), allow_nan=False)),
        ).fetchall()
        return [dict(row) for row in rows], lineage


# ---------------------------------------------------------------------------
# P2-38: Web 只读路由的短命只读入口（禁实例化 IntelStore）
#
# 公开 GET 每请求构造 IntelStore 会在事件循环里跑 connect / PRAGMA WAL /
# busy_timeout=30s / ensure_schema / 若干 BEGIN IMMEDIATE 迁移 —— 采集写批持锁时
# 实测阻塞 ~1.3s，同 loop 的其它请求（含 /api/health）一起冻结。以下入口复用
# read_only_rows 的 mode=ro 短命连接；SQL 常量与行映射与 IntelStore 方法单源共用
# （禁第二份实现，见 .trae/rules/authority_sources.md）。
# ---------------------------------------------------------------------------

THEMES_SELECT_SQL = "SELECT * FROM themes"
THEMES_ORDER_BY_SQL = " ORDER BY name"
_THEMES_WITH_GRADE_SQL = (
    "SELECT t.*, i.grade FROM themes AS t LEFT JOIN theme_intensity AS i "
    "ON i.theme_id=t.theme_id AND i.date=t.intensity_date"
)
THEME_DETAIL_SQL = "SELECT * FROM themes WHERE theme_id=?"
THEME_MEMBERS_SQL = "SELECT * FROM theme_members WHERE theme_id=?"
THEME_MEMBERS_ACTIVE_SQL = " AND status='active'"
THEME_MEMBERS_ORDER_BY_SQL = " ORDER BY relevance DESC, code"
THEME_ALIASES_SQL = "SELECT * FROM theme_aliases"
THEME_ALIASES_BY_THEME_SQL = "SELECT * FROM theme_aliases WHERE theme_id=?"
THEME_RELATIONS_SQL = "SELECT * FROM theme_relations"
THEME_RELATIONS_BY_THEME_SQL = "SELECT * FROM theme_relations WHERE left_theme=? OR right_theme=?"
_THEME_RELATIONS_WITH_NEIGHBOR_SQL = (
    "SELECT r.*, t.status AS neighbor_status FROM theme_relations AS r "
    "LEFT JOIN themes AS t ON t.theme_id=CASE WHEN r.left_theme=? THEN r.right_theme "
    "ELSE r.left_theme END WHERE r.left_theme=? OR r.right_theme=?"
)
THEME_INTENSITY_SQL = "SELECT * FROM theme_intensity WHERE theme_id=? ORDER BY date DESC"
ST_HYPOTHESES_SQL = "SELECT * FROM st_hypotheses"
ST_HYPOTHESES_ORDER_BY_SQL = " ORDER BY created_at, hypothesis_id"
ST_HYPOTHESIS_STATUS_LOG_SQL = "SELECT * FROM st_hypothesis_status_log"
ST_HYPOTHESIS_STATUS_LOG_ORDER_BY_SQL = " ORDER BY hypothesis_id, id"


def intensity_readiness_report(
    store: IntelStore,
    *,
    required_days: int,
    as_of: datetime | None = None,
    theme_ids: list[str] | None = None,
) -> dict[str, Any]:
    """严格就绪只计有资格证明且截点可见的交易日，旧件权限单列。"""
    from collections import Counter

    from my_trader_pkg.common.tz_utils import as_cn, now_cn
    from my_trader_pkg.intel.source_quality_calendar import proven_trading_day

    cutoff = as_of if as_of is not None else now_cn()
    if cutoff.tzinfo is None or cutoff.utcoffset() is None:
        raise ValueError("as_of 必须是 aware datetime")
    cutoff_day = as_cn(cutoff).date()
    with intensity_read_snapshot(store._conn):
        rows = store._conn.execute(
            "SELECT date, theme_id, snapshot_at FROM theme_intensity "
            "WHERE (? IS NULL OR theme_id IN (SELECT value FROM json_each(?))) ORDER BY date",
            (None if theme_ids is None else 1, json.dumps(theme_ids or [], allow_nan=False)),
        ).fetchall()
        by_day: dict[str, list[Any]] = {}
        for row in rows:
            by_day.setdefault(str(row["date"]), []).append(row)
        lineage_rows = _lineage_rows_by_day(store._conn, by_day)
        publications = _intensity_publications_by_day(store._conn, by_day)
        counts: Counter[str] = Counter()
        proven_dates: list[str] = []
        for day, facts in by_day.items():
            lineage_row = lineage_rows.get(day)
            # 日级阻断优先，不能由同日另一条晚到/早到事实覆盖。
            if lineage_row is not None:
                eligible, reason = _lineage_verdict(lineage_row)
                if not eligible:
                    counts[reason] += 1
                    continue
            try:
                parsed_day = date.fromisoformat(day)
                if parsed_day > cutoff_day:
                    counts["future_business_day"] += 1
                    continue
                trading = proven_trading_day(parsed_day)
            except (ValueError, RuntimeError, OSError):
                counts["calendar_unknown"] += 1
                continue
            if not trading:
                counts["non_trading_day"] += 1
                continue
            if not any(intensity_available_at(row["snapshot_at"], cutoff) for row in facts):
                counts["fact_not_available"] += 1
                continue
            if lineage_row is None:
                counts["lineage_unknown"] += 1
                continue
            if not intensity_available_at(lineage_row["written_at"], cutoff):
                counts["lineage_not_available"] += 1
                continue
            if day not in publications:
                counts["publication_unknown"] += 1
                continue
            if not any(
                intensity_available_at(row["snapshot_at"], cutoff)
                and str(row["theme_id"]) in publications[day]
                for row in facts
            ):
                counts["publication_mismatch"] += 1
                continue
            proven_dates.append(day)
    proven = len(proven_dates)
    legacy = counts["lineage_unknown"]
    blocked = counts["publication_mismatch"] + sum(
        counts[reason] for reason in LINEAGE_REASONS if reason.startswith("blocked_")
    )
    return {
        "table": "theme_intensity",
        "sample_days": proven,
        "raw_days": len(by_day),
        "eligible_days": proven,
        "eligible_proven_days": proven,
        "eligible_by_legacy_days": legacy,
        "blocked_days": blocked,
        "lineage_unknown_days": legacy,
        "exclusion_reasons": dict(counts),
        "as_of": cutoff.isoformat(),
        "theme_ids": theme_ids,
        "required_days": required_days,
        "met": proven >= required_days,
        "gap_days": max(0, required_days - proven),
        "total_rows": len(rows),
        "first_date": min(by_day) if by_day else None,
        "last_date": max(by_day) if by_day else None,
        "eligible_first_date": proven_dates[0] if proven_dates else None,
        "eligible_last_date": proven_dates[-1] if proven_dates else None,
    }


def _theme_row(row: sqlite3.Row | dict[str, Any], *, strict: bool = False) -> dict[str, Any]:
    """themes 行映射（keywords JSON 解析；IntelStore 与只读入口共用）。

    J4 切片6 (D-02, 2026-10-25): 库内历史坏行（keywords 非法 JSON）旧实现直接抛
    JSONDecodeError（ValueError 子类）→ 列表/计数路由只捕 (sqlite3.Error, OSError)
    未捕获，整个题材列表 500。现按同文件 ``_st_hypothesis_row`` 口径单行降级为
    空列表并留 WARNING（不静默，upstream_parse_zero_guard 精神：无效值降级必须
    留痕），坏行不再毁掉整表。
    """
    d = dict(row)
    raw = d.get("keywords") or "[]"
    try:
        d["keywords"] = json.loads(raw)
    except (TypeError, ValueError):
        if strict:
            raise
        logger.warning(
            "themes 行 %r keywords 非法 JSON (%r)，降级为空列表",
            d.get("theme_id"),
            str(raw)[:32],
        )
        d["keywords"] = []
    return d


def _valid_intensity_view(
    row: dict[str, Any], history_provider: Callable[[], list[dict[str, Any]]]
) -> dict[str, Any]:
    """读取视图修复：非法 intensity_date 时回退到最近一次有效强度（单例实现）。

    history_provider 延迟到确实需要时才查询（两条读取路径各自提供连接）。
    """
    stamp = str(row.get("intensity_date") or "")
    if stamp and not _valid_intensity_day(stamp):
        history = history_provider()
        row["intensity"] = history[0]["composite"] if history else 0.0
        row["intensity_date"] = history[0]["date"] if history else ""
        if "grade" in row:
            row["grade"] = history[0]["grade"] if history else None
    return row


def _theme_member_row(row: sqlite3.Row | dict[str, Any], *, strict: bool = False) -> dict[str, Any]:
    d = dict(row)
    raw = d.get("evidence") or "[]"
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError):
        if strict:
            raise
        logger.warning(
            "theme_members 行 evidence 非法 JSON (%r/%r)，降级为空列表",
            d.get("theme_id"),
            d.get("code"),
        )
        parsed = []
    if strict and not isinstance(parsed, list):
        raise ValueError("题材成分证据必须为数组")
    d["evidence"] = parsed if isinstance(parsed, list) else []
    return d


def _intensity_series_rows(
    rows: list[sqlite3.Row],
    *,
    limit: int,
    eligibility: Mapping[str, tuple[bool, str]],
    invalid_blocks: set[str] | None = None,
    publications: Mapping[str, set[str]] | None = None,
    unpublished: set[tuple[str, str]] | None = None,
) -> list[dict[str, Any]]:
    """强度曲线行映射 + 非法日过滤 + 上限 + 逐行血缘标记 (两入口共用).

    `promotion_eligible` / `lineage_reason` 让纯展示面能看出该行来自补算/重建
    截面, 也让多日聚合消费方据此排除不可用日 (缺失血缘 = 可用 + lineage_unknown)。
    """
    out: list[dict[str, Any]] = []
    for r in rows:
        day = str(r["date"])
        if not _valid_intensity_day(day):
            if invalid_blocks is not None:
                invalid_blocks.add("intensity_series")
            continue
        x = dict(r)
        try:
            x["meta"] = json.loads(x["meta"] or "{}")
        except (TypeError, ValueError):
            if invalid_blocks is None:
                raise
            invalid_blocks.add("intensity_series")
            continue
        x["promotion_eligible"], x["lineage_reason"] = _intensity_member_verdict(
            r,
            eligibility.get(day, (True, LINEAGE_UNKNOWN)),
            publications or {},
            unpublished or set(),
        )
        out.append(x)
        if len(out) >= max(1, min(limit, 120)):
            break
    return out


def _st_hypothesis_row(row: sqlite3.Row | dict[str, Any]) -> dict[str, Any]:
    """st_hypotheses 行映射（catalysts/falsify JSON 解析；单例实现）。"""
    item = dict(row)
    for key in ("catalysts", "falsify"):
        try:
            item[key] = json.loads(item.get(key) or "[]")
        except json.JSONDecodeError:
            item[key] = []
    return item


def _decode_theme_rows(
    rows: list[sqlite3.Row],
    decode: Callable[..., dict[str, Any]],
    block: str,
    invalid_blocks: set[str] | None,
) -> list[dict[str, Any]]:
    if invalid_blocks is None:
        return [decode(row) for row in rows]
    out = []
    for row in rows:
        try:
            out.append(decode(row, strict=True))
        except (TypeError, ValueError):
            invalid_blocks.add(block)
    return out


def read_themes(
    db_path: Path | str,
    *,
    status: str | None = None,
    invalid_blocks: set[str] | None = None,
    include_grade: bool = False,
) -> list[dict[str, Any]]:
    """题材列表只读装载。显式等级只连接题材所列强度日期对应的行情记录。"""
    sql = _THEMES_WITH_GRADE_SQL if include_grade else THEMES_SELECT_SQL
    params: tuple[Any, ...] = ()
    if status:
        sql += " WHERE t.status=?" if include_grade else " WHERE status=?"
        params = (status,)
    rows = read_only_rows(db_path, sql + THEMES_ORDER_BY_SQL, params)
    return [
        _valid_intensity_view(
            row,
            partial(
                read_intensity_series,
                db_path,
                row["theme_id"],
                limit=1,
                invalid_blocks=invalid_blocks,
            ),
        )
        for row in _decode_theme_rows(rows, _theme_row, "themes", invalid_blocks)
    ]


def read_theme_detail(
    db_path: Path | str, theme_id: str, *, invalid_blocks: set[str] | None = None
) -> dict[str, Any] | None:
    """主题详情元信息只读装载（缺失返回 None，与 IntelStore.theme_detail 同语义）。"""
    rows = _decode_theme_rows(
        read_only_rows(db_path, THEME_DETAIL_SQL, (theme_id,)), _theme_row, "theme", invalid_blocks
    )
    if not rows:
        return None
    return _valid_intensity_view(
        rows[0],
        lambda: read_intensity_series(db_path, theme_id, limit=1, invalid_blocks=invalid_blocks),
    )


def read_theme_members(
    db_path: Path | str,
    theme_id: str,
    *,
    include_removed: bool = False,
    invalid_blocks: set[str] | None = None,
) -> list[dict[str, Any]]:
    """题材成分只读装载（evidence JSON 解析；默认只取 active，同 store 口径）。"""
    sql = THEME_MEMBERS_SQL
    if not include_removed:
        sql += THEME_MEMBERS_ACTIVE_SQL
    rows = read_only_rows(db_path, sql + THEME_MEMBERS_ORDER_BY_SQL, (theme_id,))
    return _decode_theme_rows(rows, _theme_member_row, "members", invalid_blocks)


def read_theme_aliases(db_path: Path | str, theme_id: str | None = None) -> list[dict[str, Any]]:
    if theme_id:
        rows = read_only_rows(db_path, THEME_ALIASES_BY_THEME_SQL, (theme_id,))
    else:
        rows = read_only_rows(db_path, THEME_ALIASES_SQL)
    return [dict(r) for r in rows]


def read_theme_relations(
    db_path: Path | str, theme_id: str | None = None, *, include_neighbor: bool = False
) -> list[dict[str, Any]]:
    if theme_id and include_neighbor:
        rows = read_only_rows(
            db_path, _THEME_RELATIONS_WITH_NEIGHBOR_SQL, (theme_id, theme_id, theme_id)
        )
    elif theme_id:
        rows = read_only_rows(db_path, THEME_RELATIONS_BY_THEME_SQL, (theme_id, theme_id))
    else:
        rows = read_only_rows(db_path, THEME_RELATIONS_SQL)
    return [dict(r) for r in rows]


def read_intensity_series(
    db_path: Path | str, theme_id: str, *, limit: int = 30, invalid_blocks: set[str] | None = None
) -> list[dict[str, Any]]:
    with read_only_intensity_snapshot(db_path) as conn:
        rows = conn.execute(THEME_INTENSITY_SQL, (theme_id,)).fetchall()
        eligibility = read_lineage_eligibility(
            db_path, (str(r["date"]) for r in rows), connection=conn
        )
        days = {str(r["date"]) for r in rows}
        publications = _intensity_publications_by_day(conn, days)
        unpublished = _unpublished_intensity_members(conn, days)
    return _intensity_series_rows(
        rows,
        limit=limit,
        eligibility=eligibility,
        invalid_blocks=invalid_blocks,
        publications=publications,
        unpublished=unpublished,
    )


def read_theme_detail_bundle(
    db_path: Path | str, theme_id: str, *, invalid_blocks: set[str] | None = None
) -> dict[str, Any]:
    """主题详情读模型：一次线程卸载内取齐 5 块（端点只做一次 to_thread）。"""
    theme = read_theme_detail(db_path, theme_id, invalid_blocks=invalid_blocks)
    if invalid_blocks is not None and theme is None and "theme" not in invalid_blocks:
        return {
            "theme": None,
            "members": [],
            "intensity_series": [],
            "relations": [],
            "aliases": [],
        }
    return {
        "theme": theme,
        "members": read_theme_members(db_path, theme_id, invalid_blocks=invalid_blocks),
        "intensity_series": read_intensity_series(
            db_path, theme_id, limit=30, invalid_blocks=invalid_blocks
        ),
        "relations": read_theme_relations(
            db_path, theme_id, include_neighbor=invalid_blocks is not None
        ),
        "aliases": read_theme_aliases(db_path, theme_id),
    }


def read_st_hypotheses_rows(
    db_path: Path | str, *, status: str | None = None
) -> list[dict[str, Any]]:
    """st 逻辑假设只读装载（与 IntelStore.st_hypotheses_rows 同 SQL / 同 JSON 解析）."""
    sql = ST_HYPOTHESES_SQL
    params: list[Any] = []
    if status is not None:
        sql += " WHERE status=?"
        params.append(status)
    rows = read_only_rows(db_path, sql + ST_HYPOTHESES_ORDER_BY_SQL, tuple(params))
    return [_st_hypothesis_row(r) for r in rows]


def read_st_hypothesis_status_log_rows(
    db_path: Path | str, hypothesis_id: str | None = None
) -> list[dict[str, Any]]:
    """st 假设状态台账只读装载（与 IntelStore.st_hypothesis_status_log_rows 同 SQL）."""
    sql = ST_HYPOTHESIS_STATUS_LOG_SQL
    params: list[Any] = []
    if hypothesis_id is not None:
        sql += " WHERE hypothesis_id=?"
        params.append(hypothesis_id)
    rows = read_only_rows(db_path, sql + ST_HYPOTHESIS_STATUS_LOG_ORDER_BY_SQL, tuple(params))
    return [dict(r) for r in rows]


def _payload_scan_id(raw: Any) -> str:
    """准入载荷里的 ``scan_id`` (撤回留痕的原轮次); 不可解析/缺键记空串."""
    try:
        data = json.loads(raw or "{}")
    except (TypeError, json.JSONDecodeError):
        data = None
    return str(data.get("scan_id") or "") if isinstance(data, dict) else ""


def _payload_doc(raw: Any) -> dict[str, Any] | None:
    """准入载荷 JSON 解析为 dict; 不可解析/非对象返回 None（不猜）。"""
    try:
        data = json.loads(raw or "{}")
    except (TypeError, json.JSONDecodeError):
        data = None
    return data if isinstance(data, dict) else None


def _payload_engines(document: dict[str, Any]) -> set[str]:
    """准入载荷的引擎归因集合 (CT-2): 优先 ``engines``, 回退单引擎 ``engine`` 键.

    2026-12-01 前写入的行只有 ``engine`` (最后写引擎)，按 ``{engine}`` 兼容读取；
    新行由 ``log_admissions`` 合并为 ``engines`` 集合并保留 ``engine`` 作最后写方归因。
    """
    raw = document.get("engines")
    if isinstance(raw, list):
        return {str(item) for item in raw if isinstance(item, str) and item}
    engine = document.get("engine")
    return {engine} if isinstance(engine, str) and engine else set()


def _admission_engines(row: Mapping[str, Any]) -> set[str]:
    """准入行载荷 → 全部引擎归因集合 (A5-10 合并去重; 无归因返回空集)."""
    document = _payload_doc(row.get("payload"))
    if document is None:
        return set()
    return set(_payload_engines(document))


def _admission_engine(row: Mapping[str, Any]) -> str:
    """准入行载荷 → 单引擎归因. 无归因/多引擎返回 ``""``."""
    engines = _admission_engines(row)
    return next(iter(engines)) if len(engines) == 1 else ""


def _merge_ms_admission_rows(
    envelope_rows: list[dict[str, Any]], trend_rows: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """board envelope 行 + 裸表 trend 行合并, 同码按引擎集合去重 (A5-10).

    envelope 是 16:25 board 发布时的同代快照; 18:55 ms_trend 只写裸表, 不在快照
    内。裸表行可能在 ``payload.engines`` 里同时带 board+trend (CT-2 合并行),
    此时用该行**替换** envelope 的同码行, 避免同一码输出两行而违背
    ``biz_date=None`` (裸表单行) 语义。envelope 内已覆盖的引擎不再重复。
    """
    merged = list(envelope_rows)
    index_by_code: dict[str, int] = {}
    seen_engines: dict[str, set[str]] = {}
    for i, row in enumerate(merged):
        code = str(row.get("code") or "")
        index_by_code.setdefault(code, i)
        seen_engines.setdefault(code, set()).update(_admission_engines(row) or {""})
    for row in trend_rows:
        code = str(row.get("code") or "")
        engines = _admission_engines(row) or {""}
        if code in index_by_code:
            covered = seen_engines[code]
            if engines <= covered:
                continue
            # 合并行带来新引擎: 用它替换同码 envelope 行 (同一事实, 含更全归因)。
            merged[index_by_code[code]] = row
            covered |= engines
            continue
        index_by_code[code] = len(merged)
        merged.append(row)
        seen_engines[code] = set(engines)
    return merged


def read_admission_rows(
    db_path: Path | str | None,
    biz_date: date | None = None,
    pool_layer: str | None = None,
    *,
    connection: sqlite3.Connection | None = None,
) -> list[dict[str, Any]]:
    """准入记录单源读取；实例保持自身事务，只读消费者不建表或迁移。"""
    sql = "SELECT * FROM pool_admission_log WHERE 1=1"
    params: list[Any] = []
    if biz_date is not None:
        sql += " AND biz_date=?"
        params.append(biz_date.isoformat())
    if pool_layer:
        sql += " AND pool_layer=?"
        params.append(pool_layer)
    sql += " ORDER BY biz_date, id"
    if connection is None:
        if db_path is None:
            raise ValueError("只读准入记录缺数据库路径")
        rows = read_only_rows(db_path, sql, tuple(params))
    else:
        rows = connection.execute(sql, params).fetchall()
    return [dict(row) for row in rows]


def read_pool_snapshot_payloads(
    db_path: Path | str | None,
    d: date,
    as_of: str = "",
    *,
    connection: sqlite3.Connection | None = None,
) -> list[dict[str, Any]]:
    """封存池快照的唯一读取与摘要校验；显式时点语义不变。"""

    def rows(sql: str, params: tuple) -> list[sqlite3.Row]:
        if connection is not None:
            return connection.execute(sql, params).fetchall()
        if db_path is None:
            raise ValueError("只读池快照缺数据库路径")
        return read_only_rows(db_path, sql, params)

    seals = rows(
        "SELECT as_of,row_count,payload_hash FROM snapshot_seals WHERE kind='pool' "
        "AND biz_date=? AND state='sealed' AND provenance='sealed' "
        "AND (?='' OR as_of=?) ORDER BY as_of DESC LIMIT 1",
        (d.isoformat(), as_of, as_of),
    )
    if not seals:
        return []
    seal = seals[0]
    payload_rows = rows(
        "SELECT payload_json FROM pool_snapshots WHERE snapshot_date=? AND as_of=? "
        "ORDER BY event_key",
        (d.isoformat(), seal["as_of"]),
    )
    payloads = [json.loads(row["payload_json"]) for row in payload_rows]
    if (
        len(payloads) != seal["row_count"]
        or snapshot_payload_hash(payloads) != seal["payload_hash"]
    ):
        raise ValueError("池快照封存数量或摘要不匹配")
    return payloads


def read_universe_rows(
    db_path: Path | str | None,
    biz_date: date,
    *,
    connection: sqlite3.Connection | None = None,
) -> list[dict[str, Any]]:
    """可投域按业务日读取的唯一 SQL/解析；实例保留原连接及未提交事务视图。"""
    sql = "SELECT * FROM universe_snapshots WHERE biz_date=?"
    params = (biz_date.isoformat(),)
    if connection is None:
        if db_path is None:
            raise ValueError("只读可投域缺数据库路径")
        rows = read_only_rows(db_path, sql, params)
    else:
        rows = connection.execute(sql, params).fetchall()
    out: list[dict[str, Any]] = []
    for row in rows:
        item = dict(row)
        try:
            item["excluded_reasons"] = json.loads(item.get("excluded_reasons") or "[]")
        except json.JSONDecodeError:
            item["excluded_reasons"] = []
        out.append(item)
    return out


# ---------------------------------------------------------------------------
# P2-38 扩面（J4 batch2A B2-01）：pools /universe、/cohorts 的只读入口。
#
# 两路由原在事件循环内同步调用 pools_ui.universe_summary/cohort_evidence →
# IntelStore 构造（ensure_schema + BEGIN IMMEDIATE 迁移 + PRAGMA WAL），与
# intel_themes D-01 同根；以下入口复用 read_only_rows，SQL 常量与视图组装与
# IntelStore 方法单源共用（禁第二份实现）。
# ---------------------------------------------------------------------------

UNIVERSE_SUMMARY_METADATA_SQL = (
    "SELECT metadata_json FROM universe_snapshot_metadata WHERE biz_date=?"
)
COHORT_STATS_BY_LAYER_SQL = (
    "SELECT * FROM pool_cohort_stats WHERE pool_layer=? "
    "ORDER BY stat_date DESC, cohort_begin DESC LIMIT ?"
)
COHORT_STATS_ORDER_SQL = (
    "SELECT * FROM pool_cohort_stats ORDER BY stat_date DESC, pool_layer, cohort_begin DESC LIMIT ?"
)


def _universe_summary_view(
    rows: list[dict[str, Any]],
    metadata_row: sqlite3.Row | dict[str, Any] | None,
    biz_date: date,
    floor: float,
) -> dict[str, Any]:
    """可投域摘要视图（IntelStore.universe_summary 与只读入口共用同一份组装）。"""
    excluded: dict[str, int] = {}
    detail_missing = 0
    for r in rows:
        reasons = r.get("excluded_reasons") or []
        if "detail_missing" in reasons:
            detail_missing += 1
        for reason in reasons:
            if reason != "detail_missing":
                excluded[reason] = excluded.get(reason, 0) + 1
    total = len(rows)
    coverage = round((total - detail_missing) / total, 4) if total else 1.0
    if metadata_row is None:
        raise ValueError("可投域快照缺少批级日历元数据")
    metadata = json.loads(metadata_row["metadata_json"])
    if not isinstance(metadata, dict) or metadata.get("schema_version") != 1:
        raise ValueError("可投域批级日历元数据版本非法")
    calendar_fields = universe_calendar_metadata(metadata)
    metadata_degraded = coverage < floor
    return {
        "available": True,
        "biz_date": biz_date.isoformat(),
        "total": total,
        "investable_n": sum(1 for r in rows if r.get("in_investable")),
        "excluded": excluded,
        "coverage": coverage,
        "coverage_floor": floor,
        "metadata_degraded": metadata_degraded,
        **calendar_fields,
        "degraded": metadata_degraded or calendar_fields["calendar_degraded"],
        "snapshot_at": max((str(r.get("snapshot_at") or "") for r in rows), default=""),
    }


def _environment_row(row: Any) -> dict[str, Any]:
    """ST/BC 环境行共用原有 payload 解析，不赋予不存在的健康证明。"""
    item = dict(row)
    try:
        item["payload"] = json.loads(item.get("payload") or "{}")
    except json.JSONDecodeError:
        item["payload"] = {}
    return item


def _st_env_lineage_verdict(payload: Any) -> tuple[bool, str]:
    """st_env 载荷血缘 → (是否可用, 原因码)，与 theme_intensity lineage 同口径。

    execution_blocked=True 或 promotion_eligible=False 的截面（历史回补/重建
    经 env_import 写入的行）不得参与消费；字段缺失（生产行）视为 eligible。
    """
    if not isinstance(payload, dict):
        return True, LINEAGE_ELIGIBLE
    if payload.get("execution_blocked") is True or payload.get("promotion_eligible") is False:
        if str(payload.get("run_kind")) == "rebuild":
            return False, LINEAGE_BLOCKED_REBUILD
        return False, LINEAGE_BLOCKED_BACKFILL
    return True, LINEAGE_ELIGIBLE


def _read_environment_by_date(
    db_path: Path | str | None,
    sql: str,
    day: str,
    connection: sqlite3.Connection | None,
) -> dict[str, Any] | None:
    if connection is None:
        if db_path is None:
            raise ValueError("只读环境缺数据库路径")
        rows = read_only_rows(db_path, sql, (day,))
        row = rows[0] if rows else None
    else:
        row = connection.execute(sql, (day,)).fetchone()
    return None if row is None else _environment_row(row)


def read_st_env_by_date(
    db_path: Path | str | None,
    biz_date: str,
    *,
    connection: sqlite3.Connection | None = None,
    include_blocked: bool = False,
) -> dict[str, Any] | None:
    """ST 精确业务日环境的唯一 SQL/解析；默认只读，不建表或迁移。

    include_blocked=False（默认）时按血缘过滤：execution_blocked=True 或
    promotion_eligible=False 的历史回补/重建行返回 None，只回合法当日截面；
    写侧（env_import 覆盖检测）需读原始行时显式传 include_blocked=True。
    """
    row = _read_environment_by_date(
        db_path, "SELECT * FROM st_env WHERE biz_date=?", biz_date, connection
    )
    if row is None or include_blocked:
        return row
    eligible, _ = _st_env_lineage_verdict(row.get("payload"))
    return row if eligible else None


def read_bc_env_by_date(
    db_path: Path | str | None,
    biz_date: date,
    *,
    connection: sqlite3.Connection | None = None,
) -> dict[str, Any] | None:
    """BC 精确业务日环境的唯一 SQL/解析；实例可保留原事务视图。"""
    return _read_environment_by_date(
        db_path, "SELECT * FROM bc_env WHERE biz_date=?", biz_date.isoformat(), connection
    )


def read_universe_summary(
    db_path: Path | str, biz_date: date, *, detail_coverage_floor: float | None = None
) -> dict[str, Any]:
    """可投域摘要只读装载（与 IntelStore.universe_summary 同 SQL/同组装/同异常）。"""
    from my_trader_pkg.intel.config import UNIVERSE_DETAIL_COVERAGE_FLOOR

    floor = (
        UNIVERSE_DETAIL_COVERAGE_FLOOR
        if detail_coverage_floor is None
        else float(detail_coverage_floor)
    )
    rows = read_universe_rows(db_path, biz_date)
    if not rows:
        return {"available": False, "reason": "无当日可投域快照"}
    metadata = read_only_rows(db_path, UNIVERSE_SUMMARY_METADATA_SQL, (biz_date.isoformat(),))
    return _universe_summary_view(rows, metadata[0] if metadata else None, biz_date, floor)


def read_cohort_rows(
    db_path: Path | str, pool_layer: str | None = None, *, limit: int = 10
) -> list[dict[str, Any]]:
    """淘汰 cohort 统计只读装载（与 IntelStore.cohort_rows 同 SQL/同排序/同上限）。"""
    if pool_layer:
        rows = read_only_rows(db_path, COHORT_STATS_BY_LAYER_SQL, (pool_layer, limit))
    else:
        rows = read_only_rows(db_path, COHORT_STATS_ORDER_SQL, (limit * 8,))
    return [dict(r) for r in rows]


# ---------------------------------------------------------------------------
# 股权变动公告 (增持/减持) 的受控枚举 + SQL: 单一权威源 (IntelStore 方法与批外
# 只读消费方如 bc 基率回放共用, 禁第二份实现 —— 权威源唯一纪律, 同 zt_pool 块).
# ---------------------------------------------------------------------------

#: 股权变动族 = 「增持（利好）/减持（利空）」—— 即 ``rules.py`` 事件分类里该族的
#: 全部成员；调用方**不得**另造关键词表（同语义双实现禁令）。
EQUITY_EVENT_KINDS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("利好", ("增持",)),
    ("利空", ("减持",)),
)

_EVENT_KINDS_SQL = (
    "SELECT doc_id, title, publish_date, symbols, event_kind FROM documents "
    "WHERE direction=? AND event_kind IN ({marks}) "
    "AND publish_date>=? AND publish_date<=?"
)


def documents_event_kinds_sql(n_kinds: int, *, with_published_at: bool = False) -> str:
    """股权事件查询 SQL（``n_kinds`` = 事件类个数）；marks 仅由问号占位组成。

    批外只读消费方（如 bc 基率回放）走 ``read_only_rows(db_path, 本函数(1), (...))``
    —— SQL 与 ``IntelStore.documents_by_event_kinds`` **同一份文本**（后者已改调本函数，
    不再自带字面量），不重复维护。``with_published_at=True`` 只多取原文发布时刻列
    （一次性事后补评的 PIT 时点截止用，2026-11-27），由同一份文本派生；缺省口径逐字不变。
    """
    sql = _EVENT_KINDS_SQL
    if with_published_at:
        sql = sql.replace("event_kind FROM", "event_kind, published_at FROM", 1)
    return sql.format(  # nosec B608 —— 占位符参数化 (marks 仅由问号占位组成), 非拼接注入
        marks=",".join("?" * max(1, int(n_kinds)))
    )


# ---------------------------------------------------------------------------
# 涨停池 (zt_pool) 文档的 SQL + 解析: 单一权威源 (IntelStore 方法与批外只读
# 消费方如 MSAS 行业层共用, 禁第二份解析实现 —— 权威源唯一纪律).
# ---------------------------------------------------------------------------

ZT_POOL_DOC_SQL = (
    "SELECT doc_id, symbols, extra_json FROM documents "
    "WHERE doc_type='zt_pool' AND publish_date=? ORDER BY ingested_at DESC, doc_id DESC"
)
# D-1 对照锚候选行数 (2026-09-13 修复): 交易日过滤在 Python 侧做 (日历是权威源,
# 不在 SQL 里复刻)。原 LIMIT 1 会把锚点取到**非交易日文档** —— 采集器日期闸
# 修复前落过周末错标行 (08-29/08-30 = 08-28 名单), 且缺日会让锚点跨过整个缺口
# (实测 2026-09-07 锚落到 08-31, 正确应为 09-04) ⇒ 晋级率分母取错池。
_ZT_POOL_PREV_SCAN = 30
ZT_POOL_PREV_DATE_SQL = (
    "SELECT DISTINCT publish_date FROM documents WHERE doc_type='zt_pool' "
    "AND publish_date<? ORDER BY publish_date DESC LIMIT ?"
)


def parse_zt_pool_doc(doc_id: Any, symbols_json: Any, extra_json: Any) -> dict[str, Any] | None:
    """涨停池文档行解析 (权威唯一): symbols + extra_json → 结构化行, 非法/损坏 → None.

    返回 {code, name, industry, board_count, break_times, seal_amount, first_seal,
    turnover, float_mv}; 去重由调用方负责 (同一 code 可能多源文档).
    """
    try:
        syms = json.loads(symbols_json or "[]")
        extra = json.loads(extra_json or "{}")
    except (json.JSONDecodeError, TypeError) as e:
        # 留痕非静默 (silent_swallow 棘轮零容忍): 损坏行跳过
        logger.debug("涨停池文档解析失败, 跳过 %s: %r", doc_id, e)
        return None
    if not isinstance(syms, list) or not syms or not isinstance(extra, dict):
        logger.debug("涨停池文档结构非法, 跳过 %s", doc_id)
        return None
    code = str(syms[0]).split(".")[0]
    if len(code) != 6 or not code.isascii() or not code.isdigit():
        return None
    return {
        "code": code,
        "name": str(extra.get("名称") or ""),
        "industry": str(extra.get("industry") or ""),
        "board_count": _to_int(extra.get("连板数"), None),
        "break_times": _to_int(extra.get("炸板次数"), None),
        "seal_amount": _to_float(extra.get("封板资金")),
        "first_seal": str(extra.get("首次封板时间")) if extra.get("首次封板时间") else None,
        "turnover": _to_float(extra.get("换手率")),
        "float_mv": _to_float(extra.get("流通市值")),
    }


def read_zt_pool_rows(db_path: Path | str, biz_date: date) -> list[dict[str, Any]]:
    """涨停池行只读装载 (批外消费方入口; 与 IntelStore.zt_pool_rows 同语义同解析).

    当日无文档/文档损坏 → 跳过该文档 (空列表); 库本身不可读 → 由 sqlite3
    异常冒泡, 调用侧诚实降级 (禁把「取不到」伪装成「无涨停」, st SPEC §6.4).
    """
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for r in read_only_rows(db_path, ZT_POOL_DOC_SQL, (biz_date.isoformat(),)):
        parsed = parse_zt_pool_doc(r["doc_id"], r["symbols"], r["extra_json"])
        if parsed is None or str(parsed["code"]) in seen:
            continue
        seen.add(str(parsed["code"]))
        out.append(parsed)
    return out


# ---------------------------------------------------------------------------
# S 级实时事件 (s_level_events) 的 SQL + 只读入口: 单一权威源
# (IntelStore.latest_s_levels 与批外只读消费方 web intel_s_level 共用, 禁第二份实现)
# ---------------------------------------------------------------------------

S_LEVEL_LATEST_SQL = (
    "SELECT ts,url,code,title,direction FROM s_level_events ORDER BY id DESC LIMIT ?"
)


def read_s_level_rows(db_path: Path | str, limit: int = 20) -> list[dict[str, Any]]:
    """S 级事件最新行只读装载 (批外消费方入口; 与 IntelStore.latest_s_levels 同 SQL 同语义).

    免实例化 IntelStore —— 其 __init__ 带 ensure_schema/_migrate 写副作用与 30s busy
    timeout, 放在 Web 事件循环里会阻塞同 loop 的其他请求 (P2-37); 本函数走短命只读连接
    即查即关。库不存在/不可读 → sqlite3 异常冒泡, 由调用侧诚实降级
    (禁把「取不到」伪装成「无事件」, 同 read_zt_pool_rows 纪律)。
    """
    return [dict(r) for r in read_only_rows(db_path, S_LEVEL_LATEST_SQL, (limit,))]


# ---------------------------------------------------------------------------
# 重大政策转折点 (policy_turn_events) 的 SQL + 只读入口: 单一权威源
# (IntelStore 写入口与批外只读消费方 web intel_policy_turn 共用, 禁第二份实现)
# ---------------------------------------------------------------------------

POLICY_TURN_RECENT_SQL = (
    "SELECT id,event_key,ts,level,body,signals,title,url,source_id,published_at,notify_state"
    " FROM policy_turn_events WHERE ts >= ? ORDER BY id DESC LIMIT ?"
)


def read_policy_turn_rows(
    db_path: Path | str, since_iso: str, limit: int = 20
) -> list[dict[str, Any]]:
    """``since_iso`` 之后识别出的转折点事件 (新→旧), 短命只读连接即查即关.

    纪律同 ``read_s_level_rows``: 免实例化 IntelStore (P2-37); 库不存在/不可读 →
    sqlite3 异常冒泡, 由调用侧诚实降级, 禁把「取不到」伪装成「无事件」。
    """
    return [dict(r) for r in read_only_rows(db_path, POLICY_TURN_RECENT_SQL, (since_iso, limit))]


def _prev_trading_day_from(dates_desc: list[str]) -> date | None:
    """候选采集日 (降序) → 最近一个**交易日**; 非交易日文档视为历史错标跳过。

    日历降级 (exchange_calendars 不可用) 时 ``is_trading_day`` 返回 True
    (fail-open, 与该权威源自身降级语义一致) —— 过滤退化为无操作, 不比修复前
    更保守; 全候选都非法/全非交易日 → None (调用侧按无锚处理)。

    **截断语义 (盲审登记 2026-09-13)**: 调用侧只喂 ``_ZT_POOL_PREV_SCAN`` 行候选,
    若**全部**为非交易日/非法, 返回 None **而非继续向前找** —— 与「确实没有更早
    文档」在返回值上不可区分; 该形态下尽 warning 留痕 (实测: 人为构造 29 个非
    交易日文档时锚仍正确, 30 个即退化为 None), 数仓异常期可据此判别。
    """
    from my_trader_pkg.common.tz_utils import CN_TZ
    from my_trader_pkg.market.trading_session import is_trading_day

    for raw in dates_desc:
        try:
            d = date.fromisoformat(str(raw))
        except ValueError as e:
            logger.debug("涨停池采集日非法 %r: %r", raw, e)
            continue
        if is_trading_day(datetime(d.year, d.month, d.day, 12, 0, tzinfo=CN_TZ)):
            return d
    if dates_desc:
        logger.warning(
            "涨停池前日锚: %d 个候选日全非交易日/非法 (扫描窗 %d 可能被截断) → 返回 None",
            len(dates_desc),
            _ZT_POOL_PREV_SCAN,
        )
    return None


def read_zt_pool_prev_date(db_path: Path | str, biz_date: date) -> date | None:
    """<biz_date 最近一个涨停池采集日 (晋级率 D-1 对照锚, 跨周末/长假顺延).

    只认**交易日**: 语料里可能存在非交易日错标行 (采集器日期闸修复前的历史遗留,
    见 ``_ZT_POOL_PREV_SCAN`` 注), 取到它会把 D-1 对照池换成更早一天。
    """
    rows = read_only_rows(
        db_path, ZT_POOL_PREV_DATE_SQL, (biz_date.isoformat(), _ZT_POOL_PREV_SCAN)
    )
    if not rows:
        return None
    return _prev_trading_day_from([str(r["publish_date"]) for r in rows])


# ---------------------------------------------------------------------------
# 全市场广度事实 (market_breadth) 的 SQL + 只读装载: 批外消费方 (MSAS 行业层)
# 入口, 与 IntelStore.market_breadth_rows 同语义 (禁第二份查询实现).
# ---------------------------------------------------------------------------

MARKET_BREADTH_SQL = (
    "SELECT biz_date, code, close, amount, amount_base_20, is_new_high_20, "
    "is_new_low_20, bars_n FROM market_breadth WHERE biz_date=? ORDER BY code"
)


def read_market_breadth(db_path: Path | str, biz_date: date) -> list[dict[str, Any]]:
    """广度事实行只读装载 (单日全市场; 表不可读由 sqlite3 异常冒泡诚实降级).

    「表存在但当日无行」= 生产批未覆盖该日 (或该日早于接线起点), 调用侧
    禁记 0 (空数据 ≠ 无新高, 同 `read_zt_pool_rows` 纪律)。
    """
    return [dict(r) for r in read_only_rows(db_path, MARKET_BREADTH_SQL, (biz_date.isoformat(),))]


def read_market_breadth_totals(
    db_path: Path | str, *, before: date | None = None
) -> dict[date, float]:
    """广度日总量序列 (Σ amount/日, NULL 由 SQL SUM 自动忽略) → {交易日: 总额}.

    F 面「全市场量能分位」基线数据面 (MSAS §5.1, 2026-09-13 立项接线):
    ``before`` 传业务日 = 严格早于该日的基线 (PIT 右端点 T-1); 不传 = 全史。
    批外消费方禁自写 SQL 重复聚合 (权威源唯一)。
    """
    sql = "SELECT biz_date, SUM(amount) AS t FROM market_breadth"
    params: tuple = ()
    if before is not None:
        sql += " WHERE biz_date < ?"
        params = (before.isoformat(),)
    sql += " GROUP BY biz_date ORDER BY biz_date"
    out: dict[date, float] = {}
    for r in read_only_rows(db_path, sql, params):
        if r["t"] is None:
            continue
        out[date.fromisoformat(r["biz_date"])] = float(r["t"])
    return out


def snapshot_payload_hash(payload: Any) -> str:
    """封存摘要的唯一口径，字典键序不影响同内容幂等。"""
    if isinstance(payload, dict):
        payload = {key: value for key, value in payload.items() if key != "payload_hash"}
    raw = json.dumps(
        payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def verify_watch_payload(payload: Any, expected_hash: str) -> None:
    """生产重试和消费共用完整验真，声明摘要也属于发布合同。"""
    if not isinstance(payload, dict) or snapshot_payload_hash(payload) != expected_hash:
        raise ValueError("竞价快照封存摘要不匹配")
    if payload.get("payload_hash", expected_hash) != expected_hash:
        raise ValueError("竞价快照声明摘要不匹配")


def read_sealed_watch_payload(db_path: Path | str, d: date, as_of: str) -> dict[str, Any] | None:
    """读取完成封存的 watch 数据库 payload。

    SQLite ``watch_chain_snapshots`` 是运行时唯一权威；旁路 JSON 只作为
    可选文件投影，不参与运行时取数。这样回放/决策不会因投影文件缺失或
    被外部改写而改变已封存截面。
    """
    rows = read_only_rows(
        db_path,
        "SELECT w.payload,s.payload_hash FROM watch_chain_snapshots w "
        "JOIN snapshot_seals s ON s.kind='watch' AND s.biz_date=w.d AND s.as_of=w.as_of "
        "WHERE w.d=? AND w.as_of=? AND s.state='sealed' AND s.provenance='sealed'",
        (d.isoformat(), as_of),
    )
    if not rows:
        return None
    row = rows[0]
    payload = json.loads(row["payload"])
    verify_watch_payload(payload, row["payload_hash"])

    return payload


def read_sealed_watch(
    db_path: Path | str, d: date, as_of: str, *, file_path: Path | None = None
) -> dict[str, Any] | None:
    """读取封存 watch，并可选校验 JSON 文件投影（迁移/诊断用途）。"""
    payload = read_sealed_watch_payload(db_path, d, as_of)
    if payload is None:
        return None
    row = read_only_rows(
        db_path,
        "SELECT file_name,payload_hash FROM snapshot_seals "
        "WHERE kind='watch' AND biz_date=? AND as_of=? "
        "AND state='sealed' AND provenance='sealed'",
        (d.isoformat(), as_of),
    )[0]
    target = file_path or (Path(db_path).parent / row["file_name"] if row["file_name"] else None)
    if target is not None:
        projected = json.loads(target.read_text(encoding="utf-8"))
        verify_watch_payload(projected, row["payload_hash"])
    return payload


def read_universe_target_present(db_path: Path | str, biz_date: date) -> bool:
    """历史初始化首写闸：任一目标表已有行即拒；坏库/缺表保持异常。

    与读取全部 universe_rows 的业务消费不同，只作两个 limit 1 的存在性查询，
    复用只读连接入口，不构造 IntelStore，不建表或迁移 schema。
    """
    params = (biz_date.isoformat(),)
    return bool(
        read_only_rows(db_path, "SELECT 1 FROM universe_snapshots WHERE biz_date=? LIMIT 1", params)
        or read_only_rows(
            db_path, "SELECT 1 FROM universe_snapshot_metadata WHERE biz_date=? LIMIT 1", params
        )
    )


def universe_calendar_metadata(metadata: Mapping[str, Any] | None) -> dict[str, Any]:
    """可投域日历身份的当前契约；未知状态不能默认健康。"""
    confirmed = metadata.get("calendar_confirmed") if metadata is not None else None
    if confirmed is not None and type(confirmed) is not bool:
        raise ValueError("calendar_confirmed 必须是布尔值或显式未知 null")
    reasons = (
        metadata.get("calendar_degradation_reasons")
        if metadata is not None
        else ["calendar_unconfirmed"]
    )
    if (
        not isinstance(reasons, list)
        or any(
            reason not in ("calendar_out_of_range", "calendar_unconfirmed") for reason in reasons
        )
        or (confirmed is True and reasons)
        or (confirmed is not True and not reasons)
    ):
        raise ValueError("可投域日历降级原因与确认状态不一致")
    return {
        "schema_version": 1,
        "calendar_confirmed": confirmed,
        "calendar_degraded": confirmed is not True,
        "calendar_degradation_reasons": reasons,
    }


def _slot_minutes(as_of: str) -> int | None:
    """时段文本 HH:MM → 当日分钟数；格式不符返回 None (调用方按「无法判定」处理)。"""
    text = str(as_of)
    hour, minute = text[:2], text[3:5]
    if not (hour.isdigit() and minute.isdigit()):
        return None
    return int(hour) * 60 + int(minute)


def _pool_seal_is_premature(biz_date: date, as_of: str, created_at: object) -> bool:
    """封存凭据是否「时段尚未发生就建档」(2026-10-29 事故判据).

    created_at 的日期等于业务日、且时刻早于 as_of 时段 ⇒ 提前封存 (不可变截面
    建在了未来时段上)。解析失败一律按「非提前」处理, 不误删合法凭据。
    """
    sealed_at: datetime | None = None
    try:
        sealed_at = datetime.fromisoformat(str(created_at))
    except (TypeError, ValueError):
        sealed_at = None
    if sealed_at is None or sealed_at.date() != biz_date:
        return False
    slot_minutes = _slot_minutes(as_of)
    if slot_minutes is None:
        return False
    return sealed_at.hour * 60 + sealed_at.minute < slot_minutes


def _now_iso() -> str:
    # CN 本地时区: cost_ledger 的 ts 前缀须与业务日 (date.isoformat()) 对齐,
    # UTC 会在盘前批 (07:30 CN = 前日 23:30 UTC) 产生跨日错配
    from my_trader_pkg.common.tz_utils import CN_TZ

    return datetime.now(CN_TZ).isoformat(timespec="seconds")


# ---- 幂等判据「保守内容同一性」唯一权威 (2026-10-06 #4 阶段 3 上收) ----
#
# 判据此前在两条链各自实现 (live_scan 的预装索引、run_batch 的
# insert_document_deduped), 咽喉 ``IntelStore.insert_document`` 不收口 ⇒ ① 未来新链
# 天然不受判据保护; ② 另外四个批链写库点 (_insert_data_plane_docs / _process_doc /
# _process_overseas / _insert_market_doc) 结构上拦不到。现收口到唯一咽喉, 本处是
# **全仓唯一的四元组构造点** (live_scan / run_batch 只 import 本函数, 不另造口径)。
#
# 用户裁决 (2026-10-06): 采集历史数据**不得删除** —— 本判据**只治增量**: 命中即不写
# 新行, 库内既有行一字不改、一行不删; 不做任何历史迁移。


def content_identity(
    rec: Mapping[str, Any], source_id: str | None = None
) -> tuple[str, str, str, str]:
    """保守内容同一性键: ``(source_id, url, title, content)`` 四项**逐字节**原值.

    只有四项逐字节全同才判「同一篇文档」⇒ 复用已在库的 ``doc_id``、本链零写入;
    **任一不同一律两条都留**。空串按原值参与比对 (两侧同为 ``""`` 亦判同)。

    为什么时间类分量不入键: 生产反例同 url 的两篇滚动汇总文 ``published_at``
    逐字节相同 (``2026-09-20T14:57:57+08:00``, 15:00 与 16:30 两条 live 行) ⇒ 时间
    信号全部失效; 跨链唯一可机械判定且方向安全的信号就是这四项。

    ``title``/``content`` 有意**不**做归一化 (去空白/截断/大小写/前缀包含) —— 判据
    要求逐字节, 任何归一化都会放宽合并面并可能丢掉更全的那份正文。

    ``source_id`` 显式给定时以给定值为准 (咽喉已算过一次, 避免重复推导); 缺省走
    :func:`effective_source_id`。

    ⚠ 本函数**只构造键**, 不决定是否合并: ``source_id`` 为空串时它照样按原值返回
    ``("", url, title, content)`` —— 但咽喉 :meth:`IntelStore.insert_document` 在这种
    记录上**拒绝参与合并** (见 :func:`_identity_merge_participates`), 即该键根本不会被
    拿去查库。纯函数的"空串按原值参与比对"语义一字未改, 改变的是咽喉的**取值面**。
    """
    sid = effective_source_id(rec) if source_id is None else str(source_id or "")
    return (
        sid,
        str(rec.get("url") or ""),
        str(rec.get("title") or ""),
        str(rec.get("content") or ""),
    )


def _identity_merge_participates(source_id: str) -> bool:
    """本行是否**参与**「保守内容同一性」合并 (咽喉判据的参与面开关, 唯一决策点)。

    2026-10-06 Lead 裁决: ``source_id`` 为空 ⇒ **拒绝参与合并, 判为不同**
    (两条都留 —— 宁可少合并, 绝不错合并)。理由: ``source_id`` 为空时四元组的
    **来源维度失效** ⇒ 两个**不同来源**的记录若 ``url/title/content`` 逐字节相同,
    会被**误判为同一篇**; 而错合并是**不可逆**方向 (本判据只治增量、命中即不写新行,
    被挡掉的那条不会以任何形式留下), 漏合并只是多留一行、事后可人工判别。

    非空 ``source_id`` 行为一字未改: 来源维度有效时, 四项逐字节全同才是同来源的
    同一篇 (两个来源各自映射到不同 ``source_id`` 的记录本就判不同, 不受本开关影响)。
    """
    return bool(source_id)


class IntelStore(StorePoolMsMixin, StorePoolMtMixin, StorePoolLtMixin):
    """intel 批处理的落盘层. 一个实例一个连接; 短命进程用完即弃."""

    #: 缺血缘行仍按可用放行, 但逐次计数的数量 (批次并入 stats 暴露; 缺失不等于阻断).
    #: 类属性默认 0, open_read_only 的 __new__ 实例同样可读 (首次自增落实例属性).
    lineage_unknown_n: int = 0
    _replay_pool_time: str | None = None
    #: 语义簇近邻的进程内质心矩阵（首次检索时建；见 intel/cluster_index.py）。
    _cluster_index: Any = None

    @classmethod
    def open_read_only(cls, db_path: Path | str) -> IntelStore:
        """复用现有实例 reader，禁止建库/迁移；快照事务由调用方管理。"""
        path = Path(db_path).resolve()
        if not path.is_file():
            raise FileNotFoundError(path)
        connection = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=5)
        try:
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA query_only=ON")
            connection.execute("SELECT name FROM sqlite_master LIMIT 1").fetchall()
        except Exception:
            connection.close()
            raise
        instance = cls.__new__(cls)
        instance._conn = connection
        return instance

    def __init__(self, db_path: Path | str) -> None:
        self._conn = sqlite3.connect(str(db_path))
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        # R2-B1: 显式扛锁 30s —— 盘后 15:45 afterclose / 16:05 irm_full /
        # 16:10 universe 多写方并发窗下, 默认 5s busy timeout 无重试会直接
        # 抛 database is locked 炸批 (对齐仓内 approvals.py 显式 PRAGMA 先例)
        self._conn.execute("PRAGMA busy_timeout=30000")
        # R3-B2 (2026-09-12 F-B2-02): PIT 未来时戳拒收计数. insert_document 的
        # False 承载两种事实 (重复采集 / PIT 拒收), 调用方布尔面不可区分 ——
        # 本计数是拒收量的唯一出口, 由批次在收尾并入 stats (实例即批次, 短命).
        self.pit_rejected_docs = 0
        # 2026-10-06 #4 阶段 3: 「保守内容同一性」命中的累计计数 —— 与 pit_rejected_docs
        # 同为「insert_document 返回 False 的**唯一可分辨出口**」(布尔面仍只有 False)。
        # 调用方按前后差值把命中并回统计键 ``dup_merged`` (与两条既有链同名同义),
        # 不再各自实现判据。
        self.identity_merged_docs = 0
        # 2026-10-06 Lead 裁决 (空 source_id 拒绝参与合并) 的留痕计数, 口径 = **空
        # ``source_id`` 且走到同一性判据的写入次数** (2026-10-06 独立审计条件③ 更正:
        # 原注释/文档写作「**本可**判同一、但因来源维度失效而**放弃合并**」属**过度声明**
        # —— 本计数对每条空 ``source_id`` 写入都 +1, 并不检查是否真存在同四项候选,
        # 详见 :meth:`insert_document` 该处注释)。方向与 ``identity_merged_docs`` 相反,
        # 是运维发现「有记录因 source_id 空而未参与合并」的唯一出口 (该情形
        # ``insert_document`` 返回 True, 与正常新增在布尔面同形)。生产库 ``source_id=''``
        # 现 0 行 ⇒ 恒 0 是常态; 一旦非 0, 说明有未映射来源在写库, 应立即补
        # ``_LEGACY_SOURCE_LABEL_SID`` 或采集链显式标记。
        self.identity_skipped_empty_source_docs = 0
        ensure_schema(self._conn)
        # WO-33 血缘表: 与主题材强度表同连接幂等建表 (DDL 独立放在
        # theme_intensity_lineage, 不塞 store_schema 以免越 1000 行大文件线)。
        theme_intensity_lineage.ensure_lineage_schema(self._conn)
        # 龙虎榜后验涨幅面板表 (2026-11-20): 同款分工 —— DDL 独立放在
        # store_lhb_postmove, 不塞 store_schema 以免越 1000 行大文件线。
        ensure_lhb_postmove_schema(self._conn)
        # lt/mt 池条目在池段历史表 (LM-08): 同款分工, DDL 在 store_pool_segments。
        ensure_pool_segment_schema(self._conn)
        # 重大政策转折点事件表: 同款分工, DDL 在 store_policy_turn。
        ensure_policy_turn_schema(self._conn)
        self._migrate()
        self._conn.commit()
        self._migrate_snapshot_seals()
        self._migrate_universe_metadata()

    def close(self) -> None:
        self._conn.close()

    def _migrate_snapshot_seals(self) -> None:
        """新运行态启动前一次隔离旧截面；不推断旧集合曾经完整或不可变。

        原 payload 原位保留供历史取证；全部正式读入口仅认新封存凭据。
        转换失败回滚并停止启动，不提供运行期旧 schema 读取分支。
        """
        migration_id = "PIT_SNAPSHOT_SEAL_20261012"
        time_key_migration_id = "PIT_SNAPSHOT_TIME_KEYS_20261012"
        from my_trader_pkg.intel.time_axis import normalize_as_of

        with self._immediate_tx():
            now = _now_iso()
            if not self._conn.execute(
                "SELECT 1 FROM snapshot_schema_migrations WHERE migration_id=?", (migration_id,)
            ).fetchone():
                self._conn.execute(
                    "INSERT INTO snapshot_seals "
                    "SELECT 'pool',snapshot_date,as_of,COUNT(*),'','legacy_unverified',"
                    "'quarantined',?,'','pool:' || snapshot_date || ':' || as_of "
                    "FROM pool_snapshots GROUP BY snapshot_date,as_of",
                    (now,),
                )
                self._conn.execute(
                    "INSERT INTO snapshot_seals "
                    "SELECT 'watch',d,as_of,1,'','legacy_unverified','quarantined',?,'',"
                    "'watch:' || d || ':' || as_of "
                    "FROM watch_chain_snapshots",
                    (now,),
                )
                self._conn.execute(
                    "INSERT INTO snapshot_schema_migrations VALUES(?,?)", (migration_id, now)
                )
            if self._conn.execute(
                "SELECT 1 FROM snapshot_schema_migrations WHERE migration_id=?",
                (time_key_migration_id,),
            ).fetchone():
                return
            # 原 payload 与原时段键保留作证据；拒写身份按同一 HH:MM 语义归并。
            legacy = self._conn.execute(
                "SELECT kind,biz_date,as_of,row_count FROM snapshot_seals "
                "WHERE provenance='legacy_unverified'"
            ).fetchall()
            guards: dict[tuple[str, str, str], int] = {}
            for row in legacy:
                key = (row["kind"], row["biz_date"], normalize_as_of(row["as_of"]))
                guards[key] = guards.get(key, 0) + int(row["row_count"])
            for (kind, day, as_of), evidence_rows in guards.items():
                target = self._conn.execute(
                    "SELECT row_count,provenance FROM snapshot_seals WHERE kind=? AND biz_date=? AND as_of=?",
                    (kind, day, as_of),
                ).fetchone()
                if target is not None and target["provenance"] == "sealed":
                    evidence_rows += int(target["row_count"])
                self._conn.execute(
                    "INSERT INTO snapshot_seals VALUES(?,?,?,?, '','legacy_unverified','quarantined',?,'',?) "
                    "ON CONFLICT(kind,biz_date,as_of) DO UPDATE SET row_count=excluded.row_count,"
                    "payload_hash='',provenance='legacy_unverified',state='quarantined'",
                    (kind, day, as_of, evidence_rows, now, f"{kind}:{day}:{as_of}"),
                )
            self._conn.execute(
                "INSERT INTO snapshot_schema_migrations VALUES(?,?)", (time_key_migration_id, now)
            )

    def _migrate_universe_metadata(self) -> None:
        """启动前把旧快照一次转换为显式未知，不重算历史日历状态。"""
        unknown = json.dumps(universe_calendar_metadata(None), ensure_ascii=False, allow_nan=False)
        with self._immediate_tx():
            self._conn.execute(
                "INSERT INTO universe_snapshot_metadata(biz_date,metadata_json,snapshot_at) "
                "SELECT u.biz_date,?,MAX(u.snapshot_at) FROM universe_snapshots u "
                "WHERE NOT EXISTS(SELECT 1 FROM universe_snapshot_metadata m WHERE m.biz_date=u.biz_date) "
                "GROUP BY u.biz_date",
                (unknown,),
            )

    @contextmanager
    def _immediate_tx(self) -> Iterator[None]:
        """RMW 显式写事务 (intel_special_20261003 审计 F-01/F-02, 探针 D09-1/2/3).

        SELECT 在事务外的读-改-写, 两进程交错时后提交者以**陈旧读集**整列覆写
        先提交者 (upsert_event 丢 doc_ids / bump_kb_version 丢 bump / 台账
        from_status 陈旧) —— ``BEGIN IMMEDIATE`` 立即取写锁串行化写者:
        后到者的 SELECT 必然读到先到者已提交值 (WAL + busy_timeout=30s 扛等待,
        对齐 ai_tools/approvals.py 显式 CAS 先例)。
        连接已在事务内 (上层 ``with self._conn:`` 单事务入口) 时不重复开启,
        事务边界归上层; 正常退出 (含早退 return) commit 释放写锁, 异常
        rollback 后原样 raise (体内既有 commit 不受影响 —— 无活动事务时
        commit/rollback 均为 no-op)。
        """
        if self._conn.in_transaction:
            yield
            return
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            yield
            self._conn.commit()
        except BaseException:
            try:
                self._conn.rollback()
            except BaseException as rollback_error:
                logger.error("事务回滚失败，保留原始事务异常: %s", rollback_error)
            raise

    @contextmanager
    def publication_transaction(self) -> Iterator[None]:
        """多表同批发布同进退 (2026-11-24 审计 ST-07: st_scan 环境/评分/信号/留痕)。

        各写入口自带提交 (``commit()`` / ``with self._conn:``), 串行调用时任一步异常即
        留下半发布。块内把连接换成推迟提交的代理: 写入口的提交与上下文提交均不生效,
        由块尾一次 ``BEGIN IMMEDIATE`` 事务提交; 任一步异常整体回滚后原样抛出。
        已在本事务内时直接复用 (边界归外层); 进入前若有此前写入口遗留的未提交事务,
        先提交落定, 使本批从干净边界起 (不把它卷进本批回滚)。
        """
        if isinstance(self._conn, _DeferredCommitConnection):
            yield
            return
        real = self._conn
        if real.in_transaction:
            real.commit()
        real.execute("BEGIN IMMEDIATE")
        self._conn = cast(sqlite3.Connection, _DeferredCommitConnection(real))
        try:
            yield
        except BaseException:
            self._conn = real
            try:
                real.rollback()
            except BaseException as rollback_error:
                logger.error("发布事务回滚失败，保留原始异常: %s", rollback_error)
            raise
        self._conn = real
        real.commit()

    @contextmanager
    def intensity_batch_transaction(self) -> Iterator[None]:
        """整批题材数值、种子和血缘同进退，嵌套失败只撤回本次调用。"""
        with self._immediate_tx():
            self._conn.execute("SAVEPOINT intensity_business_batch")
            try:
                yield
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK TO SAVEPOINT intensity_business_batch")
                    self._conn.execute("RELEASE SAVEPOINT intensity_business_batch")
                raise
            else:
                self._conn.execute("RELEASE SAVEPOINT intensity_business_batch")

    def _add_column_if_missing(self, table: str, column: str, ddl: str) -> None:
        """并发首开时幂等补列，保留其他 schema 错误。"""
        try:
            self._conn.execute(ddl)
        except sqlite3.OperationalError as exc:
            if "duplicate column name" not in str(exc).lower():
                raise
            table_info_sql = {
                "pool_entries": "PRAGMA table_info(pool_entries)",
                "documents": "PRAGMA table_info(documents)",
                "source_health": "PRAGMA table_info(source_health)",
                "events": "PRAGMA table_info(events)",
                "st_pool_entries": "PRAGMA table_info(st_pool_entries)",
                "mt_pool_entries": "PRAGMA table_info(mt_pool_entries)",
                "ms_pool_entries": "PRAGMA table_info(ms_pool_entries)",
                "bc_pool_entries": "PRAGMA table_info(bc_pool_entries)",
                "mt_pool_entry_segments": "PRAGMA table_info(mt_pool_entry_segments)",
            }.get(table)
            if table_info_sql is None:
                raise ValueError(f"不支持的迁移表: {table}") from exc
            current = {row["name"] for row in self._conn.execute(table_info_sql)}
            if column not in current:
                raise

    def _backfill_pool_entered_ts(self) -> None:
        """从准入台账回填常驻池条目的实际写入时刻（只补空值，不覆盖已有值）。

        证据只认 ``pool_admission_log`` 的 ``admitted`` 行：其 ``ts`` 是写准入台账的
        真实北京时间。优先级：条目生效日当天 → 最近 4 个自然日（bc.watch 的 T+1
        使用日口径，研究批在前一晚落库，回看窗口覆盖周末/节假日）。取不到证据的
        存量行保留空串，前端显式显示「仅精确到日」，不臆造时刻。
        """
        # 表名恒来自下面的字面量集合：SQL 全部按表预写成常量，不做字符串插值，
        # 既保住白名单语义，也不引入动态 SQL 拼接面（2026-12-08 SAST 漂移红）。
        tables = (
            ("st_pool_entries", "st"),
            ("mt_pool_entries", "mt"),
            ("ms_pool_entries", "ms"),
            ("bc_pool_entries", "bc"),
        )
        selects = {
            "st_pool_entries": (
                "SELECT code, layer, entered_at FROM st_pool_entries "
                "WHERE entered_ts='' AND entered_at IS NOT NULL AND entered_at<>''"
            ),
            "mt_pool_entries": (
                "SELECT code, layer, entered_at FROM mt_pool_entries "
                "WHERE entered_ts='' AND entered_at IS NOT NULL AND entered_at<>''"
            ),
            "ms_pool_entries": (
                "SELECT code, layer, entered_at FROM ms_pool_entries "
                "WHERE entered_ts='' AND entered_at IS NOT NULL AND entered_at<>''"
            ),
            "bc_pool_entries": (
                "SELECT code, layer, entered_at FROM bc_pool_entries "
                "WHERE entered_ts='' AND entered_at IS NOT NULL AND entered_at<>''"
            ),
        }
        updates = {
            "st_pool_entries": (
                "UPDATE st_pool_entries SET entered_ts=? WHERE code=? AND layer=? AND entered_ts=''"
            ),
            "mt_pool_entries": (
                "UPDATE mt_pool_entries SET entered_ts=? WHERE code=? AND layer=? AND entered_ts=''"
            ),
            "ms_pool_entries": (
                "UPDATE ms_pool_entries SET entered_ts=? WHERE code=? AND layer=? AND entered_ts=''"
            ),
            "bc_pool_entries": (
                "UPDATE bc_pool_entries SET entered_ts=? WHERE code=? AND layer=? AND entered_ts=''"
            ),
        }
        for table, lane in tables:
            rows = self._conn.execute(selects[table]).fetchall()
            for row in rows:
                entered = str(row["entered_at"])
                stamp = (
                    entered
                    if len(entered) > 10
                    else self._admission_stamp(
                        lane, str(row["layer"]), str(row["code"]), entered[:10]
                    )
                )
                if not stamp:
                    continue
                self._conn.execute(updates[table], (stamp, row["code"], row["layer"]))
        if (
            self._conn.execute(
                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='mt_pool_entry_segments'"
            ).fetchone()
            is None
        ):
            return
        seg_rows = self._conn.execute(
            "SELECT code, layer, entered_at FROM mt_pool_entry_segments "
            "WHERE entered_ts='' AND entered_at IS NOT NULL AND entered_at<>''"
        ).fetchall()
        for row in seg_rows:
            entered = str(row["entered_at"])
            stamp = (
                entered
                if len(entered) > 10
                else self._admission_stamp("mt", str(row["layer"]), str(row["code"]), entered[:10])
            )
            if not stamp:
                continue
            self._conn.execute(
                "UPDATE mt_pool_entry_segments SET entered_ts=? "
                "WHERE code=? AND layer=? AND entered_ts=''",
                (stamp, row["code"], row["layer"]),
            )

    def _admission_stamp(self, lane: str, layer: str, code: str, day: str) -> str | None:
        """按准入台账取该条目的真实写入时刻；先生效日当天，再回看最近 4 个自然日。

        bc.watch 的生效日是研究报告的使用日（T+1），研究批在前一晚（可能是周五对周一）
        落库；回看窗口覆盖周末/节假日，仍只认 ``admitted`` 行。
        """
        pool_layer = f"{lane}_{layer}"
        row = self._conn.execute(
            "SELECT ts FROM pool_admission_log "
            "WHERE pool_layer=? AND code=? AND decision='admitted' AND biz_date=? "
            "ORDER BY ts DESC LIMIT 1",
            (pool_layer, code, day),
        ).fetchone()
        if row is None or not str(row["ts"]):
            row = self._conn.execute(
                "SELECT ts FROM pool_admission_log "
                "WHERE pool_layer=? AND code=? AND decision='admitted' "
                "AND biz_date < ? AND biz_date >= date(?, '-4 day') "
                "ORDER BY biz_date DESC, ts DESC LIMIT 1",
                (pool_layer, code, day, day),
            ).fetchone()
        return str(row["ts"]) if row is not None and str(row["ts"]) else None

    def _migrate(self) -> None:
        """旧库补列 (schema 演进只增不删; SQLite 无 ADD COLUMN IF NOT EXISTS)."""
        cols = {r["name"] for r in self._conn.execute("PRAGMA table_info(pool_entries)").fetchall()}
        if "falsifier" not in cols:
            self._add_column_if_missing(
                "pool_entries", "falsifier", "ALTER TABLE pool_entries ADD COLUMN falsifier TEXT"
            )
        if "source_url" not in cols:
            self._add_column_if_missing(
                "pool_entries",
                "source_url",
                "ALTER TABLE pool_entries ADD COLUMN source_url TEXT NOT NULL DEFAULT ''",
            )
        if "magnitude" not in cols:
            self._add_column_if_missing(
                "pool_entries",
                "magnitude",
                "ALTER TABLE pool_entries ADD COLUMN magnitude TEXT NOT NULL DEFAULT '公司级'",
            )
        # 2026-12-08 用户裁决：mt/st/ms/bc 常驻条目额外记录「实际写入时刻」
        # （entered_ts，北京时间 ISO），与生效日 entered_at 语义分离；存量行由
        # _backfill_pool_entered_ts 从 pool_admission_log.ts 回填（有证据才写）。
        # 同 _backfill_pool_entered_ts：表名恒为字面量，SQL 全部预写成常量，不做插值。
        _entered_ts_migrations = {
            "st_pool_entries": (
                "PRAGMA table_info(st_pool_entries)",
                "ALTER TABLE st_pool_entries ADD COLUMN entered_ts TEXT NOT NULL DEFAULT ''",
            ),
            "mt_pool_entries": (
                "PRAGMA table_info(mt_pool_entries)",
                "ALTER TABLE mt_pool_entries ADD COLUMN entered_ts TEXT NOT NULL DEFAULT ''",
            ),
            "ms_pool_entries": (
                "PRAGMA table_info(ms_pool_entries)",
                "ALTER TABLE ms_pool_entries ADD COLUMN entered_ts TEXT NOT NULL DEFAULT ''",
            ),
            "bc_pool_entries": (
                "PRAGMA table_info(bc_pool_entries)",
                "ALTER TABLE bc_pool_entries ADD COLUMN entered_ts TEXT NOT NULL DEFAULT ''",
            ),
        }
        for _table, (_pragma_sql, _alter_sql) in _entered_ts_migrations.items():
            _cols = {r["name"] for r in self._conn.execute(_pragma_sql).fetchall()}
            if "entered_ts" not in _cols:
                self._add_column_if_missing(_table, "entered_ts", _alter_sql)
        _seg_cols = {
            r["name"]
            for r in self._conn.execute("PRAGMA table_info(mt_pool_entry_segments)").fetchall()
        }
        if _seg_cols and "entered_ts" not in _seg_cols:
            self._add_column_if_missing(
                "mt_pool_entry_segments",
                "entered_ts",
                "ALTER TABLE mt_pool_entry_segments ADD COLUMN entered_ts TEXT NOT NULL DEFAULT ''",
            )
        self._backfill_pool_entered_ts()
        doc_cols = {
            r["name"] for r in self._conn.execute("PRAGMA table_info(documents)").fetchall()
        }
        if "cluster_id" not in doc_cols:
            self._add_column_if_missing(
                "documents", "cluster_id", "ALTER TABLE documents ADD COLUMN cluster_id TEXT"
            )
        # 采集 SPEC C2: 五列补齐 (幂等; 存量行留空如实标注, extra 历史不可恢复)
        if "source_id" not in doc_cols:
            self._add_column_if_missing(
                "documents",
                "source_id",
                "ALTER TABLE documents ADD COLUMN source_id TEXT NOT NULL DEFAULT ''",
            )
        if "doc_type" not in doc_cols:
            self._add_column_if_missing(
                "documents",
                "doc_type",
                "ALTER TABLE documents ADD COLUMN doc_type TEXT NOT NULL DEFAULT ''",
            )
        if "authority" not in doc_cols:
            self._add_column_if_missing(
                "documents",
                "authority",
                "ALTER TABLE documents ADD COLUMN authority REAL NOT NULL DEFAULT 0.5",
            )
        if "published_at" not in doc_cols:
            self._add_column_if_missing(
                "documents",
                "published_at",
                "ALTER TABLE documents ADD COLUMN published_at TEXT NOT NULL DEFAULT ''",
            )
        if "extra_json" not in doc_cols:
            self._add_column_if_missing(
                "documents",
                "extra_json",
                "ALTER TABLE documents ADD COLUMN extra_json TEXT NOT NULL DEFAULT '{}'",
            )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_documents_source ON documents(source_id, publish_date)"
        )
        # 2026-10-06 #4 阶段 3: 「保守内容同一性」判据收口到 insert_document 后, 咽喉
        # **每条写库**都要按 (source_id, url) 精查已存在的同文档行。无本索引时该查询
        # 只能沿 idx_documents_source 走 source_id 桶再逐行过滤 —— 生产库只读副本实测
        # (873.9MiB / page_size 4096 / documents **453,441** 行 / 目标索引不存在, 单进程
        # 无并发写者, 页缓存热): 单条中位 **27.6ms**、p90 107.9ms、max 150.9ms (n=200
        # 随机真实行), 会把 _process_doc/_process_overseas/研究/公告面拖到分钟级。
        #
        # 新增**非唯一**索引 (幂等: IF NOT EXISTS; 只增结构、不动任何既有行):
        #   - 唯一索引在本表**不可能**建成 —— 「同 (source_id,url) 多行」是既有合法形态
        #     (滚动汇总页/标题漂移), 副本实测同一 (source_id,url) 多行组 **22,581** 组;
        #   - 用 (source_id,url) 两列而非含 title/content 的宽索引: content 单列即
        #     ~300MB 量级 (副本 MAX(LENGTH(content))=3,230), 进索引会把索引本身体积
        #     翻十倍以上, 得不偿失;
        #   - 建索引实测 (同一副本, 单跑): **1.357s**; 建后在位时同一四元组精查中位
        #     **0.030ms** (p90 0.049 / max 0.115), ``EXPLAIN QUERY PLAN`` =
        #     ``SEARCH documents USING INDEX idx_documents_source_url (source_id=? AND url=?)``;
        #     索引 **5,789 页 ≈ 22.6 MiB** (file 873.9 → 896.5 MiB);
        #     写放大 = 3,000 行/批单事务 × 6 轮**有无索引交替**测: 中位 0.0361 → 0.0393
        #     ms/行 ⇒ **+0.003ms/行**(单轮散布 0.023~0.054, 噪声同量级 ⇒ 写放大非承重)。
        # 注: 上述数字为 2026-10-06 独立复测值 (审计条件①)。本 PR 原注释的
        # 「30.6ms / 0.038ms / 3.06s / 24.4MB / +0.007ms/行 / 452,268 行」在本机**不可
        # 复现** (行数与库容亦已漂移到 453,441 行 / 873.9MiB), 故整组改写为实测值并
        # 钉死测量条件; 结论方向 (必须建索引) 未变。
        # 回滚: ``DROP INDEX IF EXISTS idx_documents_source_url;`` —— 幂等、零数据代价
        # (本索引不承载任何完整性约束, 也不被 UNIQUE 语义依赖)。
        # 锁面与并发处置 (2026-10-06 审计条件② 独立复现, 同一副本 + 独立**进程**写者):
        # 与本函数既有 DDL 同型 (无 RENAME/无重建表、无数据搬运), 单条 DDL 语句;
        # 首次建索引期间持写锁, 之后每次 open 为 no-op (IF NOT EXISTS)。
        #   · 忙等已就位: 本连接在 ``__init__`` 里、**早于** ``ensure_schema``/``_migrate``
        #     就设了 ``PRAGMA journal_mode=WAL`` + ``PRAGMA busy_timeout=30000``, 故本 DDL
        #     与其余迁移 DDL 一样以 **30s 忙等**争锁。
        #   · 复现 (持锁方 ``BEGIN IMMEDIATE``, DDL 起点距取锁 ~0.16s):
        #     默认 5s 忙等 + 持锁 6.5s ⇒ **5.481s 抛 ``database is locked``**;
        #     仓内 30s 忙等 + 持锁 6.5s ⇒ **OK, ``__init__`` 8.616s** (等锁 ≈6.5s);
        #     30s + 持锁 35s ⇒ **32.472s 抛 ``database is locked``** (残余风险, 见下)。
        #   · 30s + **3 个独立进程写者**热循环 (BEGIN IMMEDIATE/INSERT/COMMIT):
        #     ``IntelStore.__init__`` **OK** (耗时 19.145s —— 抢锁等待被写者拖长);
        #     写者 **4,636 笔事务零失败**, 单笔最大等待 **21.116s** (写者间无 FIFO 的
        #     饥饿, 非本 DDL 单独所致) ⇒ 仍在 30s 内, 但**余量远小于旧注释宣称的
        #     「7~10 倍」**: DDL 自身持锁仅 ≈1.4s, 主要等待来自抢锁排队。
        #   · 残余风险 (如实): 任一方单次持写锁 > 30s 时, 本 DDL 仍会抛 ``database is locked``
        #     打断 ``__init__``。这是 ``_migrate`` 全体 DDL 的**既有**性质 (同一连接、同一
        #     忙等), 非本索引引入。
        #   · **上线注意 (部署前置)**: 活库当前**无** ``idx_documents_source_url`` ⇒ 该索引
        #     在**首次开库**时才建, 届时持写锁 ≈1.4s (本机副本 1.357s; 审计/旧注释量级
        #     1.3~4.1s)。要求并发写者的 ``busy_timeout ≥ 30s`` —— **默认 5s 忙等的第三方
        #     写者会在该窗口内新遇 ``database is locked``**; 或为首次开库安排**静默窗**
        #     (确认无并发写者再开库)。本仓 ``IntelStore`` 自身恒为 30s, 不受影响。
        #     回填路径同口径, 回归钉 tests/test_intel_index_ddl_busy_timeout_20261006.py。
        #
        # 列存在性闸 (2026-10-06 上收自测发现): 与 ``idx_documents_source`` 不同 ——
        # ``source_id`` 有 ALTER 补列兜底, 而 ``url`` **只在基表定义里**, 无迁移兜底。
        # 因此「精简形态」库 (测试桩/历史归档: 自建 ``CREATE TABLE documents(doc_id …)``
        # 缺 url) 上无条件建索引会以 ``OperationalError: no such column: url`` 打断
        # ``IntelStore.__init__`` —— 实测两例 (test_intel_market_state_m2_20260911 /
        # test_intel_market_breadth_20260912)。真实库两列恒在 (基表 + C2 补列),
        # 故生产路径行为一字不变; 缺 url 的表本也无法落文档 (INSERT 必带 url),
        # 跳过索引不构成能力缺口。用**补列后**的实时列集判定, 不沿用上方的快照。
        have_doc_cols = {
            r["name"] for r in self._conn.execute("PRAGMA table_info(documents)").fetchall()
        }
        if {"source_id", "url"} <= have_doc_cols:
            self._conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_documents_source_url ON documents(source_id, url)"
            )
        sh_cols = {
            r["name"] for r in self._conn.execute("PRAGMA table_info(source_health)").fetchall()
        }
        # 2026-10-05 六缺口⑤(a): 「零行成功」独立列 (旧库幂等补列; 不触碰 note 契约)
        if "silent_empty" not in sh_cols:
            self._add_column_if_missing(
                "source_health",
                "silent_empty",
                "ALTER TABLE source_health ADD COLUMN silent_empty INTEGER NOT NULL DEFAULT 0",
            )
        # 2026-11-20 用户裁决 (north_summary 放宽口径): 成功侧**金额口径**留痕列
        # (旧库幂等补列; 同样不触碰 note 契约)。
        if "caliber" not in sh_cols:
            self._add_column_if_missing(
                "source_health",
                "caliber",
                "ALTER TABLE source_health ADD COLUMN caliber TEXT NOT NULL DEFAULT ''",
            )
        ev_cols = {r["name"] for r in self._conn.execute("PRAGMA table_info(events)").fetchall()}
        if "authority" not in ev_cols:
            self._add_column_if_missing(
                "events",
                "authority",
                "ALTER TABLE events ADD COLUMN authority REAL NOT NULL DEFAULT 0.5",
            )
        if "last_doc_date" not in ev_cols:
            self._add_column_if_missing(
                "events",
                "last_doc_date",
                "ALTER TABLE events ADD COLUMN last_doc_date TEXT NOT NULL DEFAULT ''",
            )
        if "recent_fps" not in ev_cols:
            self._add_column_if_missing(
                "events",
                "recent_fps",
                "ALTER TABLE events ADD COLUMN recent_fps TEXT NOT NULL DEFAULT '[]'",
            )
        # 长线评分批次键迁移：早期 lt_scores 只有 (biz_date, code)，而批次写入
        # 已要求 lane/generation；SQLite 无法原位修改主键，故一次性重建并把
        # 存量行归入默认 lt_scan/generation=0（历史兼容代，不伪造 committed 批次）。
        lt_score_info = self._conn.execute("PRAGMA table_info(lt_scores)").fetchall()
        lt_score_cols = {row["name"] for row in lt_score_info}
        lt_score_pk = tuple(
            row["name"]
            for row in sorted(lt_score_info, key=lambda row: int(row["pk"]))
            if int(row["pk"]) > 0
        )
        expected_lt_score_pk = ("lane", "biz_date", "generation", "code")
        if lt_score_cols and (
            {"lane", "generation"} - lt_score_cols or lt_score_pk != expected_lt_score_pk
        ):
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute("ALTER TABLE lt_scores RENAME TO lt_scores_legacy_batch")
                self._conn.execute(
                    "CREATE TABLE lt_scores ("
                    "lane TEXT NOT NULL DEFAULT 'lt_scan',"
                    "biz_date TEXT NOT NULL,"
                    "generation INTEGER NOT NULL DEFAULT 0,"
                    "code TEXT NOT NULL,"
                    "dim_growth REAL, dim_quality REAL, dim_industry REAL,"
                    "dim_valuation REAL, dim_position REAL,"
                    "total_score REAL, path_type TEXT NOT NULL DEFAULT '',"
                    "upside_neutral REAL, upside_bull REAL, downside_bear REAL,"
                    "payload TEXT NOT NULL DEFAULT '{}', snapshot_at TEXT NOT NULL,"
                    "PRIMARY KEY (lane, biz_date, generation, code))"
                )
                self._conn.execute(
                    "INSERT INTO lt_scores("
                    "lane,biz_date,generation,code,dim_growth,dim_quality,dim_industry,"
                    "dim_valuation,dim_position,total_score,path_type,upside_neutral,"
                    "upside_bull,downside_bear,payload,snapshot_at) "
                    "SELECT 'lt_scan',biz_date,0,code,dim_growth,dim_quality,dim_industry,"
                    "dim_valuation,dim_position,total_score,path_type,upside_neutral,"
                    "upside_bull,downside_bear,payload,snapshot_at "
                    "FROM lt_scores_legacy_batch"
                )
                self._conn.execute("DROP TABLE lt_scores_legacy_batch")
                self._conn.commit()
            except BaseException:
                self._conn.rollback()
                raise
        # 长线池假设台账 (2026-09-09 #4910 独立审计 P2): 补 updated_at 列 ——
        # 此前 lt_hypothesis_upsert 每次修订都把 created_at 写成 now,
        # 使「建立时点」退化为「最后修订时点」, 原始留痕永久丢失。
        hyp_cols = {
            r["name"] for r in self._conn.execute("PRAGMA table_info(lt_hypotheses)").fetchall()
        }
        if hyp_cols and "updated_at" not in hyp_cols:
            self._conn.execute("ALTER TABLE lt_hypotheses ADD COLUMN updated_at TEXT")
        ms_hyp_cols = {
            r["name"] for r in self._conn.execute("PRAGMA table_info(ms_hypotheses)").fetchall()
        }
        if ms_hyp_cols and "updated_at" not in ms_hyp_cols:
            self._conn.execute("ALTER TABLE ms_hypotheses ADD COLUMN updated_at TEXT")
        # ms_hypotheses payload 列 (2026-09-10 ms 泳道补缺): 事件型空间参数 /
        # 软因子快照等结构化扩展字段 (SPEC 20260909 §7.2 实施期裁决落此).
        if ms_hyp_cols and "payload" not in ms_hyp_cols:
            self._conn.execute(
                "ALTER TABLE ms_hypotheses ADD COLUMN payload TEXT NOT NULL DEFAULT '{}'"
            )
        snap_cols = {
            r["name"] for r in self._conn.execute("PRAGMA table_info(pool_snapshots)").fetchall()
        }
        if "as_of" not in snap_cols:
            # 一步到位重建 (SQLite 无法改 PK): 存量快照均为盘后批生成 → as_of='15:45'
            # 为事实正确口径; 旧表随迁即删, 不留兼容层 (采集 SPEC §12.3).
            # 显式 BEGIN IMMEDIATE (24h 审计 20260825): Python sqlite3 legacy 模式
            # 只对 DML 隐式开事务, DDL 逐条自动提交 —— `with conn` 包不住
            # RENAME/CREATE 各自落盘; 崩溃在 RENAME 提交后, 下次 open 的
            # executescript 会建出空新表 (含 as_of), _migrate 探到 as_of 即
            # 永久跳过迁移, 历史快照滞留 legacy 表静默丢失。
            # BEGIN IMMEDIATE 同时串行化 web 路由与批处理并发首开的竞态。
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute("ALTER TABLE pool_snapshots RENAME TO pool_snapshots_legacy")
                self._conn.execute(
                    "CREATE TABLE pool_snapshots ("
                    "snapshot_date TEXT NOT NULL,"
                    "event_key TEXT NOT NULL,"
                    "as_of TEXT NOT NULL DEFAULT '15:45',"
                    "payload_json TEXT NOT NULL,"
                    "PRIMARY KEY (snapshot_date, event_key, as_of))"
                )
                self._conn.execute(
                    "INSERT INTO pool_snapshots(snapshot_date,event_key,payload_json) "
                    "SELECT snapshot_date,event_key,payload_json FROM pool_snapshots_legacy"
                )
                self._conn.execute("DROP TABLE pool_snapshots_legacy")
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
        # ms_scores engine 维迁移 (2026-09-10 24h 审计 P2-2): 旧主键 (biz_date, code)
        # 无法承载双引擎同日同码两行, ms_trend 周五落盘会把 ms_scan 同日连板评分
        # 静默顶掉; 一步到位重建 (SQLite 无法改 PK), 历史行按 payload.engine 分型
        # 迁移 (缺失时 board_leader→board 其余→trend, 与 replace 删除谓词同口径).
        ms_score_cols = {
            r["name"] for r in self._conn.execute("PRAGMA table_info(ms_scores)").fetchall()
        }
        if ms_score_cols and "engine" not in ms_score_cols:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute("ALTER TABLE ms_scores RENAME TO ms_scores_legacy_engine")
                self._conn.execute(
                    "CREATE TABLE ms_scores ("
                    "biz_date TEXT NOT NULL,"
                    "engine TEXT NOT NULL DEFAULT 'board',"
                    "code TEXT NOT NULL,"
                    "path_type TEXT NOT NULL DEFAULT '',"
                    "dim_rhythm REAL, dim_identity REAL, dim_momentum REAL,"
                    "dim_catalyst REAL, dim_flow REAL,"
                    "total_score REAL,"
                    "upside_u REAL, downside_d REAL, odds_ratio REAL,"
                    "env_coeff REAL NOT NULL DEFAULT 0.2,"
                    "payload TEXT NOT NULL DEFAULT '{}',"
                    "snapshot_at TEXT NOT NULL,"
                    "PRIMARY KEY (biz_date, engine, code))"
                )
                self._conn.execute(
                    "INSERT INTO ms_scores(biz_date,engine,code,path_type,dim_rhythm,"
                    "dim_identity,dim_momentum,dim_catalyst,dim_flow,total_score,upside_u,"
                    "downside_d,odds_ratio,env_coeff,payload,snapshot_at) "
                    "SELECT biz_date,"
                    "CASE WHEN json_valid(payload) AND json_extract(payload,'$.engine') "
                    "IN ('board','trend') THEN json_extract(payload,'$.engine') "
                    "WHEN path_type='board_leader' THEN 'board' ELSE 'trend' END,"
                    "code,path_type,dim_rhythm,dim_identity,dim_momentum,dim_catalyst,dim_flow,"
                    "total_score,upside_u,downside_d,odds_ratio,env_coeff,payload,snapshot_at "
                    "FROM ms_scores_legacy_engine"
                )
                self._conn.execute("DROP TABLE ms_scores_legacy_engine")
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
        # pool_admission_log 存量重复清理 + 自然键索引 (2026-09-11 ms 审计
        # §7#2/N3/N13): 留痕键 = (biz_date, pool_layer, code, decision)。改幂等
        # 写入前是裸 INSERT/append-only, 同日重跑逐行追加 —— 生产库实测 43,033
        # 行中 19,440 行 (45%) 为重复键冗余 (lt_primary 12,660 / ms primary
        # 3,043 / call_auction_primary 1,507 / mt mid 997; 09-08 单日 14,885)。
        # #5049 的写入侧幂等只管未来写, **存量重复不会被清**, 而 cohort/validate
        # 读的是历史 → 指标分母仍被历史重复污染 (故本迁移是写侧修复的必要补口)。
        #
        # 判据 = 索引缺席 (DDL 一次性探针, 索引已在即整体跳过, 每次开库零扫描)
        # × 表内确有历史重复 (数据判据, 无重复则连 DELETE 都不发)。命中时在一个
        # 事务内「先删重复 (每组保留 MAX(id) = 最新留痕) 再建索引」——顺序不可
        # 颠倒 (先建唯一索引不存在, 本处索引是非唯一索引, 仅服务删除/分组查询),
        # 原子提交避免「删了重复但没建索引」的中间态。
        # 幂等: 重跑探针命中已存在的索引 → 空跑; 清理无重复 → DELETE 不发。
        # 对账 SQL (迁移前后行数, 生产库人工执行, 脚本不连生产库):
        #   SELECT COUNT(*) FROM pool_admission_log;                       -- 前
        #   SELECT COUNT(*) FROM (SELECT 1 FROM pool_admission_log
        #     GROUP BY biz_date,pool_layer,code,decision);                 -- 后 (去重后)
        #   SELECT COUNT(*) FROM (SELECT 1 FROM pool_admission_log
        #     WHERE id NOT IN (SELECT MAX(id) FROM pool_admission_log
        #       GROUP BY biz_date,pool_layer,code,decision));              -- 应删行数
        adm_nk_idx = self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_admission_natural_key'"
        ).fetchone()
        if adm_nk_idx is None:
            if self._conn.in_transaction:
                self._conn.commit()
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                dup_probe = self._conn.execute(
                    "SELECT 1 FROM pool_admission_log WHERE id NOT IN ("
                    "SELECT MAX(id) FROM pool_admission_log "
                    "GROUP BY biz_date,pool_layer,code,decision) LIMIT 1"
                ).fetchone()
                if dup_probe is not None:
                    cur = self._conn.execute(
                        "DELETE FROM pool_admission_log WHERE id NOT IN ("
                        "SELECT MAX(id) FROM pool_admission_log "
                        "GROUP BY biz_date,pool_layer,code,decision)"
                    )
                    logger.warning(
                        "pool_admission_log 存量去重: 删除 %d 行重复留痕 "
                        "(自然键 biz_date,pool_layer,code,decision 每组保留 MAX(id))",
                        cur.rowcount,
                    )
                self._conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_admission_natural_key ON "
                    "pool_admission_log(biz_date,pool_layer,code,decision)"
                )
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
        # 存量五列回填 (§8.1): 幂等, 失败告警不炸开库
        try:
            self.backfill_document_meta()
        except (sqlite3.Error, ValueError, KeyError) as e:
            logger.warning("存量五列回填失败 (下次开库重试): %s", e)

    def __enter__(self) -> IntelStore:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def backfill_document_meta(self) -> int:
        """存量行五列回填 (采集 SPEC §8.1, 幂等): source_id 按 URL scheme /
        旧 source 标签映射; published_at ← publish_date; authority ← 源默认
        (历史行无 author 列, 查表无命中即源默认); extra_json 如实留空
        (历史业务字段不可恢复)。返回回填行数; 重跑 0。

        _migrate 每次开库自动执行 (空集即 no-op)。
        """
        from my_trader_pkg.intel.source_registry import SOURCES

        rows = self._conn.execute(
            "SELECT doc_id, source, url, publish_date FROM documents WHERE source_id=''"
        ).fetchall()
        updates: list[tuple[str, str, float, str, str]] = []
        for r in rows:
            url = str(r["url"] or "")
            scheme = url.split("://", 1)[0] if "://" in url else ""
            sid = _LEGACY_URL_SID.get(scheme, "")
            if not sid:
                # legacy 标签兜底走**同一张权威表** (与 effective_source_id 同源) ——
                # 两处各持一份字面量正是 2026-10-06 那次 ``news`` 漂移的成因。
                sid = _LEGACY_SOURCE_LABEL_SID.get(str(r["source"] or ""), "")
            spec = SOURCES.get(sid)
            if spec is None:
                continue  # 不可映射残留: 不更新不计数, 重跑不再命中 (幂等口径)
            updates.append(
                (
                    sid,
                    spec.doc_type,
                    spec.authority,
                    r["doc_id"],
                    r["publish_date"],
                )
            )
        if not updates:
            return 0
        self._conn.executemany(
            "UPDATE documents SET source_id=?, "
            "doc_type=CASE WHEN doc_type='' THEN ? ELSE doc_type END, "
            "published_at=CASE WHEN published_at='' THEN ? ELSE published_at END, "
            "authority=CASE WHEN authority=0.5 THEN ? ELSE authority END "
            "WHERE doc_id=? AND source_id=''",
            [(sid, dtype, pub, auth, doc) for sid, dtype, auth, doc, pub in updates],
        )
        self._conn.commit()
        return len(updates)

    # ---- watermark ----
    def get_watermark(self, source: str) -> date | None:
        row = self._conn.execute(
            "SELECT last_date FROM watermarks WHERE source=?", (source,)
        ).fetchone()
        return date.fromisoformat(row["last_date"]) if row else None

    def set_watermark(self, source: str, d: date) -> None:
        self._conn.execute(
            "INSERT INTO watermarks(source,last_date,updated_at) VALUES(?,?,?) "
            "ON CONFLICT(source) DO UPDATE SET last_date=excluded.last_date,"
            "updated_at=excluded.updated_at",
            (source, d.isoformat(), _now_iso()),
        )
        self._conn.commit()

    # ---- 源健康度 (采集 SPEC §11; 每 run 每源至少一条) ----
    def record_source_health(
        self,
        source_id: str,
        run_kind: str,
        biz_date: date | str,
        ok: bool,
        *,
        latency_ms: int | None = None,
        n_rows: int | None = None,
        watermark: str = "",
        note: str = "",
        silent_empty: bool = False,
        caliber: str = "",
        commit: bool = True,
    ) -> None:
        """单源单 run 健康度记账.

        ``silent_empty`` (2026-10-05 六缺口⑤(a)): 「执行成功但零行」的独立承载面 ——
        **不得**改用 ``note`` 表达（note 有「真值 ⟺ 失败」的既有契约，见
        ``tests/test_intel_data_linkage.py:103``）。默认 False ⇒ 既有调用方零改动。

        ``caliber`` (2026-11-20 用户裁决): 本轮取数所用**金额口径**（受控值
        ``turnover`` / ``net_buy_amount``，空串 = 该源无口径概念）。与 silent_empty
        同性质的成功侧标记 —— 让下游能区分「成交总额」与「净买额替代」，不占用 note。
        """
        biz = biz_date.isoformat() if isinstance(biz_date, date) else biz_date
        self._conn.execute(
            "INSERT OR REPLACE INTO source_health(biz_date,source_id,run_kind,ok,"
            "latency_ms,n_rows,watermark,note,silent_empty,caliber) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                biz,
                source_id,
                run_kind,
                int(ok),
                latency_ms,
                n_rows,
                watermark,
                note[:500],
                int(bool(silent_empty)),
                caliber[:40],
            ),
        )
        if commit:
            self._conn.commit()

    def source_health_for(self, biz_date: date | str) -> list[dict[str, Any]]:
        """某业务日全部 source_health 行 (回放降级复现 / 晨报数据源)."""
        biz = biz_date.isoformat() if isinstance(biz_date, date) else biz_date
        rows = self._conn.execute("SELECT * FROM source_health WHERE biz_date=?", (biz,)).fetchall()
        return [dict(r) for r in rows]

    def source_health_aggregate(self, biz_date: date | str) -> list[dict[str, Any]]:
        """某日按源聚合: runs/ok_runs/n_rows 合计/最后水位与备注 (晨报健康度段).

        R2-B2: 排除 run_kind='backfill' 行 —— 回补是研究-生产隔离动作, 混入会
        把生产成功日稀释成「部分失败」(回补心跳另有独立键可见).

        2026-10-06 普查 C-① (口径一致): 再把 ``run_kind='gap'`` 与
        ``note='degraded_skip'`` 一并排除 —— 本查询是**晨报/心跳的达标率与异常
        清单**口径, 而降级判据 ``failed_source_window`` 早已排除这两类 (见其
        docstring 与 SQL)。此前只排除 backfill ⇒ 同一源同一日两面结论相反:
        生产库只读实测 62 条 gap 行 (全部 ``ok=0``, 2026-09-08~10-06) 被算进
        ``runs`` 并把 ``MAX(note)`` 顶替成 ``'gaps:…'`` —— em_724 显示 2/1 (实为
        1/1, 备注被顶替)、xinhua_roll 3/2、sina_roll/jin10/gov_flash 同型, 共
        62 对 ``(biz_date, source_id)`` 的计数/备注被算错 (``ok_runs`` 不受影响:
        gap 行恒 ``ok=0``), 晨报据 ``ok_runs < runs`` 把它们列进「异常」。
        ``degraded_skip`` (``live_scan`` 降级跳过的记账) 同属「**没跑**」而非
        「**跑失败**」, 生产库当前 0 行 —— 本处为潜在行先对齐口径; 该源的降级态
        另有 ``source_statuses()`` 红牌段可见, 不因本排除而失去可见性。
        """
        biz = biz_date.isoformat() if isinstance(biz_date, date) else biz_date
        rows = self._conn.execute(
            "SELECT source_id, COUNT(*) runs, SUM(ok) ok_runs, "
            "COALESCE(SUM(n_rows),0) n_rows, MAX(watermark) watermark, "
            "MAX(note) note FROM source_health WHERE biz_date=? "
            "AND run_kind NOT IN ('backfill','gap') "
            "AND (note IS NULL OR note != 'degraded_skip') GROUP BY source_id "
            "ORDER BY source_id",
            (biz,),
        ).fetchall()
        return [dict(r) for r in rows]

    # ---- 覆盖空洞独立观测面 (gap_probe; 2026-10-06 普查 C-②) ----
    def record_coverage_probe(
        self,
        source_id: str,
        biz_date: date | str,
        gaps: Sequence[str],
        *,
        probed_at: str = "",
        note: str = "",
    ) -> None:
        """记一次**信息时段覆盖空洞**探测结果 (每源每业务日一行, 幂等覆盖).

        为什么独立成表 (2026-10-06 普查 C-②): 该信号此前写 ``source_health`` 的
        ``run_kind='gap'`` + ``ok=0`` —— 与「源采集失败」同面且无处置路径
        (``source_status`` 恒 0 行), 而它表达的是**内容覆盖空洞** (源在跑, 只是
        某段时间没有可发内容/抓取窗有洞), **不是源故障**: 生产实测 62/62 行全
        ``ok=0`` = 100% 恒红噪声。移出后 ``ok``/达标率/红黄牌一律不再受染, 空洞
        本身仍可查 (``coverage_gap_sources``) 并由 gap_probe 打 WARNING 告警。

        无洞也写行 (``gap_count=0``) ⇒ 「查不到行」只表示**没探过**, 不再与
        「探过且无洞」混淆。

        ``note`` (2026-10-06 决策 1): **不可判定**的原因说明 —— 例如「近 24h 该
        source_id 零行」时 ``gap_count=0`` 与「探过且无洞」同形, 是本表内**唯一**
        的假绿形态。调用方把这类说明传进来后, ``gaps_note`` 会同时含 ``note:``
        前缀与 ``gaps:`` 明细, 消费方据此区分「健康无洞」与「窗口空、不可判」。
        ``gaps_note`` 截断 500 (原 source_health.note 同量级)。
        """
        biz = biz_date.isoformat() if isinstance(biz_date, date) else biz_date
        parts = []
        if note:
            parts.append("note:" + str(note))
        if gaps:
            parts.append("gaps:" + ";".join(str(g) for g in gaps))
        text = " ".join(parts)[:500]
        self._conn.execute(
            "INSERT OR REPLACE INTO coverage_gap_probes"
            "(biz_date,source_id,probed_at,gap_count,gaps_note) VALUES(?,?,?,?,?)",
            (biz, source_id, probed_at, len(gaps), text),
        )
        self._conn.commit()

    def coverage_gap_probes_for(self, biz_date: date | str) -> list[dict[str, Any]]:
        """某业务日全部空洞探测行 (含 ``gap_count=0`` 的「探过无洞」行)."""
        biz = biz_date.isoformat() if isinstance(biz_date, date) else biz_date
        rows = self._conn.execute(
            "SELECT * FROM coverage_gap_probes WHERE biz_date=? ORDER BY source_id", (biz,)
        ).fetchall()
        return [dict(r) for r in rows]

    def coverage_gap_sources(self, biz_date: date | str) -> set[str]:
        """某业务日**确有空洞**的 source_id 集合 (巡检/告警查询面)."""
        biz = biz_date.isoformat() if isinstance(biz_date, date) else biz_date
        rows = self._conn.execute(
            "SELECT source_id FROM coverage_gap_probes WHERE biz_date=? AND gap_count > 0",
            (biz,),
        ).fetchall()
        return {str(r["source_id"]) for r in rows}

    # ---- 应采条目清单 (漏采/时效校准; 2026-10-15) ----
    def record_expected_items(self, rows: Iterable[Mapping[str, Any]]) -> int:
        """幂等 upsert 应采条目 (主键 ``biz_date+source_id+item_key``); 返回写入行数.

        为什么独立成表: ``documents`` 只承载**已入库**条目, 没入库的在其中根本
        不存在 ⇒ 无法度量漏采。本表承载上游「应采」事实面, 与 documents 相减即得
        漏采/迟采分类 (口径权威 ``.task-private/intel-calib-20261015/CONTRACT.md``)。

        - 逐行经 ``collect_expected.normalize_expected_item`` 校验: **非法即 ValueError
          上抛** (fail-closed, 不静默丢行); 校验全部先于写事务 ⇒ 任一行非法则一行不写;
        - 单事务一次 commit; 空输入 ⇒ 0 (**不写不 commit**), 避免无意义写锁。
        """
        from my_trader_pkg.intel.collect_expected import normalize_expected_item

        normalized = [normalize_expected_item(r) for r in rows]
        if not normalized:
            return 0
        params = [
            (
                r["biz_date"],
                r["source_id"],
                r["item_key"],
                r["title"],
                r["listed_at"],
                r["time_precision"],
                r["observed_at"],
                r["run_kind"],
                int(r["eligible"]),
                r["note"],
                r["extra_json"],
            )
            for r in normalized
        ]
        with self._immediate_tx():
            self._conn.executemany(
                "INSERT INTO expected_items"
                "(biz_date,source_id,item_key,title,listed_at,time_precision,observed_at,"
                "run_kind,eligible,note,extra_json) VALUES(?,?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(biz_date,source_id,item_key) DO UPDATE SET "
                "title=excluded.title, listed_at=excluded.listed_at, "
                "time_precision=excluded.time_precision, observed_at=excluded.observed_at, "
                "run_kind=excluded.run_kind, eligible=excluded.eligible, "
                "note=excluded.note, extra_json=excluded.extra_json",
                params,
            )
        return len(normalized)

    def expected_items_in_window(
        self,
        *,
        source_ids: Sequence[str] | None = None,
        start: str = "",
        end: str = "",
    ) -> list[dict[str, Any]]:
        """窗内应采条目 (契约 §3.2).

        ``start``/``end`` 为 ISO 串, **含 start、不含 end**, 字典序比较 (调用方保证
        CN 偏移一致); 为空则不过滤。定位时间 = ``listed_at`` 非空 ? ``listed_at`` :
        ``observed_at``。返回每行 dict (列名同表) + ``window_time``(定位时间原文) +
        ``time_known`` (``listed_at`` 非空且 ``time_precision != 'none'``; 假 ⇒ 延迟
        不可判, 消费方禁反推)。

        排序 (biz_date, source_id, item_key) = 主键序, 报表逐条输出可复现。
        """
        from my_trader_pkg.intel.collect_expected import PRECISION_NONE

        where: list[str] = []
        params: list[Any] = []
        if source_ids is not None:
            ids = [str(s) for s in source_ids]
            if not ids:
                return []
            where.append("source_id IN (" + ",".join("?" * len(ids)) + ")")
            params.extend(ids)
        loc = "COALESCE(NULLIF(listed_at,''), observed_at)"
        # 日期粒度定位值 (列表页只有日期 ⇒ precision=day, 如 '2026-10-15') 补齐当日
        # CN 零点再比: 裸日期串在字典序下 < '2026-10-15T00:00:00+08:00', 不补会把
        # 当日全部 day 精度条目漏出窗 (契约 §2 窗界恒为整日, 故补零点不改 minute
        # 精度条目的判定)。window_time 仍回显原值 (诚实回显, 不伪造时分)。
        loc_cmp = (
            "CASE WHEN length(" + loc + ")=10 THEN " + loc + " || 'T00:00:00+08:00' "
            "ELSE " + loc + " END"
        )
        if start:
            where.append(loc_cmp + " >= ?")
            params.append(start)
        if end:
            where.append(loc_cmp + " < ?")
            params.append(end)
        sql = "SELECT * FROM expected_items"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY biz_date, source_id, item_key"
        rows = self._conn.execute(sql, tuple(params)).fetchall()
        out: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            listed = str(item.get("listed_at") or "")
            precision = str(item.get("time_precision") or "")
            item["window_time"] = listed or str(item.get("observed_at") or "")
            item["time_known"] = bool(listed) and precision != PRECISION_NONE
            out.append(item)
        return out

    def count_expected_items(self) -> int:
        """全表行数: 区分「应采清单未接线(全局 0 行)」与「窗口内无应采记录」."""
        row = self._conn.execute("SELECT COUNT(*) c FROM expected_items").fetchone()
        return int(row["c"])

    # ---- 源降级状态机 (采集 SPEC §11.2 黄红牌) ----
    def set_source_status(self, source_id: str, status: str, reason: str) -> None:
        """置 degraded/active; since 记状态进入日期, updated_at 记变更时刻 (审计留痕).

        R3-B2 (2026-09-12 F-B2-01): updated_at 与 reset_source_status 曾各写一种
        形态 (10 字符日期 vs SQLite localtime 19 字符日期时间) —— 同列承载两种
        不可比语义, 字符串序与真实时序相反; 现两处共用 _now_iso() (CN 时区秒级),
        同时去掉 `datetime('now','localtime')` 的宿主时区依赖。
        """
        from my_trader_pkg.common.tz_utils import now_cn

        today = now_cn().date().isoformat()
        self._conn.execute(
            "INSERT INTO source_status(source_id,status,since,reason,updated_at) "
            "VALUES(?,?,?,?,?) ON CONFLICT(source_id) DO UPDATE SET "
            "status=excluded.status, since=CASE WHEN status != excluded.status "
            "THEN excluded.since ELSE since END, reason=excluded.reason, "
            "updated_at=excluded.updated_at",
            (source_id, status, today, reason, _now_iso()),
        )
        self._conn.commit()

    def source_statuses(self) -> list[dict[str, Any]]:
        """全部运行时降级状态行 (晨报红牌段数据源)."""
        rows = self._conn.execute("SELECT * FROM source_status").fetchall()
        return [dict(r) for r in rows]

    def degraded_sources(self) -> set[str]:
        """当前运行时降级的 source_id 集合 (生产批读取跳过)."""
        rows = self._conn.execute(
            "SELECT source_id FROM source_status WHERE status='degraded'"
        ).fetchall()
        return {str(r["source_id"]) for r in rows}

    def reset_source_status(self, source_id: str) -> bool:
        """人工复位: degraded → active 留痕; 返回是否确有行被复位.

        R3-B2 (2026-09-12 F-B2-01): updated_at 取值改走 _now_iso() —— 原
        `datetime('now','localtime')` 既与 set_source_status 形态不一致, 又
        依赖宿主时区 (非 CN 环境叠加 8 小时量级偏移)。
        """
        cur = self._conn.execute(
            "UPDATE source_status SET status='active', reason='人工复位', "
            "updated_at=? WHERE source_id=? AND status='degraded'",
            (_now_iso(), source_id),
        )
        self._conn.commit()
        return cur.rowcount > 0

    def failed_source_window(self, biz_date: date | str, *, min_days: int) -> list[dict[str, Any]]:
        """连续 ≥min_days 个**交易日**失败且期间无成功的源 (降级评估).

        2026-10-05 六缺口⑥：判据由「近 10 自然日窗口内 ≥min_days 个失败日**且**窗口内
        零成功」改为「**以交易日为刻度的连续失败序列**」。只改计数语义 ——
        阈值 (红牌 5 / 黄牌 2)、返回结构与调用方均不动。

        改动的理由 (实测 + 用户裁决, 不重复调研):
        ① 旧口径的「窗口内零成功」是合取条件, 过严 ⇒ **生产从未触发过自动降级**
           (``source_status`` 表 0 行): ``hot_rank`` 窗口内已有 5 个失败日, 但窗口内
           另有成功日即被否; ``stcn_news``/``zqrb_news`` 各 4 个失败日同型。反向做法
           「把阈值降到 1 日」会立刻误报 11 个源 (含正常波动源), 故只能改计数语义。
        ② 周末与法定节假日 **既不计入、也不中断** 连续计数: 2026-10-01~10-07 国庆/
           中秋长假, 报刊类源「无版面」而 ``ok=0`` 属正常, 长假日不得算失败更不得
           把长假前后的失败序列判成不连续 (旧口径按自然日窗口计数, 长假后直接截断)。

        口径:
        - 只取 ``run_kind NOT IN ('backfill','gap')`` 且 ``note != 'degraded_skip'``
          的行 (研究回补/gap 探测/降级跳过行不得计入生产红牌 —— R2-B2 与
          2026-09-08 审计 P1);
        - 单个交易日只要有**任一成功行**即判该日为成功日 (打断计数); 当日全部为
          失败行才计 1 个失败交易日;
        - 从 ``biz_date`` 的最近交易日往回数: 失败交易日累加, **遇成功日即停止**;
          **无该源健康行的交易日同样停止** —— 未采集 ≠ 失败, 不得把「没跑」当成
          「连续失败」;
        - 取数窗口为 ``biz_date`` 往前 ``_FAILED_WINDOW_DAYS`` 自然日 (见该常量注释);
        - **日历覆盖期也是判据的一部分** (B3, 2026-10-05 独立审计): 窗口内越出 XSHG
          日历覆盖期的日期一律按**非交易日**处理(既不计数也不中断)并告警 —— 详见
          下方行内注。
        """
        from my_trader_pkg.market.trading_session import calendar_degraded_for, is_trading_day

        biz = biz_date if isinstance(biz_date, date) else date.fromisoformat(biz_date)
        since = biz - timedelta(days=_FAILED_WINDOW_DAYS)
        rows = self._conn.execute(
            "SELECT source_id, biz_date, ok FROM source_health "
            "WHERE biz_date >= ? AND biz_date <= ? "
            "AND run_kind NOT IN ('backfill','gap') "
            "AND (note IS NULL OR note != 'degraded_skip')",
            (since.isoformat(), biz.isoformat()),
        ).fetchall()

        failed_days_by_source: dict[str, set[str]] = {}
        succeeded: set[tuple[str, str]] = set()
        for r in rows:
            key = (str(r["source_id"]), str(r["biz_date"]))
            if int(r["ok"]) == 1:
                succeeded.add(key)
            else:
                failed_days_by_source.setdefault(key[0], set()).add(key[1])
        if not failed_days_by_source:
            return []

        # 窗口内交易日 (升序); 非交易日只跳过, 不产生任何计数或中断。
        # 逐源重复查日历是纯浪费, 故整窗只按日历算一次。
        #
        # B3 (2026-10-05 独立审计, 时间炸弹): **日历覆盖期必须先断言再当交易日用**。
        # ``is_trading_day`` 对覆盖期外日期是 fail-open(工作日→True, 只有周末/兜底
        # 节假日表命中才→False), 而 XSHG ``last_session`` 随 exchange_calendars 版本
        # 钉死(4.13.2 实测 2026-12-31) ⇒ **2027-01-01 起**(含 2027 春节 02-05~02-12)
        # 的工作日被整批误判为交易日: 实测 ``stcn_news`` 在 2027-02-05/08/09/10/11
        # 全 ``ok=0`` 即报 ``failed_days=5`` 命中红牌线 ⇒ 假降级 + 自动跳源。
        #
        # 本函数在此 fail-closed: 越界日按**非交易日**处理(既不计数也不中断),
        # 并显式 WARNING 使其可见。方向选择理由 —— 抛明确错误会让整个 intel 批
        # 因日历过期而停摆(且异常面比"判定偏保守"更难收敛); 「按非交易日」只让
        # 降级判定**偏保守**(越界期最多漏报降级, 由既有 ``calendar-coverage``
        # 哨兵盯防), 而误报会**停掉健康源** —— 两害相权取其轻。
        # 覆盖期内的判定仍完全归 XSHG 日历(权威源唯一, 本处不另造日历逻辑;
        # ``calendar_degraded_for`` 是 trading_session 的公开覆盖期权威入口)。
        # 边界: 日历整体不可用(库缺失/边界不可解析)时 ``calendar_degraded_for``
        # 返回 False, 判定退回 ``is_trading_day`` 的既有 fail-open —— 那是**瞬时
        # 故障**面, 与"确定性过期"分开处置(见 trading_session 债-09b)。
        trading_days: list[date] = []
        uncovered: list[date] = []
        for i in range((biz - since).days + 1):
            d = since + timedelta(days=i)
            if calendar_degraded_for(d):
                uncovered.append(d)
            elif is_trading_day(d):
                trading_days.append(d)
        if uncovered:
            logger.warning(
                "failed_source_window: 取数窗口 %s ~ %s 有 %d 日越出 XSHG 日历覆盖期"
                "(首 %s / 末 %s) —— 越界日按**非交易日**处理(fail-closed), 既不计数也"
                "不中断连续失败交易日; 请升级 exchange_calendars 并重启进程, 否则"
                "该窗口的降级判定偏保守(漏报)。",
                since,
                biz,
                len(uncovered),
                uncovered[0],
                uncovered[-1],
            )

        out: list[dict[str, Any]] = []
        for source_id, fail_dates in failed_days_by_source.items():
            consecutive = 0
            # 从最近交易日往回: 成功日或无健康行的交易日 ⇒ 连续序列断开
            for d in reversed(trading_days):
                day = d.isoformat()
                if (source_id, day) in succeeded or day not in fail_dates:
                    break
                consecutive += 1
            # consecutive == 0 表示「最近交易日不是失败日」(并非任意失败源);
            # 故 min_days <= 0 也不得把这类源当命中返回。
            if consecutive > 0 and consecutive >= min_days:
                out.append({"source_id": source_id, "failed_days": consecutive})
        out.sort(key=lambda r: str(r["source_id"]))  # 确定性输出 (旧 GROUP BY 亦为字典序)
        return out

    def zero_row_sources(self, biz_date: date | str, *, days: int = 3) -> list[dict[str, Any]]:
        """近 days 日 ok=1 且 n_rows 恒为 0 的源 (静默空跑观测面, B2 审计 L2).

        fetcher 家族契约是「吞异常返回空」, 源彻底挂死时健康度恒绿、
        红牌永不可达 —— 本查询补观测 (source_doctor 只报告, 不参与降级
        状态机; n_rows 未记录的 run 不计入统计口径)。
        """
        biz = biz_date.isoformat() if isinstance(biz_date, date) else biz_date
        since = (date.fromisoformat(biz) - timedelta(days=days - 1)).isoformat()
        rows = self._conn.execute(
            "SELECT source_id, COUNT(*) AS runs, "
            "SUM(CASE WHEN n_rows > 0 THEN 1 ELSE 0 END) AS rows_runs "
            "FROM source_health WHERE biz_date >= ? AND biz_date <= ? AND ok = 1 "
            "AND n_rows IS NOT NULL AND run_kind != 'backfill' GROUP BY source_id "
            "HAVING runs > 0 AND rows_runs = 0",
            (since, biz),
        ).fetchall()
        return [dict(r) for r in rows]

    # ---- 池快照 as_of 版本枚举 (采集 SPEC §12.3 get_pool_asof 数据源) ----
    def snapshot_asofs(self, d: date) -> list[str]:
        """某业务日已有的快照 as_of 版本 (升序 HH:MM)."""
        rows = self._conn.execute(
            "SELECT as_of FROM snapshot_seals WHERE kind='pool' AND biz_date=? "
            "AND state='sealed' AND provenance='sealed' ORDER BY as_of",
            (d.isoformat(),),
        ).fetchall()
        return [str(r["as_of"]) for r in rows]

    # ---- documents ----
    def _identity_merge_target(self, key: tuple[str, str, str, str]) -> str:
        """已在库同文档 ``doc_id`` (四项逐字节全同); 无 ⇒ ``""`` (只读, 零写入).

        走 ``idx_documents_source_url``: ``EXPLAIN QUERY PLAN`` 为
        ``SEARCH documents USING INDEX idx_documents_source_url (source_id=? AND url=?)``,
        生产库只读副本实测单条中位 **0.030ms** (n=200; 无该索引时同语句沿 source_id 桶为
        中位 27.6ms、p90 107.9ms, ``WHERE url=?`` 则因 url 无索引退化为全表 SCAN,
        中位 133.5ms、最坏 395ms)。判据逐字节: SQLite 默认 BINARY 排序规则, 不做任何归一化。

        ``LIMIT 1``: 同 (source_id,url) 多行是既有合法形态, 命中任一行即为同文档,
        取值留痕只用于日志。
        """
        sid, url, title, content = key
        row = self._conn.execute(
            "SELECT doc_id FROM documents WHERE source_id=? AND url=? AND title=? AND content=? "
            "LIMIT 1",
            (sid, url, title, content),
        ).fetchone()
        return str(row["doc_id"]) if row else ""

    def insert_document(self, rec: dict[str, Any], *, _commit: bool = True) -> bool:
        """幂等插入 (全仓**唯一** ``INSERT ... INTO documents`` 咽喉); 返回 False 表示**未新增**。

        三种事实 (R3-B2 F-B2-02 + 2026-10-06 #4 阶段 3):
        - 重复采集: ``doc_id`` 已存在 (幂等命中, 常态);
        - PIT 拒收: ``published_at`` 晚于当前时刻 (§9.3), 文档**未落库**;
        - **保守内容同一性命中**: ``(source_id,url,title,content)`` 四项逐字节全同的
          同文档已在库 (跨链双写/重复采集) ⇒ 复用已在库 ``doc_id``、本链零写入。
          ``source_id`` 为**空**的记录**不参与**该判据 (2026-10-06 Lead 裁决:
          来源维度失效 ⇒ 一律判为不同、两条都留; 见 :func:`_identity_merge_participates`)。

        三者布尔面不可区分 (一律 False): PIT 拒收量经 ``self.pit_rejected_docs``
        计数, 同一性命中量经 ``self.identity_merged_docs`` 计数 —— 调用方若需分辨,
        按前后差值取, 勿自行重算判据或时戳。空 ``source_id`` **拒绝参与合并**的写入
        次数另经 ``self.identity_skipped_empty_source_docs`` 计数 (该情形返回 True,
        即真的新增)。该计数**口径 = 「空 source_id 且走到本判据的写入次数」**, 原文
        「本可判同一但因来源维度失效而放弃合并」属**过度声明** (2026-10-06 独立审计
        条件③ 更正): 要判「真存在同四项候选」得在热路径上对空 ``source_id`` 再跑一次
        四元组查询, 而生产 ``source_id=''`` 现 0 行 ⇒ 该查询常态是纯开销; 故选择
        **如实描述**而非收窄条件 (留痕目的 = 发现「有未映射来源在写库」的键漂移面)。

        判据位置 (2026-10-06 独立审计条件④ 登记): 判据在 **PIT 闸之后** ⇒
        「``published_at`` 为未来时戳 **且** 四项逐字节全同」的记录按**拒收**记账,
        计入 ``self.pit_rejected_docs``, **不**计入 ``identity_merged_docs``
        (若判据前置则计数归属反向)。两者对调用方都返回 False、都不写入, 布尔面本就
        不可分; 变化的只是**计数归属面** —— 上收前该情形由各链自建判据处理, 同样
        不产生任何可见计数。

        判据**唯一权威** = :func:`content_identity` (本模块, 全仓唯一四元组构造点)。
        2026-10-06 用户裁决后上收至此: 任何链 (含未来新链) 只要经本方法写库即受同一
        判据保护, 不再依赖各链自建查重。只治增量 —— 既有行一字不改、一行不删,
        不做历史迁移, 不改 ``doc_id`` 生成。

        采集 SPEC C2 扩展键 (全部可选, 缺省自动兜底):
        source_id / doc_type / authority / published_at / extra_json;
        author 用于权威度兜底 (authority 未显式给定时按注册表权威表解析).
        """
        from my_trader_pkg.intel.source_registry import SOURCES, authority_for

        source_id = effective_source_id(rec)
        spec = SOURCES.get(source_id)
        if rec.get("authority") is not None:
            authority = float(rec["authority"])
        else:
            authority = authority_for(str(rec.get("author") or ""), spec.authority if spec else 0.5)
        published_at = str(rec.get("published_at") or rec.get("publish_date") or "")
        # R2 轨道 C (G2 限期项, 采集 SPEC §9.3): 未来时戳拦截 —— published_at
        # 晚于 ingested_at 的文档落库即破坏 PIT (回放窗口过滤会静默丢弃, 双盲);
        # 口径: 同为 ISO 8601 字符串字典序比较 (仓内单一时区口径 CN_TZ 下成立),
        # 天级 (publish_date 兜底) 同样被覆盖。拒绝 = 拒落库 + 计数器可见
        # (statistics 计数依赖调用方; 此处 warning 留痕)。
        _now = _now_iso()
        if published_at and published_at > _now:
            logger.warning(
                "documents 拒收未来时戳 (PIT §9.3): doc_id=%s published_at=%s > %s",
                rec.get("doc_id"),
                published_at[:19],
                _now[:19],
            )
            # R3-B2 (F-B2-02): 拒收与去重同返 False, 此处计数是唯一可分辨出口
            self.pit_rejected_docs += 1
            return False
        # ---- 幂等判据 (保守内容同一性) 唯一收口点 ----
        # 位置刻意在 PIT 闸**之后** (未来时戳仍按拒收记账, 不改其计数语义)、在
        # _ner_augment_symbols **之前** (命中即零写入 —— 不给 NER 补标任何开词典/
        # 落任何面的机会, 「本链零写入」才是真的)。
        #
        # **空 source_id 拒绝参与合并** (2026-10-06 Lead 裁决, 参与面开关 =
        # :func:`_identity_merge_participates`): ``source_id`` 为空时四元组的**来源维度
        # 失效** ⇒ 两个**不同来源**的记录若 ``url/title/content`` 逐字节相同, 会被
        # **误判为同一篇** (不可逆: 命中即零写入, 被挡掉的那条不留任何痕迹) ⇒
        # 空 ``source_id`` 一律**判为不同**、两条都留: 「宁可少合并, 绝不错合并」。
        # 留痕: ``self.identity_skipped_empty_source_docs`` 计数 + warning 日志, 使
        # 「有 source_id 为空的记录写库」在批次/巡检面可见 —— 否则这种情况返回 True,
        # 与正常新增在布尔面**完全同形**, 运维无从发现 (下一次开库回填还会把同一行
        # 改成非空 source_id, 那正是本条要防的键漂移面)。计数口径**只到这一层**: 每条
        # 空 ``source_id`` 写入都 +1, **不区分**是否真存在同四项候选 (见本方法 docstring)。
        if _identity_merge_participates(source_id):
            key = content_identity(rec, source_id)
            merged_into = self._identity_merge_target(key)
        else:
            self.identity_skipped_empty_source_docs += 1
            logger.warning(
                "source_id 为空 ⇒ 拒绝参与内容同一性合并 (判为不同, 两条都留); doc_id=%s url=%s",
                rec.get("doc_id"),
                str(rec.get("url") or "")[:120],
            )
            merged_into = ""
        if merged_into:
            self.identity_merged_docs += 1
            logger.debug(
                "内容同一性命中 (四项逐字节全同), 复用 doc_id=%s: %s",
                merged_into,
                str(rec.get("title") or "")[:40],
            )
            return False
        # P5 L0 增量接线: 落库前经 _ner_augment_symbols 对利好三源/空 symbols
        # 文档 NER 补标 (惰性 + 容错, 见该函数 docstring)。
        symbols = _ner_augment_symbols(self, rec, rec.get("symbols", []))
        cur = self._conn.execute(
            "INSERT OR IGNORE INTO documents(doc_id,source,url,title,content,"
            "publish_date,symbols,event_kind,direction,ingested_at,"
            "source_id,doc_type,authority,published_at,extra_json) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                rec["doc_id"],
                rec["source"],
                rec["url"],
                rec["title"],
                rec.get("content", ""),
                rec["publish_date"],
                json.dumps(symbols, ensure_ascii=False, allow_nan=False),
                rec.get("event_kind"),
                rec.get("direction"),
                _now,
                source_id,
                str(rec.get("doc_type") or ""),
                authority,
                published_at,
                json.dumps(rec.get("extra_json") or {}, ensure_ascii=False, allow_nan=False),
            ),
        )
        # 归因跟踪入口延迟到 pending 同事务写入后提交；其他调用方保持原边界。
        if _commit:
            self._conn.commit()
        return cur.rowcount > 0

    # ---- 归因处理状态 (2026-10-15): 「采集落库」×「归因完成」可区分 ----
    def _mark_attribution_pending_in_tx(self, doc_id: str) -> bool:
        """事务内把无状态行的文档记为 ``pending`` (不提交); 返回是否写入。

        **只给确实落库且无状态行的文档写入**：跨键内容合并、PIT 拒收不造孤儿。
        - 重复投喂同一文档且它已 ``done`` ⇒ **不重置**为 pending, 不重加工 (要求 8);
        - 已有 ``pending``/``failed`` ⇒ 不动, ``attempts`` 累计数保持跨轮语义。
        """
        now = _now_iso()
        cur = self._conn.execute(
            "INSERT INTO doc_attribution_state(doc_id,status,attempts,last_error,"
            "created_at,updated_at) "
            "SELECT ?,?,0,'',?,? WHERE EXISTS(SELECT 1 FROM documents WHERE doc_id=?) "
            "AND NOT EXISTS("
            "SELECT 1 FROM doc_attribution_state WHERE doc_id=?)",
            (doc_id, ATTRIBUTION_STATE_PENDING, now, now, doc_id, doc_id),
        )
        return cur.rowcount > 0

    def insert_document_with_attribution(
        self, rec: dict[str, Any], *, attribution_pending: bool = False
    ) -> bool:
        """落库 + (可选) 写 `pending` 归因状态行, **同事务**; 返回是否新增文档.

        `attribution_pending=True` 时状态行与 documents 插入在**一个提交**内落盘
        ⇒ 不存在「文档已落库、处理状态未写」的状态窗口 (要求 4): 进程若在此提交前
        被杀, 两者都未落; 若在之后被杀, 两者都在 (下轮可恢复)。

        默认 `attribution_pending=False` 时行为与 `insert_document` + 提交**逐步等价**
        (既有调用方零影响; 本方法不改 `insert_document` 的语义与计数面)。
        """
        with self._conn:
            ok = bool(self.insert_document(rec, _commit=False))
            if attribution_pending:
                self._mark_attribution_pending_in_tx(str(rec["doc_id"]))
        return ok

    def flush(self) -> None:
        """提交当前挂起写事务 (供「跨多个状态方法的一次原子落盘」的调用方收口).

        归因处理状态机刻意**不在每个方法内部提交**: 失败事实 (`note_attribution_failure`)
        与完成事实 (`mark_attribution_done`) 需与调用方的判定边界一致, 由调用方在
        处理该条结束时 `flush()` 一次。语义与 `insert_document` 等既有写方法的
        收尾提交等价。
        """
        self._conn.commit()

    def attribution_state_get(self, doc_id: str) -> tuple[str, int] | None:
        """取该文档的 ``(status, attempts)``; 无状态行返回 None (历史遗留=未知)."""
        row = self._conn.execute(
            "SELECT status, attempts FROM doc_attribution_state WHERE doc_id=?", (doc_id,)
        ).fetchone()
        if row is None:
            return None
        return str(row["status"]), int(row["attempts"])

    def mark_attribution_done(self, doc_id: str) -> bool:
        """标记归因**按契约完成** (含噪声过滤/合法零命中的零行结果); 返回是否有状态行.

        完成判据是「``engine.attribute`` 正常返回」, **不是** ``doc_attribution``
        是否有行 —— 零行同样 done, 否则噪声/空命中会被无限重试 (要求 5/6)。
        状态只前进不回退: 已在 done 的文档再标一次是幂等 no-op。
        """
        now = _now_iso()
        cur = self._conn.execute(
            "UPDATE doc_attribution_state SET status=?, last_error='', updated_at=? "
            "WHERE doc_id=? AND status<>?",
            (ATTRIBUTION_STATE_DONE, now, doc_id, ATTRIBUTION_STATE_DONE),
        )
        return cur.rowcount > 0

    def note_attribution_failure(self, doc_id: str, *, error: str, max_attempts: int) -> str:
        """记一次归因失败: 尝试数 +1, 达上限转 ``exhausted``, 否则 ``failed``; 返回新状态.

        ``attempts`` 持久在状态行 ⇒ 重试预算**跨进程生效** (不依赖内存失败列表)。
        调用方负责: 状态行不存在时**不得**调用本方法创建失败事实
        (历史遗留文档处理状态未知, 不因怕漏而全量补处理 —— 返回值恒为 ``""``)。
        """
        row = self._conn.execute(
            "SELECT status, attempts FROM doc_attribution_state WHERE doc_id=?", (doc_id,)
        ).fetchone()
        if row is None:
            return ""
        attempts = int(row["attempts"]) + 1
        status = (
            ATTRIBUTION_STATE_EXHAUSTED
            if attempts >= int(max_attempts)
            else ATTRIBUTION_STATE_FAILED
        )
        self._conn.execute(
            "UPDATE doc_attribution_state SET status=?, attempts=?, last_error=?, updated_at=? "
            "WHERE doc_id=?",
            (status, attempts, str(error)[:_ATTRIBUTION_ERROR_MAX], _now_iso(), doc_id),
        )
        return status

    def attribution_pending_docs(self, *, limit: int) -> list[str]:
        """可恢复键：有文档者优先，各组最旧优先，上限 ``limit``。

        `exhausted`/`done` 与**无状态行**的历史文档都不在返回集内; 后者经
        :meth:`attribution_state_counts` 的 ``unknown`` 计数可见。``limit`` 由调用方
        按现有单轮上限口径给；旧孤儿在剩余槽位记失败，不挤占真实文档恢复额度。
        """
        cap = max(0, int(limit))
        if cap == 0:
            return []
        marks = ",".join("?" * len(ATTRIBUTION_STATES_RETRYABLE))
        sql = _ATTRIBUTION_RETRYABLE_SQL.format(  # nosec B608 —— 占位符参数化, marks 仅问号组成
            marks=marks
        )
        rows = self._conn.execute(sql, (*ATTRIBUTION_STATES_RETRYABLE, cap)).fetchall()
        return [str(r["doc_id"]) for r in rows]

    def attribution_state_counts(self) -> dict[str, int]:
        """各归因状态行数 + ``unknown`` (有文档无状态行) —— 状态可见性口径.

        ``unknown`` 是**历史限制的可见化**: 旧库既有文档无状态行, 本表上线后
        不自动补处理 (要求 10), 但计数必须报出来, 避免「没有归因行 = 待处理」
        被下一步误当默认。只扣除确有文档的状态行，旧孤儿不能抵扣历史未知。
        """
        counts = {state: 0 for state in ATTRIBUTION_STATES}
        for row in self._conn.execute(
            "SELECT status, COUNT(*) c FROM doc_attribution_state GROUP BY status"
        ).fetchall():
            key = str(row["status"])
            if key in counts:
                counts[key] = int(row["c"])
        docs_n = int(self._conn.execute("SELECT COUNT(*) c FROM documents").fetchone()["c"])
        state_n = int(
            self._conn.execute(
                "SELECT COUNT(*) c FROM doc_attribution_state s "
                "JOIN documents d ON d.doc_id=s.doc_id"
            ).fetchone()["c"]
        )
        counts["unknown"] = max(0, docs_n - state_n)
        return counts

    def document_rec_for_attribution(self, doc_id: str) -> dict[str, Any] | None:
        """按 doc_id 取重建归因调用所需记录 (恢复路径用; 行不存在返回 None).

        只读 documents **既有列**, 不合成 `doc_attribution` 事实; `symbols`/
        `extra_json` 解析失败按空值兜底 (与 `insert_document` 写入面同口径)。
        """
        row = self._conn.execute("SELECT * FROM documents WHERE doc_id=?", (doc_id,)).fetchone()
        if row is None:
            return None
        rec = dict(row)
        for key, default in (("symbols", []), ("extra_json", {})):
            payload = str(rec.get(key) or "")
            if not payload:
                rec[key] = default
                continue
            try:
                rec[key] = json.loads(payload)
            except (TypeError, ValueError):
                rec[key] = default
        return rec

    # ---- 语义簇 (1C-⑥) ----
    def cluster_of(self, doc_id: str) -> str | None:
        row = self._conn.execute(
            "SELECT cluster_id FROM documents WHERE doc_id=?", (doc_id,)
        ).fetchone()
        return row["cluster_id"] if row else None

    def find_nearest_cluster(self, vec: list[float]) -> tuple[str, float] | None:
        """余弦近邻; 无簇返回 None. 质心矩阵批内只解码一次 (逐篇全表解码致 irm_full 停摆)."""
        if self._cluster_index is None:
            from my_trader_pkg.intel.cluster_index import CentroidIndex

            self._cluster_index = CentroidIndex()
        self._cluster_index.refresh(self._conn)
        return cast("tuple[str, float] | None", self._cluster_index.nearest(vec))

    def cluster_index_stats(self) -> dict[str, Any] | None:
        """本进程近邻质心矩阵的规模快照 (簇数/矩阵字节/载入次数); 本批未聚簇则 None."""
        return None if self._cluster_index is None else self._cluster_index.load_stats()

    def create_cluster(self, cluster_id: str, doc_id: str, vec: list[float]) -> None:
        """建簇并挂载首文档 (clusters INSERT + documents UPDATE 同一写事务).

        #11 并发修 (2026-10-06 普查): 原实现两条语句之间**无显式写事务**,
        且在事务中段 ``commit()`` —— 被 :meth:`add_doc_to_cluster` 的
        ``_immediate_tx`` 包着调用时, 该 commit 会把**外层的写事务提前提交**
        (外层随后的 rollback 变成 no-op, 半成品落库)。改为整体包
        ``_immediate_tx``: 无活动事务时 ``BEGIN IMMEDIATE`` 立即取写锁串行化
        写者; 已在事务内时 ``_immediate_tx`` 只让行不重复 BEGIN, 事务边界归
        上层, 且**不再中途 commit** ⇒ 失败可由外层整体回滚。同 F-01 口径。
        """
        with self._immediate_tx():
            now = _now_iso()
            self._conn.execute(
                "INSERT INTO clusters(cluster_id,centroid_json,doc_count,created_at,"
                "updated_at) VALUES(?,?,1,?,?)",
                (cluster_id, json.dumps(vec, ensure_ascii=False, allow_nan=False), now, now),
            )
            self._conn.execute(
                "UPDATE documents SET cluster_id=? WHERE doc_id=?",
                (cluster_id, doc_id),
            )
        if self._cluster_index is not None:
            self._cluster_index.set_centroid(cluster_id, vec)

    def add_doc_to_cluster(self, cluster_id: str, doc_id: str, vec: list[float]) -> None:
        """增量质心: centroid = (old*n + vec)/(n+1).

        F-01 (20261003 审计): 质心是读-改-写 —— SELECT 事务外时两进程交错
        后提交者以陈旧质心/计数覆写, 簇质心失真; 整体包 ``_immediate_tx``。
        """
        with self._immediate_tx():
            row = self._conn.execute(
                "SELECT centroid_json, doc_count FROM clusters WHERE cluster_id=?",
                (cluster_id,),
            ).fetchone()
            if not row:
                self.create_cluster(cluster_id, doc_id, vec)
                return
            import numpy as np

            old = np.asarray(json.loads(row["centroid_json"]), dtype=float)
            n = int(row["doc_count"])
            centroid = ((old * n + np.asarray(vec, dtype=float)) / (n + 1)).tolist()
            self._conn.execute(
                "UPDATE clusters SET centroid_json=?, doc_count=?, updated_at=? WHERE cluster_id=?",
                (
                    json.dumps(centroid, ensure_ascii=False, allow_nan=False),
                    n + 1,
                    _now_iso(),
                    cluster_id,
                ),
            )
            self._conn.execute(
                "UPDATE documents SET cluster_id=? WHERE doc_id=?",
                (cluster_id, doc_id),
            )
            self._conn.commit()
        if self._cluster_index is not None:
            self._cluster_index.set_centroid(cluster_id, centroid)

    def count_documents(self, on_date: str | None = None) -> int:
        if on_date:
            row = self._conn.execute(
                "SELECT COUNT(*) c FROM documents WHERE publish_date=?", (on_date,)
            ).fetchone()
        else:
            row = self._conn.execute("SELECT COUNT(*) c FROM documents").fetchone()
        return int(row["c"])

    def latest_document_publish_date(self) -> str:
        """情报文档源最新发布日 (停更探测只读面, 2026-09-12 收敛).

        承接原调用方裸 SQL ``SELECT MAX(publish_date) FROM documents``
        (``ms/review.py`` 排雷面情报源停更闸)。**诚实空**: 表无行/全空值
        一律返回空串 (调用方不得把空串当"最新"), 查询异常照旧上抛由调用方
        自行降级 (旧实现 try/except 语义原样保留)。
        """
        row = self._conn.execute("SELECT MAX(publish_date) AS m FROM documents").fetchone()
        return str((row["m"] if row is not None else "") or "")

    def st_validation_snapshot(
        self, *, as_of: date | None = None, include_live_table: bool = False
    ) -> dict[str, Any]:
        """st_validate 统计面只读汇总 (B07/C 轨 2026-09-12: 承接 st/validate.py 裸 SQL).

        指定 as_of 时，按业务日（含当日）截止。只有当日报告显式读取可变现表，
        历史报告的现表指标返回 None；不指定日期保留现表诊断口径。
        - 覆盖计数 / 去重标的数（防「同码反复入场虚增样本」，2026-09-12 裁决 §1.4）；
        - 空仓能力对照读**只增**的 pool_admission_log（2026-09-11 A-B04-3 P2：
          st_pool_entries 可变，同码再入会清 exited_at/exit_reason → 历史退出计数丢失），
          配对口径 = 「各准入业务日之前最近一期 env」（A-B04-4 P2：盘前批消费昨日盘后档，
          旧实现同日 join 会把 D 日 16:30 的档位套到 D 日 08:30 的准入上 → 退潮日误报 core 非空）；
        - profit_surge 降档计数旁路（2026-09-12 裁决 §1.8：降档是减仓非清仓，
          不写 exited_at / 不落 rejected 台账，由 payload 幂等标记统计保证可观测）。
        """

        cutoff = (as_of or date.max).isoformat()

        def _n(sql: str) -> int:
            return int(self._conn.execute(sql, (cutoff,)).fetchone()["n"])

        gate_rows = self._conn.execute(
            "SELECT reason, COUNT(*) AS n FROM pool_admission_log "
            "WHERE pool_layer IN ('st_watch','st_core') AND decision='rejected' "
            "AND biz_date <= ? GROUP BY reason",
            (cutoff,),
        ).fetchall()
        exit_counts = None
        reduce_n = None
        if include_live_table or as_of is None:
            exit_rows = self._conn.execute(
                "SELECT exit_reason, COUNT(*) AS n FROM st_pool_entries "
                "WHERE exited_at IS NOT NULL AND exit_reason IS NOT NULL "
                "GROUP BY exit_reason"
            ).fetchall()
            exit_counts = {str(r["exit_reason"]): int(r["n"]) for r in exit_rows}
            reduce_row = self._conn.execute(
                "SELECT COUNT(*) AS n FROM st_pool_entries "
                "WHERE payload LIKE '%profit_surge_reduced%true%'"
            ).fetchone()
            reduce_n = int(reduce_row["n"])
        return {
            "score_n": _n("SELECT COUNT(*) AS n FROM st_scores WHERE biz_date <= ?"),
            "score_distinct_codes": _n(
                "SELECT COUNT(DISTINCT code) AS n FROM st_scores WHERE biz_date <= ?"
            ),
            "env_n": _n("SELECT COUNT(*) AS n FROM st_env WHERE biz_date <= ?"),
            "core_admitted_n": _n(
                "SELECT COUNT(*) AS n FROM pool_admission_log WHERE pool_layer='st_core' "
                "AND decision='admitted' AND biz_date <= ?"
            ),
            "core_admitted_distinct_codes": _n(
                "SELECT COUNT(DISTINCT code) AS n FROM pool_admission_log "
                "WHERE pool_layer='st_core' AND decision='admitted' AND biz_date <= ?"
            ),
            "ebb_env_n": _n(
                "SELECT COUNT(*) AS n FROM st_env WHERE stage IN ('退潮','冰点') AND biz_date <= ?"
            ),
            "ebb_admitted_n": _n(
                "SELECT COUNT(*) AS n FROM pool_admission_log a "
                "WHERE a.pool_layer='st_core' AND a.decision='admitted' AND a.biz_date <= ? "
                "AND (SELECT e.stage FROM st_env e WHERE e.biz_date < a.biz_date "
                "ORDER BY e.biz_date DESC LIMIT 1) IN ('退潮','冰点')"
            ),
            "gate_counts": {str(r["reason"]): int(r["n"]) for r in gate_rows},
            "exit_counts": exit_counts,
            "reduce_n": reduce_n,
        }

    def chain_map_snapshot_asof(self, biz_date: date) -> dict[str, Any] | None:
        """<= biz_date 的最近一期题材成员切片 payload (B07/C 轨 2026-09-12).

        承接 st/factors.py 裸 SQL：低吸族判定按历史完整切片建成员索引，
        **缺切片不回填当前成员**（避免幸存者偏差）；完整切片形状/时间戳校验失败诚实 None。
        """
        # 统一委托 theme_db 的完整切片校验：形状、版本、归属日、created_at
        # 一致性及截止日未来时间均须通过；不能让 st 因子旁路读取未经校验的坏切片。
        from my_trader_pkg.intel.theme_db import load_chain_map_snapshot

        return load_chain_map_snapshot(self, biz_date)

    def documents_by_event_kinds(
        self,
        direction: str,
        event_kinds: tuple[str, ...],
        start: str,
        end: str,
        *,
        with_published_at: bool = False,
    ) -> list[dict[str, Any]]:
        """按方向 + 事件类 + 发布日窗口读 documents 原始行 (B07/C 轨 2026-09-12).

        只做 SQL 封装（不解析 symbols）——域内解析与失败留痕留在调用方
        （``st/regulatory.py`` 的「损坏诚实跳过、留痕不静默」语义不变）。

        SQL 文本取自模块级 ``documents_event_kinds_sql``（**唯一出处**）——批外只读消费方
        （如 bc 基率回放走 ``read_only_rows``）与本方法共用同一份，改动只会发生在一处；
        有钉子把两者钉在一起（``tests/bc/test_baserate_b8_legs.py``）。
        """
        if not event_kinds:
            return []
        rows = self._conn.execute(
            documents_event_kinds_sql(len(event_kinds), with_published_at=with_published_at),
            (direction, *event_kinds, start, end),
        ).fetchall()
        return [dict(r) for r in rows]

    def documents_on(
        self,
        d: date,
        *,
        direction: str | None = None,
    ) -> list[dict[str, Any]]:
        """指定日文档 (晨报利空清单数据源); direction 过滤可选."""
        sql = "SELECT symbols,event_kind,direction,title FROM documents WHERE publish_date=?"
        params: tuple[Any, ...] = (d.isoformat(),)
        if direction:
            sql += " AND direction=?"
            params = (*params, direction)
        rows = self._conn.execute(sql, params).fetchall()
        return [
            {
                "symbols": json.loads(r["symbols"] or "[]"),
                "event_kind": r["event_kind"],
                "direction": r["direction"],
                "title": r["title"],
            }
            for r in rows
        ]

    # ---- events ----
    def upsert_event(
        self,
        event_key: str,
        code: str,
        theme_id: str | None,
        doc_id: str,
        verdict: dict[str, Any],
        *,
        doc_authority: float = 0.5,
        today: date | None = None,
        title_fp: str = "",
        fp_window_days: int = 3,
    ) -> tuple[int, bool]:
        """簇近似: (code, kind) 键; 返回 (簇累计证据数, 是否今日首证).

        SPEC 20260907 A1/B1:
        - 首证判定: last_doc_date != today → is_first_today=True (续期门槛);
        - 指纹免计: title_fp 命中近 fp_window_days 的 recent_fps → 该文档
          不计证据、不刷 last_doc_date (重复宣导既不入发酵度也不续期);
        - today 恒传批 biz_date (回放/回补语义一致, 禁真墙钟混用).
        doc_authority 语义不变 (事件级权威 = 构成文档最大值).

        F-01 (20261003 审计 D09-1): doc_ids 合并是读-改-写 —— SELECT 在事务
        外时两进程交错, 后提交者以陈旧 doc_ids 整列覆写先提交者 (丢 doc);
        整体包 ``_immediate_tx`` 串行化。
        """
        now = _now_iso()
        day = today.isoformat() if today else now[:10]
        with self._immediate_tx():
            row = self._conn.execute(
                "SELECT doc_ids, last_doc_date, recent_fps FROM events WHERE event_key=?",
                (event_key,),
            ).fetchone()
            doc_ids = json.loads(row["doc_ids"]) if row else []
            recent = json.loads(row["recent_fps"]) if row and row["recent_fps"] else []
            is_first_today = not row or (row["last_doc_date"] or "") != day
            if title_fp:
                # B1: 同题指纹近窗免计 (交易日近似自然日; 窗口参数来自 cfg)
                cutoff = (date.fromisoformat(day) - timedelta(days=fp_window_days)).isoformat()
                dup = any(fp["fp"] == title_fp and fp["d"] >= cutoff for fp in recent)
                if dup:
                    # 重复宣导: 只刷新 verdict/authority, 不计证据不刷首证
                    self._conn.execute(
                        "INSERT INTO events(event_key,code,theme_id,doc_ids,verdict_json,"
                        "authority,created_at,updated_at,last_doc_date,recent_fps) "
                        "VALUES(?,?,?,?,?,?,?,?,?,?) "
                        "ON CONFLICT(event_key) DO UPDATE SET theme_id=excluded.theme_id,"
                        "verdict_json=excluded.verdict_json,"
                        "authority=MAX(events.authority, excluded.authority),"
                        "updated_at=excluded.updated_at",
                        (
                            event_key,
                            code,
                            theme_id,
                            json.dumps(doc_ids, ensure_ascii=False, allow_nan=False),
                            json.dumps(verdict, ensure_ascii=False, allow_nan=False),
                            doc_authority,
                            now,
                            now,
                            row["last_doc_date"] if row else "",
                            json.dumps(recent, ensure_ascii=False, allow_nan=False),
                        ),
                    )
                    self._conn.commit()
                    # 重复宣导未计证据 → 恒非首证 (调用方不得据此续期)
                    return len(doc_ids), False
            if doc_id not in doc_ids:
                doc_ids.append(doc_id)
            if is_first_today and title_fp:
                recent = [fp for fp in recent if fp.get("fp") != title_fp]
                recent.insert(0, {"d": day, "fp": title_fp})
                recent = recent[:3]
            self._conn.execute(
                "INSERT INTO events(event_key,code,theme_id,doc_ids,verdict_json,"
                "authority,created_at,updated_at,last_doc_date,recent_fps) "
                "VALUES(?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(event_key) DO UPDATE SET theme_id=excluded.theme_id,"
                "doc_ids=excluded.doc_ids,verdict_json=excluded.verdict_json,"
                "authority=MAX(events.authority, excluded.authority),"
                "updated_at=excluded.updated_at,"
                "last_doc_date=excluded.last_doc_date,"
                "recent_fps=excluded.recent_fps",
                (
                    event_key,
                    code,
                    theme_id,
                    json.dumps(doc_ids, ensure_ascii=False, allow_nan=False),
                    json.dumps(verdict, ensure_ascii=False, allow_nan=False),
                    doc_authority,
                    now,
                    now,
                    day,
                    json.dumps(recent, ensure_ascii=False, allow_nan=False),
                ),
            )
            self._conn.commit()
            return len(doc_ids), is_first_today

    def attach_l3(self, event_key: str, l3: dict[str, Any]) -> None:
        """L3 深抽结果挂档 (1C-⑦): events.verdict_json["l3"] + 池条目 falsifier/pool_tag."""
        row = self._conn.execute(
            "SELECT verdict_json FROM events WHERE event_key=?", (event_key,)
        ).fetchone()
        if row:
            verdict = json.loads(row["verdict_json"] or "{}")
            verdict["l3"] = l3
            self._conn.execute(
                "UPDATE events SET verdict_json=? WHERE event_key=?",
                (json.dumps(verdict, ensure_ascii=False, allow_nan=False), event_key),
            )
        falsifier = str(l3.get("falsifier") or "")
        if falsifier and falsifier != "无":
            self._conn.execute(
                "UPDATE pool_entries SET falsifier=? WHERE event_key=? AND exited_at IS NULL",
                (falsifier[:60], event_key),
            )
        # 2026-11-23 审计 §5-4: L3 产出 pool_tag 后回写 pool_entries (此前 99.4% 未分池)。
        # 失败 (旧库缺列/锁冲突) 不阻塞 L3 主链, 仅留日志; 值域与 llm._L3_POOL_TAGS 单源。
        pool_tag = str(l3.get("pool_tag") or "")
        if pool_tag:
            from my_trader_pkg.intel.llm import _L3_POOL_TAGS

            if pool_tag in _L3_POOL_TAGS:
                try:
                    self._conn.execute(
                        "UPDATE pool_entries SET pool_tag=? WHERE event_key=? AND exited_at IS NULL",
                        (pool_tag, event_key),
                    )
                except sqlite3.Error as exc:
                    logger.warning("L3 pool_tag 回写失败 (%s): %s", event_key, exc)
        self._conn.commit()

    def mark_needs_review(self, event_key: str) -> None:
        """L3 低置信翻转 needs_review (v4 硬规则 3 的 L3 版)."""
        self._conn.execute(
            "UPDATE pool_entries SET needs_review=1 WHERE event_key=? AND exited_at IS NULL",
            (event_key,),
        )
        self._conn.commit()

    def backfill_source_urls(self) -> int:
        """存量条目来源回填: events.doc_ids[0] → documents.url (幂等)."""
        rows = self._conn.execute(
            "SELECT event_key FROM pool_entries WHERE source_url='' AND exited_at IS NULL"
        ).fetchall()
        n = 0
        for r in rows:
            ev = self._conn.execute(
                "SELECT doc_ids FROM events WHERE event_key=?", (r["event_key"],)
            ).fetchone()
            if not ev:
                continue
            try:
                doc_ids = json.loads(ev["doc_ids"] or "[]")
            except json.JSONDecodeError:
                logger.debug(
                    "事件 doc_ids 解析失败跳过: event_key=%r", r["event_key"], exc_info=True
                )
                continue
            if not doc_ids:
                continue
            doc = self._conn.execute(
                "SELECT url FROM documents WHERE doc_id=?", (doc_ids[0],)
            ).fetchone()
            if doc and doc["url"]:
                self._conn.execute(
                    "UPDATE pool_entries SET source_url=? WHERE event_key=?",
                    (str(doc["url"])[:300], r["event_key"]),
                )
                n += 1
        self._conn.commit()
        return n

    # ---- S 级实时通道 (P2) ----
    def insert_s_level(
        self,
        url: str,
        code: str,
        title: str,
        direction: str = "利好",
    ) -> None:
        self._conn.execute(
            "INSERT OR IGNORE INTO s_level_events(ts,url,code,title,direction) VALUES(?,?,?,?,?)",
            (_now_iso(), url, code, title, direction),
        )
        self._conn.commit()

    def latest_s_levels(self, limit: int = 20) -> list[dict[str, Any]]:
        rows = self._conn.execute(S_LEVEL_LATEST_SQL, (limit,)).fetchall()
        return [dict(r) for r in rows]

    # ---- 重大政策转折点 (2026-12-05) ----
    def insert_policy_turn(
        self,
        *,
        event_key: str,
        level: str,
        body: str,
        signals: str,
        title: str,
        url: str,
        source_id: str,
        published_at: str,
    ) -> bool:
        """同 event_key 幂等; 返回是否为新事件 (新事件才进投递队列)。"""
        cur = self._conn.execute(
            "INSERT OR IGNORE INTO policy_turn_events(event_key,ts,level,body,signals,title,"
            "url,source_id,published_at) VALUES(?,?,?,?,?,?,?,?,?)",
            (event_key, _now_iso(), level, body, signals, title, url, source_id, published_at),
        )
        self._conn.commit()
        return cur.rowcount > 0

    def pending_policy_turn_notifies(self, max_attempts: int) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT id,level,body,signals,title,url,source_id,published_at"
            " FROM policy_turn_events WHERE notify_state='pending' AND notify_attempts < ?"
            " ORDER BY id",
            (max_attempts,),
        ).fetchall()
        return [dict(r) for r in rows]

    def mark_policy_turn_notify(
        self, row_id: int, state: str, detail: str, max_attempts: int
    ) -> None:
        """写回一次投递结果; pending 且次数耗尽 → gave_up (留痕, 不再重试)。"""
        self._conn.execute(
            "UPDATE policy_turn_events SET notify_attempts = notify_attempts + 1,"
            " notify_detail = ?,"
            " notify_state = CASE WHEN ? = 'pending' AND notify_attempts + 1 >= ?"
            " THEN 'gave_up' ELSE ? END WHERE id = ?",
            (detail, state, max_attempts, state, row_id),
        )
        self._conn.commit()

    def last_seen_days(
        self,
        today: date,
        *,
        theme_id: str | None = None,
        code: str | None = None,
        exclude_event_key: str = "",
    ) -> int | None:
        """新颖度燃料: 题材或标的最近一次事件距今天数; 无历史返回 None (首次).

        供 upsert_event **之前**调用 (排除当前 event_key 亦为防御) ——
        先查历史再入库, 否则事件会把自己当冷饭.

        SQL 为静态串 (B608): theme_id 传 None 时 ``theme_id=NULL`` 恒不匹配,
        等价于条件缺席; 排除键为空串时同样恒不匹配自身.
        """
        if not (theme_id or code):
            return None
        row = self._conn.execute(
            "SELECT MAX(updated_at) m FROM events WHERE (theme_id=? OR code=?) AND event_key!=?",
            (theme_id, code, exclude_event_key),
        ).fetchone()
        if not row or not row["m"]:
            return None
        try:
            last = datetime.fromisoformat(row["m"]).date()
        except ValueError:
            return None
        return (today - last).days

    # ---- pool ----
    @contextmanager
    def replay_pool_decision_at(self, effective_at: datetime) -> Iterator[None]:
        """在独立回放库写历史池决策时间，封存及留痕仍记录实际生成时间。"""
        from my_trader_pkg.common.tz_utils import as_cn

        previous = self._replay_pool_time
        self._replay_pool_time = as_cn(effective_at).isoformat(timespec="seconds")
        try:
            yield
        finally:
            self._replay_pool_time = previous

    def seed_replay_pool_entries(self, payloads: list[dict[str, Any]]) -> None:
        """向独立回放的空活表装入已校验截面，原样保留成员及决策时间。"""
        with self._immediate_tx():
            if self._conn.execute("SELECT 1 FROM pool_entries LIMIT 1").fetchone():
                raise ValueError("回放池已初始化，拒绝装入前驱")
            self._conn.executemany(
                "INSERT INTO pool_entries(event_key,code,name,theme_id,pool_tag,relevance,"
                "business_pct,reason_summary,source_url,four_q_json,composite,event_grade,"
                "freshness,source_count,needs_review,entered_at,last_renewed_at,exited_at,"
                "exit_reason,falsifier,magnitude) VALUES(:event_key,:code,:name,:theme_id,"
                ":pool_tag,:relevance,:business_pct,:reason_summary,:source_url,:four_q_json,"
                ":composite,:event_grade,:freshness,:source_count,:needs_review,:entered_at,"
                ":last_renewed_at,:exited_at,:exit_reason,:falsifier,:magnitude)",
                payloads,
            )

    def upsert_pool_entry(self, e: PoolEntry, *, last_renewed_at: str | None = None) -> bool:
        """入池/续期/再入复活. 返回 True=本次新增.

        SPEC 20260907 A1: last_renewed_at 显式透传时用之 (同日重复证据不续期,
        由 _enter_event 判定后回传原值); 默认 now 语义不变.

        冲突更新必须连 exited_at/exit_reason 一起换成入参值 (新入参恒为
        None): 冷却期满后同 event_key 再入 (run_batch 冷却闸放行路径) 若
        保留旧 exited_at, load_active_pool (WHERE exited_at IS NULL) 永远
        看不到该条 → 再入假成功 (admission 记 admitted 但池不可见),
        24h 审计 20260825 修复。

        entered_at 语义 (2026-11-23 审计 §3.4): 续期 (活跃条目) 保持首次入池
        时间; 再入 (已出池条目) 重置为本次入池时间 —— 否则沿用上次驻留的
        entered_at, tenure 立即超限出池 (当日续期即 tenure 出池 35 条)。

        F-01 (20261003 审计): source_count 的 max(旧值+1) 读-改-写在 SELECT
        事务外, 两进程交错时后提交者覆盖先提交者的计数; 包 ``_immediate_tx``。
        """
        now = self._replay_pool_time or _now_iso()
        with self._immediate_tx():
            row = self._conn.execute(
                "SELECT source_count, entered_at, exited_at FROM pool_entries WHERE event_key=?",
                (e.event_key,),
            ).fetchone()
            if row:
                e.source_count = max(e.source_count, int(row["source_count"]) + 1)
                # 续期 (活跃条目) 保持首次入池时间; 再入 (已出池条目) 重置为本次入池,
                # 否则沿用上次驻留的 entered_at → tenure 立即超限出池 (审计 §3.4)。
                if row["exited_at"] is None:
                    e.entered_at = row["entered_at"]
                else:
                    e.entered_at = now
            else:
                e.entered_at = now
            e.last_renewed_at = last_renewed_at or now
            self._conn.execute(
                "INSERT INTO pool_entries(event_key,code,name,theme_id,pool_tag,"
                "relevance,business_pct,reason_summary,source_url,four_q_json,composite,"
                "event_grade,freshness,source_count,needs_review,entered_at,"
                "last_renewed_at,exited_at,exit_reason,magnitude) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(event_key) DO UPDATE SET name=excluded.name,"
                "theme_id=excluded.theme_id,pool_tag=excluded.pool_tag,"
                "relevance=excluded.relevance,business_pct=excluded.business_pct,"
                "reason_summary=excluded.reason_summary,"
                "source_url=excluded.source_url,"
                "four_q_json=excluded.four_q_json,composite=excluded.composite,"
                "event_grade=excluded.event_grade,freshness=excluded.freshness,"
                "source_count=excluded.source_count,"
                "needs_review=excluded.needs_review,"
                "entered_at=excluded.entered_at,"
                "last_renewed_at=excluded.last_renewed_at,"
                "exited_at=excluded.exited_at,exit_reason=excluded.exit_reason,"
                "magnitude=excluded.magnitude",
                (
                    e.event_key,
                    e.code,
                    e.name,
                    e.theme_id,
                    e.pool_tag,
                    e.relevance,
                    e.business_pct,
                    e.reason_summary,
                    e.source_url,
                    json.dumps(e.four_q, ensure_ascii=False, allow_nan=False),
                    e.composite,
                    e.event_grade,
                    e.freshness,
                    e.source_count,
                    int(e.needs_review),
                    e.entered_at,
                    e.last_renewed_at,
                    e.exited_at,
                    e.exit_reason,
                    e.magnitude,
                ),
            )
            self._conn.commit()
            return row is None

    def pool_entry_by_key(self, event_key: str) -> PoolEntry | None:
        """按事件键取池条目 (含已出池, 供续期判定取历史 freshness/last_renewed_at)."""
        row = self._conn.execute(
            "SELECT * FROM pool_entries WHERE event_key=?", (event_key,)
        ).fetchone()
        return self._row_to_entry(row) if row else None

    def load_active_pool(self) -> list[PoolEntry]:
        rows = self._conn.execute("SELECT * FROM pool_entries WHERE exited_at IS NULL").fetchall()
        return [self._row_to_entry(r) for r in rows]

    def update_entry_state(
        self,
        event_key: str,
        freshness: float,
        exited_at: str | None = None,
        exit_reason: str | None = None,
    ) -> None:
        if exited_at is not None and self._replay_pool_time is not None:
            exited_at = self._replay_pool_time
        self._conn.execute(
            "UPDATE pool_entries SET freshness=?, exited_at=?, exit_reason=? "
            "WHERE event_key=? AND exited_at IS NULL",
            (freshness, exited_at, exit_reason, event_key),
        )
        self._conn.commit()

    def downgrade_entry(
        self,
        event_key: str,
        factor: float,
        note: str,
        grade_s: float,
        grade_a: float,
        grade_b: float,
    ) -> tuple[int, int]:
        """证伪联动降权 (8-19 复盘缺口收口): composite×factor + 分级重算 + 降至 C 出池.

        不除名 —— 留待次日竞价表现自然淘汰 (v9 §4.3 瓦解判别器是
        分流信号而非一票否决); 只动活跃条目.
        原子版 (2026-08-21 审计): composite 更新/分级/出池判定全部在 SQL
        内基于库内现值完成 —— 防并发批次 renewal 后的应用级 lost update
        (旧实现读-算-写, 以陈旧 composite 为基数覆盖对方刚写入的新值,
        reason_summary 追加同源互踩).
        返回 (仍活跃被降权条数, 降至 C 出池条数)。
        """
        cur = self._conn.execute(
            "UPDATE pool_entries SET "
            " composite = ROUND(composite * ?, 4),"
            " event_grade = CASE"
            "   WHEN ROUND(composite * ?, 4) >= ? THEN 'S'"
            "   WHEN ROUND(composite * ?, 4) >= ? THEN 'A'"
            "   WHEN ROUND(composite * ?, 4) >= ? THEN 'B'"
            "   ELSE 'C' END,"
            " exited_at = CASE WHEN ROUND(composite * ?, 4) < ? THEN ? ELSE exited_at END,"
            " exit_reason = CASE WHEN ROUND(composite * ?, 4) < ? THEN 'falsify_downgrade'"
            "   ELSE exit_reason END,"
            " reason_summary = substr(COALESCE(reason_summary, '') || ?, 1, 60)"
            " WHERE event_key=? AND exited_at IS NULL"
            " RETURNING event_key, exited_at",
            (
                factor,
                factor,
                grade_s,
                factor,
                grade_a,
                factor,
                grade_b,
                factor,
                grade_b,
                self._replay_pool_time or _now_iso(),
                factor,
                grade_b,
                note,
                event_key,
            ),
        ).fetchall()
        self._conn.commit()
        exited = sum(1 for r in cur if r["exited_at"])
        return len(cur) - exited, exited

    def snapshot_pool(self, d: date, as_of: str = "15:45") -> int:
        """首写封存整个时段（包括空集）；重跑返回原截面数量并给出冲突状态。

        时段闸 (2026-10-29 事故 pool:2026-10-29:15:45): 02:07-02:21 的盘后批把
        尚未到来的 15:45 槽封成 51 行——该批自身 added=51 / pool_size=51, 内容就是
        当批新入库的回购公告; 当天正式 15:45 批因「已封存」静默返回旧截面、不再重写。
        业务日维度本身没有错 (02:21 时 2026-10-29 已是「当日」), 错在时段维度。
        自此只允许封存已到达的槽:
        - 业务日等于当日且当前时刻早于该时段 → 拒绝 (WARNING + 审计 not_due, 返回 0);
        - 槽已存在但凭据为提前封存, 或凭据与 pool_snapshots 计数/哈希不一致 →
          只记 conflict 审计 + ERROR, 不删除、不覆盖, 由 repair_pool_seal 受控修复;
        - 正常首写 → 写快照行 + 凭据, 审计 sealed。
        每次调用都写 snapshot_seal_audit, 结果同时暴露在 self.last_seal_status。
        """
        from my_trader_pkg.common.tz_utils import CN_TZ, now_cn
        from my_trader_pkg.intel.time_axis import normalize_as_of

        as_of = normalize_as_of(as_of)
        now = now_cn()
        stamp = f"biz_date={d.isoformat()} as_of={as_of}"
        self.last_seal_status: dict[str, Any] = {
            "status": "unknown",
            "biz_date": d.isoformat(),
            "as_of": as_of,
        }
        slot_minutes = _slot_minutes(as_of)
        # 时钟替身 (测试/回放) 可能只实现 date(): 无时刻信息时不误判「未到点」。
        hour = getattr(now, "hour", None)
        minute = getattr(now, "minute", None)
        if (
            d == now.date()
            and isinstance(hour, int)
            and isinstance(minute, int)
            and slot_minutes is not None
            and hour * 60 + minute < slot_minutes
        ):
            self._seal_audit("not_due", d, as_of, f"now={now}")
            self.last_seal_status = {
                "status": "not_due",
                "biz_date": d.isoformat(),
                "as_of": as_of,
                "now": str(now),
            }
            logger.warning(
                "池快照时段未到，拒绝封存 (禁止为未发生时段建不可变截面): %s now=%s",
                stamp,
                now,
            )
            return 0
        # 业务日校验使用进程真实 CN 日期；测试/回放可替换 now_cn 的时刻而不应
        # 把整段历史回放日期误判成未来日。
        if d > datetime.now(CN_TZ).date():
            self._seal_audit("future_date", d, as_of, f"now={now}")
            self.last_seal_status = {
                "status": "future_date",
                "biz_date": d.isoformat(),
                "as_of": as_of,
                "now": str(now),
            }
            logger.error(
                "池快照业务日为未来日期，拒绝封存未来截面: %s now=%s",
                stamp,
                now,
            )
            return 0
        # 本入口沿用独立提交合同，先提交调用方尚未落位的活表写入。
        self._conn.commit()
        with self._immediate_tx():
            seal = self._conn.execute(
                "SELECT row_count,payload_hash,provenance,state,created_at FROM snapshot_seals "
                "WHERE kind='pool' AND biz_date=? AND as_of=?",
                (d.isoformat(), as_of),
            ).fetchone()
            if seal:
                if seal["provenance"] != "sealed":
                    raise ValueError("旧池快照未验证，不可变截面禁止覆盖")
                if seal["state"] != "sealed":
                    raise ValueError("池快照封存状态异常")
                if _pool_seal_is_premature(d, as_of, seal["created_at"]):
                    # 只报冲突: 不可变截面一旦建立就不再删改 (pool_write_retract_guard
                    # 精神), 是否重封由人工用 repair_pool_seal 受控执行。
                    detail = f"created_at={seal['created_at']} row_count={seal['row_count']}"
                    self._seal_audit("conflict_premature", d, as_of, detail)
                    self.last_seal_status = {
                        "status": "conflict_premature",
                        "biz_date": d.isoformat(),
                        "as_of": as_of,
                        "sealed_rows": int(seal["row_count"]),
                        "created_at": seal["created_at"],
                    }
                    logger.error(
                        "池快照凭据为提前封存 (时段未到即建档)，拒绝覆盖，需受控修复: %s %s",
                        stamp,
                        detail,
                    )
                    return int(seal["row_count"])
                integrity = self._seal_integrity(d, as_of, seal)
                if not integrity["ok"]:
                    self._seal_audit(
                        "conflict_integrity",
                        d,
                        as_of,
                        json.dumps(integrity, ensure_ascii=False, allow_nan=False),
                    )
                    self.last_seal_status = {
                        "status": "conflict_integrity",
                        "biz_date": d.isoformat(),
                        "as_of": as_of,
                        **integrity,
                    }
                    logger.error(
                        "池快照凭据与快照行不一致，拒绝覆盖，需受控修复: %s %s", stamp, integrity
                    )
                    return int(seal["row_count"])
                self.last_seal_status = {
                    "status": "exists_ok",
                    "biz_date": d.isoformat(),
                    "as_of": as_of,
                    "sealed_rows": int(seal["row_count"]),
                }
                return len(self.snapshot_payloads(d, as_of))
            sealed_rows = self._write_pool_seal_locked(d, as_of)
            self._seal_audit("sealed", d, as_of, f"rows={sealed_rows}")
            self.last_seal_status = {
                "status": "sealed",
                "biz_date": d.isoformat(),
                "as_of": as_of,
                "sealed_rows": sealed_rows,
            }
            return sealed_rows

    def _write_pool_seal_locked(self, d: date, as_of: str) -> int:
        """在已持有的 IMMEDIATE 事务内写快照行 + 封存凭据 (唯一写入体)。

        首写与受控重封存共用同一体: 内容来源唯一为 pool_entries 活表, 不允许
        调用方自带 payload, 避免「来源不明」的不可变截面。
        """
        rows = self._conn.execute(
            "SELECT * FROM pool_entries WHERE exited_at IS NULL ORDER BY event_key"
        ).fetchall()
        payloads = [dict(row) for row in rows]
        self._conn.executemany(
            "INSERT INTO pool_snapshots(snapshot_date,event_key,as_of,payload_json) "
            "VALUES(?,?,?,?)",
            [
                (
                    d.isoformat(),
                    row["event_key"],
                    as_of,
                    json.dumps(dict(row), ensure_ascii=False, allow_nan=False),
                )
                for row in rows
            ],
        )
        self._conn.execute(
            "INSERT INTO snapshot_seals VALUES('pool',?,?,?,?, 'sealed','sealed',?,'',?)",
            (
                d.isoformat(),
                as_of,
                len(rows),
                snapshot_payload_hash(payloads),
                _now_iso(),
                f"pool:{d.isoformat()}:{as_of}",
            ),
        )
        return len(rows)

    def _seal_integrity(self, d: date, as_of: str, seal: Any) -> dict[str, Any]:
        """重算已存快照行的计数与摘要, 与封存凭据比对 (冲突可见化)。"""
        rows = self._conn.execute(
            "SELECT payload_json FROM pool_snapshots "
            "WHERE snapshot_date=? AND as_of=? ORDER BY event_key",
            (d.isoformat(), as_of),
        ).fetchall()
        try:
            stored = [json.loads(row["payload_json"]) for row in rows]
        except (TypeError, json.JSONDecodeError) as exc:
            return {
                "ok": False,
                "stored_rows": len(rows),
                "sealed_rows": int(seal["row_count"]),
                "hash_match": False,
                "error": f"invalid_payload_json: {exc}",
            }
        recomputed = snapshot_payload_hash(stored)
        sealed_rows = int(seal["row_count"])
        hash_match = recomputed == str(seal["payload_hash"])
        return {
            "ok": len(stored) == sealed_rows and hash_match,
            "stored_rows": len(stored),
            "sealed_rows": sealed_rows,
            "hash_match": hash_match,
        }

    def _seal_audit(self, status: str, d: date, as_of: str, detail: str) -> None:
        """封存判定留痕 (只增不改), 供盘后批与人工排查消费。"""
        self._conn.execute(
            "INSERT INTO snapshot_seal_audit(kind,biz_date,as_of,status,detail,created_at) "
            "VALUES('pool',?,?,?,?,?)",
            (d.isoformat(), as_of, status, detail[:2000], _now_iso()),
        )
        self._conn.commit()

    def seal_audit_tail(self, limit: int = 20) -> list[dict[str, Any]]:
        """最近封存判定审计 (新→旧), 测试与运维只读入口。"""
        return [
            dict(row)
            for row in self._conn.execute(
                "SELECT * FROM snapshot_seal_audit ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
        ]

    def repair_pool_seal(
        self,
        d: date,
        as_of: str,
        *,
        backup_dir: Path,
        reason: str,
    ) -> dict[str, Any]:
        """受控重封存 (人工补救): 备份 → 删该槽 → 按当前活表重封 → 审计。

        仅作用于显式指定的单个槽; 备份为 JSON (凭据 + 全部快照行 + 理由),
        审计写 snapshot_seal_audit(status=repaired, detail 含备份绝对路径)。
        盘后批**不会**自动走这条路: 只报 conflict, 是否修复由人工裁决。
        """
        from my_trader_pkg.common.tz_utils import CN_TZ
        from my_trader_pkg.intel.time_axis import normalize_as_of

        as_of = normalize_as_of(as_of)
        reason = (reason or "").strip()
        if len(reason) < 10:
            raise ValueError("受控重封存必须给出不少于 10 字的理由 (审计可追溯)")
        backup_dir = Path(backup_dir)
        backup_dir.mkdir(parents=True, exist_ok=True)
        with self._immediate_tx():
            seal_row = self._conn.execute(
                "SELECT * FROM snapshot_seals WHERE kind='pool' AND biz_date=? AND as_of=?",
                (d.isoformat(), as_of),
            ).fetchone()
            if seal_row is None:
                raise ValueError(f"该槽没有封存凭据，无需修复: biz_date={d} as_of={as_of}")
            old = [
                dict(row)
                for row in self._conn.execute(
                    "SELECT * FROM pool_snapshots WHERE snapshot_date=? AND as_of=? "
                    "ORDER BY event_key",
                    (d.isoformat(), as_of),
                ).fetchall()
            ]
            stamp = datetime.now(CN_TZ).strftime("%Y%m%d_%H%M%S")
            backup_path = (
                backup_dir / f"pool_seal_{d.isoformat()}_{as_of.replace(':', '')}_{stamp}.json"
            )
            backup_path.write_text(
                json.dumps(
                    {
                        "kind": "pool_seal_repair_backup",
                        "biz_date": d.isoformat(),
                        "as_of": as_of,
                        "reason": reason,
                        "backed_up_at": _now_iso(),
                        "seal": dict(seal_row),
                        "rows": old,
                    },
                    ensure_ascii=False,
                    indent=2,
                    allow_nan=False,
                ),
                encoding="utf-8",
            )
            self._conn.execute(
                "DELETE FROM pool_snapshots WHERE snapshot_date=? AND as_of=?",
                (d.isoformat(), as_of),
            )
            self._conn.execute(
                "DELETE FROM snapshot_seals WHERE kind='pool' AND biz_date=? AND as_of=?",
                (d.isoformat(), as_of),
            )
            new_rows = self._write_pool_seal_locked(d, as_of)
            self._seal_audit(
                "repaired",
                d,
                as_of,
                f"backup={backup_path} rows_before={len(old)} rows_after={new_rows} "
                f"reason={reason}",
            )
        return {"backup": str(backup_path), "rows_before": len(old), "rows_after": new_rows}

    # ---- 对账 (1D-⑨) ----
    def delete_pool_snapshots(self, d: date) -> int:
        """删除指定业务日的全部池快照 (债-56, 2026-09-14).

        快照 write-once(债-37, INSERT OR IGNORE)后, 回放/重建链的「可重跑
        刷新」语义需要显式清道夫: replay run_day 重跑前清当日快照, 否则
        IGNORE 静默保留旧首写 → 重建读回陈旧截面。生产批**不得**调用(违反
        PIT 契约 C1); 仅回放库(rebuild_pool_series 语义)使用。
        """
        with self._immediate_tx():
            cur = self._conn.execute(
                "DELETE FROM pool_snapshots WHERE snapshot_date=?", (d.isoformat(),)
            )
            self._conn.execute(
                "DELETE FROM snapshot_seals WHERE kind='pool' AND biz_date=?", (d.isoformat(),)
            )
            return cur.rowcount

    def snapshot_dates(self, *, limit: int | None = 20) -> list[date]:
        """有池快照的业务日列表 (P2 验证样本集, 升序).

        limit=None 取全量 —— Phase 2 权重裁决门槛 40 交易日 > 旧默认 20,
        报告天数不得截断 (2026-09-08 判未达时发现 limit 20/30 触顶假封).
        """
        sql = (
            "SELECT DISTINCT biz_date AS snapshot_date FROM snapshot_seals "
            "WHERE kind='pool' AND state='sealed' AND provenance='sealed' "
            "ORDER BY biz_date DESC"
        )
        params: tuple = ()
        if limit is not None:
            sql += " LIMIT ?"
            params = (limit,)
        rows = self._conn.execute(sql, params).fetchall()
        return [date.fromisoformat(r["snapshot_date"]) for r in reversed(rows)]

    def snapshot_payloads(self, d: date, as_of: str = "") -> list[dict[str, Any]]:
        """某日快照全量 payload (P2 验证: 分级 vs 收益).

        as_of 空 = 当日最晚批次快照 (盘后最终池口径, 历史行为保持);
        显式 as_of = 精确时点截面 (回测 PIT).
        """
        return read_pool_snapshot_payloads(None, d, as_of, connection=self._conn)

    def snapshot_watch(
        self, d: date, as_of: str, payload: dict[str, Any], *, file_path: Path | None = None
    ) -> None:
        """不可变 watch 的唯一发布入口；两存储均完成后才封存。

        持久 pending 记录首写内容，文件发布或最终提交失败均抛错；同内容
        重试只补完发布，异内容不能夺取待发布或已封存的时段。
        """
        from my_trader_pkg.common.atomic_io import atomic_write_json
        from my_trader_pkg.common.audit import exclusive_file_lock
        from my_trader_pkg.intel.time_axis import normalize_as_of

        as_of = normalize_as_of(as_of)
        db_path = Path(self._conn.execute("PRAGMA database_list").fetchone()[2])
        if self._conn.in_transaction:
            raise RuntimeError("竞价双存储发布必须独立提交，不能嵌入外部事务")
        if file_path is not None and file_path.parent.resolve() != db_path.parent.resolve():
            raise ValueError("竞价文件必须与权威数据库位于同一目录")
        if (
            file_path is not None
            and file_path.name != f"auction_watch_{d:%Y%m%d}_{as_of.replace(':', '')}.json"
        ):
            raise ValueError("竞价文件名与业务日、时段自然键不一致")
        digest = snapshot_payload_hash(payload)
        snapshot_id = f"watch:{d.isoformat()}:{as_of}"
        verify_watch_payload(payload, digest)
        if payload.get("snapshot_id", snapshot_id) != snapshot_id:
            raise ValueError("竞价快照声明身份不匹配")
        lock_path = db_path.with_name(f"{db_path.name}.watch.lock")
        with exclusive_file_lock(lock_path):
            with self._immediate_tx():
                seal = self._conn.execute(
                    "SELECT * FROM snapshot_seals WHERE kind='watch' AND biz_date=? AND as_of=?",
                    (d.isoformat(), as_of),
                ).fetchone()
                if seal is not None:
                    if seal["provenance"] != "sealed" or seal["payload_hash"] != digest:
                        raise ValueError("竞价不可变截面禁止同键异内容覆盖")
                    if seal["file_name"] != (file_path.name if file_path else ""):
                        raise ValueError("竞价不可变截面禁止改变发布目标")
                    stored = self._conn.execute(
                        "SELECT payload FROM watch_chain_snapshots WHERE d=? AND as_of=?",
                        (d.isoformat(), as_of),
                    ).fetchone()
                    if stored is None:
                        raise ValueError("竞价数据库与封存摘要不匹配")
                    verify_watch_payload(json.loads(stored[0]), digest)
                else:
                    if file_path is not None and file_path.exists():
                        raise ValueError("既存竞价文件没有封存凭据，不可变截面禁止覆盖")
                    now = _now_iso()
                    self._conn.execute(
                        "INSERT INTO watch_chain_snapshots(d,as_of,payload,created_at) VALUES(?,?,?,?)",
                        (
                            d.isoformat(),
                            as_of,
                            json.dumps(payload, ensure_ascii=False, allow_nan=False),
                            now,
                        ),
                    )
                    self._conn.execute(
                        "INSERT INTO snapshot_seals VALUES('watch',?,?,?,?, 'sealed','pending',?,?,?)",
                        (
                            d.isoformat(),
                            as_of,
                            len(payload.get("entries", [])),
                            digest,
                            now,
                            file_path.name if file_path else "",
                            snapshot_id,
                        ),
                    )
            if file_path is not None:
                if file_path.exists():
                    projected = json.loads(file_path.read_text(encoding="utf-8"))
                    verify_watch_payload(projected, digest)
                else:
                    atomic_write_json(file_path, payload, durable=True)
            with self._immediate_tx():
                self._conn.execute(
                    "UPDATE snapshot_seals SET state='sealed' WHERE kind='watch' "
                    "AND biz_date=? AND as_of=? AND payload_hash=?",
                    (d.isoformat(), as_of, digest),
                )

    def snapshot_on(self, d: date, as_of: str = "") -> list[str]:
        """某日池快照的标的代码列表 (对账对象; 当时时点可得纪律).

        静态参数化 SQL (B608 收口): as_of 空 → COALESCE 落子查询取当日最新.
        """
        codes: list[str] = []
        seen: set[str] = set()
        for payload in self.snapshot_payloads(d, as_of):
            code = payload.get("code")
            if code and code not in seen:
                seen.add(code)
                codes.append(code)
        return codes

    # ---- 可投域 (股票池建设 SPEC 2026-08-24 §7) ----
    def _archive_universe_snapshot(
        self, biz_date: date, metadata_json: str, snapshot_at: str
    ) -> dict[str, Any]:
        """记录被回补重跑覆盖的旧快照身份（C1-a「覆盖即违规」的归档前提）。

        只允许覆盖 ``backfill.run_kind == "backfill"`` 的同类快照；生产快照
        （无 backfill 元信息）由调用方在覆盖前拒绝，绝不进入本函数。
        """
        try:
            previous = json.loads(metadata_json)
        except json.JSONDecodeError as exc:
            raise ValueError(f"旧快照元信息不可解析，拒绝覆盖: {biz_date}") from exc
        backfill = previous.get("backfill") if isinstance(previous, Mapping) else None
        if not isinstance(backfill, Mapping) or backfill.get("run_kind") != "backfill":
            raise ValueError(f"拒绝覆盖非回补快照: {biz_date}")
        rows = [
            {
                "code": row["code"],
                "in_investable": row["in_investable"],
                "excluded_reasons": row["excluded_reasons"],
                "adv_20d": row["adv_20d"],
                "listing_days": row["listing_days"],
                "suspension_days": row["suspension_days"],
            }
            for row in self._conn.execute(
                "SELECT code, in_investable, excluded_reasons, adv_20d, listing_days, "
                "suspension_days FROM universe_snapshots WHERE biz_date=? ORDER BY code",
                (biz_date.isoformat(),),
            ).fetchall()
        ]
        return {
            "snapshot_at": snapshot_at,
            "rows_n": len(rows),
            "investable_n": sum(int(row["in_investable"]) for row in rows),
            "payload_sha256": hashlib.sha256(
                json.dumps(rows, ensure_ascii=False, sort_keys=True, allow_nan=False).encode(
                    "utf-8"
                )
            ).hexdigest(),
            "backfill": dict(backfill),
        }

    def upsert_universe(
        self,
        biz_date: date,
        rows: list[dict[str, Any]],
        *,
        calendar_metadata: Mapping[str, Any] | None = None,
        missing_only: bool = False,
        backfill_metadata: Mapping[str, Any] | None = None,
        replace_backfill: bool = False,
    ) -> int:
        """可投域成员和日历身份同事务写入；未声明身份显式记为未知。

        ``replace_backfill`` 只用于历史回补修复后的重跑（2026-11-19 M-2）：
        允许覆盖**同业务日、同 run_kind=backfill** 的既有快照，使缺
        ``instrument_detail`` 的假产物不会永久占位；生产快照与行/元信息半
        快照一律拒绝。被替换快照的身份（snapshot_at / 行数 / 可投数 /
        payload 摘要 / 原 backfill 元信息）归档进新元信息 ``replaced_backfill``。

        生产重跑（``missing_only=False``）在**同一事务内先删该 biz_date 旧行再写**：
        ``INSERT OR REPLACE`` 只覆盖同 (biz_date, code) 行，名单缩小时上一轮多出的
        旧码（``in_investable=1``）会永久残留，等于把已出域的票继续当可投
        （UP-2）。空结论不是结论：数据故障形态（``rows`` 为空而当日已有快照）一律
        拒绝撤回，保留旧行由调用方按 degraded 处理（``pool_write_retract_guard`` §0）。
        """
        now = _now_iso()
        metadata = universe_calendar_metadata(calendar_metadata)
        if missing_only:
            metadata["backfill"] = dict(backfill_metadata or {})
        self._conn.commit()
        with self._immediate_tx():
            existing = self._conn.execute(
                "SELECT metadata_json, snapshot_at FROM universe_snapshot_metadata WHERE biz_date=?",
                (biz_date.isoformat(),),
            ).fetchone()
            rows_exist = self.universe_snapshot_exists(biz_date)
            if not rows and rows_exist and not missing_only:
                raise ValueError(f"可投域空结论不得替换当日快照，保留旧行: {biz_date}")
            replace = missing_only and replace_backfill and rows_exist
            if missing_only and not replace:
                if rows_exist or existing is not None:
                    raise ValueError(f"历史可投域已存在，拒绝覆盖: {biz_date}")
            elif replace:
                if existing is None:
                    raise ValueError(f"历史可投域缺少可核对的旧元信息，拒绝覆盖: {biz_date}")
                metadata["replaced_backfill"] = self._archive_universe_snapshot(
                    biz_date, str(existing["metadata_json"]), str(existing["snapshot_at"])
                )
            metadata_json = json.dumps(metadata, ensure_ascii=False, allow_nan=False)
            # 整日原子替换：先清同业务日旧行，再灌本轮全量结论（「行只在本次结论内
            # 存在」由此成立，缩小名单后的旧码不再残留）。
            self._conn.execute(
                "DELETE FROM universe_snapshots WHERE biz_date=?", (biz_date.isoformat(),)
            )
            self._conn.executemany(
                "INSERT OR REPLACE INTO universe_snapshots(biz_date,code,name,venue,listing_date,"
                "market,is_st,listing_days,adv_20d,suspension_days,in_investable,excluded_reasons,"
                "snapshot_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                [
                    (
                        biz_date.isoformat(),
                        r["code"],
                        r.get("name", ""),
                        r.get("venue", ""),
                        r.get("listing_date", ""),
                        r.get("market", ""),
                        int(bool(r.get("is_st"))),
                        int(r.get("listing_days") or 0),
                        r.get("adv_20d"),
                        int(r.get("suspension_days") or 0),
                        int(bool(r.get("in_investable"))),
                        json.dumps(
                            r.get("excluded_reasons") or [], ensure_ascii=False, allow_nan=False
                        ),
                        now,
                    )
                    for r in rows
                ],
            )
            self._conn.execute(
                "INSERT OR REPLACE INTO universe_snapshot_metadata(biz_date,metadata_json,snapshot_at) "
                "VALUES(?,?,?)",
                (biz_date.isoformat(), metadata_json, now),
            )
        return len(rows)

    def universe_snapshot_exists(self, biz_date: date) -> bool:
        row = self._conn.execute(
            "SELECT 1 FROM universe_snapshots WHERE biz_date=?", (biz_date.isoformat(),)
        ).fetchone()
        return row is not None

    def universe_snapshot_metadata(self, biz_date: date) -> dict[str, Any] | None:
        """当日可投域批级 metadata (只读; A1-02 消费 run_kind/执行血缘).

        行缺失或 JSON 不可解析 → ``None`` (调用方按「无血缘声明」处理; 生产写入
        路径恒写 metadata, 空值只出现在老库/测试直插行)。
        """
        row = self._conn.execute(
            "SELECT metadata_json FROM universe_snapshot_metadata WHERE biz_date=?",
            (biz_date.isoformat(),),
        ).fetchone()
        if row is None:
            return None
        try:
            metadata = json.loads(row["metadata_json"])
        except (TypeError, ValueError):
            logger.warning("universe_snapshot_metadata 不可解析: %s", biz_date)
            metadata = None
        return metadata if isinstance(metadata, dict) else None

    def universe_row(self, biz_date: date, code: str) -> dict[str, Any] | None:
        row = self._conn.execute(
            "SELECT * FROM universe_snapshots WHERE biz_date=? AND code=?",
            (biz_date.isoformat(), code),
        ).fetchone()
        if row is None:
            return None
        out = dict(row)
        try:
            out["excluded_reasons"] = json.loads(out.get("excluded_reasons") or "[]")
        except json.JSONDecodeError:
            out["excluded_reasons"] = []
        return out

    def zt_pool_rows(self, biz_date: date) -> list[dict[str, Any]]:
        """涨停池文档行 (D 日 doc_type='zt_pool', extra 已解析为字段, P1 补齐).

        返回 [{code, name, industry, board_count, break_times, seal_amount,
        first_seal, turnover, float_mv}]; 文档缺失/损坏诚实空列表 (消费侧
        fail-closed 按冰点档, §6.4).
        """
        rows = self._conn.execute(ZT_POOL_DOC_SQL, (biz_date.isoformat(),)).fetchall()
        out: list[dict[str, Any]] = []
        seen: set[str] = set()
        for r in rows:
            parsed = parse_zt_pool_doc(r["doc_id"], r["symbols"], r["extra_json"])
            if parsed is None or str(parsed["code"]) in seen:
                continue
            seen.add(str(parsed["code"]))
            out.append(parsed)
        return out

    def zt_pool_prev_date(self, biz_date: date) -> date | None:
        """<biz_date 最近一个涨停池采集日 (晋级率 D-1 对照锚, 跨周末/长假顺延).

        只认交易日; 语义与批外入口 ``read_zt_pool_prev_date`` 同源 (2026-09-13
        收敛: 两处原各持一份「降序取首行」实现, 非交易日过滤只在单点做即可)。
        """
        rows = self._conn.execute(
            ZT_POOL_PREV_DATE_SQL, (biz_date.isoformat(), _ZT_POOL_PREV_SCAN)
        ).fetchall()
        if not rows:
            return None
        return _prev_trading_day_from([str(r["publish_date"]) for r in rows])

    def market_breadth_replace(self, biz_date: date, *, rows: list[dict[str, Any]]) -> None:
        """原子替换单日全市场广度事实 (st 泳道批 16:30 顺带落盘, 幂等重跑).

        写入口纪律 (`pool_write_retract_guard.md`): 只在**过 freshness 闸的有效
        结论**上调用 —— 取数失败/行情未覆盖业务日时调用方必须直接跳过 (不调用
        本方法), 旧行保留; 单日行集由本来源唯一决定 (st 泳道), 无需来源维。
        """
        with self._conn:
            self._conn.execute(
                "DELETE FROM market_breadth WHERE biz_date=?", (biz_date.isoformat(),)
            )
            self._conn.executemany(
                "INSERT OR REPLACE INTO market_breadth(biz_date,code,close,amount,"
                "amount_base_20,is_new_high_20,is_new_low_20,bars_n) VALUES(?,?,?,?,?,?,?,?)",
                [
                    (
                        biz_date.isoformat(),
                        str(r["code"]),
                        r.get("close"),
                        r.get("amount"),
                        r.get("amount_base_20"),
                        r.get("is_new_high_20"),
                        r.get("is_new_low_20"),
                        int(r.get("bars_n") or 0),
                    )
                    for r in rows
                ],
            )

    def market_breadth_rows(self, biz_date: date) -> list[dict[str, Any]]:
        """单日广度事实行 (含表不存在场景的诚实空列表: 旧库未建表 → 空)."""
        try:
            rows = self._conn.execute(MARKET_BREADTH_SQL, (biz_date.isoformat(),)).fetchall()
        except sqlite3.OperationalError as e:
            logger.debug("market_breadth 表不可用 (旧库未建表?): %r", e)
            return []
        return [dict(r) for r in rows]

    def st_env_upsert(
        self,
        biz_date: date,
        *,
        stage: str,
        stage_score: float | None,
        thermo_stage: str = "",
        thermo_score: float | None = None,
        limit_up_cnt: int | None = None,
        limit_down_cnt: int | None = None,
        max_board: int | None = None,
        promote_rate: float | None = None,
        one_to_two: float | None = None,
        two_to_three: float | None = None,
        break_rate: float | None = None,
        yest_board_prem: float | None = None,
        mainline_conc: float | None = None,
        env_coeff: float = 0.3,
        payload: dict[str, Any] | None = None,
    ) -> None:
        """st 情绪环境日快照 upsert (同 biz_date 重跑覆盖, 幂等; §6.4/§7.2)."""
        self._conn.execute(
            "INSERT OR REPLACE INTO st_env(biz_date,stage,stage_score,thermo_stage,"
            "thermo_score,limit_up_cnt,limit_down_cnt,max_board,promote_rate,"
            "one_to_two,two_to_three,break_rate,yest_board_prem,mainline_conc,"
            "env_coeff,payload) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                biz_date.isoformat(),
                stage,
                stage_score,
                thermo_stage,
                thermo_score,
                limit_up_cnt,
                limit_down_cnt,
                max_board,
                promote_rate,
                one_to_two,
                two_to_three,
                break_rate,
                yest_board_prem,
                mainline_conc,
                env_coeff,
                json.dumps(payload or {}, ensure_ascii=False, allow_nan=False),
            ),
        )
        self._conn.commit()

    def st_env_latest(
        self, *, before: date | None = None, include_blocked: bool = False
    ) -> dict[str, Any] | None:
        """最新一期 st_env (≤before 的最近 biz_date; PIT 安全).

        默认跳过 execution_blocked=True / promotion_eligible=False 的历史回补/重建
        行（只取最近合法截面）；写侧需读原始行时显式 include_blocked=True。
        """
        sql = "SELECT * FROM st_env"
        params: list[Any] = []
        if before is not None:
            sql += " WHERE biz_date<=?"
            params.append(before.isoformat())
        sql += " ORDER BY biz_date DESC"
        rows = self._conn.execute(sql, params).fetchall()
        for raw in rows:
            item = dict(raw)
            try:
                item["payload"] = json.loads(item.get("payload") or "{}")
            except json.JSONDecodeError:
                item["payload"] = {}
            if include_blocked or _st_env_lineage_verdict(item.get("payload"))[0]:
                return item
        return None

    def st_env_by_date(
        self, biz_date: str, *, include_blocked: bool = False
    ) -> dict[str, Any] | None:
        """st_env 按业务日精确读取 (B07 收敛: st/review.py 当日档读, 替代裸 SQL)."""
        return read_st_env_by_date(
            None, biz_date, connection=self._conn, include_blocked=include_blocked
        )

    def st_signals_upsert(
        self,
        rows: list[tuple[str, str, str, int, float, str]],
        *,
        biz_date: date | None = None,
        include_regulatory: bool = False,
    ) -> None:
        """短线信号批量 upsert (同键重跑覆盖, 幂等).

        rows=[(biz_date, code, signal_type, board_count, strength, payload_json)].
        传 biz_date 时原子替换该日扫描器所属信号（包括空结果），保留其他信号源。
        P3 扫描器显式 include_regulatory，将监管信号纳入同一事务的替换范围。
        """
        scan_types = ("first_board", "promote", "break_board", "revive", "leader_new_high")
        owned_types = scan_types + (("regulatory",) if include_regulatory else ())
        if biz_date is not None and any(
            r[0] != biz_date.isoformat() or r[2] not in owned_types for r in rows
        ):
            raise ValueError("st_scan 信号日期或类型与替换范围不一致")
        with self._conn:
            if biz_date is not None:
                self._conn.execute(
                    "DELETE FROM st_signals WHERE biz_date=? AND signal_type IN (?,?,?,?,?)",
                    (biz_date.isoformat(), *scan_types),
                )
                if include_regulatory:
                    self._conn.execute(
                        "DELETE FROM st_signals WHERE biz_date=? AND signal_type='regulatory'",
                        (biz_date.isoformat(),),
                    )
            self._conn.executemany(
                "INSERT OR REPLACE INTO st_signals(biz_date,code,signal_type,board_count,"
                "strength,payload) VALUES(?,?,?,?,?,?)",
                rows,
            )

    def st_signals_by_biz(
        self,
        biz_date: str,
        *,
        signal_type: str | None = None,
        parse_payload: bool = True,
    ) -> list[dict[str, Any]]:
        """st_signals 读访问器 (B07 收敛: st/review.py 监管信号读, 替代裸 SQL 打 _conn).

        按业务日 + 可选信号类型过滤; parse_payload=False 时 payload 保持原始 JSON
        串 (review 证据包按串截断的既有语义).
        """
        if signal_type:
            rows = self._conn.execute(
                "SELECT biz_date, code, signal_type, board_count, strength, payload "
                "FROM st_signals WHERE biz_date=? AND signal_type=?",
                (biz_date, signal_type),
            ).fetchall()
        else:
            rows = self._conn.execute(
                "SELECT biz_date, code, signal_type, board_count, strength, payload "
                "FROM st_signals WHERE biz_date=?",
                (biz_date,),
            ).fetchall()
        out: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            if parse_payload:
                try:
                    item["payload"] = json.loads(item.get("payload") or "{}")
                except json.JSONDecodeError:
                    item["payload"] = {}
            out.append(item)
        return out

    def st_signals_counts_by_type(self, *, as_of: date | None = None) -> dict[str, int]:
        """st_signals 截至指定业务日按类型计数。"""
        rows = self._conn.execute(
            "SELECT signal_type, COUNT(*) AS n FROM st_signals "
            "WHERE biz_date <= ? GROUP BY signal_type",
            ((as_of or date.max).isoformat(),),
        ).fetchall()
        return {str(r["signal_type"]): int(r["n"]) for r in rows}

    def st_signals_distinct_codes_by_type(self, *, as_of: date | None = None) -> dict[str, int]:
        """st_signals 截至指定业务日按类型 distinct 标的计数 (2026-09-12 裁决 §1.4).

        与 ``st_signals_counts_by_type`` 配对: 事件行计数为主体样本量, distinct
        标的数留痕防「同码反复入场虚增样本」误读。
        """
        rows = self._conn.execute(
            "SELECT signal_type, COUNT(DISTINCT code) AS n FROM st_signals "
            "WHERE biz_date <= ? GROUP BY signal_type",
            ((as_of or date.max).isoformat(),),
        ).fetchall()
        return {str(r["signal_type"]): int(r["n"]) for r in rows}

    def st_pool_entries(
        self, layer: str | None = None, *, active_only: bool = False
    ) -> list[dict[str, Any]]:
        """st 池常驻条目 (watch/core, P4/P5 消费; P1 无写入方诚实空)."""
        sql = "SELECT * FROM st_pool_entries"
        conds: list[str] = []
        params: list[Any] = []
        if layer:
            conds.append("layer=?")
            params.append(layer)
        if active_only:
            conds.append("exited_at IS NULL")
        if conds:
            sql += " WHERE " + " AND ".join(conds)
        sql += " ORDER BY entered_at"
        rows = self._conn.execute(sql, params).fetchall()
        out: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            try:
                item["payload"] = json.loads(item.get("payload") or "{}")
            except json.JSONDecodeError:
                item["payload"] = {}
            out.append(item)
        return out

    def _st_hypothesis_set_status_impl(self, hypothesis_id: str, status: str) -> int:
        """状态流转**内层实现**: 校验受控枚举 + UPDATE, **不 commit**.

        事务边界由调用方负责 (``st_hypothesis_set_status`` 单写自行 commit;
        ``st_hypothesis_set_status_and_log`` 与台账同事务, 照
        ``_st_clear_pending_exit`` / ``st_pool_exit_and_log`` 既有做法)。
        返回受影响行数 (0 = 目标行不存在)。
        """
        if status not in ST_HYPOTHESIS_STATUSES:
            raise ValueError(f"st 假设状态非法: {status!r}（受控枚举 {ST_HYPOTHESIS_STATUSES}）")
        cur = self._conn.execute(
            "UPDATE st_hypotheses SET status=? WHERE hypothesis_id=?",
            (status, hypothesis_id),
        )
        return int(cur.rowcount or 0)

    def st_hypothesis_set_status(self, hypothesis_id: str, status: str) -> None:
        """短线假设状态流转 (受控枚举 active/falsified/realized/expired).

        2026-09-12 (B08 G9 遗留④): ``st_hypotheses`` 自建表起**恒 active** ——
        本方法补流转入口 (lt/mt/ms 各有 ``*_hypothesis_set_status``, st 缺),
        由 review 日频重排出池 (→ ``expired``) 与四闸逻辑闸退出 (→ ``falsified``,
        逻辑证伪) 调用。``realized`` 暂无触发通道 (三段空间目标价未标定, 登记
        待标定后接入)。行不存在时为空操作 (幂等, 不报错)。

        本方法 = **机械调用方**入口 (不写判定台账); 人工判定权走
        ``st_hypothesis_set_status_and_log`` (ADR 决议 B, 2026-09-13)。
        """
        self._st_hypothesis_set_status_impl(hypothesis_id, status)
        self._conn.commit()

    def _st_hypothesis_status_log_insert(
        self,
        hypothesis_id: str,
        from_status: str,
        to_status: str,
        operator: str,
        reason: str,
        decided_at: str,
    ) -> int:
        """台账插一行, **不 commit** (事务边界由调用方负责); 返回自增主键 id."""
        cur = self._conn.execute(
            "INSERT INTO st_hypothesis_status_log(hypothesis_id,from_status,to_status,"
            "operator,reason,decided_at) VALUES(?,?,?,?,?,?)",
            (hypothesis_id, from_status, to_status, operator, reason, decided_at),
        )
        return int(cur.lastrowid or 0)

    def st_hypothesis_status_log_append(
        self,
        hypothesis_id: str,
        *,
        from_status: str,
        to_status: str,
        operator: str,
        reason: str,
        decided_at: str | None = None,
    ) -> int:
        """状态变更台账**单写** (append-only; 返回自增主键 id).

        人工判定留痕 (SPEC 20260909 §1.2 第 4 条「谁在何时把哪条假设判为何态 +
        理由」可追溯)。常规调用方走 ``st_hypothesis_set_status_and_log``
        (状态 + 台账单事务); 本方法是「只补台账」的窄口, 供历史回填/外部登记。
        """
        if to_status not in ST_HYPOTHESIS_STATUSES:
            raise ValueError(f"st 假设状态非法: {to_status!r}（受控枚举 {ST_HYPOTHESIS_STATUSES}）")
        if not str(reason or "").strip():
            raise ValueError("st 假设状态变更理由 (reason) 必填非空 —— 审计要件")
        log_id = self._st_hypothesis_status_log_insert(
            hypothesis_id,
            from_status,
            to_status,
            str(operator or ""),
            str(reason).strip(),
            decided_at or _now_iso(),
        )
        self._conn.commit()
        return log_id

    def st_hypothesis_status_log_rows(
        self, hypothesis_id: str | None = None
    ) -> list[dict[str, Any]]:
        """状态变更台账读取 (可按 ``hypothesis_id`` 过滤; 唯一读面).

        排序 = ``(hypothesis_id, id)`` (id 自增即写入时序), 便于按假设回放流转链。
        """
        sql = ST_HYPOTHESIS_STATUS_LOG_SQL
        params: list[Any] = []
        if hypothesis_id is not None:
            sql += " WHERE hypothesis_id=?"
            params.append(hypothesis_id)
        sql += ST_HYPOTHESIS_STATUS_LOG_ORDER_BY_SQL
        return [dict(r) for r in self._conn.execute(sql, params).fetchall()]

    def st_hypothesis_set_status_and_log(
        self,
        hypothesis_id: str,
        status: str,
        *,
        operator: str,
        reason: str,
        decided_at: str | None = None,
    ) -> dict[str, Any] | None:
        """人工判定状态流转 + 台账**单事务** (ADR 决议 B, 2026-09-13).

        语义:
        - 返回 ``None`` = 目标假设不存在 —— 状态与台账**均未写** (调用方据此 404);
        - 返回 ``{from_status, to_status, changed, log_id, decided_at}``。
        - **幂等口径**: 目标状态 == 当前状态视为「未发生流转」—— 状态不写、
          台账不写 (``changed=False``, ``log_id=None``), 防空转/重放把审计面灌水;
          重复提交不报错。
        - ``reason`` 必填非空 (判定理由是审计要件); ``status`` 受控枚举校验。
        - 复用 ``_st_hypothesis_set_status_impl`` (禁另起 UPDATE —— 写入口唯一)。

        F-02 (20261003 审计 D09-3): 前驱 SELECT 在事务外 —— 交错窗口内他方
        已流转并提交时, 本方 from_status 取陈旧值, 台账流转链断裂; SELECT
        与写段同入 ``_immediate_tx`` (体内 ``with self._conn:`` 的提交/回滚
        与外层 BEGIN IMMEDIATE 兼容 —— 事务在写段末尾收口)。
        """
        if status not in ST_HYPOTHESIS_STATUSES:
            raise ValueError(f"st 假设状态非法: {status!r}（受控枚举 {ST_HYPOTHESIS_STATUSES}）")
        reason_text = str(reason or "").strip()
        if not reason_text:
            raise ValueError("st 假设状态变更理由 (reason) 必填非空 —— 审计要件")
        with self._immediate_tx():
            row = self._conn.execute(
                "SELECT status FROM st_hypotheses WHERE hypothesis_id=?", (hypothesis_id,)
            ).fetchone()
            if row is None:
                return None
            from_status = str(row["status"])
            if from_status == status:
                return {
                    "from_status": from_status,
                    "to_status": status,
                    "changed": False,
                    "log_id": None,
                    "decided_at": None,
                }
            stamp = decided_at or _now_iso()
            with self._conn:
                self._st_hypothesis_set_status_impl(hypothesis_id, status)
                log_id = self._st_hypothesis_status_log_insert(
                    hypothesis_id, from_status, status, str(operator or ""), reason_text, stamp
                )
            return {
                "from_status": from_status,
                "to_status": status,
                "changed": True,
                "log_id": log_id,
                "decided_at": stamp,
            }

    def st_pool_upsert(
        self,
        code: str,
        layer: str,
        *,
        hypothesis_id: str | None = None,
        entered_at: str | None = None,
        entered_ts: str | None = None,
        entry_ref: float | None = None,
        next_review: str,
        payload: dict[str, Any] | None = None,
        payload_merge: bool = False,
        _commit: bool = True,
    ) -> None:
        """st 池条目 upsert (code+layer 唯一; 再入时重置 exited_at/exit_reason).

        ``_commit=False`` 供 ``st_review_batch`` 把多码池写与台账并入同一事务 (ST-N09);
        单独调用仍即时提交。

        payload_merge=True 时在旧 payload 顶层合并写入 —— 调用方声明「只更新自己
        拥有的键」, 防止整键替换抹掉跨批键 (pending_exit 等, B04 补批 2026-09-12);
        仅对连续在册行 (exited_at 为空) 合并, 退出后再入仍按新条目整键重置.
        """
        now_stamp = _now_iso()
        default_ts = entered_at if entered_at and len(entered_at) > 10 else now_stamp
        row = self._conn.execute(
            "SELECT entered_at, exited_at, entered_ts, payload FROM st_pool_entries "
            "WHERE code=? AND layer=?",
            (code, layer),
        ).fetchone()
        existing = dict(row) if row is not None else None
        now = entered_at or now_stamp
        final_ts = resolve_entered_ts(existing, entered_at, entered_ts, default_ts)
        merged = dict(payload or {})
        if payload_merge and merged and existing is not None and existing.get("exited_at") is None:
            try:
                prev = json.loads(existing.get("payload") or "{}")
            except json.JSONDecodeError:
                prev = {}
            merged = {**prev, **merged}
        self._conn.execute(
            "INSERT OR REPLACE INTO st_pool_entries(code,layer,hypothesis_id,entered_at,"
            "entered_ts,entry_ref,exited_at,exit_reason,next_review,payload) "
            "VALUES(?,?,?,?,?,?,NULL,NULL,?,?)",
            (
                code,
                layer,
                hypothesis_id,
                now,
                final_ts,
                entry_ref,
                next_review,
                json.dumps(merged, ensure_ascii=False, allow_nan=False),
            ),
        )
        if _commit:
            self._conn.commit()

    @contextmanager
    def st_review_batch(self) -> Iterator[None]:
        """多码评审的池写 / 假设写 / 准入台账写同一事务 (ST-N09): 任一码写入失败则
        本批全部回滚, 库内保持旧态, 不再出现「A 码已更新、B 码失败」的半提交。
        批内写入须以 ``_commit=False`` 调用, 事务在退出本上下文时一并提交。"""
        with self._conn:
            yield

    def _st_clear_pending_exit(self, code: str, layer: str) -> None:
        """退出即 T+1 pending 信号失效: 清 payload.pending_exit (B04 补批 2026-09-12).

        ``st_pool_exit`` 与单事务入口 ``st_pool_exit_and_log`` 共用 (禁同语义双
        实现); **不 commit** —— 事务边界由调用方负责。
        """
        row = self._conn.execute(
            "SELECT payload FROM st_pool_entries WHERE code=? AND layer=?",
            (code, layer),
        ).fetchone()
        if row is None:
            return
        try:
            prev = json.loads(row["payload"] or "{}")
        except json.JSONDecodeError:
            prev = {}
        if isinstance(prev, dict) and "pending_exit" in prev:
            prev.pop("pending_exit")
            self._conn.execute(
                "UPDATE st_pool_entries SET payload=? WHERE code=? AND layer=?",
                (json.dumps(prev, ensure_ascii=False, allow_nan=False), code, layer),
            )

    def st_pool_exit(
        self, code: str, layer: str, exit_reason: str, *, exited_at: str | None = None
    ) -> bool:
        """st 池条目退出 (SPEC §8.3 四闸受控枚举; 镜像 mt_pool_exit 口径).

        退出即 T+1 pending 信号失效: 同事务清 payload.pending_exit, 防再入时
        陈旧 pending 在 T+2 档误触发 (B04 补批 2026-09-12).

        20261003 审计 F-12 (IB-10 同型, 照 lt_pool_exit 已修形态): UPDATE 补
        ``exited_at IS NULL`` 守卫并返回 rowcount>0 —— 重复/跨日重跑不再
        漂移已退池行的 exited_at, 重复退出诚实地返回 False。
        """
        self._st_clear_pending_exit(code, layer)
        cur = self._conn.execute(
            "UPDATE st_pool_entries SET exited_at=?, exit_reason=? "
            "WHERE code=? AND layer=? AND exited_at IS NULL",
            (exited_at or _now_iso(), exit_reason, code, layer),
        )
        self._conn.commit()
        return cur.rowcount > 0

    def st_pool_exit_and_log(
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
        """st 退出 + 冷却 + 台账**三写单事务** (2026-09-12 st 审计 B07 收敛).

        原 ``st_pool_exit`` / ``record_reentry`` / ``log_admissions`` 各自 commit ——
        进程中断窗口里可「退出生效而台账缺行」（§15 四闸触发 100% 落台账失真）或
        「退出生效而冷却未登」（§8.2 冷却期内可再入）。ms 同型已修
        (``ms_pool_exit_and_log``), 本方法为 st 侧对齐; 四写语义逐字保持:
        - 退出: 清 ``payload.pending_exit`` (与 ``st_pool_exit`` 同源抽取, B04 语义
          不得因换写入口丢失) + ``UPDATE st_pool_entries`` 写 exited_at/exit_reason
          (20261004 24h 审计: 补 ``exited_at IS NULL`` 守卫 —— st 四闸主链
          重复/跨日重跑不再漂移已退池行的 exited_at);
        - 冷却: 仅 ``reenterable_at`` 非空时写 ``pool_reentry_log`` (MAX 保守取长);
        - 台账: 按 ``(biz_date, pool_layer, code, decision)`` 自然键先删后插
          (与 ``log_admissions`` 同口径, 防重跑灌水)。
        """
        now = _now_iso()
        pool_layer = f"st_{layer}"
        with self._conn:
            self._st_clear_pending_exit(code, layer)
            self._conn.execute(
                "UPDATE st_pool_entries SET exited_at=?, exit_reason=? "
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
                "WHERE biz_date=? AND pool_layer=? AND code=? AND decision=?",
                (admission_biz_date, pool_layer, code, "rejected"),
            )
            self._conn.execute(
                "INSERT INTO pool_admission_log(biz_date,pool_layer,code,decision,reason,payload,ts) "
                "VALUES(?,?,?,?,?,?,?)",
                (
                    admission_biz_date,
                    pool_layer,
                    code,
                    "rejected",
                    admission_reason,
                    admission_payload,
                    now,
                ),
            )

    def st_pool_mark_pending(self, code: str, layer: str, reason: str, signal_date: str) -> None:
        """T+1 买入日退出信号只记录不执行 (§15): payload.pending_exit 标记.

        信号最早 T+2 开盘执行 —— 本条只写标记, exited_at 由 T+2 扫描落实.
        """
        row = self._conn.execute(
            "SELECT payload FROM st_pool_entries WHERE code=? AND layer=?", (code, layer)
        ).fetchone()
        if row is None:
            return
        try:
            payload = json.loads(row["payload"] or "{}")
        except json.JSONDecodeError:
            payload = {}
        payload["pending_exit"] = {"reason": reason, "signal_date": signal_date}
        self._conn.execute(
            "UPDATE st_pool_entries SET payload=? WHERE code=? AND layer=?",
            (json.dumps(payload, ensure_ascii=False, allow_nan=False), code, layer),
        )
        self._conn.commit()

    def st_pool_patch_payload(self, code: str, layer: str, patch: dict[str, Any]) -> None:
        """池条目 payload 增量补丁 (读-改-写, 幂等; 供 lapse_days 等状态位)."""
        row = self._conn.execute(
            "SELECT payload FROM st_pool_entries WHERE code=? AND layer=?", (code, layer)
        ).fetchone()
        if row is None:
            return
        try:
            payload = json.loads(row["payload"] or "{}")
        except json.JSONDecodeError:
            payload = {}
        payload.update(patch)
        self._conn.execute(
            "UPDATE st_pool_entries SET payload=? WHERE code=? AND layer=?",
            (json.dumps(payload, ensure_ascii=False, allow_nan=False), code, layer),
        )
        self._conn.commit()

    def st_pool_mark_reduce(self, code: str, layer: str, signal_date: str) -> None:
        """profit_surge 降档 ≥50% (SPEC §8.3 动作列, 2026-09-12 裁决 §1.8).

        减仓非清仓: 幂等标记 ``payload.profit_surge_reduced=True`` + 现场减半
        ``cap_pct`` (≥50%) + 留痕信号日期; 不写 exited_at / 不入冷却 /
        不落 rejected 台账 (回撤 15% 非逻辑证伪, 骑乘族可持半仓等修复)。
        已标记条目再调不重复减半 (幂等)。
        """
        row = self._conn.execute(
            "SELECT payload FROM st_pool_entries WHERE code=? AND layer=?", (code, layer)
        ).fetchone()
        if row is None:
            return
        try:
            payload = json.loads(row["payload"] or "{}")
        except json.JSONDecodeError:
            payload = {}
        if payload.get("profit_surge_reduced"):
            return
        payload["profit_surge_reduced"] = True
        payload["profit_surge_signal_date"] = signal_date
        cap = payload.get("cap_pct")
        if isinstance(cap, (int, float)) and cap > 0:
            payload["cap_pct"] = round(float(cap) * 0.5, 2)
            payload["profit_surge_reduce_note"] = f"降档 50% ({signal_date})"
        self._conn.execute(
            "UPDATE st_pool_entries SET payload=? WHERE code=? AND layer=?",
            (json.dumps(payload, ensure_ascii=False, allow_nan=False), code, layer),
        )
        self._conn.commit()

    def st_hypothesis_upsert(
        self,
        hypothesis_id: str,
        code: str,
        thesis: str,
        *,
        catalysts: list[str] | None = None,
        falsify: list[str] | None = None,
        play_type: str = "",
        t2_mid: float | None = None,
        t1_premium: float | None = None,
        stop_ref: float | None = None,
        status: str | None = None,
        _commit: bool = True,
    ) -> None:
        """st 逻辑假设 upsert (证伪条件 = 四闸机械映射 §8.3; T2/T1 空间标注
        P5 人工录入, 禁止自动预测 — §6.3).

        status=None 时修订保留既有状态 (防人工修订把 falsified 静默复活).
        created_at 同样修订保留 (B07 架构收敛批 2026-09-12: 原实现每次
        INSERT OR REPLACE 都写 now, 修订即丢弃**原始创建时刻** —— 该字段语义为
        「假设创建时间」, 随每次日频复评漂移; lt (#4910 P2) / ms 同款已修,
        st 侧漏修; 本次不引入 updated_at 列, DDL 变更超范围)。
        """
        now = _now_iso()
        existing = self._conn.execute(
            "SELECT status,created_at FROM st_hypotheses WHERE hypothesis_id=?", (hypothesis_id,)
        ).fetchone()
        final_status = status or (str(existing["status"]) if existing else "active")
        created_at = str(existing["created_at"]) if existing else now
        self._conn.execute(
            "INSERT OR REPLACE INTO st_hypotheses(hypothesis_id,code,thesis,catalysts,"
            "falsify,play_type,t2_mid,t1_premium,stop_ref,created_at,status) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            (
                hypothesis_id,
                code,
                thesis,
                json.dumps(catalysts or [], ensure_ascii=False, allow_nan=False),
                json.dumps(falsify or [], ensure_ascii=False, allow_nan=False),
                play_type,
                t2_mid,
                t1_premium,
                stop_ref,
                created_at,
                final_status,
            ),
        )
        if _commit:
            self._conn.commit()

    def st_hypotheses_rows(self, *, status: str | None = None) -> list[dict[str, Any]]:
        """st 逻辑假设列表读取 (catalysts/falsify 已解析; 可按 status 过滤).

        D-3 观测面（裁决建议文档 §2 D-3 建议 A, 2026-09-12）: 原仅单行读
        `st_hypothesis_get`（零生产调用方），状态分布无人可见 —— 「证伪即退、
        可全程审计」缺观测面。本方法为**唯一 list 读面**（日批状态分布与孤儿
        到期收口同源消费），不做第二份同语义查询。
        """
        sql = ST_HYPOTHESES_SQL
        params: list[Any] = []
        if status is not None:
            sql += " WHERE status=?"
            params.append(status)
        sql += ST_HYPOTHESES_ORDER_BY_SQL
        return [_st_hypothesis_row(row) for row in self._conn.execute(sql, params).fetchall()]

    def st_hypothesis_get(self, hypothesis_id: str) -> dict[str, Any] | None:
        """st 逻辑假设读取 (catalysts/falsify 已解析).

        登记说明 (st 审计 §0.3#3, 2026-09-13): 本方法为**研究域/测试用单行读**,
        全仓**零生产调用方**属**登记状态** (非死码待删) —— 与 ``st_hypotheses_rows``
        配合用于按 id 精确核对单条假设。**list/分布读的唯一权威 =
        ``st_hypotheses_rows``** (status 过滤 + 排序), 禁止在别处另起 SELECT
        同语义查询; 将来若有生产消费方, 优先用 list 读面 + 过滤, 而非扩写本方法。
        """
        row = self._conn.execute(
            "SELECT * FROM st_hypotheses WHERE hypothesis_id=?", (hypothesis_id,)
        ).fetchone()
        if row is None:
            return None
        return _st_hypothesis_row(row)

    def upsert_lhb_seats(self, biz_date: date | str, code: str, seats: list[object] | None) -> int:
        """席位行落库 (INSERT OR REPLACE 幂等, 回补/日批同路径).

        seats 元素 = 采集端 ``_fetch_lhb_seats`` 输出 {"营业部","买入金额",
        "卖出金额","净额"} (fetchers_phase2); 缺失/空 → 0 行 (诚实, 不伪造)。
        返回写入行数。
        """
        if not seats:
            return 0
        day = biz_date.isoformat() if isinstance(biz_date, date) else str(biz_date)
        n = 0
        for s in seats:
            if not isinstance(s, dict):
                continue
            name = str(s.get("营业部") or "").strip()
            if not name:
                continue
            buy = _to_float(s.get("买入金额"))
            sell = _to_float(s.get("卖出金额"))
            net = _to_float(s.get("净额"))
            if net is None:
                net = 0.0 if buy is None or sell is None else round(buy - sell, 2)
            self._conn.execute(
                "INSERT OR REPLACE INTO lhb_seats"
                "(biz_date, code, seat_name, buy_amt, sell_amt, net_amt, meta)"
                " VALUES(?,?,?,?,?,?,?)",
                (day, code, name, buy or 0.0, sell or 0.0, net, "{}"),
            )
            n += 1
        self._conn.commit()
        return n

    def upsert_lhb_postmove(self, rows: list[dict[str, Any]]) -> tuple[int, int]:
        """龙虎榜后验涨幅面板落库 (INSERT OR REPLACE 幂等, 回补/日批同路径).

        ``rows`` 元素 = ``fetchers_lhb_postmove.to_panel_rows`` 输出 (面板行唯一构造点):
        {"biz_date","code","name","reason","trade_id","change_rate_pct","close_price",
        "d1_pct".."d30_pct","window_state"}。**单位**: 涨跌幅列一律**百分比数值**
        (上游原值直存, 不换算成小数)。**NULL 语义**: `window_state` 逐窗口三态
        (value/pending/missing) 区分「未到期」与「已到期缺失」, 不混为一谈。

        **为什么必须 REPLACE**: 后验窗口逐日到期, 同一行的 d*_pct 会从 NULL 变实值 ⇒
        首写即冻结的 ``insert_document`` 承载不了 (见 store_schema 同表注释)。

        返回 ``(写入行数, 拒收行数)``: 逐行隔离 —— 身份键缺失/非法只丢该行并计数,
        兄弟行照常落库; 调用方据拒收数判失败, 不把坏行静默当「本来就没有」。
        """
        owned = not self._conn.in_transaction
        seen: set[tuple[str, str, str, int]] = set()
        written = 0
        rejected = 0
        now = _now_iso()
        for row in rows:
            if not isinstance(row, dict):
                rejected += 1
                logger.warning("lhb_postmove 拒收非对象行: %r", row)
                continue
            biz_date = str(row.get("biz_date") or "").strip()[:10]
            code = str(row.get("code") or "").strip()
            trade_id: int | None
            try:
                # 上游行 ID 可能是 int 或数字串; None/非数 ⇒ 拒收 (str() 只为满足 mypy 的
                # Any|None 入参, 语义不变: "None" 走 ValueError 分支)
                trade_id = int(str(row.get("trade_id")))
            except (TypeError, ValueError):
                trade_id = None
            if not biz_date or not code or trade_id is None or not 0 < trade_id < 2**63:
                rejected += 1
                logger.warning(
                    "lhb_postmove 拒收行 (身份键缺失/非法): biz_date=%r code=%r trade_id=%r",
                    row.get("biz_date"),
                    row.get("code"),
                    row.get("trade_id"),
                )
                continue
            identity = (biz_date, code, str(row.get("reason") or ""), trade_id)
            if identity in seen:
                rejected += 1
                logger.warning("lhb_postmove 拒收重复身份: %r", identity)
                continue
            seen.add(identity)
            try:
                self._conn.execute(
                    "INSERT OR REPLACE INTO lhb_postmove"
                    "(biz_date, code, reason, trade_id, name, change_rate_pct, close_price,"
                    " d1_pct, d2_pct, d5_pct, d10_pct, d20_pct, d30_pct, window_state,"
                    " collected_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        biz_date,
                        code,
                        str(row.get("reason") or ""),
                        trade_id,
                        str(row.get("name") or ""),
                        _to_float(row.get("change_rate_pct")),
                        _to_float(row.get("close_price")),
                        _to_float(row.get("d1_pct")),
                        _to_float(row.get("d2_pct")),
                        _to_float(row.get("d5_pct")),
                        _to_float(row.get("d10_pct")),
                        _to_float(row.get("d20_pct")),
                        _to_float(row.get("d30_pct")),
                        json.dumps(
                            row.get("window_state") or {}, ensure_ascii=False, allow_nan=False
                        ),
                        now,
                    ),
                )
            except sqlite3.Error as e:
                rejected += 1
                logger.warning("lhb_postmove 写入失败 %s %s: %r", biz_date, code, e)
                continue
            written += 1
        if owned:
            self._conn.commit()
        return written, rejected

    def lhb_postmove_scan_plan(self, as_of: date) -> tuple[date | None, set[date], set[date]]:
        """返回最近已尝试日、当日应复查日及存量待接管日。"""
        stamp = as_of.isoformat()
        last = self._conn.execute(
            "SELECT MAX(biz_date) FROM lhb_postmove_scan WHERE biz_date <= ?", (stamp,)
        ).fetchone()[0]
        due = self._conn.execute(
            "SELECT biz_date FROM lhb_postmove_scan WHERE next_refresh <= ? AND biz_date <= ?",
            (stamp, stamp),
        )
        old_rows = self._conn.execute(
            "SELECT DISTINCT p.biz_date FROM lhb_postmove p WHERE p.biz_date <= ? "
            "AND NOT EXISTS (SELECT 1 FROM lhb_postmove_scan s WHERE s.biz_date=p.biz_date) "
            "AND (p.d1_pct IS NULL OR p.d2_pct IS NULL OR p.d5_pct IS NULL "
            "OR p.d10_pct IS NULL OR p.d20_pct IS NULL OR p.d30_pct IS NULL)",
            (stamp,),
        )
        return (
            date.fromisoformat(last) if last else None,
            {date.fromisoformat(r[0]) for r in due},
            {date.fromisoformat(r[0]) for r in old_rows},
        )

    @contextmanager
    def _lhb_postmove_scan_transaction(self) -> Iterator[None]:
        with self._immediate_tx():
            self._conn.execute("SAVEPOINT lhb_postmove_scan_write")
            try:
                yield
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK TO SAVEPOINT lhb_postmove_scan_write")
                    self._conn.execute("RELEASE SAVEPOINT lhb_postmove_scan_write")
                raise
            else:
                self._conn.execute("RELEASE SAVEPOINT lhb_postmove_scan_write")

    def lhb_postmove_scan_generation(self, day: date) -> str:
        row = self._conn.execute(
            "SELECT generation FROM lhb_postmove_scan_generation WHERE biz_date=?",
            (day.isoformat(),),
        ).fetchone()
        return str(row[0]) if row else ""

    def _lhb_postmove_scan_can_write(
        self, day: date, as_of: date, expected_generation: str | None
    ) -> bool:
        saved = self._conn.execute(
            "SELECT as_of_day FROM lhb_postmove_scan WHERE biz_date=?", (day.isoformat(),)
        ).fetchone()
        horizon = as_of.isoformat()
        if saved is not None and saved[0] > horizon:
            return False
        return (
            expected_generation is None
            or (saved is not None and saved[0] < horizon)
            or self.lhb_postmove_scan_generation(day) == expected_generation
        )

    def _record_lhb_postmove_scan(
        self, day: date, as_of: date, status: str, next_refresh: date | None, generation: str
    ) -> None:
        self._conn.execute(
            "INSERT INTO lhb_postmove_scan VALUES(?,?,?,?) "
            "ON CONFLICT(biz_date) DO UPDATE SET as_of_day=excluded.as_of_day, "
            "status=excluded.status, next_refresh=excluded.next_refresh",
            (
                day.isoformat(),
                as_of.isoformat(),
                status,
                next_refresh.isoformat() if next_refresh else None,
            ),
        )
        self._conn.execute(
            "INSERT INTO lhb_postmove_scan_generation VALUES(?,?) "
            "ON CONFLICT(biz_date) DO UPDATE SET generation=excluded.generation",
            (day.isoformat(), generation),
        )

    def record_lhb_postmove_scan(
        self,
        day: date,
        as_of: date,
        status: str,
        next_refresh: date | None,
        *,
        expected_generation: str | None = None,
        generation: str | None = None,
    ) -> bool:
        with self._lhb_postmove_scan_transaction():
            if not self._lhb_postmove_scan_can_write(day, as_of, expected_generation):
                return False
            self._record_lhb_postmove_scan(
                day, as_of, status, next_refresh, generation or uuid.uuid4().hex
            )
            return True

    def write_lhb_postmove_scan(
        self,
        rows: list[dict[str, Any]],
        day: date,
        as_of: date,
        next_refresh: date | None,
        *,
        empty: bool = False,
        expected_generation: str | None = None,
        generation: str | None = None,
    ) -> tuple[int, int, str]:
        """版本检查在任何面板/覆盖写之前，前驱变化的并发旧结果不得落库。"""
        with self._lhb_postmove_scan_transaction():
            if not self._lhb_postmove_scan_can_write(day, as_of, expected_generation):
                return 0, 0, "superseded"
            current = generation or uuid.uuid4().hex
            if empty:
                conflict = bool(self.lhb_postmove_rows(day))
                self._record_lhb_postmove_scan(
                    day,
                    as_of,
                    "failed" if conflict else "empty",
                    as_of if conflict else None,
                    current,
                )
                return 0, 0, "empty_conflicts_with_existing_rows" if conflict else "empty"
            written, rejected = self.upsert_lhb_postmove(rows)
            self._record_lhb_postmove_scan(
                day,
                as_of,
                "failed" if rejected else "data",
                as_of if rejected else next_refresh,
                current,
            )
            return written, rejected, "failed" if rejected else "data"

    def lhb_postmove_last_data_day(self, as_of: date) -> str | None:
        return self._conn.execute(
            "SELECT MAX(biz_date) FROM lhb_postmove WHERE biz_date <= ?", (as_of.isoformat(),)
        ).fetchone()[0]

    def lhb_postmove_failed_days(self, as_of: date) -> set[str]:
        """与水位前进使用同一未覆盖日期口径。调用方持有聚合写事务。"""
        return {
            str(row[0])
            for row in self._conn.execute(
                "SELECT biz_date FROM lhb_postmove_scan WHERE status='failed' AND biz_date <= ?",
                (as_of.isoformat(),),
            )
        }

    def advance_lhb_postmove_watermark(
        self, source: str, as_of: date, *, commit: bool = True
    ) -> None:
        """扫描全覆盖且有实际数据时单调推进，避免并发重试越过失败日或回退。"""
        stamp = as_of.isoformat()
        self._conn.execute(
            "INSERT INTO watermarks(source,last_date,updated_at) "
            "SELECT ?, MAX(biz_date), ? FROM lhb_postmove_scan "
            "WHERE status='data' AND biz_date <= ? HAVING COUNT(*) > 0 "
            "AND NOT EXISTS (SELECT 1 FROM lhb_postmove_scan WHERE status='failed' AND biz_date <= ?) "
            "ON CONFLICT(source) DO UPDATE SET last_date=excluded.last_date, "
            "updated_at=excluded.updated_at WHERE excluded.last_date > watermarks.last_date",
            (source, _now_iso(), stamp, stamp),
        )
        if commit:
            self._conn.commit()

    def lhb_postmove_rows(self, biz_date: date | str) -> list[dict[str, Any]]:
        """某交易日的后验涨幅面板行 (按 (biz_date, code) 与 lhb 当日榜单关联).

        返回 [{biz_date, code, name, reason, trade_id, change_rate_pct, close_price,
        d1_pct..d30_pct, window_state}]; 该日无行 → ``[]`` (诚实空, 不造行)。
        单位: ``*_pct`` 为**百分比数值**; ``window_state`` 三态见 store_schema 同表注释。
        """
        day = biz_date.isoformat() if isinstance(biz_date, date) else str(biz_date)
        out: list[dict[str, Any]] = []
        # 表未落地 (仅经 ensure_schema 打开、未经 IntelStore.__init__ 的存量库) → 诚实空,
        # 与 lhb_seat_rows 的探测式读取同口径 (禁把「表不存在」抛成读崩)。
        if not self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='lhb_postmove'"
        ).fetchone():
            logger.debug("lhb_postmove 表未落地, 按无数据处理")
            return out
        rows = self._conn.execute(
            "SELECT biz_date, code, name, reason, trade_id, change_rate_pct, close_price,"
            " d1_pct, d2_pct, d5_pct, d10_pct, d20_pct, d30_pct, window_state"
            " FROM lhb_postmove WHERE biz_date=? ORDER BY code, reason, trade_id",
            (day,),
        )
        for r in rows:
            try:
                states = json.loads(r["window_state"] or "{}")
            except (json.JSONDecodeError, TypeError):
                logger.debug("lhb_postmove window_state 解析失败, 按空态返回: %r", r["biz_date"])
                states = {}
            out.append(
                {
                    "biz_date": r["biz_date"],
                    "code": r["code"],
                    "name": r["name"],
                    "reason": r["reason"],
                    "trade_id": r["trade_id"],
                    "change_rate_pct": r["change_rate_pct"],
                    "close_price": r["close_price"],
                    "d1_pct": r["d1_pct"],
                    "d2_pct": r["d2_pct"],
                    "d5_pct": r["d5_pct"],
                    "d10_pct": r["d10_pct"],
                    "d20_pct": r["d20_pct"],
                    "d30_pct": r["d30_pct"],
                    "window_state": states if isinstance(states, dict) else {},
                }
            )
        return out

    def position_facts(
        self,
        codes: list[str],
        as_of: date,
        *,
        report_lookback_days: int = 30,
        unlock_lookback_days: int = 30,
    ) -> dict[str, dict[str, Any]]:
        """位置筹码面事实 (2026-09-14 Position 维解冻接线; 长线 SPEC §14-4 更新).

        三面 (第四面**北向个股持股永久不可得** —— 上游 2024-08-16 停披, 实测双票同日终止,
        不入本面):
        - ``institution_ratio``: ``fund_hold`` 机构持仓**六类合计**占流通股比例, 归一为
          **0-1 小数** (库内 extra 是百分数字符串, 此处 /100 后按类求和; 契约为单码文档);
        - ``report_count``: ``cninfo_rating`` 在 ``[as_of-report_lookback_days, as_of]`` 的
          评级条数 —— **该面无文档时为 None 而非 0** (缺席即缺席: 补 0 会被
          ``score_position`` 当「零关注」给满分, 把「没查」伪装成利好);
        - ``unlock_recent``: ``restricted_release`` 同窗内有解禁记录 —— 日历**只含已发生解禁**
          (2026-09-14 实测库内 0 条未来日期), 故按「近窗已发生」判定, 不臆造未来窗口。

        PIT 纪律: 三面一律只认 ``publish_date <= as_of`` 的文档 (前视拦截, SPEC §7.1)。
        三面皆无的码**不出键** ⇒ 调用方按可用子因子归一或诚实 None (禁编造中性分)。
        **只认单码文档** (``len(symbols) == 1``): 三源 fetcher 均逐码产出, 而落库侧 NER
        补标会对 symbols 做 ``sorted()`` 重排 (store._ner_augment_symbols), 多码文档取首码
        有错归属风险 —— 直接不收 (2026-09-14 审计 P3-4)。
        """
        want = {str(c).split(".")[0] for c in codes if c}
        if not want:
            return {}
        out: dict[str, dict[str, Any]] = {}

        def _slot(code: str) -> dict[str, Any]:
            return out.setdefault(
                code, {"institution_ratio": None, "report_count": None, "unlock_recent": False}
            )

        def _code_of(symbols_json: Any) -> str:
            """单码文档 → 裸码; 多码/损坏/空 → 空串 (不收)."""
            try:
                syms = json.loads(symbols_json or "[]")
            except (json.JSONDecodeError, TypeError):
                return ""
            if not isinstance(syms, list) or len(syms) != 1:
                return ""
            return str(syms[0]).split(".")[0]

        def _to_float(v: Any) -> float | None:
            try:
                f = float(v)
            except (TypeError, ValueError):
                return None
            return f if math.isfinite(f) else None

        # ① 机构持仓: 单码文档按六类求和 (同一码多报告期时只取**最新报告期**)
        # 期判据 = extra.报告期 (缺席回落 publish_date; 2026-09-15 审计修复 A3:
        # publish_date 是法定披露截止日, Q4 年报与次年 Q1 同为 04-30 —— 补采
        # 年报后按 pub 判期会把两期六类当同期相加, institution_ratio 虚增一倍)
        sums: dict[str, dict[str, float]] = {}
        latest_period: dict[str, str] = {}
        for r in self._conn.execute(
            "SELECT symbols, extra_json, publish_date FROM documents "
            "WHERE source_id='fund_hold' AND publish_date <= ?",
            (as_of.isoformat(),),
        ):
            code = _code_of(r["symbols"])
            if code not in want:
                continue
            try:
                extra = json.loads(r["extra_json"] or "{}")
            except (json.JSONDecodeError, TypeError) as e:
                logger.debug("机构持仓 extra 解析失败, 跳过 %s: %r", r["doc_id"], e)
                continue
            ratio = _to_float(extra.get("占流通股比例"))
            if ratio is None:
                continue
            period = str(extra.get("报告期") or "") or str(r["publish_date"] or "")
            prev = latest_period.get(code)
            if prev is None or period > prev:
                if prev is not None:
                    sums[code] = {}  # 见更晚报告期 → 弃旧期各类 (防跨期相加)
                latest_period[code] = period
            if period == latest_period[code]:
                kind = str(extra.get("kind") or "未知")
                bucket = sums.setdefault(code, {})
                bucket[kind] = bucket.get(kind, 0.0) + ratio
        for code, bucket in sums.items():
            _slot(code)["institution_ratio"] = round(sum(bucket.values()) / 100.0, 6)

        # ② 研报关注 (近窗条数; **无文档 → 保持 None**, 不补 0)
        start = (as_of - timedelta(days=int(report_lookback_days))).isoformat()
        counts: dict[str, int] = {}
        for r in self._conn.execute(
            "SELECT symbols FROM documents WHERE source_id='cninfo_rating' "
            "AND publish_date <= ? AND publish_date >= ?",
            (as_of.isoformat(), start),
        ):
            code = _code_of(r["symbols"])
            if code in want:
                counts[code] = counts.get(code, 0) + 1
        for code, n in counts.items():
            _slot(code)["report_count"] = n

        # ③ 解禁 (近窗已发生)
        ustart = (as_of - timedelta(days=int(unlock_lookback_days))).isoformat()
        for r in self._conn.execute(
            "SELECT symbols FROM documents WHERE source_id='restricted_release' "
            "AND publish_date <= ? AND publish_date >= ?",
            (as_of.isoformat(), ustart),
        ):
            code = _code_of(r["symbols"])
            if code in want:
                _slot(code)["unlock_recent"] = True
        return out

    def lhb_rows(self, biz_date: date) -> list[dict[str, Any]]:
        """龙虎榜文档行 (D 日 doc_type='lhb', extra 解析, P1 补齐字段).

        返回 [{code, 上榜原因, 榜单口径, 龙虎榜净买额, 机构买入净额, 买方机构数,
        卖方机构数, 营业部席位}]; 文档缺失/损坏诚实空列表. ``榜单口径`` =
        ``lhb_reason_window(上榜原因)`` (single_day/multi_day/unknown, 审计 MS-01).
        """
        rows = self._conn.execute(
            "SELECT doc_id, symbols, extra_json FROM documents "
            "WHERE doc_type='lhb' AND publish_date=?",
            (biz_date.isoformat(),),
        ).fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            try:
                syms = json.loads(r["symbols"] or "[]")
                extra = json.loads(r["extra_json"] or "{}")
            except (json.JSONDecodeError, TypeError) as e:
                logger.debug("龙虎榜文档解析失败, 跳过 %s: %r", r["doc_id"], e)
                continue
            if not isinstance(syms, list) or not isinstance(extra, dict):
                logger.debug("龙虎榜文档结构非法, 跳过 %s", r["doc_id"])
                continue
            code = str(syms[0]) if syms else ""
            if not code:
                continue
            out.append(
                {
                    "code": code,
                    "上榜原因": str(extra.get("上榜原因") or ""),
                    "榜单口径": lhb_reason_window(extra.get("上榜原因")),
                    "龙虎榜净买额": _to_float(extra.get("龙虎榜净买额")),
                    "机构买入净额": _to_float(extra.get("机构买入净额")),
                    "买方机构数": _to_float(extra.get("买方机构数")),
                    "卖方机构数": _to_float(extra.get("卖方机构数")),
                    # 营业部席位明细（§14-2 补齐 2026-09-13 采集；2026-09-13 消费侧透出）：
                    # 元素 {"营业部","买入金额","卖出金额","净额"}；未补采到的行 → None
                    "营业部席位": extra.get("营业部席位"),
                    # LHB-SRC-02 备源元数据（2026-11-29）：只有备源行携带；主源/历史行
                    # 无这些键 ⇒ 空串/空列表（消费方据此区分「主源权威」与「备源降级」）。
                    "source_used": str(extra.get("source_used") or ""),
                    "degraded_fields": [
                        str(item)
                        for item in (extra.get("degraded_fields") or [])
                        if isinstance(item, str)
                    ],
                    "backup_reason": str(extra.get("backup_reason") or ""),
                }
            )
        return out

    def replace_lhb_backup_day(self, biz_date: date, recs: list[dict[str, Any]]) -> dict[str, Any]:
        """同业务日「备源 lhb → 主源 lhb」受控替换（2026-11-29 MS-06b × LHB-SRC-02）.

        备源行带 ``extra_json.source_used='lhb_backup'`` 且 url/doc_id 与主源同形，故
        ``insert_document``（INSERT OR IGNORE）无法用后到的主源行覆盖 —— 主源恢复时
        会静默保留备源行，净买额/机构买卖/席位永远缺。本方法在**同一写事务**内只删该
        业务日的备源行，再灌入调用方**已核实非空**的主源 recs。

        用户裁决 2026-10-06「采集历史不得删除」的受控例外（**总控 2026-11-29 夜批准**）：
        与 ``ms_board_series`` / ``market_breadth`` 的「同 biz_date 幂等重写」同形 ——
        替换的是当日同一业务键的一份**降级观测**（备源）为主源权威版，不是按时间窗裁剪
        历史；备源 raw 仍在 ``raw_archive`` 证据层留痕。**批准边界**（写死在实现里）：

        1. 唯一键 = ``(doc_type='lhb', publish_date=业务日, source_used='lhb_backup')``，
           **等值匹配**（``publish_date=?`` + 逐行 ``extra_json.source_used`` 精确比较）；
           **禁止** LIKE / 范围 / 无键 DELETE / 跨业务日。
        2. 命中数必须恰为预期值：**SQL 删除语句固定 1 条**（守卫 C 按 1 对账，0 或多于 1
           条即门禁红）；运行时删除行数必须等于匹配到的备源 doc_id 数，否则抛错并随
           ``with self._conn`` **回滚**，不做「尽力而为」。
        3. 调用方必须先经 ``lhb_rows`` 认定该日确为备源、且主源 ``fetch_zt_lhb`` 已取得
           **非空** recs；**空 recs / 0 备源行一律抛错拒绝**（否则退化为清空或混写）。

        返回 ``{"deleted": n, "inserted": m, "row_errors": k}``。
        """
        if not recs:
            raise ValueError("replace_lhb_backup_day 拒绝空主源 recs (空集不得触发替换)")
        rows = self._conn.execute(
            "SELECT doc_id, extra_json FROM documents WHERE doc_type='lhb' AND publish_date=?",
            (biz_date.isoformat(),),
        ).fetchall()
        backup_ids: list[str] = []
        for row in rows:
            try:
                extra = json.loads(row["extra_json"] or "{}")
            except (TypeError, ValueError) as exc:  # 坏 extra_json 无法判来源: 跳过该行
                logger.debug("备源替换跳过坏 extra_json %s: %r", row["doc_id"], exc)
                continue
            if isinstance(extra, dict) and str(extra.get("source_used") or "") == "lhb_backup":
                backup_ids.append(str(row["doc_id"]))
        if not backup_ids:
            raise ValueError("replace_lhb_backup_day 未命中当日备源行, 拒绝替换 (fail-closed)")
        deleted = inserted = row_errors = 0
        with self._conn:
            marks = ",".join("?" * len(backup_ids))
            # 归因状态行与文档同事务清理，防主源重灌后遗留备源归因事实。
            self._conn.execute(
                f"DELETE FROM doc_attribution_state WHERE doc_id IN ({marks})",  # nosec B608
                backup_ids,
            )
            cur = self._conn.execute(
                f"DELETE FROM documents WHERE doc_id IN ({marks})",  # nosec B608
                backup_ids,
            )
            deleted = int(cur.rowcount)
            if deleted != len(backup_ids):
                raise RuntimeError(
                    f"备源行删除命中数不符: deleted={deleted} expected={len(backup_ids)}"
                )
            for rec in recs:
                try:
                    if self.insert_document(rec, _commit=False):
                        inserted += 1
                except Exception as exc:  # 单行坏主源行隔离: 兄弟行照常落库
                    row_errors += 1
                    logger.warning(
                        "主源升级逐行隔离: 坏行未落库: %s: %s",
                        type(exc).__name__,
                        str(exc)[:200],
                    )
        return {"deleted": deleted, "inserted": inserted, "row_errors": row_errors}

    # 席位级龙虎榜表候选名 (架构收敛 C-15, 2026-09-13: 原 mt.factors 白盒 st._conn 探测
    # 迁入本类, 权威家 = IntelStore; mt 侧保留旧签名兼容转发)
    LHB_SEAT_TABLES: ClassVar[tuple[str, ...]] = ("lhb_seats", "lhb")

    def lhb_seat_rows(
        self, code: str, *, since_days: int = 20, as_of: date | None = None
    ) -> list[dict[str, Any]]:
        """席位级龙虎榜行 (探测式): 席位表 (lhb_seats/lhb) 存在才读, 缺失 → [].

        窗口 = 表内最新榜单日往前 since_days 日; 读取异常 → [] (诚实降级).
        返回 [{seat_name, net_amt}] (net_amt 由 buy_amt/sell_amt 差兜底).
        ``as_of`` (2026-09-15 增量审计 IF-03): 传入时窗口锚与行集均截到
        ``biz_date <= as_of`` (历史 as-of 消费防前视); 缺省 None = 旧行为
        (表内最新日锚, 生产当日调用等价)。
        """
        conn = self._conn
        table = None
        try:
            names = {
                r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }
            table = next((t for t in self.LHB_SEAT_TABLES if t in names), None)
        except Exception:
            return []
        if table is None:
            logger.debug(
                "席位级龙虎榜表未落地 (%s 均不存在), lhb 因子诚实 None", self.LHB_SEAT_TABLES
            )
            return []
        try:
            cols = {
                r[1]
                for r in conn.execute(  # nosemgrep —— PRAGMA 不支持 ? 绑定, table 恒取自 LHB_SEAT_TABLES 白名单
                    f"PRAGMA table_info({table})"
                )
            }
            if not ({"code", "biz_date"} <= cols):
                return []
            if "seat_name" in cols and "net_amt" in cols:
                sel = "seat_name, net_amt"
            elif "seat_name" in cols and {"buy_amt", "sell_amt"} <= cols:
                sel = "seat_name, (buy_amt - sell_amt) AS net_amt"
            else:
                return []
            max_sql = f"SELECT MAX(biz_date) FROM {table}"  # nosec B608 —— table 恒白名单标识符
            if as_of is not None:
                max_sql += " WHERE biz_date<=?"
                max_d = conn.execute(max_sql, (as_of.isoformat(),)).fetchone()
            else:
                max_d = conn.execute(max_sql).fetchone()
            if not max_d or not max_d[0]:
                return []
            since = (date.fromisoformat(str(max_d[0])) - timedelta(days=since_days)).isoformat()
            rows_sql = f"SELECT {sel} FROM {table} WHERE code=? AND biz_date>=?"  # nosec B608 —— 同上
            params: list[Any] = [code, since]
            if as_of is not None:
                rows_sql += " AND biz_date<=?"
                params.append(as_of.isoformat())
            rows = conn.execute(rows_sql, params).fetchall()
        except Exception:
            return []
        # net_amt 单位 = 元 (采集原值; 消费侧按需 /1e4 归一为万元 —— 落库元纪律,
        # mt.factors / mt.catalyst 已在消费点归一, 2026-09-14)
        return [{"seat_name": str(r[0]), "net_amt": float(r[1] or 0.0)} for r in rows]

    def lhb_recent_rows(
        self, code: str, biz_date: date, days: int = 5
    ) -> list[dict[str, Any]] | None:
        """近 days 个交易日内该 code 的席位行 (探测式); 席位表缺失 → None (诚实).

        返回 [{biz_date, seat_name, net_amt}]; 供 lhb_institution 信号与
        mt_core 反身性 lhb 活跃度共用 (原 mt.catalyst 白盒探测, C-15 迁入).
        ``biz_date <= 上界`` (2026-09-15 增量审计 IF-03, R3-31 同型弱化): 传入的
        biz_date 即调用方 as-of, 窗口加双边 —— 历史 as_of 调用时不再读入其后
        的席位行 (前视); 生产当日调用数据天然 ≤ 今日, 行为不变。
        """
        from my_trader_pkg.market.trading_session import previous_trading_day

        conn = self._conn
        table = None
        try:
            names = {
                r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
            }
            table = next((t for t in self.LHB_SEAT_TABLES if t in names), None)
        except Exception:
            return None
        if table is None:
            logger.debug("席位级龙虎榜表未落地, lhb 探针诚实 None")
            return None
        try:
            cols = {
                r[1]
                for r in conn.execute(  # nosemgrep —— PRAGMA 不支持 ? 绑定, table 恒取自 LHB_SEAT_TABLES 白名单
                    f"PRAGMA table_info({table})"
                )
            }
            if not ({"code", "biz_date", "seat_name"} <= cols):
                return None
            if "net_amt" in cols:
                sel = "biz_date, seat_name, net_amt"
            elif {"buy_amt", "sell_amt"} <= cols:
                sel = "biz_date, seat_name, (buy_amt - sell_amt) AS net_amt"
            else:
                return None
            floor = biz_date
            for _ in range(days):
                floor = previous_trading_day(floor)
            rows = conn.execute(
                f"SELECT {sel} FROM {table} WHERE code=? AND biz_date>=? AND biz_date<=? "
                "ORDER BY biz_date",  # nosec B608 —— 标识符 sel/table 恒为分支字面量/白名单常量, 值全走 ? 绑定
                (code, floor.isoformat(), biz_date.isoformat()),
            ).fetchall()
        except Exception:
            return None
        return [
            {"biz_date": str(r[0]), "seat_name": str(r[1] or ""), "net_amt": float(r[2] or 0.0)}
            for r in rows
        ]

    def hot_rank_rows(self, biz_date: date) -> list[dict[str, Any]]:
        """人气榜文档行 (D 日 doc_type='hot_rank', extra.rank 解析).

        返回 [{code, rank}]（rank 为人气榜内名次, 正整数; 数字串经 ``_to_float`` 收）;
        文档缺失/损坏诚实空列表 —— 调用方据此识别「截面不可用」并按缺读数处置,
        **不虚报名次**（bc 人气因子 §6.1/§6.9-27: 榜外码不可测, 取中性值而非编造排位）。
        """
        rows = self._conn.execute(
            "SELECT doc_id, symbols, extra_json FROM documents "
            "WHERE doc_type='hot_rank' AND publish_date=?",
            (biz_date.isoformat(),),
        ).fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            try:
                syms = json.loads(r["symbols"] or "[]")
                extra = json.loads(r["extra_json"] or "{}")
            except (json.JSONDecodeError, TypeError) as e:
                logger.debug("人气榜文档解析失败, 跳过 %s: %r", r["doc_id"], e)
                continue
            if not isinstance(syms, list) or not isinstance(extra, dict):
                logger.debug("人气榜文档结构非法, 跳过 %s", r["doc_id"])
                continue
            code = str(syms[0]) if syms else ""
            rank = _to_float(extra.get("rank"))
            if not code or rank is None or rank < 1:
                continue
            out.append({"code": code, "rank": int(rank)})
        return out

    def hot_rank_observed_at(self, biz_date: date) -> str:
        """当日人气榜截面的最早来源观测时刻 (文档 ``extra.observed_at``, B-02 步骤 3).

        供「已采即跳过」的槽回填首采时刻; 旧文档无此键或全部损坏时返回空串 (不编造时刻)。
        """
        rows = self._conn.execute(
            "SELECT extra_json FROM documents WHERE doc_type='hot_rank' AND publish_date=?",
            (biz_date.isoformat(),),
        ).fetchall()
        stamps: list[str] = []
        for r in rows:
            try:
                extra = json.loads(r["extra_json"] or "{}")
            except (json.JSONDecodeError, TypeError) as e:
                logger.debug("人气榜文档 extra 解析失败, 跳过: %r", e)
                continue
            if isinstance(extra, dict) and str(extra.get("observed_at") or ""):
                stamps.append(str(extra["observed_at"]))
        return min(stamps, default="")

    def st_score_upsert(
        self,
        biz_date: date,
        code: str,
        *,
        dims: dict[str, float | None],
        total_score: float,
        play_type: str,
        targets: dict[str, float | None],
        payload: dict[str, Any],
        commit: bool = True,
    ) -> None:
        """初筛评分快照 upsert (同 biz_date+code 重跑覆盖, 幂等; §6.1/§7.2)."""
        self._conn.execute(
            "INSERT OR REPLACE INTO st_scores(biz_date,code,dim_emotion,dim_theme,"
            "dim_leader,dim_capital,dim_position,total_score,play_type,"
            "t1_premium,t2_mid,t3_ride,payload,snapshot_at) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                biz_date.isoformat(),
                code,
                dims.get("emotion"),
                dims.get("theme"),
                dims.get("leader"),
                dims.get("capital"),
                dims.get("position"),
                total_score,
                play_type,
                targets.get("t1"),
                targets.get("t2"),
                targets.get("t3"),
                json.dumps(payload, ensure_ascii=False, allow_nan=False),
                _now_iso(),
            ),
        )
        if commit:
            self._conn.commit()

    def st_scores_replace(self, biz_date: date, rows: list[dict[str, Any]]) -> None:
        """原子替换当日完整评分快照，清除同日重算已消失的候选。"""
        with self._conn:
            self._conn.execute("DELETE FROM st_scores WHERE biz_date=?", (biz_date.isoformat(),))
            for row in rows:
                self.st_score_upsert(biz_date, **row, commit=False)

    def st_scores_rows(self, biz_date: date) -> list[dict[str, Any]]:
        """D 日评分快照 (payload 已解析; 供 UI/验证/重跑对照)."""
        rows = self._conn.execute(
            "SELECT * FROM st_scores WHERE biz_date=?", (biz_date.isoformat(),)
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

    def st_env_rows(self) -> list[dict[str, Any]]:
        """st_env 全量只读行 (biz_date 升序): 日期/五档/系数 (B07 纪律: st 域禁裸 SQL).

        st_validate 五件套「体」的日期面 (2026-09-12): 空仓能力「完整周期」判定
        / 退出闸日期对齐 / IC 日样本计数。只投影判定所需列, payload 不解析
        (消费方不需要, 避免无谓 JSON 解析面)。
        """
        rows = self._conn.execute(
            "SELECT biz_date, stage, env_coeff FROM st_env ORDER BY biz_date"
        ).fetchall()
        return [dict(r) for r in rows]

    def st_score_rows_all(self, *, as_of: date | None = None) -> list[dict[str, Any]]:
        """st_scores 截至指定业务日只读行 (biz_date, code 升序): 五维分数 / 总分 / 分型.

        五维 IC (§10.1「各维分数 vs 前向收益」) 与随机基线「同日池」的样本面;
        payload 不解析 (体指标只用数值列; 按日 payload 由 ``st_scores_rows`` 消费)。
        """
        rows = self._conn.execute(
            "SELECT biz_date, code, dim_emotion, dim_theme, dim_leader, dim_capital, "
            "dim_position, total_score, play_type FROM st_scores "
            "WHERE biz_date <= ? ORDER BY biz_date, code",
            ((as_of or date.max).isoformat(),),
        ).fetchall()
        return [dict(r) for r in rows]

    def st_signal_event_rows(self) -> list[dict[str, Any]]:
        """st_signals 全量事件行 (biz_date, code, signal_type 升序).

        信号命中率 (§10.1「st_signals 各 signal_type 前向 1/3/5 日超额」) 的事件面;
        计数口径 (事件行 / distinct 标的) 另见 ``st_signals_counts_by_type`` 与
        ``st_signals_distinct_codes_by_type`` (2026-09-12 裁决 §1.4)。
        """
        rows = self._conn.execute(
            "SELECT biz_date, code, signal_type, strength FROM st_signals "
            "ORDER BY biz_date, code, signal_type"
        ).fetchall()
        return [dict(r) for r in rows]

    # ------------------------------------------------------------------
    # bc 泳道 (爱在冰川特色池, SPEC 20260912 §5.3): 环境闸 / 因子明细 /
    # 假设登记 / 验证台账。
    # 口径与 st 同纪律: 同键重跑覆盖幂等 (不产生重复行)、JSON 落库一律
    # allow_nan=False (禁 NaN 入库)、读访问器统一解析 JSON 字段。
    # 准入/退出留痕复用既有 pool_admission_log (pool_layer='bc_scan')。
    # ------------------------------------------------------------------

    def bc_env_upsert(
        self,
        biz_date: date,
        *,
        stage: str,
        env_coeff: float,
        weekday_adjust: float | None = None,
        ice_streak: int | None = None,
        bottom_signal_score: float | None = None,
        overload_index: float | None = None,
        fusing_state: str = "normal",
        thermo_stage: str = "",
        payload: dict[str, Any] | None = None,
    ) -> None:
        """bc 环境闸日快照 upsert (同 biz_date 重跑覆盖, 幂等; §6.4/§6.5)."""
        self._conn.execute(
            "INSERT OR REPLACE INTO bc_env(biz_date,stage,weekday_adjust,ice_streak,"
            "bottom_signal_score,overload_index,fusing_state,env_coeff,thermo_stage,payload) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                biz_date.isoformat(),
                stage,
                weekday_adjust,
                ice_streak,
                bottom_signal_score,
                overload_index,
                fusing_state,
                env_coeff,
                thermo_stage,
                json.dumps(payload or {}, ensure_ascii=False, allow_nan=False),
            ),
        )
        self._conn.commit()

    def _bc_env_out(self, row: Any) -> dict[str, Any]:
        item = dict(row)
        try:
            item["payload"] = json.loads(item.get("payload") or "{}")
        except json.JSONDecodeError:
            item["payload"] = {}
        return item

    def bc_env_by_date(self, biz_date: date) -> dict[str, Any] | None:
        """bc_env 按业务日精确读取 (批内幂等判据/UI 只读)."""
        return read_bc_env_by_date(None, biz_date, connection=self._conn)

    def bc_env_recent(self, limit: int = 40) -> list[dict[str, Any]]:
        """最近 ``limit`` 期 bc_env (业务日**升序**, 末位最新; 供冰点计数/熔断窗口).

        升序是刻意的: ``env.count_ice_streak`` 与 ``env.evaluate_fusing`` 的输入
        契约都是「历史在前、当日最后」, 消费侧不必再排序。
        """
        rows = self._conn.execute(
            "SELECT * FROM bc_env ORDER BY biz_date DESC LIMIT ?", (int(limit),)
        ).fetchall()
        return [self._bc_env_out(r) for r in reversed(rows)]

    def bc_stage_history(self, limit: int = 10) -> list[str]:
        """st 五档历史序列 (升序, 末位最新) —— bc 双冰点计数的输入。"""
        return [str(r["stage"] or "") for r in self.bc_env_recent(limit)]

    def bc_factors_replace(self, biz_date: date, rows: list[dict[str, Any]]) -> None:
        """原子替换当日完整因子明细 (同日重跑先删后插, 消除已消失候选)."""
        with self._conn:
            self._conn.execute(
                "DELETE FROM bc_factors_daily WHERE biz_date=?", (biz_date.isoformat(),)
            )
            for row in rows:
                self._conn.execute(
                    "INSERT INTO bc_factors_daily(biz_date,ts_code,recog_score,recog_detail,"
                    "bonus_score,bonus_detail,pattern_hits,total_score,env_coeff,final_score,"
                    "track,admitted,payload) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        biz_date.isoformat(),
                        str(row["ts_code"]),
                        row.get("recog_score"),
                        json.dumps(
                            row.get("recog_detail") or {}, ensure_ascii=False, allow_nan=False
                        ),
                        row.get("bonus_score"),
                        json.dumps(
                            row.get("bonus_detail") or {}, ensure_ascii=False, allow_nan=False
                        ),
                        json.dumps(
                            row.get("pattern_hits") or [], ensure_ascii=False, allow_nan=False
                        ),
                        row.get("total_score"),
                        row.get("env_coeff"),
                        row.get("final_score"),
                        str(row.get("track") or ""),
                        int(bool(row.get("admitted"))),
                        json.dumps(row.get("payload") or {}, ensure_ascii=False, allow_nan=False),
                    ),
                )

    def bc_factors_rows(self, biz_date: date) -> list[dict[str, Any]]:
        """D 日因子明细 (JSON 字段已解析; 供验证/回放对照)."""
        rows = self._conn.execute(
            "SELECT * FROM bc_factors_daily WHERE biz_date=? ORDER BY ts_code",
            (biz_date.isoformat(),),
        ).fetchall()
        out: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            for key, default in (
                ("recog_detail", {}),
                ("bonus_detail", {}),
                ("pattern_hits", []),
                ("payload", {}),
            ):
                raw = item.get(key)
                try:
                    item[key] = json.loads(raw) if raw else default
                except json.JSONDecodeError:
                    item[key] = default
            out.append(item)
        return out

    def bc_hypothesis_upsert(
        self,
        hypothesis_id: str,
        code: str,
        *,
        biz_date: str,
        play_type: str = "",
        driver: str = "",
        node: str = "",
        falsify: list[str] | None = None,
        plan: dict[str, Any] | None = None,
        leader_code: str = "",
        status: str | None = None,
    ) -> None:
        """bc 入池假设 upsert (同日同码幂等覆盖; §10.1 四要素计划).

        ``status=None`` 时**保留既有状态** (防批内重跑把 falsified/expired 静默
        复活为 open; 与 st_hypothesis_upsert 同口径)。
        ``created_at`` 同样修订保留 (2026-09-15 增量审计 IF-01: 原实现每次
        REPLACE 恒写 now —— bc_scan 16:35 主批 + 20:45 重试批同日双跑 (注册
        事实) 会把原始创建时刻刷成重跑时刻; st 侧同型已修, bc 新写入口漏带;
        ``updated_at`` 仍恒写 now, 时序可考)。
        """
        now = _now_iso()
        existing = self._conn.execute(
            "SELECT status,created_at FROM bc_hypotheses WHERE hypothesis_id=?", (hypothesis_id,)
        ).fetchone()
        final_status = status or (str(existing["status"]) if existing else "open")
        created_at = str(existing["created_at"]) if existing else now
        self._conn.execute(
            "INSERT OR REPLACE INTO bc_hypotheses(hypothesis_id,code,biz_date,play_type,"
            "driver,node,falsify,plan_json,leader_code,created_at,updated_at,status) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                hypothesis_id,
                code,
                biz_date,
                play_type,
                driver,
                node,
                json.dumps(falsify or [], ensure_ascii=False, allow_nan=False),
                json.dumps(plan or {}, ensure_ascii=False, allow_nan=False),
                leader_code,
                created_at,
                now,
                final_status,
            ),
        )
        self._conn.commit()

    def bc_hypothesis_get(self, hypothesis_id: str) -> dict[str, Any] | None:
        """bc 假设读取 (falsify/plan_json 已解析)."""
        row = self._conn.execute(
            "SELECT * FROM bc_hypotheses WHERE hypothesis_id=?", (hypothesis_id,)
        ).fetchone()
        if row is None:
            return None
        item = dict(row)
        for key, default in (("falsify", []), ("plan_json", {})):
            raw = item.get(key)
            try:
                item[key] = json.loads(raw) if raw else default
            except json.JSONDecodeError:
                item[key] = default
        return item

    def bc_hypotheses_list(
        self, *, status: str | None = None, limit: int | None = None
    ) -> list[dict[str, Any]]:
        """bc 假设列表 (按业务日降序; 供逻辑闸机械证伪扫描/UI 只读)."""
        sql = "SELECT hypothesis_id FROM bc_hypotheses"
        params: list[Any] = []
        if status:
            sql += " WHERE status=?"
            params.append(status)
        sql += " ORDER BY biz_date DESC, hypothesis_id"
        if limit is not None:
            sql += " LIMIT ?"
            params.append(int(limit))
        ids = [str(r["hypothesis_id"]) for r in self._conn.execute(sql, params).fetchall()]
        out: list[dict[str, Any]] = []
        for hid in ids:
            item = self.bc_hypothesis_get(hid)
            if item is not None:
                out.append(item)
        return out

    def bc_hypothesis_set_status(self, hypothesis_id: str, status: str) -> None:
        """假设状态流转 (受控枚举校验交调用方; 未知 id 静默无操作并留痕调用侧)."""
        self._conn.execute(
            "UPDATE bc_hypotheses SET status=?, updated_at=? WHERE hypothesis_id=?",
            (status, _now_iso(), hypothesis_id),
        )
        self._conn.commit()

    # ------------------------------------------------------------------
    # bc.watch (SPEC 20261130 §10): 研究观察池当前状态; 历史由
    # pool_admission_log(bc_watch) + bc_research_*.json 保留。
    # ------------------------------------------------------------------

    @staticmethod
    def _bc_pool_out(row: Any) -> dict[str, Any]:
        item = dict(row)
        try:
            item["payload"] = json.loads(item.get("payload") or "{}")
        except json.JSONDecodeError:
            item["payload"] = {}
        return item

    @contextmanager
    def bc_watch_batch(self) -> Iterator[None]:
        """bc.watch 准入整批事务（SPEC 20261130 §10.3）: 池条目与准入台账同进退。

        块内写入口必须传 ``_commit=False``；任一步异常整体回滚（报告是事实，
        已写报告保留，库侧由重跑修复）。已在外层事务内时用 SAVEPOINT 隔离本批，
        不越界回滚调用方事务（镜像 ``intensity_batch_transaction``）。
        """
        with self._immediate_tx():
            self._conn.execute("SAVEPOINT bc_watch_batch")
            try:
                yield
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK TO SAVEPOINT bc_watch_batch")
                    self._conn.execute("RELEASE SAVEPOINT bc_watch_batch")
                raise
            else:
                self._conn.execute("RELEASE SAVEPOINT bc_watch_batch")

    def bc_pool_upsert(
        self,
        code: str,
        layer: str,
        *,
        hypothesis_id: str,
        entered_at: str,
        entered_ts: str | None = None,
        entry_ref: float | None,
        next_review: str,
        payload: dict[str, Any] | None = None,
        payload_merge: bool = False,
        _commit: bool = True,
    ) -> None:
        """bc.watch 条目 upsert (同日重跑幂等; 活跃条目保留原 entered_at)。

        退出后的同码同层再入 = 新观察周期, 使用调用方传入的新 entered_at;
        活跃条目同日重跑不得把 entered_at 刷成重跑日 (否则 TTL 被重置)。

        ``payload_merge=True`` 时在旧 payload 顶层合并写入 —— 调用方声明「只更新
        自己拥有的键」, 防止整键替换抹掉另一写方的键 (2026-12-02 审计 P2-3:
        ``bc_research`` 写 ``evidence_sha256``/``hypothesis_id``, ``bc_watch_sign``
        只写 ``signs``, 人工二签曾把研究侧键整键抹掉; 与 ``st_pool_upsert`` B04
        同口径); 仅对连续在册行 (``exited_at`` 为空) 合并, 退出后再入仍按新条目
        整键重置。
        """
        existing = self._conn.execute(
            "SELECT entered_at, exited_at, entered_ts, payload "
            "FROM bc_pool_entries WHERE code=? AND layer=?",
            (code, layer),
        ).fetchone()
        keep_entered = bool(existing) and existing["exited_at"] is None
        final_entered = str(existing["entered_at"]) if keep_entered else entered_at
        stamp_now = _now_iso()
        default_ts = final_entered if len(final_entered) > 10 else stamp_now
        final_ts = resolve_entered_ts(
            dict(existing) if existing is not None else None,
            final_entered,
            entered_ts,
            default_ts,
        )
        merged = dict(payload or {})
        if payload_merge and merged and keep_entered:
            try:
                prev = json.loads(existing["payload"] or "{}")
            except json.JSONDecodeError:
                prev = {}
            if isinstance(prev, dict):
                merged = {**prev, **merged}
        self._conn.execute(
            "INSERT OR REPLACE INTO bc_pool_entries(code,layer,hypothesis_id,entered_at,"
            "entered_ts,entry_ref,exited_at,exit_reason,next_review,payload) "
            "VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                code,
                layer,
                hypothesis_id,
                final_entered,
                final_ts,
                entry_ref,
                None,
                None,
                next_review,
                json.dumps(merged, ensure_ascii=False, allow_nan=False),
            ),
        )
        if _commit:
            self._conn.commit()

    def bc_pool_entry(self, code: str, layer: str = "watch") -> dict[str, Any] | None:
        """单条 bc.watch 当前状态 (payload 已解析; 无行返回 None)."""
        row = self._conn.execute(
            "SELECT * FROM bc_pool_entries WHERE code=? AND layer=?", (code, layer)
        ).fetchone()
        return None if row is None else self._bc_pool_out(row)

    def bc_pool_entries(
        self,
        *,
        layer: str = "watch",
        active_only: bool = True,
        use_date: date | None = None,
    ) -> list[dict[str, Any]]:
        """bc.watch 条目列表 (按 entered_at, code 升序; payload 已解析).

        ``active_only`` 只取 ``exited_at IS NULL``; ``use_date`` 再按
        ``entered_at <= use_date`` 过滤 (T+1 盘前使用日口径)。
        """
        sql = "SELECT * FROM bc_pool_entries WHERE layer=?"
        params: list[Any] = [layer]
        if active_only:
            sql += " AND exited_at IS NULL"
        if use_date is not None:
            sql += " AND entered_at<=?"
            params.append(use_date.isoformat())
        sql += " ORDER BY entered_at, code"
        rows = self._conn.execute(sql, params).fetchall()
        return [self._bc_pool_out(r) for r in rows]

    def bc_pool_exit(
        self,
        code: str,
        layer: str = "watch",
        *,
        exited_at: str,
        exit_reason: str,
        _commit: bool = True,
    ) -> bool:
        """退出 active 条目 (幂等: 已退出返回 False, 不覆盖原退出原因)."""
        cur = self._conn.execute(
            "UPDATE bc_pool_entries SET exited_at=?, exit_reason=? "
            "WHERE code=? AND layer=? AND exited_at IS NULL",
            (exited_at, exit_reason, code, layer),
        )
        if _commit:
            self._conn.commit()
        return cur.rowcount > 0

    def bc_hypotheses_retract(self, biz_date: date, keep_ids: set[str]) -> list[str]:
        """同日重跑撤回本日上一轮登记、本轮不再产出的 open 假设 (BC-05, 2026-11-24 裁决).

        只动 ``biz_date`` 当日登记且仍为 open 的行, 状态改 ``retracted`` (保留行与
        updated_at 作留痕); 其他业务日、已流转状态与本轮仍产出的假设不动。
        """
        rows = self._conn.execute(
            "SELECT hypothesis_id FROM bc_hypotheses WHERE biz_date=? AND status='open'",
            (biz_date.isoformat(),),
        ).fetchall()
        stale = sorted(str(r[0]) for r in rows if str(r[0]) not in keep_ids)
        if stale:
            with self._conn:
                self._conn.executemany(
                    "UPDATE bc_hypotheses SET status='retracted', updated_at=? "
                    "WHERE hypothesis_id=? AND status='open'",
                    [(_now_iso(), hid) for hid in stale],
                )
        return stale

    def bc_validate_upsert(
        self,
        biz_date: date,
        *,
        sample_n: int | None = None,
        win_rate: float | None = None,
        pl_ratio: float | None = None,
        nextday_premium_hit: float | None = None,
        ice_buy_success: float | None = None,
        top_exit_saved_dd: float | None = None,
        payload: dict[str, Any] | None = None,
    ) -> None:
        """bc 验证台账 upsert (同 biz_date 重跑覆盖, 幂等; §10.1 指标)."""
        self._conn.execute(
            "INSERT OR REPLACE INTO bc_validate_daily(biz_date,sample_n,win_rate,pl_ratio,"
            "nextday_premium_hit,ice_buy_success,top_exit_saved_dd,payload) "
            "VALUES(?,?,?,?,?,?,?,?)",
            (
                biz_date.isoformat(),
                sample_n,
                win_rate,
                pl_ratio,
                nextday_premium_hit,
                ice_buy_success,
                top_exit_saved_dd,
                json.dumps(payload or {}, ensure_ascii=False, allow_nan=False),
            ),
        )
        self._conn.commit()

    def bc_validate_recent(self, limit: int = 12) -> list[dict[str, Any]]:
        """最近 ``limit`` 期验证台账 (业务日降序; payload 已解析)."""
        rows = self._conn.execute(
            "SELECT * FROM bc_validate_daily ORDER BY biz_date DESC LIMIT ?", (int(limit),)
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

    def bc_validation_snapshot(self) -> dict[str, Any]:
        """bc 验证面统计 (单次连接内取齐, 供 ``bc.validate`` 报告; 无裸 SQL 出批)."""

        def _n(sql: str, params: tuple[Any, ...] = ()) -> int:
            row = self._conn.execute(sql, params).fetchone()
            return int(row[0] or 0) if row is not None else 0

        hyp_by_status = {
            str(r["status"]): int(r["n"])
            for r in self._conn.execute(
                "SELECT status, COUNT(*) AS n FROM bc_hypotheses GROUP BY status"
            ).fetchall()
        }
        admission = {
            f"{r['decision']}:{r['reason']}": int(r["n"])
            for r in self._conn.execute(
                "SELECT decision, reason, COUNT(*) AS n FROM pool_admission_log "
                "WHERE pool_layer='bc_scan' GROUP BY decision, reason"
            ).fetchall()
        }
        return {
            "env_n": _n("SELECT COUNT(*) FROM bc_env"),
            "factors_n": _n("SELECT COUNT(*) FROM bc_factors_daily"),
            "factors_distinct_codes": _n("SELECT COUNT(DISTINCT ts_code) FROM bc_factors_daily"),
            "hypotheses_n": _n("SELECT COUNT(*) FROM bc_hypotheses"),
            "hypotheses_by_status": hyp_by_status,
            "validate_n": _n("SELECT COUNT(*) FROM bc_validate_daily"),
            "admission_counts": admission,
        }

    def universe_rows(self, biz_date: date) -> list[dict[str, Any]]:
        return read_universe_rows(None, biz_date, connection=self._conn)

    def universe_summary(
        self, biz_date: date, *, detail_coverage_floor: float | None = None
    ) -> dict[str, Any]:
        """可投域规模/排除分布/详情覆盖率 (覆盖 < floor 记 degraded, 供准入层降级).

        阈值单源 = ``config.UNIVERSE_DETAIL_COVERAGE_FLOOR`` /
        ``IntelConfig.universe_detail_coverage_floor`` (审计 F-15, 2026-09-12:
        原为本函数内硬编码 0.8)。未显式传参时取该常量 (与 config 字段同源);
        真钱闸 ``tradability`` 与可投域生产 ``universe`` 传 cfg 值。
        """
        from my_trader_pkg.intel.config import UNIVERSE_DETAIL_COVERAGE_FLOOR

        floor = (
            UNIVERSE_DETAIL_COVERAGE_FLOOR
            if detail_coverage_floor is None
            else float(detail_coverage_floor)
        )
        rows = self.universe_rows(biz_date)
        if not rows:
            return {"available": False, "reason": "无当日可投域快照"}
        metadata_row = self._conn.execute(
            UNIVERSE_SUMMARY_METADATA_SQL, (biz_date.isoformat(),)
        ).fetchone()
        return _universe_summary_view(rows, metadata_row, biz_date, floor)

    def universe_dates(self, *, limit: int = 10, before: date | None = None) -> list[date]:
        """最近 limit 个快照日 (升序返回)。

        ``before`` 非空时只取 < before 的日期 —— PIT 语义 (SPEC §11.5「任意历史日
        重建可投域」): 历史日重建的缓冲前序必须是该日**之前**的快照, 而默认口径
        (ORDER BY DESC LIMIT) 只取全表最新 N 个, 对历史 biz_date 会整段落空
        (2026-09-12 实测: 重建 2019 日时 prev_by_code 恒空 → 缓冲静默失效)。
        """
        if before is not None:
            rows = self._conn.execute(
                "SELECT DISTINCT biz_date FROM universe_snapshots WHERE biz_date < ? "
                "ORDER BY biz_date DESC LIMIT ?",
                (before.isoformat(), limit),
            ).fetchall()
        else:
            rows = self._conn.execute(
                "SELECT DISTINCT biz_date FROM universe_snapshots ORDER BY biz_date DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [date.fromisoformat(r["biz_date"]) for r in reversed(rows)]

    # ---- 准入留痕 (SPEC §9.1) ----
    def retract_rerun_admissions(
        self,
        biz_date: date,
        pool_layer: str,
        keep_codes: set[str],
        *,
        reason: str,
        trace: dict[str, Any],
        engine: str | None = None,
        decision: str = "admitted",
        _commit: bool = True,
    ) -> list[str]:
        """同日重跑撤回本引擎上一轮 admitted、本轮不再出现的行 (BC-05, 2026-11-24 裁决).

        ``decision`` 缺省 ``admitted``；bc.watch 同日重研（D-04）另以 ``rejected`` 撤回上一版
        拒绝行，口径相同（原地改写 ``retracted``，不删行）。

        自然键覆盖只会顶掉「同码同决策」的旧行, 本轮不再产出的旧 admitted 行会永久残留
        (20:15 重试批覆盖 16:35 主批即此形态)。只动 ``(biz_date, pool_layer)`` 的
        admitted 行, 且**不删行** (2026-10-06 用户裁决: 采集历史不得删除): 该行原地改写为
        ``decision='retracted'``, payload 含 ``trace`` 与原理由/原载荷。同键已有 retracted
        留痕 (同日撤回→再准入→再撤回) 时, 旧留痕按行号改名为 ``retracted_prior#<id>`` 让出
        自然键 (新载荷记 ``prior_id``), 每一轮撤回都留行。调用方只应在本轮**成功产出新结论**后调用
        (数据源失败 ≠ 空结论, 见 pool_write_retract_guard)。

        ``engine`` 非空时只处理引擎归因集合含它的行 (MS-05/CT-2: ms 三引擎共写
        ``ms_scan`` 层, 板型重跑不得撤趋势/事件引擎的行)。引擎归因集合 = payload
        ``engines`` (2026-12-01 起由 ``log_admissions`` 合并维护), 旧行回退单引擎
        ``engine`` 键。**跨引擎同码**时本引擎退出不一定撤行: 从集合移除本引擎后
        仍有其他引擎准入 ⇒ 保留 ``decision='admitted'``, 仅更新 payload (``engines``
        去本引擎; ``withdrawn_engines``/``withdraw_trace`` 留撤回归因); 集合为空时才
        改写为 ``retracted``。返回值只含**真正改写为 retracted 的码**。``trace`` 未给
        ``orig_scan_id`` 时逐行取原载荷的 ``scan_id`` (旧行缺该键记空串)。
        ``_commit=False`` 供调用方在自身事务内调用 (与 ``log_admissions`` 同约定)。
        """
        from contextlib import nullcontext

        key = biz_date.isoformat()
        rows = self._conn.execute(
            "SELECT id, code, reason, payload FROM pool_admission_log "
            "WHERE biz_date=? AND pool_layer=? AND decision=?",
            (key, pool_layer, decision),
        ).fetchall()
        stale: list[sqlite3.Row] = []
        for r in rows:
            if str(r["code"]) in keep_codes:
                continue
            if engine is not None:
                document = _payload_doc(r["payload"])
                if document is None or engine not in _payload_engines(document):
                    continue
            stale.append(r)
        now = _now_iso()
        retracted: list[str] = []
        with self._conn if _commit else nullcontext():
            for r in stale:
                code = str(r["code"])
                document = _payload_doc(r["payload"])
                remaining: set[str] = set()
                if engine is not None and document is not None:
                    remaining = _payload_engines(document) - {engine}
                if remaining:
                    # CT-2: 其他引擎当日仍准入 → 保留 admitted, 只留本引擎撤回归因。
                    document = dict(document or {})
                    document["engines"] = sorted(remaining)
                    prior_withdrawn = document.get("withdrawn_engines")
                    withdrawn = (
                        {str(item) for item in prior_withdrawn}
                        if isinstance(prior_withdrawn, list)
                        else set()
                    )
                    document["withdrawn_engines"] = sorted(withdrawn | {engine})
                    document["withdraw_trace"] = {**trace, "engine": engine}
                    self._conn.execute(
                        "UPDATE pool_admission_log SET payload=? WHERE id=?",
                        (
                            json.dumps(document, ensure_ascii=False, allow_nan=False),
                            int(r["id"]),
                        ),
                    )
                    continue
                prior = self._conn.execute(
                    "SELECT id FROM pool_admission_log WHERE biz_date=? AND pool_layer=? "
                    "AND code=? AND decision='retracted'",
                    (key, pool_layer, code),
                ).fetchone()
                payload = {
                    "orig_scan_id": _payload_scan_id(r["payload"]),
                    **trace,
                    "orig_reason": r["reason"],
                    "orig_payload": r["payload"],
                }
                if prior is not None:
                    # 上一轮撤回留痕让出自然键: 以行号改名归档 (每行唯一, 不删)
                    payload["prior_id"] = int(prior["id"])
                    self._conn.execute(
                        "UPDATE pool_admission_log SET decision=? WHERE id=?",
                        (f"retracted_prior#{int(prior['id'])}", int(prior["id"])),
                    )
                self._conn.execute(
                    "UPDATE pool_admission_log SET decision='retracted', reason=?, payload=?, ts=? "
                    "WHERE biz_date=? AND pool_layer=? AND code=? AND decision=?",
                    (
                        reason,
                        json.dumps(payload, ensure_ascii=False, allow_nan=False),
                        now,
                        key,
                        pool_layer,
                        code,
                        decision,
                    ),
                )
                retracted.append(code)
        return sorted(retracted)

    def bc_watch_supersede(
        self,
        biz_date: date,
        *,
        admitted: set[str],
        rejected: set[str],
        reason: str,
        trace: dict[str, Any],
        hypothesis_id: Callable[[str], str],
    ) -> dict[str, list[str]]:
        """bc.watch 同日重研撤回上一版本轮不再保持的准入与拒绝（D-04，2026-12-03 裁决 R9）。

        只在 ``bc_watch_batch`` 事务内调用（全部 ``_commit=False``）。上一版 admitted、本轮
        不在 ``admitted`` 的码：台账行改写 ``retracted``，且由本业务日研究入池（假设编号
        为 ``hypothesis_id(code)``）的 active 行以 ``reason`` 退出；上一版 rejected、本轮不在
        ``rejected`` 的码：台账行改写 ``retracted``。按版对比、不删行、不整日清台账；
        人工签码由调用方并入两个保留集（不触碰人工签行）。
        """
        admitted_out = self.retract_rerun_admissions(
            biz_date, "bc_watch", admitted, reason=reason, trace=trace, _commit=False
        )
        rejected_out = self.retract_rerun_admissions(
            biz_date,
            "bc_watch",
            rejected,
            reason=reason,
            trace=trace,
            decision="rejected",
            _commit=False,
        )
        exited: list[str] = []
        for code in admitted_out:
            row = self.bc_pool_entry(code, "watch")
            if row is None or row.get("hypothesis_id") != hypothesis_id(code):
                continue  # 非本业务日研究入池的行不动（只撤本日上一版的准入）
            done = self.bc_pool_exit(
                code, "watch", exited_at=biz_date.isoformat(), exit_reason=reason, _commit=False
            )
            if done:
                exited.append(code)
        return {"admitted": admitted_out, "rejected": rejected_out, "exited": exited}

    def log_admissions(
        self,
        rows: list[tuple[str, str, str, str, str, str]],
        *,
        _commit: bool = True,
    ) -> int:
        """批量准入/淘汰留痕. rows=[(biz_date, pool_layer, code, decision, reason, payload)].

        自然键 (biz_date, pool_layer, code, decision) 幂等: 同日重跑先清同键旧行
        再写, 不产生重复行 (2026-09-11 ms 第二轮审计: 裸 INSERT 重跑重复会污染
        cohort/validate 分母; 同键同日的后写覆盖先写, 理由取最新).

        **reason 不并入判据的取舍 (2026-09-11 裁决, 二选一取此)**: 实测有 608 个
        (日,层,码,决策) 组存在过多种 reason (如 insufficient_factors →
        not_investable), 曾据此提议把 reason 并进自然键。裁决**不并入**, 理由:
        ① 本键的语义是「该 (日,层,码,决策) 的**当前状态**」, reason 是状态的
        属性 (理由) 而非身份 —— 并入后每次重跑换理由就永远多留一行陈旧行,
        正是本次要清的冗余名目 (append-only 泄漏以 5 键形态复现);
        ② 无消费方需要「同键多 reason 的集合」: lt_pools 只比 (decision,reason,
        payload) 的最新值, cohort/validate/rebuild_pool_series 只看 decision;
        ③ 语义上更旧的理由本就被后写覆盖 (master 写侧即此口径), 保留它等于把
        历史运行的口味当事实。存量里这类多 reason 行同样按本键清理 (每组
        保留 MAX(id)), 故迁移后表不变量 = 写侧不变量, 不会出现「迁移口径与
        写入口径不一致」的混合态。取舍证据与对账见 _migrate 的清理块。

        **engine 同样不并入自然键 (2026-09-13 审计 F-07 裁决, 同型二选一取此)**:
        ms 三引擎 (板型 16:25 / 趋势 18:55 / 事件) 全部写同一 ``pool_layer=
        "ms_scan"``, 本键无 engine 维 —— 同码同决策时后写覆盖先写。裁决**不并入**,
        理由: ① ``decision`` 已在键内 ⇒ admitted / rejected 恒并存, 甲的准入事实
        不会被乙抹掉 (读侧 ``cohort.admission_events``「任一引擎准入过 → admitted」
        是硬契约); ② 消费方 (cohort / validate / rebuild_pool_series) 只看
        ``decision``, 无一按引擎切分; ③ per-engine 粒度另有权威家 —— ``ms_scores``
        主键已含 engine 维 (逐引擎评分行互不覆盖), 键上再挂 engine 是同语义第二
        实现; ④ 并入后同码同决策按引擎数线性膨胀, 与 reason 段要清的 append-only
        泄漏同型。故覆盖后的归因改走 **payload.engine** (三引擎 ms_scan 写侧恒写
        该键, 后写引擎可见), 不动物理键/schema。2026-12-01 CT-2 起同键覆盖另把新旧
        引擎归因并入 **payload.engines** 集合, 供 ``retract_rerun_admissions`` 按引擎
        撤回时区分「本引擎退出」与「其他引擎仍准入」。
        """
        now = _now_iso()
        from contextlib import nullcontext

        with self._conn if _commit else nullcontext():
            for b, l, c, dec, reason, payload in rows:
                _validate_bc_admission(l, dec)
                stored = payload
                if l == "ms_scan" and dec == "admitted":
                    # P-02 观测 + CT-2 引擎归因集合合并 (同键跨引擎覆盖)
                    stored = self._merge_ms_admission_engines(b, l, c, dec, payload)
                self._conn.execute(
                    "DELETE FROM pool_admission_log "
                    "WHERE biz_date=? AND pool_layer=? AND code=? AND decision=?",
                    (b, l, c, dec),
                )
                self._conn.execute(
                    "INSERT INTO pool_admission_log(biz_date,pool_layer,code,decision,reason,payload,ts) "
                    "VALUES(?,?,?,?,?,?,?)",
                    (b, l, c, dec, reason, stored, now),
                )
            if _commit:
                self._conn.commit()
        return len(rows)

    def _merge_ms_admission_engines(
        self, biz_date: str, pool_layer: str, code: str, decision: str, payload: str
    ) -> str:
        """ms_scan admitted 同键覆盖时合并引擎归因集合 (CT-2, 2026-12-01).

        自然键无 engine 维：板型/趋势/事件引擎同日同码准入时后写整行覆盖先写，
        单 ``engine`` 键只留最后写方，前一引擎的准入事实在按 ``engine`` 撤回时
        会被误判为「本引擎未准入」而错误撤行。本方法把新旧引擎归因并入
        ``engines`` 集合（旧行无该键时由 ``engine`` 初始化），``engine`` 仍记最后
        写方（P-02 归因口径不变）；新引擎再准入同时清其 ``withdrawn_engines``。
        载荷不可解析或无引擎归因时原样返回（不猜）。
        """
        prev = self._conn.execute(
            "SELECT payload FROM pool_admission_log "
            "WHERE biz_date=? AND pool_layer=? AND code=? AND decision=?",
            (biz_date, pool_layer, code, decision),
        ).fetchone()
        # 无旧行也按 ``engine`` 初始化 ``engines``：首跑与同日重跑落库一致（同日重跑幂等）。
        prev_doc = {} if prev is None else _payload_doc(prev["payload"])
        new_doc = _payload_doc(payload)
        if prev_doc is None or new_doc is None:
            logger.debug("ms_scan 跨引擎归因合并跳过（载荷不可解析）: %s %s", biz_date, code)
            return payload
        prev_engine = str(prev_doc.get("engine") or "")
        new_engine = str(new_doc.get("engine") or "")
        if prev_engine and new_engine and prev_engine != new_engine:
            logger.warning(
                "ms_scan 同键跨引擎覆盖 (P-02 触发器观测): %s %s %s 由引擎 %s 覆盖为 %s",
                biz_date,
                code,
                decision,
                prev_engine,
                new_engine,
            )
        engines = _payload_engines(prev_doc) | _payload_engines(new_doc)
        if not engines:
            return payload
        new_doc["engines"] = sorted(engines)
        withdrawn = new_doc.get("withdrawn_engines")
        if isinstance(withdrawn, list) and new_engine:
            remaining = sorted(
                {str(item) for item in withdrawn if str(item) and str(item) != new_engine}
            )
            if remaining:
                new_doc["withdrawn_engines"] = remaining
            else:
                new_doc.pop("withdrawn_engines", None)
        return json.dumps(new_doc, ensure_ascii=False, allow_nan=False)

    def admission_engine_collision_count(self, pool_layer: str = "ms_scan") -> int:
        """P-02 触发器读数 (只读): 同码同日 admitted 多行组数 (同键跨引擎覆盖计数).

        触发条件 (2026-09-13 业主拍板 B 方案条款): 本计数 ≥20 组 或 ≥ 该层
        admitted 总数 5% → 启动「自然键加 engine 维」裁决复评。当前生产实测 0 组。
        """
        row = self._conn.execute(
            "SELECT COUNT(*) FROM ("
            "SELECT biz_date, code FROM pool_admission_log "
            "WHERE pool_layer=? AND decision='admitted' "
            "GROUP BY 1,2 HAVING COUNT(*)>1)",
            (pool_layer,),
        ).fetchone()
        return int(row[0])

    def admission_rows(
        self,
        biz_date: date | None = None,
        pool_layer: str | None = None,
    ) -> list[dict[str, Any]]:
        if pool_layer == "mt_scan":
            published_rows = self._mt_publication_admission_rows(biz_date)
            if published_rows is not None:
                return published_rows
        if pool_layer == "ms_scan" and biz_date is not None:
            active = self.ms_active_generation(biz_date)
            if active is not None:
                # A5-09: active 在但 envelope 读不出 = 数据面显式失败 (不再静默空)。
                envelope = self._ms_require_envelope(active)
                raw_envelope_rows = envelope.get("admission_rows")
                envelope_rows = (
                    [dict(row) for row in raw_envelope_rows if isinstance(row, dict)]
                    if isinstance(raw_envelope_rows, list)
                    else []
                )
                # A5-10: 合并裸表 trend 准入 (18:55 周批只写裸表, 不在 board 快照内)。
                # 含 trend 的合并行 (payload.engines 为 board+trend) 同样须纳入。
                trend_rows = [
                    row
                    for row in read_admission_rows(None, biz_date, "ms_scan", connection=self._conn)
                    if "trend" in _admission_engines(row)
                ]
                return _merge_ms_admission_rows(envelope_rows, trend_rows)
        return read_admission_rows(None, biz_date, pool_layer, connection=self._conn)

    def admission_dates(self, *, limit: int = 10) -> list[date]:
        published_dates = self._mt_publication_admission_dates(limit=limit)
        if published_dates is not None:
            return published_dates
        rows = self._conn.execute(
            "SELECT DISTINCT biz_date FROM pool_admission_log ORDER BY biz_date DESC LIMIT ?",
            (limit,),
        ).fetchall()
        return [date.fromisoformat(r["biz_date"]) for r in reversed(rows)]

    # ---- 再入冷却 (SPEC §8.2) ----
    def record_reentry(
        self,
        code: str,
        theme_id: str,
        exit_reason: str,
        exited_at: str,
        reenterable_at: str,
        *,
        _commit: bool = True,
    ) -> None:
        """同日二次出口 (PK 不含 exit_reason, exited_at 锚批 today) 保守取
        MAX(reenterable_at) —— 后写的短冷却不得覆盖先写的长冷却 (2026-09-07
        午间审计: 盘后人工重跑 gate0910 曾把 falsify 5 交易日冷却缩回 3 日).
        ``_commit=False`` 由调用方事务统一提交 (mt_core 退池与冷却同一事务)."""
        self._conn.execute(
            "INSERT INTO pool_reentry_log(code,theme_id,exit_reason,exited_at,reenterable_at) "
            "VALUES(?,?,?,?,?) "
            "ON CONFLICT(code,theme_id,exited_at) DO UPDATE SET "
            "reenterable_at=MAX(reenterable_at, excluded.reenterable_at), "
            "exit_reason=CASE WHEN excluded.reenterable_at > reenterable_at "
            "THEN excluded.exit_reason ELSE exit_reason END",
            (code, theme_id, exit_reason, exited_at, reenterable_at),
        )
        if _commit:
            self._conn.commit()

    def reentry_blocked(
        self, code: str, theme_id: str, now_iso: str, *, as_of: date | None = None
    ) -> str | None:
        """冷却期内返回阻断时刻 (reenterable_at), 未阻断返回 None (同标的任一行阻断即拦).

        ``as_of`` (pit-repro-20260928 F-1④ 独立审计补): 历史时点窗口 ——
        只认 ``exited_at <= as_of`` 已发生的退池行 (冷却自退池当日才成立)。
        历史回放过不过此题时, biz_date 之后才退池的标的会为更早的重放凭空造出
        冷却, 把当时可评的候选误判成 ``cooldown`` 拒绝 (与 F-1① 池成员同型泄漏)。
        不给 ``as_of`` 时行为与历史版本逐字节一致 (生产前向 exited_at<=当日 恒真)。
        独立回放在批次上下文用生效时刻检查到期，已恢复的日期冷却从当日零点到期。
        """
        sql = (
            "SELECT MAX(reenterable_at) m FROM pool_reentry_log WHERE code=? AND "
            "(theme_id='' OR theme_id=?) AND reenterable_at > ?"
        )
        params: list[Any] = [code, theme_id, self._replay_pool_time or now_iso]
        if as_of is not None:
            sql += " AND substr(exited_at,1,10) <= ?"
            params.append(as_of.isoformat())
        row = self._conn.execute(sql, params).fetchone()
        return str(row["m"]) if row and row["m"] else None

    # ---- 淘汰 cohort 统计 (SPEC §9.2) ----
    def upsert_cohort_stat(self, stat: dict[str, Any]) -> None:
        self._conn.execute(
            "INSERT OR REPLACE INTO pool_cohort_stats(stat_date,pool_layer,cohort_begin,"
            "n_admitted,n_rejected,fwd1_admitted,fwd1_rejected,fwd5_admitted,fwd5_rejected,"
            "kill_ratio,conclusion) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            (
                stat["stat_date"],
                stat["pool_layer"],
                stat["cohort_begin"],
                int(stat["n_admitted"]),
                int(stat["n_rejected"]),
                stat.get("fwd1_admitted"),
                stat.get("fwd1_rejected"),
                stat.get("fwd5_admitted"),
                stat.get("fwd5_rejected"),
                stat.get("kill_ratio"),
                stat.get("conclusion", "insufficient_sample"),
            ),
        )
        self._conn.commit()

    def cohort_rows(
        self, pool_layer: str | None = None, *, limit: int = 10
    ) -> list[dict[str, Any]]:
        if pool_layer:
            rows = self._conn.execute(COHORT_STATS_BY_LAYER_SQL, (pool_layer, limit)).fetchall()
        else:
            rows = self._conn.execute(COHORT_STATS_ORDER_SQL, (limit * 8,)).fetchall()
        return [dict(r) for r in rows]

    def insert_reconcile(self, d: date, code: str, pct: float, hit: bool) -> None:
        self._conn.execute(
            "INSERT OR REPLACE INTO reconcile_results(biz_date,code,pct_chg,hit) VALUES(?,?,?,?)",
            (d.isoformat(), code, pct, int(hit)),
        )
        self._conn.commit()

    def rolling_accuracy(self, d: date, *, window: int = 20) -> float:
        """滚动映射准确率 = **截至 d** 的近 window 日「兑现/核对」; 无样本返回 -1.

        R3-B2 (2026-09-12 F-B2-03): 窗口须双边截断 —— 只写 `biz_date>=since`
        时隐含「d 恒为最新日」假设, 历史日查询会把 d 之后的核对结果计入
        (前视), 与同文件 `reconcile_daily` 的上界口径分叉; `pools_ui.evidence`
        接受任意历史日 (parse_biz_date), 该假设在 UI 证据抽屉不成立。
        """
        since = (d - timedelta(days=window)).isoformat()
        row = self._conn.execute(
            "SELECT COUNT(*) c, COALESCE(SUM(hit),0) h FROM reconcile_results "
            "WHERE biz_date>=? AND biz_date<=?",
            (since, d.isoformat()),
        ).fetchone()
        checked = int(row["c"])
        if checked == 0:
            return -1.0
        return round(int(row["h"]) / checked, 4)

    def reconcile_daily(self, d: date, *, window: int = 20) -> list[dict[str, Any]]:
        """近 window 日逐日兑现计数 (池证据抽屉; 无样本返回 [])."""
        since = (d - timedelta(days=window)).isoformat()
        rows = self._conn.execute(
            "SELECT biz_date, COUNT(*) AS n, COALESCE(SUM(hit),0) AS hits "
            "FROM reconcile_results WHERE biz_date>=? AND biz_date<=? "
            "GROUP BY biz_date ORDER BY biz_date",
            (since, d.isoformat()),
        ).fetchall()
        return [{"biz_date": r["biz_date"], "n": int(r["n"]), "hits": int(r["hits"])} for r in rows]

    def exited_on(self, d: date) -> list[dict[str, Any]]:
        """当日退出条目 (衰减/证伪/人工); exited_at 按 ISO 前缀匹配."""
        prefix = d.isoformat()
        rows = self._conn.execute(
            "SELECT code, name, exit_reason, exited_at, event_grade "
            "FROM pool_entries WHERE exited_at IS NOT NULL AND exited_at LIKE ?",
            (prefix + "%",),
        ).fetchall()
        return [
            {
                "code": r["code"],
                "name": r["name"],
                "exit_reason": r["exit_reason"],
                "exited_at": r["exited_at"],
                "event_grade": r["event_grade"],
            }
            for r in rows
        ]

    @staticmethod
    def _row_to_entry(r: sqlite3.Row) -> PoolEntry:
        return PoolEntry(
            event_key=r["event_key"],
            code=r["code"],
            name=r["name"],
            theme_id=r["theme_id"],
            pool_tag=r["pool_tag"],
            relevance=r["relevance"],
            business_pct=r["business_pct"],
            reason_summary=r["reason_summary"],
            source_url=dict(r).get("source_url", ""),
            four_q=json.loads(r["four_q_json"] or "{}"),
            composite=r["composite"],
            event_grade=r["event_grade"],
            freshness=r["freshness"],
            source_count=r["source_count"],
            needs_review=bool(r["needs_review"]),
            entered_at=r["entered_at"],
            last_renewed_at=r["last_renewed_at"],
            exited_at=r["exited_at"],
            exit_reason=r["exit_reason"],
            falsifier=dict(r).get("falsifier"),
            magnitude=dict(r).get("magnitude") or "公司级",
        )

    # ---- THS 分类 (概念列表周更 / 概念·行业汇总盘后增量) ----
    def ths_concept_list_fresh_days(self, today: date) -> int | None:
        """概念列表最近刷新距今天数 (周更守卫); 无记录返回 None."""
        row = self._conn.execute("SELECT MAX(updated_at) m FROM ths_concept_list").fetchone()
        if not row or not row["m"]:
            return None
        try:
            last = date.fromisoformat(row["m"][:10])
        except ValueError:
            return None
        return (today - last).days

    def replace_ths_concept_list(self, items: list[tuple[str, str]]) -> int:
        """全量 REPLACE 概念列表 (幂等, 周更). items=[(code, name)].

        真全量语义 (24h 审计 F8): 原实现只有 INSERT OR REPLACE 不删缺席行,
        THS 下架的概念会永久残留 —— 删除不在本次列表中的旧行,「全量快照」
        与 docstring 声明一致 (空列表 = 清表语义保留给真快照; 调用方
        _collect_ths 已对空 fetch 返回先行拦截, R2-B1)。缺席集在
        Python 侧求差后走静态 SQL executemany (参数化, 避动态拼接)。
        """
        now = _now_iso()
        keep = {c for c, _ in items}
        have = {str(row["code"]) for row in self._conn.execute("SELECT code FROM ths_concept_list")}
        self._conn.executemany(
            "INSERT OR REPLACE INTO ths_concept_list(code,name,updated_at) VALUES(?,?,?)",
            [(c, n, now) for c, n in items],
        )
        absent = sorted(have - keep)
        if absent:
            self._conn.executemany(
                "DELETE FROM ths_concept_list WHERE code = ?",
                [(c,) for c in absent],
            )
        self._conn.commit()
        return len(items)

    def upsert_ths_concept_summary(self, d: date, items: list[tuple[str, str, str, int]]) -> int:
        """概念汇总增量 (REPLACE 同日补跑治愈, 对齐 ths_flow 配方).

        items=[(name, driver_event, leader, member_count)]。THS 盘中先出
        草稿/部分汇总时, 同日补跑须以修正值覆盖 (R2-B1: 原 IGNORE 同日
        草稿值永久停留)。
        """
        self._conn.executemany(
            "INSERT OR REPLACE INTO ths_concept_summary(d,name,driver_event,"
            "leader,member_count) VALUES(?,?,?,?,?)",
            [(d.isoformat(), n, ev, ld, mc) for n, ev, ld, mc in items],
        )
        self._conn.commit()
        return len(items)

    def upsert_ths_industry_summary(
        self,
        d: date,
        items: list[tuple[str, float, float, int, int, str]],
    ) -> int:
        """行业汇总增量 (REPLACE 同日补跑治愈, 对齐 ths_flow 配方).

        items=[(board, chg, net_inflow, up, down, leader)]。
        """
        self._conn.executemany(
            "INSERT OR REPLACE INTO ths_industry_summary(d,board,chg,net_inflow,"
            "up_count,down_count,leader) VALUES(?,?,?,?,?,?,?)",
            [(d.isoformat(), *it) for it in items],
        )
        self._conn.commit()
        return len(items)

    def ths_industry_rows_on(self, d: date) -> int:
        """当日 THS 行业汇总行数 —— 交易日真实性的 PIT 交叉验证源
        （intensity 当日闸：exchange_calendars 滞后于当年调休时误判真实
        交易日，静默 skip 会整日缺强度截面；当日有 THS 数据 = 真实交易日）。"""
        row = self._conn.execute(
            "SELECT COUNT(*) c FROM ths_industry_summary WHERE d=?",
            (d.isoformat(),),
        ).fetchone()
        return int(row["c"]) if row is not None else 0

    def upsert_ths_flow_summary(
        self,
        d: date,
        kind: str,
        items: list[tuple[str, float, float]],
    ) -> int:
        """数据中心资金流增量 (REPLACE 同日补跑治愈, 对齐 THS 治愈配方).

        items=[(board, chg, net_inflow)]; kind ∈ {industry, concept}。
        """
        self._conn.executemany(
            "INSERT OR REPLACE INTO ths_flow_summary(d,kind,board,chg,net_inflow) "
            "VALUES(?,?,?,?,?)",
            [(d.isoformat(), kind, *it) for it in items],
        )
        self._conn.commit()
        return len(items)

    # ---- themes (题材库 SQLite 权威, SPEC 2026-08-24 G1) ----
    # R2-B4 (B4-F5): SPEC §8.1.2 状态转移表 —— archived 终态、active 不直降
    # observed; 未知现态 (空/迁移残留) 保持宽松放行 (种子流不破)。
    _THEME_TRANSITIONS: ClassVar[dict[str, frozenset[str]]] = {
        "candidate": frozenset({"observed", "active", "archived"}),
        "observed": frozenset({"active", "dormant", "archived"}),
        "active": frozenset({"dormant", "archived"}),
        "dormant": frozenset({"active", "archived"}),
        "archived": frozenset(),
    }

    def theme_count(self) -> int:
        row = self._conn.execute("SELECT COUNT(*) c FROM themes").fetchone()
        return int(row["c"])

    def upsert_theme(
        self,
        theme_id: str,
        name: str,
        *,
        keywords: list[str] | None = None,
        category: str = "常驻",
        tier: str = "B",
        status: str = "active",
        status_reason: str = "",
        description: str = "",
        source: str = "",
        name_en: str = "",
    ) -> None:
        """题材 upsert (同 id 覆盖修订, 版本 +1).

        F-01 (20261003 审计): version 取旧值 +1 是读-改-写 —— SELECT 事务外
        两进程交错时后提交者覆写, 版本净增丢失; 包 ``_immediate_tx``。
        """
        now = _now_iso()
        with self._immediate_tx():
            row = self._conn.execute(
                "SELECT version, status FROM themes WHERE theme_id=?", (theme_id,)
            ).fetchone()
            if row:
                version = int(row["version"]) + 1
                self._conn.execute(
                    "UPDATE themes SET name=?, name_en=?, category=?, tier=?, status=?, "
                    "status_reason=?, keywords=?, description=?, source=?, version=?, "
                    "updated_at=? WHERE theme_id=?",
                    (
                        name,
                        name_en,
                        category,
                        tier,
                        status,
                        status_reason,
                        json.dumps(keywords or [], ensure_ascii=False, allow_nan=False),
                        description,
                        source,
                        version,
                        now,
                        theme_id,
                    ),
                )
            else:
                self._conn.execute(
                    "INSERT INTO themes(theme_id,name,name_en,category,tier,status,"
                    "status_since,status_reason,keywords,description,intensity,"
                    "intensity_date,version,source,created_at,updated_at) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?,0,'',1,?,?,?)",
                    (
                        theme_id,
                        name,
                        name_en,
                        category,
                        tier,
                        status,
                        now,
                        status_reason,
                        json.dumps(keywords or [], ensure_ascii=False, allow_nan=False),
                        description,
                        source,
                        now,
                        now,
                    ),
                )

    def set_theme_status(
        self, theme_id: str, status: str, reason: str = "", *, actor: str = ""
    ) -> bool | str:
        """状态转移 (candidate/observed/active/dormant/archived). 返回是否存在.

        R2-B4 (B4-F5): 非法转移拦截 —— SPEC §8.1.2 转移表 (archived 终态不
        复活、active 不直降 observed 等); 返回 str = 拒绝理由 (合法转移仍 bool)。

        **状态变更审计 (TH2-O-P02 点名升格, 2026-09-14)**: 真实发生转移时同事务写
        一条 ``theme_audit(action='status_change')``, detail 落 ``{from,to,reason}``。
        原实现只改 ``status_reason`` —— 生产 ``theme_audit`` 的 status_change 长期为 0,
        生命周期缺可审计轨迹 (SPEC §14.4「审计留痕三件套」以 theme_audit 为载体);
        ``promote_observed`` 经本函数转正, 故一处收口覆盖两处入口。
        ``actor`` 缺省记调用实现名, 调用方可传更具体来源 (theme_cli / promote_observed)。
        同状态重复调用 (幂等重跑) **不写审计** —— 无变化不产生事件。
        """
        now = _now_iso()
        cur_status_row = self._conn.execute(
            "SELECT status FROM themes WHERE theme_id=?", (theme_id,)
        ).fetchone()
        if cur_status_row is None:
            return False
        cur_status = str(cur_status_row["status"] or "")
        if (
            cur_status != status
            and cur_status in self._THEME_TRANSITIONS
            and status not in self._THEME_TRANSITIONS[cur_status]
        ):
            return f"非法转移: {cur_status} → {status} (SPEC §8.1.2 转移表)"
        self._conn.execute(
            "UPDATE themes SET status=?, status_since=?, status_reason=?, updated_at=? "
            "WHERE theme_id=?",
            (status, now, reason[:200], now, theme_id),
        )
        if cur_status != status:
            self._conn.execute(
                "INSERT INTO theme_audit(ts,theme_id,action,detail,actor) VALUES(?,?,?,?,?)",
                (
                    now,
                    theme_id,
                    "status_change",
                    json.dumps(
                        {"from": cur_status, "to": status, "reason": reason[:200]},
                        ensure_ascii=False,
                        allow_nan=False,
                    ),
                    (actor or "store.set_theme_status")[:60],
                ),
            )
        self._conn.commit()
        return True

    def get_themes(self, *, status: str | None = None) -> list[dict[str, Any]]:
        """题材列表 (keywords 解析为数组); status=None 全量."""
        sql = THEMES_SELECT_SQL
        params: tuple[Any, ...] = ()
        if status:
            sql += " WHERE status=?"
            params = (status,)
        rows = self._conn.execute(sql + THEMES_ORDER_BY_SQL, params).fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            d = _theme_row(r)
            out.append(
                _valid_intensity_view(
                    d,
                    partial(self.intensity_series, d["theme_id"], limit=1),
                )
            )
        return out

    def observed_themes(self) -> list[dict[str, Any]]:
        """观察池条目 (status=observed) 含节点列表 —— obs_pool/pools_ui 消费."""
        themes = self.get_themes(status="observed")
        for t in themes:
            t["nodes"] = self.theme_members(t["theme_id"], include_removed=False)
            t["proposed_at"] = t["created_at"][:10]
            t["note"] = t["description"]
        return themes

    def theme_detail(self, theme_id: str) -> dict[str, Any] | None:
        row = self._conn.execute(THEME_DETAIL_SQL, (theme_id,)).fetchone()
        if not row:
            return None
        return _valid_intensity_view(
            _theme_row(row),
            lambda: self.intensity_series(theme_id, limit=1),
        )

    def _valid_theme_intensity(self, row: dict[str, Any]) -> dict[str, Any]:
        """只修读取视图，保留历史原始记录供审计；无实测时仍为未测默认值。"""
        return _valid_intensity_view(row, lambda: self.intensity_series(row["theme_id"], limit=1))

    def upsert_member(self, theme_id: str, node: dict[str, Any]) -> None:
        """成分 upsert: 幂等 (同 code 覆盖属性), weight 按 SPEC §7.2 公式重算.

        code 归一 (2026-09-16 生产数据正确性审计 F-1): 一律 6 位裸码落库 ——
        带 .SH/.SZ/.BJ 后缀输入剥后缀 (复用 ``chain_map.norm_code`` 权威, 与
        ``scan_member_code_forms`` 同源); 非 A 股 6 位形态跳过不写。同 (题材, 股)
        带后缀存量行一并收敛: 与裸码行并存则删带后缀行, 独存则改主键为裸码
        (属性由本次 upsert 全量覆盖, 旧行只贡献 added_at 保留)。
        """
        with self._immediate_tx():
            now = _now_iso()
            raw_code = str(node.get("code") or "").strip()
            if not raw_code:
                return
            # 惰性导入同 scan_member_code_forms (chain_map 与 store 互相引用, 禁顶层)。
            from my_trader_pkg.intel.chain_map import norm_code

            code = norm_code(raw_code)
            if not code:
                return  # 非 6 位裸码 (脏值/异市场): 与 chain_map 同口径跳过
            for suf in ("SH", "SZ", "BJ"):
                suffixed = f"{code}.{suf}"
                # 并存重复 (裸码行已是权威) → 删带后缀行; 独存 → 改主键为裸码。
                # 只收敛 active 行 (removed 行不参与消费, 留给检测器/人工处置);
                # EXISTS/NOT EXISTS 判「裸码行是否存在」不限状态 —— removed 裸码行
                # 同样占用主键 (盲审 B-2 边缘: 限 active 会让 UPDATE 改名撞 UNIQUE)。
                self._conn.execute(
                    "DELETE FROM theme_members WHERE theme_id=? AND code=? AND status='active'"
                    " AND EXISTS("
                    "SELECT 1 FROM theme_members WHERE theme_id=? AND code=?)",
                    (theme_id, suffixed, theme_id, code),
                )
                self._conn.execute(
                    "UPDATE theme_members SET code=? WHERE theme_id=? AND code=? AND status='active'"
                    " AND NOT EXISTS("
                    "SELECT 1 FROM theme_members WHERE theme_id=? AND code=?)",
                    (code, theme_id, suffixed, theme_id, code),
                )
            bct = _finite_member_field(node.get("business_pct"), "business_pct")
            business_pct = float(bct) if isinstance(bct, (int, float)) else None
            rel = str(node.get("relevance") or "主要")
            liquidity = _finite_member_field(node.get("liquidity"), "liquidity")
            elasticity = _finite_member_field(node.get("elasticity"), "elasticity")
            weight = member_weight(business_pct, rel, liquidity)
            evidence = node.get("evidence")
            if isinstance(evidence, list):
                evidence = json.dumps(evidence, ensure_ascii=False, allow_nan=False)
            row = self._conn.execute(
                "SELECT added_at FROM theme_members WHERE theme_id=? AND code=?",
                (theme_id, code),
            ).fetchone()
            self._conn.execute(
                "INSERT INTO theme_members(theme_id,code,name,segment,chain_role,"
                "relevance,business_pct,weight,elasticity,liquidity,verified,"
                "verified_at,evidence,status,added_at,updated_at) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(theme_id,code) DO UPDATE SET name=excluded.name,"
                "segment=excluded.segment,chain_role=excluded.chain_role,"
                "relevance=excluded.relevance,business_pct=excluded.business_pct,"
                "weight=excluded.weight,elasticity=excluded.elasticity,"
                "liquidity=excluded.liquidity,verified=excluded.verified,"
                "verified_at=excluded.verified_at,evidence=excluded.evidence,"
                "updated_at=excluded.updated_at",
                (
                    theme_id,
                    code,
                    str(node.get("name") or ""),
                    str(node.get("segment") or ""),
                    str(node.get("chain_role") or ""),
                    rel,
                    business_pct,
                    weight,
                    elasticity,
                    liquidity,
                    int(bool(node.get("verified"))),
                    node.get("verified_at") or (now if node.get("verified") else None),
                    str(evidence or "[]"),
                    "active",
                    row["added_at"] if row else now,
                    now,
                ),
            )

    def revive_derived_member(self, theme_id: str, code: str, evidence: str) -> bool:
        """复活本机制软退役的派生成员行; 只认自动派生血缘.

        守卫与 ``retire_derived_member`` 对称 (segment/relevance 双条件):
        人工/种子行即便被人工置 removed, 也不会被自动派生批重新激活 ——
        受益分级与成员取舍归 ``theme_members`` 人工/种子权威 (裁决 D-1=A)。
        返回是否真的复活一行。
        """
        now = _now_iso()
        cur = self._conn.execute(
            "UPDATE theme_members SET status='active', removed_at=NULL, evidence=?, updated_at=? "
            "WHERE theme_id=? AND code=? AND status='removed' "
            "AND segment=? AND relevance=?",
            (
                str(evidence or "[]"),
                now,
                theme_id,
                code,
                THEME_MEMBER_DERIVED_SEGMENT,
                THEME_MEMBER_DERIVED_RELEVANCE,
            ),
        )
        self._conn.commit()
        return int(cur.rowcount or 0) == 1

    def retire_derived_member(self, theme_id: str, code: str) -> bool:
        """软退役本机制派生且当日快照已消失的成员行 (status=removed, 不删数据).

        只动 ``segment='概念补员'`` 且 ``relevance='沾边'`` 的 active 行:
        人工/种子行 (核心/主要/带 zygc 证据) 与人工升级过档位的行一律不碰。
        返回是否真的退役一行。
        """
        now = _now_iso()
        cur = self._conn.execute(
            "UPDATE theme_members SET status='removed', removed_at=?, updated_at=? "
            "WHERE theme_id=? AND code=? AND status='active' "
            "AND segment=? AND relevance=?",
            (
                now,
                now,
                theme_id,
                code,
                THEME_MEMBER_DERIVED_SEGMENT,
                THEME_MEMBER_DERIVED_RELEVANCE,
            ),
        )
        self._conn.commit()
        return int(cur.rowcount or 0) == 1

    def check_member_code_forms(self, *, limit: int = _MEMBER_FORM_DEFAULT_LIMIT) -> dict[str, Any]:
        """题材成员双形态行只读自检 (TH2-E-01); 口径与实证见 ``scan_member_code_forms``.

        与本类唯一写入点 ``upsert_member`` 相邻摆放, 但**不是**写入侧守卫 ——
        P6 概念补员走仓外裸 SQL, 守卫恒不可达; 本方法供批次/门禁/CLI 调用,
        在数据面残留被写回后**可见地**报出, 而非静默。
        """
        return scan_member_code_forms(self._conn, limit=limit)

    def normalize_member_code_forms(self, *, apply: bool = False) -> dict[str, Any]:
        """幂等收敛题材成员码形态 (TH2-E-01 修复入口); 默认只读预览, 不写库.

        非破坏: 带后缀重复行软退役 (status=removed), 独存带后缀行改裸码;
        不删除任何行。判据与 check_member_code_forms 同源 (_member_form_pairs)。
        """
        return _normalize_member_code_forms(self._conn, apply=apply)

    def check_member_bulk_rewrite(self, *, acknowledged: Iterable[str] = ()) -> dict[str, Any]:
        """题材成员单秒批量重写只读自检 (2026-09-15); 口径见 ``scan_member_bulk_rewrite``.

        ``acknowledged`` 由调用方从权威清单
        (``configs/member_bulk_rewrite_baseline.json``) 读入后透传 ——
        存储层不读仓内配置 (库可能被独立工具打开), 策略留在消费侧。
        """
        return scan_member_bulk_rewrite(self._conn, acknowledged=acknowledged)

    def theme_members(
        self, theme_id: str, *, include_removed: bool = False
    ) -> list[dict[str, Any]]:
        sql = THEME_MEMBERS_SQL
        if not include_removed:
            sql += THEME_MEMBERS_ACTIVE_SQL
        rows = self._conn.execute(sql + THEME_MEMBERS_ORDER_BY_SQL, (theme_id,)).fetchall()
        return [_theme_member_row(r) for r in rows]

    def theme_dicts(self, *, status: str = "active") -> list[dict[str, Any]]:
        """ChainMap 构造形状的题材字典列表 (含 nodes)."""
        themes: list[dict[str, Any]] = []
        for t in self.get_themes(status=status):
            t["nodes"] = self.theme_members(t["theme_id"])
            themes.append(t)
        return themes

    def promote_observed(self, theme_ids: list[str] | None = None) -> tuple[list[str], list[str]]:
        """观察池转正: status observed→active, 返回 (转正 ids, 结构闸未过 ids).

        结构闸与 obs_pool.promote 同口径 (R2-B4/B4-F7: 补 nodes≥3)。
        """
        obs = self.observed_themes()
        targets = [t for t in obs if not theme_ids or t["theme_id"] in theme_ids]
        if theme_ids:
            targets = sorted(targets, key=lambda t: theme_ids.index(t["theme_id"]))
        bad = [
            t["theme_id"]
            for t in targets
            if not t["keywords"]
            or len(t.get("nodes", [])) < 3
            or not any(n.get("relevance") == "核心" for n in t["nodes"])
        ]
        ok: list[str] = []
        for tid in [t["theme_id"] for t in targets if t["theme_id"] not in bad]:
            res = self.set_theme_status(
                tid, "active", "观察池转正 (promote)", actor="promote_observed"
            )
            if isinstance(res, str):
                logger.warning("promote %s 被转移闸拒绝: %s", tid, res)
            else:
                ok.append(tid)
        return ok, bad

    # ---- theme_aliases / theme_relations ----
    def upsert_alias(self, alias: str, theme_id: str, source: str, exact: bool) -> bool:
        """别名归一登记。返回是否真的写入 (False = 已保留既有登记)。

        审计 2026-09-12 · TH-B2-01: theme_aliases 主键即 alias, 原实现无条件
        ``INSERT OR REPLACE`` —— 自动源 (ths_auto, 每个 afterclose 批重灌) 会静默
        改写人工登记的归一事实, 使人工纠偏不可持久。此处按来源权威度设闸:
        **自动源不得覆盖非自动源**; 非自动源 (manual 等) 与同源自我刷新不受影响。
        """
        alias = str(alias).strip()
        if not alias:
            return False
        row = self._conn.execute(
            "SELECT theme_id, source FROM theme_aliases WHERE alias=?", (alias,)
        ).fetchone()
        if (
            row is not None
            and str(source) in _THEME_ALIAS_AUTO_SOURCES
            and str(row["source"]) not in _THEME_ALIAS_AUTO_SOURCES
        ):
            logger.warning(
                "别名 %r 已由来源 %s 登记为 %s —— 自动源 %s 不覆盖 (保留人工归一)",
                alias,
                row["source"],
                row["theme_id"],
                source,
            )
            return False
        self._conn.execute(
            "INSERT OR REPLACE INTO theme_aliases(alias,theme_id,source,exact,"
            "created_at) VALUES(?,?,?,?,?)",
            (alias, theme_id, source, int(exact), _now_iso()),
        )
        self._conn.commit()
        return True

    def alias_theme(self, alias: str) -> tuple[str, int] | None:
        """别名 → (theme_id, exact). 无命中返回 None."""
        row = self._conn.execute(
            "SELECT theme_id, exact FROM theme_aliases WHERE alias=?", (alias.strip(),)
        ).fetchone()
        return (str(row["theme_id"]), int(row["exact"])) if row else None

    def list_aliases(self, theme_id: str | None = None) -> list[dict[str, Any]]:
        if theme_id:
            rows = self._conn.execute(THEME_ALIASES_BY_THEME_SQL, (theme_id,)).fetchall()
        else:
            rows = self._conn.execute(THEME_ALIASES_SQL).fetchall()
        return [dict(r) for r in rows]

    def prune_auto_aliases(self, keep: set[tuple[str, str]], scope: set[str]) -> int:
        """自动源别名收敛: 删掉 ``scope`` 内、自动源、且不在 ``keep`` 的行. 返回删除数.

        背景 (2026-09-14): `theme_screen.import_aliases` 原实现只增不减 —— 规则
        收窄或概念改名后, 旧错别名永久留存 (实测 `pcb ← 'AI PC'` 这类名称子串
        误命中即由此累积)。收敛后自动源集合 == 当前规则的产出集合。

        安全边界 (三条, 缺一不可):
        - **只动自动源** (``_THEME_ALIAS_AUTO_SOURCES``): 人工/其他源登记不被触及;
        - **只动 scope 内的 alias**: ``scope`` = 本轮实际扫描到的概念名集合, 使
          扫描面之外的历史别名不会被误删 (防「本轮没扫到 = 删掉」);
        - ``keep`` 是 ``(theme_id, alias)`` 保留集, 命中即留。
        """
        rows = self._conn.execute("SELECT alias, theme_id, source FROM theme_aliases").fetchall()
        victims: list[tuple[str]] = []
        for r in rows:
            alias = str(r["alias"])
            if str(r["source"]) not in _THEME_ALIAS_AUTO_SOURCES:
                continue
            if alias not in scope:
                continue
            if (str(r["theme_id"]), alias) in keep:
                continue
            victims.append((alias,))
        if not victims:
            return 0
        self._conn.executemany("DELETE FROM theme_aliases WHERE alias=?", victims)
        self._conn.commit()
        return len(victims)

    def upsert_relation(
        self,
        left_theme: str,
        right_theme: str,
        kind: str,
        weight: float = 1.0,
        note: str = "",
    ) -> None:
        self._conn.execute(
            "INSERT OR REPLACE INTO theme_relations(left_theme,right_theme,kind,"
            "weight,note) VALUES(?,?,?,?,?)",
            (left_theme, right_theme, kind, weight, note),
        )
        self._conn.commit()

    def list_relations(self, theme_id: str | None = None) -> list[dict[str, Any]]:
        if theme_id:
            rows = self._conn.execute(THEME_RELATIONS_BY_THEME_SQL, (theme_id, theme_id)).fetchall()
        else:
            rows = self._conn.execute(THEME_RELATIONS_SQL).fetchall()
        return [dict(r) for r in rows]

    # ---- theme_intensity (日频强度快照, PIT 纪律: 回测只取 date < 当日) ----
    def upsert_intensity(
        self,
        d: date,
        theme_id: str,
        *,
        heat: float = 0.0,
        fund_flow: float = 0.0,
        trend: float = 0.0,
        purity: float = 0.0,
        composite: float = 0.0,
        grade: str = "C",
        meta: dict[str, Any] | None = None,
    ) -> None:
        with self._immediate_tx():
            self._write_intensity(
                d,
                theme_id,
                heat=heat,
                fund_flow=fund_flow,
                trend=trend,
                purity=purity,
                composite=composite,
                grade=grade,
                meta=meta,
            )

    def upsert_intensity_rows(self, rows: Iterable[Mapping[str, Any]]) -> None:
        """原子写入本批全部强度行；外层快照存在时保留其提交权。"""
        with self._immediate_tx():
            self._conn.execute("SAVEPOINT theme_intensity_batch")
            try:
                for row in rows:
                    self._write_intensity(
                        date.fromisoformat(str(row["date"])),
                        row["theme_id"],
                        heat=row["heat"],
                        fund_flow=row["fund_flow"],
                        trend=row["trend"],
                        purity=row["purity"],
                        composite=row["composite"],
                        grade=row["grade"],
                        meta=row["meta"],
                    )
            except BaseException:
                # RAISE(ROLLBACK) 等 SQLite 失败可能已经撤掉整个事务和保存点。
                # 不用二次回滚错误掩盖原始写入异常；保存点失效时仍拒绝留半批。
                try:
                    if self._conn.in_transaction:
                        self._conn.execute("ROLLBACK TO SAVEPOINT theme_intensity_batch")
                        self._conn.execute("RELEASE SAVEPOINT theme_intensity_batch")
                except BaseException as rollback_error:
                    logger.error("强度批保存点回滚失败，撤销外层事务: %s", rollback_error)
                    try:
                        self._conn.rollback()
                    except BaseException as transaction_error:
                        logger.error("强度批事务回滚失败，保留原始写入异常: %s", transaction_error)
                raise
            else:
                self._conn.execute("RELEASE SAVEPOINT theme_intensity_batch")

    def _write_intensity(
        self,
        d: date,
        theme_id: str,
        *,
        heat: float,
        fund_flow: float,
        trend: float,
        purity: float,
        composite: float,
        grade: str,
        meta: dict[str, Any] | None,
    ) -> None:
        """强度行和题材当前值的唯一 SQL；事务边界由公开写入口负责。"""
        # 非批次写入不能继承旧资格；同一批次将于提交前按新名单重建资格。
        self._conn.execute(
            "INSERT INTO theme_intensity_publication_member(date, theme_id, publication_id) "
            "VALUES(?,?,'') ON CONFLICT(date, theme_id) DO UPDATE SET publication_id=''",
            (d.isoformat(), theme_id),
        )
        self._conn.execute(
            "INSERT OR REPLACE INTO theme_intensity(date,theme_id,heat,fund_flow,"
            "trend,purity,composite,grade,meta,snapshot_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
            (
                d.isoformat(),
                theme_id,
                heat,
                fund_flow,
                trend,
                purity,
                composite,
                grade,
                json.dumps(meta or {}, ensure_ascii=False, allow_nan=False),
                _now_iso(),
            ),
        )
        self._conn.execute(
            "UPDATE themes SET intensity=?, intensity_date=? WHERE theme_id=? "
            "AND (intensity_date IS NULL OR intensity_date='' OR intensity_date <= ?)",
            (composite, d.isoformat(), theme_id, d.isoformat()),
        )

    def intensity_dates(self) -> list[str]:
        rows = self._conn.execute(
            "SELECT DISTINCT date FROM theme_intensity ORDER BY date"
        ).fetchall()
        return [str(r["date"]) for r in rows]

    def intensity_row_count(self) -> int:
        """theme_intensity 总行数 (就绪度探针密度口径: 行数/交易日 ≈ 题材数)."""
        row = self._conn.execute("SELECT COUNT(*) AS n FROM theme_intensity").fetchone()
        return int(row["n"]) if row else 0

    def upsert_intensity_lineage(
        self,
        day: str | date,
        *,
        run_kind: str,
        written_at: str,
        writer: str,
        pack_id: str = "",
        target_cutoff: str = "",
        execution_blocked: bool = False,
        promotion_eligible: bool = True,
        pit_approximations: Iterable[str] = (),
        overwrite: bool = True,
        publication_id: str | None = None,
        publication_members: Iterable[str] = (),
    ) -> bool:
        """写一日题材强度血缘 (薄委托 theme_intensity_lineage.upsert)."""
        return theme_intensity_lineage.upsert(
            self._conn,
            day,
            run_kind=run_kind,
            pack_id=pack_id,
            target_cutoff=target_cutoff,
            execution_blocked=execution_blocked,
            promotion_eligible=promotion_eligible,
            pit_approximations=pit_approximations,
            written_at=written_at,
            writer=writer,
            overwrite=overwrite,
            publication_id=publication_id,
            publication_members=publication_members,
        )

    def intensity_lineage(self, day: str | date) -> dict[str, Any] | None:
        """读一日题材强度血缘; 缺行返回 None (只读, 不建表)."""
        return theme_intensity_lineage.read(self._conn, day)

    def _intensity_eligibility_map(self, days: Iterable[str]) -> dict[str, tuple[bool, str]]:
        """逐日血缘判定 (批量一次读); 缺行按可用放行并计入 lineage_unknown_n."""
        wanted = sorted({str(d) for d in days})
        found = _lineage_rows_by_day(self._conn, wanted)
        out: dict[str, tuple[bool, str]] = {}
        for day in wanted:
            row = found.get(day)
            if row is None:
                self.lineage_unknown_n += 1
                logger.debug("强度截面 %s 缺血缘行, 按可用放行 (lineage_unknown)", day)
                out[day] = (True, LINEAGE_UNKNOWN)
            else:
                out[day] = _lineage_verdict(row)
        return out

    def intensity_day_eligible(self, day: str | date) -> tuple[bool, str]:
        """读一日强度截面血缘可用性: (是否可用, 原因码).

        原因码固定值域: `eligible` / `blocked_backfill` / `blocked_rebuild` /
        `blocked_manual_no_contract` / `blocked_manual_source` / `lineage_unknown`。缺失血缘行 = 可用 (向后兼容早期无血缘的截面),
        但计入 `lineage_unknown_n` 并在调用方结果里显式暴露, 不得静默。
        `promotion_eligible=False` 或 `execution_blocked=True` 即不可用;
        阻断原因按 run_kind 区分补算 (`blocked_backfill`) 与重建 (`blocked_rebuild`)。
        """
        iso = day.isoformat() if isinstance(day, date) else str(day)
        with intensity_read_snapshot(self._conn):
            verdict = read_lineage_eligibility("", (iso,), connection=self._conn)[iso]
        # #11038 把本方法改接统一读口径时丢了这次自增: 缺行仍按可用放行, 但
        # docstring 与批次 stats (theme_lineage_unknown) 承诺逐次计数, 不得静默。
        self.lineage_unknown_n += int(verdict[1] == LINEAGE_UNKNOWN)
        return verdict

    def intensity_on_or_before(self, d: date) -> list[dict[str, Any]]:
        """PIT 契约: 只返回归属交易日严格早于 d 的最后快照 (T 日盘中不得用 T 日).

        每行附 `promotion_eligible` / `lineage_reason` 血缘标记: 默认**不过滤**
        (纯展示照常输出并自证来源), 研究/回测/晋级消费方必须按标记排除,
        或改用 `intensity_day_eligible` / `get_theme_intensity` 的拒绝口径。
        """
        with intensity_read_snapshot(self._conn):
            # 历史脏截面不能继续参与 MAX(date)：过滤休市日后再逐题材取末次。
            # 排除集经 json_each 参数化传入 (固定 SQL 文本, 禁字符串拼接 —— SAST B608);
            # 空数组时 NOT IN (空集) 恒真, 与无排除语义一致。
            invalid = [
                r["date"]
                for r in self._conn.execute(
                    "SELECT DISTINCT date FROM theme_intensity WHERE date < ?", (d.isoformat(),)
                ).fetchall()
                if not _valid_intensity_day(r["date"])
            ]
            rows = self._conn.execute(
                "SELECT ti.* FROM theme_intensity ti JOIN ("
                "SELECT theme_id, MAX(date) md FROM theme_intensity WHERE date < ? "
                "AND date NOT IN (SELECT value FROM json_each(?)) "
                "GROUP BY theme_id) m ON ti.theme_id=m.theme_id AND ti.date=m.md",
                (d.isoformat(), json.dumps(invalid, allow_nan=False)),
            ).fetchall()
            eligibility = self._intensity_eligibility_map(str(r["date"]) for r in rows)
            days = {str(r["date"]) for r in rows}
            publications = _intensity_publications_by_day(self._conn, days)
            unpublished = _unpublished_intensity_members(self._conn, days)
            out = []
            for r in rows:
                x = dict(r)
                x["meta"] = json.loads(x["meta"] or "{}")
                x["promotion_eligible"], x["lineage_reason"] = _intensity_member_verdict(
                    r, eligibility[str(r["date"])], publications, unpublished
                )
                out.append(x)
            return out

    def intensity_series(self, theme_id: str, *, limit: int = 30) -> list[dict[str, Any]]:
        with intensity_read_snapshot(self._conn):
            rows = self._conn.execute(THEME_INTENSITY_SQL, (theme_id,)).fetchall()
            eligibility = self._intensity_eligibility_map(str(r["date"]) for r in rows)
            days = {str(r["date"]) for r in rows}
            publications = _intensity_publications_by_day(self._conn, days)
            unpublished = _unpublished_intensity_members(self._conn, days)
            return _intensity_series_rows(
                rows,
                limit=limit,
                eligibility=eligibility,
                publications=publications,
                unpublished=unpublished,
            )

    # ---- theme_audit / theme_meta ----

    def log_theme_audit(self, theme_id: str, action: str, detail: str, actor: str) -> None:
        self._conn.execute(
            "INSERT INTO theme_audit(ts,theme_id,action,detail,actor) VALUES(?,?,?,?,?)",
            (_now_iso(), theme_id, action, detail[:500], actor[:60]),
        )
        self._conn.commit()

    def kb_version(self) -> str:
        row = self._conn.execute("SELECT v FROM theme_meta WHERE k='kb_version'").fetchone()
        return str(row["v"]) if row else "v1"

    def set_kb_version(self, version: str) -> None:
        """知识库全局版本写入 (题材域 ``theme_meta.kb_version`` 唯一写入口).

        2026-09-12 收敛: 原调用方各自裸 SQL 打 ``_conn`` 写同一行 —— 题材库
        迁移对齐源版本 (``theme_db``) 与回放库同步生产版本 (``scripts/
        replay_backtest.py``)。**本方法不 bump**, 是「置为给定版本」语义;
        递增走 ``bump_kb_version`` (其内部同经本方法落盘, 写点唯一)。
        """
        self._conn.execute(
            "INSERT OR REPLACE INTO theme_meta(k,v) VALUES('kb_version',?)", (str(version),)
        )
        self._conn.commit()

    def bump_kb_version(self) -> str:
        """知识库全局版本 minor +0.1 (promote 时调用, v1 → v1.1).

        F-02 (20261003 审计 D09-2): 读版本→算新值是读-改-写 —— SELECT 事务外
        两进程并发 bump 时双方读到同一旧值, 两次 bump 只生效一次; 包
        ``_immediate_tx`` (写点仍唯一走 ``set_kb_version``)。
        """
        with self._immediate_tx():
            ver = self.kb_version()
            base, _, minor = ver.partition(".")
            try:
                new = f"{base}.{int(minor or 0) + 1}"
            except ValueError:
                new = f"{ver}.1"
            self.set_kb_version(new)
            return new

    # ---- cost ledger ----
    def insert_cost(
        self,
        *,
        model: str,
        tier: str,
        cluster_id: str = "",
        prompt_tokens: int = 0,
        completion_tokens: int = 0,
        latency_ms: int = 0,
        exit_code: str = "ok",
        ts: str = "",
    ) -> None:
        self._conn.execute(
            "INSERT INTO cost_ledger(ts,model,tier,cluster_id,prompt_tokens,"
            "completion_tokens,latency_ms,exit_code) VALUES(?,?,?,?,?,?,?,?)",
            (
                ts or _now_iso(),
                model,
                tier,
                cluster_id,
                prompt_tokens,
                completion_tokens,
                latency_ms,
                exit_code,
            ),
        )
        self._conn.commit()

    def count_cost_on(self, d: date, tier: str) -> int:
        """当日某档位调用次数 (预算硬顶判据; 含 cache/error 行防刷)."""
        row = self._conn.execute(
            "SELECT COUNT(*) c FROM cost_ledger WHERE tier=? AND ts LIKE ?",
            (tier, d.isoformat() + "%"),
        ).fetchone()
        return int(row["c"])

    def cost_summary_on(self, d: date, tier: str) -> dict[str, int]:
        """当日某档位 (调用数, 输出 token 合计) —— 晨报健康度数据源."""
        row = self._conn.execute(
            "SELECT COUNT(*) c, COALESCE(SUM(completion_tokens),0) s "
            "FROM cost_ledger WHERE tier=? AND ts LIKE ?",
            (tier, d.isoformat() + "%"),
        ).fetchone()
        return {"calls": int(row["c"]), "out_tokens": int(row["s"])}

    def month_cost_by_model(self, ym: str) -> dict[str, tuple[int, int, int]]:
        """当月按模型的 (calls, in_tokens, out_tokens) —— 月预算估算数据源.

        ym 为 "YYYY-MM" 前缀 (与 ts LIKE 匹配).
        """
        rows = self._conn.execute(
            "SELECT model, COUNT(*) c, COALESCE(SUM(prompt_tokens),0) i, "
            "COALESCE(SUM(completion_tokens),0) o FROM cost_ledger "
            "WHERE ts LIKE ? GROUP BY model",
            (ym + "-%",),
        ).fetchall()
        return {r["model"]: (int(r["c"]), int(r["i"]), int(r["o"])) for r in rows}

    # ---- llm verdict 缓存 (v11 §5.2 内容哈希结果缓存) ----
    def llm_cache_get(self, cache_key: str) -> dict[str, Any] | None:
        row = self._conn.execute(
            "SELECT verdict_json FROM llm_cache WHERE cache_key=?", (cache_key,)
        ).fetchone()
        return json.loads(row["verdict_json"]) if row else None

    def llm_cache_set(self, cache_key: str, verdict: dict[str, Any]) -> None:
        self._conn.execute(
            "INSERT OR REPLACE INTO llm_cache(cache_key,verdict_json,created_at) VALUES(?,?,?)",
            (cache_key, json.dumps(verdict, ensure_ascii=False, allow_nan=False), _now_iso()),
        )
        self._conn.commit()

    # ---- 快讯源时间戳水位线 (信息源扩容 SPEC §8.2) ----
    def watermark_ts_get(self, source: str) -> str:
        row = self._conn.execute(
            "SELECT last_published_at FROM watermark_ts WHERE source=?", (source,)
        ).fetchone()
        return str(row["last_published_at"]) if row else ""

    def watermark_ts_set(self, source: str, last_published_at: str) -> None:
        self._conn.execute(
            "INSERT OR REPLACE INTO watermark_ts(source,last_published_at,updated_at) "
            "VALUES(?,?,?)",
            (source, last_published_at, _now_iso()),
        )
        self._conn.commit()

    # ---- 实体别名词典 (SPEC §9.2) ----
    def entity_alias_upsert(self, alias: str, code: str, kind: str, source: str) -> None:
        self._conn.execute(
            "INSERT OR REPLACE INTO entity_alias(alias,code,kind,source,status,added_at) "
            "VALUES(?,?,?,?,'active',?)",
            (alias.strip(), code, kind, source, _now_iso()),
        )
        self._conn.commit()

    def entity_alias_batch(self, rows: list[tuple[str, str, str, str]]) -> int:
        """批量灌入 (基线/反哺), (alias,code,kind,source); 返回写入数."""
        with self._immediate_tx():
            if not rows:
                return 0
            cur = self._conn.executemany(
                "INSERT OR IGNORE INTO entity_alias(alias,code,kind,source,status,added_at) "
                "VALUES(?,?,?,?,'active',?)",
                [(a.strip(), c, k, s, _now_iso()) for a, c, k, s in rows],
            )
            return cur.rowcount

    def entity_alias_lookup(self, alias: str) -> list[dict[str, Any]]:
        """别名 → 候选 code 列表 (含 status; 调用方按歧义规则取舍)."""
        rows = self._conn.execute(
            "SELECT code,kind,status FROM entity_alias WHERE alias=? AND status!='retired'",
            (alias.strip(),),
        ).fetchall()
        return [dict(r) for r in rows]

    def entity_alias_all(self) -> list[dict[str, Any]]:
        """全表读取 (词典内存索引加载用)."""
        return [
            dict(r)
            for r in self._conn.execute(
                "SELECT alias,code,kind,status FROM entity_alias WHERE status!='retired'"
            ).fetchall()
        ]

    def entity_alias_count(self) -> int:
        return int(self._conn.execute("SELECT COUNT(*) FROM entity_alias").fetchone()[0])

    # ---- 概念成分 (SPEC §9.3, PIT 周快照) ----
    def concept_members_replace(
        self, biz_date: str, provider: str, rows: list[dict[str, Any]]
    ) -> int:
        """REPLACE 快照 (幂等): 同 (biz_date,provider) 先删后灌, 返回行数.

        事务防护 (2026-09-08 审计 P2-3): 删灌同事务, 写库中途异常 rollback
        保留旧快照 (fail-closed 不只覆盖采集层闸, 也覆盖写库过程).
        """
        try:
            self._conn.execute(
                "DELETE FROM concept_members WHERE biz_date=? AND provider=?", (biz_date, provider)
            )
            cur = self._conn.executemany(
                "INSERT INTO concept_members(biz_date,provider,concept_code,concept_name,"
                "code,relevance,is_leader,ingested_at) VALUES(?,?,?,?,?,?,?,?)",
                [
                    (
                        biz_date,
                        provider,
                        r["concept_code"],
                        r["concept_name"],
                        r["code"],
                        r.get("relevance") or "peripheral",
                        int(r.get("is_leader") or 0),
                        _now_iso(),
                    )
                    for r in rows
                ],
            )
            self._conn.commit()
        except Exception:
            self._conn.rollback()
            raise
        return cur.rowcount

    def concept_members_rows(
        self, biz_date: str, *, provider: str | None = None
    ) -> list[dict[str, Any]]:
        """读某业务日概念成分快照; ``provider`` 为空 = 该日全 provider 并集.

        2026-11-23 (#11085) 增可选 provider: 题材成员派生只消费 ``xtdata_sector``
        当日快照, 不得把同日其他来源 (历史 ths_detail) 混入派生计划; 既有调用方
        不传该参数, 语义逐字不变。
        """
        if provider:
            rows = self._conn.execute(
                "SELECT * FROM concept_members WHERE biz_date=? AND provider=? "
                "ORDER BY concept_name, code",
                (biz_date, provider),
            ).fetchall()
        else:
            rows = self._conn.execute(
                "SELECT * FROM concept_members WHERE biz_date=? ORDER BY concept_name, code",
                (biz_date,),
            ).fetchall()
        return [dict(r) for r in rows]

    def concept_members_latest_date(self) -> str:
        # 全 provider 取最新快照 (2026-09-15 修 provider='em' 错配): 旧过滤只认 EM 周同步,
        # 而 EM 从未成功落库 → 守卫恒放行且消费侧恒空 (09-08 一次性补员快照不可见)。
        # 快照行自带 provider 维度, 「最新」= 该日各 provider 并集, 不再按来源筛选。
        row = self._conn.execute("SELECT MAX(biz_date) m FROM concept_members").fetchone()
        return str(row["m"]) if row and row["m"] else ""

    def concept_members_snapshot_exists(self, biz_date: str, provider: str) -> bool:
        """同 (biz_date, provider) 快照是否已存在 —— sector_sync 的当日幂等闸
        (16:05 重试批同批二次触达时跳过, 不重拉全量板块; 与 latest_date 的
        全 provider 语义不同, 这里必须按 provider 过滤, 防他源同日快照误跳过本源)."""
        row = self._conn.execute(
            "SELECT 1 FROM concept_members WHERE biz_date=? AND provider=? LIMIT 1",
            (biz_date, provider),
        ).fetchone()
        return row is not None

    # ---- 归因产物 (SPEC §9.7) ----
    def doc_attribution_upsert(
        self,
        doc_id: str,
        attr_kind: str,
        *,
        theme_id: str = "",
        code: str = "",
        direction: str = "利好",
        confidence: float = 0.0,
        evidence: dict[str, Any] | None = None,
        model: str = "",
    ) -> None:
        self._conn.execute(
            "INSERT OR REPLACE INTO doc_attribution(doc_id,attr_kind,theme_id,code,"
            "direction,confidence,evidence,model,created_at) VALUES(?,?,?,?,?,?,?,?,?)",
            (
                doc_id,
                attr_kind,
                theme_id,
                code,
                direction,
                float(confidence),
                json.dumps(evidence or {}, ensure_ascii=False, allow_nan=False),
                model,
                _now_iso(),
            ),
        )
        self._conn.commit()

    def doc_attribution_for(self, doc_id: str) -> list[dict[str, Any]]:
        return [
            dict(r)
            for r in self._conn.execute(
                "SELECT * FROM doc_attribution WHERE doc_id=? ORDER BY confidence DESC",
                (doc_id,),
            ).fetchall()
        ]

    def doc_attribution_codes(self, doc_id: str) -> list[str]:
        rows = self._conn.execute(
            "SELECT DISTINCT code FROM doc_attribution WHERE doc_id=? AND code!=''",
            (doc_id,),
        ).fetchall()
        return [str(r["code"]) for r in rows]

    def doc_attribution_count_since(self, since_ts: str) -> int:
        return int(
            self._conn.execute(
                "SELECT COUNT(*) FROM doc_attribution WHERE created_at>=?", (since_ts,)
            ).fetchone()[0]
        )

    def novelty_anchor(self, cluster_id: str) -> str:
        """同簇最早 published_at (新颖度判定锚点); 无簇/无值返回 ''."""
        row = self._conn.execute(
            "SELECT MIN(published_at) m FROM documents WHERE cluster_id=? AND published_at!=''",
            (cluster_id,),
        ).fetchone()
        return str(row["m"]) if row and row["m"] else ""

    def attribution_cluster_sids(
        self, cluster_id: str, theme_id: str, code: str, since_ts: str
    ) -> set[str]:
        """归因交叉印证 (事件级, SPEC §9.9 / TH2-D-05 裁决): 窗口内**同语义簇**
        且同 (theme,code) 归因涉及的不同 source_id."""
        rows = self._conn.execute(
            "SELECT DISTINCT d.source_id FROM doc_attribution a "
            "LEFT JOIN documents d ON d.doc_id=a.doc_id "
            "WHERE a.theme_id=? AND a.code=? AND a.created_at>=? AND d.cluster_id=?",
            (theme_id, code, since_ts, cluster_id),
        ).fetchall()
        return {str(r["source_id"]) for r in rows if r["source_id"]}

    def theme_intensity_value(self, theme_id: str) -> float | None:
        row = self.theme_detail(theme_id)
        if not row or row["intensity"] is None:
            return None
        try:
            return float(row["intensity"])
        except (TypeError, ValueError):
            return None

    def theme_intensity_measured(self, theme_id: str) -> bool:
        """themes.intensity 是否已实测（intensity_date 非空）—— TH2-D-03 缺失
        口径判据：observed 题材 intensity=0.0 且 intensity_date='' 视同缺失."""
        row = self.theme_detail(theme_id)
        return bool(row and str(row["intensity_date"] or "").strip())

    def query_rows(self, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
        """只读查询授权入口 (归因/对账/标定分析模块用): 返回字典行列表.

        多表 join 分析查询不逐一建专用方法; 写操作仍走命名方法.
        """
        return [dict(r) for r in self._conn.execute(sql, params).fetchall()]

    def update_document_symbols(self, doc_id: str, codes: list[str]) -> None:
        """归因 L1 直提后回写 documents.symbols (SPEC §9.7 契约)."""
        self._conn.execute(
            "UPDATE documents SET symbols=? WHERE doc_id=?",
            (json.dumps(codes or [], ensure_ascii=False, allow_nan=False), doc_id),
        )
        self._conn.commit()

    # ---- 事件研究衰减库 (SPEC §9.5) ----
    def event_impact_upsert(self, row: dict[str, Any]) -> None:
        self._conn.execute(
            "INSERT OR REPLACE INTO event_impact_stats(theme_id,event_kind,n,"
            "avg_abnormal,hit_rate,half_life_d,biz_date) VALUES(?,?,?,?,?,?,?)",
            (
                row["theme_id"],
                row["event_kind"],
                int(row["n"]),
                row.get("avg_abnormal"),
                row.get("hit_rate"),
                row.get("half_life_d"),
                row["biz_date"],
            ),
        )
        self._conn.commit()

    def event_impact_get(self, theme_id: str, event_kind: str) -> dict[str, Any] | None:
        row = self._conn.execute(
            "SELECT * FROM event_impact_stats WHERE theme_id=? AND event_kind=?",
            (theme_id, event_kind),
        ).fetchone()
        return dict(row) if row else None

    # ---- 产业链图谱 (SPEC §9.11) ----
    def entity_rel_upsert(
        self, src_code: str, rel: str, dst_code: str, *, source: str, conf: float, biz_date: str
    ) -> None:
        with self._immediate_tx():
            self._conn.execute(
                "INSERT OR REPLACE INTO entity_rel(src_code,rel,dst_code,source,conf,biz_date) "
                "VALUES(?,?,?,?,?,?)",
                (src_code, rel, dst_code, source, float(conf), biz_date),
            )

    def entity_rel_neighbors(self, code: str) -> list[dict[str, Any]]:
        return [
            dict(r)
            for r in self._conn.execute(
                "SELECT * FROM entity_rel WHERE src_code=? OR dst_code=? ORDER BY conf DESC",
                (code, code),
            ).fetchall()
        ]

    def entity_rel_count(self) -> int:
        return int(self._conn.execute("SELECT COUNT(*) FROM entity_rel").fetchone()[0])

    # ---- 归因复核队列 (SPEC §9.12) ----
    def attribution_review_add(
        self, doc_id: str, review_kind: str, detail: str = "", code: str = ""
    ) -> int:
        """复核队列入队 (pending 同键去重: 哨兵补跑/批重跑不重复灌队列,
        2026-09-08 审计 P3-1). 返回行 id (重复时为 0)."""
        d = detail[:500]
        cur = self._conn.execute(
            "INSERT INTO attribution_review(doc_id,code,review_kind,detail,created_at) "
            "SELECT ?,?,?,?,? WHERE NOT EXISTS ("
            "SELECT 1 FROM attribution_review WHERE doc_id=? AND code=? "
            "AND review_kind=? AND detail=? AND status='pending')",
            (doc_id, code, review_kind, d, _now_iso(), doc_id, code, review_kind, d),
        )
        self._conn.commit()
        if cur.rowcount == 0:
            return 0  # 重复 pending 未入队 (lastrowid 残留旧值, 须以 rowcount 判)
        return int(cur.lastrowid or 0)

    def attribution_review_pending(self) -> list[dict[str, Any]]:
        return [
            dict(r)
            for r in self._conn.execute(
                "SELECT * FROM attribution_review WHERE status='pending' ORDER BY id"
            ).fetchall()
        ]

    def attribution_review_resolve(self, review_id: int, status: str) -> None:
        self._conn.execute(
            "UPDATE attribution_review SET status=?, resolved_at=? WHERE id=?",
            (status, _now_iso(), review_id),
        )
        self._conn.commit()


__all__ = [
    "IntelStore",
    "PoolEntry",
    "content_identity",
    "effective_source_id",
    "insert_document_tracked",
    "lhb_reason_window",
    "lt_hypothesis_version",
    "member_weight",
    "scan_member_code_forms",
    "scan_member_bulk_rewrite",
]
