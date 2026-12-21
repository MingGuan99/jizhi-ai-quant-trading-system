"""题材强度血缘表：记录每个业务日截面的来源与 PIT 近似标记 (WO-33 / H13).

2026-11-20 审计 H13: 历史重建的 intensity 步骤用生产配置写生产 theme_intensity,
行上没有回补/重建标记 —— 现场 50 个截面里 29 个是事后补算, 与常规截面在行内
完全同构, 只能靠 snapshot_at 与 date 的时差启发式猜测。本模块把来源落成**独立表**
(不塞 meta, 避免同一对象在每日 100 行里重复), 不改 theme_intensity 行内容 ⇒
不触发 theme_input_contract 的 rows_sha256 契约漂移。

表语义 (对齐 universe_snapshot_metadata.metadata_json.backfill 同名键):
- run_kind: scheduled (当日盘后批正常落库) / backfill (补算历史日) / rebuild (重算/多快照日)
  / manual_contract (当日无派发身份、题材输入契约复验通过) / manual_source (契约复验
  通过且含人工补跑发布, 保留降级来源) / manual_no_contract (当日裸跑、无契约)。
  人工来源的晋级还需当批验证证据, 见 run_kind_eligible。
- pack_id: 回补批次或运行 id, 无则空串
- target_cutoff: 历史重建的目标日截断 (对齐 #10934), 正常批为空串
- execution_blocked / promotion_eligible: 该截面是否禁止执行与晋级
- pit_approximations: JSON 数组; 事后补算按**当前**题材名册近似, 非当时 PIT 名册
- written_at: 血缘行写入时刻 (北京时区 ISO 串); writer: 写入者标识

历史存量回填判据见 classify_legacy: 业务日次日 06:00(+08) 前落库视为 scheduled,
之后按同日快照数区分 backfill (单快照) / rebuild (多快照)。该判据是**启发式**,
只用于 2026-11-20 之前没有显式血缘的存量截面。
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date, datetime, time, timedelta
import json
import sqlite3
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ

#: 事后补算截面按当前题材名册近似 (非当时 PIT 名册) 的标记值, 对齐 universe 同名键。
PIT_APPROX_ROSTER = "theme_name_roster_current_approximation"

LINEAGE_DDL = """
CREATE TABLE IF NOT EXISTS theme_intensity_lineage (
  date               TEXT PRIMARY KEY,
  run_kind           TEXT NOT NULL,
  pack_id            TEXT NOT NULL DEFAULT '',
  target_cutoff      TEXT NOT NULL DEFAULT '',
  execution_blocked  INTEGER NOT NULL DEFAULT 0,
  promotion_eligible INTEGER NOT NULL DEFAULT 1,
  pit_approximations TEXT NOT NULL DEFAULT '[]',
  written_at         TEXT NOT NULL,
  writer             TEXT NOT NULL DEFAULT ''
)
"""

PUBLICATION_MEMBER_DDL = """
CREATE TABLE IF NOT EXISTS theme_intensity_publication_member (
  date TEXT NOT NULL,
  theme_id TEXT NOT NULL,
  publication_id TEXT NOT NULL,
  PRIMARY KEY (date, theme_id)
)
"""

PUBLICATION_DDL = """
CREATE TABLE IF NOT EXISTS theme_intensity_publication (
  date TEXT PRIMARY KEY,
  publication_id TEXT NOT NULL
)
"""

_COLUMNS = (
    "date",
    "run_kind",
    "pack_id",
    "target_cutoff",
    "execution_blocked",
    "promotion_eligible",
    "pit_approximations",
    "written_at",
    "writer",
)


def ensure_lineage_schema(conn: sqlite3.Connection) -> None:
    """幂等建表 (IF NOT EXISTS); 由 IntelStore.__init__ 在 ensure_schema 之后调用."""
    conn.execute(LINEAGE_DDL)
    conn.execute(PUBLICATION_DDL)
    conn.execute(PUBLICATION_MEMBER_DDL)


def _day_iso(day: str | date) -> str:
    return day.isoformat() if isinstance(day, date) else str(day)


def upsert(
    conn: sqlite3.Connection,
    day: str | date,
    *,
    run_kind: str,
    pack_id: str = "",
    target_cutoff: str = "",
    execution_blocked: bool = False,
    promotion_eligible: bool = True,
    pit_approximations: Iterable[str] = (),
    written_at: str,
    writer: str,
    overwrite: bool = True,
    publication_id: str | None = None,
    publication_members: Iterable[str] = (),
) -> bool:
    """写入一日血缘。返回是否真的落库。

    overwrite=False 时已有行跳过并返回 False (幂等回填的默认姿态);
    overwrite=True 才覆盖 (显式 --force / 运行期重算更新来源)。
    """
    values = (
        _day_iso(day),
        str(run_kind),
        str(pack_id),
        str(target_cutoff),
        int(bool(execution_blocked)),
        int(bool(promotion_eligible)),
        json.dumps(list(pit_approximations), ensure_ascii=False, allow_nan=False),
        str(written_at),
        str(writer),
    )
    if overwrite:
        conn.execute(
            "INSERT INTO theme_intensity_lineage ("
            "date, run_kind, pack_id, target_cutoff, execution_blocked, "
            "promotion_eligible, pit_approximations, written_at, writer"
            ") VALUES (?,?,?,?,?,?,?,?,?) "
            "ON CONFLICT(date) DO UPDATE SET "
            "run_kind=excluded.run_kind, pack_id=excluded.pack_id, "
            "target_cutoff=excluded.target_cutoff, "
            "execution_blocked=excluded.execution_blocked, "
            "promotion_eligible=excluded.promotion_eligible, "
            "pit_approximations=excluded.pit_approximations, "
            "written_at=excluded.written_at, writer=excluded.writer",
            values,
        )
        if publication_id is None:
            # 已绑定日期的人工血缘覆盖不能继承旧批次资格。
            conn.execute(
                "UPDATE theme_intensity_publication SET publication_id='' WHERE date=?",
                (_day_iso(day),),
            )
        else:
            conn.execute(
                "INSERT INTO theme_intensity_publication(date, publication_id) VALUES(?,?) "
                "ON CONFLICT(date) DO UPDATE SET publication_id=excluded.publication_id",
                (_day_iso(day), publication_id),
            )
            conn.execute(
                "DELETE FROM theme_intensity_publication_member WHERE date=?", (_day_iso(day),)
            )
            conn.executemany(
                "INSERT INTO theme_intensity_publication_member(date, theme_id, publication_id) "
                "VALUES(?,?,?)",
                [
                    (_day_iso(day), theme_id, publication_id)
                    for theme_id in set(publication_members)
                ],
            )
        return True
    cursor = conn.execute(
        "INSERT OR IGNORE INTO theme_intensity_lineage ("
        "date, run_kind, pack_id, target_cutoff, execution_blocked, "
        "promotion_eligible, pit_approximations, written_at, writer"
        ") VALUES (?,?,?,?,?,?,?,?,?)",
        values,
    )
    return cursor.rowcount > 0


def read(conn: sqlite3.Connection, day: str | date) -> dict[str, Any] | None:
    """读一日血缘; 缺行返回 None。pit_approximations 解成 list。"""
    row = conn.execute(
        "SELECT date, run_kind, pack_id, target_cutoff, execution_blocked, "
        "promotion_eligible, pit_approximations, written_at, writer "
        "FROM theme_intensity_lineage WHERE date=?",
        (_day_iso(day),),
    ).fetchone()
    if row is None:
        return None
    out: dict[str, Any] = dict(zip(_COLUMNS, row, strict=True))
    out["execution_blocked"] = bool(out["execution_blocked"])
    out["promotion_eligible"] = bool(out["promotion_eligible"])
    out["pit_approximations"] = json.loads(out["pit_approximations"] or "[]")
    return out


def classify_legacy(day: str, last_snapshot: str, distinct_snapshots: int) -> dict[str, Any]:
    """存量截面启发式分类 (纯函数, 不读写库)。

    截止 = 业务日次日 06:00(+08): last_snapshot <= 截止 → scheduled;
    否则单快照记 backfill、同日多快照记 rebuild, 两者都标执行阻断 + 不可晋级 +
    「按当前题材名册近似」。
    """
    day_date = date.fromisoformat(str(day))
    cutoff = datetime.combine(day_date + timedelta(days=1), time(6, 0), CN_TZ)
    last = datetime.fromisoformat(str(last_snapshot))
    last = last.replace(tzinfo=CN_TZ) if last.tzinfo is None else last.astimezone(CN_TZ)
    if last <= cutoff:
        return {
            "run_kind": "scheduled",
            "pack_id": "",
            "target_cutoff": "",
            "execution_blocked": 0,
            "promotion_eligible": 1,
            "pit_approximations": [],
        }
    return {
        "run_kind": "rebuild" if int(distinct_snapshots) > 1 else "backfill",
        "pack_id": "",
        "target_cutoff": day_date.isoformat(),
        "execution_blocked": 1,
        "promotion_eligible": 0,
        "pit_approximations": [PIT_APPROX_ROSTER],
    }


def rebuild_lineage(day: str | date, pack_id: str = "") -> dict[str, Any]:
    """历史日重建要显式传给 run_intensity_batch(lineage=...) 的载荷。

    target_cutoff=目标日 (对齐 #10934 的截断语义), 执行阻断 + 不可晋级 +
    名册近似标记; pack_id 取该次重建的 run id, 无则空串。
    """
    return {
        "run_kind": "rebuild",
        "pack_id": str(pack_id),
        "target_cutoff": _day_iso(day),
        "execution_blocked": True,
        "promotion_eligible": False,
        "pit_approximations": [PIT_APPROX_ROSTER],
    }


#: 人工通道 run_kind (2026-11-24 审计 SCH-03 / UP-05 / UP-06)。
RUN_KIND_MANUAL_CONTRACT = "manual_contract"
RUN_KIND_MANUAL_SOURCE = "manual_source"
RUN_KIND_MANUAL_NO_CONTRACT = "manual_no_contract"
#: 当日可晋级的来源身份须由批次自身推导。无派发身份的 manual_contract 沿用
#: validate_theme_input(expected_invocation_id=None) 复验冻结收据的边界。
_CONTRACT_RUN_KINDS = frozenset({"scheduled", RUN_KIND_MANUAL_CONTRACT, RUN_KIND_MANUAL_SOURCE})


def derive_run_kind(
    day: date,
    today: date,
    *,
    explicit: str | None,
    force_rebuild: bool,
    contract_checked: bool,
    invoked: bool,
    degraded: bool = False,
) -> str:
    """逐业务日推导血缘 run_kind; 当日截面不再把无契约/无派发身份的人工补跑记成 scheduled。

    优先级: 显式阻断 run_kind > force_rebuild → rebuild > 过去日 → backfill > 当日:
    契约未复验 → manual_no_contract; 来源含人工补跑发布 → manual_source (降级);
    契约齐全但无派发身份 → manual_contract; 契约齐全且有派发身份 → scheduled。
    """
    if explicit and explicit not in _CONTRACT_RUN_KINDS:
        return str(explicit)
    if force_rebuild:
        return "rebuild"
    if day < today:
        return "backfill"
    if not contract_checked:
        return RUN_KIND_MANUAL_NO_CONTRACT
    if degraded:
        return RUN_KIND_MANUAL_SOURCE
    return "scheduled" if invoked else RUN_KIND_MANUAL_CONTRACT


def run_kind_eligible(run_kind: str, *, manual_source_verified: bool = False) -> bool:
    """人工来源须有当批输入复验和有效强度截面才能晋级。"""
    if run_kind == RUN_KIND_MANUAL_SOURCE:
        return manual_source_verified
    return run_kind in _CONTRACT_RUN_KINDS


__all__ = [
    "LINEAGE_DDL",
    "PIT_APPROX_ROSTER",
    "RUN_KIND_MANUAL_CONTRACT",
    "RUN_KIND_MANUAL_NO_CONTRACT",
    "RUN_KIND_MANUAL_SOURCE",
    "classify_legacy",
    "derive_run_kind",
    "ensure_lineage_schema",
    "read",
    "rebuild_lineage",
    "run_kind_eligible",
    "upsert",
]
