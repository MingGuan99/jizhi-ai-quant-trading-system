"""题材库数据资产落库助手 (SPEC 2026-08-24 G1).

- migrate_legacy_json: chain_map.v1.json (v2.7 及以前) → SQLite 一步迁移
  (无过渡期无兼容层: 迁移即权威切换, 幂等 —— themes 非空拒绝重跑);
- seed_themes_from_json: 仓内种子 configs/intel/chain_map.seed.json →
  themes/theme_members (干净 clone/发行包首跑自愈, 只补缺失).
"""

from __future__ import annotations

import json
import logging
import sqlite3
from datetime import date as dt_date, datetime, time
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.store import IntelStore, intensity_read_snapshot, read_only_rows

logger = logging.getLogger("intel.theme_db")


class ThemeIntensityBlockedError(RuntimeError):
    """题材强度截面被血缘判为不可用 (补算/重建) 时的研究/晋级硬拒绝.

    研究/回测/晋级不得静默降级为「无强度基线」; 诊断/展示须显式
    `allow_blocked=True` 才可读取该截面。
    """

    def __init__(self, day: str, reason: str) -> None:
        self.day = day
        self.reason = reason
        super().__init__(
            f"题材强度截面 {day} 不可用于研究/回测/晋级 "
            f"(promotion_eligible=false, {reason}): 该截面为事后补算/重建 "
            "(按当前题材名册近似, 存在前视污染风险); 多日聚合请排除该日, "
            "单日诊断/展示请显式 allow_blocked=True"
        )


def _last_valid_intensity_day(rows: list[sqlite3.Row]) -> str | None:
    """按 date 降序的行 → 首个合法交易日 (强度只代表交易日截面).

    与 get_theme_intensity 的历史脏日过滤同口径, 供「该日实际消费哪个截面」
    的血缘判定复用 (禁第二份实现)。
    """
    from my_trader_pkg.market.trading_session import is_trading_day

    for r in rows:
        try:
            snapshot_day = datetime.fromisoformat(str(r[0])).date()
        except (TypeError, ValueError):
            logger.warning("题材强度行日期非法，跳过: %r", r[0])
            continue
        if not is_trading_day(snapshot_day):
            continue
        return str(r[0])
    return None


def _load_json(path: Path) -> dict[str, Any]:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.warning("题材库 JSON 读取失败 %s: %s", path, e)
        return {}


def _node_evidence(node: dict[str, Any]) -> list[dict[str, Any]]:
    """note 自由文本 → evidence 数组 (G1 迁移口径, 证据链审计第一步)."""
    note = str(node.get("note") or "").strip()
    if not note:
        return []
    return [{"source": "chain_map.note", "url": "", "snippet": note[:200], "date": ""}]


def _insert_themes(
    st: IntelStore,
    themes: list[dict[str, Any]],
    *,
    source: str,
    category: str = "常驻",
    tier: str = "B",
) -> tuple[int, int]:
    theme_n = 0
    node_n = 0
    for t in themes:
        tid = str(t.get("theme_id") or "").strip()
        name = str(t.get("name") or "").strip()
        if not tid or not name:
            continue
        st.upsert_theme(
            tid,
            name,
            keywords=[str(k) for k in (t.get("keywords") or []) if str(k).strip()],
            category=category,
            tier=tier,
            status="active",
            status_reason=f"{source} 入库",
            description=str(t.get("description") or ""),
            source=source,
            name_en=str(t.get("name_en") or ""),
        )
        theme_n += 1
        for n in t.get("nodes") or []:
            if not isinstance(n, dict) or not str(n.get("code") or "").strip():
                continue
            st.upsert_member(
                tid,
                {
                    **n,
                    "evidence": n.get("evidence") or _node_evidence(n),
                },
            )
            node_n += 1
    return theme_n, node_n


def migrate_legacy_json(db_path: Path | str, json_path: Path | str) -> dict[str, Any]:
    """v2.7 JSON → SQLite 一步迁移 (幂等: themes 非空拒绝, 返回 skipped)."""
    p = Path(json_path)
    data = _load_json(p)
    if not isinstance(data.get("themes"), list):
        return {"themes": 0, "nodes": 0, "skipped": "源文件无 themes 列表"}
    st = IntelStore(db_path)
    try:
        if st.theme_count() > 0:
            return {"themes": 0, "nodes": 0, "skipped": "themes 表非空, 拒绝重跑 (已迁移)"}
        try:
            theme_n, node_n = _insert_themes(st, data["themes"], source="migrate_v27")
        except Exception:
            # 半失败重置 (B3 审计): _insert_themes 逐条 commit 非原子, 中途异常
            # 留下非空 themes 会让「非空拒绝重跑」的幂等闸永久卡死剩余题材 ——
            # 失败即清回空库 (可重跑), 异常如实上抛
            st._conn.execute("DELETE FROM theme_members")
            st._conn.execute("DELETE FROM themes")
            st._conn.commit()
            logger.warning("迁移半失败, 已重置为空库 (可重跑)", exc_info=True)
            raise
        # 全局版本对齐源版本 (v2.7 → theme_meta.kb_version)
        ver = str(data.get("version") or "v1").strip()
        st.set_kb_version(ver)
        st.log_theme_audit("__kb__", "migrate_v27", f"themes={theme_n} nodes={node_n}", "migrate")
        return {"themes": theme_n, "nodes": node_n, "version": ver}
    finally:
        st.close()


def seed_themes_from_json(st: IntelStore, seed_path: Path | str) -> int:
    """仓内种子 → themes/theme_members. 只补缺失 theme_id, 不覆盖已演进题材.

    返回新灌入题材数 (已存在的跳过). 主题和成员在同一事务中提交.
    """
    data = _load_json(Path(seed_path))
    if not isinstance(data.get("themes"), list):
        return 0
    with st.intensity_batch_transaction():
        missing = [
            t
            for t in data["themes"]
            if isinstance(t, dict) and st.theme_detail(str(t.get("theme_id") or "").strip()) is None
        ]
        theme_n, _ = _insert_themes(st, missing, source="seed")
    return theme_n


def get_theme_intensity(
    theme_id: str,
    date: str,
    db_path: Path | str,
    *,
    allow_blocked: bool = False,
    as_of: datetime | None = None,
) -> dict[str, Any] | None:
    """收盘后 date<=D 的最后交易日强度；值与资格取自同一只读快照。

    旧 date 入参保持收盘后合同，盘中接口 intensity_on_or_before 仍严格 <D。
    精确回放可传 aware as_of，同时核实际 snapshot_at 和血缘 written_at；
    缺血缘存量按既有 legacy 权限可读并注明未知，不构成严格就绪证明。
    allow_blocked 仅供审计/展示，不绕过精确可得时间。
    """
    from my_trader_pkg.intel.store import (
        LINEAGE_UNKNOWN,
        _intensity_member_verdict,
        _intensity_publications_by_day,
        _unpublished_intensity_members,
        _lineage_rows_by_day,
        _lineage_verdict,
        intensity_available_at,
        read_only_intensity_snapshot,
    )

    if as_of is not None and (as_of.tzinfo is None or as_of.utcoffset() is None):
        raise ValueError("as_of 必须是 aware datetime")
    query_day: dt_date | None = None
    try:
        query_day = dt_date.fromisoformat(str(date))
    except (TypeError, ValueError):
        logger.warning("题材强度查询日期非法: %r", date)
    # 非法查询参数没有可选截面；与 resolve_intensity_snapshot_day 的校验合同一致。
    if query_day is None:
        return None
    if as_of is not None:
        from my_trader_pkg.common.tz_utils import as_cn

        query_day = min(query_day, as_cn(as_of).date())
    with read_only_intensity_snapshot(db_path) as conn:
        rows = conn.execute(
            "SELECT date, theme_id, heat, fund_flow, trend, purity, composite, grade, "
            "meta, snapshot_at FROM theme_intensity WHERE theme_id = ? AND date <= ? "
            "ORDER BY date DESC",
            (theme_id, query_day.isoformat()),
        ).fetchall()
        lineage_rows = _lineage_rows_by_day(conn, (str(row["date"]) for row in rows))
        if as_of is not None:
            rows = [
                row
                for row in rows
                if intensity_available_at(row["snapshot_at"], as_of)
                and (
                    str(row["date"]) not in lineage_rows
                    or intensity_available_at(lineage_rows[str(row["date"])]["written_at"], as_of)
                )
            ]
        snapshot = _last_valid_intensity_day(rows)
        if snapshot is None:
            return None
        lineage_row = lineage_rows.get(snapshot)
        eligible, reason = (
            _lineage_verdict(lineage_row) if lineage_row is not None else (True, LINEAGE_UNKNOWN)
        )
        row = next(row for row in rows if str(row["date"]) == snapshot)
        publications = _intensity_publications_by_day(conn, (snapshot,))
        unpublished = _unpublished_intensity_members(conn, (snapshot,))
        eligible, reason = _intensity_member_verdict(
            row, (eligible, reason), publications, unpublished
        )
        if not eligible and not allow_blocked:
            logger.warning("题材强度截面 %s 血缘不可用 (%s): 拒绝研究/回测取数", snapshot, reason)
            return None
        return {
            "date": str(row[0]),
            "theme_id": str(row[1]),
            "heat": float(row[2] or 0.0),
            "fund_flow": float(row[3] or 0.0),
            "trend": float(row[4] or 0.0),
            "purity": float(row[5] or 0.0),
            "composite": float(row[6] or 0.0),
            "grade": str(row[7] or ""),
            "meta": str(row[8] or "{}"),
            "snapshot_at": str(row[9] or ""),
            "promotion_eligible": eligible,
            "lineage_reason": reason,
        }


def resolve_intensity_snapshot_day(date: str, db_path: Path | str) -> str | None:
    """≤ date 的最后一个有效交易日强度截面日 (不分题材, 与 get_theme_intensity 同口径).

    多日聚合消费方用它定位「该日实际消费的是哪个截面」, 再用
    ``IntelStore.intensity_day_eligible`` / ``read_intensity_day_eligibility``
    判血缘: 补算/重建截面必须整日排除, 不得混入聚合结果。
    """
    from my_trader_pkg.intel.store import read_only_rows

    query_day: dt_date | None = None
    try:
        query_day = datetime.fromisoformat(str(date)).date()
    except (TypeError, ValueError):
        logger.warning("题材强度截面日查询日期非法: %r", date)
    if query_day is None:
        return None
    rows = read_only_rows(
        db_path,
        "SELECT DISTINCT date FROM theme_intensity WHERE date <= ? ORDER BY date DESC",
        (query_day.isoformat(),),
    )
    return _last_valid_intensity_day(rows)


def _preserved_chain_map_snapshot(st: IntelStore, day: str) -> dict[str, Any] | None:
    row = st._conn.execute("SELECT payload FROM chain_map_snapshots WHERE d=?", (day,)).fetchone()
    if row is None:
        return None
    try:
        old = json.loads(row[0] or "{}")
    except (TypeError, ValueError):
        old = {}
    if not isinstance(old, dict):
        old = {}
    logger.warning("chain_map 快照 %s 已存在, 本次按原样保留", day)
    return {
        "day": day,
        "themes_n": len(old["themes"]) if isinstance(old.get("themes"), list) else 0,
        "members_themes_n": len(old["members"]) if isinstance(old.get("members"), dict) else 0,
        "skipped_existing": True,
    }


def snapshot_chain_map(st: IntelStore, day: str, *, allow_overwrite: bool = True) -> dict[str, Any]:
    """chain_map 完整切片落库（回测总装 SPEC §6 T4a 施工设计，2026-08-30）。

    PIT 重建策略定稿：``theme_audit.detail`` 为摘要粒度不可回放 → 即日起
    每日落完整切片（themes + theme_members 全量），历史缺口不重建（诚实
    口径：层 A 回测只能从重建日起积累）。幂等：同日重跑 REPLACE 覆盖。

    allow_overwrite=False（``--date`` 历史日补算，2026-09-06 24h 审计）：该日
    已有切片时**不覆盖** —— 补算快照读的是**当前** themes/theme_members 全量,
    若补算日至今题材成员已变更, REPLACE 会把「打历史日期戳的当前成员结构」
    盖掉该日真实 PIT 切片（层 A 回测前视污染）。已有切片一律保留，缺失的历史
    切片不补造。当天的两种成员形状来自同一个读快照，写前复用读取端整体验证。
    """

    from my_trader_pkg.common.tz_utils import now_cn

    target_day = dt_date.fromisoformat(day)
    if not allow_overwrite:
        previous = _preserved_chain_map_snapshot(st, day)
        if previous is not None:
            return previous
    if now_cn().date() != target_day:
        logger.warning("chain_map 快照 %s 非当前归属日，跳过采集", day)
        return {}
    with intensity_read_snapshot(st._conn):
        themes = st.theme_dicts()
    members = {
        theme["theme_id"]: theme.get("nodes")
        for theme in themes
        if isinstance(theme, dict) and isinstance(theme.get("theme_id"), str)
    }
    payload = {"version": "snapshot-v1", "day": day, "themes": themes, "members": members}
    if not _complete_chain_map_snapshot(payload):
        raise ValueError(f"chain_map 快照 {day} 不完整，保留原切片")
    # 取得写锁后再取生成时间，避免等锁跨日后仍写入旧日切片。
    with st._immediate_tx():
        created = now_cn()
        if created.date() != target_day:
            logger.warning("chain_map 快照 %s 已越过归属日，跳过写入", day)
            return {}
        created_at = created.isoformat(timespec="seconds")
        payload["created_at"] = created_at
        cursor = st._conn.execute(
            "INSERT INTO chain_map_snapshots(d, payload, created_at) VALUES(?,?,?) "
            "ON CONFLICT(d) DO UPDATE SET payload=excluded.payload, created_at=excluded.created_at "
            "WHERE ?",
            (
                day,
                json.dumps(payload, ensure_ascii=False, allow_nan=False),
                created_at,
                allow_overwrite,
            ),
        )
        inserted = cursor.rowcount != 0
    if not inserted:
        return _preserved_chain_map_snapshot(st, day) or {}
    return {"day": day, "themes_n": len(themes), "members_themes_n": len(members)}


def load_chain_map_snapshot(
    st: IntelStore | Path | str, as_of: dt_date, *, cutoff: datetime | None = None
) -> dict[str, Any] | None:
    """读取截至指定时刻的最新完整题材切片；传入库路径时只读打开。

    归属日与两处生成戳均不得晚于截止，防当前补算伪装历史切片。缺损快照
    不回退活表；可继续寻找更早完整版本。返回写入口原有 themes/nodes 形状，
    不另造链图归一逻辑；空 themes/members 是合法的空历史截面。

    写侧契约 (唯一写入口 snapshot_chain_map): 生成戳取落库时刻, 故只有「归属日
    当天落盘」的切片才是该日 PIT 版本; 事后补算的历史日切片注定不可见 —— 这是
    设计而非缺陷, 跳过时留 WARNING, 供下游降级 (如纯度维缺席) 诊断。
    """
    from my_trader_pkg.common.tz_utils import CN_TZ, as_cn, parse_iso_cn

    query_end = datetime.combine(as_of, time.max, tzinfo=CN_TZ)
    if cutoff is not None:
        query_end = min(query_end, as_cn(cutoff))
    sql = "SELECT d,payload,created_at FROM chain_map_snapshots WHERE d<=? ORDER BY d DESC"
    params = (query_end.date().isoformat(),)
    try:
        rows = (
            read_only_rows(st, sql, params)
            if isinstance(st, (Path, str))
            else st._conn.execute(sql, params).fetchall()
        )
    except sqlite3.Error as exc:
        logger.warning("题材历史快照读取失败 (%s): %s", as_of, exc)
        return None
    for row in rows:
        try:
            payload = json.loads(row["payload"])
            if not isinstance(payload, dict):
                continue
            raw_stamp = row["created_at"]
            raw_payload_stamp = payload.get("created_at")
            if any(
                not isinstance(value, str) or len(value) <= 10
                for value in (raw_stamp, raw_payload_stamp)
            ):
                continue
            stamp = parse_iso_cn(raw_stamp)
            payload_stamp = parse_iso_cn(raw_payload_stamp)
            snapshot_day = dt_date.fromisoformat(row["d"])
            day_end = datetime.combine(snapshot_day, time.max, tzinfo=CN_TZ)
            if any(value is not None and value > day_end for value in (stamp, payload_stamp)):
                # 生成戳晚于归属日末 = 事后补算打了历史日期戳, 不是当日 PIT 落盘:
                # 不可见是设计, 但必须留痕, 否则下游纯度维静默降级无从诊断。
                logger.warning(
                    "题材历史快照 %s 生成戳晚于归属日末 (created_at=%s/%s, cutoff=%s), "
                    "按「当前补算伪装历史切片」跳过",
                    row["d"],
                    row["created_at"],
                    payload.get("created_at"),
                    day_end.isoformat(),
                )
                continue
            if (
                stamp is None
                or payload_stamp is None
                or payload_stamp != stamp
                or stamp.date() != snapshot_day
                or stamp > query_end
                or payload.get("day") != row["d"]
                or payload.get("version") != "snapshot-v1"
                or not _complete_chain_map_snapshot(payload)
            ):
                continue
        except (TypeError, ValueError, AttributeError):
            logger.warning("题材历史快照损坏，跳过 %s", row["d"])
            continue
        return payload
    return None


def _complete_chain_map_snapshot(payload: dict[str, Any]) -> bool:
    """只校验完整切片形状，不改写成员或重新推断题材身份。"""
    themes = payload.get("themes")
    members = payload.get("members")
    if not isinstance(themes, list) or not isinstance(members, dict):
        return False
    for theme in themes:
        if not isinstance(theme, dict):
            return False
        tid = theme.get("theme_id")
        nodes = theme.get("nodes")
        if (
            not isinstance(tid, str)
            or not tid
            or not isinstance(theme.get("tier"), str)
            or not isinstance(nodes, list)
            or not isinstance(members.get(tid), list)
        ):
            return False
        if nodes != members[tid] or any(not isinstance(node, dict) for node in nodes):
            return False
    return True


__all__ = [
    "ThemeIntensityBlockedError",
    "migrate_legacy_json",
    "seed_themes_from_json",
    "get_theme_intensity",
    "resolve_intensity_snapshot_day",
    "snapshot_chain_map",
    "load_chain_map_snapshot",
]
