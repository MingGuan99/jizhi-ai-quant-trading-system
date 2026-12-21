"""题材雷达 — 分钟级多源概念中枢 + 新题材即时入池（2026-12-09）.

设计定稿见 ``docs/题材雷达_实时新增题材_方案_20261209.md``。核心事实：

- 概念分类来源多样化：同花顺（汇总/列表/数据中心资金流）、东方财富（概念资金流/
  板块异动/成分）、QMT（GN/GC 单板成分）；
- 每源独立快照/节流/失败降级；统一 ``norm_name`` 合并去重后，凡库内没有的新名
  即落 ``observed`` + 别名，并即时用 QMT/东财取成分；
- 只新增 observed，不自动 active、不退役、不覆盖人工成员/终态题材；
- 可选 AI 搜索增强（``theme_radar_ai``）只产线索，默认关闭。

调度: 独立计划任务每 1 分钟 (``mynautilustrader_intel_theme_radar``), 7×24。
CLI::

    python -m my_trader_pkg.intel.theme_radar --once
    python -m my_trader_pkg.intel.theme_radar --dry-run --force-all
    python -m my_trader_pkg.intel.theme_radar --backfill-observed --limit 50
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Callable

from my_trader_pkg.common.tz_utils import now_cn, parse_iso_cn
from my_trader_pkg.intel.theme_radar_concepts import (
    SOURCE_ORDER,
    ConceptRow,
    MergedConcept,
    merge_sources,
    norm_name,
    to_float,
    to_int,
)
from my_trader_pkg.intel.store_support import (
    THEME_MEMBER_DERIVED_RELEVANCE,
    THEME_MEMBER_DERIVED_SEGMENT,
)

logger = logging.getLogger("intel.theme_radar")

_ACTOR = "theme_radar"
_ALIAS_SOURCE = "theme_radar"
#: 单轮最多新建题材数 (余量进 queue 下轮)。
_MAX_NEW_PER_ROUND = 8
#: 单题材单次最多落多少成员。
_MAX_MEMBERS_PER_THEME = 2000
_PENDING_RETRY_PER_ROUND = 3
_PENDING_MAX_ATTEMPTS = 30
_PENDING_TTL = timedelta(hours=24)

_SOURCE_ORDER = SOURCE_ORDER
#: 每源轮询间隔 (秒): 轻量源每轮, 重量源 5 分钟。
_SOURCE_INTERVAL = {
    "ths_summary": 60,
    "em_flow": 60,
    "ths_list": 300,
    "ths_flow": 300,
    "em_change": 300,
}
_SOURCE_LABEL = {
    "ths_summary": "同花顺概念汇总",
    "em_flow": "东财概念资金流",
    "ths_list": "同花顺概念列表",
    "ths_flow": "同花顺概念资金流",
    "em_change": "东财板块异动",
}

_STATE_QUEUE = "list_queue"
_STATE_PENDING = "pending_members"
_STATE_MERGE = "merge_candidates"


# ── 每源适配器（返回 ConceptRow 列表；异常由 run_radar 捕获降级） ──────────────


def _fetch_ths_summary() -> list[ConceptRow]:
    from my_trader_pkg.intel import ths_fetch

    rows = ths_fetch.fetch_concept_summary()
    out: list[ConceptRow] = []
    for row in rows:
        if len(row) < 2:
            continue
        name = str(row[0] or "").strip()
        if not name:
            continue
        out.append(
            ConceptRow(
                raw_name=name,
                driver_event=str(row[1] or "").strip(),
                leader=str(row[2] or "").strip() if len(row) > 2 else "",
                member_count=to_int(row[3]) if len(row) > 3 else 0,
            )
        )
    return out


def _fetch_ths_list() -> list[ConceptRow]:
    from my_trader_pkg.intel import ths_fetch

    return [
        ConceptRow(raw_name=str(name or "").strip(), meta={"code": str(code or "")})
        for code, name in ths_fetch.fetch_concept_list()
        if str(name or "").strip()
    ]


def _fetch_ths_flow() -> list[ConceptRow]:
    from my_trader_pkg.intel import ths_flow_fetch

    return [
        ConceptRow(
            raw_name=str(row[0] or "").strip(),
            meta={"chg": to_float(row[1]), "net": to_float(row[2])},
        )
        for row in ths_flow_fetch.fetch_concept_flow()
        if str(row[0] or "").strip()
    ]


def _fetch_em_flow() -> list[ConceptRow]:
    import akshare as ak

    df = ak.stock_fund_flow_concept()
    out: list[ConceptRow] = []
    for _, row in df.iterrows():
        name = str(row.get("行业") or "").strip()
        if not name:
            continue
        out.append(
            ConceptRow(
                raw_name=name,
                leader=str(row.get("领涨股") or "").strip(),
                member_count=to_int(row.get("公司家数")),
                meta={
                    "chg": to_float(row.get("行业-涨跌幅")),
                    "net": to_float(row.get("净额")),
                },
            )
        )
    return out


def _fetch_em_change() -> list[ConceptRow]:
    import akshare as ak

    df = ak.stock_board_change_em()
    name_col = next((col for col in ("板块名称", "名称", "行业", "板块") if col in df.columns), "")
    if not name_col:
        return []
    out: list[ConceptRow] = []
    for _, row in df.iterrows():
        name = str(row.get(name_col) or "").strip()
        if not name:
            continue
        out.append(
            ConceptRow(
                raw_name=name,
                leader=str(row.get("领涨股") or "").strip(),
                meta={"chg": to_float(row.get("涨跌幅"))},
            )
        )
    return out


_FETCHERS: dict[str, Callable[[], list[ConceptRow]]] = {
    "ths_summary": _fetch_ths_summary,
    "em_flow": _fetch_em_flow,
    "ths_list": _fetch_ths_list,
    "ths_flow": _fetch_ths_flow,
    "em_change": _fetch_em_change,
}


# ── 状态 / concept_obs ────────────────────────────────────────────────────────


def _ensure_schema(st: Any) -> None:
    from my_trader_pkg.intel import theme_radar_schema

    theme_radar_schema.ensure_schema(st._conn)


def _state_get(st: Any, key: str, default: Any) -> Any:
    """读雷达状态; 表由 ``_ensure_schema`` 先建, 读取失败上抛不折叠为空."""
    row = st._conn.execute("SELECT v FROM theme_radar_state WHERE k=?", (key,)).fetchone()
    if row is None:
        return default
    parsed = default
    try:
        parsed = json.loads(str(row[0]))
    except (TypeError, ValueError):
        parsed = default
    return parsed


def _state_set(st: Any, key: str, value: Any) -> None:
    st._conn.execute(
        "INSERT OR REPLACE INTO theme_radar_state(k,v) VALUES(?,?)",
        (key, json.dumps(value, ensure_ascii=False, allow_nan=False)),
    )


def _record_obs(st: Any, source: str, rows: list[ConceptRow], *, at: str) -> None:
    for row in rows:
        norm = norm_name(row.raw_name)
        if not norm:
            continue
        meta = json.dumps(
            {
                "driver_event": row.driver_event,
                "leader": row.leader,
                "member_count": row.member_count,
                **row.meta,
            },
            ensure_ascii=False,
            allow_nan=False,
        )
        st._conn.execute(
            "INSERT INTO concept_obs(source_id,norm_name,raw_name,meta,first_seen_at,last_seen_at) "
            "VALUES(?,?,?,?,?,?) ON CONFLICT(source_id,norm_name) DO UPDATE SET "
            "raw_name=excluded.raw_name, meta=excluded.meta, last_seen_at=excluded.last_seen_at",
            (source, norm, row.raw_name, meta, at, at),
        )


@dataclass(frozen=True)
class _ThemeIndex:
    """一次构建的题材/别名索引 (避免每候选重复全表扫描)."""

    by_norm: dict[str, str]
    norms: tuple[str, ...]

    def match(self, name: str) -> str | None:
        norm = norm_name(name)
        if not norm:
            return None
        exact = self.by_norm.get(norm)
        if exact:
            return exact
        if len(norm) < 2:
            return None
        for known in self.norms:
            if len(known) >= 2 and (norm in known or known in norm):
                return self.by_norm[known]
        return None


def _build_theme_index(st: Any) -> _ThemeIndex:
    by_norm: dict[str, str] = {}
    for alias in st.list_aliases():
        norm = norm_name(str(alias.get("alias") or ""))
        if norm:
            by_norm.setdefault(norm, str(alias.get("theme_id") or ""))
    for row in st._conn.execute("SELECT theme_id, name FROM themes").fetchall():
        theme_id = str(row[0] or "")
        for value in (theme_id, str(row[1] or "")):
            norm = norm_name(value)
            if norm:
                by_norm.setdefault(norm, theme_id)
    return _ThemeIndex(
        by_norm={k: v for k, v in by_norm.items() if v},
        norms=tuple(sorted((k for k, v in by_norm.items() if v), key=len, reverse=True)),
    )


# ── 成员 ──────────────────────────────────────────────────────────────────────


def _qmt_members(name: str) -> list[str]:
    try:
        from my_trader_pkg.common.xtdata_env import ensure_xtdata_ini

        ensure_xtdata_ini()
        from my_trader_pkg.intel.chain_map import norm_code
        from xtquant import xtdata

        xtdata.enable_hello = False
        for board in (f"GN{name}", f"GC{name}", name):
            try:
                raw = xtdata.get_stock_list_in_sector(board)
            except (OSError, RuntimeError, ValueError, TypeError, KeyError) as exc:
                logger.debug("QMT 单板 %s 失败, 试下一形态: %s", board, exc)
                continue
            codes: list[str] = []
            seen: set[str] = set()
            for item in raw or []:
                code = norm_code(str(item))
                if code and code not in seen:
                    seen.add(code)
                    codes.append(code)
                    if len(codes) >= _MAX_MEMBERS_PER_THEME:
                        break
            if codes:
                return codes
    except (OSError, RuntimeError, ValueError, TypeError, KeyError) as exc:
        logger.debug("QMT members failed %s: %s", name, exc)
    return []


_EM_MAP: dict[str, str] | None = None


def _em_members(name: str) -> list[str]:
    """东财成分 (第二成员源); 列表/成分接口不稳定时返回空, 不阻塞."""
    global _EM_MAP
    try:
        import akshare as ak

        from my_trader_pkg.intel.chain_map import norm_code

        if _EM_MAP is None:
            df = ak.stock_board_concept_name_em()
            _EM_MAP = {
                str(row.get("板块名称") or "").strip(): str(row.get("板块代码") or "").strip()
                for _, row in df.iterrows()
                if str(row.get("板块名称") or "").strip()
            }
        code = _EM_MAP.get(name)
        if not code:
            return []
        df = ak.stock_board_concept_cons_em(symbol=code)
        out: list[str] = []
        seen: set[str] = set()
        for _, row in df.iterrows():
            raw = row.get("代码") or row.get("股票代码") or ""
            stock = norm_code(str(raw))
            if stock and stock not in seen:
                seen.add(stock)
                out.append(stock)
                if len(out) >= _MAX_MEMBERS_PER_THEME:
                    break
        return out
    except (OSError, RuntimeError, ValueError, TypeError, KeyError, AttributeError) as exc:
        logger.debug("EM members failed %s: %s", name, exc)
    return out


def _members_for(name: str) -> tuple[list[str], str]:
    codes = _qmt_members(name)
    if codes:
        return codes, "xtdata_sector_radar"
    codes = _em_members(name)
    if codes:
        return codes, "em_concept_radar"
    return [], ""


def _existing_codes(st: Any, theme_id: str) -> set[str]:
    rows = st._conn.execute(
        "SELECT code FROM theme_members WHERE theme_id=? AND status='active'", (theme_id,)
    ).fetchall()
    return {str(row[0]) for row in rows}


def _add_members(
    st: Any,
    theme_id: str,
    board: str,
    codes: list[str],
    *,
    source: str,
    today: str,
) -> int:
    from my_trader_pkg.intel.chain_map import norm_code

    existing = _existing_codes(st, theme_id)
    added = 0
    for raw in codes:
        code = norm_code(str(raw)) or str(raw)
        if code in existing:
            continue
        st.upsert_member(
            theme_id,
            {
                "code": code,
                "name": "",
                "segment": THEME_MEMBER_DERIVED_SEGMENT,
                "relevance": THEME_MEMBER_DERIVED_RELEVANCE,
                "verified": 0,
                "evidence": [{"board": board, "source": source, "date": today}],
            },
        )
        existing.add(code)
        added += 1
    return added


def _ensure_alias(st: Any, name: str, theme_id: str) -> bool:
    if st.alias_theme(name) is not None:
        return False
    return bool(st.upsert_alias(name, theme_id, _ALIAS_SOURCE, exact=True))


# ── 候选落库 ──────────────────────────────────────────────────────────────────


def _create_or_update(
    st: Any,
    merged: MergedConcept,
    *,
    index: _ThemeIndex,
    today: str,
    fetch_members: bool,
    ai_enrich: Callable[[str], dict[str, Any] | None] | None,
) -> tuple[str, int, bool]:
    """返回 (verdict, members_added, pending). verdict: created/updated/existing/skipped_terminal."""
    from my_trader_pkg.intel.theme_screen import auto_theme_id

    raw_name = merged.raw_names[0]
    existing = index.match(raw_name)
    if existing is not None:
        row = st.theme_detail(existing)
        status = str((row or {}).get("status") or "")
        if status not in ("active", "observed", "candidate"):
            return "skipped_terminal", 0, False
        aliased = 1 if _ensure_alias(st, raw_name, existing) else 0
        members_added = 0
        pending = False
        if status != "active" and fetch_members:
            codes, source = _members_for(raw_name)
            if codes:
                members_added = _add_members(
                    st, existing, raw_name, codes, source=source, today=today
                )
            else:
                pending = True
        return (
            ("updated" if (aliased or members_added) else "existing"),
            members_added,
            pending,
        )

    theme_id = auto_theme_id(raw_name)
    row = st.theme_detail(theme_id)
    if row is not None:
        status = str(row.get("status") or "")
        if status not in ("observed", "candidate"):
            return "skipped_terminal", 0, False
        _ensure_alias(st, raw_name, theme_id)
        codes, source = _members_for(raw_name) if fetch_members else ([], "")
        members_added = (
            _add_members(st, theme_id, raw_name, codes, source=source, today=today) if codes else 0
        )
        return (
            ("updated" if members_added else "existing"),
            members_added,
            bool(fetch_members and not codes),
        )

    from my_trader_pkg.intel.obs_pool import add_theme

    ai = ai_enrich(raw_name) if ai_enrich is not None else None
    keywords = [raw_name]
    if isinstance(ai, dict):
        keywords = list(dict.fromkeys([raw_name, *ai.get("keywords", [])]))[:9]
    note = f"题材雷达 {','.join(merged.sources)}"
    if merged.driver_event:
        note += f": {merged.driver_event[:60]}"
    add_theme(
        st,
        theme_id,
        raw_name,
        keywords,
        [],
        note=note,
        source=_ACTOR,
    )
    _ensure_alias(st, raw_name, theme_id)

    members_added = 0
    used_sources: list[str] = []
    if fetch_members:
        codes, source = _members_for(raw_name)
        if codes:
            members_added += _add_members(st, theme_id, raw_name, codes, source=source, today=today)
            used_sources.append(source)
    if isinstance(ai, dict):
        ai_codes = [str(item.get("code") or "") for item in ai.get("members", [])]
        if ai_codes:
            members_added += _add_members(
                st, theme_id, raw_name, ai_codes, source="ai_search", today=today
            )
            used_sources.append("ai_search")
        if ai.get("description"):
            st._conn.execute(
                "UPDATE themes SET description=? WHERE theme_id=?",
                (str(ai["description"])[:200], theme_id),
            )
    st.log_theme_audit(
        theme_id,
        "radar_add",
        json.dumps(
            {
                "sources": list(merged.sources),
                "driver_event": merged.driver_event[:120],
                "members": members_added,
                "member_sources": used_sources,
                "ai": bool(ai),
            },
            ensure_ascii=False,
            allow_nan=False,
        ),
        _ACTOR,
    )
    return "created", members_added, bool(fetch_members and members_added == 0)


def _retry_pending(
    st: Any, pending: list[dict[str, Any]], *, today: str
) -> tuple[int, list[dict[str, Any]], int]:
    added = 0
    keep: list[dict[str, Any]] = []
    tried = 0
    now = now_cn()
    for item in pending:
        theme_id = str(item.get("theme_id") or "")
        name = str(item.get("name") or "")
        attempts = int(item.get("attempts") or 0) + 1
        first_seen = parse_iso_cn(str(item.get("first_seen") or ""))
        expired = first_seen is not None and (now - first_seen) > _PENDING_TTL
        if not theme_id or not name or expired or attempts > _PENDING_MAX_ATTEMPTS:
            continue
        row = st.theme_detail(theme_id)
        status = str((row or {}).get("status") or "")
        if status not in ("observed", "candidate"):
            continue
        if tried >= _PENDING_RETRY_PER_ROUND:
            keep.append({**item, "attempts": attempts - 1})
            continue
        tried += 1
        codes, source = _members_for(name)
        if codes:
            added += _add_members(st, theme_id, name, codes, source=source, today=today)
            st.log_theme_audit(
                theme_id,
                "radar_members",
                json.dumps(
                    {"members": len(codes), "source": source},
                    ensure_ascii=False,
                    allow_nan=False,
                ),
                _ACTOR,
            )
        else:
            keep.append({**item, "attempts": attempts})
    return added, keep, tried


# ── 主循环 ────────────────────────────────────────────────────────────────────


def _source_due(st: Any, source: str, now: datetime, force: bool) -> bool:
    if force:
        return True
    blocked = parse_iso_cn(str(_state_get(st, f"backoff_until:{source}", "") or ""))
    if blocked is not None and now < blocked:
        return False
    raw = _state_get(st, f"snap_at:{source}", "")
    last = parse_iso_cn(str(raw or ""))
    if last is None:
        return True
    return (now - last).total_seconds() >= _SOURCE_INTERVAL[source]


def run_radar(
    st: Any,
    *,
    now: datetime | None = None,
    apply: bool = True,
    force_all: bool = False,
    fetch_members: bool = True,
    ai_enrich: Callable[[str], dict[str, Any] | None] | None = None,
) -> dict[str, Any]:
    """一轮雷达。返回稳定字段面 (dry-run 时零写入)."""
    _ensure_schema(st)
    started = time.perf_counter()
    now = now or now_cn()
    today = now.date().isoformat()
    stats: dict[str, Any] = {
        "ok": True,
        "degraded": False,
        "sources": {},
        "merge": {"dedup": 0, "alias_bridged": 0},
        "candidates": 0,
        "created": 0,
        "updated": 0,
        "existing": 0,
        "skipped_terminal": 0,
        "members_added": 0,
        "members_pending": 0,
        "pending_retried": 0,
        "ai_calls": 0,
        "created_names": [],
        "elapsed_ms": 0.0,
    }
    fetched: dict[str, list[ConceptRow]] = {}
    deltas: set[str] = set()
    queue_raw = _state_get(st, _STATE_QUEUE, [])
    queue_items: list[dict[str, str]] = []
    if isinstance(queue_raw, list):
        for item in queue_raw:
            if isinstance(item, dict):
                name = str(item.get("name") or "").strip()
                norm = str(item.get("norm") or norm_name(name))
            else:
                name = str(item).strip()
                norm = norm_name(name)
            if name and norm:
                queue_items.append({"name": name, "norm": norm})
    index = _build_theme_index(st)
    known = set(index.norms)
    attempted = 0
    ok_sources = 0

    for source in _SOURCE_ORDER:
        if not _source_due(st, source, now, force_all):
            continue
        attempted += 1
        try:
            rows = _FETCHERS[source]()
        except (OSError, RuntimeError, ValueError, TypeError, KeyError, AttributeError) as exc:
            fails = int(_state_get(st, f"fail_count:{source}", 0)) + 1
            backoff_s = 0
            if fails >= 3:
                backoff_s = (300, 900, 1800)[min(fails - 3, 2)]
                if apply:
                    until = now + timedelta(seconds=backoff_s)
                    _state_set(st, f"backoff_until:{source}", until.isoformat())
            if apply:
                _state_set(st, f"fail_count:{source}", fails)
            stats["sources"][source] = {
                "ok": False,
                "rows": 0,
                "error": str(exc)[:200],
                "backoff_s": backoff_s,
            }
            stats["degraded"] = True
            logger.warning("theme_radar 源失败 %s: %s", source, exc)
            continue
        ok_sources += 1
        if apply:
            _state_set(st, f"fail_count:{source}", 0)
            _state_set(st, f"backoff_until:{source}", "")
        fetched[source] = rows
        norms = {norm_name(row.raw_name) for row in rows if norm_name(row.raw_name)}
        prev_raw = _state_get(st, f"snap:{source}", [])
        prev = {str(x) for x in prev_raw} if isinstance(prev_raw, list) else set()
        baselined = parse_iso_cn(str(_state_get(st, f"snap_at:{source}", "") or "")) is not None
        if baselined:
            delta = {norm for norm in norms if norm not in prev}
        elif source == "ths_summary":
            # 首轮只建基线, 但汇总的 driver_event 是明确创建信号, 直接候选。
            delta = {
                norm_name(row.raw_name)
                for row in rows
                if row.driver_event
                and norm_name(row.raw_name)
                and norm_name(row.raw_name) not in known
            }
        else:
            delta = set()
        deltas |= delta
        stats["sources"][source] = {"ok": True, "rows": len(rows), "error": ""}
        if apply:
            _record_obs(st, source, rows, at=now.isoformat())
            _state_set(st, f"snap:{source}", sorted(norms))
            _state_set(st, f"snap_at:{source}", now.isoformat())

    stats["ok"] = bool(ok_sources or attempted == 0)
    merged, dedup = merge_sources(fetched)
    by_norm = {item.norm_name: item for item in merged}
    candidates: dict[str, MergedConcept] = {
        norm: by_norm[norm]
        for norm in deltas
        if norm in by_norm and norm not in known and index.match(by_norm[norm].raw_names[0]) is None
    }
    for item in queue_items:
        norm = item["norm"]
        if norm in known or norm in candidates or index.match(item["name"]) is not None:
            continue
        candidates[norm] = MergedConcept(
            norm_name=norm,
            raw_names=(item["name"],),
            driver_event="",
            sources=("queue",),
            leader="",
            member_count=0,
            meta={},
        )

    def _priority(item: MergedConcept) -> int:
        hits = [_SOURCE_ORDER.index(s) for s in item.sources if s in _SOURCE_ORDER]
        return min(hits) if hits else len(_SOURCE_ORDER)

    candidate_norms = sorted(candidates, key=lambda n: _priority(candidates[n]))
    stats["candidates"] = len(candidate_norms)
    stats["merge"]["dedup"] = dedup
    stats["merge"]["alias_bridged"] = sum(
        1 for item in merged if st.alias_theme(item.raw_names[0]) is not None
    )

    if not apply:
        stats["dry_run"] = True
        stats["candidate_names"] = [candidates[n].raw_names[0] for n in candidate_norms]
        stats["elapsed_ms"] = round((time.perf_counter() - started) * 1000, 1)
        return stats

    pending_raw = _state_get(st, _STATE_PENDING, [])
    pending = (
        [x for x in pending_raw if isinstance(x, dict)] if isinstance(pending_raw, list) else []
    )
    pending_ids = {str(x.get("theme_id") or "") for x in pending}
    failed: list[str] = []
    ai_calls = 0

    def _ai_limited(name: str) -> dict[str, Any] | None:
        nonlocal ai_calls
        if ai_enrich is None or ai_calls >= 2:
            return None
        ai_calls += 1
        return ai_enrich(name)

    for norm in candidate_norms[:_MAX_NEW_PER_ROUND]:
        merged_item = candidates[norm]
        try:
            verdict, members_added, is_pending = _create_or_update(
                st,
                merged_item,
                index=index,
                today=today,
                fetch_members=fetch_members,
                ai_enrich=_ai_limited if ai_enrich is not None else None,
            )
        except (OSError, RuntimeError, ValueError, TypeError, KeyError, AttributeError) as exc:
            stats["degraded"] = True
            stats["error"] = f"{type(exc).__name__}: {exc}"[:200]
            failed.append(merged_item.raw_names[0])
            logger.warning("theme_radar 候选失败 %s: %s", merged_item.raw_names[0], exc)
            continue
        stats[verdict] = int(stats.get(verdict, 0)) + 1
        stats["members_added"] += members_added
        if verdict == "created":
            stats["created_names"].append(merged_item.raw_names[0])
        if is_pending:
            from my_trader_pkg.intel.theme_screen import auto_theme_id

            theme_id = auto_theme_id(merged_item.raw_names[0])
            if theme_id not in pending_ids:
                pending_ids.add(theme_id)
                pending.append(
                    {
                        "theme_id": theme_id,
                        "name": merged_item.raw_names[0],
                        "attempts": 0,
                        "first_seen": now.isoformat(),
                    }
                )
    added, pending, tried = _retry_pending(st, pending, today=today)
    stats["members_added"] += added
    stats["pending_retried"] = tried
    stats["members_pending"] = len(pending)
    stats["ai_calls"] = ai_calls
    rest = [
        {"name": candidates[norm].raw_names[0], "norm": norm}
        for norm in candidate_norms[_MAX_NEW_PER_ROUND:]
    ] + [{"name": name, "norm": norm_name(name)} for name in failed]
    _state_set(st, _STATE_QUEUE, rest)
    _state_set(st, _STATE_PENDING, pending)
    st._conn.commit()
    stats["elapsed_ms"] = round((time.perf_counter() - started) * 1000, 1)
    return stats


def backfill_observed_members(
    st: Any, *, limit: int = 50, fetch_members: bool = True
) -> dict[str, Any]:
    """一次性补历史 observed 空壳成员 (安装后/人工修复入口)."""
    _ensure_schema(st)
    stats = {"ok": True, "themes": 0, "themes_with_members": 0, "members_added": 0}
    if not fetch_members:
        return stats
    rows = st._conn.execute(
        "SELECT t.theme_id, t.name FROM themes t WHERE t.status IN ('observed','candidate') "
        "AND NOT EXISTS (SELECT 1 FROM theme_members m WHERE m.theme_id=t.theme_id AND m.status='active') "
        "ORDER BY t.created_at DESC LIMIT ?",
        (int(limit),),
    ).fetchall()
    today = now_cn().date().isoformat()
    for row in rows:
        theme_id, name = str(row[0]), str(row[1])
        codes, source = _members_for(name)
        if not codes:
            continue
        added = _add_members(st, theme_id, name, codes, source=source, today=today)
        if added:
            st.log_theme_audit(
                theme_id,
                "radar_members",
                json.dumps(
                    {"members": added, "source": source},
                    ensure_ascii=False,
                    allow_nan=False,
                ),
                _ACTOR,
            )
            stats["members_added"] += added
            stats["themes_with_members"] += 1
        stats["themes"] += 1
    st._conn.commit()
    return stats


def _read_radar_lock(path: Any) -> tuple[int, Any] | None:
    holder: tuple[int, Any] | None = None
    try:
        parts = path.read_text(encoding="utf-8").split()
        holder = (int(parts[0]), (parts[1] if len(parts) > 1 else None))
    except (OSError, ValueError, IndexError):
        holder = None
    return holder


def _claim_radar_lock(path: Any) -> bool:
    """进程级单飞锁: 上一轮未结束时本轮跳过 (防分钟任务重叠写状态)."""
    from my_trader_pkg.common import singleflight

    created = singleflight.proc_create_time(os.getpid())
    extra = f"{created}" if isinstance(created, (int, float)) else "unknown"

    def _write_payload(fd: int) -> None:
        os.write(fd, f"{os.getpid()} {extra}".encode())

    result = singleflight.acquire_single_flight(
        path,
        read_holder=_read_radar_lock,
        holder_alive=lambda pid, token: singleflight.psutil_holder_alive(pid, token),
        payload_writer=_write_payload,
        attempts=2,
    )
    return bool(result.acquired)


def _release_radar_lock(path: Any) -> None:
    from my_trader_pkg.common import singleflight

    singleflight.release_single_flight(path, read_holder=_read_radar_lock)


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="题材雷达 (分钟级多源新题材)")
    parser.add_argument("--once", action="store_true", default=True)
    parser.add_argument("--data-dir", default="")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--force-all", action="store_true", help="忽略每源节流")
    parser.add_argument("--no-members", action="store_true")
    parser.add_argument("--backfill-observed", action="store_true")
    parser.add_argument("--limit", type=int, default=50)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_LOG_FORMAT, ensure_basic_logging

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    from my_trader_pkg.intel.headless_stdio import ensure_headless_stdio

    ensure_headless_stdio()
    if args.data_dir:
        from my_trader_pkg.env_utils import scoped_env

        with scoped_env("MT_INTEL_DATA_DIR", args.data_dir):
            return _main_body(args)
    return _main_body(args)


def _main_body(args: argparse.Namespace) -> int:
    from my_trader_pkg.intel.config import IntelConfig
    from my_trader_pkg.intel.heartbeat import write_heartbeat
    from my_trader_pkg.intel.run_batch import _attach_batch_file_log, _prepare_network_env
    from my_trader_pkg.intel.store import IntelStore

    _prepare_network_env()
    _attach_batch_file_log("theme_radar")
    cfg = IntelConfig.from_env()
    cfg.ensure_dirs()
    lock_path = cfg.data_dir / ".theme_radar.lock"
    started_at = now_cn()
    if not _claim_radar_lock(lock_path):
        stats = {"ok": True, "skipped": "busy", "batch": "theme_radar", "mode": "skip"}
        write_heartbeat(
            "theme_radar",
            data_dir=cfg.data_dir,
            stats=stats,
            ok=True,
            degraded=False,
            started_at=started_at.isoformat(),
        )
        print(json.dumps(stats, ensure_ascii=False, allow_nan=False))
        return 0
    st = None
    try:
        st = IntelStore(cfg.db_path)
        ai_enrich = None
        try:
            from my_trader_pkg.intel import theme_radar_ai

            if theme_radar_ai.is_enabled() and not args.no_members:
                ai_enrich = theme_radar_ai.enrich_candidate
        except (ImportError, OSError, RuntimeError):
            ai_enrich = None
        if args.backfill_observed:
            stats = backfill_observed_members(
                st, limit=max(1, args.limit), fetch_members=not args.no_members
            )
        else:
            stats = run_radar(
                st,
                apply=not args.dry_run,
                force_all=args.force_all,
                fetch_members=not args.no_members,
                ai_enrich=ai_enrich,
            )
    finally:
        if st is not None:
            st.close()
        _release_radar_lock(lock_path)
    stats["batch"] = "theme_radar"
    stats["mode"] = (
        "backfill_observed" if args.backfill_observed else "dry_run" if args.dry_run else "apply"
    )
    write_heartbeat(
        "theme_radar",
        data_dir=cfg.data_dir,
        stats=stats,
        ok=bool(stats.get("ok")),
        degraded=bool(stats.get("degraded")),
        started_at=started_at.isoformat(),
    )
    print(json.dumps(stats, ensure_ascii=False, allow_nan=False))
    return 0 if stats.get("ok") else 1


if __name__ == "__main__":
    sys.exit(main())


__all__ = [
    "ConceptRow",
    "MergedConcept",
    "backfill_observed_members",
    "merge_sources",
    "norm_name",
    "run_radar",
]
