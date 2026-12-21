"""消息面证据映射权威模块 (SPEC 20260907 v1.3 §12).

三级证据 catalyst score（连续分替代二元「有/无情报」闸）:

- E1 直接映射 (1.0): documents.symbols 已标注 —— 由 call_auction_pool 的
  `_window_docs` 单一权威源承担, 本模块不重复实现;
- E2 文本重检 NER (0.2~0.9): 窗口内 documents 标题/正文出现公司名/代码/
  别名, 按证据形态分档 (§12.3 评分表), 方向利好;
- E3 主题联动 (0.5): 题材库成员 × 当日主题强度 heat ≥ 下限或环比上升。

catalyst_score = max(E1, E2, E3)（取最高档, evidence 明细全量留痕）;
低于阈值 → soft-rejected (low_catalyst), 不再 no_intel 全剔 (§12.4)。

同时承担 P5 L0 映射回填: backfill_symbols 对 documents 全库/窗口按
名称/代码反向扫描, 把 symbols 未标注的票补标; 增量接线 (§12.6.1) 由
词典单一权威 = entity_dict.EntityDict (entity_alias 表, #4895)
(单一权威, 禁第二套 NER)。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from typing import Any

from my_trader_pkg.market.trading_session import previous_trading_day

logger = logging.getLogger("intel.catalyst_mapper")

# ---- E2 分档 (§12.3 评分表): 原因信号与结果信号分离 ----
E2_ANN_TITLE = 0.9
E2_ANN_BODY = 0.7
E2_NEWS_CATALYST_TITLE = 0.6
E2_NEWS_BODY = 0.4
E2_BROADCAST = 0.2  # 盘面播报类 (涨停/连板/板块高开复述 = 结果非原因)

# 盘面播报词 (news 源标题命中 → 降档至 E2_BROADCAST, 防把结果信号当原因信号)
_BROADCAST_WORDS = ("涨停", "连板", "高开", "封板", "拉升", "板块", "竞价", "炸板", "跌停")

# E3 分值与每票证据上限
E3_SCORE = 0.5
_MAX_EVIDENCE_PER_CODE = 5

# ---- P5 L0 惰性名称索引 (增量接线用; 模块级缓存复用) ----
_NAME_INDEX_CACHE: dict[str, list[tuple[str, str]]] | None = None

_NER_SECTOR = "沪深A股"


def e2_score_many(
    db_path: Any,
    window: tuple[str, str],
    extract_fn: Any,
    *,
    before: str | None = None,
) -> dict[str, tuple[float, list[dict[str, Any]]]]:
    """E2 文本重检: 窗口内利好 documents 经实体词典 (entity_dict.EntityDict)
    提取提及, 按证据形态分档 (词典单一权威, 禁自建第二套匹配).

    返回 {code: (score, evidence[])}; 无命中不在字典中。
    extract_fn(title, content) -> [{"code", "alias", ...}] (EntityDict.extract 风格).
    ``before`` 给定时追加 PIT 时刻上界 ``published_at <= before`` (ISO 字典序,
    与 auction_rank._window_docs 同语义; 空 published_at 视为未知时刻保守保留)
    —— 回测/校准盘后重放时防 09:25 决策点之后发布的文档混入 (20261003
    审计 F-06); 实盘 09:25 运行时时钟天然截断, 缺省不传 (行为不变)。
    """
    from my_trader_pkg.intel.auction_rank import is_noise_doc
    from my_trader_pkg.intel.store import read_only_rows

    # 双常量串选一 (禁 f-string/拼接构造 SQL, bandit B608 防线)
    if before:
        sql = (
            "select source, title, content, publish_date, event_kind from documents "
            "where publish_date in (?, ?) and direction='利好' "
            "and (published_at = '' or published_at <= ?)"
        )
        params: tuple[Any, ...] = (window[0], window[1], before)
    else:
        sql = (
            "select source, title, content, publish_date, event_kind from documents "
            "where publish_date in (?, ?) and direction='利好'"
        )
        params = tuple(window)
    rows = read_only_rows(db_path, sql, params)
    if not rows:
        return {}

    out: dict[str, tuple[float, list[dict[str, Any]]]] = {}
    for row in rows:
        source = str(row["source"] or "")
        title = str(row["title"] or "")
        content = str(row["content"] or "")
        pdate = str(row["publish_date"] or "")
        is_news = source == "news"
        is_ann = source == "announcement"
        if not (is_news or is_ann):
            continue
        # 噪音与 E1 (auction_rank) 同口径过滤: 异常波动公告等「结果信号」
        # 不得经 E2 通道以最高档回流 (2026-09-08 审计: B2 病灶新通道复发)
        if is_noise_doc(str(row["event_kind"] or ""), title):
            continue

        title_hits = extract_fn(title, "")
        body_hits = extract_fn("", content)
        alias_by_code: dict[str, str] = {}
        for m in (*title_hits, *body_hits):
            alias_by_code.setdefault(str(m["code"]), str(m.get("alias") or ""))

        for code, alias in alias_by_code.items():
            in_title = any(str(m["code"]) == code for m in title_hits)
            if in_title and is_ann:
                score = E2_ANN_TITLE
            elif is_ann:
                score = E2_ANN_BODY
            elif in_title and is_news:
                score = (
                    E2_BROADCAST
                    if any(w in title for w in _BROADCAST_WORDS)
                    else E2_NEWS_CATALYST_TITLE
                )
            else:  # 仅正文命中的新闻
                score = E2_NEWS_BODY

            bucket = out.setdefault(code, (0.0, []))
            if score > bucket[0]:
                out[code] = (score, bucket[1])
            if len(bucket[1]) < _MAX_EVIDENCE_PER_CODE:
                bucket[1].append(
                    {
                        "source": source,
                        "title": title[:80],
                        "publish_date": pdate,
                        "alias": alias,
                        "hit": "title" if in_title else "body",
                        "score": score,
                    }
                )
    return out


def e3_score_many(
    db_path: Any,
    codes: set[str],
    day: _dt.date,
    heat_floor: float = 3.0,
    *,
    member_rows: list[tuple[str, str, str]] | None = None,
    exclude_day: str | None = None,
) -> dict[str, tuple[float, dict[str, Any]]]:
    """E3 主题联动: 题材库成员 × 当日主题强度 (heat ≥ floor 或环比上升).

    返回 {code: (0.5, {theme_id, theme_name, heat})}; 无命中不在字典中。
    member_rows 可注入历史成员切片（theme_id/code/name），空切片不回退当前成员。
    ``exclude_day`` 给定时排除该日 (即决策日) 的 heat 行, 只用 T-1 及以前
    —— theme_intensity 为盘后批 (约 15:50 落盘), 09:25 决策时点当日行尚
    不存在; 实盘当日跑该行本就缺席, 回测/校准传 ``exclude_day=day`` 对齐
    该口径 (20261003 审计 F-06, 前视防)。缺省不传 (行为不变)。
    """
    import sqlite3

    conn = sqlite3.connect(str(db_path))
    # 存储层横切审计 (§7.5 连接面补齐): intel.sqlite 直连点 (call_auction_pool /
    # st.factors 评分链), 原状只剩 connect 隐式 5s 扛锁。显式对齐 §7.5/#5640 口径 30s。
    conn.execute("PRAGMA busy_timeout=30000")
    try:
        members: dict[str, list[tuple[str, str]]] = {}
        source_members = member_rows
        if source_members is None:
            source_members = conn.execute(
                "select theme_id, code, name from theme_members"
            ).fetchall()
        for theme_id, code, name in source_members:
            members.setdefault(str(code).split(".")[0], []).append((str(theme_id), str(name or "")))

        prev = previous_trading_day(day).isoformat()
        # 双常量串选一 (禁 f-string/拼接构造 SQL, bandit B608 防线)
        if exclude_day is not None:
            intensity_rows = conn.execute(
                "select theme_id, date, heat from theme_intensity "
                "where date in (?, ?) and date != ?",
                (day.isoformat(), prev, exclude_day),
            ).fetchall()
        else:
            intensity_rows = conn.execute(
                "select theme_id, date, heat from theme_intensity where date in (?, ?)",
                (day.isoformat(), prev),
            ).fetchall()
        intensity: dict[str, tuple[float, float]] = {}  # theme_id -> (当日, 前日)
        for theme_id, date_s, heat in intensity_rows:
            cur, last = intensity.get(str(theme_id), (0.0, 0.0))
            intensity[str(theme_id)] = (
                float(heat) if date_s == day.isoformat() else cur,
                float(heat) if date_s == prev else last,
            )
    finally:
        conn.close()

    out: dict[str, tuple[float, dict[str, Any]]] = {}
    for code, theme_list in members.items():
        if code not in codes:
            continue
        for theme_id, theme_name in theme_list:
            cur, last = intensity.get(theme_id, (0.0, 0.0))
            if cur >= heat_floor or cur > last > 0:
                out[code] = (
                    E3_SCORE,
                    {"theme_id": theme_id, "theme_name": theme_name, "heat": cur},
                )
                break
    return out


def catalyst_combine(
    *,
    e1: float = 0.0,
    e2: float = 0.0,
    e3: float = 0.0,
    threshold: float = 0.4,
) -> dict[str, Any]:
    """三级证据合成 (§12.3/§12.4): score = max(E1, E2, E3) + 软阈值判定."""
    score = max(e1, e2, e3)
    channel = "E1" if score and score == e1 else ("E2" if score == e2 else "E3")
    return {
        "score": round(score, 2),
        "channel": channel if score else "none",
        "e1": round(e1, 2),
        "e2": round(e2, 2),
        "e3": round(e3, 2),
        "passed": score >= threshold,
    }


def backfill_symbols(
    db_path: Any,
    extract_fn: Any,
    *,
    window: tuple[str, str] | None = None,
    commit_batch: int = 200,
) -> dict[str, int]:
    """P5 L0 映射回填: documents 经实体词典 (EntityDict.extract) 提取提及,
    symbols 未标注 → 补标 (词典单一权威, 禁第二套匹配).

    返回 {scanned, updated_docs, codes_added}. 只读段先行, 更新分批 commit。
    """
    import sqlite3

    conn = sqlite3.connect(str(db_path))
    # 存储层横切审计 (§7.5 连接面补齐): 本函数写 documents (intel.sqlite 最重共享面),
    # 原状只剩 connect 隐式 5s 扛锁。显式对齐 §7.5/#5640 口径 30s。
    conn.execute("PRAGMA busy_timeout=30000")
    try:
        # 双常量串选一 (禁 f-string/拼接构造 SQL, bandit B608 防线)
        if window:
            sql = (
                "select doc_id, title, content, symbols from documents "
                "where publish_date in (?, ?) and direction='利好'"
            )
            params: tuple[Any, ...] = window
        else:
            sql = "select doc_id, title, content, symbols from documents where direction='利好'"
            params = ()
        rows = conn.execute(sql, params).fetchall()
        updated_docs = 0
        codes_added: set[str] = set()
        batch: list[tuple[str, str]] = []
        for doc_id, title, content, symbols_json in rows:
            found = {
                str(m["code"]).split(".")[0]
                for m in extract_fn(str(title or ""), str(content or ""))
            }
            if not found:
                continue
            try:
                existing = {str(c).split(".")[0] for c in json.loads(symbols_json or "[]")}
            except (TypeError, ValueError):
                existing = set()
            add = sorted(found - existing)
            if not add:
                continue
            new_symbols = json.dumps(sorted(existing | found), ensure_ascii=False, allow_nan=False)
            batch.append((new_symbols, str(doc_id)))
            codes_added |= found
            if len(batch) >= commit_batch:
                conn.executemany("update documents set symbols=? where doc_id=?", batch)
                conn.commit()
                updated_docs += len(batch)
                batch = []
        if batch:
            conn.executemany("update documents set symbols=? where doc_id=?", batch)
            conn.commit()
            updated_docs += len(batch)
    finally:
        conn.close()
    return {
        "scanned": len(rows),
        "updated_docs": updated_docs,
        "codes_added": len(codes_added),
    }


def seed_entity_alias_baseline(xtdata: Any = None) -> dict[str, int]:
    """P5 词典基线灌入: 全市场全名+裸码 → entity_alias 表 (EntityDict 数据源).

    entity_alias 为空库时 EntityDict 零命中降级; 本函数一次性灌入全市场
    基线 (kind=fullname/code, source=xtdata_baseline), 使词典即刻可用。
    幂等: entity_alias_upsert INSERT OR REPLACE (同 alias 重复灌入无害)。
    返回 {codes, aliases}。
    """
    from my_trader_pkg.intel.store import IntelStore

    if xtdata is None:
        try:
            from xtquant import xtdata as _xt
        except ImportError:
            return {"codes": 0, "aliases": 0}
        xtdata = _xt
    try:
        codes = list(xtdata.get_stock_list_in_sector("沪深A股"))
    except Exception as e:  # 板块清单不可用 → 空灌入
        logger.warning("seed_entity_alias_baseline 板块清单不可用: %r", e)
        return {"codes": 0, "aliases": 0}

    from my_trader_pkg.intel.config import IntelConfig

    cfg = IntelConfig.from_env()
    st = IntelStore(cfg.db_path)
    n_alias = 0
    try:
        for full in codes:
            code = str(full).split(".")[0]
            name = ""
            try:
                info = xtdata.get_instrument_detail(full, False)
                if info:
                    name = str(info.get("InstrumentName") or "")
            except Exception as e:  # 单码失败跳过
                logger.debug("单码详情失败跳过 %s: %s", full, e)
            if name:
                st.entity_alias_upsert(name, code, "fullname", "xtdata_baseline")
                n_alias += 1
            st.entity_alias_upsert(code, code, "code", "xtdata_baseline")
            n_alias += 1
    finally:
        st.close()
    return {"codes": len(codes), "aliases": n_alias}
