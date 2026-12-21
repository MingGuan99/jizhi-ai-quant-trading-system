"""intel 存储支撑层 — logger/legacy 映射/成员自检/池条目/同一性推导 (P2-17 S5 平移).

store.py 拆分 P2-17 第三批 S5 (2026-10-25) 逐字平移: 模块级支撑函数与常量
(``logger``、``_LEGACY_*`` 回填映射、st 假设受控枚举、强度交易日判据、数值容错
转换、NER 补标、题材成员双形态/单秒批量重写只读自检、``member_weight``、
``PoolEntry``、源降级回溯窗口、``effective_source_id``、
``insert_document_tracked``). 本模块零依赖壳 (无回环); 唯一消费入口是
:mod:`my_trader_pkg.intel.store` 薄壳 (同名 re-import 保缝), 外部禁止直连本模块.

缝合同 (方案 store_split_plan_20261024.md S5):
- ``_now_iso``/``datetime``/``_prev_trading_day_from`` 时间缝与
  ``content_identity``/``_identity_merge_participates`` 同一性 patch 缝**留壳**
  (setattr patch 落壳命名空间, 实现侧调用点经壳可见, 语义与拆分前一致);
- 本模块自有函数互调保持裸名直调.
"""

from __future__ import annotations

import logging
import math
import sqlite3
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import TYPE_CHECKING, Any, Iterable, Mapping, cast

if TYPE_CHECKING:
    from my_trader_pkg.intel.store import IntelStore

logger = logging.getLogger("intel.store")

# 存量行 source_id 回填的 **URL scheme** → source_id 映射 (唯一消费方:
# ``backfill_document_meta``, 且**只作用于 source_id='' 的历史残留行**)。
#
# ⚠ 能力边界 (2026-10-06 普查 #9 实测复算, 防后来者误判覆盖面): 本表**只能**按
# scheme 区分, 而 gov_flash 四路合并里 THS 与 wscn 的 URL **同为 https**
# (``https://news.10jqka.com.cn/…`` / ``https://wallstreetcn.com/…``) —— 故本表
# **结构上无法**把这两路拆回 ths_flash / wscn。真正决定它们归属的是采集链的
# ``_src``/``site_id`` 显式标记 (fetchers_gov 两样都不设 ⇒ 四路全部兜底成
# gov_flash); 见 run_batch.py 与 live_scan.py 的兜底分支, 修复须在那两处。
#
# 下列 ``wscn`` 键**不是**「wscn 全库 0 行」的成因 (实测: 生产库 ``wscn://`` 行 0、
# ``source_id=''`` 行 0 ⇒ 本次改动对现存 45.4 万行归属变化 **0 行**)。它是**潜在**
# 缺口的封堵: ``fetch_wscn_flash`` 在上游 ``uri`` 缺失时**会**合成
# ``wscn://<hash>`` (fetchers_gov.py 该分支), 那种行一旦以空 source_id 落到回填,
# 修复前会经下方 legacy 标签兜底成 gov_flash (错), 修复后才归 wscn (对)。
_LEGACY_URL_SID = {
    "irm": "irm",
    "jgdy": "jgdy",
    "jgdy_detail": "jgdy_detail",
    "zt": "zt_pool",
    "lhb": "lhb",
    "release": "restricted_release",
    "file": "minutes",
    "overseas-us": "overseas_us",
    "cctv": "cctv",
    "jin10": "jin10",
    "sina": "sina",
    "ths": "ths_flash",
    "gov-flash": "gov_flash",
    "wscn": "wscn",
}


#: 旧 ``source`` 标签 → source_id 的**唯一权威**映射 (两个消费方; 判据面不同但取值必须同源):
#:   ① :func:`effective_source_id` —— **新写入**归属推导 (咽喉 ``insert_document`` 与判据
#:      :func:`content_identity` 共用同一次推导, 故两处不可能算出不同的 source_id);
#:   ② :meth:`IntelStore.backfill_document_meta` —— **存量** ``source_id=''`` 残留行回填。
#:
#: 2026-10-06 补 ``news`` 键 (普查 #9 归属裁决 + #4 阶段 3 收尾; 只增映射, 不动行为面):
#: 补前只有 ② 认 ``news``, ① 不认 ⇒ 「无显式 source_id 且 ``source='news'``」的记录落
#: ``source_id=''``, 而同一行在下次开库回填时被改写成 ``gov_flash`` —— 同一行的四元组键
#: 因此**随开库时点漂移** (写时 ``""``、回填后 ``gov_flash``), 且所有未映射来源共同塌进
#: ``""`` 这一个桶。两个方向都不可逆:
#:   · **错合并**: 两个不同来源的记录都落 ``""`` 且 url/title/content 逐字节相同 ⇒ 判成同一篇;
#:   · **漏合并** (同型): 已在库那行被回填改写成 gov_flash 后, 仍以 ``""`` 判据写同一篇 ⇒ 落重复行。
#: 取值**依据既有裁决, 非自造**: ``gov_flash`` 是 :mod:`my_trader_pkg.intel.sources_catalog`
#: 明文规定的**残余桶** (决策 1: URL 判据全不命中 = 真无法判别的聚合残留 ⇒ 落 gov_flash,
#: 不新增 ``unknown`` 源); 采集链两条分支本来就以 ``sid_from_url(url) or "gov_flash"`` 兜底
#: (``run_batch._process_news`` / ``live_scan._make_rec``); ② 的 legacy 标签兜底亦为
#: ``news → gov_flash`` (对照钉 ``test_backfill_legacy_news_label_still_falls_back_to_gov_flash``)。
#: 本键只把 ① 对齐到这两处既有裁决, 未新增任何来源语义、未改任何 URL 判据。
_LEGACY_SOURCE_LABEL_SID: dict[str, str] = {
    "announcement": "cninfo",
    "research": "research",
    "news": "gov_flash",
}

# 为什么不把 ``minutes_deepread`` 也收进上表 (留空 = 判不出, 而非残余桶):
#   · **url 域唯一** ⇒ 结构上不可能跨来源误合并: 该标签的唯一生产者 ``minutes_pipeline``
#     的 url 恒为 ``file://minutes_deepread/<日>/<码>``, 与其余来源的 http(s)/合成 scheme
#     空间不相交; 同四元组即同一条纪要 (content 是全量 payload JSON, 含 source_file)。
#   · **doc_id 亦确定**: ``minutes_deepread-<hash(source::url::source_file::title)>`` ⇒
#     重放同一份纪要永远落同 doc_id, ``INSERT OR IGNORE`` 兜底, 不依赖内容同一性判据。
#   · 残余 (如实): 存量回填按 **scheme** 把它归 ``_LEGACY_URL_SID['file'] == 'minutes'``
#     (既有裁决), 故该标签的写入期键 ``""`` 与回填后取值 ``"minutes"`` 不同 —— 仅意味着
#     内容同一性判据在这类行上不生效; 由上面的 doc_id 确定性兜住, 不产生重复行。
#     (回归钉: tests/test_intel_source_label_sid_mapping_20261006.py。)


# st 假设状态机受控枚举 (唯一权威: 写入口校验 / 状态台账 / Web API 层都读本常量,
# 禁在各处再抄一份字面量 —— 2026-09-13 ADR 决议 B 收口).
ST_HYPOTHESIS_STATUSES: tuple[str, ...] = ("active", "falsified", "realized", "expired")


def _valid_intensity_day(value: str) -> bool:
    """强度只代表交易日截面；历史脏日期与非法日期均不能作为实测值。

    日历判定用 fail-open 口径（``is_trading_day``）：日历不可用时**保留**行 ——
    原先用 strict 口径，日历故障/越界窗口对**全部**历史日期恒 False，
    ``intensity_series`` / ``intensity_on_or_before`` 会把整表过滤成空、
    消费侧强度整体读 0（2026-09-28 24h 审计修复）；宁可保留少数脏行，
    不可全量清零，与写入侧 theme_intensity 批的 fail-open 口径对称。
    """
    from my_trader_pkg.market.trading_session import is_trading_day

    try:
        parsed = date.fromisoformat(value)
    except (TypeError, ValueError):
        parsed = None
    if parsed is None:
        return False
    try:
        return bool(is_trading_day(parsed))
    except Exception:
        # 与写入侧一致：日历暂不可用时保留合法日期，避免读侧把整表
        # 误过滤成空或让批处理在落库后崩溃；调用方仍可通过批结果中的
        # calendar_unavailable 记录降级状态。
        logger.debug("交易日历不可用, 强度日期按 fail-open 保留", exc_info=True)
        return True


def _to_int(v: Any, default: int | None) -> int | None:
    """数值列容错转 int (NaN/None/列变更 → default, 与 fetchers NaN 防护同源)."""
    try:
        return int(float(v))
    except (TypeError, ValueError, OverflowError):
        return default


def _to_float(v: Any) -> float | None:
    """数值列容错转 float (NaN/None → None, 诚实缺测)."""
    parsed: float | None = None
    try:
        parsed = float(v)
    except (TypeError, ValueError):
        # 显式留痕后按缺测返回 None（handler 内不做 return，避免 fail-open 折叠）。
        logger.debug("数值列转 float 失败, 按缺测返回 None: %r", v, exc_info=True)
    if parsed is None or not math.isfinite(parsed):
        return None
    return parsed


# 龙虎榜上榜原因 → 统计窗口口径 (审计 MS-01, 2026-11-24): 交易所披露的
# 「连续 N 个交易日……累计」「严重异常期间……累计」「连续 10 个交易日内 4 次……」
# 是多日窗口的累计榜, 席位/机构净额为**窗口累计值**, 与单日榜不是同一笔成交的
# 两种呈现; 把累计值当单日值消费会系统性放大读数, 把两者放在一起判「冲突」又
# 会误伤同时上单日榜的码。生产样本见 lhb 文档 extra_json「上榜原因」。
LHB_WINDOW_SINGLE_DAY = "single_day"
LHB_WINDOW_MULTI_DAY = "multi_day"
LHB_WINDOW_UNKNOWN = "unknown"
_LHB_MULTI_DAY_MARKERS = ("累计", "连续")


def lhb_reason_window(reason: Any) -> str:
    """上榜原因 → ``single_day`` / ``multi_day`` / ``unknown`` (空原因不猜口径)."""
    text = str(reason or "").strip()
    if not text:
        return LHB_WINDOW_UNKNOWN
    if any(marker in text for marker in _LHB_MULTI_DAY_MARKERS):
        return LHB_WINDOW_MULTI_DAY
    return LHB_WINDOW_SINGLE_DAY


# ---- P5 L0 NER 增量接线 (SPEC 20260907 v1.3 §12.6.1) ----
_NER_SOURCES = ("announcement", "news", "research")


def _ner_augment_symbols(st: IntelStore, rec: dict[str, Any], symbols: Any) -> Any:
    """落库前 NER 补标: 利好三源或 symbols 为空时, 经 EntityDict 提取提及补标.

    词典单一权威 = entity_dict.EntityDict (entity_alias 表, #4895 L1);
    st 实例级惰性缓存词典 (全量加载 ~1-2 万别名秒级, 每次落库不重复建)。
    announcement/news/research 且 direction=利好, 或 symbols 为空恒补;
    命中码与既有 symbols 合并去重 (只增不删)。词典空/任何异常 → 原样
    返回 symbols, 绝不阻断落库。幂等: INSERT OR IGNORE 保证重复采集不覆盖。
    """
    source = str(rec.get("source") or "")
    direction = str(rec.get("direction") or "")
    if symbols and not (source in _NER_SOURCES and direction == "利好"):
        return symbols
    try:
        from my_trader_pkg.intel.entity_dict import EntityDict

        # 实例级惰性缓存 (词典全量加载 ~1-2 万别名秒级, 每次落库不重复建);
        # 经 __dict__ 存取规避 code_debt_private_getattr 三参形态 (store.py 零额度)
        dyn_st = cast(Any, st)  # 实例级动态缓存经 __dict__ 存取，cast 仅消除静态类型噪声
        if dyn_st.__dict__.get("_entity_dict") is None:
            dyn_st._entity_dict = EntityDict(st)
        found = {
            str(m["code"]).split(".")[0]
            for m in dyn_st._entity_dict.extract(
                str(rec.get("title") or ""), str(rec.get("content") or "")
            )
        }
    except Exception as e:
        logger.debug("NER 补标不可用, 按原 symbols 落库: %r", e)
        return symbols
    if not found:
        return symbols
    existing = {str(c).split(".")[0] for c in (symbols or [])}
    return sorted(existing | found)


_RELEVANCE_FACTOR = {"核心": 1.0, "主要": 0.6, "沾边": 0.3}

# 概念成分自动派生行的血缘标记 (2026-11-23, #11085 设计性缺口):
# - segment: 与 2026-09-08 P6 补员遗留行同族, 使历史行与新增行可被同一判据识别;
# - relevance: 2026-09-15 裁决 D-1=A —— 自动派生不做受益分级抬升, 恒为「沾边」。
# store 的复活/退役守卫与 theme_members_sync 的派生计划共用本处常量, 禁双写字符串。
THEME_MEMBER_DERIVED_SEGMENT = "概念补员"
THEME_MEMBER_DERIVED_RELEVANCE = "沾边"

# 题材别名「自动源」集合 (审计 2026-09-12 · TH-B2-01): 自动源不得覆盖非自动源的
# 既有登记 —— ths_auto 由 afterclose 批每交易日重灌, 无闸即静默改写人工归一事实。
_THEME_ALIAS_AUTO_SOURCES = frozenset({"ths_auto"})

# 双形态行判据下限: 同一 (theme_id, 归一裸码) 下并存 ≥1 带后缀 + ≥1 裸码 (TH2-E-01)。
_MEMBER_FORM_DEFAULT_LIMIT = 5


def _member_form_pairs(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    """同 (题材, 归一裸码) 并存裸码与带后缀行的清单 —— TH2-E-01 唯一判据.

    检测器 scan_member_code_forms 与收敛入口 normalize_member_code_forms 共用本函数:
    「报出的」与「修掉的」恒为同一批, 禁第二套判据。
    """
    from my_trader_pkg.intel.chain_map import norm_code

    rows = conn.execute("SELECT theme_id, code FROM theme_members WHERE status='active'").fetchall()
    forms: dict[tuple[str, str], set[str]] = {}
    for r in rows:
        raw = str(r[1] or "").strip()
        bare = norm_code(raw)
        if not bare:
            continue
        forms.setdefault((str(r[0] or ""), bare), set()).add(raw)

    pairs: list[dict[str, Any]] = []
    for (tid, bare), codes in forms.items():
        if any("." in c for c in codes) and any("." not in c for c in codes):
            pairs.append({"theme_id": tid, "bare_code": bare, "forms": sorted(codes)})
    pairs.sort(key=lambda p: (str(p["theme_id"]), str(p["bare_code"])))
    return pairs


def _member_suffixed_standalone(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    """同题材独存的带后缀行 (无裸码并存), 供形态统一改名用 (只读)."""
    from my_trader_pkg.intel.chain_map import norm_code

    rows = conn.execute(
        "SELECT theme_id, code FROM theme_members WHERE status='active' AND code LIKE '%.%'"
    ).fetchall()
    out: list[dict[str, Any]] = []
    for r in rows:
        tid = str(r[0] or "")
        raw = str(r[1] or "").strip()
        bare = norm_code(raw)
        if not bare:
            continue
        peer = conn.execute(
            "SELECT 1 FROM theme_members WHERE theme_id=? AND code=? AND status='active'",
            (tid, bare),
        ).fetchone()
        if peer is None:
            out.append({"theme_id": tid, "code": raw, "bare_code": bare})
    out.sort(key=lambda x: (str(x["theme_id"]), str(x["code"])))
    return out


def _retire_member(conn: sqlite3.Connection, theme_id: str, code: str, now: str) -> int:
    """软退役一条成员行 (status=removed), 不删除数据."""
    cur = conn.execute(
        "UPDATE theme_members SET status='removed', removed_at=?, updated_at=?"
        " WHERE theme_id=? AND code=? AND status='active'",
        (now, now, theme_id, code),
    )
    return int(cur.rowcount or 0)


def scan_member_code_forms(
    conn: sqlite3.Connection,
    *,
    limit: int = _MEMBER_FORM_DEFAULT_LIMIT,
) -> dict[str, Any]:
    """题材成员「双形态行」只读自检 (审计二轮 TH2-E-01 的检测器).

    背景: 同一 (题材, 股票) 在 ``theme_members`` 内以**裸码** (``300563``) 与
    **带后缀码** (``300563.SZ``) 两种形态并存 —— 主键 ``(theme_id, code)`` 视二者
    为不同行, 但消费侧归一后视二者为同一只股票 (``ms/catalyst.build_theme_context``
    的 ``limit_up_by_theme``), 造成涨停家数**双计**并可跨越五态阈值。全库口径
    为裸码 (池族/universe/concept_members 一致; 2026-09-16 数据审计 F-1 起
    ``upsert_member`` 写侧归一)。旧 DDL「zygc 带后缀」契约与生产 95% 裸码存量
    长期背离 (09-13 二轮审计清理删的是 371 行裸码重复行并登记 T-OBSERVE 未裁决;
    带后缀行当时被保留), 本轮按库面多数+消费端归一权威 (chain_map.norm_code /
    attribution / route_plain_to_xt_symbol) 务实统一 —— 故**带后缀行属违约
    写入**。

    **为何是检测器而非写入侧守卫** (护栏不空转, rule_lib_governance.md): 实证生产库
    13,328 条 ``segment='概念补员'`` 裸码行的 ``added_at`` 全为 **naive 无时区偏移**
    时间戳 (2 个批次秒值覆 13,328 行), 而仓内唯一写入点 ``upsert_member`` 一律经
    ``_now_iso()`` 打 **aware ``+08:00``** 时戳且逐行取当前秒 (实测约 203 行/秒);
    且其 evidence 里的 ``ths_detail`` / ``xtdata_sector`` 来源串**全仓无生成方**。
    故 P6 概念补员由**仓外脚本裸 SQL 直写**, 写侧守卫对它恒不可达 —— 装一个不会
    触发的守卫即假绿, 故改为本可达检测器 (只读, 零写入)。

    归一复用 ``chain_map.norm_code`` (题材域唯一「取裸码」权威), 不新造第二套。

    返回: ``{"ok", "pairs", "themes_n", "themes", "samples"}``; ``ok`` 为无异常。
    """
    pairs = _member_form_pairs(conn)
    themes = sorted({str(p["theme_id"]) for p in pairs})
    return {
        "ok": not pairs,
        "pairs": len(pairs),
        "themes_n": len(themes),
        "themes": themes,
        "samples": pairs[: max(0, limit)],
    }


def normalize_member_code_forms(
    conn: sqlite3.Connection,
    *,
    apply: bool = False,
) -> dict[str, Any]:
    """题材成员码形态幂等收敛 (TH2-E-01 修复入口; 默认只读预览, 不写库).

    非破坏: 不删任何行。
    - 同题材裸码行已存在 → 带后缀行软退役 (status=removed + removed_at);
    - 同题材仅带后缀行 → code 改为裸码 (行数与属性不变);
    - 裸码键已被 removed 行占用 → 带后缀行软退役并计 skipped (不撞主键)。

    判据与 scan_member_code_forms 同源 (_member_form_pairs + chain_map.norm_code);
    二次调用幂等。返回 ok/apply/pairs/standalone_suffixed/retired/renamed/skipped/
    remaining_pairs/samples。
    """
    pairs = _member_form_pairs(conn)
    standalone = _member_suffixed_standalone(conn)
    retired = renamed = skipped = 0
    if apply:
        from my_trader_pkg.common.tz_utils import CN_TZ

        now = datetime.now(CN_TZ).isoformat(timespec="seconds")
        for p in pairs:
            tid = str(p["theme_id"])
            for suf in [c for c in p["forms"] if "." in c]:
                retired += _retire_member(conn, tid, suf, now)
        for item in standalone:
            tid = str(item["theme_id"])
            bare = str(item["bare_code"])
            suf = str(item["code"])
            taken = conn.execute(
                "SELECT 1 FROM theme_members WHERE theme_id=? AND code=?", (tid, bare)
            ).fetchone()
            if taken is not None:
                retired += _retire_member(conn, tid, suf, now)
                skipped += 1
                continue
            cur = conn.execute(
                "UPDATE theme_members SET code=?, updated_at=?"
                " WHERE theme_id=? AND code=? AND status='active'",
                (bare, now, tid, suf),
            )
            renamed += int(cur.rowcount or 0)
        if retired or renamed:
            conn.commit()
    remaining = _member_form_pairs(conn) if apply else pairs
    return {
        "ok": not remaining,
        "apply": apply,
        "pairs": len(pairs),
        "standalone_suffixed": len(standalone),
        "retired": retired,
        "renamed": renamed,
        "skipped": skipped,
        "remaining_pairs": len(remaining),
        "samples": pairs[:5],
    }


# 单秒批量重写判据下限 (2026-09-15): 仓内 upsert_member 实测 ~203 行/秒,
# 单秒 ≥500 在物理上只有批量 SQL 可达; 09-14 事件 13,568 行同秒为量级锚点。
_MEMBER_BULK_REWRITE_MIN = 500


def scan_member_bulk_rewrite(
    conn: sqlite3.Connection,
    *,
    min_rows: int = _MEMBER_BULK_REWRITE_MIN,
    acknowledged: Iterable[str] = (),
) -> dict[str, Any]:
    """题材成员「单秒批量重写」只读自检 (2026-09-15, 与 scan_member_code_forms 同族).

    背景: 2026-09-14 09:46:19 实测 13,568 行 ``theme_members.updated_at`` 共享
    **同一秒** 被批量重写 (added_at 保留原值 = upsert 语义重跑) —— 仓内唯一
    写入点 ``upsert_member`` 逐行 ``_now_iso()`` 取当前秒 (实测约 203 行/秒),
    单秒覆盖数千行在物理上只有「一次取秒的批量 SQL」(仓外脚本) 能做到,
    故该时戳分布指纹可**直接定性写入者**, 无需抓到现场。

    写侧守卫对仓外脚本恒不可达 (护栏不空转), 故与 TH2-E-01 双形态检测器同款:
    只读、可达、批次/门禁/CLI 调用, 残留写回后可见报出。

    ``acknowledged`` (2026-09-15): 已确认事件的 ``updated_at`` 集合 (权威清单
    = ``configs/member_bulk_rewrite_baseline.json``) —— 历史事件不删除数据
    (该秒确为那一次批量写的真实时刻), 但检测器的职责是报**新**事件, 故按清单
    过滤, 既不清空判据也不对其永久重复告警 (只增不删, 与棘轮基线同族)。

    返回: ``{"ok", "bulk_seconds", "rows_covered", "total_rows", "samples",
    "acknowledged_n"}``; ``ok`` 为无任何**未确认**的单秒批量写
    (``min_rows`` 用于测试收窄)。
    """
    rows = conn.execute(
        "SELECT updated_at, COUNT(*) n FROM theme_members GROUP BY updated_at "
        "HAVING n >= ? ORDER BY n DESC",
        (int(min_rows),),
    ).fetchall()
    total = conn.execute("SELECT COUNT(*) FROM theme_members").fetchone()[0]
    ack = {str(a) for a in acknowledged}
    all_samples = [{"updated_at": str(r[0]), "rows": int(r[1])} for r in rows]
    samples = [s for s in all_samples if s["updated_at"] not in ack]
    return {
        "ok": not samples,
        "bulk_seconds": len(samples),
        "rows_covered": sum(s["rows"] for s in samples),
        "total_rows": int(total),
        "samples": samples,
        "acknowledged_n": len(all_samples) - len(samples),
    }


def _finite_member_field(value: Any, field: str) -> Any:
    """`theme_members` 数值列只收有限值 (审计 R3-B-04, 2026-09-14).

    ``business_pct``/``liquidity``/``elasticity`` 由 ``upsert_member`` 原样落库:
    ``inf`` 一旦入库, ``snapshot_chain_map`` 的 ``json.dumps(allow_nan=False)`` 抛
    ``ValueError``, 而该抛点沿 ``run_batch`` 的 try/finally (**无 except**) 逃逸
    ⇒ 心跳写点不可达; ``NaN`` 另撞 ``weight NOT NULL``。故写侧把非有限值按
    「缺失」(NULL) 落库并 WARNING 留痕 —— 既不静默, 也不毒化下游 JSON 落盘。
    非数值形态 (字符串等) 保持原样: 其口径由 ``member_weight`` 的 isinstance
    分支处理, 不在此处改写 (避免把「字符串 liquidity」静默变成 NULL 丢信息)。
    """
    if isinstance(value, float) and not math.isfinite(value):
        logger.warning(
            "theme_members.%s 收到非有限值 %r —— 按缺失落库 (审计 R3-B-04)", field, value
        )
        return None
    return value


def member_weight(
    business_pct: float | None,
    relevance: str,
    liquidity: float | None,
) -> float:
    """受益权重 (SPEC §7.2): business_pct × relevance 系数 × 流动性惩罚.

    未归一 raw 值, 题材内归一在消费侧 (强度聚合) 完成; business_pct 缺失
    或未实证 (verified=0) 时调用方不应将其计为有效权重 (关联映射仍可用).
    liquidity 单位=亿元, 惩罚因子 clip(avg_amt_20d / 2亿, 0.2, 1.0),
    NULL (未回填) 不惩罚.
    """
    if business_pct is None:
        return 0.0
    f = _RELEVANCE_FACTOR.get(relevance, 0.6)
    # isinstance 守卫 (B3 审计): liquidity 自 JSON/CLI 而来可为字符串,
    # 裸比较 + float 除法对 "5" 抛 TypeError
    if isinstance(liquidity, (int, float)) and liquidity > 0:
        f *= min(1.0, max(0.2, float(liquidity) / 2.0))
    return round(float(business_pct) * f, 6)


@dataclass
class PoolEntry:
    """池条目 (v7 附录 C 初级池契约字段的 Phase 0 子集, 只增不删)."""

    event_key: str
    code: str
    name: str = ""
    theme_id: str | None = None
    pool_tag: str = "未分池"
    relevance: str = "主体"
    business_pct: float | None = None
    reason_summary: str = ""
    source_url: str = ""
    four_q: dict[str, float] = field(default_factory=dict)
    composite: float = 0.0
    event_grade: str = "C"
    freshness: float = 1.0
    source_count: int = 1
    needs_review: bool = False
    entered_at: str = ""
    last_renewed_at: str = ""
    exited_at: str | None = None
    exit_reason: str | None = None
    falsifier: str | None = None  # v4 证伪条件 (1C-⑦ L3 写入)
    magnitude: str = "公司级"  # 事件涉及面: 公司级|行业级|国家级 (政策新闻通道)

    def active(self) -> bool:
        return self.exited_at is None


# 源降级连败评估的**自然日**回溯窗口 (2026-10-05 六缺口⑥)。
# 判据按交易日推进, 窗口只是取数上界: 长假 (国庆+中秋 2026-10-01~10-07) 实测可让
# 「连续 5 个交易日」跨 11 个自然日, 旧硬编码的 10 日窗口在长假后会把计数直接
# 截断 —— 留 30 日余量, 春节级别的长假也够。
_FAILED_WINDOW_DAYS = 30


def effective_source_id(rec: Mapping[str, Any]) -> str:
    """记录 → 落库 ``source_id`` 的**唯一推导** (旧 ``source`` 标签兜底映射)。

    ``insert_document`` 与 :func:`content_identity` 必须同源: 判据四项之一就是**落库
    后**的 ``source_id`` —— 两处各算一次时, 同一篇文档会因推导差异被判成两篇 (或反之)。

    映射表 = :data:`_LEGACY_SOURCE_LABEL_SID` (**唯一权威**, 与
    :meth:`IntelStore.backfill_document_meta` 的存量回填共用同一表)。两个消费方必须同值:
    存量回填只作用于 ``source_id=''`` 的历史行, 现在它只把「映射**判不出**」的残留行留在
    ``''`` (不可映射残留: 不更新不计数), 故新写入的推导不会再与回填结果打架。
    """
    source_id = str(rec.get("source_id") or "")
    if not source_id:
        source_id = _LEGACY_SOURCE_LABEL_SID.get(str(rec.get("source") or ""), "")
    return source_id


def insert_document_tracked(
    store: Any, rec: dict[str, Any], stats: dict[str, Any] | None = None
) -> bool:
    """咽喉 :meth:`IntelStore.insert_document` 的**唯一调用适配器** (判据不在此处).

    只做一件事: 把「保守内容同一性命中」这一事实从咽喉的计数器
    (``identity_merged_docs``) 按前后差值并进 ``stats['dup_merged']`` ——
    与两条既有链 (``live_scan`` / ``run_batch``) 的键名、语义、出现条件
    (仅 >0 时出现) 完全一致。**不含任何判据**: 判据只在 :func:`content_identity`
    与 :meth:`IntelStore._identity_merge_target` 一处。

    非 :class:`IntelStore` 的最小存储替身 (测试桩) 无该计数器 ⇒ 计数恒 0,
    行为与直接调用 ``store.insert_document`` 等价 (不向替身外扩契约)。
    返回咽喉原样布尔值 (True = 本次真的新增了一行)。

    ``dup_merged`` 只记「保守内容同一性命中」一种事实: 判据在 PIT 闸**之后**, 故
    「未来时戳 ∧ 四项逐字节全同」的记录按拒收记账 (``pit_rejected_docs``), **不**计本键
    (两者对调用方都返回 False、都不写入; 变的只是计数归属面, 见 :meth:`IntelStore.insert_document`)。
    """
    before = int(getattr(store, "identity_merged_docs", 0))
    ok = bool(store.insert_document(rec))
    if not ok and stats is not None and int(getattr(store, "identity_merged_docs", 0)) > before:
        stats["dup_merged"] = stats.get("dup_merged", 0) + 1
    return ok
