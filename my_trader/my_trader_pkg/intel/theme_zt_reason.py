"""同花顺涨停原因 → 题材库日更归并（2026-12-11 用户裁决：接成日更采集源）.

数据源
======
同花顺数据中心「涨停池」``data.10jqka.com.cn/dataapi/limit_up/limit_up_pool``：
按交易日给出当日全部涨停股及 ``reason_type``（形如「华为昇腾+算力+机器人」）。
2026-12-11 本机实测：每日 48~118 行、原因字段 100% 非空；历史约可回溯一年
（2025-12-15 有数据，2025-11-10 起 ``status_code=-1`` 无数据）。冰川公众号每日
涨停表的原因与本源逐字一致（12-09 同为 53 只；12-01 金海通原因逐字相同）。

落点与归并
==========
1. 原始行 UPSERT 进 ``ths_zt_reason``（建表见 ``theme_radar_schema``），按
   ``(biz_date, code)`` 幂等，保留原因原文；
2. 原因按 ``+`` 切片，逐片对照题材库名称与别名：
   - 片段与题材名/别名规范化后**完全相同**，或片段**包含**某题材名（取最长者）→
     命中。反方向（短片段被长题材名包含，如「国企改革」⊂「上海国企改革」）实测
     误配，不采用；
   - 命中 active/observed/candidate 题材且该股尚无任何成员行 → 以
     ``segment=涨停原因 / relevance=沾边 / verified=0`` 加为成员，证据写原因原文；
     已有成员行（人工/种子/概念补员/已移除）一律不动；
3. 未命中、且不属业绩/回购/国资等通用催化词的片段：近 7 个自然日内 ≥2 只涨停股
   出现同一片段 → 登记为 observed 新题材（别名同名，成员为这些股票），每日上限 10 个。

只新增 observed、不自动 active、不退役、不覆盖人工成员与终态题材（与题材雷达同纪律）。

调度
====
挂在题材雷达分钟任务 (``theme_radar._main_body``) 尾部：交易日 15:30 后每 10 分钟最多
尝试一次，补齐 ``zt_reason:last_done`` 之后至今的交易日（单次最多 10 日）；失败不影响
雷达本轮结果，只在心跳 ``zt_reason`` 字段与 degraded 可见。更早的缺口用 CLI 回灌::

    python -m my_trader_pkg.intel.theme_zt_reason --since 2025-12-15
    python -m my_trader_pkg.intel.theme_zt_reason --since 2026-12-01 --dry-run
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import sys
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any, Callable

from my_trader_pkg.common.tz_utils import now_cn, parse_iso_cn
from my_trader_pkg.intel.theme_radar_concepts import norm_name

logger = logging.getLogger("intel.theme_zt_reason")

_ACTOR = "ths_zt_reason"
SEGMENT = "涨停原因"
RELEVANCE = "沾边"

_URL = "https://data.10jqka.com.cn/dataapi/limit_up/limit_up_pool"
_REFERER = "https://data.10jqka.com.cn/datacenterph/limitup/limtupInfo.html"
_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
)
_FIELDS = "199112,10,9001,330323,330324,330325,9002,330329,133971,133970,1968584,3475914,9003,9004"
_PAGE_LIMIT = 200
_MAX_PAGES = 5
_TIMEOUT_S = 15

#: 收盘后多久开始取当日（同花顺盘后定稿；留足余量）。
_READY_AFTER = (15, 30)
#: 两次尝试最小间隔（分钟任务每分钟进来，失败时不打满源）。
_ATTEMPT_INTERVAL = timedelta(minutes=10)
#: 单次自动补齐的最大交易日数；更早缺口走 CLI 回灌。
_MAX_CATCHUP_DAYS = 10
#: 新题材判定窗口（自然日）与最少涨停股数、每日新建上限。
_NEW_THEME_WINDOW_DAYS = 7
_NEW_THEME_MIN_CODES = 3
_MAX_NEW_THEMES_PER_DAY = 10

_STATE_LAST_DONE = "zt_reason:last_done"
_STATE_LAST_ATTEMPT = "zt_reason:last_attempt"
_LIVE_STATUSES = frozenset({"active", "observed", "candidate"})

#: 通用催化词（子串命中即不作题材处理）：业绩、资本运作、国资属性、交易事件等。
GENERIC_MARKERS: tuple[str, ...] = (
    "季报", "年报", "业绩", "扭亏", "减亏", "亏损", "预增", "预盈", "盈利",
    "回购", "增持", "减持", "国资", "国企", "央企", "字辈", "复牌", "停牌",
    "摘帽", "退市", "风险警示", "更名", "换届", "股权", "股份", "股东", "控股",
    "激励", "解禁", "定增", "转让", "要约", "澄清", "资产", "重组", "并购",
    "收购", "调入", "上市", "订单", "中标", "签约", "合作", "投资", "募投",
    "分红", "异常波动", "次新", "增长", "改善", "回暖", "高增", "外销",
    "海外业务", "出售", "注入", "划转", "举牌", "获批", "批复", "变更", "集团", "超跌", "反弹",
)  # fmt: skip


class ZtReasonFetchError(RuntimeError):
    """取数失败（传输/接口/结构/覆盖），``reason`` 为机器可读分类。"""

    def __init__(self, reason: str, message: str) -> None:
        super().__init__(f"{reason}: {message}")
        self.reason = reason


@dataclass(frozen=True)
class ZtReasonRow:
    code: str
    name: str
    reason: str
    high_days: str
    limit_up_type: str
    change_rate: float | None
    latest: float | None
    open_num: int | None
    first_limit_up_time: str | None = None  # 首封时间 (北京时间 ISO)
    last_limit_up_time: str | None = None  # 末封时间 (北京时间 ISO)
    order_amount: float | None = None  # 封单额 (元)
    order_volume: float | None = None  # 封单量 (股)
    currency_value: float | None = None  # 流通市值 (元)
    turnover_rate: float | None = None  # 换手率 (百分比数值)


#: ``ths_zt_reason`` 数据列（biz_date / fetched_at 之外），顺序即写入顺序。
ROW_COLUMNS: tuple[str, ...] = (
    "code", "name", "reason", "high_days", "limit_up_type", "change_rate", "latest",
    "open_num", "first_limit_up_time", "last_limit_up_time", "order_amount",
    "order_volume", "currency_value", "turnover_rate",
)  # fmt: skip

#: 写入语句为字面常量（列序与 ``ROW_COLUMNS`` 一致，由测试钉住），不做动态拼接。
INSERT_SQL = (
    "INSERT INTO ths_zt_reason(biz_date,code,name,reason,high_days,limit_up_type,"
    "change_rate,latest,open_num,first_limit_up_time,last_limit_up_time,order_amount,"
    "order_volume,currency_value,turnover_rate,fetched_at) "
    "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
    "ON CONFLICT(biz_date,code) DO UPDATE SET name=excluded.name,reason=excluded.reason,"
    "high_days=excluded.high_days,limit_up_type=excluded.limit_up_type,"
    "change_rate=excluded.change_rate,latest=excluded.latest,open_num=excluded.open_num,"
    "first_limit_up_time=excluded.first_limit_up_time,"
    "last_limit_up_time=excluded.last_limit_up_time,order_amount=excluded.order_amount,"
    "order_volume=excluded.order_volume,currency_value=excluded.currency_value,"
    "turnover_rate=excluded.turnover_rate,fetched_at=excluded.fetched_at"
)


# ── 取数 ──────────────────────────────────────────────────────────────────────


def _finite(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    out = float(value)
    return out if math.isfinite(out) else None


def _epoch_cn(value: Any) -> str | None:
    """上游 unix 秒（字符串或数字）→ 北京时间 ISO；缺失/非法 → None（不臆造时间）。"""
    from my_trader_pkg.common.tz_utils import CN_TZ

    text = str(value or "").strip()
    if not text.isdigit():
        return None
    return datetime.fromtimestamp(int(text), CN_TZ).isoformat()


def parse_rows(info: list[Any]) -> tuple[list[ZtReasonRow], int]:
    """上游 info 行 → (合法行, 坏行数)。代码非 6 位数字或原因为空计坏行。"""
    rows: list[ZtReasonRow] = []
    bad = 0
    for item in info:
        if not isinstance(item, dict):
            bad += 1
            continue
        code = str(item.get("code") or "").strip()
        reason = str(item.get("reason_type") or "").strip()
        if len(code) != 6 or not code.isdigit() or not reason:
            bad += 1
            continue
        open_num = _finite(item.get("open_num"))
        rows.append(
            ZtReasonRow(
                code=code,
                name=str(item.get("name") or "").strip(),
                reason=reason,
                high_days=str(item.get("high_days") or "").strip(),
                limit_up_type=str(item.get("limit_up_type") or "").strip(),
                change_rate=_finite(item.get("change_rate")),
                latest=_finite(item.get("latest")),
                open_num=int(open_num) if open_num is not None else None,
                first_limit_up_time=_epoch_cn(item.get("first_limit_up_time")),
                last_limit_up_time=_epoch_cn(item.get("last_limit_up_time")),
                order_amount=_finite(item.get("order_amount")),
                order_volume=_finite(item.get("order_volume")),
                currency_value=_finite(item.get("currency_value")),
                turnover_rate=_finite(item.get("turnover_rate")),
            )
        )
    return rows, bad


def _get_json(session: Any, day: date, page: int) -> dict[str, Any]:
    params = {
        "page": page,
        "limit": _PAGE_LIMIT,
        "field": _FIELDS,
        "filter": "HS,GEM2STAR",
        "order_field": "330324",
        "order_type": "0",
        "date": day.strftime("%Y%m%d"),
    }
    try:
        resp = session.get(
            _URL,
            params=params,
            headers={"User-Agent": _UA, "Referer": _REFERER},
            timeout=_TIMEOUT_S,
        )
        resp.raise_for_status()
        payload = resp.json()
    except ValueError as exc:
        raise ZtReasonFetchError("structure", f"非 JSON 响应: {exc}") from exc
    except OSError as exc:
        raise ZtReasonFetchError("transport", str(exc)) from exc
    if not isinstance(payload, dict):
        raise ZtReasonFetchError("structure", f"顶层非对象: {type(payload).__name__}")
    return payload


def fetch_day(day: date, *, session: Any = None) -> list[ZtReasonRow]:
    """取某交易日全部涨停股及原因；任何不完整都抛 :class:`ZtReasonFetchError`。

    - ``status_code != 0``（含超出可回溯深度的 -1）→ ``api_error``；
    - 响应日期与请求日不符 → ``date_mismatch``（防上游回落到最近交易日冒充）；
    - 分页合计与声明 total 不符 → ``coverage``；全部行无效 → ``field_missing``；
    - 0 行 → ``empty``（交易日不存在零涨停的正常形态，按未就绪处理，不当成功）。
    """
    if session is None:
        import requests

        session = requests.Session()
    rows: list[ZtReasonRow] = []
    bad = 0
    total: int | None = None
    for page in range(1, _MAX_PAGES + 1):
        payload = _get_json(session, day, page)
        if payload.get("status_code") != 0:
            raise ZtReasonFetchError(
                "api_error",
                f"status_code={payload.get('status_code')} msg={payload.get('status_msg')}",
            )
        data = payload.get("data")
        if not isinstance(data, dict):
            raise ZtReasonFetchError("structure", "data 缺失")
        got_date = str(data.get("date") or "")
        if got_date and got_date != day.strftime("%Y%m%d"):
            raise ZtReasonFetchError("date_mismatch", f"请求 {day} 返回 {got_date}")
        page_raw = data.get("page")
        page_info: dict[str, Any] = page_raw if isinstance(page_raw, dict) else {}
        declared = page_info.get("total")
        if not isinstance(declared, int) or isinstance(declared, bool) or declared < 0:
            raise ZtReasonFetchError("structure", f"page.total 非法: {declared!r}")
        if total is None:
            total = declared
        elif declared != total:
            raise ZtReasonFetchError("coverage", f"分页 total 漂移 {total}→{declared}")
        info = data.get("info")
        if not isinstance(info, list):
            raise ZtReasonFetchError("structure", "info 非列表")
        got, got_bad = parse_rows(info)
        rows.extend(got)
        bad += got_bad
        if len(rows) + bad >= total or not info:
            break
    if total is None or len(rows) + bad != total:
        raise ZtReasonFetchError("coverage", f"实取 {len(rows) + bad} 行 != 声明 {total}")
    if total == 0:
        raise ZtReasonFetchError("empty", f"{day} 涨停池 0 行")
    if not rows:
        raise ZtReasonFetchError("field_missing", f"{day} 全部 {bad} 行缺代码或原因")
    if bad:
        logger.warning("ths_zt_reason %s 丢弃坏行 %d/%d", day, bad, total)
    return rows


# ── 片段与匹配 ────────────────────────────────────────────────────────────────


def split_reason(reason: str) -> list[str]:
    """「A+B+"羊"字辈」→ 去引号、去空白、去重保序的片段列表。"""
    out: list[str] = []
    for raw in str(reason or "").split("+"):
        tok = raw.strip().strip("\"'“”‘’「」").strip()
        tok = tok.replace("“", "").replace("”", "").replace('"', "")
        if tok and tok not in out:
            out.append(tok)
    return out


def is_generic(token: str) -> bool:
    norm = norm_name(token)
    return len(norm) < 2 or any(marker in token for marker in GENERIC_MARKERS)


_NAME_PART_SEPS = "/()（）、，,"
_NAME_PART_MIN = 3


def build_index(st: Any) -> Any:
    """题材雷达索引 + 题材名拆分子名（「cpo/光模块」→「光模块」）作精确键。

    子名长度 ≥3 且不与既有键冲突才登记；同一子名指向多个题材时作废（歧义不猜）。
    """
    from my_trader_pkg.intel.theme_radar import _build_theme_index, _ThemeIndex

    base = _build_theme_index(st)
    by_norm = dict(base.by_norm)
    parts: dict[str, set[str]] = {}
    for theme_id, name in st._conn.execute("SELECT theme_id, name FROM themes").fetchall():
        text = str(name or "")
        for sep in _NAME_PART_SEPS:
            text = text.replace(sep, "|")
        for part in text.split("|"):
            norm = norm_name(part)
            if len(norm) >= _NAME_PART_MIN and norm not in by_norm:
                parts.setdefault(norm, set()).add(str(theme_id))
    for norm, ids in parts.items():
        if len(ids) == 1:
            by_norm[norm] = next(iter(ids))
    return _ThemeIndex(by_norm=by_norm, norms=tuple(sorted(by_norm, key=len, reverse=True)))


def covered_by_longer(index: Any, token: str) -> bool:
    """片段被某个更长的题材名/别名包含（「水电」⊂「雅下水电」）：归属歧义。"""
    norm = norm_name(token)
    return any(len(known) > len(norm) and norm in known for known in index.norms)


def match_theme(index: Any, token: str) -> str | None:
    """完全相同优先；否则取片段所**包含**的最长题材名/别名（长度 ≥2）。"""
    norm = norm_name(token)
    if len(norm) < 2:
        return None
    exact = index.by_norm.get(norm)
    if exact:
        return str(exact)
    for known in index.norms:  # 已按长度降序
        if len(known) >= 2 and known in norm:
            return str(index.by_norm[known])
    return None


# ── 落库与归并 ────────────────────────────────────────────────────────────────


def _ensure_schema(st: Any) -> None:
    from my_trader_pkg.intel.theme_radar_schema import ensure_schema

    ensure_schema(st._conn)


def _write_rows(st: Any, day: date, rows: list[ZtReasonRow], fetched_at: str) -> None:
    with st._immediate_tx():
        st._conn.executemany(
            INSERT_SQL,
            [(day.isoformat(), *(getattr(r, c) for c in ROW_COLUMNS), fetched_at) for r in rows],
        )


def _has_member_row(st: Any, theme_id: str, code: str) -> bool:
    row = st._conn.execute(
        "SELECT 1 FROM theme_members WHERE theme_id=? AND code=?", (theme_id, code)
    ).fetchone()
    return row is not None


def _add_member(st: Any, theme_id: str, row: ZtReasonRow, day: date, token: str) -> bool:
    if _has_member_row(st, theme_id, row.code):
        return False
    st.upsert_member(
        theme_id,
        {
            "code": row.code,
            "name": row.name,
            "segment": SEGMENT,
            "relevance": RELEVANCE,
            "verified": 0,
            "evidence": [
                {"source": _ACTOR, "date": day.isoformat(), "reason": row.reason, "token": token}
            ],
        },
    )
    return True


def _window_codes(st: Any, day: date, token: str) -> dict[str, ZtReasonRow]:
    """窗口内原因含该片段（按片段精确比较）的涨停股，code → 最近一行。"""
    since = (day - timedelta(days=_NEW_THEME_WINDOW_DAYS - 1)).isoformat()
    found: dict[str, ZtReasonRow] = {}
    cur = st._conn.execute(
        "SELECT code,name,reason,high_days,limit_up_type,change_rate,latest,open_num,"
        "first_limit_up_time,last_limit_up_time,order_amount,order_volume,"
        "currency_value,turnover_rate "
        "FROM ths_zt_reason WHERE biz_date>=? AND biz_date<=? AND instr(reason, ?)>0 "
        "ORDER BY biz_date",
        (since, day.isoformat(), token),
    )
    for rec in cur.fetchall():
        if token in split_reason(str(rec[2])):
            found[str(rec[0])] = ZtReasonRow(**dict(zip(ROW_COLUMNS, tuple(rec), strict=True)))
    return found


def link_day(st: Any, day: date, rows: list[ZtReasonRow]) -> dict[str, Any]:
    """把某日涨停原因归并进题材库（调用前该日原始行须已落 ``ths_zt_reason``）。"""
    from my_trader_pkg.intel.obs_pool import add_theme
    from my_trader_pkg.intel.theme_screen import auto_theme_id

    index = build_index(st)
    status = {
        str(r[0]): str(r[1] or "")
        for r in st._conn.execute("SELECT theme_id, status FROM themes").fetchall()
    }
    stats: dict[str, Any] = {
        "tokens": 0,
        "generic": 0,
        "matched": 0,
        "members_added": 0,
        "themes_touched": 0,
        "created": [],
        "unmatched": 0,
        "ambiguous": 0,
    }
    touched: dict[str, list[str]] = {}
    unmatched: dict[str, str] = {}
    for row in rows:
        for token in split_reason(row.reason):
            stats["tokens"] += 1
            if is_generic(token):
                stats["generic"] += 1
                continue
            theme_id = match_theme(index, token)
            if theme_id is None:
                if covered_by_longer(index, token):
                    stats["ambiguous"] += 1
                else:
                    unmatched.setdefault(norm_name(token), token)
                continue
            stats["matched"] += 1
            if status.get(theme_id) not in _LIVE_STATUSES:
                continue
            if _add_member(st, theme_id, row, day, token):
                stats["members_added"] += 1
                touched.setdefault(theme_id, []).append(row.code)
    stats["unmatched"] = len(unmatched)
    for norm in sorted(unmatched):
        if len(stats["created"]) >= _MAX_NEW_THEMES_PER_DAY:
            break
        token = unmatched[norm]
        codes = _window_codes(st, day, token)
        if len(codes) < _NEW_THEME_MIN_CODES:
            continue
        theme_id = auto_theme_id(token)
        current = status.get(theme_id)
        if current is None:
            add_theme(
                st,
                theme_id,
                token,
                [token],
                [],
                note=f"同花顺涨停原因 {day.isoformat()}：近{_NEW_THEME_WINDOW_DAYS}日 {len(codes)} 只涨停",
                source=_ACTOR,
            )
            status[theme_id] = "observed"
            stats["created"].append(token)
        elif current not in _LIVE_STATUSES:
            continue
        if st.alias_theme(token) is None:
            st.upsert_alias(token, theme_id, _ACTOR, exact=True)
        for code, hit in codes.items():
            if _add_member(st, theme_id, hit, day, token):
                stats["members_added"] += 1
                touched.setdefault(theme_id, []).append(code)
    for theme_id, touched_codes in touched.items():
        st.log_theme_audit(
            theme_id,
            "zt_reason_add",
            json.dumps(
                {"date": day.isoformat(), "codes": touched_codes},
                ensure_ascii=False,
                allow_nan=False,
            ),
            _ACTOR,
        )
    stats["themes_touched"] = len(touched)
    st._conn.commit()
    return stats


def process_day(
    st: Any,
    day: date,
    *,
    fetch: Callable[[date], list[ZtReasonRow]] = fetch_day,
    apply: bool = True,
) -> dict[str, Any]:
    """取一日 → 落原始行 → 归并题材。取数失败原样抛出交由调用方记账。"""
    _ensure_schema(st)
    rows = fetch(day)
    out: dict[str, Any] = {"date": day.isoformat(), "rows": len(rows)}
    if not apply:
        index = build_index(st)
        tokens = [t for r in rows for t in split_reason(r.reason) if not is_generic(t)]
        out["matched"] = sum(1 for t in tokens if match_theme(index, t) is not None)
        out["tokens"] = len(tokens)
        return out
    _write_rows(st, day, rows, now_cn().isoformat())
    out.update(link_day(st, day, rows))
    return out


# ── 调度入口 ──────────────────────────────────────────────────────────────────


def _due_days(st: Any, today: date) -> list[date]:
    from my_trader_pkg.intel.theme_radar import _state_get
    from my_trader_pkg.market.trading_session import is_trading_day_strict

    last_raw = str(_state_get(st, _STATE_LAST_DONE, "") or "")
    try:
        last = date.fromisoformat(last_raw) if last_raw else today - timedelta(days=1)
    except ValueError:
        last = today - timedelta(days=1)
    start = max(last + timedelta(days=1), today - timedelta(days=_MAX_CATCHUP_DAYS * 2))
    days = [
        start + timedelta(days=n)
        for n in range((today - start).days + 1)
        if is_trading_day_strict(start + timedelta(days=n))
    ]
    return days[-_MAX_CATCHUP_DAYS:]


def run_due(
    st: Any,
    *,
    now: datetime | None = None,
    fetch: Callable[[date], list[ZtReasonRow]] = fetch_day,
) -> dict[str, Any]:
    """分钟任务尾部调用：到点且未完成时补齐交易日。返回心跳字段（不抛取数异常）。"""
    from my_trader_pkg.intel.theme_radar import _state_get, _state_set
    from my_trader_pkg.market.trading_session import calendar_degraded_for

    _ensure_schema(st)
    now = now or now_cn()
    today = now.date()
    if (now.hour, now.minute) < _READY_AFTER:
        return {"ran": False, "reason": "before_close"}
    last_attempt = parse_iso_cn(str(_state_get(st, _STATE_LAST_ATTEMPT, "") or ""))
    if last_attempt is not None and now - last_attempt < _ATTEMPT_INTERVAL:
        return {"ran": False, "reason": "throttled"}
    if calendar_degraded_for(today):
        return {"ran": False, "reason": "trading_calendar_unavailable", "failed": True}
    days = _due_days(st, today)
    if not days:
        return {"ran": False, "reason": "up_to_date"}
    _state_set(st, _STATE_LAST_ATTEMPT, now.isoformat())
    st._conn.commit()
    done: list[dict[str, Any]] = []
    failure: dict[str, str] | None = None
    for day in days:
        try:
            done.append(process_day(st, day, fetch=fetch))
        except ZtReasonFetchError as exc:
            failure = {"date": day.isoformat(), "reason": exc.reason, "error": str(exc)[:200]}
            logger.warning("ths_zt_reason %s 取数失败: %s", day, exc)
            break
        _state_set(st, _STATE_LAST_DONE, day.isoformat())
        st._conn.commit()
    result: dict[str, Any] = {
        "ran": True,
        "days": done,
        "members_added": sum(int(d.get("members_added", 0)) for d in done),
        "created": [name for d in done for name in d.get("created", [])],
    }
    if failure is not None:
        result["failed"] = True
        result["failure"] = failure
    return result


def backfill(
    st: Any,
    since: date,
    until: date,
    *,
    apply: bool = True,
    fetch: Callable[[date], list[ZtReasonRow]] = fetch_day,
    pause_s: float = 1.0,
) -> dict[str, Any]:
    """逐交易日回灌；单日失败记账后继续下一日。"""
    from my_trader_pkg.intel.theme_radar import _state_get, _state_set
    from my_trader_pkg.market.trading_session import is_trading_day_strict

    _ensure_schema(st)
    days = [
        since + timedelta(days=n)
        for n in range((until - since).days + 1)
        if is_trading_day_strict(since + timedelta(days=n))
    ]
    out: dict[str, Any] = {"days": 0, "rows": 0, "members_added": 0, "created": [], "failed": []}
    for i, day in enumerate(days):
        if i and pause_s > 0:
            time.sleep(pause_s)
        try:
            res = process_day(st, day, fetch=fetch, apply=apply)
        except ZtReasonFetchError as exc:
            out["failed"].append({"date": day.isoformat(), "reason": exc.reason})
            logger.warning("ths_zt_reason 回灌 %s 失败: %s", day, exc)
            continue
        out["days"] += 1
        out["rows"] += int(res.get("rows", 0))
        out["members_added"] += int(res.get("members_added", 0))
        out["created"].extend(res.get("created", []))
        if apply:
            last = str(_state_get(st, _STATE_LAST_DONE, "") or "")
            if day.isoformat() > last:
                _state_set(st, _STATE_LAST_DONE, day.isoformat())
                st._conn.commit()
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="同花顺涨停原因回灌题材库")
    parser.add_argument("--since", required=True, help="起始日 YYYY-MM-DD")
    parser.add_argument("--until", default="", help="截止日 YYYY-MM-DD（缺省今天）")
    parser.add_argument("--dry-run", action="store_true", help="只取数统计匹配，不写库")
    args = parser.parse_args(argv)
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_LOG_FORMAT, ensure_basic_logging

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    from my_trader_pkg.intel.config import IntelConfig
    from my_trader_pkg.intel.batch_tools import _prepare_network_env
    from my_trader_pkg.intel.store import IntelStore
    from my_trader_pkg.intel.theme_radar import _claim_radar_lock, _release_radar_lock

    _prepare_network_env()
    since = date.fromisoformat(args.since)
    until = date.fromisoformat(args.until) if args.until else now_cn().date()
    cfg = IntelConfig.from_env()
    cfg.ensure_dirs()
    lock_path = cfg.data_dir / ".theme_radar.lock"
    if not _claim_radar_lock(lock_path):
        print(json.dumps({"ok": False, "skipped": "busy"}, ensure_ascii=False, allow_nan=False))
        return 1
    st = None
    try:
        st = IntelStore(cfg.db_path)
        out = backfill(st, since, until, apply=not args.dry_run)
    finally:
        if st is not None:
            st.close()
        _release_radar_lock(lock_path)
    out["ok"] = not out["failed"] or out["days"] > 0
    print(json.dumps(out, ensure_ascii=False, allow_nan=False, default=str))
    return 0 if out["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())


__all__ = [
    "GENERIC_MARKERS",
    "ZtReasonFetchError",
    "ZtReasonRow",
    "backfill",
    "build_index",
    "covered_by_longer",
    "fetch_day",
    "is_generic",
    "link_day",
    "match_theme",
    "parse_rows",
    "process_day",
    "run_due",
    "split_reason",
]
