"""千股千评全市场情绪源 fetcher（2026-11-20 接入）.

数据源与口径
============
东方财富数据中心 RPT_DMSK_TS_STOCKNEW（千股千评），端点
https://datacenter-web.eastmoney.com/api/data/v1/get。**一行一股、全市场一个截面**：
2026-11-20 实测 5,206 行 / 5,206 个不同代码（无重复），单页上限 500 行 ⇒ 11 页
（pageSize=500 时 result.pages=11、result.count=5206）。

**历史不可重抓（backfill=L3）**：同一接口按 2026-11-19 / 11-18 / 11-13 / 10-30 等
历史日过滤一律回 success=false code=9201「返回数据为空」；不加日期过滤取整表时
count=5206 且**全部行**的 TRADE_DATE 都是 2026-11-20 ⇒ 上游只保留**最新一日
快照**（不是"每日一行累积"）。故本源只能采到"当前快照"，错过即永久缺失，必须 raw
归档（raw_archive.ARCHIVE_SOURCES，与"可再生源不归档"的判据不冲突）。

**更新时点**：同族 RPT_CUSTOM_STOCK_SHARES_A_THOUSAND_COMMENTS 的
REPORT_NAME=STOCK_MARKET_FOCUS 对 000001 在 2026-11-20 记
UPDATE_DATE=2026-11-20 16:30:00，而盘后批 15:45 起跑 ⇒ 采集侧只能拿**上一已结束
交易日**的完整快照。接线按此取日（与两融同款，见 run_batch._ended_trading_day），
水位推进到实际采集日（T-1），不谎报 T。若上游改到更早的时刻，水位/健康度会立即显形，
无需改本模块契约。

字段与单位（2026-11-20 实测，逐项见 FIELD_SPECS）
=================================================
- 综合得分 TOTALSCORE：分（实测 42.50–88.11，越高越强）；
- 市场排名 RANK：名（实测 1–5224，1 = 最强）；RANK_UP 排名变化：名次（正 = 上升）；
- 关注指数 FOCUS：指数点（实测 58.0–96.0）；
- 机构参与度 ORG_PARTICIPATE：**比例 0–1**。页面按 ×100 显示百分比
  （stockcomment/default.js 的 ORG_PARTICIPATE formatter 配 zoom:2 + fix:'%'，
  zoom 即 ×10^zoom；akshare stock_comment_detail_zlkp_jgcyd_em 亦 ×100）；
- 控盘类型 PARTICIPATE_TYPE：码（0 不控盘 / 1 轻度 / 2 中度 / 3 完全）。逐码对拍
  RPT_DMSK_TS_STOCKEVALUATE.PARTICIPATE_TYPE_CN（000042/000007/000002/000001）实测；
- 价格/成本（元）：CLOSE_PRICE / PRIME_COST / PRIME_COST_20DAYS / PRIME_COST_60DAYS；
- 比率（%）：CHANGE_RATE（1.495 = +1.495%）/ TURNOVERRATE；PE_DYNAMIC 倍；
- 金额（元）：PRIME_INFLOW 主力净流入、SUPERDEAL_INFLOW/OUTFLOW 超大单流入/流出、
  BIGDEAL_INFLOW/OUTFLOW 大单流入/流出（页面按 /10000 显示为万元）；
- 占比（比例 0–1）：BUY_SUPERDEAL_RATIO / BUY_BIGDEAL_RATIO；
- RATIO 主力买入占比 = 超大单买入占比 + 大单买入占比（2026-11-20 全 5,206 行逐行
  复算，最大误差 1.1e-16）；RATIO_3DAYS = RATIO 近 3 个交易日均值（用
  RPT_DMSK_TS_STOCKEVALUATE 39 日历史逐行复算，精确相等）；RATIO_50DAYS 为上游
  50 日均值（该表历史不足 50 日 ⇒ **无法自行复算，按上游值落库**，不当作已复核口径）。

失败面（禁半份 / 禁补 0）
========================
- 0 行、整市场行数 < MIN_FULL_MARKET_ROWS（4000）、success=false（含 9201 空表）、
  页数声明缺失或漂移、实取行数 != 声明 count、重复代码、TRADE_DATE 不等于请求日、
  期望字段整列缺失（schema 漂移）、非有限数值、未知控盘类型码 ⇒ 抛
  TsCommentFetcherError，**不返回部分行**（批次侧记 ok=0、水位不推进）；
- 单行个别字段为 null（2026-11-20 实测 CHANGE_RATE/TURNOVERRATE 各 8 行为 null，
  停牌股）⇒ 该键**不落**，绝不填 0。

与既有源的关系
==============
本模块只做"全市场情绪截面"：不与 cninfo_rating（评级事件）、margin_detail（个股两融）、
north_summary（北向金额）同语义；RPT_DMSK_TS_STOCKEVALUATE 是同族**单股历史**接口
（000001 实测 39 日），本源不按股票循环、不做历史回补。数据面 raw-only
（run_batch_ingest_support._DATA_PLANE_SOURCES）：只记健康度/水位并 raw 归档，
不进事件/池管线。

传输层：requests.Session（**不用 httpx**：本机 NO_PROXY 含 [::1] 时 httpx 0.28.1 抛
InvalidURL）；单页退避复用 common.retry.RetryPolicy。单页响应的结构/业务错误码解析
复用 fetchers_c4._dc_page_facts（datacenter 响应解析的既有唯一实现），不重造第二套。

DSH 边界: 确定性 ETL（按日拉取 / 字段归一 / 行数自检），DSH 无拟合点，自研。
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
from typing import Any

import requests

from my_trader_pkg.common.retry import RetryPolicy, retry_call
from my_trader_pkg.intel.fetchers_c3 import _clean_code, _s
from my_trader_pkg.intel.fetchers_c4 import _DcEmptyPage, _DcResponseError, _dc_page_facts

logger = logging.getLogger("intel.fetchers_tscomment")

API_URL = "https://datacenter-web.eastmoney.com/api/data/v1/get"
REPORT_NAME = "RPT_DMSK_TS_STOCKNEW"
#: 单页上限（实测服务端接受 500；11 页取全 5,206 行）
PAGE_SIZE = 500
#: 分页安全阀（非业务截断点）：声明页数超过即拒绝。5,206 行 = 11 页；100 页 = 5 万行，
#: 远高于 A 股全市场，只拦"页数异常膨胀"这类结构性错误。
MAX_PAGES = 100
#: 全市场行数下限：2026-11-20 实测 5,206 行，4,000 ≈ 77%。低于此视为残页 / 市场级缺失
#: （不许把半份快照当全市场落库）。
MIN_FULL_MARKET_ROWS = 4000
REQUEST_TIMEOUT_S = 20

#: 控盘类型码 → 中文（逐码对拍 RPT_DMSK_TS_STOCKEVALUATE.PARTICIPATE_TYPE_CN）
PARTICIPATE_TYPE_LABELS: dict[int, str] = {
    0: "不控盘",
    1: "轻度控盘",
    2: "中度控盘",
    3: "完全控盘",
}

#: (东财字段, 中文名, 单位)。raw 行 fields 的键 = f"{中文名}({单位})"。
#: 字段名/单位均为 2026-11-20 实测：数值列范围与页面/akshare 的格式化口径双向对拍
#: （详见模块 docstring）。**不得**凭空添加未实测字段。
FIELD_SPECS: tuple[tuple[str, str, str], ...] = (
    ("TOTALSCORE", "综合得分", "分"),
    ("RANK", "市场排名", "名"),
    ("RANK_UP", "排名变化", "名次"),
    ("FOCUS", "关注指数", "指数点"),
    ("ORG_PARTICIPATE", "机构参与度", "比例0-1"),
    ("PARTICIPATE_TYPE", "控盘类型", "码"),
    ("PRIME_COST", "主力成本", "元"),
    ("PRIME_COST_20DAYS", "20日主力成本", "元"),
    ("PRIME_COST_60DAYS", "60日主力成本", "元"),
    ("CLOSE_PRICE", "收盘价", "元"),
    ("CHANGE_RATE", "涨跌幅", "%"),
    ("TURNOVERRATE", "换手率", "%"),
    ("PE_DYNAMIC", "动态市盈率", "倍"),
    ("PRIME_INFLOW", "主力净流入", "元"),
    ("SUPERDEAL_INFLOW", "超大单流入", "元"),
    ("SUPERDEAL_OUTFLOW", "超大单流出", "元"),
    ("BIGDEAL_INFLOW", "大单流入", "元"),
    ("BIGDEAL_OUTFLOW", "大单流出", "元"),
    ("BUY_SUPERDEAL_RATIO", "超大单买入占比", "比例0-1"),
    ("BUY_BIGDEAL_RATIO", "大单买入占比", "比例0-1"),
    ("RATIO", "主力买入占比", "比例0-1"),
    ("RATIO_3DAYS", "3日主力买入占比均值", "比例0-1"),
    ("RATIO_50DAYS", "50日主力买入占比均值", "比例0-1"),
)

_SESSION_HEADERS = {
    "User-Agent": "Mozilla/5.0",
    "Referer": "https://data.eastmoney.com/stockcomment/",
}
#: 单页请求退避（批次层 retry=none，避免整源 11 页重复放大；退避只在本层）
_RETRY_POLICY = RetryPolicy(
    max_attempts=3, base_delay=0.5, backoff_factor=2.0, max_delay=5.0, jitter=True
)
_RETRY_STATUS = frozenset({429, 500, 502, 503, 504})


class TsCommentFetcherError(RuntimeError):
    """千股千评接口不可用 / 快照不完整 / 字段契约漂移.

    run_batch._run_phase2_sources 会把异常转成 source_health ok=0 且**不推进
    水位**；本模块不返回部分行，也不在任何缺失处补 0。
    """


class _RetryableTransport(RuntimeError):
    """可重试的传输层失败（429/5xx/非法 JSON）—— 与业务错误码区分."""


def _new_session() -> Any:
    session = requests.Session()
    session.headers.update(_SESSION_HEADERS)
    return session


def _is_retryable(exc: Exception) -> bool:
    """只重试传输层抖动；业务错误码/结构异常重试无意义（立即失败）."""
    if isinstance(exc, _RetryableTransport):
        return True
    if isinstance(exc, requests.HTTPError):
        response = exc.response
        status = response.status_code if response is not None else 0
        return status in _RETRY_STATUS
    return isinstance(exc, requests.RequestException)


def _request_page(session: Any, day: _dt.date, page: int) -> Any:
    params = {
        "reportName": REPORT_NAME,
        "columns": "ALL",
        # 排序必须显式给：服务端分页在无排序时可能整页重复/挤行（fetchers_c4 的
        # forecast 实证同型）；SECURITY_CODE 唯一 ⇒ 页间稳定。
        "sortColumns": "SECURITY_CODE",
        "sortTypes": "1",
        "pageSize": PAGE_SIZE,
        "pageNumber": page,
        "filter": f"(TRADE_DATE='{day.isoformat()}')",
    }
    response = session.get(API_URL, params=params, timeout=REQUEST_TIMEOUT_S)
    if response.status_code in _RETRY_STATUS:
        raise _RetryableTransport(f"HTTP {response.status_code}")
    response.raise_for_status()
    try:
        return response.json()
    except ValueError as exc:  # 截断/非 JSON 响应属传输层抖动（可重试）
        raise _RetryableTransport(f"响应不是合法 JSON: {exc}") from exc


def _fetch_page(
    session: Any, day: _dt.date, page: int
) -> tuple[list[dict[str, Any]], int | None, int | None]:
    """单页 → (行, 声明页数, 声明条数)；传输重试后仍失败或响应不可信即抛错."""
    try:
        payload = retry_call(
            lambda: _request_page(session, day, page), _RETRY_POLICY, should_retry=_is_retryable
        )
    except Exception as exc:
        raise TsCommentFetcherError(
            f"千股千评 {day.isoformat()} 第{page}页请求失败: {exc}"
        ) from exc
    try:
        return _dc_page_facts(payload, page)
    except _DcEmptyPage as exc:
        raise TsCommentFetcherError(
            f"千股千评 {day.isoformat()} 第{page}页返回数据为空"
            f"（上游只保留最新一日快照；该日已过期或尚未更新）: {exc}"
        ) from exc
    except _DcResponseError as exc:
        raise TsCommentFetcherError(
            f"千股千评 {day.isoformat()} 第{page}页响应不可信 (reason={exc.reason}): {exc}"
        ) from exc


def _metric_value(value: Any) -> int | float | None:
    """字段值 → 有限数值；None/空串/'-' 视为缺失（返回 None）；脏值抛错（不静默丢）."""
    if value is None:
        return None
    if isinstance(value, bool):
        raise TsCommentFetcherError(f"数值字段出现布尔值: {value!r}")
    if isinstance(value, str):
        text = value.strip()
        if not text or text in {"-", "--", "N/A"}:
            return None
        try:
            value = float(text)
        except ValueError as exc:
            raise TsCommentFetcherError(f"数值字段不可解析: {text!r}") from exc
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise TsCommentFetcherError(f"数值字段非有限: {value!r}")
        return value
    raise TsCommentFetcherError(f"数值字段类型非法: {type(value).__name__}")


def _participate_type(value: int | float) -> int:
    """控盘类型码 → 受控枚举（0/1/2/3，见 PARTICIPATE_TYPE_LABELS）."""
    if isinstance(value, float):
        if not value.is_integer():
            raise TsCommentFetcherError(f"控盘类型码不是整数: {value!r}")
        code = int(value)
    else:
        code = value
    if code not in PARTICIPATE_TYPE_LABELS:
        raise TsCommentFetcherError(
            f"控盘类型码超出受控枚举 {sorted(PARTICIPATE_TYPE_LABELS)}: {code!r}"
        )
    return code


def _row_fields(row: dict[str, Any]) -> dict[str, int | float]:
    """单行 → fields（键 = 中文名(单位)，null 不落，禁补 0）."""
    out: dict[str, int | float] = {}
    for api_name, cn_name, unit in FIELD_SPECS:
        value = _metric_value(row.get(api_name))
        if value is None:
            continue
        if api_name == "PARTICIPATE_TYPE":
            value = _participate_type(value)
        out[f"{cn_name}({unit})"] = value
    return out


def _normalize_rows(
    rows: list[dict[str, Any]], day: _dt.date, declared_count: int | None
) -> list[dict[str, Any]]:
    """全量行 → raw 行；任一行不合约即整源失败（不交半份）."""
    day_str = day.isoformat()
    if declared_count is not None and len(rows) != declared_count:
        raise TsCommentFetcherError(
            f"千股千评 {day_str} 实取 {len(rows)} 行 != 上游声明 {declared_count} 行（分页缺行）"
        )
    if len(rows) < MIN_FULL_MARKET_ROWS:
        raise TsCommentFetcherError(
            f"千股千评 {day_str} 仅 {len(rows)} 行 < 全市场下限 {MIN_FULL_MARKET_ROWS}"
            "（残页/市场级缺失，拒绝写半份快照）"
        )
    schema: set[str] = set()
    for row in rows:
        schema.update(row)
    missing = [api for api, _cn, _unit in FIELD_SPECS if api not in schema]
    if missing:
        raise TsCommentFetcherError(
            f"千股千评 {day_str} 期望字段整列缺失（schema 漂移）: {missing}"
        )
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for index, row in enumerate(rows, start=1):
        code = _clean_code(row.get("SECURITY_CODE"))
        if not code:
            raise TsCommentFetcherError(
                f"千股千评 {day_str} 第{index}行证券代码非法: {row.get('SECURITY_CODE')!r}"
            )
        if code in seen:
            raise TsCommentFetcherError(f"千股千评 {day_str} 证券代码重复: {code}")
        seen.add(code)
        trade_date = str(row.get("TRADE_DATE") or "")[:10]
        if trade_date != day_str:
            raise TsCommentFetcherError(
                f"千股千评 {day_str} 第{index}行 TRADE_DATE={trade_date!r} 与请求日不符"
                "（禁止把其他日快照贴到请求日）"
            )
        out.append(
            {
                "日期": day_str,
                "代码": code,
                "名称": _s(row.get("SECURITY_NAME_ABBR")),
                "fields": _row_fields(row),
                "source": "ts_comment",
            }
        )
    return out


def fetch_ts_comment(day: _dt.date) -> list[dict[str, Any]]:
    """千股千评全市场截面（TRADE_DATE == day）→ 每股票一条 raw.

    **分页拉全**：以首页 result.pages 为准逐页取；页间 pages/count 漂移、中途空页、
    末尾行数不符都判失败。**行数自检**：0 行或 < 4,000 行一律抛错。
    **字段契约**：FIELD_SPECS 任一字段整列缺失即 schema 漂移抛错；单行 null 不落该键。
    调用侧（run_batch）按"上一已结束交易日"取，因为上游 16:30 才更新当日快照。
    """
    if isinstance(day, _dt.datetime) or not isinstance(day, _dt.date):
        # datetime 是 date 的子类，但 isoformat 带时刻会让 TRADE_DATE 等值过滤失效
        raise TsCommentFetcherError(f"day 必须是 datetime.date: {type(day).__name__}")
    session = _new_session()
    try:
        first_rows, pages, count = _fetch_page(session, day, 1)
        if pages is None or pages < 1:
            raise TsCommentFetcherError(
                f"千股千评 {day.isoformat()} 首页缺 result.pages（无法证明已取全）"
            )
        if pages > MAX_PAGES:
            raise TsCommentFetcherError(
                f"千股千评 {day.isoformat()} 声明 {pages} 页 > 安全阀 {MAX_PAGES} 页"
            )
        if count is not None and count > MAX_PAGES * PAGE_SIZE:
            raise TsCommentFetcherError(
                f"千股千评 {day.isoformat()} 声明 {count} 行 > 安全阀 {MAX_PAGES * PAGE_SIZE} 行"
            )
        if not first_rows:
            raise TsCommentFetcherError(
                f"千股千评 {day.isoformat()} 返回 0 行（非交易日/尚未更新/上游变更）"
            )
        rows: list[dict[str, Any]] = list(first_rows)
        for page in range(2, pages + 1):
            page_rows, page_pages, page_count = _fetch_page(session, day, page)
            if page_pages is not None and page_pages != pages:
                raise TsCommentFetcherError(
                    f"千股千评 {day.isoformat()} 第{page}页声明页数 {page_pages} 漂移"
                    f"（首页 {pages}）"
                )
            if page_count is not None and count is not None and page_count != count:
                raise TsCommentFetcherError(
                    f"千股千评 {day.isoformat()} 第{page}页声明条数 {page_count} 漂移"
                    f"（首页 {count}）"
                )
            if not page_rows:
                raise TsCommentFetcherError(
                    f"千股千评 {day.isoformat()} 第{page}/{pages}页为空（声明还有页）"
                )
            rows.extend(page_rows)
    finally:
        close = getattr(session, "close", None)
        if callable(close):
            close()
    logger.info("千股千评 %s 取全 %d 行 / %d 页", day.isoformat(), len(rows), pages)
    return _normalize_rows(rows, day, count)
