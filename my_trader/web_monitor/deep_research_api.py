"""深度资讯 API 拉取器 — 东方财富免费公开接口（stdlib only，零第三方依赖）

数据来源说明：
    所有接口均为东方财富数据中心公开 JSONP/JSON 接口，不需要 API Key。
    以下接口在公开网络中广泛使用（同花顺、雪球等均有类似接口），
    本模块仅做只读数据拉取（进程内缓存由上层路由 extras.py 的 _DEEP_CACHE 承担）。

接口清单：
    1. 研报 (Research Reports)  — RPT_LITERATURE_RESEARCHREPORT
    2. 龙虎榜 (Dragon-Tiger List) — RPT_DAILY_BILLBOARDTRADING
    3. 机构调研 (Institutional Survey) — RPT_ORG_SURVEY

调用方式：
    >>> items = await fetch_research_reports(page_size=20)
    >>> [item['title'] for item in items[:5]]
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from typing import Any
from urllib.parse import urlencode, urlparse
from urllib.request import Request, urlopen
from my_trader_pkg.common.tz_utils import CN_TZ

logger = logging.getLogger(__name__)

USER_AGENT = "huaxin-trader/0.1 (+deep-research)"
EASTMONEY_DATACENTER = "https://datacenter.eastmoney.com/securities/api/data/v1/get"
_TIMEOUT_SEC = 10

_SRC_NAMES = {
    "RPT_LITERATURE_RESEARCHREPORT": "东方财富研报",
    "RPT_DAILY_BILLBOARDTRADING": "东方财富龙虎榜",
    "RPT_ORG_SURVEY": "东方财富机构调研",
}


def _xt_symbol(stock_code: str) -> str:
    """6 位代码 → ``600000.SH`` / ``920001.BJ``；委托 ``route_plain_to_xt_symbol``。"""
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

    return route_plain_to_xt_symbol(stock_code) or ""


def _infer_exchange(stock_code: str) -> str:
    """按代码段推断交易所后缀。920 先于 9XX→SH，禁止再抄 6→SH。"""
    sym = _xt_symbol(stock_code)
    if "." not in sym:
        return ""
    return sym.rsplit(".", 1)[-1]


def _build_datacenter_url(
    report_name: str,
    columns: str,
    page_size: int,
    page_number: int = 1,
    extra_filters: str = "",
    sort: str = "",
) -> str:
    params: dict[str, Any] = {
        "reportName": report_name,
        "columns": columns,
        "pageSize": page_size,
        "pageNumber": page_number,
        "sortTypes": sort or "-1",
    }
    if extra_filters:
        params["filter"] = extra_filters
    return f"{EASTMONEY_DATACENTER}?{urlencode(params)}"


def _fetch_json_sync(url: str, timeout: int = _TIMEOUT_SEC) -> dict[str, Any] | None:
    try:
        req = Request(
            url,
            headers={
                "User-Agent": USER_AGENT,
                "Accept": "application/json, */*;q=0.8",
                "Referer": "https://data.eastmoney.com/",
            },
        )
        with urlopen(req, timeout=timeout) as resp:
            data = resp.read()
        if not data:
            return None
        text = data.decode("utf-8", errors="replace")
        return json.loads(text)
    except (OSError, json.JSONDecodeError, ValueError) as e:
        logger.warning(
            f"deep_research: 拉取/解析失败 {urlparse(url).path}: {type(e).__name__}: {e}"
        )
        return None
    except Exception as e:
        logger.warning(f"deep_research: 未知错误 {urlparse(url).path}: {e}")
        return None


_HTML_TAG = re.compile(r"<[^>]+>")
_WS = re.compile(r"\s+")


def _strip_html(s: str | None) -> str:
    if not s:
        return ""
    cleaned = _HTML_TAG.sub(" ", s)
    return _WS.sub(" ", cleaned).strip()


# ═══════════════════════════════════════════════════════════════
# 1. 研报 (Research Reports)
# ═══════════════════════════════════════════════════════════════

_RESEARCH_COLUMNS = "ALL"


def _parse_research_report(item: dict[str, Any]) -> dict[str, Any] | None:
    title = (item.get("TITLE") or "").strip()
    if not title:
        return None
    stock_name = (item.get("SECURITY_NAME_ABBR") or "").strip()
    stock_code = (item.get("SECURITY_CODE") or "").strip()
    org_name = (item.get("ORG_NAME_ABBR") or "").strip()
    rating = (item.get("RATING") or "").strip()
    publish_date = (item.get("PUBLISHDATE") or "").strip()
    summary_text = (item.get("SUMMARY") or "").strip()

    symbol = _xt_symbol(stock_code) if stock_code else ""
    ts = 0
    if publish_date:
        try:
            from datetime import datetime

            ts = int(
                datetime.strptime(publish_date, "%Y-%m-%d %H:%M:%S")
                .replace(tzinfo=CN_TZ)
                .timestamp()
                * 1000
            )
        except (ValueError, TypeError):
            try:
                ts = int(
                    datetime.strptime(publish_date, "%Y-%m-%d").replace(tzinfo=CN_TZ).timestamp()
                    * 1000
                )
            except (ValueError, TypeError):
                ts = int(time.time() * 1000)
    else:
        ts = int(time.time() * 1000)

    item_id = item.get("ID") or f"report::{title[:50]}"
    return {
        "id": f"report-{item_id}",
        "title": title,
        "source": f"{org_name}" if org_name else "东方财富研报",
        "ts": ts,
        "category": "research_report",
        "symbols": [symbol] if stock_code else [],
        "summary": _strip_html(summary_text)[:400],
        "rating": rating,
        "stock_name": stock_name,
        "stock_code": stock_code,
        "org_name": org_name,
        "importance": 2,
    }


async def fetch_research_reports(
    page_size: int = 20, timeout: int = _TIMEOUT_SEC
) -> list[dict[str, Any]]:
    url = _build_datacenter_url(
        report_name="RPT_LITERATURE_RESEARCHREPORT",
        columns="ALL",
        page_size=page_size,
        sort="-1",
    )
    resp = await asyncio.to_thread(_fetch_json_sync, url, timeout)
    if resp is None or not resp.get("success"):
        return []
    data = resp.get("result", {}).get("data") or []
    items: list[dict[str, Any]] = []
    for d in data:
        parsed = _parse_research_report(d)
        if parsed:
            items.append(parsed)
    return items


# ═══════════════════════════════════════════════════════════════
# 2. 龙虎榜 (Dragon-Tiger List)
# ═══════════════════════════════════════════════════════════════

# 使用东方财富 push2 接口，比 datacenter 接口更稳定
_DRAGON_TIGER_URL = "https://push2.eastmoney.com/api/qt/clt/get"

_DT_FIELDS = (
    "f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f11,f12,f13,f14,f15,f16,f17,"
    "f18,f19,f20,f21,f22,f23,f24,f25,f26,f27,f28,f29,f30,f31,f32,"
    "f33,f34,f35,f36,f37,f38,f39,f40,f41,f42,f43,f44,f45,f46,f47,"
    "f48,f49,f50,f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61,f62,"
    "f63,f64,f65,f66,f67,f68,f69,f70,f71,f72,f73,f74,f75,f76,f77,"
    "f78,f79,f80,f81,f82,f83,f84,f85,f86,f87,f88,f89,f90,f91,f92,"
    "f93,f94,f95,f96,f97,f98,f99,f100,f101,f102,f103,f104,f105,f106"
)

# 字段索引 (f1-based → field name):
# f3  = 收盘价
# f4  = 涨跌幅
# f8  = 龙虎榜净买额(万)
# f9  = 龙虎榜买入额(万)
# f10 = 龙虎榜卖出额(万)
# f12 = 股票代码
# f14 = 股票名称
# f40 = 上榜原因
# f43 = 解读


def _build_dragon_tiger_url(page: int = 1, page_size: int = 30) -> str:
    params = {
        "fid": "f8",
        "po": "1",
        "p": page,
        "pz": page_size,
        "pn": page,
        "np": 1,
        "fltt": "2",
        "invt": "2",
        "fields": _DT_FIELDS,
        "fs": "m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23",
        "cb": "",
    }
    return f"{_DRAGON_TIGER_URL}?{urlencode(params)}"


def _parse_dragon_tiger(item: dict[str, Any], rank: int) -> dict[str, Any] | None:
    stock_code = (item.get("f12") or "").strip()
    stock_name = (item.get("f14") or "").strip()
    if not stock_code:
        return None

    close_price = item.get("f3")
    change_pct = item.get("f4")
    net_buy = item.get("f8")
    total_buy = item.get("f9")
    total_sell = item.get("f10")
    reason = (item.get("f40") or "").strip()
    interpretation = (item.get("f43") or "").strip()

    xt_sym = _xt_symbol(stock_code)

    title = f"{stock_name}({stock_code}) 龙虎榜"
    if reason:
        title += f" - {reason}"

    summary_parts = []
    if net_buy is not None and net_buy != "-":
        try:
            nb = float(net_buy) / 10000
            direction = "净买入" if nb >= 0 else "净卖出"
            summary_parts.append(f"{direction} {abs(nb):.2f} 亿")
        except (ValueError, TypeError):
            logger.debug("龙虎榜净买入额解析失败，按缺少该摘要项处理: %r", net_buy, exc_info=True)
            pass
    if total_buy is not None and total_buy != "-":
        try:
            tb = float(total_buy) / 10000
            summary_parts.append(f"买入 {tb:.2f} 亿")
        except (ValueError, TypeError):
            logger.debug("龙虎榜买入额解析失败，按缺少该摘要项处理: %r", total_buy, exc_info=True)
            pass
    if total_sell is not None and total_sell != "-":
        try:
            ts_val = float(total_sell) / 10000
            summary_parts.append(f"卖出 {ts_val:.2f} 亿")
        except (ValueError, TypeError):
            logger.debug("龙虎榜卖出额解析失败，按缺少该摘要项处理: %r", total_sell, exc_info=True)
            pass
    if change_pct is not None and change_pct != "-":
        summary_parts.append(f"涨跌幅 {change_pct}%")
    if interpretation:
        summary_parts.append(_strip_html(interpretation)[:200])

    return {
        "id": f"dt-{stock_code}-{rank}",
        "title": title,
        "source": "东方财富龙虎榜",
        "ts": int(time.time() * 1000),
        "category": "dragon_tiger",
        "symbols": [xt_sym] if xt_sym else [],
        "summary": " | ".join(summary_parts) if summary_parts else "",
        "stock_name": stock_name,
        "stock_code": stock_code,
        "close_price": close_price,
        "change_pct": change_pct,
        "net_buy": net_buy,
        "total_buy": total_buy,
        "total_sell": total_sell,
        "reason": reason,
        "importance": 3,
    }


async def fetch_dragon_tiger(
    page_size: int = 30, timeout: int = _TIMEOUT_SEC
) -> list[dict[str, Any]]:
    url = _build_dragon_tiger_url(page=1, page_size=page_size)
    resp = await asyncio.to_thread(_fetch_json_sync, url, timeout)
    if resp is None:
        return []
    data = resp.get("data", {})
    if not data:
        return []
    diff_list = data.get("diff") or []
    items: list[dict[str, Any]] = []
    for i, d in enumerate(diff_list):
        parsed = _parse_dragon_tiger(d, i + 1)
        if parsed:
            items.append(parsed)
    return items


# ═══════════════════════════════════════════════════════════════
# 3. 机构调研 (Institutional Survey)
# ═══════════════════════════════════════════════════════════════


def _parse_institutional_survey(item: dict[str, Any]) -> dict[str, Any] | None:
    stock_name = (item.get("SECURITY_NAME_ABBR") or "").strip()
    stock_code = (item.get("SECURITY_CODE") or "").strip()
    if not stock_name:
        return None

    org_count = item.get("RECEPTIONIST_NUM")
    survey_date = (item.get("SURVEYDATE") or "").strip()
    org_name = (item.get("ORGNAME") or "").strip()
    survey_place = (item.get("SURVEYPLACE") or "").strip()
    content = (item.get("CONTENT") or "").strip()

    title = f"{stock_name}({stock_code}) 机构调研"
    if org_name:
        title += f" - {org_name}"
    summary_parts = []
    if org_count is not None:
        summary_parts.append(f"接待 {org_count} 家机构")
    if survey_place:
        summary_parts.append(f"地点: {survey_place}")
    if content:
        summary_parts.append(_strip_html(content)[:200])

    ts = 0
    if survey_date:
        try:
            from datetime import datetime

            ts = int(
                datetime.strptime(survey_date, "%Y-%m-%d").replace(tzinfo=CN_TZ).timestamp() * 1000
            )
        except (ValueError, TypeError):
            ts = int(time.time() * 1000)
    else:
        ts = int(time.time() * 1000)

    item_id = item.get("ID") or f"survey::{title[:50]}"
    xt_sym = _xt_symbol(stock_code) if stock_code else ""
    return {
        "id": f"survey-{item_id}",
        "title": title,
        "source": "东方财富机构调研",
        "ts": ts,
        "category": "institutional_survey",
        "symbols": [xt_sym] if xt_sym else [],
        "summary": " | ".join(summary_parts) if summary_parts else "",
        "stock_name": stock_name,
        "stock_code": stock_code,
        "org_count": org_count,
        "org_name": org_name,
        "survey_date": survey_date,
        "survey_place": survey_place,
        "importance": 2,
    }


async def fetch_institutional_survey(
    page_size: int = 20, timeout: int = _TIMEOUT_SEC
) -> list[dict[str, Any]]:
    url = _build_datacenter_url(
        report_name="RPT_ORG_SURVEY",
        columns="ALL",
        page_size=page_size,
        sort="-1",
    )
    resp = await asyncio.to_thread(_fetch_json_sync, url, timeout)
    if resp is None or not resp.get("success"):
        return []
    data = resp.get("result", {}).get("data") or []
    items: list[dict[str, Any]] = []
    for d in data:
        parsed = _parse_institutional_survey(d)
        if parsed:
            items.append(parsed)
    return items
