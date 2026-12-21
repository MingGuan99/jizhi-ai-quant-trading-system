"""央视网滚动快讯通道 (权威媒体滚动流, authority=1.0) — 2026-09-12 接入.

端点 (news.cctv.com CMS 数据接口, JSONP):
``https://news.cctv.com/2019/07/gaiban/cmsdatainterface/page/news_<page>.jsonp``
形态 ``news({"data":{"total":…,"list":[…]}})``; 每页 80 条, 分页连续
(实测 page1 最新 → page3 回溯约两日), 实测字段: title / brief / url /
keywords / **focus_date (秒级 "YYYY-MM-DD HH:MM:SS", CN 本地)**。

定位: 权威媒体滚动快讯, 与 xinhua_roll (news.cn 首页要闻) 并列的**双权威
通道**。核心优势 = **秒级发布时间** (网页列表页多为日粒度), 可作 PIT /
事件研究的精确时点; 条目含 brief 摘要, 优于纯标题源。

失败契约 (与 fetchers_xinhua 同族): 网络失败、JSONP 解析失败、首页解析 0 条
均**上抛**, 由调用方记 source_health 红 —— 静默返回 [] 会被记成「健康但
0 行」假绿。该站与 news.cn 同源架构, 实测存在偶发 TLS 断流 → 传输层失败
短重试, 解析类失败不重试 (立即暴露页面改版)。

环境坑 (2026-11-23 本机实测): 本机 ``NO_PROXY`` 含 ``[::1]``, httpx 0.28.1 在
``trust_env=True`` 下把它当 URLPattern 解析, 构造 Client 即抛
``InvalidURL: Invalid port: ':1]'`` (此时上游页面本身 200/正常, 与站点无关)。
故抓取显式 ``trust_env=False`` 直连, 不读环境代理/证书; 勿改回默认 True
(同族修复与说明见 ``fetchers_em724``)。
"""

from __future__ import annotations

import datetime as _dt
import json as _json
import logging
import re
import time
from typing import Any

import httpx

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.collect_expected import listing_entry

logger = logging.getLogger("intel.fetchers_cctv_roll")

_CCTV_URL = "https://news.cctv.com/2019/07/gaiban/cmsdatainterface/page/news_{page}.jsonp"
_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)
_CCTV_RETRIES = 3
_CCTV_RETRY_BACKOFF_S = 1.0
_XH_MAX_TITLE = 100
_XH_MAX_CONTENT = 800
_JSONP_RE = re.compile(r"\((.*)\)\s*;?\s*$", re.S)

#: 央视网滚动流实测可达深度 (自然日): 2026-11-23 探针 page1 覆盖 11-22 20:58
#: → 11-23 17:07; page4 已到 11-20 19:30; page7 只余 20 条 (11-19 13:22),
#: page8+ 404 ⇒ 约 4 天。回补入口据此设深度闸, 早于该窗口直接拒绝, 不白翻。
CCTV_ROLL_REACH_DAYS = 4


def _fetch_page_jsonp(page: int) -> dict[str, Any]:
    """抓单页 JSONP 并解析为 dict; 传输层失败短重试后上抛."""
    url = _CCTV_URL.format(page=page)
    last_err: Exception | None = None
    for attempt in range(1, _CCTV_RETRIES + 1):
        try:
            resp = httpx.get(
                url,
                headers={"User-Agent": _UA, "Referer": "https://news.cctv.com/"},
                timeout=15,
                follow_redirects=True,
                # 不读环境代理/证书: NO_PROXY 含 "[::1]" 时 httpx 0.28.1 构造
                # Client 即抛 InvalidURL (见模块 docstring「环境坑」), 频道站直连即可。
                trust_env=False,
            )
            resp.raise_for_status()
            text = resp.content.decode("utf-8", errors="replace")
            match = _JSONP_RE.search(text)
            if match is None:
                raise ValueError("JSONP 包装缺失 (疑似页面改版)")
            data = _json.loads(match.group(1))
            if not isinstance(data, dict):
                raise ValueError(f"JSONP 载荷非对象: {type(data).__name__}")
            return data
        except Exception as e:  # 统一短重试, 耗尽后上抛
            last_err = e
            logger.warning(
                "央视网滚动流抓取失败 (page=%d, 第 %d/%d 次): %s", page, attempt, _CCTV_RETRIES, e
            )
            if attempt < _CCTV_RETRIES:
                time.sleep(_CCTV_RETRY_BACKOFF_S * attempt)
    raise RuntimeError(
        f"央视网滚动流抓取失败 (page={page}, {_CCTV_RETRIES} 次重试耗尽): {last_err}"
    ) from last_err


def fetch_cctv_roll(
    until: _dt.date,
    *,
    since: _dt.datetime | None = None,
    max_pages: int = 1,
    page_size: int = 80,
    expected_sink: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """央视网滚动快讯直连 (单次最多 ``page_size × max_pages`` 条).

    ``focus_date`` 晚于 ``until`` 的条目过滤掉 (历史回放防未来数据泄漏);
    同 URL 去重。live 链每 3 分钟一轮 → 默认 1 页 (80 条, 覆盖当日) 足够;
    回填/批路径可调大 ``max_pages``。

    ``since`` 非空 = 历史窗口回补 (2026-11-23): 翻页从最新页开始, 早于
    ``since`` 的条目即窗口下界 (排序倒序 ⇒ 后续条目更早, 直接收口)。历史日
    翻页会先遇到大量「晚于 until」的未来条目 —— 必须继续翻, 不得因
    ``page_new == 0`` 误判空翻 (旧实现即此坑, 历史 until 恒返 0 条/0 页)。
    翻页封顶或空页仍未触达下界时, 返回已收条目, 由回补侧按 notes 染红。

    ``expected_sink`` 非 None 时 (2026-10-15 应采条目观测面): 把**本轮扫描到的每条
    列表页条目** (含被标题/URL 缺失、同 URL 重复、``focus_date`` 缺失、未来日过滤
    挡掉的) 以 ``collect_expected.listing_entry`` 的形状 append。时间语义 = 站方
    ``focus_date`` 秒级发布时间 ⇒ ``minute``; 缺失 ⇒ 无可用时间记 ``none``
    (绝不用采集时刻冒充源侧发布时间)。
    """
    limit = max(1, page_size * max_pages)
    lower_bound = (
        since.astimezone(CN_TZ)
        if since is not None and since.tzinfo is not None
        else since.replace(tzinfo=CN_TZ)
        if since is not None
        else None
    )
    until_ts = _dt.datetime.combine(until, _dt.time(23, 59, 59), tzinfo=CN_TZ)
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for page in range(1, max_pages + 1):
        data = _fetch_page_jsonp(page)
        items = (data.get("data") or {}).get("list") or []
        if not items:
            break
        page_new = 0
        page_future = 0
        for it in items:
            if not isinstance(it, dict):
                continue
            title = str(it.get("title") or "").strip()
            url = str(it.get("url") or "").strip()
            if not title and not url:
                continue  # 无题无键 = 非条目
            pub = _parse_focus_date(it.get("focus_date"))
            # 过滤原因 (与既有判据同序同名, 只额外留痕, 不改过滤结果)
            note = ""
            if not title or not url:
                note = "filtered:parse"
            elif url in seen:
                note = "filtered:dup"
            elif pub is None:
                note = "filtered:no_time"
            elif pub > until_ts:
                note = "filtered:window"
                page_future += 1
            elif lower_bound is not None and pub < lower_bound:
                note = "filtered:window"
            if expected_sink is not None:
                expected_sink.append(
                    listing_entry(
                        url=url,
                        title=title[:_XH_MAX_TITLE],
                        listed_at=pub.isoformat(timespec="seconds") if pub is not None else "",
                        eligible=not note,
                        note=note,
                        extra={"page": page},
                    )
                )
            if note or pub is None:
                # ``pub is None`` 必已在上面判成 ``filtered:no_time``; 并列写是为把
                # 类型收窄到 datetime (note 变量不参与 mypy 收窄), 不改变过滤结果。
                continue
            seen.add(url)
            page_new += 1
            out.append(
                {
                    "url": url[:300],
                    "title": title[:_XH_MAX_TITLE],
                    "content": str(it.get("brief") or "")[:_XH_MAX_CONTENT],
                    "publish_date": pub.date().isoformat(),
                    "published_at": pub.isoformat(timespec="seconds"),
                    "symbols": [],
                    "author": "央视网",
                    "doc_type": "flash",  # 滚动快讯流
                    "_src": "cctv_roll",  # 显式源标记 (live_scan _make_rec 权威)
                }
            )
            if len(out) >= limit:
                break
        if page_new == 0 and page_future == 0:
            break
        if len(out) >= limit:
            break
    if not out:
        raise RuntimeError("央视网滚动流解析 0 条 (疑似页面改版/风控), 整路失败上抛")
    logger.info("央视网滚动快讯: %d 条", len(out))
    return out


def fetch_cctv_backfill(
    since: _dt.date, until: _dt.date, notes: list[str] | None = None
) -> list[dict[str, Any]]:
    """cctv_roll L2 回补适配 (2026-11-23): 深度闸 + 未来页继续翻 + 未触底留痕."""
    from my_trader_pkg.common.tz_utils import now_cn

    reach_start = now_cn().date() - _dt.timedelta(days=int(CCTV_ROLL_REACH_DAYS))
    if since < reach_start:
        raise RuntimeError(
            f"cctv_roll 回补窗口起点 {since} 早于该源实测可达深度 "
            f"({CCTV_ROLL_REACH_DAYS} 自然日, 最早 {reach_start}) —— 拒绝回补"
        )
    days = (until - since).days + 1
    rows = fetch_cctv_roll(
        until,
        since=_dt.datetime.combine(since, _dt.time.min),
        max_pages=min(20, max(8, days * 2 + 4)),
    )
    if notes is not None and rows:
        dates = []
        bad = 0
        for row in rows:
            try:
                dates.append(_dt.date.fromisoformat(str(row.get("publish_date") or "")[:10]))
            except ValueError:
                bad += 1
                continue
        if bad:
            logger.warning("cctv_roll 回补 %d 条 publish_date 不可解析, 已跳过", bad)
        if dates and min(dates) > since:
            notes.append(
                f"cctv_roll 未翻到窗口起点 {since} (最早 {min(dates)}) —— "
                "翻页深度不足, 不得当作完整窗口"[:160]
            )
    return rows


def _parse_focus_date(value: Any) -> _dt.datetime | None:
    """``"YYYY-MM-DD HH:MM:SS"`` (CN 本地裸串) → aware datetime; 解析失败 None."""
    if not value:
        return None
    try:
        dt = _dt.datetime.fromisoformat(str(value).strip().replace(" ", "T"))
    except ValueError:
        return None
    # 央视 CMS 裸串即 CN 本地时间 → 显式补 CN 时区 (DTZ 合规: 非隐式本地化)
    return dt.replace(tzinfo=CN_TZ) if dt.tzinfo is None else dt


__all__ = ["fetch_cctv_roll"]
