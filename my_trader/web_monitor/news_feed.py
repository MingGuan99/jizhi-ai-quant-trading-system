"""资讯 RSS 拉取器（stdlib only，零第三方依赖）

支持 RSS 2.0 + Atom 1.0 两种主流格式；解析失败的 feed 静默跳过，
不会让单一坏源拖垮整个 /api/news 接口。

调用方式：
    >>> items = await fetch_all(["http://feed1...", "http://feed2..."])
    >>> [item['title'] for item in items[:5]]

字段映射到前端 NewsItem：
    title / url / source / ts / category / summary / importance / symbols
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.parse import urlparse
from urllib.request import Request, urlopen

try:
    from defusedxml.ElementTree import fromstring as _safe_fromstring
except ImportError:
    from xml.etree.ElementTree import TreeBuilder as _TreeBuilder
    from xml.parsers import expat as _expat_mod

    def _safe_fromstring(data: str | bytes) -> Any:
        builder = _TreeBuilder()
        p = _expat_mod.ParserCreate()

        def _reject_dtd(*_a: Any, **_kw: Any) -> None:
            raise ValueError("DTD not allowed for security reasons")

        p.StartDoctypeDeclHandler = _reject_dtd
        p.StartElementHandler = builder.start
        p.EndElementHandler = builder.end
        p.CharacterDataHandler = builder.data
        p.Parse(data)
        return builder.close()


from xml.etree import ElementTree as ET
from my_trader_pkg.common.tz_utils import parse_iso_cn

logger = logging.getLogger(__name__)

USER_AGENT = "huaxin-trader/0.1 (+news-feed)"
NS_ATOM = "{http://www.w3.org/2005/Atom}"


def _normalize_ts(raw: str | None) -> int:
    if not raw:
        return int(time.time() * 1000)
    raw = raw.strip()
    try:
        # RFC822 (RSS pubDate)
        dt = parsedate_to_datetime(raw)
        if dt is not None:
            return int(dt.timestamp() * 1000)
    except (TypeError, ValueError):
        logger.debug("RSS pubDate 解析失败，继续尝试 ISO 8601 回退: %r", raw, exc_info=True)
        pass
    # ISO 8601 (Atom updated)
    try:
        iso_dt = parse_iso_cn(raw)
        if iso_dt is not None:
            return int(iso_dt.timestamp() * 1000)
    except (ValueError, OverflowError, OSError) as exc:
        logger.debug("日期超出可表示范围，回退到当前时间: %s", exc)
    return int(time.time() * 1000)


_HTML_TAG = re.compile(r"<[^>]+>")
_WS = re.compile(r"\s+")


def _strip_html(s: str | None) -> str:
    if not s:
        return ""
    cleaned = _HTML_TAG.sub(" ", s)
    return _WS.sub(" ", cleaned).strip()


def _safe_url(link: str | None) -> str:
    """RSS/Atom 的 <link> 是源站可控的远程不可信内容。只放行 http/https,其余
    (javascript:/data: 等)降级为空串 —— XSS 纵深防御,后端展示层不向前端透传危险
    scheme(前端 safeHref R37-01 已有同类防护,此处为后端兜底)。"""
    if not link:
        return ""
    s = link.strip()
    low = s.lower()
    if low.startswith(("http://", "https://")):
        return s
    return ""


_SYMBOL_RE = re.compile(r"\b(\d{6})\.(SH|SZ|BJ)\b|\b([A-Z]{2,5})\b")


def _extract_symbols(text: str) -> list[str]:
    if not text:
        return []
    out: set[str] = set()
    for m in _SYMBOL_RE.finditer(text):
        if m.group(1):
            out.add(f"{m.group(1)}.{m.group(2)}")
    return sorted(out)[:5]


def _classify(title: str, link: str) -> str:
    t = title.lower()
    if any(k in t for k in ("公告", "announcement", "report")):
        return "announcement"
    if any(k in t for k in ("calendar", "经济日历", "议息", "fomc", "议息会议", "数据公布")):
        return "calendar"
    return "news"


def _parse_rss(root: ET.Element, source: str) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    channel = root.find("channel")
    if channel is None:
        return out
    src_name = (channel.findtext("title") or source).strip() or source
    for item in channel.findall("item"):
        title = (item.findtext("title") or "").strip()
        link = _safe_url((item.findtext("link") or "").strip())
        pub = item.findtext("pubDate")
        desc = item.findtext("description") or ""
        if not title:
            continue
        out.append(
            {
                "id": link or f"{src_name}::{title[:60]}",
                "title": title,
                "url": link,
                "source": src_name,
                "ts": _normalize_ts(pub),
                "category": _classify(title, link),
                "summary": _strip_html(desc)[:300],
                "symbols": _extract_symbols(title + " " + desc),
                "importance": 1,
            }
        )
    return out


def _parse_atom(root: ET.Element, source: str) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    src_name = (root.findtext(f"{NS_ATOM}title") or source).strip() or source
    for entry in root.findall(f"{NS_ATOM}entry"):
        title = (entry.findtext(f"{NS_ATOM}title") or "").strip()
        link_el = entry.find(f"{NS_ATOM}link")
        link = _safe_url(link_el.get("href", "") if link_el is not None else "")
        ts = entry.findtext(f"{NS_ATOM}updated") or entry.findtext(f"{NS_ATOM}published")
        summary = entry.findtext(f"{NS_ATOM}summary") or entry.findtext(f"{NS_ATOM}content") or ""
        if not title:
            continue
        out.append(
            {
                "id": link or f"{src_name}::{title[:60]}",
                "title": title,
                "url": link,
                "source": src_name,
                "ts": _normalize_ts(ts),
                "category": _classify(title, link),
                "summary": _strip_html(summary)[:300],
                "symbols": _extract_symbols(title + " " + summary),
                "importance": 1,
            }
        )
    return out


def _fetch_one_sync(url: str, timeout: int) -> list[dict[str, Any]]:
    try:
        req = Request(
            url,
            headers={
                "User-Agent": USER_AGENT,
                "Accept": "application/rss+xml, application/atom+xml, application/xml;q=0.9, */*;q=0.8",
            },
        )
        with urlopen(req, timeout=timeout) as resp:
            data = resp.read()
        if not data:
            return []
        root = _safe_fromstring(data)
    except (ET.ParseError, OSError, ValueError) as e:
        logger.warning(f"news_feed: 拉取/解析失败 {url}: {type(e).__name__}: {e}")
        return []
    except Exception as e:  # 兜底
        logger.warning(f"news_feed: 未知错误 {url}: {e}")
        return []

    src = urlparse(url).netloc or url
    tag = root.tag.lower()
    if tag.endswith("rss") or tag == "rss":
        return _parse_rss(root, src)
    if tag.endswith("feed"):
        return _parse_atom(root, src)
    # 部分源根节点直接是 channel
    if tag.endswith("channel"):
        synthetic = ET.Element("rss")
        synthetic.append(root)
        return _parse_rss(synthetic, src)
    return []


async def fetch_all(
    urls: list[str], *, max_items: int = 100, timeout: int = 5
) -> list[dict[str, Any]]:
    """并发拉取所有源，按时间倒序、按 id 去重。

    用 ``asyncio.to_thread`` 把阻塞 I/O 转到线程池，避免阻塞事件循环。
    """
    if not urls:
        return []
    tasks = [asyncio.to_thread(_fetch_one_sync, url, timeout) for url in urls]
    results = await asyncio.gather(*tasks, return_exceptions=True)
    merged: dict[str, dict[str, Any]] = {}
    for r in results:
        # gather(return_exceptions=True) 可能返回 BaseException 子类 —— 注意
        # asyncio.CancelledError 自 3.8 起是 BaseException 而非 Exception, 用
        # isinstance(r, Exception) 会漏过它 → 后面 `for item in r` 迭代异常对象崩。
        if isinstance(r, BaseException):
            logger.warning(f"news_feed: 任务异常 {r!r}")
            continue
        for item in r:
            key = item["id"]
            if key not in merged or item["ts"] > merged[key]["ts"]:
                merged[key] = item
    items = sorted(merged.values(), key=lambda x: x["ts"], reverse=True)
    return items[:max_items]
