"""欧美要闻中文通道 (2026-11-25 接入) — 两个独立源, 共用一套 RSS 抓取/归一件.

为什么要这一路
==============
欧美市场/宏观/央行/产业消息多在北京时间夜间发布 (欧洲盘 15:00-24:00, 美股 21:30-04:00),
国内二手聚合 (金十/华尔街见闻/新浪) 常滞后数分钟到数小时, 隔夜消息更要等到次日早盘
媒体整理。本模块直取欧美机构自家的中文站 RSS —— 欧美来源、中文优先、免费免鉴权。

源 ① ``investing_cn`` 英为财情欧美要闻 (直连)
==============================================
- Investing.com 官方中文版, 欧美原稿站内**分钟级**译成中文; 境内可直连;
- 端点 ``https://cn.investing.com/rss/news_<频道>.rss`` (RSS 2.0, 每频道最新 10 条);
- ``pubDate`` 形态 ``YYYY-MM-DD HH:MM:SS`` 为 **UTC 墙钟** (2026-11-25 探针: 现在 09:21Z,
  股票频道最新条目 08:58:36 ⇒ 差 23 分钟; 按北京时间解读则差 8 小时以上, 与 6 分钟内
  10 条的股票流节奏不符) ⇒ 换算北京时间即分钟级 PIT;
- 只收重要频道: 285 财经要闻头条 / 14 宏观与市场 / 95 经济指标 / 1 外汇 / 11 期货与大宗。
  不收 25 个股异动 / 357 内幕交易 / 1061 评级 / 1064 SEC 文件 / 1065 站方推广 / 301 加密
  —— 单家海外公司琐碎条目对 A 股题材几乎无映射, 只挤占 live 单轮 ``_MAX_PER_RUN`` 预算;
- 站方付费产品推广条 (「4折！黑色星期五特惠…InvestingPro」) 混入头条频道 ⇒ 过滤。

源 ② ``overseas_media_cn`` 欧美媒体中文网 (经本机代理)
========================================================
- 德国之声经济频道 / 纽约时报中文网 / BBC 中文 / 法广中文 的公开 RSS;
- 这几家境内常不可直连 ⇒ **显式走本机代理** (``MT_INTEL_OVERSEAS_PROXY``, 缺省
  ``http://127.0.0.1:7897`` = 本机 Clash 混合端口, 见规则 ``proxy_sakuracat_sg.md``;
  设 ``direct`` 则直连)。live 入口 ``_prepare_network_env`` 会清进程代理 env 并设
  ``NO_PROXY=*``, 故代理只经 httpx 的 ``proxy=`` 显式传入 (``trust_env=False``), 不受
  进程环境影响, 也不改变其他源「一律直连」的既有口径;
- 综合频道时政占比高 ⇒ 除德国之声经济频道外, 按**财经相关度关键词**过滤 (简繁两写:
  BBC 现只提供繁体 feed, 简体地址 301 到繁体), 不相关条目标 ``filtered:off_topic``;
- 2026-11-25 探针: 4 路经代理均 200, 时间均为秒级且带时区 (RFC822 / ISO-8601 Z)。

两源共同: 只收近 ``_MAX_AGE_DAYS`` 天条目 (RSS 常挂数周旧文, 首轮会成批灌入旧闻);
跨 feed 同 URL 去重; 每条带显式源标记 ``_src`` (live_scan ``_make_rec`` 权威)。

评估过未接的候选
================
- FT中文网 RSS: 可直连, 但 ``pubDate`` 只到日 (统一 16:00 GMT) 且排序滞后数日;
- 路透中文已停站, 华尔街日报中文/彭博需付费 —— 不满足「免费」。

失败契约 (与 fetchers_xinhua / fetchers_cctv_roll 同族)
=======================================================
单 feed 失败只降级该 feed; **全部 feed 失败**或**可用 0 条**一律上抛, 由调用方记
source_health 红 —— 静默返回 [] 会被记成「健康但 0 行」假绿。传输层失败短重试;
HTTP 4xx/5xx 与非 RSS 载荷不重试 (立即暴露风控/改版)。

DSH 边界: 确定性 ETL (RSS 字段归一 + 时区换算 + 关键词过滤), 无拟合点, 自研。
"""

from __future__ import annotations

import datetime as _dt
import logging
import re
import time
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from html import unescape
from typing import Any

import httpx

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.collect_expected import listing_entry

logger = logging.getLogger("intel.fetchers_western")

SOURCE_ID = "investing_cn"
AUTHOR = "英为财情"
MEDIA_SOURCE_ID = "overseas_media_cn"

#: 代理地址环境变量; 缺省本机 Clash 混合端口; 值 ``direct`` / ``none`` ⇒ 直连。
PROXY_ENV = "MT_INTEL_OVERSEAS_PROXY"
DEFAULT_PROXY = "http://127.0.0.1:7897"

_RSS_URL = "https://cn.investing.com/rss/news_{channel}.rss"
#: 英为财情收录频道 (编号 → 站方频道名); 顺序 = 抓取顺序, 头条优先。
CHANNELS: dict[str, str] = {
    "285": "财经要闻头条",
    "14": "宏观与市场",
    "95": "经济指标",
    "1": "外汇",
    "11": "期货与大宗商品",
}


@dataclass(frozen=True)
class Feed:
    """单个 RSS feed 的抓取口径."""

    key: str
    url: str
    author: str
    channel: str
    topic_filter: bool = False  # True ⇒ 只收财经相关条目 (综合频道)


#: 欧美媒体中文网 feed (经代理)。德国之声取经济频道 (已是财经面, 不再过滤)。
MEDIA_FEEDS: tuple[Feed, ...] = (
    Feed("dw_eco", "https://rss.dw.com/rdf/rss-chi-eco", "德国之声", "德国之声·经济"),
    Feed("nyt_cn", "https://cn.nytimes.com/rss/", "纽约时报中文网", "纽约时报中文网", True),
    Feed("bbc_cn", "https://feeds.bbci.co.uk/zhongwen/trad/rss.xml", "BBC中文", "BBC中文", True),
    Feed("rfi_cn", "https://www.rfi.fr/cn/rss", "法广", "法广中文", True),
)

_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
_RETRIES = 3
_RETRY_BACKOFF_S = 1.0
_MAX_TITLE = 100
_MAX_CONTENT = 400
#: 只收发布日在 [until - N, until] 的条目 (北京日)。
_MAX_AGE_DAYS = 2

_ITEM_RE = re.compile(r"<item\b[^>]*>(.*?)</item>", re.S | re.I)
_CDATA_RE = re.compile(r"<!\[CDATA\[(.*?)\]\]>", re.S)
_TAG_RE = re.compile(r"<[^>]+>")
# 站方自家付费产品推广 (2026-11-25 实测混入英为财情头条频道), 非新闻 ⇒ filtered:promo。
_PROMO_RE = re.compile(r"InvestingPro|特惠|优惠码|限时折扣|\d折[！!]")
# 财经相关度 (综合频道过滤用; 简繁两写, BBC 只有繁体 feed)。**只判标题**: 摘要常带泛词
# (2026-11-25 实测「宏福苑大火」「市委书记被调查」均因摘要命中被放行); 裸「AI」会放行
# 「AI 生成影片」类时政稿, 故只收 AI 的财经搭配。宁宽勿漏: 只排除纯时政/社会条目。
_TOPIC_RE = re.compile(
    r"经济|經濟|市场|市場|股|债|債|利率|降息|加息|央行|美联储|美聯儲|联储|聯儲|关税|關稅|"
    r"贸易|貿易|制裁|出口|进口|進口|芯片|晶片|半导体|半導體|英伟达|英偉達|輝達|汇率|匯率|"
    r"美元|人民币|人民幣|欧元|歐元|通胀|通脹|通膨|油价|油價|原油|天然气|天然氣|黄金|黃金|"
    r"银行|銀行|投资|投資|企业|企業|公司|财报|財報|营收|營收|盈利|科技|人工智能|稀土|"
    r"AI芯片|AI晶片|AI投资|AI投資|AI泡沫|AI股|"
    r"汽车|汽車|电动车|電動車|电池|電池|能源|华为|華為|苹果|蘋果|特斯拉|GDP|就业|就業|"
    r"失业|失業|配额|配額|反倾销|反傾銷|补贴|補貼|供应链|供應鏈|房地产|房地產|楼市|樓市|"
    r"消费|消費|财政|財政|预算|預算|比特币|比特幣|加密货币|加密貨幣|产业|產業|工厂|工廠|"
    r"并购|併購|收购|收購|上市|破产|破產|裁员|裁員|贷款|貸款|IMF|FMI|货币基金|貨幣基金|"
    r"出口管制|实体清单|實體清單"
)


class _HttpStatusError(RuntimeError):
    """HTTP 非 200 (风控/下线信号, 不重试)."""


def overseas_proxy() -> str | None:
    """欧美媒体中文网取数代理 (``None`` = 直连); 读 :data:`PROXY_ENV`, 缺省本机 Clash."""
    from my_trader_pkg.env_utils import env_str_raw

    raw = env_str_raw(PROXY_ENV).strip()
    if raw.lower() in {"direct", "none", "off"}:
        return None
    return raw or DEFAULT_PROXY


def _get_text(url: str, *, proxy: str | None = None) -> str:
    """抓单个 RSS 文本; 传输层失败短重试, HTTP 状态错立即上抛."""
    last_err: Exception | None = None
    for attempt in range(1, _RETRIES + 1):
        try:
            resp = httpx.get(
                url,
                headers={"User-Agent": _UA, "Accept": "application/rss+xml, text/xml"},
                timeout=15,
                follow_redirects=True,
                # 不读环境代理/证书 (NO_PROXY 含 "[::1]" 时 httpx 0.28.1 构造即抛
                # InvalidURL, 见 fetchers_cctv_roll); 需要代理的源经 proxy= 显式传入。
                trust_env=False,
                proxy=proxy,
            )
        except httpx.TransportError as e:
            last_err = e
            logger.warning("欧美 RSS 传输失败 (%s, 第 %d/%d 次): %s", url, attempt, _RETRIES, e)
            if attempt < _RETRIES:
                time.sleep(_RETRY_BACKOFF_S * attempt)
            continue
        if resp.status_code != 200:
            raise _HttpStatusError(f"欧美 RSS HTTP {resp.status_code}: {url}")
        return resp.content.decode("utf-8", errors="replace")
    raise RuntimeError(f"欧美 RSS 抓取失败 ({_RETRIES} 次重试耗尽): {url}") from last_err


def _tag_text(block: str, tag: str) -> str:
    """取 ``<tag>…</tag>`` 文本 (剥 CDATA / 内嵌标签 / HTML 实体); 缺失返回 ''."""
    m = re.search(rf"<{tag}\b[^>]*>(.*?)</{tag}>", block, re.S | re.I)
    if m is None:
        return ""
    raw = _CDATA_RE.sub(lambda c: c.group(1), m.group(1))
    return unescape(_TAG_RE.sub("", raw)).strip()


def parse_pub_date(value: str) -> _dt.datetime | None:
    """站方发布时间 → 北京时间 aware datetime; 不可解析返回 None.

    ``YYYY-MM-DD HH:MM:SS`` 裸串按 **UTC** 解读 (英为财情实测, 见模块 docstring);
    ISO-8601 / RFC822 带时区按其自带时区换算, 不带时区的同按 UTC。
    """
    s = str(value or "").strip()
    if not s:
        return None
    dt: _dt.datetime | None
    try:
        # 裸串即 UTC 墙钟 (模块 docstring 实测), 构造即补 UTC (DTZ 合规: 非隐式本地化)
        dt = _dt.datetime.strptime(s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=_dt.UTC)
    except ValueError:
        dt = None
    if dt is None and "T" in s:
        try:
            dt = _dt.datetime.fromisoformat(s)
        except ValueError:
            dt = None
    if dt is None:
        try:
            dt = parsedate_to_datetime(s)
        except (TypeError, ValueError, IndexError):
            dt = None
    if dt is None:
        try:
            dt = _dt.datetime.strptime(s, "%b %d, %Y %H:%M GMT").replace(tzinfo=_dt.UTC)
        except ValueError:
            dt = None
    if dt is None:
        # 全部形态都解析失败: 调用方据此标 filtered:no_time (不以采集时刻冒充发布时间)
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=_dt.UTC)
    return dt.astimezone(CN_TZ)


def parse_rss(text: str) -> list[dict[str, str]]:
    """RSS 2.0 / RDF 文本 → [{title, link, pub_date, summary}] (纯函数, 不做过滤)."""
    head = text[:800].lower()
    if "<rss" not in head and "<rdf" not in head and "<channel" not in text.lower():
        raise ValueError("非 RSS 载荷 (疑似风控页/改版)")
    return [
        {
            "title": _tag_text(block, "title"),
            "link": _tag_text(block, "link"),
            "pub_date": _tag_text(block, "pubDate") or _tag_text(block, "dc:date"),
            "summary": _tag_text(block, "description"),
        }
        for block in _ITEM_RE.findall(text)
    ]


def _fetch_feeds(
    feeds: tuple[Feed, ...],
    until: _dt.date,
    *,
    source_id: str,
    proxy: str | None,
    expected_sink: list[dict[str, Any]] | None,
    status: dict[str, Any] | None,
) -> list[dict[str, Any]]:
    """多 feed 合并 (按发布时间升序, 跨 feed 同 URL 去重); 失败契约见模块 docstring."""
    oldest = until - _dt.timedelta(days=_MAX_AGE_DAYS)
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    ok_feeds: list[str] = []
    failed: dict[str, str] = {}
    for feed in feeds:
        try:
            items = parse_rss(_get_text(feed.url, proxy=proxy))
        except (httpx.HTTPError, RuntimeError, ValueError) as e:
            # 单 feed 失败只降级该 feed (留痕进 status/日志), 全败在下方统一上抛
            failed[feed.key] = f"{e!r}"[:160]
            logger.warning("欧美 RSS %s 失败: %s", feed.key, e)
            continue
        ok_feeds.append(feed.key)
        for it in items:
            title = it["title"]
            url = it["link"]
            pub = parse_pub_date(it["pub_date"])
            note = ""
            if not title or not url:
                note = "filtered:parse"
            elif url in seen:
                note = "filtered:dup"
            elif pub is None:
                note = "filtered:no_time"
            elif not (oldest <= pub.date() <= until):
                note = "filtered:window"
            elif _PROMO_RE.search(title):
                note = "filtered:promo"
            elif feed.topic_filter and not _TOPIC_RE.search(title):
                note = "filtered:off_topic"
            if expected_sink is not None:
                expected_sink.append(
                    listing_entry(
                        url=url,
                        title=title[:_MAX_TITLE],
                        listed_at=pub.isoformat(timespec="seconds") if pub is not None else "",
                        eligible=not note,
                        note=note,
                        extra={"feed": feed.key},
                    )
                )
            if note or pub is None:
                continue
            seen.add(url)
            out.append(
                {
                    "url": url[:300],
                    "title": title[:_MAX_TITLE],
                    "content": it["summary"][:_MAX_CONTENT],
                    "publish_date": pub.date().isoformat(),
                    "published_at": pub.isoformat(timespec="seconds"),
                    "symbols": [],
                    "author": feed.author,
                    "doc_type": "flash",
                    "channel": feed.channel,
                    "_src": source_id,  # 显式源标记 (live_scan _make_rec 权威)
                }
            )
    if status is not None:
        status["channels_ok"] = ok_feeds
        status["channels_failed"] = failed
    if not ok_feeds:
        raise RuntimeError(f"{source_id} 全部频道失败: {failed}")
    if not out:
        raise RuntimeError(f"{source_id} RSS 可用 0 条 (疑似改版/风控), 整路失败上抛")
    out.sort(key=lambda r: r["published_at"])
    logger.info("%s: %d 条 (频道成功 %d/%d)", source_id, len(out), len(ok_feeds), len(feeds))
    return out


def fetch_investing_cn(
    until: _dt.date,
    *,
    channels: tuple[str, ...] | None = None,
    expected_sink: list[dict[str, Any]] | None = None,
    status: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """英为财情欧美要闻多频道合并 (直连).

    ``until`` 之后 / 早于 ``until - 2 天`` (北京日) 的条目过滤。``expected_sink`` 非
    None 时把每条列表页条目 (含被过滤的) 以 ``collect_expected.listing_entry`` 形状
    append (秒级发布时间 ⇒ minute 档; 缺失 ⇒ none, 不以采集时刻冒充)。``status`` 非
    None 时写入 ``{"channels_ok": [...], "channels_failed": {频道: 错误}}``。
    """
    wanted = channels if channels is not None else tuple(CHANNELS)
    feeds = tuple(
        Feed(ch, _RSS_URL.format(channel=ch), AUTHOR, CHANNELS.get(ch, ch)) for ch in wanted
    )
    return _fetch_feeds(
        feeds,
        until,
        source_id=SOURCE_ID,
        proxy=None,
        expected_sink=expected_sink,
        status=status,
    )


def fetch_overseas_media(
    until: _dt.date,
    *,
    feeds: tuple[Feed, ...] = MEDIA_FEEDS,
    proxy: str | None = None,
    expected_sink: list[dict[str, Any]] | None = None,
    status: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """欧美媒体中文网 (德国之声经济 / 纽约时报中文网 / BBC 中文 / 法广) 合并, 经代理.

    ``proxy`` 缺省取 :func:`overseas_proxy` (环境变量 / 本机 Clash); 其余语义同
    :func:`fetch_investing_cn`, 另对综合频道做财经相关度过滤 (``filtered:off_topic``)。
    """
    return _fetch_feeds(
        feeds,
        until,
        source_id=MEDIA_SOURCE_ID,
        proxy=proxy if proxy is not None else overseas_proxy(),
        expected_sink=expected_sink,
        status=status,
    )


__all__ = [
    "AUTHOR",
    "CHANNELS",
    "DEFAULT_PROXY",
    "MEDIA_FEEDS",
    "MEDIA_SOURCE_ID",
    "PROXY_ENV",
    "SOURCE_ID",
    "Feed",
    "fetch_investing_cn",
    "fetch_overseas_media",
    "overseas_proxy",
    "parse_pub_date",
    "parse_rss",
]
