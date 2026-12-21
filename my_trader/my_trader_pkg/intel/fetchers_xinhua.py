"""新华社电稿通道 (信息源扩容 SPEC §7.2) — 首发源 A 线, authority=0.95.

盯新华网要闻流, 拿「新华社北京 X 月 X 日电」通稿的一手转发, 比 sina/金十等
二手聚合快数分钟到数小时 (夜间差距最大). 独立记账 (source_id=xinhua_roll),
与 gov_flash 四路合并不混轨, 源级健康度可观测.

端点演变 (2026-09-12 换源): 原 `qc.wa.news.cn/nodeart/list` (nid=11147664
滚动节点) 已废 —— 证书 Hostname mismatch (verify 恒失败) 且该节点内容停更于
2021-07-23; 换为主站首页 HTML 解析 (www.news.cn, 证书有效, 实测每次 40+ 条
当日要闻). 条目形态:
``<a href='https://www.news.cn/<频道>/YYYYMMDD/<hash>/c.html'>标题</a>``;
news.cn URL 经 live_scan._make_rec 域特征自动归源 xinhua_roll (另有显式
``_src`` 标记双保险).

时间口径: ``publish_date`` = URL 内权威发布日 (日粒度, 首页无时分);
``published_at`` 同样保留日粒度；首页不提供时分，不能以采集时刻冒充发布时间。

**幂等键纪律**: ``live_scan._make_rec`` 的键日期分量取 ``publish_date`` 优先，
避免文章在首页过夜时改变标识。

失败契约: 网络失败、解析 0 条 (页面改版/风控信号) 均**上抛**, 由调用方记
source_health 红 —— 静默返回 [] 会被记成「健康但 0 行」假绿 (2026-09-12
生产实证: 恒失败的通道 ok=1)。
"""

from __future__ import annotations

import datetime as _dt
import logging
import re
from typing import Any

import httpx

logger = logging.getLogger("intel.fetchers_xinhua")

_XH_HOME = "https://www.news.cn/"
_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)
# 条目: href='https://www.news.cn/<频道…>/YYYYMMDD/<hash>/c.html' …>标题</a>
_XH_ART_RE = re.compile(
    r"href=['\"](https?://www\.news\.cn/(?:[\w-]+/)*?(\d{8})/[0-9a-fA-F]{16,}/c\.html)['\"]"
    r"[^>]*>([^<]{2,200})</a>"
)
_XH_MAX_TITLE = 100
# 轻量重试 (2026-09-12 实测: 首页偶发 TLS 断流, 连续 6 抓 1 失败 ≈17%;
# live 链每 3 分钟一轮, 不重试会让健康度频繁闪红。重试仅覆盖传输层失败,
# 解析 0 条不在此列 —— 那是页面改版信号, 须立即上抛)
_XH_RETRIES = 3
_XH_RETRY_BACKOFF_S = 1.0


def _fetch_home_text() -> str:
    """抓首页 HTML, 传输层失败短重试后上抛."""
    import time

    last_err: Exception | None = None
    for attempt in range(1, _XH_RETRIES + 1):
        try:
            resp = httpx.get(
                _XH_HOME,
                headers={"User-Agent": _UA},
                timeout=15,
                follow_redirects=True,
            )
            resp.raise_for_status()
            return resp.content.decode("utf-8", errors="replace")
        except Exception as e:  # 统一短重试, 耗尽后上抛
            last_err = e
            logger.warning("新华网首页抓取失败 (第 %d/%d 次): %s", attempt, _XH_RETRIES, e)
            if attempt < _XH_RETRIES:
                time.sleep(_XH_RETRY_BACKOFF_S * attempt)
    raise RuntimeError(f"新华网首页抓取失败 ({_XH_RETRIES} 次重试耗尽)") from last_err


def fetch_xinhua_roll(
    until: _dt.date, *, max_pages: int = 3, page_size: int = 50
) -> list[dict[str, Any]]:
    """新华网首页要闻直连 (单次最多 ``page_size × max_pages`` 条).

    2026-09-12 换源, 时间口径与失败契约见模块 docstring. ``until`` 之后
    发布的条目过滤掉 (历史回放防未来数据泄漏); 同 URL 去重。
    """
    text = _fetch_home_text()
    limit = max(1, page_size * max_pages)
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for match in _XH_ART_RE.finditer(text):
        url, ymd, title = match.group(1), match.group(2), match.group(3).strip()
        if not title or url in seen:
            continue
        try:
            pub = _dt.date.fromisoformat(f"{ymd[:4]}-{ymd[4:6]}-{ymd[6:8]}")
        except ValueError:
            logger.debug("条目日期非法, 跳过: ymd=%s url=%s", ymd, url)
            continue
        if pub > until:
            continue  # 未来条目过滤 (防历史回放泄漏)
        seen.add(url)
        out.append(
            {
                "url": url[:300],
                "title": title[:_XH_MAX_TITLE],
                "content": "",
                "publish_date": pub.isoformat(),
                "published_at": pub.isoformat(),
                "symbols": [],
                "author": "新华社",
                "doc_type": "flash",  # 滚动快讯流 (doc_type 受控枚举无 news)
                "_src": "xinhua_roll",  # 显式源标记 (live_scan _make_rec 权威)
            }
        )
        if len(out) >= limit:
            break
    if not out:
        raise RuntimeError("新华网首页解析 0 条 (疑似页面改版/风控), 整路失败上抛")
    logger.info("新华网首页要闻: %d 条", len(out))
    return out


__all__ = ["fetch_xinhua_roll"]
