"""中国证券报通道 (信息源扩容 SPEC §7 A 线) — 四大证券报之一, authority=0.85.

定位
====
盯中证报站方 ``mi4rss`` 结构化数据文件, 拿财经要闻/头条的**一手结构化条目**
(标题 + 真实发布时刻 + 署名来源 + 正文入口), 无需 HTML 解析。独立记账
(source_id=cs_news), 与 gov_flash 四路合并不混轨, 源级健康度可观测。

数据面 (2026-09-14 实测)
========================
- 端点: ``https://www.cs.com.cn/js/mi4rss/mi4_rss_SY_{YW,TT}.js``
  - ``SY_YW`` 要闻 1000 条 / 1.07MB; ``SY_TT`` 头条 172 条 / 186KB
  - 另有 ``SY_TBXWX``(公号精选 578) / ``SY_FTT`` / ``SY_TPXW`` / ``SY_IPOJRTJ``
    与 ``*_SWITCH`` 开关稿。**本版只取 YW+TT 两条核心新闻流**: TBXWX 属公众号
    搬运改写、与 YW 高度重叠, 开关稿是导航条控制条目 (非新闻), 一并排除。
- 格式: 文件头两行注释 (``//20260913`` 与 ``// cache-time:...``) + ``var SY_YW = [...]``
  —— **剥前缀即纯 JSON 数组**, 末尾无分号。
- 字段: ``miLtitle``(标题) / ``pubDate``(epoch 毫秒, **真实发布时刻**) /
  ``miOrigin``(署名来源, 如 新华社 / 中证金牛座 / 中国证券报微信公众号) /
  ``subNm``(站方栏目, 如 财经要闻 / 公号精选) / ``articleWebUrl``(正文入口) /
  ``wordCnt`` / ``miTags`` 等 49 键。

时间口径 (优于同族滚动流)
=========================
``publish_date`` 与 ``published_at`` **同源于 ``pubDate`` 真实发布时刻**(秒级),
经 ``CN_TZ`` 换算 —— 这是本通道相对 sina_roll/em_724 (采集时刻充当发布时间)
的实质改进: 分钟级 PIT 成立, 事件研究可按「信息何时公开可得」对齐, 且重跑
同一窗口得到同一时戳 (幂等键稳定)。

**幂等键纪律**: ``doc_id = Document.make_doc_id(source, url)``, 日期分量不入键 ——
``pubDate`` 与 ``articleWebUrl`` 均为站方稳定字段, 跨日重抓同一文章不会换键
(对照 xinhua_roll 的教训: 采集时刻字段逐日翻新, 进键即造跨日重复)。

authority 口径 (显式决策, 非疏漏)
================================
``author`` 恒为「中国证券报」⇒ 权威分恒 0.85, 与注册表声明一致、可审计。
**不**按 ``miOrigin`` 分层 —— 中证报头条常为新华社/人民日报通稿转载, 若按 origin
解析, 这些二手转载会得 0.95 并命中 ``_process_news`` 的「权威≥0.9 无政策动词默认
利好」分支, 属**超出「接入一个新源」的行为变更**。真实 origin 已按白名单落
``extra_json.origin`` 留痕, 供事后量化「原创 vs 转载」占比; 是否启用 origin 级
权威度分层留给独立裁决。

失败契约
========
网络失败 (含非 2xx 状态码)、解析 0 条 (页面改版/风控) 均**上抛**, 由调用方记
source_health 红 —— 静默返回 [] 会被记成「健康但 0 行」假绿 (R3-32/R3-33 同型:
不判状态码会让限流响应体被当「无数据」)。

档位
====
L2 (非 L1): 滚动窗口 1000 条上限, 实测日期覆盖 2026-07-24→09-13 (52 日),
不具备「按任意历史日期重抓」的能力。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import re
from typing import Any

import httpx

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.collect_expected import listing_entry
from my_trader_pkg.intel.epaper_common import dedupe_by_title

logger = logging.getLogger("intel.fetchers_cs")

_CS_BASE = "https://www.cs.com.cn/js/mi4rss/mi4_rss_{feed}.js"
_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)
# ``var SY_YW = [...]`` (前有注释行, 末尾无分号); DOTALL 匹配跨行数组
_CS_ARR_RE = re.compile(r"var\s+\w+\s*=\s*(\[.*\])\s*;?\s*$", re.S)
_CS_MAX_TITLE = 100
# 默认取两条核心新闻流 (见模块 docstring 数据面小节); 站方文件名带 SY_ 前缀
_CS_FEEDS: tuple[str, ...] = ("SY_YW", "SY_TT")
# 轻量重试 (传输层失败; 解析 0 条不在此列 —— 那是页面改版信号, 须立即上抛)
_CS_RETRIES = 3
_CS_RETRY_BACKOFF_S = 1.0

# 实测可达深度 (自然日; 2026-09-14 探针): 滚动窗口 1000 条上限 ⇒ 最新条目距今
# ≈52 日 (日期覆盖 2026-07-24→09-13, 52 个不同日)。回补入口据此设闸 —— 更早
# 窗口直接拒绝, 防「白抓一轮并以成功(空)收尾」把深断档记成已闭合。
REACH_DAYS = 52


def _fetch_feed_text(feed: str) -> str:
    """抓单个 feed 的 JS 文本, 传输层失败短重试后上抛."""
    import time

    url = _CS_BASE.format(feed=feed)
    last_err: Exception | None = None
    for attempt in range(1, _CS_RETRIES + 1):
        try:
            resp = httpx.get(
                url,
                headers={"User-Agent": _UA},
                timeout=20,
                follow_redirects=True,
            )
            # 状态码必须判: 限流/错误页 (可解析文本) 不得被当「无数据」(R3-32/33 同型)
            resp.raise_for_status()
            return resp.content.decode("utf-8", errors="replace")
        except Exception as e:  # 统一短重试, 耗尽后上抛
            last_err = e
            logger.warning("中证报 %s 抓取失败 (第 %d/%d 次): %s", feed, attempt, _CS_RETRIES, e)
            if attempt < _CS_RETRIES:
                time.sleep(_CS_RETRY_BACKOFF_S * attempt)
    raise RuntimeError(f"中证报 {feed} 抓取失败 ({_CS_RETRIES} 次重试耗尽)") from last_err


def _parse_feed(text: str, feed: str) -> list[dict[str, Any]]:
    """JS 文本 → 条目列表 (数组缺失即抛, 不吞成空)."""
    match = _CS_ARR_RE.search(text)
    if not match:
        raise RuntimeError(f"中证报 {feed} 未匹配到数据数组 (疑似页面改版), 整路失败上抛")
    try:
        arr = json.loads(match.group(1))
    except ValueError as e:
        raise RuntimeError(f"中证报 {feed} 数组非法 JSON: {e!r}") from e
    if not isinstance(arr, list):
        raise RuntimeError(f"中证报 {feed} 数据面非数组: {type(arr).__name__}")
    return [x for x in arr if isinstance(x, dict)]


def _pub_dt(item: dict[str, Any]) -> _dt.datetime | None:
    """``pubDate`` (epoch 毫秒) → CN 时区 datetime; 缺失/非法返回 None."""
    raw: Any = item.get("pubDate")
    if raw is None or raw == "":
        return None
    try:
        return _dt.datetime.fromtimestamp(float(raw) / 1000.0, tz=CN_TZ)
    except (ValueError, OSError, TypeError, OverflowError):
        return None


def fetch_cs_news(
    until: _dt.date,
    *,
    feeds: tuple[str, ...] = _CS_FEEDS,
    max_items: int = 0,
    expected_sink: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """中证报要闻/头条直连 (剥 ``var`` 前缀取 JSON 数组).

    ``until`` 之后发布的条目过滤掉 (历史回放防未来数据泄漏); 跨 feed 按 URL 去重。
    单 feed 失败**不炸整路** (兄弟 feed 照常返回), 但**全部 feed 皆空**时上抛 ——
    失败契约见模块 docstring。

    ``max_items`` > 0 时限总条数 (回补/冒烟用); 默认 0 = 不限。

    ``expected_sink`` 非 None 时 (2026-10-15 应采条目观测面): 把**本轮扫描到的每条
    列表页条目** (含被 URL/标题/pubDate/未来日/跨 feed 重复等自家过滤挡掉的) 以
    ``collect_expected.listing_entry`` 的形状 append —— 观测面只声明「看见了什么」,
    键生成与落库在接线侧单点完成。``source_id`` 落 ``cs_news``; 时间语义 = 站方
    ``pubDate`` 真实发布时刻 ⇒ ``minute``; 缺 ``pubDate`` ⇒ 无可用时间, 记 ``none``
    (绝不用采集时刻冒充)。
    """
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    errors: list[str] = []
    # 注: **不上** epaper_common.is_low_quality_title —— 那件是挡 HTML 模板残片的,
    # 而本源是结构化 JSON (mi4rss), 2026-09-15 首轮验收实测残片 0 (三家唯一为 0 的)。
    # 给不触发的路径加闸 = 空转护栏; 若日后该 feed 出现残片再加。
    for feed in feeds:
        try:
            items = _parse_feed(_fetch_feed_text(feed), feed)
        except Exception as e:
            errors.append(f"{feed}: {e!r}"[:160])
            logger.warning("中证报 %s 路失败, 本轮丢弃该路: %s", feed, e, exc_info=True)
            continue
        for item in items:
            url = str(item.get("articleWebUrl") or "").strip()
            title = str(item.get("miLtitle") or "").strip()
            if not url and not title:
                continue  # 无键无题 = 非条目 (连观测键都没有, 不可入清单)
            pub = _pub_dt(item)
            # 过滤原因 (与既有判据同序同名, 只额外留痕, 不改过滤结果)
            note = ""
            if not url.startswith("http") or not title:
                note = "filtered:parse"
            elif url in seen:
                note = "filtered:dup"
            elif pub is None:
                note = "filtered:no_time"
            elif pub.date() > until:
                note = "filtered:window"
            if expected_sink is not None:
                expected_sink.append(
                    listing_entry(
                        url=url,
                        title=title,
                        listed_at=pub.isoformat(timespec="seconds") if pub is not None else "",
                        eligible=not note,
                        note=note,
                        extra={
                            "feed": feed,
                            "mi_origin": str(item.get("miOrigin") or "")[:60],
                        },
                    )
                )
            if note or pub is None:
                # ``pub is None`` 必已在上面判成 ``filtered:no_time``; 并列写是为把
                # 类型收窄到 datetime (note 变量不参与 mypy 收窄), 不改变过滤结果。
                if note == "filtered:no_time":
                    logger.debug("中证报 %s 条目缺 pubDate, 跳过: %s", feed, url[:80])
                continue
            seen.add(url)
            out.append(
                {
                    "url": url[:300],
                    "title": title[:_CS_MAX_TITLE],
                    "content": "",
                    "publish_date": pub.date().isoformat(),
                    "published_at": pub.isoformat(timespec="seconds"),
                    "symbols": [],
                    "author": "中国证券报",  # 权威分恒 0.85 (见模块 docstring)
                    "origin": str(item.get("miOrigin") or "")[:60],
                    "sub_nm": str(item.get("subNm") or "")[:40],
                    "_src": "cs_news",  # 显式源标记 (run_batch source_id 权威)
                }
            )
            if max_items and len(out) >= max_items:
                # break 而非 return: 走下方同题去重与统一日志 (两条出口语义须一致)
                logger.info("中证报 %s 达 max_items=%d 上限", feed, max_items)
                break
        if max_items and len(out) >= max_items:
            break
    # 同题去重 (2026-09-15 首轮验收): 同一篇文章同时出现在 YW(要闻) 与 TT(头条)
    # 两个 feed ⇒ 两个不同 URL ⇒ 幂等键(按 URL 派生)不同 ⇒ 重复入库并放大信号。
    # 实测同日 8 组/17 条重复。胜者取 URL 字典序最小者 (确定性, 跨跑稳定)。
    out, dropped_dup = dedupe_by_title(out)
    if not out:
        raise RuntimeError(
            f"中证报解析 0 条 (feeds={list(feeds)}, 疑似页面改版/风控): {'; '.join(errors)}"
        )
    logger.info(
        "中证报要闻/头条: %d 条 (feeds=%s; 同题去重 %d 条)",
        len(out),
        list(feeds),
        dropped_dup,
    )
    return out


__all__ = ["fetch_cs_news"]
