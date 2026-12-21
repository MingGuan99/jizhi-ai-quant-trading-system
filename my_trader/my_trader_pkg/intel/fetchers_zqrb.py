"""证券日报通道 (信息源扩容 SPEC §7 A 线) — 四大证券报之一, authority=0.85.

定位
====
盯证券日报**电子报**版面页, 拿当日新闻/评论版文章。独立记账 (source_id=zqrb_news),
与 gov_flash 四路合并不混轨, 源级健康度可观测。**第三批** (前两批: 中国证券报
``cs_news`` / 证券时报 ``stcn_news``)。

数据面 (2026-09-14 实测)
========================
- 版面页: ``http://epaper.zqrb.cn/html/YYYY-MM/DD/node_1.htm``
  - **``node_1`` 是当日超集**: 实测 ``node_1`` 301 条, 同页 ``node_2``~``node_12``
    逐个比对**新增 0 条**(重叠 100%) ⇒ **单次 1 请求即得当日全量**, 无需逐版抓。
    注意各 node 页顶部都带「第A1版 头 版」导航, 按「版名」判断所属版会全错,
    故本通道不做版次归属。
- 文章链接形态: ``<a href=(…/)?content_NNNNNNN.htm>标题</a>``
- 文章页: ``http://epaper.zqrb.cn/html/YYYY-MM/DD/content_NNNNNNN.htm`` (实测 200)
- 时间口径: 与 ``stcn_news`` 同 —— 日刊只有日期精度 ⇒ **有意不设** ``published_at``,
  由 ``run_batch._doc_published_at`` 回退到 ``publish_date`` = 刊期日(知识 PIT),
  回补历史日时不会把 2020 年的文章标成今日。同 ``cctv`` 日更源头例。

**公告类过滤**: 当日列表 **88%–89% 是「信息披露」版公告** (实测 09-11 = 298 条中
261 条), 已由 ``cninfo`` 覆盖; 过滤后每日留 **~33 条新闻/评论**(实测 09-09~09-11
三天分别 35/33/37 条)。过滤件与 ``stcn_news`` **共用** ``epaper_common.is_announcement_title``
(禁同语义双实现), 口径见该模块 docstring。

档位
====
**L1** —— 日期化版面页, 可按下限内**任意历史日期**重抓。**覆盖画像实测**
(2026-09-14, 每月抽 3 个工作日 × 253 样本):

| 指标 | 值 |
| :-- | --: |
| 样本 | 253 个工作日 (2019-09 → 2026-09) |
| 命中 | 229 |
| 命中率 | 90.5% |

- **边界干净且单调**: 2019-09~12 **12/12 全 404**, **2020-01 起全命中** ⇒ 下限 = 2020-01-02
- **零真洞**: 2020 年起的 12 例未命中, 按月日聚合为 ``10-07``×5 / 春节(``02-15``/``02-16``/
  ``02-23``/``01-23``) / 端午(``06-23``) / 中秋(``09-16``) —— **全部是节假日休刊**
  (对照同日实测的上海证券报: 其存档有 2022-12 整月真洞 ⇒ 判 L2)

失败契约
========
网络失败 (含非 2xx 状态码)、解析 0 条 (页面改版/风控) 均**上抛**, 由调用方记
source_health 红 —— 静默返回 [] 会被记成「健康但 0 行」假绿 (R3-32/R3-33 同型)。
「过滤后 0 条新闻」同样上抛: 实测每日恒有 33+ 条新闻, 零条即异常, 宁可红得可见。

**「该日无版面」与「抓取失败」分开定性 (2026-10-06 一手取证)**
============================================================
休刊日站方对该日 node 页回 **HTTP 404** (nginx), 属**确定性**客户端结果 —— 重试 3 次
+ 退避是纯白跑, 而终态 reason 写成「抓取失败 (3 次重试耗尽)」会把**休刊**误读成源故障:
2026-10-05 六缺口③ 的「真故障」判定正是踩着这条含混 reason 下的。逐日扫描
(2026-09-18~10-06, ``tmp/stcn_zqrb_probe/sweep.txt``) 显示**有版面 ⇔ 交易日**
(交易日 81–292 KB; 休市日恒 404), 同轮直调 ``fetch_zqrb_news(2026-09-30)`` 得 31 条
(与生产库 ``n_rows``=31 一致), 站点根 (`epaper.zqrb.cn/`) 的 REFRESH 目标也仍指向
``html/2026-09/30/node_2.htm`` ⇒ 页面结构未改版、无风控迹象; 真因是国庆休市
(上证公告〔2026〕22号: 10-01~10-07 休市; 09-25~09-27 中秋休市) ⇒ **不是源故障**。
故**只有 404/410** 判「该日版面不存在」且不重试 (白名单 ``_ZQRB_MISSING_ISSUE_4XX``);
其余 4xx (401/403/400/405/451 等鉴权/风控/请求失败) 与 5xx/传输层失败一律走短重试,
终态 reason = 「抓取失败 (3 次重试耗尽)」。

**2026-10-06 独立审计 B1 订正 —— 缺失判定白名单化 (本轮生产缺陷)**
==================================================================
本通道首版用**补集**判缺失 (``400 <= status < 500 and status not in {408, 429}``),
于是 401/403/400/405/451 等**真鉴权或风控失败**也被写成
「该日版面不存在 (…休刊/版面未发布, 非抓取失败)」且**一次请求即上抛、不再重试** ——
与本通道「消除失实归因」的目标**方向相反**, 并对 403 风控形成**健康度假阴**
(风控被记成休刊的确定性结果, 源级红永远不亮)。改法: 仅**白名单** ``{404, 410}``
(「资源不存在 / 已确定性移除」这两个语义明确的 4xx) 判缺失; 白名单外的 4xx 一律
**落回** ``raise_for_status()``, 走既有短重试 ⇒ 终态仍是「抓取失败」, 由调用方记红。

**2026-10-06 独立审计 B2 订正 —— 「解析 0 条」措辞不超出代码知识**
=================================================================
原文案写「已取到真版面页, 但未匹配到文章锚点」, 但本通道实际只知道「该日 URL 返回了
2xx 响应」(无壳标记/落点校验, 见 ``_fetch_issue_text``) —— 反向代理在原 URL 上回
200 空页会被这句话说成「真版面页」⇒ 一律归因「页面改版」。已改为
「已取到该日目录下的响应」: 只声明代码真正验证过的事实, 改版/风控仍以「疑似」措辞提出。
"""

from __future__ import annotations

import datetime as _dt
import logging
import re
from typing import Any

import httpx

from my_trader_pkg.intel.collect_expected import listing_entry
from my_trader_pkg.intel.epaper_common import (
    dedupe_by_title,
    is_announcement_title,
    is_low_quality_title,
)

logger = logging.getLogger("intel.fetchers_zqrb")

_ZQRB_ISSUE = "http://epaper.zqrb.cn/html/{y}-{m}/{d}/node_1.htm"
_ZQRB_ART = "http://epaper.zqrb.cn/html/{y}-{m}/{d}/{name}"
_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)
# 带标题的文章锚点 (相对路径 ../../../content_N.htm 或直接 content_N.htm)
_ZQRB_ART_RE = re.compile(
    r"""<a[^>]*href=["']?(?:\.\./)*(content_\d+\.htm)["']?[^>]*>(.*?)</a>""",
    re.S | re.I,
)
_ZQRB_MAX_TITLE = 100
# 「该日无版面」的**白名单** 4xx (2026-10-06 独立审计 B1 订正): 404 Not Found
# (休刊日实测恒 404) 与 410 Gone (资源已确定性移除) 才足以证明**刊期不存在**。
# 旧写法是补集 (``status not in {408, 429}``) ⇒ 把 401/403/400/405/451 等真鉴权/
# 风控失败写成「该日版面不存在」且不重试, 对 403 风控形成健康度假阴; 白名单外的
# 4xx 一律落回 ``raise_for_status()`` 走短重试, 终态「抓取失败(重试耗尽)」。
# 理由与一手证据见模块 docstring「该日无版面与抓取失败分开定性」「审计 B1 订正」。
_ZQRB_MISSING_ISSUE_4XX = frozenset({404, 410})
# 档位下限 (L1 声明的地板): 早于该日实测全 404 (2019-09~12 = 12/12 未命中)
REACH_FLOOR = _dt.date(2020, 1, 2)
# 轻量重试 (传输层失败; 解析 0 条不在此列 —— 那是页面改版信号, 须立即上抛)
_ZQRB_RETRIES = 3
_ZQRB_RETRY_BACKOFF_S = 1.0


def _fetch_issue_text(day: _dt.date) -> str:
    """抓当日版面页 HTML, 传输层失败短重试后上抛.

    **只有 ``_ZQRB_MISSING_ISSUE_4XX`` (404/410) 是确定性「该日版面不存在」**,
    立即上抛不重试; 其余一切失败 (含 401/403/400/405/451 等真鉴权/风控失败、
    5xx、传输层失败) 走满短重试, 终态 reason 写「抓取失败」——
    见模块 docstring「审计 B1 订正」。
    """
    import time

    url = _ZQRB_ISSUE.format(y=f"{day:%Y}", m=f"{day:%m}", d=f"{day:%d}")
    last_err: Exception | None = None
    for attempt in range(1, _ZQRB_RETRIES + 1):
        try:
            resp = httpx.get(
                url,
                headers={"User-Agent": _UA},
                timeout=25,
                follow_redirects=True,
            )
        except Exception as e:  # 传输层失败: 短重试
            last_err = e
            logger.warning("证券日报 %s 抓取失败 (第 %d/%d 次): %s", day, attempt, _ZQRB_RETRIES, e)
        else:
            status = resp.status_code
            if status in _ZQRB_MISSING_ISSUE_4XX:
                # 白名单命中 = 确定性「该日无刊期」(实测休刊日恒 404)。**不重试**, 且
                # reason 必须与「抓取失败」区分 —— 否则休刊会被读成源故障
                # (六缺口③ 的实际误诊面)。
                raise RuntimeError(
                    f"证券日报 {day} 该日版面不存在 (HTTP {status}; 电子报无该日刊期, "
                    "休刊/版面未发布, 非抓取失败)"
                )
            try:
                # 状态码必须判: 限流/错误页不得被当「无数据」(R3-32/33 同型)。
                # ⚠ 401/403/400/405/451 等**真失败**也走到这里 (审计 B1): 不得在
                # 上方白名单处被吞成「该日版面不存在」, 必须重试并以上抛的
                # 「抓取失败」终态暴露给 source_health。
                resp.raise_for_status()
                return resp.content.decode("utf-8", errors="replace")
            except Exception as e:  # 5xx / 408 / 429 / 其余 4xx: 短重试
                last_err = e
                logger.warning(
                    "证券日报 %s 抓取失败 (第 %d/%d 次): %s", day, attempt, _ZQRB_RETRIES, e
                )
        if attempt < _ZQRB_RETRIES:
            time.sleep(_ZQRB_RETRY_BACKOFF_S * attempt)
    raise RuntimeError(f"证券日报 {day} 电子报抓取失败 ({_ZQRB_RETRIES} 次重试耗尽)") from last_err


def _clean_title(raw: str) -> str:
    """锚点内文 → 纯标题 (去嵌套标签与多余空白)."""
    import html as _html

    txt = _html.unescape(re.sub(r"<[^>]+>", "", raw or ""))
    return re.sub(r"\s+", " ", txt).strip()


def fetch_zqrb_news(
    until: _dt.date,
    *,
    max_items: int = 0,
    expected_sink: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """证券日报电子报当日新闻/评论 (已按标题特征排除公告类).

    ``until`` = 刊期日 (取当日刊)。跨链接去重, 公告类过滤见模块 docstring。
    ``max_items`` > 0 时限总条数 (冒烟/回补用); 默认 0 = 不限。

    历史回放: 电子报按日期寻址 ⇒ 传历史 ``until`` 即重抓该日刊, 天然无未来泄漏。

    ``expected_sink`` 非 None 时 (2026-10-15 应采条目观测面): 把**本轮扫描到的每条
    版面页条目** (含被公告类/残片/重复/过短标题过滤挡掉的) 以
    ``collect_expected.listing_entry`` 的形状 append。时间语义 = **刊期日** (日刊只有
    日期精度) ⇒ ``listed_at`` 取该日 ``00:00:00+08:00``、``time_precision=day``;
    该档只作窗口定位, **不得**据此算分钟级延迟 (契约 §4)。
    """
    text = _fetch_issue_text(until)
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    dropped_ann = 0
    dropped_junk = 0
    for match in _ZQRB_ART_RE.finditer(text):
        name = match.group(1)
        title = _clean_title(match.group(2))
        if not title and not name:
            continue  # 无题无键 = 非条目
        # 过滤原因 (与既有判据同序同名, 只额外留痕, 不改过滤结果)
        note = ""
        if len(title) < 6 or name in seen:
            note = "filtered:parse" if len(title) < 6 else "filtered:dup"
        elif is_announcement_title(title):
            note = "filtered:announcement"
        elif is_low_quality_title(title):
            note = "filtered:junk"
        if expected_sink is not None:
            expected_sink.append(
                listing_entry(
                    url=_ZQRB_ART.format(
                        y=f"{until:%Y}", m=f"{until:%m}", d=f"{until:%d}", name=name
                    ),
                    title=title[:_ZQRB_MAX_TITLE],
                    listed_date=until,
                    eligible=not note,
                    note=note,
                )
            )
        if len(title) < 6 or name in seen:
            continue
        seen.add(name)
        if note == "filtered:announcement":
            dropped_ann += 1
            continue
        if note == "filtered:junk":
            # 模板残片 (--> / +u.userName + / 裸数字): 汉字数闸兜住。
            # 2026-09-15 首轮验收实证 zqrb 抓到 '1 1 -->' 并作为「新闻」入池。
            dropped_junk += 1
            continue
        url = _ZQRB_ART.format(y=f"{until:%Y}", m=f"{until:%m}", d=f"{until:%d}", name=name)
        out.append(
            {
                "url": url[:300],
                "title": title[:_ZQRB_MAX_TITLE],
                "content": "",  # 同 xinhua_roll/cs_news/stcn_news: 快讯族只取标题
                "publish_date": until.isoformat(),
                # **有意不设 published_at**: 日刊只有日期精度, 由
                # run_batch._doc_published_at 回退到 publish_date = 刊期日(知识 PIT);
                # 若改设抓取时刻, 回补历史日会把 2020 年文章标成今日。同 cctv/stcn_news。
                "symbols": [],
                "author": "证券日报",  # 权威分恒 0.85 (AUTHORITY_BY_VENDOR 同档)
                "_src": "zqrb_news",  # 显式源标记 (run_batch source_id 权威)
            }
        )
        if max_items and len(out) >= max_items:
            # break 而非 return: 走下方同题去重与统一日志 (两条出口语义须一致)
            logger.info("证券日报 %s 达 max_items=%d 上限", until, max_items)
            break
    # 同题去重 (2026-09-15 首轮验收): 同一文章因印在多个版面而生成多个 URL,
    # 幂等键按 URL 派生 ⇒ 会重复入库并放大信号。胜者取 URL 字典序最小者
    # (确定性, 跨跑稳定; 见 epaper_common.dedupe_by_title 的理由)。
    out, dropped_dup = dedupe_by_title(out)
    if not out:
        raise RuntimeError(
            f"证券日报 {until} 解析 0 条 (已取到该日目录下的响应, 但未匹配到文章锚点, "
            f"疑似页面改版/风控; 已过滤公告 {dropped_ann} / 残片 {dropped_junk} 条), "
            "整路失败上抛"
        )
    logger.info(
        "证券日报 %s: %d 条新闻 (过滤公告 %d / 残片 %d / 同题去重 %d 条)",
        until,
        len(out),
        dropped_ann,
        dropped_junk,
        dropped_dup,
    )
    return out


__all__ = ["REACH_FLOOR", "fetch_zqrb_news"]
