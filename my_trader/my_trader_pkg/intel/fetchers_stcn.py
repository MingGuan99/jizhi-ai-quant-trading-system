"""证券时报通道 (信息源扩容 SPEC §7 A 线) — 四大证券报之一, authority=0.85.

定位
====
盯证券时报**电子报**版面页, 拿当日新闻/评论版文章。独立记账 (source_id=stcn_news),
与 gov_flash 四路合并不混轨, 源级健康度可观测。

为什么走电子报而不是站方 API
============================
站方 ``www.stcn.com/api/news/list`` 返回 PHP ``var_dump`` (``int(时间戳)`` +
``string(8) "3ac87ac6"``) = **签名/时间戳鉴权**, 与 ``cls`` (财联社, 2026-08-18 因签名
算法升级 404 退役) **同型风险**, 且无日期区间 ⇒ 不可回补。电子报则是**免鉴权、按日期
寻址**的静态版面页 ⇒ 免费且可回溯。此裁决见 2026-09-14 源扩容评估 §10。

数据面 (2026-09-14 实测)
========================
- 版面页: ``https://epaper.stcn.com/col/YYYYMM/DD/node_A001.html``
  - **入口需两跳**(易踩): ``epaper.stcn.com/`` 是 ``browserRedirect()`` JS 壳, 且
    移动/桌面两支**同指** ``./col/index.html``; 真实内容在 ``col/YYYYMM/DD/`` 下。
  - **每个 node 页内嵌同一份「当日全日文章列表」**(实测 A001/A002/A008 三页各 494 条
    唯一 URL 完全相同) ⇒ **单次 1 个请求即得当日全量**, 无需逐版抓。
- 文章链接形态: ``<a href="../../../con/YYYYMM/DD/content_NNNNNNN.html">标题</a>``
- 时间口径: 正文页只有**日期精度**(实测标记 ``2026-09-14 00:00``, 无时分) ⇒
  ⇒ **有意不设** ``published_at``, 由 ``run_batch._doc_published_at`` 回退到
  ``publish_date`` = 刊期日: 这是日刊源的**知识 PIT**(该日晨间即公开可得), 且回补历史日
  时不会把 2016 年文章标成今日 (若改设抓取时刻, 回补语义即错)。同 ``cctv`` 日更源头例。

**公告类过滤 (业主裁决 2026-09-14「按标题特征排除」)**
当日全量列表 **93% 是「信息披露」版公告** (实测 2026-09-11: 494 条中 459 条公告),
这些已由 ``cninfo`` 巨潮公告完整覆盖; 不过滤会把 93% 的噪音灌进 documents 并稀释入池
信号。过滤后每日仅留 **~33 条新闻/评论**, 这才是增量。过滤为**纯标题特征正则**
(共用 ``epaper_common.is_announcement_title``, 禁同语义双实现), 与 ``run_batch`` 的题材库口径无关。

档位
====
**L1** —— 实测跨 2008-06 → 2026-09 共 **21/23 采样日**可按任意历史日期重抓
(仅 2 个未命中, 经核为**端午休刊**而非能力缺口); 档位下限 ≈2008-05
(``200805/05`` 起返回空壳)。这是本轮四家证券报中唯一 L1。

失败契约
========
网络失败 (含非 2xx 状态码)、解析 0 条 (页面改版/风控) 均**上抛**, 由调用方记
source_health 红 —— 静默返回 [] 会被记成「健康但 0 行」假绿 (R3-32/R3-33 同型:
不判状态码会让限流响应体被当「无数据」)。
**注**: 「当日列表全为公告、过滤后 0 条新闻」是**合法结果**(如节前淡日), 但实测
每日恒有 17+ 条新闻, 故仍按「解析 0 条即上抛」处理更保守 —— 真出现全公告日会红,
属可接受的误报方向 (宁可可见, 不可静默)。

**「该日无版面」与「页面改版」分开定性 (2026-10-06 一手取证)**
============================================================
休刊日站方**不返回 404**, 而是把不存在的 node 页软跳转到 ``epaper.stcn.com/index.htm``
—— 一个 1480 字节的 ``browserRedirect()`` JS 壳 (再跳 ``./col/index.html``)。
``raise_for_status()`` 判不出 (HTTP 200), 空壳遂被当「已取到页面」送进解析, 在解析 0 条处
自述成「疑似页面改版」。2026-10-05 六缺口③ 诊断即被这条**假因**带偏 —— 逐日扫描
(2026-09-18~10-06, ``tmp/stcn_zqrb_probe/sweep.txt``) 显示**有版面 ⇔ 交易日**
(交易日 40–142 KB; 休市日恒为 1480 B 壳), 同轮直调 ``fetch_stcn_news(2026-09-30)``
得 29 条 (与生产库 ``n_rows``=29 一致), 且 ``col/index.html`` 自称当期仍是 ``20260930``;
无 403/验证码等风控迹象, 页面结构与正则未变。真因是国庆休市 (上证公告〔2026〕22号:
10-01~10-07 休市; 09-25~09-27 中秋休市) 当日无版面 ⇒ **不是源故障**。
两条路径**都上抛** (仍记 ``ok=0``), 只是原因可区分; 「解析 0 条 (疑似页面改版)」此后
只对**真版面页**成立。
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

logger = logging.getLogger("intel.fetchers_stcn")

_STCN_ISSUE = "https://epaper.stcn.com/col/{ym}/{dd}/node_A001.html"
_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)
# 带标题的文章锚点 (非图片热区 <Area>); 标题 6~90 字, 与实测页形态一致
_STCN_ART_RE = re.compile(
    r"""<a[^>]*href=["']([^"']*content_\d+\.html)["'][^>]*>([^<]{6,90})</a>"""
)
_STCN_MAX_TITLE = 100
# 版面缺失的**软失败**标记 (2026-10-06 一手实测): 休刊日站方以 200 + 该 JS 壳作答,
# 状态码判不出。定性理由与一手证据见模块 docstring「该日无版面与页面改版分开定性」。
_STCN_SHELL_MARK = "browserRedirect"
# 已知的**壳落点** (2026-10-06 一手实测两种形态): 休刊日软跳转终点 ``index.htm``
# (桌面/移动两支同指) 与其再一跳的 ``./col/index.html``。
# ⚠ 独立审计 B3 (2026-10-06): 软跳转信号**不得**对「任何**跳出该日目录的重定向都判缺失**
# —— 那过宽: 跨主机 / CDN / 路径规范化重定向的落点仍可能是真版面页, 会被误判成
# 「该日版面不存在」(休刊假阴)。故信号①收紧为「落点后缀 ∈ 本元组**且**已离开该日
# 刊期目录」; 其余重定向**不判缺失**, 落回解析, 由「解析 0 条」兜底 (改版信号同路)。
_STCN_SHELL_LANDINGS = ("/index.htm", "/col/index.html")
# 档位下限 (L1 声明的地板): 早于该日返回空壳, 回补入口据此设闸
REACH_FLOOR = _dt.date(2008, 6, 1)
# 轻量重试 (传输层失败; 解析 0 条不在此列 —— 那是页面改版信号, 须立即上抛)
_STCN_RETRIES = 3
_STCN_RETRY_BACKOFF_S = 1.0


def _missing_issue_evidence(resp: Any, issue_path: str, text: str) -> str:
    """返回「该日版面不存在」的证据串; 空串 = 未发现缺失证据 (可进解析).

    两个信号 (任一命中即判缺失): ① 请求被软跳转到**已知壳落点**
    (``_STCN_SHELL_LANDINGS``) **且**已离开该日刊期目录; ② 正文是站方 JS 壳。
    信号②不依赖跳转 —— 反向代理/缓存直接在原 URL 上回壳时同样拦得住。
    **跳出该日目录但落点不是已知壳**的其它重定向不判缺失 (独立审计 B3, 2026-10-06):
    其落点仍可能是真版面页, 判缺失会造「休刊假阴」; 交由「解析 0 条」兜底。
    """
    final_url = str(getattr(resp, "url", "") or "")
    landing = final_url.split("?", 1)[0].split("#", 1)[0]
    if final_url and issue_path not in final_url and landing.endswith(_STCN_SHELL_LANDINGS):
        return f"服务器未提供该日版面页 (软跳转到 {final_url})"
    if _STCN_SHELL_MARK in text:
        return "返回站方 JS 壳页 (browserRedirect), 非版面页"
    return ""


def _fetch_issue_text(day: _dt.date) -> str:
    """抓当日版面页 HTML, 传输层失败短重试后上抛.

    **版面缺失 (休刊/未发布) 与页面改版分开定性**: 软跳转壳是确定性结果, 但仍走满
    短重试 (抗瞬时 CDN/反代抖动), 只是终态 reason 写「该日版面不存在」, 不得自述成
    「页面改版」—— 后者会把休刊误报成源故障 (2026-10-05 六缺口③ 的实际误诊面)。
    """
    import time

    ym, dd = f"{day:%Y%m}", f"{day:%d}"
    url = _STCN_ISSUE.format(ym=ym, dd=dd)
    issue_path = f"/col/{ym}/{dd}/"
    last_err: Exception | None = None
    missing = ""
    for attempt in range(1, _STCN_RETRIES + 1):
        try:
            resp = httpx.get(
                url,
                headers={"User-Agent": _UA},
                timeout=25,
                follow_redirects=True,
            )
            # 状态码必须判: 限流/错误页不得被当「无数据」(R3-32/33 同型)
            resp.raise_for_status()
            body = resp.content.decode("utf-8", errors="replace")
            missing = _missing_issue_evidence(resp, issue_path, body)
            if not missing:
                return body
            logger.warning(
                "证券时报 %s 版面缺失 (第 %d/%d 次): %s", day, attempt, _STCN_RETRIES, missing
            )
        except Exception as e:  # 统一短重试, 耗尽后上抛
            last_err = e
            missing = ""  # 终态 reason 取最后一次尝试的形态
            logger.warning("证券时报 %s 抓取失败 (第 %d/%d 次): %s", day, attempt, _STCN_RETRIES, e)
        if attempt < _STCN_RETRIES:
            time.sleep(_STCN_RETRY_BACKOFF_S * attempt)
    if missing:
        raise RuntimeError(
            f"证券时报 {day} 该日版面不存在 ({missing}; 休刊/版面未发布, 非页面改版)"
        )
    raise RuntimeError(f"证券时报 {day} 电子报抓取失败 ({_STCN_RETRIES} 次重试耗尽)") from last_err


def _abs_url(raw: str, day: _dt.date) -> str:
    """``../../../con/YYYYMM/DD/content_N.html`` → 绝对 URL."""
    rel = raw.strip().lstrip("./")
    if rel.startswith("http"):
        return rel
    return f"https://epaper.stcn.com/{rel}"


def fetch_stcn_news(
    until: _dt.date,
    *,
    max_items: int = 0,
    expected_sink: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """证券时报电子报当日新闻/评论 (已按标题特征排除公告类).

    ``until`` = 刊期日 (取当日刊; 列表内文章均为该日刊出)。跨版去重, 公告类过滤见
    模块 docstring。``max_items`` > 0 时限总条数 (冒烟/回补用); 默认 0 = 不限。

    历史回放: 电子报按日期寻址 ⇒ 传历史 ``until`` 即重抓该日刊, 天然无未来泄漏。

    ``expected_sink`` 非 None 时 (2026-10-15 应采条目观测面): 把**本轮扫描到的每条
    版面页条目** (含被公告类/残片/重复过滤挡掉的) 以 ``collect_expected.listing_entry``
    的形状 append。时间语义 = **刊期日** (日刊只有日期精度, 正文页 ``00:00`` 是占位)
    ⇒ ``listed_at`` 取该日 ``00:00:00+08:00``、``time_precision=day``; 该档只作窗口
    定位, **不得**据此算分钟级延迟 (契约 §4)。
    """
    text = _fetch_issue_text(until)
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    dropped_ann = 0
    dropped_junk = 0
    for match in _STCN_ART_RE.finditer(text):
        url = _abs_url(match.group(1), until)
        title = match.group(2).strip()
        if not title and not url:
            continue  # 无题无键 = 非条目
        # 过滤原因 (与既有判据同序同名, 只额外留痕, 不改过滤结果)
        note = ""
        if not title or url in seen:
            note = "filtered:parse" if not title else "filtered:dup"
        elif is_announcement_title(title):
            note = "filtered:announcement"
        elif is_low_quality_title(title):
            note = "filtered:junk"
        if expected_sink is not None:
            expected_sink.append(
                listing_entry(
                    url=url,
                    title=title[:_STCN_MAX_TITLE],
                    listed_date=until,
                    eligible=not note,
                    note=note,
                )
            )
        if not title or url in seen:
            continue
        seen.add(url)
        if note == "filtered:announcement":
            dropped_ann += 1
            continue
        if note == "filtered:junk":
            # 模板残片 (--> / +u.userName + / 裸数字): 汉字数闸兜住。
            # 2026-09-15 首轮验收实证 zqrb 抓到 '1 1 -->' 并作为「新闻」入池。
            dropped_junk += 1
            continue
        out.append(
            {
                "url": url[:300],
                "title": title[:_STCN_MAX_TITLE],
                "content": "",  # 同 xinhua_roll/cs_news: 快讯族只取标题
                "publish_date": until.isoformat(),
                # **有意不设 published_at**: 日刊只有日期精度 (正文页标记 00:00 是占位),
                # 由 run_batch._doc_published_at 回退到 publish_date = 刊期日 —— 这正是
                # 日刊源的**知识 PIT**(该日晨间即公开可得), 且回补历史日时不会把 2016 年
                # 文章标成今日 (若改设抓取时刻, 回补语义即错)。同 cctv 日更源头例。
                "symbols": [],
                "author": "证券时报",  # 权威分恒 0.85 (与注册表声明一致)
                "_src": "stcn_news",  # 显式源标记 (run_batch source_id 权威)
            }
        )
        if max_items and len(out) >= max_items:
            # break 而非 return: 走下方同题去重与统一日志 (两条出口语义须一致)
            logger.info("证券时报 %s 达 max_items=%d 上限", until, max_items)
            break
    # 同题去重 (2026-09-15 首轮验收): 同一文章因印在多个版面而生成多个 URL,
    # 幂等键按 URL 派生 ⇒ 会重复入库并放大信号。胜者取 URL 字典序最小者
    # (确定性, 跨跑稳定; 见 epaper_common.dedupe_by_title 的理由)。
    out, dropped_dup = dedupe_by_title(out)
    if not out:
        raise RuntimeError(
            f"证券时报 {until} 解析 0 条 (已取到该日目录下的响应, 但未匹配到文章锚点, "
            f"疑似页面改版/风控; 已过滤公告 {dropped_ann} / 残片 {dropped_junk} 条), "
            "整路失败上抛"
        )
    logger.info(
        "证券时报 %s: %d 条新闻 (过滤公告 %d / 残片 %d / 同题去重 %d 条)",
        until,
        len(out),
        dropped_ann,
        dropped_junk,
        dropped_dup,
    )
    return out


__all__ = ["REACH_FLOOR", "fetch_stcn_news"]
