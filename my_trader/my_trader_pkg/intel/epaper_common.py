"""**证券报类**采集通道的共享判定件 (2026-09-14 抽取, 2026-09-15 扩围).

适用源: cs_news(中国证券报 mi4rss) / stcn_news(证券时报电子报) / zqrb_news(证券日报电子报)
—— 三家同属四大证券报, 标题质量与同题去重的语义相同 (电子报与 mi4rss 只是取数形态不同)。

定位
====
四大证券报的电子报通道形态高度同构 (日期化版面页 + 带标题锚点 + 当日全量列表),
但**每家的 URL 模板与锚点正则是各自的**(属源配置, 不是重复语义), 故只把**语义相同**
的那一件抽到这里: **公告类标题判定**。

若各自持有一份, 改一处不改另一处即产生漂移 —— 违反 `authority_sources.md` 的
「禁同语义双实现」。来源=业主裁决 (2026-09-14「按标题特征排除」)。

为什么按标题排除公告
====================
电子报当日全量列表里 **公告类占 88%–93%** (实测: 证券日报 09-11 = 298 条中 261 条;
证券时报 09-11 = 494 条中 459 条), 这些是上市公司法定披露, **已由 ``cninfo`` 巨潮公告
完整覆盖**。不过滤会把近九成噪音灌进 ``documents`` 并稀释入池信号; 过滤后每家每日留
~33 条新闻/评论, 那才是增量。

判定边界 (诚实说明)
====================
纯**标题关键词**匹配, 不做版面归属判定 —— 电子报的文章 URL 不含版次
(正文页才有「A001版」标记), 逐条抓正文去补一次版次属空转护栏, 故不采纳。
代价: 少量「评论版里标题含『通知』字样」的稿子会被误排 (保守方向: 宁漏噪音,
不灌噪音); 反之含有公告关键词但实为评论的标题不会漏 —— 实测未见该形态。
"""

from __future__ import annotations

import re
from typing import Any

# 公告类标题特征 (法定披露语汇)。新增关键词只改这一处, 全部电子报源同步生效。
ANN_TITLE_RE: re.Pattern[str] = re.compile(
    r"公告|通知|决议|报告书|说明书|招股|中签|发行结果|股东会|董事会|监事会|回购|减持|"
    r"增持|股权激励|募集|独立董事|律师事务所|会计师事务所|保荐|上市公告|风险提示|"
    r"业绩预告|停牌|复牌|更正|澄清|致歉|说明会|票面利率|兑付|赎回|付息|转股|回售"
)


def is_announcement_title(title: str) -> bool:
    """标题是否属公告类 (应排除)。"""
    return bool(ANN_TITLE_RE.search(title or ""))


# ---------------------------------------------------------------- 标题质量闸
# 2026-09-15 首轮验收发现: zqrb_news 抓到一条 JS 残片 `'1 1 -->'` (汉字 0) ——
# 它既非公告、长度也过 6 字闸, 于是作为「新闻」入池。电子报版面页里混着模板
# 残片 (``-->`` / ``+u.userName +`` / 裸数字), 必须按**汉字数**兜住。
# 阈值取 4: 实测三源全部正常标题汉字数 ≥6 (最短 '创造 发现 分享' = 6), 残片 = 0;
# 4 给正常短标题留余量, 同时挡死一切无汉字/极少汉字的模板残片。
#
# **适用边界**: 本闸只上**电子报**源 (stcn_news / zqrb_news) —— 残片是 HTML 版面页的
# 模板噪声。cs_news (中证报 mi4rss) 是结构化 JSON, 2026-09-15 实测残片 **0**, 故
# 不挂本闸 (给不触发的路径加闸 = 空转护栏); 它只用同题去重 (其缺陷是 YW/TT 双 feed 重复)。
MIN_TITLE_CJK = 4
_CJK_RE: re.Pattern[str] = re.compile(r"[一-鿿]")


def cjk_count(text: str) -> int:
    """标题内汉字个数."""
    return len(_CJK_RE.findall(text or ""))


def is_low_quality_title(title: str) -> bool:
    """标题是否为模板残片 (汉字数 < ``MIN_TITLE_CJK``), 应排除."""
    return cjk_count(title) < MIN_TITLE_CJK


# ---------------------------------------------------------------- 同题去重
# 2026-09-15 首轮验收发现: **同一篇文章在电子报里印在多个版 (或同时出现在
# 中证报 YW/TT 两个 feed), 生成多个不同 URL**, 而本系统的幂等键是
# ``doc_id = make_doc_id(source, url)`` ⇒ 同一头条被入库 2 次、被打分 2 次、
# 可能入池 2 次 (信号被放大)。实测同日重复率: stcn 21% / zqrb 18% / cs_news 1.4%。
# 已证实为同一文章 (stcn 两 URL 的 60 字块重合 88% + 双向包含探针命中;
# zqrb 两 URL 正文 9300 vs 9314 字符, 差异仅在侧栏导航)。
#
# **胜者取 URL 字典序最小者** —— 必须确定性: 幂等键由 URL 派生, 若同一次抓取
# 在不同时刻选出不同 URL, doc_id 会翻新 ⇒ 造出跨跑重复 (正是 xinhua_roll 那条
# 「采集时刻入键」教训的同型陷阱)。字典序与站方 content_id 单调性一致, 跨跑稳定。


def dedupe_by_title(rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], int]:
    """按标题归一后去重, 保留 URL 字典序最小者; 返回 (去重后列表, 丢弃条数).

    保持原始顺序 (输出顺序稳定, 便于与落库读数比对)。空标题不参与去重
    (不应出现 —— 已由各 fetcher 的标题长度闸挡住), 原样保留。
    """
    best: dict[str, str] = {}
    for r in rows:
        key = _norm_title(str(r.get("title") or ""))
        if not key:
            continue
        url = str(r.get("url") or "")
        if key not in best or url < best[key]:
            best[key] = url
    kept: list[dict[str, Any]] = []
    for r in rows:
        key = _norm_title(str(r.get("title") or ""))
        if not key or str(r.get("url") or "") == best.get(key):
            kept.append(r)
    return kept, len(rows) - len(kept)


def _norm_title(title: str) -> str:
    """标题归一 (去全部空白) —— 同题判定用, 不用于落库值."""
    return re.sub(r"\s+", "", title or "")


__all__ = [
    "ANN_TITLE_RE",
    "MIN_TITLE_CJK",
    "cjk_count",
    "dedupe_by_title",
    "is_announcement_title",
    "is_low_quality_title",
]
