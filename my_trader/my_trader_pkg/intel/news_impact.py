"""新闻重要性打分 — 权威度×涉及面 双因子 NewsImpact (纯规则零成本).

v11 五层漏斗的新闻通道前置: 新闻与公告不同, 「谁说的 / 说多大的事」比
「什么类型」更决定影响力. 本模块给每条新闻打 0-1 影响力分, 低于阈值的
新闻只落库留痕不进池 (成本闸门), 高分政策新闻走题材映射链入池.

权威度 (来源媒体分级, 采集时按作者打标)
========================================
- 新闻联播/新华社/人民日报/央视 = 1.0 (央媒头条级, 联播必播=最高定调)
- 财联社/证券时报/中证报/上证报 = 0.85 (专业财经媒体)
- 同花顺/新浪/门户快讯 = 0.7 (聚合滚动流, 权威度中等)
- 其他/未知 = 0.5 (保守下限)

涉及面 (magnitude, 标题关键词硬判)
==================================
- 国家级: 国务院/中央/部委名/国常会/政治局/规划纲要等 → 1.0
- 行业级: 行业/产业/板块等 → 0.7
- 公司级: 其余 → 0.4

NewsImpact = 权威度 × 涉及面. 头条 = 央媒权威 + 国家级涉及面.
部委名表是「部委快讯」的硬判依据 (30+ 部委/直属机构, 命中即国家级).

DSH 边界: 关键词表硬判是确定性规则层, DSH 无拟合点, 自研.
"""

from __future__ import annotations

from dataclasses import dataclass

# ---- 部委/直属机构名 (部委快讯硬判依据, 命中标题即国家级涉及面) ----
_MINISTRY_KEYWORDS: tuple[str, ...] = (
    "发改委",
    "工业和信息化部",
    "工信部",
    "农业农村部",
    "商务部",
    "财政部",
    "人民银行",
    "央行",
    "证监会",
    "银保监会",
    "金融监管总局",
    "国资委",
    "科技部",
    "交通运输部",
    "住建部",
    "水利部",
    "生态环境部",
    "自然资源部",
    "应急管理部",
    "市场监管总局",
    "国家能源局",
    "国防科工局",
    "国家卫健委",
    "卫健委",
    "教育部",
    "文化和旅游部",
    "民政部",
    "人社部",
    "税务总局",
    "海关总署",
    "统计局",
    "外汇局",
    "网信办",
    "粮食和储备局",
    "国家粮食",
)

# ---- 国家级定调词 (政策发布载体, 与部委名并集) ----
_NATIONAL_KEYWORDS: tuple[str, ...] = (
    "国务院",
    "中央",
    "国常会",
    "政治局",
    "全国人大",
    "国家战略",
    "规划纲要",
    "五年规划",
    "专项行动",
    "国家级",
    "部委",
    "八部门",
    "多部门联合",
    "乡村振兴",
    "粮食安全",
    # 快讯头条标记词 (与 live_scan _S_MARKERS 对齐): 编辑人工标定的
    # 重磅事件词, 无机构名也能判国家级
    "重大突破",
    "首次",
    "重磅",
    "万亿",
)

# ---- 行业级词 ----
_INDUSTRY_KEYWORDS: tuple[str, ...] = (
    "行业",
    "产业",
    "产业链",
    "板块",
    "全市场",
    "A股",
    "市场",
)

# ---- 来源权威度 (author 字段 → 权威分) ----
# 权威表单实现上移至 source_registry.AUTHORITY_BY_VENDOR (采集 SPEC §7.3,
# 禁双实现); 本模块只保留判定逻辑, 权威分经 authority_for 引用注册表.
from my_trader_pkg.intel.source_registry import authority_for

_MAGNITUDE_WEIGHT = {"国家级": 1.0, "行业级": 0.7, "公司级": 0.4}


@dataclass(frozen=True)
class NewsImpact:
    """新闻影响力判定结果."""

    score: float  # 0-1 综合影响力 (权威度×涉及面)
    authority: float  # 来源权威分
    magnitude: str  # 国家级|行业级|公司级
    headline: bool  # 头条 (央媒权威 + 国家级涉及面)


def authority_of(author: str) -> float:
    """来源名 → 权威分 (注册表权威表单实现; 未知来源保守 0.5)."""
    return authority_for(author, 0.5)


def magnitude_of(text: str) -> str:
    """标题/正文 → 涉及面 (国家级 > 行业级 > 公司级)."""
    t = text or ""
    if any(k in t for k in _NATIONAL_KEYWORDS) or any(k in t for k in _MINISTRY_KEYWORDS):
        return "国家级"
    if any(k in t for k in _INDUSTRY_KEYWORDS):
        return "行业级"
    return "公司级"


def score_news(
    title: str, *, author: str = "", content: str = "", important: bool = False
) -> NewsImpact:
    """新闻 → NewsImpact. 标题优先, 标题无命中再扫正文 (联播「快讯」条目
    标题无信息量, 政策信号常在正文深处, 故全文扫描).

    ``important`` = 源站官方「重要」标记 (金十数据 important 字段):
    媒体编辑人工标定的重磅快讯 → 分数下限抬到 0.8 (直接进池门槛).
    """
    authority = authority_of(author)
    text = f"{title}\n{(content or '')[:2000]}"
    magnitude = magnitude_of(text)
    score = round(authority * _MAGNITUDE_WEIGHT[magnitude], 2)
    if important:
        score = max(score, 0.8)
    headline = authority >= 0.9 and magnitude == "国家级"
    return NewsImpact(score=score, authority=authority, magnitude=magnitude, headline=headline)


__all__ = ["NewsImpact", "authority_of", "magnitude_of", "score_news"]
