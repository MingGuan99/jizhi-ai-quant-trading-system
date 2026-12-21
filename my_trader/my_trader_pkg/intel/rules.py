"""intel 规则层 — L0 噪音过滤 + 公告/文本事件分类 (v11 五层漏斗的第 0 层).

纯规则零成本. LLM (L2/L3) 的热插位在 llm.py; 本模块的判定是
规则版管线的事实来源, Phase 1 接入 LLM 后仍保留作为前置漏斗
(能规则不模型 —— v11 §5.1 原则).
"""

from __future__ import annotations

import re
from dataclasses import dataclass

# ---- L0 噪音模式 (例行/程序性公告, 无人交易该信息) ----
_NOISE_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(p)
    for p in (
        r"(董事会|监事会|股东(大)?会).{0,12}(决议|会议|通知)",
        r"(年度|半年度|季度)?报告(全文|摘要)$",
        r"(年度|半年度|季度)?报告\s*[（(][^（）()]{0,12}[）)]$",
        r"(更正|补充|延期)(公告|说明)",
        r"募集资金(存放|使用)专项",
        r"(投资者关系活动记录|接待日活动|路演)",
        r"(利润分配|分红派息)实施",
        r"(取得|获得)发明?专利",
        r"(完成|办理)工商(变更|登记)",
        r"(会计(政策|估计)变更|审计机构变更|续聘)",
        r"(选举|辞任|聘任).{0,8}(董事|监事|高级管理人员|总裁|经理)",
        r"(召开|取消).{0,6}(说明会|交流会|网上说明)",
        r"(股票交易异常波动)(公告)?(无应披露|不存在)",
        r"风险提示(性)?公告$",
    )
)

# ---- 业绩超预期强关键词 (公告/新闻双通道共用, 8-20 复盘新增) ----
# 只收正向已实现形式 (正式财报/业绩快报的实际数字); 预告形式
# (预增/预盈/扭亏) 仍由下方「业绩预增」档承接, 两档不重叠。
# 入池路径 = 公告通道 (带标的代码); 新闻通道个股快讯无代码,
# 分类口径一致仅落库留痕 (无标的映射不入池, 防财报季池暴涨)。
_EARNINGS_BEAT_KWS: tuple[str, ...] = (
    "业绩超预期",
    "净利润同比增长",
    "净利润同比增",  # 兼容无「长」字的快讯口径 (净利[润]同比增 非连续子串, 两形均须单列)
    "净利同比增",
    "业绩大增",
    "净利大增",
    "利润翻倍",
    "净利翻倍",
)

# ---- 事件分类规则 (顺序即优先级: 先命中先归属) ----
# (event_kind, direction, verifiability, 强关键词列表)
_KIND_RULES: tuple[tuple[str, str, str, tuple[str, ...]], ...] = (
    ("业绩超预期", "利好", "兑现型", _EARNINGS_BEAT_KWS),
    ("业绩预增", "利好", "兑现型", ("业绩预增", "净利润预增", "预盈", "扭亏为盈", "净利预增")),
    (
        "业绩预减",
        "利空",
        "兑现型",
        ("业绩预减", "预亏", "净利润下降", "净利润同比下降", "亏损扩大"),
    ),
    ("中标合同", "利好", "兑现型", ("中标", "预中标", "签订重大合同", "签署重大合同", "中标公告")),
    ("回购", "利好", "兑现型", ("回购股份", "回购公司股份", "回购计划", "拟回购")),
    ("增持", "利好", "预期型", ("拟增持", "增持计划", "计划增持")),
    ("减持", "利空", "预期型", ("拟减持", "减持计划", "计划减持", "减持股份")),
    (
        "重组并购",
        "利好",
        "预期型",
        ("重大资产重组", "发行股份购买资产", "筹划收购", "拟收购", "并购"),
    ),
    (
        "立案处罚",
        "利空",
        "兑现型",
        ("立案调查", "立案", "警示函", "行政处罚", "监管措施", "问询函"),
    ),
    ("质押", "利空", "预期型", ("质押", "平仓")),
    ("合作协议", "利好", "预期型", ("战略合作", "签署合作", "达成合作", "框架协议", "签署协议")),
    ("扩产投产", "利好", "预期型", ("投资建设", "扩产", "拟投建", "开工", "投产", "量产")),
    ("定增募资", "中性", "预期型", ("定向增发", "非公开发行", "向特定对象发行")),
)

# magnitude 提级关键词 (公司级 → 行业级)
_MAGNITUDE_UP = ("重大", "百亿", "千亿", "国家级", "突破", "首家", "第一", "全球")

# ---- 政策新闻分类 (新闻通道专用, 与公告事件规则分开) ----
# 政策发布载体词 → event_kind="政策发布"; 方向由政策动词定 (支持类利好 /
# 限制类利空 / 其余中性). magnitude 由调用方按 news_impact.magnitude_of
# 覆盖 (政策最低行业级, 国家级看关键词).
_POLICY_PUBLISH = (
    "印发",
    "出台",
    "发布",
    "发文",
    "意见",
    "规划",
    "方案",
    "试点",
    "专项",
    "行动计划",
    "若干措施",
    "通知",
    "政策",
    "办法",
    "条例",
    "细则",
)
_POLICY_POSITIVE = (
    "支持",
    "鼓励",
    "加快",
    "促进",
    "补贴",
    "补助",
    "加大",
    "培育",
    "扶持",
    "发展",
    "建设",
    "振兴",
    "推广",
    "保障",
    "助力",
)
# 机构名含利空词「监管」子串 (证监会/银保监会/金融监管总局/市场监管总局):
# 利空扫描前先掩码机构名, 防机构名被误当利空动词 —— 动作动词 (监管新规/
# 整治) 原样保留照样命中 (PR#3727 独立审计 F-1: 证监会支持性政策被误判利空)
_POLICY_AGENCY_MASK = ("银保监会", "金融监管总局", "市场监管总局", "证监会")

_POLICY_NEGATIVE = (
    "限制",
    "规范",
    "收紧",
    "监管",
    "整治",
    "叫停",
    "遏制",
    "禁止",
    "严控",
    # 宏观/地缘利空标记 (2026-08-20 复盘: 美联储纪要鹰派/对伊制裁被判利好,
    # 正向词「支持」全文误命中「支持加息」—— 利空词表补宏观紧缩与地缘冲突族)
    "加息",
    "鹰派",
    "制裁",
    "经济战",
    "经济孤立",
    "军事冲突",
    "战争升级",
    "关税",
    "没有出现降息",
)

_MIN_TITLE_LEN = 6

# B3 否定语境事件 (2026-09-09 轮 8 钉子清偿): 「终止/取消/撤回/暂停 + 重组/收购/并购」
# = 利好期待落空判利空 (原「重大资产重组」档非利空, 终止筹划仍判中性/利好)。
_NEGATED_EVENTS: tuple[tuple[tuple[str, ...], tuple[str, ...], str], ...] = (
    (
        ("终止", "取消", "撤回", "暂停", "中止"),
        ("重组", "收购", "并购", "发行股份"),
        "重组并购",
    ),
)
# B3 质押让渡前缀: 「解除/终止/注销质押」是风险缓释形态, 不得按质押利空。
_PLEDGE_RELEASE = ("解除", "终止", "注销")


def _is_pledge_release(text: str) -> bool:
    """质押让渡判定: 文本含「解除质押」/「终止质押」/「注销质押」形态."""
    return any((f"{pre}质押" in text) or (f"{pre} 质押" in text) for pre in _PLEDGE_RELEASE)


@dataclass(frozen=True)
class RuleVerdict:
    """规则层判定结果 (L2 粗分类的规则版同构)."""

    is_noise: bool
    event_kind: str = "其他"
    direction: str = "中性"
    verifiability: str = "预期型"
    magnitude: str = "公司级"
    matched_keyword: str = ""
    confidence: float = 0.4  # 规则版置信度: 强关键词命中 0.75, 未命中 0.4


def is_noise(title: str, content: str = "") -> bool:
    """L0 噪音判定: 例行程序性公告 / 超短标题."""
    if len(title.strip()) < _MIN_TITLE_LEN:
        return True
    return any(p.search(title) for p in _NOISE_PATTERNS)


def classify(title: str, content: str = "") -> RuleVerdict:
    """事件分类 (v4 §3.3 JSON schema 的规则版同构).

    只看标题优先 (公告标题信息密度最高), 标题无命中再扫正文前 500 字.
    """
    if is_noise(title, content):
        return RuleVerdict(is_noise=True)
    text = f"{title}\n{content[:500]}"
    # B3 否定语境优先 (先于常规档): 终止筹划重组/收购 → 利空
    for negs, evs, kind in _NEGATED_EVENTS:
        if any(n in title for n in negs) and any(e in title for e in evs):
            mag = "行业级" if any(m in text for m in _MAGNITUDE_UP) else "公司级"
            return RuleVerdict(
                is_noise=False,
                event_kind=kind,
                direction="利空",
                verifiability="预期型",
                magnitude=mag,
                matched_keyword=next(n for n in negs if n in title),
                confidence=0.75,
            )
    # B3 质押让渡: 整个文本含解除/终止质押形态则质押档失效
    pledge_released = _is_pledge_release(text)
    for kind, direction, verif, kws in _KIND_RULES:
        for kw in kws:
            if kw in title:
                if pledge_released and kind == "质押":
                    break
                mag = "行业级" if any(m in text for m in _MAGNITUDE_UP) else "公司级"
                return RuleVerdict(
                    is_noise=False,
                    event_kind=kind,
                    direction=direction,
                    verifiability=verif,
                    magnitude=mag,
                    matched_keyword=kw,
                    confidence=0.75,
                )
    for kind, direction, verif, kws in _KIND_RULES:
        for kw in kws:
            if kw in content[:500]:
                if pledge_released and kind == "质押":
                    continue
                return RuleVerdict(
                    is_noise=False,
                    event_kind=kind,
                    direction=direction,
                    verifiability=verif,
                    magnitude="公司级",
                    matched_keyword=kw,
                    confidence=0.6,
                )
    # 未命中强关键词: 非噪音但需人工复核 (v4 幻觉防御第 3 条的规则版)
    return RuleVerdict(is_noise=False, confidence=0.4)


def classify_policy(title: str, content: str = "") -> RuleVerdict:
    """政策新闻分类 (新闻通道专用): 政策发布载体 + 政策方向动词.

    方向判定优先于载体判定: 无发布动词但含「整治/限制」等利空动词的
    新闻同样是政策动作 (如「市场监管总局整治行业乱象」), 不能因缺
    「印发」字样退回低置信. 无政策载体词且无方向词 → 默认低置信
    (普通公司新闻留给调用方按 news_impact 阈值裁决, 不误杀).

    机构名掩码 (F-1): 「证监会/银保监会/金融监管总局/市场监管总局」含
    利空词「监管」子串, 利空扫描前掩去机构名, 防支持性政策被误判利空;
    真利空的动作动词 (监管新规/整治) 不受影响.
    """
    if is_noise(title, content):
        return RuleVerdict(is_noise=True)
    text = f"{title}\n{content[:2000]}"
    has_publish = any(k in text for k in _POLICY_PUBLISH)
    # 方向判定: 利空词在标题+正文前 500 字内优先 (宏观紧缩/地缘冲突族),
    # 其次标题正向词, 最后正文正向词 —— 利空优先杜绝「支持加息」类
    # 正向词误带飞 (8-20 复盘); 利空窗口收窄到 500 字防长文尾部误伤
    neg_window = f"{title}\n{content[:500]}"
    for _agency in _POLICY_AGENCY_MASK:  # F-1: 机构名掩码 (含「监管」子串)
        neg_window = neg_window.replace(_agency, "")
    neg_kw = next((k for k in _POLICY_NEGATIVE if k in neg_window), "")
    if neg_kw:
        direction = "利空"
    elif (
        any(k in title for k in _POLICY_POSITIVE)
        or has_publish
        and any(k in content[:500] for k in _POLICY_POSITIVE)
    ):
        direction = "利好"
    else:
        direction = "中性"
    if not has_publish and direction == "中性":
        # 个股业绩快讯 (8-20 复盘: 「净利同比增 368%」类无政策载体词,
        # 旧口径退回 conf 0.4 中性黑洞) —— 借用公告通道「业绩超预期」
        # 口径归类落库; 入池与否仍由调用方映射链裁决 (个股快讯无
        # 标的代码, 实际入池走公告通道)
        beat_kw = next((k for k in _EARNINGS_BEAT_KWS if k in text), "")
        if beat_kw:
            return RuleVerdict(
                is_noise=False,
                event_kind="业绩超预期",
                direction="利好",
                verifiability="兑现型",
                magnitude="公司级",
                matched_keyword=beat_kw,
                confidence=0.75,
            )
        return RuleVerdict(is_noise=False, confidence=0.4)
    return RuleVerdict(
        is_noise=False,
        event_kind="政策发布",
        direction=direction,
        verifiability="预期型",
        magnitude="行业级",  # 政策最低按行业级看待, 国家级由 news_impact 覆盖
        matched_keyword=(neg_kw or next((k for k in _POLICY_PUBLISH if k in text), "")),
        confidence=0.75,
    )


__all__ = ["RuleVerdict", "classify", "classify_policy", "is_noise"]
