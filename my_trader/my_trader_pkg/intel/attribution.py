"""新闻→个股/题材关联统一入口 (信息源扩容 SPEC §9, C 线四层).

四层 (延迟/成本/覆盖面权衡):
- L1 实体词典 (entity_dict): 新闻明示公司名 → code 直提, <10ms 零成本;
- L2 题材成分映射 (theme_members + concept_members + theme_aliases):
  关键词/概念名 → 题材 → 受益标的 (core/major/peripheral), 机械可审计;
  扩展前过 E4 主体闸 (l2_subject_gate): 单条泛词/短别名命中只留题材行、不产成员码;
- L3 语义归因 (LLM): 仅 S 级/政策类/L1L2 未命中的高价值条目, 输出须经
  词典反解防幻觉, 预算硬顶 + 缓存 + 记账;
- L4 盘面验证 (event_impact 衰减库 + 对账): impact 先验与方向校准.

横切: 噪声过滤 (§9.10) / 新颖度 (§9.9) / 交叉印证 (§9.9) / 分级队列
(§8.5) 全部在本模块, 产物统一落 doc_attribution 表 (§9.7).

两个消费端共用: run_batch._process_news (批次) 与 live_scan (盘中).
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import logging
import math
import re
from typing import Any

logger = logging.getLogger("intel.attribution")


def _safe_conf(v: Any, default: float = 0.6) -> float:
    """LLM 输出的 confidence 兜底: 非数值/非有限 → default, 结果夹到 [0, 1]。

    R3-06 修复 (2026-09-13, 三轮审计 S2): 原实现直接
    ``float(item.get("confidence") or 0.6)`` —— 对 ``"高"``/dict 抛
    ``ValueError``/``TypeError``, 对 ``NaN``/``inf`` 原样放行。该值源自 LLM
    文本解析, 解析段不在 ``run_l3`` 的 try 内, 异常会穿透 ``live_scan`` 的单轮
    循环 → 水位线写回/源健康度/原始归档全被跳过 (整轮白跑且无留痕)。
    """
    if v is None:
        return default
    try:
        f = float(v)
    except (TypeError, ValueError):
        return default
    if not math.isfinite(f):
        return default
    return min(1.0, max(0.0, f))


# S 级判定: 政策文号形态 + 国家级关键词 (自 live_scan._S_MARKERS 上移,
# 本模块为唯一权威, live_scan 改由这里引用).
_DOC_NO_RE = re.compile(r"[\u4e00-\u9fa5]{2,12}〔\d{4}〕\s*\d+\s*号")
_S_MARKERS = (
    "国务院",
    "中央",
    "国家级",
    "重磅",
    "万亿",
    "重大突破",
    "首次",
    "万亿级",
    "部委",
    "发改委",
    "央行",
    "证监会",
    # 部委机构署名直发 (政策首发形态, 案例: 国家版权局印发《版权工作十五五规划》)
    "国家版权局",
    "国家发改委",
    "国家统计局",
    "工信部",
    "财政部",
    "商务部",
    "卫健委",
    "教育部",
    "科技部",
    "生态环境部",
    "农业农村部",
    "交通运输部",
    "文旅部",
    "金融监管总局",
    "十五五",
)

# 噪声过滤硬名单 (SPEC §9.10): 行情无关类标题/正文硬闸, 跳过 LLM 与入池供给
_NOISE_MARKERS = (
    "天气预报",
    "天气预警",
    "地震",
    "台风",
    "暴雨",
    "山洪",
    "足球",
    "篮球",
    "世界杯",
    "奥运",
    "全运会",
    "网球公开赛",
    "演唱会",
    "电影票房",
    "综艺",
    "颁奖典礼",
)

_CORROB_WINDOW_HOURS = 24


def is_s_level(title: str, content: str = "") -> bool:
    """S 级判定: 政策文号 或 国家级关键词命中 (规则硬判, 唯一权威)."""
    text = f"{title}\n{content[:300]}"
    if _DOC_NO_RE.search(text):
        return True
    return any(m in title for m in _S_MARKERS)


def is_noise(title: str, content: str = "") -> bool:
    return any(m in title or m in content[:200] for m in _NOISE_MARKERS)


# ── E4「L2 扩展主体闸」(task-3, 2026-10-15) ──────────────────────────────────
# 立法背景 (窗口 2026-09-30..2026-10-14, 快讯族 13 源活库复算): llm=False 的 L2
# 路径原实现「命中即扩展」——单条泛词/短别名命中就把**整个题材的核心/主要成员**
# 写成 code 级受益, 造成成片误关联:
#   * 委内瑞拉与黄金生产商签协议 (keywords『黄金』hits=1) → 贵金属 11 码;
#   * 国家统计局 9 月 CPI 快讯 (黄金饰品/数据存储设备/平板电脑) → 贵金属+存储+OLED 31 码;
#   * 商务部 2027 化肥进口关税配额 (alias『化肥』len=2) → 农业种业 13 码 + 磷化工 6 码;
#   * 美联储威廉姆斯谈 AI 估值 (keywords『显示』) → OLED 6 码;
#   * 美联储库克谈能源与农村 (keywords『农村』) → 农业种业 13 码。
# 判据面 (Lead 2026-10-15 / T5·T6 独立验证后的 F3→F4 收敛): (a)/(b)/(c) 在
# ``title + "\n" + content[:1500]`` (与 theme_match 同面) 上判; ④ 海外主体只在
# ``title + "\n" + content[:500]`` (文档主体面) 上判 —— 治「多主题国内综述只因正文某小节
# 出现一次海外机构名就整篇零码」(实测 live-14190b4d5fe65a09 28 个题材全闸, 其海外机构名
# 在 534 字 → 500 字面仍放行); F4 又把面从 200 扩到 500, 治「海外宏观稿的海外主体词只是
# 越过 200 字边界就被 ③ 放行」(3 条最小复现 279/396/319 各放出 6 码 OLED)。
# 只改 L2 展开面; L3 触发矩阵/预算/daily_cap (SPEC §9.4) 一字未动。
#
# 窗口实测 (13 源族 2026-09-30..2026-10-14, 29998 条; 活库只读副本全量重放; F4 定稿):
#   有题材命中 6697 → 被闸 3724 篇 · 4537 处 (doc,theme) / 掉码 3703 篇 · 净降 L2
#   成员码 31390 / 新增 0; 逐命中 = allow_a 529 · allow_b 979 · allow_c 2859 ·
#   gate_overseas_subject 402 · gate_generic_hit 4135; (a) >=4 字实名命中 529 处
#   **被闸 0 处**; F2 补录放回面 574 篇 · 678 处 · ~6315 码; F4 把「海外词越界放行」
#   从 42 篇/63 处/446 对压到 8 篇/18 处/137 对, 其中 131 对属 7 篇 F3 本意内的国内要闻
#   综述 (含 534 字处的国际货币基金组织), 真越界误关联仅 1 篇/6 对 (live-a84b162d5dc4e969);
#   M1 侧: 有 L2 成员码文档 3257→3226 (-0.11pp), L2 码总数 32787→32478 (-309);
#   T5 24 篇帧的 6 篇清晰误杀修好 4 篇 (残留 2: 深远海养殖/微短剧) ⇒ 折算 2/24 = 8.3%;
#   T1 样本评测 42/42 GREEN (FP=0/FN=0, 含恒瑞医药 A 股公告保留 code)。
#   裁剪版 48 篇帧闸错 7/48 = 14.6% (含 1 可争 8/48 = 16.7%), 保留为「不补词」的代价证据
#   (裁决: 加回『建设』需放回 86 篇/样本 7/12 跨域误放回, 只为救 1 篇真误杀)。
#   残留清单 (Lead 2026-10-15 裁决登记): ① news-90eb56a9834ac0db 水网建设投资 (救回词
#   建设/投资 已裁, 真误杀) ② live-3bdf5578ec535ca0 / live-520e9f8618023a17 (被裁词仅以
#   余承东职衔『投资』/正文『投资者』偶然命中) ③ news-33479eccb6543f1d 恒生科技/PCB 行情
#   —— **冲突导致的残留**: 唯一可救词是『涨幅』, 与统计局 CPI 负例 (正文含『涨幅』) 硬
#   冲突, 确认排除, 该篇无解 ④ live-a84b162d5dc4e969 美股行情稿 (F4 后仅存的越界误关联,
#   1 篇/6 对; 再扩面或更严结构规则会闸掉 F3 本意综述) ⑤「题材词即主体但 (c) 未覆盖」类
#   (上海金午盘价/鸿蒙智行交付/四川粮食增产/碳酸锂主力合约/深远海养殖/微短剧/中国高铁版图/
#   獐子岛种业)。
#
# 口径 (Lead 2026-10-15 指派标注): 本行数字为 **(doc, L2 题材成员码去重)** 口径; 与 T5 的
# **(doc, code 含 L1)** 口径不可直接互比, 差异 = 是否含 L1 行 / 是否排除 297 篇噪声稿 /
# 去重粒度 (噪声稿在 attribute 内提前 return, 重放台另调 theme_match 的明细非生产口径)。
# T5 口径为「掉码 4593 篇 / 净降 36764 对」。
_E4_SUBJECT_MARKERS = (
    "A股",
    "沪指",
    "深指",
    "创业板",
    "科创板",
    "北交所",
    "板块",
    "个股",
    "概念股",
    "龙头",
    "涨停",
    "股价",
    "上市公司",
    "公告",
    "业绩",
    "中标",
    "订单",
    "研报",
    "券商",
    "机构",
    "产业链",
    "量产",
    "开工",
    "投产",
    "政策",
    "规划",
    "印发",
    "核准",
    # R2 补录 (Lead 2026-10-15 裁决): 第二轮 ≥40 篇等距抽样判读得到的误杀特征补词, 逐词
    # 实测确认为**高精度** A 股主体词才会留在这里 (低精度词已删, 见下):
    #   跌停 (A 股行情用词, 原表有涨停无跌停) / 互动平台 (A 股互动易/互动平台) /
    #   海关总署 (中国贸易数据发布方)。
    # 已**删除**的低精度词 (实测跨域误放回): 『会议』(非海外 3/10 误放回, 含"遵义会议"→
    # 农业『种子』) 与『启用』(~6/10 误放回, 含小鹏"启用中文名"→vc-pe『PE』跨字) ⇒
    # 安徽省政府常务会议 / 隆基精控智能制造基地启用 两案例登记为**残留假阴** (资产层
    # 关键词治理方向, 本轮不修)。
    "跌停",
    "互动平台",
    "海关总署",
    # F2 补录 (Lead 2026-10-15 指派 / T5 独立验证判「不通过」的 25.0% 误杀): 只保留有实测
    # 精度支撑的词 —— 行情·资金面 + 商品/持仓数据 + 指向明确的实施方案。
    # **『涨幅』被排除**: 统计局 CPI 负例 (news-0730013b65331288) 正文含『涨幅』,
    # 收录它会让已验证的 31 码负例整体打回 (⑤→③ 放行), 违反「必翻转案例仍 0 码」。
    # **裁剪 (Lead 2026-10-15 二次裁决)**: 删『投资/建设/项目/通知/意见/产能/试点』——
    # 逐词 12 篇判读显示其放回面以跨域误放回为主 (《求是》民生建设→医药/地产/教育、
    # 戴蒙「建设数据中心」→idc、以色列机组通知→抽水蓄能), 且对 T5 帧的 6 篇误杀与
    # 2 篇残留一篇都没修到 (新闻联播要闻由 F3 主体面收敛修好) ⇒ 纯精度损失、无 FN 收益。
    "收评",
    "盘面",
    "跌幅",
    "净流入",
    "净流出",
    "成交额",
    "主力资金",
    "龙虎榜",
    "两市",
    "沪深",
    "现货",
    "期货",
    "库存",
    "持仓",
    "实施方案",
    # 『行动方案』Lead 两次清单均未列及: 实测窗口 6 篇放回全为国内政策正例
    # (安徽省政府常务会议「行动方案」、海水淡化《产业发展行动方案》×多篇),
    # 精度 6/6, 按「只留有实证精度支撑的词」原则保留。
    "行动方案",
)

#: 海外/国际机构主体词: 见 ``l2_subject_gate`` 次序 ④ —— (a)/(b) 与「A 股主体事件」
#: (c_hit + l1_hit) 成立时先放行; 其余海外主体文一律不扩展成员码。
#: **判定面 = 文档主体 ``title + content[:500]`` (F3→F4, Lead 2026-10-15 + T6 复验)**:
#: F3 用 200 字治「多主题国内综述只因正文某小节出现一次海外机构名就整篇零码」(实测
#: live-14190b4d5fe65a09「新闻联播要闻20条」28 个题材, 海外机构名在 534 字); T6 复验发现
#: 200 字面让「海外词只在 200 字之外」的**海外宏观稿**逃过否决 (3 条最小复现: 美联储@279 /
#: 欧洲央行@396 / 美联储@319, 各放出 6 码 OLED 跨域误关联, 14 篇抽样误关联 11/14 = 78.6%),
#: 故面扩到 500 字: 3 条复现落入面内被闸, 而 534 字的国内综述仍放行。备选「方案 2」(全文
#: 命中 + 无 L1 实体 + 无 >=4 字实名别名) 经实测会闸掉 live-14190b4d5fe65a09 (其 l1_hit=False、
#: 命中别名仅 2 字), 牺牲 F3 立法本意, 故不采用。(c)/(a)/(b) 仍在全文本面
#: (``title + content[:1500]``) 上判 —— 两面差异**有意为之**: 主体面决定「这篇是不是海外文」,
#: 全文面决定「有没有 A 股主体证据」。
_E4_OVERSEAS_SUBJECTS = (
    "美联储",
    "欧洲央行",
    "英国央行",
    "日本央行",
    "泰国央行",
    "世界银行",
    "国际货币基金组织",
    "IMF",
    "欧盟",
    "外国政府",
    "委内瑞拉",
)

#: (a) 题材/概念**实名**别名的最小长度; (b) 该题材 keywords 的最小命中数。
_E4_ALIAS_MIN_LEN = 4
_E4_KW_MIN_HITS = 2


def l2_subject_gate(
    *, via: str, kw_hits: int, alias_text: str, text: str, subject_text: str, l1_hit: bool
) -> str | None:
    """E4 主体闸判定: 返回 ``None`` = 允许扩成成员码; 否则返回闸因字符串。

    **两个判据面 (逐字)**:
    - ``text`` = ``theme_match`` 的同一输入面 ``title + "\\n" + content[:1500]``,
      用于 (a)/(b)/(c) —— 「命中面与放行面必须同面」;
    - ``subject_text`` = ``title + "\\n" + content[:500]`` = **文档主体面**, 只用于 ④
      海外主体判定 (F3→F4: 200 字面治国内综述连带、但让「海外词越界」的海外宏观稿逃过否决,
      故扩到 500 字; 依据与实测见 ``_E4_OVERSEAS_SUBJECTS`` 注释)。
    ``l1_hit`` = 本文有 >=1 条 L1 实体词典提及 (``out['mentions']`` 非空)。

    **判据次序 (逐字 = Lead 2026-10-15「选项 X」+ F3/F4 收敛, 自上而下第一条命中即返回)**:
    ```
    ① (a) via=alias 且命中别名 >=4 字  或  (b) keywords 命中 >=2   → 放行
    ② c_hit 且 l1_hit (A 股主体事件: 有实体提及 + 高精度主体词)   → 放行
    ③ c_hit 且 not overseas(主体面 500 字)                        → 放行
    ④ overseas(主体面 500 字)                                     → 闸 overseas_subject
    ⑤ 其余                                                        → 闸 generic_hit (主体闸)
    ```
    - ① 优先: 题材/概念实名 (>=4 字) 或多关键词命中本身就是「本文在讲该产业」的强证据;
      目标负例 (委内瑞拉黄金 / CPI / 化肥配额 / 美联储两篇) 均为单关键词或 2 字别名
      命中, 不受 ① 影响, 仍走 ④/⑤。
    - ② 是「A 股公司事件」出口: 有 A 股实体提及 + 高精度主体词时, 海外词往往只是**事件
      对象** (恒瑞医药创新药获 EMA 受理 / 天顺风能对欧反倾销 / A 股收评 / 中汽协对欧声明
      …), 不得因海外词把整篇 A 股事件闸掉。缺 ``l1_hit`` 时 ② 不成立 → 落到 ④。
    - ③ 用主体面判海外: 海外机构名只在正文 200 字之后就视为背景提及, 不夺 A 股主体面。
    - ⑤ 的 ``gate_reason='generic_hit'`` 即「主体闸」(单条泛词/短别名命中), 与 evidence 的
      ``"gated": "subject"`` 同一件事 (前者闸因细分, 后者闸类别)。

    被拦下的文档仍保留题材行 (``attr_kind='theme'``, ``code=''``), 闸因写进
    ``evidence`` (``gated``/``gate_reason``/``alias_len``/``kw_hits``) —— 不静默丢证据。
    """
    # ① 实名/多关键词命中 —— 最强证据, 优先于海外否决
    if (via == "alias" and len(alias_text) >= _E4_ALIAS_MIN_LEN) or kw_hits >= _E4_KW_MIN_HITS:
        return None
    c_hit = any(m in text for m in _E4_SUBJECT_MARKERS)
    overseas = any(s in subject_text for s in _E4_OVERSEAS_SUBJECTS)
    # ② A 股主体事件: 有实体提及 + 高精度主体词 (海外词只是事件对象)
    if c_hit and l1_hit:
        return None
    # ③ 高精度主体词 + 主体面非海外
    if c_hit and not overseas:
        return None
    # ④ 主体面是海外/国际机构
    if overseas:
        return "overseas_subject"
    # ⑤ 其余 (主体闸)
    return "generic_hit"


# ``documents.symbols`` 回写的码数上限 (防单条宏观/政策稿命中多个宽题材后
# 把 symbols 灌成几百码; 与 L2 theme_match limit=3 × 每题材成员数同量级)。
_SYMBOLS_LIMIT = 20


def association_codes(out: dict[str, Any], *, limit: int = _SYMBOLS_LIMIT) -> list[str]:
    """归因产物 → ``documents.symbols`` 关联个股码清单 (唯一权威, SPEC §9.7 契约)。

    缺口① 修复点: 旧实现 (``run_batch._process_news:1268`` 与
    ``live_scan:261-262``) 只把 **L1 词典提及** 回写 symbols, 于是 L2 题材受益
    标的虽已落 ``doc_attribution``, ``documents.symbols`` 却恒空 —— 生产库实测
    (近 7 日快讯) 6,085 条有 code 级归因的文档里 3,920 条 (64.4%) symbols 为空,
    jin10 单源 73.6%。本函数把两层产物并成一份, 两条链共用同一实现
    (``authority_sources`` 同语义单实现禁令)。

    口径: ``mentions`` (L1 词典直提, 证据最强) 在前, ``beneficiaries``
    (L2 题材受益标的 + 已并入的 L3 产物) 在后; 保序去重、剔空码、超限截断。
    零 LLM 成本 —— 本函数只读 ``out``, 不触发任何调用。
    """
    codes: list[str] = []
    seen: set[str] = set()
    for m in out.get("mentions") or []:
        code = str(m).strip() if not isinstance(m, dict) else str(m.get("code") or "").strip()
        if code and code not in seen:
            seen.add(code)
            codes.append(code)
    for b in out.get("beneficiaries") or []:
        code = str((b or {}).get("code") or "").strip() if isinstance(b, dict) else ""
        if code and code not in seen:
            seen.add(code)
            codes.append(code)
    return codes[:limit]


def compute_novelty(st: Any, doc_id: str, published_at: str, follow_score: float = 0.3) -> float:
    """同簇新颖度 (§9.9): 首条 1.0, 后续衰减 (依赖语义聚簇 cluster_id)."""
    cluster_id = st.cluster_of(doc_id)
    if not cluster_id:
        return 1.0
    anchor = st.novelty_anchor(cluster_id)
    if not anchor:
        return 1.0
    return 1.0 if published_at <= anchor else follow_score


class AttributionEngine:
    """四层归因引擎 (一个批进程一个实例, 内存索引复用)."""

    def __init__(self, st: Any, cfg: Any, cm: Any = None, entity: Any = None) -> None:
        from my_trader_pkg.intel.chain_map import ChainMap
        from my_trader_pkg.intel.entity_dict import EntityDict

        self.st = st
        self.cfg = cfg
        self.cm = cm if cm is not None else ChainMap.from_store(st)
        self.entity = entity if entity is not None else EntityDict(st)
        self._theme_index: dict[str, dict[str, Any]] = {}
        self._alias: dict[str, tuple[str, int]] = {}
        self._concept_latest = ""
        self._build_index()

    # ---- 索引构建 ----
    def _build_index(self) -> None:
        """themes(+observed) + aliases + 概念成分 → 题材索引."""
        from my_trader_pkg.intel.chain_map import norm_code

        # 别名 (alias → theme_id, 精确/非精确)
        for a in self.st.list_aliases():
            alias = str(a.get("alias") or "").strip()
            if alias:
                self._alias[alias] = (str(a["theme_id"]), int(a.get("exact") or 0))
        # 题材 (active + observed: 观察池长尾概念同样参与匹配)
        for status in ("active", "observed"):
            for t in self.st.theme_dicts(status=status):
                tid = str(t.get("theme_id") or "")
                if not tid:
                    continue
                members = []
                for n in t.get("nodes", []):
                    code = norm_code(str(n.get("code") or ""))
                    if not code:
                        continue
                    rel = str(n.get("relevance") or "沾边")
                    conf = 0.9 if rel in ("核心", "主要") else 0.6
                    members.append(
                        {
                            "code": code,
                            "relevance": rel,
                            "conf": conf,
                            "src": "theme_member",
                        }
                    )
                self._theme_index[tid] = {
                    "name": str(t.get("name") or tid),
                    "keywords": list(t.get("keywords") or []),
                    "members": members,
                }
        # 概念成分 (最新 PIT 快照): concept_name → theme (经别名) + 成员
        self._concept_latest = self.st.concept_members_latest_date()
        if self._concept_latest:
            for r in self.st.concept_members_rows(self._concept_latest):
                cname = str(r.get("concept_name") or "")
                c_tid: str | None = self._alias.get(cname, (None, 0))[0]
                if not c_tid or c_tid not in self._theme_index:
                    continue
                tid = c_tid
                entry = self._theme_index[tid]
                # 与 theme_members 分支同口径: 裸码归一 (DDL 契约带后缀, 快照侧两形态并存),
                # 否则同股双形态在索引内并存 → 下游成员计数双计 (TH2-E-01 同族)。
                code = norm_code(str(r.get("code") or ""))
                if not code:
                    continue
                if any(m["code"] == code for m in entry["members"]):
                    continue
                is_leader = bool(r.get("is_leader"))
                rel = str(r.get("relevance") or "沾边")
                if rel not in ("核心", "主要", "沾边"):
                    # 兼容旧口径 (EM 快照写 'peripheral'): 非领袖按沾边, 与 theme_members
                    # 分支的 conf 分级一致, 不静默抬升 13K 补员行的受益档位。
                    rel = "沾边"
                relevance = "核心" if is_leader else rel
                entry["members"].append(
                    {
                        "code": code,
                        "relevance": relevance,
                        "conf": 0.9 if relevance in ("核心", "主要") else 0.6,
                        "src": "concept_member",
                    }
                )

    # ---- L1 ----
    def mentions(self, title: str, content: str = "") -> list[dict[str, Any]]:
        """L1 词典直提 (提及级, 不判受益)."""
        return self.entity.extract(title, content)

    # ---- L2 ----
    def _alias_hits(self, text: str) -> dict[str, tuple[int, str]]:
        """别名命中: ``theme_id → (得分, 命中的别名文本)``。

        记分口径与旧 ``theme_match`` 内联循环逐字一致 (``s = 3 if exact else 2``,
        高分优先、同分先入者胜), 只是把遍历抽成一处并额外带出**命中别名文本** ——
        E4 主体闸的 (a) 判据要的是「命中的别名文本长度」, 不能从 ``theme_match``
        的 ``hits`` (alias 命中时它是 2/3 的记分, 不是 keywords 命中数) 反推。
        """
        hits: dict[str, tuple[int, str]] = {}
        for alias, (tid, exact) in self._alias.items():
            if tid not in self._theme_index:
                continue
            if len(alias) >= 2 and alias in text:
                s = 3 if exact else 2
                cur = hits.get(tid)
                if cur is None or s > cur[0]:
                    hits[tid] = (s, alias)
        return hits

    def theme_match(self, text: str, limit: int = 3) -> list[tuple[str, str, int, str]]:
        """题材命中: 别名(题材名/概念名)精确命中优先, keywords 部分命中兜底.

        返回 [(theme_id, name, hits, via)] via ∈ keyword/alias, 按得分降序.
        """
        scores: dict[str, int] = {}
        via: dict[str, str] = {}
        # 别名精确命中 (题材全名/概念名/简称 出现在文本) —— 精确优先
        for tid, (s, _alias) in self._alias_hits(text).items():
            scores[tid] = s
            via[tid] = "alias"
        # keywords 部分命中 (题材关键词) —— 别名未命中时兜底
        for tid, t in self._theme_index.items():
            hits = sum(1 for kw in t["keywords"] if kw and kw in text)
            if hits and tid not in scores:
                scores[tid] = hits
                via[tid] = "keyword"
        # TH2-D-04 (2026-09-13 裁决): 别名分固定 2/3 与 keywords 分无上界同表
        # 混比 → 4 个关键词的部分命中曾压过精确别名命中 (docstring「别名精确
        # 命中优先」被违反)。两级排序: via=alias 恒先于 keyword, 同 via 按分降序。
        ranked = sorted(
            scores.items(),
            key=lambda kv: (0 if via[kv[0]] == "alias" else 1, -kv[1]),
        )[:limit]
        return [(tid, self._theme_index[tid]["name"], n, via[tid]) for tid, n in ranked]

    def theme_beneficiaries(
        self, theme_id: str, *, relevance: tuple[str, ...] = ("核心", "主要")
    ) -> list[dict[str, Any]]:
        """题材受益标的 (theme_members 优先 + 概念成分补充)."""
        t = self._theme_index.get(theme_id)
        if not t:
            return []
        return [m for m in t["members"] if m["relevance"] in relevance]

    def theme_name(self, theme_id: str) -> str:
        t = self._theme_index.get(theme_id)
        return str(t["name"]) if t else theme_id

    def theme_heat(self, theme_id: str) -> float:
        """题材热度 (themes.intensity 最近快照, 归一 [0,1]; 缺失/未实测 0.3 中性).

        TH2-D-03 (2026-09-13 裁决): observed 题材 intensity=0.0 且从未实测
        (intensity_date 空) → 按「缺失」口径 0.3, 不得归一成 0.5 冒充中性
        (旧实现 1.67 倍抬高无数据题材的热度)。
        """
        v = self.st.theme_intensity_value(theme_id)
        if v is None or not self.st.theme_intensity_measured(theme_id):
            return 0.3
        return round(max(0.0, min(1.0, (v + 1.0) / 2.0)), 4)

    # ---- 分级队列 (§8.5) ----
    def impact_score(
        self,
        *,
        title: str,
        content: str,
        authority: float,
        novelty: float,
        mentions: list[dict[str, Any]],
    ) -> float:
        """impact = 新颖度×题材热度×权威×实体覆盖 (纯规则, <10ms)."""
        if is_s_level(title, content):
            return 1.0
        heat = 0.3
        themes = self.theme_match(f"{title}\n{content[:800]}", limit=1)
        if themes:
            heat = self.theme_heat(themes[0][0])
        coverage = min(1.0, 0.3 * len(mentions))
        return round(novelty * heat * authority * (0.4 + 0.6 * coverage), 4)

    def classify_priority(self, score: float) -> str:
        """H: S 级/高 impact 即刻归因+推送; L: 批量归因 (只落库)."""
        return "H" if score >= 0.5 else "L"

    # ---- 交叉印证 (§9.9) ----
    def corroborate(self, doc_id: str, theme_id: str, code: str, source_id: str) -> float:
        """双独立源同事件命中 → confidence +corroboration_bonus (封顶 1.0).

        SPEC §9.9 契约 (TH2-D-05, 2026-09-13 裁决): 判据必须是「**同一事件**
        （语义簇 cluster_id）」+「不同 source_id」在时间窗内同 (theme,code)
        命中。旧实现按 (theme,code) 跨事件计数, 92.4% 行拿加成近似常量,
        「压制单源误报」特征失效。源族维（官网/新华社 vs 聚合商）暂缺数据面,
        以 source_id 近似并披露。未分簇 (embedding 降级) → 单源待确认, 不加成。
        """
        from my_trader_pkg.common.tz_utils import now_cn

        cluster_id = self.st.cluster_of(doc_id)
        if not cluster_id:
            return 0.0
        since = (now_cn() - _dt.timedelta(hours=_CORROB_WINDOW_HOURS)).isoformat()
        sids = self.st.attribution_cluster_sids(cluster_id, theme_id, code, since)
        sids.add(source_id)
        bonus = self.cfg.corroboration_bonus if len(sids) >= 2 else 0.0
        return round(bonus, 3)

    # ---- 主流程 ----
    def attribute(
        self,
        doc: dict[str, Any],
        *,
        today: _dt.date,
        llm: bool = False,
        stats: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """单文档全层归因 (L1+L2 同步, L3 可选), 产物落 doc_attribution.

        doc 必含: doc_id/title/content/source_id/authority/published_at.
        返回 {themes, beneficiaries, mentions, novelty, priority, s_level, llm_used}。

        ``s_level`` 是分级口径的机械出口 (缺口① 分档关联: S/A 走全层, L 只走
        dict+theme) —— ``priority == "H"`` 即 SPEC §8.5 的 A 级档, 二者合称 S/A。
        本字段只**透出**判定结果, 不改变任何触发面 (L3 触发矩阵一字未动)。
        """
        stats = stats or {}
        doc_id = doc["doc_id"]
        title = str(doc.get("title") or "")
        content = str(doc.get("content") or "")
        source_id = str(doc.get("source_id") or "")
        authority = float(doc.get("authority") or 0.5)
        published_at = str(doc.get("published_at") or "")
        out: dict[str, Any] = {
            "themes": [],
            "beneficiaries": [],
            "mentions": [],
            "novelty": 1.0,
            "priority": "L",
            "s_level": is_s_level(title, content),
            "llm_used": False,
        }
        # 噪声过滤 (§9.10): 噪声零归因零 LLM
        if is_noise(title, content):
            stats["attr_noise"] = stats.get("attr_noise", 0) + 1
            return out
        # L1 词典直提
        mentions = self.mentions(title, content)
        for m in mentions:
            self.st.doc_attribution_upsert(
                doc_id,
                "dict",
                code=m["code"],
                direction="利好",
                confidence=m["conf"],
                evidence={"alias": m["alias"], "kind": m["kind"]},
            )
        out["mentions"] = [m["code"] for m in mentions]
        # 新颖度
        novelty = compute_novelty(self.st, doc_id, published_at, self.cfg.novelty_follow_score)
        out["novelty"] = novelty
        # 分级
        score = self.impact_score(
            title=title,
            content=content,
            authority=authority,
            novelty=novelty,
            mentions=mentions,
        )
        out["priority"] = self.classify_priority(score)
        # L2 题材成分
        # E4 主体闸: 判据面与 theme_match 同面 (title + content[:1500]), 命中面与
        # 放行面必须同面, 否则「A 面命中、B 面放行/拦下」不可追溯 (Lead 2026-10-15 裁决)。
        l2_text = f"{title}\n{content[:1500]}"
        # F4 (T6 复验阻断项): ④ 海外主体面由 content[:200] 扩到 **content[:500]** ——
        # 200 字面下「海外词只在 200 字之外」的海外宏观稿逃过否决 (实测 3 条最小复现:
        # 美联储@279 / 欧洲央行@396 / 美联储@319, 各放出 6 码 OLED 跨域误关联)。
        # 500 字仍保留 F3 立法本意: 多主题国内综述的偶发海外机构名多在 500 字之后
        # (实测 live-14190b4d5fe65a09「新闻联播要闻20条」国际货币基金组织@534 → 仍放行)。
        # (a)/(b)/(c) 仍用全文本面 (与 theme_match 同面)。
        subject_text = f"{title}\n{content[:500]}"
        themes = self.theme_match(l2_text, limit=3)
        alias_hits = self._alias_hits(l2_text)
        for theme_id, name, hits, via in themes:
            out["themes"].append({"theme_id": theme_id, "name": name, "via": via})
            kw_hits = sum(
                1 for kw in self._theme_index[theme_id]["keywords"] if kw and kw in l2_text
            )
            alias_text = alias_hits.get(theme_id, (0, ""))[1]
            gate_reason = l2_subject_gate(
                via=via,
                kw_hits=kw_hits,
                alias_text=alias_text,
                text=l2_text,
                subject_text=subject_text,
                # ② 分支判据: 本文有 >=1 条 L1 实体提及 (A 股主体事件的证据)
                l1_hit=bool(mentions),
            )
            evidence: dict[str, Any] = {"via": via, "hits": hits}
            if gate_reason is not None:
                # 被闸: 题材行照落 (不静默丢证据), 闸因与 (a)/(b) 的两个量一并留痕,
                # 供事后逐条复算「为什么没被 (a)/(b)/(c) 救回」。
                evidence.update(
                    {
                        "gated": "subject",
                        "gate_reason": gate_reason,
                        "alias_len": len(alias_text),
                        "kw_hits": kw_hits,
                    }
                )
            self.st.doc_attribution_upsert(
                doc_id,
                "theme",
                theme_id=theme_id,
                direction="利好",
                confidence=0.8,
                evidence=evidence,
            )
            if gate_reason is not None:
                continue
            for b in self.theme_beneficiaries(theme_id):
                conf = round(
                    min(1.0, b["conf"] + self.corroborate(doc_id, theme_id, b["code"], source_id)),
                    3,
                )
                self.st.doc_attribution_upsert(
                    doc_id,
                    "theme",
                    theme_id=theme_id,
                    code=b["code"],
                    direction="利好",
                    confidence=conf,
                    evidence={"relevance": b["relevance"], "src": b["src"]},
                )
                out["beneficiaries"].append(
                    {
                        "theme_id": theme_id,
                        "code": b["code"],
                        "relevance": b["relevance"],
                        "conf": conf,
                    }
                )
        # L3 语义归因 (触发矩阵 §9.4): S 级/政策类 or L1L2 全未命中; 预算护栏
        # **触发面与 §9.4 原文逐字一致 (缺口① 零新增 LLM 预算约束)**:
        # S 级必调 / 政策类必调 / L1L2 全未命中选调; 分级只决定回写与观测, 不新增调用点。
        s_level = bool(out["s_level"])
        if llm and (s_level or doc.get("doc_type") == "policy" or (not themes and not mentions)):
            l3 = run_l3(self.st, self.cfg, title, content, today, stats)
            if l3:
                out["llm_used"] = True
                # R3-06: L3 结果可能来自缓存 (任意 JSON), 容器与元素形状都需守卫
                l3_benefs = l3.get("beneficiaries")
                if not isinstance(l3_benefs, list):
                    l3_benefs = []
                for item in l3_benefs:
                    if not isinstance(item, dict):
                        continue
                    code = item.get("code")
                    if not code:
                        continue
                    # 题材名反解: alias 精确 → 题材名匹配兜底 (P1-1 修复)
                    theme_name = str(item.get("theme") or "")
                    theme_id = self._alias.get(theme_name, (None, 0))[0] or ""
                    if not theme_id:
                        for tid, t in self._theme_index.items():
                            if t["name"] == theme_name:
                                theme_id = tid
                                break
                    self.st.doc_attribution_upsert(
                        doc_id,
                        "llm",
                        theme_id=theme_id,
                        code=code,
                        direction=str(item.get("direction") or "利好"),
                        confidence=_safe_conf(item.get("confidence")),
                        evidence={"logic": str(item.get("logic") or "")[:200]},
                        model=l3.get("model", ""),
                    )
                    if code not in [b["code"] for b in out["beneficiaries"]]:
                        out["beneficiaries"].append(
                            {
                                "theme_id": theme_id,
                                "code": code,
                                "relevance": "主要",
                                "conf": _safe_conf(item.get("confidence")),
                            }
                        )
        return out


def _l3_prompt(title: str, content: str, candidate_themes: list[str]) -> tuple[str, str]:
    system = (
        "你是A股新闻归因助手。给定新闻与候选题材清单, 输出 JSON: "
        '{"beneficiaries":[{"name":"公司简称","theme":"题材名","direction":"利好|利空|中性",'
        '"logic":"一句话受益逻辑","confidence":0.0-1.0}]}。'
        "只输出 JSON, 不解释; 公司简称必须为A股上市公司, 无受益标的输出空数组。"
    )
    user = (
        f"新闻标题: {title}\n新闻内容: {content[:600]}\n"
        f"候选题材: {', '.join(candidate_themes) or '无 (自行判断)'}"
    )
    return system, user


def run_l3(
    st: Any,
    cfg: Any,
    title: str,
    content: str,
    today: _dt.date,
    stats: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    """L3 语义归因 (SPEC §9.4): 缓存→预算→日上限→调用→词典校验→记账.

    输出标的只认名字, 必须经 entity_alias 反解出 code; 反解失败或歧义
    丢弃 (绝不直接入库 code, 防幻觉). 任一护栏不通过返回 None (保守降级).
    """
    from my_trader_pkg.intel import llm as intel_llm
    from my_trader_pkg.intel.run_batch import _month_cost_yuan

    stats = stats or {}
    cache_key = hashlib.sha256(f"{title}|{content[:200]}".encode()).hexdigest()[:32]
    hit = st.llm_cache_get(f"attr3|{cache_key}")
    if hit is not None:
        stats["attr3_cache_hit"] = stats.get("attr3_cache_hit", 0) + 1
        return hit
    if _month_cost_yuan(st, cfg, today) >= cfg.monthly_budget_yuan:
        stats["attr3_budget_capped"] = stats.get("attr3_budget_capped", 0) + 1
        return None
    if st.count_cost_on(today, "L3") + st.count_cost_on(today, "L2") >= cfg.attribution_daily_cap:
        stats["attr3_capped"] = stats.get("attr3_capped", 0) + 1
        return None
    system, user = _l3_prompt(title, content, [])
    try:
        text, usage = intel_llm.call_usage(system, user, max_tokens=cfg.llm_max_output)
    except Exception:
        stats["attr3_error"] = stats.get("attr3_error", 0) + 1
        return None
    intel_llm.record_cost(
        st,
        usage,
        tier="L3",
        cluster_id=cache_key,
        ts=f"{today.isoformat()}T00:00:00+08:00",
    )
    parsed = _extract_json(text)
    if parsed is None:
        return None
    out = {"beneficiaries": [], "model": usage["model"]}
    # R3-06: 键存在但值为 null/非列表 (``{"beneficiaries": null}``) 时, 原实现
    # ``for item in None`` 抛 TypeError 并穿透盘中 live 链; 容器先归一为列表。
    benefs = parsed.get("beneficiaries")
    if not isinstance(benefs, list):
        benefs = []
    for item in benefs:
        if not isinstance(item, dict):
            continue
        name = str(item.get("name") or "").strip()
        if not name:
            continue
        # 幻觉校验闸: 只认名字, 词典反解; 任一 ambiguous 或非唯一 active
        # 即拒绝 (SPEC §9.4; 混合状态不得仅取 active 单码通过, P2-8 修复)
        rows = st.entity_alias_lookup(name)
        if any(r["status"] == "ambiguous" for r in rows):
            st.attribution_review_add("", "alias_candidate", f"L3 输出歧义不可反解: {name}")
            continue
        codes = {r["code"] for r in rows if r["status"] == "active"}
        if len(codes) != 1:
            st.attribution_review_add("", "alias_candidate", f"L3 输出不可反解: {name}")
            continue
        code = codes.pop()
        out["beneficiaries"].append(
            {
                "name": name,
                "code": code,
                "theme": str(item.get("theme") or ""),
                "direction": str(item.get("direction") or "利好"),
                "logic": str(item.get("logic") or ""),
                "confidence": _safe_conf(item.get("confidence")),
            }
        )
    st.llm_cache_set(f"attr3|{cache_key}", out)
    stats["attr3_upgraded"] = stats.get("attr3_upgraded", 0) + 1
    return out


def _extract_json(text: str) -> dict[str, Any] | None:
    """LLM 输出 JSON 提取 (容忍 markdown 围栏)."""
    m = re.search(r"\{[\s\S]*\}", text)
    if not m:
        return None
    try:
        parsed = json.loads(m.group(0))
    except ValueError:
        return None
    return parsed if isinstance(parsed, dict) else None


__all__ = [
    "AttributionEngine",
    "association_codes",
    "is_s_level",
    "is_noise",
    "l2_subject_gate",
    "compute_novelty",
    "run_l3",
]
