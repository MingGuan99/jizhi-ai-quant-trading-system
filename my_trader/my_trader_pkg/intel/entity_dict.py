"""L1 实体别名词典 (信息源扩容 SPEC §9.2) — 新闻文本 → A 股代码直提.

设计:
- 全市场证券别名表 (entity_alias 表, SQLite 权威): 现简称/曾用名/缩写/
  俗称 → 6 位代码; 基线由全市场股票列表批量灌入, 俗称由人工策展种子
  (configs/intel/entity_alias.seed.json) + L4 反哺 + 人工入口维护.
- 边界规则 (中文无分词空格的子串误命中治理):
  1. 最长优先: 候选 alias 按长度降序, 先命中的长词优先;
  2. 邻字黑名单: alias 命中的后一字符 ∈ 黑名单 (物/业/社/报/总/局/股…)
     即否决 —— 「中国出版物」不得命中「中国出版」;
  3. 歧义治理: 同 alias 多 code 或标 ambiguous → 需同句题材/行业词佐证,
     否则丢弃 (降置信不盲采).
- 2026-10-15 L1 归因准确性复算新增三类闸 (窗口 2026-09-30..2026-10-14,
  快讯族 13 源 29,998 篇; 逐条实证表与复算脚本口径见
  tests/test_intel_attr_l1_accuracy_20261015.py docstring):
  4. 泛化简称闸 (E1): 简称本身是常用词时不得凭裸子串成「提及」, 须公司本体
     佐证 (别名后紧跟法定后缀, 或 ±40 字内公司事件面词且别名位于分句主语位),
     且命中处前一字符非汉字 (防被更长名词包住); 窗口实测剔除 413 个 (code,doc) 对;
  5. 全称豁免 (E2): 邻字否决在续接串为「集团股份有限公司」形态时放行 ——
     实测 8 个 (alias,code) 被「集」误否决, 其中 3 例为上市主体法定全称;
     「集团有限公司」类母公司集团 5 例**保持否决** (与 SPEC §9.2 邻字否决同源);
  6. 署名闸 (E3): ① 别名后紧跟 iFinD/iFind 等数据终端名 = 数据源署名 (22 对);
     ② 「X：<观点>」且后 30 字无公司事件动词、后 80 字内有研报署名标记 =
     研报署名 (42 对); 两者均不算公司提及 (反例「东方证券：…获证监会受理」保留;
     T5 F1 后研报标记不含「该行/该机构」自述代词, 事件窗保持 30)。
- mention 语义: 产出只表示「提及」, 受益判定由 L2/L3 完成.

用法:
    ed = EntityDict(st)               # st = IntelStore (已 open)
    hits = ed.extract(title, content) # -> [{"code","alias","kind","conf"}]
    ed.ensure_baseline(codes)         # codes: {code: name} 全市场简称灌基线
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from my_trader_pkg.intel.store import IntelStore

logger = logging.getLogger("intel.entity_dict")

# alias 后紧跟的续字黑名单: 命中「中国出版」但原文是「中国出版物/中国出版
# 社」类时否决 (邻字否决, 只查 alias 结束处的下一个字符).
_BLOCK_NEXT_CHARS = frozenset("物业绩报总总局社司馆集团版份所院会厅部委行署")

# 不可单独成 alias 的泛化词 (词典加载时丢弃)
_GENERIC_ALIASES = frozenset({"中国", "科技", "集团", "股份", "有限", "公司"})

# ---------------------------------------------------------------------------
# E1 泛化简称受控集合 (2026-10-15 L1 归因准确性复算)
#
# 出处与口径: 活库 entity_alias 只读加载 → 真实 EntityDict.extract 跑快讯族
# 13 源 (tests/test_intel_v7_caliber_20261006.py::FLASH_SOURCE_FAMILY) 窗口
# 2026-09-30..2026-10-14 共 29,998 篇; 逐别名统计「命中文档数」与「无公司本体
# 证据的文档占比」(误判率)。入选门槛: 命中文档 ≥8 且误判率 ≥0.80。
# 未达门槛一律不进表 (宁缺勿滥, 实测见测试 docstring 表):
#   新世界→600628 15 篇 误判率 0.60 → 未达 0.80, 剔除;
#   连云港→601008  4 篇 (全部为「江苏连云港/连云港市」地名) → 篇数不足, 剔除;
#   红四方/万里石/中国核电/创新医疗/引力传媒 → 均 <5 篇, 证据不足, 剔除。
# 同花顺→300033 (23 篇中 22 篇为数据源署名) 走 E3 独立规则, 不并入本表。
# 语义: 表内 alias 只在「公司本体佐证」成立时才算提及 (见 _company_evidence)。
# ---------------------------------------------------------------------------
_GENERIC_SHORT_ALIASES: dict[str, str] = {
    "机器人": "300024",  # 213 篇 → 修后 2 篇, 误判率 0.99 (人形机器人/机器人产业/美军机器人)
    "太平洋": "601099",  # 85 篇 → 1 篇, 误判率 0.99 (台风/厄尔尼诺/太平洋岛国/太平洋天然气)
    "大西洋": "600558",  # 25 篇 → 0 篇, 误判率 1.00 (美国大西洋舰队/跨大西洋货盘)
    "国新能源": "600617",  # 25 篇 → 0 篇, 误判率 1.00 (「我国新能源」子串)
    "太阳能": "000591",  # 22 篇 → 0 篇, 误判率 1.00 (太阳能板/太阳能电站普通名词)
    "线上线下": "300959",  # 20 篇 → 0 篇, 误判率 1.00 (招聘会/线上线下融合消费场景)
    "新产业": "300832",  # 17 篇 → 2 篇, 误判率 0.88 (修后 2 篇即真提及: 减持公告)
    "老百姓": "603883",  # 11 篇 → 0 篇, 误判率 1.00 (让老百姓过上更好日子)
}

# 公司本体佐证: 别名后紧跟的法定后缀形态
_LEGAL_SUFFIXES = ("股份有限公司", "有限公司", "公司", "集团", "股份")

# 公司事件面标记词 (刻意不含「涨停/跌停/股价/板块/概念」这类纯行情词:
# 否则「人形机器人概念震荡回升…涨停」会被误放行)
_COMPANY_EVENT_WORDS = (
    "公告",
    "中标",
    "签约",
    "回购",
    "增持",
    "减持",
    "股东",
    "业绩",
    "营收",
    "净利",
    "订单",
    "投产",
    "子公司",
    "董事会",
    "董事长",
    "总经理",
    "监事",
    "上市",
    "受理",
    "获批",
    "重组",
    "收购",
    "挂牌",
    "停牌",
    "复牌",
    "定增",
    "可转债",
    "评级",
    "研报",
    "券商",
    "证监会",
    "交易所",
    "宣布",
    "回应",
)

# 佐证窗口: 命中处前后各 40 字; 主语判据: 别名位于所在分句前 12 字内
_EVIDENCE_WINDOW = 40
_CLAUSE_HEAD_CHARS = 12
_CLAUSE_BOUNDARY = ("\n", "。", "！", "？", "；", "：")

# ---------------------------------------------------------------------------
# E2 邻字否决豁免 (法定全称续接)
#
# 实测 (同窗口 29,998 篇): 被「集」否决且续接串为法定全称形态的命中点共 12 个,
# 涉及 8 个 (alias,code) 组合 / 9 篇; 其中「集团股份有限公司」3 例是上市主体
# 法定全称 (江淮汽车→600418 安徽江淮汽车集团股份有限公司 / 三峰环境→601827
# 重庆三峰环境集团股份有限公司 / 三友联众→300932 三友联众集团股份有限公司),
# 属真漏关联; 而「集团有限公司」5 例全部是母公司集团或同名非上市主体
# (中国电信集团/中国稀土集团/中国船舶集团/陕西航天科技集团/北京中科期刊出版
# 传媒集团), 与已裁决的「中国稀土集团创新科技有限公司」同理, 保持否决。
# 注: 「股份有限公司」「有限公司」续接串首字 (股/有) 不在 _BLOCK_NEXT_CHARS,
# 本就不进入邻字否决; 此处纳入豁免元组仅为口径完整 (含别名以「股」结尾时被
# 「份」否决的形态)。
# 窗口净收益: 放行 3 例中仅「三友联众→300932」(zqrb_news 可转债预案) 是该 code
# 全篇首获, 另 2 例 (江淮汽车/三峰环境) 的 code 在文中他处已命中, 故文档级净新增
# 1 个 (code,doc) 对; 命中点级恢复 3 个。
_LEGAL_TAIL_EXEMPT = ("集团股份有限公司", "份有限公司")

# ---------------------------------------------------------------------------
# E3 署名闸 (数据源 / 研报署名不算公司提及)
#
# ① 数据源署名: 窗口 23 篇命中「同花顺」中 22 篇为「据同花顺iFinD数据/
#    同花顺iFind统计/同花顺iFinD数据显示」, 唯一真提及为「同花顺成立智慧
#    科技公司」(续接「成立」)。
# ② 研报署名: 窗口内「别名后紧跟『：』且后 30 字无公司事件动词」共 624 篇,
#    但其中绝大多数是公司互动/调研正文 («比亚迪：闪充车型订单需求旺盛»),
#    故追加「后 80 字内有研报署名标记」收敛到 42 个 (code,doc) 对。
#    2026-10-15 T5 独立验证 F1 修正 (银行公告误杀):
#    研报标记刻意**不含自述代词「该行」「该机构」** —— 银行政策稿形如
#    「【工商银行：落实居民购房贷款贴息政策】…中国工商银行公告，该行认真落实…」
#    里的「该行」是公司自述, 用它当研报署名会剔除真公司事件。实测窗口 9 个
#    (code,doc) 对全为误杀 (农业银行 4 / 工商银行 2 / 交通银行 2 / 浦发银行 1),
#    改后 9/9 恢复, E3-② 剔除 51 → 42。
#    **事件窗保持 30, 不得放大 (2026-10-15 Lead 裁决)**: 曾试放 30 → 80, 对上述
#    9 个银行对的恢复**收益为 0** (它们全部由「删自述代词」这一根因修复承担),
#    唯一可测效果是把 1 篇研报正文 (live-98250ba8a8099d5e 中信证券油运稿, 其行业
#    观点里的「业绩」落在 31~80 字) 放回 ⇒ 无收益、有代价, 按最小改动原则回退 30。
#    反例保留: 「东方证券：发行股份及支付现金购资产申请获证监会受理」与
#    「东方证券：获中国证监会同意发行…公司债券」均由事件词 (受理/证监会) 放行。
# ---------------------------------------------------------------------------
_DATASOURCE_TAILS = ("iFinD", "iFind", "choice", "Choice")
#: 研报署名标记: 只收指向第三方的词 (研报/分析师/策略师/晨会);
#: 「该行」「该机构」是公司自述代词, 进表会造成银行公告误杀 (见上 F1)。
_RESEARCH_MARKS = ("研报", "分析师", "策略师", "晨会")
_RESEARCH_EVENT_WORDS = (
    "公告",
    "受理",
    "获批",
    "中标",
    "回购",
    "增持",
    "减持",
    "股东",
    "业绩",
    "挂牌",
    "证监会",
)
#: 公司事件词窗口。**保持 30** —— 放大到 80 的实测收益为 0、代价 1 个研报逃逸
#: (见上 F1 裁决), 后人勿再放大。
_RESEARCH_EVENT_SPAN = 30
_RESEARCH_MARK_SPAN = 80


def _is_cjk(ch: str) -> bool:
    """单字符是否汉字 (用于判定别名是否被更长公司名包住)。"""
    return bool(ch) and "\u4e00" <= ch <= "\u9fff"


def _company_evidence(text: str, pos: int, alias: str) -> bool:
    """E1: 泛化简称命中处的公司本体佐证。

    前置护栏: 命中处前一字符不得是汉字 —— 泛化简称常被更长名词包住
    (「路易斯安那太平洋公司」「美军机器人作战能力」「钙钛矿太阳能电池」),
    这类子串一律不算公司本体。

    通过护栏后满足其一即采信:
    (a) 别名后紧跟法定后缀 (股份有限公司/有限公司/公司/集团/股份);
    (b) 别名位于所在分句前 12 字内 (作主语), 且 ±40 字窗口出现公司事件面词。
    """
    end = pos + len(alias)
    if _is_cjk(text[pos - 1] if pos else ""):
        return False
    if text.startswith(_LEGAL_SUFFIXES, end):
        return True
    head = pos - (max(text.rfind(x, 0, pos) for x in _CLAUSE_BOUNDARY) + 1)
    if head > _CLAUSE_HEAD_CHARS:
        return False
    lo = max(0, pos - _EVIDENCE_WINDOW)
    hi = min(len(text), end + _EVIDENCE_WINDOW)
    window = text[lo:hi]
    return any(w in window for w in _COMPANY_EVENT_WORDS)


def _is_research_signature(text: str, start: int) -> bool:
    """E3-②: 『：』之后是否研报署名 (30 字内无公司事件动词 + 80 字内有研报标记)。

    注: 研报标记只含第三方指向词 (研报/分析师/策略师/晨会), 不含「该行」「该机构」
    这类公司自述代词 (否则银行政策公告被误判, T5 F1); 事件窗保持 30 (勿放大, 见常量注释)。
    """
    if any(w in text[start : start + _RESEARCH_EVENT_SPAN] for w in _RESEARCH_EVENT_WORDS):
        return False
    return any(w in text[start : start + _RESEARCH_MARK_SPAN] for w in _RESEARCH_MARKS)


# 同句佐证词: 歧义 alias 命中时要求同句出现任一题材/行业词才采信
_CONTEXT_EVIDENCE = (
    "半导体",
    "芯片",
    "光伏",
    "储能",
    "锂电",
    "AI",
    "人工智能",
    "算力",
    "传媒",
    "出版",
    "游戏",
    "影视",
    "医药",
    "消费",
    "汽车",
    "军工",
    "金融",
    "券商",
    "银行",
    "保险",
    "地产",
    "电力",
    "有色",
    "钢铁",
    "煤炭",
    "化工",
    "机械",
    "软件",
    "通信",
    "版权",
    "IP",
)


class EntityDict:
    """别名 → code 内存索引 (从 entity_alias 表加载; 空库时零命中降级)."""

    def __init__(self, st: IntelStore, *, raise_on_error: bool = False) -> None:
        self._st = st
        self._raise_on_error = raise_on_error
        self._index: dict[str, list[dict[str, Any]]] = {}
        self._load()

    def _load(self) -> None:
        """全量加载 active/ambiguous 别名 (量级 ~1-2 万, 秒级)."""
        try:
            rows = self._st.entity_alias_all()
        except Exception as e:  # 旧库无表时降级空词典 (不炸热路径)
            if self._raise_on_error:
                raise
            logger.warning("entity_alias 加载失败, 词典降级为空: %s", e)
            return
        # 重载先清空 (ensure_baseline/seed 重载叠加会导致同 alias 重复行
        # 与首字索引膨胀, 2026-09-08 审计 P2); 首字索引一并失效重建
        self._index = {}
        self.__dict__.pop("_starters_cache", None)
        for r in rows:
            alias = str(r["alias"]).strip()
            if not alias or alias in _GENERIC_ALIASES or len(alias) < 2:
                continue
            self._index.setdefault(alias, []).append(
                {"code": str(r["code"]), "kind": str(r["kind"]), "status": str(r["status"])}
            )

    def __len__(self) -> int:
        return len(self._index)

    def lookup(self, alias: str) -> list[dict[str, Any]]:
        return self._index.get(alias.strip(), [])

    def ambiguous(self, alias: str) -> bool:
        rows = self.lookup(alias)
        codes = {r["code"] for r in rows}
        return len(codes) > 1 or any(r["status"] == "ambiguous" for r in rows)

    def extract(self, title: str, content: str = "") -> list[dict[str, Any]]:
        """文本 → mention hits. 最长优先 + 邻字否决(全称豁免) + 泛化简称/署名闸 + 歧义佐证.

        返回 [{"code","alias","kind","conf"}] 按出现顺序去重 (同 code 一次)。
        """
        text = f"{title}\n{content}" if content else title
        if not text:
            return []
        hits: list[dict[str, Any]] = []
        seen_codes: set[str] = set()
        # E3-② 研报署名: 该别名整篇不再产出 (署名主体非公司事件; 见模块常量注释)
        suppressed: set[str] = set()
        i = 0
        n = len(text)
        while i < n:
            best: dict[str, Any] | None = None
            best_alias = ""
            # 别名数万级, 逐字符全扫不现实: 仅当当前字符可能为别名首字时才查.
            # 首字索引: 中文别名首字分布广, 直接按别名长度窗口试匹配代价
            # 仍高; 折中 = 首字哈希 (首字符 → 别名集合), 命中才继续.
            starters = self._starters.get(text[i])
            if starters:
                for alias in starters:
                    if text.startswith(alias, i):
                        if best_alias and len(alias) <= len(best_alias):
                            continue
                        rows = self.lookup(alias)
                        if rows:
                            best = rows[0]
                            best_alias = alias
            if best is None:
                i += 1
                continue
            if best_alias in suppressed:
                i += len(best_alias)
                continue
            end = i + len(best_alias)
            # 邻字否决: alias 结束处下一字符在黑名单 → 跳过 (子串误命中);
            # E2 豁免: 续接串为「集团股份有限公司」等法定全称形态时放行.
            nxt = text[end] if end < n else ""
            if nxt and nxt in _BLOCK_NEXT_CHARS and not text.startswith(_LEGAL_TAIL_EXEMPT, end):
                i = end
                continue
            # E3-① 数据源署名: 「据同花顺iFinD数据」类非公司提及
            if text.startswith(_DATASOURCE_TAILS, end):
                i = end
                continue
            # E1 泛化简称: 无公司本体佐证则丢弃
            if best_alias in _GENERIC_SHORT_ALIASES and not _company_evidence(text, i, best_alias):
                i = end
                continue
            # E3-② 研报署名: 「X：<观点>」+ 无公司事件动词 + 有研报标记 → 整篇不产出
            if nxt == "：" and _is_research_signature(text, end + 1):
                suppressed.add(best_alias)
                i = end
                continue
            code = best["code"]
            conf = 0.95
            if self.ambiguous(best_alias):
                # 歧义佐证: 同句 (换行/句号边界) 含题材/行业词才采信
                sent_end = text.find("\n", i)
                if sent_end < 0:
                    sent_end = n
                sentence = text[i : min(sent_end, i + 80)]
                if not any(kw in sentence for kw in _CONTEXT_EVIDENCE):
                    i = end
                    continue
                conf = 0.6
            if code not in seen_codes:
                seen_codes.add(code)
                hits.append({"code": code, "alias": best_alias, "kind": best["kind"], "conf": conf})
            i = end
        return hits

    def ensure_baseline(self, codes: dict[str, str], *, source: str = "stock_basic") -> int:
        """全市场 {code: 现简称} 灌基线 (幂等 INSERT OR IGNORE). 返回新增数."""
        rows = [
            (name.strip(), code, "name", source)
            for code, name in codes.items()
            if name and name.strip() and name.strip() not in _GENERIC_ALIASES
        ]
        added = self._st.entity_alias_batch(rows)
        self._load()  # 重建索引
        return added

    def seed_from_path(self, path: Path) -> int:
        """人工策展种子 JSON: {"aliases": [{"alias","code","kind"}...]}.

        空 code 条目 (非上市公司黑名单标记) 不落库 —— 词典查不到即零命中,
        无需负向表; 库非空时增量灌入 (幂等 INSERT OR IGNORE).
        """
        import json

        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except Exception as e:
            logger.warning("entity_alias 种子读取失败: %s", e)
            return 0
        rows = [
            (str(x["alias"]).strip(), str(x["code"]), str(x.get("kind") or "common"), "manual")
            for x in data.get("aliases", [])
            if str(x.get("alias") or "").strip() and str(x.get("code") or "").strip()
        ]
        added = self._st.entity_alias_batch(rows)
        self._load()
        return added

    @property
    def _starters(self) -> dict[str, list[str]]:
        """首字符 → 别名列表 (惰性构建)."""
        if not hasattr(self, "_starters_cache"):
            cache: dict[str, list[str]] = {}
            for alias in self._index:
                cache.setdefault(alias[0], []).append(alias)
            self._starters_cache = {k: sorted(v, key=len, reverse=True) for k, v in cache.items()}
        return self._starters_cache


__all__ = ["EntityDict"]
