"""中线池退出闸每日盘后扫描 (2026-12-12 用户批准的三池节奏改造 P0)。

问题: mt 的价格闸 price_stop (−8%)、移动止盈 trend_break (浮盈跌破 50 日线)、
回撤铁律 profit_surge 原只在月批 ``run_mt_core`` 里扫描, 止损最多滞后一个月,
与 SPEC 20260908 §8.3「无条件清仓」的时效要求不符。

本模块挂在每日 ``mt_catalyst`` (15:55) 尾部, 机械扫描 mt.core 在池成员:

- **零新增取数**: 收盘序列直接用 ``mt_catalyst`` 已为漏斗候选 (含 core 在池成员) 装载、
  且末根日期等于业务日的那一份 (同 ``lt.factors`` 装载器口径, 与月批同源)。
  缺当日 bar 的成员 (停牌等) 当日不判, 记入 ``no_bar`` 留痕, 不编造。
- **大盘弱市档**: 读 ``mt_validate`` 周批落盘的大盘方向闸记录
  (``validation/mt_market_gate_YYYYMMDD.json``, 取 ≤ 业务日最近一份, 超过
  :data:`_GATE_MAX_AGE_DAYS` 天视为不可得)。不可得一律 normal 档 −8%, 与月批「闸缺失
  不收紧」的降级方向一致。
- **判定**: 逻辑闸 logic_broken (已登记假设被证伪) > 监管 regulatory (近两日「立案处罚」
  族利空公告 + 本泳道标题检索, 复用 ``st.regulatory.regulatory_documents`` 权威窗口;
  2026-12-12 用户裁决收窄为立案 / 行政处罚 / 监管点名 / 停牌自查四类监管语境才退池,
  问询函 / 警示函 / 监管措施等只记 ``logic_review`` 逻辑复核标记交人工, 不退池、不进冷却;
  复核清单经 mt_catalyst 心跳透传、watchdog 提示) > 三道价格闸
  (复用 ``mt.portfolio.scan_exit_gates``, 只取 price_stop / trend_break / profit_surge;
  time_stop 仍归月批)。
- **动作**: 命中写 ``pool_admission_log`` (pool_layer=mt_core, decision=``exit_pending``,
  reason=受控枚举退出理由, payload.status=「退出待执行」)。本批**不改池成员、不下单**:
  mt.core 是只出建议的影子池 (§9.4), 真实持仓走人工通道; 月批 ``run_mt_core`` 读取这些
  标记直接执行退池 (:func:`pending_exit_marks`), 不再重算同一闸门。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import re
from typing import Any, Protocol

logger = logging.getLogger("intel.mt.daily_exit")

#: 日扫描承载的退出理由 (受控枚举子集, 值与 mt.portfolio 一致)。
DAILY_PRICE_GATES = frozenset({"price_stop", "trend_break", "profit_surge"})
EXIT_LOGIC_BROKEN = "logic_broken"
EXIT_REGULATORY = "regulatory"
DAILY_EXIT_REASONS = DAILY_PRICE_GATES | {EXIT_LOGIC_BROKEN, EXIT_REGULATORY}

#: pool_admission_log 的待执行退出决策值与状态文案。
DECISION_EXIT_PENDING = "exit_pending"
STATUS_EXIT_PENDING = "退出待执行"
POOL_LAYER = "mt_core"

#: mt 监管闸只认「立案处罚」族 + 本泳道标题检索命中 (``st.regulatory.MT_TITLE_TERMS``);
#: 减持/质押属 st 短线利空口径, 不作中线清仓依据。
_REG_KIND = "立案处罚"
_REG_TITLE_KIND = "标题检索"
#: 自动退池 + 冷却的四类 (2026-12-12 用户裁决), 按具体监管语境匹配 (独审 R2-1: 裸「立案」
#: 子串会把法院 / 仲裁立案与澄清公告误判退池): 立案 (立案调查 / 被立案 / 立案告知 /
#: 证监会《调查通知书》 / 「证监会…立案通知书」, 裸「立案通知书」多为地方执法局, 独审 R4-5)、行政处罚 (行政处罚 / 处罚决定)、监管点名 (点名批评 /
#: 被点名 / 公开谴责 / 通报批评)、停牌自查。其余族内公告 (问询函 / 警示函 / 监管措施 /
#: 关注函等) 只打逻辑复核标记交人工。只在本泳道收窄, 不动共用词表 ``intel/rules.py``。
#: 立案 / 行政处罚: 只有当事主体是公司本身、控股股东、实际控制人或董事长才退池 (见
#: :func:`_reg_subject_exits`, 2026-12-12 用户确认口径 1)。
_REG_FILING_TERMS = (
    "立案调查",
    "被立案",
    "立案告知",
    "立案侦查",
    "调查通知书",
    "行政处罚",
    "处罚决定",
)
#: 交易所纪律处分 (通报批评 / 公开谴责, 含针对个人的) 算监管点名, 不分主体一律退池
#: (2026-12-12 用户确认口径 2: 维持现状)。停牌自查是公司层面事项, 同样一律退池。
_REG_DISCIPLINE_TERMS = ("监管点名", "被点名", "点名批评", "公开谴责", "通报批评", "停牌自查")
_REG_EXIT_TERMS = _REG_FILING_TERMS + _REG_DISCIPLINE_TERMS
#: 退池主体 (用户确认口径 1): 控股股东 / 实际控制人 / 董事长; 公司本身见 _REG_COMPANY_SELF。
#: 修饰形态不算 (独审 R4-2): 副董事长、间接控股股东, 以及其后紧跟「(之|的) 一致行动人 /
#: 董事 / 监事 / 子公司 / 近亲属 / 关联方」等的 (主体是另一人或另一家)。
_REG_KEY_SUBJECT = re.compile(
    r"(?<!副)(?<!间接)(?:控股股东|实际控制人|实控人|董事长)"
    r"(?!(?:之|的)?(?:一致行动人|董事|监事|子公司|近亲属|关联))"
)
#: 标题写明公司本身是当事人 (含「公司及相关当事人」); 「子公司及 / 分公司及 / 财务公司及」
#: 不算 (独审 R4-1)。
_REG_COMPANY_SELF = re.compile(
    r"(?<![子分孙])(?<!关联)(?<!财务)(?<!财务有限责任)公司及|(?<!非)本公司|关于(?:收到|被)"
)
#: 「因非本公司事项」: 立案 / 处罚类只复核 (主体是董事长也一样); 交易所纪律处分照样退池
#: (2026-12-12 用户确认第二批口径 3)。
_REG_UNRELATED_MATTER = "非本公司事项"
#: 会计师事务所等第三方中介受交易所纪律处分只复核 (用户确认第二批口径 4, 口径二的例外;
#: 处分对象含公司本身或退池主体时照样退池)。
_REG_INTERMEDIARIES = (
    "会计师事务所",
    "律师事务所",
    "评估机构",
    "资产评估",
    "保荐机构",
    "保荐代表人",
    "财务顾问",
    "中介机构",
)
#: 其他当事主体: 子公司 / 分公司 / 下属单位、关联财务公司、其他高管个人与非控股股东 ——
#: 只记逻辑复核 (用户确认口径 1, 尤其「非本公司事项」)。
_REG_OTHER_SUBJECTS = (
    "子公司",
    "孙公司",
    "分公司",
    "下属",
    "院区",
    "财务有限责任公司",
    "财务公司",
    "关联方",
    "非本公司事项",
    "一致行动人",
    "间接控股股东",
    "副董事长",
    "董事",
    "监事",
    "高级管理人员",
    "高管",
    "总经理",
    "副总",
    "总裁",
    "财务总监",
    "董事会秘书",
    "股东",
)
#: 再融资等回顾性例行披露 (「最近五年被采取监管措施或处罚情况」): 既不退池也不进复核
#: (2026-12-12 用户确认口径 3)。须是例行披露句式且不含当期文书词 (独审 R4-4: 只命中
#: 「最近 N 年」就整条不处理会吞掉「因最近三年财务造假收到行政处罚事先告知书」):
#: 「(最)近 N 年」+「采取监管措施或处罚」并列句 / 处罚 +「情况」, 或并列句 +「情况」(独审
#: R5-5: 只有并列句、或「近 N 年 + 处罚 + 被」不算 ——「关于公司被深交所采取监管措施或行政
#: 处罚的公告」「因最近三年财务造假被证监会行政处罚的公告」是当期处罚)。
_REG_RETRO_PERIOD = re.compile(r"近[一二三四五六七八九十\d]+年")
#: 并列句两种语序 (R6-1: 「采取处罚或监管措施」漏写「采取」位置的也算)。
_REG_RETRO_PAIRED = re.compile(r"监管措施或(?:行政)?处罚|处罚或(?:被)?(?:采取)?监管措施")
_REG_RETRO_CURRENT = ("告知书", "决定书", "立案", "通知书")


def _reg_retrospective(title: str) -> bool:
    if any(word in title for word in _REG_RETRO_CURRENT):
        return False
    paired = bool(_REG_RETRO_PAIRED.search(title))
    situation = "情况" in title
    if _REG_RETRO_PERIOD.search(title):
        return paired or ("处罚" in title and situation)
    return paired and situation


#: 「证监会 / 证监局 … 立案」中间夹主语时 (如「被中国证监会立案」) 的立案语境 (独审 R3-2)。
_REG_REGULATOR_FILING = re.compile(r"(证监会|证券监督管理委员会|证监局).*立案")
#: 非监管、否定或事后语境: 命中即不退池 (族内的仍记复核交人工; 标题检索命中的直接忽略)。
#: 不予处罚 / 结案 / 终止或撤销立案 / 整改 / 停牌自查后复牌属事项了结 (独审 R3-2)。
_REG_NOT_EXIT = (
    "法院",
    "诉讼",
    "仲裁",
    "受理",
    "未被",
    "不存在",
    "未受到",
    "澄清",
    "表扬",
    "表彰",
    "不予",
    "结案",
    "终止立案",
    "撤销立案",
    "整改",
    "复牌",
)
#: 族外标题检索命中记复核所需的监管语境词 (独审 F3)。
_REG_REVIEW_CONTEXT = _REG_EXIT_TERMS + ("纪律处分", "事先告知书", "处罚")
#: 判否定语境前先剔除的风险提示套话: 「行政处罚决定书及投资者诉讼风险」不因「诉讼」降档。
_REG_BOILERPLATE = ("诉讼风险",)
#: 逻辑复核标记: pool_admission_log 决策值 / 理由 / 状态文案 (不驱动退池)。
DECISION_LOGIC_REVIEW = "logic_review"
REVIEW_REGULATORY = "regulatory_review"
STATUS_LOGIC_REVIEW = "逻辑复核"
#: 大盘方向闸周批记录的最大可用天龄 (自然日; 周批 + 一个长假余量)。
_GATE_MAX_AGE_DAYS = 10
_GATE_FILE = re.compile(r"^mt_market_gate_(\d{8})\.json$")


def recorded_market_gate(cfg: Any, biz_date: _dt.date) -> dict[str, Any]:
    """≤ biz_date 最近一份大盘方向闸周批记录; 不可得返回 ``{}`` (按 normal 档)。"""
    vdir = cfg.mt_dir / "validation"
    if not vdir.is_dir():
        return {}
    best: tuple[_dt.date, str] | None = None
    for path in vdir.iterdir():
        m = _GATE_FILE.match(path.name)
        if not m:
            continue
        try:
            day = _dt.date.fromisoformat(m.group(1))
        except ValueError:
            logger.warning("大盘方向闸记录文件名日期非法, 跳过: %s", path.name)
            continue
        if day <= biz_date and (best is None or day > best[0]):
            best = (day, path.name)
    if best is None or (biz_date - best[0]).days > _GATE_MAX_AGE_DAYS:
        return {}
    try:
        payload = json.loads((vdir / best[1]).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        # 读失败不折叠成「无记录」: 带原因返回, 消费方仍按 normal 档 (无 defensive 键)
        logger.warning("大盘方向闸记录不可读, 按 normal 档: %s (%s)", best[1], exc)
        return {"unavailable": f"{best[1]}: {str(exc)[:80]}"}
    gate = payload.get("market_gate") if isinstance(payload, dict) else None
    if not isinstance(gate, dict):
        return {}
    return {**gate, "recorded_on": best[0].isoformat()}


#: 监管事件查询 ``(st, biz_date, codes, *, ingested_after) -> [{code, kind, title, ...}]``
#: (``ingested_after`` = 上次成功扫描的入库水位, None = 首跑); 权威实现
#: ``st.regulatory.regulatory_documents`` 由泳道外的批注册层注入 —— st 已导入 mt,
#: mt 反向导入 st 会形成泳道强连通分量 (tests/test_intel_lane_dependency_scc.py)。
class RegulatoryLookup(Protocol):
    def __call__(
        self, st: Any, biz_date: _dt.date, codes: set[str], *, ingested_after: str | None = None
    ) -> list[dict[str, Any]]: ...


#: mt 监管闸入库水位 (``watermarks`` 表的键): 上次**成功**扫描开始时刻 (减余量), 只在扫描
#: 与留痕都成功后前移 (独审 B1)。
REG_WATERMARK_KEY = "mt_regulatory_scan"
#: 水位取扫描开始时刻再往前的余量: 与扫描并发入库、提交晚于查询的公告下次仍能扫到 (重复
#: 命中无害: 同日同码留痕幂等, 月批取最早一条标记)。
_REG_WATERMARK_MARGIN = _dt.timedelta(minutes=30)


def regulatory_severity(title: str, snippet: str = "") -> str:
    """监管公告分档: ``exit`` 退池 / ``review`` 逻辑复核 / ``ignore`` 不处理。

    1. 回顾性例行披露 (再融资「最近五年…处罚情况」) → ``ignore`` (用户确认口径 3);
    2. 标题含非监管 / 否定 / 事后语境 → ``review``;
    3. 交易所纪律处分 (通报批评 / 公开谴责 / 点名) 与停牌自查 → ``exit``, 不分主体、含「非本
       公司事项」(口径 2); 只处分第三方中介 (会计师事务所等) 的 ``review`` (第二批口径 4);
    4. 立案 (含证监会立案、公安立案侦查) / 行政处罚 (含地方部门) → 主体是公司本身、控股股东、
       实控人或董事长 (含「原 / 前任」) 才 ``exit``, 其他主体与「非本公司事项」``review``
       (口径 1, 第二批口径 1-3);
    5. 标题无上述词时看正文前 500 字 (如《调查通知书》正文写明立案调查), 正文须无第 2 条
       语境, 主体仍按标题判。调用方只传公告 (互动问答等不进本闸, 独审 R3-1)。
    """
    if _reg_retrospective(title):
        return "ignore"
    if _reg_blocked(title):
        return "review"
    if any(term in title for term in _REG_DISCIPLINE_TERMS):
        return "review" if _reg_intermediary_only(title) else "exit"
    if any(term in title for term in _REG_FILING_TERMS) or _REG_REGULATOR_FILING.search(title):
        return "exit" if _reg_subject_exits(title) else "review"
    if any(term in snippet for term in _REG_EXIT_TERMS) and not _reg_blocked(snippet):
        return "exit" if _reg_subject_exits(title) else "review"
    return "review"


def _reg_intermediary_only(title: str) -> bool:
    """纪律处分对象只是第三方中介 (未写明公司本身或退池主体)。"""
    if _REG_KEY_SUBJECT.search(title) or _REG_COMPANY_SELF.search(title):
        return False
    return any(word in title for word in _REG_INTERMEDIARIES)


def _reg_subject_exits(title: str) -> bool:
    """立案 / 处罚的当事主体是否触发退池: 控股股东 / 实控人 / 董事长, 或公司本身。

    标题点名其他主体 (子公司、关联财务公司、其他高管、非控股股东等) 且未写明公司本身的,
    不退池; 未写主体 (「关于收到《行政处罚决定书》」) 按公司本身。
    """
    if _REG_UNRELATED_MATTER in title:
        return False
    if _REG_KEY_SUBJECT.search(title) or _REG_COMPANY_SELF.search(title):
        return True
    return not any(s in title for s in _REG_OTHER_SUBJECTS)


def _reg_blocked(text: str) -> bool:
    for phrase in _REG_BOILERPLATE:
        text = text.replace(phrase, "")
    if "立案侦查" in text:
        # 公司作为受害方报案获公安受理并立案侦查照样退池 (2026-12-12 用户确认: 不区分受害方
        # 与嫌疑方); 「受理」只对法院 / 仲裁语境降档
        text = text.replace("受理", "")
    return any(word in text for word in _REG_NOT_EXIT)


def _regulatory_codes(
    st: Any,
    biz_date: _dt.date,
    codes: set[str],
    lookup: RegulatoryLookup,
    ingested_after: str | None,
) -> tuple[set[str], dict[str, str]]:
    """返回 ``(退池码, {复核码: 首条标题})``; 同码同时有退池与复核公告时按退池。"""
    exit_codes: set[str] = set()
    review: dict[str, str] = {}
    for hit in lookup(st, biz_date, codes, ingested_after=ingested_after):
        kind = str(hit.get("kind") or "")
        if kind not in (_REG_KIND, _REG_TITLE_KIND):
            continue
        code, title = str(hit["code"]), str(hit.get("title") or "")
        severity = regulatory_severity(title, str(hit.get("snippet") or ""))
        if severity == "exit":
            exit_codes.add(code)
        elif severity == "review" and (
            kind == _REG_KIND or any(t in title for t in _REG_REVIEW_CONTEXT)
        ):
            # 族外标题检索命中只在带监管语境词时记复核 (如只处分中介的通报批评、子公司处罚,
            # 独审 F3); 「点名表扬」、法院立案等不记。回顾性披露 (ignore) 一律不记
            review.setdefault(code, title)
    return exit_codes, {c: t for c, t in review.items() if c not in exit_codes}


def scan_daily_exits(
    cfg: Any,
    st: Any,
    biz_date: _dt.date,
    closes_map: dict[str, list[float]],
    *,
    regulatory_lookup: RegulatoryLookup | None = None,
    regulatory_watermark: str | None = None,
) -> dict[str, Any]:
    """扫描 mt.core 在池成员, 返回 ``{"hits", "no_bar", "checked", "regime", ...}``。

    ``regulatory_watermark`` = 监管公告入库水位 (见 :data:`REG_WATERMARK_KEY`), None = 首跑。

    ``closes_map`` 只含末根 = 业务日的序列 (调用方已剔陈旧)。纯判定, 不写库。
    """
    from my_trader_pkg.intel.mt.portfolio import hypothesis_state, scan_exit_gates

    core = st.mt_pool_entries(layer="core", active_only=True)
    if not core:
        return {
            "hits": [],
            "no_bar": [],
            "checked": 0,
            "regime": "normal",
            "market_gate": {},
            "regulatory_checked": regulatory_lookup is not None,
            "reviews": [],
        }
    watch_by_code = {str(e["code"]): e for e in st.mt_pool_entries(layer="watch", active_only=True)}
    gate = recorded_market_gate(cfg, biz_date)
    defensive = bool(gate.get("defensive"))
    regime = "weak" if defensive else "normal"
    core_codes = {str(e["code"]) for e in core}
    # 未注入查询 (直接调用 / 单测) 时监管闸不判, 显式留痕 regulatory_checked=False
    reg_codes, reg_review = (
        _regulatory_codes(st, biz_date, core_codes, regulatory_lookup, regulatory_watermark)
        if regulatory_lookup is not None
        else (set(), {})
    )
    hits: list[dict[str, Any]] = []
    no_bar: list[str] = []
    for entry in sorted(core, key=lambda e: str(e["code"])):
        code = str(entry["code"])
        closes = closes_map.get(code) or []
        falsified = hypothesis_state(
            st, watch_by_code.get(code) or entry, core_entry=entry, as_of=biz_date
        )[2]
        reason: str | None
        if falsified:
            reason = EXIT_LOGIC_BROKEN
        elif code in reg_codes:
            reason = EXIT_REGULATORY
        elif not closes:
            no_bar.append(code)
            continue
        else:
            gated = scan_exit_gates(
                cfg,
                closes=closes,
                entry_price=entry.get("entry_price"),
                entered_at=entry.get("entered_at"),
                biz_date=biz_date,
                market_gate_defensive=defensive,
            )
            reason = gated if gated in DAILY_PRICE_GATES else None
        if reason is None:
            continue
        reg_review.pop(code, None)  # 已退池的不再另记复核
        hits.append(
            {
                "code": code,
                "exit_reason": reason,
                "close": closes[-1] if closes else None,
                "entry_price": entry.get("entry_price"),
                "entered_at": entry.get("entered_at"),
            }
        )
    return {
        "hits": hits,
        "no_bar": no_bar,
        "checked": len(core),
        "regime": regime,
        "market_gate": gate,
        "regulatory_checked": regulatory_lookup is not None,
        "reviews": [
            {"code": code, "reason": REVIEW_REGULATORY, "title": title}
            for code, title in sorted(reg_review.items())
        ],
    }


def record_daily_exits(st: Any, biz_date: _dt.date, scan: dict[str, Any]) -> int:
    """把命中写入 ``pool_admission_log`` (同日同码幂等, 后写覆盖先写)。返回写入行数。"""
    day = biz_date.isoformat()
    rows = []
    for hit in scan["hits"]:
        payload = json.dumps(
            {
                "status": STATUS_EXIT_PENDING,
                "source": "mt_catalyst",
                "layer": "core",
                "close": hit["close"],
                "entry_price": hit["entry_price"],
                "price_stop_regime": scan["regime"],
            },
            ensure_ascii=False,
            allow_nan=False,
        )
        rows.append(
            (day, POOL_LAYER, hit["code"], DECISION_EXIT_PENDING, hit["exit_reason"], payload)
        )
    for item in scan.get("reviews") or []:
        payload = json.dumps(
            {
                "status": STATUS_LOGIC_REVIEW,
                "source": "mt_catalyst",
                "layer": "core",
                "title": item["title"][:80],
            },
            ensure_ascii=False,
            allow_nan=False,
        )
        rows.append((day, POOL_LAYER, item["code"], DECISION_LOGIC_REVIEW, item["reason"], payload))
    if not rows:
        return 0
    st.log_admissions(rows)
    return len(rows)


def pending_exit_marks(
    st: Any, core_entries: list[dict[str, Any]], *, until: _dt.date
) -> dict[str, str]:
    """月批用: 在池成员自本段入池以来、``≤ until`` 的最早一条待执行退出理由。

    取**最早**一条: 止损触发即成立, 之后价格回升不撤销 (SPEC §8.3 价格闸无条件清仓)。
    入池前的旧标记 (上一段持有期) 不算。写入时刻 ``ts`` 的日期晚于 ``biz_date`` 的行是
    历史回写 (pool_contract C1-a: 回写须可区分、不得当生产留痕), 一律丢弃 —— 生产日扫描
    在业务日盘后跑完 (mt_catalyst 15:55 + 3600s 超时), 写入日恒等于业务日。

    **约束 (独审 N4)**: 本判据依赖「只有生产当日运行才写标记」—— 带 ``--date`` 的运行
    (含跨日补跑) 一律不扫描、不写标记 (``run_mt_catalyst`` 的 ``daily_exit``)。2026-11-30
    完成界限裁决允许池产物在次一交易日 09:15 前完成; 若将来放开跨日按当日口径扫描, 这类
    合规跨日写入会被本过滤静默丢弃, 须先改为显式回写标记字段再放开。
    """
    entered = {
        str(e["code"]): str(e.get("entered_at") or "")[:10]
        for e in core_entries
        if not e.get("exited_at")
    }
    if not entered:
        return {}
    marks: dict[str, tuple[str, str]] = {}
    for row in st.admission_rows(pool_layer=POOL_LAYER):
        if row.get("decision") != DECISION_EXIT_PENDING:
            continue
        code = str(row.get("code") or "")
        day = str(row.get("biz_date") or "")[:10]
        reason = str(row.get("reason") or "")
        if code not in entered or reason not in DAILY_EXIT_REASONS:
            continue
        if day > until.isoformat() or day < entered[code]:
            continue
        if str(row.get("ts") or "")[:10] > day:
            continue  # 历史回写行 (C1-a), 不得驱动生产退池
        if code not in marks or day < marks[code][0]:
            marks[code] = (day, reason)
    return {code: reason for code, (_, reason) in marks.items()}


def run_daily_exit_scan(
    cfg: Any,
    st: Any,
    biz_date: _dt.date,
    closes_map: dict[str, list[float]],
    *,
    regulatory_lookup: RegulatoryLookup | None = None,
) -> dict[str, Any]:
    """mt_catalyst 尾部入口: 扫描 + 留痕; 异常只进返回值, 不改信号批终态。

    监管入库水位只在扫描与留痕都成功后前移 (独审 B1); 失败时不动, 下次从旧水位补扫。
    """
    from my_trader_pkg.common.tz_utils import CN_TZ

    started = _dt.datetime.now(CN_TZ) - _REG_WATERMARK_MARGIN
    try:
        watermark = st.get_watermark_text(REG_WATERMARK_KEY) if regulatory_lookup else None
        scan = scan_daily_exits(
            cfg,
            st,
            biz_date,
            closes_map,
            regulatory_lookup=regulatory_lookup,
            regulatory_watermark=watermark,
        )
        written = record_daily_exits(st, biz_date, scan)
        next_mark = started.isoformat(timespec="seconds")
        if regulatory_lookup is not None and (watermark is None or next_mark > watermark):
            st.set_watermark_text(REG_WATERMARK_KEY, next_mark)
    except Exception as exc:
        logger.warning("mt 退出闸日扫描失败: %s", exc)
        return {"ok": False, "message": f"退出闸日扫描失败: {exc}"}
    by_reason: dict[str, int] = {}
    for hit in scan["hits"]:
        by_reason[hit["exit_reason"]] = by_reason.get(hit["exit_reason"], 0) + 1
    return {
        "ok": True,
        "checked": scan["checked"],
        "exit_pending": [h["code"] for h in scan["hits"]],
        # 独审 R2-3: 复核清单须人工可见 —— 经 run_batch 透传到 mt_catalyst 心跳, watchdog 提示
        "logic_review": [{"code": r["code"], "title": r["title"][:80]} for r in scan["reviews"]],
        "by_reason": by_reason,
        "no_bar": scan["no_bar"],
        "price_stop_regime": scan["regime"],
        "regulatory_checked": scan["regulatory_checked"],
        "market_gate_recorded_on": scan["market_gate"].get("recorded_on"),
        "written": written,
        "message": (
            f"退出闸日扫描: 在池 {scan['checked']} 只, 退出待执行 {len(scan['hits'])} 只"
            f" ({by_reason or '无'}), 监管逻辑复核 {len(scan['reviews'])} 只,"
            f" 缺当日 bar {len(scan['no_bar'])} 只"
            f" [价格闸 {scan['regime']} 档]"
        ),
    }


__all__ = [
    "DAILY_EXIT_REASONS",
    "DAILY_PRICE_GATES",
    "DECISION_EXIT_PENDING",
    "DECISION_LOGIC_REVIEW",
    "REG_WATERMARK_KEY",
    "REVIEW_REGULATORY",
    "STATUS_EXIT_PENDING",
    "STATUS_LOGIC_REVIEW",
    "pending_exit_marks",
    "recorded_market_gate",
    "record_daily_exits",
    "regulatory_severity",
    "run_daily_exit_scan",
    "scan_daily_exits",
]
