"""重大政策转折点识别 + 飞书投递（盘中实时链 live_scan 的一环）。

用户裁决（2026-12-05）：「国常会 / 政治局 / 一行一局一会」这类最高层级发声，
叠加「国家队 / 平准基金 / 提供充足流动性」这类稳市强信号，是趋势的重要转折点，
必须拉最高级别警报——终端全屏动画、警报声循环到人工确认，同时推飞书一次。
范例：2026-11-27 12:24:37 新华社首发国常会通稿「加力发挥国家队稳市作用，进一步优化
中央汇金公司的类平准基金功能」，财联社 12:24:51 转发。

2026-12-09 用户裁决补充：券商研报整段转述旧国常会通稿（如「招商证券：12 月行业
配置关注超跌反弹与景气精选」正文写「国常会释放强烈稳市信号」）不是新的政策发声，
不得因正文同时含最高层级主体与稳市信号就拉最高级别警报；研报 / 机构观点在
``classify_policy_turn`` 入口整篇隔离。

判定口径见 ``data/wechat_archive/爱在冰川_重大转折点警报规则.md`` 第二节：

* **red（最高）**：最高层级主体 × 稳市强信号，两类词同时命中。
* **orange**：最高层级 × 一般政策信号（单独降准 / 降息、增量政策等），
  或部委级主体（证监会、央行、汇金单独表态等）× 稳市强信号。
* 其余不算转折点（S 级快讯仍走 ``attribution.is_s_level`` 原链，互不替代）。

只看标题 + 正文前段；新华社首页一路 ``content`` 为空、通稿标题往往只有
「李强主持召开国务院常务会议」，靠同一事件的快讯标题（财联社 / 同花顺 / 金十等
直接带关键词）补位。同一事件会被多源反复转发，按「日期 + 级别 + 主体」归并，
同日同主体只报一次。

本模块不碰 ``AlertNotifier`` 的持续升级（2026-09-28 裁决仍关闭）：每个事件只投递
一次；投递未确认送达（零渠道 / 去重抑制 / 全失败 / 异常）才在后续轮次重试，
最多 ``MAX_NOTIFY_ATTEMPTS`` 次。前端循环响铃是终端本地行为，与后端无关。
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from typing import Any

logger = logging.getLogger(__name__)

LEVEL_RED = "red"
LEVEL_ORANGE = "orange"

MAX_NOTIFY_ATTEMPTS = 5

# 最高层级主体：规范名 → 文本特征
_TOP_BODIES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("国常会", ("国常会", "国务院常务会议")),
    ("政治局", ("政治局会议", "中央政治局", "政治局常委会")),
    ("人大常委会", ("全国人大常委会", "人大常委会")),
    ("中办国办", ("中办国办", "中共中央办公厅", "两办印发")),
    ("金融委", ("金融委", "金融稳定发展委员会", "中央金融委员会", "中央金融工作会议")),
    ("中央经济工作会议", ("中央经济工作会议",)),
    ("联合发布会", ("一行一局一会", "一行一总局一会", "国新办发布会", "国新办新闻发布会")),
    ("国务院", ("国务院",)),
)

# 部委级主体（避开「人行道」「保证金」「汇金股份」这类子串误撞，只收全称）
_MINISTRY_BODIES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("证监会", ("证监会",)),
    ("央行", ("央行", "人民银行")),
    ("金融监管总局", ("金融监管总局", "金管局")),
    ("财政部", ("财政部",)),
    ("汇金", ("中央汇金", "汇金公司")),
    ("证金", ("证金公司", "中国证金")),
    ("国新", ("中国国新", "国新控股")),
    ("交易所", ("上交所", "深交所", "北交所")),
)

# 稳市强信号：直接指向托底资金 / 流动性 / 交易成本的措辞
_STRONG_SIGNALS: tuple[str, ...] = (
    "国家队",
    "平准基金",
    "稳市",
    "稳定股市",
    "稳住股市",
    "稳定资本市场",
    "提振资本市场",
    "活跃资本市场",
    "充足流动性",
    "流动性保障",
    "互换便利",
    "增持再贷款",
    "回购增持",
    "降准降息",
    "印花税",
    "特别国债",
    "救市",
)

# 一般政策信号：要叠加最高层级才算 orange
_WEAK_SIGNALS: tuple[str, ...] = (
    "降准",
    "降息",
    "增量政策",
    "资本市场",
    "中长期资金入市",
    "长期资金入市",
    "逆周期调节",
)

_SPACE_RE = re.compile(r"\s+")

# 研报 / 机构观点隔离（2026-12-09 误报：招商证券 12 月配置研报转述 11/27 国常会）：
# 六问第一问「谁发的？」问的是发布主体。券商研报会把旧通稿整段写进正文
# （「国常会释放强烈稳市信号」「11/27 国常会首提国家队、类平准基金」），文本层
# 同时命中最高层级主体与稳市强信号，但发声者是券商分析师，不是政策发布方。
# 取证只到「标题 + 正文前 _RESEARCH_LEAD_CHARS 字」的发言位：官方通稿正文后段
# 引用一句「研报认为」不会把整篇误杀；标题命中则整篇排除。
_RESEARCH_ISSUER_RE = re.compile(
    r"(?:[\u4e00-\u9fffA-Za-z0-9·]{2,10}(?:证券|基金|期货|资管|信托|研究院|研究所))"
    r"(?:：|:|发布|研报|策略|指出|认为|表示|称)"
)
_RESEARCH_TITLE_MARKS: tuple[str, ...] = (
    "研报",
    "研究报告",
    "投资建议",
    "行业配置",
    "行业比较",
    "晨会纪要",
    "策略报告",
    "首次覆盖",
    "目标价",
)
_RESEARCH_LEAD_MARKS: tuple[str, ...] = (
    "发布研报",
    "研报称",
    "研究报告称",
    "证券研究报告",
)
_RESEARCH_LEAD_CHARS = 160

# 官方主体开头的标题（「国常会：…」「证监会：…」）永远按官方发布处理：
# 标题后段即便出现「研报」等字样，也不据此把整篇判成机构观点（防漏报）。
# 只认主体全称后紧跟冒号的发布会形态，不把「国常会稳市信号解读：…」这类
# 以政策为话题的媒体标题保护进来。
_OFFICIAL_TITLE_PREFIX_RE = re.compile(
    "^(?:【)?(?:"
    + "|".join(
        re.escape(pat)
        for table in (_TOP_BODIES, _MINISTRY_BODIES)
        for _, pats in table
        for pat in pats
    )
    + r")(?:：|:)"
)


@dataclass(frozen=True)
class PolicyTurnHit:
    """一次命中：级别、命中的主体规范名与信号词（按出现顺序去重）。"""

    level: str
    body: str
    signals: tuple[str, ...]

    def event_key(self, day: str) -> str:
        """同日同级同主体归并为一个事件（多源转发只报一次）。"""
        return f"{day}|{self.level}|{self.body}"


def _norm(text: str) -> str:
    return _SPACE_RE.sub("", text or "")


def _first_body(text: str, table: tuple[tuple[str, tuple[str, ...]], ...]) -> str:
    for name, pats in table:
        if any(p in text for p in pats):
            return name
    return ""


def _hits(text: str, words: tuple[str, ...]) -> tuple[str, ...]:
    return tuple(w for w in words if w in text)


def _is_research_view(title: str, content: str) -> bool:
    """标题 / 正文首段是否自证为券商研报或机构观点（发声主体非政策发布方）。"""
    title_text = _norm(title)
    if _OFFICIAL_TITLE_PREFIX_RE.match(title_text):
        return False
    if _RESEARCH_ISSUER_RE.search(title_text):
        return True
    if any(mark in title_text for mark in _RESEARCH_TITLE_MARKS):
        return True
    lead = _norm((content or "")[:_RESEARCH_LEAD_CHARS])
    if _RESEARCH_ISSUER_RE.search(lead):
        return True
    return any(mark in lead for mark in _RESEARCH_LEAD_MARKS)


def classify_policy_turn(title: str, content: str = "") -> PolicyTurnHit | None:
    """按「主体层级 × 信号强度」判级；不命中返回 None。

    ``content`` 只取前 800 字，与 live_scan 落库截断口径一致。
    标题或正文首段自证为研报 / 机构观点的文档整篇不判（2026-12-09 误报裁决），
    避免把「券商转述旧通稿」当成新的最高层级政策发声。
    """
    text = _norm(f"{title} {(content or '')[:800]}")
    if not text:
        return None
    if _is_research_view(title, content):
        return None
    strong = _hits(text, _STRONG_SIGNALS)
    top = _first_body(text, _TOP_BODIES)
    if top and strong:
        return PolicyTurnHit(LEVEL_RED, top, strong)
    weak = _hits(text, _WEAK_SIGNALS)
    if top and weak:
        return PolicyTurnHit(LEVEL_ORANGE, top, weak)
    ministry = _first_body(text, _MINISTRY_BODIES)
    if ministry and strong:
        return PolicyTurnHit(LEVEL_ORANGE, ministry, strong)
    return None


def record_if_turn(st: Any, rec: dict[str, Any], stats: dict[str, Any]) -> None:
    """新文档入库后调用：命中则写 ``policy_turn_events``（同事件幂等）。

    结果只记进 ``stats``（``policy_turn_red`` / ``policy_turn_orange`` /
    ``policy_turn_failed``），不经返回值表达，避免把「识别 / 落库失败」与「未命中」
    折叠成同一个空值。任何异常只计数、不穿透本轮（与 live_scan 归因失败同纪律）。
    """
    try:
        hit = classify_policy_turn(str(rec.get("title") or ""), str(rec.get("content") or ""))
        if hit is None or not hasattr(st, "insert_policy_turn"):
            return
        day = str(rec.get("publish_date") or "")[:10]
        inserted = st.insert_policy_turn(
            event_key=hit.event_key(day),
            level=hit.level,
            body=hit.body,
            signals="、".join(hit.signals),
            title=str(rec.get("title") or "")[:200],
            url=str(rec.get("url") or ""),
            source_id=str(rec.get("source_id") or ""),
            published_at=str(rec.get("published_at") or rec.get("publish_date") or ""),
        )
        if inserted:
            key = "policy_turn_red" if hit.level == LEVEL_RED else "policy_turn_orange"
            stats[key] = stats.get(key, 0) + 1
            logger.warning("重大政策转折点[%s] %s: %s", hit.level, hit.body, rec.get("title"))
    except Exception:
        stats["policy_turn_failed"] = stats.get("policy_turn_failed", 0) + 1
        logger.warning("转折点识别/落库失败: %s", str(rec.get("title"))[:50], exc_info=True)


def _format_alert(row: dict[str, Any]) -> tuple[str, str]:
    tag = "【最高级别】" if row["level"] == LEVEL_RED else "【重要】"
    title = f"{tag}重大政策转折点：{row['body']}"
    lines = [
        str(row["title"]),
        f"命中信号：{row['signals']}",
        f"发布时间：{row['published_at'] or '未知'}；来源：{row['source_id'] or '未知'}",
        f"原文：{row['url']}" if row.get("url") else "",
        "按《重大转折点警报规则》过六问，抢下一个可交易时点。",
    ]
    return title, "\n".join(x for x in lines if x)


def _make_notifier() -> Any:
    """生产告警通道 (计划任务直拉的进程须先自载 .env, 见 nt_sim_trade_alert)。

    独立成函数是为了测试可替换, 避免单测真发飞书。
    """
    from my_trader_pkg.adapters.alert_notifier import AlertNotifier
    from my_trader_pkg.intel.nt_sim_trade_alert import _ensure_env_loaded

    _ensure_env_loaded()
    return AlertNotifier()


def deliver_pending(st: Any, stats: dict[str, Any]) -> None:
    """把尚未确认送达的事件推飞书（red=critical，orange=warning）。

    送达判定复用 ``nt_sim_trade_alert._classify_delivery``（单一权威，``_deduped`` /
    ``{}`` 不算送达）；orange 在非交易时段被 ``AlertNotifier`` 静默属既定语义，记
    ``silent`` 终态不重试。异常一律按未送达计、下轮重试，不穿透本轮。
    """
    pending = getattr(st, "pending_policy_turn_notifies", None)
    if pending is None:  # 替身/旧壳无转折点能力: 不投递也不记失败
        return
    try:
        rows = pending(MAX_NOTIFY_ATTEMPTS)
    except Exception:
        stats["policy_turn_notify_failed"] = stats.get("policy_turn_notify_failed", 0) + 1
        logger.warning("读取待投递转折点失败", exc_info=True)
        return
    if not rows:
        return
    try:
        from my_trader_pkg.adapters.alert_notifier import Alert
        from my_trader_pkg.intel.nt_sim_trade_alert import _classify_delivery

        notifier = _make_notifier()
    except Exception:
        stats["policy_turn_notify_failed"] = stats.get("policy_turn_notify_failed", 0) + 1
        logger.warning("告警通道初始化失败, 转折点待下轮重试", exc_info=True)
        return
    for row in rows:
        title, message = _format_alert(row)
        level = "critical" if row["level"] == LEVEL_RED else "warning"
        try:
            results = notifier.send(
                Alert(level=level, category="policy_turn", title=title, message=message)
            )
            if isinstance(results, dict) and results.get("_silent"):
                state, detail = "silent", "非交易时段静默（非 critical）"
            else:
                ok, reason = _classify_delivery(results)
                state, detail = ("delivered", "") if ok else ("pending", reason)
        except Exception as exc:
            state, detail = "pending", f"{type(exc).__name__}: {exc}"
        try:
            st.mark_policy_turn_notify(int(row["id"]), state, detail[:200], MAX_NOTIFY_ATTEMPTS)
        except Exception:
            logger.warning("转折点投递状态写回失败 id=%s", row.get("id"), exc_info=True)
        key = "policy_turn_notified" if state != "pending" else "policy_turn_notify_retry"
        stats[key] = stats.get(key, 0) + 1
