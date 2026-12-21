"""intel 批处理摄取支撑 —— 水位/健康度/窗口/日历/黄红牌/shadow 门/数据面常量.

自 ``run_batch.py`` 拆分首刀 R1 迁出（P2-17 大文件拆分, 2026-10-24）; 唯一消费入口
仍是 ``my_trader_pkg.intel.run_batch`` 薄壳的 re-export, 外部禁止直连本模块;
``python -m my_trader_pkg.intel.run_batch`` 五批次调度契约不变.

缝约定: ``_cn_today`` 等 setattr 缝的 patch 落壳命名空间（``setattr(run_batch, ...)``）,
而全部生产调用点留壳经壳解析现值, 缝可见性自动保持; 本模块内部互调保持裸名直调
（``_advance_ended_day_watermark`` → ``_advance_watermark``）; 禁止模块级导入壳（回环）.
"""

from __future__ import annotations

import logging
import time
from datetime import date, timedelta
from typing import TYPE_CHECKING, Any

from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.store import IntelStore

if TYPE_CHECKING:
    from my_trader_pkg.knowledge.ingestion.announcement import AnnouncementIngestor
    from my_trader_pkg.knowledge.ingestion.fetchers import FallbackFetcher

# 与壳同一 logger 名（logging 按名单例, 两处 getLogger 返回同一对象）——
# 拆出后日志记录器、handler 与传播行为与原先完全一致。
logger = logging.getLogger("intel.run_batch")


def _build_announcement_ingestor(live: bool) -> tuple[AnnouncementIngestor, FallbackFetcher | None]:
    """公告 ingestor: live → 直连+akshare 兜底 fetcher; 否则 fixture 离线."""
    from my_trader_pkg.knowledge.ingestion.announcement import AnnouncementIngestor

    if not live:
        return AnnouncementIngestor(), None
    from my_trader_pkg.knowledge.ingestion.fetchers import build_fetcher

    fetcher = build_fetcher("announcement")
    return AnnouncementIngestor(fetcher=fetcher), fetcher


def _biz_ts(d: date) -> str:
    """业务日对齐的时间戳 (记账 ts 与 date.isoformat() 前缀匹配)."""
    return d.isoformat() + "T00:00:00+08:00"


def _evaluate_source_status(st: IntelStore, today: date, stats: dict[str, Any]) -> None:
    """源降级状态机 (采集 SPEC §11.2 黄红牌): 连续 ≥5 个**失败交易日** →
    degraded (红牌, 生产批自动跳过); ≥2 个交易日 → 黄牌告警进 stats.
    复位经 --reset-source 人工确认 (审计留痕).

    2026-10-05 六缺口⑥：判据与文案同步 —— ``failed_source_window`` 已由
    「窗口内 ≥N 失败日且零成功」改为「**按交易日刻度的连续失败序列**」
    （非交易日不计数也不中断；遇成功日或无健康行的交易日即断）。
    本函数的阈值 (红 5 / 黄 2) 与 stats 结构不变；下方 reason 文案随之更新，
    否则降级留痕会与实际判据不符。
    """
    red = {
        r["source_id"]: int(r["failed_days"]) for r in st.failed_source_window(today, min_days=5)
    }
    yellow = {
        r["source_id"]: int(r["failed_days"]) for r in st.failed_source_window(today, min_days=2)
    }
    current = st.degraded_sources()
    for sid, days in red.items():
        if sid not in current:
            st.set_source_status(sid, "degraded", f"连续 {days} 个交易日失败, 自动降级 (红牌)")
            logger.warning("源降级红牌: %s (连续 %d 个交易日失败), 生产批自动跳过", sid, days)
    stats["source_red"] = sorted(red.keys() | current)
    stats["source_yellow"] = sorted(sid for sid in yellow if sid not in red)


def _shadow_gate(sid: str, cfg: IntelConfig, today: date, stats: dict[str, Any]) -> bool:
    """新源 shadow 观察期门 (采集 SPEC §14.1): 期内只记健康度不进下游
    (不入 documents/events/pool)。命中返回 True, 计数 shadow_skipped。"""
    from my_trader_pkg.intel.source_registry import in_shadow

    if sid and in_shadow(sid, today, cfg.shadow_sources):
        stats["shadow_skipped"] = stats.get("shadow_skipped", 0) + 1
        logger.info("%s 源 shadow 观察期内, 跳过下游 (只记健康度)", sid)
        return True
    return False


# C5 数据面源 (2026-09-14 #5448 用户裁决): **只落盘不消费** —— raw 归档 +
# 健康度/水位照记, 但不进事件/池管线。依据: ① margin_detail/gdhs 的模块
# docstring 明文「只落盘不消费」(mt SPEC §14.4); ② 实证缺陷: 这类数据面
# 文档标题含**公司名** (如「两融明细: 电投产融 …」), ``rules._KIND_RULES``
# 按子串匹配标题 → 「投产」命中「电投产融」内部, 每交易日为名字带关键字的
# 每只票伪造「扩产投产」事件入池 (theme_id=None, pool_tag=未分池) ——
# 2026-09-14 test_intel_phase0 海外三钉当场抓到。lt 侧消费未来走专属
# 读取器接线, 不经事件管线。
# 北向两源 (north_summary / north_top10) 2026-10-05 接线补入: 此前注册表
# status="active" + fetcher 已落地 + 全仓零调用方 = 死接线 (评估 P0-2), 现纳入
# phase2 标准循环的**数据面**档 (健康度 + 水位; raw 仅在批内传递, 两源**不在**
# raw_archive.ARCHIVE_SOURCES 白名单 ⇒ 不落盘; 不写 documents) ——
# 与 margin_detail/gdhs 同型; 它们的标题含**公司名**, 进事件管线会被
# rules._KIND_RULES 按子串匹配伪造事件 (见本注释上方 2026-09-14 实证)。
#
# 2026-11-20: north_top10 经东财数据中心 RPT_MUTUAL_TOP10DEAL 复活（成交金额口径，
# 净买额上游停披 ⇒ None + 原因，填 0 即违约）⇒ **重新纳入**数据面档（健康度 + 水位，
# raw-only 不写 documents；同上方「标题含公司名会伪造事件」理由）。
# north_summary 仍判 blocked_on_upstream（北向净买额自 2024-08-19 停止披露、上游以 0
# 占位, 不以 0 顶替）⇒ 不在本集合。本集合只登记**仍在采**的数据面源。
#
# 2026-11-20 再 +1: lhb_postmove (龙虎榜后验涨幅) —— 本源**不写 documents**, 只把结果
# UPSERT 进专用表 lhb_postmove (后验窗口逐日到期, documents 的 INSERT OR IGNORE 会
# 冻结首写; 见 store_lhb_postmove 模块 docstring)。落点差异由下方数据面分支的显式
# source_id 判断处理; 归入本集合是为了复用「只落盘不消费 + 健康度/水位照记 +
# 不进事件/池管线」语义。
# 2026-11-20 +1: ts_comment（千股千评全市场情绪截面）—— 标题含公司名, 且是 per-stock
# 指标面（5,206 行/日）; 只记健康度+水位并 raw 归档, 不进事件/池管线（同 margin_detail 口径）。
_DATA_PLANE_SOURCES = frozenset(
    {
        "cninfo_rating",
        "margin_detail",
        "fund_hold",
        "gdhs",
        "north_top10",
        "lhb_postmove",
        "ts_comment",
    }
)

# 报告期维度源 (水位=已入库报告期末日): 空抓 (零行) 不推水位, 次日重试同报告期
# (#5491 B1 ∩ #5508 A2 合成语义, 2026-09-15 两裁决打架清偿)。
_PERIOD_SOURCES = frozenset({"fund_hold", "gdhs"})

# 数据面源中**有 documents 侧消费面**的子集 (2026-09-15 审计修复 A4): 这两源
# 的文档读取器 (lt ``store.position_facts`` ①②) 从 documents 表取数 —— #5467
# 曾把 documents 写入一并跳过, 令 #5454 接线的生产数据链断供。其余数据面源
# (margin_detail/gdhs) 暂无 documents 侧读者, 维持 raw-only (避免每日数千行
# 无消费者文档); 读者出现时把源 id 加进本集合即可。
_DATA_PLANE_DOC_SOURCES = frozenset({"cninfo_rating", "fund_hold"})


def _doc_source_meta(doc: Any, source_id: str = "") -> tuple[str, str]:
    """doc → (source_id, doc_type) 注册表收口 (采集 SPEC §8.2).

    判据顺序: 显式 ``source_id`` → :func:`sid_from_url` (URL 归属**唯一权威**,
    2026-10-06 决策 1) → 本模块其余注册 scheme → 旧 ``source`` 标签兜底;
    doc_type 一律取注册表受控枚举 (禁自报值, 防枚举外写入).

    ``sid_from_url`` 判不出 (``""``) **不**按采集链的 gov_flash 残余桶处理 ——
    本函数服务 ``_process_doc`` 面的结构化/数据面源 (announcement / research /
    data-plane 合成键), 与快讯合并通道的残余归属不是同一判据面; 保持既有
    「判不出 ⇒ 继续往下判, 最终仍判不出 ⇒ ""」的行为 (零行为变更)。
    """
    from my_trader_pkg.intel.source_registry import SOURCES, sid_from_url

    if source_id:
        spec = SOURCES.get(source_id)
        return source_id, spec.doc_type if spec else ""
    url = str(getattr(doc, "url", "") or "")
    sid = sid_from_url(url)
    if not sid:
        # 非快讯通道的注册 scheme —— 与 URL_SCHEME_SID 键集**不重叠** (后者只含
        # 快讯族 scheme), 故不构成同语义双实现; 见 sources_catalog 两表注释。
        scheme = url.split("://", 1)[0] if "://" in url else ""
        sid = {
            "irm": "irm",
            "jgdy": "jgdy",
            "jgdy_detail": "jgdy_detail",
            "zt": "zt_pool",
            "lhb": "lhb",
            "release": "restricted_release",
            "file": "minutes",
            "overseas-us": "overseas_us",
            "forecast": "forecast",
            "blocktrade": "block_trade",
            "disclosure": "disclosure_calendar",
        }.get(scheme, "")
    if not sid:
        src = str(getattr(doc, "source", "") or "")
        if src == "announcement":
            sid = "cninfo"
        elif src == "research":
            sid = "research"
    spec = SOURCES.get(sid)
    return sid, spec.doc_type if spec else ""


def _doc_published_at(doc: Any) -> str:
    """doc 的分钟级发布时间 (快讯类); 缺省回退日期级."""
    extra = getattr(doc, "extra", None) or {}
    pub_at = str(extra.get("published_at") or "")
    if pub_at:
        return pub_at
    pub_date = getattr(doc, "publish_date", None)
    return pub_date.isoformat() if pub_date is not None else ""


def _sync_doc_pit_stats(st: IntelStore, stats: dict[str, Any]) -> int:
    """PIT 未来时戳拒收量并入批次 stats, 返回拒收条数 (R3-B2 F-B2-02).

    ``insert_document`` 对「重复采集」与「PIT 拒收」同返 False, 调用方四例
    均按「已处理过」静默 return —— 源侧整批推未来时戳 (时钟漂移/时区错写)
    时, 批次面与「该源今日无产出」完全同观感 (源时间戳质量长期不可见)。
    store 侧计数在此并入 stats; 零拒收不写键, 存量 stats 形态保持不变。
    """
    n = int(getattr(st, "pit_rejected_docs", 0))
    if n:
        stats["docs_pit_rejected"] = n
    return n


def _filter_raws_window(
    raws: list[dict[str, Any]], batch: str, biz_date: date
) -> list[dict[str, Any]]:
    """批次数据窗口过滤 (采集 SPEC §9.6): **仅回放启用** (fresh 库防跨日泄漏);
    生产不启用 —— 墙钟天然满足, 且 3 天 watermark 回溯 + 旧日期纪要投喂
    依赖无过滤语义 (P1-3 审计收口).
    """
    from my_trader_pkg.intel.time_axis import filter_by_window

    return filter_by_window(list(raws), batch, biz_date)


def _record_fetch_health(
    st: IntelStore,
    source_id: str,
    run_kind: str,
    today: date,
    ok: bool,
    *,
    t0: float,
    n_rows: int = 0,
    watermark: str = "",
    note: str = "",
    caliber: str = "",
) -> None:
    """单源单 run 健康度记账 (采集 SPEC §11.1; 失败可见性契约).

    2026-10-05 六缺口⑤(a)：把「**执行成功但零行**」写进 ``source_health.silent_empty``
    独立列 —— 该形态过去与「真拿到零新数据」在库里不可区分（实证 ``gov_ncac``/
    ``gov_central`` 连续 10+ 天 ``ok=1 n=0`` 而站点实际停更，健康度面完全看不出来）。

    **不使用 ``note`` 承载**：``note`` 有「真值 ⟺ 失败」的既有契约
    （``tests/test_intel_data_linkage.py:103``，来源 PR #6486）。首版曾改写 note，
    被独立审计判 FAIL（B0）并回退（#7301→#7306）——本版以独立列承载，``note`` 语义不变。

    ``caliber`` (2026-11-20 用户裁决) 同属成功侧独立列: 北向 summary 允许「净买额」
    替代「成交总额」(缺列时), 下游必须能区分 ⇒ 由 raw 行携带、本函数原样转记。
    """
    st.record_source_health(
        source_id,
        run_kind,
        today,
        ok,
        latency_ms=int((time.perf_counter() - t0) * 1000),
        n_rows=n_rows,
        watermark=watermark,
        note=note[:200],
        silent_empty=bool(ok) and n_rows == 0,
        caliber=caliber,
    )


def _raws_caliber(raws: list[dict[str, Any]]) -> str:
    """raw 行集携带的**金额口径**标记 (无则空串).

    北向 summary 的 fetcher 在每行写 ``caliber`` (``turnover`` / ``net_buy_amount``);
    north_top10 每行恒写 ``turnover``（成交金额口径，2026-11-20 复活）；
    其余源不写 ⇒ 空串（列默认值同源，零行为变更）。
    """
    for raw in raws:
        if isinstance(raw, dict):
            value = raw.get("caliber")
            if isinstance(value, str) and value:
                return value
    return ""


def _advance_watermark(
    st: IntelStore,
    key: str,
    value: date,
    *,
    ok: bool,
    n_rows: int,
) -> bool:
    """水位推进**唯一入口** (2026-10-06 普查 #6): 成功**且非空**才推进。

    判据与既有权威同源, 不新造第二套:

    - ``ok=False`` ⇒ 不推进 —— SPEC §9.2「失败保留旧水位下次重试」, 语义一字不动;
    - ``ok=True`` 且 ``n_rows == 0`` = **空抓** ⇒ 不推进 —— 与 ``source_health.
      silent_empty`` 完全同一判据 (本文件 ``_record_fetch_health``: ``silent_empty
      = bool(ok) and n_rows == 0``), 也与报告期源的 ``_period_prefix_watermark``
      前缀语义同源 (#5491 B1「零行不推」)。

    为什么必须统一: 水位是「**已取到该业务日数据**」的承诺 (SPEC §8.4/§9.2), 空抓
    时推进 ⇒ 下一轮不再回看该窗口, 只剩 ``watermark_backtrack_days=3`` 兜底, 回溯窗
    一旦被越过即**永久漏数据**。实测 (生产库只读): ``watermarks.zt_lhb`` 曾被推到
    ``2026-10-05`` (国庆休市日), 而该日 ``zt_pool``/``lhb`` 两腿 ``ok=1 n_rows=0``
    且 ``fetch_zt_lhb`` 已按非交易日自闸整轮未取数 —— 水位承诺了一个结构上不存在
    的截面日。旧实现只有报告期源 (``_PERIOD_SOURCES``) 受此判据保护。

    截面源差异 (特别核, **不硬统一语义只统一判据**): ``zt_pool``/``lhb`` 共用
    ``zt_lhb`` 键, 但 ``fetch_zt_lhb`` **不消费** ``since`` (只按 ``day`` 取「前一
    交易日 + 当日」两个按日截面, 另有未收盘/非交易日自闸), 故该键**不驱动取数
    窗口** —— 空抓不推对它**零额外回看成本**, 只是取消一个不成立的承诺;
    ``hot_rank``/``lhb_yybph``/``pbc_omo``/``etf_share``/``restricted_release``/
    ``disclosure_calendar`` 同型 (fetcher 无日期参数或忽略 ``since``)。对**窗口
    驱动型**源 (irm/jgdy/jgdy_detail/forecast/block_trade/cninfo_rating/
    margin_detail/north_summary/north_top10/research/announcement/margin/cctv),
    空抓不推会让下一轮窗口多含一天: **回看成本增加、数据零丢失** (doc_id 幂等,
    SPEC §9.1; 与「失败不推」造成的窗口增长同型, 非新增风险面)。

    返回是否已推进 (供测试钉与本批留痕)。
    """
    if not ok or n_rows <= 0:
        return False
    st.set_watermark(key, value)
    return True


def _announcement_window_state(ing: Any, since: date, n_rows: int) -> tuple[bool, str]:
    """公告窗口完整性**唯一消费点** (2026-10-15).

    完整性事实由抓取端产生 (``AnnouncementWindowCoverage``), 经 ``FallbackFetcher``
    绑定、``AnnouncementIngestor`` 透传到本函数, 决定公告健康度与 ``announcement``
    水位能否推进 —— 部分 / 失败 / 未知完整性**不得**被当成完整窗口:

    - 离线 fixture (``ing.fetcher is None``): 无 live 分页事实面, 维持既有离线语义
      (非空即本轮成功)。生产恒 live, 不走本分支。
    - 主/兜底双源皆失败 (``fetcher.last_degraded``): 降级, 完整性不可证。
    - 无主源覆盖收据 (走兜底或空源): 空结果沿既有「空抓不推进」; **非空兜底不得
      当作窗口完整** (与研报「固定股票兜底不能推进全市场水位」同族)。
    - 有收据: 仅 ``require_complete`` 通过才算完整; 真实空窗口 (分页自然结束且零行)
      沿「空抓不推进」记为成功但零行 (水位仍不推进)。

    返回 ``(ok, note)``: ``ok`` 决定健康度列与水位推进 (经 ``_advance_watermark``);
    ``note`` 为不完整原因, 遵守「失败真值 ⟺ 非空 note」既有契约。
    """
    fetcher = getattr(ing, "fetcher", None)
    if fetcher is None:
        return True, ""
    if getattr(fetcher, "last_degraded", False):
        return False, "公告主/兜底双源均失败(降级), 窗口完整性不可证"
    coverage = getattr(fetcher, "last_coverage", None)
    if coverage is None:
        if n_rows == 0:
            return True, ""  # 空抓: 沿既有「空抓不推进」裁决
        return False, "公告主源无分页覆盖收据(兜底或空源), 非空兜底不能证明窗口完整"
    if (
        n_rows == 0
        and getattr(coverage, "received", 0) == 0
        and getattr(coverage, "termination", "") in {"empty_page", "total_boundary"}
    ):
        return True, ""  # 真实空窗口: 沿既有「空抓不推进」裁决
    try:
        coverage.require_complete(since)
    except ValueError as exc:
        return False, str(exc)[:200]
    return True, ""


def _ended_trading_day(today: date, *, replay: bool = False) -> date:
    """盘后批的采集截止日 = **上一已结束交易日**（两融 / 千股千评共用）。

    两融汇总（T 日数据约 17:28 发布）与千股千评（同族更新时刻表实测 16:30）都晚于
    afterclose 起跑时刻（15:45），盘后批只能拿到上一已结束交易日的完整截面；回放保留
    显式历史日，不豁免任何空腿。日历未知/近似时拒绝取数，不用工作日近似冒充交易日。
    """
    from my_trader_pkg.market.trading_session import (
        calendar_degraded_for,
        is_trading_day,
        is_trading_day_strict,
        previous_trading_day,
    )

    if replay:
        return today
    end = previous_trading_day(today)
    # 导航器可能按工作日近似回退，必须核实候选及跨过日期的权威日历。
    cursor = end
    while cursor < today:
        trading = is_trading_day(cursor)
        if calendar_degraded_for(cursor) or trading != is_trading_day_strict(cursor):
            raise ValueError(f"盘后采集截止日日历未知: {cursor}")
        if cursor == end and not trading:
            raise ValueError(f"盘后采集截止日不是交易日: {end}")
        cursor += timedelta(days=1)
    if end >= today:
        raise ValueError("盘后采集截止日必须早于批次日")
    return end


def _advance_ended_day_watermark(
    st: IntelStore, key: str, end: date, *, ok: bool, n_rows: int
) -> bool:
    """按「已结束交易日」推进水位（两融 / 千股千评共用）：复用唯一水位写方；
    历史回看与较早截止日不回退已有水位。"""
    if not ok or n_rows <= 0:
        return False
    before = st.get_watermark(key)
    if before is not None and end <= before:
        return False
    return _advance_watermark(st, key, end, ok=ok, n_rows=n_rows)


def _cn_today() -> date:
    """批次默认日界 —— 走**唯一生成者**（SPEC §8.1 `batch_key_source`；2026-09-30 R1）。

    历史：本函数原自造 ``now_cn().date()``，与各泳道自造形态构成「同语义、双实现」的第二家
    （独立核验 2026-09-30 指出）。现委托 ``source_registry.business_day``，与泳道同一出处；
    语义不变（日历日，与 ``now_cn`` 同源，不跟机器 TZ 的 ``date.today()``）。
    """
    from my_trader_pkg.intel.source_registry import business_day

    return business_day()
