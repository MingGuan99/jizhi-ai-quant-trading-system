"""历史回补统一入口 — 回溯分级 (L1/L2/L3) 按注册表声明执行 (SPEC §10.2).

- L1 全量可回溯: 用日期区间重抓重建 (cninfo / cctv 等);
- L2 部分可回溯: 用既有 since 参数尽力回补 (深度/覆盖受限, jin10 / irm);
- L3 不可回溯: 直接返回失败结果 (ok=False, message 说明不可回溯), 不抛异常;
- 写入走生产幂等键 store.insert_document; 不推进生产 watermark
  (run_kind='backfill' 语义, 防污染当日增量, §10.2);
- source_health 记账 run_kind='backfill' (getattr 守卫: store 尚无
  record_source_health 方法时优雅跳过);
- fetcher 接线: 显式 if source_id 分支调用真实 fetcher —— 禁止按注册表
  primary 字符串反射调用 (防字符串注入与契约漂移), 分支登记表
  _BACKFILL_FETCHERS 为文档性权威 (扩展点: 新源接回补时表与分支两处同步);
- 回补只落原始文档 (event_kind/direction 置空), 分类/打分/入池由回放批
  按当前代码重跑 (§10.3 回放=重跑口径).
"""

from __future__ import annotations

import logging
import time as _time
from collections import Counter
from datetime import date, datetime, time as dtime, timedelta
from typing import Any

from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel import raw_archive
from my_trader_pkg.intel.backfill_lhb import record_backfill_health, upsert_raw_seats
from my_trader_pkg.intel.fetch_coverage import FetchCoverageError
from my_trader_pkg.intel.run_batch import BatchResult
from my_trader_pkg.intel.source_registry import extra_json_for, source_of
from my_trader_pkg.intel.store import IntelStore
from my_trader_pkg.intel.time_axis import _raw_day as _raw_date
from my_trader_pkg.knowledge.ingestion.base import (
    SOURCE_ANNOUNCEMENT,
    SOURCE_NEWS,
    SOURCE_RESEARCH,
    raw_to_document,
)

logger = logging.getLogger("intel.backfill")

# 回补接线映射表: source_id → "模块路径:符号" (文档性权威, 不做反射调度).
# 实际调用走 _fetch_raw 的显式 if 分支 —— fetcher 签名各异 (date/datetime/
# code_list), 注册表 primary 字符串不可反射 (防注入与契约漂移).
# 扩展点: 新源接回补时两处同步 —— ① 本表登记一行; ② _fetch_raw 加显式分支.
# 值为空串 = 已声明回补能力但 fetcher 未落地 (未接线, 返回失败结果).
_BACKFILL_FETCHERS: dict[str, str] = {
    "cninfo": "my_trader_pkg.knowledge.ingestion.fetchers.cninfo:CninfoAnnouncementFetcher",
    "cctv": "my_trader_pkg.intel.fetchers_gov:fetch_cctv",
    # restricted_release: L1 (akshare 按单日全市场详情, 区间回补逐日累加);
    # 分支见 _fetch_raw. 扩展点示例 —— 新源接回补时在本表登记一行 +
    # _fetch_raw 加显式分支 (两处同步, 禁止反射调用 registry 字符串).
    "restricted_release": "my_trader_pkg.intel.fetchers_c3:fetch_restricted_release",
    # lhb: L1（龙虎榜/涨停池同源逐日重抓; 席位明细 stock_lhb_stock_detail_em
    # 本就按 (code, date) 取 → 历史回补与实时链同码路径）。注意该 fetcher 同产
    # zt_pool 与 lhb 两类 raw，分支内**按 extra.doc_type 过滤**（见 _fetch_raw）。
    "lhb": "my_trader_pkg.intel.fetchers_phase2:fetch_zt_lhb",
    # zt_pool: L1（与 lhb 同 fetcher、同一次调用产出；分支内按 extra.doc_type 过滤）。
    # 本机历史仅 20 个交易日 ⇒ P2 回放的涨停/连板/炸板由 1d 自算重建（报告已登记为该轮局限），
    # 回补后档位判定可换回权威 zt_pool 口径。
    "zt_pool": "my_trader_pkg.intel.fetchers_phase2:fetch_zt_lhb",
    # lhb_postmove: L1（东财 datacenter RPT_DAILYBILLBOARD_DETAILSNEW 按 TRADE_DATE 直取,
    # 任意历史交易日可重抓, 实测 2004 起 271,518 行）。与 lhb 分源: 只取后验 D1..D30,
    # 不取任何当日榜单字段; 落**专用表** lhb_postmove(见 _TABLE_ONLY_SOURCES)。
    "lhb_postmove": "my_trader_pkg.intel.fetchers_lhb_postmove:fetch_lhb_postmove",
    "jin10": "my_trader_pkg.intel.fetchers_jin10:fetch_flash",
    "irm": "my_trader_pkg.intel.fetchers_phase2:fetch_irm",
    # C4 扩充 (2026-08-26): L1 按日区间重抓 (forecast/block_trade/margin),
    # etf_share 为 L2 (沪按日可回溯, 深仅当日, 逐日尽力).
    "forecast": "my_trader_pkg.intel.fetchers_c4:fetch_forecast",
    "block_trade": "my_trader_pkg.intel.fetchers_c4:fetch_block_trade",
    "margin": "my_trader_pkg.intel.fetchers_c4:fetch_margin",
    # C5 持仓/预期面 (2026-09-14 裁决接入): 四源均 L1 —— cninfo_rating 按发布日期逐日、
    # margin_detail 按交易日逐日、fund_hold/gdhs 按报告期 (区间内逐报告期去重抓取)。
    "cninfo_rating": "my_trader_pkg.intel.fetchers_c5:fetch_cninfo_rating",
    "margin_detail": "my_trader_pkg.intel.fetchers_c5:fetch_margin_detail",
    "fund_hold": "my_trader_pkg.intel.fetchers_c5:fetch_fund_hold",
    "gdhs": "my_trader_pkg.intel.fetchers_c5:fetch_gdhs",
    "etf_share": "my_trader_pkg.intel.fetchers_c4:fetch_etf_share",
    # 断档回补接线 (2026-09-07): ths_flash L2 —— page 翻页可回溯 ~20 天
    # (fetchers_gov 实测注释为能力事实权威), 逐日调用累加 (见 _fetch_raw 分支).
    "ths_flash": "my_trader_pkg.intel.fetchers_gov:fetch_ths_flash",
    # cs_news L2 —— 中国证券报滚动窗口 (1000 条上限, 实测可达 ≈52 自然日,
    # 见 fetchers_cs.REACH_DAYS)。单次调用即取全窗 (非逐日), 见 _fetch_raw 分支。
    "cs_news": "my_trader_pkg.intel.fetchers_cs:fetch_cs_news",
    # stcn_news L1 —— 证券时报电子报按日期寻址 (实测 21/23 采样日可重抓, 下限
    # ≈2008-05, 见 fetchers_stcn.REACH_FLOOR)。逐交易日重抓, 见 _fetch_raw 分支。
    "stcn_news": "my_trader_pkg.intel.fetchers_stcn:fetch_stcn_news",
    # zqrb_news L1 —— 证券日报电子报按日期寻址 (覆盖画像 253 样本命中 229, 边界干净单调,
    # 零真洞, 下限 2020-01-02 = fetchers_zqrb.REACH_FLOOR)。逐交易日重抓, 见 _fetch_raw 分支。
    "zqrb_news": "my_trader_pkg.intel.fetchers_zqrb:fetch_zqrb_news",
    # em_724_l1 L1 —— 东财 7×24 历史快讯 (2026-11-20 接线): sortEnd 按业务日直跳
    # (epoch 微秒) + realSort 回翻, **逐自然日重抓** (7×24 周末也有资讯, 不得按
    # 交易日跳过); 见 _fetch_raw 分支。与实时链 em_724 分源 (后者 snapshot_full
    # 无跨日游标), 幂等键独立, 不得混用。
    "em_724_l1": "my_trader_pkg.intel.fetchers_em724:fetch_em_flash_day",
    # 2026-11-23 补齐声明 L1/L2 但未接线的文档源 (能真按历史日回补的):
    "research": "my_trader_pkg.intel.fetchers_c3:fetch_research",
    "jgdy": "my_trader_pkg.intel.fetchers_phase2:fetch_jgdy",
    "jgdy_detail": "my_trader_pkg.intel.fetchers_c3:fetch_jgdy_detail",
    "irm_full": "my_trader_pkg.intel.fetchers_c3:fetch_irm_full",
    "wscn": "my_trader_pkg.intel.fetchers_gov:fetch_wscn_flash",
    "cctv_roll": "my_trader_pkg.intel.fetchers_cctv_roll:fetch_cctv_roll",
    "gov_ncac": "my_trader_pkg.intel.gov_watch:fetch_site",
    "gov_central": "my_trader_pkg.intel.gov_watch:fetch_site",
    "gov_ndrc": "my_trader_pkg.intel.gov_watch:fetch_site",
    "gov_mof": "my_trader_pkg.intel.gov_watch:fetch_site",
}

#: 数据面无 documents 消费面的回补源 (2026-11-23): 只抓 raw + 归档 + 健康度,
#: 不进 documents、不分类/入池 (north_top10 标题含公司名, 进事件管线会伪造事件)。
_BACKFILL_DATA_PLANE_FETCHERS: dict[str, str] = {
    "north_top10": "my_trader_pkg.intel.fetchers_north:fetch_north_top10",
}

#: 回补重定向 (不执行文档回补, 但已有专用历史入口)。完整性检查据此承认受控终态。
_BACKFILL_REDIRECTS: dict[str, str] = {
    "xtquant_market": (
        "xtquant_market 回补未接线文档流: 市场数据底座 (K线/财务8表) "
        "落 QMT datadir 非文档库, 历史缺口走专用入口 "
        "scripts/backfill_intel_market_data.py"
    ),
    "em_724": (
        "em_724 历史回补由专用 L1 源 em_724_l1 承担 (按业务日 sortEnd 直跳): "
        "请改用 --backfill-source em_724_l1; 本源 snapshot_full 无跨日游标, "
        "直接重放会把当日实时窗口冒充历史日"
    ),
}

# source_id → knowledge SOURCE_* 归一化通道 (raw_to_document 的 source 参数,
# 决定生产幂等键的命名空间). 扩展点: 新增源时与 _BACKFILL_FETCHERS 同步登记.
# restricted_release 按 fetchers_c3 模块约定走 SOURCE_RESEARCH 通道
# (与 run_batch 对 C3 源的统一归一一致).
_BACKFILL_SOURCE_KIND: dict[str, str] = {
    "cninfo": SOURCE_ANNOUNCEMENT,
    "cctv": SOURCE_NEWS,
    "jin10": SOURCE_NEWS,
    "irm": SOURCE_RESEARCH,
    "restricted_release": SOURCE_RESEARCH,
    "forecast": SOURCE_RESEARCH,
    "block_trade": SOURCE_RESEARCH,
    "margin": SOURCE_RESEARCH,
    "etf_share": SOURCE_RESEARCH,
    # cninfo_rating / margin_detail / fund_hold / gdhs: 与实时链同通道 —— 实时链走
    # std_entries 的 SOURCE_RESEARCH (run_batch 采集批 raw_to_document 口径), 选错
    # 会造重复而非幂等去重 (同 lhb/zt_pool 注记的理由)。
    "cninfo_rating": SOURCE_RESEARCH,
    "margin_detail": SOURCE_RESEARCH,
    "fund_hold": SOURCE_RESEARCH,
    "gdhs": SOURCE_RESEARCH,
    "ths_flash": SOURCE_NEWS,
    # lhb: 实时链落库实测 source='research'（库内 469 行同值）—— doc_id 由
    # source 标签派生（形如 research-<hash>），通道选错会与实时链**造重复**而非
    # 幂等去重，故此处取值以库内实测为准，不得凭语义猜。
    "lhb": SOURCE_RESEARCH,
    # zt_pool: 同 lhb，实时链落库 source='research'（库内 1480 行同值）→ 幂等键同源。
    "zt_pool": SOURCE_RESEARCH,
    # cs_news: 与实时链同通道 (run_batch 的 _process_news 走 SOURCE_NEWS) —— 选错
    # 会造重复而非幂等去重 (同 lhb/zt_pool 注记的理由, 此处以实时链实测口径为准)。
    "cs_news": SOURCE_NEWS,
    # stcn_news: 同上, 实时链走 SOURCE_NEWS。
    "stcn_news": SOURCE_NEWS,
    # zqrb_news: 同上, 实时链走 SOURCE_NEWS。
    "zqrb_news": SOURCE_NEWS,
    # em_724_l1: 与实时快讯链同通道 (em_724 / gov_flash 家族均走 SOURCE_NEWS) ——
    # 选错命名空间会造重复而非幂等去重 (同 lhb/zt_pool 注记的理由)。
    "em_724_l1": SOURCE_NEWS,
    # 2026-11-23 新接线源: 均以实时链落库实测的通道为准 (同 lhb/zt_pool 理由)。
    "research": SOURCE_RESEARCH,
    "irm_full": SOURCE_RESEARCH,
    "jgdy": SOURCE_RESEARCH,
    "jgdy_detail": SOURCE_RESEARCH,
    "wscn": SOURCE_NEWS,
    "cctv_roll": SOURCE_NEWS,
    "gov_ncac": SOURCE_NEWS,
    "gov_central": SOURCE_NEWS,
    "gov_ndrc": SOURCE_NEWS,
    "gov_mof": SOURCE_NEWS,
}


#: 表型数据面源 (2026-11-20): 回补结果落**专用表**而非 documents —— 与实时链
#: run_batch 的数据面档同口径 (lhb_postmove: 后验窗口逐日到期, 必须 UPSERT 刷新;
#: documents 的 INSERT OR IGNORE 会冻结首写, 见 store_schema 同表注释)。
_TABLE_ONLY_SOURCES: frozenset[str] = frozenset({"lhb_postmove"})


def _table_only_rows(source_id: str, raws: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """表型源 raw → 专用表行 (行构造唯一权威在 fetcher 模块, 此处只做分派)."""
    if source_id == "lhb_postmove":
        from my_trader_pkg.intel import fetchers_lhb_postmove as flp

        return flp.to_panel_rows(raws)
    raise _BackfillNotWired(f"{source_id} 未登记表型落库适配, 拒绝写入")


class _BackfillNotWired(Exception):
    """源已登记回补能力但 fetcher 分支未接线 (fail-visible 载体)."""


def _now_cn_date() -> date:
    """记账日界: 与 decision / run_batch 一致走 now_cn, 不跟机器 TZ."""
    from my_trader_pkg.common.tz_utils import now_cn

    return business_day(now=now_cn())


def _fetch_raw(
    source_id: str,
    cfg: IntelConfig,
    since: date,
    until: date | None,
    notes: list[str] | None = None,
) -> list[dict[str, Any]]:
    """显式 if 分支调用真实 fetcher (与 _BACKFILL_FETCHERS 表两处同步).

    L1 语义: 日期区间重抓 (until 缺失默认今日); L2 语义: 既有 since 参数
    尽力回补. 未接线源抛 _BackfillNotWired.

    ``notes`` 非空时, 分支可把「抓取不完整」的 fail-visible 事实
    (如 ths_flash 逐日未触底) 追加进去 —— 数据仍返回照常落库 (幂等键),
    由 run_backfill 据 notes 把结果降为 ok=False, 防绿心跳掩盖断档缺口.
    """
    end = until or _now_cn_date()
    if source_id == "cninfo":
        # 列表接口按时间倒序: until 须传进 seDate 终点 —— 终点固定今天时
        # 6000 条页上限只覆盖最近 ~2 天, 深窗口 (如 7 月预告季) 静默截断
        # (2026-08-27 修复); 客户端 publish_date <= end 过滤保留作防御.
        from my_trader_pkg.knowledge.ingestion.fetchers.cninfo import (
            AnnouncementWindowCoverage,
            CninfoAnnouncementFetcher,
        )

        fetcher = CninfoAnnouncementFetcher()
        raws = fetcher(since, end)
        coverage = getattr(fetcher, "last_coverage", None)
        filtered = [r for r in raws if (d := _raw_date(r)) is not None and since <= d <= end]
        try:
            if not isinstance(coverage, AnnouncementWindowCoverage):
                raise ValueError("公告缺少本次窗口覆盖收据")
            coverage.require_complete(since)
            if coverage.until != end:
                raise ValueError("公告覆盖收据与回补终点不一致")
            if coverage.converted != len(raws) or coverage.skipped or len(filtered) != len(raws):
                raise ValueError("公告窗口存在转换遗漏或窗口外记录")
        except ValueError as exc:
            receipt = (
                coverage.as_receipt() if isinstance(coverage, AnnouncementWindowCoverage) else {}
            )
            raise FetchCoverageError(
                source_id, filtered, {**receipt, "request_ok": True, "error": str(exc)}
            ) from exc
        return filtered
    if source_id == "cctv":
        from my_trader_pkg.intel.fetchers_gov import fetch_cctv

        cctv_rows = fetch_cctv(since, end)
        if notes is not None:
            notes.extend(cctv_rows.errors)
        return cctv_rows
    if source_id == "restricted_release":
        # 解禁日历 (L1): akshare 接口按单日全市场详情, 区间回补逐日累加.
        # R2-B2: 逐日 try/except —— 单日失败记 notes (走既有「未完整闭合→红」
        # 机制), 兄弟日照常抓取落库; 原一抛到底整窗报废.
        from my_trader_pkg.intel import fetchers_c3

        out: list[dict[str, Any]] = []
        d = since
        while d <= end:
            try:
                out.extend(fetchers_c3.fetch_restricted_release(d))
            except Exception as e:
                if notes is not None:
                    notes.append(f"{d.isoformat()} 抓取失败: {e!r}"[:120])
            d += timedelta(days=1)
        return out
    if source_id == "lhb":
        # 龙虎榜 (L1): 逐业务日重抓 —— stock_lhb_detail_em / stock_zt_pool_em 均
        # 接受历史日期，席位明细接口本就按 (code, date) 取，故历史回补与实时链
        # 走同一段代码（fetchers_phase2.fetch_zt_lhb(day=...)）。
        # **必须按 extra.doc_type 过滤**: 该 fetcher 同产 zt_pool 与 lhb 两类 raw，
        # 不过滤会把涨停池文档按 lhb 契约落库（raw_to_document 取源注册表 doc_type）。
        # 逐日 try/except 同 restricted_release: 单日失败进 notes（走「未完整闭合→红」
        # 机制），兄弟日照常抓取落库。
        # 成本已知项: 该 fetcher 内建「龙虎榜回看 d-1 与 d」→ 相邻日各被抓两次，
        # 落库按 doc_id 幂等去重（消息里体现为 duplicates —— 该计数 2026-10-06 起
        # **同时含保守内容同一性命中**, 见 run_backfill docstring），**回补耗时约 ×2**。
        from my_trader_pkg.intel import fetchers_phase2 as fp

        acc: list[dict[str, Any]] = []
        d = since
        while d <= end:
            try:
                raws = fp.fetch_zt_lhb(since=d, day=d, source_id="lhb")
            except Exception as e:  # 单日失败不整窗报废
                if notes is not None:
                    notes.append(f"{d.isoformat()} 抓取失败: {e!r}"[:120])
                d += timedelta(days=1)
                continue
            acc.extend(
                r for r in raws if str((r.get("extra") or {}).get("doc_type") or "") == "lhb"
            )
            d += timedelta(days=1)
        return acc
    if source_id == "lhb_postmove":
        # 龙虎榜后验涨幅 (L1): 东财 datacenter 按 TRADE_DATE 直取, 任意历史交易日可重抓
        # (实测 2004 起 271,518 行)。逐交易日调用 + 单日 try/except (与 lhb 分支同款隔离):
        # 单日失败进 notes (走既有「未完整闭合→红」机制), 兄弟日照常抓取落库。
        # **as_of 恒传当日**: 历史日的后验窗口早已到期, 用历史日当基准会把「已到期缺失」
        # 误标成「未到期」(见 fetchers_lhb_postmove 模块 docstring)。
        from my_trader_pkg.intel import fetchers_lhb_postmove as flp

        pm_acc: list[dict[str, Any]] = []
        pm_as_of = _now_cn_date()
        d = since
        while d <= end:
            try:
                pm_acc.extend(flp.fetch_lhb_postmove(d, day=d, as_of=pm_as_of))
            except Exception as e:  # 单日失败不整窗报废
                if notes is not None:
                    notes.append(f"{d.isoformat()} 抓取失败: {e!r}"[:120])
            d += timedelta(days=1)
        return pm_acc
    if source_id == "zt_pool":
        # 涨停池 (**L2** —— 2026-09-13 由 L1 改判): 与 lhb 同 fetcher，按 source_id 隔离，
        # 但 ``stock_zt_pool_em`` 的**实测可达深度只有 ~3 周**（见
        # ``fetchers_phase2.ZT_POOL_REACH_DAYS`` 的探针读数：08-24 起可取、08-21 及更早一律空）。
        # 故本分支**两道闸**，都不允许「静默 0 条冒充成功」：
        #   ① 窗口起点早于可达深度 → 直接拒绝（旧声明 L1 会让人以为能回补 3 年）；
        #   ② 窗口内含交易日却抓到 0 条 → 记 notes（走「未完整闭合→红」，防绿心跳掩盖断档）。
        # 只取 ``extra.doc_type == 'zt_pool'``（兄弟源 lhb 由上面的分支负责），逐日 try/except 同 lhb。
        # 指定 zt_pool 后不抓龙虎榜与席位，另一子源失败不会拖累本源回补。
        from my_trader_pkg.intel import fetchers_phase2 as fp
        from my_trader_pkg.market.trading_session import is_trading_day

        reach_start = _now_cn_date() - timedelta(days=int(fp.ZT_POOL_REACH_DAYS))
        if since < reach_start:
            raise RuntimeError(
                f"zt_pool 回补窗口起点 {since} 早于该源实测可达深度（{fp.ZT_POOL_REACH_DAYS} 自然日，"
                f"最早 {reach_start}；2026-09-13 探针：08-24 可取、08-21 及更早为空）—— 拒绝回补。"
                "不要再把它当 L1：更早历史该源没有，需另觅源或接受 1d 重建口径"
            )
        acc = []
        d = since
        empty_days: list[str] = []
        while d <= end:
            try:
                raws = fp.fetch_zt_lhb(since=d, day=d, source_id="zt_pool")
            except Exception as e:  # 单日失败不整窗报废
                if notes is not None:
                    notes.append(f"{d.isoformat()} 抓取失败: {e!r}"[:120])
                d += timedelta(days=1)
                continue
            got = [
                r for r in raws if str((r.get("extra") or {}).get("doc_type") or "") == "zt_pool"
            ]
            if not got and is_trading_day(datetime.combine(d, dtime(12, 0))):
                empty_days.append(d.isoformat())
            acc.extend(got)
            d += timedelta(days=1)
        if empty_days and notes is not None:
            notes.append(
                f"zt_pool 抓取为空的交易日 {len(empty_days)} 天（如 {', '.join(empty_days[:3])}）"
                "—— 该源深度有限或接口异常，非「当日无涨停」"[:160]
            )
        return acc
    if source_id == "jin10":
        # fetch_flash 接受 naive/aware datetime ([since, until] 闭区间过滤), 内部统一
        # 中国时区 aware (2026-09-13 校正旧注: 原写「内部统一 naive」与实现相反)。
        # 超出翻页可达深度的窗口**直接拒收** —— `max_time` 游标实测可达 ≈3 天
        # (`fetchers_jin10.REACH_DAYS`), 更早的窗口只会白抓一轮并以「成功(空)」收尾
        # (与 run_preauction 的同名门同口径; 失败结果由 run_backfill 的 except 收口)。
        from my_trader_pkg.intel.fetchers_jin10 import REACH_DAYS, fetch_flash

        if since < _now_cn_date() - timedelta(days=REACH_DAYS):
            raise RuntimeError(
                f"jin10 回补窗口起点 {since} 超出翻页可达深度 (距今 >{REACH_DAYS} 天, 实测 ≈3 天), "
                "拒绝回补 (避免白抓与「成功(空)」假绿); 需要更早快讯请另觅源"
            )
        since_dt = datetime.combine(since, dtime.min)
        until_dt = datetime.combine(end, dtime(23, 59, 59))
        return fetch_flash(since_dt, until_dt)
    if source_id == "irm":
        # 无日期区间接口, 逐股查; 个股清单走链图核心节点 (与增量批同源,
        # G1 后 SQLite 权威链图).
        from my_trader_pkg.intel import fetchers_phase2 as fp
        from my_trader_pkg.intel.chain_map import ChainMap

        cm_st = IntelStore(cfg.db_path)
        try:
            codes = ChainMap.from_store(cm_st).core_codes(("核心",))
        finally:
            cm_st.close()
        return fp.fetch_irm(since, code_list=codes)
    # C4 扩充 (2026-08-26): L1 逐日累加 / L2 逐日尽力 (fetchers_c4 单日函数,
    # 显式 if/elif 分支与 _BACKFILL_FETCHERS 表两处同步).
    if source_id in ("forecast", "block_trade", "margin", "etf_share"):
        from my_trader_pkg.intel import fetchers_c4 as fc4

        acc = []  # 类型由上方同作用域的首个 acc 声明给定 (再标注即 [no-redef])
        d = since
        while d <= end:
            # R2-B2: 逐日 try/except 同 restricted_release (单日失败进 notes,
            # 兄弟日照常; 原一抛到底整窗报废)
            try:
                if source_id == "forecast":
                    acc.extend(fc4.fetch_forecast(d, day=d))
                elif source_id == "block_trade":
                    acc.extend(fc4.fetch_block_trade(d, day=d))
                elif source_id == "margin":
                    acc.extend(fc4.fetch_margin(d, day=d))
                else:
                    acc.extend(fc4.fetch_etf_share(d))
            except Exception as e:
                if notes is not None:
                    notes.append(f"{d.isoformat()} 抓取失败: {e!r}"[:120])
            d += timedelta(days=1)
        return acc
    if source_id == "cninfo_rating":
        # C5 (L1): 巨潮评级按发布日期逐日重抓 (fetcher 内部按自然日循环 + 单日容错)。
        from my_trader_pkg.intel.fetchers_c5 import fetch_cninfo_rating

        return fetch_cninfo_rating(since, day=end)
    if source_id == "margin_detail":
        # C5 (L1): 两融明细按交易日逐日重抓 (fetcher 内部按交易日循环 + 单腿容错)。
        from my_trader_pkg.intel.fetchers_c5 import fetch_margin_detail

        return fetch_margin_detail(since, day=end)
    if source_id in ("fund_hold", "gdhs"):
        # C5 (L1): 报告期类 —— 区间内**逐报告期去重**抓取 (同日历区间内含多个报告期时
        # 每个只抓一次); 可得日口径防前视, 与实时链同源。2026-09-15 二轮审计 B2:
        # Q4 年报与次年 Q1 的保守可得日同为 04-30, 逐日只取 latest 会结构性漏 Q4 ——
        # 每日除 latest 外**当日新可得**的报告期 (period_deadline == d) 一并补抓。
        from my_trader_pkg.intel.fetchers_c5 import (
            _available_periods,
            fetch_fund_hold,
            fetch_gdhs,
            latest_available_period,
            period_deadline,
        )

        fetch_one = fetch_fund_hold if source_id == "fund_hold" else fetch_gdhs
        out = []
        seen: set[date] = set()
        d = since
        while d <= end:
            latest = latest_available_period(d)
            for period in _available_periods(d):
                if period in seen:
                    continue
                if period == latest or period_deadline(period) == d:
                    # IH-03 (2026-09-16 S4 清算): 单期网络异常只降级该期不中断
                    # 整窗 (与同文件 lhb/zt_pool「单日失败进 notes」纪律一致);
                    # 失败期不登记 seen → 下一轮仍在窗内重抓 (自愈)。
                    try:
                        rows = fetch_one(day=d, period=period)
                    except Exception as e:
                        # IH-03 (2026-09-16 S4 清算, 独立复核 must-fix 收口):
                        # 单期异常只降级该期不中断整窗; **必须进 notes** ——
                        # run_backfill 以 notes 是否为空判 result.ok, 不进 notes
                        # = 「部分落库 + ok=True 绿」假绿 (违背 R2-B2 逐日分支
                        # 纪律与「抓取不完整必须红」契约); 失败期不登记 seen →
                        # 下轮仍在窗内重抓 (自愈)。
                        if notes is not None:
                            notes.append(f"{source_id} {period} 抓取失败: {e!r}"[:120])
                        continue
                    seen.add(period)
                    out.extend(rows)
            d += timedelta(days=1)
        return out
    if source_id == "ths_flash":
        # 同花顺 7x24 直连 (L2, 2026-09-07 接线): page 翻页跨天可回溯 **≈30 天**
        # (2026-11-20 实测修正: page150 仍有效、page151+ 空 ⇒ ≈30 天 / ≈15,000 条,
        # 数值权威 = fetchers_gov.THS_FLASH_REACH_DAYS; 旧注 20 天偏低),
        # 但 fetch_ths_flash 锚定 until 当日 (条目早于当日 0 点即 return) ——
        # 跨日回补须逐日调用累加 (同 restricted_release/c4 模式). 翻页从调用
        # 日最新一页开始, max_pages 须覆盖「调用日 → 目标日 0 点」全程条目:
        # 按 ~25 页/天保守放大 (实测 ≈5 页/天), 封顶 400 (接口 page=800 空).
        # 当日条目由实时链覆盖, 回补多抓幂等去重.
        # fail-visible (2026-09-07 午间审计 R1/R2): 翻页耗尽/空页/请求失败
        # 都意味着「该日可能还有数据没翻到」—— 未触底日必须点名上报,
        # 0 条不得当「无数据」吞掉 (深断档缺口曾被绿心跳误判已闭合).
        from my_trader_pkg.intel.fetchers_gov import fetch_ths_flash

        ths_acc: list[dict[str, Any]] = []
        incomplete: list[str] = []
        d = since
        while d <= end:
            depth = min(400, (_now_cn_date() - d).days * 25 + 30)
            day_status: dict[str, Any] = {}
            # R2-B2 (独立审计 P1): 逐日隔离 —— 首页失败 fetch_ths_flash 现会上抛
            # (打通 gov_flash 备源的同一变更), 单日 raise 不得丢弃兄弟日已抓数据
            try:
                ths_acc.extend(fetch_ths_flash(d, max_pages=depth, status=day_status))
            except Exception as e:
                if notes is not None:
                    notes.append(f"{d.isoformat()} 抓取失败: {e!r}"[:120])
                d += timedelta(days=1)
                continue
            if not day_status.get("boundary_hit"):
                reason = "请求失败" if day_status.get("request_failed") else "翻页耗尽"
                incomplete.append(f"{d.isoformat()}({reason},{day_status.get('pages', 0)}页)")
            d += timedelta(days=1)
        if notes is not None and incomplete:
            head = ", ".join(incomplete[:5])
            more = "…" if len(incomplete) > 5 else ""
            notes.append(f"ths_flash {len(incomplete)} 日未触底: {head}{more}")
        return ths_acc
    if source_id == "cs_news":
        # 中国证券报 (**L2**, 2026-09-14 接线): 滚动窗口 1000 条上限, 实测可达深度
        # ≈52 自然日 (见 fetchers_cs.REACH_DAYS)。**单次调用即取全窗** (fetcher 无
        # since 形参, 返回 ≤until 的全部条目), 故不逐日累加 —— 与 ths_flash 的
        # 「逐日翻页」形态不同, 不要照抄其循环。
        # 两道闸 (同 zt_pool 纪律, 不允许静默 0 条冒充成功):
        #   ① 窗口起点早于可达深度 → 直接拒绝 (L2 声明会让人以为能回补数年);
        #   ② 窗口内含交易日却 0 条 → 记 notes (走「未完整闭合→红」)。
        from my_trader_pkg.intel.fetchers_cs import REACH_DAYS, fetch_cs_news
        from my_trader_pkg.market.trading_session import is_trading_day

        reach_start = _now_cn_date() - timedelta(days=REACH_DAYS)
        if since < reach_start:
            raise RuntimeError(
                f"cs_news 回补窗口起点 {since} 早于该源实测可达深度 ({REACH_DAYS} 自然日, "
                f"最早 {reach_start}; 2026-09-14 探针: 日期覆盖 2026-07-24→09-13) —— 拒绝回补。"
                "不要把它当 L1: 更早历史该源没有, 需另觅源"
            )
        # 窗口裁剪: 滚动窗含 since 之外的更早条目 (窗外者丢弃, 不落库)
        cs_out: list[dict[str, Any]] = []
        for r in fetch_cs_news(end):
            d = _raw_date(r)
            if d is not None and since <= d <= end:
                cs_out.append(r)
        if not cs_out and notes is not None:
            trading_days = sum(
                1
                for i in range((end - since).days + 1)
                if is_trading_day(datetime.combine(since + timedelta(days=i), dtime(12, 0)))
            )
            if trading_days:
                notes.append(
                    f"cs_news 窗口内 {trading_days} 个交易日却抓到 0 条 —— 疑似接口异常或窗"
                    "深度不足, 非「当日无新闻」"[:160]
                )
        return cs_out
    if source_id == "stcn_news":
        # 证券时报电子报 (**L1**, 2026-09-14 接线): 版面页按日期寻址
        # (``col/YYYYMM/DD/node_A001.html``), 故**逐交易日重抓** (同 lhb/zt_pool 形态,
        # 非 cs_news 的「单次取全窗」—— 两者数据面不同, 不要互相照抄)。
        #   ① 窗口起点早于档位下限 → 直接拒绝 (L1 声明容易让人以为能回补到创刊);
        #   ② 逐个交易日 try/except, 单日失败进 notes (走「未完整闭合→红」), 兄弟日照常。
        # 非交易日**不发请求**: 周末/节假日无刊, 发了必然 0 条 → 会灌满 notes 把回补染红。
        from my_trader_pkg.intel.fetchers_stcn import REACH_FLOOR, fetch_stcn_news
        from my_trader_pkg.market.trading_session import is_trading_day

        if since < REACH_FLOOR:
            raise RuntimeError(
                f"stcn_news 回补窗口起点 {since} 早于该源档位下限 {REACH_FLOOR} "
                "(2026-09-14 探针: 2008-06 起可重抓, 2008-05 起返回空壳) —— 拒绝回补"
            )
        stcn_acc: list[dict[str, Any]] = []
        d = since
        while d <= end:
            if not is_trading_day(datetime.combine(d, dtime(12, 0))):
                d += timedelta(days=1)
                continue
            try:
                stcn_acc.extend(fetch_stcn_news(d))
            except Exception as e:  # 单日失败不整窗报废
                if notes is not None:
                    notes.append(f"{d.isoformat()} 抓取失败: {e!r}"[:120])
            d += timedelta(days=1)
        return stcn_acc
    if source_id == "zqrb_news":
        # 证券日报电子报 (**L1**, 2026-09-14 接线): 同 stcn_news 形态 —— 版面页按日期寻址,
        # **逐交易日重抓**; 非交易日不发请求 (周末/节假日无刊, 发了必然 0 条会灌满 notes)。
        # 与 stcn_news 的差别只在档位下限 (2020-01-02 vs 2008-06-01)。
        from my_trader_pkg.intel.fetchers_zqrb import REACH_FLOOR, fetch_zqrb_news
        from my_trader_pkg.market.trading_session import is_trading_day

        if since < REACH_FLOOR:
            raise RuntimeError(
                f"zqrb_news 回补窗口起点 {since} 早于该源档位下限 {REACH_FLOOR} "
                "(2026-09-14 覆盖画像: 253 样本命中 229, 2019-09~12 12/12 未命中、2020-01 起"
                "全命中) —— 拒绝回补"
            )
        zqrb_acc: list[dict[str, Any]] = []
        d = since
        while d <= end:
            if not is_trading_day(datetime.combine(d, dtime(12, 0))):
                d += timedelta(days=1)
                continue
            try:
                zqrb_acc.extend(fetch_zqrb_news(d))
            except Exception as e:  # 单日失败不整窗报废
                if notes is not None:
                    notes.append(f"{d.isoformat()} 抓取失败: {e!r}"[:120])
            d += timedelta(days=1)
        return zqrb_acc
    if source_id == "em_724_l1":
        # 东财 7×24 历史快讯 (**L1**, 2026-11-20 接线): 按业务日直跳 + realSort 回翻,
        # **逐自然日重抓** (7×24 周末也有资讯, 不按交易日跳过; 同 stcn/zqrb 的逐日形态,
        # 但它们的「非交易日不发请求」前提对本源不成立, 不要照抄那段 skip)。
        #   ① 窗口起点早于实测档位下限 → 直接拒绝 (声明 L1 却让人以为能回补到创刊,
        #      或对 2017 前的稀疏/空档白抓一轮, 都是误导);
        #   ② 逐日 try/except —— 单日失败/超时进 notes (走「未完整闭合→红」),
        #      兄弟日照常抓取落库 (同 restricted_release/c4 纪律);
        #   ③ 单日 0 条也进 notes: 7×24 快讯流日均 200+ 条, 0 条只可能是上游/游标异常
        #      或已知稀疏覆盖缺口 (2018), 两者都不得静默当「当日无快讯」报绿。
        from my_trader_pkg.intel.fetchers_em724 import (
            EM724_REACH_FLOOR,
            fetch_em_flash_day,
        )

        if since < EM724_REACH_FLOOR:
            raise RuntimeError(
                f"em_724_l1 回补窗口起点 {since} 早于该源实测档位下限 {EM724_REACH_FLOOR} "
                "(2026-11-20 探针: 2018 起可寻址但稀疏——2018-01-10=3/2018-03-09=0/"
                "2018-11-09=3 条; 2019 起 200+/日; 2017 稀疏、2013 空) —— 拒绝回补"
            )
        em_acc: list[dict[str, Any]] = []
        em_empty: list[str] = []
        d = since
        while d <= end:
            try:
                rows = fetch_em_flash_day(d)
            except Exception as e:  # 单日失败/超时不整窗报废
                if notes is not None:
                    notes.append(f"{d.isoformat()} 抓取失败: {e!r}"[:120])
                d += timedelta(days=1)
                continue
            if not rows:
                em_empty.append(d.isoformat())
            em_acc.extend(rows)
            d += timedelta(days=1)
        if notes is not None and em_empty:
            head = ", ".join(em_empty[:5])
            more = "…" if len(em_empty) > 5 else ""
            notes.append(
                f"em_724_l1 {len(em_empty)} 日抓取 0 条 (如 {head}{more}) —— "
                "7×24 快讯流 0 条属覆盖缺口或接口异常, 非「当日无快讯」"[:160]
            )
        return em_acc
    if source_id == "research":
        from my_trader_pkg.intel.fetchers_c3 import fetch_research_raws

        return fetch_research_raws(since, end)
    if source_id == "jgdy":
        from my_trader_pkg.intel import fetchers_phase2 as fp

        return fp.fetch_jgdy(since, day=end, until=end)
    if source_id == "jgdy_detail":
        from my_trader_pkg.intel import fetchers_c3 as fc3

        return fc3.fetch_jgdy_detail(since, day=end, until=end)
    if source_id == "irm_full":
        # 全市场逐股约 3.7h, 文档可得日只能取一个业务日 ⇒ 只接受单日回补。
        if since != end:
            raise RuntimeError(
                "irm_full 回补只支持单日窗口 (since == until): 逐股全量耗时约 3.7h, "
                "多日窗口会把不同可得日压成同一天, 需逐日调用"
            )
        from my_trader_pkg.intel.fetchers_c3 import fetch_irm_full
        from my_trader_pkg.intel.run_batch import _all_market_codes

        return fetch_irm_full(_all_market_codes(), day=end, until=end)
    if source_id == "wscn":
        from my_trader_pkg.intel.fetchers_gov import fetch_wscn_backfill

        return fetch_wscn_backfill(since, end, notes)
    if source_id == "cctv_roll":
        from my_trader_pkg.intel.fetchers_cctv_roll import fetch_cctv_backfill

        return fetch_cctv_backfill(since, end, notes)
    if source_id in ("gov_ncac", "gov_central", "gov_ndrc", "gov_mof"):
        from my_trader_pkg.intel.gov_watch import fetch_site_window

        return fetch_site_window(source_id, since, end, notes)
    if source_id == "north_top10":
        from my_trader_pkg.intel.fetchers_north import fetch_north_top10

        return fetch_north_top10(since, day=end)
    raise _BackfillNotWired(
        f"{source_id} 回补未接线 (fetcher 未落地或未登记 _BACKFILL_FETCHERS), 拒绝执行"
    )


def _to_rec(doc: Any, source_id: str) -> dict[str, Any]:
    """Document → insert_document 记录 (与 run_batch 同构).

    event_kind/direction 置 None = 未分类 —— 回补只落原始文档,
    分类/打分/入池由回放批按当前代码重跑 (§10.3);
    五列按注册表 spec 落值 (P1-4 审计收口: 禁 legacy source 标签兜底错标).
    """
    spec = source_of(source_id)
    extra = getattr(doc, "extra", None) or {}
    return {
        "doc_id": doc.doc_id,
        "source": doc.source,
        "url": doc.url,
        "title": doc.title,
        "content": doc.content,
        "publish_date": doc.publish_date.isoformat(),
        "published_at": str(extra.get("published_at") or doc.publish_date.isoformat()),
        "symbols": list(doc.symbols),
        "event_kind": None,
        "direction": None,
        "source_id": source_id,
        "doc_type": spec.doc_type,
        "authority": spec.authority,
        "author": getattr(doc, "author", "") or "",
        "extra_json": extra_json_for(spec, extra),
    }


def run_backfill(
    cfg: IntelConfig,
    source_id: str,
    since: date,
    until: date | None = None,
    store: IntelStore | None = None,
) -> BatchResult:
    """L1/L2 源历史回补统一入口; L3 源返回失败结果 (不抛异常).

    - 注册表未登记 / 回补级别未知 / 已退役 / 未接线 → ok=False 失败结果;
    - 写入走生产幂等键 (insert_document), 未新增的行计 ``duplicates``/``stats['duplicates']``
      —— **该计数已扩容, 读时不得只按「doc_id 重复」理解** (2026-10-06 #4 阶段 3 上收):
      · **旧语义** (上收前): 只含「``doc_id`` 幂等命中」这一种事实;
      · **新语义** (上收后, 现行): 同时含「**保守内容同一性命中**」—— 咽喉唯一的四元组
        判据 ``(source_id,url,title,content)`` 四项逐字节全同 ⇒ 判定同一篇文档、复用
        已在库 ``doc_id``、本链**零写入** (与 doc_id 命中同返 False, 布尔面不可分辨);
      · **另有第三种** (上收前既有、本次未变, 一并写明防误读): PIT 未来时戳拒收
        (``published_at`` 晚于写入时刻, R3-B2 F-B2-02) 同样返回 False, 也计入本计数。
      需要分辨三种事实的调用方, 取咽喉计数器 ``identity_merged_docs`` /
      ``pit_rejected_docs`` 的前后差值, **勿在回补侧自行重算判据或比时戳**。
      本计数的**行为**未改 (仅补注释), 消息文本 ``幂等重复 N 条`` 亦逐字保留;
    - **逐行隔离** (2026-10-15, T5): 落库循环对每行 raw 独立 ``try`` —— 单条坏行
      (缺 url / 缺 publish_date / 非法或 NaN 时戳 / 空 dict / None / symbols 类型非法)
      只丢该行, **兄弟行照常处理**; 坏行按异常类型计数 ``stats['row_errors']`` +
      ``stats['row_errors_by_type']`` (如 ``{"KeyError": 1}``)。旧版把该循环裸放,
      一条坏行抛出即被批级 ``except`` 收口 ⇒ 其后好行全丢且 ``stats={}`` (连已写入
      计数也丢);
    - **守恒账**: ``stats['conservation_ok']`` =
      ``inserted + duplicates + row_errors == fetched`` (``stats['accounted']`` 为左式
      和)。``stats['pit_rejected']`` 是 ``duplicates`` 的**子集** (PIT 拒收与幂等命中
      布尔面不可分辨), **已含在 duplicates 内, 不得再加一次**; 故本账**不含**独立的
      pit_rejected 项。账不闭合视为异常并降为 ok=False (fail-visible);
    - **fail-visible**: 只要 ``row_errors > 0`` (含「零好行、全是坏行」) 即沿用既有
      ``notes → ok=False`` 约定把结果染红, **不得**把有坏行的回补报成完全成功;
    - source_health 记账 run_kind='backfill' (getattr 守卫, store 无
      record_source_health 则跳过); 不推进生产 watermark;
    - store=None 时自建 IntelStore(cfg.db_path) 并在结束后关闭 (调用方
      传入的 store 不关闭).
    """
    t0 = _time.perf_counter()
    result = BatchResult(batch=source_id)
    fetched: int | None = None
    st: IntelStore | None = None
    opened = False
    health_day: date = until or _now_cn_date()  # 健康记在回补业务日 (窗口终止日), 不记运行日
    try:
        try:
            spec = source_of(source_id)
        except Exception as e:  # 注册表未登记 → 失败结果 (fail-visible, 不抛)
            result.ok = False
            result.message = f"源未登记于注册表: {source_id!r} ({e})"
            return result
        tier = (spec.backfill or "").upper()
        if tier == "L3":
            result.ok = False
            result.message = f"{source_id} 为 L3 源, 历史不可回溯, 拒绝回补"
            return result
        if tier not in ("L1", "L2"):
            result.ok = False
            result.message = f"{source_id} 回补级别未知 ({tier!r}), 拒绝回补"
            return result
        if spec.retired_at:
            result.ok = False
            result.message = f"{source_id} 已退役 ({spec.retired_at}), 拒绝回补"
            return result
        # 窗口参数校验 (2026-09-07 午间审计 R16): 倒挂/未来窗口旧版静默返回
        # ok=True「抓取 0 条」误导值守, 须显式拒绝.
        today = _now_cn_date()
        end = health_day = until or today
        if since > end:
            result.ok = False
            result.message = f"回补窗口倒挂: since ({since}) 晚于 until ({end}), 拒绝回补"
            return result
        if since > today or until is not None and until > today:
            result.ok = False
            result.message = (
                f"回补窗口含未来日 (since={since}, until={until}, 今日={today}), 拒绝回补 "
                "—— 当日/未来数据由实时链覆盖"
            )
            return result
        if source_id in _BACKFILL_REDIRECTS:
            # 已有专用历史入口的源: 文档流侧显式导向, 防泛化「fetcher 未落地」
            # 误导值守 (2026-09-07 断档回补首现: 哨兵/心跳只见「未接线」不知去向)。
            result.ok = False
            result.message = _BACKFILL_REDIRECTS[source_id]
            return result
        st = store or IntelStore(cfg.db_path)
        opened = store is None
        notes: list[str] = []
        coverage_failure: dict[str, Any] | None = None
        try:
            raws = _fetch_raw(source_id, cfg, since, until, notes=notes)
        except FetchCoverageError as exc:
            # 失败收据不能冒充完整窗口；已取得事实仍按幂等键独立保存。
            raws = exc.partial_rows
            notes.append(f"coverage_incomplete: {exc.coverage.get('error', str(exc))}")
            coverage_failure = exc.coverage
        fetched = len(raws)
        archive_receipt = raw_archive.archive_raws_receipt(
            cfg, source_id, today, raws, maintenance_origin="backfill"
        )
        if archive_receipt.get("status") not in {"PROVEN", "NOT_APPLICABLE"}:
            notes.append(
                f"evidence_missing: {archive_receipt.get('error', 'raw archive incomplete')}"
            )
        if source_id in _BACKFILL_DATA_PLANE_FETCHERS:
            # 数据面回补: 只抓 raw + 归档 + 健康度, 不写 documents (同实时链口径)。
            if fetched == 0 and not notes:
                from my_trader_pkg.market.trading_session import is_trading_day

                trading_days = sum(
                    1
                    for i in range((end - since).days + 1)
                    if is_trading_day(datetime.combine(since + timedelta(days=i), dtime(12, 0)))
                )
                if trading_days:
                    notes.append(
                        f"{source_id} 窗口内 {trading_days} 个交易日却抓到 0 条 —— "
                        "疑似接口异常, 非「当日无数据」"[:160]
                    )
            archive_status = str(archive_receipt.get("status") or "")
            if fetched and archive_status != "PROVEN":
                notes.append(
                    f"{source_id} raw 归档未闭合 (status={archive_status}, "
                    f"written={archive_receipt.get('written')}/{archive_receipt.get('expected')})"
                )
            if notes:
                result.ok = False
                result.message = (
                    f"{source_id} 数据面回补未完整闭合 ({'; '.join(notes)}); "
                    f"已归档 raw {fetched} 条 (不写 documents)"
                )
            else:
                result.ok = True
                result.message = (
                    f"{source_id} 数据面回补完成: raw {fetched} 条已归档 "
                    "(不写 documents, 与实时链数据面档同口径)"
                )
            result.stats = {
                "tier": tier,
                "fetched": fetched,
                "inserted": 0,
                "duplicates": 0,
                "row_errors": 0,
                "row_errors_by_type": {},
                "pit_rejected": 0,
                "accounted": 0,
                "conservation_ok": True,
                "run_kind": "backfill",
                "data_plane": True,
                "fail_notes": list(notes),
                "raw_archive": archive_receipt,
            }
            if coverage_failure is not None:
                result.stats["coverage_failure"] = coverage_failure
            return result
        inserted = 0
        # 扩容口径 (2026-10-06 #4 阶段 3; 见 run_backfill docstring): 本计数 = 咽喉
        # ``insert_document`` 返回 False 的**全部**事实 —— 旧语义只有 doc_id 幂等命中,
        # 现同时含「保守内容同一性命中」; PIT 拒收亦计入 (上收前既有)。仅注释, 行为未变。
        duplicates = 0
        # 逐行隔离 (2026-10-15, T5): 坏行按异常类型计数, 进守恒账 (见：
        # fetched == inserted + duplicates + row_errors + 0 其他类目).
        row_errors = 0
        row_errors_by_type: Counter[str] = Counter()
        seat_rows = seat_errors = 0  # 席位与实时链同一落库入口; 失败不改文档守恒账, 单独染红
        # PIT 拒收是本链 ``duplicates`` 的**子集** (与幂等命中布尔面不可分辨, 见
        # insert_document docstring): 只按前后差值报子集量, 不参与守恒加法。
        pit_before = int(getattr(st, "pit_rejected_docs", 0))
        kind = _BACKFILL_SOURCE_KIND.get(source_id)
        if source_id in _TABLE_ONLY_SOURCES:
            # 表型数据面源: 只 UPSERT 专用表, 不写 documents (与实时链同口径).
            # 守恒账仍按行计: 写入 = inserted, 拒收 = row_errors, 无 duplicates 概念.
            inserted, row_errors = st.upsert_lhb_postmove(_table_only_rows(source_id, raws))
            if row_errors:
                row_errors_by_type["row_rejected"] = row_errors
                logger.warning("回补表型源拒收 %d 行 (%s)", row_errors, source_id)
        else:
            for raw in raws:
                if kind is None:
                    # 该源已接线但未登记归一化通道 → 拒绝写入 (防裸落错命名空间).
                    raise _BackfillNotWired(
                        f"{source_id} 未登记 _BACKFILL_SOURCE_KIND 归一化通道, 拒绝写入"
                    )
                try:
                    rec = _to_rec(raw_to_document(kind, raw), source_id)
                    written = st.insert_document(rec)
                except Exception as e:  # 单行坏数据隔离: 只丢该行, 兄弟行照常落库
                    row_errors += 1
                    row_errors_by_type[type(e).__name__] += 1
                    logger.warning(
                        "回补逐行隔离: 坏行未落库 (%s): %s: %s",
                        source_id,
                        type(e).__name__,
                        str(e)[:200],
                    )
                    continue
                if written:
                    inserted += 1
                else:
                    duplicates += 1
                got = upsert_raw_seats(st, raw, end)  # 幂等重复的文档也补写席位
                seat_rows, seat_errors = seat_rows + (got or 0), seat_errors + (got is None)
        if seat_errors:
            notes.append(f"龙虎榜席位落库失败 {seat_errors} 只 (非断档: 文档已写, 重跑可幂等补齐)")
        pit_rejected = max(int(getattr(st, "pit_rejected_docs", 0)) - pit_before, 0)
        # 守恒账: 每行或 written(inserted) / 或未写(duplicates) / 或坏行(row_errors),
        # 三类互斥且穷尽 ⇒ 不闭合即代表有行被静默丢失, 必须染红 (fail-visible).
        accounted = inserted + duplicates + row_errors
        conservation_ok = accounted == fetched
        if notes or row_errors or not conservation_ok:
            # fail-visible (2026-09-07 午间审计 + 2026-10-15 逐行隔离): 抓取不完整
            # (如逐日未触底) 或出现坏行时, 已抓/已好数据照常落库 (幂等键), 但结果必须
            # 红 —— 防绿心跳掩盖断档缺口与源侧字段质量事故。
            reasons: list[str] = []
            if notes:
                reasons.append("; ".join(notes))
            if row_errors:
                reasons.append(
                    f"逐行隔离拦下 {row_errors} 条坏行未落库 "
                    f"(按类型 {dict(sorted(row_errors_by_type.items()))})"
                )
            if not conservation_ok:
                reasons.append(
                    f"守恒账不闭合 (fetched={fetched} != "
                    f"inserted+duplicates+row_errors={accounted})"
                )
            result.ok = False
            tail = (
                "未触底日断档可能残留, 需换源或人工核库"
                if notes
                else "坏行已隔离、兄弟行照常落库, 需查源侧字段质量"
            )
            result.message = (
                f"{source_id} 回补未完整闭合 ({'; '.join(reasons)}); "
                f"已抓取 {fetched} 条, 新写入 {inserted} 条, 幂等重复 {duplicates} 条 "
                f"—— {tail}"
            )
        else:
            result.ok = True
            result.message = (
                f"{source_id} 回补完成: 抓取 {fetched} 条, 新写入 {inserted} 条, "
                f"幂等重复 {duplicates} 条"
            )
        result.stats = {
            "tier": tier,
            "fetched": fetched,
            "inserted": inserted,
            "duplicates": duplicates,
            # 逐行隔离账 (2026-10-15): 坏行计数 + 类型分布 + 守恒结论。
            "row_errors": row_errors,
            "row_errors_by_type": dict(sorted(row_errors_by_type.items())),
            # PIT 拒收是 duplicates 的子集 (布尔面不可分辨), 单列只为可观测, 不入加法。
            "pit_rejected": pit_rejected,
            "accounted": accounted,
            "conservation_ok": conservation_ok,
            "run_kind": "backfill",
            "fail_notes": list(notes),
            "raw_archive": archive_receipt,
        }
        if coverage_failure is not None:
            result.stats["coverage_failure"] = coverage_failure
        if seat_rows or seat_errors:
            result.stats.update(lhb_seat_rows=seat_rows, lhb_seat_errors=seat_errors)
    except _BackfillNotWired as e:
        result.ok = False
        result.message = str(e)
    except Exception as e:  # fetch/落盘失败 → 失败结果 (fail-visible, 不炸调用方)
        logger.exception("回补失败 (%s): %s", source_id, e)
        result.ok = False
        result.message = f"{source_id} 回补失败: {type(e).__name__}: {e}"
    finally:
        latency_ms = int((_time.perf_counter() - t0) * 1000)
        record_backfill_health(
            st,
            source_id,
            health_day,
            result.ok,
            latency_ms=latency_ms,
            n_rows=fetched,
            note=result.message or "",
        )
        if opened and st is not None:
            st.close()
    return result
