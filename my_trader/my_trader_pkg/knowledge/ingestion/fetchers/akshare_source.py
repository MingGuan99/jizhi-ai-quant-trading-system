"""akshare 兜底抓取器 (Sprint 3-C, 2026-05-20).

定位
====
三个直连 fetcher (巨潮 / 东财 / 财联社) 的**兜底**. 直连接口改版 / 限流 /
网络波动时, :class:`FallbackFetcher` 自动切到这里. akshare 是项目既有依赖
(``pyproject`` ``akshare>=1.12.0``, 另有 6 个模块在用), 兜底不引入新依赖.

为什么是兜底而非主用
====================
akshare 是社区维护的爬虫聚合器, 源站一改它就可能坏 —— 实测 2026-05-20
``stock_zh_a_disclosure_report_cninfo`` 当前抛 KeyError. 可靠性不如自己
维护的直连, 故降为兜底; 但直连真抽风时它能顶上, 物尽其用.

各源兜底强度 (诚实说明)
=======================
- **公告**: ``stock_notice_report`` 走东方财富 —— 与巨潮直连**不同源**,
  是真正有独立故障价值的兜底.
- **新闻**: ``stock_info_global_cls`` 与直连同为财联社, 但走 akshare 另一套
  端点 / 解析, 直连端点失效时仍可能存活 —— 边际价值.
- **研报**: ``stock_research_report_em`` 与直连**同为东财后端**且按个股查,
  独立故障价值低; 默认仅覆盖少量主要标的 (见 ``_DEFAULT_RESEARCH_SYMBOLS``),
  全市场仍以直连为准.

懒加载
======
``import akshare`` 较重 (拉 pandas 等). 仅在兜底真被触发时才 import; akshare
不可用 / 函数报错 → 抛异常, 由 :class:`FallbackFetcher` 兜成空 list.

红线 R1: akshare 是中性第三方数据库, 不属 HFT 域.
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import logging
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ

from my_trader_pkg.knowledge.ingestion.fetchers.cninfo import (
    _classify,
    announcement_canonical_url,
)

logger = logging.getLogger("knowledge.fetchers.akshare")

# 研报兜底默认 watchlist —— 取自知识层 fixture 涉及的标的, 非随意硬编码.
# akshare 研报接口按个股查, 无法全市场; 全市场覆盖以东财直连为准.
_DEFAULT_RESEARCH_SYMBOLS: tuple[str, ...] = (
    "600519",
    "000001",
    "600036",
    "000858",
    "600809",
    "002142",
    "600919",
)


def _load_akshare() -> Any:
    """懒加载 akshare. 不可用时抛 RuntimeError → FallbackFetcher 兜成空."""
    try:
        import akshare as ak
    except ImportError as e:  # pragma: no cover - 环境相关
        raise RuntimeError(f"akshare 不可用, 兜底失效: {e}") from e
    return ak


# 2026-08-18 24h 审计发现⑧: 墙钟超时产生的孤儿工作线程标记。
# CPython concurrent.futures 工作线程非 daemon, 解释器退出阶段 _python_exit
# (经 threading._register_atexit 注册) 会无条件 join 全部工作线程 ——
# shutdown(wait=False) 防不住, 挂死的 akshare 调用(底层 TCP 永不返回)会让
# ingest CLI 进程在"退出时"永久挂起。一次性 CLI 进程据此在收尾处 os._exit。
_ORPHANED_AKSHARE_WORKERS = False


def has_orphaned_akshare_workers() -> bool:
    """本进程是否已产生孤儿 akshare 工作线程(墙钟超时后挂起, 无法回收)."""
    return _ORPHANED_AKSHARE_WORKERS


def force_exit_if_orphaned(rc: int) -> int:
    """CLI 收尾专用: 存在孤儿 akshare 线程时用 ``os._exit(rc)`` 直接退出。

    ``os._exit`` 跳过 atexit 与 buffer 刷写, 故先手动 flush stdio +
    logging.shutdown()。仅限一次性 CLI 进程(main 入口)收尾调用;
    **长驻进程(如 run_ai_service 内嵌 ingest)禁用** —— 会连宿主一起杀死。
    无孤儿线程时原样返回 rc, 宿主进程不受影响。
    """
    global _ORPHANED_AKSHARE_WORKERS
    if not _ORPHANED_AKSHARE_WORKERS:
        return rc
    import logging
    import sys

    try:
        sys.stdout.flush()
        sys.stderr.flush()
        logging.shutdown()
    finally:
        import os

        os._exit(rc)


def _call_akshare_with_timeout(fn: Any, *args: Any, **kwargs: Any) -> Any:
    """akshare 调用墙钟超时保护 (2026-08-18 财联社端点故障期实证).

    akshare 内部 HTTP 无超时控制, 上游挂起时整条 ingest 无限期阻塞
    (实测 stock_info_global_cls >150s 无返回). 这里用单线程 executor +
    future.result(timeout) 掐墙钟 —— 超时抛 TimeoutError 由 FallbackFetcher
    收敛为空 + 告警, 不阻塞其余源.
    """
    global _ORPHANED_AKSHARE_WORKERS
    import concurrent.futures as _cf
    import os

    timeout = float(os.environ.get("MT_FETCH_AKSHARE_TIMEOUT_S", "90") or 90)
    ex = _cf.ThreadPoolExecutor(max_workers=1)
    try:
        fut = ex.submit(fn, *args, **kwargs)
        return fut.result(timeout=timeout)
    except TimeoutError:
        # 孤儿线程登记: 该线程已挂死无法回收, CLI 进程收尾需 os._exit 绕过
        # 解释器退出阶段的 _python_exit join(见 force_exit_if_orphaned)。
        _ORPHANED_AKSHARE_WORKERS = True
        raise
    finally:
        # shutdown(wait=False): 超时后挂起的 akshare 线程是孤儿, 等它 join
        # 会让超时保护失效 (executor __exit__ 默认 wait=True)。
        ex.shutdown(wait=False)


def _rows(df: Any) -> list[dict]:
    """DataFrame → list[dict]. 非 DataFrame / 空 → []."""
    if df is None or getattr(df, "empty", True):
        return []
    try:
        return df.to_dict("records")
    except Exception as e:
        # H-114 修复：解析失败 raise 让 FallbackFetcher 记 degraded 可告警——
        # 此前返回空 list 与「今天真的无数据」同形，断流不可感知。
        raise RuntimeError(f"akshare DataFrame 转 dict 失败: {e}") from e


def _parse_date(value: Any) -> _dt.date | None:
    """宽松解析 akshare 的日期字段 (可能是 str / Timestamp / date)."""
    if value is None:
        return None
    if isinstance(value, _dt.datetime):
        return value.date()
    if isinstance(value, _dt.date):
        return value
    s = str(value).strip()
    if not s:
        return None
    try:
        return _dt.date.fromisoformat(s[:10])
    except ValueError:
        return None


class AkshareAnnouncementFetcher:
    """公告兜底 — 东方财富全市场公告 ``stock_notice_report(symbol='全部', date=...)``.

    按天循环 ``since`` → 今天. akshare 此函数较慢 (实测 ~12s/天), 仅兜底用.
    """

    def __call__(self, since: _dt.date) -> list[dict]:
        ak = _load_akshare()
        today = _dt.datetime.now(CN_TZ).date()
        out: list[dict] = []
        # H-105 修复：逐日循环加最大天数上限（~12s/天，早 since 可阻塞数十分钟且
        # 跑在 KG/AI 同步路径）+ 连续失败熔断（接口持续异常时不再空转）。
        max_days = 14
        consecutive_failures = 0
        day = since
        days_done = 0
        while day <= today and days_done < max_days:
            try:
                df = _call_akshare_with_timeout(
                    ak.stock_notice_report, symbol="全部", date=day.strftime("%Y%m%d")
                )
                consecutive_failures = 0
            except Exception as e:
                consecutive_failures += 1
                logger.warning("akshare stock_notice_report %s 失败: %s", day, e)
                if consecutive_failures >= 3:
                    logger.error("akshare 公告兜底连续失败 3 天, 熔断 (day=%s)", day)
                    break
                day += _dt.timedelta(days=1)
                # KB-C-02 (2026-09-30 首审): 失败日同样计入天数上限 —— 旧实现
                # 只计成功日, 隔天失败形态 (consecutive_failures 交替 1→0 永不
                # 触发熔断) 下 14 天上限放大为 28 个日历日尝试, 配合 90s 墙钟
                # 超时最坏阻塞 ~25 分钟, H-105「防阻塞数十分钟」意图被削弱。
                days_done += 1
                continue
            for row in _rows(df):
                rec = self._row_to_raw(row)
                if rec is not None:
                    out.append(rec)
            day += _dt.timedelta(days=1)
            days_done += 1
        if day <= today and days_done >= max_days:
            logger.warning(
                "akshare 公告兜底达到每日上限 %d 天 (since=%s), 结果截断", max_days, since
            )
        return out

    @staticmethod
    def _row_to_raw(row: dict) -> dict | None:
        url = str(row.get("网址") or "").strip()
        title = str(row.get("公告标题") or "").strip()
        code = str(row.get("代码") or "").strip()
        pub = _parse_date(row.get("公告日期"))
        if not url or not title or not code or pub is None:
            return None
        # H-103 修复：兜底 url 用内容级 canonical 形式——直连（巨潮 URL）与兜底
        # （东财 URL）口径不同时，dedup 键 (source, url_hash) 判重失效，跨天源切换
        # 同一公告重复入库。canonical = title+date+symbol 内容 hash，跨源稳定。
        # B9-K3 (2026-08-28): canonical 构造收敛为 cninfo.announcement_canonical_url
        # 公共权威实现 (直连侧同口径调用), 消除双实现漂移风险。
        # 2026-08-17 审计补漏：真实东财详情页 URL 此前被整体丢弃，RAG 引用只剩
        # 不可解析的 akshare:// canonical，人工核验/追溯链路断裂——保留进
        # extra.source_url（raw_to_document 会透传未知键）。
        return {
            "url": announcement_canonical_url(title, pub, code),
            "source_url": url,
            "title": title,
            "content": title,  # akshare 公告同样无正文
            "publish_date": pub.isoformat(),
            "symbols": [code],
            "author": str(row.get("名称") or "").strip(),
            "announcement_type": _classify(title),
        }


class AkshareResearchFetcher:
    """研报兜底 — 东财个股研报 ``stock_research_report_em(symbol=...)``.

    akshare 此接口按个股查, 无全市场版本; 默认仅遍历 ``_DEFAULT_RESEARCH_SYMBOLS``.
    与东财直连同后端, 独立故障价值有限 —— 全市场覆盖以直连为准.

    Parameters
    ----------
    symbols : iterable of str, optional
        要遍历的股票代码. 缺省 ``_DEFAULT_RESEARCH_SYMBOLS``.
    """

    def __init__(self, symbols: Any | None = None) -> None:
        self._symbols = tuple(symbols) if symbols else _DEFAULT_RESEARCH_SYMBOLS

    def __call__(self, since: _dt.date) -> list[dict]:
        ak = _load_akshare()
        out: list[dict] = []
        for sym in self._symbols:
            try:
                df = _call_akshare_with_timeout(ak.stock_research_report_em, symbol=str(sym))
            except Exception as e:
                logger.warning("akshare stock_research_report_em %s 失败: %s", sym, e)
                continue
            for row in _rows(df):
                rec = self._row_to_raw(row, str(sym))
                if rec is not None and _dt.date.fromisoformat(rec["publish_date"]) >= since:
                    out.append(rec)
        return out

    @staticmethod
    def _row_to_raw(row: dict, sym: str) -> dict | None:
        title = str(row.get("报告名称") or "").strip()
        pub = _parse_date(row.get("日期"))
        if not title or pub is None:
            return None
        code = str(row.get("股票代码") or sym).strip()
        pdf_url = str(row.get("报告PDF链接") or "").strip()
        # akshare 此接口无 infoCode / 详情页 URL 列 —— 直接用 PDF 链接本身作 url
        # (稳定且唯一, 满足去重链路); 缺失时按 代码+日期+标题 合成稳定哈希 url.
        if pdf_url:
            url = pdf_url
        else:
            digest = hashlib.sha1(
                f"{code}|{pub.isoformat()}|{title}".encode(),
                usedforsecurity=False,
            ).hexdigest()[:16]
            url = f"https://data.eastmoney.com/report#akshare-{digest}"
        rec: dict[str, Any] = {
            "url": url,
            "title": title,
            "content": title,
            "publish_date": pub.isoformat(),
            "symbols": [code],
            "author": str(row.get("机构") or "").strip(),
            # H-106 修复：兜底只覆盖 watchlist（7 票）——标注 coverage 供下游透出，
            # 直连失败期间全市场研报静默收缩为 watchlist 的降级可感知。
            "coverage": "watchlist",
        }
        if pdf_url:
            rec["pdf_url"] = pdf_url
        rating = str(row.get("东财评级") or "").strip()
        if rating:
            rec["rating"] = rating
        industry = str(row.get("行业") or "").strip()
        if industry:
            rec["industry"] = industry
        return rec


__all__ = [
    "AkshareAnnouncementFetcher",
    "AkshareResearchFetcher",
]
