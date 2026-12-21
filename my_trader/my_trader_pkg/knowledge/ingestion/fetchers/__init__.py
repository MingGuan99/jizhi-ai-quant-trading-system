"""knowledge.ingestion.fetchers — 真实数据抓取器 (Sprint 3-C, 2026-05-20).

定位
====
三个 ingestor (研报 / 新闻 / 公告) 的 ``fetcher=`` 钩子的真实 HTTP 实现.
契约: ``callable(since: date) -> Iterable[dict]``, 产出 dict 字段对齐
``ingestion/fixtures/<source>/*.json``.

「直连为主 + akshare 兜底」
==========================
每个源都用 :class:`FallbackFetcher` 包一层:

- **主**: 直连官方 / 公开 JSON 接口 (httpx) — 巨潮 cninfo / 东方财富.
- **备**: akshare 对应函数 — 直连抽风 (接口改版 / 限流 / 网络波动) 时自动顶上.

(财联社 cls 直连 2026-08-18 双通道 404 已退役删除, 采集 SPEC §14.1.)

两者都失败 → 告警 + 返回空 list. **绝不静默回退 fixture 假数据** —— 这是
要上实盘的知识库, 演示数据混进真实检索结果比"少一条"危险得多.

fixture 兜底与 live 开关
========================
fixture 是 *默认离线模式*: 不开 live → ingestor ``fetcher=None`` → 读
fixture (既有行为, 本次未改动). live 模式由 CLI ``--live`` 或 env
``MT_KNOWLEDGE_LIVE`` 显式打开 — 默认关, 满足"默认不依赖外网"硬约束.

红线 R1
=======
本子包只依赖 httpx / akshare / 标准库, 不 import 任何 HFT 域模块.
新增的每个 .py 都登记进 ``check_ai_isolation.py`` 的 ``AI_DOMAIN_ROOTS``.
"""

from __future__ import annotations

import datetime as _dt
import logging
import os
from collections.abc import Callable, Iterable
from typing import TYPE_CHECKING, cast

from my_trader_pkg.knowledge.ingestion.base import (
    KNOWN_SOURCES,
    SOURCE_ANNOUNCEMENT,
    SOURCE_NEWS,
    SOURCE_RESEARCH,
)

if TYPE_CHECKING:
    from my_trader_pkg.knowledge.ingestion.fetchers.cninfo import (
        AnnouncementWindowCoverage,
        CninfoAnnouncementFetcher,
    )
    from my_trader_pkg.knowledge.ingestion.fetchers.eastmoney import (
        EastmoneyResearchFetcher,
        ResearchWindowCoverage,
    )

logger = logging.getLogger("knowledge.fetchers")

# fetcher 契约类型: 给定增量起点, 产出 raw dict 序列.
Fetcher = Callable[[_dt.date], Iterable[dict]]

_LIVE_ENV = "MT_KNOWLEDGE_LIVE"
_TRUTHY = frozenset({"1", "true", "yes", "on"})


def live_mode_enabled(cli_flag: bool = False) -> bool:
    """是否启用真实抓取.

    CLI ``--live`` (``cli_flag=True``) 优先; 否则看 env ``MT_KNOWLEDGE_LIVE``.
    两者都没有 → 返回 ``False`` → 走 fixture, 满足"默认离线"硬约束.

    knowledge.cli 与 kg/ingest/announcement_event 共用本判断, 一个 env 同时
    把 RAG 与 KG 两条链路切到真实数据.
    """
    if cli_flag:
        return True
    return os.environ.get(_LIVE_ENV, "").strip().lower() in _TRUTHY


class _RetiredNewsFetcher:
    """退役源占位 fetcher (R2-B9): 显式降级可见, 不打死端点不空跑."""

    last_degraded = True

    def __call__(self, since: _dt.date) -> list[dict]:
        logger.warning(
            "news 轨源已退役 (cls 双通道 404, SPEC §13.4), 本次跳过; 新主通道须走源注册表新增流程"
        )
        return []

    def close(self) -> None:
        pass


class FallbackFetcher:
    """直连为主 + 兜底为辅 的两层 fetcher.

    调用语义: 先跑 ``primary``; 若抛异常 *或* 产出 0 条 → 跑 ``fallback``;
    两者都失败 → 告警并返回空 list (不抛异常, 让 ETL 继续处理其它源).
    """

    def __init__(
        self,
        *,
        source: str,
        primary: Fetcher,
        fallback: Fetcher | None = None,
    ) -> None:
        self._source = source
        self._primary = primary
        self._fallback = fallback
        # H-102 修复：双源皆败的降级状态位——返回空 list 与「今天真的无数据」
        # 数据同形，此前只有一条 logger.error，检索层零感知。调用方读 last_degraded。
        self.last_degraded: bool = False
        # 主源分页覆盖收据 (2026-10-15 扩展公告): 只在**主源**成功非空返回时绑定本次
        # 主源事实; 走兜底时保持 None ⇒ 兜底非空也不能证明同一请求窗口完整。
        self.last_coverage: ResearchWindowCoverage | AnnouncementWindowCoverage | None = None

    def close(self) -> None:
        """H-112 修复：聚合关闭子 fetcher 的 HTTP client（长驻进程内连接池泄漏）。"""
        for f in (self._primary, self._fallback):
            closer = getattr(f, "close", None)
            if callable(closer):
                try:
                    closer()
                except (RuntimeError, OSError, ValueError) as e:
                    logger.debug("[%s] fetcher close 失败: %s", self._source, e)

    def __call__(self, since: _dt.date) -> list[dict]:
        self.last_degraded = False
        self.last_coverage = None
        try:
            items = list(self._primary(since))
            if items:
                if self._source == SOURCE_RESEARCH:
                    self.last_coverage = cast(
                        "EastmoneyResearchFetcher", self._primary
                    ).last_coverage
                elif self._source == SOURCE_ANNOUNCEMENT:
                    self.last_coverage = cast(
                        "CninfoAnnouncementFetcher", self._primary
                    ).last_coverage
                logger.info("[%s] 直连抓取 %d 条", self._source, len(items))
                return items
            logger.warning("[%s] 直连返回 0 条, 切 akshare 兜底", self._source)
        except Exception as e:
            # fetcher 不能让单源故障炸掉整个 ETL — 吞掉异常转兜底
            logger.warning("[%s] 直连失败 (%s), 切 akshare 兜底", self._source, e)
        if self._fallback is None:
            self.last_degraded = True
            logger.error("[%s] 直连失败且无兜底, 本源降级返回空", self._source)
            return []
        try:
            items = list(self._fallback(since))
            logger.info("[%s] akshare 兜底抓取 %d 条", self._source, len(items))
            return items
        except Exception as e:
            self.last_degraded = True
            logger.error("[%s] akshare 兜底也失败 (%s), 本源返回空", self._source, e)
            return []


def build_fetcher(source: str, *, cutoff: _dt.date | None = None) -> FallbackFetcher:
    """按 source 名构造「直连 + akshare 兜底」fetcher.

    Raises
    ------
    ValueError
        ``source`` 不在 ``KNOWN_SOURCES`` 内.
    """
    s = source.strip().lower()
    if s == SOURCE_ANNOUNCEMENT:
        from my_trader_pkg.knowledge.ingestion.fetchers.akshare_source import (
            AkshareAnnouncementFetcher,
        )
        from my_trader_pkg.knowledge.ingestion.fetchers.cninfo import CninfoAnnouncementFetcher

        return FallbackFetcher(
            source=s,
            primary=CninfoAnnouncementFetcher(),
            fallback=AkshareAnnouncementFetcher(),
        )
    if s == SOURCE_RESEARCH:
        from my_trader_pkg.knowledge.ingestion.fetchers.akshare_source import AkshareResearchFetcher
        from my_trader_pkg.knowledge.ingestion.fetchers.eastmoney import EastmoneyResearchFetcher

        return FallbackFetcher(
            source=s,
            primary=EastmoneyResearchFetcher(cutoff=cutoff),
            fallback=AkshareResearchFetcher(),
        )
    if s == SOURCE_NEWS:
        # R2-B9 (COL-GAP-10): 财联社退役 (2026-08-18 双通道 404, SPEC §13.4
        # 「退役源从 knowledge CLI news 链摘除」) —— v1.2 只删了直连 cls.py,
        # akshare 侧 stock_info_global_cls 调用残留至今 (死源空跑+挂起 90s);
        # 摘除主通道为显式降级 fetcher, 待新主通道走 §14.1 新增源流程接入.
        return FallbackFetcher(
            source=s,
            primary=_RetiredNewsFetcher(),
            fallback=None,
        )
    raise ValueError(f"未知 source={source!r}, 合法值: {KNOWN_SOURCES}")


__all__ = ["FallbackFetcher", "Fetcher", "build_fetcher", "live_mode_enabled"]
