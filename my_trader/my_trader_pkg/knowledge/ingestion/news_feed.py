"""News Feed Ingestor — 财联社 / 新浪财经 (Phase 2 S2.7, 2026-05-19).

设计
====
- MVP 走 fixture (``ingestion/fixtures/news/``), 真实抓取留 followup
- 真实数据源候选: 财联社 RSS + 新浪财经新闻 API (公开)
- 新闻通常 *多 symbol*: 一篇行业新闻可能涉及几十只股票, ``symbols`` 字段保留多值

为什么不是只接一家
==================
两家覆盖度互补:
- 财联社: 实时性强 (秒级推送), 偏 "事件驱动"
- 新浪财经: 沉淀历史 + 行业深度文, 偏 "背景资料"
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from collections.abc import Iterable, Iterator
from pathlib import Path

from my_trader_pkg.knowledge.ingestion.base import SOURCE_NEWS, Document, raw_to_document

logger = logging.getLogger(__name__)


_FIXTURE_DIR = Path(__file__).resolve().parent / "fixtures" / "news"


class NewsFeedIngestor:
    """新闻 ingestor.

    Parameters
    ----------
    fixture_dir : Path, optional
        覆盖 fixture 目录.
    fetcher : callable, optional
        ``(since: date) -> Iterable[dict]`` — 真实 HTTP / RSS 抓取器钩子.
    """

    source = SOURCE_NEWS

    def close(self) -> None:
        """关闭底层 fetcher 持有的连接池（若有）。KB-C-01: 三 ingestor 契约对齐."""
        _close_fetcher(self._fetcher)

    def __init__(
        self,
        *,
        fixture_dir: Path | None = None,
        fetcher: object | None = None,
    ) -> None:
        self._fixture_dir = fixture_dir or _FIXTURE_DIR
        self._fetcher = fetcher
        self.fetcher = fetcher  # R2-B9: 公共访问器 (降级旗标消费方, 棘轮 private_getattr 减负)

    def fetch_since(self, since: _dt.date) -> Iterable[Document]:
        for raw in self._iter_raw(since):
            try:
                yield _raw_to_document(raw)
            except (KeyError, ValueError, TypeError) as e:
                # B9-K9 (2026-08-28): raw 非 dict 时 raw.get 二次崩, 等价最小防御
                raw_url = raw.get("url", "?") if isinstance(raw, dict) else "?"
                logger.warning("新闻记录跳过 (字段异常): %s; raw=%s", e, raw_url)
                continue

    def _iter_raw(self, since: _dt.date) -> Iterator[dict]:
        if self._fetcher is not None:
            # H-108 修复：fetcher 产出统一再做 since 防御过滤——fetcher 回归 bug
            # （翻页失效/时区错位返回历史页）不得绕过本层把旧数据当增量直入索引。
            for raw in self._fetcher(since):  # type: ignore[operator]
                pub_iso = str((raw or {}).get("publish_date") or "")
                if not pub_iso:
                    yield raw
                    continue
                try:
                    if _dt.date.fromisoformat(pub_iso) >= since:
                        yield raw
                except ValueError:
                    yield raw
            return
        if not self._fixture_dir.exists():
            logger.warning("新闻 fixture 目录不存在: %s", self._fixture_dir)
            return
        for f in sorted(self._fixture_dir.glob("*.json")):
            try:
                data = json.loads(f.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as e:
                logger.warning("新闻 fixture %s 加载失败: %s", f.name, e)
                continue
            items = data if isinstance(data, list) else [data]
            for item in items:
                pub_iso = item.get("publish_date") or ""
                try:
                    pub = _dt.date.fromisoformat(pub_iso)
                except ValueError:
                    logger.debug("新闻发布日无法解析按丢弃该条: %r", pub_iso, exc_info=True)
                    continue
                if pub < since:
                    continue
                yield item


def _raw_to_document(raw: dict) -> Document:
    """H-121 修复：委托 base.raw_to_document（单一权威实现）。"""
    return raw_to_document(SOURCE_NEWS, raw)


def _close_fetcher(fetcher: object | None) -> None:
    # KB-C-01 (2026-09-30 首审): 三 ingestor close 契约对齐 —— NewsFeed /
    # ResearchReport 原缺失 close, CLI 的 ``getattr(ing, "close", None)`` 对二者
    # 静默跳过, live 模式 fetcher 自建 httpx 连接池永不关闭 (announcement.py
    # H-112 只修了自己)。
    import contextlib

    close_fn = getattr(fetcher, "close", None)
    if callable(close_fn):
        with contextlib.suppress(Exception):
            close_fn()


__all__ = ["NewsFeedIngestor"]
