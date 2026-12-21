"""Research Report Ingestor — 同花顺 / 巨潮研报 (Phase 2 S2.7, 2026-05-19).

设计
====
MVP 阶段 fetcher 走 fixture (``ingestion/fixtures/research/``), 真实 HTTP 抓取
留 followup PR. 接口稳定 — 后续把 ``_fetch_raw`` 换成真实 requests 即可.

数据源对应
==========
- 同花顺 (10jqka): https://stock.10jqka.com.cn/yanbao/   (公开页面, 不需 token)
- 巨潮 (cninfo):  https://www.cninfo.com.cn/new/disclosure/  (公告 + 部分研报)

为什么不是 Wind / iFinD
=======================
两家都需要 license + token, 部署门槛高. MVP 先用公开数据源走通, 商业数据源
后续在 Editions B/C 接入.
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from collections.abc import Iterable, Iterator
from pathlib import Path

from my_trader_pkg.knowledge.ingestion.base import SOURCE_RESEARCH, Document, raw_to_document

logger = logging.getLogger(__name__)


_FIXTURE_DIR = Path(__file__).resolve().parent / "fixtures" / "research"


class ResearchReportIngestor:
    """研报 ingestor.

    Parameters
    ----------
    fixture_dir : Path, optional
        覆盖 fixture 目录 (单测 / 回放用). 缺省 ``fixtures/research/``.
    fetcher : callable, optional
        ``(since: date) -> Iterable[dict]`` — 真实 HTTP 抓取器钩子.
        缺省 ``None`` 走 fixture. 后续替换为同花顺 / 巨潮 client.
    """

    source = SOURCE_RESEARCH

    def close(self) -> None:
        """关闭底层 fetcher 持有的连接池（若有）。KB-C-01: 三 ingestor 契约对齐
        (实现与 news_feed._close_fetcher 同型)。"""
        import contextlib

        close_fn = getattr(self._fetcher, "close", None)
        if callable(close_fn):
            with contextlib.suppress(Exception):
                close_fn()

    def __init__(
        self,
        *,
        fixture_dir: Path | None = None,
        fetcher: object | None = None,  # callable[(date,), Iterable[dict]]
    ) -> None:
        self._fixture_dir = fixture_dir or _FIXTURE_DIR
        self._fetcher = fetcher
        self.fetcher = fetcher  # R2-B9: 公共访问器 (降级旗标消费方, 棘轮 private_getattr 减负)

    def fetch_since(self, since: _dt.date) -> Iterable[Document]:
        """返回 ``publish_date >= since`` 的所有可见研报."""
        for raw in self._iter_raw(since):
            try:
                yield _raw_to_document(raw)
            except (KeyError, ValueError, TypeError) as e:
                # B9-K9 (2026-08-28): raw 非 dict 时 raw.get 二次崩, 等价最小防御
                raw_url = raw.get("url", "?") if isinstance(raw, dict) else "?"
                logger.warning("研报记录跳过 (字段异常): %s; raw=%s", e, raw_url)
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
        # fixture fallback
        if not self._fixture_dir.exists():
            logger.warning("研报 fixture 目录不存在: %s", self._fixture_dir)
            return
        for f in sorted(self._fixture_dir.glob("*.json")):
            try:
                data = json.loads(f.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as e:
                logger.warning("研报 fixture %s 加载失败: %s", f.name, e)
                continue
            items = data if isinstance(data, list) else [data]
            for item in items:
                pub_iso = item.get("publish_date") or ""
                try:
                    pub = _dt.date.fromisoformat(pub_iso)
                except ValueError:
                    logger.debug("研报发布日无法解析按丢弃该条: %r", pub_iso, exc_info=True)
                    continue
                if pub < since:
                    continue
                yield item


def _raw_to_document(raw: dict) -> Document:
    """H-121 修复：委托 base.raw_to_document（单一权威实现）。"""
    return raw_to_document(SOURCE_RESEARCH, raw)


__all__ = ["ResearchReportIngestor"]
