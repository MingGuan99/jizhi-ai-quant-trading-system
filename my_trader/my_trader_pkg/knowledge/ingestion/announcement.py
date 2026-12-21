"""Announcement Ingestor — 巨潮公告 (Phase 2 S2.7, 2026-05-19).

设计
====
- 默认走 fixture; 可注入 ``fetcher`` 接巨潮/东方财富等列表 API.
- 列表接口通常**不含 PDF 正文**: fetcher 把标题写入 ``content``, PDF 地址放
  ``extra["pdf_url"]``. 全文抽取不在本模块内联完成, 而由
  ``multimodal.announcement_bridge`` + 已落地的 ``PDFTextExtractor`` 负责
  (下载 / 解析 PDF → MM 结果). 端到端「拉 PDF 回填 Document.content」仍属
  可选接线, 不是本 Ingestor 的同步职责.
- 公告通常是单 symbol (上市公司 1 对 1), 但行业政策类公告可能涉及多个

公告类型 (``extra["announcement_type"]``)
==========================================
- ``periodic``: 定期报告 (季报 / 半年报 / 年报)
- ``corporate``: 临时公告 (董监高变动 / 重大合同 / 股东大会)
- ``regulatory``: 监管问询函 / 处罚决定
- ``other``
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from collections.abc import Iterable, Iterator
from pathlib import Path

from my_trader_pkg.knowledge.ingestion.base import SOURCE_ANNOUNCEMENT, Document, raw_to_document

logger = logging.getLogger(__name__)


_FIXTURE_DIR = Path(__file__).resolve().parent / "fixtures" / "announcement"


class AnnouncementIngestor:
    """公告 ingestor.

    Parameters
    ----------
    fixture_dir : Path, optional
        覆盖 fixture 目录.
    fetcher : callable, optional
        ``(since: date) -> Iterable[dict]`` — 真实 HTTP 抓取器钩子.
        followup PR 接入巨潮 disclosure API.
    """

    source = SOURCE_ANNOUNCEMENT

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
                # B9-K9 (2026-08-28): raw 非 dict (fetcher 产出 None 元素等) 时
                # raw.get 二次崩 AttributeError 炸穿生成器 —— 等价最小防御。
                raw_url = raw.get("url", "?") if isinstance(raw, dict) else "?"
                logger.warning("公告记录跳过 (字段异常): %s; raw=%s", e, raw_url)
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
            logger.warning("公告 fixture 目录不存在: %s", self._fixture_dir)
            return
        for f in sorted(self._fixture_dir.glob("*.json")):
            try:
                data = json.loads(f.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as e:
                logger.warning("公告 fixture %s 加载失败: %s", f.name, e)
                continue
            items = data if isinstance(data, list) else [data]
            for item in items:
                pub_iso = item.get("publish_date") or ""
                try:
                    pub = _dt.date.fromisoformat(pub_iso)
                except ValueError:
                    logger.debug("公告发布日无法解析按丢弃该条: %r", pub_iso, exc_info=True)
                    continue
                if pub < since:
                    continue
                yield item

    def close(self) -> None:
        """关闭底层 fetcher 持有的连接池（若有）。

        H-112 审计补漏（2026-08-17）：FallbackFetcher.close() 此前无人调用——
        长驻路径（AI Service 的 KG ingest 每轮 build_fetcher 新建 httpx.Client）
        连接池泄漏。CLI 与 KG 侧在用完后调用本方法。
        """
        import contextlib

        close_fn = getattr(self._fetcher, "close", None)
        if callable(close_fn):
            with contextlib.suppress(Exception):
                close_fn()

    @property
    def last_coverage(self) -> object:
        """本次抓取的主源分页覆盖收据 (无 fetcher / 无收据时 None).

        2026-10-15: 公告链的完整性事实由抓取端 ``CninfoAnnouncementFetcher``
        产生 (``AnnouncementWindowCoverage``), 经 ``FallbackFetcher`` 仅在**主源**
        成功非空时绑定; 本访问器把它透传到消费点 (run_batch 公告健康与水位的
        完整性判据)。fixture 离线路径无分页事实面, 恒为 None。
        """
        return getattr(self._fetcher, "last_coverage", None)


def _raw_to_document(raw: dict) -> Document:
    """H-121 修复：委托 base.raw_to_document（单一权威实现）。"""
    return raw_to_document(SOURCE_ANNOUNCEMENT, raw)


__all__ = ["AnnouncementIngestor"]
