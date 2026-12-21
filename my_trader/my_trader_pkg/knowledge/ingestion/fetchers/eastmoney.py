"""东方财富研报直连抓取器 (Sprint 3-C, 2026-05-20).

数据源
======
东方财富数据中心-研究报告. 公开 JSON 接口
``https://reportapi.eastmoney.com/report/list``:

- GET, 无需 token / 签名
- ``qType=0`` 取个股研报, 按 ``beginTime`` / ``endTime`` 日期区间增量
- 实测 (2026-05-20): 5 天窗口 104 条

为什么是东方财富不是同花顺
==========================
任务原列同花顺研报页, 但同花顺 yanbao 页有反爬 (hexin-v cookie / JS 校验),
直连脆弱. 东方财富研报接口公开规范、全市场、可按日期区间查 —— 可靠性 /
便捷性显著更优, 故研报源改用东方财富.

产出契约
========
``__call__(since) -> list[dict]``, 对齐 ``fixtures/research/*.json``:
``url / title / content / publish_date / symbols / author``, 外加
``rating`` / ``industry`` / ``pdf_url`` (经 ingestor 落入 ``Document.extra``).

正文同公告: 列表接口无全文, ``content`` 暂置标题; 全文 PDF 经 ``pdf_url``
由 multimodal followup 抽取.

红线 R1: 只依赖 httpx + 标准库.
"""

from __future__ import annotations

import datetime as _dt
import logging
from dataclasses import dataclass
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ

from my_trader_pkg.knowledge.ingestion.fetchers._http import PoliteHttpClient

logger = logging.getLogger("knowledge.fetchers.eastmoney")

_LIST_URL = "https://reportapi.eastmoney.com/report/list"
_DETAIL_URL = "https://data.eastmoney.com/report/info"
_PDF_URL_TMPL = "https://pdf.dfcfw.com/pdf/H3_{code}_1.pdf"
_DEFAULT_PAGE_SIZE = 50
_DEFAULT_MAX_PAGES = 100  # 上限: 100 × 50 = 5000 条/次


@dataclass(frozen=True)
class ResearchWindowCoverage:
    """唯一主源分页事实；有数据不等于全市场请求窗口已覆盖。"""

    since: _dt.date
    cutoff: _dt.date
    pages: int
    received: int
    converted: int
    invalid: int
    out_of_window: int
    duplicates: int
    total: int | None
    termination: str

    def as_receipt(self) -> dict[str, Any]:
        """供既有维护收据保存原事实；不由序列化过程补出完整性结论。"""
        return {
            "provider": "eastmoney_report_list",
            "scope": "all_stock_research",
            "since": self.since.isoformat(),
            "cutoff": self.cutoff.isoformat(),
            "pages": self.pages,
            "received": self.received,
            "converted": self.converted,
            "invalid": self.invalid,
            "out_of_window": self.out_of_window,
            "duplicates": self.duplicates,
            "total": self.total,
            "termination": self.termination,
        }

    def require_complete(self, since: _dt.date, cutoff: _dt.date, document_count: int) -> None:
        """分页和转换都完成且非空才能让消费方认定该窗口可推进。"""
        if (self.since, self.cutoff) != (since, cutoff):
            raise ValueError("研报覆盖收据与请求窗口不一致")
        if self.termination not in {"total_boundary", "empty_page"} or self.received == 0:
            raise ValueError(f"研报窗口未完整结束或为空: {self.termination}")
        if type(self.total) is not int or self.total < 0:
            raise ValueError("研报上游总数 UNKNOWN，空页不能补造全市场完整性")
        if self.received != self.total:
            raise ValueError("研报实际记录数与上游总数不一致")
        if self.invalid or self.out_of_window or self.duplicates:
            raise ValueError("研报窗口包含坏记录、越界日期或重复分页")
        if document_count != self.converted or self.converted != self.received:
            raise ValueError("研报文档转换不完整")


class EastmoneyResearchFetcher:
    """东财个股研报直连 fetcher. ``callable(since: date) -> list[dict]``.

    Parameters
    ----------
    client : PoliteHttpClient, optional
        注入自定义 client (单测用 MockTransport). 缺省自建.
    page_size : int
        单页条数.
    max_pages : int
        翻页安全上限.
    """

    def __init__(
        self,
        *,
        client: PoliteHttpClient | None = None,
        page_size: int = _DEFAULT_PAGE_SIZE,
        max_pages: int = _DEFAULT_MAX_PAGES,
        cutoff: _dt.date | None = None,
    ) -> None:
        self._client = client or PoliteHttpClient()
        self._page_size = page_size
        if (
            type(page_size) is not int
            or page_size < 1
            or type(max_pages) is not int
            or max_pages < 1
        ):
            raise ValueError("研报分页大小与页数上限必须是正整数")
        self._max_pages = max_pages
        self._cutoff = cutoff
        self.last_coverage: ResearchWindowCoverage | None = None

    def __call__(self, since: _dt.date) -> list[dict]:
        self.last_coverage = None
        cutoff = self._cutoff if self._cutoff is not None else _dt.datetime.now(CN_TZ).date()
        if type(since) is not _dt.date or type(cutoff) is not _dt.date or since > cutoff:
            raise ValueError("研报请求必须有明确且有序的 since→cutoff 日期窗口")
        begin, end = since.isoformat(), cutoff.isoformat()
        out: list[dict] = []
        received = invalid = out_of_window = duplicates = pages = 0
        total: int | None = None
        seen: set[str] = set()
        termination = "request_failed"
        try:
            for page in range(1, self._max_pages + 1):
                termination = "request_failed"
                payload = self._query_page(page, begin, end)
                pages += 1
                data = payload.get("data")
                if not isinstance(data, list):
                    raise ValueError("研报接口缺少明确 data 数组")
                hits_raw = payload.get("hits")
                if hits_raw is not None:
                    if type(hits_raw) is int and hits_raw >= 0:
                        hits = hits_raw
                    elif isinstance(hits_raw, str) and hits_raw.isascii() and hits_raw.isdecimal():
                        hits = int(hits_raw)
                    else:
                        raise ValueError("研报 hits 不是明确非负整数")
                    if hits > 0:
                        if total is not None and hits != total:
                            raise ValueError("研报分页期间上游总数变化")
                        total = hits
                if not data:
                    termination = "empty_page"
                    break
                received += len(data)
                for item in data:
                    rec = self._to_raw(item) if isinstance(item, dict) else None
                    if rec is None:
                        invalid += 1
                        continue
                    if not since <= _dt.date.fromisoformat(rec["publish_date"]) <= cutoff:
                        out_of_window += 1
                        continue
                    if rec["url"] in seen:
                        duplicates += 1
                    seen.add(rec["url"])
                    out.append(rec)
                if total is not None and (received >= total or page * self._page_size >= total):
                    termination = "total_boundary"
                    break
                termination = "page_limit"
            if termination == "page_limit":
                logger.warning("东财研报达到 max_pages=%d，覆盖仍不完整", self._max_pages)
            return out
        finally:
            self.last_coverage = ResearchWindowCoverage(
                since,
                cutoff,
                pages,
                received,
                len(out),
                invalid,
                out_of_window,
                duplicates,
                total,
                termination,
            )

    def close(self) -> None:
        """归还本主源的 HTTP 连接池。"""
        self._client.close()

    def _query_page(self, page: int, begin: str, end: str) -> dict:
        params = {
            "industryCode": "*",
            "pageSize": self._page_size,
            "pageNo": page,
            "qType": 0,  # 0 = 个股研报
            "beginTime": begin,
            "endTime": end,
        }
        result = self._client.get_json(_LIST_URL, params=params)
        if not isinstance(result, dict):
            raise ValueError(f"东财研报接口返回非 dict: {type(result).__name__}")
        return result

    def _to_raw(self, d: dict[str, Any]) -> dict | None:
        """单条研报 → 契约 raw dict. 关键字段缺失 → 返回 None 跳过."""
        try:
            code = str(d.get("stockCode") or "").strip()
            title = str(d.get("title") or "").strip()
            info_code = str(d.get("infoCode") or "").strip()
            publish_raw = str(d.get("publishDate") or "").strip()
            if not title or not info_code or not publish_raw:
                return None
            # publishDate 形如 "2026-05-20 00:00:00.000"
            pub_date = _dt.date.fromisoformat(publish_raw[:10])
        except (ValueError, TypeError) as e:
            logger.debug("东财研报记录跳过 (字段异常): %s", e)
            return None
        rec: dict[str, Any] = {
            "url": f"{_DETAIL_URL}/{info_code}.html",
            "title": title,
            # 列表接口无全文; PDF 全文经 pdf_url 由 multimodal followup 抽取.
            "content": title,
            "publish_date": pub_date.isoformat(),
            "symbols": [code] if code else [],
            "author": str(d.get("orgSName") or "").strip(),
            "pdf_url": _PDF_URL_TMPL.format(code=info_code),
        }
        rating = str(d.get("emRatingName") or "").strip()
        if rating:
            rec["rating"] = rating
        industry = str(d.get("industryName") or "").strip()
        if industry:
            rec["industry"] = industry
        return rec


__all__ = ["EastmoneyResearchFetcher"]
