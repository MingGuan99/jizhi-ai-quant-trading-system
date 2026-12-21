"""巨潮 cninfo 公告直连抓取器 (Sprint 3-C, 2026-05-20).

数据源
======
巨潮资讯网 — 中国证监会指定的上市公司法定信息披露平台.
公开查询接口 ``https://www.cninfo.com.cn/new/hisAnnouncement/query``:

- POST ``application/x-www-form-urlencoded``
- 无需 token / 签名 / 登录
- 一次查询即覆盖沪深京全市场, 按 ``seDate`` 日期区间增量
- 实测 (2026-05-20): 3 天窗口 5132 条, HTTP 200 JSON

为什么选它做主源
================
法定披露平台 — 数据最权威、最全、最及时 (公告 T 日即上网). 同花顺研报页
有反爬, 商业源 (Wind/iFinD) 要 license; 巨潮公开接口是可靠性 / 易得性 /
及时性的综合最优解.

产出契约
========
``__call__(since) -> list[dict]``, dict 对齐 ``fixtures/announcement/*.json``:
``url / title / content / publish_date / symbols / author``, 外加
``announcement_type`` 与 ``pdf_url`` (经 ingestor 落入 ``Document.extra``).

正文说明
========
hisAnnouncement 列表接口**不含公告正文** —— 正文在 PDF 里. 本 fetcher 把
PDF 地址放进 ``pdf_url``; 正文全文抽取为后续工作 (followup, 计划由
``multimodal/announcement_bridge.py`` 提供 PDF 下载/解析, 该组件目前尚未实现).
在此之前 ``content`` 暂置为标题 —— 仍是真实数据 (真实标题 + 真实元数据),
RAG 可按标题召回.

红线 R1: 只依赖 httpx + 标准库.
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import logging
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote, urljoin

from my_trader_pkg.common.tz_utils import CN_TZ

from my_trader_pkg.knowledge.ingestion.fetchers._http import PoliteHttpClient

logger = logging.getLogger("knowledge.fetchers.cninfo")

# H-101 修复：三 URL 升级 HTTPS——公告为法定披露权威源，明文 HTTP 无传输
# 完整性保障，中间人可注入伪造公告直达 RAG/KG 决策链。
_QUERY_URL = "https://www.cninfo.com.cn/new/hisAnnouncement/query"
_DETAIL_URL = "https://www.cninfo.com.cn/new/disclosure/detail"
_STATIC_BASE = "https://static.cninfo.com.cn/"
_DEFAULT_PAGE_SIZE = 30
_DEFAULT_MAX_PAGES = 200  # 安全上限: 200 × 30 = 6000 条/次, 触达即告警

# 东 8 区 — 巨潮 announcementTime 是北京时间的 epoch 毫秒, 显式带时区避免
# 运行机器本地时区不同导致跨午夜日期错位. 时区常量收敛自 tz_utils.CN_TZ (UTC+8).


def _classify(title: str | None) -> str:
    """公告类型启发式 — forecast / periodic / corporate / regulatory / other.

    forecast (2026-08-27 新增): 业绩预告/快报是一等事件类 —— 下游按
    extra.announcement_type 消费时须能从 corporate 桶里分出来 (对齐
    东财 forecast 源的事件口径)。预告优先于定期报告判定 (混合标题
    如「三季度报告披露暨业绩预告修正」归 forecast)。
    """
    t = title or ""
    if not t:
        return "other"
    if any(
        k in t
        for k in (
            "业绩预告",
            "业绩快报",
            # KB-C-03 (2026-09-30 首审): 常见法定标题形态补全 —— 东财
            # category_yjygjxz 口径本身含预增/预减/扭亏/续盈/略增/略减子类,
            # 词表缺它们时这些公告漏入 corporate 桶, 下游按 forecast 过滤漏召回。
            "业绩预增",
            "业绩预减",
            "业绩扭亏",
            "业绩续盈",
            "业绩略增",
            "业绩略减",
        )
    ):
        return "forecast"
    if any(k in t for k in ("年度报告", "半年度报告", "季度报告", "年报", "半年报", "季报")):
        return "periodic"
    if any(k in t for k in ("问询函", "关注函", "处罚", "立案", "监管措施", "警示函")):
        return "regulatory"
    return "corporate"


def announcement_canonical_url(title: str, pub_date: _dt.date, code: str) -> str:
    """公告 canonical URL —— 跨源内容指纹口径 (B9-K3, 2026-08-28).

    公告双通道 (巨潮直连 / 东财 akshare 兜底) 的原始 URL 口径不同, 直接以
    URL 作 doc_id / dedup 键会跨形态重复入库。canonical = sha256(title|date|code)
    内容指纹, 同一公告两形态产出同 URL → 两侧同键。真实详情页 URL 由各
    fetcher 自行放 extra.source_url 保留人工核验/追溯。

    权威实现唯一落点在本模块 (直连侧); akshare 兜底侧引用, 禁止复制改写
    (H-103 原实现即兜底侧私有, K3 收敛为公共)。
    """
    content_key = f"{title}|{pub_date.isoformat()}|{code}"
    digest = hashlib.sha256(content_key.encode(), usedforsecurity=False).hexdigest()[:32]
    return f"akshare://announcement/{digest}"


def _declared_total_pages(payload: dict) -> int | None:
    """上游声明总页数 → 合法正整数; 缺失/非法/为零/非有限 → None (未知).

    H-104 同源: ``totalpages`` 字段不可信 —— 旧实现 ``int(payload.get(...) or 0)``
    在字段缺失时令 ``page(1) >= 0`` 恒真、首页后静默停翻页。这里只认「合法正
    整数」, 其余一律按**未知**返回 None, 由调用方以空页终止条件继续翻页且
    不判完整 (未知 ≠ 已到末页)。
    """
    raw = payload.get("totalpages")
    if isinstance(raw, bool):  # bool 是 int 子类, 不作页数
        return None
    if isinstance(raw, int):
        return raw if raw > 0 else None
    if isinstance(raw, float):
        return int(raw) if raw > 0 and raw.is_integer() else None
    if isinstance(raw, str):
        s = raw.strip()
        if s and s.isascii() and s.isdecimal():
            v = int(s)
            return v if v > 0 else None
    return None


@dataclass(frozen=True)
class AnnouncementWindowCoverage:
    """巨潮公告**本次请求窗口**的分页覆盖事实 (2026-10-15).

    有数据 ≠ 请求窗口完整: 达到页数上限仍有余页、已声明分页未结束却返回空页、
    后续页请求失败、总页数缺失/非法/中途变化 —— 都可产出非空结果, 但窗口并未
    完整结束。本收据只保存**抓取端原始事实**, 完整性结论由消费方经
    :meth:`require_complete` 唯一判据得出 (与研报 ``ResearchWindowCoverage``
    同族, 不重造第二套语义)。

    termination 取值 (终止事实):
    - ``total_boundary``: 走到上游声明末页 (``page >= total``) —— 唯一可判完整形态;
    - ``empty_page``: 空页终止且总页数未知/未声明 —— 自然结束但**完整性不可证**;
    - ``empty_page_premature``: 已声明还有分页 (``page < total``) 却返回空页 —— 矛盾;
    - ``total_changed``: 分页期间上游总页数变化 —— 矛盾;
    - ``page_limit``: 触达 ``max_pages`` 安全上限, 仍可能有余页 —— 截断;
    - ``request_failed``: 某次翻页请求抛异常 —— 已抓数据保留但窗口未走完。
    """

    since: _dt.date
    until: _dt.date
    pages: int
    received: int
    converted: int
    skipped: int
    total: int | None
    termination: str

    def as_receipt(self) -> dict[str, Any]:
        """维护/审计收据: 只保存本次请求边界的原始分页事实, 不生成完整性结论。"""
        return {
            "provider": "cninfo_his_announcement",
            "since": self.since.isoformat(),
            "until": self.until.isoformat(),
            "pages": self.pages,
            "received": self.received,
            "converted": self.converted,
            "skipped": self.skipped,
            "total": self.total,
            "termination": self.termination,
        }

    def require_complete(self, since: _dt.date) -> None:
        """唯一完整性判据: 只有走到上游声明末页且非空才算完整窗口。

        只校验 ``since`` 不校验 ``until``: 主源 ``until`` 缺省按墙钟当日推导,
        而本收据每次 ``__call__`` 先清空、经 ``finally`` 绑定本次结果, 不可能
        跨窗口复用; 消费方以 ``since→本次截止`` 事实为准, 不引入墙钟脆性。

        失败一律抛 ``ValueError``, 供消费方转为「不完整」真实状态 —— 不推进完整
        水位、不把部分结果当窗口完成。返回 None 表示本窗口可判完整。
        """
        if self.since != since:
            raise ValueError("公告覆盖收据与请求窗口不一致")
        if type(self.total) is not int or self.total < 1:
            raise ValueError("公告上游总页数 UNKNOWN, 空页不能补造完整性")
        if self.termination != "total_boundary":
            raise ValueError(f"公告分页未完整结束: {self.termination}")
        if self.pages != self.total:
            raise ValueError("公告实际请求页数与上游总页数不一致")
        if self.received <= 0:
            raise ValueError("公告窗口为空, 无完整非空窗口")


class CninfoAnnouncementFetcher:
    """巨潮公告直连 fetcher. ``callable(since, until=None, *, category="") -> list[dict]``.

    Parameters
    ----------
    client : PoliteHttpClient, optional
        注入自定义 client (单测用 MockTransport). 缺省自建.
    page_size : int
        单页条数.
    max_pages : int
        翻页安全上限, 防止 ``since`` 过早导致海量请求.
    """

    def __init__(
        self,
        *,
        client: PoliteHttpClient | None = None,
        page_size: int = _DEFAULT_PAGE_SIZE,
        max_pages: int = _DEFAULT_MAX_PAGES,
    ) -> None:
        # 巨潮偶发以 404 作软限流 / 瞬时故障信号 (实测), 故把 404 纳入退避重试;
        # 重试用尽仍失败, 才由 FallbackFetcher 切 akshare 兜底.
        self._client = client or PoliteHttpClient(extra_retry_status=frozenset({404}))
        self._page_size = page_size
        self._max_pages = max_pages
        # 本次调用的分页覆盖事实 (2026-10-15): 每次 __call__ 先清空, 经 finally 绑定;
        # 完整性结论由消费方经 AnnouncementWindowCoverage.require_complete 得出。
        self.last_coverage: AnnouncementWindowCoverage | None = None

    def __call__(
        self, since: _dt.date, until: _dt.date | None = None, *, category: str = ""
    ) -> list[dict]:
        """按 ``seDate=[since, until]`` 区间抓取 (until 缺省=今天).

        until (2026-08-27 新增): 深度回补必需 —— 巨潮按时间倒序返回,
        终点固定今天时 6000 条上限只覆盖最近 ~2 天, 7 月历史永远翻不到;
        单日窗 (since=until=d) 每日 ≤~3500 条在上限内.

        category (2026-08-27 新增): 巨潮公告分类码过滤, 实测可用
        ``category_yjygjxz_szsh`` (业绩预告及修正, 2026-07-14 单日 308 条);
        缺省空 = 全类型 (生产增量批口径不变).

        分页完整性与 ``last_coverage`` (2026-10-15 修复「分页未完成却被当作完整
        采集」): 本方法只**如实记录抓取端分页事实**, 不代替消费方下完整性结论。
        达到 ``max_pages`` 仍有余页、已声明分页未结束却返回空页、后续页请求失败、
        总页数缺失/非法/中途变化等, 一律落进 ``termination`` / ``total`` 事实;
        只有 ``termination="total_boundary"`` 才是走到了上游声明末页。页数上限截断 /
        越界空页 / 总页数未知时**已抓到的真实数据照常返回** (不清空、不无限加页),
        但消费方不得据非空结果判窗口完成; 后续页请求失败与总页数矛盾两种形态按既有
        约定上抛异常 (异常传播时本次列表不返回, 已抓事实由 ``last_coverage`` 收据保留,
        既有已入库文档不清空, 由下次重跑补齐)。
        """
        # 收尾请求失败时 _fetch_single_window 可能没有任何已请求页，不能让上一次
        # 成功窗口的收据残留并被直接调用者误认为本次事实。
        self.last_coverage = None
        end = until or _dt.datetime.now(CN_TZ).date()
        if since > end:
            raise ValueError(f"公告请求窗口倒置: {since} > {end}")
        out, coverage = self._fetch_adaptive(since, end, category=category)
        self.last_coverage = coverage
        return out

    def _fetch_adaptive(
        self, since: _dt.date, until: _dt.date, *, category: str
    ) -> tuple[list[dict], AnnouncementWindowCoverage]:
        """多日公告窗口超过页数护栏时按日期二分，保持每段完整性收据。"""
        first: dict[str, Any] | None = None
        if since < until:
            first = self._query_page(
                1, f"{since.isoformat()}~{until.isoformat()}", category=category
            )
            total = _declared_total_pages(first)
            if (
                self._max_pages >= _DEFAULT_MAX_PAGES
                and total is not None
                and total > self._max_pages
            ):
                midpoint = since + (until - since) // 2
                left, left_cov = self._fetch_adaptive(since, midpoint, category=category)
                right, right_cov = self._fetch_adaptive(
                    midpoint + _dt.timedelta(days=1), until, category=category
                )
                merged = AnnouncementWindowCoverage(
                    since=since,
                    until=until,
                    pages=left_cov.pages + right_cov.pages,
                    received=left_cov.received + right_cov.received,
                    converted=left_cov.converted + right_cov.converted,
                    skipped=left_cov.skipped + right_cov.skipped,
                    total=(left_cov.total or 0) + (right_cov.total or 0),
                    termination=(
                        "total_boundary"
                        if left_cov.termination == right_cov.termination == "total_boundary"
                        else "page_limit"
                    ),
                )
                return left + right, merged
        return self._fetch_single_window(since, until, category=category, first_payload=first)

    def _fetch_single_window(
        self,
        since: _dt.date,
        until: _dt.date,
        *,
        category: str,
        first_payload: dict[str, Any] | None = None,
    ) -> tuple[list[dict], AnnouncementWindowCoverage]:
        se_date = f"{since.isoformat()}~{until.isoformat()}"
        out: list[dict] = []
        pages = received = converted = skipped = 0
        total: int | None = None
        # 缺省即「页数耗尽」: 未走到上游末页, 消费方不得据其判完整。
        termination = "page_limit"
        try:
            for page in range(1, self._max_pages + 1):
                # 先置「请求失败」: 本页请求抛异常时本事实才是真实终止态 (已抓数据保留)。
                termination = "request_failed"
                payload = (
                    first_payload
                    if page == 1 and first_payload is not None
                    else self._query_page(page, se_date, category=category)
                )
                first_payload = None
                pages += 1
                total_raw = payload.get("totalpages")
                announced = _declared_total_pages(payload)
                if announced is None:
                    # H-104: 字段缺失/为 0/非法时不得静默只抓首页 —— 按未知处理,
                    # 以空页为终止条件继续翻页, 且(未知)不判完整。仅首页告警一次。
                    if page == 1:
                        logger.warning(
                            "巨潮 totalpages 缺失/非法/为零 (page=%d, seDate=%s, raw=%r); "
                            "按未知处理, 以空页终止条件继续翻页且不判完整",
                            page,
                            se_date,
                            total_raw,
                        )
                elif total is not None and announced != total:
                    # 分页期间上游总页数矛盾 → 事实不成立; 保留已抓数据后显式失败。
                    termination = "total_changed"
                    raise ValueError(f"巨潮 totalpages 分页期间变化: {total} -> {announced}")
                else:
                    total = announced
                anns = payload.get("announcements") or []
                if not anns:
                    # 空页终止三分: ① 未声明分页 → 自然结束但完整性不可证 (empty_page);
                    # ② 已到/越过声明末页 → 声明页数已请求完 (末页空, 可能上游多计一页),
                    #    按边界处理 (total_boundary); ③ 声明还有分页却空页 → 矛盾
                    #    (empty_page_premature), 不得当窗口完成。
                    if total is None:
                        termination = "empty_page"
                    elif page >= total:
                        termination = "total_boundary"
                    else:
                        termination = "empty_page_premature"
                    break
                received += len(anns)
                for a in anns:
                    if not isinstance(a, dict):
                        skipped += 1
                        continue
                    rec = self._to_raw(a)
                    if rec is None:
                        skipped += 1
                        continue
                    out.append(rec)
                    converted += 1
                if total is not None and page >= total:
                    termination = "total_boundary"
                    break
                # 本页正常但未到末页: 若循环因页数用尽退出, 事实为「截断」。
                termination = "page_limit"
            if termination == "page_limit":
                logger.warning(
                    "巨潮抓取触达页数上限 %d (seDate=%s); 结果可能截断, 建议缩小 --since 窗口",
                    self._max_pages,
                    se_date,
                )
            coverage = AnnouncementWindowCoverage(
                since, until, pages, received, converted, skipped, total, termination
            )
            return out, coverage
        finally:
            if pages:
                self.last_coverage = AnnouncementWindowCoverage(
                    since, until, pages, received, converted, skipped, total, termination
                )

    def _query_page(self, page: int, se_date: str, *, category: str = "") -> dict:
        data = {
            "pageNum": page,
            "pageSize": self._page_size,
            # 实测: 全市场查询 (不带 stock) 时 column 不分区, 一次即沪深京全量.
            "column": "szse",
            "tabName": "fulltext",
            "seDate": se_date,
            "isHLtitle": "false",  # 关掉标题高亮标签, 拿干净标题
        }
        if category:
            data["category"] = category
        headers = {
            "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
            "X-Requested-With": "XMLHttpRequest",
            "Referer": "https://www.cninfo.com.cn/new/commonUrl?url=disclosure/list/notice",
        }
        result = self._client.post_json(_QUERY_URL, data=data, headers=headers)
        if not isinstance(result, dict):
            raise ValueError(f"巨潮接口返回非 dict: {type(result).__name__}")
        return result

    def _to_raw(self, a: dict[str, Any]) -> dict | None:
        """单条 announcement → 契约 raw dict. 关键字段缺失 → 返回 None 跳过."""
        try:
            sec_code = str(a.get("secCode") or "").strip()
            ann_id = str(a.get("announcementId") or "").strip()
            title = str(a.get("announcementTitle") or "").strip()
            ts = a.get("announcementTime")
            if not sec_code or not ann_id or not title or ts is None:
                return None
            pub_date = _dt.datetime.fromtimestamp(int(ts) / 1000, tz=CN_TZ).date()
        except (ValueError, TypeError, OverflowError, OSError) as e:
            logger.debug("巨潮公告记录跳过 (字段异常): %s", e)
            return None
        adjunct = str(a.get("adjunctUrl") or "").strip()
        # H-119 修复：adjunctUrl 经 urljoin 归一（双斜杠/完整 URL 拼接畸变），
        # 详情 URL 参数 quote 编码（防 `&`/`#` 破坏 doc_id 稳定性与下游消费）。
        pdf_url = urljoin(_STATIC_BASE, adjunct) if adjunct else ""
        # B9-K3 (2026-08-28): url 从详情页口径改为与 akshare 兜底同口径的 canonical
        # 内容指纹 —— 同一公告直连/兜底双形态 url 不同, dedup (url 级) 判重失效
        # 跨形态重复入库。真实详情页 URL 移入 source_url 保留人工核验/追溯
        # (兜底侧 H-103 同款先例)。
        detail_url = (
            f"{_DETAIL_URL}?stockCode={quote(str(sec_code))}&announcementId={quote(str(ann_id))}"
        )
        return {
            "url": announcement_canonical_url(title, pub_date, sec_code),
            "source_url": detail_url,
            "title": title,
            # 列表接口无正文; 真正的 PDF 全文走 announcement_bridge 经 pdf_url 抽取.
            "content": title,
            "publish_date": pub_date.isoformat(),
            "symbols": [sec_code],
            "author": str(a.get("secName") or "").strip(),
            "announcement_type": _classify(title),
            "pdf_url": pdf_url,
        }


__all__ = [
    "AnnouncementWindowCoverage",
    "CninfoAnnouncementFetcher",
    "announcement_canonical_url",
]
