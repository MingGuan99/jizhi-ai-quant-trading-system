"""gov-watch 政务官网政策监视 (信息源扩容 SPEC §7.1) — 首发源 A 线.

设计:
- 配置化站点清单 ``configs/gov_watch_sites.toml`` (站点/栏目/链接正则/
  时间提取/文号正则/PDF 栏目), 一处框架 N 个部委复用; 站点结构变更只改
  toml + 适配器, 不动框架.
- 采集: 列表页抓取 → 条目链接/标题/日期提取 → 与 documents 已有 url
  差分 (幂等) → 仅新条目抓详情正文; PDF 原件落 data/gov_pdfs/<site>/.
- 产出契约与 fetchers_gov 一致: url/title/content/publish_date/symbols/
  author/doc_type(=policy) + published_at; author = 站点机构名 (权威度
  打标依据, 注册表 authority=1.0).
- politeness: 单轮详情抓取上限 (按尝试计数, 见 ``_MAX_DETAIL_PER_RUN``) + 站点
  间最小间隔 + 跨轮已处理备忘; 单站失败记 warning 不炸批.
- 合规: 仅抓公开政务信息, 遵守 robots 与限速.
- 应采条目观测面 (2026-10-15 漏采/时效校准契约 §6): ``expected_sink`` 非 None 时把
  列表页**实际暴露的每条条目** (含被 known/seen/窗口/详情预算挡掉的) 以
  ``collect_expected`` §3.1 dict 形态追加进去; 采集判据/阈值一字不动, 只增观测面。

用法 (run_batch preopen 批):
    docs = fetch_gov_watch(cfg, known_urls, until=today)
"""

from __future__ import annotations

import base64
import datetime as _dt
import hashlib
import json
import logging
import re
import time
from html import unescape
from html.parser import HTMLParser
from pathlib import Path
from typing import Any, Callable
from urllib.parse import quote, urljoin

import httpx

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.collect_expected import (
    PRECISION_DAY,
    PRECISION_MINUTE,
    PRECISION_NONE,
    item_key_from_url,
    make_expected_item,
)

# 文号形态: 国版发〔2026〕3 号 / 国办发〔2026〕1号 / 财关税〔2026〕2 号
# (单权威实现 = attribution._DOC_NO_RE, authority_sources 铁律禁双实现)
# R2-B2: import 上移消 E402 noqa (棘轮 python_noqa 减负)
from my_trader_pkg.intel.attribution import _DOC_NO_RE

logger = logging.getLogger("intel.gov_watch")

_MAX_DETAIL_PER_RUN = 20
_MAX_LIST_PAGES = 20  # 官方动态列表分页护栏，独立于详情尝试预算
_MIN_INTERVAL_SECONDS = 3.0

# 已处理链接备忘 (2026-09-11 治理): 旧口径下 _MAX_DETAIL_PER_RUN 只统计**成功
# 建档**的条目 —— 列表页若是目录/聚合型 (链接取回 200 但解析不出日期、超 30 天
# 窗、或 403/412 反爬), 计数永不增长, 单轮会对整页链接逐个重试 (每个还吃
# _MIN_INTERVAL_SECONDS 礼貌间隔)。09-09 起 gov_central 的 xxgk 目录页命中该
# 形态: preopen 批从 ~1 分钟涨到 76 分钟 (单轮 ~1000 次请求), 回放链以
# live=True 复跑同一批 → 池序列重建 1800s 超时, 池序列自 09-08 起断档。
# 备忘仅记录解析成功的非文章/越窗链接，避免目录型列表原地遍历。
# 有效文稿以 documents known_urls 为建档权威；详情异常下轮有界重试。
# 旧全部尝试缓存退出活读取，原文件保留作证据；新缓存可从列表重建。
_SEEN_TTL_DAYS = 7
_SEEN_MAX_ENTRIES = 20000
_SEEN_FILE = "gov_watch_discarded.json"

#: 应采条目 source_id 兜底 (site 配置缺 site_id 时)。与落库链
#: ``run_batch._land_gov_watch`` 的 ``raw.pop("site_id","") or "gov_ncac"`` 同值 ——
#: 观测面的 source_id 必须与 insert_document 写入的 source_id 一致 (契约 §6)。
_SOURCE_ID_FALLBACK = "gov_ncac"

# 详情页正文候选段 (去 script/style 后按行长过滤)
_TAG_RE = re.compile(r"<[^>]+>")
_SCRIPT_RE = re.compile(r"<(script|style)[\s\S]*?</\1>", re.IGNORECASE)


def _parse_time(s: str) -> _dt.datetime | None:
    """「YYYY-MM-DD[ HH:MM[:SS]]」→ 北京时区 datetime; 解析失败 None."""
    if not s:
        return None
    m = re.search(r"(\d{4}-\d{2}-\d{2})(?:[ T](\d{2}:\d{2}(?::\d{2})?))?", s)
    if not m:
        return None
    date_part = m.group(1)
    time_part = m.group(2) or "00:00"
    try:
        return _dt.datetime.strptime(f"{date_part} {time_part}", "%Y-%m-%d %H:%M").replace(
            tzinfo=CN_TZ
        )
    except ValueError:
        try:
            return _dt.datetime.strptime(f"{date_part} {time_part}", "%Y-%m-%d %H:%M:%S").replace(
                tzinfo=CN_TZ
            )
        except ValueError:
            return None


def _time_precision_of(raw: str) -> str:
    """列表页时间**原文** → 时间三档 (契约 §2): 有时分 ⇒ minute; 只给日期 ⇒ day; 无 ⇒ none.

    必须读原文而不是 ``_parse_time`` 的结果: 后者对「只有日期」的输入补 ``00:00``,
    读解析结果会把 day 档冒充成 minute (契约 §6 禁则 —— 伪造源侧时分)。
    """
    if not isinstance(raw, str) or not raw.strip():
        return PRECISION_NONE
    if re.search(r"\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}", raw):
        return PRECISION_MINUTE
    if re.search(r"\d{4}-\d{2}-\d{2}", raw):
        return PRECISION_DAY
    return PRECISION_NONE


def _sink_writer(
    sink: list[dict[str, Any]] | None,
    *,
    source_id: str,
    biz_date: _dt.date,
    observed_at: str,
) -> Callable[..., None] | None:
    """构造应采条目写入闭包; ``sink is None`` ⇒ 返回 None (调用方全程空转).

    ``listed_at`` 为空 (源侧无时间) 时**必须**同时给出 ``observed_at`` (CN ISO) ——
    契约 §2: 该行否则在任何统计窗内都定位不到, 属「观测面静默丢失」而非「无漏采」。
    观测时刻取**墙钟** (同 ``fetchers_xinhua`` 的采集时刻口径, 与 ``raw_archive``
    一致): 它是「我们何时看的」这一事实, 不得由业务日推算或被测试冻结钟改写。
    单条非法 (ValueError) 只记 warning 并跳过, 绝不影响采集主链。
    """
    if sink is None:
        return None

    def write(
        url: str,
        title: str,
        listed_at: str,
        precision: str,
        *,
        eligible: bool,
        note: str = "",
        extra: dict[str, Any] | None = None,
    ) -> None:
        try:
            item = make_expected_item(
                biz_date=biz_date,
                source_id=source_id,
                item_key=item_key_from_url(url),
                title=title,
                listed_at=listed_at,
                time_precision=precision,
                observed_at=observed_at,
                eligible=eligible,
                note=note,
                extra=extra or {},
            )
        except ValueError as e:
            logger.warning("gov_watch 应采条目记录跳过 (%s): %s", str(url)[:120], e)
            return
        sink.append(item)

    return write


def _extract_links(html: str, link_re: str) -> list[tuple[str, str]]:
    """正则提取 (href, 锚文本) 对; 去重保序."""
    out: list[tuple[str, str]] = []
    seen: set[str] = set()
    for m in re.finditer(link_re, html, re.IGNORECASE):
        groups = m.groupdict() or {}
        href = groups.get("href") or (m.group(1) if m.groups() else "")
        text = groups.get("text") or (m.group(2) if len(m.groups()) >= 2 else "")
        if not href or href in seen:
            continue
        seen.add(href)
        out.append((href, (text or "").strip()))
    return out


class _PolicyBody(HTMLParser):
    """中国政府网真实 UCAP-CONTENT 正文容器，保留短段落及末条。"""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.depth = 0
        self.skip = 0
        self.parts: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "div" and (self.depth or dict(attrs).get("id") == "UCAP-CONTENT"):
            self.depth += 1
        if self.depth:
            if tag in {"script", "style"}:
                self.skip += 1
            if tag in {"p", "br", "div", "h1", "h2", "h3"}:
                self.parts.append("\n")

    def handle_endtag(self, tag: str) -> None:
        if self.depth:
            if tag in {"script", "style"}:
                self.skip = max(0, self.skip - 1)
            if tag in {"p", "div", "h1", "h2", "h3"}:
                self.parts.append("\n")
            if tag == "div":
                self.depth -= 1

    def handle_data(self, data: str) -> None:
        if self.depth and not self.skip:
            self.parts.append(data)


def _strip_html(html: str) -> str:
    if re.search(r'id=["\']UCAP-CONTENT["\']', html):
        parser = _PolicyBody()
        parser.feed(html)
        return "\n".join(
            line.strip() for line in "".join(parser.parts).splitlines() if line.strip()
        )
    html = _SCRIPT_RE.sub(" ", html)
    text = _TAG_RE.sub("\n", html)
    lines = [ln.strip() for ln in text.split("\n") if len(ln.strip()) >= 10]
    return "\n".join(lines)


def _make_abs(base: str, href: str) -> str:
    url = urljoin(base, href)
    # 财政部分站仍发布大量 http 绝对链接；其明文入口常被网关 403，
    # 同一公开文章应优先尝试 HTTPS。仅升级 mof.gov.cn，避免改变其它站点语义。
    return _canonicalize_url(url)


def _canonicalize_url(url: str) -> str:
    """统一财政部文章的 scheme，兼容历史 http known/seen 记录。"""
    if url.lower().startswith("http://"):
        host = url.split("/", 3)[2].lower().split(":", 1)[0]
        if host == "mof.gov.cn" or host.endswith(".mof.gov.cn"):
            url = "https://" + url[len("http://") :]
    return url


def _listing_entries(
    html: str, link_re: str, site_id: str
) -> list[tuple[str, str, _dt.datetime | None, str]]:
    """版权局只取实际通知列表及列表发布日期；导航不占详情预算。

    第 4 元 = 时间精度档 (读**原文**判定, 见 :func:`_time_precision_of`; 只有日期 ⇒
    ``day``, 有时分 ⇒ ``minute``, 无条件可用 ⇒ ``none``)。
    """
    if site_id == "gov_ncac":
        block = re.search(r'<ul[^>]+class="m2newsList"[^>]*>([\s\S]*?)</ul>', html)
        if block is None:
            raise ValueError("版权局通知列表结构无效")
        entries: list[tuple[str, str, _dt.datetime | None, str]] = []
        for row in re.findall(r"<li\b[^>]*>([\s\S]*?)</li>", block.group(1)):
            links = _extract_links(row, link_re)
            if not links:
                continue
            span = re.search(r"<span\b[^>]*>([\s\S]*?)</span>", row)
            raw_time = span.group(1) if span else ""
            published = _parse_time(raw_time)
            if published is None:
                raise ValueError("版权局通知列表发布日期无效")
            precision = _time_precision_of(raw_time)
            entries.extend((href, title, published, precision) for href, title in links)
        return sorted(
            entries,
            key=lambda item: item[2] or _dt.datetime.min.replace(tzinfo=CN_TZ),
            reverse=True,
        )
    entries = []
    for href, title in _extract_links(html, link_re):
        published_at: _dt.datetime | None = None
        precision = PRECISION_NONE
        if site_id == "gov_mof":
            # 财政部列表页日期常只编码在文章 URL，锚文本没有日期；先解析 URL
            # 日期，才能在详情请求前淘汰陈旧/持续 403 的历史子站文章。
            match = re.search(r"/t(\d{8})_\d+\.html?", href, re.IGNORECASE)
            if match:
                compact = match.group(1)
                iso_date = f"{compact[:4]}-{compact[4:6]}-{compact[6:]}"
                published_at = _parse_time(iso_date)
                precision = _time_precision_of(iso_date)
        entries.append((href, title, published_at, precision))
    return entries


def _central_entries(
    html: str,
    until: _dt.date,
    known_urls: set[str],
    seen: dict[str, str] | None,
    *,
    write: Callable[..., None] | None = None,
) -> list[tuple[str, str, _dt.datetime | None, str]]:
    """复用官网内联 queryList 协议，静态页不含政策列表，错误不退回历史导航。

    ``write`` 非 None 时把**本页实际暴露**的行 (含被 known/seen/窗口/详情预算挡掉的)
    逐个记入应采 sink —— 这些行在原实现里直接 ``continue``/``return``, 在观测面上
    完全不可见, 正是漏采度量的主要盲区 (2026-10-15 契约 §6)。采集判据/顺序一字未改。
    """
    from cryptography.hazmat.primitives.asymmetric.padding import PKCS1v15
    from cryptography.hazmat.primitives.asymmetric.rsa import RSAPublicKey
    from cryptography.hazmat.primitives.serialization import load_der_public_key

    def variable(name: str) -> str:
        match = re.search(r"var\s+" + name + r'\s*=\s*"([^"]+)"', html)
        if match is None:
            raise ValueError(f"政务官网列表参数缺失: {name}")
        return match.group(1)

    def record(url: str, title: str, raw_time: str, reason: str) -> None:
        """记一条**暴露但未落库**的页内行 (write 为 None 时空转, 不改判据)."""
        if write is None:
            return
        published = _parse_time(raw_time)
        write(
            url,
            title.strip(),
            published.isoformat() if published is not None else "",
            _time_precision_of(raw_time) if published is not None else PRECISION_NONE,
            eligible=False,
            note=reason,
        )

    def record_tail(rows: list[Any], reason: str) -> None:
        """页内剩余行记入应采 (未抓详情); 只做安全提取, 非法行跳过不炸采集."""
        if write is None:
            return
        for row in rows:
            if not isinstance(row, dict):
                continue
            href, title = row.get("pub_url"), row.get("maintitle")
            if not isinstance(href, str) or not href.strip() or not isinstance(title, str):
                continue
            record(href, title, str(row.get("publish_time") or ""), reason)

    key = load_der_public_key(base64.b64decode(variable("publicKey")))
    if not isinstance(key, RSAPublicKey):
        raise ValueError("政务官网列表公钥类型无效")
    encrypted = base64.b64encode(
        key.encrypt(variable("athenaAppKey").encode(), PKCS1v15())
    ).decode()
    headers = {
        "athenaAppKey": quote(encrypted, safe="~()*!.'"),
        "athenaAppName": quote(variable("athenaAppName"), safe="~()*!.'"),
        "User-Agent": "Mozilla/5.0",
    }
    gateway = "https://sousuoht.www.gov.cn/athena/forward/"
    entries: list[tuple[str, str, _dt.datetime | None, str]] = []
    previous: _dt.datetime | None = None

    def payload(response: httpx.Response) -> dict[str, Any]:
        response.raise_for_status()
        value = response.json()
        if isinstance(value, str):
            value = json.loads(value)
        if not isinstance(value, dict) or value.get("resultCode", {}).get("code") != 200:
            raise ValueError("政务官网列表服务返回失败")
        result = value.get("result")
        if not isinstance(result, dict):
            raise ValueError("政务官网列表响应结构无效")
        return result

    with httpx.Client(headers=headers, timeout=20, follow_redirects=True) as client:
        code = payload(
            client.get(
                gateway + "DA2FE8C6CAD0EEBC5F97F7E3F3633A7188DAA40373EEA0E4024A081201F4D546",
                params={"thirdPartyName": "hycloud", "thirdPartyTenantId": 8},
            )
        ).get("data")
        if not isinstance(code, str) or not code:
            raise ValueError("政务官网列表握手失败")
        for page in range(1, _MAX_LIST_PAGES + 1):
            result = payload(
                client.post(
                    gateway + "486B5ABFBAD0FF5743F5E82E007EF04DDD6388E7989E9EC9CC7B84917AC81A5F",
                    json={
                        "code": code,
                        "thirdPartyCode": "thirdparty_code_107",
                        "thirdPartyTableId": 30,
                        "resultFields": ["pub_url", "maintitle", "fwzh", "cwrq", "publish_time"],
                        "trackTotalHits": "true",
                        "searchFields": [{"fieldName": "", "searchWord": ""}],
                        "isPreciseSearch": 0,
                        "sorts": [{"sortField": "publish_time", "sortOrder": "DESC"}],
                        "childrenInfoIds": [],
                        "pageSize": 10,
                        "pageNo": page,
                    },
                )
            )
            data = result.get("data")
            if not isinstance(data, dict) or not isinstance(data.get("list"), list):
                raise ValueError("政务官网政策列表结构无效")
            rows = data["list"]
            pager = data.get("pager")
            if not isinstance(pager, dict) or pager.get("pageNo") != page:
                raise ValueError("政务官网政策分页无效")
            page_count = pager.get("pageCount")
            if not isinstance(page_count, int) or page_count < 0:
                raise ValueError("政务官网政策页数无效")
            if not rows:
                if pager.get("total", 0) != 0:
                    raise ValueError("政务官网政策空列表与总数矛盾")
                return entries
            for index, row in enumerate(rows):
                if not isinstance(row, dict):
                    raise ValueError("政务官网政策条目无效")
                raw_time = str(row.get("publish_time") or "")
                published = _parse_time(raw_time)
                href, title = row.get("pub_url"), row.get("maintitle")
                if (
                    published is None
                    or not isinstance(href, str)
                    or not href.startswith("https://www.gov.cn/")
                    or not isinstance(title, str)
                    or not title.strip()
                ):
                    raise ValueError("政务官网政策日期或链接无效")
                if previous is not None and published > previous:
                    raise ValueError("政务官网政策日期未倒序")
                previous = published
                precision = _time_precision_of(raw_time)
                if published.date() < until - _dt.timedelta(days=30):
                    # 越窗下界: 日期倒序 ⇒ 本行与页内其余行全部越窗。原实现直接
                    # return, 这些**已暴露在 API 响应里**的行因而从未进入观测面。
                    record_tail(rows[index:], "filtered:window")
                    return entries
                if published.date() > until:
                    record(href, title, raw_time, "filtered:window")
                    continue
                if href in known_urls:
                    record(href, title, raw_time, "filtered:known")
                    continue
                if seen is not None and href in seen:
                    record(href, title, raw_time, "filtered:seen")
                    continue
                entries.append((href, title, published, precision))
                if len(entries) >= _MAX_DETAIL_PER_RUN:
                    # 详情预算封顶: 原实现直接 return; 本页剩余行「已暴露但未抓」
                    record_tail(rows[index + 1 :], "filtered:budget")
                    return entries
            if page >= page_count:
                return entries
        raise ValueError("政务官网列表超过分页护栏，未遍历至收窗边界")


def _load_seen(data_dir: Path) -> dict[str, str]:
    """已处理链接备忘 {url: 最后处理时刻 ISO}; 缺失/损坏按空 (只降级)."""
    try:
        raw = json.loads((data_dir / _SEEN_FILE).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    if not isinstance(raw, dict):
        return {}
    return {str(k): str(v) for k, v in raw.items()}


def _save_seen(data_dir: Path, seen: dict[str, str]) -> int:
    """落盘备忘并裁剪 (TTL 过期 + 超量按时间新→旧截断); 写失败只降级不炸批."""
    cutoff = (_dt.datetime.now(tz=CN_TZ) - _dt.timedelta(days=_SEEN_TTL_DAYS)).isoformat()
    fresh = {u: t for u, t in seen.items() if t >= cutoff}
    if len(fresh) > _SEEN_MAX_ENTRIES:
        newest = sorted(fresh.items(), key=lambda kv: kv[1], reverse=True)
        fresh = dict(newest[:_SEEN_MAX_ENTRIES])
    try:
        from my_trader_pkg.common.atomic_io import atomic_write_json

        # R3-14 修复 (2026-09-14, 三轮审计 S2): 原为对最终路径的裸 ``write_text``
        # **截断写** —— 「已截断、未写完」区间被杀/磁盘满即把上一版完整备忘变成
        # 半截 JSON, 而本文件是 preopen 批与 gov_watch 批**两进程共用**的跨轮水位
        # (无互斥, 后写者整文件覆盖先写者), 截断写会把先写者已落盘的进展一并毁掉。
        # 改走同域既有原子写 (同目录 tmp + os.replace, 落盘参数与原 write_text
        # 完全一致)。「整轮末落盘 + 跨进程 RMW」两个面由 _MAX_DETAIL_PER_RUN=20
        # 封顶(审计 F6 收窄), 本批不扩面。
        atomic_write_json(data_dir / _SEEN_FILE, fresh)
    except OSError:
        logger.warning("gov_watch 链接备忘写入失败 (%s), 本轮不持久化", data_dir / _SEEN_FILE)
    return len(fresh)


def fetch_site(
    site: dict[str, Any],
    until: _dt.date,
    *,
    known_urls: set[str] | None = None,
    pdf_dir: Path | None = None,
    seen: dict[str, str] | None = None,
    expected_sink: list[dict[str, Any]] | None = None,
) -> tuple[list[dict[str, Any]], bool]:
    """单站一轮巡检. 返回 (文档列表, ok). 异常降级返回空列表+False.

    差分: ``known_urls`` (已建档) 与 ``seen`` (TTL 内已判定无效) 之外的条目抓详情,
    按列表页时间序最新优先; 详情抓取上限 ``_MAX_DETAIL_PER_RUN`` **按尝试计数**
    (成功/失败/丢弃一律计数, 2026-09-11 治理: 旧口径只数成功, 目录型列表页可让
    单轮无界重试拖垮 preopen 批)。``seen`` 传入时原地仅记录非文章/越窗链接,
    调用方负责落盘 (见 ``_save_seen``)。

    ``expected_sink`` 非 None 时, 把列表页**实际暴露的每条条目** (含被 known_urls /
    seen / 窗口 / 详情预算挡掉的) 以 ``collect_expected`` §3.1 dict 追加进去 (契约 §6):
    ``eligible`` = 本可进详情抓取, ``note`` = 过滤原因; 定位时间按源侧真实时间精度
    落 minute/day, 无时间时 listed_at 留空但**必填** observed_at (否则观测面丢行)。
    为 None 时行为与本改动前逐字一致 (不构造任何应采记录)。
    """
    known_urls = {_canonicalize_url(str(url)) for url in (known_urls or set())}
    if seen is not None:
        # 备忘录可能由旧版本写入 http；比较前归一化键，避免升级 scheme 后
        # 同一文章重新抓取并再次落库。原地迁移便于本轮收尾时把旧键清掉。
        for old_url in list(seen):
            canonical = _canonicalize_url(str(old_url))
            if canonical != old_url:
                seen[canonical] = seen.pop(old_url)
    site_id = str(site.get("site_id") or "")
    listing_url = str(site.get("listing_url") or "")
    link_re = str(site.get("link_pattern") or r'<a[^>]+href="([^"]+)"[^>]*>([^<]*)</a>')
    # 观测面 source_id 必须 == 落库 source_id: ``_land_gov_watch`` 取 doc["site_id"]
    # (缺省 gov_ncac) 后经 ``_process_news(source_id=...)`` 直取 ⇒ site_id 即 source_id;
    # 配置两站的 site_id 与注册表 SOURCES 键同值 (回归钉 := 本批新测试)。
    write = _sink_writer(
        expected_sink,
        source_id=site_id or _SOURCE_ID_FALLBACK,
        biz_date=until,
        observed_at=_dt.datetime.now(tz=CN_TZ).isoformat(timespec="seconds"),
    )

    def note(url: str, title: str, listed_at: str, precision: str, reason: str) -> None:
        """记一条**被过滤**的暴露条目 (write 为 None 时空转, 采集判据不变)."""
        if write is None:
            return
        write(url, title, listed_at, precision, eligible=False, note=reason)

    ok = False
    try:
        resp = httpx.get(
            listing_url,
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=20,
            follow_redirects=True,
        )
        resp.raise_for_status()
        html = resp.text
        ok = True
    except Exception as e:
        logger.warning("gov_watch %s 列表页失败: %s", site_id, e)
        return [], False
    out: list[dict[str, Any]] = []
    attempted = 0
    last_call = 0.0
    try:
        if site_id == "gov_central":
            if not re.search(r'<tbody[^>]+id=["\']xxgkzn_list_tbody_ID["\']', html):
                raise ValueError("政务官网正式政策列表容器缺失")
            entries = _central_entries(html, until, known_urls, seen, write=write)
        else:
            entries = _listing_entries(html, link_re, site_id)
    except Exception as e:
        logger.warning("gov_watch %s 政策列表失败: %s", site_id, e)
        return [], False
    for href, text, listed_at, precision in entries:
        # 暴露条目的定位时间: 有时分 ⇒ 真实时分; 只有日期 ⇒ 该日 00:00:00+08:00
        # (``_parse_time`` 对无时分输入即补当日零点, 精度档另由原文判定); 无 ⇒ ''+none。
        listed_iso = listed_at.isoformat() if listed_at is not None else ""
        title = (text or "").strip()
        if href.strip().lower().startswith(("javascript:", "mailto:", "tel:", "#")):
            # 伪链接先滤 (_make_abs 会把 javascript:void 拼成畸形 https URL,
            # 事后过滤无效 —— 2026-09-11 实证 gov_central 目录页含此类锚点);
            # 观测面仍如实记为「暴露但解析不成可抓条目」(item_key 用原 href,
            # 保持「伪链接不参与 _make_abs」的既有纪律)。
            note(href.strip(), title, listed_iso, precision, "filtered:parse")
            continue
        url = _make_abs(listing_url, href)
        if not url.lower().startswith(("http://", "https://")):
            note(url, title, listed_iso, precision, "filtered:parse")
            continue  # 兜底: 非 http(s) 目标不发请求
        if url in known_urls:
            note(url, title, listed_iso, precision, "filtered:known")
            continue
        if seen is not None and url in seen:
            note(url, title, listed_iso, precision, "filtered:seen")
            continue  # TTL 内已判定无效 —— 增量推进, 不重复消耗上限
        if listed_at is not None and (
            listed_at.date() > until or listed_at.date() < until - _dt.timedelta(days=30)
        ):
            note(url, title, listed_iso, precision, "filtered:window")
            continue
        if attempted >= _MAX_DETAIL_PER_RUN:
            note(url, title, listed_iso, precision, "filtered:budget")
            if write is None:
                # 无观测需求 ⇒ 与原实现的 break 逐字等价 (不再遍历剩余条目)
                break
            continue
        attempted += 1
        if write is not None:
            # eligible = 本次真的进了详情抓取 (抓到与否由 documents 面体现)
            write(url, title, listed_iso, precision, eligible=True, note="")
        # politeness: 详情请求最小间隔
        wait = _MIN_INTERVAL_SECONDS - (time.monotonic() - last_call)
        if wait > 0:
            time.sleep(wait)
        last_call = time.monotonic()
        try:
            dresp = httpx.get(
                url, headers={"User-Agent": "Mozilla/5.0"}, timeout=20, follow_redirects=True
            )
            dresp.raise_for_status()
            dhtml = dresp.text
        except Exception as e:
            logger.warning("gov_watch %s 详情页失败 %s: %s", site_id, url[:120], e)
            ok = False
            continue
        formal_policy = site_id == "gov_central" and listed_at is not None
        if formal_policy and not re.search(r'id=["\']UCAP-CONTENT["\']', dhtml):
            logger.warning("gov_watch %s 正式政策正文容器缺失 %s", site_id, url[:120])
            ok = False
            continue
        body = _strip_html(dhtml)
        if not body:
            if formal_policy:
                logger.warning("gov_watch %s 正式政策正文为空 %s", site_id, url[:120])
                ok = False
                continue
            if seen is not None:
                seen[url] = _dt.datetime.now(tz=CN_TZ).isoformat()
            continue
        if site_id == "gov_central" and "UCAP-CONTENT" in dhtml:
            page_title = re.search(r"<title[^>]*>([^<]+)</title>", dhtml, re.IGNORECASE)
            if page_title:
                title = unescape(page_title.group(1)).split("_", 1)[0].strip()
        if not title:
            m = re.search(r"<title[^>]*>([^<]+)</title>", dhtml, re.IGNORECASE)
            title = (m.group(1) if m else href.rsplit("/", 1)[-1]).strip()[:100]
        # 发布日期: 优先列表页时间信息, 缺失时正文内日期兜底
        pub = listed_at
        if site_id == "gov_central":
            meta = re.search(
                r'<meta\s+name=["\']firstpublishedtime["\']\s+content=["\']([^"\']+)',
                dhtml,
                re.IGNORECASE,
            )
            if meta:
                raw_time = meta.group(1)
                pub = _parse_time(raw_time[:10] + " " + raw_time[11:])
        pub = pub or _parse_time(dhtml)
        if pub is None or pub.date() > until or pub.date() < until - _dt.timedelta(days=30):
            if seen is not None:
                seen[url] = _dt.datetime.now(tz=CN_TZ).isoformat()
            continue  # 防首次上线全历史翻页 (只收近 30 天首发/重发)
        doc_no = _DOC_NO_RE.search(f"{title}\n{body[:500]}")
        content = body
        if doc_no:
            content = f"[文号] {doc_no.group(0)}\n{body}"
        # PDF 原件落盘 (只当详情页含 .pdf 链接时下载; 失败不阻断)
        pdf_path = ""
        if pdf_dir is not None:
            pdf_href = re.search(r'href="([^"]+\.pdf)"', dhtml, re.IGNORECASE)
            if pdf_href:
                pdf_path = str(_download_pdf(pdf_dir, site_id, url, pdf_href.group(1)))
        doc = {
            "url": url[:300],
            "title": title[:100],
            "content": content,
            "publish_date": pub.date().isoformat(),
            "published_at": pub.isoformat(),
            "symbols": [],
            "author": str(site.get("agency") or site_id),
            "doc_type": "policy",
            "site_id": site_id,
        }
        if pdf_path:
            doc["pdf_path"] = pdf_path
        out.append(doc)
    return out, ok


def _download_pdf(pdf_dir: Path, site_id: str, page_url: str, pdf_href: str) -> Path:
    """PDF 原件落 data/gov_pdfs/<site_id>/<doc_id>.pdf; 失败返回占位空路径."""
    pdf_dir.mkdir(parents=True, exist_ok=True)
    doc_key = hashlib.sha256(page_url.encode()).hexdigest()[:16]
    target = pdf_dir / site_id / f"{doc_key}.pdf"
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        return target
    try:
        resp = httpx.get(_make_abs(page_url, pdf_href), timeout=30, follow_redirects=True)
        if resp.status_code == 200 and len(resp.content) > 1000:
            tmp = target.with_suffix(".part")
            tmp.write_bytes(resp.content)
            tmp.replace(target)
    except Exception as e:
        logger.warning("gov_watch PDF 下载失败 %s: %s", pdf_href[:100], e)
    return target if target.exists() else Path("")


def _load_sites() -> list[dict[str, Any]]:
    """读取 configs/gov_watch_sites.toml 的站点清单 (唯一配置入口)."""
    import tomllib

    sites_path = Path(__file__).resolve().parents[2] / "configs" / "gov_watch_sites.toml"
    try:
        with sites_path.open("rb") as f:
            sites = tomllib.load(f).get("site", [])
    except Exception as e:
        # R3-21: 读失败必须上抛, 不能静默零站点 (调用方记 gov_watch_error)。
        raise RuntimeError(f"gov_watch 站点配置读取失败: {e}") from e
    if not sites:
        raise RuntimeError("gov_watch 站点清单为空 (configs/gov_watch_sites.toml)")
    return sites


def site_config(site_id: str) -> dict[str, Any]:
    """按 site_id 取单站配置 (回补近窗重扫复用, 不复制站点定义)."""
    for site in _load_sites():
        if str(site.get("site_id") or "") == site_id:
            return site
    raise RuntimeError(f"gov_watch 站点配置缺少 {site_id}")


def fetch_site_window(
    site_id: str,
    since: _dt.date,
    until: _dt.date,
    notes: list[str] | None = None,
) -> list[dict[str, Any]]:
    """gov-watch 单站 L2 回补 (2026-11-23): 近窗重扫 30 天 + 发布日过滤.

    站点只有「当前列表页/20 页分页」可回看 ~30 天, 无法按任意历史日寻址;
    因此以 today 拉当前列表再裁到 ``[since, until]``。超 30 天显式拒绝;
    列表页未覆盖窗口时进 notes 染红, 不冒充完整回补。
    """
    from my_trader_pkg.common.tz_utils import now_cn

    today = now_cn().date()
    if since < today - _dt.timedelta(days=30):
        raise RuntimeError(
            f"{site_id} 回补窗口起点 {since} 早于站点近窗重扫深度 (30 自然日) —— "
            "gov-watch 单列表页/分页 API 无法按任意历史日重抓, 拒绝回补"
        )
    docs, site_ok = fetch_site(site_config(site_id), today, known_urls=set())
    if not site_ok and notes is not None:
        notes.append(f"{site_id} 站点本轮巡检失败, 近窗重扫不完整"[:160])
    filtered: list[dict[str, Any]] = []
    bad = 0
    for doc in docs:
        raw = str(doc.get("publish_date") or "")[:10]
        try:
            pub = _dt.date.fromisoformat(raw)
        except ValueError:
            bad += 1
            continue
        if since <= pub <= until:
            filtered.append(doc)
    if bad:
        logger.warning("%s 近窗重扫 %d 条 publish_date 不可解析, 已跳过", site_id, bad)
    if not filtered and notes is not None:
        notes.append(
            f"{site_id} 近窗重扫未取到 {since}~{until} 条目 —— 列表页深度不足或"
            "当日确实无发布, 非「已完整回补」"[:160]
        )
    return filtered


def fetch_gov_watch(
    cfg: Any,
    known_urls: set[str] | None,
    until: _dt.date,
    *,
    expected_sink: list[dict[str, Any]] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, bool]]:
    """全站点一轮巡检: 站点清单 = configs/gov_watch_sites.toml.

    返回 (文档列表, {site_id: ok}); 单站失败只降级, 不炸整轮.
    跨轮增量: 已处理链接备忘落 ``cfg.data_dir/gov_watch_discarded.json`` (见常量注释)。

    ``expected_sink`` 透传给 :func:`fetch_site` (2026-10-15 应采条目观测面, 契约 §6);
    为 None 时**不传该关键字** —— 既有 ``fetch_site`` 替身 (只声明原 3 个可选关键字)
    行为逐字不变。
    """
    sites = _load_sites()
    seen = _load_seen(cfg.data_dir)
    docs: list[dict[str, Any]] = []
    health: dict[str, bool] = {}
    for site in sites:
        site_kwargs: dict[str, Any] = {
            "known_urls": known_urls,
            "pdf_dir": cfg.data_dir / "gov_pdfs",
            "seen": seen,
        }
        if expected_sink is not None:
            site_kwargs["expected_sink"] = expected_sink
        site_docs, ok = fetch_site(site, until, **site_kwargs)
        docs.extend(site_docs)
        health[str(site.get("site_id") or "")] = ok
    n_seen = _save_seen(cfg.data_dir, seen)
    logger.info("gov_watch 一轮完成: 文档 %d, 站点 %d, 备忘 %d 条", len(docs), len(health), n_seen)
    return docs, health


__all__ = ["fetch_gov_watch", "fetch_site", "fetch_site_window", "site_config"]
