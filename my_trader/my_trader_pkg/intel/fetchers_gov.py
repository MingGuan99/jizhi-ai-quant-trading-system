"""政府/部委新闻采集 — 新闻联播文字稿 + 部委快讯滚动流 (政策头条通道).

数据源实测 (2026-08-19 探针):
- 新闻联播文字稿 ``akshare.news_cctv(date=YYYYMMDD)``: 每日期 10-15 条
  (date/title/content), **历史日期可回溯** (8-11~8-17 全命中) —— 回放
  复盘可用, 财联社历史 404 的盲区由此闭合; 权威度最高 (央媒定调).
- 同花顺全球快讯 ``akshare.stock_info_global_ths()``: 滚动 20 条
  (标题/内容/发布时间/链接), 部委动态日常载体; 无历史.
- 新浪全球快讯 ``akshare.stock_info_global_sina()``: 滚动 20 条
  (时间/内容), 同无历史.
- 金十数据 ``www.jin10.com/flash_newest.js``: JSONP 数组 50 条, 含官方
  「重要」标记 (important 字段, 编辑人工标定重磅快讯) —— 重要度信号
  直接喂 news_impact 打分.
- 华尔街见闻 ``api-one.wallstcn.com/apiv1/content/lives``: 全球快讯流
  (global-channel), 200 直连可用.
- 财联社直连/akshare 兜底均 404 (已有记录); gov.cn 搜索 API 405 —— 不接入.

产出契约与 fetchers_phase2 一致: ``url/title/content/publish_date/
symbols/author`` + 顶层 ``doc_type``; author 即权威度打标依据
(新闻联播=1.0 / 金十=0.8 / 华尔街见闻=0.8 / 同花顺=0.7 / 新浪=0.7,
见 news_impact).

DSH 边界: 确定性 ETL (按日拉取/字段归一), DSH 无拟合点, 自研.
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import logging
import marshal
import re
from importlib.metadata import version
from types import FunctionType
from typing import Any
from urllib.parse import urlparse

from my_trader_pkg.common.tz_utils import CN_TZ

logger = logging.getLogger("intel.fetchers_gov")

# gov_flash 聚合水位必须同时取得这四条抓取腿的完整窗口证据。
GOV_FLASH_SOURCE_IDS = frozenset({"ths_flash", "sina", "jin10", "wscn"})

# ---- 能力深度常量 (2026-11-20 实测修正; 注册表 note 与回补分支的唯一数值来源) ----
# 新闻联播: akshare news_cctv(date) 下限 ≈2016 —— 2016-11-10 实测取到 14 条,
# 2015-11-10 为 0 (报告 §5/§4.6; 旧声明只说「历史可回溯」无下限, 易被误读成可回
# 到更早)。
CCTV_REACH_FLOOR = _dt.date(2016, 1, 1)
# 同花顺 7x24: page 翻页实测上限 150 页 ≈ 30 天 (page150 → 2026-10-21 仍有数据,
# page151/200/250/300/350/400/450 全空, ≈15,000 条)。**旧注 20 天偏低** (报告 §4.6)。
THS_FLASH_REACH_DAYS = 30
# 华尔街见闻 lives: 并非「无历史」—— 实测可达 ≈5.5 个月 (2026-06-10 有 30 条,
# 2026-05-10 为 0, 报告 §4.6/§5)。深度仍只够 L2, 不得升 L1。
WSCN_REACH_DAYS = 165

# 联播条目中有信息量的最短标题 (纯口号/片头类过滤)
_MIN_TITLE_LEN = 6


class CctvRows(list[dict[str, Any]]):
    """唯一抓取返回对象：既有文档序列与同次请求覆盖事实。"""

    def __init__(self, since: _dt.date, until: _dt.date) -> None:
        super().__init__()
        self.requested_days = tuple(
            since + _dt.timedelta(days=i) for i in range(max(0, (until - since).days + 1))
        )
        self.covered_days: list[_dt.date] = []
        # 上游把该日页面错标成别日文章的「错配日」: 只记缺口，不算已覆盖，也不拖垮同窗其余日。
        self.mismatch_days: list[_dt.date] = []
        self.errors: list[str] = []
        self.expected_articles: dict[str, int | None] = {}
        self.dependency_version = version("akshare")
        self.fetcher_code_sha256 = ""

    @property
    def complete(self) -> bool:
        """窗口内每个请求日都已结清: 已覆盖，或为带证据的错配缺口日，且无其他错误。

        错配日的错误仍留在 ``errors``（健康备注如实可见），但只影响它自己那一天：
        否则一个永久错配日会让水位停在其前一日，窗口每天重抓同一天、备注一直是旧串。
        """
        settled = {*self.covered_days, *self.mismatch_days}
        gap_prefixes = tuple(f"{d.isoformat()}:" for d in self.mismatch_days)
        other_errors = [e for e in self.errors if not e.startswith(gap_prefixes)]
        return bool(self) and tuple(sorted(settled)) == self.requested_days and not other_errors


class _CctvObservation:
    """观察原包装器的请求和枚举，局部注入而不改第三方全局。"""

    def __init__(self, requests: Any, day: _dt.date, request_timeout: float) -> None:
        self.requests = requests
        self.day = day
        self.request_timeout = request_timeout
        self.enumerations: list[int] = []
        self.article_days: list[_dt.date] = []
        self.errors: list[str] = []

    def get(self, url: str, *args: Any, **kwargs: Any) -> Any:
        try:
            kwargs["timeout"] = self.request_timeout
            response = self.requests.get(url, *args, **kwargs)
            response.raise_for_status()
            # 原 news_cctv 为日索引合成 date 列；真正内容日须核文章响应 URL。
            if "/lm/" not in url:
                parsed = urlparse(response.url)
                match = re.search(r"/(20\d{2})/(\d{2})/(\d{2})/", parsed.path)
                if parsed.hostname not in {"tv.cctv.com", "cctv.cntv.cn"} or match is None:
                    self.errors.append("coverage_unknown:article_date")
                else:
                    payload_day = _dt.date(*(int(x) for x in match.groups()))
                    self.article_days.append(payload_day)
                    if payload_day != self.day:
                        self.errors.append(f"article_date_mismatch:{payload_day}")
            return response
        except Exception as error:
            self.errors.append(f"http_error:{type(error).__name__}:{error}"[:160])
            raise

    def enumerate_articles(self, items: Any, **kwargs: Any) -> Any:
        self.enumerations.append(len(items))
        return items


def _observed_cctv_call(
    fn: Any, day: _dt.date, request_timeout: float
) -> tuple[Any, _CctvObservation]:
    if not isinstance(fn, FunctionType) or "requests" not in fn.__globals__:
        raise RuntimeError("coverage_unknown:news_cctv_function_contract")
    observation = _CctvObservation(fn.__globals__["requests"], day, request_timeout)
    namespace = dict(fn.__globals__)
    namespace.update(requests=observation, tqdm=observation.enumerate_articles)
    observed = FunctionType(fn.__code__, namespace, fn.__name__, fn.__defaults__, fn.__closure__)
    observed.__kwdefaults__ = fn.__kwdefaults__
    return observed(date=day.strftime("%Y%m%d")), observation


def _is_date_mismatch_gap(day_errors: list[str]) -> bool:
    """单日错误全部由「文章日期错配」引起（含随之而来的无有效行）才算可隔离缺口。"""
    kinds = set(day_errors)
    return any(e.startswith("article_date_mismatch") for e in kinds) and all(
        e.startswith("article_date_mismatch") or e == "empty_valid_rows" for e in kinds
    )


def fetch_cctv(since: _dt.date, until: _dt.date, *, request_timeout: float = 30) -> CctvRows:
    """新闻联播文字稿按日拉取 (历史可回溯).

    ``until`` 当天若未播出 (当日批次在 19:30 播出前跑) 返回空属预期,
    不告警; 每日期一次 akshare 调用, 单日失败只记 warning 不炸批.
    """
    import akshare as ak

    out = CctvRows(since, until)
    if isinstance(ak.news_cctv, FunctionType):
        out.fetcher_code_sha256 = hashlib.sha256(marshal.dumps(ak.news_cctv.__code__)).hexdigest()
    d = since
    while d <= until:
        initial_rows = len(out)
        try:
            df, observed = _observed_cctv_call(ak.news_cctv, d, request_timeout)
        except Exception as e:
            logger.warning("联播文字稿采集失败 (%s): %s", d, e)
            out.errors.append(f"{d}:fetch_error:{type(e).__name__}:{e}"[:180])
            d += _dt.timedelta(days=1)
            continue
        expected = observed.enumerations[0] if len(observed.enumerations) == 1 else None
        out.expected_articles[d.isoformat()] = expected
        day_errors = list(observed.errors)
        if expected is None:
            day_errors.append("coverage_unknown:article_enumeration")
        if df is None or df.empty:
            day_errors.append("empty")
            out.errors.extend(f"{d}:{e}" for e in day_errors)
            d += _dt.timedelta(days=1)
            continue
        if expected != len(df) or expected != len(observed.article_days):
            day_errors.append(
                f"partial:expected={expected}:rows={len(df)}:dates={len(observed.article_days)}"
            )
        for _, row in df.iterrows():
            title = str(row.get("title") or "").strip()
            content = str(row.get("content") or "").strip()
            payload_day = _to_date(row.get("date"))
            if not title or not content or payload_day != d:
                day_errors.append("invalid_row_or_date")
                continue
            if any(
                e.startswith(("article_date_mismatch", "coverage_unknown:article_date"))
                for e in day_errors
            ):
                continue
            if len(title) < _MIN_TITLE_LEN:
                continue
            out.append(
                {
                    # url 稳定 (日期+标题+内容头复合哈希, §9.1 B 档) → doc_id
                    # 幂等去重可跨批次复用; 同日同标题不同内容不再碰撞
                    "url": (
                        f"cctv://{d.isoformat()}/"
                        f"{hashlib.sha256((title + '|' + content[:80]).encode()).hexdigest()[:8]}"
                    ),
                    "title": title[:100],
                    "content": content[:2000],
                    "publish_date": d.isoformat(),
                    "symbols": [],
                    "author": "新闻联播",
                    "doc_type": "cctv",
                }
            )
        if len(out) == initial_rows:
            day_errors.append("empty_valid_rows")
        if day_errors:
            out.errors.extend(f"{d}:{e}" for e in dict.fromkeys(day_errors))
            if _is_date_mismatch_gap(day_errors):
                out.mismatch_days.append(d)
        else:
            out.covered_days.append(d)
        d += _dt.timedelta(days=1)
    return out


def fetch_gov_flash(
    until: _dt.date,
    *,
    since: _dt.datetime | None = None,
    status: dict[str, bool] | None = None,
    health: dict[str, bool] | None = None,
) -> list[dict[str, Any]]:
    """部委/财经快讯滚动流 (同花顺直连+新浪+金十+华尔街见闻, 补当日增量).

    ``until`` 之后发布的条目过滤掉 (历史回放时防未来数据泄漏);
    各源各自独立 try, 单源失败降级不炸批. ``since`` 仅收窄金十快讯的
    分页回溯窗口 (默认 None = until 当日 00:00 全天): 盘中高频调用方
    (live_scan 每分钟) 传有限近窗口, 防全天分页空翻 (PR#3727 审计 F-2).
    """
    import akshare as ak

    # 启动段埋点 (2026-09-19): preopen 零日志静默期 (09-17 达 84m55s) 的空白
    # 止于本函数内同花顺首个请求**完成时**的 httpx 日志 —— 即空白覆盖了
    # 「进函数 → import akshare → 发首个请求」整段。此处每条各一行:
    # 下次再出现空白, 相邻两条日志即可判定是「akshare 导入慢」还是「首请求挂住」。
    logger.info("[startup] fetch_gov_flash 就绪 (akshare 已导入), 即将发出首个外部请求")
    out: list[dict[str, Any]] = []
    # 同花顺 7x24: 直连 tapp 端点 (UTF-8 JSON, ctime 分页) → akshare 兜底
    try:
        ths_status: dict[str, Any] = {}
        out.extend(
            fetch_ths_flash(until, status=ths_status, since=since)
            if status is not None or health is not None
            else fetch_ths_flash(until)
        )
        if status is not None:
            status["ths_flash"] = bool(ths_status.get("boundary_hit")) and not ths_status.get(
                "request_failed", False
            )
        if health is not None:
            health["ths_flash"] = not ths_status.get("request_failed", False)
    except Exception as e:
        logger.warning("同花顺直连快讯失败, 切 akshare 兜底: %s", e, exc_info=True)
        # 兜底自身须再包一层 (2026-09-11 实测): akshare 兜底打的是同一台
        # news.10jqka.com.cn —— 上游整站抖动 (SSL EOF / 读超时 / 断连) 时
        # 直连与兜底同轮全灭, 异常曾溢出本函数炸掉整轮 fetch_gov_flash,
        # 连带丢弃金十/新浪/华尔街见闻三条健康路 (违反上方「单源失败降级
        # 不炸批」契约; 生产实证 2026-09-11 12:16 / 12:48 两轮 seen=0)
        try:
            out.extend(_fetch_ths_akshare(until, ak))
            if health is not None:
                health["ths_flash"] = True
            if status is not None:
                status["ths_flash"] = False  # 备源无窗口完整性证据
        except Exception as e2:
            logger.warning("同花顺 akshare 兜底亦失败, 本轮丢弃该路: %s", e2, exc_info=True)
            if status is not None:
                status["ths_flash"] = False
            if health is not None:
                health["ths_flash"] = False
    # 新浪: 时间/内容 (无标题, 取内容前 40 字)
    try:
        df = ak.stock_info_global_sina()
        if health is not None:
            health["sina"] = True
        if status is not None:
            status["sina"] = False
        if df is not None and not df.empty:
            malformed = False
            for _, row in df.iterrows():
                content = str(row.get("内容") or "").strip()
                pub = _to_date(row.get("时间"))
                if pub is None:
                    malformed = True
                    continue
                if not content or pub > until:
                    continue
                raw: dict[str, Any] = {
                    "url": f"sina://{hashlib.sha256(content.encode()).hexdigest()[:8]}",
                    "title": content[:40].strip(),
                    "content": content[:1200],
                    "publish_date": pub.isoformat(),
                    "symbols": [],
                    "author": "新浪",
                    "doc_type": "gov_flash",
                }
                raw_time = row.get("时间")
                pub_dt = _to_dt(raw_time) if len(str(raw_time).strip()) > 10 else None
                if pub_dt is not None:
                    raw["published_at"] = pub_dt.isoformat()
                    if status is not None and since is not None:
                        boundary = (
                            since.astimezone(CN_TZ) if since.tzinfo else since.replace(tzinfo=CN_TZ)
                        )
                        timestamp = (
                            pub_dt.astimezone(CN_TZ)
                            if pub_dt.tzinfo
                            else pub_dt.replace(tzinfo=CN_TZ)
                        )
                        if timestamp <= boundary:
                            status["sina"] = True
                out.append(raw)
            if status is not None and malformed:
                status["sina"] = False
    except Exception as e:
        logger.warning("新浪全球快讯采集失败: %s", e)
        if status is not None:
            status["sina"] = False
        if health is not None:
            health["sina"] = False
    jin_status: dict[str, bool] = {}
    try:
        out.extend(
            fetch_jin10_flash(until, since=since, status=jin_status)
            if status is not None or health is not None
            else fetch_jin10_flash(until, since=since)
        )
    except Exception:
        logger.warning("金十快讯采集失败", exc_info=True)
        jin_status["request_ok"] = False
        jin_status["complete"] = False
    wscn_status: dict[str, bool] = {}
    try:
        out.extend(
            fetch_wscn_flash(until, since=since, status=wscn_status)
            if status is not None or health is not None
            else fetch_wscn_flash(until)
        )
    except Exception:
        logger.warning("华尔街见闻快讯采集失败", exc_info=True)
        wscn_status["request_ok"] = False
        wscn_status["complete"] = False
    if status is not None:
        status["jin10"] = jin_status.get("complete", False)
        status["wscn"] = wscn_status.get("complete", False)
    if health is not None:
        health["jin10"] = jin_status.get("request_ok", False)
        health["wscn"] = wscn_status.get("request_ok", False)
    return out


def fetch_ths_flash(
    until: _dt.date,
    max_pages: int = 3,
    status: dict[str, Any] | None = None,
    *,
    since: _dt.datetime | None = None,
) -> list[dict[str, Any]]:
    """同花顺 7x24 快讯直连 (news.10jqka.com.cn tapp 端点).

    实测 2026-08-19: 200 直连可用, UTF-8 编码 JSON; 每页 20 条, ``page``
    参数向历史翻页 (page=2 与 page=1 时间连续, 可回补当日更早时段);
    字段 id/seq/title/digest/ctime(epoch)/tags. ``ctime`` 早于 ``until``
    当日 0 点即停 (历史回放防未来数据泄漏).

    历史深度 (2026-11-20 实测修正, 旧判「≈20 天」偏低): ``page`` 翻页跨天可
    回溯 **≈30 天** (page=150 仍有效 → 2026-10-21, page=151/200/250/300/350/400/
    450 全空, 约 15,000 条) —— 深度事实权威 = 本模块 ``THS_FLASH_REACH_DAYS``;
    ``max_pages`` 即历史深度旋钮 —— 默认 3 只兜当日批次间隔漏采,
    回放/补采场景调大即可. 能力事实权威 = pitfall_ledger 2026-08-25
    「tick 终审」条 + 2026-11-20 深度复测.

    ``status`` 非空时回填终止形态 (fail-visible 载体, 回补侧消费; 实时链
    不传, 行为不变):
    - ``boundary_hit``: 翻页触达 until 之前时点且未遇到无效时间 —— 该日采集完整;
    - ``request_failed``: 任一页请求/解析失败 —— 该日结果不完整;
    - ``pages``: 成功取回的页数.
    其余终止形态 (max_pages 耗尽 / 空页 / 整页全跳过) 均为
    ``boundary_hit=False`` —— 调用方不得把该日 0 条当「无数据」上报成功.
    """
    import httpx
    import json as _json

    # 完整性必须针对实际请求窗口；跨日恢复不能以今日午夜替代旧水位。
    since_ts = (
        since.astimezone(CN_TZ)
        if since is not None and since.tzinfo is not None
        else since.replace(tzinfo=CN_TZ)
        if since is not None
        else _dt.datetime.combine(until, _dt.time.min, tzinfo=CN_TZ)
    )
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    malformed = False
    if status is not None:
        status.clear()
        status.update({"boundary_hit": False, "request_failed": False, "pages": 0})
    for page in range(1, max_pages + 1):
        try:
            resp = httpx.get(
                "https://news.10jqka.com.cn/tapp/news/push/stock/",
                params={"page": page, "tag": "", "track": "website", "pagesize": 20},
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=12,
                follow_redirects=True,
            )
            # R3-33 修复 (2026-09-14, 三轮审计 S3): ``status`` 被声明为 fail-visible
            # 载体, 但状态码判断缺位使「首页失败」的判定依赖**异常类型**(JSON 解码
            # 失败) 而非 HTTP 语义 —— 上游回 429/5xx + 可解析错误体即静默 0 行/
            # ok=1/零 WARNING, 且本函数自述的「首页即失败 → 上抛触发备源」链不触发。
            # 补 raise_for_status 使状态码成为判据(同款三处一并收口)。
            resp.raise_for_status()
            data = _json.loads(resp.content.decode("utf-8", errors="replace"))
        except Exception as e:
            logger.warning("同花顺 7x24 直连失败 (page=%s): %s", page, e)
            if status is not None:
                status["request_failed"] = True
            if page == 1 and not out:
                # R2-B2: 首页即失败 = 整源不可用 → 上抛触发 fetch_gov_flash 的
                # akshare 备源。原 per-page break 吞掉一切失败返回空, 声明的
                # 备源通道成死路径 (registry backup 不可达)
                raise
            break
        if status is not None:
            status["pages"] = page
        items = (data.get("data") or {}).get("list") or []
        if not items:
            break
        page_new = 0
        # 晚于 until 的条目计数: 历史回补 (until < 调用日) 翻页从最新一页起,
        # 前若干页全为未来条目 —— 须继续翻而非误判空翻 break (2026-09-07
        # 断档回补首现: 逐日回补历史日恒 0 条即此坑). 当日调用未来条目不
        # 存在, page_future 恒 0, break 语义与原实现一致.
        page_future = 0
        for it in items:
            if not isinstance(it, dict):
                malformed = True
                continue
            ctime = it.get("ctime")
            if ctime is None:
                malformed = True
                continue
            try:
                pub = _dt.datetime.fromtimestamp(int(ctime), tz=CN_TZ)
            except (TypeError, ValueError, OSError) as e:
                malformed = True
                logger.debug("同花顺 ctime 非法 %r 跳过: %s", ctime, e)
                continue
            if pub < since_ts:
                if status is not None:
                    status["boundary_hit"] = not malformed
                return out
            if pub.date() > until:
                page_future += 1
                continue  # 未来条目过滤 (防历史回放泄漏)
            title = str(it.get("title") or "").strip()
            content = str(it.get("digest") or "").strip()
            if not (title or content):
                continue
            url = str(it.get("url") or f"ths://{it.get('id', '')}")
            if url in seen:
                continue
            seen.add(url)
            page_new += 1
            out.append(
                {
                    "url": url[:300],
                    "title": (title or content[:40]).strip()[:100],
                    "content": content[:1200],
                    "publish_date": pub.date().isoformat(),
                    "published_at": pub.isoformat(),  # 分钟级 PIT (采集 SPEC §9.3)
                    "symbols": [],
                    "author": "同花顺",
                    "doc_type": "gov_flash",
                }
            )
        if page_new == 0 and page_future == 0:
            break
    return out


def _fetch_ths_akshare(until: _dt.date, ak: Any) -> list[dict[str, Any]]:
    """akshare 兜底 (直连失败时): 仅最新 20 条滚动, 无分页历史."""
    df = ak.stock_info_global_ths()
    out: list[dict[str, Any]] = []
    if df is None or df.empty:
        return out
    for _, row in df.iterrows():
        title = str(row.get("标题") or "").strip()
        content = str(row.get("内容") or "").strip()
        pub = _to_date(row.get("发布时间"))
        if not (title or content) or pub is None or pub > until:
            continue
        out.append(
            {
                "url": str(row.get("链接") or "")
                or "ths://" + hashlib.sha256(f"{title}|{content[:80]}".encode()).hexdigest()[:8],
                "title": (title or content[:40]).strip()[:100],
                "content": content[:1200],
                "publish_date": pub.isoformat(),
                "symbols": [],
                "author": "同花顺",
                "doc_type": "gov_flash",
            }
        )
    return out


def fetch_jin10_flash(
    until: _dt.date, *, since: _dt.datetime | None = None, status: dict[str, bool] | None = None
) -> list[dict[str, Any]]:
    """金十数据快讯 — 委托 fetchers_jin10 (权威源唯一, 禁止双实现).

    滚动窗口: [since, until] (默认 since=None → until 当日 00:00 全天;
    flash-api max_time 分页, 历史可回溯); 高频调用方传近窗口收窄分页
    (PR#3727 审计 F-2); 单源失败返回空不炸批.
    """
    from my_trader_pkg.intel.fetchers_jin10 import fetch_flash as _fetch_window

    try:
        return _fetch_window(
            since if since is not None else _dt.datetime.combine(until, _dt.time.min),
            _dt.datetime.combine(until, _dt.time.max),
            status=status,
        )
    except Exception as e:
        if status is not None:
            status["request_ok"] = False
            status["complete"] = False
        logger.warning("金十快讯采集失败: %s", e)
        return []


def fetch_wscn_flash(
    until: _dt.date,
    *,
    since: _dt.datetime | None = None,
    status: dict[str, Any] | None = None,
    max_pages: int = 1,
    page_size: int = 30,
) -> list[dict[str, Any]]:
    """华尔街见闻快讯 (api-one.wallstcn.com/apiv1/content/lives).

    实测 2026-08-19: 200 直连可用 (global-channel 全球快讯流), 字段
    display_time 为 epoch 秒. **不是「无历史」** (2026-11-20 复测修正):
    ``cursor`` 可回溯 ≈5.5 个月 (2026-06-10 有 30 条、2026-05-10 为 0) ——
    深度事实权威 = 本模块 ``WSCN_REACH_DAYS``; 但该深度仍只够 L2, 不得升 L1。

    历史回补 (2026-11-23 接线): ``cursor`` 是**秒级 epoch 游标**, 可直接跳到
    目标日 23:59:59 (本机实测 cursor=30 天前时间戳直接命中当日), 故 ``since``
    非空时按「跳到 ``until`` 日末 → 逐页向前翻到 ``since``」取窗口; 每页
    ``next_cursor`` 驱动, 翻页封顶或请求失败时 ``status['complete']=False``
    (回补侧据此染红, 不把截断当完整)。live 链默认 ``max_pages=1``, 行为不变。
    """
    import httpx
    import json as _json

    if status is not None:
        status["complete"] = False
        status["request_ok"] = False
    boundary = (
        since.astimezone(CN_TZ)
        if since is not None and since.tzinfo
        else since.replace(tzinfo=CN_TZ)
        if since is not None
        else None
    )
    until_ts = _dt.datetime.combine(until, _dt.time(23, 59, 59), tzinfo=CN_TZ)
    # 历史目标日直接跳游标; 当日调用不跳, 保持 live「最新 30 条」语义。
    today = _dt.datetime.now(tz=CN_TZ).date()
    cursor: int | None = int(until_ts.timestamp()) if until < today else None
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    malformed = False
    complete = False
    for page in range(1, max(1, max_pages) + 1):
        params: dict[str, Any] = {
            "channel": "global-channel",
            "limit": page_size,
            "client": "pc",
        }
        if cursor is not None:
            params["cursor"] = cursor
        try:
            resp = httpx.get(
                "https://api-one.wallstcn.com/apiv1/content/lives",
                params=params,
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=12,
                follow_redirects=True,
            )
            resp.raise_for_status()
            data = _json.loads(resp.text)["data"]
            items = data["items"]
            if not isinstance(items, list):
                raise ValueError("items 不是列表")
            if status is not None:
                status["request_ok"] = True
                status["pages"] = page
        except Exception as e:
            logger.warning("华尔街见闻快讯采集失败 (page=%s): %s", page, e)
            if page > 1 and out:
                break
            return out
        page_new = 0
        page_future = 0
        for it in items:
            # 逐条隔离 (2026-09-11): 本循环是四源链唯一无 try 包裹段 —— 具体
            # 坏字段已被 _epoch_date/_epoch_dt 防御吸收, 但任何未预料异常
            # (字段形态变化/新类型) 会穿透 fetch_wscn_flash → fetch_gov_flash
            # (调用点未包) → 整轮 seen=0, 与 #5028 同病; 单条异常跳过该条,
            # 其余条目照常入库
            try:
                if not isinstance(it, dict):
                    malformed = True
                    continue
                title = str(it.get("title") or "").strip()
                content = str(it.get("content_text") or it.get("content") or "").strip()
                if not content and not title:
                    continue
                pub_dt = _epoch_dt(it.get("display_time"))
                if pub_dt is None:
                    malformed = True
                    continue
                if pub_dt > until_ts:
                    page_future += 1
                    continue
                if boundary is not None and pub_dt < boundary:
                    # 已翻过窗口下界: 本页更靠后的条目只会更早, 直接收口。
                    complete = True
                    break
                uri = str(it.get("uri") or "").strip()
                if not uri:
                    # R2-B2: uri 缺失时按内容哈希合成稳定 url —— 空 url 会被 Document
                    # 契约拒绝 (ValueError), 一条坏条目炸整轮政策通道处理 (相邻源均有
                    # fallback, 唯 wscn 裸传)
                    uri = (
                        "wscn://"
                        + hashlib.sha256(f"{title}|{content[:80]}".encode()).hexdigest()[:8]
                    )
                if uri in seen:
                    continue
                seen.add(uri)
                page_new += 1
                raw: dict[str, Any] = {
                    "url": uri[:300],
                    "title": (title or content[:40]).strip()[:100],
                    "content": content[:1200],
                    "publish_date": pub_dt.date().isoformat(),
                    "symbols": [],
                    "author": "华尔街见闻",
                    "doc_type": "gov_flash",
                }
                raw["published_at"] = pub_dt.isoformat()
                out.append(raw)
            except Exception as e:
                malformed = True
                logger.warning("华尔街见闻单条解析失败, 跳过该条: %s", e, exc_info=True)
        if complete:
            break
        next_cursor = data.get("next_cursor")
        next_int = int(next_cursor) if str(next_cursor or "").isdigit() else None
        if next_int is None or next_int == cursor:
            break
        cursor = next_int
        if page_new == 0 and page_future == 0:
            break
    if status is not None:
        status["complete"] = complete and not malformed
    if malformed:
        logger.warning("华尔街见闻快讯存在坏条目, 本次不宣称完整窗口")
    return out


def fetch_wscn_backfill(
    since: _dt.date, until: _dt.date, notes: list[str] | None = None
) -> list[dict[str, Any]]:
    """wscn L2 回补适配 (2026-11-23): 深度闸 + 逐页翻到 ``since`` + 未触底留痕."""
    from my_trader_pkg.common.tz_utils import now_cn

    reach_start = now_cn().date() - _dt.timedelta(days=int(WSCN_REACH_DAYS))
    if since < reach_start:
        raise RuntimeError(
            f"wscn 回补窗口起点 {since} 早于该源实测可达深度 "
            f"({WSCN_REACH_DAYS} 自然日, 最早 {reach_start}) —— 拒绝回补"
        )
    max_pages = min(500, max(20, ((until - since).days + 1) * 20 + 10))
    status: dict[str, Any] = {}
    rows = fetch_wscn_flash(
        until,
        since=_dt.datetime.combine(since, _dt.time.min),
        status=status,
        max_pages=max_pages,
    )
    if notes is not None and not status.get("complete"):
        notes.append(
            f"wscn 翻页未触底或存在坏条目 (pages={status.get('pages', 0)}, "
            f"request_ok={status.get('request_ok', False)}) —— 不得当作完整窗口"[:160]
        )
    return rows


_SINA_ROLL_URL = "https://feed.mix.sina.com.cn/api/roll/get"
_SINA_ROLL_LID = "2515"  # 财经滚动 (2026-08-26 实测: 2515 财经 / 2516 全部)

_EM_FLASH_URL = "https://np-weblist.eastmoney.com/comm/web/getFastNewsList"
_EM_FLASH_BIZ = "web_724"


def fetch_sina_roll(
    until: _dt.date, *, max_pages: int = 2, page_size: int = 50
) -> list[dict[str, Any]]:
    """新浪财经滚动新闻直连 (feed.mix.sina.com.cn lid=2515).

    实测 2026-08-26: 200 直连可用, UTF-8 JSON; 字段 title/url/ctime(epoch)/
    intime/media_name/intro. 无游标无历史深度 (snapshot_full 独立记账,
    与 gov_flash 四路合并通道不同轨): 翻页上限 max_pages 只兜批次间隔内
    漏采, ctime 早于 until 当日 0 点即停 (历史回放防未来数据泄漏).
    """
    import httpx
    import json as _json

    since_ts = _dt.datetime.combine(until, _dt.time.min, tzinfo=CN_TZ)
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for page in range(1, max_pages + 1):
        try:
            resp = httpx.get(
                _SINA_ROLL_URL,
                params={
                    "pageid": 153,
                    "lid": _SINA_ROLL_LID,
                    "k": "",
                    "num": page_size,
                    "page": page,
                },
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=12,
                follow_redirects=True,
            )
            # R3-33 不适用 (2026-09-14): 本源的静默空返回属**已声明姿态** ——
            # 其 ``except`` 内有 warning 且 docstring 声明单源降级; 审计 F7 已据此
            # 刻意把 R3-33 收窄为**仅** ``fetch_ths_flash`` 主源(其静默为零 WARNING
            # 且违反自述的备源链)。此处保持原样, 不扩面。
            data = _json.loads(resp.content.decode("utf-8", errors="replace"))
        except Exception as e:
            logger.warning("新浪滚动新闻直连失败 (page=%s): %s", page, e)
            break
        items = ((data.get("result") or {}).get("data")) or []
        if not items:
            break
        page_new = 0
        for it in items:
            if not isinstance(it, dict):
                continue
            ctime = it.get("ctime")
            if ctime is None:
                continue
            try:
                pub = _dt.datetime.fromtimestamp(int(ctime), tz=CN_TZ)
            except (TypeError, ValueError, OSError) as e:
                logger.debug("新浪滚动 ctime 非法 %r 跳过: %s", ctime, e)
                continue
            if pub < since_ts:
                return out
            if pub.date() > until:
                continue  # 未来条目过滤 (防历史回放泄漏)
            title = str(it.get("title") or "").strip()
            content = str(it.get("intro") or "").strip()
            if not (title or content):
                continue
            url = str(it.get("url") or "")[:300] or (
                "sinaroll://" + hashlib.sha256(f"{title}|{content[:80]}".encode()).hexdigest()[:8]
            )
            if url in seen:
                continue
            seen.add(url)
            page_new += 1
            out.append(
                {
                    "url": url,
                    "title": (title or content[:40]).strip()[:100],
                    "content": content[:1200],
                    "publish_date": pub.date().isoformat(),
                    "published_at": pub.isoformat(),  # 分钟级 PIT (采集 SPEC §9.3)
                    "symbols": [],
                    "author": str(it.get("media_name") or "新浪").strip()[:40],
                }
            )
        if page_new == 0:
            break
    return out


def fetch_em_flash(
    until: _dt.date, *, max_pages: int = 5, page_size: int = 50
) -> list[dict[str, Any]]:
    """东财 7x24 快讯直连 (np-weblist getFastNewsList, biz=web_724).

    实测 2026-08-27: 200 直连可用, UTF-8 JSON; 字段 code(新闻id)/title/
    summary/showTime/stockList(关联板块); realSort 为翻页游标 —— 逐页
    sortEnd=上一页末条 realSort 可回溯更早条目 (page2 实测回退约 1h)。
    无跨日游标存储 (snapshot_full 独立记账): 翻页上限 max_pages 只兜
    批次间隔内漏采, showTime 早于 until 当日 0 点即停 (历史回放防泄漏)。
    雪球 livenews 匿名 400 (需登录 token) 证伪不落地, 见注册表 note.
    """
    import httpx
    import json as _json

    since_ts = _dt.datetime.combine(until, _dt.time.min, tzinfo=CN_TZ)
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    sort_end = ""
    for page in range(1, max_pages + 1):
        try:
            resp = httpx.get(
                _EM_FLASH_URL,
                params={
                    "client": "web",
                    "biz": _EM_FLASH_BIZ,
                    "fastColumn": "102",
                    "pageSize": page_size,
                    "req_trace": "1",
                    "sortEnd": sort_end,
                },
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=12,
                follow_redirects=True,
            )
            # R3-33 不适用 (2026-09-14): 同 `fetch_sina_roll` —— 本源静默属已声明
            # 姿态(有 warning + docstring 声明), F7 已把 R3-33 收窄为仅 ths 主源。
            data = _json.loads(resp.content.decode("utf-8", errors="replace"))
        except Exception as e:
            logger.warning("东财 7x24 直连失败 (page=%s): %s", page, e)
            break
        items = ((data.get("data") or {}).get("fastNewsList")) or []
        if not items:
            break
        page_new = 0
        for it in items:
            if not isinstance(it, dict):
                continue
            pub = _to_dt(str(it.get("showTime") or "").strip())
            if pub is None:
                continue
            pub = pub.replace(tzinfo=CN_TZ)
            if pub < since_ts:
                return out
            if pub.date() > until:
                continue  # 未来条目过滤 (防历史回放泄漏)
            title = str(it.get("title") or "").strip()
            content = str(it.get("summary") or "").strip()
            if not (title or content):
                continue
            code = str(it.get("code") or "")
            url = (
                f"https://finance.eastmoney.com/a/{code}.html"
                if code
                else "em724://" + hashlib.sha256(f"{title}|{content[:80]}".encode()).hexdigest()[:8]
            )
            if url in seen:
                continue
            seen.add(url)
            page_new += 1
            out.append(
                {
                    "url": url,
                    "title": (title or content[:40]).strip()[:100],
                    "content": content[:1200],
                    "publish_date": pub.date().isoformat(),
                    "published_at": pub.isoformat(),  # 分钟级 PIT (采集 SPEC §9.3)
                    "symbols": [],
                    "author": "东方财富",
                }
            )
        if page_new == 0:
            break
        sort_end = str(items[-1].get("realSort") or "")
        if not sort_end:
            break
    return out


def _epoch_date(v: Any) -> _dt.date | None:
    """epoch 秒 → date (北京时区); 解析失败返回 None (毫秒级溢出同护)."""
    try:
        return _dt.datetime.fromtimestamp(float(v), tz=CN_TZ).date()
    except (TypeError, ValueError, OSError, OverflowError):
        return None


def _epoch_dt(v: Any) -> _dt.datetime | None:
    """epoch 秒 → datetime (北京时区); 解析失败返回 None (毫秒级溢出同护)."""
    try:
        return _dt.datetime.fromtimestamp(float(v), tz=CN_TZ)
    except (TypeError, ValueError, OSError, OverflowError):
        return None


def _to_dt(v: Any) -> _dt.datetime | None:
    """「YYYY-MM-DD HH:MM:SS」类字符串 → datetime; 解析失败返回 None."""
    if v is None:
        return None
    s = str(v).strip()
    try:
        return _dt.datetime.fromisoformat(s)
    except ValueError:
        return None


def _to_date(v: Any) -> _dt.date | None:
    """发布时间 → date (ISO 前 10 位; 解析失败返回 None 跳过)."""
    if v is None:
        return None
    s = str(v).strip()[:10]
    try:
        return _dt.date.fromisoformat(s)
    except ValueError:
        return None


__all__ = [
    "CctvRows",
    "fetch_cctv",
    "fetch_em_flash",
    "fetch_gov_flash",
    "fetch_jin10_flash",
    "fetch_sina_roll",
    "fetch_ths_flash",
    "fetch_wscn_flash",
]
