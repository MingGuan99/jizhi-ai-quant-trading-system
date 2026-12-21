"""intel 采集 C3 期 — 解禁日历 / 研报白名单 / 机构调研明细 / 互动易全量 (2026-08-25).

与 fetchers_phase2 / fetchers_gov 同构: 产出 raw dict 对齐 knowledge Document
契约字段 (url/title/content/publish_date/symbols/author), 其余业务字段收进 raw
顶层 "extra" dict; 由 run_batch 统一 raw_to_document(SOURCE_RESEARCH, raw) 转
Document 入库 documents 表. akshare 一律函数内懒加载 (模块导入零触网),
研报窗口缺少完整证据时显式抛出，由批次原失败分支记录并继续其他源。

重试对接: 本模块经 my_trader_pkg.intel.source_registry 的 SOURCES/retry_call
接入重试策略 —— akshare 调用处一律走 _retry("<source_id>", lambda: ...),
策略以注册表 retry 字段 (none/fixed3/polite) 为准, 注册表调整后本文件零改动
即生效; 未登记的 source_id 直调降级. 契约字段与 extra 键对齐注册表
extra_fields (解禁数量/限售股类型/解禁类别/占总股本比例; 问题/回答/参会机构).

DSH 边界: 确定性 ETL (按日拉取/字段归一/机械白名单), DSH 无拟合点, 自研.
"""

from __future__ import annotations

import datetime as _dt
import functools
import hashlib
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, cast

from my_trader_pkg.intel.release_type import (
    classify_release_types,
    release_categories_text,
    unmapped_release_types,
)
from my_trader_pkg.intel.source_registry import SOURCES, business_day, retry_call

if TYPE_CHECKING:
    from my_trader_pkg.knowledge.ingestion.fetchers.eastmoney import ResearchWindowCoverage
    from my_trader_pkg.knowledge.ingestion.base import Document

logger = logging.getLogger("intel.fetchers_c3")

# 研报白名单词表 (确定性机械规则, SPEC C3).
_RESEARCH_POS = ("上调", "首次覆盖", "首覆", "目标价")
_RESEARCH_NEG = ("下调", "降低", "减持")


def _retry(source_id: str, fn: Callable[[], Any]) -> Any:
    """按注册表 retry 策略调用无参 fn; 未登记 source_id → 直调降级."""
    spec = SOURCES.get(source_id)
    if spec is None:
        return fn()
    return retry_call(spec, fn)


def _clean_code(v: Any) -> str:
    """任意值 → 6 位裸码 (剥 .SH/.SZ/.BJ 后缀, 对齐 phase2._clean 口径), 非法 → 空串.

    R2-B2: 原 translate 删字母方案对 .BJ (北交所) 产出 8 位非数字串 → 判非法
    静默丢行; 改后缀白名单剥离后三所口径一致.
    """
    s = str(v or "").strip()
    for suf in (".SH", ".SZ", ".BJ"):
        if s.upper().endswith(suf):
            s = s[: -len(suf)]
            break
    s = s.strip()
    return s if len(s) == 6 and s.isdigit() else ""


def _s(v: Any) -> str:
    """None / NaN → 空串, 其余 str() (numpy 标量容错)."""
    if v is None:
        return ""
    try:
        if v != v:  # NaN 检测
            return ""
    except (TypeError, ValueError):
        return ""  # 不可比较类型 (numpy 向量等) 视为空值
    return str(v)


def _to_date(v: Any) -> _dt.date | None:
    """日期/时间戳/ISO 字符串 → date; 非法 → None."""
    if v is None:
        return None
    s = str(v).strip()[:10]
    try:
        return _dt.date.fromisoformat(s)
    except ValueError:
        return None


def _num_ge(v: Any, threshold: float) -> bool:
    """数值 >= threshold (None/NaN/非数值 → False), 容忍千分位逗号."""
    try:
        return float(str(v).replace(",", "").strip()) >= threshold
    except (TypeError, ValueError):
        return False


def fetch_restricted_release(today: _dt.date) -> list[dict[str, Any]]:
    """解禁日历 (C3 新源): 全市场逐股按日解禁详情 → raw.

    接口探测 (2026-08-25, 主树 venv akshare, 仅 hasattr/inspect 不触网):
    - stock_restricted_release_summary_em(symbol, start_date, end_date):
      市场级汇总 (解禁时间/当日解禁股票家数/解禁数量/实际解禁市值/沪深300
      指数...), 无逐股代码列 → 不满足 per-stock raw 契约;
    - stock_restricted_release_queue_em(symbol): 需逐股查询 → 按「仅当接口
      支持全市场时启用」原则禁用;
    - stock_restricted_release_detail_em(start_date, end_date): 全市场逐股
      按日详情 → 采用. 列: 股票代码/股票简称/解禁时间/限售股类型/解禁数量/
      实际解禁数量/实际解禁市值/占解禁前流通市值比例/解禁前一交易日收盘价/
      解禁前20日涨跌幅/解禁后20日涨跌幅.
    hasattr 守卫: 本机缺接口 → 抛出失败，由批次登记降级并保留水位。
    extra 对齐注册表 restricted_release.extra_fields (解禁数量/占总股本比例/
    占解禁前流通市值比例); 真实接口只有「占解禁前流通市值比例」列, 故
    「占总股本比例」缺列时**不写该 key**(分列保真, 不再回落混写同一 key)。
    """
    import akshare as ak

    if not hasattr(ak, "stock_restricted_release_detail_em"):
        raise RuntimeError("akshare 缺 stock_restricted_release_detail_em，解禁日历不可用")
    d = today.strftime("%Y%m%d")
    try:
        df = _retry(
            "restricted_release",
            lambda: ak.stock_restricted_release_detail_em(start_date=d, end_date=d),
        )
    except Exception as e:
        raise RuntimeError(f"解禁日历采集失败: {e}") from e
    if df is None:
        raise RuntimeError("解禁日历接口返回 None")
    if df.empty:
        return []
    out: list[dict[str, Any]] = []
    unknown_types: set[str] = set()
    for _, row in df.iterrows():
        try:
            code = _clean_code(row.get("股票代码"))
            if not code:
                continue
            pub = _to_date(row.get("解禁时间")) or today
            name = _s(row.get("股票简称"))
            shares = _s(row.get("解禁数量"))
            release_type = _s(row.get("限售股类型"))
            categories_text = release_categories_text(release_type) if release_type else ""
            actual_shares = _s(row.get("实际解禁数量"))
            actual_value = _s(row.get("实际解禁市值"))
            # UC-AUDIT-06: 分列保真 —— 注册表名义列「占总股本比例」与真实列
            # 「占解禁前流通市值比例」分母不同（总股本 vs 解禁前流通市值），旧实现
            # `A or B` 回落把两者混写同一 key, 使落库字段行间口径混杂。改正为
            # **各归其名**（缺列即不写该 key）: 既不丢数据, 也不混口径。
            total_ratio = _s(row.get("占总股本比例"))
            float_ratio = _s(row.get("占解禁前流通市值比例"))
            extra: dict[str, Any] = {"解禁数量": shares}
            if release_type:
                # 2026-11-22: 原值 + 业务类别双落库 —— 原值供回溯厂商词表, 类别供
                # 「定增解禁 / 网下配售解禁」过滤; 词表唯一权威 = intel.release_type。
                extra["限售股类型"] = release_type
                extra["解禁类别"] = categories_text
                unknown_types.update(unmapped_release_types(release_type))
            if total_ratio:
                extra["占总股本比例"] = total_ratio
            if float_ratio:
                extra["占解禁前流通市值比例"] = float_ratio
            # R2-B2: 幂等键 B 档复合哈希 (采集 SPEC §9.1, c4 forecast 同款) ——
            # 同股同日多批解禁 (不同限售股类型/数量) 原共 url, INSERT OR IGNORE
            # 只入第一条, 静默丢行。哈希必须覆盖接口提供的行级判别列；仅取
            # 解禁数量和比例仍会把同数量/比例、不同限售股类型的批次折叠掉。
            row_fingerprint = "|".join(
                (shares, release_type, actual_shares, actual_value, total_ratio, float_ratio)
            )
            out.append(
                {
                    "url": (
                        f"release://{code}/{pub.isoformat()}/"
                        + hashlib.sha256(row_fingerprint.encode()).hexdigest()[:8]
                    ),
                    "title": f"解禁: {name} ({pub.isoformat()})",
                    # 分列保真后「占总股本比例」对真实接口恒空，直接拼接会产出
                    # 「占总股本比例 ;」空标签噪音 —— 只拼非空列（UC-AUDIT-06b）。
                    "content": "; ".join(
                        [
                            f"解禁数量 {shares}",
                            *([f"限售股类型 {release_type}"] if release_type else []),
                            *([f"解禁类别 {categories_text}"] if release_type else []),
                            *([f"占总股本比例 {total_ratio}"] if total_ratio else []),
                            *([f"占解禁前流通市值比例 {float_ratio}"] if float_ratio else []),
                        ]
                    ),
                    "publish_date": pub.isoformat(),
                    "symbols": (code,),
                    "author": "解禁日历",
                    "extra": extra,
                    **extra,  # 顶层摊开, 供 raw_to_document → extra_json_for
                }
            )
        except Exception as e:
            logger.warning("解禁日历单股合成失败, 跳过: %s", e)
    if unknown_types:
        # 词表外原值已按「未分类」落库; 这里再显形一次, 防厂商扩词表后静默漂移。
        logger.warning(
            "解禁日历出现词表外限售股类型 (已记 未分类, 待补 intel.release_type): %s",
            sorted(unknown_types)[:10],
        )
    return out


def research_whitelist(doc: Document) -> bool:
    """研报白名单 (确定性机械规则, SPEC C3).

    标题含任一正向词 (上调/首次覆盖/首覆/目标价) 且不含任一负向词
    (下调/降低/减持) → True; 其余 (正负词并存/空标题/无命中) → False.
    注: 注册表 research.note 的「目标价上调>=20%」幅度判断属后续强化项,
    本函数按 SPEC 机械规则实现.
    """
    title = getattr(doc, "title", "") or ""
    return any(k in title for k in _RESEARCH_POS) and not any(k in title for k in _RESEARCH_NEG)


class ResearchCoverageError(ValueError):
    """携带本次原覆盖事实的显式失败，不把部分取数当成空成功。"""

    def __init__(self, message: str, coverage: ResearchWindowCoverage | None = None) -> None:
        super().__init__(message)
        self.coverage = coverage


@dataclass(frozen=True)
class ResearchFetchResult:
    """同一窗口的原覆盖收据与白名单文档；消费者不得从列表长度推定覆盖。"""

    documents: tuple[Document, ...]
    coverage: ResearchWindowCoverage


def fetch_research(since: _dt.date, *, day: _dt.date) -> ResearchFetchResult:
    """唯一主源完整窗口经既有 ingestor 转换后做白名单；未知/部分结果显式失败。"""
    from my_trader_pkg.knowledge.ingestion.fetchers import build_fetcher
    from my_trader_pkg.knowledge.ingestion.fetchers.eastmoney import ResearchWindowCoverage
    from my_trader_pkg.knowledge.ingestion.research_report import ResearchReportIngestor

    cutoff = business_day(day)
    fetcher = build_fetcher("research", cutoff=cutoff)
    ing = ResearchReportIngestor(fetcher=fetcher)
    try:
        docs = list(ing.fetch_since(since))
        coverage = fetcher.last_coverage
        if coverage is None:
            raise ResearchCoverageError("研报缺少主源全市场覆盖收据；空源或固定股票兜底不能推进")
        if not isinstance(coverage, ResearchWindowCoverage):
            # 组合 fetcher 的 last_coverage 联合类型含公告收据 (research/announcement
            # 两源共用该类); research 源运行时只应绑定研报收据, 收到异源收据即装配或
            # 契约漂移 —— 显式失败, 不把异源收据当研报窗口证据。
            raise ResearchCoverageError(f"研报源返回异源覆盖收据: {type(coverage).__name__}")
        try:
            coverage.require_complete(since, cutoff, len(docs))
        except ValueError as exc:
            raise ResearchCoverageError(str(exc), coverage) from exc
        if any(not since <= doc.publish_date <= cutoff for doc in docs):
            raise ResearchCoverageError("研报转换后文档日期超出请求窗口", coverage)
        return ResearchFetchResult(tuple(doc for doc in docs if research_whitelist(doc)), coverage)
    finally:
        ing.close()


def _document_to_raw(doc: Any) -> dict[str, Any]:
    """knowledge Document → raw dict (保留 doc_id, 保与实时链同幂等键)."""
    raw: dict[str, Any] = {
        "doc_id": doc.doc_id,
        "url": doc.url,
        "title": doc.title,
        "content": doc.content,
        "publish_date": doc.publish_date.isoformat(),
        "symbols": list(doc.symbols),
        "author": doc.author,
    }
    for key, value in (getattr(doc, "extra", None) or {}).items():
        if key not in raw:
            raw[key] = value
    return raw


def fetch_research_raws(since: _dt.date, until: _dt.date) -> list[dict[str, Any]]:
    """研报 L2 回补适配 (2026-11-23): 覆盖收据校验后转 raw, 保留 doc_id."""
    result = fetch_research(since, day=until)
    return [_document_to_raw(doc) for doc in result.documents]


def fetch_jgdy_detail(
    since: _dt.date,
    *,
    day: _dt.date | None = None,
    until: _dt.date | None = None,
) -> list[dict[str, Any]]:
    """机构调研明细 (C3 新源, 契约 v2 自包含 since 签名).

    day 为批次业务日 (回放传入; 禁 date.today() 机时依赖, P2-7 审计收口).

    until 非空 = **历史窗口回补**模式 (2026-11-23): 统计表与明细接口的 ``date``
    参数都是「公告日期/接待起始日期 > date」的**下界**, 不是目标日。窗口模式以
    ``since-1`` 为下界一次拉取, 再按**接待日期**闭区间 ``[since, until]`` 同时
    过滤统计代码与明细行 —— 不把晚于 until 的未来接待记录混入回放。

    流程 (阈值单点收口在本函数):
    1. 统计表 ak.stock_jgdy_tj_em(date=YYYYMMDD) 查昨日/今日两天并集, 取
       「接待机构数量>=5」的标的代码 (6 位裸码清洗, 去 .SH/.SZ 后缀);
    2. 明细接口 ak.stock_jgdy_detail_em(date=YYYYMMDD) 实际签名为按日全市场
       (非按股 symbol), 一次拉取后按合格代码逐股组装 raw, 合成失败向批次显式报告;
    3. publish_date = 调研日期或 today, 过滤 < since (窗口模式同时过滤 > until) 的记录.
    合格代码上限 200 (超出截断并告警). hasattr 守卫: 本机缺接口 → 抛出失败，由批次登记降级并保留水位。 extra 对齐注册表 jgdy_detail.extra_fields (问题/回答/
    参会机构); 明细接口实际无「问题/回答」列, 摘要正文由实际列合成.
    """
    import akshare as ak

    if not hasattr(ak, "stock_jgdy_tj_em") or not hasattr(ak, "stock_jgdy_detail_em"):
        raise RuntimeError("akshare 缺机构调研统计或明细接口")
    if until is not None and since > until:
        raise ValueError(f"机构调研明细回补窗口倒挂: since={since} > until={until}")
    historical = until is not None
    today = until or business_day(day)
    codes: list[str] = []
    counts: dict[str, Any] = {}
    if historical:
        # 窗口模式: 公告日下界 since-1 一次拉全; 只保留接待日期落在窗口内的代码。
        query_day = since - _dt.timedelta(days=1)
        try:
            df = _retry(
                "jgdy",
                functools.partial(ak.stock_jgdy_tj_em, date=query_day.strftime("%Y%m%d")),
            )
        except Exception as e:
            raise RuntimeError(f"机构调研统计表采集失败 ({query_day}~{today}): {e}") from e
        if df is None:
            raise RuntimeError(f"机构调研统计表返回 None ({query_day}~{today})")
        if not df.empty:
            for _, row in df.iterrows():
                pub = _to_date(row.get("接待日期") or row.get("最新接待日期"))
                if pub is None or pub < since or pub > today:
                    continue
                # PIT: 公告日晚于目标窗口的记录在 until 当日尚不可得, 不能回放。
                notice = _to_date(row.get("公告日期"))
                if notice is None or notice > today:
                    continue
                cnt = row.get("接待机构数量")
                if not _num_ge(cnt, 5):
                    continue
                code = _clean_code(row.get("代码"))
                if code and code not in codes:
                    codes.append(code)
                    counts[code] = cnt
        detail_after = query_day
    else:
        for d in (today - _dt.timedelta(days=1), today):
            try:
                df = _retry(
                    "jgdy",
                    functools.partial(ak.stock_jgdy_tj_em, date=d.strftime("%Y%m%d")),
                )
            except Exception as e:
                # 今日腿 (d == today): akshare ``stock_jgdy_tj_em`` 用
                # ``NOTICE_DATE > date`` 过滤, 当日公告未发布时 result=null → NoneType,
                # 属合法「当日暂无数据」而非源失败 —— 降级跳过 (昨日腿已覆盖今日公告).
                # 昨日腿保持 fail-loudly (既有 #6486 契约).
                if d == today:
                    logger.warning("机构调研统计表今日腿无数据/失败, 降级跳过 (%s): %s", d, e)
                    continue
                raise RuntimeError(f"机构调研统计表采集失败 ({d}): {e}") from e
            if df is None:
                if d == today:
                    logger.warning("机构调研统计表今日腿返回 None, 降级跳过 (%s)", d)
                    continue
                raise RuntimeError(f"机构调研统计表返回 None ({d})")
            if df.empty:
                continue
            for _, row in df.iterrows():
                cnt = row.get("接待机构数量")
                if not _num_ge(cnt, 5):
                    continue
                code = _clean_code(row.get("代码"))
                if code and code not in codes:
                    codes.append(code)
                    counts[code] = cnt
        detail_after = today - _dt.timedelta(days=1)
    if not codes:
        return []
    if len(codes) > 200:
        logger.warning("机构调研明细合格代码超上限: %d > 200, 仅处理前 200", len(codes))
        codes = codes[:200]
    # 明细接口过滤条件 RECEIVE_START_DATE > date → 查下界起点覆盖窗口内新记录
    detail_fn = ak.stock_jgdy_detail_em
    detail_module = str(detail_fn.__module__)
    if detail_module.startswith("akshare."):
        try:
            # akshare 包装器会无条件扫全市场 173 页，任一 busy 页就把整批
            # 丢掉；生产路径直接走同源 API 的代码过滤分页，只取统计表命中的标的。
            detail = _fetch_jgdy_detail_pages(detail_after, codes=codes)
        except Exception as fallback_error:
            raise RuntimeError(f"机构调研明细采集失败: {fallback_error}") from fallback_error
    else:
        try:
            detail = _retry(
                "jgdy_detail",
                lambda: detail_fn(date=detail_after.strftime("%Y%m%d")),
            )
        except TypeError as e:
            # 测试替身的异常仍保持 fail-loud，避免把桩错误伪装成网络降级。
            raise RuntimeError(f"机构调研明细采集失败: {e}") from e
        except Exception as e:
            raise RuntimeError(f"机构调研明细采集失败: {e}") from e
    if detail is None:
        raise RuntimeError("机构调研明细接口返回 None")
    if hasattr(detail, "empty") and detail.empty:
        return []
    rows_by_code: dict[str, list[Any]] = {}
    detail_rows: list[Any] = (
        list(cast(Any, detail).to_dict("records")) if hasattr(detail, "iterrows") else list(detail)
    )
    for row in detail_rows:
        code = _clean_code(row.get("代码"))
        if code:
            rows_by_code.setdefault(code, []).append(row)
    out: list[dict[str, Any]] = []
    for code in codes:
        try:
            for row in rows_by_code.get(code, ()):
                raw = _jgdy_raw_from_row(
                    row,
                    code=code,
                    today=today,
                    since=since,
                    until=today if historical else None,
                    org_cnt=counts.get(code),
                )
                if raw:
                    out.append(raw)
        except Exception as e:
            raise RuntimeError(f"机构调研明细合成失败 ({code}): {e}") from e
    return out


def _fetch_jgdy_detail_pages(
    after: _dt.date, *, codes: list[str] | None = None
) -> list[dict[str, Any]]:
    """逐页读取 Eastmoney 调研明细，容忍单页瞬态空 ``result``。"""
    import httpx

    url = "https://datacenter-web.eastmoney.com/api/data/v1/get"
    base: dict[str, str] = {
        "sortColumns": "NOTICE_DATE,RECEIVE_START_DATE,SECURITY_CODE,NUMBERNEW",
        "sortTypes": "-1,-1,1,-1",
        "pageSize": "50",
        "reportName": "RPT_ORG_SURVEY",
        "columns": (
            "SECUCODE,SECURITY_CODE,SECURITY_NAME_ABBR,NOTICE_DATE,RECEIVE_START_DATE,"
            "RECEIVE_OBJECT,RECEIVE_PLACE,RECEIVE_WAY_EXPLAIN,INVESTIGATORS,RECEPTIONIST,ORG_TYPE"
        ),
        "quoteColumns": "f2~01~SECURITY_CODE~CLOSE_PRICE,f3~01~SECURITY_CODE~CHANGE_RATE",
        "quoteType": "0",
        "source": "WEB",
        "client": "WEB",
        "filter": f"(IS_SOURCE=\"1\")(RECEIVE_START_DATE>'{after:%Y-%m-%d}')",
    }

    def fetch_page(
        _client: httpx.Client, page: int, query_base: dict[str, str]
    ) -> tuple[int, list[dict[str, Any]]]:
        last: Exception | None = None
        for attempt in range(8):
            try:
                # Eastmoney 会把同一 keep-alive 连接短暂标成「服务器忙」；每次
                # 重试重建连接，避免失败会话把后续重试全部粘死。
                with httpx.Client(
                    timeout=10, headers={"User-Agent": "Mozilla/5.0"}, trust_env=False
                ) as attempt_client:
                    response = attempt_client.get(
                        url, params={**query_base, "pageNumber": str(page)}
                    )
                response.raise_for_status()
                payload = response.json()
                result = payload.get("result")
                # Eastmoney 用 9201/result=null 表示过滤条件下无匹配行。
                # 统计表命中的股票也可能在明细窗口外（公告日与接待日不同），
                # 该空集是合法结果，不能重试八次后把整批标红。
                if result is None and str(payload.get("code")) == "9201":
                    return 0, []
                if not isinstance(result, dict) or not isinstance(result.get("data"), list):
                    raise RuntimeError(f"Eastmoney 调研明细第 {page} 页 result 无效")
                return int(result.get("pages") or 0), result["data"]
            except Exception as exc:
                last = exc
                if attempt < 7:
                    time.sleep(min(float(2**attempt), 5.0))
        raise RuntimeError(f"Eastmoney 调研明细第 {page} 页失败: {last}") from last

    rows: list[dict[str, Any]] = []
    # 小批量代码过滤把单次响应限制在少量页内，避开 Eastmoney 深页在高峰期
    # 高频返回 9701「服务器忙」；总请求数增加但每页可独立重试、不会整批卡在第 50 页。
    code_list = list(codes or [])
    code_chunks: list[list[str] | None] = [
        code_list[i : i + 10] for i in range(0, len(code_list), 10)
    ] or [None]
    with httpx.Client(timeout=30, headers={"User-Agent": "Mozilla/5.0"}, trust_env=False) as client:
        for code_chunk in code_chunks:
            query_base = dict(base)
            if code_chunk:
                quoted = ",".join(f'"{code}"' for code in code_chunk)
                query_base["filter"] = (
                    f"(IS_SOURCE=\"1\")(RECEIVE_START_DATE>'{after:%Y-%m-%d}')"
                    f"(SECURITY_CODE in ({quoted}))"
                )
            total_pages, data = fetch_page(client, 1, query_base)
            if total_pages == 0 and not data:
                continue
            if total_pages < 1:
                raise RuntimeError("Eastmoney 调研明细未返回合法总页数")
            rows.extend(data)
            for page in range(2, total_pages + 1):
                page_total, data = fetch_page(client, page, query_base)
                if page_total != total_pages:
                    raise RuntimeError(
                        f"Eastmoney 调研明细总页数变化: {total_pages} -> {page_total}"
                    )
                rows.extend(data)

    return [
        {
            "代码": row.get("SECURITY_CODE"),
            "名称": row.get("SECURITY_NAME_ABBR"),
            "调研日期": row.get("RECEIVE_START_DATE"),
            "调研机构": row.get("RECEIVE_OBJECT"),
            "接待地点": row.get("RECEIVE_PLACE"),
            "接待方式": row.get("RECEIVE_WAY_EXPLAIN"),
            "调研人员": row.get("INVESTIGATORS"),
            "接待人员": row.get("RECEPTIONIST"),
            "机构类型": row.get("ORG_TYPE"),
            "公告日期": row.get("NOTICE_DATE"),
        }
        for row in rows
    ]


def _jgdy_raw_from_row(
    row: Any,
    *,
    code: str,
    today: _dt.date,
    since: _dt.date,
    until: _dt.date | None = None,
    org_cnt: Any = None,
) -> dict[str, Any] | None:
    """调研明细单行 → raw dict (独立函数, 便于单测注入单股异常与定点断言).

    明细接口实际列: 代码/名称/调研日期/调研机构/机构类型/调研人员/接待方式/
    接待人员/接待地点/公告日期 —— 无「问题/回答」列 → 摘要正文由实际列合成;
    若上游 DataFrame 提供 问题/回答 列则优先使用 (dict .get 容错, 前向兼容).
    org_cnt (统计表接待机构数量, >=5 门槛已过) 非空时进标题.

    until 非空时同时做上界过滤 (历史窗口回补): 上游明细接口只有下界, 晚于
    目标窗口的调研记录必须在此丢弃, 否则回放会把未来接待混入历史日。
    """
    pub = _to_date(row.get("调研日期")) or today
    if pub < since:
        return None
    if until is not None:
        if pub > until:
            return None
        # PIT: 公告日晚于 until 的记录在目标日尚不可得, 不能回放。
        notice = _to_date(row.get("公告日期"))
        if notice is None or notice > until:
            return None
    name = _s(row.get("名称"))
    orgs = _s(row.get("调研机构"))
    question = _s(row.get("问题"))
    answer = _s(row.get("回答"))
    if question or answer:
        content = f"问: {question}\n答: {answer}"
    else:
        content = (
            f"调研机构 {orgs}; 机构类型 {_s(row.get('机构类型'))}; "
            f"接待方式 {_s(row.get('接待方式'))}; 接待地点 {_s(row.get('接待地点'))}"
        )
    title = f"调研纪要: {name}"
    if org_cnt is not None:
        title += f"（{org_cnt}家）"
    extra = {"问题": question, "回答": answer, "参会机构": orgs}
    # R2-B2: 幂等键 B 档复合哈希 —— 同股同日多机构/多问答原共 url 只入第一条
    url_digest = hashlib.sha256(f"{orgs}|{question}|{answer}".encode()).hexdigest()[:8]
    return {
        "url": f"jgdy_detail://{code}/{pub.isoformat()}/{url_digest}",
        "title": title[:80],
        "content": content[:800],
        "publish_date": pub.isoformat(),
        "symbols": (code,),
        "author": "机构调研明细",
        "extra": extra,
        **extra,  # 顶层摊开, 供 raw_to_document → extra_json_for
    }


def fetch_irm_full(
    codes: list[str],
    *,
    batch: int = 50,
    delay_s: float = 1.0,
    sleep_fn: Callable[[float], Any] = time.sleep,
    progress_fn: Callable[[int, int], Any] | None = None,
    day: _dt.date | None = None,
    until: _dt.date | None = None,
) -> list[dict[str, Any]]:
    """互动易问答全量 (C3 新源): 复用 fetchers_phase2.fetch_irm 分批拉取.

    fetch_irm(since, code_list) 按个股查询 (无全市场接口), 本函数把 codes
    按 batch 分批、批间 sleep_fn(delay_s) 节流 (共 n-1 次, n 为批数);
    since 用固定全量起点 2000-01-01. 输出 raw 与 fetch_irm 完全同构, 直接
    透传. 批次调用经 _retry("irm_full") (注册表 retry=fixed3); 重试耗尽后
    单批失败继续下一批，最终经 FetchCoverageError 携带已取得事实及缺口。
    codes 上限 6000 防呆，超出或名单为空显式拒绝，不把截断冒充全市场完成。
    本接口只能证明名单请求完成；akshare 未提供历史分页收据，历史完整性仍未知。

    ``day`` / ``until`` (2026-11-23 回补接线): 透传给 ``fetch_irm``，把文档
    可得日固定到目标业务日，并用 ``max(提问时间, 更新时间) <= until`` 排除
    目标日之后才出现的新回答；live 链不传，行为不变。

    ``progress_fn`` (2026-09-15): 每批结束回调 ``(已完成批数, 总批数)`` ——
    本函数全市场实测约 3.7h (172 批), 期间无任何落盘 ⇒ 心跳 watchdog 按
    「当日未运行」误报、哨兵按默认 120min 判定挂死并收尸 (实证 2026-09-08~15
    连续 8 日零完成行)。调用方用它写进度心跳; 回调异常不影响采集 (降级留痕)。
    """
    from my_trader_pkg.intel.fetchers_phase2 import fetch_irm
    from my_trader_pkg.intel.fetch_coverage import FetchCoverageError

    if not codes or len(codes) > 6000:
        raise FetchCoverageError(
            "irm_full",
            [],
            {
                "requested_codes_n": len(codes),
                "limit": 6000,
                "termination": "empty_universe" if not codes else "code_limit",
                "request_ok": False,
                "history_coverage": "UNKNOWN",
            },
        )
    if batch < 1:
        raise ValueError("互动易批大小必须为正数")
    codes = [str(c) for c in codes]
    since = _dt.date(2000, 1, 1)  # 全量窗口起点: 互动易无全市场接口, 一次性全拉
    out: list[dict[str, Any]] = []
    failures: list[dict[str, Any]] = []
    total_batches = (len(codes) + batch - 1) // batch
    for i, start in enumerate(range(0, len(codes), batch)):
        if i > 0:
            try:
                sleep_fn(delay_s)
            except Exception as e:
                logger.warning("互动易批间休眠失败 (batch %d): %s", i, e)
        chunk = codes[start : start + batch]
        extra: dict[str, Any] = {}
        if day is not None:
            extra["day"] = day
        if until is not None:
            extra["until"] = until
        try:
            out.extend(
                _retry(
                    "irm_full",
                    functools.partial(fetch_irm, since, code_list=chunk, **extra),
                )
            )
        except Exception as e:
            detail: dict[str, Any] = {"codes": chunk, "error": str(e), "request_ok": False}
            if isinstance(e, FetchCoverageError):
                out.extend(e.partial_rows)
                detail.update(e.coverage)
            failures.append(detail)
            logger.warning("互动易批量采集失败 (batch %d, %d 只): %s", i, len(chunk), e)
        if progress_fn is not None:
            try:
                progress_fn(i + 1, total_batches)
            except Exception as e:  # 进度回调是旁路, 失败不反噬采集
                logger.debug("互动易进度回调失败 (batch %d): %s", i, e)
    if failures:
        raise FetchCoverageError(
            "irm_full",
            out,
            {
                "requested_codes_n": len(codes),
                "total_batches": total_batches,
                "failed_batches": failures,
                "request_ok": all(item["request_ok"] for item in failures),
                "history_coverage": "UNKNOWN",
            },
        )
    return out


__all__ = [
    "fetch_restricted_release",
    "research_whitelist",
    "fetch_research",
    "fetch_jgdy_detail",
    "fetch_irm_full",
]
