"""intel 采集 C4 期 — 信息源扩充批 (2026-08-26).

用户裁决的「信息采集系统信息来源扩充」落地 6 个新源 (2026-08-26 主树
venv akshare 1.18.64 + 直连探针实证):
- forecast: 业绩预告/快报 —— 东财 datacenter 直连 (RPT_PUBLIC_OP_NEWPREDICT
  / RPT_LICO_FN_CPD); akshare stock_yjyg_em / stock_yjkb_em 包装器已坏
  (TypeError NoneType), 弃用;
- margin: 两融余额 —— akshare stock_margin_sse (元, /1e8 归一) +
  stock_margin_szse (亿), 市场级汇总按日窗口 (since..day 逐交易日) 出 raw;
- etf_share: ETF 份额 —— akshare fund_etf_scale_sse(date=YYYYMMDD, 逐日
  可回溯, 环比可算) + fund_etf_scale_szse (仅当日快照), 市场级汇总;
- block_trade: 大宗交易明细 —— akshare stock_dzjy_mrmx 按日全市场, per-stock;
- disclosure_calendar: 财报预约披露日历 —— akshare stock_report_disclosure
  (period 候选降级: 新报告期键可能不在接口表内, 实测 '2026中报' KeyError);
- pbc_omo: 央行公开市场操作公告 —— pbc.gov.cn 列表页解析 (列表级标题+
  链接, 不抓详情正文).

与 fetchers_c3 同构: 产出 raw dict 对齐 knowledge Document 契约字段
(url/title/content/publish_date/symbols/author), 业务字段收进 extra;
akshare/httpx 一律函数内懒加载 (模块导入零触网); 大宗交易/披露日历失败抛出
异常，由批次登记失败并保留水位，真实空表仍返回空列表; 重试经 source_registry 注册表策略
(_retry 复用 fetchers_c3).

**forecast 覆盖契约** (2026-10-15): 上游分页只按 NOTICE_DATE 排序时会整页重复并
挤掉行, 旧实现还在 10 页上限处静默截断。现补次序打破列; ``fetch_forecast`` 仅在
两报表都取全时返回, 否则抛 ``FetchCoverageError`` 携带逐报表收据与已合成 raw;
批次侧 (``run_batch._run_phase2_sources``) 据此记 ok=0、转存覆盖诊断且不推进水位。

探针证伪源不入注册表: cls (签名算法已升级不可复现, nodeapi 404) /
GDELT (SSL 握手不可达) —— 见 source_registry.cls.note 与 PR 说明.

DSH 边界: 确定性 ETL (按日拉取/字段归一), DSH 无拟合点, 自研.
"""

from __future__ import annotations

import datetime as _dt
import functools
import hashlib
import json
import logging
import math
import re
import threading
from typing import Any, Callable, NoReturn

from my_trader_pkg.common.tz_utils import cn_trading_day
from my_trader_pkg.intel.fetch_coverage import FetchCoverageError
from my_trader_pkg.intel.fetchers_c3 import _clean_code, _retry, _s, _to_date

logger = logging.getLogger("intel.fetchers_c4")

_FORECAST_API = "https://datacenter-web.eastmoney.com/api/data/v1/get"
# (reportName, 报表类型标签) —— 东财 datacenter 业绩预告/业绩快报两报表
_FORECAST_REPORTS = (("RPT_PUBLIC_OP_NEWPREDICT", "预告"), ("RPT_LICO_FN_CPD", "快报"))
# 排序必须带次序打破列: 只按 NOTICE_DATE 时服务端分页不稳定 —— 2026-10-15 只读
# 探针 (1/25..31 预告, count=5262, 11 页): 重复 2839 行、去重仅 2423 行, 页 2/3 与
# 5/6 逐字相同; 补 SECURITY_CODE 后 distinct=5262 / 重复 0 (快报 8551 行同结论)。
_FORECAST_SORT_COLUMNS = "NOTICE_DATE,SECURITY_CODE"
_FORECAST_SORT_TYPES = "-1,1"
# 分页安全阀 (非业务截断点): 以响应 ``pages`` 为准, 仅声明页数超此上界才拒绝。
# 旧值 10 (=5000 行) 低于真实峰窗 (探针: 快报 8551 行 = 18 页 / 7204 行 = 15 页)。
_FORECAST_MAX_PAGES = 200
_FORECAST_PAGE_SIZE = 500
# 东财 datacenter 明确回执「返回数据为空」的业务码 (空窗/非交易日窗/越末页均回此码)。
_DC_EMPTY_CODE = 9201

# 深交所两融列 (亿元口径); 上交所对应「融券余量金额」
_SZ_MARGIN_COLS = ("融资余额", "融券余额")
_SSE_MARGIN_COLS = ("融资余额", "融券余量金额")

_PBC_LIST_URL = "https://www.pbc.gov.cn/zhengcehuobisi/125207/125213/125431/125475/index.html"
_PBC_LOOKBACK_DAYS = 7
_ANCHOR_RE = re.compile(r'<a[^>]+href="([^"]+)"[^>]*>(.*?)</a>', re.S)
_TAG_RE = re.compile(r"<[^>]+>")
_DATE_RE = re.compile(r"(\d{4}-\d{2}-\d{2})")


def _today(day: _dt.date | None) -> _dt.date:
    """业务日缺省回落机器日 (batch 恒传 day; 直调探针/回补未传才走这里)."""
    return day or cn_trading_day()


class _DcResponseError(RuntimeError):
    """datacenter 单页响应不可信 (结构异常或业务错误码): 既非数据也非合法空。"""

    def __init__(self, message: str, *, reason: str) -> None:
        super().__init__(message)
        self.reason = reason


class _DcEmptyPage(RuntimeError):
    """datacenter 单页明确回执「返回数据为空」(合法空窗 / 越过末页)。"""


def _page_int(value: Any) -> int | None:
    """响应元数据 → 非负整数; 缺失/非数/负数 → None (不得回落成 0 当证据)."""
    if isinstance(value, bool):
        return None
    if isinstance(value, float):
        return int(value) if value.is_integer() and value >= 0 else None
    if isinstance(value, int):
        return value if value >= 0 else None
    try:
        parsed = int(str(value).strip())
    except (TypeError, ValueError):
        return None
    return parsed if parsed >= 0 else None


def _page_fingerprint(rows: list[dict[str, Any]]) -> str:
    """整页内容指纹 (与行序无关), 用于识别「同一页被取两次」.

    两处 ``allow_nan=False``: 上游 datacenter 响应是**外部可注入字段**, 行内
    数值列可能带 NaN/Inf —— 严格序列化让这种值**显式抛错**并由
    ``_dc_report`` 的既有兜底记成 ``status=failed`` (水位不推进), 而不是把
    ``NaN`` 当合法指纹参与「整页重复」判定 (非有限值参与指纹会让不同脏页
    折叠成同一指纹)。
    """
    blob = json.dumps(
        sorted(
            json.dumps(r, ensure_ascii=False, sort_keys=True, default=str, allow_nan=False)
            for r in rows
        ),
        ensure_ascii=False,
        allow_nan=False,
    )
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def _dc_page(report: str, since: _dt.date, day: _dt.date, page: int, page_size: int) -> Any:
    """datacenter 单页请求 → 响应体; 传输/解析失败原样抛出 (交 _retry 与覆盖收据)."""
    import httpx

    resp = httpx.get(
        _FORECAST_API,
        params={
            "sortColumns": _FORECAST_SORT_COLUMNS,
            "sortTypes": _FORECAST_SORT_TYPES,
            "pageSize": page_size,
            "pageNumber": page,
            "reportName": report,
            "columns": "ALL",
            "filter": (
                f"(NOTICE_DATE>='{since.isoformat()}')(NOTICE_DATE<='{day.isoformat()} 23:59:59')"
            ),
        },
        headers={"User-Agent": "Mozilla/5.0"},
        timeout=15,
    )
    # R3-32 (2026-09-14, 三轮审计 S3): 不判状态码时 429/5xx 的可解析体没有 success
    # 字段, 旧实现直接 return [] → 记 ok=1/n_rows=0 且水位照推。补 raise_for_status。
    resp.raise_for_status()
    return resp.json()


def _dc_page_facts(payload: Any, page: int) -> tuple[list[dict[str, Any]], int | None, int | None]:
    """单页响应体 → (行, 声明总页数, 声明总条数); 不得把「结构异常」压成「无数据」."""
    if not isinstance(payload, dict):
        raise _DcResponseError(
            f"第{page}页响应不是对象: {type(payload).__name__}", reason="structure"
        )
    if not payload.get("success"):
        code = payload.get("code")
        if code == _DC_EMPTY_CODE:
            raise _DcEmptyPage(f"第{page}页返回数据为空")
        raise _DcResponseError(
            f"第{page}页业务失败: code={code!r} message={_s(payload.get('message'))[:80]!r}",
            reason="api_error",
        )
    result = payload.get("result")
    if not isinstance(result, dict):
        raise _DcResponseError(
            f"第{page}页 result 结构异常: {type(result).__name__}", reason="structure"
        )
    raw_rows = result.get("data")
    if raw_rows is None:
        raw_rows = []
    if not isinstance(raw_rows, list):
        raise _DcResponseError(
            f"第{page}页 data 结构异常: {type(raw_rows).__name__}", reason="structure"
        )
    rows = [r for r in raw_rows if isinstance(r, dict)]
    if len(rows) != len(raw_rows):
        raise _DcResponseError(
            f"第{page}页含 {len(raw_rows) - len(rows)} 条非对象行", reason="structure"
        )
    return rows, _page_int(result.get("pages")), _page_int(result.get("count"))


def _incomplete(
    coverage: dict[str, Any], rows: list[dict[str, Any]], status: str, reason: str, note: str
) -> NoReturn:
    """收据落地为「不完整」并抛 FetchCoverageError (已取得的行随异常交付)."""
    coverage.update(status=status, reason=reason, note=note, rows=len(rows))
    raise FetchCoverageError("forecast", list(rows), coverage)


def _dc_report(
    report: str, since: _dt.date, day: _dt.date, page_size: int = _FORECAST_PAGE_SIZE
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """单报表按 NOTICE_DATE 窗口**取全** → (rows, 覆盖收据); 未取全抛 FetchCoverageError.

    完整性只认响应证据, 不认「返回了非空列表」: ``pages`` 声明读完后 (``page >=
    pages``) 才算完整, ``count`` 作交叉证据 (去重实取行数 != 声明条数 ⇒ 缺行);
    **正好在上限处读完 = 完整** (依证据判, 不因「触顶」机械失败), 上限处仍有更多页
    或无元数据满页触顶 ⇒ 不完整 (未知 != 完整); 单页请求失败、结构异常、业务错误码、
    中途空页 (声明还有页却无数据)、整页内容重复、页间 pages/count 漂移 ⇒ 不完整;
    首页即 ``_DC_EMPTY_CODE`` ⇒ 合法空窗 (完整 + 0 行, 空抓由批次侧不推水位)。

    收据 ``status``: ``complete`` 读全 | ``failed`` 首页即失败 | ``partial`` 取得若干页
    后中断 | ``invalid`` 响应不可信 (结构异常/业务错误码/整页重复) | ``unknown`` 未判定。
    """
    coverage: dict[str, Any] = {
        "report": report,
        "page_size": page_size,
        "max_pages": _FORECAST_MAX_PAGES,
        "pages_fetched": 0,
        "pages_expected": None,
        "rows": 0,
        "count": None,
        "status": "unknown",
        "reason": "",
        "note": "",
    }
    out: list[dict[str, Any]] = []
    row_keys: set[str] = set()
    fingerprints: set[str] = set()
    expected_pages: int | None = None
    expected_count: int | None = None
    page = 1
    # 循环出口全在体内, 故不写 `while page <= _FORECAST_MAX_PAGES` + 循环后
    # 「未收敛」raise 的形态: 那个 raise 恒不可达, 只会被覆盖率排除注释掩盖。
    # 终止证据: ① 读完声明页/启发式读完 → return; ② 任一失效面 → _incomplete
    # 抛 FetchCoverageError (NoReturn); ③ page 增至上限 → 必命中②。
    while True:
        try:
            # _retry 只包单页请求 (与两融明细逐腿同构造): 重试失败时已取得的页不丢
            payload = _retry(
                "forecast", functools.partial(_dc_page, report, since, day, page, page_size)
            )
        except Exception as e:
            _incomplete(
                coverage,
                out,
                "failed" if page == 1 else "partial",
                "page_error",
                f"第{page}页请求失败: {e!r}",
            )
        try:
            rows, pages, count = _dc_page_facts(payload, page)
        except _DcEmptyPage as e:
            if page == 1 or expected_pages is None:
                # 首页明确无数据 = 合法空窗; 无元数据启发式下空页 = 自然结束
                coverage.update(
                    status="complete",
                    reason="empty",
                    note=str(e),
                    pages_fetched=0,
                    pages_expected=0,
                    rows=0,
                    count=0,
                )
                return out, coverage
            # 声明还有页却返回空 = 缺页, 不得当读全
            _incomplete(
                coverage, out, "partial", "empty_page", f"{e}; 响应声明共 {expected_pages} 页"
            )
        except _DcResponseError as e:
            _incomplete(coverage, out, "failed" if page == 1 else "invalid", e.reason, str(e))
        if rows:
            fingerprint = _page_fingerprint(rows)
            if fingerprint in fingerprints:
                _incomplete(
                    coverage,
                    out,
                    "invalid",
                    "duplicate_page",
                    f"第{page}页与已取页面整页重复 (分页排序不稳定)",
                )
            fingerprints.add(fingerprint)
        if pages is not None:
            if expected_pages is None:
                expected_pages = pages
            elif pages != expected_pages:
                _incomplete(
                    coverage,
                    out,
                    "partial",
                    "snapshot_changed",
                    f"第{page}页声明页数 {pages} 与首页 {expected_pages} 不一致",
                )
        if count is not None:
            if expected_count is None:
                expected_count = count
            elif count != expected_count:
                _incomplete(
                    coverage,
                    out,
                    "partial",
                    "snapshot_changed",
                    f"第{page}页声明条数 {count} 与首页 {expected_count} 不一致",
                )
        out.extend(rows)
        for row in rows:
            # allow_nan=False: 去重键必须**显式拒绝**非有限值 ——
            # ``NaN != NaN`` 会让同一脏行每次生成不同键, 去重实取条数虚高并进一步
            # 触发 count_mismatch; 抛出的 ValueError 由调用方既有兜底记成
            # status=failed (不推进水位), 不静默吞掉脏值。
            row_keys.add(
                json.dumps(row, ensure_ascii=False, sort_keys=True, default=str, allow_nan=False)
            )
        coverage.update(pages_fetched=page, pages_expected=expected_pages, count=expected_count)
        # 完整性判据: pages 声明为准; 无声明时退化为「未满页 = 读完」启发式
        declared_done = expected_pages is not None and page >= expected_pages
        heuristic_done = expected_pages is None and len(rows) < page_size
        if declared_done or heuristic_done:
            distinct = len(row_keys)
            if expected_count is not None and distinct != expected_count:
                _incomplete(
                    coverage,
                    out,
                    "partial",
                    "count_mismatch",
                    f"响应声明 {expected_count} 条, 去重实取 {distinct} 条",
                )
            coverage.update(
                status="complete",
                reason="",
                note="",
                pages_fetched=page,
                pages_expected=expected_pages,
                rows=distinct,
                count=expected_count,
            )
            return out, coverage
        if page >= _FORECAST_MAX_PAGES:
            _incomplete(
                coverage,
                out,
                "partial",
                "max_pages" if expected_pages is not None else "max_pages_unknown",
                (
                    f"已达分页上限 {_FORECAST_MAX_PAGES} 页, 响应仍声明 {expected_pages} 页"
                    if expected_pages is not None
                    else f"已达分页上限 {_FORECAST_MAX_PAGES} 页且无页数元数据, 无法证明读完"
                ),
            )
        page += 1


def _dc_rows(
    report: str, since: _dt.date, day: _dt.date, page_size: int = _FORECAST_PAGE_SIZE
) -> list[dict[str, Any]]:
    """东财 datacenter 单报表按 NOTICE_DATE 窗口取全 → 行列表.

    仅当覆盖完整才返回; 否则抛 :class:`FetchCoverageError` 并在 ``coverage``
    携带收据 —— 调用方**不得**把已取得的行当全窗口成功。
    """
    rows, _coverage = _dc_report(report, since, day, page_size)
    return rows


def _amp_range(lo: Any, hi: Any) -> str:
    """变动幅度下/上限 → 「+10.00%~+20.00%」; 缺失返回空串."""
    try:
        return f"{float(lo):+.2f}%~{float(hi):+.2f}%"
    except (TypeError, ValueError):
        return ""


def _forecast_raw_from_row(
    row: dict[str, Any], *, kind: str, since: _dt.date
) -> dict[str, Any] | None:
    """业绩预告/快报单行 → raw; 公告日窗口外或代码缺失返回 None."""
    notice = _to_date(row.get("NOTICE_DATE"))
    if notice is None or notice < since:
        return None
    code = _clean_code(row.get("SECURITY_CODE"))
    if not code:
        return None
    name = _s(row.get("SECURITY_NAME_ABBR"))
    if kind == "预告":
        ptype = _s(row.get("PREDICT_TYPE"))
        amp = _amp_range(row.get("ADD_AMP_LOWER"), row.get("ADD_AMP_UPPER"))
        title = f"业绩预告: {name} {ptype}"
        if amp:
            title += f" {amp}"
        content = (
            f"{_s(row.get('PREDICT_FINANCE'))} {_s(row.get('PREDICT_CONTENT'))} "
            f"{_s(row.get('CHANGE_REASON_EXPLAIN'))}"
        ).strip()[:800]
        extra = {"报表类型": kind, "预告类型": ptype, "变动幅度": amp}
    else:
        title = f"业绩快报: {name} ({notice.isoformat()})"
        content = (
            f"净利润 {_s(row.get('PARENT_NETPROFIT'))}; 每股收益 {_s(row.get('BASIC_EPS'))}; "
            f"净资产收益率 {_s(row.get('WEIGHTAVG_ROE'))}; 营业收入 {_s(row.get('TOTAL_OPERATE_INCOME'))}"
        )[:800]
        extra = {"报表类型": kind, "预告类型": "", "变动幅度": ""}
    # 幂等键 B 档复合哈希 (标题+内容头): 同公司同日同预告类型不同预测指标
    # (净利润/营收) 不再碰撞丢数据 (采集 SPEC §9.1 禁标题裸哈希)
    url = (
        f"forecast://{code}/{notice.isoformat()}/"
        f"{hashlib.sha256(f'{title}|{content[:80]}'.encode()).hexdigest()[:8]}"
    )
    return {
        "url": url,
        "title": title[:100],
        "content": content,
        "publish_date": notice.isoformat(),
        "symbols": (code,),
        "author": f"东财业绩{kind}",
        "extra": extra,
        **extra,  # 顶层摊开, 供 raw_to_document → extra_json_for
    }


def fetch_forecast(since: _dt.date, *, day: _dt.date | None = None) -> list[dict[str, Any]]:
    """业绩预告+业绩快报 (NOTICE_DATE 窗口增量) → raw 列表; 未证完整则拒绝返回.

    day 为批次业务日 (禁 date.today() 机时依赖)。

    **覆盖契约**: 两报表在同一 ``(since, day)`` 上对称判定, **都取全**才返回; 任一
    报表业务失败/传输失败/结构异常/分页未读完/重复页或缺页/完整性未知, 抛
    :class:`FetchCoverageError` —— ``partial_rows`` 携带已合成 raw (供覆盖诊断归档),
    ``coverage`` 为 ``{source, since, day, complete, reports:{预告|快报}}`` 收据。
    部分结果不得冒充全窗口成功 (批次侧据此不推进水位); 合法空窗算完整 (0 行);
    单行合成失败跳过并计数进收据, 不升级为整报表失败。
    """
    day = _today(day)
    out: list[dict[str, Any]] = []
    reports: dict[str, Any] = {}
    coverage: dict[str, Any] = {
        "source": "forecast",
        "since": since.isoformat(),
        "day": day.isoformat(),
        "complete": False,
        "reports": reports,
    }
    failed = False
    for report, kind in _FORECAST_REPORTS:
        try:
            rows, receipt = _dc_report(report, since, day)
        except FetchCoverageError as e:
            rows = list(e.partial_rows)
            receipt = dict(e.coverage)
            failed = True
        except Exception as e:  # 兜底: 未预期异常同样不得冒充完整
            logger.warning("业绩%s采集异常 (%s): %s", kind, report, e)
            rows = []
            receipt = {
                "report": report,
                "page_size": _FORECAST_PAGE_SIZE,
                "max_pages": _FORECAST_MAX_PAGES,
                "pages_fetched": 0,
                "pages_expected": None,
                "rows": 0,
                "count": None,
                "status": "failed",
                "reason": "unexpected_error",
                "note": repr(e),
            }
            failed = True
        receipt["kind"] = kind
        raws_n = 0
        skipped_n = 0
        for row in rows:
            try:
                raw = _forecast_raw_from_row(row, kind=kind, since=since)
            except Exception as e:
                logger.warning("业绩%s单行合成失败, 跳过: %s", kind, e)
                skipped_n += 1
                continue
            if raw:
                out.append(raw)
                raws_n += 1
            else:
                skipped_n += 1
        receipt["raws"] = raws_n
        receipt["rows_skipped"] = skipped_n
        reports[kind] = receipt
    if failed:
        raise FetchCoverageError("forecast", list(out), coverage)
    coverage["complete"] = True
    return out


def _margin_col(row: Any, col: str, *, scale: float) -> float:
    """金额归一；缺失、非有限及负余额不得成为真实零。"""
    value = float(str(row.get(col)).replace(",", "").strip()) / scale
    if not math.isfinite(value) or value < 0:
        raise ValueError(f"{col} 不是有限非负金额")
    return value


# 两融接口单市墙钟硬超时 —— akshare 内部 requests 无 timeout 参数, SSL
# 握手可无限挂起 (2026-08-31 实证: afterclose 批卡死 9.5h, retry/except
# 全部失效). 正常响应秒级, 60s 已足够宽.
_MARGIN_TIMEOUT_S = 60.0


def _fetch_hard_timeout(fn: Callable[[], Any], seconds: float) -> Any:
    """在线程中执行 fn, 超时抛 TimeoutError (主流程放弃, 不阻塞批).

    超时线程无法强杀 (Python 线程无 kill), 挂起请求随批进程退出自然回收;
    daemon 线程不会阻止进程退出.
    """
    box: dict[str, Any] = {}

    def _run() -> None:
        try:
            box["v"] = fn()
        except Exception as e:  # 回主线程原样抛出（BLE001 未启用,无需 noqa）
            box["e"] = e

    t = threading.Thread(target=_run, daemon=True)
    t.start()
    t.join(seconds)
    if t.is_alive():
        raise TimeoutError(f"调用 {fn!r} 超过 {seconds}s 硬超时")
    if "e" in box:
        raise box["e"]
    return box.get("v")


def fetch_margin(since: _dt.date, *, day: _dt.date | None = None) -> list[dict[str, Any]]:
    """逐交易日取得两市余额；覆盖不完整时携带已取得事实抛错。"""
    from my_trader_pkg.market.trading_session import (
        calendar_degraded_for,
        is_trading_day,
        is_trading_day_strict,
    )

    day = _today(day)
    coverage: dict[str, Any] = {
        "source": "margin",
        "since": since.isoformat(),
        "day": day.isoformat(),
        "complete": False,
        "days": {},
    }
    out: list[dict[str, Any]] = []
    if since > day or day > cn_trading_day():
        coverage["days"][day.isoformat()] = {
            market: {"status": "invalid", "note": "请求窗口倒序或包含未来日期"}
            for market in ("sse", "szse")
        }
        raise FetchCoverageError("margin", out, coverage)
    d = since
    while d <= day:
        trading = is_trading_day(d)
        if calendar_degraded_for(d) or (trading and not is_trading_day_strict(d)):
            coverage["days"][d.isoformat()] = {
                market: {"status": "unknown", "note": "交易日历已降级"}
                for market in ("sse", "szse")
            }
        elif trading:
            import akshare as ak

            raw, states = _margin_day(ak, d)
            coverage["days"][d.isoformat()] = states
            if raw is not None:
                out.append(raw)
        d += _dt.timedelta(days=1)
    if any(
        state["status"] != "complete"
        for states in coverage["days"].values()
        for state in states.values()
    ):
        raise FetchCoverageError("margin", out, coverage)
    return out


def _margin_day(ak: Any, day: _dt.date) -> tuple[dict[str, Any] | None, dict[str, dict[str, str]]]:
    """保留逐市场状态；上交所校验响应日，深交所绑定官方请求日期。"""
    d = day.strftime("%Y%m%d")
    amounts: dict[str, dict[str, float]] = {"sse": {}, "szse": {}}
    states: dict[str, dict[str, str]] = {}
    for market, columns, scale in (("sse", _SSE_MARGIN_COLS, 1e8), ("szse", _SZ_MARGIN_COLS, 1.0)):
        try:
            if market == "sse":
                request = functools.partial(ak.stock_margin_sse, start_date=d, end_date=d)
            else:
                request = functools.partial(ak.stock_margin_szse, date=d)
            df = _fetch_hard_timeout(
                functools.partial(_retry, "margin", request), _MARGIN_TIMEOUT_S
            )
        except Exception as exc:
            states[market] = {"status": "failed", "note": str(exc)}
            continue
        if df is None or getattr(df, "empty", True):
            states[market] = {"status": "empty", "note": "请求日期无已发布余额"}
            continue
        try:
            if len(df) != 1:
                raise ValueError("请求单日应仅返回一条汇总")
            row = df.iloc[0]
            if market == "sse" and _to_date(row.get("信用交易日期")) != day:
                raise ValueError("信用交易日期缺失或不匹配请求日期")
            amounts[market] = {c: _margin_col(row, c, scale=scale) for c in columns}
        except (TypeError, ValueError, KeyError, AttributeError, IndexError) as exc:
            states[market] = {"status": "invalid", "note": str(exc)}
            continue
        states[market] = {"status": "complete", "note": ""}
    sh, sz = amounts["sse"], amounts["szse"]
    if not sh and not sz:
        return None, states
    total = sum(sh.values()) + sum(sz.values())
    # R3-18 修复 (2026-09-14, 三轮审计 S3): 标题是 documents 面第一可读字段。
    # 原实现恒写「沪深合计」—— extra 侧已按 B2 修复改为只发已成功市的键, 标题
    # 侧却未同步: 单市成功时标题与「两市正常」在标题上不可区分, 使两融序列在
    # documents 面成为口径混杂序列 (沪-only 与 深-only 交替 → 假跳变)。
    # 标题改用与 extra 同源的**已成功市集合**; 两市皆有时文案保持不变。
    scope = "沪深合计" if (sh and sz) else ("沪市" if sh else "深市")
    lines = []
    if sh:
        lines.append(
            f"沪: 融资余额 {sh['融资余额']:.2f} 亿元, 融券余额 {sh['融券余量金额']:.2f} 亿元"
        )
    if sz:
        lines.append(f"深: 融资余额 {sz['融资余额']:.2f} 亿元, 融券余额 {sz['融券余额']:.2f} 亿元")
    # 缺失市不发 0.00 伪值 (B2 审计): docstring「单市失败只降级报已有市」——
    # extra 只发已成功市的键, 缺失市留无键 (消费方白名单按 key 取, 缺即无)
    extra: dict[str, str] = {}
    if sh:
        extra["沪融资余额"] = f"{sh['融资余额']:.2f}"
        extra["沪融券余额"] = f"{sh['融券余量金额']:.2f}"
    if sz:
        extra["深融资余额"] = f"{sz['融资余额']:.2f}"
        extra["深融券余额"] = f"{sz['融券余额']:.2f}"
    raw = {
        "url": f"margin://{day.isoformat()}",
        "title": f"两融余额: {scope} {total:.2f} 亿元",
        "content": "; ".join(lines),
        "publish_date": day.isoformat(),
        "symbols": [],
        "author": "融资融券",
        "extra": extra,
        **extra,
    }
    return raw, states


def _etf_rows(df: Any, code_col: str, share_col: str) -> tuple[list[tuple[str, float]], int, int]:
    """ETF DataFrame → ([(6 位裸码, 份额)], 原始行数, 无效行数).

    无效行按 upstream_parse_zero_guard.md §1「行剔除 + 计数」: 缺代码/非数值/
    非有限/非正份额一律剔除并计数 (整面零有效行与真实空批由此可分, WO-32)。
    """
    if df is None or len(df) == 0:
        return [], 0, 0
    raw = int(len(df))
    out: list[tuple[str, float]] = []
    bad = 0
    for _, row in df.iterrows():
        code = _clean_code(row.get(code_col))
        try:
            share = float(str(row.get(share_col)).replace(",", "").strip())
        except (TypeError, ValueError) as e:
            logger.debug("ETF 份额行解析失败 (%s=%r), 跳过: %s", share_col, row.get(share_col), e)
            bad += 1
            continue
        if code and math.isfinite(share) and share > 0:
            out.append((code, share))
        else:
            bad += 1
    return out, raw, bad


def fetch_etf_share(
    day: _dt.date | None = None, *, source_health: dict[str, str] | None = None
) -> list[dict[str, Any]]:
    """ETF 份额 (沪按日可回溯含环比, 深仅当日) → 单条市场级汇总 raw.

    沪: fund_etf_scale_sse(date=YYYYMMDD) 逐日可回溯 —— 与近 7 日内最近
    一个前日快照对比, 环比按份额合计口径, 增减 Top3 进正文; 深:
    fund_etf_scale_szse() 仅当日快照, 只出合计与 Top3. 两市均空返回 [].
    分面降级留痕 (2026-11-20 WO-32, upstream_parse_zero_guard.md §4): 沪/深两面
    独立取数, 整面零有效行 (抛错/缺接口/全行无效) 即该面失败 —— 收据经调用方
    传入的 source_health 字典回传 (fetch_zt_lhb 同款既有通道): 整面写
    facet_degraded sh=<valid>/<raw>,sz=<valid>/<raw>, 仅部分坏行写
    parse_bad sh=<bad>/<raw>,sz=<bad>/<raw>。两面皆零仍返回 [] (契约不变), 由
    run_batch 按收据记 ok=0; 缺失面不发 0.00 伪值 (extra 只发成功面的键)。
    """
    import akshare as ak

    day = _today(day)
    sh_cur: list[tuple[str, float]] = []
    sh_prev: dict[str, float] = {}
    sh_raw = sh_bad = 0
    if hasattr(ak, "fund_etf_scale_sse"):
        try:
            df = _retry("etf_share", lambda: ak.fund_etf_scale_sse(date=day.strftime("%Y%m%d")))
            sh_cur, sh_raw, sh_bad = _etf_rows(df, "基金代码", "基金份额")
        except Exception as e:
            logger.warning("上交所 ETF 份额采集失败: %s", e)
        for back in range(1, 8):
            d2 = day - _dt.timedelta(days=back)
            try:
                df2 = _retry(
                    "etf_share",
                    functools.partial(ak.fund_etf_scale_sse, date=d2.strftime("%Y%m%d")),
                )
                rows2, _raw2, _bad2 = _etf_rows(df2, "基金代码", "基金份额")
                if rows2:
                    sh_prev = dict(rows2)
                    break
            except Exception as e:
                logger.debug("上交所 ETF 份额前日探针失败 (%s), 继续回看: %s", d2, e)
    else:
        logger.warning("akshare 缺 fund_etf_scale_sse, 上交所 ETF 份额降级")
    sz_cur: list[tuple[str, float]] = []
    sz_raw = sz_bad = 0
    if hasattr(ak, "fund_etf_scale_szse"):
        try:
            df = _retry("etf_share", lambda: ak.fund_etf_scale_szse())
            sz_cur, sz_raw, sz_bad = _etf_rows(df, "基金代码", "基金份额")
        except Exception as e:
            logger.warning("深交所 ETF 份额采集失败: %s", e)
    else:
        logger.warning("akshare 缺 fund_etf_scale_szse, 深交所 ETF 份额降级")
    degraded = not sh_cur or not sz_cur  # 规则 §4: 整面零有效行按该面失败留痕
    if source_health is not None and (degraded or sh_bad or sz_bad):
        notes = []
        if degraded:
            notes.append(f"facet_degraded sh={len(sh_cur)}/{sh_raw},sz={len(sz_cur)}/{sz_raw}")
        if sh_bad or sz_bad:
            notes.append(f"parse_bad sh={sh_bad}/{sh_raw},sz={sz_bad}/{sz_raw}")
        source_health["etf_share"] = "; ".join(notes)[:200]
    if not sh_cur and not sz_cur:
        return []
    sh_total = sum(v for _, v in sh_cur)
    sz_total = sum(v for _, v in sz_cur)
    # 缺失市不发 0.00 伪值 (B2 审计, 与 margin extra 同口径)
    parts: list[str] = []
    lines: list[str] = []
    if sh_cur:
        parts.append(f"沪 {sh_total / 1e8:.2f} 亿份")
        lines.append(f"沪 ETF {len(sh_cur)} 只, 份额合计 {sh_total / 1e8:.2f} 亿份")
    if sz_cur:
        parts.append(f"深 {sz_total / 1e8:.2f} 亿份")
        lines.append(f"深 ETF {len(sz_cur)} 只, 份额合计 {sz_total / 1e8:.2f} 亿份")
    title = "ETF 份额: " + " / ".join(parts)
    if sh_cur and sh_prev:
        prev_total = sum(sh_prev.values())
        delta = sh_total - prev_total
        title += f" (沪环比 {delta / prev_total:+.2%})"
        moves = [(c, v - sh_prev.get(c, v)) for c, v in sh_cur]
        top_up = sorted(moves, key=lambda t: -t[1])[:3]
        top_dn = sorted(moves, key=lambda t: t[1])[:3]
        if top_up:
            lines.append("沪增持 Top: " + ", ".join(f"{c} {d / 1e8:+.2f}亿份" for c, d in top_up))
        if top_dn:
            lines.append("沪减持 Top: " + ", ".join(f"{c} {d / 1e8:+.2f}亿份" for c, d in top_dn))
    if sz_cur:
        top_sz = sorted(sz_cur, key=lambda t: -t[1])[:3]
        lines.append("深 Top: " + ", ".join(f"{c} {v / 1e8:.2f}亿份" for c, v in top_sz))
    extra: dict[str, str] = {}
    if sh_cur:
        extra["沪份额合计"] = f"{sh_total / 1e8:.2f}"
    if sz_cur:
        extra["深份额合计"] = f"{sz_total / 1e8:.2f}"
    return [
        {
            "url": f"etf://{day.isoformat()}",
            "title": title[:100],
            "content": "; ".join(lines)[:1200],
            "publish_date": day.isoformat(),
            "symbols": [],
            "author": "ETF份额",
            "extra": extra,
            **extra,
        }
    ]


def fetch_block_trade(since: _dt.date, *, day: _dt.date | None = None) -> list[dict[str, Any]]:
    """大宗交易每日明细 (akshare stock_dzjy_mrmx, A股按日区间) → raw.

    列 (2026-08-25 实测): 序号/交易日期/证券代码/证券简称/涨跌幅/收盘价/
    成交价/折溢率/成交量/成交额/成交额/流通市值/买方营业部/卖方营业部.
    """
    import akshare as ak

    day = _today(day)
    if not hasattr(ak, "stock_dzjy_mrmx"):
        raise RuntimeError("akshare 缺 stock_dzjy_mrmx，大宗交易不可用")
    try:
        df = _retry(
            "block_trade",
            lambda: ak.stock_dzjy_mrmx(
                symbol="A股", start_date=since.strftime("%Y%m%d"), end_date=day.strftime("%Y%m%d")
            ),
        )
    except Exception as e:
        raise RuntimeError(f"大宗交易采集失败: {e}") from e
    if df is None:
        raise RuntimeError("大宗交易接口返回 None")
    if df.empty:
        return []
    out: list[dict[str, Any]] = []
    for _, row in df.iterrows():
        try:
            code = _clean_code(row.get("证券代码"))
            if not code:
                continue
            pub = _to_date(row.get("交易日期")) or day
            if pub < since:
                continue
            name = _s(row.get("证券简称"))
            premium = _s(row.get("折溢率"))
            amount = _s(row.get("成交额"))
            buyer = _s(row.get("买方营业部"))
            seller = _s(row.get("卖方营业部"))
            extra = {"折溢率": premium, "成交额": amount, "买方营业部": buyer, "卖方营业部": seller}
            title = f"大宗交易: {name} 折溢率{premium}%"
            content = f"成交额 {amount}; 买方 {buyer} → 卖方 {seller}"
            # 幂等键 B 档复合哈希 (标题+内容头): 同日同股多笔同折溢率不再碰撞
            # 丢数据 (采集 SPEC §9.1 禁标题裸哈希)
            url = (
                f"blocktrade://{code}/{pub.isoformat()}/"
                f"{hashlib.sha256(f'{title}|{content[:80]}'.encode()).hexdigest()[:8]}"
            )
            out.append(
                {
                    "url": url,
                    "title": title[:100],
                    "content": content,
                    "publish_date": pub.isoformat(),
                    "symbols": (code,),
                    "author": "大宗交易",
                    "extra": extra,
                    **extra,
                }
            )
        except Exception as e:
            logger.warning("大宗交易单行合成失败, 跳过: %s", e)
    return out


def fetch_disclosure_calendar(
    day: _dt.date | None = None, *, horizon_days: int = 30, cap: int = 500
) -> list[dict[str, Any]]:
    """财报预约披露日历 (akshare stock_report_disclosure) → raw.

    period 候选按当年→上年的报告期顺序降级尝试 (接口表内不保证新期键
    存在, 键式为 {y}一季 / {y}半年报 / {y}三季 / {y}年报); 只保留披露时间落在
    [day, day+horizon_days] 的未来预约, 按披露日排序取前 cap
    (防披露季末全表数千行冲量). publish_date 记快照日 (PIT 口径),
    实际披露日收在 extra 披露时间.
    """
    import akshare as ak

    day = _today(day)
    if not hasattr(ak, "stock_report_disclosure"):
        raise RuntimeError("akshare 缺 stock_report_disclosure，披露日历不可用")
    periods: list[str] = []
    for y in (day.year, day.year - 1):
        # R3-07 修复 (2026-09-13, 三轮审计 S2): akshare stock_report_disclosure 的
        # period 受控键集 = {y}一季 / {y}半年报 / {y}三季 / {y}年报
        # (.venv akshare/stock_feature/stock_yjyg_cninfo.py:38-43)。原候选串
        # 「三季报 / 中报 / 一季报」三个均不在键集内 → 只剩「年报」一支可用。
        periods.extend([f"{y}三季", f"{y}半年报", f"{y}年报", f"{y}一季"])
    df = None
    period = ""
    last_error: Exception | None = None
    for cand in periods:
        try:
            df = _retry(
                "disclosure_calendar",
                functools.partial(ak.stock_report_disclosure, market="沪深京", period=cand),
            )
            if df is None:
                raise RuntimeError(f"披露日历接口返回 None ({cand})")
            period = cand
            break
        except Exception as e:
            last_error = e
            logger.debug("披露日历 period=%s 不可用, 换候选: %s", cand, e)
    else:
        raise RuntimeError(f"披露日历所有报告期采集失败: {last_error}") from last_error
    if df.empty:
        return []
    horizon = day + _dt.timedelta(days=horizon_days)
    out: list[dict[str, Any]] = []
    for _, row in df.iterrows():
        try:
            code = _clean_code(row.get("股票代码"))
            name = _s(row.get("股票简称"))
            if not code or not name:
                continue
            # R3-07 修复 (2026-09-13, 三轮审计 S2): 上游实产列名为
            # 首次预约 / 初次变更 / 二次变更 / 三次变更 / 实际披露
            # (同上 akshare 源 :59-86)。原三处「…时间」键**全不存在** →
            # _to_date(None) 恒 None → 每行 continue → 该源自接入以来恒空
            # 却记 ok=1 且水位照推。预约披露日取「最后一次变更」优先 (改期
            # 覆盖首次预约), 缺变更记录时回落首次预约。
            first = (
                _to_date(row.get("三次变更"))
                or _to_date(row.get("二次变更"))
                or _to_date(row.get("初次变更"))
                or _to_date(row.get("首次预约"))
            )
            latest = _to_date(row.get("实际披露"))
            if first is None or first < day or first > horizon:
                continue
            extra = {"披露时间": first.isoformat(), "报告期": period}
            title = f"财报披露: {name} ({first.isoformat()})"
            content = f"报告期 {period}; 最新披露 {latest.isoformat() if latest else '未披露'}"
            url = f"disclosure://{code}/{period}/{first.isoformat()}"
            out.append(
                {
                    "url": url,
                    "title": title[:100],
                    "content": content,
                    "publish_date": day.isoformat(),
                    "symbols": (code,),
                    "author": "东财披露日历",
                    "extra": extra,
                    **extra,
                }
            )
        except Exception as e:
            logger.warning("披露日历单行合成失败, 跳过: %s", e)
    out.sort(key=lambda r: r["extra"]["披露时间"])
    return out[:cap]


def fetch_pbc_omo(day: _dt.date | None = None) -> list[dict[str, Any]]:
    """央行公开市场操作公告 (pbc.gov.cn 列表页) → raw (列表级标题+链接).

    页面结构: 公告标题在 <a> 文本, 日期在相邻 td (锚点前 300 字符内
    回溯匹配, 无日期回落 day); 只保留近 _PBC_LOOKBACK_DAYS 日窗口
    (列表页滚动), 详情正文不抓 (留痕级覆盖, 细节由金十/联播通道承载).
    """
    import httpx

    day = _today(day)
    try:
        resp = httpx.get(
            _PBC_LIST_URL,
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=15,
            follow_redirects=True,
        )
        # R2-B2: HTTP 状态码检查 —— 403 反爬/5xx 错误页原被当正文解析, 找不
        # 到锚点静默返回空且健康度记 ok=1 (假绿); HTTPError 上抛 → run_batch
        # 记账 ok=0 + 注册表 polite 重试真实可达 (解析类失败仍地警示降级)
        resp.raise_for_status()
        html = resp.content.decode("utf-8", errors="replace")
    except httpx.HTTPError:
        raise
    except Exception as e:
        logger.warning("央行公开市场公告页采集失败: %s", e)
        return []
    floor = day - _dt.timedelta(days=_PBC_LOOKBACK_DAYS)
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for m in _ANCHOR_RE.finditer(html):
        href, text = m.group(1), _TAG_RE.sub("", m.group(2)).strip()
        if "公告" not in text or len(text) < 10:
            continue
        d = None
        # 锚点前 300 字符内的日期取最后一个 (行紧凑时左邻上一行日期在前,
        # 取末位才是本行日期); 无日期回落 day
        dms = _DATE_RE.findall(html[max(0, m.start() - 300) : m.start()])
        if dms:
            d = _to_date(dms[-1])
        d = d or day
        if d < floor:
            continue
        url = f"pbc://{d.isoformat()}/{hashlib.sha256(text.encode()).hexdigest()[:8]}"
        if url in seen:
            continue
        seen.add(url)
        deep = href if href.startswith("http") else f"https://www.pbc.gov.cn{href}"
        out.append(
            {
                "url": url,
                "title": text[:100],
                "content": f"{text}; {deep}",
                "publish_date": d.isoformat(),
                "symbols": [],
                "author": "央行公开市场",
                "extra": {},
            }
        )
    return out


__all__ = [
    "fetch_forecast",
    "fetch_margin",
    "fetch_etf_share",
    "fetch_block_trade",
    "fetch_disclosure_calendar",
    "fetch_pbc_omo",
]
