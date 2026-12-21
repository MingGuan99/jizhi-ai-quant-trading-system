"""龙虎榜「后验涨幅」fetcher (D1/D2/D5/D10/D20/D30) —— 东财数据中心直连 (2026-11-20).

## 为什么是**独立源**(方案 A)而不是改造 `fetch_zt_lhb`

既有 `lhb` 源 (`intel.fetchers_phase2:fetch_zt_lhb`) 负责「**当日**榜单」: 上榜原因 /
净买额 / 机构买卖 / 营业部席位, 经 akshare `stock_lhb_detail_em` 取数。本源只负责
「**上榜之后**的表现」: 东财数据中心 `reportName=RPT_DAILYBILLBOARD_DETAILSNEW`
(实测 271,518 行 / 2004 年起) 自带 D1/D2/D5/D10/D20/D30 六个窗口的收盘后验涨跌幅。

两者**语义不同、字段不重叠**, 按 `(biz_date, code)` 关联即可拼成「上榜 → 后验」血缘;
因此不是「同语义双实现」: 本源**不取**任何当日榜单字段(净买额/席位/机构买卖一概不碰),
既有 `fetch_zt_lhb` 一字未改。分工权威登记在 `sources_catalog` 两源的 note 与本模块。

## 字段与单位口径 (原值直存, 不换算)

| 上游列 | 含义 | 单位 |
| :-- | :-- | :-- |
| `D1/D2/D5/D10/D20/D30_CLOSE_ADJCHRATE` | 上榜后第 k 个交易日的**收盘后验涨跌幅** | **百分比数值** (`-5.66` = −5.66%) |
| `CHANGE_RATE` | 上榜当日涨跌幅 | **百分比数值** |
| `CLOSE_PRICE` | 上榜日收盘价 | 元 |
| `TRADE_DATE` / `SECURITY_CODE` / `SECURITY_NAME_ABBR` / `EXPLANATION` / `TRADE_ID` | 身份与区分键 | — |

**不做任何换算**: 上游给 `-5.66210046` 就落 `-5.66210046`(百分比数值), 绝不改写成
小数 `-0.0566`。落库列名带 `_pct` 后缀 (`d1_pct` …) 把口径钉在字段名上。

上游该报表**没有**「上榜后最大涨幅」「是否涨停」列 (2026-11-20 实测 38 列全表核对),
本源**不臆造**这两个派生字段 (涨停判据按板块/ST 不同, 冒猜会把 10%/20%/5% 混成一档)。

## 诚实失败 (全部抛 `LhbPostmoveFetcherError`, 绝不写 0 / 空列表冒充成功)

1. 接口不可达 / HTTP 错误 / 非 JSON → `reason=transport|structure`;
2. `success=false` → `reason=api_error`(带 code/message; 9201「返回数据为空」在
   **首页**命中即该交易日无数据 → `reason=empty_trading_day`);
3. 交易日 0 行须凭明确的成功零条覆盖元数据判断合法空；无证明为 `empty_trading_day`;
4. 关键字段**(整列)缺失** → `reason=field_missing`(六窗口列与身份列必须存在于每行);
5. 分页不闭合 (页间 `pages`/`count` 漂移、实取行数 != 声明 `count`、越 `_MAX_PAGES`)
   → `reason=coverage`;
6. 整日「已到期窗口全空」→ `reason=postmove_all_null`(上游停止回填的形态, 不接受)。

## 「未到期」与「数据缺失」的区分 (本轮核心语义)

同一天里既有「窗口还没到」的合法空, 也有「窗口早该有值却没有」的真缺测 ——
2026-11-12 实测: `000530` D1/D2/D5 有值、D10/D20/D30 为空(未到期); 同日 `000635`
**D1..D30 全空**而当日其它票 D1/D2/D5 都有值 (= 该票已到期窗口缺失)。
故每行带 `后验窗口状态` (逐窗口三态):

* `value` —— 有值;
* `pending` —— **未到期**(合法空): 第 k 个交易日尚未越过基准日 `as_of`;
* `missing` —— **已到期但上游无值**(真缺测, 不补 0、不伪装未到期)。

判据实现见 :func:`_window_state`: `已到期 ⟺ 上榜日之后第 k 个交易日 < as_of`
(严格小于 —— 到期当日盘后未必已回填, 按`pending` 处理以免误报缺测)。
`as_of` = **采集基准日**(默认取 `day`, 回补时可显式传当日)而不是被回补的历史日: 历史日
回补时窗口早已到期, 用历史日当基准会把「真缺测」误标成「未到期」。

## 落点: 专用表 `lhb_postmove` (不写 documents)

后验窗口随交易日**逐日到期**, 同一 `(上榜日, 代码, 原因)` 行的 `D_N` 会持续从 NULL 变成
实值 ⇒ 必须 UPSERT 刷新。`documents` 是 `INSERT OR IGNORE` (`store.insert_document`),
首写即冻结, 承载不了「逐日到期」的字段(会产生「上榜日写入、后验列永远 NULL」的静默缺陷)。
故按 `lhb_seats` 的既有先例落**专用表** `lhb_postmove` (PK = `biz_date, code, reason,
trade_id`), 由 `store.upsert_lhb_postmove` / `store.lhb_postmove_rows` 读写。
本源因此**不进 documents 事件/池管线**(`run_batch._DATA_PLANE_SOURCES` 数据面档)。

## 与既有 lhb 源的分工 (唯一权威登记点 = sources_catalog 两源 note)

| 链路 | 取什么 | 权威 |
| :-- | :-- | :-- |
| `lhb` (`fetch_zt_lhb`) | **当日**榜单: 上榜原因/净买额/机构买卖/营业部席位 | 当日榜单字段以它为准 |
| `lhb_postmove` (本模块) | **上榜后** D1..D30 后验涨跌幅 | 后验字段以它为准 |

关联键 = `(biz_date, code)`; 同日同码可有多条上榜原因(实测 2026-11-20: 73 行 / 11 只
同码多榜), 关联时须按需聚合。
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import logging
import math
import time
from collections.abc import Callable
from typing import Any

from my_trader_pkg.common.retry import RetryPolicy
from my_trader_pkg.common.tz_utils import cn_trading_day, now_cn

logger = logging.getLogger("intel.fetchers_lhb_postmove")

#: 东财数据中心(web 主机)统一取数入口
_API_URL = "https://datacenter-web.eastmoney.com/api/data/v1/get"
#: 报表名 (docs/generated/em_datacenter_catalog_20261120.json 实测登记)
REPORT_NAME = "RPT_DAILYBILLBOARD_DETAILSNEW"
#: 单页上限 (服务端硬上限 500, 实测 1000/5000 均按 500 截断)
_PAGE_SIZE = 500
#: 分页安全阀(非业务截断点): 单日龙虎榜实测 58~90 行 ⇒ 1 页; 60 页 = 30000 行
_MAX_PAGES = 60
#: 排序键: 必须带次序打破列, 只按 TRADE_DATE 时服务端分页不稳定 (fetchers_c4 同族教训)
_SORT_COLUMNS = "TRADE_DATE,SECURITY_CODE"
_SORT_TYPES = "-1,1"
#: 东财「返回数据为空」业务码 (空窗 / 越过末页均回此码)
_EMPTY_CODE = 9201
#: 后验窗口 (交易日数), 顺序固定为字段顺序
WINDOWS: tuple[int, ...] = (1, 2, 5, 10, 20, 30)
#: 窗口数 → 上游列名 (原值直存, 不改名不换算)
WINDOW_FIELDS: dict[int, str] = {k: f"D{k}_CLOSE_ADJCHRATE" for k in WINDOWS}
#: 逐窗口/整表面板的中文键 (raw extra 用, 与上游列名并存的说明性字段)
WINDOW_STATE_KEY = "后验窗口状态"
#: 单位口径标记: 本源所有涨跌幅字段一律**百分比数值** (10.03 == 10.03%)
UNIT_PERCENT = "percent"
#: 窗口三态
STATE_VALUE = "value"
STATE_PENDING = "pending"
STATE_MISSING = "missing"
#: 当日榜单可取值时点 (盘后回填; 早于此时间当日的后验面板可能尚未发布 ⇒ 当日跳过)
_PUBLISH_READY_TIME = _dt.time(17, 0)
#: 单请求传输层重试 (外层 `source_registry.retry_call` 的 fixed3 仍是权威重试面,
#: 此处只覆盖「一次请求内」的瞬时断连, 不叠加指数放大)
_REQUEST_RETRY = RetryPolicy(max_attempts=2, base_delay=1.0, backoff_factor=2.0, jitter=False)

# ---- 失败原因码 (进异常消息 ⇒ 随失败批次落 source_health.note) ----
FAIL_REASON_TRANSPORT = "transport"
FAIL_REASON_STRUCTURE = "structure"
FAIL_REASON_API_ERROR = "api_error"
FAIL_REASON_EMPTY_DAY = "empty_trading_day"
FAIL_REASON_FIELD_MISSING = "field_missing"
FAIL_REASON_COVERAGE = "coverage"
FAIL_REASON_ALL_NULL = "postmove_all_null"
FAIL_REASON_WINDOW = "window"

#: 单页取数函数签名 (params → 响应体); 单测注入用, 生产走 requests.Session
Transport = Callable[[dict[str, Any]], Any]


class LhbPostmoveFetcherError(RuntimeError):
    """龙虎榜后验涨幅源不可用 / 数据不可信 (调用侧记 ok=0, 水位不推进).

    `reason` 是**可执行的失败原因码** (受控常量见模块顶部 `FAIL_REASON_*`),
    随异常消息落 `source_health.note` (note 契约: 真值 ⟺ 失败), 下游可直筛。
    """

    def __init__(self, message: str, *, reason: str) -> None:
        super().__init__(f"{message} (reason={reason})")
        self.reason = reason


class _TransportError(RuntimeError):
    """单次请求的传输层失败 (可重试; 不外泄)."""


def _today(day: _dt.date | None) -> _dt.date:
    """业务日缺省回落中国交易日 (batch 恒传 day; 直调探针/回补未传才走这里)."""
    return day if day is not None else cn_trading_day()


def _default_transport(params: dict[str, Any]) -> Any:
    """真实取数: `requests.Session` 直连 (禁用 httpx —— 本机 NO_PROXY 含 [::1],
    httpx 0.28.1 会抛 InvalidURL); 传输/HTTP 失败 → :class:`_TransportError`."""
    import requests

    with requests.Session() as sess:
        # 本机代理环境变量会把东财直连带偏 (与 fetchers_phase2 腾讯行情同口径)
        sess.trust_env = False
        try:
            resp = sess.get(
                _API_URL,
                params=params,
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=20,
            )
            # 4xx/5xx 的响应体同样可解析 (无 success 字段), 不判状态码会被当"无数据"
            resp.raise_for_status()
        except Exception as e:  # requests.RequestException 及 urllib3 族
            raise _TransportError(f"{type(e).__name__}: {e}") from e
    try:
        return resp.json()
    except ValueError as e:
        raise LhbPostmoveFetcherError(
            f"{REPORT_NAME} 响应非 JSON: {e}", reason=FAIL_REASON_STRUCTURE
        ) from e


def _request(transport: Transport, params: dict[str, Any], *, trade_date: str, page: int) -> Any:
    """单页请求 (传输层瞬时失败按 `_REQUEST_RETRY` 重试, 用尽即抛)."""
    last: Exception | None = None
    for attempt in range(1, _REQUEST_RETRY.max_attempts + 1):
        try:
            return transport(params)
        except _TransportError as e:
            last = e
            if attempt >= _REQUEST_RETRY.max_attempts:
                break
            logger.warning("龙虎榜后验 %s 第%d页传输失败, 重试: %s", trade_date, page, str(e)[:120])
            time.sleep(_REQUEST_RETRY.delay_for_attempt(attempt))
        except LhbPostmoveFetcherError:
            raise
        except Exception as e:  # 注入的 transport 抛非受控异常: 按传输失败处理
            last = e
            if attempt >= _REQUEST_RETRY.max_attempts:
                break
            time.sleep(_REQUEST_RETRY.delay_for_attempt(attempt))
    raise LhbPostmoveFetcherError(
        f"{REPORT_NAME} {trade_date} 第{page}页取数失败: {type(last).__name__}: {last}",
        reason=FAIL_REASON_TRANSPORT,
    )


def _page_params(trade_date: _dt.date, page: int) -> dict[str, Any]:
    return {
        "reportName": REPORT_NAME,
        "columns": "ALL",
        "source": "WEB",
        "client": "WEB",
        "pageNumber": page,
        "pageSize": _PAGE_SIZE,
        "sortColumns": _SORT_COLUMNS,
        "sortTypes": _SORT_TYPES,
        "filter": f"(TRADE_DATE='{trade_date.isoformat()}')",
    }


class _EmptyPage(RuntimeError):
    """datacenter 明确回执「返回数据为空」(该交易日无榜单 / 越过末页)."""


class LhbPostmoveRows(list[dict[str, Any]]):
    """兼容历史行列表的返回合同，并携带明确可证的零事件日。"""

    def __init__(self) -> None:
        super().__init__()
        self.empty_coverage: dict[_dt.date, str] = {}


def _page_facts(
    payload: Any, *, trade_date: str, page: int
) -> tuple[list[dict[str, Any]], int | None, int | None]:
    """单页响应体 → (行, 声明总页数, 声明总条数); 不得把「结构异常」压成「无数据」."""
    if not isinstance(payload, dict):
        raise LhbPostmoveFetcherError(
            f"{REPORT_NAME} {trade_date} 第{page}页响应不是对象: {type(payload).__name__}",
            reason=FAIL_REASON_STRUCTURE,
        )
    if not payload.get("success"):
        code = payload.get("code")
        message = str(payload.get("message") or "")
        if code == _EMPTY_CODE:
            raise _EmptyPage(f"{trade_date} 第{page}页返回数据为空")
        raise LhbPostmoveFetcherError(
            f"{REPORT_NAME} {trade_date} 第{page}页业务失败: code={code!r} message={message[:80]!r}",
            reason=FAIL_REASON_API_ERROR,
        )
    result = payload.get("result")
    if not isinstance(result, dict):
        raise LhbPostmoveFetcherError(
            f"{REPORT_NAME} {trade_date} 第{page}页 result 结构异常: {type(result).__name__}",
            reason=FAIL_REASON_STRUCTURE,
        )
    raw_rows = result.get("data")
    if raw_rows is None:
        raw_rows = []
    if not isinstance(raw_rows, list):
        raise LhbPostmoveFetcherError(
            f"{REPORT_NAME} {trade_date} 第{page}页 data 结构异常: {type(raw_rows).__name__}",
            reason=FAIL_REASON_STRUCTURE,
        )
    rows = [r for r in raw_rows if isinstance(r, dict)]
    if len(rows) != len(raw_rows):
        raise LhbPostmoveFetcherError(
            f"{REPORT_NAME} {trade_date} 第{page}页含 {len(raw_rows) - len(rows)} 条非对象行",
            reason=FAIL_REASON_STRUCTURE,
        )
    return rows, _page_int(result.get("pages")), _page_int(result.get("count"))


def _page_int(value: Any) -> int | None:
    """响应元数据 → 非负整数; 缺失/非数/负数 → None (不得回落成 0 当证据)."""
    if isinstance(value, bool):
        return None
    if isinstance(value, float):
        return int(value) if value.is_integer() and value >= 0 else None
    if isinstance(value, int):
        return value if value >= 0 else None
    text = str(value).strip()
    # 非纯数字 (含 "-1"/"3.0"/"None"/空串) ⇒ 元数据缺失, 不回落成 0 当证据
    return int(text) if text.isdigit() else None


def _day_payload_rows(
    transport: Transport, trade_date: _dt.date, *, as_of: _dt.date
) -> list[dict[str, Any]]:
    """单交易日取全，零条须有明确的覆盖元数据。"""
    stamp = trade_date.isoformat()
    rows: list[dict[str, Any]] = []
    # total_pages 由首页 pages 元数据赋值 (首页必校验, 故初值 0 只是类型占位, 不会参与判定)
    total_pages = 0
    expected_count: int | None = None
    page = 1
    while True:
        try:
            payload = _request(
                transport, _page_params(trade_date, page), trade_date=stamp, page=page
            )
            page_rows, pages, count = _page_facts(payload, trade_date=stamp, page=page)
        except _EmptyPage as e:
            if page == 1:
                raise LhbPostmoveFetcherError(
                    f"{REPORT_NAME} {stamp} 该交易日 0 行 (as_of={as_of.isoformat()}): {e}",
                    reason=FAIL_REASON_EMPTY_DAY,
                ) from e
            # 声明还有页却回「空」⇒ 覆盖不完整(不是合法空窗)
            raise LhbPostmoveFetcherError(
                f"{REPORT_NAME} {stamp} 第{page}页提前返回空 (声明 {total_pages} 页)",
                reason=FAIL_REASON_COVERAGE,
            ) from e
        if page == 1:
            if (
                payload.get("success") is True
                and pages in (0, 1)
                and count == 0
                and payload["result"].get("data") == []
            ):
                return []
            if pages is None:
                raise LhbPostmoveFetcherError(
                    f"{REPORT_NAME} {stamp} 首页缺 pages 元数据, 覆盖不可证",
                    reason=FAIL_REASON_COVERAGE,
                )
            total_pages, expected_count = pages, count
        elif (pages, count) != (total_pages, expected_count):
            raise LhbPostmoveFetcherError(
                f"{REPORT_NAME} {stamp} 页间元数据漂移: 第{page}页 "
                f"pages={pages!r} count={count!r} 与首页 "
                f"pages={total_pages!r} count={expected_count!r} 不一致",
                reason=FAIL_REASON_COVERAGE,
            )
        rows.extend(page_rows)
        if page >= total_pages:
            break
        page += 1
        if page > _MAX_PAGES:
            raise LhbPostmoveFetcherError(
                f"{REPORT_NAME} {stamp} 分页超过安全阀 {_MAX_PAGES} 页仍未读完, 拒绝截断",
                reason=FAIL_REASON_COVERAGE,
            )
    if expected_count is not None and len(rows) != expected_count:
        raise LhbPostmoveFetcherError(
            f"{REPORT_NAME} {stamp} 实取 {len(rows)} 行 != 声明 count={expected_count}",
            reason=FAIL_REASON_COVERAGE,
        )
    if not rows:
        raise LhbPostmoveFetcherError(
            f"{REPORT_NAME} {stamp} 该交易日 0 行 (as_of={as_of.isoformat()})",
            reason=FAIL_REASON_EMPTY_DAY,
        )
    return rows


def _pct(value: Any, *, field: str, trade_date: str, code: str) -> float | None:
    """涨跌幅单元格 → 百分比数值 (原值直存); None 合法(窗口状态另行判定).

    非数/NaN/Inf **抛错**而不是落 None —— 「类型坏了」与「窗口未到期」是两件事,
    把坏值当缺失会让上游字段变更静默通过。
    """
    if value is None:
        return None
    if isinstance(value, bool):
        raise LhbPostmoveFetcherError(
            f"{REPORT_NAME} {trade_date} {code} {field} 为布尔值 {value!r}",
            reason=FAIL_REASON_STRUCTURE,
        )
    try:
        out = float(value)
    except (TypeError, ValueError) as e:
        raise LhbPostmoveFetcherError(
            f"{REPORT_NAME} {trade_date} {code} {field} 非数值: {value!r}",
            reason=FAIL_REASON_STRUCTURE,
        ) from e
    if not math.isfinite(out):
        raise LhbPostmoveFetcherError(
            f"{REPORT_NAME} {trade_date} {code} {field} 非有限值: {value!r}",
            reason=FAIL_REASON_STRUCTURE,
        )
    return out


def _text(value: Any) -> str:
    """单元格 → 去空白文本 (None → 空串, 不做 None 兜底成 "None")."""
    return "" if value is None else str(value).strip()


def _require_key(row: dict[str, Any], key: str, *, trade_date: str) -> Any:
    """关键列必须**存在于响应行**(值可为 null) —— 整列缺失 = 上游报表结构变了."""
    if key not in row:
        raise LhbPostmoveFetcherError(
            f"{REPORT_NAME} {trade_date} 行缺关键列 {key!r} (上游报表结构变更)",
            reason=FAIL_REASON_FIELD_MISSING,
        )
    return row[key]


def _window_state(
    *, listing_day: _dt.date, window: int, value: float | None, as_of: _dt.date
) -> str:
    """单窗口三态: 有值 / 未到期(合法空) / 已到期缺失(真缺测).

    判据: 第 `window` 个交易日 < `as_of` 才算「已到期」(严格小于 —— 到期当日盘后
    未必已回填, 按未到期处理, 宁少判缺测不误报)。未到期的短路判据先走自然日:
    `上榜日 + window 自然日 > as_of` ⇒ 第 window 个交易日必然更晚 ⇒ 未到期
    (省掉远期日历查询, 也避开日历越界)。
    """
    from my_trader_pkg.market.trading_session import add_trading_days

    if value is not None:
        return STATE_VALUE
    if listing_day + _dt.timedelta(days=window) > as_of:
        return STATE_PENDING
    maturity = add_trading_days(listing_day, window)
    return STATE_PENDING if maturity >= as_of else STATE_MISSING


def _parse_row(row: dict[str, Any], *, listing_day: _dt.date, as_of: _dt.date) -> dict[str, Any]:
    """上游行 → raw dict (document 形态信封 + 面板字段收进 extra)."""
    stamp = listing_day.isoformat()
    code = _text(_require_key(row, "SECURITY_CODE", trade_date=stamp))
    if not code:
        raise LhbPostmoveFetcherError(
            f"{REPORT_NAME} {stamp} 行缺代码", reason=FAIL_REASON_FIELD_MISSING
        )
    trade_day_raw = _text(_require_key(row, "TRADE_DATE", trade_date=stamp))
    if trade_day_raw[:10] != stamp:
        raise LhbPostmoveFetcherError(
            f"{REPORT_NAME} 请求 {stamp} 却返回 {trade_day_raw[:10]!r} 的行 (上游跨日盖章, 拒收)",
            reason=FAIL_REASON_STRUCTURE,
        )
    # 行标识的拒收由表写方统一计数，避免一行坏值吞掉整日有效同行。
    trade_id = row.get("TRADE_ID")
    reason = _text(_require_key(row, "EXPLANATION", trade_date=stamp))
    name = _text(row.get("SECURITY_NAME_ABBR"))
    windows: dict[str, float | None] = {}
    states: dict[str, str] = {}
    for k in WINDOWS:
        field = WINDOW_FIELDS[k]
        value = _pct(
            _require_key(row, field, trade_date=stamp), field=field, trade_date=stamp, code=code
        )
        windows[field] = value
        states[f"D{k}"] = _window_state(listing_day=listing_day, window=k, value=value, as_of=as_of)
    change_rate = _pct(row.get("CHANGE_RATE"), field="CHANGE_RATE", trade_date=stamp, code=code)
    close_price = _pct(row.get("CLOSE_PRICE"), field="CLOSE_PRICE", trade_date=stamp, code=code)
    digest = hashlib.sha256(f"{reason}|{trade_id}".encode()).hexdigest()[:8]
    pending = [k for k, v in states.items() if v == STATE_PENDING]
    missing = [k for k, v in states.items() if v == STATE_MISSING]
    extra: dict[str, Any] = {
        "doc_type": "lhb_postmove",
        "上榜原因": reason,
        "名称": name,
        "行ID": trade_id,
        # 原值直存, 单位 = 百分比数值 (见模块 docstring 的单位表)
        "上榜日涨跌幅": change_rate,
        "收盘价": close_price,
        WINDOW_STATE_KEY: states,
        "未到期窗口": pending,
        "缺失窗口": missing,
    }
    extra.update(windows)
    shown = " ".join(
        f"D{k}={'—' if windows[WINDOW_FIELDS[k]] is None else f'{windows[WINDOW_FIELDS[k]]:+.2f}%'}"
        for k in WINDOWS
    )
    return {
        "url": f"lhb-postmove://{code}/{stamp}/{digest}",
        "title": f"龙虎榜后验: {name} {reason}"[:80],
        "content": f"上榜日 {stamp} 后验涨跌幅(百分比): {shown}"[:600],
        "publish_date": stamp,
        "symbols": [code],
        "author": "龙虎榜后验",
        "doc_type": "lhb_postmove",
        "extra": extra,
    }


def summarize_postmove_rows(rows: list[dict[str, Any]]) -> dict[str, int]:
    """行集 → 逐态计数收据 (value/pending/missing 窗口数 + 行数), 供日志与测试断言."""
    receipt = {"rows": len(rows), STATE_VALUE: 0, STATE_PENDING: 0, STATE_MISSING: 0}
    for raw in rows:
        states = (raw.get("extra") or {}).get(WINDOW_STATE_KEY) or {}
        for state in states.values():
            if state in receipt:
                receipt[state] += 1
    return receipt


def _guard_day(rows: list[dict[str, Any]], *, trade_date: str) -> None:
    """整日守卫: 有已到期窗口却**一个值都没有** ⇒ 上游停止回填, 判失败.

    合法空窗(全部 pending, 如当日上榜)不算失败 —— 两者靠逐窗口状态区分。
    """
    receipt = summarize_postmove_rows(rows)
    matured = receipt[STATE_VALUE] + receipt[STATE_MISSING]
    if matured and not receipt[STATE_VALUE]:
        raise LhbPostmoveFetcherError(
            f"{REPORT_NAME} {trade_date} 已到期后验窗口 {matured} 个全部为空 "
            "(上游未回填, 不接受 0/空冒充成功)",
            reason=FAIL_REASON_ALL_NULL,
        )
    if receipt[STATE_MISSING]:
        logger.warning(
            "龙虎榜后验 %s: %d 个已到期窗口上游无值 (占比 %.1f%%), 已标 missing 不补 0",
            trade_date,
            receipt[STATE_MISSING],
            100.0 * receipt[STATE_MISSING] / max(matured, 1),
        )


def ready_to_collect(day: _dt.date, *, as_of: _dt.date) -> bool:
    """该交易日的后验面板是否已可取.

    历史日已定稿; 基准日当日须过 `_PUBLISH_READY_TIME`(盘后回填时点) —— 早于该时点
    调用时当日榜单可能尚未发布, 跳过当日而不是把「还没发」记成失败(与 `fetch_zt_lhb`
    的 15:00 闸同族)。
    """
    if day < as_of:
        return True
    if day > as_of:
        return False
    return now_cn().time() >= _PUBLISH_READY_TIME


def fetch_lhb_postmove(
    since: _dt.date,
    *,
    day: _dt.date | None = None,
    as_of: _dt.date | None = None,
    transport: Transport | None = None,
) -> LhbPostmoveRows:
    """龙虎榜后验涨幅面板 (按交易日区间) → 每 (交易日, 代码, 上榜原因) 一条 raw.

    `since`..`day` 逐**交易日**取数(`day` 缺省 = `as_of` = 中国交易日); 非交易日
    与「基准日当日未到可取时点」的日子**跳过**(info 日志, 不算失败), 其余每个交易日
    必须取到分页闭合的一整日，或收到明确的零条覆盖证明。
    `as_of` 是**采集基准日**(判窗口到期用), 回补历史时应显式传当日。
    """
    as_of_day = as_of or day or _today(day)
    end = day or as_of_day
    if since > end:
        raise LhbPostmoveFetcherError(
            f"后验涨幅取数窗口倒挂: since={since} 晚于 day={end}", reason=FAIL_REASON_WINDOW
        )
    transport = transport or _default_transport
    from my_trader_pkg.market.trading_session import is_trading_day

    out = LhbPostmoveRows()
    skipped: list[str] = []
    d = since
    while d <= end:
        if not is_trading_day(_dt.datetime.combine(d, _dt.time(12, 0))):
            d += _dt.timedelta(days=1)
            continue
        if not ready_to_collect(d, as_of=as_of_day):
            skipped.append(d.isoformat())
            d += _dt.timedelta(days=1)
            continue
        raw_rows = _day_payload_rows(transport, d, as_of=as_of_day)
        if not raw_rows:
            out.empty_coverage[d] = "upstream_complete_zero_count"
        parsed = [_parse_row(row, listing_day=d, as_of=as_of_day) for row in raw_rows]
        _guard_day(parsed, trade_date=d.isoformat())
        receipt = summarize_postmove_rows(parsed)
        logger.info(
            "龙虎榜后验 %s: %d 行 (有值 %d / 未到期 %d / 缺失 %d)",
            d,
            receipt["rows"],
            receipt[STATE_VALUE],
            receipt[STATE_PENDING],
            receipt[STATE_MISSING],
        )
        out.extend(parsed)
        d += _dt.timedelta(days=1)
    if skipped:
        logger.info("龙虎榜后验跳过未到可取时点的交易日: %s", ", ".join(skipped))
    return out


def to_panel_rows(raws: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """raw 行集 → `lhb_postmove` 表的扁平面板行 (落库合同, 唯一构造点).

    涨跌幅列名带 `_pct` 后缀把「百分比数值」钉在字段名上; 值原样搬运不换算。
    """
    out: list[dict[str, Any]] = []
    for raw in raws:
        extra = raw.get("extra") or {}
        symbols = raw.get("symbols") or []
        out.append(
            {
                "biz_date": str(raw.get("publish_date") or ""),
                "code": str(symbols[0]) if symbols else "",
                "name": str(extra.get("名称") or ""),
                "reason": str(extra.get("上榜原因") or ""),
                "trade_id": extra.get("行ID"),
                "change_rate_pct": extra.get("上榜日涨跌幅"),
                "close_price": extra.get("收盘价"),
                "d1_pct": extra.get(WINDOW_FIELDS[1]),
                "d2_pct": extra.get(WINDOW_FIELDS[2]),
                "d5_pct": extra.get(WINDOW_FIELDS[5]),
                "d10_pct": extra.get(WINDOW_FIELDS[10]),
                "d20_pct": extra.get(WINDOW_FIELDS[20]),
                "d30_pct": extra.get(WINDOW_FIELDS[30]),
                "window_state": extra.get(WINDOW_STATE_KEY) or {},
            }
        )
    return out


__all__ = [
    "FAIL_REASON_ALL_NULL",
    "FAIL_REASON_API_ERROR",
    "FAIL_REASON_COVERAGE",
    "FAIL_REASON_EMPTY_DAY",
    "FAIL_REASON_FIELD_MISSING",
    "FAIL_REASON_STRUCTURE",
    "FAIL_REASON_TRANSPORT",
    "FAIL_REASON_WINDOW",
    "LhbPostmoveFetcherError",
    "REPORT_NAME",
    "STATE_MISSING",
    "STATE_PENDING",
    "STATE_VALUE",
    "UNIT_PERCENT",
    "WINDOWS",
    "WINDOW_FIELDS",
    "WINDOW_STATE_KEY",
    "fetch_lhb_postmove",
    "summarize_postmove_rows",
    "to_panel_rows",
]
