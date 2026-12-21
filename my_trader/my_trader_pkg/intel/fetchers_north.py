"""R5-14 (2026-09-20): 北向资金公开维度 fetcher（沪深港通）.

裁决背景：北向个股持股自 2024-08 信披改革起永久不可得（`intel/config.py:213`
已注明），但交易所仍每日公布**公开维度**：① 北向成交总额（沪/深通道）；
② 十大成交活跃股名单及成交总额。本 fetcher 补这两个维度
（summary 走 akshare；top10 走东财数据中心直连），为市宽/环境判定补一个资金面输入。

2026-11-20 用户裁决（两个口径变更；证据与字段对拍见 PR 正文、口径契约见
`docs/信息采集建设方案_SPEC_20260825.md` §8.5）：

* `north_summary` —— akshare 1.18.64 的 `stock_hsgt_fund_flow_summary_em`
  真实输出（东财 `RPT_MUTUAL_QUOTA` 配额表）**没有**「成交金额/成交总额」列，
  故放宽口径：**优先**成交金额/成交总额，**缺失时**接受「净买额」族列；两条
  路径都把金额统一折算到**元**，并在 raw 行与 `source_health.caliber` 双面落
  `caliber` 标记（`turnover` / `net_buy_amount`），下游据此区分口径。
  **不再**用「资金净流入/当日资金余额」顶替（语义不同：额度口径 ≠ 买卖净额）。
  同时只取**北向**行（`资金方向` 为「南向」的港股通行一律剔除）——南向金额
  与北向不同源不同量纲，混入即为用南向冒充北向。
* `north_top10` —— **2026-11-20 复活（口径改为成交金额）**：akshare 1.18.64
  确实没有 `stock_hsgt_top10_em`（PR #10977 据此判 blocked_on_upstream），但
  **东方财富数据中心 `RPT_MUTUAL_TOP10DEAL` 仍在每日公布**北向十大成交活跃股：
  每交易日 40 行 = 4 类 × 10 只（`MUTUAL_TYPE`：001=沪股通、003=深股通，
  002/004=港股通即南向；本源取 001/003 共 20 行）。故本源改为**直连东财
  数据中心接口**，按**成交金额**口径（`DEAL_AMT`，元）落 raw，并显式标注
  `NET_BUY_AMT` **上游不披露**（2024-08-19 起停披，上游恒为 null）。
  绝不用通道聚合资金流或十大**股东**榜单冒充个股成交榜单，也绝不给
  `net_buy_amt` 填 0。

风格对齐 `fetchers_c5.fetch_margin_detail`：逐交易日窗口回补、失败显式抛错
（由批次统一记失败并保留水位）、raw dict 落库。summary 走 akshare（接口名 hasattr
探测）；top10 走东财数据中心 HTTP（传输层有限重试，业务失败不重试）。


例外（口径违约不降级）：两条金额路径都不可用时整源不可用，抛 `NorthFetcherError`
（调用侧记 ok=0、水位不推进），不交出部分成功行。合法零金额照常保留；唯一例外是
**净买额口径全零**——2024-08-19 起北向日终净买卖停止披露、上游以 0 占位，实测
2026-11-20 东财三列金额（成交净买额/资金净流入/当日资金余额）北向行恒为 0.0
而南向行有真实值 ⇒ 该列对北向无信息量，判失败而非静默落 0（禁「假数据凑绿」）。
该失败带**可执行原因码** `upstream_net_buy_discontinued` + `since=2024-08-19`
（`FAIL_REASON_NET_BUY_DISCONTINUED` / `NET_BUY_DISCONTINUED_SINCE`），会随
`NorthFetcherError` 落进 `source_health.note`（note 只在失败时为真，本场景正是
失败侧）。**恢复条件** = 上游恢复披露 或 换到有真实成交类金额的源；届时本 fetcher 的
净买额路径可直接启用（caliber 留痕已在位）。

`north_top10` 的诚实失败不变量（2026-11-20 复活，判据独立于 summary）：
接口不可达（传输层 3 次指数退避后仍失败）/ `success=false` / 当日 0 行 /
当日行数 ≠ 20（沪 10 + 深 10，名次须为 1..10 且无跳号重号）/ 必需字段失效 /
全零金额 —— 一律抛 `NorthFetcherError` 并带 `reason=` 原因码，**绝不返回空列表
冒充成功**。部分市场（例如只有沪市 10 行）按**整日失败**处理，不落 partial 行：
半日截面会以「完整交易日」语义进水位与回补窗口。窗口内任一交易日失败即整窗失败，
已取到的行不交出（调用侧记 ok=0、水位不推进）。
"""

from __future__ import annotations

import datetime as _dt
import logging
import time as _time
from typing import Any

from my_trader_pkg.common.retry import RetryPolicy
from my_trader_pkg.intel.ths_fetch import _parse_cell

logger = logging.getLogger(__name__)

# ---- north_summary 金额口径契约 (2026-11-20 用户裁决) ----
# 落 `caliber` 的两值受控枚举 (下游据此区分口径, 值域不得随意扩张):
CALIBER_TURNOVER = "turnover"  # 成交金额/成交总额 (真实成交口径)
CALIBER_NET_BUY = "net_buy_amount"  # 净买额族 —— 上游缺成交列时的降级口径
#: 成交口径列名优先级（akshare 各版本/东财报表间的别名）
TURNOVER_COLUMNS: tuple[str, ...] = ("成交金额", "成交总额")
#: 净买额族列名优先级。**不接受**「资金净流入/当日资金余额」（额度口径, 非买卖净额）
NET_BUY_COLUMNS: tuple[str, ...] = ("成交净买额", "净买额", "净买入额")
#: 净买额 → 元 的折算系数。依据: akshare `stock_hsgt_em.py:88` 对原始
#: `netBuyAmt`(元) 做了 `/10000` ⇒ 暴露给调用方的值单位是**万元**。
NET_BUY_UNIT_TO_YUAN = 10_000.0
#: **可执行的失败原因码**（2026-11-20 主控裁决）: 北向净买额自 2024-08-19 起停止披露,
#: 上游配额表以 0 占位。该码写进 `NorthFetcherError` 消息 ⇒ 失败批次记入
#: `source_health.note`（note 只在失败时为真, 本场景正是失败侧), 下游可直筛。
FAIL_REASON_NET_BUY_DISCONTINUED = "upstream_net_buy_discontinued"
#: 停止披露生效日（上交所上证发〔2024〕106 号, 深交所同步）
NET_BUY_DISCONTINUED_SINCE = "2024-08-19"

# ---- north_top10 口径契约 (2026-11-20 复活; 东财数据中心 RPT_MUTUAL_TOP10DEAL) ----
#: 东财数据中心通用查询端点（公开、免 key；与 akshare 的 stock_hsgt_top10_em 无关）
EM_DATACENTER_URL = "https://datacenter-web.eastmoney.com/api/data/v1/get"
#: 报表名：沪深港通十大成交活跃股（盘后更新，每交易日 4 类 × 10 只）
NORTH_TOP10_REPORT_NAME = "RPT_MUTUAL_TOP10DEAL"
#: 单页请求行数（服务端按 MUTUAL_TYPE 过滤后恒 20 行；留余量并支持分页兜底）
NORTH_TOP10_PAGE_SIZE = 50
#: 单日最多翻页数（正常 pages=1；防上游返回异常 pages 值打死循环）
NORTH_TOP10_MAX_PAGES = 5
#: 单请求超时（秒）
NORTH_TOP10_HTTP_TIMEOUT = 15.0
#: 传输层有限重试（3 次, 指数退避）：只重试网络/HTTP 状态/JSON 解码失败;
#: 业务失败（success=false / 0 行 / 行数不足 / 字段失效）**不重试** —— 重试不会变好。
#: 退避曲线复用 common.retry.RetryPolicy（唯权威, 与 common/retry 同源）。
#: 源级 retry 保持 none: 源级重试会重抓整窗（多日）, 与本层单请求重试叠加成 9 倍放大。
NORTH_TOP10_RETRY = RetryPolicy(
    max_attempts=3, base_delay=1.0, backoff_factor=2.0, max_delay=4.0, jitter=False
)
#: 传输层最大尝试次数（含首次）—— 与重试策略同源, 供消息/测试引用
NORTH_TOP10_RETRIES = NORTH_TOP10_RETRY.max_attempts
#: 单日**完整**行数 = 沪 10 + 深 10（不满足即整日失败，见 fetch_north_top10）
NORTH_TOP10_EXPECTED_ROWS = 20
#: 单市场名次数量（1..10，不允许跳号/重号）
NORTH_TOP10_RANKS_PER_MARKET = 10
#: MUTUAL_TYPE → 通道名：001=沪股通、003=深股通（北向）；002/004=港股通（南向，剔除）
NORTH_TOP10_MUTUAL_TYPES: dict[str, str] = {"001": "沪股通", "003": "深股通"}

#: 北向 NET_BUY_AMT 上游恒为 null（2024-08-19 起日终净买卖停披）⇒ 落**原因**而非 0
NET_BUY_UNAVAILABLE_REASON = "upstream_net_buy_discontinued since=2024-08-19"
#: 北向 BUY_AMT / SELL_AMT 同为 null（上游只披露成交金额 DEAL_AMT）
BUY_SELL_UNAVAILABLE_REASON = "upstream_buy_sell_amount_not_disclosed"
#: 失败原因码（进 NorthFetcherError 消息 → source_health.note，下游可 SQL 直筛）
FAIL_REASON_TOP10_TRANSPORT = "em_top10_transport_failed"
FAIL_REASON_TOP10_SUCCESS_FALSE = "em_top10_success_false"
FAIL_REASON_TOP10_ZERO_ROWS = "em_top10_zero_rows"
FAIL_REASON_TOP10_PARTIAL = "em_top10_incomplete_market"
FAIL_REASON_TOP10_INVALID_ROW = "em_top10_invalid_row"
FAIL_REASON_TOP10_PAGE_OVERFLOW = "em_top10_page_overflow"
FAIL_REASON_TOP10_BAD_WINDOW = "em_top10_invalid_window"


class NorthFetcherError(RuntimeError):
    """北向接口不可用或窗口内部分日期失败。

    `run_batch._run_phase2_sources` 会把异常转成 source_health `ok=0`，
    并禁止推进该源水位；若在窗口中途失败，已经取得的部分行也不会被当作
    完整成功批次消费。
    """


def _today(day: _dt.date | None) -> _dt.date:
    return day if day is not None else _dt.datetime.now(tz=_dt.UTC).date()


def _pick_amount_column(columns: Any) -> tuple[str, str, float] | None:
    """按优先级选金额列 → (列名, caliber, 折算到元的系数); 都缺返回 None.

    量纲统一到**元**：成交口径上游原值即元（系数 1.0）；净买额族上游是万元
    （见 `NET_BUY_UNIT_TO_YUAN` 的证据注释），必须 ×1e4 才能与成交口径同量纲。
    """
    for name in TURNOVER_COLUMNS:
        if name in columns:
            return name, CALIBER_TURNOVER, 1.0
    for name in NET_BUY_COLUMNS:
        if name in columns:
            return name, CALIBER_NET_BUY, NET_BUY_UNIT_TO_YUAN
    return None


def _is_southbound(row: Any) -> bool:
    """`资金方向` 标注「南向」的行 = 港股通成交, 必须排除（不得冒充北向）."""
    return "南向" in str(row.get("资金方向", "") or "")


def _channel_of(row: Any) -> str:
    """行 → 通道名.

    优先 `板块`（真实输出即为「沪股通/深股通/港股通(沪)…」）；`通道` 为历史别名；
    最后回落 `资金方向`（旧契约里该列直接放通道名，仅兼容历史桩数据）。
    """
    for key in ("板块", "通道", "资金方向"):
        value = row.get(key)
        if value is None:
            continue
        text = str(value).strip()
        if text:
            return text
    return "北向"


def _net_buy_has_information(df: Any, column: str) -> bool:
    """净买额列对**北向**行是否还有信息量（存在任一非零值）.

    2024-08-19 起北向日终净买卖停止披露，东财配额表以 0 占位（2026-11-20 实测：
    北向两通道三列金额全 0.0、南向行有真实值）⇒ 全零的净买额列不能当数据用。
    """
    for _, row in df.iterrows():
        if _is_southbound(row):
            continue
        value = _parse_cell(row.get(column), percent_ok=False)
        if value is not None and value != 0.0:
            return True
    return False


def fetch_north_daily_summary(
    since: _dt.date, *, day: _dt.date | None = None
) -> list[dict[str, Any]]:
    """北向成交总额（沪/深通道，日度）→ 每 (通道, 日) 一条 raw.

    akshare 接口 `stock_hsgt_fund_flow_summary_em`（沪深港通资金流 summary）；
    接口缺失/调用失败显式失败（窗口回看 + 幂等 doc_id 自补）。

    口径（2026-11-20 用户裁决，详见模块 docstring 与 SPEC §8.5）：
    ① 金额列优先「成交金额/成交总额」(`caliber=turnover`)；缺失时接受
    「成交净买额/净买额」(`caliber=net_buy_amount`，万元 → 元)；两者都缺 ⇒
    整源不可用。② 只取北向行，`资金方向` 为「南向」的行剔除。
    ③ 窗口内必需金额全部验证后才返回整份行集，失败不会向批次交出部分成功行。
    """
    import akshare as ak

    from my_trader_pkg.market.trading_session import is_trading_day

    day = _today(day)
    if not hasattr(ak, "stock_hsgt_fund_flow_summary_em"):
        logger.warning("akshare 缺 stock_hsgt_fund_flow_summary_em 接口")
        raise NorthFetcherError("akshare 缺 stock_hsgt_fund_flow_summary_em 接口")
    try:
        df = ak.stock_hsgt_fund_flow_summary_em()
    except Exception as e:
        logger.warning("北向 summary 拉取失败: %s", e)
        raise NorthFetcherError(f"北向 summary 拉取失败: {e}") from e
    if df is None:
        logger.warning("北向 summary 接口返回 None")
        raise NorthFetcherError("北向 summary 接口返回 None")
    picked = _pick_amount_column(df.columns)
    if picked is None:
        # 成交口径与净买额口径**都**缺 ⇒ 该源本日不可用: 不以净流入/资金余额顶替,
        # 也不交出部分成功行 (调用侧 _fetch 记 ok=0, 水位不推进)。
        raise NorthFetcherError(
            "北向 summary 缺成交金额/成交总额/净买额列（净流入与当日资金余额属额度口径, 不可替代）"
        )
    amount_column, caliber, unit_scale = picked
    if df.empty:
        return []
    if caliber == CALIBER_NET_BUY and not _net_buy_has_information(df, amount_column):
        logger.warning("北向 summary %s 列对北向行全零(上游未公布)", amount_column)
        raise NorthFetcherError(
            f"北向 summary {amount_column}列北向行全零 ⇒ 净买额口径不可用, 不以 0 顶替 "
            f"(reason={FAIL_REASON_NET_BUY_DISCONTINUED}, since={NET_BUY_DISCONTINUED_SINCE}; "
            "该日起日终净买入/净卖出停止披露[上证发〔2024〕106 号, 深交所同步], 上游配额表以 0 占位; "
            "证据: docs/research/中线池研究_牛股实证_20260908.md:82, "
            "docs/中线股票池建设方案_SPEC_20260908.md:153)"
        )
    out: list[dict[str, Any]] = []
    d = since
    while d <= day:
        if is_trading_day(_dt.datetime.combine(d, _dt.time(12, 0))):
            day_str = d.isoformat()
            for _, row in df.iterrows():
                if _is_southbound(row):
                    continue
                row_day = str(row.get("日期", row.get("交易日", "")))[:10]
                if row_day != day_str:
                    continue
                amount = _parse_cell(row.get(amount_column), percent_ok=False)
                if amount is None:
                    raise NorthFetcherError(f"北向 summary {day_str} {amount_column}无效")
                out.append(
                    {
                        "日期": day_str,
                        "通道": _channel_of(row),
                        # 统一量纲到元; 净买额可为负 (保留上游符号, 不取绝对值)
                        "成交总额": amount * unit_scale,
                        "caliber": caliber,
                        "source": "north_summary",
                    }
                )
        d += _dt.timedelta(days=1)
    return out


def fetch_north_top10(since: _dt.date, *, day: _dt.date | None = None) -> list[dict[str, Any]]:
    """北向十大成交活跃股（东财数据中心, 成交金额口径, 日度）→ 每 (日, 通道, 名次) 一条 raw.

    **2026-11-20 复活**：不再依赖 akshare 的缺失接口，改为直连东方财富数据中心
    `RPT_MUTUAL_TOP10DEAL`（每交易日 40 行 = 4 类 × 10 只；本源只取北向
    `MUTUAL_TYPE in ('001','003')`，即沪股通 10 + 深股通 10 = 20 行/日）。

    口径（详见模块 docstring 与 SPEC §8.5）：
    ① 金额取 `DEAL_AMT`（北向通道成交金额, 元），**不取** `DEAL_AMOUNT`
    （该股全市场成交额, 量纲/语义不同）；raw 带 `caliber='turnover'`。
    ② 北向 `NET_BUY_AMT` 上游恒为 null（2024-08-19 起停披）⇒ 落 `None` +
    `net_buy_unavailable_reason`，**严禁填 0**；`BUY_AMT`/`SELL_AMT` 同为 null，
    另带 `buy_sell_unavailable_reason`。
    ③ 每个交易日必须是完整截面（20 行 / 两市场各 10 / 名次 1..10 无跳号重号）；
    接口不可达、`success=false`、0 行、行数不足、字段失效、全零金额 ⇒
    `NorthFetcherError`（带 `reason=` 码），绝不返回空列表冒充成功。
    ④ 窗口内任一交易日失败即整窗失败（不交出已取到的部分行）；非交易日不发请求。
    """
    from my_trader_pkg.market.trading_session import is_trading_day

    day = _today(day)
    if since > day:
        raise NorthFetcherError(
            f"北向十大成交股 窗口非法: since={since.isoformat()} > day={day.isoformat()} "
            f"reason={FAIL_REASON_TOP10_BAD_WINDOW}"
        )
    session = _top10_session()
    out: list[dict[str, Any]] = []
    try:
        d = since
        while d <= day:
            if is_trading_day(_dt.datetime.combine(d, _dt.time(12, 0))):
                out.extend(_fetch_top10_day(session, d))
            d += _dt.timedelta(days=1)
    finally:
        session.close()
    out.sort(key=lambda row: (row["trade_date"], row["mutual_type"], row["rank"]))
    return out


def _top10_session() -> Any:
    """新建 HTTP 会话. **不写死代理**: 不覆盖 requests 默认 trust_env, 遵循环境 HTTP(S)_PROXY.

    复用面说明（2026-11-20 实测）: 仓库唯一公共 HTTP helper 是 knowledge 层
    「PoliteHttpClient」（httpx 实现, 供知识层 direct fetcher 用）。本机 NO_PROXY 含
    「[::1]」时 httpx 0.28.1 解析代理表直接抛 InvalidURL: Invalid port ':1]',
    故 intel 层沿用既有 fetchers 的 requests 会话（trust_env 默认 True）; 退避曲线仍复用
    common.retry.RetryPolicy（唯一权威）, 不另立第二套退避实现。
    """
    import requests

    return requests.Session()


def _top10_params(day_str: str, page: int) -> dict[str, Any]:
    """东财数据中心单页查询参数（服务端按日期 + 北向两通道过滤）."""
    return {
        "reportName": NORTH_TOP10_REPORT_NAME,
        "columns": "ALL",
        "pageNumber": page,
        "pageSize": NORTH_TOP10_PAGE_SIZE,
        "sortColumns": "TRADE_DATE,RANK",
        "sortTypes": "-1,1",
        # 服务端过滤: 001=沪股通、003=深股通；002/004（港股通）不取
        "filter": f'(TRADE_DATE=\'{day_str}\')(MUTUAL_TYPE in ("001","003"))',
        "source": "WEB",
        "client": "WEB",
    }


class _Top10Transient(RuntimeError):
    """单请求可重试故障（HTTP 非 200 / 响应非 JSON），不对外暴露."""


def _top10_get_page(session: Any, day_str: str, page: int) -> Any:
    """取单页 JSON；传输层有限重试（NORTH_TOP10_RETRY, 指数退避），业务失败不重试.

    只重试「网络不可达 / HTTP 非 200 / 响应非 JSON」三类瞬时故障；每次失败都落
    warning 日志（留痕），耗尽后抛带 reason 的 NorthFetcherError（不折叠成空数据）。
    """
    import requests

    params = _top10_params(day_str, page)
    attempts = NORTH_TOP10_RETRIES
    last_error = ""
    for attempt in range(1, attempts + 1):
        try:
            response = session.get(
                EM_DATACENTER_URL, params=params, timeout=NORTH_TOP10_HTTP_TIMEOUT
            )
            if int(response.status_code) != 200:
                raise _Top10Transient(f"HTTP {response.status_code}")
            return response.json()
        except (requests.RequestException, _Top10Transient, ValueError) as exc:
            last_error = f"{type(exc).__name__}: {exc}"
            logger.warning(
                "北向十大成交股 %s 第 %d/%d 次请求失败 (page=%d): %s",
                day_str,
                attempt,
                attempts,
                page,
                last_error,
            )
            if attempt < attempts:
                _time.sleep(NORTH_TOP10_RETRY.delay_for_attempt(attempt))
    raise NorthFetcherError(
        f"北向十大成交股 {day_str} 拉取失败: reason={FAIL_REASON_TOP10_TRANSPORT} "
        f"retries={attempts} page={page} last={last_error}"
    )


def _is_no_data(code: Any, message: str) -> bool:
    """`success=false` 是否只是「该日无数据」（东财 9201 / message 含“无数据”）."""
    return str(code) == "9201" or "无数据" in message or "no data" in message.lower()


def _top10_row(raw: Any, day_str: str) -> dict[str, Any]:
    """单行 → raw dict；字段失效抛 `NorthFetcherError`（整日失败，不剔行凑数）."""
    if not isinstance(raw, dict):
        raise NorthFetcherError(
            f"北向十大成交股 {day_str} 行类型异常: {type(raw).__name__} "
            f"reason={FAIL_REASON_TOP10_INVALID_ROW}"
        )
    mutual_type = str(raw.get("MUTUAL_TYPE") or "").strip()
    if mutual_type.isdigit():
        mutual_type = mutual_type.zfill(3)
    market = NORTH_TOP10_MUTUAL_TYPES.get(mutual_type)
    if market is None:
        raise NorthFetcherError(
            f"北向十大成交股 {day_str} 出现非北向行: MUTUAL_TYPE={mutual_type!r} "
            f"reason={FAIL_REASON_TOP10_INVALID_ROW}"
        )
    trade_date = str(raw.get("TRADE_DATE") or "").strip()[:10]
    if trade_date != day_str:
        raise NorthFetcherError(
            f"北向十大成交股 {day_str} 行日期不一致: TRADE_DATE={trade_date!r} "
            f"reason={FAIL_REASON_TOP10_INVALID_ROW}"
        )
    code = str(raw.get("SECURITY_CODE") or "").strip()
    name = str(raw.get("SECURITY_NAME") or "").strip()
    rank = _parse_cell(raw.get("RANK"), percent_ok=False)
    deal_amt = _parse_cell(raw.get("DEAL_AMT"), percent_ok=False)
    if not code or not name:
        raise NorthFetcherError(
            f"北向十大成交股 {day_str} 行缺代码/名称: code={code!r} name={name!r} "
            f"reason={FAIL_REASON_TOP10_INVALID_ROW}"
        )
    if rank is None or deal_amt is None or deal_amt < 0:
        raise NorthFetcherError(
            f"北向十大成交股 {day_str} {code} 金额/名次无效: rank={raw.get('RANK')!r} "
            f"deal_amt={raw.get('DEAL_AMT')!r} reason={FAIL_REASON_TOP10_INVALID_ROW}"
        )
    rank_int = int(rank)
    if rank_int != rank or not 1 <= rank_int <= NORTH_TOP10_RANKS_PER_MARKET:
        raise NorthFetcherError(
            f"北向十大成交股 {day_str} {code} 名次越界: RANK={raw.get('RANK')!r} "
            f"reason={FAIL_REASON_TOP10_INVALID_ROW}"
        )
    buy_amt = _parse_cell(raw.get("BUY_AMT"), percent_ok=False)
    sell_amt = _parse_cell(raw.get("SELL_AMT"), percent_ok=False)
    net_buy = _parse_cell(raw.get("NET_BUY_AMT"), percent_ok=False)
    return {
        "publish_date": day_str,
        "trade_date": day_str,
        "code": code,
        "name": name,
        "market": market,
        "mutual_type": mutual_type,
        "rank": rank_int,
        # DEAL_AMT = 北向通道成交金额(元); 不是 DEAL_AMOUNT(该股全市场成交额)
        "deal_amt": float(deal_amt),
        "buy_amt": buy_amt,
        "sell_amt": sell_amt,
        "net_buy_amt": net_buy,
        # 上游停披 ⇒ None + 原因；恢复披露时值为真、原因留空（不伪造 0）
        "net_buy_unavailable_reason": "" if net_buy is not None else NET_BUY_UNAVAILABLE_REASON,
        "buy_sell_unavailable_reason": (
            "" if buy_amt is not None or sell_amt is not None else BUY_SELL_UNAVAILABLE_REASON
        ),
        "close_price": _parse_cell(raw.get("CLOSE_PRICE"), percent_ok=False),
        # 涨跌幅/换手率/占比均为**百分数**（4.19 = 4.19%），不除 100
        "change_rate": _parse_cell(raw.get("CHANGE_RATE"), percent_ok=False),
        "turnoverrate": _parse_cell(raw.get("TURNOVERRATE"), percent_ok=False),
        "mutual_ratio": _parse_cell(raw.get("MUTUAL_RATIO"), percent_ok=False),
        "caliber": CALIBER_TURNOVER,
        "source": "north_top10",
    }


def _validate_top10_day(rows: list[dict[str, Any]], day_str: str) -> None:
    """整日截面完整性校验：20 行 / 两市场各 10 / 名次 1..10 / 非全零金额."""
    if len(rows) != NORTH_TOP10_EXPECTED_ROWS:
        counts = {
            code: sum(1 for row in rows if row["mutual_type"] == code)
            for code in NORTH_TOP10_MUTUAL_TYPES
        }
        raise NorthFetcherError(
            f"北向十大成交股 {day_str} 行数异常: rows={len(rows)} "
            f"期望={NORTH_TOP10_EXPECTED_ROWS} 分市场={counts} "
            f"reason={FAIL_REASON_TOP10_PARTIAL}"
        )
    for code, market in NORTH_TOP10_MUTUAL_TYPES.items():
        bucket = [row for row in rows if row["mutual_type"] == code]
        if len(bucket) != NORTH_TOP10_RANKS_PER_MARKET:
            raise NorthFetcherError(
                f"北向十大成交股 {day_str} {market} 行数异常: rows={len(bucket)} "
                f"期望={NORTH_TOP10_RANKS_PER_MARKET} reason={FAIL_REASON_TOP10_PARTIAL}"
            )
        ranks = sorted(int(row["rank"]) for row in bucket)
        expected = list(range(1, NORTH_TOP10_RANKS_PER_MARKET + 1))
        if ranks != expected:
            raise NorthFetcherError(
                f"北向十大成交股 {day_str} {market} 名次异常: ranks={ranks} "
                f"期望={expected} reason={FAIL_REASON_TOP10_PARTIAL}"
            )
    if sum(float(row["deal_amt"]) for row in rows) <= 0:
        raise NorthFetcherError(
            f"北向十大成交股 {day_str} 成交金额全零 ⇒ 上游无效值, 不得当真实数据 "
            f"reason={FAIL_REASON_TOP10_INVALID_ROW}"
        )


def _fetch_top10_day(session: Any, day: _dt.date) -> list[dict[str, Any]]:
    """抓取并校验单个交易日（失败抛 `NorthFetcherError`，不返回部分行）."""
    day_str = day.isoformat()
    rows: list[dict[str, Any]] = []
    page = 1
    while True:
        payload = _top10_get_page(session, day_str, page)
        if not isinstance(payload, dict):
            raise NorthFetcherError(
                f"北向十大成交股 {day_str} 返回非对象: {type(payload).__name__} "
                f"reason={FAIL_REASON_TOP10_SUCCESS_FALSE}"
            )
        if payload.get("success") is not True:
            code = payload.get("code")
            message = str(payload.get("message") or "")
            reason = (
                FAIL_REASON_TOP10_ZERO_ROWS
                if _is_no_data(code, message)
                else FAIL_REASON_TOP10_SUCCESS_FALSE
            )
            raise NorthFetcherError(
                f"北向十大成交股 {day_str} 拉取失败: reason={reason} "
                f"success={payload.get('success')!r} code={code!r} message={message!r} "
                f"page={page}"
            )
        result = payload.get("result")
        if not isinstance(result, dict):
            raise NorthFetcherError(
                f"北向十大成交股 {day_str} 返回缺 result: "
                f"reason={FAIL_REASON_TOP10_SUCCESS_FALSE} page={page}"
            )
        data = result.get("data")
        if data is None:
            data = []
        if not isinstance(data, list):
            raise NorthFetcherError(
                f"北向十大成交股 {day_str} result.data 非列表: {type(data).__name__} "
                f"reason={FAIL_REASON_TOP10_SUCCESS_FALSE}"
            )
        rows.extend(data)
        pages = result.get("pages")
        pages_int = int(pages) if isinstance(pages, (bool, int)) else 0
        if not data or (pages_int and page >= pages_int):
            break
        if not pages_int and len(data) < NORTH_TOP10_PAGE_SIZE:
            break
        page += 1
        if page > NORTH_TOP10_MAX_PAGES:
            raise NorthFetcherError(
                f"北向十大成交股 {day_str} 翻页超限: page>{NORTH_TOP10_MAX_PAGES} "
                f"reason={FAIL_REASON_TOP10_PAGE_OVERFLOW}"
            )
    if not rows:
        raise NorthFetcherError(
            f"北向十大成交股 {day_str} 拉取失败: reason={FAIL_REASON_TOP10_ZERO_ROWS} "
            "rows=0（空列表不得冒充成功）"
        )
    normalized = [_top10_row(row, day_str) for row in rows]
    _validate_top10_day(normalized, day_str)
    logger.info("北向十大成交股 %s: 20 行（沪 10 + 深 10, 成交金额口径）", day_str)
    return normalized
