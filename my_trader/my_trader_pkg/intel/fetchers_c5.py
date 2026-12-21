"""intel 采集 C5 期 — 持仓/预期面批 (2026-09-14).

用户裁决接入 4 源 (2026-09-14 四轮实机探针 59 例取证; 评估见
``docs/情报源扩容评估_持仓预期面_20260914.md``):

- **cninfo_rating** 巨潮投资评级/预测 —— 按「发布日期」逐日可回溯 (实测 ≥2015),
  喂 lt「研报关注度」与估值分位的一致预期数据面。与既有 ``research`` (东财研报
  白名单 + RAG 全量轨) 的**分工**: 本源是**逐日评级事件面** (含评级变化/首次评级/
  目标价), 不回写 research 通道, 两源幂等键独立不交叉。
- **fund_hold** 机构持仓六类 (基金/QFII/社保/券商/保险/信托) —— 按报告期可回溯
  (实测 ≥2016), 喂 lt Position「机构持仓分位」与退出规则 ``crowding_reverse``。
  **直连东财 dataapi.zlsj** (不走 akshare 包装器): 包装器按**位置**重命名列, 实测
  列名/列值错位 (首行 股票代码 位置出现市值、股票简称 位置出现代码), 直连按
  **字段名**取值可免疫。
- **margin_detail** 个股两融明细 —— 沪深交易所按交易日逐日可回溯 (实测 ≥2012),
  **只落盘不消费** (mt SPEC §14.4 原「禁止当因子」已由用户 2026-09-14 裁决解禁,
  但 mt 侧因子接线另行立项; 本源先建数据面供研究与未来接线)。
- **gdhs** 股东户数 —— 东财按报告期可回溯 (实测 ≥2016), **只落盘不消费** (同上)。

PIT 口径 (本批唯一易错点, 逐源声明)
==================================
- ``cninfo_rating``: publish_date = 巨潮「发布日期」= **真实公告日** ⇒ 回放可重建。
- ``gdhs``: publish_date = 东财「公告日期」= **真实公告日** (实测 2026 中报为 08-31);
  缺该字段行回落保守可得日。
- ``fund_hold``: 东财 zlsj 响应**不含公告日** ⇒ publish_date = **保守可得日**
  (该报告期的法定披露截止日, ``_PERIOD_DEADLINES``)。取截止日而非实际公告日的理由:
  ① 防前视 (截止日前不可能拿到全量); ② 固定不漂移 (重复抓取不移动日期)。
  **回放行为 (预期而非缺陷)**: 可得日早于回放窗口 ⇒ 被 ``filter_by_window`` 丢弃,
  回放期本源不产数据; note 已登记, 与「L3 源伪造 PIT」性质不同 (不写假日期)。

与 fetchers_c3/c4 同构: 产出 raw 对齐 knowledge Document 契约字段
(url/title/content/publish_date/symbols/author), 业务字段收进 extra;
akshare/httpx 一律函数内懒加载 (模块导入零触网); 重试经 source_registry 注册表策略
(_retry 复用 c3)。``gdhs`` 接口缺失/异常/None 抛出失败，由批次登记健康失败且不推水位，
真实空表仍返回空列表；``cninfo_rating``/``margin_detail`` 按各自覆盖合同处置；``fund_hold`` 分页覆盖**未证完整**时
**抛 FetchCoverageError** (见下「机构持仓分页完整性」) —— 部分/失败/未知不得冒充整期成功。

## 机构持仓分页完整性 (fund_hold, 2026-10-15 修复)

旧 ``_fund_hold_kind`` 用 ``if not batch or page >= pages`` 判读完: 声明三页而第二页
异常为空、或 ``pages`` 元数据缺失时都会**静默 break**, 返回部分行被
``fetch_fund_hold`` 当整类成功 → ``_period_gated`` 按「≥1 行」推报告期水位 →
``report_periods_to_fetch`` 次日不再含该期 → 失败类该期数据永久缺失 (六类合计
``institution_ratio`` 静默少算)。现完整性只认响应证据 (``pages`` 声明为本; 缺失=未知,
空页在声明页数内=缺页, 页间漂移/结构异常/后续页失败/触顶未读完=不完整; 首页
``pages==0`` 且无行=已证实的正常空类别), 未证完整即抛 ``FetchCoverageError`` 携
逐类收据与已合成 raw, 交由批次侧覆盖诊断归档并拦水位。

DSH 边界: 确定性 ETL (按日/按报告期拉取 + 字段归一 + 口径换算), 无拟合点, 自研。
"""

from __future__ import annotations

import datetime as _dt
import functools
import hashlib
import logging
from typing import Any, NoReturn

from my_trader_pkg.common.tz_utils import cn_trading_day
from my_trader_pkg.intel.fetchers_c3 import _clean_code, _retry, _s, _to_date
from my_trader_pkg.intel.fetchers_c4 import _fetch_hard_timeout, _page_int

logger = logging.getLogger("intel.fetchers_c5")

# ---- 机构持仓 (东财 dataapi.zlsj 直连) ----
# (显示名, 接口 type 码, 落库 kind) —— 六类全接 (用户 2026-09-14 裁决)。
_FUND_HOLD_KINDS: tuple[tuple[str, str, str], ...] = (
    ("基金持仓", "1", "基金"),
    ("QFII持仓", "2", "QFII"),
    ("社保持仓", "3", "社保"),
    ("券商持仓", "4", "券商"),
    ("保险持仓", "5", "保险"),
    ("信托持仓", "6", "信托"),
)
_FUND_HOLD_URL = "https://data.eastmoney.com/dataapi/zlsj/list"
_FUND_HOLD_PAGE_SIZE = 500
_FUND_HOLD_MAX_PAGES = 40
_FUND_HOLD_TIMEOUT_S = 45.0
_FUND_HOLD_UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}

# 报告期 (月, 日) → 法定披露截止 (月, 日); 年报落**次年**。保守口径: 用截止日而非实际公告日。
_PERIOD_DEADLINES: dict[tuple[int, int], tuple[int, int]] = {
    (3, 31): (4, 30),
    (6, 30): (8, 31),
    (9, 30): (10, 31),
    (12, 31): (4, 30),
}

# 两融明细列 (交易所口径): 金额列为**元**, 落库保持元; 融券余量/融券卖出量/
# 融券偿还量为**股** (U3: 股数一律股, 非金额列) —— UC-AUDIT-05 注释收口。
_SSE_DETAIL_COLS = ("融资余额", "融资买入额", "融资偿还额", "融券余量", "融券卖出量", "融券偿还量")
_SZ_DETAIL_COLS = (
    "融资余额",
    "融资买入额",
    "融券余量",
    "融券卖出量",
    "融券余额",
    "融资融券余额",
)
_MARGIN_DETAIL_TIMEOUT_S = 40.0


def _today(day: _dt.date | None) -> _dt.date:
    """业务日缺省回落机器日 (batch 恒传 day; 直调探针/回补未传才走这里)."""
    return day or cn_trading_day()


def _sha8(text: str) -> str:
    """幂等键复合哈希片段 (采集 SPEC §9.1: 禁标题裸哈希)."""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:8]


def period_deadline(period: _dt.date) -> _dt.date:
    """报告期 → 保守可得日 (法定披露截止日); 非标准报告期末 → ValueError."""
    key = (period.month, period.day)
    if key not in _PERIOD_DEADLINES:
        raise ValueError(f"非报告期末日期: {period.isoformat()}")
    month, day = _PERIOD_DEADLINES[key]
    year = period.year + 1 if period.month == 12 else period.year
    return _dt.date(year, month, day)


def latest_available_period(day: _dt.date) -> _dt.date:
    """day 当日**已过保守可得日**的最新报告期 (防前视: 绝不返回尚未披露的报告期)."""
    best: _dt.date | None = None
    for year in (day.year, day.year - 1):
        for month, dom in _PERIOD_DEADLINES:
            period = _dt.date(year, month, dom)
            if period_deadline(period) <= day and (best is None or period > best):
                best = period
    if best is None:  # 理论上不可达 (至少上一年年报已可得)
        raise ValueError(f"无可用报告期: {day.isoformat()}")
    return best


def _available_periods(day: _dt.date) -> list[_dt.date]:
    """day 当日已过保守可得日的**全部**报告期 (升序; 近三年窗, 二轮审计 B7)."""
    out: list[_dt.date] = []
    for year in (day.year - 2, day.year - 1, day.year):
        for month, dom in sorted(_PERIOD_DEADLINES):
            period = _dt.date(year, month, dom)
            if period_deadline(period) <= day:
                out.append(period)
    return sorted(out)


def report_periods_to_fetch(last_ingested: _dt.date | None, day: _dt.date) -> list[_dt.date]:
    """已入库水位 → day 当日待抓报告期列表 (升序; 2026-09-15 审计修复 A2/A3).

    - 无水位 (首抓): 只取最新一期 (不回灌全历史, 与首版行为一致);
    - 有水位: 补齐 ``(last_ingested, latest]`` 内**全部**已可得报告期 —— Q4 年报
      与次年 Q1 的保守可得日同为 04-30, 只抓 latest 会结构性漏掉 Q4 (latest_
      available_period 恒选期号更大的 Q1)。水位为旧口径 (抓取日) 时自然空转
      收敛, 不回灌不风暴。
    """
    latest = latest_available_period(day)
    if last_ingested is None:
        return [latest]
    return [p for p in _available_periods(day) if p > last_ingested]


#: 季度报告期序列 (升序); ``_PERIOD_DEADLINES`` 的键序即此序, 单列只为本 helper 取「下一期」。
_QUARTER_ENDS: tuple[tuple[int, int], ...] = ((3, 31), (6, 30), (9, 30), (12, 31))

#: 季度源水位新鲜度的截止日后吸收窗 (日历日): 法定截止日的落库尾延迟 + fixed3
#: 重试 + 截止日落周末/长假时顺延到首个 afterclose 批。2026-10-09 标定:
#: Q3 截止 10-31 恰为周六 ⇒ 首个落库批 11-02 (水位 age=125), 8 天窗覆盖且不放宽
#: 对真停滞的检出 (截止 +8 天后仍无新水位即判红)。
_QUARTERLY_WATERMARK_GRACE_DAYS = 8


def _next_quarter_end(period: _dt.date) -> _dt.date:
    """``period`` 紧邻的下一报告期末 (入参必须是标准季度末, 否则 ValueError)."""
    idx = next(
        (i for i, (m, d) in enumerate(_QUARTER_ENDS) if (period.month, period.day) == (m, d)),
        None,
    )
    if idx is None:
        raise ValueError(f"非报告期末日期: {period.isoformat()}")
    nm, nd = _QUARTER_ENDS[(idx + 1) % len(_QUARTER_ENDS)]
    year = period.year + 1 if period.month == 12 else period.year
    return _dt.date(year, nm, nd)


def quarterly_watermark_budget(
    watermark: _dt.date, *, grace_days: int = _QUARTERLY_WATERMARK_GRACE_DAYS
) -> int:
    """季度披露源水位 ``watermark`` 的新鲜度预算 (日历日).

    与 :func:`latest_available_period` 的保守可得日设计同源: 新报告期在其法定
    披露截止日 (:func:`period_deadline`) 之前**按设计不抓取**, 故水位停在上一
    报告期末属节奏内 (如 Q2 水位 06-30 持续到 Q3 截止 10-31)。预算 =

        下一报告期法定截止日 − 水位报告期 + 截止后吸收窗

    超过预算水位仍不推进 = 真停滞 (fetcher 整期失败/批次漏跑), 由门禁照拦。
    固定常数无法覆盖四个不对称窗口 (实证 09-30 水位到次年 04-30 (年报/Q1 同截止)
    212 天, 03-31 水位到中报截止 153 天), 故必须按水位所在报告期动态推导。
    """
    nxt = _next_quarter_end(watermark)
    return (period_deadline(nxt) - watermark).days + grace_days


# ---- 1) 巨潮投资评级 (cninfo_rating) ----


def fetch_cninfo_rating(since: _dt.date, *, day: _dt.date | None = None) -> list[dict[str, Any]]:
    """巨潮投资评级/预测按日窗口 → 每行一条 raw.

    逐**自然日**调用 (不跳非交易日: 机构研报偶发于周末/节假日, 单请求成本可忽略);
    单日失败只跳过该日并 warning (窗口回看 + 幂等 doc_id 使次日自动补缺口)。
    """
    import akshare as ak

    day = _today(day)
    if not hasattr(ak, "stock_rank_forecast_cninfo"):
        logger.warning("akshare 缺 stock_rank_forecast_cninfo, 巨潮评级降级空列表")
        return []
    out: list[dict[str, Any]] = []
    d = since
    while d <= day:
        try:
            df = _retry(
                "cninfo_rating",
                # partial 而非 lambda 默认参数: 同一值绑定, 且 mypy 可推型 (lambda 默认参推不出)
                functools.partial(ak.stock_rank_forecast_cninfo, d.strftime("%Y%m%d")),
            )
        except Exception as e:  # 单日失败不炸批
            logger.warning("巨潮评级采集失败 (%s): %s", d.isoformat(), e)
            d += _dt.timedelta(days=1)
            continue
        if df is not None and not getattr(df, "empty", True):
            for _, row in df.iterrows():
                raw = _rating_raw(row, d)
                if raw is not None:
                    out.append(raw)
        d += _dt.timedelta(days=1)
    return out


def _rating_raw(row: Any, fallback_day: _dt.date) -> dict[str, Any] | None:
    """单行评级 → raw; 代码非法 → None."""
    code = _clean_code(row.get("证券代码"))
    if not code:
        return None
    pub = _to_date(row.get("发布日期")) or fallback_day
    name = _s(row.get("证券简称"))
    org = _s(row.get("研究机构简称"))
    rating = _s(row.get("投资评级"))
    changed = _s(row.get("评级变化"))
    first = _s(row.get("是否首次评级"))
    prev = _s(row.get("前一次投资评级"))
    low = _s(row.get("目标价格-下限"))
    high = _s(row.get("目标价格-上限"))
    analyst = _s(row.get("研究员名称"))
    extra = {
        "评级": rating,
        "评级变化": changed,
        "前一次评级": prev,
        "是否首次评级": first,
        "研究机构": org,
        "目标价下限": low,
        "目标价上限": high,
    }
    tail = f" · {changed}" if changed else ""
    title = f"投资评级: {org} 给予 {name} {rating}{tail}"
    content = f"{org}（{analyst}）{pub.isoformat()} 发布 {name} 评级 {rating}"
    if low or high:
        content += f"; 目标价 {low} - {high}"
    # 幂等键 B 档复合哈希: 同日同股同机构多篇研报 (不同研究员/目标价) 不碰撞
    url = f"rating://{pub.isoformat()}/{code}/{org}/{_sha8(f'{analyst}|{rating}|{low}|{high}')}"
    return {
        "url": url,
        "title": title[:100],
        "content": content,
        "publish_date": pub.isoformat(),
        "symbols": (code,),
        "author": "投资评级",
        "extra": extra,
        **extra,
    }


# ---- 2) 机构持仓六类 (fund_hold, 东财直连) ----


class _FundHoldPageError(RuntimeError):
    """dataapi.zlsj 单页响应不可信 (结构异常): 既非数据也非合法空。"""

    def __init__(self, message: str, *, reason: str) -> None:
        super().__init__(message)
        self.reason = reason


def _fund_hold_page_facts(payload: Any, page: int) -> tuple[list[dict[str, Any]], int | None]:
    """单页响应体 → (行, 声明总页数); 不得把「结构异常」压成「无数据」."""
    if not isinstance(payload, dict):
        raise _FundHoldPageError(
            f"第{page}页响应不是对象: {type(payload).__name__}", reason="structure"
        )
    data = payload.get("data")
    if data is None:
        data = []
    if not isinstance(data, list):
        raise _FundHoldPageError(
            f"第{page}页 data 结构异常: {type(data).__name__}", reason="structure"
        )
    rows = [r for r in data if isinstance(r, dict)]
    if len(rows) != len(data):
        raise _FundHoldPageError(
            f"第{page}页含 {len(data) - len(rows)} 条非对象行", reason="structure"
        )
    return rows, _page_int(payload.get("pages"))


def fetch_fund_hold(
    *, day: _dt.date | None = None, period: _dt.date | None = None
) -> list[dict[str, Any]]:
    """机构持仓六类 → 每 (股票, 机构类型) 一条 raw.

    报告期缺省取 ``latest_available_period(day)`` (保守可得日已过);
    显式 ``period`` 供回补按报告期重抓 (L1)。

    **完整性契约** (2026-10-15 修复): 任一类别的分页覆盖**未证完整** (部分/失败/未知,
    由 :func:`_fund_hold_kind` 抛 :class:`FetchCoverageError`) 即整期不交付 —— 抛
    ``FetchCoverageError`` 携带**已合成 raw** 与**逐类覆盖收据** (``coverage.reports``),
    由批次侧 ``_fetch`` 记 ``ok=0``、转存覆盖诊断归档且**不推进报告期水位**。语义与
    IF-02 (部分类成功不得推水位) 同源: 水位一推 ``report_periods_to_fetch`` 不再含该期,
    失败类该期数据永久缺失 (六类合计 ``institution_ratio`` 静默少算)。旧实现
    「分页未完成/元数据缺失仍返部分行」被当整期成功, 正是本修复的缺陷面。
    """
    from my_trader_pkg.intel.fetch_coverage import FetchCoverageError

    day = _today(day)
    period = period or latest_available_period(day)
    pub = period_deadline(period)
    out: list[dict[str, Any]] = []
    reports: dict[str, Any] = {}
    for label, type_code, kind in _FUND_HOLD_KINDS:
        try:
            rows = _fund_hold_kind(type_code, period)
        except FetchCoverageError as e:  # 覆盖不完整: 保留已取得事实 + 逐类收据
            receipt = dict(e.coverage)
            receipt["type"] = type_code
            receipt["label"] = label
            reports[kind] = receipt
            for row in e.partial_rows:
                raw = _fund_hold_raw(row, kind, period, pub)
                if raw is not None:
                    out.append(raw)
            logger.warning(
                "机构持仓 %s 覆盖不完整 (%s type=%s): status=%s reason=%s note=%s",
                label,
                period.isoformat(),
                type_code,
                receipt.get("status"),
                receipt.get("reason"),
                receipt.get("note"),
            )
            continue
        except Exception as e:  # 非覆盖异常同样不得当整类成功
            reports[kind] = {
                "type": type_code,
                "label": label,
                "status": "failed",
                "reason": "unexpected_error",
                "note": repr(e),
                "rows": 0,
            }
            logger.warning("机构持仓采集失败 (%s %s): %s", label, period.isoformat(), e)
            continue
        for row in rows:
            raw = _fund_hold_raw(row, kind, period, pub)
            if raw is not None:
                out.append(raw)
        reports[kind] = {
            "type": type_code,
            "label": label,
            "status": "complete",
            "reason": "",
            "note": "",
            "rows": len(rows),
        }
    incomplete = [kind for kind, r in reports.items() if r.get("status") != "complete"]
    if incomplete:
        # 整期不交付: 与「零行」同形态 (B1 零行不推水位), 次日全类重抓 (doc_id 幂等
        # 只防重复不省请求)。部分原始事实随异常交付, 由批次侧转存诊断归档。
        logger.warning(
            "机构持仓 %s 期 %d/%d 类未证完整 (%s), 整期不交付待次日全类重抓",
            period.isoformat(),
            len(incomplete),
            len(_FUND_HOLD_KINDS),
            ",".join(incomplete),
        )
        raise FetchCoverageError(
            "fund_hold",
            out,
            {
                "source": "fund_hold",
                "period": period.isoformat(),
                "complete": False,
                "kinds_expected": [kind for _, _, kind in _FUND_HOLD_KINDS],
                "reports": reports,
            },
        )
    return out


def _fund_hold_kind(type_code: str, period: _dt.date) -> list[dict[str, Any]]:
    """单类机构持仓全量 (分页); 直连 dataapi.zlsj (包装器列错位, 见模块 docstring).

    仅当分页**可证完整**才返回行; 否则抛 :class:`FetchCoverageError` 携带已取得行与覆盖
    收据 —— 调用方**不得**把「取得若干页」当整类成功 (2026-10-15 修复: 旧实现
    ``if not batch or page >= pages`` 在「第二页异常为空」或「``pages`` 元数据缺失」时
    静默 break, 把部分完成当读全 → 报告期水位被推, 失败类该期永久缺失)。

    完整性只认响应证据 (**不认「返回了非空列表」**):
    - ``pages`` 元数据**缺失/非法** ⇒ 完整性未知 (``pages_metadata_missing``): 无法排除
      后续还有页, 不得凭非空行数补造完整结论;
    - ``pages == 0`` 且首页无行 ⇒ **已证实的正常空类别** (complete + 0 行; 整期空抓由批次
      侧按既有裁决不推水位); ``pages == 0`` 却返回非空 ⇒ 元数据自相矛盾 (``unknown``);
    - 声明还有页却返回空页 ⇒ 缺页 (``missing_page``);
    - 页间声明页数漂移 ⇒ 快照不稳定 (``snapshot_changed``);
    - 结构异常 ⇒ ``invalid``; 单页请求失败 ⇒ ``failed``(首页) 或 ``partial``(后续页);
    - **正好在上限处按 ``pages`` 读完 = 完整** (不因「触顶」机械失败); 上限处仍有更多页
      ⇒ ``partial``/``max_pages`` (不提高上限解决)。

    收据 ``status``: ``complete`` 读全 | ``failed`` 首页即失败 | ``partial`` 取得若干页
    后中断 | ``invalid`` 响应不可信 (结构异常) | ``unknown`` 元数据矛盾。
    """
    import httpx

    from my_trader_pkg.intel.fetch_coverage import FetchCoverageError

    coverage: dict[str, Any] = {
        "type": type_code,
        "period": period.isoformat(),
        "page_size": _FUND_HOLD_PAGE_SIZE,
        "max_pages": _FUND_HOLD_MAX_PAGES,
        "pages_fetched": 0,
        "pages_expected": None,
        "rows": 0,
        "status": "unknown",
        "reason": "",
        "note": "",
    }

    def _incomplete(status: str, reason: str, note: str, rows: list[dict[str, Any]]) -> NoReturn:
        coverage.update(status=status, reason=reason, note=note, rows=len(rows))
        raise FetchCoverageError("fund_hold", list(rows), coverage)

    out: list[dict[str, Any]] = []
    expected_pages: int | None = None
    date_str = period.strftime("%Y-%m-%d")
    page = 1
    with httpx.Client(
        headers=_FUND_HOLD_UA, timeout=_FUND_HOLD_TIMEOUT_S, follow_redirects=True
    ) as cli:
        # 循环出口全在体内, 故不写 `while page <= _FUND_HOLD_MAX_PAGES` + 循环后
        # 「未收敛」raise 的形态: 那个 raise 恒不可达, 只会被覆盖率排除注释掩盖。
        # 终止证据: ① 按 pages 声明读完 → return; ② 任一失效面 → _incomplete
        # 抛 FetchCoverageError; ③ page 增至上限 → 必命中②。
        while True:
            try:
                resp = cli.get(
                    _FUND_HOLD_URL,
                    params={
                        "date": date_str,
                        "type": type_code,
                        "zjc": "0",
                        "sortField": "HOULD_NUM",
                        "sortDirec": "1",
                        "pageNum": str(page),
                        "pageSize": str(_FUND_HOLD_PAGE_SIZE),
                        "p": str(page),
                        "pageNo": str(page),
                    },
                )
                resp.raise_for_status()
                payload = resp.json()
            except Exception as e:  # 单页失败: 已取得页随异常交付, 不得当读完
                _incomplete(
                    "failed" if page == 1 else "partial",
                    "page_error",
                    f"第{page}页请求失败: {e!r}",
                    out,
                )
            try:
                rows, pages = _fund_hold_page_facts(payload, page)
            except _FundHoldPageError as e:
                _incomplete("failed" if page == 1 else "invalid", e.reason, str(e), out)
            if expected_pages is None:
                if pages is None:  # 无页数元数据 ⇒ 完整性未知, 不得凭非空行数补造完整
                    _incomplete(
                        "partial",
                        "pages_metadata_missing",
                        "首页响应缺 pages 元数据, 无法证明已读完",
                        out,
                    )
                expected_pages = pages
                if expected_pages == 0:
                    if rows:  # 声明 0 页却返回非空 = 自相矛盾
                        _incomplete(
                            "unknown",
                            "pages_metadata_conflict",
                            f"第{page}页声明 0 页却返回 {len(rows)} 行",
                            out,
                        )
                    # 已证实的正常空类别 (完整 + 0 行): 不得再判失败
                    coverage.update(
                        status="complete",
                        reason="empty",
                        pages_fetched=0,
                        pages_expected=0,
                        rows=0,
                    )
                    return []
            elif pages is not None and pages != expected_pages:  # 页间声明漂移
                _incomplete(
                    "partial",
                    "snapshot_changed",
                    f"第{page}页声明页数 {pages} 与首页 {expected_pages} 不一致",
                    out,
                )
            # 声明还有页却返回空 = 缺页 (用 is not None 守卫避免 Optional 直接比较);
            # 含「声明末页却空」—— 服务端声称该页有数据却回空, 属异常空页, 不得当读完。
            if not rows and expected_pages is not None and page <= expected_pages:
                _incomplete(
                    "partial",
                    "missing_page",
                    f"第{page}页无数据但响应声明共 {expected_pages} 页",
                    out,
                )
            out.extend(rows)
            coverage.update(pages_fetched=page, pages_expected=expected_pages, rows=len(out))
            if expected_pages is not None and page >= expected_pages:  # 按 pages 证据读完
                coverage.update(status="complete", reason="", note="", rows=len(out))
                return out
            if page >= _FUND_HOLD_MAX_PAGES:  # 上限处仍有更多页 (不提高上限解决)
                _incomplete(
                    "partial",
                    "max_pages",
                    f"已达分页上限 {_FUND_HOLD_MAX_PAGES} 页, 响应仍声明 {expected_pages} 页",
                    out,
                )
            page += 1


def _fund_hold_raw(
    row: dict[str, Any], kind: str, period: _dt.date, pub: _dt.date
) -> dict[str, Any] | None:
    """单行机构持仓 → raw (直连按**字段名**取值, 免疫包装器列错位)."""
    code = _clean_code(row.get("SECURITY_CODE"))
    if not code:
        return None
    name = _s(row.get("SECURITY_NAME_ABBR"))
    n_org = _s(row.get("HOULD_NUM"))
    shares = _s(row.get("TOTAL_SHARES"))
    value = _s(row.get("HOLD_VALUE"))
    ratio_free = _s(row.get("FREESHARES_RATIO"))
    ratio_total = _s(row.get("TOTALSHARES_RATIO"))
    cha = _s(row.get("HOLDCHA"))
    cha_ratio = _s(row.get("HOLDCHA_RATIO"))
    extra = {
        "kind": kind,
        "报告期": period.isoformat(),
        "持有家数": n_org,
        "持股总数": shares,
        "持股市值": value,
        "占流通股比例": ratio_free,
        "占总股本比例": ratio_total,
        "变动方向": cha,
        "变动比例": cha_ratio,
    }
    title = f"机构持仓({kind}): {name} 占流通股 {ratio_free}% · {cha}"
    content = (
        f"{period.isoformat()} 报告期 {kind} {n_org} 家持有 {name}, "
        f"持股市值 {value} 元, 占流通股 {ratio_free}%, 较上期 {cha} {cha_ratio}%"
    )
    url = f"fundhold://{code}/{period.isoformat()}/{kind}"
    return {
        "url": url,
        "title": title[:100],
        "content": content,
        "publish_date": pub.isoformat(),  # 保守可得日 (东财无公告日; 见模块 docstring)
        "symbols": (code,),
        "author": "机构持仓",
        "extra": extra,
        **extra,
    }


# ---- 3) 个股两融明细 (margin_detail, 交易所) ----


def fetch_margin_detail(since: _dt.date, *, day: _dt.date | None = None) -> list[dict[str, Any]]:
    """个股两融明细 (沪深交易所, 逐交易日, 单位**元**) → 每 (交易所, 股票, 日) 一条 raw.

    窗口语义同 ``fetch_margin``: 交易所 T 日数据盘后发布, 单日形态下当日为空即
    永久断档 ⇒ 逐交易日回看窗口 + 幂等 doc_id 自动补缺口。**只落盘不消费**
    (mt SPEC §14.4 解禁裁决 2026-09-14; 消费侧接线另行立项)。
    """
    import akshare as ak

    from my_trader_pkg.intel.fetch_coverage import FetchCoverageError
    from my_trader_pkg.market.trading_session import (
        calendar_degraded_for,
        is_trading_day,
        is_trading_day_strict,
    )

    day = _today(day)
    coverage: dict[str, Any] = {
        "source": "margin_detail",
        "since": since.isoformat(),
        "day": day.isoformat(),
        "complete": False,
        "days": {},
    }
    if since > day or day > cn_trading_day():
        coverage["reason"] = "invalid_or_future_window"
        raise FetchCoverageError("margin_detail", [], coverage)
    out: list[dict[str, Any]] = []
    failed = False
    d = since
    while d <= day:
        trading = is_trading_day(d)
        strict = is_trading_day_strict(d)
        if calendar_degraded_for(d) or trading != strict:
            coverage["days"][d.isoformat()] = {
                v: {"status": "unknown", "note": "calendar"} for v in ("sse", "szse")
            }
            failed = True
        elif not trading:
            coverage["days"][d.isoformat()] = {
                v: {"status": "complete", "note": "non_trading_day"} for v in ("sse", "szse")
            }
        else:
            try:
                rows = _margin_detail_day(ak, d)
            except FetchCoverageError as exc:
                out.extend(exc.partial_rows)
                coverage["days"][d.isoformat()] = exc.coverage
                failed = True
            else:
                out.extend(rows)
                coverage["days"][d.isoformat()] = {
                    v: {"status": "complete", "note": ""} for v in ("sse", "szse")
                }
        d += _dt.timedelta(days=1)
    if failed:
        raise FetchCoverageError("margin_detail", out, coverage)
    return out


# 两融明细腿清单 (腿名, akshare 接口, 代码列, 简称列, 落库列, 交易所标签)
_MARGIN_DETAIL_VENUES: tuple[tuple[str, str, str, str, tuple[str, ...], str], ...] = (
    (
        "上交所",
        "stock_margin_detail_sse",
        "标的证券代码",
        "标的证券简称",
        _SSE_DETAIL_COLS,
        "上交所",
    ),
    ("深交所", "stock_margin_detail_szse", "证券代码", "证券简称", _SZ_DETAIL_COLS, "深交所"),
)


def _margin_detail_day(ak: Any, day: _dt.date) -> list[dict[str, Any]]:
    """单日双腿完整才返回 raws；失败保留已得事实并交给窗口拒绝路径。"""
    from my_trader_pkg.intel.fetch_coverage import FetchCoverageError

    d = day.strftime("%Y%m%d")
    out: list[dict[str, Any]] = []
    venues: dict[str, Any] = {}
    failed = False
    for spec in _MARGIN_DETAIL_VENUES:
        key = "sse" if spec[0] == "上交所" else "szse"
        try:
            rows = _margin_detail_venue(ak, day, d, spec)
        except FetchCoverageError as exc:
            out.extend(exc.partial_rows)
            venues[key] = exc.coverage
            failed = True
        else:
            out.extend(rows)
            venues[key] = {"status": "complete", "note": ""}
    if failed:
        raise FetchCoverageError("margin_detail", out, venues)
    return out


def _margin_detail_venue(
    ak: Any,
    day: _dt.date,
    d: str,
    spec: tuple[str, str, str, str, tuple[str, ...], str],
) -> list[dict[str, Any]]:
    """单腿抓取 → raws；失败、空表或坏行均不能证明该腿覆盖。

    独立成件而非循环体内联的原因: 内联须用 lambda 捕获循环变量 (B023), 而带默认参数的
    lambda 又过不了 mypy 的类型推断 —— 改用**函数参数**绑定后两者皆除。
    """
    from my_trader_pkg.intel.fetch_coverage import FetchCoverageError
    from my_trader_pkg.intel.ths_flow_fetch import _parse_cell

    label, fn_name, code_col, name_col, cols, venue = spec
    coverage: dict[str, Any] = {
        "date": day.isoformat(),
        "venue": venue,
        "status": "unknown",
        "note": "",
        "raw_rows": 0,
        "valid_rows": 0,
        "bad_rows": 0,
    }
    try:
        df = _fetch_hard_timeout(
            lambda: _retry("margin_detail", functools.partial(getattr(ak, fn_name), date=d)),
            _MARGIN_DETAIL_TIMEOUT_S,
        )
    except Exception as e:  # 两腿仍各尝试，失败必须冒泡到通用源拒绝路径
        logger.warning("%s两融明细采集失败 (%s): %s", label, day.isoformat(), e)
        coverage.update({"status": "failed", "note": str(e)})
        raise FetchCoverageError("margin_detail", [], coverage) from e
    if df is None or getattr(df, "empty", True):
        coverage["status"] = (
            "empty" if df is not None and getattr(df, "empty", False) else "unknown"
        )
        coverage["note"] = "empty_or_invalid_response"
        raise FetchCoverageError("margin_detail", [], coverage)
    out: list[dict[str, Any]] = []
    invalid_rows: list[dict[str, Any]] = []
    for _, row in df.iterrows():
        coverage["raw_rows"] += 1
        code = _clean_code(row.get(code_col))
        vals = {c: _s(row.get(c)) for c in cols}
        # 明细列均为余额、成交额或股数，负有限数也不能证明覆盖有效。
        bad_fields = [
            c
            for c in cols
            if (value := _parse_cell(row.get(c), percent_ok=False)) is None or value < 0
        ]
        # 上交所日期由响应明确给出，禁止把旧/未知日行重贴请求日。
        if venue == "上交所" and _to_date(row.get("信用交易日期")) != day:
            bad_fields.append("信用交易日期")
        if not code or bad_fields:
            coverage["bad_rows"] += 1
            invalid_rows.append(
                {"code": _s(row.get(code_col)), "fields": {c: _s(row.get(c)) for c in bad_fields}}
            )
            continue
        name = _s(row.get(name_col))
        extra = {"交易所": venue, "融资余额": vals.get("融资余额", "")}
        extra.update({c: v for c, v in vals.items() if c != "融资余额"})
        title = f"两融明细: {name} 融资余额 {vals.get('融资余额', '')} 元 ({venue})"
        content = "; ".join(f"{c} {v}" for c, v in vals.items() if v)
        out.append(
            {
                "url": f"margindetail://{day.isoformat()}/{venue}/{code}",
                "title": title[:100],
                "content": content,
                "publish_date": day.isoformat(),
                "symbols": (code,),
                "author": "融资融券",
                "extra": extra,
                **extra,
            }
        )
    coverage["valid_rows"] = len(out)
    if invalid_rows or not out:
        coverage.update(
            {
                "status": "invalid" if invalid_rows else "empty",
                "note": "invalid_rows",
                "invalid_rows": invalid_rows,
            }
        )
        raise FetchCoverageError("margin_detail", out, coverage)
    return out


# ---- 4) 股东户数 (gdhs, 东财) ----


def fetch_gdhs(
    *, day: _dt.date | None = None, period: _dt.date | None = None
) -> list[dict[str, Any]]:
    """股东户数按报告期 → 每股一条 raw (publish_date = 东财「公告日期」真实公告日).

    **只落盘不消费** (mt SPEC §14.4 解禁裁决 2026-09-14; 消费侧接线另行立项)。
    """
    import akshare as ak

    day = _today(day)
    period = period or latest_available_period(day)
    if not hasattr(ak, "stock_zh_a_gdhs"):
        raise RuntimeError("akshare 缺 stock_zh_a_gdhs，股东户数不可用")
    try:
        df = _retry("gdhs", lambda: ak.stock_zh_a_gdhs(symbol=period.strftime("%Y%m%d")))
    except Exception as e:
        raise RuntimeError(f"股东户数采集失败 ({period.isoformat()}): {e}") from e
    if df is None:
        raise RuntimeError(f"股东户数接口返回 None ({period.isoformat()})")
    if df.empty:
        return []
    pub_fallback = period_deadline(period)
    out: list[dict[str, Any]] = []
    for _, row in df.iterrows():
        code = _clean_code(row.get("代码"))
        if not code:
            continue
        pub = _to_date(row.get("公告日期")) or pub_fallback  # 真实公告日优先
        name = _s(row.get("名称"))
        cur = _s(row.get("股东户数-本次"))
        prev = _s(row.get("股东户数-上次"))
        delta = _s(row.get("股东户数-增减"))
        delta_pct = _s(row.get("股东户数-增减比例"))
        avg_value = _s(row.get("户均持股市值"))
        extra = {
            "报告期": period.isoformat(),
            "股东户数": cur,
            "上期户数": prev,
            "户数增减": delta,
            "户数增减比例": delta_pct,
            "户均持股市值": avg_value,
        }
        title = f"股东户数: {name} {cur} 户 (较上期 {delta_pct}%)"
        content = (
            f"{period.isoformat()} 报告期 {name} 股东户数 {cur} 户, "
            f"上期 {prev} 户, 变动 {delta} ({delta_pct}%), 户均持股市值 {avg_value} 元"
        )
        url = f"gdhs://{code}/{period.isoformat()}"
        out.append(
            {
                "url": url,
                "title": title[:100],
                "content": content,
                "publish_date": pub.isoformat(),
                "symbols": (code,),
                "author": "股东户数",
                "extra": extra,
                **extra,
            }
        )
    return out


__all__ = [
    "fetch_cninfo_rating",
    "fetch_fund_hold",
    "fetch_gdhs",
    "fetch_margin_detail",
    "latest_available_period",
    "period_deadline",
    "quarterly_watermark_budget",
]
