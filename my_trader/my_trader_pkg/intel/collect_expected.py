"""应采条目事实面 — 上游「应该采到什么」的纯函数层 (漏采/时效校准, 2026-10-15).

口径权威: ``.task-private/intel-calib-20261015/CONTRACT.md`` §2/§3.1。本模块
**无 IO**: 只做校验、规范化与统计窗边界计算; 落库与查询走
``store.IntelStore.record_expected_items`` / ``expected_items_in_window``。

与 ``documents`` 的关系: ``documents`` 是「已经入库」的事实面; 本模块描述的是
**上游在统计窗内暴露过的条目**(独立事实面) —— 两者相减才能度量漏采 (没入库的
条目在 ``documents`` 里根本不存在)。

诚实性铁律 (契约 §4 禁则): ``listed_at`` 为空时**不得**用 ``observed_at`` 或
``documents.published_at`` 反推「源侧发布时刻」来算延迟 (源侧真值不可伪造) ——
故 ``listed_at`` 为空时 ``time_precision`` 必须是 ``none``。

接线分工 (2026-10-15 覆盖扩源): fetcher 侧用 :func:`listing_entry` 声明列表页事实,
接线侧用 :func:`expected_rows_from_listing` 单点转成应采行 —— 两条腿都只在本模块
定义一次, 各源不得各写一份键生成/时间档/落库前处理。
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from datetime import date, datetime, time, timedelta
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ

#: 源侧给到时分 (可算延迟)
PRECISION_MINUTE = "minute"
#: 源侧只给到日 (不可算分钟级延迟)
PRECISION_DAY = "day"
#: 源侧无时间
PRECISION_NONE = "none"
PRECISIONS = (PRECISION_MINUTE, PRECISION_DAY, PRECISION_NONE)

#: 规范化 dict 的键序 = ``expected_items`` 表列序 (store._SCHEMA), extra_json 殿后
COLUMNS = (
    "biz_date",
    "source_id",
    "item_key",
    "title",
    "listed_at",
    "time_precision",
    "observed_at",
    "run_kind",
    "eligible",
    "note",
    "extra_json",
)

#: 必须为 str 的观测字段 (None 属显式调用方错误, 一律 fail-closed, 不静默补空)
_STR_FIELDS = ("title", "listed_at", "observed_at", "run_kind", "note")


def item_key_from_url(url: str) -> str:
    """由 URL 生成应采条目键; strip 后为空 ⇒ ValueError(缺可标识键)."""
    if not isinstance(url, str):
        raise ValueError("应采条目缺少可标识键: url 必须为字符串")
    key = url.strip()
    if not key:
        raise ValueError("应采条目缺少可标识键")
    return key


def item_key_from_title(title: str, *, max_chars: int = 80) -> str:
    """由标题生成应采条目键 ``title:<前 max_chars 字>``; 空标题 ⇒ ValueError."""
    if not isinstance(title, str):
        raise ValueError("应采条目缺少可标识键: title 必须为字符串")
    text = title.strip()
    if not text:
        raise ValueError("应采条目缺少可标识键: 标题为空")
    return "title:" + text[:max_chars]


def _as_date(value: Any) -> date:
    """date/datetime/ISO 串 → date; 其余 (含非法串) 一律 ValueError."""
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value.strip())
        except ValueError as e:
            raise ValueError(f"应采条目 biz_date 非法: {value!r}") from e
    raise ValueError(f"应采条目 biz_date 非法: {value!r} (应为 date 或 ISO 日期串)")


def _require_str(rec: Mapping[str, Any], field: str) -> str:
    value = rec.get(field, "")
    if not isinstance(value, str):
        raise ValueError(f"应采条目 {field} 必须为字符串 (收到 {type(value).__name__})")
    return value


def _extra_json_of(rec: Mapping[str, Any]) -> str:
    """``extra``(dict) / ``extra_json``(dict 或 JSON 串) → 规范化 JSON 串."""
    if rec.get("extra") is not None:
        extra: Any = rec.get("extra")
    elif "extra_json" in rec:
        extra = rec.get("extra_json")
        if isinstance(extra, str):
            text = extra.strip() or "{}"
            try:
                extra = json.loads(text)
            except json.JSONDecodeError as e:
                raise ValueError(f"应采条目 extra_json 非法 JSON: {e}") from e
    else:
        extra = {}
    if not isinstance(extra, dict):
        raise ValueError(f"应采条目 extra 必须为 dict 或 JSON 对象串 (收到 {type(extra).__name__})")
    try:
        return json.dumps(extra, ensure_ascii=False, sort_keys=True, allow_nan=False)
    except (TypeError, ValueError) as e:
        raise ValueError(f"应采条目 extra 不可序列化: {e}") from e


def normalize_expected_item(rec: Mapping[str, Any]) -> dict[str, Any]:
    """校验并规范化一条应采条目 (契约 §3.1; 全部非法输入 ⇒ 中文 ValueError).

    接受 ``extra``/``extra_json`` (dict 或 JSON 串), 统一序列化为 ``extra_json``
    字符串 (``ensure_ascii=False, sort_keys=True, allow_nan=False``)。
    """
    if not isinstance(rec, Mapping):
        raise ValueError(f"应采条目必须为映射 (收到 {type(rec).__name__})")

    source_id = rec.get("source_id")
    if not isinstance(source_id, str) or not source_id.strip():
        raise ValueError("应采条目 source_id 为空")
    item_key = rec.get("item_key")
    if not isinstance(item_key, str) or not item_key.strip():
        raise ValueError("应采条目 item_key 为空")

    if "biz_date" not in rec:
        raise ValueError("应采条目缺少 biz_date")
    biz = _as_date(rec.get("biz_date")).isoformat()

    precision = rec.get("time_precision", PRECISION_NONE)
    if precision not in PRECISIONS:
        raise ValueError(f"应采条目 time_precision 非法: {precision!r}")

    fields = {name: _require_str(rec, name) for name in _STR_FIELDS}
    if not fields["listed_at"]:
        if precision != PRECISION_NONE:
            raise ValueError(
                "应采条目 listed_at 为空时 time_precision 必须为 none (禁凭观测时刻伪造源侧时间)"
            )
    elif precision == PRECISION_NONE:
        raise ValueError("应采条目 listed_at 非空时 time_precision 必须为 minute 或 day")

    eligible = rec.get("eligible", True)
    if not isinstance(eligible, bool):
        raise ValueError(f"应采条目 eligible 必须为 bool (收到 {type(eligible).__name__})")

    item = {
        "biz_date": biz,
        "source_id": source_id,
        "item_key": item_key,
        "title": fields["title"],
        "listed_at": fields["listed_at"],
        "time_precision": precision,
        "observed_at": fields["observed_at"],
        "run_kind": fields["run_kind"],
        "eligible": eligible,
        "note": fields["note"],
        "extra_json": _extra_json_of(rec),
    }
    return item


def make_expected_item(
    *,
    biz_date: date | str,
    source_id: str,
    item_key: str,
    title: str = "",
    listed_at: str = "",
    time_precision: str = PRECISION_NONE,
    observed_at: str = "",
    run_kind: str = "",
    eligible: bool = True,
    note: str = "",
    extra: Any = None,
) -> dict[str, Any]:
    """构造一条规范化应采条目 (校验口径与 :func:`normalize_expected_item` 同一份)."""
    return normalize_expected_item(
        {
            "biz_date": biz_date,
            "source_id": source_id,
            "item_key": item_key,
            "title": title,
            "listed_at": listed_at,
            "time_precision": time_precision,
            "observed_at": observed_at,
            "run_kind": run_kind,
            "eligible": eligible,
            "note": note,
            "extra": extra,
        }
    )


# ════════════════════════════════════════════════════════════════════════════
# 「列表页条目 → 应采行」共享钩子 (2026-10-15 覆盖扩源; 契约 §3.1/§6)
# ════════════════════════════════════════════════════════════════════════════
# 分工 (单点, 禁逐源复制粘贴):
# - **fetcher 侧**只用 :func:`listing_entry` 声明「列表页看见了什么」的事实
#   (url/title/源侧时间/是否被自家过滤), 不做键生成、不做落库校验;
# - **接线侧** (run_batch._record_expected_from_listing) 用
#   :func:`expected_rows_from_listing` 把这批事实单点转成 §3.1 应采行: 键生成、
#   时间档、observed_at/run_kind、同批去重都在这一处。
# 各源只差「源侧时间语义」, 该语义由 fetcher 按站方原文给出 (禁从补零后的解析
# 结果反推档位, 见 :func:`precision_of_listed_at`)。

#: 源侧时间**原文**含时分的形态: 日期 + ``[ T]`` 分隔 + ``H[H]:MM`` (秒/毫秒后缀可有可无)。
#: 时分**允许不零填充** (``T9:30``) —— 站方网页原文常见该形态, 若只认零填充会把它静默
#: 降级成 ``day`` 并从延迟分布里消失 (本任务要消灭的正是这类静默降级)。
_LISTED_MINUTE_RE = re.compile(r"\d{4}-\d{2}-\d{2}[ T]\d{1,2}:\d{2}")
#: 源侧时间原文只到日的形态
_LISTED_DAY_RE = re.compile(r"\d{4}-\d{2}-\d{2}")


def precision_of_listed_at(raw: str) -> str:
    """源侧时间**原文** → 时间三档 (契约 §2): minute / day / none.

    - ``minute`` = 日期 + ``[ T]`` 分隔 + ``H[H]:MM`` (时**可分零填充亦可零填充**,
      秒与小数秒可有可无), 如 ``2026-10-14 09:30`` / ``2026-10-14T9:30`` /
      ``2026-10-14 9:30:15``;
    - ``day`` = 只有日期 (如 ``2026-10-14``), 或日期后只有时无分 (``2026-10-14T9``);
    - ``none`` = 无日期 (如裸 ``9:30``) 或空串。

    必须读原文而不是补零后的解析结果 —— 「只有日期」的输入若先补 ``00:00`` 再判档,
    会把 day 冒充成 minute (契约 §6 禁则: 伪造源侧时分)。
    """
    if not isinstance(raw, str) or not raw.strip():
        return PRECISION_NONE
    if _LISTED_MINUTE_RE.search(raw):
        return PRECISION_MINUTE
    if _LISTED_DAY_RE.search(raw):
        return PRECISION_DAY
    return PRECISION_NONE


def day_listed_at(day: date | str) -> str:
    """日粒度源侧时间的**窗口定位值** = 该日 ``00:00:00+08:00`` (契约 §2).

    只用于窗口归属; 消费方**不得**据此算分钟级延迟 (会把当日正常入库算成假迟采)。
    """
    return f"{_as_date(day).isoformat()}T00:00:00+08:00"


def listing_entry(
    *,
    item_key: str = "",
    url: str = "",
    title: str = "",
    listed_at: str = "",
    listed_date: date | str | None = None,
    time_precision: str = "",
    eligible: bool = True,
    note: str = "",
    extra: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """构造一条「列表页条目」原始事实 (fetcher 侧唯一入口; 不做落库校验).

    时间语义二选一 (由站点事实决定, 禁臆造):

    - ``listed_date``: 源侧只到日的刊期/版面日 ⇒ ``listed_at`` 归一为该日
      ``00:00:00+08:00`` + ``time_precision=day``;
    - ``listed_at``: 源侧真实时分原文 ⇒ 档位由 :func:`precision_of_listed_at` 判
      (未给档位时)。**minute 档判据** = 日期 + ``[ T]`` + ``H[H]:MM`` (时**可分
      零填充亦可**不填充, 秒与小数秒可有可无): ``2026-10-14T9:30`` 与
      ``2026-10-14 09:30:15`` 都算 minute; 只有日期 (``2026-10-14``) 或日期后
      只有时 (``2026-10-14T9``) ⇒ day; 裸 ``9:30`` (无日期) ⇒ none;
      两者皆无 ⇒ ``''`` + ``none`` (由接线侧补 ``observed_at``,
      否则该行不入任何统计窗)。

    ``eligible=False`` = 该条被本源自家过滤 (原因见 ``note``): **仍进应采清单**,
    否则「漏采」会被人为抹掉 (契约 §3.3)。
    """
    if listed_date is not None:
        window_time = day_listed_at(listed_date)
        precision = time_precision or PRECISION_DAY
    else:
        window_time = str(listed_at or "").strip()
        precision = time_precision or precision_of_listed_at(window_time)
    return {
        "item_key": str(item_key or ""),
        "url": str(url or ""),
        "title": str(title or ""),
        "listed_at": window_time,
        "time_precision": precision,
        "eligible": eligible,
        "note": str(note or ""),
        "extra": dict(extra) if extra else {},
    }


def expected_rows_from_listing(
    items: Iterable[Mapping[str, Any]],
    *,
    source_id: str,
    biz_date: date | str,
    observed_at: str = "",
    run_kind: str = "",
    default_note: str = "",
    dedupe: bool = True,
) -> list[dict[str, Any]]:
    """列表页条目 (:func:`listing_entry` 的形状) → 规范化应采行 (契约 §3.1).

    - 条目键: ``item_key`` > ``item_key_from_url(url)`` > ``item_key_from_title(title)``;
      三者皆空 ⇒ ``ValueError`` (无键条目属调用方错误, fail-closed 不静默丢);
    - ``observed_at`` 由调用方给**本批观测墙钟** (CN ISO): 它是「我们何时看的」这一
      事实, 不得由业务日推算, 也不得当作源侧时间 (契约 §4 禁则); ``listed_at`` 为空的
      行全靠它入窗;
    - ``time_precision`` 缺省时按 ``listed_at`` 原文粒度判档 (禁从补零结果反推);
    - ``dedupe=True`` 时同批内重复条目键只留首条 (重试轮次重复 append 不算两次观测);
    - 校验与落库仍走 ``store.record_expected_items`` (先全校验再写, 非法一行不落)。
    """
    rows: list[dict[str, Any]] = []
    seen: set[str] = set()
    for raw in items:
        if not isinstance(raw, Mapping):
            raise ValueError(f"应采列表条目必须为映射 (收到 {type(raw).__name__})")
        url = str(raw.get("url") or "").strip()
        title = str(raw.get("title") or "").strip()
        key = str(raw.get("item_key") or "").strip()
        if not key:
            if url:
                key = item_key_from_url(url)
            elif title:
                key = item_key_from_title(title)
            else:
                raise ValueError("应采列表条目缺少可标识键 (item_key/url/title 皆空)")
        if dedupe and key in seen:
            continue
        seen.add(key)
        listed_at = str(raw.get("listed_at") or "").strip()
        precision = str(raw.get("time_precision") or "").strip() or precision_of_listed_at(
            listed_at
        )
        extra = raw.get("extra")
        rows.append(
            make_expected_item(
                biz_date=biz_date,
                source_id=source_id,
                item_key=key,
                title=title,
                listed_at=listed_at,
                time_precision=precision,
                observed_at=observed_at,
                run_kind=run_kind,
                eligible=raw.get("eligible", True),
                note=str(raw.get("note") or "") or default_note,
                extra=extra if isinstance(extra, Mapping) else {},
            )
        )
    return rows


def window_bounds(biz_date: date | str, *, days: int = 1) -> tuple[str, str]:
    """统计窗 ``W(biz_date) = [start, end)`` 的 ISO 边界 (契约 §2, CN 时区).

    - ``end   = (biz_date + 1 天) 00:00:00+08:00``
    - ``start = (biz_date - (days - 1) 天) 00:00:00+08:00``

    ``days`` 默认 1 ⇒ 单业务日窗 ``[D 00:00, D+1 00:00)``; ``days < 1`` ⇒ ValueError。
    """
    try:
        n = int(days)
    except (TypeError, ValueError) as e:
        raise ValueError(f"统计窗天数 days 非法: {days!r}") from e
    if n < 1:
        raise ValueError(f"统计窗天数 days 必须 >= 1 (收到 {n})")
    base = _as_date(biz_date)
    start = datetime.combine(base - timedelta(days=n - 1), time.min, tzinfo=CN_TZ)
    end = datetime.combine(base + timedelta(days=1), time.min, tzinfo=CN_TZ)
    return start.isoformat(), end.isoformat()


__all__ = [
    "COLUMNS",
    "PRECISION_DAY",
    "PRECISION_MINUTE",
    "PRECISION_NONE",
    "PRECISIONS",
    "day_listed_at",
    "expected_rows_from_listing",
    "item_key_from_title",
    "item_key_from_url",
    "listing_entry",
    "make_expected_item",
    "normalize_expected_item",
    "precision_of_listed_at",
    "window_bounds",
]
