"""东财 7×24 快讯「按业务日」历史取数 (L1, 2018 起可寻址).

为什么独立成文件 (不并回 fetchers_gov)
=====================================
``fetchers_gov.fetch_em_flash`` 是**实时快照**语义: 从当前时刻按 ``realSort``
回翻 ``max_pages`` 页, 只兜批次间隔漏采, 没有跨日游标存储 ⇒ 不能按任意历史日
重抓。历史回补需要「先跳到目标日 23:59:59、再回翻到该日 00:00」的另一条路径,
且注册表要求独立 ``source_id`` (混用会改幂等键语义, 同 ``lhb`` 注记), 故本模块
只服务 ``em_724_l1`` 回补, 与实时链分轨并存、互不替代。

数据面 (2026-11-20 只读实测, 见 D:\\temp\\hist-news-research-20261120.md §4.1/§5/§7)
=============================================================================
- 端点 ``np-weblist.eastmoney.com/comm/web/getFastNewsList``;
- ``sortEnd`` = **epoch 微秒**; 传目标日 23:59:59 (UTC+8) 可直跳该日;
- 单页 100 条, 响应 ``data.sortEnd`` 即下一页游标 (等价末条 ``realSort``);
- 单日成本 5–9 请求 / 0.66–1.21 s / 0.31–0.52 MB;
- 4 抽样日条数: 2023-11-10=540 / 2024-11-11=461 / 2025-11-10=570 /
  2026-06-10=801;
- ``showTime`` 是上游真实发布时间 (秒级, 实测含 23:59:53 条目) ⇒ 分钟级 PIT;
- ``code`` 稳定 ⇒ ``finance.eastmoney.com/a/{code}.html`` 作幂等 URL;
- 深度: **2018 起可寻址但稀疏** (2026-11-20 复测 2018-01-10=3 /
  2018-03-09=0 / 2018-11-09=3 条), **2019 起 200+/日**
  (2019-12-10=198); 2017 更稀疏、2013 空。回补入口按
  ``EM724_REACH_FLOOR`` 设闸, 超窗直接拒绝 (不静默返空、不虚报深度)。

失败契约
========
非 200 / JSON 坏 / 游标不前进 / 翻页封顶 / 时间预算耗尽 / 上游 ``sortEnd``
语义漂移 **一律上抛**, 不静默返空 —— 静默空会被上层记成「该日无快讯」假绿
(R3-32/R3-33 同型)。「该日确实无数据」由上游返回空列表/空 ``data`` 表达,
与失败可区分。

环境坑 (本机实测, 必须显式 ``trust_env=False``)
================================================
本机 ``no_proxy`` 含 ``[::1]``; httpx 0.28.1 在 ``trust_env=True`` 时把它当
URLPattern 解析, 构造 Client 即抛 ``InvalidURL: Invalid port: ':1]'``
(2026-11-20 本机复现)。故本模块**显式** ``httpx.Client(trust_env=False)``:
不读环境代理/证书, 也避开上述构造期异常。不要去改成裸 ``httpx.get``。
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import logging
import re
import time as _time
from typing import Any

import httpx

from my_trader_pkg.common.tz_utils import CN_TZ

logger = logging.getLogger("intel.fetchers_em724")

_EM724_URL = "https://np-weblist.eastmoney.com/comm/web/getFastNewsList"
_EM724_BIZ = "web_724"
_EM724_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)

#: 档位下限: 2018 起可寻址 (2017 稀疏、2013 空; 2018 本身也稀疏 —— 见
#: ``EM724_DENSE_FROM``)。回补入口据此设闸, 早于该日直接拒绝。
EM724_REACH_FLOOR = _dt.date(2018, 1, 1)
#: 密度参考线: 2019 起日均 200+ (2019-12-10 实测 198), 之前的 2018 仅个位数/日。
EM724_DENSE_FROM = _dt.date(2019, 1, 1)

EM724_PAGE_SIZE = 100
#: 翻页封顶: 实测单日最多 9 页 (801 条), 60 页是防御上限而非正常路径。
EM724_MAX_PAGES = 60
#: 单接口超时 (akshare 有挂死 8.5 分钟先例, 单请求必须硬超时)。
EM724_REQUEST_TIMEOUT_S = 12.0
#: 单日总时间预算: 逐页累计超过即熔断 (防「每页都不超时但整体拖死」)。
EM724_TOTAL_TIMEOUT_S = 120.0
#: 页间限速间隔 (≈5 req/s 上限; 单日 5–9 页仅 0.2–0.4 s 额外开销)。
EM724_PAGE_GAP_S = 0.05

#: 上游 ``showTime`` 固定形态 (UTC+8 文本, 秒级; 实测无毫秒/时区后缀)。
_SHOW_TIME_RE = re.compile(r"(\d{4})-(\d{2})-(\d{2}) (\d{2}):(\d{2}):(\d{2})")
_MONTH_DAYS = (31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31)


class Em724Error(RuntimeError):
    """东财 7×24 历史取数的失败基类 (上抛, 不静默返空)."""


class Em724TimeoutError(Em724Error):
    """单接口超时或单日总时间预算耗尽 (熔断)."""


class Em724IncompleteError(Em724Error):
    """翻页封顶/游标停滞仍未翻到目标日 0 点 —— 该日结果不完整."""


class Em724CursorDriftError(Em724Error):
    """首页首条偏离目标日 > 2 天 —— 上游 ``sortEnd`` 语义疑似变更."""


def _day_end_us(day: _dt.date) -> int:
    """目标日 23:59:59 (UTC+8) 的 epoch **微秒** (上游 ``sortEnd`` 单位)."""
    end = _dt.datetime.combine(day, _dt.time(23, 59, 59), tzinfo=CN_TZ)
    return int(end.timestamp()) * 1_000_000


def _parse_show_time(value: Any) -> _dt.datetime | None:
    """``showTime`` (UTC+8 文本, 秒级) → aware datetime; 坏值返回 None.

    用**全量校验 + 构造**而非 ``try/except`` 解析: 本仓 ``fail_open_returns`` 棘轮
    禁止新文件在 except 处理器里 ``return None`` (即使这里是输入校验而非读取失败,
    机械判据也不区分) —— 校验月/日/时分秒范围后再构造, 既保证 total, 又不新增债务。
    """
    m = _SHOW_TIME_RE.fullmatch(str(value or "").strip())
    if m is None:
        return None
    year, month, day, hour, minute, second = (int(g) for g in m.groups())
    if not (1 <= year <= 9999 and 1 <= month <= 12):
        return None
    if not (0 <= hour <= 23 and 0 <= minute <= 59 and 0 <= second <= 59):
        return None
    leap = year % 4 == 0 and (year % 100 != 0 or year % 400 == 0)
    max_day = 29 if month == 2 and leap else _MONTH_DAYS[month - 1]
    if not 1 <= day <= max_day:
        return None
    return _dt.datetime(year, month, day, hour, minute, second, tzinfo=CN_TZ)


def _raw_from_item(item: dict[str, Any]) -> dict[str, Any] | None:
    """单条快讯 → 回补 raw (字段与实时链同构 + 保留 ``showTime`` 原始值)."""
    pub = _parse_show_time(item.get("showTime"))
    if pub is None:
        return None
    title = str(item.get("title") or "").strip()
    content = str(item.get("summary") or "").strip()
    if not (title or content):
        return None
    code = str(item.get("code") or "").strip()
    url = (
        f"https://finance.eastmoney.com/a/{code}.html"
        if code
        else "em724://" + hashlib.sha256(f"{title}|{content[:80]}".encode()).hexdigest()[:8]
    )
    return {
        "url": url,
        "title": (title or content[:40]).strip()[:100],
        "content": content[:1200],
        # 上游原始时间戳 (业务日窗口取数要求至少含 title/content/showTime/url)
        "showTime": str(item.get("showTime") or "").strip(),
        "publish_date": pub.date().isoformat(),
        "published_at": pub.isoformat(),  # 分钟级 PIT (采集 SPEC §9.3)
        "symbols": [],
        "author": "东方财富",
    }


def fetch_em_flash_day(
    day: _dt.date,
    *,
    page_size: int = EM724_PAGE_SIZE,
    max_pages: int = EM724_MAX_PAGES,
    request_timeout: float = EM724_REQUEST_TIMEOUT_S,
    total_timeout: float | None = None,
    page_gap: float = EM724_PAGE_GAP_S,
    client: Any = None,
    clock: Any = None,
) -> list[dict[str, Any]]:
    """取 ``day`` 当日 (UTC+8 业务日) 的全量 7×24 快讯 raw.

    终止条件 (缺一不可, 全部显式):
    ① 首页 ``sortEnd`` 直跳目标日 23:59:59, 之后按 ``data.sortEnd`` 回翻;
    ② 条目跨出目标日 (``showTime`` < 当日 0 点) → 收下当页同日的, 停止;
    ③ 空页/空 ``data`` → 上游到底, 返回已收条目;
    ④ 短页 (< ``page_size``) → 上游到底, 停止;
    ⑤ 游标不前进 → 无短页/未跨日时视为上游异常, 上抛;
    ⑥ ``max_pages`` 封顶 → 上抛 ``Em724IncompleteError`` (拒绝把截断当完整);
    ⑦ 单请求超时 → ``Em724TimeoutError``; 单日总预算耗尽 → 同异常 (熔断)。

    ``client`` / ``clock`` 是测试注入缝: 替身只需实现
    ``.get(url, params=..., timeout=...)`` 与可调用时钟; 生产传 None 时自建
    ``trust_env=False`` 的 httpx.Client (原因见模块 docstring「环境坑」)。

    失败一律上抛; 成功返回按上游倒序的 raw 列表 (同一 URL 去重)。
    """
    if day < EM724_REACH_FLOOR:
        raise Em724Error(
            f"{day} 早于东财 7×24 实测档位下限 {EM724_REACH_FLOOR} "
            "(2018 起可寻址; 2017 稀疏、2013 空) —— 拒绝抓取"
        )
    if page_size <= 0 or max_pages <= 0:
        raise Em724Error(f"分页参数非法: page_size={page_size}, max_pages={max_pages}")
    budget = EM724_TOTAL_TIMEOUT_S if total_timeout is None else float(total_timeout)
    now = clock or _time.monotonic
    deadline = now() + budget
    sort_end = str(_day_end_us(day))
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    cli = client
    own_client = client is None
    if own_client:
        # trust_env=False 的原因见模块 docstring「环境坑」(硬要求, 勿改回裸 get).
        cli = httpx.Client(
            trust_env=False,
            timeout=request_timeout,
            headers={"User-Agent": _EM724_UA},
            follow_redirects=True,
        )
    try:
        for page in range(1, max_pages + 1):
            if now() > deadline:
                raise Em724TimeoutError(
                    f"{day} 抓取超出单日时间预算 {budget:.1f}s (已请求 {page - 1} 页), "
                    "熔断返回失败, 不继续翻页"
                )
            params = {
                "client": "web",
                "biz": _EM724_BIZ,
                "fastColumn": "102",
                "pageSize": page_size,
                "req_trace": "1",
                "sortEnd": sort_end,
            }
            try:
                resp = cli.get(_EM724_URL, params=params, timeout=request_timeout)
            except httpx.TimeoutException as e:
                raise Em724TimeoutError(
                    f"{day} 第 {page} 页请求超时 (单接口 {request_timeout:.1f}s): {e}"
                ) from e
            except Exception as e:
                raise Em724Error(f"{day} 第 {page} 页请求失败: {e!r}") from e
            status = int(getattr(resp, "status_code", 0))
            if status != 200:
                raise Em724Error(f"{day} 第 {page} 页返回非 200: HTTP {status}")
            try:
                payload = resp.json()
            except Exception as e:
                raise Em724Error(f"{day} 第 {page} 页 JSON 解析失败: {e!r}") from e
            if not isinstance(payload, dict):
                raise Em724Error(f"{day} 第 {page} 页响应不是 JSON 对象")
            data = payload.get("data")
            if not isinstance(data, dict):
                # 2013 空档实测 data={} (合法「无数据」); 非 dict/非空才是坏响应
                if data is None or data == {}:
                    return out
                raise Em724Error(f"{day} 第 {page} 页 data 形态异常: {type(data).__name__}")
            items = data.get("fastNewsList") or []
            if not isinstance(items, list):
                raise Em724Error(f"{day} 第 {page} 页 fastNewsList 不是列表")
            if not items:
                return out
            crossed = False
            for item in items:
                if not isinstance(item, dict):
                    continue
                raw = _raw_from_item(item)
                if raw is None:
                    continue
                pub_day = _dt.date.fromisoformat(raw["publish_date"])
                if pub_day > day:
                    continue  # 未来条目防御 (历史回放防泄漏)
                if pub_day < day:
                    crossed = True  # 倒序流: 已跨出目标日, 更早的不再收
                    continue
                if raw["url"] in seen:
                    continue
                seen.add(raw["url"])
                out.append(raw)
            if page == 1 and isinstance(items[0], dict):
                first_pub = _parse_show_time(items[0].get("showTime"))
                if first_pub is not None and first_pub.date() > day + _dt.timedelta(days=2):
                    raise Em724CursorDriftError(
                        f"{day} 首页首条为 {first_pub.isoformat()} (偏离 >2 天) —— "
                        "上游 sortEnd 语义疑似变更, 拒绝按错误游标回翻"
                    )
            next_end = str(data.get("sortEnd") or "")
            if not next_end and isinstance(items[-1], dict):
                next_end = str(items[-1].get("realSort") or "")
            if not next_end or next_end == sort_end:
                if crossed or len(items) < page_size:
                    break  # 已跨日/已短页: 游标停滞属正常到底
                raise Em724IncompleteError(
                    f"{day} 第 {page} 页游标不前进 (sortEnd={sort_end}) 且未到当日 0 点 —— "
                    "拒绝把停滞结果当完整日"
                )
            sort_end = next_end
            if crossed or len(items) < page_size:
                break
            if page_gap > 0:
                _time.sleep(page_gap)
        else:
            raise Em724IncompleteError(
                f"{day} 翻满 {max_pages} 页仍未到达当日 00:00 (已收 {len(out)} 条) —— "
                "上游条数异常或游标失效, 拒绝把截断结果当完整日"
            )
    finally:
        if own_client:
            cli.close()
    return out


__all__ = [
    "EM724_DENSE_FROM",
    "EM724_MAX_PAGES",
    "EM724_PAGE_GAP_S",
    "EM724_PAGE_SIZE",
    "EM724_REACH_FLOOR",
    "EM724_REQUEST_TIMEOUT_S",
    "EM724_TOTAL_TIMEOUT_S",
    "Em724CursorDriftError",
    "Em724Error",
    "Em724IncompleteError",
    "Em724TimeoutError",
    "fetch_em_flash_day",
]
