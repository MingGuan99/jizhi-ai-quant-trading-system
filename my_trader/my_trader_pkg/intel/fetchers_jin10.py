"""金十数据快讯采集 — 竞价前增量批与政策新闻通道的快讯主源 (2026-08-19).

数据源实测 (2026-08-19 探针):
- https://flash-api.jin10.com/get_flash_list?channel=-8200&vip=1
  公开 JSON 无需签名 (请求头带 x-app-id bVBF4FyRTn5NJF5n), 每页 20 条;
- 每条带 id / time / data.content / important(0|1!) / tags ——
  important 是平台标定的重要快讯, 直接喂 news_impact 权威度加成;
- max_time 参数向历史翻页回溯 —— 可达深度实测约 3 天 (2026-09-13 探针: ~38 页/日 ×
  _MAX_PAGES=120; 2 天前整日可取 = 81 页 / 1701 条 / 34.9s, 4 天前 75 页即断、窗口内 0 条)
  ⇒ 调用侧以 REACH_DAYS 界定「必越界」界; 财联社 404 之后的历史快讯盲区由此闭合,
  回放复盘可用 (不是「无历史」: 注册表档位 L2「部分可回溯/深度受限」).

备用域 (2026-11-23 探针): flash-api.jin10.com 全端点已返回
{"status":403,"message":"Access denied"} (x-app-id 失效被上游拦截, UA 多形态
实测均 403), 回落 https://www.jin10.com/flash_newest.js (HTTP 200) —— 该端点
返回最新约 50 条 (实测覆盖约最近 30-60 分钟), 条目与主端点同构
(id/time/data.content/important/tags), 但无 max_time 分页 ⇒ 深度远浅于
主端点, 仅作「主端点被拦时仍能采到最新快讯」的降级兜底 (诚实降级, 不编造历史).

财联社替代: live_scan 与政策新闻通道的快讯源一并切到本模块
(cls 直连 404 + akshare 兜底 404 已实测, 2026-08-18 复测记录).

产出契约与 fetchers_gov 一致: url/title/content/publish_date/
symbols/author + 顶层 important (raw_to_document 收进 extra).

DSH 边界: 确定性 ETL (滚动分页/字段归一), DSH 无拟合点, 自研.
"""

from __future__ import annotations

import datetime as _dt
import logging
import time as _time
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ

logger = logging.getLogger("intel.fetchers_jin10")

_LIST_URL = "https://flash-api.jin10.com/get_flash_list"
# 备用域 (2026-11-23): 主端点 403 "Access denied" 后回落; 无分页, 单请求最新约 50 条.
_FALLBACK_URL = "https://www.jin10.com/flash_newest.js"
_HEADERS = {
    # 完整浏览器 UA (原 "Mozilla/5.0" 过简; 403 主因是 x-app-id 失效, UA 升级属纵深
    # 防御不保证单独生效, 真正兜底是备用域).
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "x-app-id": "bVBF4FyRTn5NJF5n",
    "x-version": "1.0.0",
}
_MAX_PAGES = 120
_TITLE_LEN = 60  # 无标题快讯: 正文前 60 字即标题

# 主端点单请求连接级有限重试 (指数退避, 只重试网络异常; 403 属永久拦截不重试,
# 直接回落备用域). 总等待约 0.5 + 1.0 = 1.5s.
_RETRIES = 3
_RETRY_BASE_DELAY = 0.5

# max_time 游标的可达深度 (天) —— 调用侧据此设「目标日必越界」的历史日门.
# 2026-09-13 探针实测: 速率 ~35 页/日 ⇒ _MAX_PAGES=120 ≈ 3.4 天;
# 2 天前完整可取 (81 页 / 1701 条 / 34.9s), 3 天临界、≥4 天必越界. 取 4 = 「必越界」界.
REACH_DAYS = 4


def _get_primary(sess: Any, params: dict[str, Any]) -> Any:
    """主端点单请求, 连接级有限重试; 耗尽返回 None (调用方回落备用域)."""
    import requests

    for attempt in range(_RETRIES):
        try:
            return sess.get(_LIST_URL, params=params, headers=_HEADERS, timeout=12)
        except requests.RequestException as e:
            if attempt == _RETRIES - 1:
                logger.warning("金十快讯请求失败(重试 %d 次): %s", _RETRIES, e)
                return None
            _time.sleep(_RETRY_BASE_DELAY * (2**attempt))
    return None


def _row_from_item(it: Any, since: _dt.datetime, until: _dt.datetime) -> dict[str, Any] | None:
    """主/备端点通用条目 → raw dict (坏条目/窗口外/空内容返回 None)."""
    if not isinstance(it, dict):
        return None
    t = str(it.get("time") or "")
    ts = _parse_ts(t)
    if ts is None:
        return None
    if not (since <= ts <= until):
        return None
    content = str((it.get("data") or {}).get("content") or "").strip()
    if not content:
        return None
    return {
        "url": f"jin10://{it.get('id', '')}",
        "title": content[:_TITLE_LEN],
        "content": content[:1200],
        "publish_date": ts.date().isoformat(),
        "published_at": ts.isoformat(),  # 分钟级 PIT (采集 SPEC §9.3)
        "symbols": [],
        "author": "金十快讯",
        "important": int(bool(it.get("important"))),
    }


def _strip_flash_newest(text: str) -> Any:
    """剥 "var newest = [...];" 前后缀 → JSON 值 (失败抛 ValueError)."""
    import json as _json

    body = text.strip()
    prefix = "var newest ="
    if body.startswith(prefix):
        body = body[len(prefix) :].lstrip()
    if body.endswith(";"):
        body = body[:-1].rstrip()
    return _json.loads(body)


def _fetch_fallback(sess: Any, since: _dt.datetime, until: _dt.datetime) -> list[dict[str, Any]]:
    """主端点不可用 → 备用域 flash_newest.js (单请求, 无分页, 最新约 50 条).

    网络/解析异常向上抛出交调用方登记 (失败须可区分, 不在此折叠成空);
    坏结构/空内容返回空 (诚实降级, 不编造数据); 返回按发布时间升序.
    """
    r = sess.get(_FALLBACK_URL, headers=_HEADERS, timeout=12)
    if r.status_code != 200:
        logger.warning("金十备用域 HTTP %s", r.status_code)
        return []
    data = _strip_flash_newest(r.text)
    if not isinstance(data, list):
        logger.warning("金十备用域返回非数组: %s", type(data).__name__)
        return []
    rows: list[dict[str, Any]] = []
    for it in data:
        row = _row_from_item(it, since, until)
        if row is not None:
            rows.append(row)
    rows.sort(key=lambda r: r["published_at"])
    return rows


def fetch_flash(
    since: _dt.datetime,
    until: _dt.datetime | None = None,
    *,
    max_pages: int = _MAX_PAGES,
    status: dict[str, bool] | None = None,
) -> list[dict[str, Any]]:
    """金十快讯 [since, until] 窗口拉取 (max_time 向历史翻页).

    单源失败返回空不炸批 (调用方降级); 快讯无独立标题, title 取正文
    前 60 字, url 用平台 id 稳定幂等 (doc_id 去重跨批次复用).
    since/until 接受 naive 或 aware；naive 按中国墙钟解释，aware 换算到中国时区。

    韧性 (2026-11-23): 主端点 403/连接失败后回落备用域 flash_newest.js ——
    只覆盖最新约 50 条 (无历史分页), status["complete"] 保持 False
    (诚实不冒充完整窗口), 数据照常返回供增量批使用.
    """
    import requests

    if status is not None:
        status["complete"] = False
        status["request_ok"] = True
    sess = requests.Session()
    sess.trust_env = False
    # 北京时区 now (显式 tz, 禁止无 tz 的 now(); 时区权威源 tz_utils.CN_TZ)
    until = until or _dt.datetime.now(tz=CN_TZ)
    until = until.astimezone(CN_TZ) if until.tzinfo else until.replace(tzinfo=CN_TZ)
    since = since.astimezone(CN_TZ) if since.tzinfo else since.replace(tzinfo=CN_TZ)
    out: list[dict[str, Any]] = []
    max_time: str | None = None
    malformed = False
    primary_failed = False
    for _page in range(max_pages):
        params: dict[str, Any] = {"channel": "-8200", "vip": "1"}
        if max_time:
            params["max_time"] = max_time
        r = _get_primary(sess, params)
        if r is None:
            if status is not None:
                status["request_ok"] = False
            primary_failed = True
            break
        if r.status_code != 200:
            if status is not None:
                status["request_ok"] = False
            logger.warning("金十快讯 HTTP %s", r.status_code)
            primary_failed = True
            break
        try:
            items = r.json()["data"]
            if not isinstance(items, list):
                raise ValueError("data 不是列表")
        except (ValueError, KeyError, TypeError, AttributeError):
            if status is not None:
                status["request_ok"] = False
            logger.warning("金十快讯返回非 JSON")
            break
        if not items:
            if status is not None:
                status["complete"] = not malformed
            break
        oldest: str | None = None
        for it in items:
            row = _row_from_item(it, since, until)
            t = str((it if isinstance(it, dict) else {}).get("time") or "")
            if row is None:
                # 坏条目/窗口外/空内容逐条跳过; 窗口外仍计 oldest 判翻页停止.
                ts = _parse_ts(t)
                if ts is None:
                    malformed = True
                    continue
                oldest = t if oldest is None else min(oldest, t)
                continue
            oldest = t if oldest is None else min(oldest, t)
            out.append(row)
        if oldest is None:
            break
        if oldest <= since.strftime("%Y-%m-%d %H:%M:%S"):
            if status is not None:
                status["complete"] = not malformed
            break
        max_time = oldest
    if primary_failed:
        # 主端点不可用 → 备用域兜底; 主端点可能已取到部分页, 一并升序返回.
        fb: list[dict[str, Any]] = []
        try:
            fb = _fetch_fallback(sess, since, until)
        except (requests.RequestException, ValueError) as e:
            # 备用域也失败: 不炸批, 只留告警; request_ok 保持 False (失败可区分).
            logger.warning("金十备用域不可用: %s", e)
        if fb and status is not None:
            # 备用域采到数据 → 源仍健康 (request_ok=True), 但 complete 保持 False
            # (无历史分页, 深度受限, 诚实不冒充完整窗口).
            status["request_ok"] = True
        out.extend(fb)
        out.sort(key=lambda r: r["published_at"])
        return out
    out.reverse()  # 时间升序 (处理顺序与发布顺序一致)
    return out


def _parse_ts(t: str) -> _dt.datetime | None:
    """平台时间串 → 中国时区 aware datetime，与查询窗口口径一致。"""
    try:
        return _dt.datetime.strptime(t, "%Y-%m-%d %H:%M:%S").replace(tzinfo=CN_TZ)
    except ValueError:
        logger.debug("金十快讯时间解析失败: %r", t)
        return None


__all__ = ["fetch_flash"]
