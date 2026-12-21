"""共享 HTTP 客户端 — 知识层真实抓取器专用 (Sprint 3-C, 2026-05-20).

为什么单独一个模块
==================
三个直连 fetcher (巨潮 / 东财 / 财联社) 共用同一套「礼貌抓取」策略:
统一 User-Agent、请求间最小间隔限速、对瞬时故障 (连接错误 / 超时 / 5xx /
429 / JSON 解析失败) 做指数退避重试. 抽出来既避免三处重复, 也便于单测
集中用 ``httpx.MockTransport`` 注入样例响应 — CI 完全离线.

红线 R1
=======
本模块只依赖 ``httpx`` + 标准库, 不 import 任何 HFT 域模块.
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Any, Self

import httpx
from my_trader_pkg.common.retry import RetryPolicy

logger = logging.getLogger("knowledge.fetchers.http")

# 礼貌抓取默认参数
_DEFAULT_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)
_DEFAULT_TIMEOUT = 20.0
_DEFAULT_MIN_INTERVAL = 0.3  # 同一 client 相邻两次请求的最小间隔 (秒)
_DEFAULT_RETRIES = 3
_DEFAULT_BACKOFF_BASE = 0.5  # 退避基数: 第 n 次失败后睡 base * 2**(n-1)
# 这些状态码代表"瞬时故障", 值得重试; 其余 4xx (404/403...) 立即抛, 不重试
_RETRY_STATUS = frozenset({429, 500, 502, 503, 504})


class PoliteHttpClient:
    """面向公开数据站点的「礼貌」HTTP 客户端: 限速 + 退避重试 + JSON 解析.

    Parameters
    ----------
    user_agent : str
        统一 UA 头.
    timeout : float
        单请求超时秒数.
    min_interval : float
        相邻两次请求最小间隔 — 简单令牌式限速, 尊重站点负载.
    retries : int
        瞬时故障最大尝试次数 (含首次).
    backoff_base : float
        指数退避基数.
    extra_retry_status : frozenset[int], optional
        在默认可重试状态码之外追加的状态码 —— 如巨潮偶发以 404 作软限流信号.
    client : httpx.Client, optional
        注入自定义 client — 单测传 ``httpx.Client(transport=httpx.MockTransport(...))``
        即可完全离线测试, CI 不打真实网络.
    """

    def __init__(
        self,
        *,
        user_agent: str = _DEFAULT_UA,
        timeout: float = _DEFAULT_TIMEOUT,
        min_interval: float = _DEFAULT_MIN_INTERVAL,
        retries: int = _DEFAULT_RETRIES,
        backoff_base: float = _DEFAULT_BACKOFF_BASE,
        extra_retry_status: frozenset[int] | None = None,
        client: httpx.Client | None = None,
    ) -> None:
        self._timeout = timeout
        self._min_interval = max(0.0, min_interval)
        self._retries = max(1, retries)
        self._backoff_base = max(0.0, backoff_base)
        # 退避计算委托 common.retry.RetryPolicy (统一指数退避 + jitter, 避免多通
        # 道同时重连惊群). base_delay/backoff_factor=2 与原手写公式
        # base * 2**(attempt-1) 数值等价, 额外启用 jitter (0-50%) 修补原实现
        # 无抖动的缺陷; max_delay 取默认 60s 远大于实际产生的退避, 不触发.
        self._retry_policy = RetryPolicy(
            base_delay=self._backoff_base,
            backoff_factor=2.0,
            jitter=True,
        )
        # 默认可重试状态码 + 调用方追加的 (如巨潮偶发拿 404 当软限流信号).
        self._retry_status = _RETRY_STATUS | (extra_retry_status or frozenset())
        self._headers = {"User-Agent": user_agent}
        self._client = client or httpx.Client(timeout=timeout, follow_redirects=True)
        self._owns_client = client is None
        self._lock = threading.Lock()
        self._last_request_ts = 0.0

    # ── 限速 ──────────────────────────────────────────────────────────────
    def _throttle(self) -> None:
        """阻塞到距上次请求 >= min_interval, 保证不过快打站点."""
        with self._lock:
            wait = self._min_interval - (time.monotonic() - self._last_request_ts)
            if wait > 0:
                time.sleep(wait)
            self._last_request_ts = time.monotonic()

    # ── 核心请求 ──────────────────────────────────────────────────────────
    def request_json(
        self,
        method: str,
        url: str,
        *,
        params: dict | None = None,
        data: dict | None = None,
        headers: dict | None = None,
    ) -> Any:
        """发请求并解析 JSON. 瞬时故障按指数退避重试; 重试用尽抛最后一次异常.

        不可重试的错误 (404 / 403 等非 ``_RETRY_STATUS`` 的 4xx/5xx) 立即抛出.
        """
        merged = {**self._headers, **(headers or {})}
        last_exc: Exception | None = None
        for attempt in range(1, self._retries + 1):
            self._throttle()
            retryable: Exception | None = None
            try:
                resp = self._client.request(method, url, params=params, data=data, headers=merged)
            except httpx.TransportError as e:
                # 连接 / 超时 / 读写错误 — 瞬时, 可重试
                retryable = e
            else:
                if resp.status_code in self._retry_status:
                    retryable = httpx.HTTPStatusError(
                        f"可重试状态码 {resp.status_code}",
                        request=resp.request,
                        response=resp,
                    )
                else:
                    # 非可重试的 4xx/5xx → raise_for_status 立即抛, 不浪费重试
                    resp.raise_for_status()
                    try:
                        return resp.json()
                    except ValueError as e:
                        # JSON 坏 — 可能是反爬中间页 / 限流软墙, 值得重试
                        retryable = e
            last_exc = retryable
            if attempt >= self._retries:
                break
            backoff = self._retry_policy.delay_for_attempt(attempt)
            # H-117 修复：429 时读取 Retry-After 并取 max(backoff, retry_after)——
            # 固定指数退避（0.5/1s）忽略服务端指示，被限流站点要求 30s 时
            # 1.5s 后即再打，加速封禁。
            # 2026-08-17 审计补漏：Retry-After 值同样受 max_delay 封顶——此前
            # `max(backoff, retry_after)` 绕过 RetryPolicy 的 min(delay, max_delay)
            # 封顶，服务端发 Retry-After: 3600 时单次 sleep 1 小时，3 次重试
            # 最多 3 小时，且该路径跑在 KG/AI 同步 ingest 链路上会挂死整条。
            if isinstance(retryable, httpx.HTTPStatusError):
                ra = retryable.response.headers.get("Retry-After", "")
                if ra:
                    try:
                        retry_after = float(ra)
                    except ValueError:
                        try:
                            from email.utils import parsedate_to_datetime

                            dt = parsedate_to_datetime(ra)
                            retry_after = max(0.0, (dt.timestamp() - time.time()))
                        except (ValueError, TypeError, OSError):
                            retry_after = 0.0
                    backoff = max(backoff, min(retry_after, self._retry_policy.max_delay))
            logger.warning(
                "请求 %s 第 %d/%d 次失败 (%s), %.1fs 后重试",
                url,
                attempt,
                self._retries,
                retryable,
                backoff,
            )
            time.sleep(backoff)
        if last_exc is not None:
            raise last_exc
        raise RuntimeError(f"请求失败且无异常记录: {url}")  # pragma: no cover - 防御

    def get_json(self, url: str, **kw: Any) -> Any:
        return self.request_json("GET", url, **kw)

    def post_json(self, url: str, **kw: Any) -> Any:
        return self.request_json("POST", url, **kw)

    # ── 生命周期 ──────────────────────────────────────────────────────────
    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


__all__ = ["PoliteHttpClient"]
