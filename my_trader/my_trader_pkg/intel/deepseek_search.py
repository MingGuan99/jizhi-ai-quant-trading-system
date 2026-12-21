"""DeepSeek 官方网页搜索/抓取 API 适配器（2026-12-09 题材雷达 AI 增强）.

接口（官方文档 https://api-docs.deepseek.com/zh-cn/api/search/ 、/api/fetch/）:
- ``POST /v1/tools/search``：按 query 搜索，返回 ``results[]``
  （title/url/snippet/summary/content/site_name/date/authority/rerank_score）；
- ``POST /v1/tools/fetch``：抓取单页，返回 ``{title, content(Markdown)}``。

鉴权与 DeepSeek Chat API 相同（Bearer）；Base URL ``https://api.deepseek.com``。
计费按成功请求次数（¥5/1,000 次，仅 200 且有结果计费），QPS Search 100/s、Fetch 25/s。
本模块**只读**：不发交易、不写库；失败抛 ``DeepSeekSearchError`` 由调用方降级。
"""

from __future__ import annotations

import logging
import time
from typing import Any

import requests

from my_trader_pkg.intel import review_credentials

logger = logging.getLogger("intel.deepseek_search")

_BASE_URL = review_credentials.DEEPSEEK_OFFICIAL_ORIGIN
_SEARCH_PATH = "/v1/tools/search"
_FETCH_PATH = "/v1/tools/fetch"
#: 官方建议：408/429/5xx 等待后重试；402 充值；其余 4xx 不重试。
_RETRY_STATUS = frozenset({408, 429, 500, 502, 503, 504})
_MAX_QUERY = 128
_MAX_COUNT = 50


class DeepSeekSearchError(RuntimeError):
    """搜索/抓取不可用或返回不可用结果（调用方降级，不视为崩溃）。"""

    def __init__(self, message: str, *, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


def _api_key() -> str:
    try:
        credential = review_credentials.resolve_review_credential("deepseek")
    except review_credentials.ReviewCredentialError as exc:
        raise DeepSeekSearchError(f"DeepSeek 凭据不可用: {exc}") from exc
    if not credential.key:
        raise DeepSeekSearchError("未配置 DeepSeek API Key")
    return credential.key


def _post(path: str, payload: dict[str, Any], *, timeout: float, retries: int) -> dict[str, Any]:
    key = _api_key()
    headers = {
        "Authorization": f"Bearer {key}",
        "Content-Type": "application/json",
    }
    last_error = ""
    with requests.Session() as sess:
        sess.trust_env = False
        for attempt in range(retries + 1):
            try:
                resp = sess.post(
                    f"{_BASE_URL}{path}", json=payload, headers=headers, timeout=timeout
                )
            except requests.RequestException as exc:
                last_error = f"{type(exc).__name__}: {exc}"
                if attempt < retries:
                    time.sleep(1.0 + attempt)
                    continue
                raise DeepSeekSearchError(f"DeepSeek {path} 网络失败: {last_error}") from exc
            if resp.status_code == 200:
                try:
                    data = resp.json()
                except ValueError as exc:
                    raise DeepSeekSearchError(f"DeepSeek {path} 非 JSON 响应") from exc
                if not isinstance(data, dict):
                    raise DeepSeekSearchError(f"DeepSeek {path} 响应不是对象")
                return data
            body = ""
            try:
                body = str((resp.json().get("error") or {}).get("message") or "")[:200]
            except ValueError:
                body = resp.text[:200]
            last_error = f"HTTP {resp.status_code}: {body}"
            if resp.status_code in _RETRY_STATUS and attempt < retries:
                time.sleep(1.0 + attempt)
                continue
            raise DeepSeekSearchError(
                f"DeepSeek {path} 失败 ({last_error})", status=resp.status_code
            )
    raise DeepSeekSearchError(f"DeepSeek {path} 失败: {last_error}")


def search(
    query: str,
    *,
    count: int = 10,
    need_content: bool = False,
    timeout: float = 15.0,
    retries: int = 1,
) -> list[dict[str, Any]]:
    """网页搜索 → ``results`` 列表（原始字段保留；空数组表示无结果）。"""
    text = str(query or "").strip()
    if not text or len(text) > _MAX_QUERY:
        raise ValueError(f"query 须为 1~{_MAX_QUERY} 字符")
    n = max(1, min(int(count), _MAX_COUNT))
    data = _post(
        _SEARCH_PATH,
        {"query": text, "count": n, "need_content": bool(need_content)},
        timeout=timeout,
        retries=retries,
    )
    results = data.get("results")
    if not isinstance(results, list):
        return []
    return [row for row in results if isinstance(row, dict)]


def fetch(url: str, *, timeout: float = 20.0, retries: int = 1) -> dict[str, str]:
    """抓取单页 → ``{title, content}``；失败抛 ``DeepSeekSearchError``。"""
    target = str(url or "").strip()
    if not target.startswith(("http://", "https://")):
        raise ValueError("url 须为 http(s) 地址")
    data = _post(_FETCH_PATH, {"url": target}, timeout=timeout, retries=retries)
    return {
        "title": str(data.get("title") or ""),
        "content": str(data.get("content") or ""),
    }


__all__ = ["DeepSeekSearchError", "fetch", "search"]
