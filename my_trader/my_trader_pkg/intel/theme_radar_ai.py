"""题材雷达 AI 搜索增强（可选，2026-12-09）.

两种模式（均只产线索，不作权威）:
1. **直接搜索模式（默认）**: DeepSeek ``/v1/tools/search`` 检索 + ``intel.llm`` 抽取；
   每条候选成分必须带检索结果中真实存在的 URL。
2. **联网工具模式（``MT_AI_WEB_TOOL=1``）**: 用 DeepSeek 服务端工具
   ``deepseek_web_search``/``deepseek_read_url``，模型自搜自读，仅模型 Token 计费；
   候选成分 URL 由模型输出，只校验 http(s) 形态，最终仍标 ``verified=0`` 待人工复核。

开关: ``MT_AI_SEARCH_ENABLED``（默认关；缺 key/失败均静默降级）；
      ``MT_AI_WEB_TOOL``（默认关，仅在 AI 开启时生效）。
"""

from __future__ import annotations

import json
import logging
from typing import Any, Callable

from my_trader_pkg.env_utils import env_str_raw
from my_trader_pkg.intel import deepseek_search, llm
from my_trader_pkg.intel.chain_map import norm_code

logger = logging.getLogger("intel.theme_radar_ai")

_SYSTEM = (
    "你是A股题材研究员。只根据可核实的公开信息提取事实，禁止编造。"
    "输出一个JSON对象，不要输出其它文字。"
)
_TRUE = frozenset({"1", "true", "yes", "on"})
#: 外部检索/模型调用的可降级异常面（网络/解析/限额/类型）。
_SOFT_ERRORS = (OSError, RuntimeError, ValueError, TypeError, KeyError, ImportError)


def _flag(name: str) -> bool:
    return str(env_str_raw(name) or "").strip().lower() in _TRUE


def is_enabled() -> bool:
    """是否启用 AI 搜索增强（默认关）。"""
    return _flag("MT_AI_SEARCH_ENABLED")


def web_tool_enabled() -> bool:
    """是否使用服务端联网工具（默认关；仅 AI 开启时生效）。"""
    return is_enabled() and _flag("MT_AI_WEB_TOOL")


def _build_query(name: str) -> str:
    return f'"{name}" A股 概念 龙头股 成分股'


def _evidence(results: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for row in results[:5]:
        url = str(row.get("url") or "").strip()
        if not url.startswith(("http://", "https://")):
            continue
        out.append(
            {
                "title": str(row.get("title") or "")[:120],
                "url": url,
                "date": row.get("date"),
                "authority": row.get("authority"),
                "summary": str(row.get("summary") or row.get("snippet") or "")[:800],
            }
        )
    return out


def _parse(text: str, allowed_urls: set[str] | None) -> dict[str, Any] | None:
    parsed = llm.extract_json_obj(text)
    if not isinstance(parsed, dict):
        return None
    members: list[dict[str, Any]] = []
    raw_members = parsed.get("members")
    if isinstance(raw_members, list):
        for item in raw_members:
            if not isinstance(item, dict):
                continue
            code = norm_code(str(item.get("code") or ""))
            url = str(item.get("url") or "").strip()
            if not code or not url.startswith(("http://", "https://")):
                continue
            if allowed_urls is not None and url not in allowed_urls:
                continue
            members.append(
                {
                    "code": code,
                    "name": str(item.get("name") or "")[:40],
                    "reason": str(item.get("reason") or "")[:120],
                    "url": url,
                }
            )
    keywords = [
        str(item)[:24]
        for item in (parsed.get("keywords") or [])
        if isinstance(item, str) and str(item).strip()
    ][:8]
    description = str(parsed.get("description") or "")[:200]
    if not members and not keywords and not description:
        return None
    sources = [{"title": str(item.get("name") or ""), "url": item["url"]} for item in members][:5]
    return {
        "members": members,
        "keywords": keywords,
        "description": description,
        "sources": sources,
    }


def _prompt(concept: str, evidence: list[dict[str, Any]] | None) -> str:
    payload: dict[str, Any] = {"concept": concept}
    if evidence is not None:
        payload["search_results"] = evidence
    return (
        json.dumps(payload, ensure_ascii=False, allow_nan=False) + "\n输出格式: {"
        '"keywords":["≤8个关键词"],"description":"≤200字题材描述",'
        '"members":[{"code":"6位股票代码","name":"股票名","reason":"≤120字依据","url":"可核实URL"}]'
        "}；members 只允许A股，证据不足则给空数组。"
    )


def _extract(
    concept: str, text: str | None, allowed_urls: set[str] | None
) -> dict[str, Any] | None:
    if not text:
        return None
    parsed: dict[str, Any] | None = None
    try:
        parsed = _parse(text, allowed_urls)
    except _SOFT_ERRORS as exc:
        logger.warning("AI 结果解析失败 %s: %s", concept, exc)
    return parsed


def enrich_candidate(
    name: str,
    *,
    search_fn: Callable[..., list[dict[str, Any]]] | None = None,
    llm_fn: Callable[..., str] | None = None,
    web_tool: bool | None = None,
    count: int = 5,
) -> dict[str, Any] | None:
    """检索/联网 + LLM 抽取单个概念；不可用/无有效线索返回 None (fail-soft)."""
    concept = str(name or "").strip()
    if not concept:
        return None
    use_web_tool = web_tool_enabled() if web_tool is None else bool(web_tool)
    if use_web_tool:
        call = llm_fn or llm.call_web_tools
        text_raw: Any = None
        try:
            text_raw = call(
                _SYSTEM,
                _prompt(concept, None),
                max_tokens=900,
                timeout=60.0,
                thinking=False,
            )
        except _SOFT_ERRORS as exc:
            logger.warning("AI 联网工具失败 %s: %s", concept, exc)
        text = text_raw[0] if isinstance(text_raw, tuple) else text_raw
        return _extract(concept, text, None)

    search = search_fn or deepseek_search.search
    results: list[dict[str, Any]] | None = None
    try:
        results = search(_build_query(concept), count=count, need_content=False)
    except _SOFT_ERRORS as exc:
        logger.warning("AI 搜索失败 %s: %s", concept, exc)
    evidence = _evidence(results if isinstance(results, list) else [])
    if not evidence:
        return None
    call = llm_fn or llm.call
    text = None
    try:
        text = call(
            _SYSTEM,
            _prompt(concept, evidence),
            tier="flash",
            max_tokens=900,
            timeout=60.0,
            temperature=0.0,
        )
    except _SOFT_ERRORS as exc:
        logger.warning("AI 抽取失败 %s: %s", concept, exc)
    return _extract(concept, text, {item["url"] for item in evidence})


__all__ = ["enrich_candidate", "is_enabled", "web_tool_enabled"]
