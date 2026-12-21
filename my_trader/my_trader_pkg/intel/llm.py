"""intel LLM 客户端 — 双供应商自动故障转移 (v11 §12.1 裁决 2026-08-19 二次拍板;
2026-08-25 再裁决: 主=DS, 备=glm-5.3).

主=deepseek-chat (openai 兼容端点, 评审凭据控制可用性); 主限额
打满 (429/401/402/403) 自动切换备=glm-5.3 (订阅套餐, anthropic 兼容端点);
月预算 ¥1500 硬顶 (2026-09-08 信息源扩容 SPEC D1 上调, 覆盖归因 L3 增量;
run_batch._llm_escalate 前置检查).

工程纪律 (本机实证坑, v11 附录 D.4):
- 本机系统代理常挂 → Session(trust_env=False) 强制直连;
- 限额类错误 (429/401/402/403) 不重试直接换下一家 —— 重试只会加速烧配额
  (2026-08-19 glm 5 小时限额 429 实证; ds 402 余额不足同类);
- 网络类错误每家内部重试 ≤2, 全家失败抛 IntelLLMUnavailable 供规则版降级.
"""

from __future__ import annotations

import json
import logging
import math
import time
from dataclasses import dataclass, field
from typing import Any

import requests
from my_trader_pkg.common.retry import RetryPolicy
from my_trader_pkg.env_utils import env_str
from my_trader_pkg.intel import review_credentials
from my_trader_pkg.intel.evidence_spans import find_unmatched_spans

ENV_KEY = review_credentials.GLM_KEY_ENV
ENV_BASE_URL = "GLM_BASE_URL"
ENV_MODEL = "GLM_MODEL"
ENV_DS_KEY = review_credentials.DEEPSEEK_KEY_ENV
ENV_DS_BASE_URL = "DEEPSEEK_BASE_URL"
ENV_DS_MODEL = "DEEPSEEK_MODEL"
_DEFAULT_BASE_URL = review_credentials.GLM_OFFICIAL_BASE_URL
_DEFAULT_MODEL = "glm-5.3"
_DEFAULT_DS_BASE_URL = review_credentials.DEEPSEEK_OFFICIAL_ORIGIN
# 默认取 DeepSeek 官方稳定模型名; flash 档具体型号经 DEEPSEEK_MODEL 覆盖
_DEFAULT_DS_MODEL = "deepseek-chat"
_ANTHROPIC_VERSION = "2023-06-01"
logger = logging.getLogger(__name__)

#: 重试退避曲线唯一权威 = ``common.retry.RetryPolicy``（``authority_sources.md``
#: 「自研重试」行：自建 ``2**attempt`` 属重复实现）。参数按**与收敛前逐值相等**口径取：
#: ``base_delay=1.0`` × ``backoff_factor=2.0`` ** (attempt-1) ⇒ ``delay_for_attempt(n+1) == 2**n``。
#: ``jitter=False``：本链是「换家前的最后一次等待」，加抖动会让既有超时预算不可复算。
#: ``max_delay=inf``：权威默认上限 60s 会给既有曲线**加上限**（retries 较大时行为变更），
#: 属需独立裁决的语义变化，本轮显式不设上限以保持等价。
_RETRY_BACKOFF = RetryPolicy(
    base_delay=1.0,
    backoff_factor=2.0,
    max_delay=float("inf"),
    jitter=False,
)


class IntelLLMUnavailable(RuntimeError):
    """LLM 不可用 (缺 key / 全家失败) —— 调用方降级规则版, 不视为故障."""

    def __init__(self, message: str = "", *, partial_usage: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.partial_usage = partial_usage or {}


class _ProviderHTTPError(RuntimeError):
    """仅保存供应商标识和 HTTP 状态码。"""


class _RateLimitedError(_ProviderHTTPError):
    """限额/鉴权类失败 (429/401/402/403): 换下一家, 不重试."""


class _MalformedBodyError(RuntimeError):
    """HTTP 200 但响应体畸形：供应商已计费, usage 必须带出."""

    def __init__(self, message: str, usage: dict[str, Any]) -> None:
        super().__init__(message)
        self.usage = usage


_RATE_LIMIT_STATUS = frozenset({401, 402, 403, 429})


@dataclass(frozen=True)
class _Provider:
    name: str  # 记账 provider 名
    base_url: str
    model: str
    key: str = field(repr=False)
    style: str  # anthropic | openai
    official_endpoint_only: bool = False


def _providers(
    *, deepseek_only: bool = False, raise_on_read_failure: bool = True
) -> list[_Provider]:
    """可用供应商列表 (ds 主, glm 备; key 缺席即不可用; 2026-08-25 裁决)."""
    out: list[_Provider] = []
    errors: list[str] = []
    options = [("deepseek", "ds", _ds_base_url, _ds_model, "openai", _DEFAULT_DS_BASE_URL)]
    if not deepseek_only:
        options.append(("glm", "glm", _base_url, model_name, "anthropic", _DEFAULT_BASE_URL))
    for provider, name, base_url, model, style, official_url in options:
        try:
            credential = review_credentials.resolve_review_credential(provider)
        except review_credentials.ReviewCredentialError as exc:
            errors.append(f"{provider}：{exc}")
            continue
        if credential.key:
            out.append(
                _Provider(
                    name,
                    official_url if credential.official_endpoint_only else base_url(),
                    model(),
                    credential.key,
                    style,
                    credential.official_endpoint_only,
                )
            )
    if errors:
        message = "；".join(errors)
        if not out and raise_on_read_failure:
            raise IntelLLMUnavailable(message)
        logger.warning("%s", message)
    return out


def is_available() -> bool:
    """供规则版判断能否使用评审服务；读取错误在供应商选择时记录。"""
    return bool(_providers(raise_on_read_failure=False))


def _base_url() -> str:
    return env_str(ENV_BASE_URL, "").strip().rstrip("/") or _DEFAULT_BASE_URL


def _ds_base_url() -> str:
    return env_str(ENV_DS_BASE_URL, "").strip().rstrip("/") or _DEFAULT_DS_BASE_URL


def _ds_model() -> str:
    return env_str(ENV_DS_MODEL, "").strip() or _DEFAULT_DS_MODEL


def model_name(tier: str = "flagship") -> str:
    """tier (flash|flagship) → glm 模型名. 订阅套餐裁决: 两档同模型."""
    return env_str(ENV_MODEL, "").strip() or _DEFAULT_MODEL


def _post_once(
    p: _Provider,
    system: str,
    user: str,
    max_tokens: int,
    timeout: float,
    sess: requests.Session,
    temperature: float | None = None,
    reasoning_effort: str | None = None,
    response_format: dict[str, str] | None = None,
    tools: list[dict[str, Any]] | None = None,
    thinking: bool | None = None,
) -> tuple[str, dict[str, Any]]:
    """单供应商单次 HTTP (按 style 分流), 返回 (text, usage). 模块级便于测试注入.

    temperature 非 None 时写入请求体 (0 = 确定性最大化, 供快审一致性;
    端点不支持时由 HTTP 错误路径走故障转移/降级)。
    """
    started = time.monotonic()
    if p.style == "anthropic":
        if tools:
            raise ValueError("联网工具仅支持 DeepSeek Chat Completions")
        url = f"{p.base_url}/v1/messages"
        payload: dict[str, Any] = {
            "model": p.model,
            "max_tokens": max_tokens,
            "system": system,
            "messages": [{"role": "user", "content": user}],
        }
        if temperature is not None:
            payload["temperature"] = temperature
        headers = {
            "x-api-key": p.key,
            "anthropic-version": _ANTHROPIC_VERSION,
            "content-type": "application/json",
        }
    else:  # openai 兼容
        url = f"{p.base_url}/v1/chat/completions"
        payload = {
            "model": p.model,
            "max_tokens": max_tokens,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
        }
        if temperature is not None:
            payload["temperature"] = temperature
        if tools:
            payload["tools"] = tools
        if thinking is not None:
            payload["thinking"] = {"type": "enabled" if thinking else "disabled"}
        headers = {
            "Authorization": f"Bearer {p.key}",
            "content-type": "application/json",
        }
    if reasoning_effort is not None:
        if p.name != "ds" or p.style != "openai" or reasoning_effort not in {"low", "high", "max"}:
            raise ValueError("思考强度仅支持指定 DeepSeek 请求")
        payload["reasoning_effort"] = reasoning_effort
    if response_format is not None:
        if (
            p.name != "ds"
            or p.model != "deepseek-flash"
            or response_format != {"type": "json_object"}
        ):
            raise ValueError("JSON 输出仅支持指定 DeepSeek Flash 请求")
        payload["response_format"] = response_format
    if p.official_endpoint_only:
        resp = sess.post(url, json=payload, headers=headers, timeout=timeout, allow_redirects=False)
    else:
        resp = sess.post(url, json=payload, headers=headers, timeout=timeout)
    if resp.status_code != 200:
        error = f"{p.name} HTTP {resp.status_code}"
        if resp.status_code in _RATE_LIMIT_STATUS:
            raise _RateLimitedError(error)
        raise _ProviderHTTPError(error)
    try:
        data = resp.json()
    except ValueError:
        # 200+非 JSON 体 (供应商错误页): 畸形体的 token 不可解析 (诚实 0 值),
        # 但调用不再以裸 ValueError 逃逸 —— 收敛为 _MalformedBodyError 让
        # call_usage 折算 usage 后走 IntelLLMUnavailable 降级路径 (B3 审计)
        raise _MalformedBodyError(
            f"{p.name} malformed body: non-JSON 200",
            _usage_from_payload(p, {}, started),
        ) from None
    usage = _usage_from_payload(p, data, started)
    usage["response_model"] = data.get("model")
    choices = data.get("choices")
    if isinstance(choices, list) and choices and isinstance(choices[0], dict):
        usage["finish_reason"] = choices[0].get("finish_reason")
    try:
        text = _text_from_payload(p, data)
    except (TypeError, ValueError, KeyError, AttributeError, IndexError):
        raise _MalformedBodyError(f"{p.name} malformed body", usage) from None
    return text, usage


def _usage_from_payload(p: _Provider, data: dict[str, Any], started: float) -> dict[str, Any]:
    """先抠 usage 再解析正文，避免畸形 200 把已计费 token 丢掉."""
    u = data.get("usage") or {}
    if p.style == "anthropic":
        usage: dict[str, Any] = {
            "input_tokens": int(u.get("input_tokens") or 0),
            "output_tokens": int(u.get("output_tokens") or 0),
        }
    else:
        usage = {
            "input_tokens": int(u.get("prompt_tokens") or 0),
            "output_tokens": int(u.get("completion_tokens") or 0),
        }
    usage.update(
        {
            "provider": p.name,
            "model": str(data.get("model") or p.model),
            "latency_ms": int((time.monotonic() - started) * 1000),
        }
    )
    return usage


def _text_from_payload(p: _Provider, data: dict[str, Any]) -> str:
    if p.style == "anthropic":
        blocks = data.get("content", [])
        return "".join(b.get("text", "") for b in blocks if isinstance(b, dict))
    choices = data.get("choices") or [{}]
    return str((choices[0].get("message") or {}).get("content") or "")


def _fold_usage(acc: dict[str, Any], usage: dict[str, Any]) -> None:
    if not usage:
        return
    acc["input_tokens"] = int(acc.get("input_tokens") or 0) + int(usage.get("input_tokens") or 0)
    acc["output_tokens"] = int(acc.get("output_tokens") or 0) + int(usage.get("output_tokens") or 0)
    acc["latency_ms"] = int(acc.get("latency_ms") or 0) + int(usage.get("latency_ms") or 0)
    if usage.get("model"):
        acc["model"] = usage["model"]
    if usage.get("provider"):
        acc["provider"] = usage["provider"]
    # R3-25 修复 (2026-09-14, 三轮审计 S3): 扁平累加器缺 (model → token) 分桶 ——
    # 混合供应商单次 call_usage (A 家畸形 200 计费 + B 家成功) 时, 扁平 token 是
    # 跨供应商合计、model/provider 被末次覆盖, 消费侧 ``insert_cost(model=usage
    # ["model"], prompt_tokens=usage["input_tokens"])`` 把 A+B 的 token 全记到 B
    # 计价档 → 成本归属错标、月预算硬顶低估。此处按 model(计价键)分桶, 供
    # ``record_cost`` 逐档记账。
    by = acc.setdefault("by_model", {})
    nested = usage.get("by_model")
    items: list[tuple[Any, Any]]
    if isinstance(nested, dict) and nested:
        # call_usage 已按供应商折叠到 by_model；这里合并各桶，不能把合计值
        # 再次折叠到最后一个模型。
        items = list(nested.items())
    else:
        model = str(usage.get("model") or acc.get("model") or "")
        items = [(model or "unknown", usage)]
    for key, item in items:
        if not isinstance(item, dict):
            continue
        model = str(item.get("model") or key or "")
        slot = by.setdefault(
            model or "unknown",
            {"model": model, "input_tokens": 0, "output_tokens": 0, "latency_ms": 0},
        )
        slot["input_tokens"] += int(item.get("input_tokens") or 0)
        slot["output_tokens"] += int(item.get("output_tokens") or 0)
        slot["latency_ms"] += int(item.get("latency_ms") or 0)
    extra_calls = usage.get("calls")
    if extra_calls is None:
        acc["calls"] = int(acc.get("calls") or 0) + 1
    else:
        acc["calls"] = int(acc.get("calls") or 0) + int(extra_calls)


def record_cost(
    st: Any,
    usage: dict[str, Any],
    *,
    tier: str,
    cluster_id: str,
    ts: str,
    exit_code: str = "ok",
    default_model: str = "",
) -> None:
    """按 (model) 分桶写 cost_ledger (R3-25, 2026-09-14).

    ``call_usage`` 返回体在跨供应商时, 扁平 token 是合计、``model`` 是末次成功方;
    直接 ``insert_cost(model=usage["model"], prompt_tokens=usage["input_tokens"])``
    会把 A+B 的 token 全记到 B 计价档下。此处按 ``usage["by_model"]`` 逐档记账;
    缺失(单供应商/旧返回体)回落单行(保持原行为)。
    """
    by = usage.get("by_model")
    if not by:
        st.insert_cost(
            model=usage.get("model") or default_model,
            tier=tier,
            cluster_id=cluster_id,
            prompt_tokens=int(usage.get("input_tokens") or 0),
            completion_tokens=int(usage.get("output_tokens") or 0),
            latency_ms=int(usage.get("latency_ms") or 0),
            exit_code=exit_code,
            ts=ts,
        )
        return
    for _model, slot in by.items():
        st.insert_cost(
            model=slot.get("model") or default_model,
            tier=tier,
            cluster_id=cluster_id,
            prompt_tokens=int(slot.get("input_tokens") or 0),
            completion_tokens=int(slot.get("output_tokens") or 0),
            latency_ms=int(slot.get("latency_ms") or 0),
            exit_code=exit_code,
            ts=ts,
        )


def call(
    system: str,
    user: str,
    *,
    tier: str = "flash",
    max_tokens: int = 1024,
    timeout: float = 60.0,
    retries: int = 2,
    temperature: float | None = None,
) -> str:
    """单次调用 (双供应商自动故障转移). 抛 IntelLLMUnavailable 供降级."""
    return call_usage(
        system,
        user,
        tier=tier,
        max_tokens=max_tokens,
        timeout=timeout,
        retries=retries,
        temperature=temperature,
    )[0]


def call_web_tools(
    system: str,
    user: str,
    *,
    max_tokens: int = 1024,
    timeout: float = 90.0,
    retries: int = 1,
    thinking: bool = False,
    temperature: float | None = 0.0,
) -> tuple[str, dict[str, Any]]:
    """DeepSeek 服务端联网工具 (``deepseek_web_search`` + ``deepseek_read_url``).

    模型自行搜索/打开网页，搜索与抓取在服务端完成、不计费，仅模型 Token 计费。
    仅支持 ``deepseek-flash``；返回 (text, usage)。失败抛 ``IntelLLMUnavailable``。
    """
    return call_usage(
        system,
        user,
        tier="flash",
        max_tokens=max_tokens,
        timeout=timeout,
        retries=retries,
        temperature=temperature,
        exact_model="deepseek-flash",
        thinking=thinking,
        tools=[
            {"type": "deepseek_web_search"},
            {"type": "deepseek_read_url"},
        ],
    )


def call_usage(
    system: str,
    user: str,
    *,
    tier: str = "flash",
    max_tokens: int = 1024,
    timeout: float = 60.0,
    retries: int = 2,
    temperature: float | None = None,
    exact_model: str | None = None,
    reasoning_effort: str | None = None,
    response_format: dict[str, str] | None = None,
    tools: list[dict[str, Any]] | None = None,
    thinking: bool | None = None,
) -> tuple[str, dict[str, Any]]:
    """带 usage 的调用: 返回 (text, usage{provider,model,input/output_tokens,latency_ms}).

    供应商顺序 = [ds, glm]; 限额类失败直接换下一家 (不重试), 网络类失败
    每家重试 ≤ retries 次. 全家失败抛 IntelLLMUnavailable.
    畸形 200 的已计费 token 累进返回值 / IntelLLMUnavailable.partial_usage.
    """
    if reasoning_effort is not None and (
        exact_model != "deepseek-flash" or reasoning_effort not in {"low", "high", "max"}
    ):
        raise ValueError("仅指定 DeepSeek Flash 时支持显式思考强度")
    if response_format is not None and (
        exact_model != "deepseek-flash" or response_format != {"type": "json_object"}
    ):
        raise ValueError("JSON 输出仅支持指定 DeepSeek Flash 请求")
    if (tools is not None or thinking is not None) and exact_model != "deepseek-flash":
        raise ValueError("联网工具仅支持指定 DeepSeek Flash 请求")
    providers = _providers(deepseek_only=exact_model is not None)
    if exact_model is not None:
        # 显式模型审核只用指定的 DeepSeek，不允许备用供应商改变签署者。
        from dataclasses import replace

        providers = [replace(p, model=exact_model) for p in providers if p.name == "ds"]
    if not providers:
        raise IntelLLMUnavailable("未配置所需的评审密钥")
    # trust_env=False: 本机代理挂掉时不受 env/注册表代理污染 (附录 D.4 坑);
    # with 块: Session 用后即关 (24h 审计 F4) —— 每次调用新建连接池,
    # 不关会在长命进程接入时累积句柄.
    last_err = ""
    acc: dict[str, Any] = {
        "model": "",
        "provider": "",
        "input_tokens": 0,
        "output_tokens": 0,
        "latency_ms": 0,
        "calls": 0,
    }
    with requests.Session() as sess:
        sess.trust_env = False
        for p in providers:
            for attempt in range(retries + 1):
                try:
                    options: dict[str, Any] = {"temperature": temperature}
                    if reasoning_effort is not None:
                        options["reasoning_effort"] = reasoning_effort
                    if response_format is not None:
                        options["response_format"] = response_format
                    if tools is not None:
                        options["tools"] = tools
                    if thinking is not None:
                        options["thinking"] = thinking
                    text, usage = _post_once(p, system, user, max_tokens, timeout, sess, **options)
                    _fold_usage(acc, usage)
                    if exact_model is not None:
                        from urllib.parse import urlsplit, urlunsplit

                        endpoint = urlsplit(p.base_url)
                        acc["response_model"] = usage.get("response_model")
                        acc["requested_model"] = exact_model
                        acc["provider_base_url"] = urlunsplit(
                            (endpoint.scheme, endpoint.netloc.rsplit("@", 1)[-1], "", "", "")
                        )
                        acc["finish_reason"] = usage.get("finish_reason")
                        if reasoning_effort is not None:
                            acc["reasoning_effort"] = reasoning_effort
                    return text, acc
                except _RateLimitedError as e:
                    last_err = str(e)
                    break  # 换下一家, 不重试
                except _MalformedBodyError as e:
                    last_err = str(e)
                    _fold_usage(acc, e.usage)
                except _ProviderHTTPError as e:
                    last_err = str(e)
                # 网络/HTTP/畸形响应体统一按供应商失败收敛 (重试 → 换家 →
                # IntelLLMUnavailable): content:null 迭代 None (TypeError)、
                # choices 非列表 (KeyError/AttributeError) 等曾逃逸崩
                # horizon_pools 断 D1 链 (#3775 审计 2026-08-21).
                except (
                    requests.RequestException,
                    RuntimeError,
                    TypeError,
                    ValueError,
                    KeyError,
                    AttributeError,
                ) as e:
                    last_err = f"{p.name} {type(e).__name__}"
                if attempt < retries:
                    time.sleep(_RETRY_BACKOFF.delay_for_attempt(attempt + 1))
    raise IntelLLMUnavailable(
        f"LLM 调用失败 (tier={tier}, 全供应商): {last_err}",
        partial_usage=acc,
    )


_L2_SYSTEM = (
    "你是A股情报分类器。对给定的公告/新闻标题与正文摘录判断交易意义。"
    "只输出一个JSON对象, 不要输出任何其他文字。"
)
_L2_DIRECTIONS = frozenset({"利好", "利空", "中性"})
_FALSE_TOKENS = frozenset({"false", "0", "no", "off", "n"})
_TRUE_TOKENS = frozenset({"true", "1", "yes", "on", "y"})


def _parse_json_bool(value: Any, *, default: bool = False) -> bool:
    """解析 LLM JSON 布尔，拒 ``bool("false") is True`` 这类字符串陷阱."""
    if isinstance(value, bool):
        return value
    if value is None:
        return default
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return bool(value)
    token = str(value).strip().lower()
    if token in _FALSE_TOKENS:
        return False
    if token in _TRUE_TOKENS:
        return True
    return default


def classify_l2(
    title: str, content: str = "", *, max_tokens: int = 256, timeout: float = 60.0
) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """L2 粗分类 (v11 附录 A): 返回 (verdict_dict | None, usage).

    verdict_dict: {direction, event_kind, is_noise, confidence}.
    glm 思维链吃输出预算, max_tokens 勿低于 256 (config.llm_max_output).
    usage 恒带出且为重试全程累积 (含解析失败/不可用路径, 月预算记账不因拒收漏记).
    """
    total_usage: dict[str, Any] = {
        "model": "",
        "input_tokens": 0,
        "output_tokens": 0,
        "latency_ms": 0,
        "calls": 0,
    }
    if not is_available():
        return None, total_usage
    user = (
        json.dumps(
            {"title": title[:120], "content_head": content[:300]},
            ensure_ascii=False,
            allow_nan=False,
        )
        + '\n输出格式: {"direction":"利好|利空|中性","event_kind":"≤6字分类",'
        '"is_noise":true|false,"confidence":0.0-1.0}'
    )
    # 重试全程记账 (24h 审计 F5): 解析失败重试发起的调用同样真实消耗配额,
    # 只记最终成功一次会低估 token —— 逐次累加, cost_ledger 以合计为准.
    for _ in range(2):  # 解析失败重试 1 次
        try:
            text, usage = call_usage(
                _L2_SYSTEM,
                user,
                tier="flash",
                max_tokens=max_tokens,
                timeout=timeout,
                temperature=0.0,  # B3: L2 确定性 (temperature=0), 快审一致性
            )
        except IntelLLMUnavailable as e:
            _fold_usage(total_usage, e.partial_usage)
            break  # 不可用: l2=None, 已耗部分仍随 total_usage 带出
        # _fold_usage 统一累加 (2026-09-15 增量审计 ID-2, R3-25 新触发链):
        # 手工平铺丢 by_model 分桶 —— 重试跨供应商时全部 token 记到末次成功
        # model 的计价档 (record_cost 见 by_model 缺失走单行回落)。
        _fold_usage(total_usage, usage)
        parsed = _extract_json(text)
        if parsed is None:
            continue
        direction = str(parsed.get("direction") or "")
        if direction not in _L2_DIRECTIONS:
            continue
        raw_conf = parsed.get("confidence")
        try:
            conf = float(raw_conf) if raw_conf is not None else 0.5
        except (TypeError, ValueError):
            conf = 0.5
        if not math.isfinite(conf):
            conf = 0.0
        return (
            {
                "direction": direction,
                "event_kind": str(parsed.get("event_kind") or "其他")[:12],
                "is_noise": _parse_json_bool(parsed.get("is_noise")),
                "confidence": min(1.0, max(0.0, conf)),
            },
            total_usage,
        )
    return None, total_usage


def extract_json_obj(text: str) -> dict[str, Any] | None:
    """从模型输出中抠出第一个 JSON 对象 (容忍思维链/前后缀噪音).

    用 ``JSONDecoder.raw_decode`` 从每个 ``{`` 尝试，取第一个完整对象。
    禁止 ``find('{')`` + ``rfind('}')`` 贪婪切片：尾部再有 ``{示例}`` 或
    第二段 JSON 时整段 ``loads`` 失败（R4Z3-01）。
    """
    decoder = json.JSONDecoder()
    idx = 0
    while True:
        start = text.find("{", idx)
        if start < 0:
            return None
        try:
            obj, _end = decoder.raw_decode(text, start)
        except json.JSONDecodeError:
            idx = start + 1
            continue
        return obj if isinstance(obj, dict) else None


_extract_json = extract_json_obj  # 保留既有调用与替身注入入口。


_L3_SYSTEM = (
    "你是A股事件深度抽取器。基于给定文本抽取事件结构化信息, 只输出一个"
    "JSON对象, 不要输出其他文字。evidence_spans 必须是输入文本的逐字子串"
    "(会被程序校验, 不匹配即拒收); 实体只允许原文出现的内容。"
)
_L3_VERIFIABILITY = frozenset({"预期型", "兑现型"})
_L3_POOL_TAGS = frozenset({"趋势容量", "小市值情绪", "两可"})


def extract_l3(
    title: str, content: str = "", *, max_tokens: int = 1024, timeout: float = 90.0
) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """L3 旗舰深度抽取 (v4 §3.3 schema + v11 三新字段; 1C-⑦).

    幻觉防御 (代码层机械强制):
    1. evidence_spans 逐字子串校验, 不匹配即拒收重生成 (≤2 次);
    2. 实体白名单由调用方结合原文复核 (本层保证 span 真实);
    3. confidence < 0.6 由调用方标 needs_review.
    返回 (l3, usage): l3 为 None 表示拒收/不可用. usage 恒带出且为重试
    全程累积 (含拒收路径, 月预算记账不因拒收漏记; model 记末次供应商).
    """
    acc: dict[str, Any] = {
        "provider": "",
        "model": "",
        "input_tokens": 0,
        "output_tokens": 0,
        "latency_ms": 0,
    }
    if not is_available():
        return None, acc
    text_full = f"{title}\n{content[:4000]}"
    user = (
        f"文本:\n{text_full}\n\n输出格式: {{"
        '"title_summary":"≤40字事件一句话",'
        '"direction":"利好|利空|中性",'
        '"magnitude":"国家级|行业级|公司级",'
        '"verifiability":"预期型|兑现型",'
        '"expected_duration":"数周|3-10日|1-3日|半天",'
        '"evidence_spans":["原文关键句,≤3条"],'
        '"pool_tag":"趋势容量|小市值情绪|两可",'
        '"mainline_hint":"主线候选或无",'
        '"falsifier":"证伪条件一句话或无",'
        '"confidence":0.0-1.0}'
    )
    for _ in range(3):  # 首次 + 重生成 ≤2
        try:
            text, usage = call_usage(
                _L3_SYSTEM,
                user,
                tier="flagship",
                max_tokens=max_tokens,
                timeout=timeout,
                temperature=0.0,  # B3: L3 确定性 (temperature=0)
            )
        except IntelLLMUnavailable as e:
            _fold_usage(acc, e.partial_usage)
            break  # 不可用: l3=None, 重试已耗部分仍随 acc 带出
        # _fold_usage 统一累加 (2026-09-15 增量审计 ID-2, R3-25 新触发链):
        # 同 classify_l2 —— 手工平铺丢 by_model, 重试链成本归属错标。
        _fold_usage(acc, usage)
        parsed = _extract_json(text)
        if parsed is None:
            continue
        spans = parsed.get("evidence_spans")
        if not isinstance(spans, list) or not spans:
            continue
        # 硬规则 1: 逐字子串校验 (全部 span 须真实存在于输入)。
        # 判据唯一实现 = intel/evidence_spans (禁同语义双实现, 2026-10-15 收敛;
        # 语义与收敛前逐条等价)。空串 / 纯空白是任意原文的子串（"" in text 恒真；
        # text_full 恒含 "\n"），不得当作有效证据（R4Z2-01）。
        if find_unmatched_spans(spans[:3], text_full):
            continue  # 拒收重生成
        direction = str(parsed.get("direction") or "")
        if direction not in _L2_DIRECTIONS:
            continue
        verif = str(parsed.get("verifiability") or "")
        verif_ok = verif in _L3_VERIFIABILITY
        raw_conf = parsed.get("confidence")
        try:
            conf = float(raw_conf) if raw_conf is not None else 0.0
        except (TypeError, ValueError):
            conf = 0.0
        if not math.isfinite(conf):
            conf = 0.0
        # F-04 (2026-10-03 审计 D12-3): verifiability 非法枚举不得默认"预期型" ——
        # scoring.four_q 中预期型 risk=0.85 是高分档, 非法输入 fail-open 抬综合分
        # 顶过入池门槛 (D12-3 实测 composite 0.47→0.515, grade C→B)。改为低分档
        # "兑现型"兜底, 并把 confidence 压到复核线 <0.6 之下 —— 下游
        # run_batch._l3_enrich 按 confidence<0.6 mark_needs_review (低置信深抽
        # 结论永不免检), 同时附显式 needs_review 标记使挂档 payload 自解释。
        if not verif_ok:
            conf = min(conf, 0.5)
        pool_tag = str(parsed.get("pool_tag") or "")
        # pool_tag 非法默认"两可"保持: 消费方 (pool.decay/should_exit) 中"两可"
        # 走 sentiment 快衰减 (0.7) 与更短证据/寿命窗口, 非法输入折向中性档是
        # fail-closed 方向, 不抬高任何打分面。
        return (
            {
                "title_summary": str(parsed.get("title_summary") or "")[:40],
                "direction": direction,
                "magnitude": str(parsed.get("magnitude") or "公司级"),
                "verifiability": verif if verif_ok else "兑现型",
                "expected_duration": str(parsed.get("expected_duration") or ""),
                "evidence_spans": [s for s in spans[:3] if isinstance(s, str)],
                "pool_tag": pool_tag if pool_tag in _L3_POOL_TAGS else "两可",
                "mainline_hint": str(parsed.get("mainline_hint") or "无")[:24],
                "falsifier": str(parsed.get("falsifier") or "无")[:60],
                "confidence": min(1.0, max(0.0, conf)),
                "needs_review": not verif_ok,
            },
            acc,
        )
    return None, acc


__all__ = [
    "IntelLLMUnavailable",
    "call",
    "call_usage",
    "call_web_tools",
    "classify_l2",
    "extract_l3",
    "is_available",
    "model_name",
]
