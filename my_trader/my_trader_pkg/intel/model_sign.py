"""模型签署公共边界 (2026-12-07 用户裁决: 第二签默认模型, 人工可选).

ms / lt / mt / bc 的模型签署共用本模块的唯一「调用 + 实际模型核验」实现
(:func:`call_verified`); st 第二签要在核验失败时保留完整响应留痕, 自行调用后
经 :func:`verify_usage` 复用同一核验。各泳道只负责证据装配、结果结构校验与落库,
禁止在泳道内再写一份核验逻辑 (``authority_sources.md`` 禁同语义双实现)。

纪律:
- 只用官方 ``deepseek-flash`` (官方型号映射 DeepSeek-V4.1-Flash), 校验
  provider / 实际型号 / 结束原因; 不符即抛 ``ModelInvalid``, 调用方落 pending,
  不得切备用供应商或其他型号冒充完成;
- 网络/无密钥/供应商拒绝 → ``ModelUnavailable``, 调用方落 pending, 不默认批准;
- 请求/响应摘要随 usage 返回, 供签署收据追溯。
"""

from __future__ import annotations

import hashlib
import json
from typing import Any, Mapping

#: 签署唯一模型 (用户裁决 2026-12-07)
MODEL = "deepseek-flash"
MODEL_VERSIONS = frozenset({"deepseek-flash", "deepseek-v4.1-flash", "deepseek-v4.1-flash-1017"})


class ModelUnavailable(RuntimeError):
    """模型不可用 (缺密钥/网络/供应商拒绝)。"""


class ModelInvalid(RuntimeError):
    """模型响应不可核验 (实际型号不符/未正常结束/结构非法)。"""


class ModelTruncated(ModelInvalid):
    """供应商与型号已核验, 但输出因长度上限被截断 (``finish_reason == "length"``)。

    仍是 :class:`ModelInvalid` (调用方默认落 pending); 单列子类只为让「截断后拆批
    重试」的调用方 (bc 第一签) 能与型号不符区分。
    """


def verify_usage(usage: Mapping[str, Any]) -> None:
    """核验实际供应商 / 实际型号 / 结束原因; 不符抛 ``ModelInvalid`` (唯一实现)。"""
    if (
        usage.get("provider") != "ds"
        or str(usage.get("response_model") or "").lower() not in MODEL_VERSIONS
    ):
        raise ModelInvalid("实际模型未核验或响应未正常结束")
    if usage.get("finish_reason") == "length":
        raise ModelTruncated("实际模型未核验或响应未正常结束")
    if usage.get("finish_reason") != "stop":
        raise ModelInvalid("实际模型未核验或响应未正常结束")


def parse_json(raw: str) -> Any:
    """解析模型输出 (允许 ```json 围栏, 其余按非法处理)。"""
    text = raw.strip()
    if text.startswith("```"):
        text = text.split("```", 2)[1] if text.count("```") >= 2 else text
        text = text.removeprefix("json").strip()
    return json.loads(text)


def call_verified(
    system: str,
    user: str,
    *,
    timeout: float,
    max_tokens: int = 4096,
    temperature: float = 0.0,
    model: str = MODEL,
) -> tuple[str, dict[str, Any]]:
    """调用官方 flash 模型并核验实际模型; 失败抛受控异常。

    ``model`` 只决定请求的型号 (缺省即签署唯一模型); 无论请求什么, 实际响应型号
    都必须落在 :data:`MODEL_VERSIONS` 内, 否则抛 ``ModelInvalid``。
    """
    from my_trader_pkg.intel.llm import IntelLLMUnavailable, call_usage

    try:
        text, usage = call_usage(
            system,
            user,
            tier="flash",
            max_tokens=max_tokens,
            timeout=timeout,
            retries=0,
            temperature=temperature,
            exact_model=model,
            reasoning_effort="low",
        )
    except IntelLLMUnavailable as exc:
        raise ModelUnavailable(str(exc)) from exc
    verify_usage(usage)
    usage["input_sha256"] = hashlib.sha256(
        json.dumps(
            {"system": system, "user": user},
            ensure_ascii=False,
            sort_keys=True,
            allow_nan=False,
        ).encode("utf-8")
    ).hexdigest()
    return text, usage


__all__ = [
    "MODEL",
    "MODEL_VERSIONS",
    "ModelInvalid",
    "ModelTruncated",
    "ModelUnavailable",
    "call_verified",
    "parse_json",
    "verify_usage",
]
