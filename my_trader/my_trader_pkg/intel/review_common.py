"""ms/st 泳道 LLM 快审调用共享壳 —— 单一权威 (架构收敛 C-09, SPEC 20260913).

ms/st 原各自一份的 ``_call_review`` (仅 system 提示词与模块常量不同, 骨架逐字
相同) 收敛到本模块; 两泳道保留 ``_call_review`` 薄壳传各自的 preset/角色/指令
常量 (消费点/测试零迁移)。

铁律: 本模块只做「调用-解析-装配」骨架, 禁承载任何泳道独有口径 (提示词、
维度名、角色名一律由调用方传入); LLM 调用参数 (flash / 4096 / 零重试) 为
两泳道既有共同约定, 变更须两泳道回归。
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any, Callable, Sequence

from my_trader_pkg.intel.high_pool import extract_json_obj

logger = logging.getLogger("intel.review_common")


# 逐码结论状态 (失败与空结论分开, MS-N01): 只有 ok 才是模型给出的有效结论。
STATUS_OK = "ok"
STATUS_TRUNCATED = "truncated"  # 输出被 max_tokens 截断 (finish_reason=length 或 JSON 未闭合)
STATUS_UNAVAILABLE = "unavailable"  # 供应商全家失败
STATUS_NO_CREDENTIALS = "no_credentials"  # 进程无评审密钥 (配置问题, 非供应商故障)
STATUS_PARSE_FAILED = "parse_failed"  # 有输出但无合法 verdicts
STATUS_MISSING = "missing"  # 块已成功返回, 但该码未出结论
_TRUNCATED_FINISH = frozenset({"length", "max_tokens"})


@dataclass(frozen=True)
class ReviewOutcome:
    """分块快审结果: 保留合法 verdicts, 并记录每块/每码的未出结论原因."""

    verdicts: dict[str, dict[str, Any]]
    chunk_status: list[str]
    chunk_codes: list[list[str]]
    status_by_code: dict[str, str] = field(default_factory=dict)


def _split_result(raw: Any) -> tuple[str, str | None]:
    """调用函数可返回 str, 或 (text, usage) 以携带模型端 finish_reason."""
    if isinstance(raw, tuple):
        text, usage = raw
        reason = usage.get("finish_reason") if isinstance(usage, dict) else None
        return str(text), reason if isinstance(reason, str) else None
    return str(raw), None


def _looks_truncated(text: str) -> bool:
    """出现 verdicts 起始但花括号未闭合 → 视为被截断 (无 finish_reason 时的兜底)."""
    return '"verdicts"' in text and text.count("{") > text.count("}")


def call_review_detailed(
    packs: list[str],
    *,
    llm_call_fn: Callable[..., Any] | None,
    timeout: float,
    preset_text: str,
    system_intro: str,
    instruction: str,
    role_name: str,
    temperature: float,
    pack_codes: Sequence[str] | None = None,
    chunk_size: int | None = None,
) -> ReviewOutcome:
    """分块快审: 每块独立调用, 逐块保留 finish_reason 与输入身份.

    ``chunk_size`` 为 None 时整批一块 (与 ``call_review`` 原行为一致)。供应商不可用
    时不再对后续块重复调用, 直接标 unavailable/no_credentials; 截断只影响本块,
    其余块的合法结论照常保留。
    """
    import my_trader_pkg.intel.llm as llm

    if chunk_size is not None and chunk_size < 1:
        raise ValueError("chunk_size 必须 >= 1")
    if pack_codes is not None and len(pack_codes) != len(packs):
        raise ValueError("pack_codes 与 packs 长度不一致")

    if llm_call_fn is not None:
        call_fn: Callable[..., Any] = llm_call_fn
    else:

        def call_fn(system: str, user: str, **kw: Any) -> Any:
            return llm.call_usage(
                system,
                user,
                tier="flash",
                max_tokens=4096,
                timeout=timeout,
                temperature=temperature,
                retries=0,
            )

    system = f"{preset_text}\n\n{system_intro}{instruction}"
    step = chunk_size or max(len(packs), 1)
    out: dict[str, dict[str, Any]] = {}
    chunk_status: list[str] = []
    chunk_codes: list[list[str]] = []
    status_by_code: dict[str, str] = {}
    blocked: str | None = None
    for start in range(0, len(packs), step):
        block = packs[start : start + step]
        codes = [str(c) for c in pack_codes[start : start + step]] if pack_codes else []
        status = blocked
        if status is None:
            user = "候选证据包:\n" + "\n".join(block)
            try:
                text, finish = _split_result(call_fn(system=system, user=user))
            except llm.IntelLLMUnavailable as e:
                logger.warning("%s LLM 不可用: %s", role_name, e)
                no_key = llm_call_fn is None and not llm.is_available()
                blocked = STATUS_NO_CREDENTIALS if no_key else STATUS_UNAVAILABLE
                status = blocked
            else:
                parsed = extract_json_obj(text)
                if finish in _TRUNCATED_FINISH or (not parsed and _looks_truncated(text)):
                    logger.warning("%s 输出被截断 (finish_reason=%s)", role_name, finish)
                    status = STATUS_TRUNCATED
                elif not parsed or not isinstance(parsed.get("verdicts"), list):
                    logger.warning("%s 输出解析失败", role_name)
                    status = STATUS_PARSE_FAILED
                else:
                    status = STATUS_OK
                    for v in parsed["verdicts"]:
                        if isinstance(v, dict) and v.get("code"):
                            out[str(v["code"])] = v
        chunk_status.append(status)
        chunk_codes.append(codes)
        for code in codes:
            if status == STATUS_OK:
                status_by_code[code] = STATUS_OK if code in out else STATUS_MISSING
            else:
                status_by_code[code] = status
    return ReviewOutcome(out, chunk_status, chunk_codes, status_by_code)


def call_review(
    packs: list[str],
    *,
    llm_call_fn: Callable[..., str] | None,
    timeout: float,
    preset_text: str,
    system_intro: str,
    instruction: str,
    role_name: str,
    temperature: float,
) -> dict[str, dict[str, Any]]:
    """共享快审壳: 单块调用, 只返回合法 verdicts (失败原因见 ``call_review_detailed``)."""
    return call_review_detailed(
        packs,
        llm_call_fn=llm_call_fn,
        timeout=timeout,
        preset_text=preset_text,
        system_intro=system_intro,
        instruction=instruction,
        role_name=role_name,
        temperature=temperature,
    ).verdicts
