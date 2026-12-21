"""长线池六维证据链 (SPEC 20260908 §5.3; 审计 REQ-L-010).

「结论必须挂工具调用 ID」的机械半边, **复用 mid_pool_gate 的 ID 口径**
(``TOOL_ID_RE``, 不复制正则, 见 §5.3「沿用 mid_pool_gate 机制」)。

与 mid_pool_gate 的差别在**可溯源**: 真实调用必须携带 ``trace``
(provider/model/文本哈希, 或工具名 + 参数摘要 + 业务日)。本地编造一个
``call_xxx`` 而没有 trace 的, ``record_evidence`` 直接拒绝 —— 这正是
REQ-L-010 指出的缺口（原实现 ``_evidence_id()`` 生成
``call_rule_lt_review_<code>`` 形态的本地 ID、零真实工具调用）。

证据强度分档, 逐维标注, 不把「读了数据行」冒充「深度核验」:

- ``llm_verdict``  : 一次真实 LLM 调用 (provider/model/输出文本哈希可回溯)
- ``data_snapshot``: 真实数据源读取 (模块.函数 + 参数摘要 + 业务日)
- ``missing``      : 该维无任何证据 → 禁止编造结论, 由调用方标 needs_review
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import re
from typing import Any

# ID 口径唯一权威在 mid_pool_gate (mcp__/toolu_/call_ 三形态); 本模块不复制正则
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.intel.mid_pool_gate import TOOL_ID_RE

# 长线六维 (SPEC §5.3: 既有四维 + fundamental/valuation)
DIMS6 = ("purity", "landmine", "technical", "sentiment", "fundamental", "valuation")

# 证据来源与强度 (受控枚举; 新增值走评审)
SOURCES = ("llm", "data", "mcp", "agent")
STRENGTH_LLM = "llm_verdict"
STRENGTH_DATA = "data_snapshot"
STRENGTH_MISSING = "missing"
STRENGTHS = (STRENGTH_LLM, STRENGTH_DATA, STRENGTH_MISSING)

_SLUG_RE = re.compile(r"[^A-Za-z0-9]+")


def _slug(text: str, *, max_len: int = 24) -> str:
    out = _SLUG_RE.sub("", str(text or ""))
    return out[:max_len] or "x"


def _digest(*parts: str) -> str:
    canon = "\x1f".join(str(p or "") for p in parts)
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()


def make_llm_evidence_id(*, provider: str, model: str, text: str) -> str:
    """真实 LLM 调用的证据 ID: ``call_lt6dim_<provider>_<输出文本哈希12>``。

    哈希对象是**模型输出文本** —— 同一调用可凭文本复算哈希复核, 而本地
    编造的 ID 无法给出这个自证 (provider/model/tokens/latency 另存于 trace)。
    """
    return f"call_lt6dim_{_slug(provider, max_len=10)}_{_digest(model, text)[:12]}"


def make_data_evidence_id(*, source: str, args_digest: str) -> str:
    """真实数据源读取的证据 ID: ``call_ltsrc_<哈希12>`` (源+参数摘要可复算)。"""
    return f"call_ltsrc_{_digest(source, args_digest)[:12]}"


def record_evidence(
    evidence_id: str,
    *,
    dim: str,
    tool: str,
    source: str,
    claim: str,
    trace: str,
    strength: str,
    ts: _dt.datetime | None = None,
) -> dict[str, Any]:
    """登记一条证据引用; 任何一项不成立即抛 ``ValueError`` (拒绝编造)。

    ``trace`` 是硬要求: 无溯源信息的 ID 与本地编造无法区分, 一律拒收。
    """
    if dim not in DIMS6:
        raise ValueError(f"证据维度非法: {dim!r} (须 ∈ {DIMS6})")
    if source not in SOURCES:
        raise ValueError(f"证据来源非法: {source!r} (须 ∈ {SOURCES})")
    if strength not in (STRENGTH_LLM, STRENGTH_DATA):
        raise ValueError(f"证据强度非法: {strength!r} (missing 不登记, 直接空)")
    if not str(trace).strip():
        raise ValueError(
            f"证据 {evidence_id!r} 缺调用溯源 (trace) —— 无溯源的 ID 与本地编造无法区分, 拒收"
        )
    if not TOOL_ID_RE.search(str(evidence_id)):
        raise ValueError(f"证据 ID 形态非法: {evidence_id!r} (须匹配 mid_pool_gate TOOL_ID_RE)")
    moment = ts or _project_as_cn(_dt.datetime.now(tz=_dt.UTC))
    return {
        "evidence_id": str(evidence_id),
        "dim": dim,
        "tool": str(tool),
        "source": source,
        "claim": str(claim),
        "trace": str(trace),
        "strength": strength,
        "ts": moment.isoformat(),
    }


def render_evidence(ref: dict[str, Any]) -> str:
    """评审 skill 证据链行格式: ``[tool_call_id] 工具名 参数摘要 → 结论``。"""
    return f"[{ref['evidence_id']}] {ref['tool']} {ref['trace']} → {ref['claim']}"


def build_dim_evidence(
    refs: list[dict[str, Any]], *, dims: tuple[str, ...] = DIMS6
) -> tuple[dict[str, list[str]], dict[str, str]]:
    """按维归并 → (渲染后的证据行, 逐维强度)。

    强度取该维最强证据 (llm_verdict > data_snapshot > missing); 无证据维度
    显式 ``missing`` (调用方据此保持 needs_review, 不得凭结论冒充证据)。
    """
    order = {STRENGTH_LLM: 2, STRENGTH_DATA: 1, STRENGTH_MISSING: 0}
    by_dim: dict[str, list[str]] = {d: [] for d in dims}
    strength: dict[str, str] = {d: STRENGTH_MISSING for d in dims}
    for ref in refs:
        d = str(ref.get("dim") or "")
        if d not in by_dim:
            continue
        by_dim[d].append(render_evidence(ref))
        if order[str(ref.get("strength"))] > order[strength[d]]:
            strength[d] = str(ref["strength"])
    return by_dim, strength


def validate_chain(by_dim: dict[str, list[str]], strength: dict[str, str]) -> list[str]:
    """机械校验: 有结论的维度必须挂合法工具 ID, 无证据的维度必须显式 missing。

    返回违规清单 (空 = 通过)。用于产物落盘前自检与测试钉子。
    """
    violations: list[str] = []
    for dim in DIMS6:
        st = strength.get(dim)
        rows = by_dim.get(dim) or []
        if st is None:
            violations.append(f"{dim}: 未标注证据强度")
            continue
        if st == STRENGTH_MISSING:
            if rows:
                violations.append(f"{dim}: 标注 missing 却有证据行 (状态与内容矛盾)")
            continue
        if not rows:
            violations.append(f"{dim}: 强度 {st} 但无证据行")
            continue
        if not TOOL_ID_RE.search(rows[0]):
            violations.append(f"{dim}: 证据首行无工具调用 ID: {rows[0][:80]!r}")
    return violations


__all__ = [
    "DIMS6",
    "SOURCES",
    "STRENGTHS",
    "STRENGTH_DATA",
    "STRENGTH_LLM",
    "STRENGTH_MISSING",
    "build_dim_evidence",
    "make_data_evidence_id",
    "make_llm_evidence_id",
    "record_evidence",
    "render_evidence",
    "validate_chain",
]
