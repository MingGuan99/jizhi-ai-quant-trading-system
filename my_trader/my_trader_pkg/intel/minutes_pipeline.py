"""R1 纪要深读结构化入库闸 (Agent SPEC §7.1/§9.1, #12 已裁决自动化, A3).

机械半边: DSH 会话深读产出的结构化纪要 JSON → 结构闸 + **原文证据闸** →
入 intel 事件链 (documents 表, doc_type=minutes_deepread)。深读本身在 DSH
会话侧 (interactive 轨, ingest_minutes 只做批量轨代码提取)。

原文证据契约 (2026-10-15 补齐; 契约正文 ``docs/纪要深读原文证据契约_20261015.md``)
================================================================================
结构化纪要在进入 documents 前, 必须证明引用确实来自**指定原文**:

① ``source_file`` **必填**。相对路径一律**相对数据根** ``cfg.data_dir``
   (生产 = ``data/intel/``; 即 goal ② 的 ``data/intel/inbox/minutes/x.md``
   写作 ``inbox/minutes/x.md``) 解析, **绝不相对当前工作目录** —— 换 cwd
   不改变解析结果; 绝对路径按原样解析但同样受②的允许范围约束。
② **允许范围** = ``cfg.minutes_inbox_dir`` (``data/intel/inbox/minutes/``,
   goal ② 的唯一合规投喂面)。判据 = 解析后真落点 ``resolve()`` 的包含性,
   复用 ``common/retention_scope.resolve_in_scope`` (``..`` / 绝对路径越界 /
   junction 穿透都在该判据里统一解开), 越界即拒收。
③ **可读性**: 必须是**普通文件**且能读; 不存在 / 是目录 / 打不开 / 超大
   一律整条拒收 (不静默截断后继续校验)。
④ **文本口径** (明确约定, **不做扩大匹配范围的模糊归一化**):
   编码 = ``utf-8-sig`` (UTF-8, 行首可选 BOM 作为编码标记消费), **严格解码**;
   非法字节 ⇒ 拒收 (**不用** ``errors="replace"`` —— 替换会静默改写原文,
   可能凭空造出或抹掉匹配)。换行**原样保留** (不做 CRLF→LF 归一); 不做
   Unicode 归一化 (NFC/NFD)、空白折叠、大小写折叠、全半角转换。引用必须是
   该解码文本的**逐字子串**, 判据唯一实现 = ``intel/evidence_spans.py``。
⑤ **原文身份绑定**: 校验与入库绑**同一次读取** —— 一次 ``read_bytes()`` 的
   字节既用来算 ``sha256`` (身份) 又用来解码出被核文本, 校验后**不重读**;
   落库行携带 ``source_path`` (数据根相对路径) / ``source_sha256`` /
   ``source_bytes`` / ``evidence_span_check``。
⑥ 任一 ``evidence_span`` 不匹配 ⇒ **整条拒收** (不丢掉坏引用后继续接受),
   拒收**不计** accepted / duplicate。逐字引用命中**只证明引用可追溯**,
   **不证明**整条研究结论正确 —— 不得把本闸写成结论正确性证明。

强约束位置: 全部落在**入库边界** ``_ingest_one`` 内 (结构闸 + 原文证据闸 +
身份绑定), 因此直接调用 ingest 也无法绕过; 不依赖会话自报, 也不只写在
goal 文案里。前置闸 ``agent_gate --require-evidence`` 仍只做台账
``evidence_ids`` 存在性检查, **不是**原文逐字校验器 (见该模块 docstring)。

schema (DSH 产出):
{
  "source_file": "inbox/minutes/xxx.md",   # 必填, 数据根相对路径
  "code": "600900",
  "title": "≤40字一句话",
  "direction": "利好|利空|中性",
  "event_kind": "业绩|订单|产能|回购|减持|其他",
  "guidance": {"quarter": "2026Q3", "revenue_yoy": "+15%", "risk_flags": []},
  "evidence_spans": ["原文逐字子串", ...],   # 幻觉防线: 须逐字命中 source_file
  "confidence": 0.0-1.0
}
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import logging
from pathlib import Path
from typing import Any

from my_trader_pkg.common.retention_scope import resolve_in_scope
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.evidence_spans import find_unmatched_spans

logger = logging.getLogger("hx.intel.minutes_pipeline")

_EVENT_KINDS = ("业绩", "订单", "产能", "回购", "减持", "其他")
_DIRECTIONS = ("利好", "利空", "中性")

#: 原文解码口径 (唯一处; 见模块 docstring ④)。
_SOURCE_TEXT_ENCODING = "utf-8-sig"
#: 单份原文读取上限 —— 超限拒收而非截断后校验 (截断会把"引用在后面"误判成幻觉)。
_MAX_SOURCE_BYTES = 16 * 1024 * 1024

# 拒收原因码 (机器可判; 测试直接断言这些稳定串, 不靠文案匹配)。
R_STRUCTURE = "structure_invalid"
R_SOURCE_FILE_MISSING = "source_file_missing"
R_SOURCE_FILE_OUT_OF_SCOPE = "source_file_out_of_scope"
R_SOURCE_FILE_NOT_FOUND = "source_file_not_found"
R_SOURCE_FILE_NOT_A_FILE = "source_file_not_a_file"
R_SOURCE_FILE_UNREADABLE = "source_file_unreadable"
R_SOURCE_FILE_TOO_LARGE = "source_file_too_large"
R_SOURCE_FILE_DECODE_ERROR = "source_file_decode_error"
R_EVIDENCE_SPANS_INVALID = "evidence_spans_invalid"
R_EVIDENCE_SPAN_NOT_IN_SOURCE = "evidence_span_not_in_source"

#: 拒收原因里逐条列举的不匹配引用上限 (防超长消息)。
_MAX_REPORTED_BAD_SPANS = 5
#: 单条引用在拒收原因里的截断长度。
_MAX_SPAN_EXCERPT = 60


def validate_minutes(payload: dict[str, Any]) -> list[str]:
    """结构闸: 返回错误清单 (空 = 通过). 证据链纪律的**结构面**.

    本函数只判「字段存在且形状合法」—— 它**不读原文**, 因此
    ``evidence_spans`` 非空字符串数组 **不等于** 引用已在原文中逐字命中;
    后者由 :func:`verify_source_evidence` 在入库边界强制。
    """
    errs: list[str] = []
    payload_obj: object = payload
    if not isinstance(payload_obj, dict):
        return ["payload 必须是对象"]
    _code = str(payload.get("code") or "").strip()
    if not _code:
        errs.append("code 必填 (6 位代码)")
    elif not (len(_code) == 6 and _code.isdigit()):
        # R2-B7 (B7-6): 弱校验收 5 位/带字母码入 documents —— 结构闸与
        # 自述 schema 对齐 (失败消息本就自称 6 位代码)
        errs.append(f"code 须为 6 位数字裸码, 实得 {_code!r}")
    if not str(payload.get("title") or "").strip():
        errs.append("title 必填")
    if not isinstance(payload.get("source_file"), str) or not payload["source_file"].strip():
        # 2026-10-15 契约: source_file 必填 —— 无原文即无从证明引用来自何处,
        # 缺失时按整条拒收而不是"跳过校验直接入库"。
        errs.append("source_file 必填 (数据根相对路径, 如 inbox/minutes/xxx.md)")
    if payload.get("direction") not in _DIRECTIONS:
        errs.append(f"direction 必须是 {_DIRECTIONS} 之一")
    if payload.get("event_kind") not in _EVENT_KINDS:
        errs.append(f"event_kind 必须是 {_EVENT_KINDS} 之一")
    ev = payload.get("evidence_spans")
    if not isinstance(ev, list) or not ev or not all(isinstance(x, str) and x.strip() for x in ev):
        errs.append("evidence_spans 必须是非空字符串数组 (证据链纪律)")
    conf = payload.get("confidence")
    if not isinstance(conf, (int, float)) or not (0.0 <= float(conf) <= 1.0):
        errs.append("confidence 必须是 [0,1] 数值")
    return errs


def _data_root(cfg: IntelConfig) -> Path:
    """相对 ``source_file`` 的解析基准 = 数据根 (解析后形态, 便于包含性对拍).

    相对 ``data_dir`` 仍按 CWD 归一一次 —— 生产 ``from_env`` 恒给绝对路径;
    无论基准如何, **``source_file`` 自身永不相对 CWD 解析** (契约①)。
    """
    return Path(cfg.data_dir).resolve()


def resolve_source_file(cfg: IntelConfig, source_file: Any) -> tuple[Path | None, str]:
    """按数据根契约解析 ``source_file``: ``(解析后真落点, "")`` 或 ``(None, 拒收码)``.

    顺序 = 必填 → 相对数据根拼接 → 允许范围包含性 → 存在 → 普通文件。
    """
    if not isinstance(source_file, str) or not source_file.strip():
        return None, R_SOURCE_FILE_MISSING
    declared = source_file.strip()
    candidate = Path(declared)
    if not candidate.is_absolute():
        candidate = _data_root(cfg) / candidate
    # 允许范围判据 (唯一实现 = common/retention_scope; 解析失败按越界 fail-closed)
    resolved = resolve_in_scope(candidate, Path(cfg.minutes_inbox_dir).resolve())
    if resolved is None:
        return None, R_SOURCE_FILE_OUT_OF_SCOPE
    if not resolved.exists():
        return None, R_SOURCE_FILE_NOT_FOUND
    if not resolved.is_file():
        return None, R_SOURCE_FILE_NOT_A_FILE
    return resolved, ""


def _excerpt_spans(spans: list[Any]) -> str:
    """把不匹配引用截断成可读片段 (有界, 不打印整段原文外的自由文本)。"""
    shown = [repr(s)[:_MAX_SPAN_EXCERPT] for s in spans[:_MAX_REPORTED_BAD_SPANS]]
    more = len(spans) - len(shown)
    return ", ".join(shown) + (f" (+{more} 条未列出)" if more > 0 else "")


def verify_source_evidence(
    cfg: IntelConfig, payload: dict[str, Any]
) -> tuple[dict[str, Any] | None, list[tuple[str, str]]]:
    """读取原文**一次**, 校验全部 ``evidence_spans`` 逐字命中; 返回 ``(收据, 错误清单)``.

    收据 = ``{path, ref, sha256, bytes, spans_n}``: ``ref`` 是数据根相对路径
    (机器无关、可追溯), ``sha256``/``bytes`` 来自**同一次** ``read_bytes()``
    —— 校验与身份绑定同源, 校验后不重读 (契约⑤)。

    任一步失败 ⇒ 收据 ``None`` + 错误清单 ``[(原因码, 说明), ...]`` = 整条拒收。
    """
    resolved, code = resolve_source_file(cfg, payload.get("source_file"))
    if resolved is None:
        return None, [(code, f"source_file 不可用: {payload.get('source_file')!r}")]
    try:
        size = resolved.stat().st_size
    except OSError as e:
        return None, [(R_SOURCE_FILE_UNREADABLE, f"原文不可读 {resolved}: {e}")]
    if size > _MAX_SOURCE_BYTES:
        return None, [(R_SOURCE_FILE_TOO_LARGE, f"原文 {size} 字节 > 上限 {_MAX_SOURCE_BYTES}")]
    try:
        raw = resolved.read_bytes()
    except OSError as e:
        return None, [(R_SOURCE_FILE_UNREADABLE, f"原文不可读 {resolved}: {e}")]
    if len(raw) > _MAX_SOURCE_BYTES:
        # stat 与实际读到的字节不一致 (并发写入) ⇒ 仍按上述上限判据 fail-closed。
        return None, [
            (R_SOURCE_FILE_TOO_LARGE, f"原文读到 {len(raw)} 字节 > 上限 {_MAX_SOURCE_BYTES}")
        ]
    try:
        text = raw.decode(_SOURCE_TEXT_ENCODING)
    except UnicodeDecodeError as e:
        return None, [(R_SOURCE_FILE_DECODE_ERROR, f"原文非合法 {_SOURCE_TEXT_ENCODING} 字节: {e}")]
    spans = payload.get("evidence_spans")
    if not isinstance(spans, list) or not spans:
        return None, [(R_EVIDENCE_SPANS_INVALID, "evidence_spans 必须是非空数组")]
    unmatched = find_unmatched_spans(spans, text)
    if unmatched:
        return None, [
            (
                R_EVIDENCE_SPAN_NOT_IN_SOURCE,
                f"{len(unmatched)}/{len(spans)} 条引用不在原文中: {_excerpt_spans(unmatched)}",
            )
        ]
    base = _data_root(cfg)
    ref = (
        resolved.relative_to(base).as_posix()
        if resolved.is_relative_to(base)
        else resolved.as_posix()
    )
    return (
        {
            "path": resolved,
            "ref": ref,
            "sha256": hashlib.sha256(raw).hexdigest(),
            "bytes": len(raw),
            "spans_n": len(spans),
        },
        [],
    )


def _stored_extra_json(raw: Any) -> dict[str, Any] | Unknown:
    """库内 ``extra_json`` 文本 → dict; **不可解析/非对象 → Unknown (出声)**。

    读值未知不得折叠成「无摘要」这一确定空值 —— 旧实现 ``except (TypeError,
    ValueError): return None`` 让「库内证据损坏」与「存量行无摘要」在下游
    完全不可区分 (棘轮 ``code_debt_fail_open_returns`` 靶面)。此处返回
    ``Unknown`` 并 warning 出声, 消费方必须显式判未知。
    """
    try:
        parsed = json.loads(raw or "{}")
    except (TypeError, ValueError) as exc:
        logger.warning("库内 extra_json 不可解析 (读值未知, 按无摘要处理): %s", exc)
        return Unknown(f"extra_json unparsable: {exc}")
    if not isinstance(parsed, dict):
        logger.warning("库内 extra_json 非对象 (读值未知, 按无摘要处理): %s", type(parsed).__name__)
        return Unknown(f"extra_json not a mapping: {type(parsed).__name__}")
    return parsed


def _stored_source_changed(cfg: IntelConfig, doc_id: str, fresh_sha256: str) -> bool | None:
    """幂等命中时: 已在库行的原文身份与**本次核验**是否同一摘要.

    ``True`` = 原文已变 (本次 spans 是按新原文核过的, 旧行仍只对旧摘要负责);
    ``False`` = 同一摘要; ``None`` = 无行 / 无摘要 (存量行) —— **不冒充已核验**。

    读值三态: ``extra_json`` **存在但不可解析** = 读值未知 —— 不得折叠成「无摘要」
    这一确定空值 (那会让「库内证据损坏」冒充「存量行」)。未知情形由
    :func:`_stored_extra_json` 返回 :data:`~my_trader_pkg.common.unknown.Unknown`
    并出声记日志, 本条按其出参走 ``None`` (对外语义不变), 只是不再静默。
    """
    from my_trader_pkg.intel.store import read_only_rows

    rows = read_only_rows(cfg.db_path, "SELECT extra_json FROM documents WHERE doc_id=?", (doc_id,))
    if not rows:
        return None
    extra = _stored_extra_json(rows[0]["extra_json"])
    if is_unknown(extra):
        return None
    stored = extra.get("source_sha256") if isinstance(extra, dict) else None
    if not isinstance(stored, str) or not stored:
        return None
    return stored != fresh_sha256


def _ingest_one(cfg: IntelConfig, biz_date: _dt.date, payload: dict[str, Any]) -> dict[str, Any]:
    """单条: 结构闸 → 原文证据闸 → 入 documents (doc_type=minutes_deepread)。

    **强约束在本函数内** —— 直接调用它也无法绕过原文身份与逐字证据校验;
    任一步失败返回 ``status='rejected'`` 且**零写入**。幂等靠 doc_id
    (INSERT OR IGNORE, insert_document 返回 False = 未新增)。
    """
    errs = validate_minutes(payload)
    if errs:
        return {
            "status": "rejected",
            "reasons": [R_STRUCTURE],
            "errors": [f"{R_STRUCTURE}: {e}" for e in errs],
        }
    receipt, verrs = verify_source_evidence(cfg, payload)
    if receipt is None:
        return {
            "status": "rejected",
            "reasons": [code for code, _ in verrs],
            "errors": [f"{code}: {msg}" for code, msg in verrs],
        }

    from my_trader_pkg.intel.store import IntelStore

    source = "minutes_deepread"
    url = f"file://minutes_deepread/{biz_date.isoformat()}/{payload.get('code') or 'x'}"
    # doc_id 幂等键 = source + 日 + 码 (url) + **数据根相对原文路径** + title:
    #  - 只按 (source, 日, 代码) 派生时, 同日同码的两条不同纪要 (如「业绩预增」+
    #    「减持」) 撞同一 doc_id, 第二条被 INSERT OR IGNORE 静默吞掉 (F11);
    #  - 原文身份用**解析后规范路径**而非声明原串: 同一文件的拼写变体
    #    (``inbox/../inbox/minutes/x.md`` 等) 不得各造一行 (同一原文 = 同一键);
    #  - 同一路径 + 同一 title 重放 ⇒ 同一 doc_id ⇒ duplicate (幂等)。
    dedup_key = f"{source}::{url}::{receipt['ref']}::{payload.get('title') or ''}"
    doc_id = f"{source}-{hashlib.sha256(dedup_key.encode()).hexdigest()[:16]}"
    st = IntelStore(cfg.db_path)
    try:
        inserted = st.insert_document(
            {
                "doc_id": doc_id,
                "source": source,
                "url": url,
                "title": str(payload.get("title") or "")[:200],
                "content": json.dumps(payload, ensure_ascii=False, allow_nan=False)[:8000],
                "publish_date": biz_date.isoformat(),
                "symbols": [str(payload.get("code") or "")],
                "event_kind": payload.get("event_kind"),
                "direction": payload.get("direction"),
                "doc_type": "minutes_deepread",
                "extra_json": {
                    "confidence": payload.get("confidence"),
                    "evidence_spans": payload.get("evidence_spans"),
                    "guidance": payload.get("guidance"),
                    "source_file": payload.get("source_file"),
                    # 原文身份 (契约⑤): ref = 数据根相对路径; sha256 = **同一次
                    # 读取**的字节摘要 (校验用的就是这批字节)。
                    "source_path": receipt["ref"],
                    "source_sha256": receipt["sha256"],
                    "source_bytes": receipt["bytes"],
                    # 显式记「做过哪种校验」: 逐字子串命中只证**可追溯**,
                    # 不证结论正确 (契约⑥), 不得把 evidence_spans 非空读成已核验。
                    "evidence_span_check": {
                        "kind": "literal_substring",
                        "source_sha256": receipt["sha256"],
                        "checked_spans": receipt["spans_n"],
                    },
                },
            }
        )
    finally:
        st.close()
    out: dict[str, Any] = {
        "code": payload.get("code"),
        "doc_id": doc_id,
        "status": "inserted" if inserted else "duplicate",
        "source_path": receipt["ref"],
        "source_sha256": receipt["sha256"],
    }
    if not inserted:
        # 幂等命中: 把「原文是否已变」显式带出, 避免"重复"被读成"本次也核过同一原文"。
        out["source_changed"] = _stored_source_changed(cfg, doc_id, str(receipt["sha256"]))
    return out


def ingest_minutes_deepread(
    cfg: IntelConfig, biz_date: _dt.date, payloads: list[dict[str, Any]]
) -> dict[str, Any]:
    """批量入库: 结构闸 + 原文证据闸拦不合规条目, 不入库 (fail-closed)。

    ``rejected`` 条目带稳定 ``reasons`` 码与 ``errors`` 说明; 拒收条目**不进**
    ``accepted``, 因此不会被计成 accepted / duplicate。
    """
    accepted: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    for i, p in enumerate(payloads):
        raw_p: object = p
        if not isinstance(raw_p, dict):
            rejected.append(
                {
                    "index": i,
                    "reasons": [R_STRUCTURE],
                    "errors": [f"{R_STRUCTURE}: payload 必须是对象"],
                }
            )
            continue
        p = raw_p
        r = _ingest_one(cfg, biz_date, p)
        if r.get("status") == "rejected":
            rejected.append(
                {"index": i, "reasons": r.get("reasons", []), "errors": r.get("errors", [])}
            )
            continue
        accepted.append(r)
    return {
        "date": biz_date.isoformat(),
        "accepted_n": len(accepted),
        "rejected_n": len(rejected),
        "accepted": accepted,
        "rejected": rejected,
    }


def _main(argv: list[str] | None = None) -> int:
    """CLI: ingest --date YYYY-MM-DD --file <minutes_deepread.json> (goal 契约引用)."""
    import argparse

    from my_trader_pkg.intel.config import IntelConfig as _Cfg

    parser = argparse.ArgumentParser(prog="minutes_pipeline")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("ingest")
    p.add_argument("--date", required=True, help="业务日 YYYY-MM-DD")
    p.add_argument("--file", required=True, help="minutes_deepread JSON (entries 数组)")
    args = parser.parse_args(argv)
    try:
        payload = json.loads(Path(args.file).read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        print(f"[minutes_pipeline] 输入不可读: {e}")
        return 2
    if isinstance(payload, list):
        entries = payload
    elif isinstance(payload, dict):
        entries = payload.get("entries", [])
    else:
        entries = []
    cfg = _Cfg.from_env()
    result = ingest_minutes_deepread(cfg, _dt.date.fromisoformat(args.date), entries)
    print(
        json.dumps(
            {
                "accepted_n": result["accepted_n"],
                "rejected_n": result["rejected_n"],
                "rejected": result["rejected"],
            },
            ensure_ascii=False,
            allow_nan=False,
        )
    )
    return 0 if result["rejected_n"] == 0 else 1


if __name__ == "__main__":
    import sys as _sys

    _sys.exit(_main())


__all__ = [
    "R_EVIDENCE_SPANS_INVALID",
    "R_EVIDENCE_SPAN_NOT_IN_SOURCE",
    "R_SOURCE_FILE_DECODE_ERROR",
    "R_SOURCE_FILE_MISSING",
    "R_SOURCE_FILE_NOT_A_FILE",
    "R_SOURCE_FILE_NOT_FOUND",
    "R_SOURCE_FILE_OUT_OF_SCOPE",
    "R_SOURCE_FILE_TOO_LARGE",
    "R_SOURCE_FILE_UNREADABLE",
    "ingest_minutes_deepread",
    "resolve_source_file",
    "validate_minutes",
    "verify_source_evidence",
]
