"""WORM 决策审计 — 协议 + 记录 + 链验签 (AI Native Sprint 1-B).

布局
----
每条记录是一行 JSON, 字段如下::

    {
      "seq":       1,                       # 单调递增, 从 1 开始
      "ts_ns":     1748999999123456789,     # time.time_ns(), 写入瞬间
      "payload":   { ... 决策 record ... }, # 已脱敏 (调用方负责)
      "prev_hash": "GENESIS" | "<hex hmac>",# 前一条的 hmac_sig
      "hmac_sig":  "<hex hmac>"             # HMAC over {seq, ts_ns, payload, prev_hash}
    }

链验签
------
:func:`verify_chain` 把整个文件读一遍, 检查三类破坏:

- **hmac_mismatch**  ── 某条记录的 ``hmac_sig`` 与 key 重算结果不一致
                       (单条被原地改写, 例如改了 ``payload``)
- **prev_hash_mismatch** ── 某条 ``prev_hash`` 与前一条的 ``hmac_sig`` 不匹配
                            (中间被删了一条 / 替换 / 重排)
- **non_monotonic** ── ``seq`` 不是严格 +1 (插入 / 删除 / 重排)

任一违规都会触发告警 — 攻击者要篡改任一字段就得**重新签**从那条到末尾的
所有记录, 而签名密钥仅在 WORM writer 进程内可读.

为什么 prev_hash 用 hmac_sig 而不是 sha256
-------------------------------------------
HMAC 已经包含 key, 任意外部观察者无法预测下一条 ``prev_hash`` 应该是什么 —
等价于 sha256+key, 但少一次哈希计算.

R1 守卫
-------
本模块仅 stdlib + ``common.audit.AuditWriter._flock_ex/_un`` (跨平台文件锁,
不导业务模块).
"""

from __future__ import annotations

import hashlib
import hmac
import json
import time
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from typing import Any, Protocol

# 创世记录的 prev_hash 占位符 — 第一条 record 的前驱
GENESIS_PREV_HASH: str = "GENESIS"


# ──────────────────────────────────────────────────────────────────
# 记录与协议
# ──────────────────────────────────────────────────────────────────


@dataclass
class WORMRecord:
    """单条 WORM 决策审计记录.

    Attributes
    ----------
    seq : int
        单调递增的链内序号, 从 1 开始.
    ts_ns : int
        写入瞬间的 ``time.time_ns()``.
    payload : dict
        实际的决策记录 (已脱敏). 通常包含 ``tool_name`` / ``args`` /
        ``success`` / ``trace_id`` / ``caller_role`` 等字段.
    prev_hash : str
        前一条记录的 ``hmac_sig``; 第一条记录为 :data:`GENESIS_PREV_HASH`.
    hmac_sig : str
        本条记录 HMAC-SHA256 的 hex (空串表示未签名 / 密钥缺失).
    """

    seq: int
    ts_ns: int
    payload: dict[str, Any]
    prev_hash: str
    hmac_sig: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": int(self.seq),
            "ts_ns": int(self.ts_ns),
            "payload": dict(self.payload),
            "prev_hash": str(self.prev_hash),
            "hmac_sig": str(self.hmac_sig),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> WORMRecord:
        return cls(
            seq=int(data.get("seq", 0)),
            ts_ns=int(data.get("ts_ns", 0)),
            payload=dict(data.get("payload", {})),
            prev_hash=str(data.get("prev_hash", "")),
            hmac_sig=str(data.get("hmac_sig", "")),
        )


@dataclass
class ChainViolation:
    """链验签发现的一处异常."""

    seq: int
    kind: str  # "hmac_mismatch" | "prev_hash_mismatch" | "non_monotonic" | "parse_error"
    detail: str


class WORMStore(Protocol):
    """WORM 存储抽象 — append-only + 可迭代回放.

    实现方
    ------
    - :class:`common.worm.local.LocalWORMStore` (本地 JSONL + HMAC 链)
    - :class:`common.worm.s3.S3WORMStore` (Sprint 2-B 落地, 暂为 stub)

    线程安全
    --------
    所有实现必须保证 ``append`` 跨线程串行 (内部用锁), 且跨进程通过文件锁
    防 race.
    """

    def append(self, payload: dict[str, Any]) -> WORMRecord:
        """把 ``payload`` 链入 WORM, 返回带链信息的完整记录."""
        ...

    def iter_records(self) -> Iterator[WORMRecord]:
        """按 seq 升序迭代所有已落盘的记录 (用于验签 / 审计回放)."""
        ...

    def latest_seq(self) -> int:
        """返回当前已落盘的最大 seq; 空链返回 0."""
        ...


# ──────────────────────────────────────────────────────────────────
# 规范化与签名
# ──────────────────────────────────────────────────────────────────


def canonical_payload_json(record_dict: dict[str, Any]) -> bytes:
    """对 ``{seq, ts_ns, payload, prev_hash}`` 做规范化序列化用于签名.

    规范要求:
    - 字段顺序固定 (``sort_keys=True``)
    - 中文不转义 (``ensure_ascii=False``)
    - datetime / Path 等回退到 ``str`` (``default=str``)
    """
    body = {
        "seq": int(record_dict.get("seq", 0)),
        "ts_ns": int(record_dict.get("ts_ns", 0)),
        "payload": record_dict.get("payload", {}),
        "prev_hash": str(record_dict.get("prev_hash", "")),
    }
    return json.dumps(
        body, ensure_ascii=False, sort_keys=True, default=str, allow_nan=False
    ).encode("utf-8")


def compute_record_hmac(record_dict: dict[str, Any], key: bytes | None) -> str:
    """计算给定记录字典的 HMAC-SHA256 hex; ``key`` 为 None 时返回空串."""
    if not key:
        return ""
    payload = canonical_payload_json(record_dict)
    return hmac.new(key, payload, hashlib.sha256).hexdigest()


def make_record(
    *,
    seq: int,
    payload: dict[str, Any],
    prev_hash: str,
    key: bytes | None,
    ts_ns: int | None = None,
) -> WORMRecord:
    """构造一条已签名的 :class:`WORMRecord` (不落盘).

    LocalWORMStore.append 与单测构造样本都走这条路径, 保证签名口径一致.
    """
    actual_ts = int(ts_ns) if ts_ns is not None else time.time_ns()
    base = {
        "seq": int(seq),
        "ts_ns": actual_ts,
        "payload": dict(payload),
        "prev_hash": str(prev_hash),
    }
    sig = compute_record_hmac(base, key)
    return WORMRecord(
        seq=int(seq),
        ts_ns=actual_ts,
        payload=dict(payload),
        prev_hash=str(prev_hash),
        hmac_sig=sig,
    )


# ──────────────────────────────────────────────────────────────────
# 链验签
# ──────────────────────────────────────────────────────────────────


def verify_chain(
    records: Iterable[object],
    *,
    hmac_key: bytes | None,
) -> list[ChainViolation]:
    """检查记录序列的完整性, 返回所有违规.

    Parameters
    ----------
    records : iterable
        :class:`WORMRecord` 或 dict 形式的记录序列, 通常来自
        ``LocalWORMStore.iter_records()`` 或直接读 JSONL.
    hmac_key : bytes | None
        签名密钥 (一般 ``os.environ["MT_AUDIT_HMAC_KEY"].encode()``).
        为 None 时跳过 HMAC 重算, 仅验 prev_hash 链接与 seq 单调性 —
        这种"密钥不可见"的模式适用于离线审计员.

    Returns
    -------
    list[ChainViolation]
        空列表表示链完整; 非空列表中每项指出一处异常.

    检查项
    ------
    - **non_monotonic**: seq 不严格 +1 (检测删除 / 插入 / 重排)
    - **prev_hash_mismatch**: prev_hash != 前一条 hmac_sig (检测中段替换)
    - **hmac_mismatch**: 重算 hmac_sig != 记录里的 hmac_sig (检测原地改写)
    - **parse_error**: 字段缺失 / 类型错误
    """
    violations: list[ChainViolation] = []
    prev_seq: int = 0
    prev_hmac: str = GENESIS_PREV_HASH

    for raw in records:
        if isinstance(raw, dict):
            try:
                rec = WORMRecord.from_dict(raw)
            except Exception as e:
                violations.append(
                    ChainViolation(seq=prev_seq + 1, kind="parse_error", detail=str(e))
                )
                # 解析失败的记录无法继续校验后续 prev_hash 链接 — 仍尝试递推 seq.
                prev_seq += 1
                continue
        elif isinstance(raw, WORMRecord):
            rec = raw
        else:
            violations.append(
                ChainViolation(
                    seq=prev_seq + 1,
                    kind="parse_error",
                    detail=f"unsupported record type {type(raw).__name__}",
                )
            )
            prev_seq += 1
            continue

        # 1. seq 单调
        if rec.seq != prev_seq + 1:
            violations.append(
                ChainViolation(
                    seq=rec.seq,
                    kind="non_monotonic",
                    detail=f"expected seq={prev_seq + 1}, got seq={rec.seq}",
                )
            )

        # 2. prev_hash 链接
        if rec.prev_hash != prev_hmac:
            violations.append(
                ChainViolation(
                    seq=rec.seq,
                    kind="prev_hash_mismatch",
                    detail=(f"expected prev_hash={prev_hmac!r}, got prev_hash={rec.prev_hash!r}"),
                )
            )

        # 3. HMAC 重算
        if hmac_key is not None:
            expected = compute_record_hmac(rec.to_dict(), hmac_key)
            if not hmac.compare_digest(expected, rec.hmac_sig or ""):
                violations.append(
                    ChainViolation(
                        seq=rec.seq,
                        kind="hmac_mismatch",
                        detail="record HMAC re-computation does not match stored signature",
                    )
                )

        prev_seq = rec.seq
        prev_hmac = rec.hmac_sig or prev_hmac

    return violations


# ──────────────────────────────────────────────────────────────────
# 双写一致性
# ──────────────────────────────────────────────────────────────────


@dataclass
class DualWriteReport:
    """``verify_dual_consistency`` 结果."""

    missing_in_worm: list[dict[str, Any]] = field(default_factory=list)
    """``ai_decision.jsonl`` 中标注 ``audit_level=="worm"`` 但 WORM 链里找不到的记录."""

    missing_in_decision: list[WORMRecord] = field(default_factory=list)
    """WORM 链里有但 ``ai_decision.jsonl`` 找不到匹配的记录."""

    @property
    def ok(self) -> bool:
        return not self.missing_in_worm and not self.missing_in_decision


def _record_identity(payload: dict[str, Any]) -> tuple[str, int]:
    """提取 (tool_name, ts_ns) 作为跨链匹配的唯一标识.

    选择 ts_ns 而不是 trace_id+seq 的原因: ai_decision.jsonl 的 seq 是进程内
    单调递增, 跨进程不可比; 而 ts_ns 是 ``time.time_ns()``, 单进程内严格唯一,
    且 hook 触发瞬间记录, 在两份 sink 间保持一致.
    """
    return (
        str(payload.get("tool_name", "")),
        int(payload.get("ts_ns", 0)),
    )


def verify_dual_consistency(
    decision_records: Iterable[Mapping[str, Any]],
    worm_records: Iterable[WORMRecord | dict[str, Any]],
    *,
    worm_tool_names: set[str] | None = None,
) -> DualWriteReport:
    """检查 ai_decision.jsonl ↔ WORM 链双写一致性.

    Parameters
    ----------
    decision_records : iterable
        ``ai_decision.jsonl`` 解析后的字典序列.
    worm_records : iterable
        WORM 链记录序列 (:class:`WORMRecord` 或 dict).
    worm_tool_names : set[str] | None
        被标记为 ``audit_level=="worm"`` 的工具名集合. 若 ai_decision
        记录本身包含 ``audit_level`` 字段, 传 None 让本函数自动按字段过滤;
        否则必须显式传入 (例如从 registry dump).

    Returns
    -------
    DualWriteReport
        两侧的差集 + 便捷布尔 ``.ok``.
    """
    decision_index: dict[tuple[str, int], dict[str, Any]] = {}
    for rec in decision_records:
        if not isinstance(rec, dict):
            continue
        level = str(rec.get("audit_level", "")).lower()
        if worm_tool_names is not None:
            if str(rec.get("tool_name", "")) not in worm_tool_names:
                continue
        elif level != "worm":
            continue
        decision_index[_record_identity(rec)] = rec

    worm_index: dict[tuple[str, int], WORMRecord] = {}
    for raw in worm_records:
        wrec = raw if isinstance(raw, WORMRecord) else WORMRecord.from_dict(raw)
        worm_index[_record_identity(wrec.payload)] = wrec

    missing_in_worm: list[dict[str, Any]] = []
    for key, dec in decision_index.items():
        if key not in worm_index:
            missing_in_worm.append(dec)

    missing_in_decision: list[WORMRecord] = []
    for key, wr in worm_index.items():
        if key not in decision_index:
            missing_in_decision.append(wr)

    return DualWriteReport(
        missing_in_worm=missing_in_worm,
        missing_in_decision=missing_in_decision,
    )


__all__ = [
    "GENESIS_PREV_HASH",
    "ChainViolation",
    "DualWriteReport",
    "WORMRecord",
    "WORMStore",
    "canonical_payload_json",
    "compute_record_hmac",
    "make_record",
    "verify_chain",
    "verify_dual_consistency",
]
