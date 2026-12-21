"""WORM (Write-Once-Read-Many) 决策审计抽象层 (AI Native Sprint 1-B / 路线图 §4.4).

定位
----
**决策级**审计 WORM 存储 — 每一次 ``audit_level=="worm"`` 的 AI 工具调用都
以一条记录的形式 append 到链式 JSONL 中, 每条记录用 HMAC-SHA256 与前一条
链接, 任何**篡改 / 删除 / 插入**都会让 :func:`verify_chain` 报错.

与现有 ``audit_worm_uploader.py`` / ``audit_worm_verifier.py`` 的关系
-------------------------------------------------------------------
- 旧链路: 把整个 ``audit_hash_chain.jsonl`` 按日整体推送到 S3 Object Lock /
  Azure Immutable Blob (文件级 WORM, ``security_hardening.AuditHashChain``
  生成).
- **新链路 (本模块)**: 记录级 WORM, **每次** ``audit_level=="worm"`` 工具
  调用都立即落盘到 ``logs/ai_decision_worm.jsonl`` 并维护 HMAC 链.
- 两者并存: 旧链路负责跨域不可改 (上云锁定), 新链路负责"决策级证据链",
  在 Sprint 2-B 会增加把新链路按日聚合推到旧链路的桥接.

公共接口
--------
::

    from my_trader_pkg.common.worm import LocalWORMStore, WORMRecord, verify_chain

    store = LocalWORMStore.open("logs/ai_decision_worm.jsonl")
    record = store.append({"tool_name": "add_compliance_limit", "args": {...}})
    # ... 后续校验
    violations = verify_chain(store.iter_records(), hmac_key=b"...")
    if violations:
        raise RuntimeError(f"WORM 链断裂: {violations}")

R1 守卫
-------
本子包仅依赖标准库 + ``common.audit`` (文件锁) + ``common.sanitization`` (脱敏).
不 import 任何 HFT / AI 业务模块.
"""

from __future__ import annotations

from my_trader_pkg.common.worm.local import LocalWORMStore, build_local_worm_store
from my_trader_pkg.common.worm.s3 import S3WORMStore
from my_trader_pkg.common.worm.store import (
    GENESIS_PREV_HASH,
    ChainViolation,
    WORMRecord,
    WORMStore,
    canonical_payload_json,
    compute_record_hmac,
    verify_chain,
)

__all__ = [
    "GENESIS_PREV_HASH",
    "ChainViolation",
    "LocalWORMStore",
    "S3WORMStore",
    "WORMRecord",
    "WORMStore",
    "build_local_worm_store",
    "canonical_payload_json",
    "compute_record_hmac",
    "verify_chain",
]
