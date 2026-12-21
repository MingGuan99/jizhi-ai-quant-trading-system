"""运维验收投影合同：域观察不等于安装后验收或生产放行。"""

from __future__ import annotations

from copy import deepcopy
from typing import Any

OPS_DOMAIN_DEFAULTS: tuple[tuple[str, str, str, str], ...] = (
    ("nt_replay", "DATA_SNAPSHOT_HASH", "nt-replay", "query/content/manifest 哈希收据闭合"),
    ("rag", "RAG_BACKEND", "rag", "RAG 持久化后端收据闭合"),
    ("embedding", "RAG_EMBEDDING", "embedding", "embedding provider 收据闭合"),
    ("pit", "PIT_JSON", "pit", "PIT 非 JSON 回退收据闭合"),
    ("theme", "THEME_20D", "theme", "题材生产库只读证据达到 20 个有效交易日"),
)


def project_observations(report: dict[str, Any]) -> dict[str, Any]:
    """仅投影聚合器诊断，不把历史/候选 PASS 推断为当前验收成功。

    五域聚合器没有 NT 三哈希、embedding、PIT 非 JSON 和题材 20 日
    验收谓词的逐项原件。故保留原始观察，所有当前验收资格仍待证实。
    本函数不读写文件、不解析收据中的命令，不改变输入的状态和身份。
    """
    reason = "acceptance_predicates_unverified"
    identity = {
        "generated_at": report.get("generated_at"),
        "source_revision": report.get("source_revision"),
        "candidate_id": report.get("delivery_candidate_id"),
    }
    identity = {
        key: value if isinstance(value, str) and value.strip() else None
        for key, value in identity.items()
    }
    domains = [
        {
            "domain": domain,
            "blocker_id": blocker,
            "status": "deferred",
            "enabled_by_default": False,
            "consumer_policy": "no_production_reader_or_writer",
            "output_policy": "no_research_or_backtest_input",
            "owner": owner,
            "activation_predicate": predicate,
            "evidence_ref": None,
            "reason_code": reason,
        }
        for domain, blocker, owner, predicate in OPS_DOMAIN_DEFAULTS
    ]
    return {
        "schema_version": "intel-ops-observation-projection.v1",
        "diagnostic_only": True,
        "visibility": "private_diagnostic",
        "production_side_effects": False,
        "readiness": {
            **identity,
            "core_ready": False,
            "full_ready": False,
            "platform_scope": "core",
            "core": {
                "status": "deferred",
                "reason_code": reason,
                "owner": "core-platform",
                "activation_predicate": "当前安装候选的核心验收原件闭合",
                "evidence_ref": None,
            },
        },
        "deferred_domains": {**identity, "domains": domains},
        "observations": deepcopy(report.get("domains", [])),
        "source_status": report.get("status"),
        "source_schema": report.get("schema_version"),
    }
