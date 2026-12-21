"""池文件启动前一次转换；不参与常驻读取，不扫描生产目录猜来源或时点。

每个转换项必须显式给源文件、目标相对路径、source、原始 as_of 和结论有效性。
缺失证据停止转换。目标必须是全新目录；失败后不得用半成品启动新运行态。
旧字节保留在原处；转换收据仅证明转换输入，不证明历史发布不可变或执行就绪。
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.intel.pool_read_contract import attach_pool_envelope, validate_pool_payload


def convert_publications(
    items: list[dict[str, Any]],
    *,
    destination: Path,
    source_revision: str,
) -> dict[str, Any]:
    """先验证完整候选，随后写新目录；不就地改旧文件，不提供运行期回退。"""
    if not isinstance(items, list) or not isinstance(destination, Path):
        raise TypeError("items/destination 类型非法")
    if len(source_revision) != 40 or any(c not in "0123456789abcdef" for c in source_revision):
        raise ValueError("source_revision 必须为精确提交 SHA")
    prepared: list[tuple[Path, dict[str, Any]]] = []
    occupied: set[Path] = set()
    root = destination.resolve()
    for item in items:
        if not isinstance(item, dict):
            raise TypeError("转换项必须是对象")
        source = item["source"]
        source_path = Path(item["path"])
        relative = Path(item["destination"])
        target = (root / relative).resolve()
        if relative.is_absolute() or not target.is_relative_to(root) or target == root:
            raise ValueError("转换目标必须在全新目标目录内")
        if target in occupied:
            raise ValueError("转换目标重复")
        occupied.add(target)
        raw = source_path.read_bytes()
        payload = json.loads(raw.decode("utf-8"))
        if not isinstance(payload, dict) or "read_envelope" in payload:
            raise ValueError("转换仅接受未迁移的对象文档")
        stamp = dt.datetime.fromisoformat(item["as_of"])
        valid = item["conclusion_valid"]
        if type(valid) is not bool:
            raise TypeError("转换结论必须是严格 bool 并有来源证据")
        if "conclusion_valid" in payload and payload["conclusion_valid"] is not valid:
            raise ValueError("转换结论与已有显式证据矛盾")
        payload["conversion_receipt"] = {
            "source_revision": source_revision,
            "source_bytes_sha256": hashlib.sha256(raw).hexdigest(),
            "historical_immutability": "unverified",
            "as_of_evidence": item["as_of_evidence"],
            "conclusion_evidence": item["conclusion_evidence"],
        }
        if not item["as_of_evidence"] or not item["conclusion_evidence"]:
            raise ValueError("转换缺少原时点/结论证据")
        converted = attach_pool_envelope(
            payload,
            source=source,
            snapshot_id=target.stem,
            as_of=stamp,
            conclusion_valid=valid,
        )
        validate_pool_payload(converted, source)
        prepared.append((target, converted))
    root.mkdir(parents=True, exist_ok=False)
    for target, payload in prepared:
        target.parent.mkdir(parents=True, exist_ok=True)
        atomic_write_json(target, payload)
    receipt = {
        "source_revision": source_revision,
        "converted_count": len(prepared),
        "target_schema": "pool_read_v1",
        "activation": "not_performed",
        "rollback": "whole_candidate_and_matching_source_data_required",
        "outputs": [str(path.relative_to(root)) for path, _ in prepared],
    }
    atomic_write_json(root / "conversion_receipt.json", receipt)
    return receipt


def main(argv: list[str] | None = None) -> int:
    """显式清单的手动一次转换入口；不注册计划任务。"""
    import argparse

    parser = argparse.ArgumentParser(description="池快照启动前一次转换")
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--destination", type=Path, required=True)
    args = parser.parse_args(argv)
    manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
    receipt = convert_publications(
        manifest["items"], destination=args.destination, source_revision=manifest["source_revision"]
    )
    print(json.dumps(receipt, ensure_ascii=False, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
