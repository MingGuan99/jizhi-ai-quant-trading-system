"""补件收据的只读重核：原件、质量运行与分区/采集收据绑定。

补件写侧（采集与封存）仍留在 :mod:`supplemental_inputs`；本模块只承担消费者侧的
逐项复核与质量运行导入，不重跑采集、不签发新判定。壳模块保留同名再导出，
外部导入面不变。
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
from collections.abc import Iterable, Mapping
from itertools import chain
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_file
from my_trader_pkg.market.data_quality import QualityRunStore
from my_trader_pkg.research.dataset_manifest import validate_manifest

from .collection_snapshot import validate_collection_receipt
from .pack import file_sha256
from .registry import BATCH_REQUIREMENTS

logger = logging.getLogger(__name__)

#: 补件封存根（相对状态家目录）；写侧与读侧共用同一常量。
SEAL_ROOT = "market-input-supplement-runs"
#: 补件可封存的数据集（读写两侧与合包血缘共用这一处登记）。
SUPPLEMENT_DATASETS = frozenset({"index_daily", "financial", "limit_pool", "industry_sw1"})
#: 任一泳道 required 的补件数据集：原件损坏属业务拒绝，必须中止发布；其余数据集
#: （当前为 financial / industry_sw1）只记名剔除，不得连带阻断有效泳道。
_REQUIRED_DATASETS = frozenset(
    name for requirement in BATCH_REQUIREMENTS.values() for name in requirement.required
)


def _supplement_day_root(root: Path, business_day: dt.date) -> Path:
    return root / "d" / business_day.isoformat().replace("-", "")


def _read_ref(reference: Mapping[str, Any]) -> Any:
    if not isinstance(reference, Mapping):
        raise ValueError("补件原引用必须是对象")
    path = Path(str(reference.get("path", "")))
    if not path.is_absolute():
        raise ValueError("补件原引用必须是绝对路径")
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != reference.get("sha256"):
        raise ValueError("补件原引用不存在或 SHA 不匹配")
    return json.loads(raw)


def _import_quality_run(
    source: QualityRunStore,
    target: QualityRunStore,
    *,
    run_id: str,
    dataset_hash: str,
    receipt_sha256: str,
    max_age_seconds: float = 300.0,
) -> None:
    """按已绑定摘要导入原字节，不生成新 run、时间或判定。

    ``max_age_seconds`` 跟随调用方的消费有效期：迟到合入时按封存窗口复核，
    否则导入方仍以默认 300 秒拒收已封存更久的原件。
    """
    checked = source.require(run_id, dataset_hash=dataset_hash, max_age_seconds=max_age_seconds)
    raw = (source.root / f"{run_id}.json").read_bytes()
    if hashlib.sha256(raw).hexdigest() != receipt_sha256 or json.loads(raw)["payload"] != checked:
        raise ValueError("QUALITY_RUN_RECEIPT_SHA_MISMATCH")
    destination = target.root / f"{run_id}.json"

    def write_original(path: Path) -> None:
        path.write_bytes(raw)

    try:
        atomic_write_file(destination, write_original, durable=True, overwrite=False)
    except FileExistsError:
        if destination.read_bytes() != raw:
            raise ValueError("QUALITY_RUN_RECEIPT_CONFLICT") from None
    target.require(run_id, dataset_hash=dataset_hash, max_age_seconds=max_age_seconds)


def read_supplemental_inputs(
    reference: Mapping[str, Any],
    *,
    business_day: dt.date,
    snapshot_sha256: str,
    quality_store: QualityRunStore | None = None,
    quality_window_s: float = 300.0,
    excluded_inputs: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """重新核原收据及实际质量/分区；发布时另外绑定当次 manifest 和 collection。

    ``quality_window_s`` 是**消费侧**的质量有效期：采集后立刻发布只需默认 300 秒；
    迟到合入（补件先封存、发布窗口关闭后才人工续办）要显式给出覆盖本业务日的窗口。
    封存收据与质量判定本身不可变，本参数不改判定、不重签任何质量运行。

    ``excluded_inputs`` 是出参：非泳道 required 的补件数据集（当前 financial /
    industry_sw1）原件损坏时只记名剔除，其余有效输入照常返回；OSError 等基础设施
    错误与 required 数据集的业务拒绝一律原样上抛，不得被 optional 降级吞掉。
    """
    receipt = _read_ref(reference)
    if receipt.get("status") != "SEALED_SUPPLEMENTAL" or (
        receipt["business_day"] != business_day.isoformat()
        or receipt["daily_snapshot_sha256"] != snapshot_sha256
    ):
        raise ValueError("补件收据业务日或固定快照不匹配")
    store = QualityRunStore(receipt["quality_store"])
    exclusions = excluded_inputs if excluded_inputs is not None else {}
    specs = {}
    for name, spec in receipt["datasets"].items():
        if name not in SUPPLEMENT_DATASETS:
            raise ValueError("补件数据集未登记")
        try:
            payload = _read_ref(spec["reference"])
            manifest = validate_manifest(_read_ref(spec["manifest_ref"]), verify_content_hash=True)
            quality = store.require(
                spec["quality_run_id"],
                dataset_hash=store.data_hash(payload),
                max_age_seconds=quality_window_s,
            )
            collection = validate_collection_receipt(
                spec["collection_receipt"],
                quality_store=store,
                max_quality_age_seconds=quality_window_s,
            )
            expected_partition = {
                "path": Path(spec["reference"]["path"]).name,
                "rows": len(payload),
                "sha256": spec["reference"]["sha256"],
            }
            if (
                manifest.schema_version != 2
                or manifest.dataset_id != name
                or manifest.dataset_version != spec["reference"]["sha256"]
                or manifest.quality_report_ref != quality["run_id"]
                or manifest.quality_state != "valid"
                or manifest.capture_run_id != receipt["producer_run_id"]
                or manifest.source_observed_at != spec["source_observed_at"]
                or list(manifest.partitions) != [expected_partition]
                or snapshot_sha256 not in manifest.lineage_parent_ids
                or collection["payload"] != payload
                or collection["receipt"]["artifact_type"] != name
                or collection["receipt"]["producer_run_id"] != receipt["producer_run_id"]
                or collection["receipt"]["business_day"] != business_day.isoformat()
                or collection["receipt"]["quality"]["run_id"] != quality["run_id"]
            ):
                raise ValueError("补件 manifest/quality/collection 绑定不一致")
        except (ValueError, RuntimeError) as exc:
            if name in _REQUIRED_DATASETS:
                # required 业务拒绝/质量不达标必须中止发布；只有非 required 补件可记名剔除。
                raise
            exclusions[name] = {
                "status": "EXCLUDED",
                "reason": str(exc),
                "reference": spec.get("reference"),
                "manifest_ref": spec.get("manifest_ref"),
            }
            continue
        specs[name] = {
            **spec,
            "payload": payload,
            "quality": quality,
            "quality_store": store,
            "capability_evidence": {
                **spec["capability_evidence"],
                "supplemental_receipt": dict(reference),
            },
        }
    # 全部原件验证完成后才导入消费者授权根；任一坏补件不触发部分导入。
    if quality_store is not None:
        for spec in specs.values():
            _import_quality_run(
                store,
                quality_store,
                run_id=spec["quality"]["run_id"],
                dataset_hash=spec["quality"]["dataset_hash"],
                receipt_sha256=spec["collection_receipt"]["quality"]["receipt_sha256"],
                max_age_seconds=quality_window_s,
            )
            spec["quality_store"] = quality_store
    return specs


def _sealed_receipts(home: Path, business_day: dt.date) -> list[tuple[Path, dict[str, Any]]]:
    """同日已封存补件收据，按封存时间倒序；坏收据跳过，不阻断发布。"""
    root = Path(home) / SEAL_ROOT
    if not root.is_dir():
        return []
    day_root = _supplement_day_root(root, business_day)
    try:
        dated = tuple(day_root.iterdir())
    except FileNotFoundError:
        dated = ()
    except OSError as exc:
        logger.warning("当日补件目录不可读，继续查旧封存 path=%s: %s", day_root, exc)
        dated = ()
    legacy = (item for item in root.iterdir() if item != day_root.parent)
    day_key = business_day.isoformat()
    found: list[tuple[int, Path, dict[str, Any]]] = []
    for directory in chain(dated, legacy):
        path = directory / "supplemental-receipt.json"
        try:
            if not path.is_file():
                continue
            receipt = json.loads(path.read_bytes())
            if (
                isinstance(receipt, dict)
                and receipt.get("status") == "SEALED_SUPPLEMENTAL"
                and receipt.get("business_day") == day_key
            ):
                found.append((path.stat().st_mtime_ns, path, receipt))
        except (OSError, ValueError) as exc:
            logger.warning("补件封存收据不可读，跳过 path=%s: %s", path, exc)
    found.sort(key=lambda item: item[0], reverse=True)
    return [(path, receipt) for _, path, receipt in found]


def sealed_supplement_gap(
    home: Path,
    business_day: dt.date,
    *,
    present: Iterable[str],
    required: Iterable[str],
) -> dict[str, Any] | None:
    """找出同日已封存、却仍未进入主包的 required 输入（只读，不重跑采集）。

    「补件 run」的唯一事实是封存收据：只有 ``status=SEALED_SUPPLEMENTAL``、同业务日、
    该数据集质量 ``PASS`` 的条目才算已捕获。本函数只回答「这些 required 输入其实已经
    采到了」，不签发质量、不改写泳道判定；合入仍由
    :func:`read_supplemental_inputs` 逐项复核后走既有发布器。

    只报告 ``required`` 之内、``present`` 之外的缺口：可选/展示型输入缺席是正常分档，
    不能因为补件里有就强行改变包构成（2026-11-16 降级误报同型）。最新一份含缺口的封存
    优先；同一次调用只返回一份引用，其余缺口由后续发布轮次继续合入。
    """
    wanted = set(required)
    absent = wanted - set(present)
    if not absent:
        return None
    for path, receipt in _sealed_receipts(home, business_day):
        datasets = receipt.get("datasets")
        statuses = receipt.get("statuses")
        if not isinstance(datasets, Mapping) or not isinstance(statuses, Mapping):
            continue
        sealed = sorted(
            name
            for name in datasets
            if name in absent
            and isinstance(statuses.get(name), Mapping)
            and statuses[name].get("status") == "PASS"
        )
        if not sealed:
            continue
        identity = receipt.get("phase_identity")
        return {
            "datasets": sealed,
            "reference": {"path": str(path), "sha256": file_sha256(path)},
            "producer_run_id": receipt.get("producer_run_id"),
            "parent_pack_sha256": (
                identity.get("parent_pack_sha256") if isinstance(identity, Mapping) else None
            ),
        }
    return None
