"""财务补件续办：已封存补件的迟到合入、人工重入与缺口可见性。

从 :mod:`daily_inputs` 拆出的续办段：只负责「补件已捕获之后」的合入编排与失败留痕，
配置构建、发布写入仍在 :mod:`daily_inputs`，这里按调用时读取，保持单一实现。
"""

from __future__ import annotations

import datetime as dt
import json
import logging
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.audit import exclusive_file_lock

from .publication import _lock_path, _timestamp, read_current_pack_publication
from .publication_projection import publication_state
from .supplemental_receipts import SUPPLEMENT_DATASETS

logger = logging.getLogger(__name__)


class SupplementEvidenceUnreadable(RuntimeError):
    """补件续办证据（授权原件/封存收据）不可读。

    读取失败不得折成「确认没有补件」：只有**正常路径**的形态校验可以给出
    「没有可合入补件」这一结论；读不出原件/收据属完整性失败，一律经本类
    fail-loud 上抛，由调用点折成显式 BLOCKED 并写补件缺口心跳。
    """


#: 首版补件数据集；人工重入只允许逐字节复原这些项，其余原件按原日线快照重建。


def _daily_inputs():
    """延迟取 daily_inputs：配置构建器、发布器与首版复原都在那边，保持单一实现。"""
    from . import daily_inputs as module

    return module


def _now() -> dt.datetime:
    """取 ``daily_inputs`` 的时钟：调度批量与测试都只冻结那一处模块 ``dt``。"""
    clock = _daily_inputs().dt
    return clock.datetime.now(clock.UTC)


# 补件数据集只在 supplemental_receipts 登记一处；这里排序取用，迭代顺序稳定。
_SUPPLEMENT_DATASETS = tuple(sorted(SUPPLEMENT_DATASETS))


def _required_consumer_datasets() -> tuple[str, ...]:
    """六泳道 required ∪ lagged 的并集：补件缺口只允许落在这个集合里。

    financial 在 pack 层已对全部泳道降为 optional（lt/mt 登记为 lagged），但同日封存的
    财务补件仍须被发现并合入；只取 required 会让财务补件永远不再合入。
    """
    from .lane_resolver import LANE_BATCHES
    from .registry import supplement_tracked_datasets

    return supplement_tracked_datasets(LANE_BATCHES)


def unmerged_supplement(options: Mapping[str, Any], business_day: dt.date) -> dict[str, Any] | None:
    """主包缺少、但同日补件 run 已封存的 required 输入（只读发现，不重跑采集）。"""
    from .supplemental_receipts import sealed_supplement_gap

    datasets = options.get("datasets")
    present = set(datasets) if isinstance(datasets, Mapping) else set()
    return sealed_supplement_gap(
        _daily_inputs()._state_home(),
        business_day,
        present=present,
        required=_required_consumer_datasets(),
    )


def merge_sealed_supplement(
    options: Mapping[str, Any],
    stage: Mapping[str, Any],
    business_day: dt.date,
    gap: Mapping[str, Any],
) -> tuple[dict[str, Any], dict[str, Any]]:
    """优先把已封存补件合入主包配置；合不上就回退原配置并留下显式缺口证据。"""
    report: dict[str, Any] = {
        "status": "FAILED",
        "datasets": list(gap["datasets"]),
        "reference": dict(gap.get("reference") or {}),
        "producer_run_id": gap.get("producer_run_id"),
        "reason": "",
    }
    try:
        merged = _daily_inputs().build_daily_pack_config(
            stage,
            business_day,
            supplemental_reference=report["reference"],
            supplemental_datasets=tuple(gap["datasets"]),
            # 首版发布即合入的补件也可能在补充阶段先封存、晚于 300 秒才构建，
            # 须与人工/manual 合入共用同一业务日合法窗口，否则误判过期。
            supplemental_quality_window_s=_LATE_MERGE_QUALITY_WINDOW_S,
        )
        datasets = merged.get("datasets")
        still = [
            name
            for name in gap["datasets"]
            if not (isinstance(datasets, Mapping) and name in datasets)
        ]
        if still:
            raise ValueError(f"补件合入后仍缺: {'、'.join(still)}")
        for key in ("parent_pack_sha256", "publication_deadline"):
            if key in options:
                merged[key] = options[key]
    except (OSError, RuntimeError, ValueError, TypeError, KeyError) as exc:
        report["reason"] = str(exc)
        logger.warning("补件合入失败，按「补件未合入」显式阻断: %s", exc)
        return dict(options), report
    return merged, {**report, "status": "MERGED"}


#: 迟到合入的消费侧质量窗口（秒）。封存收据与质量判定不可变，这里只放宽「读取时距
#: 今多久」，不重签质量；发布本身仍受当日发布窗口与业务日校验约束。
_LATE_MERGE_QUALITY_WINDOW_S = 86_400.0


def _current_pack_payload(first: Mapping[str, Any]) -> Mapping[str, Any]:
    """只读核当日授权原件；读不出即 fail-loud，由调用点折成显式阻断。"""
    from .pack import MarketInputPack

    path = Path(str(first.get("target_path", "")))
    try:
        pack = MarketInputPack.read(
            path,
            expected_sha256=str(first.get("new_pack_sha256", "")),
            verify_references=False,
        )
    except (OSError, TypeError, ValueError, KeyError) as exc:
        # 发布收据已声明 PASS + new_pack_sha256，原件读不出属完整性失败，
        # 不是「当日没有补件」这一正常结论。
        raise SupplementEvidenceUnreadable(f"当日行情授权原件不可读，补件无法合入: {path}") from exc
    return pack.payload


#: 复原失败统一前缀：负例断言与现场排障共用，不随分支措辞漂移。
_UNRECOVERABLE = "无法从已授权首版复原同日导入的日线阶段"


def _same_day_imported_stage(
    stage: Mapping[str, Any], first: Mapping[str, Any], business_day: dt.date
) -> Mapping[str, Any]:
    """复原首版同日 IMPORTED 日线阶段；不信任调用方已被后续封存改写的 status。

    2026-11-20 现场：financial 补件已封存 PASS，但重入时传入的 ``stage`` 是发布结果
    （``status=SEALED``），``build_daily_pack_config`` 的同日导入身份校验因此拒绝，
    financial 永远合不进来。这里只从**已授权首版 pack** 的
    ``collection_receipts[*].bridge.daily_stage_receipt`` 只读复原原始 stage 原件；
    复原后仍交给原校验逐项核同日/同 run_id/producer_run_id，不放宽任何身份语义。
    """
    from .supplemental_inputs import _IMPORTED_STATUSES

    if stage.get("status") in _IMPORTED_STATUSES:
        return stage
    if first.get("status") != "PASS" or not first.get("new_pack_sha256"):
        raise SupplementEvidenceUnreadable(f"{_UNRECOVERABLE}: 缺同日 PASS 首版授权")
    receipts = first.get("collection_receipts")
    if not isinstance(receipts, Mapping):
        payload = _current_pack_payload(first)
        receipts = payload.get("collection_receipts")
    if not isinstance(receipts, Mapping):
        raise SupplementEvidenceUnreadable(f"{_UNRECOVERABLE}: 首版缺 collection_receipts")
    try:
        home = _daily_inputs()._state_home()
    except (OSError, ValueError) as exc:
        raise SupplementEvidenceUnreadable(f"{_UNRECOVERABLE}: 状态根不可得: {exc}") from exc
    chosen: Mapping[str, Any] | None = None
    seen: set[Path] = set()
    for receipt in receipts.values():
        if not isinstance(receipt, Mapping):
            continue
        bridge = receipt.get("bridge")
        raw_ref = bridge.get("daily_stage_receipt") if isinstance(bridge, Mapping) else None
        if not isinstance(raw_ref, str) or not raw_ref:
            continue
        path = Path(raw_ref)
        if not path.is_absolute() or not path.is_file():
            continue
        try:
            resolved = path.resolve(strict=True)
            resolved.relative_to(home)
        except (OSError, RuntimeError, ValueError) as exc:
            # 越出本次状态根、坏链接或不可解析一律不认，禁止拿别处原件冒充。
            logger.warning("财务补件复原跳过不可解析的阶段路径 %s: %s", raw_ref, exc)
            continue
        if resolved in seen:
            continue
        seen.add(resolved)
        try:
            raw = json.loads(resolved.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            logger.warning("财务补件复原跳过不可读的阶段原件 %s: %s", resolved, exc)
            continue
        if not isinstance(raw, Mapping) or raw.get("status") != "IMPORTED":
            continue
        run_id = raw.get("run_id")
        producer = receipt.get("producer_run_id")
        if not isinstance(run_id, str) or not run_id:
            continue
        # 首版 pack 的 producer_run_id 是 stage run_id 加发布目录 uuid；两者必须同源。
        if not isinstance(producer, str) or not (
            producer == run_id or producer.startswith(f"{run_id}-")
        ):
            continue
        declared = [
            value
            for value in (raw.get("biz_date"), raw.get("cutoff"))
            if isinstance(value, str) and value
        ]
        admitted = {business_day.isoformat(), business_day.strftime("%Y%m%d")}
        if not declared or any(value not in admitted for value in declared):
            continue
        if chosen is not None and (
            chosen.get("run_id"),
            chosen.get("daily_market_sha256"),
        ) != (raw.get("run_id"), raw.get("daily_market_sha256")):
            raise SupplementEvidenceUnreadable(f"{_UNRECOVERABLE}: 首版引用了多份不一致阶段原件")
        chosen = raw
    if chosen is None:
        raise SupplementEvidenceUnreadable(f"{_UNRECOVERABLE}: 首版未给出可核的 IMPORTED 阶段原件")
    return chosen


def _sealed_supplement_datasets(reference: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """读封存补件收据的数据集引用/状态；坏收据不得冒充无财务数据。"""
    from .pack import _validate_reference
    from .supplemental_receipts import _read_ref

    sealed: dict[str, dict[str, Any]] = {}
    try:
        _validate_reference(reference, "补件封存收据")
        receipt = _read_ref(reference)
        if not isinstance(receipt, Mapping) or receipt.get("status") != "SEALED_SUPPLEMENTAL":
            raise ValueError("收据必须是已封存补件对象")
        datasets, statuses = receipt.get("datasets"), receipt.get("statuses")
        if not isinstance(datasets, Mapping) or not isinstance(statuses, Mapping):
            raise ValueError("封存补件 datasets/statuses 必须是映射")
        for name, status in statuses.items():
            if not isinstance(status, Mapping) or status.get("status") not in (
                "PASS",
                "BLOCKED",
                "WARN",
                "UNKNOWN",
            ):
                raise ValueError(f"封存补件 {name} 的质量状态结构无效")
            if status["status"] == "PASS" and name not in datasets:
                raise ValueError(f"封存补件 {name} 通过质量但缺少数据集原件")
        for name, spec in datasets.items():
            if not isinstance(spec, Mapping):
                raise ValueError(f"封存补件 {name} 的数据集结构无效")
            _validate_reference(spec.get("reference"), f"封存补件 {name}")
            _validate_reference(spec.get("manifest_ref"), f"封存补件 {name} 清单")
            status = statuses.get(name)
            if not isinstance(status, Mapping):
                raise ValueError(f"封存补件 {name} 缺少质量状态记录")
            sealed[str(name)] = {
                "reference": dict(spec["reference"]),
                "status": status["status"],
            }
    except (OSError, TypeError, ValueError) as exc:
        raise SupplementEvidenceUnreadable(f"补件封存收据不可读: {exc}") from exc
    return sealed


def _sealed_financial_reference(
    candidates: Sequence[Mapping[str, Any] | None],
    discovery: Mapping[str, Any] | None,
) -> Mapping[str, Any] | None:
    """取第一份含已封存财务数据的补件引用（本调用报告 → 首版收据 → 当日封存）。"""
    for candidate in [*candidates, discovery]:
        if candidate is None:
            continue
        sealed = _sealed_supplement_datasets(candidate)
        financial = sealed.get("financial")
        if isinstance(financial, Mapping) and financial.get("status") == "PASS":
            return candidate
    return None


def _manual_merge_datasets(
    payload: Mapping[str, Any], sealed: Mapping[str, Any]
) -> tuple[str, ...]:
    """人工重入只合入能逐字节复原的补件数据集；已授权原件不得换版。"""
    financial = sealed.get("financial")
    if not isinstance(financial, Mapping) or financial.get("status") != "PASS":
        raise ValueError("已封存补件没有可用的财务数据集")
    authorized = payload.get("datasets")
    current = authorized if isinstance(authorized, Mapping) else {}
    lost = sorted(name for name in current if name in _SUPPLEMENT_DATASETS and name not in sealed)
    if lost:
        raise ValueError(f"已封存补件不含现行授权数据集: {'、'.join(lost)}")
    for name in _SUPPLEMENT_DATASETS:
        if name not in sealed or name not in current:
            continue
        current_sha = (current[name].get("reference") or {}).get("sha256")
        sealed_sha = sealed[name]["reference"].get("sha256")
        if current_sha != sealed_sha:
            raise ValueError(f"补件与现行授权版本的数据集字节不一致: {name}")
    return tuple(sorted(name for name in _SUPPLEMENT_DATASETS if name in sealed))


def record_supplement_gap(
    receipt: Path,
    heartbeat: Path | None,
    *,
    business_day: str,
    datasets: Sequence[str],
    reason: str,
    now: dt.datetime,
    status: str = "NOT_MERGED",
    reference: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """把「补件已捕获但未合入」补进当日 PASS 心跳；不改收据、不撤销任何授权。

    2026-11-20 现场：财务补件在发布窗口关闭后才封存，``finish_financial_supplement``
    只把 MISSED 写回批 stats，发布收据与 pack 心跳都保持原样 ⇒ 没人能从常驻心跳
    看出 ``bc_scan`` 为什么一直不跑。本函数只对**同日且已 PASS**的心跳追加
    ``missing_required_datasets`` 与 ``supplement_merge``，发布收据、pack、可执行集合
    一律不动（放宽授权属于 caller 的职责，不在这里做）。

    已是可执行泳道的 required 输入不算缺口。收据和心跳都未创建时返回空结果。
    心跳读取失败返回 RECORD_FAILED 和读取原因，由调用方在批次结果单列。
    """
    wanted = sorted({str(item) for item in datasets if str(item).strip()})
    if heartbeat is None or not wanted:
        return {}
    heartbeat_path = Path(heartbeat)
    with exclusive_file_lock(_lock_path(receipt)):
        if not heartbeat_path.exists() and not Path(receipt).exists():
            logger.info("补件缺口告警跳过：尚无发布记录 path=%s", heartbeat_path)
            return {}
        try:
            record = json.loads(heartbeat_path.read_bytes())
        except (OSError, ValueError) as exc:
            error = f"补件缺口记录失败：心跳不可读 path={heartbeat}: {exc}"
            logger.warning("%s", error)
            return {
                "status": "RECORD_FAILED",
                "business_day": business_day,
                "datasets": wanted,
                "error": error,
            }
        if (
            not isinstance(record, dict)
            or record.get("status") != "PASS"
            or record.get("business_day") != business_day
        ):
            return record if isinstance(record, dict) else {}
        executable = record.get("executable_set")
        authorized = set(executable) if isinstance(executable, (list, tuple, set)) else set()
        from .registry import get_batch_requirement

        covered = [
            name
            for name in wanted
            if any(name in get_batch_requirement(batch).required for batch in authorized)
        ]
        if len(covered) == len(wanted):
            return record
        missing = sorted(
            set(record.get("missing_required_datasets") or ()) | (set(wanted) - set(covered))
        )
        updated = {
            **record,
            "missing_required_datasets": missing,
            "supplement_merge": {
                "status": status,
                "datasets": sorted(set(wanted) - set(covered)),
                "reason": reason,
                **({"reference": dict(reference)} if reference is not None else {}),
                "reported_at": _timestamp(now),
            },
        }
        atomic_write_json(heartbeat_path, updated, durable=True)
    logger.warning(
        "行情补件未生效：缺失 required 数据集 %s（%s）；已写入 pack 心跳 %s",
        ",".join(missing),
        reason,
        heartbeat,
    )
    return updated


def _record_financial_supplement_gap(
    business_day: dt.date,
    report: dict[str, Any],
    *,
    reason: str,
    status: str = "NOT_MERGED",
    reference: Mapping[str, Any] | None = None,
) -> None:
    """补件未生效写常驻 pack 心跳；发布收据、pack 与可执行集合一律不动；心跳记录失败时在批次结果单列原因。"""
    try:
        home = _daily_inputs()._state_home()
    except ValueError:
        return
    try:
        recorded = record_supplement_gap(
            home / "market-input-pack-switch.json",
            home / "market-input-pack-heartbeat.json",
            business_day=business_day.isoformat(),
            datasets=("financial",),
            reason=reason,
            now=_now(),
            status=status,
            reference=reference,
        )
    except (OSError, RuntimeError, ValueError) as exc:
        logger.warning("补件缺口记录失败: %s", exc)
        recorded = {
            "status": "RECORD_FAILED",
            "business_day": business_day.isoformat(),
            "datasets": ["financial"],
            "error": str(exc),
        }
    if recorded.get("status") == "RECORD_FAILED":
        report["gap_recording"] = recorded


#: 未获授权的财务新版包目录登记簿（相对状态家目录，JSON Lines，只追加）。
ORPHAN_PACK_LEDGER = "market-input-pack-orphans.jsonl"


def _built_run_dir(config: Mapping[str, Any]) -> Path | None:
    """构建器给出的新版包目录（``target_path`` 的父目录）；取不到返回 None。"""
    target = config.get("target_path")
    return Path(target).parent if isinstance(target, (str, Path)) and str(target) else None


def _register_orphan_pack_run(
    report: dict[str, Any], built_run: Path | None, business_day: dt.date
) -> None:
    """越窗/失败后已落盘、却没被发布收据引用的新版包目录（约 75MB）登记供后续清理（UP-08）。

    不就地删除：磁盘清理只走既有清理入口（根 AGENTS.md「文件与产物保护」）。仍被当前
    发布收据引用的目录绝不登记；登记失败只在批次结果单列原因，不改变本次终态。
    """
    if built_run is None or not built_run.is_dir():
        return
    entry: dict[str, Any] = {
        "path": str(built_run),
        "business_day": business_day.isoformat(),
        "status": report.get("status"),
        "reason": report.get("error") or "",
    }
    try:
        home = _daily_inputs()._state_home()
        from .caller import PUBLICATION_RECEIPT

        receipt = home / PUBLICATION_RECEIPT
        if receipt.exists():
            current = json.loads(receipt.read_bytes())
            target = current.get("target_path") if isinstance(current, Mapping) else None
            if isinstance(target, str) and Path(target).parent == built_run:
                return
        entry["registered_at"] = _timestamp(_now())
        ledger = home / ORPHAN_PACK_LEDGER
        with (
            exclusive_file_lock(ledger.with_name(ledger.name + ".lock")),
            ledger.open("a", encoding="utf-8") as stream,
        ):
            stream.write(
                json.dumps(entry, ensure_ascii=False, sort_keys=True, allow_nan=False) + "\n"
            )
    except (OSError, ValueError) as exc:
        entry["record_error"] = str(exc)
        logger.warning("财务新版孤儿包目录登记失败 path=%s: %s", built_run, exc)
    report["orphaned_pack_run"] = entry


#: 财务补件「未请求」不是故障（无本调用授权/首版复用），其余非 PASS 终态都须显式可见。
_FINANCIAL_QUIET_STATUSES = frozenset({"PASS", "NOT_REQUESTED"})

#: 调度调用的财务续段因前置缺失未启动（U1）：与 NOT_REQUESTED 同样「未启动」，但须告警。
FINANCIAL_PRECONDITION_UNMET = "PRECONDITION_UNMET"


def _scheduled_precondition_gap(
    first: Mapping[str, Any],
    *,
    invocation_id: str | None,
    reference: Mapping[str, Any] | None,
    execution_deadline: dt.datetime | None,
) -> str:
    """调度早退的首个具体原因（与 ``_finish_financial_supplement`` 前置判据同序）。"""
    if first.get("status") != "PASS":
        return f"同日首版未达 PASS（status={first.get('status') or '缺失'}）"
    if first.get("project_invocation_id") != invocation_id:
        return "同日首版不属于本次调用"
    if not first.get("new_pack_sha256"):
        return "同日首版缺 pack 摘要"
    if reference is None:
        return "首次补件未封存，没有可合入的补件引用"
    if execution_deadline is None or execution_deadline.utcoffset() is None:
        return "调度调用缺带时区的执行期限"
    return "前置判据未留痕"


def annotate_financial_status(result: dict[str, Any]) -> None:
    """财务补件非 PASS 时追加原因并落独立机器可读键（2026-11-24 UP-03）。

    旧实现：财务 MISSED、bc/lt 被阻断时行情同步批心跳 ``ok=True, degraded=False`` 且消息
    只字未提。沿用行情包降级的既有口径（2026-11-16 P1-1）：不改 ok/degraded（否则触发
    整批重跑），改由 ``financial_supplement_status`` 进心跳、watchdog 单独告警。
    """
    report = result.get("stats", {}).get("market_input_financial")
    if not isinstance(report, Mapping):
        return
    status = str(report.get("status") or "UNKNOWN")
    result["stats"]["financial_supplement_status"] = status
    if status in _FINANCIAL_QUIET_STATUSES:
        return
    reason = str(report.get("error") or "原因未留痕")
    result["message"] = f"{result.get('message') or ''}; 财务补件未生效 status={status}: {reason}"


def finish_financial_supplement(
    result: dict[str, Any],
    stage: Mapping[str, Any],
    business_day: dt.date,
    *,
    invocation_id: str | None,
    execution_deadline: dt.datetime | None,
    first_invocation_id: str | None = None,
    supplement_reference: Mapping[str, Any] | None = None,
) -> None:
    """财务续段唯一入口：完成提升尝试后统一做终态可见性标注（UP-03）。"""
    _finish_financial_supplement(
        result,
        stage,
        business_day,
        invocation_id=invocation_id,
        execution_deadline=execution_deadline,
        first_invocation_id=first_invocation_id,
        supplement_reference=supplement_reference,
    )
    annotate_financial_status(result)


def _finish_financial_supplement(
    result: dict[str, Any],
    stage: Mapping[str, Any],
    business_day: dt.date,
    *,
    invocation_id: str | None,
    execution_deadline: dt.datetime | None,
    first_invocation_id: str | None = None,
    supplement_reference: Mapping[str, Any] | None = None,
) -> None:
    """在日线授权与分钟工序完成后，按固定首版尝试提升输入包。

    ``invocation_id=None`` 且 ``execution_deadline=None`` 是人工/补跑模式：没有本进程
    的补件报告时，可从**当日仍生效的发布收据**与**已封存补件 run** 自行复原
    （``supplement_reference`` 可显式指定补件收据），因此漏跑财务补件批之后仍能单独
    调用完成合入并重发发布收据。补件已封存时不再重采 SDK，只沿既有发布器合入。
    """
    from .supplemental_inputs import (
        FINANCIAL_BUILD_MIN_S,
        _manual_financial_deadline,
        _skipped_report,
        capture_financial_supervised,
        imported_stage,
    )

    stats = result["stats"]
    first = stats.get("market_input_pack", {})
    supplemental = stats.get("market_input_supplement", {})
    reference = supplemental.get("reference") or supplement_reference
    report = _skipped_report("NOT_REQUESTED", "财务续段未取得本次调用的原发布与执行期限")
    stats["market_input_financial"] = report
    manual = invocation_id is None and execution_deadline is None
    now = _now()
    payload: Mapping[str, Any] | None = None
    sealed_reuse: Mapping[str, Any] | None = None
    rediscovered = False
    if manual:
        if first.get("status") == "BLOCKED":
            report["first_publication_attempt"] = {**first, "supplemental_phase": supplemental}
            try:
                recovered = _daily_inputs()._recover_manual_first_publication(
                    first, business_day, now
                )
            except (OSError, ValueError) as exc:
                report.update(status="BLOCKED", error=f"无法核验原行情首版: {exc}")
                _record_financial_supplement_gap(business_day, report, reason=report["error"])
                return
            if recovered is not None:
                first = recovered
                rediscovered = True
        if first.get("status") != "PASS" or not first.get("new_pack_sha256"):
            from .caller import PUBLICATION_RECEIPT

            try:
                recovered = read_current_pack_publication(
                    _daily_inputs()._state_home() / PUBLICATION_RECEIPT,
                    business_day=business_day.isoformat(),
                    now=now,
                )
            except ValueError:
                recovered = None
            if recovered is not None:
                first = dict(recovered)
                stats["market_input_pack"] = first
                rediscovered = True
        phase = first.get("supplemental_phase")
        phase_reference = phase.get("reference") if isinstance(phase, Mapping) else None
        if first.get("status") == "PASS" and first.get("new_pack_sha256"):
            try:
                payload = _current_pack_payload(first)
                discovery = unmerged_supplement(
                    {"datasets": payload.get("datasets") or {}}, business_day
                )
                sealed_reuse = _sealed_financial_reference(
                    (supplement_reference, supplemental.get("reference"), phase_reference),
                    discovery.get("reference") if discovery is not None else None,
                )
            except (OSError, TypeError, ValueError, KeyError, SupplementEvidenceUnreadable) as exc:
                report.update(status="BLOCKED", error=str(exc))
                _record_financial_supplement_gap(business_day, report, reason=str(exc))
                return
        reference = sealed_reuse or phase_reference or reference
        execution_deadline = _manual_financial_deadline(now, business_day)
    elif not invocation_id or first.get("publication_reuse"):
        return
    if (
        first.get("status") != "PASS"
        or (
            not rediscovered
            and first.get("project_invocation_id") != (first_invocation_id or invocation_id)
        )
        or not first.get("new_pack_sha256")
        or reference is None
        or execution_deadline is None
        or execution_deadline.utcoffset() is None
    ):
        if manual:
            error = (
                "当日没有可合入的补件引用（补件批未运行或未封存）"
                if reference is None
                else "人工财务合入缺同日首版授权或有效执行期限"
            )
            report.update(status="BLOCKED", error=error)
            _record_financial_supplement_gap(business_day, report, reason=error)
        else:
            # U1（#11132 审计）：调度早退不再停在安静的 NOT_REQUESTED；改写可告警终态，
            # 经 annotate_financial_status 进心跳 financial_supplement_status 与 watchdog。
            # 不写补件缺口心跳、不改发布收据：财务阶段确实未启动，续办判据见 phase_proof。
            reason = _scheduled_precondition_gap(
                first,
                invocation_id=first_invocation_id or invocation_id,
                reference=reference,
                execution_deadline=execution_deadline,
            )
            report.update(
                status=FINANCIAL_PRECONDITION_UNMET,
                error=f"调度财务续段前置不满足：{reason}，财务阶段未启动",
            )
        return
    report.update(
        invocation_id=invocation_id,
        business_day=business_day.isoformat(),
        parent_pack_sha256=first["new_pack_sha256"],
        first_supplemental_reference=reference,
    )
    if not manual and sealed_reuse is None:
        # 调度续办（UP-01）：同日上一轮已封存的财务补件直接复用，不再重下约 359MB
        # 原件、重耗采集段预算；探测失败不阻断原采集路径。
        try:
            payload = _current_pack_payload(first)
            discovery = unmerged_supplement(
                {"datasets": payload.get("datasets") or {}}, business_day
            )
            sealed_reuse = _sealed_financial_reference(
                (supplemental.get("reference"),),
                discovery.get("reference") if discovery is not None else None,
            )
        except (OSError, TypeError, ValueError, KeyError, SupplementEvidenceUnreadable) as exc:
            logger.warning("同日已封存财务补件复用探测失败，按原路径采集: %s", exc)
            payload, sealed_reuse = None, None
    if _now() >= execution_deadline:
        report.update(status="MISSED", error="财务补件窗口已关闭", not_started=True)
        _record_financial_supplement_gap(
            business_day, report, reason=report["error"], status="MISSED", reference=reference
        )
        return
    try:
        merge_stage = _same_day_imported_stage(stage, first, business_day)
    except (OSError, TypeError, ValueError, KeyError, SupplementEvidenceUnreadable) as exc:
        report.update(status="BLOCKED", error=str(exc))
        _record_financial_supplement_gap(business_day, report, reason=str(exc), reference=reference)
        return
    stats["market_input_first_publication"] = first
    merge_datasets: tuple[str, ...] | None = None
    if sealed_reuse is not None and payload is not None:
        reference = sealed_reuse
        try:
            sealed = _sealed_supplement_datasets(reference)
            merge_datasets = _manual_merge_datasets(payload, sealed)
        except (ValueError, SupplementEvidenceUnreadable) as exc:
            report.update(status="BLOCKED", error=str(exc))
            _record_financial_supplement_gap(
                business_day, report, reason=str(exc), reference=reference
            )
            return
        report.update(
            status="SEALED",
            reference=dict(reference),
            datasets=sorted(sealed),
            parent_pack_sha256=first["new_pack_sha256"],
            sealed_statuses={name: item["status"] for name, item in sealed.items()},
            reused_sealed_reference=True,
            error="",
        )
    else:
        report.update(
            capture_financial_supervised(
                merge_stage,
                business_day,
                invocation_id=invocation_id,
                first_publication=first,
                execution_deadline=execution_deadline,
                first_reference=reference,
                **({"first_invocation_id": first_invocation_id} if first_invocation_id else {}),
            )
        )
        if report["status"] != "SEALED":
            _record_financial_supplement_gap(
                business_day,
                report,
                reason=report.get("error") or "财务补件未封存",
                status=report["status"],
                reference=reference,
            )
            return

    # UP-08：封存之后的缺口留痕必须引用**封存补件**（含 financial），不是首版补件阶段引用；
    # 后者不含财务，续办与人工排障据此找不到已封存原件。
    sealed_reference: Mapping[str, Any] = report.get("reference") or reference

    # 「构建+发布」是独立的第二段（UP-01）：整包重建实测约 155 秒，必须在**开工前**判
    # 剩余时间；旧实现在昂贵构建之后才判越窗，白白耗尽窗口。已封存补件保留，供同日
    # 续办复用与 lt/mt 的显式滞后路径读取。
    remaining = (execution_deadline - _now()).total_seconds()
    report["build_budget"] = {
        "remaining_before_build_s": round(remaining, 3),
        "min_required_s": FINANCIAL_BUILD_MIN_S,
    }
    if remaining < FINANCIAL_BUILD_MIN_S:
        report.update(
            status="MISSED",
            error=(
                f"构建前剩余 {max(remaining, 0.0):.0f}s 不足 {FINANCIAL_BUILD_MIN_S:.0f}s，"
                "未启动构建；已封存补件保留待续办"
            ),
            build_not_started=True,
        )
        _record_financial_supplement_gap(
            business_day,
            report,
            reason=report["error"],
            status="MISSED",
            reference=sealed_reference,
        )
        return

    built_run: Path | None = None
    try:
        original = imported_stage(merge_stage, business_day)
        config = _daily_inputs().build_daily_pack_config(
            original,
            business_day,
            supplemental_reference=report["reference"],
            supplemental_datasets=merge_datasets,
            # 无论复用已封存补件还是本调用刚封存，补件都可能在补充阶段先落盘、
            # 晚于 300 秒才构建；统一按业务日合法窗口复核，避免误判 QUALITY_RUN_EXPIRED。
            supplemental_quality_window_s=_LATE_MERGE_QUALITY_WINDOW_S,
        )
        built_run = _built_run_dir(config)
        config["parent_pack_sha256"] = report["parent_pack_sha256"]
        config["publication_deadline"] = execution_deadline.isoformat()
        if _now() >= execution_deadline:
            report.update(status="MISSED", error="财务新版本构建已超过发布窗口")
            _register_orphan_pack_run(report, built_run, business_day)
            _record_financial_supplement_gap(
                business_day,
                report,
                reason=report["error"],
                status="MISSED",
                reference=sealed_reference,
            )
            return
        published = _daily_inputs().publish_daily_pack(original, business_day, config=config)
    except (OSError, RuntimeError, ValueError, TypeError, KeyError) as exc:
        report.update(status="BLOCKED", error=str(exc))
        _register_orphan_pack_run(report, built_run, business_day)
        _record_financial_supplement_gap(
            business_day, report, reason=str(exc), reference=sealed_reference
        )
        return

    report["publication"] = published
    if published.get("status") != "PASS":
        status = "MISSED" if _now() >= execution_deadline else "BLOCKED"
        report.update(status=status, error=published.get("error", "财务新版本发布未获批准"))
        _register_orphan_pack_run(report, built_run, business_day)
        _record_financial_supplement_gap(
            business_day, report, reason=report["error"], status=status, reference=sealed_reference
        )
        return
    report["status"] = "PASS"
    report["error"] = ""
    stats["market_input"] = stats["market_input_pack"] = published
    state = publication_state(published)
    stats["market_input_pack_degraded"] = state["degraded"]
    stats["degraded_batches"] = state["degraded_batches"]
    stats["executable_set"] = state["executable_set"]
