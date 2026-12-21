"""三池（ms/lt/mt）与 bc_validate 的同调用执行证明；自 ``project_dispatch_evidence`` 按职责拆出。

只核本调用退出事实、终态心跳、行情包授权与实际消费摘要、产物版本。MS 的必需文件缺失
以及 LT/MT 的财务滞后沿用，均须有实际发布的降级证据。
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import date, datetime, time
from pathlib import Path
from typing import Any, Mapping

from my_trader_pkg.common.project_schedule import ExecutionProof
from my_trader_pkg.common.tz_utils import CN_TZ, as_cn, now_cn
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.market_data.pack import canonical_sha256
from my_trader_pkg.intel.pool_file_inputs import degrading_dimensions_ok, optional_dimension_trace
from my_trader_pkg.intel.source_registry import read_recorded_heartbeat
from my_trader_pkg.intel.store import IntelStore


def _proof_instant(value: Any, what: str) -> datetime:
    """核验带时区的业务时刻；naive 或不可解析一律拒绝，不按本地时间猜业务时刻。"""
    if not isinstance(value, str):
        raise ValueError(f"{what}不可确认")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise ValueError(f"{what}不可确认") from None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"{what}缺少时区")
    return as_cn(parsed)


def _native_identity(value: Any, what: str) -> str:
    """原生身份串不做修剪改写：空/纯空白/首尾空白/控制字符一律拒绝。"""
    if (
        not isinstance(value, str)
        or not value
        or value != value.strip()
        or any(ord(char) < 32 or ord(char) == 127 for char in value)
    ):
        raise ValueError(f"{what}不可确认")
    return value


def _pool_key_day(batch: str, slot_day: date) -> date:
    """池业务日：MS/LT 与数据日同日；MT 自动口径固定下一交易日，D/T 不可混用。"""
    from my_trader_pkg.intel.universe_label import afterclose_universe_label
    from my_trader_pkg.market.trading_session import is_trading_day_strict

    if not is_trading_day_strict(slot_day):
        raise ValueError("槽业务日不是已确认交易日")
    if batch != "mt_scan":
        return slot_day
    pool_day = afterclose_universe_label(slot_day)
    if pool_day <= slot_day or not is_trading_day_strict(pool_day):
        raise ValueError("MT 池业务日不是已确认的下一交易日")
    return pool_day


def _pool_scan_file(cfg: IntelConfig, batch: str, pool_day: date) -> tuple[Path, Any]:
    """各池产物路径与其自身 payload_hash 的唯一 helper；禁止在证据层散落拼路径。"""
    if batch == "ms_scan":
        from my_trader_pkg.intel.ms.pools import ms_pool_file_path, payload_hash

        return ms_pool_file_path(cfg, "ms.scan", pool_day), payload_hash
    if batch == "lt_scan":
        from my_trader_pkg.intel.lt.pools import lt_pool_file_path, payload_hash

        return lt_pool_file_path(cfg, "primary", pool_day), payload_hash
    from my_trader_pkg.intel.mt.pools import mt_pool_file_path, payload_hash

    return mt_pool_file_path(cfg, "primary", pool_day), payload_hash


def _pool_pack_digest(
    batch: str,
    slot_day: date,
    pool_day: date,
    record: Mapping[str, Any],
    heartbeat: Mapping[str, Any],
) -> str:
    """对账 runner 已批准的版本和这个调用实际使用的版本。"""
    input_evidence = record.get("input_evidence")
    approved = input_evidence.get("market_input") if isinstance(input_evidence, Mapping) else None
    consumed = heartbeat.get("market_input_evidence")
    if not isinstance(approved, Mapping) or not isinstance(consumed, Mapping):
        raise ValueError("缺本调用行情包授权或实际消费证据")
    expected = {
        "batch": batch,
        "business_day": slot_day.isoformat(),
        "cutoff_id": "afterclose",
    }
    if any(
        approved.get(key) != value or consumed.get(key) != value for key, value in expected.items()
    ):
        raise ValueError("本调用行情包任务、数据日或截面身份不符")
    if batch == "mt_scan" and approved.get("pool_day") != pool_day.isoformat():
        raise ValueError("MT 批准池业务日与实际产物日不符或缺失")
    executable = approved.get("executable_set")
    if (
        approved.get("status") != "PASS"
        or not isinstance(executable, list)
        or batch not in executable
    ):
        raise ValueError("本调用行情包未授权该批")
    digest = consumed.get("pack_sha256")
    if (
        not isinstance(digest, str)
        or len(digest) != 64
        or any(char not in "0123456789abcdef" for char in digest)
        or approved.get("pack_sha256") != digest
    ):
        raise ValueError("本调用行情包授权与实际消费摘要不一致")
    return digest


def _mt_scan_publication(
    cfg: IntelConfig, pool_day: date, mirror_path: Path, receipt: Any
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    """读取 MT 同一已发布代及同版本镜像。幂等重验使用本调用的终态回执。"""
    from my_trader_pkg.intel.mt import publication

    if not isinstance(receipt, Mapping) or type(receipt.get("generation")) is not int:
        raise ValueError("缺本调用 MT 发布代证据")
    if receipt.get("mirror_error") != "":
        raise ValueError("本调用 MT 发布镜像失败或状态未知")
    store = IntelStore.open_read_only(cfg.db_path)
    try:
        published = publication.read_active(store, pool=publication.POOL_MT, biz_date=pool_day)
    finally:
        store.close()
    if published is None or published.artifact_path is None:
        raise ValueError("MT 无已发布代或固定产物")
    if any(
        receipt.get(field) != getattr(published, field)
        for field in ("run_id", "generation", "input_digest", "content_digest")
    ):
        raise ValueError("MT 发布代与本调用证明不一致")
    mirror = json.loads(mirror_path.read_bytes())
    if not isinstance(mirror, dict) or canonical_sha256(mirror) != canonical_sha256(
        published.artifact
    ):
        raise ValueError("MT 旧路径镜像与已发布代不一致")
    version = {
        "path": str(published.artifact_path),
        "raw_sha256": published.artifact_sha256,
        "legacy_path": str(mirror_path),
        "publication_run_id": published.run_id,
        "publication_generation": published.generation,
        "publication_input_digest": published.input_digest,
        "publication_content_digest": published.content_digest,
        "published_at": published.published_at,
    }
    return published.artifact, version, published.input_summary


def _pool_scan_product(
    cfg: IntelConfig, batch: str, pool_day: date, heartbeat: Mapping[str, Any]
) -> tuple[dict[str, Any], Mapping[str, Any]]:
    """核验本调用写出的版本；原生业务摘要与原件字节摘要各自保留。"""
    path, entries_hash = _pool_scan_file(cfg, batch, pool_day)
    inputs: object
    if batch == "mt_scan":
        payload, version, inputs = _mt_scan_publication(
            cfg, pool_day, path, heartbeat.get("publication")
        )
    else:
        raw = path.read_bytes()
        payload = json.loads(raw)
        inputs = payload.get("meta") if isinstance(payload, dict) else None
        version = {"path": str(path), "raw_sha256": hashlib.sha256(raw).hexdigest()}
    if not isinstance(payload, dict) or payload.get("date") != pool_day.isoformat():
        raise ValueError("池产物业务日不符")
    if payload.get("snapshot_id") != "close":
        raise ValueError("池产物不是收盘扫描结论")
    entries = payload.get("entries")
    if not isinstance(entries, list) or any(not isinstance(item, dict) for item in entries):
        raise ValueError("池产物条目结构非法")
    native_hash: str | None = None
    if batch == "lt_scan":
        # LT 生产侧不写 payload_hash：有值必须可复核；无值只记原字节 SHA，
        # 绝不把文件 SHA 冒充成原生业务摘要。
        if "payload_hash" in payload:
            if payload["payload_hash"] != entries_hash(entries):
                raise ValueError("池产物摘要不可复核")
            native_hash = payload["payload_hash"]
    else:
        claimed = payload.get("payload_hash")
        if not isinstance(claimed, str) or claimed != entries_hash(entries):
            raise ValueError("池产物摘要不可复核")
        native_hash = claimed
    product = {
        **version,
        "content_sha256": canonical_sha256(payload),
        "payload_hash": native_hash,
        "payload_hash_source": "absent_native" if native_hash is None else "native",
        "generated_at": payload.get("generated_at"),
        "entries_n": len(entries),
        "pool_day": pool_day.isoformat(),
    }
    return product, inputs if isinstance(inputs, Mapping) else {}


def _sealed_financial_proof(financial: Mapping[str, Any], day: date, generated: datetime) -> None:
    """按实际消费的固定引用重验封存补件及质量原件。"""
    from my_trader_pkg.intel.market_data.daily_inputs import _state_home
    from my_trader_pkg.intel.market_data.supplemental_receipts import (
        SEAL_ROOT,
        _read_ref,
        read_supplemental_inputs,
    )

    reference = financial.get("supplemental_receipt")
    run_id = _native_identity(financial.get("producer_run_id"), "财务补件生产者身份")
    if not isinstance(reference, Mapping) or not isinstance(reference.get("path"), str):
        raise ValueError("财务封存回执缺失")
    path = Path(reference["path"])
    sealed_path = path.resolve()
    if (
        not path.is_absolute()
        or sealed_path.parent.parent != (_state_home() / SEAL_ROOT).resolve()
        or sealed_path.parent.name != run_id
        or sealed_path.name != "supplemental-receipt.json"
    ):
        raise ValueError("财务封存回执路径与生产者身份不符")
    try:
        receipt = _read_ref(reference)
    except (OSError, ValueError) as exc:
        raise ValueError(f"财务封存回执不可核验: {exc}") from exc
    if not isinstance(receipt, Mapping):
        raise ValueError("财务封存回执必须是对象")
    statuses = receipt.get("statuses")
    status = statuses.get("financial") if isinstance(statuses, Mapping) else None
    if (
        not isinstance(status, Mapping)
        or status.get("status") != "PASS"
        or receipt.get("producer_run_id") != run_id
    ):
        raise ValueError("财务封存回执生产者或质量状态不符")
    datasets = receipt.get("datasets")
    if not isinstance(datasets, Mapping) or not isinstance(datasets.get("financial"), Mapping):
        raise ValueError("财务封存回执数据集结构不符")
    # 质量收据按当前读取时刻复核，再用固化时间戳核它在原发布时已存在。
    midnight = datetime.combine(day, time(), CN_TZ)
    window = max(300.0, (now_cn() - midnight).total_seconds() + 60.0)
    specs = read_supplemental_inputs(
        reference,
        business_day=day,
        snapshot_sha256=receipt["daily_snapshot_sha256"],
        quality_window_s=window,
    )
    spec = specs.get("financial")
    if not isinstance(spec, Mapping):
        raise ValueError("财务封存回执未证明财务行原件")
    rows = spec.get("payload")
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise ValueError("财务封存回执未证明财务行原件")
    if status.get("quality_run_id") != spec["quality"]["run_id"]:
        raise ValueError("财务封存回执质量运行身份与原件不一致")
    # reader 已校验该 manifest，按同一引用的摘要读取当时的可用时点。
    manifest = _read_ref(spec["manifest_ref"])
    if (
        _proof_instant(spec["source_observed_at"], "财务补件观察时点") > generated
        or _proof_instant(spec["collection_receipt"]["as_of"], "财务补件采集时点") > generated
        or _proof_instant(manifest["available_at"], "财务补件可用时点") > generated
        or _proof_instant(manifest["as_of"], "财务补件清单截至时点") > generated
        or spec["quality"]["created_at"] > generated.timestamp()
    ):
        raise ValueError("财务补件时点晚于池产物生成")


def _financial_lag_proof(
    inputs: Mapping[str, Any],
    batch: str,
    slot_day: date,
    pool_day: date,
    pack_sha256: str,
    generated: datetime,
) -> dict[str, Any]:
    """复算 D 到补件的交易日差，按实际池业务日核披露窗口上限。"""
    from my_trader_pkg.intel.market_data.financial_lag import (
        SOURCE_SEALED_SUPPLEMENT,
        financial_lag_cap,
    )
    from my_trader_pkg.market.trading_session import is_trading_day_strict, previous_trading_day

    financial = inputs.get("financial")
    if (
        not isinstance(financial, Mapping)
        or financial.get("source") != SOURCE_SEALED_SUPPLEMENT
        or financial.get("degraded") is not True
    ):
        raise ValueError("缺该批实际发布的降级证据")
    if batch == "mt_scan":
        pack = inputs.get("market_input_pack")
        if (
            inputs.get("input_day") != slot_day.isoformat()
            or inputs.get("pool_day") != pool_day.isoformat()
            or not isinstance(pack, Mapping)
            or pack.get("pack_sha256") != pack_sha256
        ):
            raise ValueError("MT 发布输入与本调用的行情包或业务日不符")
    lag, claimed_cap = financial.get("lag_trading_days"), financial.get("max_lag_trading_days")
    cap = financial_lag_cap(pool_day)
    if (
        type(lag) is not int
        or not 0 <= lag <= cap
        or type(claimed_cap) is not int
        or claimed_cap != cap
    ):
        raise ValueError("财务滞后或池业务日上限不符")
    day = slot_day
    for _ in range(lag):
        previous = previous_trading_day(day)
        if previous >= day or not is_trading_day_strict(previous):
            raise ValueError("财务滞后交易日不可确认")
        day = previous
    if financial.get("financial_as_of") != day.isoformat():
        raise ValueError("财务滞后交易日数与补件日期不符")
    _sealed_financial_proof(financial, day, generated)
    return dict(financial)


@dataclass(frozen=True)
class _CallTerminal:
    """已核的同调用退出事实与终态心跳（三池与 bc_validate 共用前段判据）。"""

    registration_id: str
    started: datetime
    finished: datetime
    heartbeat: Mapping[str, Any]
    heartbeat_at: datetime
    degraded: bool


def _same_call_terminal(
    cfg: IntelConfig,
    task_id: str,
    batch: str,
    slot_day: date,
    record: Mapping[str, Any],
    invocation_id: str,
    rc: int,
) -> ExecutionProof | _CallTerminal:
    """核本调用身份、执行区间、退出码与终态心跳；未真实完成时直接返回 failed 证明。"""
    registration_id = _native_identity(record.get("registration_id"), "调用注册身份")
    _native_identity(invocation_id, "原生调用身份")
    completion = record.get("completion_status")
    if record.get("not_started") is True or completion in (
        "missed",
        "skipped",
        "blocked",
        "waiting",
    ):
        return ExecutionProof(
            "failed",
            "本调用未真实完成或业务截止未满足",
            {"invocation_id": invocation_id, "returncode": rc},
        )
    if (
        record.get("slot")
        and record.get("project_slot")
        and record["slot"] != record["project_slot"]
    ):
        raise ValueError("调用槽身份自相矛盾")
    slot = record.get("slot") or record.get("project_slot")
    slot_at = _proof_instant(slot, "调用槽业务日")
    started = _proof_instant(record.get("started_at"), "调用开始时刻")
    finished = _proof_instant(record.get("finished_at"), "调用结束时刻")
    if (
        not slot_at <= started <= finished
        or started.date() != slot_day
        or finished.date() != slot_day
    ):
        raise ValueError("调用执行区间与本次槽业务日不符")
    if slot_at.date() != slot_day:
        raise ValueError("调用槽业务日与本次派发不符")
    if record.get("business_cutoff"):
        cutoff = _proof_instant(record.get("business_cutoff"), "业务输出截止")
        if finished > cutoff:
            return ExecutionProof(
                "failed",
                "业务输出截止后才完成",
                {"invocation_id": invocation_id, "returncode": rc},
            )
    # Windows runner 把所有非零退出标成 failed，rc=1 还须向批次取证。
    if completion == "failed" and rc != 1:
        return ExecutionProof(
            "failed", "同调用失败", {"invocation_id": invocation_id, "returncode": rc}
        )
    if (rc, completion) not in ((0, "completed"), (1, "failed")) or record.get("execution_error"):
        raise ValueError("调用退出码与终态记录不可确认")
    heartbeat = read_recorded_heartbeat(cfg.data_dir, batch)
    if not heartbeat or (
        heartbeat.get("project_invocation_id") != invocation_id
        or heartbeat.get("project_task_id") != task_id
        or heartbeat.get("project_slot") != slot
        or heartbeat.get("date") != slot_day.isoformat()
        or heartbeat.get("ok") is not True
        or heartbeat.get("mode") == "skip"
        or heartbeat.get("blocked") is True
        or heartbeat.get("preserve_previous") is True
    ):
        raise ValueError("终态心跳不属于本调用或未证明实际完成")
    heartbeat_at = _proof_instant(heartbeat.get("ts"), "终态心跳时刻")
    if not started <= heartbeat_at <= finished:
        raise ValueError("终态心跳不属于本次调用时间区间")
    degraded = heartbeat.get("degraded")
    if type(degraded) is not bool or degraded != (rc == 1):
        raise ValueError("终态心跳的降级状态与退出码不符")
    return _CallTerminal(registration_id, started, finished, heartbeat, heartbeat_at, degraded)


def _pool_scan_execution_proof(
    cfg: IntelConfig,
    task_id: str,
    batch: str,
    slot_day: date,
    record: Mapping[str, Any],
    invocation_id: str,
    rc: int,
) -> ExecutionProof:
    """三池同调用终态核验，降级完成保留自己的状态。"""
    terminal = _same_call_terminal(cfg, task_id, batch, slot_day, record, invocation_id, rc)
    if isinstance(terminal, ExecutionProof):
        return terminal
    registration_id = terminal.registration_id
    started, finished = terminal.started, terminal.finished
    heartbeat, heartbeat_at, degraded = terminal.heartbeat, terminal.heartbeat_at, terminal.degraded
    missing_dimensions = heartbeat.get("missing_file_dimensions")
    if degraded:
        if batch == "ms_scan" and not degrading_dimensions_ok(batch, missing_dimensions):
            raise ValueError("缺该批实际发布的降级证据")
        if batch != "ms_scan" and missing_dimensions:
            raise ValueError("财务滞后降级不能为必需文件缺失提供发布证明")
    pool_day = _pool_key_day(batch, slot_day)
    digest = _pool_pack_digest(batch, slot_day, pool_day, record, heartbeat)
    product, inputs = _pool_scan_product(cfg, batch, pool_day, heartbeat)
    generated = _proof_instant(product["generated_at"], "池产物生成时刻")
    if batch == "mt_scan":
        published_at = _proof_instant(product["published_at"], "MT 产物发布时间")
        if (
            generated.date() != slot_day
            or published_at.date() != slot_day
            or max(generated, published_at) > heartbeat_at
        ):
            raise ValueError("MT 产物生成或发布时点与本调用不符")
    else:
        if not started <= generated <= heartbeat_at:
            raise ValueError("池产物不属于本次调用时间区间")
        output = heartbeat.get("pool_scan_output")
        if (
            not isinstance(output, Mapping)
            or output.get("content_sha256") != product["content_sha256"]
        ):
            raise ValueError("本调用的池产物版本缺失或不符")
    degradation_evidence = {}
    if degraded:
        if batch == "ms_scan":
            degradation_evidence["missing_file_dimensions"] = missing_dimensions
        else:
            degradation_evidence["financial"] = _financial_lag_proof(
                inputs, batch, slot_day, pool_day, digest, generated
            )
    pool_outcome = "degraded" if degraded else "published" if product["entries_n"] else "empty"
    return ExecutionProof(
        "degraded_completed" if degraded else "succeeded",
        "同调用已发布降级结论" if degraded else "同调用退出与池产物一致",
        {
            "invocation_id": invocation_id,
            "registration_id": registration_id,
            "task_id": task_id,
            "batch": batch,
            "data_day": slot_day.isoformat(),
            **product,
            "generated_at": generated.isoformat(),
            "returncode": rc,
            "pack_sha256": digest,
            "quality": "degraded" if degraded else "healthy",
            "pool_outcome": pool_outcome,
            **degradation_evidence,
            **optional_dimension_trace(heartbeat),
            "started_at": started.isoformat(),
            "finished_at": finished.isoformat(),
            "heartbeat_at": heartbeat_at.isoformat(),
        },
    )


def _bc_validate_execution_proof(
    cfg: IntelConfig,
    task_id: str,
    slot_day: date,
    record: Mapping[str, Any],
    invocation_id: str,
    rc: int,
) -> ExecutionProof:
    """bc_validate 同调用终态：心跳与报告的 pack 血缘须与本调用批准证据一致（BC-12）。"""
    from my_trader_pkg.intel.bc.validate import MARKET_INPUT_PACK_MODE, validate_report_path

    batch = "bc_validate"
    terminal = _same_call_terminal(cfg, task_id, batch, slot_day, record, invocation_id, rc)
    if isinstance(terminal, ExecutionProof):
        return terminal
    heartbeat = terminal.heartbeat
    if heartbeat.get("market_input_mode") != MARKET_INPUT_PACK_MODE:
        raise ValueError("本调用未经统一行情包取数")
    digest = _pool_pack_digest(batch, slot_day, slot_day, record, heartbeat)
    path = validate_report_path(cfg, slot_day)
    raw = path.read_bytes()
    payload = json.loads(raw)
    if not isinstance(payload, dict) or payload.get("date") != slot_day.isoformat():
        raise ValueError("验证报告业务日不符")
    generated = _proof_instant(payload.get("generated_at"), "验证报告生成时刻")
    if not terminal.started <= generated <= terminal.heartbeat_at:
        raise ValueError("验证报告不属于本次调用时间区间")
    report = payload.get("report")
    binding = report.get("market_input") if isinstance(report, Mapping) else None
    if (
        not isinstance(binding, Mapping)
        or binding.get("mode") != MARKET_INPUT_PACK_MODE
        or binding.get("pack_sha256") != digest
    ):
        raise ValueError("验证报告的取数血缘与本调用批准行情包不符")
    if heartbeat.get("bc_validate_report_sha256") != canonical_sha256(payload):
        raise ValueError("验证报告摘要与本调用终态心跳不符")
    return ExecutionProof(
        "degraded_completed" if terminal.degraded else "succeeded",
        "同调用已完成降级验证" if terminal.degraded else "同调用退出与验证报告一致",
        {
            "invocation_id": invocation_id,
            "registration_id": terminal.registration_id,
            "task_id": task_id,
            "batch": batch,
            "data_day": slot_day.isoformat(),
            "path": str(path),
            "raw_sha256": hashlib.sha256(raw).hexdigest(),
            "generated_at": generated.isoformat(),
            "returncode": rc,
            "pack_sha256": digest,
            "quality": "degraded" if terminal.degraded else "healthy",
            "started_at": terminal.started.isoformat(),
            "finished_at": terminal.finished.isoformat(),
            "heartbeat_at": terminal.heartbeat_at.isoformat(),
        },
    )


def universe_gate_reason(summary: Mapping[str, Any], day: date) -> str:
    """可投域未过闸时的**具名原因**（D-13：missed 明细须说清卡在哪一项，而非泛称质量未通过）。"""
    if summary.get("available") is not True:
        return f"{day.isoformat()} 无可投域快照（{summary.get('reason') or 'available=False'}）"
    parts = []
    if summary.get("metadata_degraded") is True:
        parts.append(
            f"详情覆盖率 {summary.get('coverage')} 低于下限 {summary.get('coverage_floor')}"
        )
    if summary.get("calendar_degraded") is True:
        reasons = summary.get("calendar_degradation_reasons") or ["calendar_unconfirmed"]
        parts.append(f"批级日历降级（{'、'.join(str(item) for item in reasons)}）")
    if not parts:
        parts.append(f"degraded={summary.get('degraded')!r}")
    return f"{day.isoformat()} 可投域降级：" + "；".join(parts)
