"""项目派发的只读域证据；复用业务 reader，不维护第二套数据质量规则。"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import replace
from datetime import date, datetime, time
from pathlib import Path
from typing import Any, Callable, Mapping

from my_trader_pkg.common.next_session import CalendarUnknown
from my_trader_pkg.common.project_schedule import (
    MARKET_COMPONENT_KEY,
    MARKET_PRIMARY,
    MARKET_RETRY,
    MARKET_TERMINAL_KEY,
    DispatchGate,
    ExecutionProof,
)
from my_trader_pkg.common.project_schedule_readiness import (
    DatabaseVersion,
    DatabaseVersions,
    PublicationDigest,
)
from my_trader_pkg.common.tz_utils import as_cn
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.env_utils import env_str_raw
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.dispatch_dependency_contract import afterclose_contract_holds
from my_trader_pkg.intel.dispatch_readonly_contract import (
    LATEST_SUCCESS_SESSIONS,
    ReadonlyContractBlocked,
    latest_success_product as _latest_success_product,
)
from my_trader_pkg.intel.market_data.caller import (
    PUBLICATION_RECEIPT,
    iter_authorized_publications,
    resolve_scheduled_input,
)
from my_trader_pkg.intel.market_data.pack import MarketInputPack
from my_trader_pkg.intel.market_data.phase_contract import phase_contract_gate
from my_trader_pkg.intel.market_data.phase_proof import _instant, _terminal_heartbeat_identity
from my_trader_pkg.intel import project_degraded_retry_proof as _retry_proof
from my_trader_pkg.intel.pool_read_contract import PoolReadStatus, read_close_scan_artifact
from my_trader_pkg.intel.project_intensity_proof import (
    intensity_execution_proof as _intensity_execution_proof,
    theme_quality_store as _theme_quality_store,
)
from my_trader_pkg.intel.project_pool_scan_proof import (
    _bc_validate_execution_proof,
    _pool_scan_execution_proof,
    _proof_instant,
    universe_gate_reason,
)
from my_trader_pkg.intel.source_registry import read_recorded_heartbeat
from my_trader_pkg.intel.store import (
    IntelStore,
    read_bc_env_by_date,
    read_st_env_by_date,
    read_universe_rows,
    read_universe_summary,
    read_zt_pool_rows,
)
from my_trader_pkg.intel.zt_pool_readiness import scan_zt_pool_gate
from my_trader_pkg.market.data_quality import QualityRunStore
from my_trader_pkg.market.trading_session import previous_trading_day

_PREFIX = "mynautilustrader_intel_"
# bc_validate 借用 bc_scan 需求，派发前同样取本批已授权的 pack（BC-12，2026-11-24）。
# ARC-02b（2026-11-29）：lt_core 借用 lt_scan 需求，盘后派发同样取本批已授权 pack。
_PACK_BATCHES = {
    "universe",
    "st_scan",
    "thermometer",
    "lt_scan",
    "lt_core",
    "mt_scan",
    "ms_scan",
    "bc_scan",
    "bc_validate",
}
_POOL_SCAN_BATCHES = {"ms_scan", "lt_scan", "mt_scan"}
_SYNC_CONSUMERS = ("universe", "st_scan", "thermometer")
# 盘前池刷新机械门控的兜底时刻（2026-12-10 用户裁决 option 2）：刷新启动截止 08:00 +
# 预算 2700s + grace 60s ⇒ 最晚 08:46 结束；08:50 仍无「运行日」终态心跳，说明本次刷新
# 不可能再产出（MISSED/崩溃/被杀，含迟启动错过 08:00 截止的形态）。此时消费者必须
# 按盘后旧有效池降级继续，而不是被机械门控等到 bc_review(09:10)/st_core(09:05) 之后
# 整批 MISSED。常量与消费者门控同文件，避免在 TOML/派发两侧各维护一份截止时刻。
_PREOPEN_REFRESH_FALLBACK = time(8, 50)


def latest_success_product(
    cfg: IntelConfig,
    producer: str,
    now: datetime,
    *,
    trading_day: Callable[[date], bool] | None = None,
) -> dict[str, Any]:
    """只读产物合同的调用面：读取器经本模块属性解析，保持既有 monkeypatch 面不变。"""
    return _latest_success_product(
        cfg,
        producer,
        now,
        trading_day=trading_day,
        read_heartbeat=read_recorded_heartbeat,
        read_summary=read_universe_summary,
    )


def _batch(task_id: str) -> str:
    return task_id.removeprefix(_PREFIX) if task_id.startswith(_PREFIX) else task_id


def _input_pack(batch: str, day: date, now: datetime) -> tuple[MarketInputPack, dict[str, Any]]:
    state = env_str_raw("MT_LAKEHOUSE_DAILY_STATE_DIR").strip()
    invocation = resolve_scheduled_input(
        batch, state_dir=state, business_day=day.isoformat(), cutoff_id="afterclose"
    )
    pack = MarketInputPack.read(
        invocation["target_path"], expected_sha256=invocation["pack_sha256"], verify_references=True
    )
    _require_pack_quality(pack, batch, Path(state), now)
    return pack, invocation


def _require_pack_quality(pack: MarketInputPack, batch: str, state: Path, now: datetime) -> None:
    # 收据根由部署绑定，不能从包自报路径推导。
    pack.validate_quality_for_batch(
        batch,
        quality_store=QualityRunStore(state / "market-input-quality"),
        verify_references=True,
        daily_snapshot_cadence=True,
        now=now,
        allow_warnings=False,
    )


def _scan_product(
    cfg: IntelConfig,
    batch: str,
    day: date,
    *,
    store: IntelStore | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    if batch == "st_scan":
        from my_trader_pkg.intel.st.pool_artifacts import payload_hash as st_payload_hash
        from my_trader_pkg.intel.st.pool_artifacts import st_pool_file_path

        path = st_pool_file_path(cfg, "st.scan", day)
        env = read_st_env_by_date(cfg.db_path, day.isoformat())
        hash_entries = st_payload_hash
    elif batch == "bc_scan":
        from my_trader_pkg.intel.bc.pools import bc_pool_file_path
        from my_trader_pkg.intel.bc.pools import payload_hash as bc_payload_hash

        path = bc_pool_file_path(cfg, "bc.scan", day)
        env = (
            store.bc_env_by_date(day)
            if store is not None
            else read_bc_env_by_date(cfg.db_path, day)
        )
        hash_entries = bc_payload_hash
    else:
        raise ValueError(f"没有已核的扫描产物合同: {batch}")
    return read_close_scan_artifact(path, day, env, hash_entries)


BC_VALIDATE_SCAN_LOOKBACK_TD = 20  #: bc_validate 最近有效扫描回看窗口（= 台账 20 交易日）


def _latest_bc_scan(cfg: IntelConfig, day: date, store: IntelStore) -> tuple[Any, ...]:
    """≤ day 最近一份 bc 扫描日文件；只跳过文件不存在，坏 / 降级文件照常拒绝。

    目标日环境已提交收盘扫描发布回执（BC-V2-02）时：规范日文件未落盘 ⇒ 待发布，
    不回看旧日；已落盘 ⇒ 原件摘要须与回执一致，同身份但原件被换同样拒绝。

    回看窗口内**全部**缺文件（``MISSING`` = 未采集/采集失败）时显式拒绝，不返回空
    ``entries`` 冒充真实空结论；窗口内出现下一份有效扫描（含有效空文件）即重新放行。
    """
    from my_trader_pkg.intel.bc.scan_helpers import PUBLICATION_KEY

    env_payload = (store.bc_env_by_date(day) or {}).get("payload")
    receipt = env_payload.get(PUBLICATION_KEY) if isinstance(env_payload, dict) else None
    probe = day
    missing_days: list[date] = []
    for _ in range(BC_VALIDATE_SCAN_LOOKBACK_TD):
        try:
            payload, proof = _scan_product(cfg, "bc_scan", probe, store=store)
        except FileNotFoundError:
            if probe == day:
                if receipt is not None:
                    raise ValueError("BC 验证目标日扫描已提交，规范日文件待发布") from None
                if store.bc_factors_rows(day):  # 先写因子后落文件的半份扫描
                    raise ValueError("BC 验证目标日已写因子但缺扫描日文件（半份扫描）") from None
            missing_days.append(probe)
            probe = previous_trading_day(probe)
            continue
        if (
            probe == day
            and receipt is not None
            and (not isinstance(receipt, dict) or receipt.get("sha256") != proof["sha256"])
        ):
            raise ValueError("BC 验证目标日扫描原件摘要与已提交发布不一致")
        return probe, payload, proof
    raise ValueError(
        f"BC 验证回看 {len(missing_days)} 个交易日均无可读扫描文件"
        f"（{missing_days[-1].isoformat()} 至 {day.isoformat()}，"
        f"{PoolReadStatus.MISSING.value} 未采集/采集失败，非真实空结论）"
    )


def _bc_validate_prerequisites(cfg: IntelConfig, day: date) -> dict[str, Any]:
    """只核外部产物可启动；依赖最近有效扫描而非当日初筛（当日初筛停摆曾致周批死锁）。"""
    store = IntelStore.open_read_only(cfg.db_path)
    try:
        store._conn.execute("BEGIN")
        universe = store.universe_summary(day)
        if universe.get("available") is not True or universe.get("degraded") is not False:
            raise ValueError(
                f"BC 验证目标日可投域不存在或质量未通过：{universe_gate_reason(universe, day)}"
            )
        scan_day, payload, product = _latest_bc_scan(cfg, day, store)
        # 原 scan 在 env/factors 写完后才落日文件；核 validate 真正读取的字段，
        # 拒绝只写环境、旧文件或半份因子。合法空候选不改判为数据错误。
        expected: dict[str, tuple[Any, ...]] = {}
        for entry in payload["entries"]:
            final = entry["final"]
            code = entry["code"]
            if code in expected or type(final["admitted"]) is not bool:
                raise ValueError("BC 扫描候选身份或准入字段非法")
            expected[code] = (
                int(final["admitted"]),
                final["track"],
                final["play_type"],
                final["pattern_state"],
            )
        actual: dict[str, tuple[Any, ...]] = {}
        for row in store.bc_factors_rows(scan_day) if scan_day else []:
            code = row["ts_code"]
            if code in actual or type(row["admitted"]) is not int or row["admitted"] not in (0, 1):
                raise ValueError("BC 因子候选身份或准入字段非法")
            actual[code] = (
                row["admitted"],
                row["track"],
                row["payload"]["play_type"],
                row["payload"]["pattern_state"],
            )
        if actual != expected:
            raise ValueError("BC 同日扫描文件与验证实际因子不属于完整一致结论")
        snapshot = store.bc_validation_snapshot()
        return {
            "scan": product,
            "scan_day": scan_day.isoformat() if scan_day else None,
            "universe": universe,
            "factors_n": len(actual),
            "validation_snapshot": snapshot,
            "meaning": "可启动；历史取数、attrition 和 insufficient_sample 由原批判定",
        }
    finally:
        store.close()


def _st_inputs(cfg: IntelConfig, day: date, now: datetime, pack: MarketInputPack) -> dict[str, Any]:
    from my_trader_pkg.intel.market_data.lane_resolver import resolve_lane_input
    from my_trader_pkg.intel.st.indicators import scan_input_readiness
    from my_trader_pkg.intel.st.pool_market_loader import _pack_market_loader

    rows = read_universe_rows(cfg.db_path, day)
    previous = previous_trading_day(day)
    today_zt = read_zt_pool_rows(cfg.db_path, day)
    previous_zt = read_zt_pool_rows(cfg.db_path, previous)
    codes = sorted({str(row["code"]) for row in rows + today_zt + previous_zt})
    resolution = resolve_lane_input(
        pack, "st_scan", expected_business_day=day, expected_cutoff_id="afterclose", now=now
    )
    market = _pack_market_loader(resolution, codes, day)
    closed = day < now.date() or day == now.date() and now.time().replace(tzinfo=None) >= time(15)
    result = scan_input_readiness(cfg, day, rows, today_zt, previous_zt, market, closed=closed)
    if result["hard_notes"]:
        raise ValueError("ST 输入未就绪: " + "; ".join(result["hard_notes"]))
    return {
        "feed_day": result["feed_day"],
        "bar_coverage_n": result["n_cov"],
        "producer_day": day.isoformat(),
    }


def _bc_inputs(
    cfg: IntelConfig, day: date, pack: MarketInputPack, st_env: dict[str, Any] | None
) -> dict[str, Any]:
    """BC 派发前轻量探针（A-03 步骤 4，按 R4 建议裁决（已由用户采纳））。

    只核包收据与哈希（``_input_pack`` 已按发布收据读包并校验引用摘要与质量）、涨停行绑定
    与权威文档计数，不装载全市场 K 线。行情覆盖、1d 复算涨停等全量拒写硬线仍由扫描写方
    ``scan_source_gate`` 在批内执行；文档就绪只认权威 zt_pool 文档，行情包成员行不得顶包。
    """
    from my_trader_pkg.intel.bc import params
    from my_trader_pkg.intel.bc.market_input import dispatch_limit_binding

    rows = read_universe_rows(cfg.db_path, day)
    investable = sorted({str(row["code"]) for row in rows if row.get("in_investable")})
    stage = str((st_env or {}).get("stage") or "")
    if not rows or not stage or ((st_env or {}).get("payload") or {}).get("degraded"):
        raise ValueError("BC 同日可投域为空或 ST 环境缺失/降级")
    binding = dispatch_limit_binding(pack, day, investable)
    documents_n = len(read_zt_pool_rows(cfg.db_path, day))
    upstream_ready = not (binding["limit_events_n"] and not documents_n)
    if params.load_bc_params().require_upstream and not upstream_ready:
        raise ValueError(
            f"BC 上游拒写闸未通过：行情包当日涨停 {binding['limit_events_n']} 只但权威涨停池文档 0 条"
        )
    return {
        "probe": "light",
        "pack_sha256": binding["pack_sha256"],
        "limit_events_n": binding["limit_events_n"],
        "zt_document_n": documents_n,
        "investable_n": len(investable),
        "upstream_ready": upstream_ready,
    }


def _intensity_readiness(day: date, now: datetime) -> DispatchGate:
    from my_trader_pkg.intel.theme_input_contract import inspect_published_theme_sources

    facts: dict[str, Any] = {"business_day": day.isoformat()}
    try:
        cfg = IntelConfig.from_env()
        quality = _theme_quality_store()
        store = IntelStore.open_read_only(cfg.db_path)
        try:
            result = inspect_published_theme_sources(
                cfg.data_dir / "theme-inputs",
                store=store,
                business_day=day,
                quality_store=quality,
                now=now,
            )
        finally:
            store.close()
        facts["theme_sources"] = result["sources"]
        if result["status"] != "ready":
            return DispatchGate(result["status"], result["reason"], facts)
        facts["theme_inputs"] = result["inputs"]
        facts["degraded_sources"] = degraded = result["degraded_sources"]
        note = f"（降级：{'/'.join(degraded)} 为人工补跑发布）" if degraded else ""
        return DispatchGate("ready", f"题材强度同日盘后和目标日 ADV 发布证明已核实{note}", facts)
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, sqlite3.Error) as exc:
        return DispatchGate("blocked", str(exc), facts)


def readiness(
    task_id: str,
    spec: Mapping[str, Any],
    slot_day: date,
    now: datetime,
    *,
    state: Path | None = None,
    registration: Mapping[str, Any] | None = None,
    tasks: Mapping[str, Mapping[str, Any]] | None = None,
    cross_day: bool = False,
) -> DispatchGate:
    """只确认已声明的真实输入物料；没有域合同的依赖明确阻断。

    ``cross_day`` 只给「带原槽认领的人工批复」跨日补录使用：业务日 D 的槽在
    ``carry_over_deadline(D)``（下一交易日 09:15）前可由 D+1 早晨重验；普通派发
    路径保持 fail-closed，不得据此放宽跨日闸。物料读取仍按 ``slot_day``（D），
    ``now`` 只用于墙钟新鲜度/截止判断。
    """
    if now.tzinfo is None:
        return DispatchGate("blocked", "派发证据时刻缺少时区")
    current = as_cn(now)
    if current.date() != slot_day:
        from my_trader_pkg.market.trading_session import carry_over_deadline, next_trading_day

        if not (
            cross_day
            and next_trading_day(slot_day) == current.date()
            and current < carry_over_deadline(slot_day)
        ):
            return DispatchGate("blocked", "拒绝跨业务日复用依赖")
    runtime = spec.get("runtime", {})
    if MARKET_COMPONENT_KEY in runtime:
        from my_trader_pkg.intel.market_data.phase_resume import prepare_market_component_resume

        if state is None or registration is None or tasks is None:
            return DispatchGate("blocked", "财务续办缺当前调度登记绑定")
        gate, _ = prepare_market_component_resume(
            task_id, spec, slot_day, current, state=state, registration=registration, tasks=tasks
        )
        return gate
    dependencies = runtime.get("depends_on", [])
    batch = "bc_scan" if _batch(task_id) == "bc_scan_retry" else _batch(task_id)
    contract = runtime.get("market_input", {})
    if str(contract.get("status", "")).startswith("BLOCKED"):
        return DispatchGate("blocked", "任务行情输入合同尚未闭合")
    catchup = runtime.get("catchup", "never")
    if batch == "intensity" and (
        contract.get("source") == "registered_theme_receipt" or catchup == "bounded"
    ):
        return _intensity_readiness(slot_day, current)
    point_pool_probe = (
        batch in _POOL_SCAN_BATCHES
        and runtime.get("invocation_identity") == "required"
        and contract.get("source") == "publication_receipt"
    )
    if catchup != "bounded" and not point_pool_probe:
        # 其他准点动作保留原批内门控；不升级为全平台统一数据准入。
        return DispatchGate("ready", "准点执行沿用原业务入口质量门控")
    if not dependencies and batch not in _PACK_BATCHES:
        return DispatchGate("ready", "无额外声明依赖，保留原业务入口门控")
    evidence: dict[str, Any] = {"business_day": slot_day.isoformat(), "dependencies": {}}
    try:
        cfg = IntelConfig.from_env()
        pack = None
        if batch in _PACK_BATCHES:
            pack, publication = _input_pack(batch, slot_day, current)
            evidence["market_input"] = publication
            late = phase_contract_gate(spec, publication, slot_day)
            if late is not None:
                evidence["phase_contract"] = {
                    "max_pack_published_at": (runtime.get("phase_contract") or {}).get(
                        "max_pack_published_at"
                    ),
                    "published_at": publication.get("published_at"),
                }
                return DispatchGate("blocked", late, evidence)
        if batch in {"ms_scan", "lt_scan", "mt_scan"} and pack is not None:
            # 三池消费方以真实物料就绪为准：market_data_sync 只需消费方物料可用，
            # 不要求全组件成功；afterclose 心跳也不能替代 zt_pool/LHB 实际物料。
            from my_trader_pkg.intel.project_consumer_inputs import read_consumer_inputs

            consumer = read_consumer_inputs(batch, slot_day, current, cfg=cfg, pack=pack)
            evidence["consumer_inputs"] = consumer
            status = str(consumer.get("status") or "")
            reason = str(consumer.get("reason") or status)
            if status == "READY":
                return DispatchGate("ready", reason or "消费方真实输入物料已就绪", evidence)
            return DispatchGate(
                "blocked" if status == "BLOCKED" else "waiting", reason or status, evidence
            )
        if (
            dependencies
            and runtime.get("dependency_business_day") != "same_day"
            and all(_batch(str(dep)) in LATEST_SUCCESS_SESSIONS for dep in dependencies)
        ):
            try:
                for dependency in dependencies:
                    producer = _batch(str(dependency))
                    evidence["dependencies"][producer] = latest_success_product(
                        cfg, producer, current
                    )
            except (ReadonlyContractBlocked, CalendarUnknown) as exc:
                return DispatchGate("blocked", str(exc), evidence)
            return DispatchGate("ready", "上游最近一次成功发布均在会话窗口内", evidence)
        known = {
            "afterclose",
            "universe",
            "st_scan",
            "thermometer",
            "bc_scan",
            "preopen_pool_refresh",
        }
        if any(_batch(str(dep)) not in known for dep in dependencies):
            return DispatchGate("blocked", "声明依赖尚无已核只读产物合同", evidence)
        # A-06：afterclose 依赖须有已核合同（分支表 + 清单软依赖声明）；静态合同先于下方等数闸。
        afterclose_dep = any(_batch(str(dep)) == "afterclose" for dep in dependencies)
        if afterclose_dep and not afterclose_contract_holds(batch, runtime):
            return DispatchGate("blocked", "该消费者的 afterclose 物料合同尚未核定", evidence)
        # B-02 步骤 4：bc 扫描须当日涨停池健康行就绪（任意来源）或已过 16:50 兜底（st_scan 不闸）。
        if zt_wait := scan_zt_pool_gate(batch, cfg.db_path, slot_day, current, evidence):
            return zt_wait
        dependency_day = slot_day
        if dependencies:
            # 依赖业务日合同只有两态：同日（收盘链）与上一业务日（盘前批 ST-N04）。
            # 盘前 st_core 08:30 消费的是上一交易日收盘扫描，同日产物此时必然不存在；
            # 未声明或未知取值仍 fail-closed，不放开既有跨日依赖闸。
            contract = runtime.get("dependency_business_day")
            if contract == "previous_day":
                dependency_day = previous_trading_day(slot_day)
            elif contract != "same_day":
                return DispatchGate("blocked", "跨日依赖日期合同尚未核定", evidence)
            evidence["dependency_business_day"] = {
                "contract": contract,
                "resolved_day": dependency_day.isoformat(),
            }
        for dependency in dependencies:
            producer = _batch(str(dependency))
            if producer == "universe":
                summary = read_universe_summary(cfg.db_path, dependency_day)
                if summary.get("available") is not True or summary.get("degraded") is not False:
                    raise ValueError(
                        f"同日可投域不存在或质量未通过：{universe_gate_reason(summary, dependency_day)}"
                    )
                evidence["dependencies"][producer] = summary
            elif (producer, batch) in {("st_scan", "bc_scan"), ("bc_scan", "bc_validate")}:
                continue  # BC 只消费 ST 环境、bc_validate 只依赖最近有效扫描：均在下方另核
            elif producer == "bc_scan" and batch in {
                "bc_research",
                "bc_research_retry",
                "bc_research_late",
            }:
                # D-01：研究批只核扫描已发布身份，降级扫描照常派发（批内 source_degraded 分支）。
                # C1（2026-12-07 复审）：A-08 新增的 21:30 晚槽同样领取降级扫描，集合必须覆盖
                from my_trader_pkg.intel.bc.research_guard import (
                    ScanNotPublished,
                    scan_publication_proof,
                )

                try:
                    evidence["dependencies"][producer] = scan_publication_proof(cfg, dependency_day)
                except ScanNotPublished as exc:
                    # 短码供补跑收据落 outcome；派发账本还要回答「缺的是哪一份」——
                    # 把规范日产物文件名并进未就绪原因，避免操作员只看到 scan_missing
                    # 无处定位（A-08 晚槽原有可观测性，2026-12-07 复审回归修复）。
                    from my_trader_pkg.intel.bc.pools import bc_pool_file_path

                    artifact = bc_pool_file_path(cfg, "bc.scan", dependency_day)
                    raise ValueError(f"{exc}（{artifact.name}）") from exc
            elif producer in {"st_scan", "bc_scan"}:
                _, product = _scan_product(cfg, producer, dependency_day)
                evidence["dependencies"][producer] = product
            elif producer == "thermometer":
                from my_trader_pkg.intel.thermometer import read_thermo

                thermo = read_thermo(cfg, dependency_day)
                if thermo is None or thermo.get("ok") is not True:
                    raise ValueError("同日温度计缺失或无效")
                evidence["dependencies"][producer] = {
                    "date": thermo["date"],
                    "feed": thermo.get("feed"),
                }
            elif producer == "preopen_pool_refresh":
                # 盘前池刷新机械门控：读刷新心跳，date（运行日）== 消费者槽日（D+1）才放行；
                # 不要求 ok=True（刷新失败但已终态时消费者照常读旧有效产物，避免死锁）。
                heartbeat = read_recorded_heartbeat(cfg.data_dir, "preopen_pool_refresh")
                heartbeat_day = heartbeat.get("date") if isinstance(heartbeat, Mapping) else None
                if heartbeat is not None and heartbeat_day == slot_day.isoformat():
                    evidence["dependencies"][producer] = {
                        "date": heartbeat.get("date"),
                        "ok": heartbeat.get("ok"),
                        "degraded": heartbeat.get("degraded"),
                    }
                elif as_cn(current).time() >= _PREOPEN_REFRESH_FALLBACK:
                    # 刷新最晚 08:46 结束且 08:00 后不再补跑；08:50 仍无运行日心跳 ⇒ 本次刷新
                    # 不可能再产出。降级按盘后旧有效池继续：消费者照常派发，证据留 fallback 原因。
                    evidence["dependencies"][producer] = {
                        "date": heartbeat_day,
                        "ok": None,
                        "degraded": True,
                        "fallback": "preopen_refresh_absent_after_0846",
                    }
                else:
                    # 截止前仍可能产出：waiting（此处 raise ValueError 统一走「等待」出口）。
                    raise ValueError("盘前池刷新未完成（等待终态心跳）")
        if batch == "st_scan" and pack is not None:
            evidence["business_inputs"] = _st_inputs(cfg, slot_day, current, pack)
        elif batch == "bc_scan" and pack is not None:
            from my_trader_pkg.intel.st.env import read_close_environment_proof

            st_env = read_st_env_by_date(cfg.db_path, slot_day.isoformat())
            evidence["dependencies"]["st_scan"] = read_close_environment_proof(
                cfg.st_dir, slot_day, current, st_env
            )
            evidence["business_inputs"] = _bc_inputs(cfg, slot_day, pack, st_env)
        elif batch == "bc_validate":
            evidence["business_inputs"] = _bc_validate_prerequisites(cfg, slot_day)
        return DispatchGate("ready", "原业务只读物料与质量闸已通过", evidence)
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, sqlite3.Error) as exc:
        return DispatchGate("waiting", str(exc), evidence)


def _theme_publication_paths(day: date) -> tuple[tuple[str, Path], ...]:
    from my_trader_pkg.intel.theme_input_contract import theme_publication_path

    root = IntelConfig.from_env().data_dir / "theme-inputs"
    return tuple(
        (source, theme_publication_path(root, artifact_type=f"theme.{source}", business_day=day))
        for source in ("universe", "afterclose")
    )


def _theme_publication_digests(
    gate: DispatchGate, day: date, paths: tuple[tuple[str, Path], ...]
) -> tuple[PublicationDigest, ...]:
    digests = []
    for source, path in paths:
        artifact = f"theme.{source}"
        approved = gate.evidence["theme_sources"][source]["receipt"]
        stamp, raw = PublicationDigest.capture(path)
        pointer = json.loads(raw)
        # 原域核验已核固定收据。这里只有仍指向同一收据的正式指针可供宿主复核。
        if not isinstance(pointer, dict) or (
            pointer.get("schema_version"),
            pointer.get("status"),
            pointer.get("business_day"),
            pointer.get("artifact_type"),
            pointer.get("cutoff_id"),
            pointer.get("executable_set"),
            pointer.get("target_path"),
            pointer.get("receipt_sha256"),
        ) != (
            "theme-input-publication.v1",
            "PASS",
            day.isoformat(),
            artifact,
            "afterclose",
            [],
            approved["path"],
            approved["sha256"],
        ):
            raise ValueError("题材输入核验期间发布指针已变化")
        digests.append(stamp)
    return tuple(digests)


def _observe_publications(paths: tuple[Path, ...]) -> tuple[PublicationDigest, ...] | Unknown:
    try:
        return tuple(PublicationDigest.observe(path) for path in paths)
    except (OSError, ValueError) as exc:
        return Unknown(f"无法观察发布指针文件代: {exc}")


def _observed_unready(
    gate: DispatchGate,
    observed: tuple[PublicationDigest, ...] | Unknown,
    *,
    database_version: DatabaseVersion | None | Unknown = None,
    database_required: bool = False,
) -> DispatchGate:
    known_database = None if is_unknown(database_version) else database_version
    return replace(
        gate,
        publications=() if is_unknown(observed) else observed,
        database_version=known_database,
        cache_unready=not is_unknown(observed)
        and (not database_required or known_database is not None),
    )


def registered_readiness(
    task_id: str,
    spec: Mapping[str, Any],
    day: date,
    at: datetime,
    *,
    state: Path,
    registration: Mapping[str, Any],
    tasks: Mapping[str, Mapping[str, Any]],
    read_inputs: Callable[[str, Mapping[str, Any], date, datetime], DispatchGate] = readiness,
    database_versions: DatabaseVersions | None = None,
) -> DispatchGate:
    """绑定原域读取方已核的正式发布指针，供派发认领前复核。"""
    runtime = spec.get("runtime", {})
    if MARKET_COMPONENT_KEY in runtime:
        from my_trader_pkg.intel.market_data.phase_resume import (
            _bound_daily,
            prepare_market_component_resume,
        )

        try:
            observed = _observe_publications(
                (_bound_daily(state, registration) / PUBLICATION_RECEIPT,)
            )
        except (KeyError, TypeError, ValueError) as exc:
            observed = Unknown(f"无法确认财务发布路径: {exc}")
        gate, prepared = prepare_market_component_resume(
            task_id, spec, day, at, state=state, registration=registration, tasks=tasks
        )
        if gate.status != "ready":
            return _observed_unready(gate, observed)
        if prepared is None:
            raise ValueError("财务续办缺正式首版授权")
        ref = prepared.approved_daily["publication_receipt"]
        return replace(
            gate,
            publications=(PublicationDigest.verified(Path(ref["path"]), ref["sha256"]),),
            input_expires_at=prepared.latest_start,
        )

    source = runtime.get("market_input", {}).get("source")
    batch = _batch(task_id)
    theme = source == "registered_theme_receipt" or (
        batch == "intensity" and runtime.get("catchup") == "bounded"
    )
    theme_paths = _theme_publication_paths(day) if theme else ()
    version = (
        database_versions.observe(IntelConfig.from_env().db_path)
        if theme and database_versions
        else None
    )
    if theme:
        observed = _observe_publications(tuple(path for _, path in theme_paths))
    elif source == "publication_receipt" or batch in _PACK_BATCHES or batch == "bc_scan_retry":
        state_dir = env_str_raw("MT_LAKEHOUSE_DAILY_STATE_DIR").strip()
        observed = _observe_publications((Path(state_dir) / PUBLICATION_RECEIPT,))
    else:
        observed = ()
    gate = read_inputs(task_id, spec, day, at)
    if gate.status != "ready":
        return _observed_unready(gate, observed, database_version=version, database_required=theme)
    if theme:
        if (
            database_versions is None
            or version is None
            or is_unknown(version)
            or not database_versions.is_current(version)
        ):
            raise ValueError("题材输入核验期间 SQLite 版本变化或无法确认")
        return replace(
            gate,
            publications=_theme_publication_digests(gate, day, theme_paths),
            database_version=version,
        )
    approval = gate.evidence.get("market_input")
    if source != "publication_receipt" and approval is None:
        return gate  # 无独立发布指针的物料仍由业务包装器现场复验。
    if not isinstance(approval, Mapping) or approval.get("business_day") != day.isoformat():
        raise ValueError("未取得同一业务日的正式行情发布授权")
    expiry = datetime.fromisoformat(approval["pack_expires_at"])
    if expiry.tzinfo is None or at >= expiry:
        raise ValueError("行情包有效期不成立")
    return replace(
        gate,
        publications=(
            PublicationDigest.verified(
                Path(approval["publication_receipt"]), approval["publication_receipt_sha256"]
            ),
        ),
        input_expires_at=expiry,
    )


def capture_market_terminal(record: dict[str, Any], registration: Mapping[str, Any]) -> None:
    """在同源动作仍互斥时，把本调用终态证据附到不可被后继心跳覆盖的槽账本。"""
    try:
        data = Path(registration["runtime_env"]["MT_INTEL_DATA_DIR"])
        if not data.is_absolute():
            return
        batch = (
            "market_data_sync"
            if record["task_id"] in {MARKET_PRIMARY, MARKET_RETRY}
            else "market_data_sync_financial"
        )
        heartbeat = read_recorded_heartbeat(data, batch)
        if heartbeat is None:
            return
        started = _instant(record["started_at"])
        _terminal_heartbeat_identity(
            record, heartbeat, started.date(), started, _instant(record["finished_at"])
        )
        record[MARKET_TERMINAL_KEY] = {
            key: heartbeat[key]
            for key in (
                "project_invocation_id",
                "project_task_id",
                "project_slot",
                "date",
                "ts",
                "ok",
                "degraded",
                "minute_sync",
                "sector_sync",
                "market_input",
                "market_input_financial",
            )
            if key in heartbeat
        }
    except (AttributeError, KeyError, OSError, RuntimeError, TypeError, ValueError):
        # 不影响真实进程退出结论；缺同调用业务证明的后继保持关闭。
        return


def _verify_financial_parent(
    cited: Mapping[str, Any], digest: str, day: date, finished: datetime
) -> bool:
    """财务新版接替后，按原主批结束时点复核 B2 归档的首版。"""
    state = Path(env_str_raw("MT_LAKEHOUSE_DAILY_STATE_DIR").strip())
    if not state.is_absolute():
        return False
    publications = iter_authorized_publications(state, business_day=day)
    current = next(publications, None)
    if current is None or current[1].get("new_pack_sha256") == digest:
        return False
    successor = current[1]
    if (
        successor.get("parent_pack_sha256") != digest
        or successor.get("previous_pack_sha256") != digest
        or not successor.get("project_invocation_id")
        or successor["project_invocation_id"] == cited["project_invocation_id"]
    ):
        raise ValueError("本调用与当前正式财务父版不一致")
    previous = next(publications, None)
    if previous is None or previous[1] != cited:
        raise ValueError("正式归档首版与原主批终态引用不一致")
    upgraded = MarketInputPack.read(
        successor["target_path"],
        expected_sha256=successor["new_pack_sha256"],
        verify_references=True,
    )
    if "financial" not in upgraded.payload["datasets"]:
        raise ValueError("当前正式新版没有财务数据")
    pack = MarketInputPack.read(
        cited["target_path"], expected_sha256=digest, verify_references=True
    )
    payload = pack.payload
    if (
        payload["purpose"] != "production"
        or payload["business_day"] != day.isoformat()
        or payload["cutoff_id"] != "afterclose"
        or payload["datasets"]["stock_daily"]["provenance"]["producer_run_id"]
        != cited["producer_run_id"]
        or not _instant(payload["as_of"]) <= finished < _instant(payload["expires_at"])
        or not set(_SYNC_CONSUMERS).issubset(cited["executable_set"])
    ):
        raise ValueError("财务新版归档首版与原主批的同日行情输入合同不符")
    for consumer in _SYNC_CONSUMERS:
        _require_pack_quality(pack, consumer, state, finished)
    return True


def _sync_product(
    day: date, heartbeat: Mapping[str, Any], record: Mapping[str, Any]
) -> dict[str, Any]:
    """发布后的真实只读 pack 合同加同调用心跳身份，不以水位或退出码替代成功。"""
    publication = heartbeat.get("market_input")
    if not isinstance(publication, Mapping) or publication.get("status") != "PASS":
        raise ValueError("本调用没有成功发布收据")
    if publication.get("rc") != 0 or publication.get("business_day") != day.isoformat():
        raise ValueError("本调用发布退出码或业务日无效")
    invocation_id = record["invocation_id"]
    if publication.get("project_invocation_id") != invocation_id:
        raise ValueError("原行情包发布调用身份与本调用不一致")
    finished = datetime.fromisoformat(record["finished_at"])
    digest = publication.get("new_pack_sha256") or publication.get("pack_sha256")
    if not isinstance(digest, str) or not digest:
        raise ValueError("本调用缺正式输入包摘要")
    if not (
        record.get("task_id") == MARKET_PRIMARY
        and record.get("completion_status") == "completed"
        and _verify_financial_parent(publication, digest, day, finished)
    ):
        for consumer in _SYNC_CONSUMERS:
            pack, current = _input_pack(consumer, day, finished)
            if digest != pack.pack_sha256 or digest != current["pack_sha256"]:
                raise ValueError("本调用与当前真实输入包身份不一致")
    generated = datetime.fromisoformat(publication["timestamp"])
    if generated.tzinfo is None or as_cn(generated).date() != day:
        raise ValueError("输入包发布时间缺少同日时区")
    return {
        "sha256": digest,
        "generated_at": generated.isoformat(),
        "business_day": day.isoformat(),
    }


def execution_proof(task_id: str, slot_day: date, record: Mapping[str, Any]) -> ExecutionProof:
    """成功须同调用退出事实及新产物；同日旧成功和未知都不能授权重试。"""
    if not isinstance(record, Mapping):
        return ExecutionProof("unknown", "调用记录结构非法")
    if not record:
        return ExecutionProof("absent", "无该槽调用记录")
    invocation_id = record.get("invocation_id")
    if not invocation_id or not record.get("finished_at"):
        return ExecutionProof("unknown", "调用尚无可确认退出终态")
    slot = record.get("slot") or record.get("project_slot")
    if not isinstance(slot, str):
        return ExecutionProof("unknown", "调用任务或槽业务日不可确认")
    try:
        slot_at = datetime.fromisoformat(slot)
        if (
            record.get("task_id") != task_id
            or slot_at.tzinfo is None
            or as_cn(slot_at).date() != slot_day
        ):
            raise ValueError("调用任务或槽业务日不符")
    except (TypeError, ValueError):
        return ExecutionProof("unknown", "调用任务或槽业务日不可确认")
    tree = record.get("tree_evidence")
    from my_trader_pkg.common.project_schedule_ledger import job_close_killed_evidence

    if job_close_killed_evidence(record):  # A-01：孤儿回收按 Job 归属记的 failed
        return ExecutionProof("failed", "runner 已退出，整树随 KILL_ON_JOB_CLOSE 回收")
    if not isinstance(tree, Mapping) or any(
        (
            tree.get("status") != "DRAINED",
            tree.get("tree_drained") is not True,
            tree.get("ownership") not in ("JOB", "PID_NAMESPACE"),
        )
    ):
        return ExecutionProof("unknown", "子进程树退出证据缺失或不可确认")
    rc = record.get("returncode")
    if type(rc) is not int:
        return ExecutionProof("unknown", "退出码不可判定")
    batch = _batch(task_id)
    input_evidence = record.get("input_evidence")
    if isinstance(input_evidence, Mapping) and MARKET_COMPONENT_KEY in input_evidence:
        from my_trader_pkg.intel.market_data.phase_resume import prove_market_financial_completion

        return prove_market_financial_completion(record)
    # 2026-12-03（用户授权的账本「降级完成」档）：运行器把 run_batch 的 rc=1 记成
    # completed + degraded=True；这里同步把「带 degraded 标记的 rc=1」视为完成，
    # 不再触发 rerunnable 重跑（现场：st_core 已产出作战清单却因重跑多出 __r001 修订件）。
    # 未带标记的 rc!=0 仍是失败；``intensity`` 的历史特例保持等价。
    degraded_completed = rc == 1 and record.get("degraded") is True
    intensity_degraded = batch == "intensity" and rc == 1
    if batch not in _POOL_SCAN_BATCHES | {"bc_validate"} and (
        record.get("completion_status") == "missed"
        or (
            not (intensity_degraded or degraded_completed)
            and (rc != 0 or record.get("completion_status") == "failed")
        )
    ):
        return ExecutionProof(
            "failed",
            "同调用失败或业务截止未满足",
            {"invocation_id": invocation_id, "returncode": rc},
        )
    if batch not in {
        "st_scan",
        "bc_scan",
        "bc_scan_retry",
        "market_data_sync",
        "market_data_sync_retry",
        "intensity",
        "bc_validate",
        "bc_research",  # A-05：研究批执行证明合同（rc=1 仍须报告事实支撑，非一律成功）
        *_POOL_SCAN_BATCHES,
    }:
        return ExecutionProof("unknown", "尚无该任务完整成功产物合同")
    try:
        cfg = IntelConfig.from_env()
        if batch == "bc_validate":
            if task_id != f"{_PREFIX}{batch}":
                raise ValueError("调用任务不属 bc_validate 正常派发入口")
            return _bc_validate_execution_proof(cfg, task_id, slot_day, record, invocation_id, rc)
        if batch in _POOL_SCAN_BATCHES:
            if task_id != f"{_PREFIX}{batch}":
                raise ValueError("调用任务不属该池正常派发入口")
            return _pool_scan_execution_proof(
                cfg, task_id, batch, slot_day, record, invocation_id, rc
            )
        source_batch = batch.removesuffix("_retry") if batch.endswith("_retry") else batch
        heartbeat = _retry_proof.captured_terminal(record, source_batch)  # 账本抄录优先（F2）
        if heartbeat is None:
            heartbeat = read_recorded_heartbeat(cfg.data_dir, source_batch)
        slot = record.get("slot") or record.get("project_slot")
        if (
            not slot
            or not heartbeat
            or any(
                (
                    heartbeat.get("project_invocation_id") != invocation_id,
                    heartbeat.get("project_task_id") != task_id,
                    heartbeat.get("project_slot") != slot,
                    heartbeat.get("date") != slot_day.isoformat(),
                    heartbeat.get("ok") is not True,
                )
            )
        ):
            raise ValueError("终态心跳不属于本调用或未达到健康终态")
        if source_batch == "intensity":
            return _intensity_execution_proof(cfg, slot_day, record, heartbeat, invocation_id)
        if source_batch == "bc_research":
            return _retry_proof.research_proof(cfg, slot_day, record, heartbeat, invocation_id)
        heartbeat_degraded = heartbeat.get("degraded")
        if heartbeat_degraded is not False and not (
            degraded_completed and heartbeat_degraded is True
        ):
            raise ValueError("终态心跳不属于本调用或未达到健康终态")
        if source_batch == "market_data_sync":
            product = _sync_product(slot_day, heartbeat, record)
        elif degraded_completed and source_batch == "bc_scan":  # A-05：降级产物显式放宽
            product = _retry_proof.degraded_scan_product(cfg, slot_day, heartbeat, record)
        else:
            _, product = _scan_product(cfg, source_batch, slot_day)
        started = as_cn(datetime.fromisoformat(record["started_at"]))
        finished = as_cn(datetime.fromisoformat(record["finished_at"]))
        generated = as_cn(datetime.fromisoformat(product["generated_at"]))
        heartbeat_at = as_cn(datetime.fromisoformat(heartbeat["ts"]))
        if record.get("business_cutoff") and finished > as_cn(
            datetime.fromisoformat(record["business_cutoff"])
        ):
            return ExecutionProof("failed", "业务输出截止后才完成")
        if not started <= generated <= heartbeat_at <= finished:
            raise ValueError("旧成功产物或终态时间不属于本次调用")
        evidence = {"invocation_id": invocation_id, **product}
        if degraded_completed:
            evidence["degraded"] = True
        return ExecutionProof(
            "succeeded",
            "同调用降级完成，已核对原业务产物"
            if degraded_completed
            else "同调用退出与原业务产物一致",
            evidence,
        )
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, sqlite3.Error) as exc:
        return ExecutionProof("unknown", str(exc))
