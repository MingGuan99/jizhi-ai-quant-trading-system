"""计划任务唯一发布收据解析：只生成显式调用参数，不执行 shell。"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass

from typing import Mapping
from .errors import MarketDataContractError
from .lane_resolver import LANE_BATCHES, LaneInputResolution, resolve_lane_input

import datetime as dt
import hashlib
import json
import re
import sqlite3
import time
from pathlib import Path
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ, now_cn
from my_trader_pkg.env_utils import env_str_raw

from .errors import MarketInputError
from .pack import LANE_CUTOFF_IDS, MarketInputPack
from .provider import validate_production_source_kind, validate_provider_binding
from .publication_projection import publication_degradation
from .registry import get_batch_requirement

#: 以 ``--market-input-pack`` 接收统一行情包的股票池批次；唯一权威，preflight 与
#: run_batch 的同名集合由测试钉成与本集合相等。bc_validate 借用 bc_scan 需求（BC-12）；
#: lt_core 借用 lt_scan 需求（ARC-02b，盘后只读同一份包）。
PACK_BATCHES = frozenset({"lt_scan", "lt_core", "mt_scan", "ms_scan", "bc_scan", "bc_validate"})
SCHEDULED_PACK_BATCHES = frozenset(LANE_CUTOFF_IDS) | PACK_BATCHES
SCHEDULED_INPUT_BATCHES = SCHEDULED_PACK_BATCHES | {"intensity"}
PUBLICATION_RECEIPT = "market-input-pack-switch.json"
_MAX_PUBLICATION_VERSIONS = 64
_HISTORICAL_LOOKUP_SECONDS = 10.0
_MAX_HISTORICAL_RECEIPT_BYTES = 64 * 1024
_ARCHIVE_TOKEN_LENGTH = 16


def scheduled_invocation_identity() -> tuple[str, str, str]:
    return (
        env_str_raw("MT_PROJECT_INVOCATION_ID", "").strip(),
        env_str_raw("MT_PROJECT_TASK_ID", "").strip(),
        env_str_raw("MT_PROJECT_SLOT", "").strip(),
    )


def scheduled_input_now(batch: str) -> dt.datetime:
    """正式行情分派使用北京时间墙钟，避免测试时钟覆盖复活过时账本。"""
    if batch in SCHEDULED_PACK_BATCHES and any(scheduled_invocation_identity()):
        return dt.datetime.now(tz=CN_TZ)
    return now_cn()


def _contained_path(value: object, root: Path) -> Path:
    if not isinstance(value, str):
        raise MarketInputError("调度证据缺少绝对路径")
    path = Path(value)
    if (
        not path.is_absolute()
        or ".." in path.parts
        or path == root
        or not path.is_relative_to(root)
        or path.resolve() != path
    ):
        raise MarketInputError("调度证据路径越界或经过重定向")
    return path


def _archive_token_matches(token: str, digest: str) -> bool:
    return token == digest or token == digest[:_ARCHIVE_TOKEN_LENGTH]


def _invocation_input_evidence(
    batch: str, state_dir: Path, day: dt.date, current: dt.datetime
) -> Mapping[str, Any] | None:
    """环境只定位调用，输入证明只读取已提交注册对应的同轮账本。"""
    from my_trader_pkg.common.project_schedule import (
        REGISTRATION_RECEIPT,
        SlotLedger,
        validate_invocation_start,
    )
    from my_trader_pkg.common.runtime_paths import runtime_data_dirs

    invocation, task, slot = scheduled_invocation_identity()
    if not any((invocation, task, slot)):
        return None
    expected_task = f"mynautilustrader_intel_{batch}"
    if not all((invocation, task, slot)) or (
        task != expected_task and (batch, task) != ("bc_scan", f"{expected_task}_retry")
    ):
        raise MarketInputError("项目调度调用身份残缺或任务与批次不一致")
    if day != current.date():
        raise MarketInputError("项目调度调用业务日不一致")
    state = Path(env_str_raw("MT_TASK_STATE_ROOT", ""))
    if not state.is_absolute() or state.resolve() != state:
        raise MarketInputError("项目调度状态根必须是可信绝对路径")
    if state_dir != runtime_data_dirs(state)["lakehouse"] or state_dir.resolve() != state_dir:
        raise MarketInputError("行情调度状态目录与注册状态根不一致")
    ledger = _contained_path(str(state / "data/project_schedule.sqlite"), state)
    registration = _contained_path(str(state / REGISTRATION_RECEIPT), state)
    row = SlotLedger.read_only(ledger, task, slot)
    validate_invocation_start(task, slot, current, invocation_id=invocation, state_root=state)
    # 校验前后必须看到同一份 running 记录，避免消费已变动的批准。
    if row is None or row[0] != "running" or row != SlotLedger.read_only(ledger, task, slot):
        raise MarketInputError("项目调度 running 调用记录不可确认")
    record = json.loads(row[1])
    registration_id = record.get("registration_id")
    if not isinstance(registration_id, str) or not registration_id.strip():
        raise MarketInputError("项目调度调用缺少注册身份")
    committed = json.loads(registration.read_bytes())
    if (
        committed.get("registration_state") != "committed"
        or committed.get("registration_id") != registration_id
        or (record.get("invocation_id"), record.get("task_id"), record.get("slot"))
        != (invocation, task, slot)
    ):
        raise MarketInputError("项目调度调用与已提交注册不一致")
    evidence = record.get("input_evidence", {})
    if not isinstance(evidence, Mapping):
        raise MarketInputError("项目调度输入证据结构非法")
    return evidence


def _invocation_approval(
    batch: str, state_dir: Path, day: dt.date, current: dt.datetime
) -> Mapping[str, Any] | None:
    evidence = _invocation_input_evidence(batch, state_dir, day, current)
    if evidence is None or "market_input" not in evidence:
        return None
    approved = evidence["market_input"]
    if not isinstance(approved, Mapping) or evidence.get("business_day") != day.isoformat():
        raise MarketInputError("项目调度行情批准证据不可确认")
    return approved


def read_scheduled_bc_environment_approval(day: dt.date, current: dt.datetime) -> Mapping[str, Any]:
    """读取 BC 主槽或补槽在业务启动前批准的 ST 环境证据。"""
    state_dir = Path(env_str_raw("MT_LAKEHOUSE_DAILY_STATE_DIR", "").strip())
    evidence = _invocation_input_evidence("bc_scan", state_dir, day, current)
    if evidence is None or evidence.get("business_day") != day.isoformat():
        raise MarketInputError("项目调度缺本次 BC 调用的同日输入证据")
    dependencies = evidence.get("dependencies")
    approved = dependencies.get("st_scan") if isinstance(dependencies, Mapping) else None
    if not isinstance(approved, Mapping):
        raise MarketInputError("项目调度缺本次 BC 调用的 ST 环境批准证明")
    return approved


def _publication_sha256(value: object) -> str:
    if not isinstance(value, str) or re.fullmatch(r"[0-9a-fA-F]{64}", value) is None:
        raise MarketInputError("发布证据缺少有效 SHA-256")
    return value.lower()


def iter_authorized_publications(
    state_dir: Path,
    *,
    business_day: dt.date,
    cutoff_id: str = "afterclose",
    allow_historical: bool = False,
) -> Iterator[tuple[Path, dict[str, Any], str]]:
    """沿 switch 的原字节摘要链读取授权；历史模式仅供只读快照消费。"""
    path = _contained_path(str(state_dir / PUBLICATION_RECEIPT), state_dir)
    expected_archive_sha = None
    expected_pack_sha = None
    previous_has_same_day_parent = False
    child_day: dt.date | None = None
    visited: set[Path] = set()
    # 历史链按请求预算读取，普通调度仍保留 64 份上限。
    started = time.monotonic() if allow_historical else 0.0
    versions = 0
    while allow_historical or versions < _MAX_PUBLICATION_VERSIONS:
        if allow_historical and time.monotonic() - started >= _HISTORICAL_LOOKUP_SECONDS:
            raise MarketInputError("历史行情发布授权归档链超过读取时间预算")
        versions += 1
        if path in visited:
            raise MarketInputError("行情发布授权归档链出现循环")
        visited.add(path)
        if allow_historical:
            with path.open("rb") as handle:
                raw = handle.read(_MAX_HISTORICAL_RECEIPT_BYTES + 1)
            if len(raw) > _MAX_HISTORICAL_RECEIPT_BYTES:
                raise MarketInputError("历史行情发布授权收据超过读取大小上限")
        else:
            raw = path.read_bytes()
        raw_sha = hashlib.sha256(raw).hexdigest()
        if expected_archive_sha is not None and raw_sha != expected_archive_sha:
            raise MarketInputError("行情发布授权归档原字节摘要不符")
        publication = json.loads(raw)
        if (
            not isinstance(publication, dict)
            or publication.get("status") != "PASS"
            or type(publication.get("rc", 0)) is not int
            or publication.get("rc", 0) != 0
            or publication.get("cutoff_id") != cutoff_id
        ):
            raise MarketInputError("行情归档链包含未经授权的发布收据")
        _contained_path(publication.get("target_path"), state_dir)
        current_sha = _publication_sha256(
            publication.get("new_pack_sha256") or publication.get("pack_sha256")
        )
        if expected_pack_sha is not None and not _archive_token_matches(
            expected_pack_sha, current_sha
        ):
            raise MarketInputError("行情发布授权归档版本不一致")
        if (
            "pack_sha256" in publication
            and _publication_sha256(publication["pack_sha256"]) != current_sha
        ):
            raise MarketInputError("行情发布授权包摘要相互矛盾")
        executable = publication.get("executable_set")
        if not isinstance(executable, list) or not executable:
            raise MarketInputError("行情发布授权缺少可执行批次集合")
        try:
            publication_day = dt.date.fromisoformat(publication["business_day"])
        except (KeyError, TypeError, ValueError) as exc:
            raise MarketInputError("行情归档链发布收据业务日无效") from exc
        if publication["business_day"] != publication_day.isoformat():
            raise MarketInputError("行情归档链发布收据业务日非法")
        if (
            allow_historical
            and child_day is not None
            and (
                publication_day > child_day
                or previous_has_same_day_parent
                and publication_day != child_day
            )
        ):
            raise MarketInputError("行情发布授权归档业务日顺序或父包关系不符")
        if publication_day != business_day:
            if allow_historical:
                if publication_day < business_day:
                    return
            elif expected_archive_sha is not None and not previous_has_same_day_parent:
                return  # 换日归档只保留旧时点证据，不能沿它消费今天的行情。
            else:
                raise MarketInputError("行情归档链发布收据业务日不一致")
        else:
            yield path, publication, raw_sha
        reference = publication.get("previous_publication_reference")
        previous_pack = publication.get("previous_pack_sha256")
        if reference is None:
            return
        if not isinstance(reference, Mapping):
            raise MarketInputError("行情发布授权归档引用非法")
        expected_archive_sha = _publication_sha256(reference.get("sha256"))
        path = _contained_path(reference.get("path"), state_dir)
        if path.parent.parent != state_dir / "market-input-pack-runs" or not (
            path.name == f"publication-{expected_archive_sha}.json"
            or path.name == f"publication-{expected_archive_sha[:16]}.json"
        ):
            raise MarketInputError("行情发布授权归档位置不符")
        # 原已授权版本过期也会归档，此时写方可省略可复用 parent 的包摘要。
        previous_has_same_day_parent = previous_pack is not None
        child_day = publication_day
        expected_pack_sha = path.parent.name
        if previous_has_same_day_parent and not _archive_token_matches(
            expected_pack_sha, _publication_sha256(previous_pack)
        ):
            raise MarketInputError("行情发布授权归档父包摘要不符")
    raise MarketInputError("行情发布授权归档链超过读取上限")


def _approved_publication(
    switch: Path,
    approved: Mapping[str, Any],
    *,
    batch: str,
    day: dt.date,
    cutoff_id: str,
) -> tuple[dict[str, Any], str]:
    state = switch.parent
    if (
        approved.get("status") != "PASS"
        or type(approved.get("rc")) is not int
        or approved["rc"] != 0
        or approved.get("batch") != batch
        or approved.get("executable_set") != [batch]
        or approved.get("business_day") != day.isoformat()
        or approved.get("cutoff_id") != cutoff_id
        or _contained_path(approved.get("publication_receipt"), state) != switch
    ):
        raise MarketInputError("项目调度行情批准身份、业务日或截面不一致")
    target = _contained_path(approved.get("target_path"), state)
    pack_sha = _publication_sha256(approved.get("pack_sha256"))
    receipt_sha = (
        _publication_sha256(approved["publication_receipt_sha256"])
        if "publication_receipt_sha256" in approved
        else None
    )
    match = None
    for _, publication, raw_sha in iter_authorized_publications(
        state, business_day=day, cutoff_id=cutoff_id
    ):
        current_sha = _publication_sha256(
            publication.get("new_pack_sha256") or publication.get("pack_sha256")
        )
        if (
            Path(publication["target_path"]) == target
            and current_sha == pack_sha
            and batch in publication["executable_set"]
        ):
            if raw_sha == receipt_sha:
                return publication, raw_sha
            if receipt_sha is None:
                if match is not None:
                    raise MarketInputError("行情发布授权归档匹配不唯一")
                match = publication, raw_sha
    if match is not None:
        return match
    raise MarketInputError("找不到本轮批准的行情发布原件")


def _publication_degradation(publication: Mapping[str, Any]) -> dict[str, Any]:
    """只读透传发布缩水字段；任何异常形态都不得升级成新的阻断条件。

    判据唯一实现在 ``publication_projection.publication_state``（同一函数服务发布回执与
    调度调用），此处只取降级子集：``executable_set`` 在本返回值里是「本次调用
    被授权的单批」，不能被包级可执行集合覆盖。
    """
    return publication_degradation(publication)


def _upstream_slot_states(day: dt.date, state: Path) -> str:
    """只读列出当日行情发布槽状态与简短原因，账本不可读时保留原拒绝。"""
    from my_trader_pkg.common.project_schedule import MARKET_PRIMARY, MARKET_RETRY, SlotLedger

    task_root = env_str_raw("MT_TASK_STATE_ROOT", "").strip()
    # 状态根布局唯一权威 runtime_data_dirs：lakehouse = <根>/data/lakehouse。
    data = Path(task_root) / "data" if task_root else state.parent
    ledger = data / "project_schedule.sqlite"
    try:
        if not ledger.is_file():
            return f"账本不可得({ledger})"
        rows = SlotLedger.day_rows_read_only(ledger, (MARKET_PRIMARY, MARKET_RETRY), day)
    except (OSError, ValueError, sqlite3.Error) as exc:  # 诊断附注不得掩盖原拒绝
        return f"账本不可读({type(exc).__name__})"
    if not rows:
        return "当日无槽位"
    states = []
    for task, slot, status, detail in rows:
        note = ""
        if isinstance(detail, str) and detail and not detail.lstrip().startswith("{"):
            note = f"({detail[:40]})"
        states.append(f"{task}@{slot}={status}{note}")
    return "; ".join(states)


def _cross_day_reason(publication: Mapping[str, Any], day: dt.date, state: Path) -> str:
    """跨日拒绝须点名开关收据业务日与上游槽位终态（UP-10），不只说“不一致”。"""
    return (
        f"发布收据业务日不一致，拒绝跨日复用：开关收据业务日="
        f"{publication.get('business_day') or '缺失'}，目标业务日={day.isoformat()}，"
        f"上游槽位[{_upstream_slot_states(day, state)}]"
    )


def scheduled_mt_pool_day(day: dt.date) -> dt.date:
    """确认 MT 盘后正式批的行情日及下一交易日池键（= 行情日的盘后可投域标签）。"""
    from my_trader_pkg.intel.universe_label import afterclose_universe_label
    from my_trader_pkg.market.trading_session import is_trading_day_strict

    if not is_trading_day_strict(day):
        raise MarketInputError(f"MT 行情日 {day} 未获交易日历确认")
    pool_day = afterclose_universe_label(day)
    if pool_day <= day or not is_trading_day_strict(pool_day):
        raise MarketInputError(f"MT 池业务日 {pool_day} 未获下一交易日确认")
    return pool_day


def resolve_scheduled_input(
    batch: str,
    *,
    state_dir: str,
    business_day: str = "today-cn",
    cutoff_id: str = "afterclose",
    bind_invocation: bool = False,
) -> dict[str, Any]:
    """钉住同一次发布的 path/SHA/业务日，拒绝旧包、半成品及未授权批次。"""
    if batch not in SCHEDULED_INPUT_BATCHES:
        raise MarketInputError(f"未登记的行情调度批次: {batch}")
    if not state_dir.strip() or not Path(state_dir).is_absolute():
        raise MarketInputError("MT_LAKEHOUSE_DAILY_STATE_DIR 必须显式配置绝对路径")
    current = scheduled_input_now(batch) if bind_invocation else now_cn()
    day = current.date() if business_day == "today-cn" else dt.date.fromisoformat(business_day)
    if cutoff_id != "afterclose":
        raise MarketInputError("调度输入只接受 afterclose 截面")
    if batch == "intensity":
        return _resolve_scheduled_theme_input(state_dir=state_dir, day=day, current=current)
    state = Path(state_dir)
    publication_path = state / PUBLICATION_RECEIPT
    approved = _invocation_approval(batch, state, day, current) if bind_invocation else None
    if approved is None:
        raw = publication_path.read_bytes()
        publication = json.loads(raw)
        receipt_sha = hashlib.sha256(raw).hexdigest()
    else:
        publication, receipt_sha = _approved_publication(
            publication_path, approved, batch=batch, day=day, cutoff_id=cutoff_id
        )
    if not isinstance(publication, dict) or publication.get("status") != "PASS":
        raise MarketInputError("发布收据未达到 PASS")
    if publication.get("rc", 0) != 0:
        raise MarketInputError("发布收据 PASS 与非零退出码矛盾")
    if publication.get("business_day") != day.isoformat():
        raise MarketInputError(_cross_day_reason(publication, day, state))
    if publication.get("cutoff_id") != cutoff_id:
        raise MarketInputError("发布收据 cutoff_id 不一致")
    executable = publication.get("executable_set")
    if not isinstance(executable, list) or batch not in executable:
        raise MarketInputError(f"发布收据未授权执行 {batch}")
    target = _contained_path(publication.get("target_path"), state)
    digest = publication.get("new_pack_sha256") or publication.get("pack_sha256")
    if not isinstance(digest, str) or re.fullmatch(r"[0-9a-fA-F]{64}", digest) is None:
        raise MarketInputError("发布收据缺少有效 pack SHA-256")
    pack = MarketInputPack.read(target, expected_sha256=digest, verify_references=True)
    payload = pack.validate_for_batch(
        batch,
        verify_references=True,
        expected_business_day=day,
        expected_cutoff_id=cutoff_id,
    )
    if payload["purpose"] != "production":
        raise MarketInputError("计划任务只消费 production 输入包")
    for name in get_batch_requirement(batch).required:
        if name in payload["datasets"]:
            item = payload["datasets"][name]
            validate_production_source_kind(str(item.get("source_kind", "")), profile=item)
            validate_provider_binding(payload["datasets"][name])
    created = dt.datetime.fromisoformat(payload["created_at"].replace("Z", "+00:00"))
    expires = dt.datetime.fromisoformat(payload["expires_at"].replace("Z", "+00:00"))
    as_of = dt.datetime.fromisoformat(payload["as_of"].replace("Z", "+00:00"))
    if expires <= current or expires <= created or as_of > current:
        raise MarketInputError("行情输入包已过期或截面时间无效")
    input_flag = "--market-input-pack" if batch in PACK_BATCHES else "--market-input"
    argv = [
        "--batch",
        batch,
        input_flag,
        str(target),
        "--market-input-sha256",
        pack.pack_sha256,
    ]
    if batch == "mt_scan":
        # MT 的 --date 进入显式回放。正式批用已绑定行情日的 pack 走自动次日语义。
        calendar_evidence = {"pool_day": scheduled_mt_pool_day(day).isoformat()}
    else:
        argv.extend(("--date", day.strftime("%Y%m%d")))
        calendar_evidence = {}
    return {
        "status": "PASS",
        "rc": 0,
        "batch": batch,
        "publication_receipt": str(publication_path),
        "publication_receipt_sha256": receipt_sha,
        "target_path": str(target),
        "pack_sha256": pack.pack_sha256,
        "pack_expires_at": payload["expires_at"],
        "business_day": day.isoformat(),
        "cutoff_id": cutoff_id,
        "published_at": publication.get("timestamp"),
        "executable_set": [batch],
        "run_batch_argv": argv,
        "preserve_previous": True,
        **calendar_evidence,
        **_publication_degradation(publication),
    }


def _resolve_scheduled_theme_input(
    *,
    state_dir: str,
    day: dt.date,
    current: dt.datetime,
) -> dict[str, Any]:
    """唯一 caller 的题材专属分支：同轮身份冻结两源，不冒充行情 pack。"""
    from my_trader_pkg.common.project_schedule import validate_invocation_start
    from my_trader_pkg.intel.config import IntelConfig
    from my_trader_pkg.intel.store import IntelStore
    from my_trader_pkg.intel.theme_input_contract import (
        freeze_published_theme_input,
        validate_theme_input,
    )
    from my_trader_pkg.market.data_quality import QualityRunStore

    invocation, task, slot = scheduled_invocation_identity()
    if not all((invocation, task, slot)):
        raise MarketInputError(
            "题材调度必须提供完整同轮派发身份；人工补跑走 "
            "`python -m my_trader_pkg.common.manual_approval --task mynautilustrader_intel_intensity`"
            "（物理任务须已启用，契约齐全）或裸跑 "
            "`python -m my_trader_pkg.intel.run_batch --batch intensity`"
            "（血缘记 manual_no_contract，执行阻断、不可晋级）"
        )
    validate_invocation_start(task, slot, current, invocation_id=invocation)
    cfg = IntelConfig.from_env()
    quality = QualityRunStore(Path(state_dir).resolve() / "market-input-quality")
    store = IntelStore.open_read_only(cfg.db_path)
    try:
        receipt = freeze_published_theme_input(
            cfg.data_dir / "theme-inputs",
            store=store,
            business_day=day,
            invocation_id=invocation,
            quality_store=quality,
            now=current,
        )
        validate_theme_input(
            receipt,
            store=store,
            business_day=day,
            quality_store=quality,
            now=current,
            expected_invocation_id=invocation,
        )
    finally:
        store.close()
    target = receipt["receipt"]["path"]
    digest = receipt["receipt"]["sha256"]
    return {
        "status": "PASS",
        "rc": 0,
        "batch": "intensity",
        "publication_receipt": target,
        "target_path": target,
        "input_sha256": digest,
        "business_day": day.isoformat(),
        "cutoff_id": "afterclose",
        "executable_set": ["intensity"],
        "input_kind": "theme.intensity-input",
        "run_batch_argv": [
            "--batch",
            "intensity",
            "--theme-input",
            target,
            "--theme-input-sha256",
            digest,
            "--date",
            day.strftime("%Y%m%d"),
        ],
        "preserve_previous": True,
    }


from .provider import validate_production_input_source

_LANE_BATCHES = frozenset({"universe", "st_scan", "thermometer"})


@dataclass(frozen=True, slots=True)
class MarketInputInvocation:
    """已完成只读预检的批次调用信息。

    ``argv`` 可以由唯一的调度 caller 追加到批次命令；本对象不会执行它。
    ``pack_sha256`` 是规范化 MarketInputPack 摘要，不是文件 mtime 或目录名。
    """

    batch: str
    pack_path: Path
    pack_sha256: str
    argv: tuple[str, ...]
    resolution: LaneInputResolution

    @property
    def evidence(self) -> Mapping[str, Any]:
        return self.resolution.evidence


def _reject_daily_history_reference(path: Path) -> None:
    """把旧 daily-history reference 变成明确拒绝，而不是隐式转换/混源。"""

    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return
    if (
        isinstance(payload, Mapping)
        and payload.get("table") == "hx.stock_daily"
        and "datasets" not in payload
        and "artifacts" not in payload
    ):
        raise MarketInputError(
            "daily_history reference 不是 MarketInputPack；"
            "必须由行情 producer 发布统一 pack，禁止静默复用 daily_market_input"
        )


def _validate_provider_pairs(resolution: LaneInputResolution) -> None:
    for dataset in resolution.required:
        item = resolution.input_item(dataset)
        try:
            validate_production_input_source(
                item, dataset=dataset in resolution.pack.payload["datasets"]
            )
        except MarketDataContractError as exc:
            raise MarketInputError(
                f"{resolution.batch} 输入 {dataset} provider 绑定拒绝: {exc}"
            ) from exc


def preflight_market_input(
    pack_path: str | Path,
    batch: str,
    *,
    expected_sha256: str | None = None,
    business_day: dt.date | None = None,
    now: dt.datetime | None = None,
) -> MarketInputInvocation:
    """只读校验一个生产 pack，并构造 ``run_batch`` argv。

    ``expected_sha256`` 缺省时使用包自身规范化摘要；生产 caller 应由上游
    receipt/manifest 显式传入，避免把可变文件读取后自行当作身份来源。缺少
    digest、required dataset、provider pair、引用文件或 pack schema 时直接抛
    ``MarketInputError``，不会回退到旧日线参数或 SDK。
    """

    if batch not in LANE_BATCHES:
        raise MarketInputError(f"批次 {batch!r} 未登记 MarketInputPack 输入")
    path = Path(pack_path)
    if not path.is_absolute():
        raise MarketInputError("MarketInputPack 路径必须是绝对路径")
    _reject_daily_history_reference(path)
    if not expected_sha256:
        raise MarketInputError("生产 caller 必须显式提供 MarketInputPack SHA256")
    try:
        pack = MarketInputPack.read(
            path,
            expected_sha256=expected_sha256,
            verify_references=True,
        )
    except (OSError, TypeError, ValueError, KeyError) as exc:
        raise MarketInputError(f"MarketInputPack 读取/校验失败: {exc}") from exc

    payload = pack.payload
    declared_day = str(payload.get("business_day") or "")
    if business_day is not None and declared_day != business_day.isoformat():
        raise MarketInputError(
            f"MarketInputPack business_day={declared_day!r} 与目标日 {business_day.isoformat()!r} 不符"
        )
    resolution = resolve_lane_input(
        pack,
        batch,
        expected_sha256=pack.pack_sha256,
        verify_references=True,
        now=now or dt.datetime.now(dt.UTC),
    )
    _validate_provider_pairs(resolution)
    flag = "--market-input" if batch in _LANE_BATCHES else "--market-input-pack"
    argv = (
        "-m",
        "my_trader_pkg.intel.run_batch",
        "--batch",
        batch,
        flag,
        str(path),
        "--market-input-sha256",
        pack.pack_sha256,
    )
    return MarketInputInvocation(
        batch=batch,
        pack_path=path,
        pack_sha256=pack.pack_sha256,
        argv=argv,
        resolution=resolution,
    )
