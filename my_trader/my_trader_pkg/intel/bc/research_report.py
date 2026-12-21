"""bc.watch 研究报告模型（SPEC 20261130 §8.5/§8.6/§9.3/§10.2/附录 A）。

纯函数 + 文件 IO：组装 schema、四层哈希、修订号、旧版归档、两签状态机与加载校验。
**不做批编排、不调 LLM、不碰 store** —— 那些由 ``bc.research`` 与批入口装配。

四层哈希口径（§8.5，禁止互相混用）：
- ``research_sha256``：第一签内容（头部 + 各 entry 的研究字段），**不含** signs、
  status、stats、generated_at、report_id、rev；
- ``report_sha256``：整份报告剔除该字段自身后的规范化哈希，禁止自引用；
- 任何签名只改 ``report_sha256``，不改 ``research_sha256``；
- ``second_sign.input_sha256`` = 对 ``research_sha256`` + ``first_sign`` 的规范化哈希。

签署纪律（§9.3）：同一 ``(research_sha256, rev)`` 上模型第二签只允许一次；
人工可覆盖模型并保留模型签进 ``sign_history``；模型不得覆盖人工；
人工 reject 为终局（后到 approve 不得推翻）。
"""

from __future__ import annotations

import copy
import datetime as _dt
import hashlib
import json
import logging
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_file, atomic_write_json
from my_trader_pkg.intel.bc import version_archive
from my_trader_pkg.common.tz_utils import now_cn

_LOG = logging.getLogger("intel.bc.research_report")

#: 报告 schema 版本（§10.2 / 附录 A）
SCHEMA_VERSION = "bc_watch_research.v1"

#: 计入 ``research_sha256`` 的逐条研究内容字段（§8.5 唯一权威顺序）
RESEARCH_FIELDS: tuple[str, ...] = (
    "decision",
    "confidence",
    "dims",
    "analog",
    "plan",
    "missing",
    "risk_flags",
    "data_quality",
)

#: 第二签结论 → 条目状态（§9.1/§9.3）
_STATUS_BY_DECISION: dict[str, str] = {
    "approve": "watch_active",
    "reject": "watch_rejected",
    "pending": "watch_pending",
}

#: 首签结论受控枚举（§8.4）
_FIRST_DECISIONS: frozenset[str] = frozenset({"watch_admit", "watch_reject", "watch_pending"})
#: 签署来源受控枚举（§9.3）
_SIGN_SOURCES: frozenset[str] = frozenset({"model", "human"})
#: 第二签结论受控枚举（§9.3）
_SECOND_DECISIONS: frozenset[str] = frozenset({"approve", "reject", "pending"})
#: 人工显式撤销第二签的受控理由（SPEC §8.6 ``watch-sign --decision pending --reason revoke``）
REVOKE_REASON = "revoke"


def is_revoked(sign: Mapping[str, Any] | None) -> bool:
    """第二签是否为显式撤销：``decision=pending`` 且 ``reason`` 去首尾空白、转小写后为 ``revoke``。

    唯一判定（研究批人工签保护、本模块人工改签幂等、watch-sign 幂等共用）：其余 pending
    是生效的人工待定；「待定 ↔ 撤销」互改算一次新的人工签，不是同决定幂等。
    """
    if not isinstance(sign, Mapping) or sign.get("decision") != "pending":
        return False
    return str(sign.get("reason") or "").strip().lower() == REVOKE_REASON


def same_human_sign(
    current: Mapping[str, Any] | None, decision: str, reason: str, signer: str
) -> bool:
    """人工改签是否为幂等重复（SPEC §9.6 第 4/6 条，2026-12-04 用户裁决）。

    唯一判定：当前第二签必须 ``source=human`` 且 signer 相同、decision 相同、是否撤销相同
    （``pending`` 的「待定 ↔ revoke」互改是新签）。模型签或不同人的同决定都不是幂等：
    前者须记一条人工签（人工优先，保留模型签），后者追加一条并成为当前签。
    """
    if not isinstance(current, Mapping) or current.get("source") != "human":
        return False
    if str(current.get("signer") or "").strip() != str(signer or "").strip():
        return False
    if current.get("decision") != decision:
        return False
    return is_revoked(current) == is_revoked({"decision": decision, "reason": reason})


class ReportError(ValueError):
    """报告 schema/输入/归档非法（fail-closed，不静默降级）。"""


class RevConflictError(ReportError):
    """待写版本号不大于现有版本（并发/陈旧基线导致的版本冲突）。"""


class StaleReportError(ReportError):
    """报告哈希或期望身份与磁盘不一致（stale report）。"""


class SignConflictError(ReportError):
    """第二签违反角色独立性或终局规则（模型不得覆盖人工等）。"""


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _day_iso(value: Any) -> str:
    """把日期/ISO 串规范成 ``YYYY-MM-DD``；非法值 fail-closed。"""
    if isinstance(value, _dt.datetime):
        return value.date().isoformat()
    if isinstance(value, _dt.date):
        return value.isoformat()
    if isinstance(value, str):
        try:
            return _dt.date.fromisoformat(value.strip()).isoformat()
        except ValueError as exc:
            raise ReportError(f"非法日期: {value!r}") from exc
    raise ReportError(f"非法日期: {value!r}")


def day_key(value: Any) -> str:
    """把日期/ISO 串规范成文件名用的 ``YYYYMMDD``。"""
    if isinstance(value, _dt.datetime):
        value = value.date()
    if isinstance(value, _dt.date):
        return f"{value:%Y%m%d}"
    if isinstance(value, str):
        text = value.strip()
        if len(text) == 8 and text.isdigit():
            return text
        try:
            return f"{_dt.date.fromisoformat(text):%Y%m%d}"
        except ValueError as exc:
            raise ReportError(f"非法业务日: {value!r}") from exc
    raise ReportError(f"非法业务日: {value!r}")


def sign_time(value: Any) -> str:
    """签署/生成时刻规范成 ISO 串；缺省取 CN 当前时刻。"""
    if value is None:
        return now_cn().isoformat()
    if isinstance(value, _dt.datetime):
        return value.isoformat()
    if isinstance(value, str) and value:
        return value
    raise ReportError(f"非法时间戳: {value!r}")


def _research_payload(
    *,
    scan_id: Any,
    source_payload_hash: Any,
    biz_date: Any,
    use_date: Any,
    entries: Any,
) -> dict[str, Any]:
    """``research_sha256`` 的唯一输入域（§8.5，禁止夹带签署/统计字段）。"""
    try:
        normalized = [{key: entry.get(key) for key in RESEARCH_FIELDS} for entry in entries]
    except AttributeError as exc:
        raise ReportError("entries 必须为对象列表") from exc
    return {
        "scan_id": scan_id,
        "source_payload_hash": source_payload_hash,
        "biz_date": _day_iso(biz_date),
        "use_date": _day_iso(use_date),
        "entries": normalized,
    }


def canonical_dumps(obj: Any) -> str:
    """规范化 JSON：键序稳定、无空白、禁止 NaN/Infinity。"""
    return json.dumps(
        obj,
        ensure_ascii=False,
        sort_keys=True,
        allow_nan=False,
        separators=(",", ":"),
    )


def compute_research_sha256(
    *,
    scan_id: Any,
    source_payload_hash: Any,
    biz_date: Any,
    use_date: Any,
    entries: Any,
) -> str:
    """第一签内容哈希：头部 + 逐条研究字段，不含 signs/status/stats 等。"""
    return _sha256(
        canonical_dumps(
            _research_payload(
                scan_id=scan_id,
                source_payload_hash=source_payload_hash,
                biz_date=biz_date,
                use_date=use_date,
                entries=entries,
            )
        )
    )


def compute_report_sha256(report: dict[str, Any]) -> str:
    """整份报告哈希：剔除 ``report_sha256`` 自身，禁止自引用（§8.5）。"""
    if not isinstance(report, dict):
        raise ReportError("报告必须是 JSON 对象")
    body = {key: value for key, value in report.items() if key != "report_sha256"}
    return _sha256(canonical_dumps(body))


def make_report_id(day: Any, scan_id: Any, research_sha256: str, rev: int) -> str:
    """``bc-research-<YYYYMMDD>-<scan_id>-<research_sha8>-r<rev>``（§8.5）。"""
    if not isinstance(rev, int) or isinstance(rev, bool) or rev < 1:
        raise ReportError(f"非法修订号: {rev!r}")
    return f"bc-research-{day_key(day)}-{scan_id}-{research_sha256[:8]}-r{rev}"


def report_path(cfg: Any, day: Any) -> Path:
    """当前报告路径：``<bc_dir>/bc_research_<YYYYMMDD>.json``。"""
    return Path(cfg.bc_dir) / f"bc_research_{day_key(day)}.json"


def archive_paths(cfg: Any, day: Any) -> list[Path]:
    """旧版归档（``bt_versions/bc_research_<YYYYMMDD>__rNNN.json``）按序号升序。"""
    archive_dir = version_archive.archive_dir_for(cfg.bc_dir)
    stem = f"bc_research_{day_key(day)}"
    return sorted(archive_dir.glob(f"{stem}{version_archive.ARCHIVE_MARK}*.json"))


def failure_path(cfg: Any, day: Any) -> Path:
    """失败收据路径：``bc_research_failure_<YYYYMMDD>.json``（不写成空报告）。"""
    return Path(cfg.bc_dir) / f"bc_research_failure_{day_key(day)}.json"


def base_stats(**over: Any) -> dict[str, Any]:
    """报告 ``stats`` 的全键默认值（研究批与人工二签共用的唯一口径）。"""
    base: dict[str, Any] = {
        "candidates_n": 0,
        "researched_n": 0,
        "admitted_n": 0,
        "rejected_n": 0,
        "pending_n": 0,
        "invalid_n": 0,
        "deferred_n": 0,
        "exits_n": 0,
        "elapsed_s": 0.0,
        "llm_status": "",
        "reason": "",
    }
    base.update(over)
    return base


def final_stats(
    report: Mapping[str, Any], *, exits_n: int | None = None, llm_status: str | None = None
) -> dict[str, Any]:
    """按条目当前 ``status`` 重算统计（研究批收尾与人工二签同用，唯一实现）。

    ``invalid_n`` 独立计数（研究不合格 ≠ 待签）；``elapsed_s``/``reason`` 沿用报告已有
    值，人工二签不得把研究批耗时与终态原因抹成默认值。
    """
    entries = [entry for entry in report.get("entries") or [] if isinstance(entry, Mapping)]
    statuses = [str(entry.get("status") or "") for entry in entries]
    old = report.get("stats")
    old = old if isinstance(old, Mapping) else {}
    return base_stats(
        candidates_n=len(entries),
        researched_n=sum(1 for entry in entries if entry.get("decision") is not None),
        admitted_n=statuses.count("watch_active"),
        rejected_n=statuses.count("watch_rejected"),
        pending_n=statuses.count("watch_pending"),
        invalid_n=statuses.count("research_invalid"),
        deferred_n=statuses.count("deferred_capacity"),
        exits_n=int(old.get("exits_n") or 0) if exits_n is None else exits_n,
        elapsed_s=old.get("elapsed_s") or 0.0,
        llm_status=str(old.get("llm_status") or "") if llm_status is None else llm_status,
        reason=str(old.get("reason") or ""),
    )


def seal(report: dict[str, Any]) -> dict[str, Any]:
    """重算并写回四层哈希中的三层身份（幂等，不修改入参）。"""
    sealed = copy.deepcopy(report)
    if not isinstance(sealed, dict):
        raise ReportError("报告必须是 JSON 对象")
    for key in ("scan_id", "biz_date", "use_date", "rev", "source", "entries"):
        if key not in sealed:
            raise ReportError(f"报告缺少字段: {key}")
    source = sealed["source"]
    if not isinstance(source, dict) or "payload_hash" not in source:
        raise ReportError("报告 source.payload_hash 缺失")
    sealed["research_sha256"] = compute_research_sha256(
        scan_id=sealed["scan_id"],
        source_payload_hash=source["payload_hash"],
        biz_date=sealed["biz_date"],
        use_date=sealed["use_date"],
        entries=sealed["entries"],
    )
    sealed["report_id"] = make_report_id(
        sealed["biz_date"],
        sealed["scan_id"],
        sealed["research_sha256"],
        sealed["rev"],
    )
    sealed["report_sha256"] = compute_report_sha256(sealed)
    return sealed


def build_report(
    *,
    day: Any,
    use_date: Any,
    scan_id: Any,
    source_payload_hash: Any,
    source_path: Any,
    entries: Any,
    stats: Any,
    rev: int = 1,
    generated_at: Any = None,
    degraded: bool = False,
    research_status: str = "ok",
    reason: str = "",
) -> dict[str, Any]:
    """组装 ``bc_watch_research.v1`` 报告并封印（§10.2 / 附录 A）。"""
    if not isinstance(rev, int) or isinstance(rev, bool) or rev < 1:
        raise ReportError(f"非法修订号: {rev!r}")
    report = {
        "schema_version": SCHEMA_VERSION,
        "report_id": "",
        "rev": rev,
        "biz_date": _day_iso(day),
        "use_date": _day_iso(use_date),
        "scan_id": scan_id,
        "source": {
            "scan_id": scan_id,
            "payload_hash": source_payload_hash,
            "path": "" if source_path is None else str(source_path),
        },
        "snapshot_id": f"{day_key(day)}-{scan_id}-r{rev}",
        "generated_at": sign_time(generated_at),
        "degraded": bool(degraded),
        "research_status": research_status,
        "reason": reason,
        "research_sha256": "",
        "report_sha256": "",
        "entries": copy.deepcopy(list(entries)),
        "stats": copy.deepcopy(stats),
    }
    return seal(report)


def load_report(
    cfg: Any,
    day: Any,
    *,
    expected_research_sha256: str | None = None,
    expected_report_id: str | None = None,
) -> dict[str, Any]:
    """读报告并校验自哈希与期望身份；不一致一律 ``StaleReportError``。"""
    path = report_path(cfg, day)
    try:
        raw = path.read_text(encoding="utf-8")
    except FileNotFoundError as exc:
        raise ReportError(f"报告不存在: {path}") from exc
    except OSError as exc:
        raise ReportError(f"报告读取失败: {path}") from exc
    try:
        report = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ReportError(f"报告 JSON 非法: {path}") from exc
    if not isinstance(report, dict):
        raise ReportError(f"报告必须是 JSON 对象: {path}")
    if report.get("report_sha256") != compute_report_sha256(report):
        raise StaleReportError(f"report_sha256 不自洽: {path}")
    if (
        expected_research_sha256 is not None
        and report.get("research_sha256") != expected_research_sha256
    ):
        raise StaleReportError("research_sha256 与期望不一致")
    if expected_report_id is not None and report.get("report_id") != expected_report_id:
        raise StaleReportError("report_id 与期望不一致")
    return report


def is_reusable_report(report: Mapping[str, Any], *, scan_id: str, payload_hash: str) -> bool:
    """§8.6 同日复用判据：**有效结论 + 同一扫描身份**（scan_id / payload_hash）。

    只认 ``research_status=ok``（``env_gate_closed`` / ``no_candidate`` 这类有效空
    结论也写 ``ok``）；降级空报告（unavailable/invalid/source_degraded）不是研究
    结论，同日重扫换了 primary（新 scan_id/hash）同样按重研处理。
    """
    if str(report.get("research_status") or "") != "ok":
        return False
    return report_matches_scan(report, scan_id=scan_id, payload_hash=payload_hash)


def report_matches_scan(report: Mapping[str, Any], *, scan_id: str, payload_hash: str) -> bool:
    """报告所据扫描身份（scan_id + 来源 payload_hash）是否即给定扫描；复用判据与研究批
    执行证明（冰川池审计 A-05/F1：扫描被同日重跑替换后研究须重做）共用这一处口径。"""
    if str(report.get("scan_id") or "") != scan_id:
        return False
    source = report.get("source")
    source = source if isinstance(source, Mapping) else {}
    return str(source.get("payload_hash") or "") == payload_hash


def outcome_identity(path: str | None) -> dict[str, Any]:
    """研究结局所指报告的身份（A-05/F4）：执行证明据此核对「本调用写出或复用的那一份」。

    ``path`` 为 ``None``（本调用未落报告）返回空；读不到或非法同样返回空并记日志——心跳缺
    身份时执行证明不可判（fail-closed），不影响研究批自身结论。
    """
    if path is None:
        return {}
    report: Any = None
    try:
        report = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        _LOG.warning("研究结局未带报告身份（报告不可读，执行证明将不可判）: %r", exc)
        report = None  # 落到下方「非对象」分支返回空身份（except 内不裸 return，同棘轮口径）
    if not isinstance(report, dict):
        if report is not None:
            _LOG.warning("研究结局未带报告身份（报告不是 JSON 对象）: %s", path)
        return {}
    # research_sha256 供执行证明识别「同一研究结论的再封印」（人工签只改 report_sha256）
    return {
        "report_id": report.get("report_id"),
        "report_sha256": report.get("report_sha256"),
        "research_sha256": report.get("research_sha256"),
    }


def _read_existing(path: Path) -> dict[str, Any]:
    """读旧版报告；不可读/非对象一律 fail-closed（不得拿坏文件顶替归档）。"""
    try:
        existing = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ReportError(f"旧报告无法读取，拒绝替换: {path}") from exc
    if not isinstance(existing, dict):
        raise ReportError(f"旧报告不是 JSON 对象，拒绝替换: {path}")
    return existing


def _archive_existing(cfg: Any, day: Any, existing: dict[str, Any]) -> None:
    """旧版先归档；任何归档失败都转 ``ReportError``（调用方据此不替换）。

    归档走共享 :func:`version_archive.claim_archive`（独占认领，不覆盖既有槽）；
    载荷即旧报告全文，自带 ``rev`` / ``research_sha256``（sha8 = 其前 8 位）。
    与最近一次归档内容相同（幂等/重放）则不重复存全文。
    """
    old_rev = existing.get("rev")
    old_research = existing.get("research_sha256")
    if not isinstance(old_rev, int) or not isinstance(old_research, str):
        raise ReportError("旧报告缺少 rev/research_sha256，无法归档")
    path = report_path(cfg, day)
    existing_archives = archive_paths(cfg, day)
    if existing_archives:
        try:
            last = existing_archives[-1].read_bytes()
        except OSError as exc:
            raise ReportError(f"既有归档不可读，未替换当前报告: {existing_archives[-1]}") from exc
        if version_archive.same_content(last, existing):
            return
    try:
        version_archive.claim_archive(bc_dir=cfg.bc_dir, path=path, writer=_archive_writer)
    except (version_archive.VersionArchiveError, OSError) as exc:
        raise ReportError(f"旧报告归档失败，未替换当前报告: {path}") from exc


def _archive_writer(target: Path, producer: Any, *, overwrite: bool = False) -> None:
    """归档写盘入口（独占，``overwrite=False``）；测试经此注入失败。"""
    atomic_write_file(target, producer, overwrite=overwrite)


def _check_rev_monotonic(existing: Mapping[str, Any], report: Mapping[str, Any]) -> None:
    """D-05 步骤 3：拒绝把版本号倒退的报告写成当前报告（回滚走 ``report_rollback.rollback_report``，产出更高新版）。

    同版本号只允许「同研究内容的再封印」（人工二签/准入同步只改签名与统计，
    ``research_sha256`` 不变）；版本号更小，或同版本号但研究内容不同，一律拒绝。
    """
    old_rev, new_rev = existing.get("rev"), report.get("rev")
    if not isinstance(old_rev, int) or isinstance(old_rev, bool):
        return
    if not isinstance(new_rev, int) or isinstance(new_rev, bool):
        raise ReportError(f"报告版本号非法，拒绝写入: {new_rev!r}")
    if new_rev < old_rev:
        raise RevConflictError(
            f"版本号倒退（现有 r{old_rev} > 待写 r{new_rev}）；回滚须走显式回滚命令"
        )
    if new_rev == old_rev and existing.get("research_sha256") != report.get("research_sha256"):
        raise RevConflictError(f"同版本号 r{old_rev} 研究内容不同，拒绝覆盖；回滚须走显式回滚命令")


def archived_docs(cfg: Any, day: Any) -> list[dict[str, Any]]:
    """全部归档报告（升序）；任一不可读即 fail-closed（回滚目标/版本号推算都依赖完整历史）。"""
    docs: list[dict[str, Any]] = []
    for archived in archive_paths(cfg, day):
        try:
            doc = json.loads(archived.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ReportError(f"归档不可读: {archived}") from exc
        if isinstance(doc, dict):
            docs.append(doc)
    return docs


def next_rev(cfg: Any, day: Any, existing: Mapping[str, Any] | None = None) -> int:
    """下一版本号 = max(当前版, 全部归档) + 1（回滚后历史 rev 不单调，不能只看当前版）。"""
    revs = [
        doc["rev"]
        for doc in [*archived_docs(cfg, day), *([dict(existing)] if existing else [])]
        if isinstance(doc.get("rev"), int) and not isinstance(doc.get("rev"), bool)
    ]
    return max(revs, default=0) + 1


def lock_path(cfg: Any, day: Any) -> Path:
    """当日报告的跨进程锁文件（研究批写报告、人工签、显式回滚与回滚留痕收口共用）。"""
    path = report_path(cfg, day).with_suffix(".lock")
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def write_locked(
    cfg: Any,
    report: dict[str, Any],
    *,
    archive_existing: bool,
    expected_existing_sha256: str | None,
) -> Path:
    """持跨进程锁写当前报告：期望基线 → 版本单调 → 归档旧版 → 原子替换。"""
    path = report_path(cfg, report["biz_date"])
    sealed_hash = report.get("report_sha256")
    if path.exists():
        existing = _read_existing(path)
        existing_hash = existing.get("report_sha256")
        intact = existing_hash == compute_report_sha256(existing)
        if intact and existing_hash == sealed_hash:
            return path
        if expected_existing_sha256 is not None and existing_hash != expected_existing_sha256:
            raise StaleReportError("当前报告已被并发改写（与加载基线不一致），拒绝覆盖")
        _check_rev_monotonic(existing, report)
        if archive_existing:
            _archive_existing(cfg, report["biz_date"], existing)
    elif expected_existing_sha256 is not None:
        raise StaleReportError("当前报告已不存在（与加载基线不一致），拒绝写入")
    atomic_write_json(path, report)
    return path


def write_report(
    cfg: Any,
    report: dict[str, Any],
    *,
    archive_existing: bool = True,
    expected_existing_sha256: str | None = None,
) -> Path:
    """原子写当前报告；旧版先归档再替换，归档失败不替换（§8.6）。

    版本号不得倒退（D-05，冲突抛 :class:`RevConflictError`）；``expected_existing_sha256``
    给定时，当前报告须仍是该基线（挡住并发人工签以陈旧基线覆盖）。
    """
    from my_trader_pkg.common.audit import exclusive_file_lock

    if not isinstance(report, dict):
        raise ReportError("报告必须是 JSON 对象")
    if "biz_date" not in report:
        raise ReportError("报告缺少字段: biz_date")
    if report.get("report_sha256") != compute_report_sha256(report):
        raise ReportError("report_sha256 与报告内容不一致，拒绝写入未封印报告")
    with exclusive_file_lock(lock_path(cfg, report["biz_date"])):
        return write_locked(
            cfg,
            report,
            archive_existing=archive_existing,
            expected_existing_sha256=expected_existing_sha256,
        )


def main(argv: list[str] | None = None) -> int:
    """``python -m my_trader_pkg.intel.bc.research_report {rollback,reconcile} ...`` 显式回滚与
    回滚留痕收口入口（参数与退出码见 :func:`my_trader_pkg.intel.bc.report_rollback.main`）。"""
    from my_trader_pkg.intel.bc import report_rollback

    return report_rollback.main(argv)


def _find_entry(report: dict[str, Any], code: str) -> dict[str, Any] | None:
    entries = report.get("entries")
    if not isinstance(entries, list):
        return None
    for entry in entries:
        if isinstance(entry, dict) and entry.get("code") == code:
            return entry
    return None


def _require_entry(report: dict[str, Any], code: str) -> dict[str, Any]:
    entry = _find_entry(report, code)
    if entry is None:
        raise ReportError(f"报告缺少代码: {code}")
    return entry


def _history_of(entry: dict[str, Any]) -> list[Any]:
    history = entry.setdefault("sign_history", [])
    if not isinstance(history, list):
        raise ReportError("sign_history 必须是列表")
    return history


def _last_seq(history: list[Any]) -> int:
    seqs = [
        item["seq"]
        for item in history
        if isinstance(item, dict) and isinstance(item.get("seq"), int)
    ]
    return max(seqs, default=0)


def _second_binding(report: dict[str, Any], entry: dict[str, Any]) -> str:
    """第二签绑定摘要：``research_sha256`` + 首签规范化哈希（§8.5）。"""
    return _sha256(
        canonical_dumps(
            {
                "research_sha256": report.get("research_sha256"),
                "first_sign": entry.get("first_sign"),
            }
        )
    )


def sign_state(report: dict[str, Any], code: str) -> dict[str, Any]:
    """返回条目两签与历史的深拷贝；缺失条目返回空态。"""
    entry = _find_entry(report, code)
    if entry is None:
        return {"first": None, "second": None, "history": []}
    return {
        "first": copy.deepcopy(entry.get("first_sign")),
        "second": copy.deepcopy(entry.get("second_sign")),
        "history": copy.deepcopy(entry.get("sign_history") or []),
    }


def entry_status(report: dict[str, Any], code: str) -> str:
    """返回条目当前状态；条目或状态缺失返回空串。"""
    entry = _find_entry(report, code)
    if entry is None:
        return ""
    status = entry.get("status")
    return status if isinstance(status, str) else ""


def apply_first_sign(
    report: dict[str, Any],
    *,
    code: str,
    source: str,
    signer: str,
    decision: str,
    input_sha256: str,
    now: Any = None,
) -> dict[str, Any]:
    """写首签并追加 ``sign_history``（seq 从 1 递增）；不改研究哈希。"""
    if source not in _SIGN_SOURCES:
        raise ReportError(f"首签 source 非法: {source!r}")
    if decision not in _FIRST_DECISIONS:
        raise ReportError(f"首签 decision 非法: {decision!r}")
    signed = copy.deepcopy(report)
    entry = _require_entry(signed, code)
    history = _history_of(entry)
    signed_at = sign_time(now)
    entry["first_sign"] = {
        "source": source,
        "signer": signer,
        "signed_at": signed_at,
        "decision": decision,
        "input_sha256": input_sha256,
        "research_sha256": signed.get("research_sha256", ""),
    }
    history.append(
        {
            "seq": _last_seq(history) + 1,
            "source": source,
            "signer": signer,
            "signed_at": signed_at,
            "decision": decision,
            "reason": "",
            "input_sha256": input_sha256,
            "report_rev": signed.get("rev"),
        }
    )
    return seal(signed)


def apply_second_sign(
    report: dict[str, Any],
    *,
    code: str,
    decision: str,
    source: str,
    signer: str,
    reason: str,
    supplemental_evidence: Any = None,
    now: Any = None,
) -> dict[str, Any]:
    """写第二签；模型只签一次、人工可覆盖模型、人工 reject 终局（§9.3）。"""
    if source not in _SIGN_SOURCES:
        raise ReportError(f"第二签 source 非法: {source!r}")
    if decision not in _SECOND_DECISIONS:
        raise ReportError(f"第二签 decision 非法: {decision!r}")
    if not isinstance(reason, str):
        raise ReportError("第二签 reason 必须是字符串")
    signed = copy.deepcopy(report)
    entry = _require_entry(signed, code)
    history = _history_of(entry)
    current = entry.get("second_sign")
    if current is not None and not isinstance(current, dict):
        raise ReportError("second_sign 必须是对象")
    current_source = (current or {}).get("source")
    current_decision = (current or {}).get("decision")
    if current is not None and current_source not in _SIGN_SOURCES:
        raise ReportError(f"已有 second_sign.source 非法: {current_source!r}")

    if source == "model":
        if current_source == "human":
            raise SignConflictError("模型不得覆盖人工第二签")
        if current_source == "model":
            if current_decision == decision:
                return report
            raise SignConflictError("同一研究版本模型第二签只能签一次")
    elif current_source == "human":
        if current_decision == "reject" and decision != "reject":
            raise SignConflictError("人工 reject 为终局，不得推翻")
        # 同人同决定幂等；不同人补签 reject / 待定 ↔ 撤销互改均追加新记录
        if same_human_sign(current, decision, reason, signer):
            return report

    signed_at = sign_time(now)
    binding = _second_binding(signed, entry)
    seq = _last_seq(history) + 1
    record: dict[str, Any] = {
        "seq": seq,
        "source": source,
        "signer": signer,
        "signed_at": signed_at,
        "decision": decision,
        "reason": reason,
        "input_sha256": binding,
        "report_rev": signed.get("rev"),
    }
    if current is not None and _last_seq(history):
        record["supersedes"] = _last_seq(history)
    history.append(record)
    entry["second_sign"] = {
        "source": source,
        "signer": signer,
        "signed_at": signed_at,
        "decision": decision,
        "reason": reason,
        "input_sha256": binding,
        "supplemental_evidence": (
            copy.deepcopy(supplemental_evidence) if supplemental_evidence is not None else []
        ),
    }
    entry["status"] = _STATUS_BY_DECISION[decision]
    return seal(signed)


__all__ = [
    "REVOKE_REASON",
    "SCHEMA_VERSION",
    "ReportError",
    "RevConflictError",
    "SignConflictError",
    "StaleReportError",
    "apply_first_sign",
    "apply_second_sign",
    "archive_paths",
    "archived_docs",
    "base_stats",
    "final_stats",
    "build_report",
    "canonical_dumps",
    "compute_report_sha256",
    "compute_research_sha256",
    "day_key",
    "entry_status",
    "failure_path",
    "is_reusable_report",
    "lock_path",
    "is_revoked",
    "load_report",
    "make_report_id",
    "next_rev",
    "outcome_identity",
    "report_matches_scan",
    "report_path",
    "same_human_sign",
    "seal",
    "sign_time",
    "sign_state",
    "write_locked",
    "write_report",
]


if __name__ == "__main__":
    raise SystemExit(main())
