"""bc.watch 研究批的派发身份与重跑保护（2026-12-03 冰川池整改 D-01/D-03/D-04）。

自 ``bc.research`` 外置（该文件已到大文件棘轮上限）：只承接三件受控面，不含批流程：

- :func:`scan_publication_proof`：研究批派发用的扫描「已发布证明」（D-01）；
- :func:`human_signed_codes` / :func:`keep_human_entries`：人工签保护（D-03）；
- :func:`rerun_codes` / :func:`supersede_previous`：同日重研按版重判并撤回上一版准入与
  拒绝（D-04）；
- :func:`pinned_rollback` / :func:`reuse_reason`：人工显式回滚钉住的当日结论不被重试槽 /
  晚槽自动重研推翻（独审 B-1），与同扫描有效报告复用同一入口判定。

D-03 口径（2026-12-03 用户裁决 R9）：强制重研遇人工签保持拒绝，返回
``blocked=manual_sign_present`` + ``preserve_previous=True``（不写库、不写报告、不调 LLM）。
非强制重跑遇人工签：退出复盘照常进行（人工批准的 active watch 命中机械退出条件同样会
退出——退出是行情事实，不是改判）；研究阶段人工签码不占容量、不调第二签，本轮研究结论
只进其 ``sign_history``，人工签条目原样带入新版报告，池与准入台账不因研究改写人工码。
"""

from __future__ import annotations

import copy
import datetime as _dt
import json
import logging
from typing import Any, Mapping, Sequence

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.intel.bc import hypotheses as bch
from my_trader_pkg.intel.bc import report_rollback as rb
from my_trader_pkg.intel.bc import research_report as rr
from my_trader_pkg.intel.bc.research_pack import load_primary
from my_trader_pkg.intel.bc.watch_exits import EXIT_SUPERSEDED

logger = logging.getLogger("intel.bc.research_guard")

#: 第二签失败形态的受控 reason：不可用/超时（异常路径）与响应结构非法
#: （``research_pack.second_verdict`` 不抛异常、直接降级 pending）。本版落这些 reason 的码
#: 并入准入保留集，不据此撤回上一版有效准入（审计 Y2 / 复审 N1）。
SECOND_SIGN_FAILURES: frozenset[str] = frozenset({"second_sign_unavailable", "second_sign_invalid"})
#: 人工签条目带入新版时的提示（复审：人工签沿用原版绑定）
CARRIED_NOTE = "人工签沿用原版绑定；再执行 watch-sign 须取当前报告的 report_id 与 research_sha256"


#: 研究入口结局码：当日报告是人工显式回滚钉住的结论，非 ``--force`` 不自动重研（独审 B-1）。
MANUAL_ROLLBACK_PRESENT = "manual_rollback_present"
#: 研究入口结局码：同扫描有效报告直接复用（§8.6）。
REUSED_REPORT = "reused_report"


class ScanNotPublished(ValueError):
    """扫描产物未通过「已发布」核对；``reason`` 为受控短码（供补跑收据落 outcome）。"""

    def __init__(self, reason: str, detail: str = "") -> None:
        super().__init__(f"{reason}: {detail}" if detail else reason)
        self.reason = reason


def scan_publication_proof(cfg: Any, biz_date: _dt.date) -> dict[str, Any]:
    """研究批派发用的扫描「已发布证明」（D-01）：**不要求** ``degraded is False``。

    两段复用、无第二实现：研究批自身读取闸 :func:`load_primary`（撤回标记 / scan_id /
    内容摘要 / 发布回执原件摘要 ``scan_helpers.scan_publication_issue``）+ 严格版
    ``pool_read_contract.read_close_scan_artifact(allow_degraded=True)``（收盘快照 / 业务日 /
    环境同次扫描 / 生成窗口）。降级扫描由研究批 ``source_degraded`` 分支消费（写报告 + 退出
    复盘，不写新 watch）。任一不符抛 :class:`ScanNotPublished`（``ValueError``，派发侧记 waiting）。
    """
    from my_trader_pkg.intel.bc.pools import bc_pool_file_path, payload_hash
    from my_trader_pkg.intel.pool_read_contract import PoolContractError, read_close_scan_artifact
    from my_trader_pkg.intel.store import IntelStore

    path = bc_pool_file_path(cfg, "bc.scan", biz_date)
    store = IntelStore.open_read_only(cfg.db_path)
    try:
        doc, issue = load_primary(path, store, biz_date)
        env = store.bc_env_by_date(biz_date)
    finally:
        store.close()
    if doc is None:
        raise ScanNotPublished(issue or "scan_invalid")
    try:
        _, proof = read_close_scan_artifact(path, biz_date, env, payload_hash, allow_degraded=True)
    except (OSError, PoolContractError) as exc:
        raise ScanNotPublished("close_scan_contract", str(exc)) from exc
    except ValueError as exc:  # 两次读之间文件被替换为非法 JSON/编码（含 UnicodeDecodeError）
        raise ScanNotPublished("scan_invalid", repr(exc)) from exc
    return {**proof, "payload_hash": doc.get("payload_hash"), "degraded": doc.get("degraded")}


def write_or_fail(
    cfg: Any, report: Mapping[str, Any], existing: Mapping[str, Any] | None = None
) -> tuple[str | None, str]:
    """研究批写报告：成功返回 ``(路径, "")``；失败返回 ``(None, 原因码)``。

    ``existing`` 为本批加载时的当前报告：写入须仍以它为基线（``expected_existing_sha256``），
    加载之后被并发人工签改写则 ``report_baseline_changed``（不覆盖人工签，R2）；版本冲突为
    ``report_rev_conflict``，其余写入/归档失败为 ``report_archive_failed``（D-05）。
    失败时报告未写，调用方不得继续落库与撤回上一版。
    """
    baseline = existing.get("report_sha256") if existing else None
    try:
        path = rr.write_report(cfg, dict(report), expected_existing_sha256=baseline)
    except rr.StaleReportError as exc:
        logger.error("bc_research 报告基线已变（并发人工签）: %s", exc)
        return None, "report_baseline_changed"
    except rr.RevConflictError as exc:
        logger.error("bc_research 报告版本冲突: %s", exc)
        return None, "report_rev_conflict"
    except rr.ReportError as exc:
        logger.error("bc_research 报告写入失败: %s", exc)
        return None, "report_archive_failed"
    _supersede_failure_receipt(cfg, report)
    return str(path), ""


def _supersede_failure_receipt(cfg: Any, report: Mapping[str, Any]) -> None:
    """成功报告落盘后，给当日既有失败收据补 ``superseded_by``.

    判定按**因果写序**：成功写报告时已存在的收据必早于本次成功（迟到失败在成功之后
    才写、不会触发本函数）；时间戳只用于观察池新鲜度判断「写明晚于报告」的失败，测试
    时钟与生产墙钟可能不一致，故不在此用时间戳反推先后，避免把真实早失败误判为晚期。
    """
    try:
        day = _dt.date.fromisoformat(str(report.get("biz_date") or ""))
    except ValueError:
        logger.warning(
            "bc_research 报告业务日不可解析，跳过失败收据取代: %r", report.get("biz_date")
        )
        return
    path = rr.failure_path(cfg, day)
    if not path.exists():
        return
    try:
        receipt = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.warning("bc_research 失败收据不可读，跳过取代标记 %s: %r", path, exc)
        return
    if not isinstance(receipt, dict) or receipt.get("superseded_by"):
        return
    # 晚于本报告的失败可能是成功后重试的真实失败；只取代因果上更早的收据。
    written = str(receipt.get("written_at") or "")
    generated = str(report.get("generated_at") or "")
    if written and generated and written > generated:
        return
    receipt["superseded_by"] = {
        "report_id": report.get("report_id"),
        "report_sha256": report.get("report_sha256"),
        "research_sha256": report.get("research_sha256"),
    }
    try:
        atomic_write_json(path, receipt)
    except OSError as exc:
        logger.warning("bc_research 失败收据取代标记写入失败 %s: %r", path, exc)


def pinned_rollback(cfg: Any, day: _dt.date, report: Mapping[str, Any] | None) -> bool:
    """当日报告是否为人工显式回滚钉住的结论（独审 B-1）。

    不带 ``rolled_back_from`` 即非回滚版，返回 ``False``（回滚之后又被 ``--force`` 重研换成的
    新版本不带该键，不再钉住；人工签只重封同版本，仍钉住）。带该键时须有收口的留痕佐证：
    最后一条非 ``aborted`` 留痕行 ``to_rev`` 即该报告版本号且 ``status`` 为 ``done`` 才返回
    ``True``；读到 pending 先取报告锁再重读（N-3，进行中的回滚收口后再判）。

    失败闭合（#11725 复核 N-5 / N3）：留痕缺失、末行版本号对不上、末行仍为 ``pending``（报告
    可能已回滚而留痕未收口）或留痕不可读，一律抛 ``ReportError``，不返回 ``False``——否则
    重试槽 / 晚槽会把读不到留痕当成「未回滚」而重研，静默覆盖人工回滚。调用方按报告不可读
    处理（研究入口 ``report_unreadable`` 不调 LLM、执行证明不可判），错误信息带留痕路径与
    ``reconcile`` 收口命令，等人工核对；``--force`` 不经本判定，仍可覆盖。
    """
    if not isinstance(report, Mapping) or not isinstance(report.get("rolled_back_from"), Mapping):
        return False
    last = rb.settled_last_rollback(cfg, day)
    rev = report.get("rev")
    if last is None or not isinstance(rev, int) or last.get("to_rev") != rev:
        raise rr.ReportError(
            rb.receipt_problem(cfg, day, f"回滚留痕与当前回滚版不符（报告 rev={rev!r}）")
        )
    if not rb.rollback_row_done(last):
        status = last.get("status")
        raise rr.ReportError(
            rb.receipt_problem(cfg, day, f"回滚留痕末行未收口（status={status!r}）")
        )
    return True


def reuse_reason(
    cfg: Any,
    day: _dt.date,
    existing: Mapping[str, Any] | None,
    *,
    scan_id: str,
    payload_hash: str,
    force: bool,
) -> str:
    """非 ``--force`` 研究入口是否沿用当日既有报告：回滚钉住优先，其次同扫描有效报告复用。

    返回结局码（:data:`MANUAL_ROLLBACK_PRESENT` / :data:`REUSED_REPORT`）或空串（须重研）。
    沿用时不调 LLM、不写报告、不写库、不撤回；``--force`` 照旧可以覆盖。
    """
    if force or existing is None:
        return ""
    if pinned_rollback(cfg, day, existing):
        return MANUAL_ROLLBACK_PRESENT
    if rr.is_reusable_report(existing, scan_id=scan_id, payload_hash=payload_hash):
        return REUSED_REPORT
    return ""


def human_signed_codes(report: Mapping[str, Any] | None) -> set[str]:
    """当前生效人工签的条目代码；D-03/D-04 据此保护人工决定（模型不得覆盖人工，R2）。

    只看当前 ``second_sign``（模型签不能覆盖人工签，人工签过的条目当前签必为人工）：
    ``source=human`` 即算生效，**唯一例外**是显式撤销——``decision=pending`` 且
    ``reason`` 规范化后为 ``revoke``（SPEC §8.6 ``watch-sign --decision pending --reason
    revoke``）。其余人工 pending（如「人工复核」待定）是生效的人工待定，照常挡 ``--force``、
    原样带入、不占容量、不入池过滤（2026-12-03 复审 M1）。撤销判定唯一实现在
    ``research_report.is_revoked``（人工改签幂等与 watch-sign 幂等共用）。
    """
    out: set[str] = set()
    for entry in (report or {}).get("entries") or []:
        if not isinstance(entry, Mapping):
            continue
        sign = entry.get("second_sign")
        if isinstance(sign, Mapping) and sign.get("source") == "human" and not rr.is_revoked(sign):
            out.add(str(entry.get("code") or ""))
    return out


def keep_human_entries(
    entries: Sequence[Mapping[str, Any]],
    existing: Mapping[str, Any] | None,
    human: set[str],
    *,
    rev: int,
) -> list[dict[str, Any]]:
    """D-03 改法 2：人工签条目原样带入新版，本轮研究结论只追加进其 ``sign_history``。

    须在 ``rr.build_report`` **之前**调用（审计 Y3）：报告哈希在建报告时一次定稿，两签按
    终版 ``research_sha256`` 绑定；建完再并入会让其他码的签名绑定全部失配。人工决定
    （``second_sign`` / ``status`` / ``admission_state``）不改；本轮同码的新研究条目不落报告，
    只以 ``source=model`` 的历史记录留痕（``reason=rerun_after_human_sign``）。

    带入条目加 ``carried_from={rev, research_sha256, note}``（首次带入时的原版；多次带入
    保留最早一版）：人工第二签的 ``input_sha256`` 沿用原版绑定，不随新版重算。该字段不在
    ``RESEARCH_FIELDS`` 内，不改 ``research_sha256``。
    """
    origin = {
        "rev": (existing or {}).get("rev"),
        "research_sha256": (existing or {}).get("research_sha256"),
        "note": CARRIED_NOTE,
    }
    fresh = {
        str(entry.get("code") or ""): dict(entry) for entry in entries if isinstance(entry, Mapping)
    }
    kept: list[dict[str, Any]] = []
    for old in (existing or {}).get("entries") or []:
        code = str(old.get("code") or "") if isinstance(old, Mapping) else ""
        if code not in human:
            continue
        entry = copy.deepcopy(dict(old))
        entry.setdefault("carried_from", dict(origin))
        new = fresh.pop(code, None)
        if new is not None:
            history = entry.setdefault("sign_history", [])
            seqs = [item.get("seq") for item in history if isinstance(item, Mapping)]
            history.append(
                {
                    "seq": max((s for s in seqs if isinstance(s, int)), default=0) + 1,
                    "source": "model",
                    "decision": new.get("decision"),
                    "status": new.get("status"),
                    "admission_reason": new.get("admission_reason"),
                    "reason": "rerun_after_human_sign",
                    "input_sha256": (new.get("first_sign") or {}).get("input_sha256", ""),
                    "report_rev": rev,
                }
            )
        kept.append(entry)
    return sorted([*fresh.values(), *kept], key=lambda item: str(item.get("code") or ""))


def rerun_codes(
    active_rows: Sequence[Mapping[str, Any]],
    biz_date: _dt.date,
    human: set[str],
    *,
    rerun: bool,
) -> set[str]:
    """D-04：同日重研时由本业务日上一版入池、且无人工签的 active 码（本版须重研）。

    短名单按「已在池」排除 active 码；同日上一版刚入池的码若照此排除，本版既不重研也
    不撤回，上一版准入就被原样沿用。调用方把这些码从「已在池」集合与容量计数中剔除，
    让本版重新判定，再由 :func:`supersede_previous` 按版撤回不再保持的准入。首跑
    （``rerun=False``）返回空集；人工签码不动（D-03）。
    """
    if not rerun:
        return set()
    out: set[str] = set()
    for row in active_rows:
        code = str(row.get("code") or "")
        if (
            code
            and code not in human
            and row.get("hypothesis_id") == bch.make_hypothesis_id(biz_date, code)
        ):
            out.add(code)
    return out


def supersede_previous(
    store: Any,
    pool_ops: Sequence[Mapping[str, Any]],
    human: set[str],
    *,
    report: Mapping[str, Any],
    biz_date: _dt.date,
    held: frozenset[str] | set[str] = frozenset(),
) -> dict[str, list[str]]:
    """D-04：同日重研按版对比，撤回上一版本轮不再保持的准入与拒绝。

    须在 ``store.bc_watch_batch()`` 事务内调用（与本轮池操作同进退）。人工签码并入两个
    保留集，人工签行不动。``held``：本版对该码是**失败形态**（条目无效 / 第二签不可用或
    超时）的码，只并入准入保留集——失败不当空结论，不据此撤回上一版有效准入；拒绝行
    照旧按版撤回（审计 Y2 主控裁决）。调用时机：本版产出有效结论后（含「无候选」有效
    空结论，审计 Y1）；数据源失败、整批非法、环境闸关闭不调用。
    """

    def kept(decision: str) -> set[str]:
        return {str(op["code"]) for op in pool_ops if op.get("decision") == decision} | human

    done: dict[str, list[str]] = store.bc_watch_supersede(
        biz_date,
        admitted=kept("admitted") | set(held),
        rejected=kept("rejected"),
        reason=EXIT_SUPERSEDED,
        trace={
            "superseded_by_report_id": report.get("report_id"),
            "superseded_by_rev": report.get("rev"),
            "research_sha256": report.get("research_sha256"),
        },
        hypothesis_id=lambda code: bch.make_hypothesis_id(biz_date, code),
    )
    if any(done.values()):
        logger.info("bc.watch 同日重研撤回上一版: %s", done)
    return done


__all__ = [
    "MANUAL_ROLLBACK_PRESENT",
    "REUSED_REPORT",
    "ScanNotPublished",
    "human_signed_codes",
    "keep_human_entries",
    "pinned_rollback",
    "rerun_codes",
    "reuse_reason",
    "scan_publication_proof",
    "supersede_previous",
]
