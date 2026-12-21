"""bc.watch 人工第二签 CLI（SPEC 20261130 §9.3/§9.6）。

用法::

    python -m my_trader_pkg.intel.bc.watch_sign --data-dir <dir> \
      --date 2026-11-30 --report-id <id> --research-sha256 <hex> \
      --code 600000 --decision approve|reject|pending \
      --signer <人工标识> --reason "<≤80字>"

七条语义（§9.6）：
1. 读当日报告并校验 ``report_id``/``research_sha256`` 与磁盘一致，不一致即
   stale，拒绝且不改文件；
2. ``code`` 必须在报告条目内且为首签 ``watch_admit``（或已有 ``watch_pending``）；
3. 人工决定写 ``sign_history`` + ``second_sign``，``source=human``；
4. 人工优先：可覆盖模型签并保留模型签；同决定重复调用幂等，不追加 history；
5. 人工 reject 终局，模型不得覆盖人工（由 ``research_report`` 抛冲突）；
6. 覆盖必须同步池状态：``approve`` 容量检查后 upsert + admission，
   ``reject`` 退出 + admission，``pending`` 不动库；
7. 汇总 JSON 到 stdout；非 pending 退出 0，pending 退出 1。
"""

from __future__ import annotations

import argparse
import copy
import datetime as dt
import json
import sys
from contextlib import nullcontext
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.bc import research_report as rr
from my_trader_pkg.intel.bc.watch_exits import EXIT_REASONS as _WATCH_EXIT_RULES

#: 人工准入/否决的 admission 受控 reason（§9.6 人工入口）
ADMITTED_REASON = "manual_approve"
REJECTED_REASON = "manual_reject"


def _fail(message: str) -> int:
    """受控失败：错误只进 stderr，退出码 2（不改文件）。"""
    print(f"watch-sign 失败: {message}", file=sys.stderr)
    return 2


def _entry_of(report: dict[str, Any], code: str) -> dict[str, Any] | None:
    entries = report.get("entries")
    if not isinstance(entries, list):
        return None
    for entry in entries:
        if isinstance(entry, dict) and entry.get("code") == code:
            return entry
    return None


def _require_entry(report: dict[str, Any], code: str) -> dict[str, Any]:
    """签名后条目必须存在：缺失属实现缺陷，fail-closed 抛 ``ReportError``（受控退出 2）。

    抽成独立函数让该防御分支可被单元测试直接覆盖，而不是靠 mock 生产调用链。
    """
    entry = _entry_of(report, code)
    if entry is None:
        raise rr.ReportError(f"签名后报告缺少代码: {code}")
    return entry


def _signable(entry: dict[str, Any]) -> bool:
    """首签 ``watch_admit``，或该条已有 ``watch_pending`` 留痕。"""
    if entry.get("decision") == "watch_admit":
        return True
    if entry.get("status") == "watch_pending":
        return True
    second = entry.get("second_sign")
    if isinstance(second, dict) and second.get("decision") == "pending":
        return True
    history = entry.get("sign_history")
    if isinstance(history, list):
        return any(isinstance(item, dict) and item.get("decision") == "pending" for item in history)
    return False


def _signed_same(entry: dict[str, Any], decision: str, reason: str, signer: str) -> bool:
    """同决定重复调用：幂等返回，不追加 history（§9.6 第 6 条）。

    唯一判定在 ``rr.same_human_sign``：须当前签为人工、同 signer、同决定（pending 另比是否
    撤销）；模型签后的人工同决定、不同人的同决定都是新签（2026-12-04 用户裁决）。
    """
    return rr.same_human_sign(entry.get("second_sign"), decision, reason, signer)


def _row_in_cycle(row: dict[str, Any], entry: dict[str, Any], report: dict[str, Any]) -> bool:
    """池行是否属于本条目的观察周期（池按 (code, layer) 单行，旧周期退出行会残留）。

    优先比 ``hypothesis_id``；任一侧缺失时退化为时间口径：退出行看 ``exited_at``、
    在册行看 ``entered_at``，不早于本报告使用日才算本周期。
    """
    hid = str(entry.get("hypothesis_id") or "")
    rid = str(row.get("hypothesis_id") or "")
    if hid and rid:
        return hid == rid
    use = str(report.get("use_date") or "")
    key = str(row.get("exited_at") or row.get("entered_at") or "")
    return bool(use) and key >= use


_SIGN_KEYS = ("source", "signer", "decision", "signed_at")


def _pool_sign_consistent(row: dict[str, Any], entry: dict[str, Any]) -> bool:
    """在册行 ``payload.signs.second`` 是否与报告当前第二签一致（含 ``signed_at``）。"""
    payload = row.get("payload")
    signs = payload.get("signs") if isinstance(payload, dict) else None
    pooled = signs.get("second") if isinstance(signs, dict) else None
    current = entry.get("second_sign")
    if not isinstance(pooled, dict) or not isinstance(current, dict):
        return False
    return all(pooled.get(key) == current.get(key) for key in _SIGN_KEYS)


def _exited_by_post_sign_rule(row: dict[str, Any], entry: dict[str, Any]) -> bool:
    """行是否由签后退出规则退出：规则原因（``watch_exits.EXIT_REASONS``）且不早于人工签日。

    同日重研撤回（``research_superseded``）、人工 reject/撤销、签前退出都不算，
    这些行重复 approve 一律按补入池处理。
    """
    if row.get("exit_reason") not in _WATCH_EXIT_RULES:
        return False
    second = entry.get("second_sign")
    signed_day = str(second.get("signed_at") or "")[:10] if isinstance(second, dict) else ""
    return bool(signed_day) and str(row.get("exited_at") or "") >= signed_day


def _repeat_approve_action(
    store: Any, report: dict[str, Any], entry: dict[str, Any], code: str
) -> str:
    """同人同决定重复 approve 时池侧动作（2026-12-04 裁决）。

    原则：只有「本周期行被签后退出规则退出」才拒绝重新入池，其余一律按池应有状态补齐。
    ``newer``：池行入池日晚于本报告使用日（更新一期占着该码），不按旧报告动池；
    ``repair``：无本周期行 / 旧周期残留 / 被撤回或人工退出 → 补入池，过容量检查；
    ``exited``：本周期被签后退出规则退出，重复签不重新入池；
    ``resync``：本周期在册但池内第二签与报告不一致 → 重写签，在册码不占新容量；
    ``noop``：本周期在册且签一致。
    """
    row = store.bc_pool_entry(code, "watch")
    if row is None:
        return "repair"
    use = str(report.get("use_date") or "")
    if use and str(row.get("entered_at") or "") > use:
        return "newer"
    if not _row_in_cycle(row, entry, report):
        return "repair"
    if row.get("exited_at") is not None:
        return "exited" if _exited_by_post_sign_rule(row, entry) else "repair"
    return "noop" if _pool_sign_consistent(row, entry) else "resync"


def _repeat_reject_action(
    store: Any, report: dict[str, Any], entry: dict[str, Any], code: str
) -> str:
    """同人同决定重复 reject 时的池侧动作（保留拒绝台账语义，不动更新一期行）。

    ``newer``：池行入池日晚于本报告使用日（更新一期占着该码），不按旧报告退出；
    ``noop``：无行 / 旧周期残留 / 已退出（重复 reject 幂等）；
    ``reject``：本周期仍 active 行，按拒绝退出并写台账。
    """
    row = store.bc_pool_entry(code, "watch")
    if row is None:
        return "noop"
    use = str(report.get("use_date") or "")
    if use and str(row.get("entered_at") or "") > use:
        return "newer"
    if not _row_in_cycle(row, entry, report):
        return "noop"
    return "noop" if row.get("exited_at") is not None else "reject"


def _capacity_ok(store: Any, code: str) -> bool:
    """active 条目未满；已 active 的同码不占新容量（§9.5）。"""
    from my_trader_pkg.intel.bc.params import load_bc_params

    row = store.bc_pool_entry(code, "watch")
    if row is not None and row.get("exited_at") is None:
        return True
    return len(store.bc_pool_entries()) < int(load_bc_params().watch_max_active)


_ADMISSION_BY_DECISION: dict[str, tuple[str, str]] = {
    "approve": ("active", ADMITTED_REASON),
    "reject": ("rejected", REJECTED_REASON),
    "pending": ("pending", "manual_pending"),
}


def _sync_admission(report: dict[str, Any], code: str, decision: str) -> dict[str, Any]:
    """人工二签后同步条目准入状态/原因并按研究批同口径重算统计，再封印。

    ``admission_state/reason`` 与 ``stats`` 不入 ``research_sha256``（只改 ``report_sha256``），
    不改人工签终局语义；缺口径键沿用原值（exits_n / llm_status 等）。
    """
    state, reason = _ADMISSION_BY_DECISION[decision]
    synced = copy.deepcopy(report)
    entry = _require_entry(synced, code)
    entry["admission_state"] = state
    entry["admission_reason"] = reason
    # 重签后人工签绑定当前版 research_sha256：清掉研究批带入时记的原版绑定（不进研究哈希）
    entry.pop("carried_from", None)
    old = synced.get("stats")
    old = old if isinstance(old, dict) else {}
    stats = rr.final_stats(
        synced,
        exits_n=int(old.get("exits_n") or 0),
        llm_status=str(old.get("llm_status") or ""),
    )
    synced["stats"] = stats
    return rr.seal(synced)


def _pool_payload(report: dict[str, Any], entry: dict[str, Any]) -> dict[str, Any]:
    """``bc_pool_entries.payload``（§10.1）。"""
    source = report.get("source")
    source = source if isinstance(source, dict) else {}
    payload: dict[str, Any] = {
        "research": {
            key: entry.get(key)
            for key in (
                "decision",
                "confidence",
                "dims",
                "analog",
                "missing",
                "risk_flags",
                "data_quality",
            )
        },
        "plan": entry.get("plan") or {},
        "signs": {"first": entry.get("first_sign"), "second": entry.get("second_sign")},
        "sign_history": entry.get("sign_history") or [],
        "source": {"scan_id": report.get("scan_id"), "payload_hash": source.get("payload_hash")},
        "research_sha256": report.get("research_sha256"),
        "report_sha256": report.get("report_sha256"),
        "report_rev": report.get("rev"),
        "use_date": report.get("use_date"),
    }
    # 再入（退出后重进）不走 payload_merge，须自带假设编号与证据哈希（first_sign 绑定）；
    # 取不到则不写键，避免合并时用空串抹掉研究侧已写的值。
    first = entry.get("first_sign")
    optional = {
        "hypothesis_id": entry.get("hypothesis_id"),
        "evidence_sha256": first.get("input_sha256") if isinstance(first, dict) else None,
    }
    payload.update({key: value for key, value in optional.items() if value})
    return payload


def _admission_detail(report: dict[str, Any], entry: dict[str, Any], exit_reason: str) -> str:
    detail: dict[str, Any] = {
        "report_id": report.get("report_id"),
        "report_rev": report.get("rev"),
        "research_sha256": report.get("research_sha256"),
        "report_sha256": report.get("report_sha256"),
        "use_date": report.get("use_date"),
        "hypothesis_id": entry.get("hypothesis_id") or "",
        "signs": {"first": entry.get("first_sign"), "second": entry.get("second_sign")},
    }
    if exit_reason:
        detail["exit_reason"] = exit_reason
    return json.dumps(detail, ensure_ascii=False, allow_nan=False)


def _sync_pool(
    store: Any, day: dt.date, report: dict[str, Any], entry: dict[str, Any], decision: str
) -> None:
    """人工决定同步池状态；``pending`` 不动库（§9.6 第 5 条）。

    store 提供 ``bc_watch_batch`` 时池条目与准入台账并入同一事务（块内写入口
    传 ``_commit=False``）；未提供时退化为顺序写（两个写入口各自提交）。
    """
    if decision == "pending":
        return
    code = str(entry.get("code") or "")
    batch = getattr(store, "bc_watch_batch", None)
    if callable(batch):
        scope = batch()
        commit = False
    else:
        scope = nullcontext()
        commit = True
    with scope:
        if decision == "approve":
            plan = entry.get("plan")
            plan = plan if isinstance(plan, dict) else {}
            raw_ref = plan.get("entry_ref")
            entry_ref = (
                float(raw_ref)
                if isinstance(raw_ref, (int, float)) and not isinstance(raw_ref, bool)
                else None
            )
            entered_at = str(report.get("use_date") or day.isoformat())
            store.bc_pool_upsert(
                code,
                "watch",
                hypothesis_id=str(entry.get("hypothesis_id") or ""),
                entered_at=entered_at,
                entry_ref=entry_ref,
                next_review=entered_at,
                payload=_pool_payload(report, entry),
                # 人工二签只拥有 signs/sign_history 等本报文键: 顶层合并, 保留研究侧
                # evidence_sha256/hypothesis_id 等键 (审计 P2-3; 连续在册行才合并).
                payload_merge=True,
                _commit=commit,
            )
            store.log_admissions(
                [
                    (
                        day.isoformat(),
                        "bc_watch",
                        code,
                        "admitted",
                        ADMITTED_REASON,
                        _admission_detail(report, entry, ""),
                    )
                ],
                _commit=commit,
            )
        else:
            store.bc_pool_exit(
                code,
                "watch",
                exited_at=day.isoformat(),
                exit_reason=REJECTED_REASON,
                _commit=commit,
            )
            store.log_admissions(
                [
                    (
                        day.isoformat(),
                        "bc_watch",
                        code,
                        "rejected",
                        REJECTED_REASON,
                        _admission_detail(report, entry, REJECTED_REASON),
                    )
                ],
                _commit=commit,
            )


def main(argv: list[str] | None = None) -> int:
    from my_trader_pkg.intel.config import IntelConfig
    from my_trader_pkg.intel.store import IntelStore

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", required=True, type=Path)
    parser.add_argument("--date", required=True, type=dt.date.fromisoformat)
    parser.add_argument("--report-id", required=True)
    parser.add_argument("--research-sha256", required=True)
    parser.add_argument("--code")
    parser.add_argument("--decision", choices=("approve", "reject", "pending"))
    parser.add_argument("--signer", required=True)
    parser.add_argument(
        "--reason",
        required=True,
        help="≤80 字；撤销人工签须 --decision pending --reason revoke，其他 pending 为生效的人工待定",
    )
    args = parser.parse_args(argv)
    if args.code is None or args.decision is None:
        parser.error("人工入口必须同时提供 --code 和 --decision")
    if not args.signer.strip():
        return _fail("--signer 不得为空")
    if not args.reason.strip():
        return _fail("--reason 不得为空")
    if len(args.reason) > 80:
        return _fail("--reason 超过 80 字")

    cfg = IntelConfig(data_dir=args.data_dir)
    try:
        report = rr.load_report(
            cfg,
            args.date,
            expected_research_sha256=args.research_sha256,
            expected_report_id=args.report_id,
        )
    except rr.ReportError as exc:
        return _fail(f"报告不可用: {exc}")

    loaded_sha256 = str(report.get("report_sha256"))
    entry = _entry_of(report, args.code)
    if entry is None:
        return _fail(f"报告缺少代码: {args.code}")
    if not _signable(entry):
        return _fail(f"{args.code} 非 watch_admit/watch_pending，拒绝人工签")
    idempotent = _signed_same(entry, args.decision, args.reason, args.signer)

    store = None
    try:
        if args.decision != "pending":
            store = IntelStore(cfg.db_path)
        repeat_action = ""
        if idempotent:
            if args.decision == "approve":
                repeat_action = _repeat_approve_action(store, report, entry, args.code)
            elif store is not None:
                repeat_action = _repeat_reject_action(store, report, entry, args.code)
        if (
            args.decision == "approve"
            and (not idempotent or repeat_action in ("repair", "resync"))
            and not _capacity_ok(store, args.code)
        ):
            return _fail("active watch 已达容量上限，拒绝 approve")
        if not idempotent:
            report = rr.apply_second_sign(
                report,
                code=args.code,
                decision=args.decision,
                source="human",
                signer=args.signer,
                reason=args.reason,
            )
            report = _sync_admission(report, args.code, args.decision)
            rr.write_report(
                cfg, report, archive_existing=True, expected_existing_sha256=loaded_sha256
            )
            entry = _require_entry(report, args.code)
        if store is not None and repeat_action not in ("noop", "exited", "newer"):
            _sync_pool(store, args.date, report, entry, args.decision)
    except rr.SignConflictError as exc:
        return _fail(str(exc))
    except rr.ReportError as exc:
        return _fail(str(exc))
    except OSError as exc:
        return _fail(str(exc))
    except Exception as exc:  # 池同步失败统一转受控退出
        return _fail(f"池同步失败: {type(exc).__name__}: {exc}")
    finally:
        if store is not None:
            store.close()

    result = {
        "ok": True,
        "changed": not idempotent,
        "path": str(rr.report_path(cfg, args.date)),
        "code": args.code,
        "decision": args.decision,
        "signer": args.signer,
    }
    if repeat_action in ("repair", "resync"):
        result["pool_repaired"] = True
    if repeat_action == "exited":
        result["message"] = "已退出，重复签不重新入池"
    elif repeat_action == "newer":
        result["message"] = "池中已是更新一期，不按旧报告补池"
    print(json.dumps(result, ensure_ascii=False, allow_nan=False))
    return 1 if args.decision == "pending" else 0


if __name__ == "__main__":
    raise SystemExit(main())
