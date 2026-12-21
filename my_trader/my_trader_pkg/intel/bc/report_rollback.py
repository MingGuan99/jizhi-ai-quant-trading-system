"""bc 研究报告显式回滚、回滚留痕与留痕收口（D-05 步骤 3；自 ``bc.research_report`` 外置，
该文件已到大文件棘轮上限）。

- :func:`rollback_report`：把归档版重新封印为新版本，留痕两段式（N3）：同一把报告锁内先落
  ``status=pending`` 行 → 写报告（失败撤回 pending 行）→ 改记 ``done``；
- :func:`reconcile_rollback`：pending 残留时的收口（N-2）：当前报告即回滚目标版 ⇒ ``done``，
  仍是回滚前版本 ⇒ ``aborted``，其余拒绝；
- :func:`last_rollback` / :func:`settled_last_rollback`：读侧取最后一条非 ``aborted`` 行；读到
  pending 先取报告锁再重读（N-3，回滚进行中的「新报告 + pending」窗口由锁串行化）；
- :func:`pick_target` / :func:`human_sign_diff`：目标挑选与人工签差异；
- :func:`main`：命令行（``python -m my_trader_pkg.intel.bc.research_report {rollback,reconcile}``
  委托到此）。
"""

from __future__ import annotations

import copy
import json
import logging
from pathlib import Path
from typing import Any, Mapping

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.intel.bc import research_report as rr

_LOG = logging.getLogger("intel.bc.report_rollback")

RECEIPT_SCHEMA = "bc_report_rollback.v1"
#: 留痕行状态：已登记、报告写入待确认 / 报告已写且留痕收口 / 回滚未成（收口时判定）
ROLLBACK_PENDING = "pending"
ROLLBACK_DONE = "done"
ROLLBACK_ABORTED = "aborted"
CLI = "python -m my_trader_pkg.intel.bc.research_report"


class RollbackAborted(OSError):
    """回滚未完成、报告未改动；``receipt_clean=False`` 表示 pending 行撤回失败、须收口。"""

    def __init__(self, message: str, *, receipt_clean: bool) -> None:
        super().__init__(message)
        self.receipt_clean = receipt_clean


class RollbackReceiptPending(OSError):
    """报告已回滚为新版本，但留痕收口（改记 ``done``）写失败，末行仍为 pending。"""


def rollback_receipt_path(cfg: Any, day: Any) -> Path:
    """回滚留痕：``bc_report_rollback_<YYYYMMDD>.json``（不用 ``bc_research_`` 前缀，不冒充产出）。"""
    return Path(cfg.bc_dir) / f"bc_report_rollback_{rr.day_key(day)}.json"


def reconcile_command(cfg: Any, day: Any) -> str:
    """pending 残留时的收口命令行（错误信息原样带出，人工核对后执行）。"""
    key = rr.day_key(day)
    data_dir = getattr(cfg, "data_dir", None) or "<数据根>"
    return (
        f"{CLI} reconcile --data-dir {data_dir} --date {key[:4]}-{key[4:6]}-{key[6:]}"
        " --operator <操作者>"
    )


def receipt_problem(cfg: Any, day: Any, detail: str) -> str:
    """留痕问题的统一说明：原因 + 留痕路径 + 收口命令。"""
    path = rollback_receipt_path(cfg, day)
    return f"{detail}；留痕 {path}；核对后执行: {reconcile_command(cfg, day)}"


def read_rollback_receipt(cfg: Any, day: Any) -> list[Any]:
    """回滚留痕全部行（无文件返回空列表）；不可读或结构非法抛 ``ReportError``。"""
    receipt = rollback_receipt_path(cfg, day)
    if not receipt.exists():
        return []
    try:
        loaded = json.loads(receipt.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise rr.ReportError(f"回滚留痕不可读，拒绝回滚: {receipt}") from exc
    rows = loaded.get("rollbacks") if isinstance(loaded, dict) else None
    if not isinstance(rows, list):
        raise rr.ReportError(f"回滚留痕结构非法，拒绝回滚: {receipt}")
    return rows


def last_rollback(cfg: Any, day: Any) -> Mapping[str, Any] | None:
    """最后一条非 ``aborted`` 的留痕行（无则 ``None``）；行结构非法抛 ``ReportError``。

    行 ``status``：``pending`` = 已登记、报告写入待确认；``done`` = 报告已写且留痕收口；
    ``aborted`` = 收口时判定回滚未成（读侧跳过）。缺键的行由写报告之后才落留痕的旧实现
    写出，按 ``done`` 读（:func:`rollback_row_done`）。
    """
    for row in reversed(read_rollback_receipt(cfg, day)):
        if not isinstance(row, Mapping):
            raise rr.ReportError(f"回滚留痕行结构非法: {rollback_receipt_path(cfg, day)}")
        if row.get("status") != ROLLBACK_ABORTED:
            return row
    return None


def settled_last_rollback(cfg: Any, day: Any) -> Mapping[str, Any] | None:
    """读侧（N-3）：末行为 pending 时先取报告锁再重读，等进行中的回滚收口后再判。"""
    last = last_rollback(cfg, day)
    if last is not None and last.get("status") == ROLLBACK_PENDING:
        from my_trader_pkg.common import audit

        with audit.exclusive_file_lock(rr.lock_path(cfg, day)):
            last = last_rollback(cfg, day)
    return last


def rollback_row_done(row: Mapping[str, Any]) -> bool:
    """回滚留痕行是否已收口（``done``；缺 ``status`` 的旧行按已收口）。"""
    return row.get("status", ROLLBACK_DONE) == ROLLBACK_DONE


def _write_receipt(cfg: Any, day: Any, rows: list[Any]) -> None:
    atomic_write_json(
        rollback_receipt_path(cfg, day),
        {"schema_version": RECEIPT_SCHEMA, "rollbacks": rows},
        durable=True,
    )


def _withdraw_pending(cfg: Any, day: Any, rows: list[Any]) -> bool:
    """报告未写成时撤回本次 pending 行：把撤回后的行集原子写回（可为空列表，读侧等同无留痕）。

    采集历史不删（用户裁决 2026-10-06）：原本无留痕文件时也写回空行集，不删文件。成功返回 True。
    """
    clean = True
    try:
        _write_receipt(cfg, day, rows)
    except OSError as exc:
        _LOG.error("回滚未成，pending 留痕行撤回失败（须收口）: %r", exc)
        clean = False
    return clean


def human_sign_diff(
    current: Mapping[str, Any], target: Mapping[str, Any]
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """回滚目标相对当前版的人工签差异 ``(丢失, 复活)``，判定唯一依据 :func:`same_human_sign`。

    - 丢失：当前生效的人工签（含生效的人工待定），目标版里没有「同签署人、同决定、同撤销态」的签；
    - 复活：目标版里生效的人工签，当前版已撤销、改签或根本不是人工签（回滚会让它重新生效）。
    """
    from my_trader_pkg.intel.bc.research_guard import human_signed_codes

    def _sign(report: Mapping[str, Any], code: str) -> Mapping[str, Any] | None:
        for entry in report.get("entries") or []:
            if isinstance(entry, Mapping) and entry.get("code") == code:
                sign = entry.get("second_sign")
                return sign if isinstance(sign, Mapping) else None
        return None

    def _brief(sign: Mapping[str, Any], code: str) -> dict[str, Any]:
        keys = ("signer", "decision", "reason", "signed_at")
        return {"code": code, **{key: sign.get(key) for key in keys}}

    now_human, old_human = human_signed_codes(current), human_signed_codes(target)
    lost: list[dict[str, Any]] = []
    for code in sorted(now_human):
        now = _sign(current, code) or {}
        same = rr.same_human_sign(
            _sign(target, code),
            str(now.get("decision")),
            str(now.get("reason") or ""),
            str(now.get("signer") or ""),
        )
        if not same:
            lost.append(_brief(now, code))
    resurrected = [
        _brief(_sign(target, code) or {}, code) for code in sorted(old_human - now_human)
    ]
    return lost, resurrected


def pick_target(
    docs: list[dict[str, Any]], *, to_rev: int | None, to_sha256: str | None
) -> dict[str, Any]:
    """回滚目标：须且仅须给一种定位；按 rev 命中多份不同归档时拒绝，目标自哈希须自洽。"""
    if (to_rev is None) == (to_sha256 is None):
        raise rr.ReportError("回滚目标须且仅须指定 --to-rev 或 --to-sha256 之一")
    if to_sha256 is not None:
        hits = [doc for doc in docs if doc.get("report_sha256") == to_sha256]
    else:
        hits = [doc for doc in docs if doc.get("rev") == to_rev]
    distinct = {doc.get("report_sha256") for doc in hits}
    if not hits:
        raise rr.ReportError(f"未找到回滚目标的归档: rev={to_rev} sha256={to_sha256}")
    if len(distinct) > 1:
        raise rr.ReportError(f"r{to_rev} 命中 {len(distinct)} 份不同归档，请改用 --to-sha256 指定")
    target = hits[0]
    if target.get("report_sha256") != rr.compute_report_sha256(target):
        raise rr.ReportError("回滚目标归档自哈希不自洽，拒绝回滚")
    return target


def rollback_report(
    cfg: Any,
    day: Any,
    *,
    operator: str,
    reason: str,
    to_rev: int | None = None,
    to_sha256: str | None = None,
    drop_human_signs: bool = False,
) -> Path:
    """显式回滚（D-05 步骤 3 唯一入口）：把归档版内容重新封印为**新版本**并留痕。

    新版本号 = max(当前, 全部归档) + 1，记 ``rolled_back_from``（原 rev 与 report_sha256），
    历史上版本号永远单调。同一把报告锁内：读并校验留痕（末行仍为 pending 先收口）→ 组装
    留痕行（代码版本此刻取）→ 落 pending 行（兼作序列化预检；失败 :class:`RollbackAborted`，
    报告未动）→ 写报告（失败撤回 pending 行再抛）→ 改记 ``done``（失败
    :class:`RollbackReceiptPending`，报告已是新版，须 :func:`reconcile_rollback`）。
    目标版会丢失或复活人工签时默认拒绝，``drop_human_signs`` 才放行，丢失/复活的签分别写进
    留痕。库内池行不随报告回滚（调用者另行核对）。
    """
    from my_trader_pkg.common.audit import exclusive_file_lock
    from my_trader_pkg.intel.bc.code_version import bc_code_version

    if not str(operator or "").strip() or not str(reason or "").strip():
        raise rr.ReportError("回滚必须给出操作者与理由")
    with exclusive_file_lock(rr.lock_path(cfg, day)):
        current = rr.load_report(cfg, day)
        target = pick_target(rr.archived_docs(cfg, day), to_rev=to_rev, to_sha256=to_sha256)
        if target.get("report_sha256") == current.get("report_sha256"):
            raise rr.ReportError("回滚目标即当前报告，无需回滚")
        lost, resurrected = human_sign_diff(current, target)
        if (lost or resurrected) and not drop_human_signs:
            codes = "、".join(str(item["code"]) for item in [*lost, *resurrected])
            raise rr.ReportError(
                f"回滚会改变现行人工签（丢失/复活: {codes}）；确需放行请显式 --drop-human-signs"
            )
        rows = read_rollback_receipt(cfg, day)
        last = last_rollback(cfg, day)
        if last is not None and last.get("status") == ROLLBACK_PENDING:
            raise rr.ReportError(
                receipt_problem(cfg, day, "回滚留痕末行仍为 pending，先收口再回滚")
            )
        new_rev = rr.next_rev(cfg, day, current)
        restored = copy.deepcopy(target)
        restored["rev"] = new_rev
        restored["snapshot_id"] = f"{rr.day_key(day)}-{restored.get('scan_id')}-r{new_rev}"
        restored["generated_at"] = rr.sign_time(None)
        restored["rolled_back_from"] = {
            "rev": target.get("rev"),
            "report_sha256": target.get("report_sha256"),
        }
        sealed = rr.seal(restored)
        row = {
            "at": now_cn().isoformat(),
            "status": ROLLBACK_PENDING,
            "operator": str(operator).strip(),
            "reason": str(reason).strip(),
            "from_rev": current.get("rev"),
            "from_report_sha256": current.get("report_sha256"),
            "to_rev": new_rev,
            "to_report_sha256": sealed["report_sha256"],
            "restored_rev": target.get("rev"),
            "restored_report_sha256": target.get("report_sha256"),
            "dropped_human_signs": lost,
            "resurrected_human_signs": resurrected,
            "code_version": bc_code_version(),
        }
        try:
            _write_receipt(cfg, day, [*rows, row])
        except OSError as exc:
            raise RollbackAborted("回滚留痕登记失败", receipt_clean=True) from exc
        try:
            path = rr.write_locked(
                cfg,
                sealed,
                archive_existing=True,
                expected_existing_sha256=str(current.get("report_sha256")),
            )
        except (rr.ReportError, OSError) as exc:
            if not _withdraw_pending(cfg, day, rows):
                raise RollbackAborted(
                    receipt_problem(cfg, day, f"报告未写成（{exc}），pending 留痕撤回失败"),
                    receipt_clean=False,
                ) from exc
            if isinstance(exc, rr.ReportError):
                raise
            raise RollbackAborted(f"报告写入失败，留痕已撤回: {exc!r}", receipt_clean=True) from exc
        done = {**row, "status": ROLLBACK_DONE, "done_at": now_cn().isoformat()}
        try:
            _write_receipt(cfg, day, [*rows, done])
        except OSError as exc:
            raise RollbackReceiptPending(
                receipt_problem(cfg, day, f"报告已回滚为 r{new_rev}，但留痕未收口（pending）")
            ) from exc
    return path


def reconcile_rollback(cfg: Any, day: Any, *, operator: str) -> str:
    """回滚留痕 pending 残留的收口（N-2），返回收口后的状态。

    报告锁内读末行：须为 pending；当前报告 ``report_sha256`` 即该行 ``to_report_sha256`` ⇒
    ``done``（报告已写、只差收口）；即 ``from_report_sha256`` ⇒ ``aborted``（报告未写成，读侧
    跳过该行）；其余（如回滚后又被人工签重封）拒绝，须人工核对。补 ``reconciled_by`` /
    ``reconciled_at``，改 ``done`` 时另记 ``done_at``。
    """
    from my_trader_pkg.common.audit import exclusive_file_lock

    if not str(operator or "").strip():
        raise rr.ReportError("收口必须给出操作者")
    with exclusive_file_lock(rr.lock_path(cfg, day)):
        rows = read_rollback_receipt(cfg, day)
        last = rows[-1] if rows else None
        if not isinstance(last, Mapping) or last.get("status") != ROLLBACK_PENDING:
            raise rr.ReportError(
                f"回滚留痕末行不是 pending，无需收口: {rollback_receipt_path(cfg, day)}"
            )
        current = rr.load_report(cfg, day).get("report_sha256")
        now = now_cn().isoformat()
        fixed = {**last, "reconciled_by": str(operator).strip(), "reconciled_at": now}
        if current == last.get("to_report_sha256"):
            fixed.update(status=ROLLBACK_DONE, done_at=now)
        elif current == last.get("from_report_sha256"):
            fixed["status"] = ROLLBACK_ABORTED
        else:
            raise rr.ReportError(
                "当前报告既不是回滚目标版也不是回滚前版本，拒绝自动收口，须人工核对: "
                f"{rollback_receipt_path(cfg, day)}"
            )
        _write_receipt(cfg, day, [*rows[:-1], fixed])
    return str(fixed["status"])


def main(argv: list[str] | None = None) -> int:
    """显式回滚 / 留痕收口 CLI（经 ``python -m my_trader_pkg.intel.bc.research_report`` 调用）。

    失败一律退出码 1、不打回溯，按阶段给提示（N-4）：报告未改动（留痕已恢复或须收口）/
    报告已回滚而留痕未收口（给出 reconcile 命令）/ 其余写盘错误（核对报告与留痕）。
    """
    import argparse

    from my_trader_pkg.intel.config import IntelConfig

    parser = argparse.ArgumentParser(prog="bc-report-rollback")
    parser.add_argument("action", choices=["rollback", "reconcile"])
    parser.add_argument("--data-dir", required=True, type=Path)
    parser.add_argument("--date", required=True, help="业务日 YYYY-MM-DD")
    parser.add_argument("--to-rev", type=int, help="按版本号指定目标（多份命中时拒绝）")
    parser.add_argument("--to-sha256", help="按 report_sha256 指定目标")
    parser.add_argument("--operator", required=True)
    parser.add_argument("--reason", default="", help="回滚理由（rollback 必填）")
    parser.add_argument(
        "--drop-human-signs", action="store_true", help="允许丢失/复活人工签（留痕）"
    )
    args = parser.parse_args(argv)
    cfg = IntelConfig(data_dir=args.data_dir)
    try:
        if args.action == "reconcile":
            status = reconcile_rollback(cfg, args.date, operator=args.operator)
            print(f"回滚留痕已收口为 {status}: {rollback_receipt_path(cfg, args.date)}")
            return 0
        path = rollback_report(
            cfg,
            args.date,
            operator=args.operator,
            reason=args.reason,
            to_rev=args.to_rev,
            to_sha256=args.to_sha256,
            drop_human_signs=args.drop_human_signs,
        )
    except RollbackReceiptPending as exc:
        print(f"回滚已写报告、留痕未收口: {exc}")
        return 1
    except RollbackAborted as exc:
        print(f"回滚未完成，报告未改动: {exc}")
        return 1
    except rr.ReportError as exc:
        print(f"{'收口' if args.action == 'reconcile' else '回滚'}失败: {exc}")
        return 1
    except OSError as exc:
        print(f"{'收口' if args.action == 'reconcile' else '回滚'}写盘失败: {exc!r}")
        print(f"请核对报告与留痕: {rollback_receipt_path(cfg, args.date)}")
        return 1
    print(f"已回滚（新版本，见留痕）: {path}")
    print("提示：库内池行（bc.watch / 准入台账）不随报告回滚，请另行核对。")
    return 0


__all__ = [
    "ROLLBACK_ABORTED",
    "ROLLBACK_DONE",
    "ROLLBACK_PENDING",
    "RollbackAborted",
    "RollbackReceiptPending",
    "human_sign_diff",
    "last_rollback",
    "main",
    "pick_target",
    "read_rollback_receipt",
    "receipt_problem",
    "reconcile_command",
    "reconcile_rollback",
    "rollback_receipt_path",
    "rollback_report",
    "rollback_row_done",
    "settled_last_rollback",
]
