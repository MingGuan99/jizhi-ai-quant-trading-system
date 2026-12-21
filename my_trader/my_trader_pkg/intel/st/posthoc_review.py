"""短线 ②观察池 / ③作战清单 **一次性历史事后补评**入口（2026-11-27 用户裁决 r125）。

为什么要有：``st.review`` 只处理北京当前业务日并真实调用供应商，``run_batch`` 拒绝
``st_core`` 带历史 ``--date``，watch/core 只有 ``intel.sqlite`` 常驻表、没有按日版本 ⇒
2026-11-18..11-26 中生产没跑出来的业务日，观察池与作战清单在页面上永久缺失。用户
裁决开 C1-a 新例外：**只补这一次**、允许真实调用供应商、产物标「事后补评」、不当作
当时的有效结论、**必须防前视**；功能正常后不再补历史。

硬边界：

- **显式开启**：只经本模块 CLI，必须 ``--enable`` + ``--ruling r125`` + ``--operator`` +
  ``--reason``；目标日只接受 ``ALLOWED_DAYS`` 明确列出的 7 个交易日；补完用 ``--close``
  落关闭标记，之后任何调用都拒绝。不注册计划任务、不接 ``run_batch``。
- **防前视**：每个产物有 ``as_of`` 截止时刻（观察池 = D 日 19:07 生产评审时点，作战
  清单 = D 日 08:30 盘前时点）。输入只取 ``as_of`` 之前已存在的数据：
  初筛池只读 D（作战清单读前一交易日 E）的按日文件；监管公告按原文发布时刻截止
  （``regulatory.published_not_after``）；冷却只认 ``exited_at ≤ D`` 的退池行；
  不读 D+1 及以后的任何价格、成交、收益、池状态或常驻表成员。提示词复用生产证据包，
  不含任何日期，也不含「事后/补评」类暗示字样（机械测试钉住）。
- **零生产写入**：生产 ``intel.sqlite`` 只读打开（``mode=ro`` + ``query_only``），
  不写 watch/core 常驻表、假设表、准入台账；不改写任何已有生产产物（``reviews/`` /
  ``st_core_D*.json``）。只新增 ``st_pools/posthoc/`` 下的按日文件与收据；已存在即跳过。
- **下游拒收**：产物路径与命名不被 ``st_core`` / 二签 / ``load_universe`` / 就绪探测
  读到，载荷恒 ``execution_blocked`` / ``conclusion_valid=false``（见 ``posthoc_artifacts``）。
- **残余风险如实披露**：供应商模型训练语料可能覆盖目标日之后的走势，无法从技术上
  排除；写进每个产物的 ``residual_risks``，不宣称已消除。

CLI::

    python -m my_trader_pkg.intel.st.posthoc_review --data-dir <data/intel> \\
        --enable --ruling r125 --operator <署名> --reason <原因> \\
        --date 20261118 [--date ...] [--dry-run]
    python -m my_trader_pkg.intel.st.posthoc_review --data-dir <data/intel> \\
        --close --operator <署名> --reason <原因>

退出码（2026-12-03 深度审计 S-6 对齐）: 0 = 执行完成（日级非 ERROR 状态按收据如实
留痕, 保持既有口径）; 1 = 已执行但某日结果 ``status=ERROR``（stdout 仍输出含 ``results``
的完整收据）; 2 = 参数/输入致命错误（前置校验拒绝, 不写任何文件）。``--dry-run`` 只核
输入与预算, 退出码不因日级 ERROR 变化（保持既有 dry-run 行为）。
"""

from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import logging
import math
import re
import sys
import uuid
from contextlib import nullcontext
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import CN_TZ, now_cn
from my_trader_pkg.intel.st.historical_artifacts import (
    is_failure_marker,
    st_historical_pool_file_path,
    st_historical_usable,
)
from my_trader_pkg.intel.st.pool_artifacts import payload_hash, st_pool_file_path
from my_trader_pkg.intel.st.posthoc_artifacts import (
    KIND_CORE,
    KIND_REVIEW,
    POSTHOC_LABEL,
    POSTHOC_PROVENANCE,
    POSTHOC_RULING,
    closed_marker_path,
    posthoc_dir,
    posthoc_identity_error,
    posthoc_path,
    real_review_path,
)

logger = logging.getLogger("intel.st.posthoc_review")

#: 裁决 r125 明确列出的目标交易日（只补这一次；扩日须新裁决改代码，不接受命令行扩面）。
#: 11-27 按用户裁决走正常生产（当晚 run_batch 产出规范收盘件，②③由 11-30 生产批生成），不在补评范围。
ALLOWED_DAYS: frozenset[_dt.date] = frozenset(
    _dt.date(2026, 11, day) for day in (18, 19, 20, 23, 24, 25, 26)
)
#: 决策截止时点 = 生产计划任务时刻（``scripts/register_intel_scheduled_tasks.py``）
REVIEW_CUTOFF = _dt.time(19, 7)
CORE_CUTOFF = _dt.time(8, 30)
#: 每日供应商调用上限：观察池快审 1 次；作战清单是机械推导，不调用供应商
MAX_CALLS_PER_DAY = 1
#: 同一业务日跨多次运行的供应商调用总上限（按历次收据累计；无结论重跑也计入）
MAX_ATTEMPTS_PER_DAY = 3
_FUTURE_HINT_RE = re.compile(r"事后|补评|回溯|复盘|posthoc|hindsight|backfill", re.IGNORECASE)

RESIDUAL_RISKS = (
    "供应商模型的训练语料可能覆盖目标日之后的市场走势，评审结论可能隐含后验知识；"
    "本路径只能保证输入与提示词不含未来数据，无法从技术上消除该风险",
    "初筛池若取自显式历史回补（st_primary_D.historical.json），该文件计算于目标日之后，"
    "按其自身 PIT 合同复原，证券名称/流通股本等终端当期字段为近似（见其 pit_notes）",
    "观察池只还原目标日当次首签结论，不还原常驻表的连续在册、落出计数与假设状态机",
    "作战清单为机械推导建议，不做二签（人工或模型），常驻表专有字段（如 profit_surge_reduced）按缺省",
    "监管公告按原文发布时刻截止；只有发布日没有时刻的公告仅认目标日前一日及更早（保守排除）",
)


class StPosthocError(RuntimeError):
    """入口前置不满足（显式失败，不写任何文件）。"""


def _parse_day(text: str) -> _dt.date:
    return _dt.datetime.strptime(text, "%Y%m%d").replace(tzinfo=CN_TZ).date()


def _as_of(day: _dt.date, cutoff: _dt.time) -> _dt.datetime:
    return _dt.datetime.combine(day, cutoff, tzinfo=CN_TZ)


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _canonical_sha(obj: Any) -> str:
    return _sha256(
        json.dumps(obj, ensure_ascii=False, allow_nan=False, sort_keys=True).encode("utf-8")
    )


def _read_json(path: Path) -> tuple[Any, bytes]:
    raw = path.read_bytes()
    return json.loads(raw), raw


def _payload_day(payload: dict[str, Any]) -> str:
    raw = str(payload.get("date") or "")
    return f"{raw[:4]}-{raw[4:6]}-{raw[6:]}" if re.fullmatch(r"\d{8}", raw) else raw


# ---------------------------------------------------------------------------
# 输入（全部按业务日 / 截止时刻取，禁止触达 D+1）
# ---------------------------------------------------------------------------


def load_scan_input(cfg: Any, day: _dt.date) -> dict[str, Any]:
    """D 日初筛池按日文件：规范文件优先；缺日/失败标记才回退显式历史回补产物。

    返回 ``{"status": "ok", payload, path, sha256, origin}`` 或 ``{"status": <原因>}``。
    规范文件存在但不合格时不旁路到回补产物（C1 不可变：无法证明它不是有效结论）。
    """
    canonical = st_pool_file_path(cfg, "st.scan", day)
    if canonical.is_file():
        try:
            payload, raw = _read_json(canonical)
        except (OSError, ValueError):
            return {"status": "SCAN_UNREADABLE", "path": str(canonical)}
        # 盘前快照与收盘扫描共用同一路径：只有有效收盘结论（与 read_close_scan_artifact 同判据）
        # 才算 D 日初筛池；盘前件/降级件按缺日处理，回退历史回补产物，都无则 SCAN_NOT_CLOSE。
        is_close = (
            isinstance(payload, dict)
            and payload.get("snapshot_id") == "close"
            and payload.get("degraded") is False
        )
        if is_close:
            entries = payload.get("entries")
            if (
                _payload_day(payload) != day.isoformat()
                or not isinstance(entries, list)
                or payload.get("payload_hash") != payload_hash(entries)
            ):
                return {"status": "SCAN_INVALID", "path": str(canonical)}
            return {
                "status": "ok",
                "payload": payload,
                "path": str(canonical),
                "sha256": _sha256(raw),
                "origin": "canonical",
            }
    historical = st_historical_pool_file_path(cfg, day)
    if historical.is_file():
        try:
            payload, raw = _read_json(historical)
        except (OSError, ValueError):
            return {"status": "SCAN_UNREADABLE", "path": str(historical)}
        if not st_historical_usable(day, payload) or payload.get("degraded") is not False:
            return {"status": "SCAN_INVALID", "path": str(historical)}
        return {
            "status": "ok",
            "payload": payload,
            "path": str(historical),
            "sha256": _sha256(raw),
            "origin": "historical_backfill",
        }
    return {"status": "SCAN_NOT_CLOSE" if canonical.is_file() else "SCAN_MISSING"}


def _scan_input_record(scan: dict[str, Any], day: _dt.date, as_of: _dt.datetime) -> dict[str, Any]:
    payload = scan["payload"]
    generated_at = str(payload.get("historical_available_at") or payload.get("generated_at") or "")
    try:
        late = _dt.datetime.fromisoformat(generated_at) > as_of
    except ValueError:
        late = None
    return {
        "role": "st_scan",
        "business_day": day.isoformat(),
        "path": scan["path"],
        "sha256": scan["sha256"],
        "origin": scan["origin"],
        "scan_id": payload.get("scan_id"),
        "payload_hash": payload.get("payload_hash"),
        "generated_at": generated_at,
        # 回补产物计算于目标日之后：内容按其 PIT 合同复原，如实标注而不冒充当时文件
        "generated_after_as_of": late,
    }


def _env_of(payload: dict[str, Any]) -> tuple[str, float | None, float | None]:
    raw_env = payload.get("env")
    env: dict[str, Any] = raw_env if isinstance(raw_env, dict) else {}
    raw_ind = env.get("indicators")
    indicators: dict[str, Any] = raw_ind if isinstance(raw_ind, dict) else {}
    raw_coeff = env.get("env_coeff")
    raw_one = indicators.get("one_to_two")
    coeff = float(raw_coeff) if isinstance(raw_coeff, (int, float)) else None
    one = float(raw_one) if isinstance(raw_one, (int, float)) else None
    return str(env.get("stage") or ""), coeff, one


def _scored_candidates(payload: dict[str, Any], limit: int) -> list[dict[str, Any]]:
    """扫描产物 → 评审候选（与生产 st_scores 同口径：只取有总分者，按总分降序截断）。"""
    rows: list[dict[str, Any]] = []
    for entry in payload.get("entries") or []:
        scan = (entry.get("reviews") or {}).get("st_scan") or {}
        if scan.get("score") is None:
            continue
        rows.append(
            {
                "code": str(entry["code"]),
                "total_score": scan.get("score"),
                "play_type": scan.get("play_type") or "",
                "payload": {"dims": scan.get("dims") or {}, "missing": scan.get("missing")},
            }
        )
    return sorted(rows, key=lambda r: -float(r.get("total_score") or 0))[:limit]


def _regulatory_input(
    store: Any, day: _dt.date, codes: set[str], as_of: _dt.datetime
) -> tuple[dict[str, list[str]], dict[str, Any]]:
    from my_trader_pkg.intel.st.regulatory import regulatory_hits

    hits = regulatory_hits(store, day, codes, as_of=as_of)
    by_code: dict[str, list[str]] = {}
    for hit in hits:
        by_code.setdefault(str(hit["code"]), []).append(str(hit["kind"]))
    evidence = sorted(
        (
            {"code": h["code"], "doc_id": h["doc_id"], "published_at": h["published_at"]}
            for h in hits
        ),
        key=lambda h: (h["code"], h["doc_id"]),
    )
    record = {
        "role": "regulatory_documents",
        "business_day": day.isoformat(),
        "published_not_after": as_of.isoformat(),
        "hits": evidence,
        "sha256": _canonical_sha(evidence),
    }
    return by_code, record


def _cooldown_input(
    store: Any, day: _dt.date, codes: list[str], *, exited_not_after: _dt.date
) -> tuple[set[str], dict[str, Any]]:
    """冷却闸输入：只认截止时点前已发生的退池行。

    观察池（D 19:07）可见 D 日收盘扫描写入的退池（``exited_at = D``）；作战清单
    （D 08:30 盘前）只能看到前一交易日及更早的退池 —— D 日退池在盘后才写入。
    """
    from my_trader_pkg.intel.st.exits import REENTRY_THEME

    blocked = {
        code: until
        for code in codes
        if (
            until := store.reentry_blocked(
                code, REENTRY_THEME, day.isoformat(), as_of=exited_not_after
            )
        )
    }
    record = {
        "role": "reentry_log",
        "business_day": exited_not_after.isoformat(),
        "exited_not_after": exited_not_after.isoformat(),
        "blocked": dict(sorted(blocked.items())),
        "sha256": _canonical_sha(dict(sorted(blocked.items()))),
    }
    return set(blocked), record


# ---------------------------------------------------------------------------
# 供应商调用（现有 llm.py 链路；记录调用次数、token 与提示词摘要）
# ---------------------------------------------------------------------------


def _estimate_tokens(text: str) -> int:
    """保守上界：按每字符 1 token 计（中文实测约 0.6 token/字）。"""
    return len(text)


class _CallLedger:
    """包装快审调用：计数、限额、提示词摘要与 usage；超额直接拒绝（不发请求）。"""

    def __init__(
        self,
        llm_call_fn: Callable[..., str] | None,
        timeout: float,
        limit: int,
        sink: dict[str, Any] | None = None,
    ) -> None:
        self._sink = sink if sink is not None else {}
        self._inner = llm_call_fn
        self._timeout = timeout
        self._limit = limit
        self.calls = 0
        self.prompts: list[dict[str, Any]] = []
        self.usage: list[dict[str, Any]] = []

    def __call__(self, system: str, user: str, **_kw: Any) -> str:
        import my_trader_pkg.intel.llm as llm

        if self.calls >= self._limit:
            raise llm.IntelLLMUnavailable("事后补评单日供应商调用已达上限")
        self.calls += 1
        # 先记账后发请求：中途异常也不丢调用次数（收据在 finally 落盘）
        self._sink["calls"] = self.calls
        self._sink.setdefault("usage", self.usage)
        self.prompts.append(
            {
                "system_sha256": _sha256(system.encode("utf-8")),
                "user_sha256": _sha256(user.encode("utf-8")),
                "estimated_input_tokens": _estimate_tokens(system + user),
            }
        )
        if self._inner is not None:
            return self._inner(system=system, user=user)
        try:
            text, usage = llm.call_usage(
                system,
                user,
                tier="flash",
                max_tokens=4096,
                timeout=self._timeout,
                temperature=0.0,
                retries=0,
            )
        except llm.IntelLLMUnavailable as exc:
            self.usage.append(dict(exc.partial_usage))
            raise
        self.usage.append(dict(usage))
        return text


def _config_record(cfg: Any) -> dict[str, Any]:
    """本次运行实际使用的口径参数（随当前配置变化，记入输入清单以便复核）。"""
    values = {
        "st_review_max_candidates": int(cfg.st_review_max_candidates),
        "st_one_to_two_floor": float(cfg.st_one_to_two_floor),
        "st_core_max": int(cfg.st_core_max),
        "review_cutoff": REVIEW_CUTOFF.isoformat(),
        "core_cutoff": CORE_CUTOFF.isoformat(),
    }
    return {"role": "config", **values, "sha256": _canonical_sha(values)}


def prior_calls(cfg: Any, day: _dt.date) -> int:
    """历次收据累计的该日供应商调用次数（收据不可读按上限计，防绕过预算）。"""
    total = 0
    for path in (posthoc_dir(cfg) / "receipts").glob("*.json"):
        try:
            receipt = json.loads(path.read_text(encoding="utf-8"))
            total += int((receipt.get("calls_by_day") or {}).get(day.isoformat(), 0))
        except (OSError, ValueError, TypeError, AttributeError):
            return MAX_ATTEMPTS_PER_DAY
    return total


def _assert_prompt_clean(system: str, user: str, days: list[_dt.date]) -> None:
    """提示词防前视自检：不得出现目标窗口任何日期或「事后」类字样（违者不发请求）。"""
    text = system + "\n" + user
    for day in days:
        for form in (day.isoformat(), f"{day:%Y%m%d}", f"{day.month}月{day.day}日"):
            if form in text:
                raise StPosthocError(f"提示词含日期 {form}，拒绝发起事后补评调用")
    if _FUTURE_HINT_RE.search(user) or _FUTURE_HINT_RE.search(system):
        raise StPosthocError("提示词含事后/补评类暗示字样，拒绝发起调用")


# ---------------------------------------------------------------------------
# 产物
# ---------------------------------------------------------------------------


def _product(
    kind: str,
    day: _dt.date,
    *,
    as_of: _dt.datetime,
    run: dict[str, Any],
    inputs: list[dict[str, Any]],
    entries: list[dict[str, Any]],
    extra: dict[str, Any],
) -> dict[str, Any]:
    product = {
        "kind": kind,
        "date": day.isoformat(),
        "posthoc_review": True,
        "provenance": POSTHOC_PROVENANCE,
        "ruling": POSTHOC_RULING,
        "label": POSTHOC_LABEL,
        "execution_blocked": True,
        "promotion_eligible": False,
        "conclusion_valid": False,
        "formal_sample": False,
        "run_kind": "posthoc",
        "as_of": as_of.isoformat(),
        "posthoc": {**run, "computed_at": now_cn().isoformat()},
        "inputs": inputs,
        "residual_risks": list(RESIDUAL_RISKS),
        **extra,
        "entries": entries,
        "payload_hash": payload_hash(entries),
    }
    error = posthoc_identity_error(kind, day, product)
    if error is not None:  # 自检：写出的产物必须能过读侧校验
        raise StPosthocError(f"事后补评产物自检失败: {error}")
    return product


def _write_new(path: Path, product: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        atomic_write_json(path, product, overwrite=False)
    except FileExistsError as exc:
        raise StPosthocError(f"事后补评产物已存在，拒绝覆盖: {path}") from exc


def _review_day(
    cfg: Any,
    store: Any,
    day: _dt.date,
    *,
    run: dict[str, Any],
    llm_call_fn: Callable[..., str] | None,
    dry_run: bool,
    days: list[_dt.date],
    sink: dict[str, Any] | None = None,
) -> dict[str, Any]:
    from my_trader_pkg.intel.high_pool import load_preset
    from my_trader_pkg.intel.pool_enums import STAGE_RECEDE
    from my_trader_pkg.intel.st.review import (
        candidate_pack,
        gate_first_sign,
        review_verdicts,
    )

    row: dict[str, Any] = {"kind": KIND_REVIEW, "business_day": day.isoformat()}
    if real_review_path(cfg, day).exists():
        return {**row, "status": "REAL_REVIEW_PRESENT", "calls": 0}
    target = posthoc_path(cfg, KIND_REVIEW, day)
    if target.exists():
        return {**row, "status": "POSTHOC_EXISTS", "path": str(target), "calls": 0}
    scan = load_scan_input(cfg, day)
    if scan["status"] != "ok":
        return {**row, "status": scan["status"], "calls": 0}
    as_of = _as_of(day, REVIEW_CUTOFF)
    payload = scan["payload"]
    stage, _, one_to_two = _env_of(payload)
    if not stage:
        # 环境档缺失：退潮闸/一进二闸会静默失效，fail-closed 不评
        return {**row, "status": "ENV_INVALID", "calls": 0}
    candidates = _scored_candidates(payload, int(cfg.st_review_max_candidates))
    codes = [c["code"] for c in candidates]
    reg_by_code, reg_record = _regulatory_input(store, day, set(codes), as_of)
    cooldown_codes, cooldown_record = _cooldown_input(store, day, codes, exited_not_after=day)
    # 监管信号只给事件类别，不带标题/日期，避免提示词出现日期
    packs = [candidate_pack(c, reg_by_code.get(c["code"]) or []) for c in candidates]
    preset_sha = _sha256(load_preset("st_review.md").encode("utf-8"))
    inputs = [
        _scan_input_record(scan, day, as_of),
        reg_record,
        cooldown_record,
        {"role": "preset", "name": "st_review.md", "sha256": preset_sha},
        _config_record(cfg),
    ]
    row.update(candidates_n=len(candidates), packs_chars=sum(len(p) for p in packs))
    if dry_run:
        return {
            **row,
            "status": "DRY_RUN",
            "calls": 0,
            "planned_calls": 1 if packs else 0,
            "estimated_input_tokens_upper": _estimate_tokens("".join(packs)) + 2000,
            "inputs": inputs,
        }
    if llm_call_fn is None:
        import my_trader_pkg.intel.llm as llm

        if not llm.is_available():
            # 读不到密钥：不发请求、不计入当日预算（避免空跑锁死额度）
            return {**row, "status": "CREDENTIALS_UNAVAILABLE", "calls": 0}
    used = prior_calls(cfg, day)
    if packs and used >= MAX_ATTEMPTS_PER_DAY:
        return {**row, "status": "CALL_BUDGET_EXHAUSTED", "calls": 0, "prior_calls": used}
    ledger = _CallLedger(llm_call_fn, float(cfg.st_review_timeout), MAX_CALLS_PER_DAY, sink)

    def guarded(system: str, user: str, **kw: Any) -> str:
        _assert_prompt_clean(system, user, days)
        return ledger(system=system, user=user, **kw)

    verdicts = (
        review_verdicts(packs, llm_call_fn=guarded, timeout=float(cfg.st_review_timeout))
        if packs
        else {}
    )
    verdicts = {
        code: verdict
        for code in codes
        if (verdict := verdicts.get(code)) is not None and isinstance(verdict.get("fit"), bool)
    }
    llm_record = {"calls": ledger.calls, "prompts": ledger.prompts, "usage": ledger.usage}
    if candidates and not verdicts:
        # 无结论 ≠ 空结论：不写产物，可在恢复后重跑（pool_write_retract_guard §0）
        return {**row, "status": "LLM_NO_CONCLUSION", "calls": ledger.calls, "llm": llm_record}
    if len(verdicts) != len(candidates):
        # 部分结论：产物一旦落盘即不可重补，故不写，留待重跑取得完整结论
        missing = sorted(set(codes) - set(verdicts))
        return {
            **row,
            "status": "LLM_PARTIAL",
            "calls": ledger.calls,
            "missing": missing,
            "llm": llm_record,
        }
    entries: list[dict[str, Any]] = []
    for cand in candidates:
        code = cand["code"]
        verdict = verdicts.get(code)
        fit, score, dims, reason = gate_first_sign(
            verdict,
            reg_hit=bool(reg_by_code.get(code)),
            env_recede=stage == STAGE_RECEDE,
            cooldown=code in cooldown_codes,
            play_type=cand["play_type"],
            one_to_two=one_to_two,
            one_to_two_floor=float(cfg.st_one_to_two_floor),
        )
        entries.append(
            {
                "code": code,
                "play_type": cand["play_type"],
                "total_score": cand["total_score"],
                "reviews": {
                    "st_review": {
                        "fit": fit,
                        "score": score,
                        "dims": dims,
                        "reason": reason,
                        "failed": verdict is None,
                        "reg_hit": bool(reg_by_code.get(code)),
                        "cooldown": code in cooldown_codes,
                    }
                },
                "final": {
                    "admitted": fit,
                    "needs_review": True,
                    "notes": f"{POSTHOC_LABEL}；首签快审，未经人工二签，禁止执行",
                },
            }
        )
    product = _product(
        KIND_REVIEW,
        day,
        as_of=as_of,
        run=run,
        inputs=inputs,
        entries=entries,
        extra={"env_stage": stage, "llm": llm_record},
    )
    _write_new(target, product)
    return {
        **row,
        "status": "POSTHOC_WRITTEN",
        "path": str(target),
        "calls": ledger.calls,
        "fit_n": sum(1 for e in entries if e["final"]["admitted"]),
        "llm": llm_record,
    }


def _real_core_valid(cfg: Any, day: _dt.date) -> bool:
    """D 日已有生产 st_core 有效结论（任一发布版本 conclusion_valid=true）即不补。"""
    for path in Path(cfg.st_dir).glob(f"st_core_{day:%Y%m%d}*.json"):
        if not re.fullmatch(rf"st_core_{day:%Y%m%d}(?:__r\d+)?\.json", path.name):
            continue
        try:
            document = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return True  # 无法证明不是有效结论时不旁路（C1）
        if isinstance(document, dict) and document.get("conclusion_valid") is True:
            return True
    return False


def _first_sign_source(cfg: Any, prev: _dt.date) -> dict[str, Any]:
    """前一交易日首签：生产首签优先（须绑定同日规范扫描），缺席才用事后补评首签。"""
    real = real_review_path(cfg, prev)
    if real.exists():
        try:
            review, raw = _read_json(real)
            bound = review["meta"]["scan"]
            entries = review.get("entries") or []
        except (OSError, ValueError, KeyError, TypeError):
            return {"status": "FIRST_SIGN_UNREADABLE"}
        scan = load_scan_input(cfg, prev)
        if (
            scan["status"] != "ok"
            or scan["origin"] != "canonical"
            or not isinstance(bound, dict)
            or str(bound.get("sha256") or "").lower() != scan["sha256"]
        ):
            return {"status": "FIRST_SIGN_UNBOUND"}
        try:
            all_failed = bool(entries) and all(e["reviews"]["st_review"]["failed"] for e in entries)
            fits = [
                str(e["code"]) for e in entries if (e.get("final") or {}).get("admitted") is True
            ]
        except (KeyError, TypeError, AttributeError):
            return {"status": "FIRST_SIGN_UNREADABLE"}
        if all_failed:
            return {"status": "FIRST_SIGN_UNAVAILABLE"}
        return {
            "status": "ok",
            "origin": "production",
            "path": str(real),
            "sha256": _sha256(raw),
            "fits": fits,
            "scan": scan,
        }
    posthoc = posthoc_path(cfg, KIND_REVIEW, prev)
    if posthoc.exists():
        try:
            review, raw = _read_json(posthoc)
        except (OSError, ValueError):
            return {"status": "FIRST_SIGN_UNREADABLE"}
        if posthoc_identity_error(KIND_REVIEW, prev, review) is not None:
            return {"status": "FIRST_SIGN_UNVERIFIED"}
        scan = load_scan_input(cfg, prev)
        recorded = next((i for i in review["inputs"] if i.get("role") == "st_scan"), None)
        if recorded is None:
            return {"status": "FIRST_SIGN_UNVERIFIED"}
        if scan["status"] != "ok" or scan["sha256"] != recorded["sha256"]:
            return {"status": "FIRST_SIGN_UNBOUND"}
        fits = [str(e["code"]) for e in review["entries"] if e["final"]["admitted"] is True]
        return {
            "status": "ok",
            "origin": "posthoc",
            "path": str(posthoc),
            "sha256": _sha256(raw),
            "fits": fits,
            "scan": scan,
        }
    return {"status": "FIRST_SIGN_MISSING"}


def _core_day(cfg: Any, store: Any, day: _dt.date, *, run: dict[str, Any]) -> dict[str, Any]:
    """作战清单：前一交易日盘后首签 + 环境 → 机械推导（不调用供应商、不做二签）。"""
    from my_trader_pkg.intel.st.portfolio import portfolio_suggest
    from my_trader_pkg.market.trading_session import previous_trading_day

    row: dict[str, Any] = {"kind": KIND_CORE, "business_day": day.isoformat(), "calls": 0}
    if _real_core_valid(cfg, day):
        return {**row, "status": "REAL_CORE_VALID"}
    target = posthoc_path(cfg, KIND_CORE, day)
    if target.exists():
        return {**row, "status": "POSTHOC_EXISTS", "path": str(target)}
    prev = previous_trading_day(day)
    source = _first_sign_source(cfg, prev)
    if source["status"] != "ok":
        return {**row, "status": source["status"], "first_sign_day": prev.isoformat()}
    as_of = _as_of(day, CORE_CUTOFF)
    scan = source["scan"]
    stage, env_coeff, _ = _env_of(scan["payload"])
    if not stage or env_coeff is None or not math.isfinite(env_coeff) or not 0 <= env_coeff <= 1:
        return {**row, "status": "ENV_INVALID", "first_sign_day": prev.isoformat()}
    by_code = {c["code"]: c for c in _scored_candidates(scan["payload"], 10**6)}
    fits = [code for code in source["fits"] if code in by_code]
    reg_by_code, reg_record = _regulatory_input(store, day, set(fits), as_of)
    cooldown_codes, cooldown_record = _cooldown_input(store, day, fits, exited_not_after=prev)
    entries_in = [
        {
            "code": code,
            "name": "",
            "play_type": str(by_code[code]["play_type"]),
            "total_score": float(by_code[code]["total_score"] or 0),
            "profit_surge_reduced": False,
        }
        for code in fits
        if code not in reg_by_code and code not in cooldown_codes
    ]
    coeff = 0.0 if stage in ("退潮", "冰点") else env_coeff
    suggestion = portfolio_suggest(entries_in, coeff, core_max=int(cfg.st_core_max))
    entries = [
        {
            "code": s["code"],
            "reviews": {
                "st_core": {
                    "play_type": s["play_type"],
                    "cap_pct": s["cap_pct"],
                    "chase": s["chase"],
                    "break_pct": s["break_pct"],
                    "notes": s["notes"],
                    "first_review_date": prev.isoformat(),
                    "first_review_sha256": source["sha256"],
                    "first_review_origin": source["origin"],
                }
            },
            "final": {
                "admitted": True,
                "needs_review": True,
                "position_cap": f"{s['cap_pct']}%",
                "notes": f"{POSTHOC_LABEL}；作战清单机械推导，未做二签，禁止执行",
            },
        }
        for s in suggestion["suggestions"]
        if s["cap_pct"] > 0
    ]
    inputs = [
        {
            "role": "first_sign",
            "business_day": prev.isoformat(),
            "path": source["path"],
            "sha256": source["sha256"],
            "origin": source["origin"],
        },
        _scan_input_record(scan, prev, as_of),
        reg_record,
        cooldown_record,
        _config_record(cfg),
    ]
    product = _product(
        KIND_CORE,
        day,
        as_of=as_of,
        run=run,
        inputs=inputs,
        entries=entries,
        extra={
            "env_stage": stage,
            "env_coeff": coeff,
            "env_source_date": prev.isoformat(),
            "second_sign": "not_performed",
            "excluded": {
                "regulatory": sorted(set(fits) & set(reg_by_code)),
                "cooldown": sorted(set(fits) & cooldown_codes),
                "zero_cap": sorted(
                    s["code"] for s in suggestion["suggestions"] if s["cap_pct"] <= 0
                ),
            },
        },
    )
    _write_new(target, product)
    return {
        **row,
        "status": "POSTHOC_WRITTEN",
        "path": str(target),
        "first_sign_day": prev.isoformat(),
        "first_sign_origin": source["origin"],
        "core_n": len(entries),
    }


# ---------------------------------------------------------------------------
# 入口
# ---------------------------------------------------------------------------


def _preflight(
    cfg: Any, days: list[_dt.date], *, operator: str, reason: str, ruling: str, today: _dt.date
) -> list[_dt.date]:
    from my_trader_pkg.market.trading_session import is_trading_day_strict

    if closed_marker_path(cfg).exists():
        raise StPosthocError(f"事后补评入口已关闭，拒绝再补历史: {closed_marker_path(cfg)}")
    if not operator.strip() or not reason.strip():
        raise StPosthocError("事后补评必须留痕 --operator 与 --reason")
    if ruling != POSTHOC_RULING:
        raise StPosthocError(f"事后补评只认用户裁决 {POSTHOC_RULING}")
    if not days:
        raise StPosthocError("缺少目标业务日（--date YYYYMMDD，可重复）")
    if len(set(days)) != len(days):
        raise StPosthocError("目标业务日重复")
    for day in days:
        if day not in ALLOWED_DAYS:
            raise StPosthocError(f"{day.isoformat()} 不在裁决明确列出的补评日期内")
        if day >= today:
            raise StPosthocError(f"{day.isoformat()} 不早于北京今日：当日只走生产批")
        if not is_trading_day_strict(_dt.datetime.combine(day, _dt.time(10))):
            raise StPosthocError(f"{day.isoformat()} 不是交易日")
    return sorted(days)


def run_st_posthoc_review(
    cfg: Any,
    days: list[_dt.date],
    *,
    operator: str,
    reason: str,
    ruling: str,
    store: Any = None,
    llm_call_fn: Callable[..., str] | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """逐日升序：先补 D 观察池（首签），再补 D 作战清单（读前一交易日首签）。"""
    from my_trader_pkg.intel.store import IntelStore

    started = now_cn()
    ordered = _preflight(
        cfg,
        days,
        operator=str(operator or ""),
        reason=str(reason or ""),
        ruling=ruling,
        today=started.date(),
    )
    run_id = f"st-posthoc-{started:%Y%m%d-%H%M%S}-{uuid.uuid4().hex[:12]}"
    run = {"run_id": run_id, "operator": operator.strip(), "reason": reason.strip()}
    results: list[dict[str, Any]] = []
    source = nullcontext(store) if store is not None else IntelStore.open_read_only(cfg.db_path)
    spent: dict[str, dict[str, Any]] = {}
    halted = False
    try:
        with source as reader:
            for day in ordered:
                key = day.isoformat()
                if halted:
                    results.append({"kind": KIND_REVIEW, "business_day": key, "status": "NOT_RUN"})
                    continue
                sink = spent.setdefault(key, {})
                stage_kind = KIND_REVIEW
                try:
                    review = _review_day(
                        cfg,
                        reader,
                        day,
                        run=run,
                        llm_call_fn=llm_call_fn,
                        dry_run=dry_run,
                        days=ordered,
                        sink=sink,
                    )
                    results.append(review)
                    if not dry_run:
                        stage_kind = KIND_CORE
                        results.append(_core_day(cfg, reader, day, run=run))
                except StPosthocError as exc:
                    # 逐日失败入账并停止后续日（后一日作战清单依赖本日首签）
                    results.append(
                        {
                            "kind": stage_kind,
                            "business_day": key,
                            "status": "ERROR",
                            "error": str(exc),
                        }
                    )
                    halted = True
    finally:
        calls_by_day = {key: int(sink.get("calls") or 0) for key, sink in spent.items()}
        receipt = {
            "run_id": run_id,
            "ruling": POSTHOC_RULING,
            "provenance": POSTHOC_PROVENANCE,
            "operator": run["operator"],
            "reason": run["reason"],
            "dry_run": dry_run,
            "started_at": started.isoformat(),
            "finished_at": now_cn().isoformat(),
            "days": [day.isoformat() for day in ordered],
            "calls_by_day": calls_by_day,
            "calls_total": sum(calls_by_day.values()),
            "usage_by_day": {key: sink.get("usage", []) for key, sink in spent.items()},
            "production_db_readonly": str(cfg.db_path),
            "execution_blocked": True,
            "results": results,
        }
        if not dry_run:
            receipts = posthoc_dir(cfg) / "receipts"
            receipts.mkdir(parents=True, exist_ok=True)
            atomic_write_json(receipts / f"{run_id}.json", receipt, overwrite=False)
            receipt["receipt_path"] = str(receipts / f"{run_id}.json")
    return receipt


def close_posthoc(cfg: Any, *, operator: str, reason: str) -> dict[str, Any]:
    """补完后关闭入口：落关闭标记，此后任何事后补评调用都被拒绝。"""
    if not operator.strip() or not reason.strip():
        raise StPosthocError("关闭事后补评必须留痕 --operator 与 --reason")
    marker = closed_marker_path(cfg)
    body = {
        "closed": True,
        "ruling": POSTHOC_RULING,
        "operator": operator.strip(),
        "reason": reason.strip(),
        "closed_at": now_cn().isoformat(),
        "note": "功能正常后不再补历史；重开须新的用户裁决与代码变更",
    }
    marker.parent.mkdir(parents=True, exist_ok=True)
    try:
        atomic_write_json(marker, body, overwrite=False)
    except FileExistsError as exc:
        raise StPosthocError(f"事后补评入口已关闭: {marker}") from exc
    return {"ok": True, "path": str(marker), **body}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="短线观察池/作战清单一次性历史事后补评（裁决 r125；产物非当时结论，禁止执行）"
    )
    parser.add_argument("--data-dir", required=True, type=Path, help="生产 data/intel")
    parser.add_argument("--operator", required=True, help="操作者署名（留痕）")
    parser.add_argument("--reason", required=True, help="补评原因（留痕）")
    parser.add_argument("--date", action="append", default=[], help="目标业务日 YYYYMMDD，可重复")
    parser.add_argument("--ruling", default="", help=f"用户裁决编号（必须为 {POSTHOC_RULING}）")
    parser.add_argument("--enable", action="store_true", help="显式开启事后补评")
    parser.add_argument(
        "--dry-run", action="store_true", help="只核输入与预算，不调用供应商、不写文件"
    )
    parser.add_argument("--close", action="store_true", help="补完后关闭入口")
    args = parser.parse_args(argv)
    from my_trader_pkg.intel.config import IntelConfig

    cfg = IntelConfig(data_dir=args.data_dir.resolve())
    try:
        if args.close:
            if args.date or args.enable:
                parser.error("--close 不与 --date/--enable 同用")
            result = close_posthoc(cfg, operator=args.operator, reason=args.reason)
        else:
            if not args.enable:
                raise StPosthocError("事后补评须显式 --enable")
            try:
                days = [_parse_day(text) for text in args.date]
            except ValueError:
                parser.error("--date 必须为 YYYYMMDD")
            result = run_st_posthoc_review(
                cfg,
                days,
                operator=args.operator,
                reason=args.reason,
                ruling=args.ruling,
                dry_run=args.dry_run,
            )
    except StPosthocError as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False, allow_nan=False))
        return 2
    print(json.dumps(result, ensure_ascii=False, allow_nan=False, default=str))
    # 2026-12-03 审计 S-6: 非 dry-run 且日级结果含 ERROR 时, 已执行但不可读作成功;
    # 用 1 与「参数/输入致命错误 = 2」区分。收据已完整打印 (含 results), 不丢证据。
    # dry-run 只核输入与预算, 退出码保持既有 0 口径。
    results = result.get("results") if isinstance(result, dict) else None
    if not args.dry_run and any(row.get("status") == "ERROR" for row in results or []):
        return 1
    return 0


__all__ = [
    "ALLOWED_DAYS",
    "CORE_CUTOFF",
    "MAX_CALLS_PER_DAY",
    "RESIDUAL_RISKS",
    "REVIEW_CUTOFF",
    "StPosthocError",
    "close_posthoc",
    "load_scan_input",
    "main",
    "run_st_posthoc_review",
]


if __name__ == "__main__":
    sys.exit(main())
