"""horizon 细分池生成 — 高级池 admitted 上的三角色极简快审 (≤09:29:30 落盘).

两代并存裁决 (2026-09-13, 架构收敛 SPEC 20260913 C-01): 老漏斗链与五泳道
(lt/mt/ms/st/bc) **并行不替代** —— 本链维持运营 (当前唯一活跃池成员册);
转替代的量化门槛 = 连续 4 周新泳道各层成员册非空且老链对应层停止消费
(满足后须再行裁决, 不自动退役)。档案:
docs/architecture_decisions/archive/20260913-pool-two-gen-coexistence.md。

时序 (2026-08-21 用户裁决): 09:25 撮合 → 中级池 (≤09:27) → 高级池
(≤09:28) → 本模块三角色并行快审落短线/中线/长线三池 (≤09:29:30) →
策略 09:30 消费。三池独立非互斥 (同一标的可入多池)。

角色 (口径唯一权威 = dsh/intel_review/presets/ 运行时读入, 禁止复制改写):
- H1 short  (h1_short.md): 短线动能官, hold_hint 1-5d;
- H2 mid    (h2_mid.md):   中线催化官, hold_hint 2-8w;
- H3 long   (h3_long.md):  长线基本面官, hold_hint 3m+.

极简模式边界 (§2.5 裁决同款): 90 秒时限内 DSH headless 会话不可行,
批量快审走 intel.llm 轻客户端; 每角色零工具调用、单次批量判定,
证据 ID 命名 call_rule_horizon_<code6> (符合 mid_pool_gate TOOL_ID_RE)。
LLM 不可用/角色失败 → 对应条目 needs_review=true 诚实降级, 不编造。

消费方:
- D1 (intel.decision): 短线池 admitted 优先作候选域, 降级 high_pool;
- 策略 worker: MT_POOL_HORIZON=short|mid|long 经 pool_universe_provider.load_universe 显式时点解析。

用法: python -m my_trader_pkg.intel.horizon_pools [--date YYYYMMDD]
"""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime as _dt
import hashlib
import json
import logging
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.intel import llm
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.decision_meta import decision_meta
from my_trader_pkg.intel.heartbeat import write_heartbeat
from my_trader_pkg.intel.high_pool import extract_json_obj, load_preset
from my_trader_pkg.intel.mid_pool_gate import as_bool_tri
from my_trader_pkg.intel.scoring import safe_float

logger = logging.getLogger("intel.horizon_pools")


def _bytes_writer(raw: bytes) -> Callable[[Any], None]:
    """生成写入器: 暂存/切换都需把同一份字节写进目标文件 (避免 lambda 无法推断类型)."""

    def _write(tmp: Any) -> None:
        tmp.write_bytes(raw)

    return _write


HORIZONS = ("short", "mid", "long")
_HOLD_HINT = {"short": "1-5d", "mid": "2-8w", "long": "3m+"}
_ROLE_PRESET = {"short": "h1_short.md", "mid": "h2_mid.md", "long": "h3_long.md"}
_ROLE_NAME = {"short": "短线动能官", "mid": "中线催化官", "long": "长线基本面官"}
# 快审温度与高级池同口径: 0 = 确定性最大化, 压跑次间波动
_QUICK_REVIEW_TEMPERATURE = 0.0
_MAX_CANDIDATES = 30  # 与高级池同规模闸 (高级池 admitted 预期 ~10, 此闸只防异常膨胀)
_INSTRUCTION = (
    '输出 {"verdicts":[{"code","fit":true|false,"score":0.0-1.0,'
    '"reason":"≤40字"}]} — 逐只判该持有期适配性, 证据包未覆盖的维度'
    "不臆断, 保守给低分并在 reason 注明."
)


def _evidence_id(code: str) -> str:
    """规则层证据 ID (call_rule_horizon_<code6>, 符合 gate TOOL_ID_RE)."""
    return f"call_rule_horizon_{code.split('.')[0]}"


def _candidate_pack(entry: dict[str, Any]) -> str:
    """单候选证据包 (高级池 entry → 角色快审输入; 只用池内可得字段)."""
    reviews = entry.get("reviews") or {}
    final = entry.get("final") or {}
    debate = entry.get("debate") or {}
    ctx = entry.get("context") or {}
    parts: list[str] = []
    stage = (reviews.get("sentiment") or {}).get("stage")
    if stage:
        parts.append(f"情绪阶段 {stage}")
    t_score = (reviews.get("technical") or {}).get("score")
    if t_score is not None:
        parts.append(f"技术分 {float(t_score):.2f}")
    p_score = (reviews.get("purity") or {}).get("score")
    if p_score is not None:
        parts.append(f"纯度 {float(p_score):.2f}")
    verdict = debate.get("verdict")
    if verdict:
        parts.append(f"辩论 {verdict}")
    ctx_parts: list[str] = []
    g = ctx.get("gain_14d")
    if g is not None:
        ctx_parts.append(
            f"14日涨幅 {g * 100:+.1f}%" + (" (过热)" if ctx.get("overheat_14d") else "")
        )
    if ctx.get("us_overnight_negative"):
        ctx_parts.append("隔夜美股利空")
    if ctx.get("theme_headwind"):
        ctx_parts.append("题材逆风")
    if ctx_parts:
        parts.append("上下文: " + "; ".join(ctx_parts))
    return (
        f"- {entry['code']} 高级池 {final.get('grade', '?')} 级 "
        f"仓位 {final.get('position_cap', '?')} | " + " | ".join(parts)
    )


def _call_role(
    horizon: str,
    packs: list[str],
    *,
    llm_call_fn: Any = None,
    timeout: float,
) -> dict[str, dict[str, Any]]:
    """单角色批量快审: 返回 {code: verdict_dict}; 失败返回空 dict."""
    if llm_call_fn is not None:
        call_fn = llm_call_fn
    else:

        def call_fn(system: str, user: str, *, tier: str, max_tokens: int, timeout: float) -> str:
            # 生产路径: temperature=0 压跑次间波动 (与高级池一致性口径同款);
            # retries=0: 09:28→09:29:30 仅 90s, 默认 retries=2 双供应商最坏 ~216s.
            return llm.call(
                system,
                user,
                tier=tier,
                max_tokens=max_tokens,
                timeout=timeout,
                temperature=_QUICK_REVIEW_TEMPERATURE,
                retries=0,
            )

    preset = load_preset(_ROLE_PRESET[horizon])
    system = (
        f"{preset}\n\n极简快审模式 (开盘前时限): 零工具调用, 只基于下方候选证据包"
        f"逐只输出判定; 证据不足时如实给保守结论, 禁止编造。{_INSTRUCTION}"
    )
    user = "候选证据包:\n" + "\n".join(packs)
    try:
        text = call_fn(system, user, tier="flash", max_tokens=2048, timeout=timeout)
    except llm.IntelLLMUnavailable as e:
        logger.warning("角色 %s LLM 不可用: %s", horizon, e)
        return {}
    parsed = extract_json_obj(text)
    if not parsed or not isinstance(parsed.get("verdicts"), list):
        logger.warning("角色 %s 输出解析失败", horizon)
        return {}
    out: dict[str, dict[str, Any]] = {}
    for v in parsed["verdicts"]:
        if isinstance(v, dict) and v.get("code"):
            out[str(v["code"])] = v
    return out


def _short_mechanical_cap(fit: bool, entry: dict[str, Any], notes: str) -> tuple[bool, str]:
    """短线池机械降档 (风控机械优先, 与高级池 _apply_context_cap 同纪律):
    14 日过热且非多方占优 → fit 强制 False (高位利好兑现风险, 短线不扛)."""
    ctx = entry.get("context") or {}
    verdict = (entry.get("debate") or {}).get("verdict")
    if fit and ctx.get("overheat_14d") and verdict != "多方占优":
        return False, (notes + " | 短线机械降档(14日过热,非多方占优)").strip(" |")
    return fit, notes


def run_horizon_pools(
    cfg: IntelConfig,
    today: _dt.date,
    *,
    llm_call_fn: Any = None,
    max_workers: int = 3,
) -> dict[str, Any]:
    """读高级池 admitted → 三角色并行快审 → 三池 payload (未落盘)."""
    from my_trader_pkg.intel.pool_universe_provider import load_universe

    as_of = _dt.datetime.now(tz=_dt.UTC)
    result = load_universe(
        "high_pool",
        today,
        data_dir=cfg.data_dir,
        as_of=as_of,
        selection="as_of",
    )
    if not result.usable:
        return {
            "date": today.isoformat(),
            "pools": {},
            "note": f"high_pool_{result.status.value.lower()}",
            "upstream_read": {
                "status": result.status.value,
                "path": str(result.path),
                "as_of": as_of.isoformat(),
                "note": result.note,
            },
        }
    raw_entries = list(result.entries)
    upstream_admitted = sum(1 for e in raw_entries if (e.get("final") or {}).get("admitted"))
    candidates = [
        e
        for e in raw_entries
        if (e.get("final") or {}).get("admitted") and not (e.get("final") or {}).get("needs_review")
    ][:_MAX_CANDIDATES]
    if not candidates:
        # 裁-05 裁决修 (2026-08-29): note 带上游状态, 区分「上游无 admitted」
        # vs「全被 needs_review/截断」, 空池不再掩盖上游失败。
        note = f"no_admitted_candidates (upstream admitted {upstream_admitted}/{len(raw_entries)})"
        return {
            "date": today.isoformat(),
            "pools": {h: {"entries": [], "conclusion_valid": True} for h in HORIZONS},
            "note": note,
            "upstream_read": {"status": result.status.value, "provenance": result.provenance},
        }
    packs = [_candidate_pack(e) for e in candidates]

    # 三角色并行 (各自单次批量调用)
    results: dict[str, dict[str, dict[str, Any]]] = {}
    # 不用 with: 退出时 shutdown(wait=True) 会被悬挂 LLM 调用拖住,
    # as_completed 超时形同虚设, 三池文件+心跳落盘被拖过后 —— 与
    # high_pool 同款收口 (08-21 慢吐事故形态, B5 审计)
    ex = concurrent.futures.ThreadPoolExecutor(max_workers=max_workers)
    try:
        futures = {
            ex.submit(
                _call_role, h, packs, llm_call_fn=llm_call_fn, timeout=cfg.horizon_review_timeout
            ): h
            for h in HORIZONS
        }
        try:
            for fut in concurrent.futures.as_completed(
                futures, timeout=float(cfg.horizon_review_timeout) + 5.0
            ):
                try:
                    results[futures[fut]] = fut.result(timeout=0)
                except Exception:
                    logger.warning("角色 %s 快审异常, 按失败诚实降级", futures[fut], exc_info=True)
                    results[futures[fut]] = {}
        except concurrent.futures.TimeoutError:
            logger.warning("三角色快审超过总预算, 未完成角色按失败诚实降级")
            for _fut, h in futures.items():
                if h not in results:
                    results[h] = {}
    finally:
        ex.shutdown(wait=False, cancel_futures=True)

    pools: dict[str, Any] = {}
    for h in HORIZONS:
        role_r = results.get(h) or {}
        entries: list[dict[str, Any]] = []
        for e in candidates:
            code = e["code"]
            eid = _evidence_id(code)
            inherit = {
                "grade": str((e.get("final") or {}).get("grade") or "C"),
                "position_cap": str((e.get("final") or {}).get("position_cap") or "0%"),
                "debate_verdict": str((e.get("debate") or {}).get("verdict") or ""),
            }
            v = role_r.get(code)
            # HZ-N01：fit 三态解析。无产出与 fit 不可解析（缺键 / 词集外）同走 failed 分支，
            # 未知不得读成「明确未命中」，更不得 bool() 强转把字符串否定读成真。
            fit_state = None if v is None else as_bool_tri(v.get("fit"))
            if v is None or fit_state is None:
                unparsed = ""
                if v is not None:
                    unparsed = "missing" if v.get("fit") is None else "ambiguous"
                entries.append(
                    {
                        "code": code,
                        "event_id": e.get("event_id", ""),
                        "inherit": inherit,
                        "reviews": {
                            "horizon": {
                                "fit": False,
                                "score": 0.0,
                                "evidence": [
                                    f"[{eid}] 角色 {_ROLE_NAME[h]} "
                                    + (
                                        "快审失败, 无结论"
                                        if v is None
                                        else f"fit 位不可解析({unparsed}), 无结论"
                                    )
                                ],
                                "failed": True,
                                **({"fit_unparsed": unparsed} if unparsed else {}),
                            }
                        },
                        "final": {
                            "admitted": False,
                            "grade": inherit["grade"],
                            "position_cap": inherit["position_cap"],
                            "hold_hint": _HOLD_HINT[h],
                            "veto": False,
                            "needs_review": True,
                            "notes": (
                                f"{_ROLE_NAME[h]} 未产出, 诚实降级待复核"
                                if v is None
                                else f"{_ROLE_NAME[h]} fit 位不可解析, 诚实降级待复核"
                            ),
                        },
                    }
                )
                continue
            fit = fit_state
            reason = str(v.get("reason") or "")
            notes = reason
            if h == "short":
                fit, notes = _short_mechanical_cap(fit, e, notes)
            entries.append(
                {
                    "code": code,
                    "event_id": e.get("event_id", ""),
                    "inherit": inherit,
                    "reviews": {
                        "horizon": {
                            "fit": fit,
                            "score": safe_float(v.get("score")),
                            "evidence": [f"[{eid}] {reason}"],
                        }
                    },
                    "final": {
                        "admitted": fit,
                        "grade": inherit["grade"],
                        "position_cap": inherit["position_cap"],
                        "hold_hint": _HOLD_HINT[h],
                        "veto": False,
                        "needs_review": False,
                        "notes": notes,
                    },
                }
            )
        pools[h] = {"entries": entries}
    return {
        "date": today.isoformat(),
        "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
        "candidates_n": len(candidates),
        "pools": pools,
    }


def _deadline_hit(today: _dt.date, hh: int, mm: int, ss: int = 0) -> bool:
    """R2-B5: 落盘时刻是否已过时限 (SLO 度量辅助)."""
    from my_trader_pkg.common.tz_utils import now_cn

    now = now_cn()
    deadline = _dt.datetime.combine(today, _dt.time(hh, mm, ss), tzinfo=now.tzinfo)
    return now >= deadline


#: HZ-V2-02 三周期同次发布身份: 每条腿顶层 ``publication`` 收据 + 信封 ``run_id``
#: 与共用准入账每行 ``payload.publication_id`` 同值, 读端按三者成对核对。
PUBLICATION_KEY = "publication"
#: 已提交收据、尚未切换可见的腿的原件暂存名标记 (``.<槽名>.pending-<publication_id>``);
#: 点前缀且不以 ``.json`` 结尾, 读端快照匹配与选槽计数都触达不到。
_PENDING_MARK = ".pending-"
_PUBLICATION_ID_RE = re.compile(r"[0-9a-f]{32}")


class HorizonPublicationError(RuntimeError):
    """已提交收据的待切换腿无法安全补齐 (身份/收据不符或目标槽已被他版占用)。

    失败闭合: 保留暂存原件不删, 本轮不再发布新版本, 防止新版本抢占同名槽后
    旧收据永远对不上 (C1 与同次身份双重约束)。
    """

    def __init__(self, message: str, *, pending: Path) -> None:
        super().__init__(message)
        self.pending = pending


@dataclass
class _Leg:
    """单周期腿的发布准备结果 (校验完成, 尚未有任何读端可见的副作用)。"""

    horizon: str
    canonical: Path
    slot: Path
    payload: dict[str, Any]
    gate_report: dict[str, Any]
    rows: list[tuple[str, str, str, str, str, str]]
    pending: Path


def _receipt_digest(rows: list[tuple[str, str, str, str, str, str]]) -> str:
    """准入行身份摘要: (code, decision, reason) 排序后规范 JSON 的 sha256。"""
    body = sorted([row[2], row[3], row[4]] for row in rows)
    raw = json.dumps(body, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _ledger_rows_of(
    db_path: Path, today: _dt.date, layer: str, publication_id: str
) -> list[tuple[str, str, str, str, str, str]]:
    """共用准入账中属于该发布身份的行 (只读)。"""
    from my_trader_pkg.intel.store import read_admission_rows

    out: list[tuple[str, str, str, str, str, str]] = []
    for row in read_admission_rows(db_path, today, layer):
        try:
            detail = json.loads(row.get("payload") or "{}")
        except ValueError:
            logger.debug("准入行 payload 不可解析, 跳过该行")
            continue
        if isinstance(detail, dict) and detail.get("publication_id") == publication_id:
            out.append(
                (
                    str(row["biz_date"]),
                    str(row["pool_layer"]),
                    str(row["code"]),
                    str(row["decision"]),
                    str(row.get("reason") or ""),
                    str(row.get("payload") or ""),
                )
            )
    return out


def horizon_publication_issue(document: Any, *, db_path: Path) -> str | None:
    """读端核对: 一条腿与共用准入账是否同次身份成对; 成对返回 None。

    规则: 收据 ``publication.publication_id`` == 信封 ``run_id``; 准入账中带同一
    ``publication_id`` 的本层行数与摘要 == 收据声明。准入账是自然键当前态, 被同日
    更晚发布覆盖的旧腿返回 ``publication_receipt_mismatch`` (读端按时点只认最新腿)。
    """
    if not isinstance(document, dict):
        return "publication_identity_missing"
    receipt = document.get(PUBLICATION_KEY)
    envelope = document.get("read_envelope")
    if not isinstance(receipt, dict) or not isinstance(envelope, dict):
        return "publication_identity_missing"
    publication_id = receipt.get("publication_id")
    horizon = document.get("horizon")
    if (
        not isinstance(publication_id, str)
        or _PUBLICATION_ID_RE.fullmatch(publication_id) is None
        or envelope.get("run_id") != publication_id
        or receipt.get("leg") != horizon
        or receipt.get("admission_layer") != f"horizon_{horizon}"
    ):
        return "publication_identity_mismatch"
    try:
        today = _dt.date.fromisoformat(str(document.get("date")))
    except ValueError:
        return "publication_identity_mismatch"
    rows = _ledger_rows_of(db_path, today, receipt["admission_layer"], publication_id)
    if len(rows) != receipt.get("admission_n") or _receipt_digest(rows) != receipt.get(
        "admission_sha256"
    ):
        return "publication_receipt_mismatch"
    return None


def _serialize(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False).encode("utf-8")


def _discard(path: Path) -> None:
    try:
        path.unlink(missing_ok=True)
    except OSError:
        logger.warning("horizon 待发布原件清理失败 (无害孤儿, 补齐时按身份复核): %s", path)


def _pending_target(pending: Path) -> tuple[Path, str]:
    """``.<槽名>.pending-<id>`` → (目标槽路径, publication_id)。"""
    name = pending.name
    slot_name, _, publication_id = name[1:].rpartition(_PENDING_MARK)
    return pending.with_name(slot_name), publication_id


def _publication_committed(db_path: Path, today: _dt.date, receipt: dict[str, Any]) -> bool:
    """收据是否已随准入账同一事务提交 (全批零准入行时提交是空操作, 视同已提交)。"""
    if receipt.get("batch_admission_n") == 0:
        return True
    return any(
        _ledger_rows_of(db_path, today, f"horizon_{h}", receipt["publication_id"]) for h in HORIZONS
    )


def _resume_pending(out_dir: Path, today: _dt.date, db_path: Path) -> list[Path]:
    """三把发布锁内补齐已提交收据的待切换腿; 未提交的暂存原件直接丢弃。

    补齐只写缺失槽 (``overwrite=False``) 或接管失败形态占用的权威槽, 已提交的
    旧快照一律不改写; 身份/收据不符或目标被他版占用 → 失败闭合抛错。
    """
    from my_trader_pkg.common.atomic_io import atomic_write_file
    from my_trader_pkg.intel.pool_snapshot_immutability import (
        next_snapshot_path,
        snapshot_conclusion_valid,
    )

    stamp = today.strftime("%Y%m%d")
    resumed: list[Path] = []
    for h in HORIZONS:
        canonical = out_dir / f"{h}_pool_{stamp}.json"
        for pending in sorted(out_dir.glob(f".{h}_pool_{stamp}*{_PENDING_MARK}*")):
            target, publication_id = _pending_target(pending)
            raw = pending.read_bytes()
            try:
                document = json.loads(raw)
            except ValueError as exc:
                raise HorizonPublicationError(
                    f"horizon 待发布原件不可解析: {pending}", pending=pending
                ) from exc
            receipt = document.get(PUBLICATION_KEY) if isinstance(document, dict) else None
            envelope = document.get("read_envelope") if isinstance(document, dict) else None
            if (
                not isinstance(receipt, dict)
                or not isinstance(envelope, dict)
                or receipt.get("publication_id") != publication_id
                or envelope.get("file_name") != target.name
            ):
                raise HorizonPublicationError(
                    f"horizon 待发布原件身份与暂存名不一致: {pending}", pending=pending
                )
            if not _publication_committed(db_path, today, receipt):
                logger.warning(
                    "horizon 发布 %s 收据未提交, 丢弃暂存原件: %s", publication_id, pending
                )
                _discard(pending)
                continue
            if horizon_publication_issue(document, db_path=db_path) is not None:
                raise HorizonPublicationError(
                    f"horizon 待发布腿与准入账收据不成对, 拒绝补齐: {pending}", pending=pending
                )
            takeover = False
            if target.exists():
                try:
                    current = json.loads(target.read_bytes())
                except (OSError, ValueError):
                    current = None
                if current == document:  # 上次已切换, 只差清理暂存
                    _discard(pending)
                    continue
                takeover = (
                    target == canonical
                    and snapshot_conclusion_valid(document)
                    and next_snapshot_path(canonical, conclusion_valid=True) == canonical
                )
                if not takeover:
                    raise HorizonPublicationError(
                        f"horizon 待发布槽已被他版占用, 拒绝改写已提交快照: {target}",
                        pending=pending,
                    )
            atomic_write_file(
                target,
                _bytes_writer(raw),
                durable=True,
                overwrite=takeover,
            )
            _discard(pending)
            logger.warning("horizon 发布 %s 补齐 %s 腿: %s", publication_id, h, target.name)
            resumed.append(target)
    return resumed


def _admission_rows(
    today: _dt.date, h: str, entries: list[dict[str, Any]], detail: str
) -> list[tuple[str, str, str, str, str, str]]:
    """准入留痕 (SPEC §9.1): 闸门终值逐条落 pool_admission_log, 行带发布身份。"""
    rows: list[tuple[str, str, str, str, str, str]] = []
    for e in entries:
        code = str(e.get("code") or "").split(".")[0]
        if not code:
            continue
        final = e.get("final") or {}
        if final.get("admitted") and not final.get("needs_review"):
            rows.append((today.isoformat(), f"horizon_{h}", code, "admitted", "", detail))
        else:
            reason = "needs_review" if final.get("needs_review") else "not_admitted"
            rows.append((today.isoformat(), f"horizon_{h}", code, "rejected", reason, detail))
    return rows


def _prepare_legs(
    payload: dict[str, Any], today: _dt.date, out_dir: Path, publication_id: str
) -> list[_Leg]:
    """第一阶段: 三条腿全部闸门回写、选槽、绑定同次身份; 无任何写盘副作用。"""
    from my_trader_pkg.intel.mid_pool_gate import apply_gate_admitted, validate_mid_pool
    from my_trader_pkg.intel.pool_read_contract import attach_pool_envelope
    from my_trader_pkg.intel.pool_snapshot_immutability import (
        next_snapshot_path,
        snapshot_conclusion_valid,
    )

    staged: list[tuple[str, Path, Path, dict[str, Any], dict[str, Any], bool]] = []
    for h in HORIZONS:
        pool = (payload.get("pools") or {}).get(h) or {"entries": []}
        llm_used_h = any(
            not ((e.get("reviews") or {}).get("horizon") or {}).get("failed")
            for e in pool["entries"]
        )
        pool_payload = {
            "date": payload["date"],
            "horizon": h,
            "generated_at": payload.get(
                "generated_at",
                _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
            ),
            "meta": decision_meta(engine="intel.llm-batch", llm_enabled=llm_used_h),
            "entries": pool["entries"],
        }
        if "conclusion_valid" in pool:
            pool_payload["conclusion_valid"] = pool["conclusion_valid"]
        canonical = out_dir / f"{h}_pool_{today.strftime('%Y%m%d')}.json"
        # 纪律闸门复用 mid_pool_gate (参数化维度口径); 闸门强制后的
        # admitted/needs_review 回写 pool_payload 再落盘 (与 high_pool 同款
        # 收口, 2026-08-21 24h 复审写而不读缺口).
        gate_report = validate_mid_pool(
            {"date": payload["date"], "entries": pool["entries"]},
            review_dims=("horizon",),
            veto_dims=(),
        )
        apply_gate_admitted(pool_payload, gate_report)
        conclusion_valid = snapshot_conclusion_valid(pool_payload)
        slot = next_snapshot_path(canonical, conclusion_valid=conclusion_valid)
        staged.append((h, canonical, slot, pool_payload, gate_report, conclusion_valid))
    legs_map = {h: slot.name for h, _c, slot, _p, _g, _v in staged}
    per_leg_rows = {
        h: _admission_rows(
            today,
            h,
            pool_payload["entries"],
            json.dumps(
                {
                    "publication_id": publication_id,
                    "snapshot_id": f"{slot.stem}__v_{publication_id}",
                },
                ensure_ascii=False,
                sort_keys=True,
                allow_nan=False,
            ),
        )
        for h, _c, slot, pool_payload, _g, _v in staged
    }
    batch_n = sum(len(rows) for rows in per_leg_rows.values())
    legs: list[_Leg] = []
    for h, canonical, slot, pool_payload, gate_report, conclusion_valid in staged:
        rows = per_leg_rows[h]
        pool_payload[PUBLICATION_KEY] = {
            "publication_id": publication_id,
            "leg": h,
            "legs": legs_map,
            "admission_layer": f"horizon_{h}",
            "admission_n": len(rows),
            "admission_sha256": _receipt_digest(rows),
            "batch_admission_n": batch_n,
        }
        enveloped = attach_pool_envelope(
            pool_payload,
            source=f"horizon_{h}",
            snapshot_id=slot.stem,
            as_of=_dt.datetime.now(tz=_dt.UTC),
            conclusion_valid=conclusion_valid,
            run_id=publication_id,
        )
        if enveloped["snapshot_id"] != f"{slot.stem}__v_{publication_id}":
            raise RuntimeError(f"horizon {h} 腿快照身份与准入账收据不一致")
        legs.append(
            _Leg(
                horizon=h,
                canonical=canonical,
                slot=slot,
                payload=enveloped,
                gate_report=gate_report,
                rows=rows,
                pending=slot.with_name(f".{slot.name}{_PENDING_MARK}{publication_id}"),
            )
        )
    return legs


def _record_agent_run(
    cfg: IntelConfig,
    today: _dt.date,
    *,
    status: str,
    n_outputs: int,
    artifacts: list[Path],
    publication_id: str,
) -> None:
    """A1 台账记账 (Agent SPEC §10.2): 失败只告警不炸链; status 如实反映故障/降级。"""
    try:
        from my_trader_pkg.intel.agent_ledger import record as _record_run

        _record_run(
            cfg.db_path,
            role="R2-fast",
            engine="intel.llm-batch",
            task="horizon_pools",
            model_tier="flash",
            status=status,
            n_outputs=n_outputs,
            artifacts=[str(p) for p in artifacts],
            evidence_ids=[f"publication:{publication_id}"],
            gate="",
            biz_date=today.isoformat(),
        )
    except Exception:
        logger.warning("agent_runs 记账失败 (horizon_pools)", exc_info=True)


def _quality_status(payload: dict[str, Any]) -> str:
    """上游不可用或任一角色整腿失败 → degraded; 全角色失败不得以 ok 计质量。"""
    pools = payload.get("pools") or {}
    if not pools:
        return "degraded"
    for h in HORIZONS:
        entries = (pools.get(h) or {}).get("entries") or []
        if entries and all(
            ((e.get("reviews") or {}).get("horizon") or {}).get("failed") for e in entries
        ):
            return "degraded"
    return "ok"


def resume_horizon_publication(cfg: IntelConfig, today: _dt.date) -> list[Path]:
    """修复故障后的补齐入口: 持三把发布锁, 按已提交收据补发待切换腿。"""
    from contextlib import ExitStack

    from my_trader_pkg.common.audit import exclusive_file_lock

    out_dir = cfg.horizon_pools_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = today.strftime("%Y%m%d")
    with ExitStack() as locks:
        for h in HORIZONS:
            locks.enter_context(exclusive_file_lock(out_dir / f"{h}_pool_{stamp}.lock"))
        return _resume_pending(out_dir, today, cfg.db_path)


def run_and_persist(cfg: IntelConfig, today: _dt.date, **kwargs: Any) -> dict[str, Any]:
    """生成 + 同次身份三腿发布 + 闸门 + 心跳. LLM 全不可用时诚实产出 (全 needs_review).

    HZ-V2-02 发布顺序 (三把发布锁全程持有, 按 HORIZONS 固定次序加锁):
    补齐上次已提交的待切换腿 → 三腿全部校验选槽并绑定同一 publication_id →
    暂存闸门报告与原件 → 共用准入账单事务提交收据 → 逐腿切换可见。
    收据提交前任一步失败 ⇒ 无腿可见、暂存全丢; 提交后某腿切换失败 ⇒ 其余腿照常
    切换, 失败腿留暂存原件待 ``resume_horizon_publication``/下次运行补齐。
    """
    import time as _time_mod
    import uuid
    from contextlib import ExitStack

    t0 = _time_mod.perf_counter()
    payload = run_horizon_pools(cfg, today, **kwargs)
    out_dir = cfg.horizon_pools_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    from my_trader_pkg.common.atomic_io import atomic_write_file, atomic_write_json
    from my_trader_pkg.common.audit import exclusive_file_lock

    # F-11 (20261003 审计) / pool_contract §1 C1: 当日权威池文件不可变 ——
    # 有效快照落盘后同日重跑 (LLM 降级/哨兵收尸补跑) 一律落 __rNNN 归档槽不覆写;
    # 失败形态 (LLM 全降级全 needs_review / 上游缺席空池) 永不占权威槽, 留给
    # 健康重跑接管。2026-09-28 实机事故同型: 早间有效三池被 LLM 降级重跑抹空。
    from my_trader_pkg.intel.store import IntelStore

    publication_id = uuid.uuid4().hex
    hb_pools: dict[str, Any] = {}
    slots_written: list[Path] = []
    publish_errors: list[BaseException] = []
    stamp = today.strftime("%Y%m%d")
    try:
        with ExitStack() as locks:
            # 三池同日选槽、暂存、收据与切换共用发布锁, 重跑之间不互相穿插。
            for h in HORIZONS:
                locks.enter_context(exclusive_file_lock(out_dir / f"{h}_pool_{stamp}.lock"))
            resumed = _resume_pending(out_dir, today, cfg.db_path)
            legs = _prepare_legs(payload, today, out_dir, publication_id)
            st = IntelStore(cfg.db_path)
            try:
                try:
                    for leg in legs:
                        atomic_write_json(out_dir / f"gate_report_{leg.slot.name}", leg.gate_report)
                        raw = _serialize(leg.payload)
                        atomic_write_file(
                            leg.pending,
                            _bytes_writer(raw),
                            durable=True,
                            overwrite=False,
                        )
                    # 收据提交点: 三腿准入行同一事务, 全有或全无。
                    st.log_admissions([row for leg in legs for row in leg.rows])
                except BaseException:
                    for leg in legs:
                        _discard(leg.pending)
                    raise
            finally:
                st.close()
            for leg in legs:
                try:
                    atomic_write_json(leg.slot, leg.payload)
                except Exception as exc:
                    logger.error(
                        "horizon 发布 %s 的 %s 腿切换失败, 收据已提交, 保留原件待补齐: %s",
                        publication_id,
                        leg.horizon,
                        leg.pending,
                        exc_info=True,
                    )
                    publish_errors.append(exc)
                    continue
                _discard(leg.pending)
                if leg.slot != leg.canonical:
                    logger.warning(
                        "%s 池当日权威文件保持不可变 (C1), 本轮落归档槽: %s",
                        leg.horizon,
                        leg.slot.name,
                    )
                slots_written.append(leg.slot)
                entries = leg.payload["entries"]
                admitted = sum(1 for e in entries if e.get("final", {}).get("admitted"))
                hb_pools[leg.horizon] = {
                    "entries_n": len(entries),
                    "admitted_n": admitted,
                    "gate_admitted_n": leg.gate_report.get("admitted_n"),
                    "gate_ok": leg.gate_report.get("ok"),
                    "slot": leg.slot.name,
                }
                logger.info(
                    "%s 池落盘: %s (entries %d, admitted %d, publication %s)",
                    leg.horizon,
                    leg.slot,
                    len(entries),
                    admitted,
                    publication_id,
                )
    except BaseException:
        _record_agent_run(
            cfg,
            today,
            status="failed",
            n_outputs=0,
            artifacts=slots_written,
            publication_id=publication_id,
        )
        raise
    if publish_errors:
        _record_agent_run(
            cfg,
            today,
            status="failed",
            n_outputs=payload.get("candidates_n", 0),
            artifacts=slots_written,
            publication_id=publication_id,
        )
        raise publish_errors[0]
    write_heartbeat(
        "horizon_pools",
        data_dir=cfg.data_dir,
        date=today,
        candidates_n=payload.get("candidates_n", 0),
        pools=hb_pools,
        note=payload.get("note", ""),
        publication_id=publication_id,
        resumed=[p.name for p in resumed],
        # R2-B5 (B5a-F12): 落盘时限 SLO 度量 (horizon ≤09:29:30) —— 对齐
        # high_pool 心跳字段, 慢路径突破时限须可见
        elapsed_ms=int((_time_mod.perf_counter() - t0) * 1000),
        deadline_hit=_deadline_hit(today, 9, 29, 30),
    )
    _record_agent_run(
        cfg,
        today,
        status=_quality_status(payload),
        n_outputs=payload.get("candidates_n", 0),
        artifacts=slots_written,
        publication_id=publication_id,
    )
    return payload


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="horizon 细分池三角色极简快审")
    parser.add_argument("--date", default="", help="YYYYMMDD (默认今日)")
    args = parser.parse_args(argv)
    # 债-07 (L14 收敛): 委托 logging_setup 统一 drop-in (与各进程入口同格式).
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_LOG_FORMAT, ensure_basic_logging

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    # 计划任务 bat 独立入口不经过 run_batch, 须自加载 .env (GLM_API_KEY 等),
    # 与 high_pool 同款兜底 (2026-08-21 实盘缺口教训).
    try:
        from my_trader_pkg.env_utils import load_dotenv

        load_dotenv(Path(__file__).resolve().parents[2] / ".env")
    except Exception:  # 兜底: 无 .env 时 os.environ 已有值照样工作
        logger.debug("load_dotenv 失败 (忽略)", exc_info=True)
    from my_trader_pkg.intel.source_registry import business_day

    today = (
        _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        if args.date
        else business_day()
    )
    cfg = IntelConfig.from_env()
    try:
        run_and_persist(cfg, today)
    except Exception:
        # 计划任务跑在 pythonw (stderr 被吞), 崩溃 traceback 必须自落文件
        # (decision.py 同款防御: 2026-08-20 静默失败事故教训)
        import traceback

        err_dir = runtime_log_dir(root=Path(__file__).resolve().parents[2])
        try:
            err_dir.mkdir(parents=True, exist_ok=True)
            with (err_dir / "horizon_pools_error.log").open("a", encoding="utf-8") as f:
                f.write(f"--- {_project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat()} ---\n")
                f.write(traceback.format_exc())
        except OSError:
            logger.error("horizon_pools 崩溃日志写入失败", exc_info=True)
        logger.exception("horizon_pools 失败")
        return 1
    return 0


if __name__ == "__main__":
    import sys

    sys.exit(main())


__all__ = [
    "HORIZONS",
    "PUBLICATION_KEY",
    "HorizonPublicationError",
    "horizon_publication_issue",
    "resume_horizon_publication",
    "run_and_persist",
    "run_horizon_pools",
]
