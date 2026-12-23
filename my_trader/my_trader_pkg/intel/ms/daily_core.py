"""ms 连板型日度入核心池建议 + 长假前降档 (2026-12-12 用户裁决, 三池节奏改造 P2)。

口径 (主控按用户批准方案定口径, 用户可改; 权威条款见 ``pool_contract.md`` §7):

- **AI 默认签署** (2026-12-18 用户裁决): 建议文件写出后由 ``ms.ai_core_sign`` 在批尾逐只 AI 单签
  (模式 ``model_daily_board``, 复用 ``core_sign`` 同一写事务全部复核); 人工单签保留作备用,
  AI 未签 / 被拒者人工可在截止前补签; 模型签 watch 成员也进建议 (假设人工优先, 无则模型生成)。
- **连板型日度单签**: ``ms_scan`` 每日盘后对 ms.watch 里已签的连板型成员 (board_leader)
  逐只过既有连板入 core 门槛 (``scoring.board_core_gate``: 总分 + 赔率 + 情绪档) 与可交易
  / 地雷 / 冷却 / 他泳道占用闸, 通过者写当日建议文件
  ``<ms_dir>/daily_core/ms_board_daily_YYYYMMDD.json``; 人工须在**次一交易日 09:15 前**
  经 ``ms.core_sign`` 单签 (绑定建议文件 sha256) 才入 core。仓位上限 =
  ``ms_board_daily_cap_pct`` (初值 5%) × 情绪闸系数。趋势型 / 事件型仍走周五双签, 本模块不碰。
- **长假前降档**: 当日为交易日且下一交易日与当日相隔 ≥ ``ms_long_holiday_min_gap_days``
  (初值 4) 个自然日 ⇒ 盘后把 ms.core 里的连板型成员降到 ms.watch。降档**不算证伪退出**:
  理由用独立受控枚举 ``holiday_derisk``、不登 pool_reentry_log 冷却; 长假后回 core 仍须走
  连板日度单签。当日同时停发连板入 core 建议。

- **只在生产当日收盘后**: 批尾仅在业务日 == 北京当日 (``source_registry.business_day()``)
  且北京时间 15:00 之后执行。同日显式日期重跑 (``ms_lhb_recheck``) 照常刷新建议、降档同日
  幂等; 历史回放与跨日认领补跑零写入, 长假前最后交易日的降档不会拖到节后补做; 盘中手工
  ``--date <当日>`` 不会提前降档 (#11964 R3-2)。
- **日历不可核 → 显式失败**: 交易日历不可用或越出覆盖期时不当作「非长假」, 记 errors 并停发建议。
- **建议文件不可覆盖** (pool_contract C1): 内容不含生成时刻, 同内容重跑不重写; 内容变化时旧文件
  按 sha256 归档到 ``daily_core/archive/`` 后再写新版, 已签成员绑定的字节始终可核验。

只改池成员与研究建议文件, 不下单、不接交易通道。
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import logging
from pathlib import Path
from typing import Any

logger = logging.getLogger("intel.ms.daily_core")
_CLOSE = _dt.time(15, 0)  # 北京收盘时刻 (批尾时刻闸)

PATH_BOARD = "board_leader"
#: 长假前降档的出池理由 (独立受控枚举, 不属 SPEC §8.3 退出清单、不触发冷却)
EXIT_HOLIDAY_DERISK = "holiday_derisk"
#: 连板日度单签的签名模式 (与周五双签 ``human_and_review`` 并列)
SIGN_MODE_DAILY_BOARD = "human_daily_board"
#: AI 连板日度单签 (2026-12-18 用户裁决: 核心池默认 AI 签署, 人工单签备用)
SIGN_MODE_MODEL_DAILY_BOARD = "model_daily_board"
DAILY_BOARD_SIGN_MODES = frozenset({SIGN_MODE_DAILY_BOARD, SIGN_MODE_MODEL_DAILY_BOARD})
#: 模型签 watch 的签名模式 (与 ``second_sign.DUAL_SIGN`` 同值, 有钉子用例; 不在此导入避环)
MODEL_WATCH_SIGN = "review_and_model"
#: 已签的 watch 成员才进日度建议: 人工双签 / 模型签 watch (2026-12-18 纳入), 或经日度单签
#: (人工或 AI) / 降档带下来的核心签名
SIGNED_WATCH_MODES = frozenset({"human_and_review", MODEL_WATCH_SIGN, *DAILY_BOARD_SIGN_MODES})
_SIGN_CUTOFF = _dt.time(9, 15)


class CalendarUnavailable(RuntimeError):
    """交易日历不可用或越出覆盖期: 长假判定不可核, 不得静默当作「非长假」。"""


def is_pre_long_holiday(cfg: Any, day: _dt.date) -> bool:
    """``day`` 是交易日且下一交易日与之相隔 ≥ 阈值自然日 (普通周末 = 3 天, 不算长假;
    三天小长假 gap = 4 计入, 2026-12-13 用户确认维持)。

    日历不可核 (宽松/严格两版判定分歧 = 日历库不可用; 当日或下一交易日越出覆盖期)
    → 抛 :class:`CalendarUnavailable`, 由批尾记 errors 并降级。
    """
    from my_trader_pkg.market import trading_session as ts

    lenient = ts.is_trading_day(day)
    if lenient != ts.is_trading_day_strict(day) or ts.calendar_degraded_for(day):
        raise CalendarUnavailable(f"交易日历不可核 ({day.isoformat()})")
    if not lenient:
        return False
    nxt = ts.next_trading_day(day)
    if ts.calendar_degraded_for(nxt):
        raise CalendarUnavailable(f"下一交易日越出日历覆盖期 ({nxt.isoformat()})")
    return (nxt - day).days >= int(cfg.ms_long_holiday_min_gap_days)


def sign_deadline(day: _dt.date) -> _dt.datetime:
    """建议日 ``day`` 的单签截止 = 次一交易日 09:15 (北京时间)。"""
    from my_trader_pkg.common.tz_utils import CN_TZ
    from my_trader_pkg.market.trading_session import next_trading_day

    return _dt.datetime.combine(next_trading_day(day), _SIGN_CUTOFF, tzinfo=CN_TZ)


def suggestion_path(cfg: Any, day: _dt.date) -> Path:
    return Path(cfg.ms_dir) / "daily_core" / f"ms_board_daily_{day:%Y%m%d}.json"


def suggestion_archive_path(cfg: Any, day: _dt.date, sha256: str) -> Path:
    """被新版取代的建议文件按内容 sha256 归档 (已签成员据 payload.suggestion_sha256 核验)。"""
    return (
        Path(cfg.ms_dir) / "daily_core" / "archive" / f"ms_board_daily_{day:%Y%m%d}_{sha256}.json"
    )


def _now_iso() -> str:
    from my_trader_pkg.common.tz_utils import now_cn

    return now_cn().isoformat(timespec="seconds")


def _derisk_payload(**extra: Any) -> str:
    return json.dumps(
        {"source": "ms_holiday_derisk", "auto": True, "cooldown": False, **extra},
        ensure_ascii=False,
        allow_nan=False,
        sort_keys=True,
    )


def derisk_board_core(cfg: Any, st: Any, biz_date: _dt.date) -> dict[str, Any]:
    """长假前: ms.core 连板型成员降到 ms.watch; 返回 ``{"demoted", "errors"}``。

    每码「写 watch 行 + ms_watch 准入台账 + 退 core (台账, 不登冷却)」同一事务 (F9):
    任一步失败整码回滚, 不出现同码 watch / core 双活跃。已有活跃 watch 行保留原签名,
    只并入 ``holiday_derisk`` 标记。watch 复核日取下一交易日 (节后首日)。
    """
    from my_trader_pkg.intel.ms.cli import REENTRY_THEME
    from my_trader_pkg.market.trading_session import next_trading_day

    watch = {str(e["code"]): e for e in st.ms_pool_entries(layer="watch", active_only=True)}
    demoted: list[str] = []
    errors: list[str] = []
    now_iso = _now_iso()
    day = biz_date.isoformat()
    rule = "pool_contract §7 长假前连板降档 (2026-12-12)"
    for entry in st.ms_pool_entries(layer="core", active_only=True):
        if entry.get("path_type") != PATH_BOARD:
            continue
        code = str(entry["code"])
        marker = {"from": "core", "biz_date": day, "at": now_iso}
        old = watch.get(code)
        base = old if old is not None else entry
        try:
            with st.publication_transaction():
                st.ms_pool_upsert(
                    code,
                    "watch",
                    path_type=PATH_BOARD,
                    hypothesis_id=base.get("hypothesis_id"),
                    entered_at=old.get("entered_at") if old is not None else day,
                    entry_price=base.get("entry_price"),
                    next_review=(
                        old.get("next_review")
                        if old is not None
                        else next_trading_day(biz_date).isoformat()
                    ),
                    payload={**(base.get("payload") or {}), "holiday_derisk": marker},
                    _commit=False,
                )
                if old is None:
                    st.log_admissions(
                        [
                            (
                                day,
                                "ms_watch",
                                code,
                                "admitted",
                                EXIT_HOLIDAY_DERISK,
                                _derisk_payload(from_layer="core", rule=rule),
                            )
                        ],
                        _commit=False,
                    )
                st.ms_pool_exit_and_log(
                    code,
                    "core",
                    EXIT_HOLIDAY_DERISK,
                    exited_at=now_iso,
                    admission_biz_date=day,
                    admission_reason=EXIT_HOLIDAY_DERISK,
                    admission_payload=_derisk_payload(to_layer="watch", rule=rule),
                    theme_id=REENTRY_THEME,
                    reenterable_at=None,
                )
        except Exception as exc:  # 单码失败可见 (整码回滚), 不影响其余码
            logger.warning("长假前降档失败 %s: %s", code, exc)
            errors.append(f"{code}: {str(exc)[:80]}")
            continue
        demoted.append(code)
    return {"demoted": demoted, "errors": errors}


def tradability_reason(cfg: Any, st: Any, code: str, biz_date: _dt.date) -> str:
    """可交易闸 (会惰性取 xtquant): 单签须在写事务之前调用, 不占 intel.sqlite 写锁等行情 (R2-4)。"""
    from my_trader_pkg.intel.tradability import check_entry

    verdict = check_entry(cfg, code, biz_date, store=st)
    if verdict.banned:
        return "tradability_banned"
    if verdict.skipped:
        return "tradability_unverifiable"
    return ""


def entry_gate_reason(
    cfg: Any, st: Any, code: str, biz_date: _dt.date, score_payload: dict[str, Any]
) -> str:
    """可交易 + 地雷闸 (建议侧); 通过返回空串。"""
    trade = tradability_reason(cfg, st, code, biz_date)
    if trade:
        return trade
    return "landmine_hit" if score_payload.get("landmine_hit") else ""


def other_lane_core_owner(st: Any, code: str) -> bool:
    """他泳道 (mt / lt) core 已占用该码 (建议与单签共用)。"""
    for getter in (st.mt_pool_entries, st.lt_pool_entries):
        if any(e["code"] == code for e in getter(layer="core", active_only=True)):
            return True
    return False


def _board_odds(cfg: Any, st: Any, score: dict[str, Any], hyp: dict[str, Any]) -> float | None:
    """与人工审批同口径: 扫描期赔率优先, 缺则消费假设补录的 H_path 重算。"""
    from my_trader_pkg.common.num_utils import to_finite_float
    from my_trader_pkg.intel.ms.cli import _board_limit_pct
    from my_trader_pkg.intel.ms.scoring import board_space_odds

    odds = to_finite_float(score.get("odds_ratio"))
    if odds is None and hyp.get("board_h_path") is not None:
        calc = board_space_odds(
            r=_board_limit_pct(st, str(score["code"]), str(score["biz_date"])),
            h_now=hyp.get("board_h_now"),
            h_path=hyp.get("board_h_path"),
            lambda_=float(cfg.ms_board_lambda),
            downside_pessimistic=float(cfg.ms_board_downside_pessimistic),
        )
        odds = to_finite_float(calc.get("odds_ratio"))
    return odds


def active_hypothesis(st: Any, code: str, path_type: str) -> dict[str, Any] | None:
    """该码该路径的 active 假设: 人工优先, 无人工才取模型生成的 (2026-12-18 用户裁决)。"""
    from my_trader_pkg.intel.ms.approve_core import is_model_hypothesis

    active = [
        h
        for h in st.ms_hypotheses_list(code=code, status="active")
        if h.get("path_type") == path_type
    ]
    human = [h for h in active if not is_model_hypothesis(h)]
    pool = human or active
    return pool[-1] if pool else None


def watch_hypothesis_id(st: Any, entry: dict[str, Any]) -> str:
    """watch 成员入 core 所绑定的假设号 (建议与单签共用本口径)。

    人工签成员沿用自身假设号; 模型签成员入 watch 时无假设 → 取该码 active 连板型假设
    (人工优先, 其次模型生成的), 无则空串 (建议拒绝 ``hypothesis_required``)。
    """
    hid = str(entry.get("hypothesis_id") or "")
    if hid or (entry.get("payload") or {}).get("dual_sign") != MODEL_WATCH_SIGN:
        return hid
    hyp = active_hypothesis(st, str(entry["code"]), PATH_BOARD)
    return str(hyp["hypothesis_id"]) if hyp else ""


def _candidate(
    cfg: Any,
    st: Any,
    biz_date: _dt.date,
    entry: dict[str, Any],
    env: dict[str, Any],
    fast_exit_codes: frozenset[str] = frozenset(),
) -> tuple[dict[str, Any] | None, str]:
    """单只 watch 成员 → (建议行, "") 或 (None, 拒绝理由)。

    当晚三快闸有命中的代码 (含已自动出池与减仓留痕) 不进建议 (F5); 可交易闸「判不出」
    (xtdata 不可用等) 与真实禁入分开记理由 (F11)。
    """
    from my_trader_pkg.common.num_utils import to_finite_float
    from my_trader_pkg.intel.ms.cli import REENTRY_THEME
    from my_trader_pkg.intel.ms.review import review_binding
    from my_trader_pkg.intel.ms.scoring import board_core_gate

    code = str(entry["code"])
    if (entry.get("payload") or {}).get("dual_sign") not in SIGNED_WATCH_MODES:
        return None, "watch_not_signed"
    if code in fast_exit_codes:
        return None, "fast_exit_hit_today"
    hid = watch_hypothesis_id(st, entry)
    if not hid:
        return None, "hypothesis_required"
    hyp = st.ms_hypothesis_get(hid)
    if not hyp or hyp.get("code") != code or hyp.get("status") != "active":
        return None, "hypothesis_not_active"
    score = st.ms_latest_score(code, before=biz_date, path_type=PATH_BOARD)
    if not score or score.get("biz_date") != biz_date.isoformat():
        return None, "score_environment_stale"
    payload = score.get("payload") or {}
    total = to_finite_float(score.get("total_score"))
    odds = _board_odds(cfg, st, score, hyp)
    ok, reason = board_core_gate(
        cfg, total_score=total, odds_ratio=odds, env_stage=str(env["env_stage"])
    )
    if not ok:
        return None, reason
    if st.reentry_blocked(code, REENTRY_THEME, biz_date.isoformat()):
        return None, "reentry_cooldown"
    reason = entry_gate_reason(cfg, st, code, biz_date, payload)
    if reason:
        return None, reason
    if other_lane_core_owner(st, code):
        return None, "core_owned_by_other_lane"
    theme_id = str(payload.get("theme_id") or "")
    if not theme_id:
        return None, "theme_missing"
    return {
        "code": code,
        **review_binding(score, hyp),
        "total_score": total,
        "odds_ratio": odds,
        "theme_id": theme_id,
        "entry_price": entry.get("entry_price"),
    }, ""


def _publish_suggestion(cfg: Any, day: _dt.date, raw: bytes) -> tuple[Path, bool, str | None]:
    """同内容不重写; 内容变化时旧版按 sha256 归档后再写新版 (F6, C1)。

    返回 (路径, 是否写入, 被替代旧版的 sha256 或 None)。"""
    from my_trader_pkg.common.atomic_io import atomic_write_file

    path = suggestion_path(cfg, day)
    try:
        old = path.read_bytes()
    except FileNotFoundError:
        old = None
    if old == raw:
        return path, False, None
    replaced = None if old is None else hashlib.sha256(old).hexdigest()
    if old is not None and replaced is not None:
        archive = suggestion_archive_path(cfg, day, replaced)
        if not archive.exists():
            atomic_write_file(archive, lambda tmp: tmp.write_bytes(old))
    # 原始字节落盘 (不经文本换行转换): 单签按文件字节 sha256 绑定
    atomic_write_file(path, lambda tmp: tmp.write_bytes(raw))
    return path, True, replaced


def build_board_suggestions(
    cfg: Any, st: Any, biz_date: _dt.date, fast_exit_codes: frozenset[str] = frozenset()
) -> dict[str, Any]:
    """写当日连板入 core 建议文件; 返回路径 / sha256 / 签名截止 / 候选与拒绝。"""
    from my_trader_pkg.intel.ms.cli import _read_env_of_day, _resolve_env_coeff

    env_payload = _read_env_of_day(cfg, biz_date)
    env = env_payload if isinstance(env_payload, dict) else {}
    coeff = _resolve_env_coeff(env, {})
    core = {str(e["code"]) for e in st.ms_pool_entries(layer="core", active_only=True)}
    candidates: list[dict[str, Any]] = []
    rejected: list[dict[str, str]] = []
    if not env.get("env_stage") or coeff is None or not 0 <= coeff <= 1:
        rejected.append({"code": "*", "reason": "env_unavailable"})
    else:
        env = {"env_stage": env["env_stage"], "env_coeff": coeff}
        for entry in st.ms_pool_entries(layer="watch", active_only=True):
            code = str(entry["code"])
            if entry.get("path_type") != PATH_BOARD or code in core:
                continue
            row, reason = _candidate(cfg, st, biz_date, entry, env, fast_exit_codes)
            if row is None:
                rejected.append({"code": code, "reason": reason})
            else:
                candidates.append(row)
    cap = float(cfg.ms_board_daily_cap_pct) * (coeff or 0.0)
    deadline = sign_deadline(biz_date).isoformat()
    doc = {  # 不含生成时刻: 字节只由内容决定, 同内容重跑 sha 不变
        "biz_date": biz_date.isoformat(),
        "sign_mode": SIGN_MODE_DAILY_BOARD,
        "sign_deadline": deadline,
        "env_stage": env.get("env_stage"),
        "env_coeff": coeff,
        # 当日连板型新入 core 的仓位合计上限 (单票亦不超此数; 2026-12-13 用户确认)
        "daily_cap_pct": round(cap, 6),
        "candidates": candidates,
        "rejected": rejected,
        "rule": "pool_contract §7 连板日度单签 (2026-12-12 / 2026-12-13)",
    }
    raw = json.dumps(doc, ensure_ascii=False, allow_nan=False, sort_keys=True, indent=2).encode(
        "utf-8"
    )
    path, written, replaced = _publish_suggestion(cfg, biz_date, raw)
    return {
        "path": str(path),
        "sha256": hashlib.sha256(raw).hexdigest(),
        "sign_deadline": deadline,
        "written": written,
        "replaced_sha256": replaced,
        "candidates": [c["code"] for c in candidates],
        "rejected": rejected,
    }


def daily_core_view(daily_core: dict[str, Any]) -> dict[str, Any]:
    """心跳透传面: 降档名单、建议文件 (路径 / sha256 / 签名截止 / 候选) 与失败。"""
    sug = daily_core.get("suggestion") or {}
    return {
        "skipped": daily_core.get("skipped"),
        "pre_long_holiday": bool(daily_core.get("pre_long_holiday")),
        "demoted": list(daily_core.get("demoted") or []),
        "errors": list(daily_core.get("errors") or []),
        "ai_sign": daily_core.get("ai_sign"),
        "suggestion": (
            {
                k: sug.get(k)
                for k in ("path", "sha256", "sign_deadline", "candidates", "replaced_sha256")
            }
            if sug
            else None
        ),
    }


def core_tail_note(core_out: dict[str, Any], daily_core: dict[str, Any]) -> str:
    """ms_scan 批消息里的核心池维护摘要 (出池 / 降档 / 待签建议)。"""
    removed = [r["code"] for r in core_out.get("removed") or []]
    parts = [f"核心池出池 {removed or '无'}"]
    if daily_core.get("pre_long_holiday"):
        parts.append(f"长假前连板降档 {daily_core.get('demoted') or '无'}")
    sug = daily_core.get("suggestion")
    if sug:
        parts.append(
            f"连板日度建议 {len(sug.get('candidates') or [])} 只待单签 "
            f"(截止 {sug.get('sign_deadline')}, sha256 {sug.get('sha256')}, {sug.get('path')})"
        )
        ai = daily_core.get("ai_sign") or {}
        if ai:
            parts.append(ai_sign_note(ai))
        if sug.get("replaced_sha256"):
            parts.append(
                f"早前建议 (sha256 {sug['replaced_sha256']}) 已被新版本替代, 请按新 sha256 签名"
            )
    if daily_core.get("skipped") and daily_core["skipped"] != "dry_run":
        parts.append(f"日度维护跳过 ({daily_core['skipped']})")
    failures = [*(core_out.get("errors") or []), *(daily_core.get("errors") or [])]
    if failures:  # 失败原因进批消息 (#11964 R2-1): ms_scan 批消息只读本摘要
        parts.append("核心池维护失败: " + "; ".join(map(str, failures))[:200])
    return ", ".join(parts)


def ai_sign_note(ai: dict[str, Any]) -> str:
    """AI 单签摘要: 成功 / 拒绝 / 待签如实呈现, 模型不可用不冒充签署结果 (2026-12-18)。"""
    signed = list(ai.get("signed") or [])
    text = f"AI 单签入核心池 {signed or '无'}"
    if ai.get("failure"):
        text += f" (模型不可用 {ai['failure']}, 待人工单签)"
    rejected = ai.get("rejected") or []
    if rejected:
        text += " 拒签 " + ", ".join(f"{r['code']}:{r['reason']}" for r in rejected)[:160]
    return text


def close_reached() -> bool:
    """北京时间 15:00 收盘之后 (批尾时刻闸, #11964 R3-2)。"""
    from my_trader_pkg.common import tz_utils

    return tz_utils.now_cn().time() >= _CLOSE


def run_daily_core_tail(
    cfg: Any, st: Any, biz_date: _dt.date, fast_exit_codes: frozenset[str] = frozenset()
) -> dict[str, Any]:
    """ms_scan 批尾 (快闸出池之后): 长假前降档, 否则发连板日度入 core 建议。

    生产日只看「业务日 == 北京当日」(``source_registry.business_day()``), 不看日期是否显式
    传入: 同日重跑 (ms_lhb_recheck) 可刷新建议 (内容变化出新版本、旧版按 sha256 归档), 降档
    同日幂等。历史日与跨日认领补跑 (业务日为长假前最后交易日时不得节后补做降档) 零写入;
    北京时间 15:00 之前 (盘中手工 ``--date <当日>``) 也不执行。
    日历不可核时记 errors (批降级), 既不降档也不发建议。
    """
    from my_trader_pkg.intel.source_registry import business_day

    out: dict[str, Any] = {
        "pre_long_holiday": False,
        "demoted": [],
        "suggestion": None,
        "ai_sign": None,
    }
    if biz_date != business_day(None):
        return {**out, "skipped": "not_production_day", "errors": []}
    if not close_reached():  # 显式当日日期绕开收盘闸, 盘中不得提前降档 (#11964 R3-2)
        return {**out, "skipped": "before_close", "errors": []}
    errors: list[str] = []
    try:
        if is_pre_long_holiday(cfg, biz_date):
            out["pre_long_holiday"] = True
            derisk = derisk_board_core(cfg, st, biz_date)
            out["demoted"], errors = derisk["demoted"], derisk["errors"]
        else:
            from my_trader_pkg.intel.ms.ai_core_sign import board_tail_with_ai_sign

            out["suggestion"], out["ai_sign"] = board_tail_with_ai_sign(
                cfg, st, biz_date, fast_exit_codes
            )
    except CalendarUnavailable as exc:
        logger.warning("ms 日度核心池维护: %s, 不降档、不发建议", exc)
        errors.append(f"calendar_unavailable: {exc}")
    except Exception as exc:  # 装配失败只降级留痕, 不冒泡主批
        logger.warning("ms 日度核心池维护失败: %s", exc)
        errors.append(str(exc)[:120])
    out["errors"] = errors
    return out


__all__ = [
    "DAILY_BOARD_SIGN_MODES",
    "EXIT_HOLIDAY_DERISK",
    "MODEL_WATCH_SIGN",
    "SIGN_MODE_MODEL_DAILY_BOARD",
    "SIGNED_WATCH_MODES",
    "active_hypothesis",
    "ai_sign_note",
    "watch_hypothesis_id",
    "CalendarUnavailable",
    "close_reached",
    "core_tail_note",
    "daily_core_view",
    "entry_gate_reason",
    "tradability_reason",
    "other_lane_core_owner",
    "suggestion_archive_path",
    "SIGN_MODE_DAILY_BOARD",
    "build_board_suggestions",
    "derisk_board_core",
    "is_pre_long_holiday",
    "run_daily_core_tail",
    "sign_deadline",
    "suggestion_path",
]
