"""ms 连板型日度入核心池单签 (2026-12-12 用户裁决, 三池节奏改造 P2)。

2026-12-18 用户裁决: 默认由 AI 在 ``ms_scan`` 批尾单签 (``ms.ai_core_sign``, 模式 ``model_daily_board``),
本 CLI 保留作人工备用 (AI 未签 / 被拒者截止前补签; AI 不覆盖人工已签条目)。

人工对 ``ms_scan`` 当日盘后写出的连板入 core 建议 (``ms.daily_core``) 单签::

    python -m my_trader_pkg.intel.ms.core_sign --date 2026-12-14 --code 600001 --sha256 <建议文件 sha256>

签名窗口 = ``[建议日 15:00, 次一交易日 09:15)`` 北京时间, 不放宽; 绑定建议文件原始字节
sha256 (内容变化后旧 sha 一律拒签, 旧版归档可核验)。签名时在**同一写事务**内复核现行事实
(不比周五双签宽松): 建议行仍在、尚未入 core、watch 仍为已签且假设与建议行一致、假设与评分
指纹未变、不在冷却、可交易与地雷闸、他泳道 core 未占用、组合约束 (``ms.portfolio`` 单一权威)。

仓位 (2026-12-13 用户确认): 当日 (按建议日) 所有连板型日度单签入 core 的仓位**合计** ≤
``ms_board_daily_cap_pct`` × 建议日情绪闸系数, 单票亦不超此数; 缺省单票取满额, ``--cap-pct``
可取更小值分给多只。合计在写事务内计数, 并发签名不能突破。成员写与准入台账同一事务。

只改研究池成员, 不下单、不接交易通道。
"""

from __future__ import annotations

import argparse
import datetime as _dt
import hashlib
import json
import sys
from typing import Any

from my_trader_pkg.intel.ms.daily_core import (
    DAILY_BOARD_SIGN_MODES,
    SIGNED_WATCH_MODES,
    PATH_BOARD,
    SIGN_MODE_DAILY_BOARD,
    watch_hypothesis_id,
    tradability_reason,
    other_lane_core_owner,
    sign_deadline,
    suggestion_path,
)

_WINDOW_OPEN = _dt.time(15, 0)


def sign_mode_valid(payload: Any) -> bool:
    """核心池签名模式结构闸 (供 ``ms.cli.approved_payload_valid`` 单源调用)。

    - 周五双签 ``human_and_review`` / AI 入 core ``review_and_model_core``: 须 ``review_fit is True``;
    - 连板日度单签 ``human_daily_board`` / AI 单签 ``model_daily_board``: 须带建议文件 sha256 绑定。
    两种模式都须 ``shadow`` 为 bool; 其余公共字段由调用方继续校验。
    """
    if not isinstance(payload, dict) or type(payload.get("shadow")) is not bool:
        return False
    mode = payload.get("dual_sign")
    if mode in ("human_and_review", "review_and_model_core"):
        return payload.get("review_fit") is True
    if mode in DAILY_BOARD_SIGN_MODES:
        sha = payload.get("suggestion_sha256")
        return isinstance(sha, str) and len(sha) == 64
    return False


def sign_window(day: _dt.date) -> tuple[_dt.datetime, _dt.datetime]:
    from my_trader_pkg.common.tz_utils import CN_TZ

    return _dt.datetime.combine(day, _WINDOW_OPEN, tzinfo=CN_TZ), sign_deadline(day)


def _reject(reason: str) -> tuple[bool, str]:
    return False, reason


def _cap_of(payload_raw: Any) -> float:
    """准入台账载荷里的单签仓位 (%); 不可解析按 0 计会放宽合计, 故抛错由调用方拒签。"""
    payload = json.loads(payload_raw) if isinstance(payload_raw, str) else payload_raw
    value = payload.get("position_cap_pct") if isinstance(payload, dict) else None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("position_cap_pct 缺失")
    return float(value)


def daily_board_used_pct(st: Any, day: _dt.date) -> float:
    """建议日 ``day`` 已单签入 core 的连板型仓位合计 (%), 按准入台账统计 (含其后已出池者)。"""
    rows = st.admission_rows(day, "ms_core")
    return sum(
        _cap_of(r.get("payload"))
        for r in rows
        if r.get("decision") == "admitted" and r.get("reason") in DAILY_BOARD_SIGN_MODES
    )


def sign_daily_board(
    cfg: Any,
    st: Any,
    *,
    day: _dt.date,
    code: str,
    expected_sha256: str,
    now: _dt.datetime,
    actor: str,
    cap_pct: float | None = None,
    sign_mode: str = SIGN_MODE_DAILY_BOARD,
    extra_payload: dict[str, Any] | None = None,
) -> tuple[bool, str]:
    """单签入 core; 返回 ``(ok, reason)``, 拒签不写任何库行。``now`` 须带时区。

    人工与 AI (``sign_mode=model_daily_board``, ``actor`` 记模型名) 共用同一写事务全部复核。
    """
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("sign_daily_board: now 须为带时区的北京时间")
    if sign_mode not in DAILY_BOARD_SIGN_MODES:
        raise ValueError(f"sign_daily_board: 未知签名模式 {sign_mode!r}")
    from my_trader_pkg.market.trading_session import is_trading_day

    code = code.strip().split(".")[0]
    if len(code) != 6 or not code.isdigit():
        return _reject("code_invalid")
    opens, closes = sign_window(day)
    if not is_trading_day(day) or not opens <= now < closes:
        return _reject("sign_window_closed")
    path = suggestion_path(cfg, day)
    try:
        raw = path.read_bytes()
    except OSError:
        return _reject("suggestion_missing")
    sha = hashlib.sha256(raw).hexdigest()
    if sha != expected_sha256.strip().lower():
        return _reject("suggestion_sha256_mismatch")
    doc = json.loads(raw.decode("utf-8"))
    row = next((c for c in doc.get("candidates") or [] if c.get("code") == code), None)
    if row is None:
        return _reject("not_in_suggestion")
    # 可交易闸会惰性取 xtquant: 在写事务之前判定, 不占 intel.sqlite 写锁等行情 (#11964 R2-4)
    trade = tradability_reason(cfg, st, code, now.date())
    # 复核与写入同一 BEGIN IMMEDIATE 写事务: 并发签名串行化, 后到者读到先到者已提交的成员与合计
    with st.publication_transaction():
        return _sign_in_tx(
            cfg,
            st,
            day,
            code,
            row,
            doc,
            sha,
            now,
            actor,
            cap_pct,
            closes,
            trade,
            sign_mode,
            extra_payload or {},
        )


def _sign_in_tx(
    cfg: Any,
    st: Any,
    day: _dt.date,
    code: str,
    row: dict[str, Any],
    doc: dict[str, Any],
    sha: str,
    now: _dt.datetime,
    actor: str,
    cap_pct: float | None,
    closes: _dt.datetime,
    trade: str,
    sign_mode: str,
    extra_payload: dict[str, Any],
) -> tuple[bool, str]:
    from my_trader_pkg.intel.ms.cli import REENTRY_THEME, approved_payload_valid
    from my_trader_pkg.intel.ms.portfolio import portfolio_constraint_check, style_mix_readout
    from my_trader_pkg.intel.ms.review import review_binding
    from my_trader_pkg.market.trading_session import add_trading_days

    core_now = st.ms_pool_entries(layer="core", active_only=True)
    if any(str(e["code"]) == code for e in core_now):
        return _reject("already_in_core")
    watch = next(
        (e for e in st.ms_pool_entries(layer="watch", active_only=True) if str(e["code"]) == code),
        None,
    )
    if watch is None or watch.get("path_type") != PATH_BOARD:
        return _reject("watch_missing")
    row_hid = str(row.get("hypothesis_id") or "")
    if (
        (watch.get("payload") or {}).get("dual_sign") not in SIGNED_WATCH_MODES
        or not row_hid
        or watch_hypothesis_id(st, watch) != row_hid
    ):
        return _reject("watch_not_signed")
    hyp = st.ms_hypothesis_get(str(row.get("hypothesis_id") or ""))
    score = st.ms_latest_score(code, before=day, path_type=PATH_BOARD)
    if not hyp or hyp.get("status") != "active" or not score:
        return _reject("hypothesis_or_score_missing")
    binding = review_binding(score, hyp)
    if any(row.get(k) != v for k, v in binding.items()):
        return _reject("binding_changed")
    if st.reentry_blocked(code, REENTRY_THEME, now.isoformat()):
        return _reject("reentry_cooldown")
    if trade:
        return _reject(trade)
    if (score.get("payload") or {}).get("landmine_hit"):
        return _reject("landmine_hit")
    if other_lane_core_owner(st, code):
        return _reject("core_owned_by_other_lane")
    coeff = doc.get("env_coeff")
    if isinstance(coeff, bool) or not isinstance(coeff, (int, float)) or not 0 < coeff <= 1:
        return _reject("env_coeff_invalid")
    daily_cap = float(cfg.ms_board_daily_cap_pct) * float(coeff)
    if not 0 < daily_cap <= 100:
        return _reject("zero_position_cap")
    cap = daily_cap if cap_pct is None else float(cap_pct)
    if not 0 < cap <= daily_cap:
        return _reject("position_cap_out_of_range")
    try:
        used = daily_board_used_pct(st, day)
    except (ValueError, TypeError, json.JSONDecodeError):
        return _reject("daily_cap_unknown")
    if used + cap > daily_cap + 1e-9:
        return _reject("daily_board_cap_exceeded")
    if not all(approved_payload_valid(e.get("payload") or {}) for e in core_now):
        return _reject("existing_core_cap_unknown")
    theme_id = str(row.get("theme_id") or "")
    ok, reason = portfolio_constraint_check(
        cfg,
        core_now,
        code=code,
        path_type=PATH_BOARD,
        position_cap=cap,
        env_coeff=float(coeff),
        theme_id=theme_id,
        env_stage=str(doc.get("env_stage") or ""),
    )
    if not ok:
        return _reject(reason)
    payload = {
        **extra_payload,
        **binding,
        "dual_sign": sign_mode,
        "actor": actor,
        "approved_at": now.isoformat(timespec="seconds"),
        # 单签无模型复核: review_date 记签名所依据的建议日 (公共结构字段沿用)
        "review_date": day.isoformat(),
        "position_cap": f"{cap:g}%",
        "position_cap_pct": cap,
        "daily_cap_pct": daily_cap,
        "theme_id": theme_id,
        "shadow": bool(cfg.ms_shadow),
        "suggestion_sha256": sha,
        "sign_deadline": closes.isoformat(),
        "space_odds": {"upside_u": None, "downside_d": None, "odds_ratio": row.get("odds_ratio")},
        # 风格结构只读读数 (§9.1 参考, 与周五双签同口径; 不进绑定哈希)
        "style_mix": style_mix_readout(
            cfg,
            core_now,
            path_type=PATH_BOARD,
            position_cap=cap,
            env_stage=str(doc.get("env_stage") or ""),
        ),
    }
    st.ms_pool_upsert_and_log(
        code,
        "core",
        path_type=PATH_BOARD,
        hypothesis_id=str(hyp["hypothesis_id"]),
        entered_at=day.isoformat(),
        entry_price=watch.get("entry_price"),
        next_review=add_trading_days(day, 1).isoformat(),
        payload=payload,
        admission_rows=[
            (
                day.isoformat(),
                "ms_core",
                code,
                "admitted",
                sign_mode,
                json.dumps(payload, ensure_ascii=False, allow_nan=False, sort_keys=True),
            )
        ],
    )
    return True, "ok"


def main(argv: list[str] | None = None) -> int:
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.ms.cli import _actor, _cfg, _store

    ap = argparse.ArgumentParser(description="ms 连板型日度入核心池单签 (次一交易日 09:15 前)")
    ap.add_argument("--date", required=True, help="建议日 YYYY-MM-DD")
    ap.add_argument("--code", required=True)
    ap.add_argument("--sha256", required=True, help="建议文件原始字节 sha256")
    ap.add_argument(
        "--cap-pct", type=float, default=None, help="本只仓位 (%%), 缺省取当日合计上限满额"
    )
    args = ap.parse_args(argv)
    cfg = _cfg()
    st = _store(cfg)
    try:
        ok, reason = sign_daily_board(
            cfg,
            st,
            day=_dt.date.fromisoformat(args.date),
            code=args.code,
            expected_sha256=args.sha256,
            now=now_cn(),
            actor=_actor(),
            cap_pct=args.cap_pct,
        )
    finally:
        st.close()
    if not ok:
        print(f"单签拒绝: {reason}", file=sys.stderr)
        return 3
    print(f"单签完成: ms.core {args.code}（研究池，不触发交易）")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = ["daily_board_used_pct", "main", "sign_daily_board", "sign_mode_valid", "sign_window"]
