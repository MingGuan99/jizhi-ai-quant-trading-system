"""中短线股票池 CLI (SPEC 20260909 §5.3/§7.3/§8, P5): 人工部署通道.

子命令:
- event                事件脉冲型 (引擎 C) 人工立项: 排雷否决闸全过 + 五维评分
                       + 双签, 强制 path_type=event_pulse
- hypothesis add/show  逻辑假设人工录入 (连板型 board_h_path/board_h_now,
                       趋势型 EPS 三情景, 禁止自动预测)
- show --layer         池条目查看 (watch/core)
- exit                 人工退出 (三快闸受控枚举 §8.3 + 再入冷却登记)
- deploy-preview       核心池建议名单可投性预检 (tradability 权威, 只出报告不部署;
                       每行带 degraded + 汇总/告警走 stderr, N19)
- approve              人工第二签，绑定假设与复核事实后写研究观察池/核心池

退出只适用 watch/core 两层 (scan 是初筛文件/SQLite 评分, 无池条目),
--reason 必属 §8.3 受控枚举; 零行命中诚实报错不写台账 (不假绿).

审计: 假设/退出全程经 store 落盘留痕 (ms_hypotheses/ms_pool_entries/
pool_admission_log/pool_reentry_log), actor 由环境变量/系统用户记录.
"""

from __future__ import annotations

import argparse
import datetime as _dt
import getpass
import json
import logging
import math
import sys
from contextlib import ExitStack
from typing import Any

from my_trader_pkg.common.num_utils import to_finite_float as _finite
from my_trader_pkg.common.tz_utils import CN_TZ, cn_trading_day
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.intel.ms import approve_guards as ag
from my_trader_pkg.intel.source_registry import business_day

logger = logging.getLogger("intel.ms.cli")

# 日历工具权威家 = my_trader_pkg.market.trading_session (st 审计 B07, 2026-09-12)。
# 本模块曾自带一份逐字同语义实现 (含魔数 max_days=20)，当年收敛只覆盖了 lt 侧、
# 漏了 ms 侧 —— 冗余二轮 RD2-006 (2026-09-26) 直连权威，禁第三份。
from my_trader_pkg.market.trading_session import add_trading_days

# 退出理由受控枚举 (SPEC §8.3; 新增值走 schema 评审)
EXIT_BOARD_FAIL = "board_fail"
EXIT_WTS_FAIL = "weak_to_strong_fail"
EXIT_HARD_STOP = "hard_stop"
EXIT_BREAK_MA10 = "break_ma10"
EXIT_BREAK_MA20 = "break_ma20"
EXIT_EMOTION_EBB = "emotion_ebb"
EXIT_PROFIT_GIVEBACK = "profit_giveback"
EXIT_CROWDING_TOP = "crowding_top"
EXIT_TIME_STOP = "time_stop"
EXIT_LOGIC_BROKEN = "logic_broken"
EXIT_REGULATORY = "regulatory"
EXIT_TARGET_REACHED = "target_reached"
EXIT_EVENT_DONE = "event_done"
EXIT_WEEKLY_REVIEW = "weekly_review"
# 触发再入冷却的退出族 (§8.2: 连板型 10 / 趋势型 20 交易日, 走 pool_reentry_log)
_EXIT_WITH_COOLDOWN = frozenset(
    {
        EXIT_LOGIC_BROKEN,
        EXIT_REGULATORY,
        EXIT_EMOTION_EBB,
        EXIT_CROWDING_TOP,
        EXIT_BOARD_FAIL,
    }
)
EXIT_REASONS = frozenset(
    {
        EXIT_BOARD_FAIL,
        EXIT_WTS_FAIL,
        EXIT_HARD_STOP,
        EXIT_BREAK_MA10,
        EXIT_BREAK_MA20,
        EXIT_EMOTION_EBB,
        EXIT_PROFIT_GIVEBACK,
        EXIT_CROWDING_TOP,
        EXIT_TIME_STOP,
        EXIT_LOGIC_BROKEN,
        EXIT_REGULATORY,
        EXIT_TARGET_REACHED,
        EXIT_EVENT_DONE,
        EXIT_WEEKLY_REVIEW,
    }
)
# 再入冷却台账泳道标识 (pool_reentry_log.theme_id)
REENTRY_THEME = "ms"

_EXIT_LAYERS = ("watch", "core")


def _cfg() -> Any:
    from my_trader_pkg.intel.config import IntelConfig

    cfg = IntelConfig.from_env()
    cfg.ensure_dirs()
    return cfg


def _store(cfg: Any) -> Any:
    from my_trader_pkg.intel.store import IntelStore

    return IntelStore(cfg.db_path)


def _actor() -> str:
    try:
        user = getpass.getuser()
    except Exception:
        user = "unknown"
    return f"{user}@{sys.platform}"


def _ymd(value: str) -> str:
    if not value:
        return value
    try:
        _dt.datetime.strptime(value, "%Y%m%d").replace(tzinfo=CN_TZ)
    except ValueError as e:
        raise argparse.ArgumentTypeError(f"--date 须为 YYYYMMDD: {value!r} ({e})") from e
    return value


def _today(args: argparse.Namespace) -> _dt.date:
    return (
        _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        if getattr(args, "date", "")
        else business_day()
    )


def _print_json(obj: Any) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2, default=str, allow_nan=False))


def cmd_hypothesis_add(cfg: Any, args: argparse.Namespace) -> int:
    st = _store(cfg)
    try:
        code = str(args.code).strip().split(".")[0]
        if len(code) != 6 or not code.isdigit():
            print(f"code 非法 (须 6 位数字): {code!r}", file=sys.stderr)
            return 2
        path_type = args.path_type
        if path_type not in ("board_leader", "trend_surge", "event_pulse"):
            print(
                f"path_type 非法: {path_type!r} (board_leader/trend_surge/event_pulse)",
                file=sys.stderr,
            )
            return 2
        hid = args.id or f"ms-{code}-{cn_trading_day():%Y%m%d}-{_actor().split('@')[0]}"
        st.ms_hypothesis_upsert(
            hid,
            code,
            path_type,
            args.thesis,
            catalysts=[c for c in (args.catalyst or []) if c],
            falsify=[f for f in (args.falsify or []) if f],
            board_h_path=args.board_h_path,
            board_h_now=args.board_h_now,
            eps_bull=float(args.eps_bull) if args.eps_bull is not None else None,
            eps_neutral=float(args.eps_neutral) if args.eps_neutral is not None else None,
            eps_bear=float(args.eps_bear) if args.eps_bear is not None else None,
            stop_price=float(args.stop_price) if args.stop_price is not None else None,
            horizon_days=int(args.horizon_days),
        )
        st.log_admissions(
            [
                (
                    cn_trading_day().isoformat(),
                    "ms_hypothesis",
                    code,
                    "admitted",
                    "manual_upsert",
                    json.dumps(
                        {"hypothesis_id": hid, "path_type": path_type, "actor": _actor()},
                        ensure_ascii=False,
                        allow_nan=False,
                    ),
                )
            ]
        )
        print(f"假设已登记: {hid} (路径 {path_type})")
        _print_json(st.ms_hypothesis_get(hid))
        return 0
    finally:
        st.close()


def cmd_hypothesis_show(cfg: Any, args: argparse.Namespace) -> int:
    st = _store(cfg)
    try:
        if args.id:
            _print_json(st.ms_hypothesis_get(args.id))
        elif args.code:
            _print_json(st.ms_hypotheses_list(code=str(args.code).strip().split(".")[0]))
        else:
            _print_json(st.ms_hypotheses_list())
        return 0
    finally:
        st.close()


def cmd_event(cfg: Any, args: argparse.Namespace) -> int:
    """引擎 C 事件脉冲型人工立项 (§5.3/§6.2): 强制 event_pulse 路径。

    立项只建假设，机器复核存事实，后续显式人工 approve 才入池。
    """
    st = _store(cfg)
    try:
        code = str(args.code).strip().split(".")[0]
        if len(code) != 6 or not code.isdigit():
            print(f"code 非法 (须 6 位数字): {code!r}", file=sys.stderr)
            return 2
        hid = args.id or f"ms-{code}-{cn_trading_day():%Y%m%d}-event"
        st.ms_hypothesis_upsert(
            hid,
            code,
            "event_pulse",
            args.thesis,
            catalysts=[c for c in (args.catalyst or []) if c],
            falsify=[f for f in (args.falsify or []) if f],
            stop_price=float(args.stop_price) if args.stop_price is not None else None,
            horizon_days=int(args.horizon_days),
            payload={"event_upside_pct": _finite(getattr(args, "event_upside", None))},
        )
        # 立项仅创建假设，复核候选从库读取；未双签不得冒充已入观察池。
        st.log_admissions(
            [
                (
                    cn_trading_day().isoformat(),
                    "ms_hypothesis",
                    code,
                    "admitted",
                    "event_pulse_manual",
                    json.dumps(
                        {"hypothesis_id": hid, "actor": _actor()},
                        ensure_ascii=False,
                        allow_nan=False,
                    ),
                )
            ]
        )
        print(f"事件脉冲型已立项: {code} (hypothesis={hid}, 双签第一签=人工)")
        # 五维机械评分 (§5.3 引擎 C, 2026-09-10 补缺): 事件候选不经双引擎扫描,
        # 但入 core 前必须过五维评分 (≥75) 与排雷闸 —— 无评分时审批恒判
        # score_path_mismatch. 评分落 ms_scores(engine=event), 不改变池成员;
        # 无当日可投域快照 (16:10 前) / 域外候选 / 取数失败 → 响亮告警但不改
        # 退出码 (立项本身已留痕成功, 评分由 ms_scan 日批补齐); 评分段异常同样
        # 兜底为告警 (2026-09-11 审计 A5: 原实现异常直接 traceback, 与注释承诺
        # 「响亮告警不改退出码」不符).
        from my_trader_pkg.intel.ms.event import run_event_score

        try:
            score_out = run_event_score(cfg, st, cn_trading_day(), codes=[code])
        except Exception as e:
            print(
                f"[告警] 事件候选评分异常 ({str(e)[:120]}): 立项已留痕, ms_scan 日批将"
                "补评; 无评分前 approve 必被拒",
                file=sys.stderr,
            )
            return 0
        if score_out.get("scored_n"):
            total = (score_out["scored"][0] or {}).get("total_score")
            print(f"事件候选五维评分已落盘: {code} total={total} (engine=event)")
        else:
            print(
                f"[告警] 事件候选评分未产出 ({score_out.get('message')}): 立项已留痕, "
                "ms_scan 日批将补评; 无评分前 approve 必被拒",
                file=sys.stderr,
            )
        return 0
    finally:
        st.close()


def _resolve_env_coeff(env_payload: Any, score: dict[str, Any]) -> float | None:
    """当日 ms_env 权威系数优先, 缺 (None/Unknown) 才回退评分行读数.

    退潮档 ``env_coeff=0.0`` 是合法读数, 不可用 ``or`` 收口 —— 0.0 为假值会被
    trend 评分行盘后占位 0.2 顶替, 情绪闸仓位系数失真 (2026-09-11 审计 B05#1)。
    """
    if env_payload is None or is_unknown(env_payload):
        return _finite(score.get("env_coeff"))
    coeff = _finite(env_payload.get("env_coeff"))
    return coeff if coeff is not None else _finite(score.get("env_coeff"))


def approved_payload_valid(payload: Any) -> bool:
    """研究审批产物结构单源；执行消费方另查影子期与当前事实。"""
    if not isinstance(payload, dict) or payload.get("dual_sign") != "human_and_review":
        return False
    if payload.get("review_fit") is not True or type(payload.get("shadow")) is not bool:
        return False
    for key in ("actor", "approved_at", "review_date", "hypothesis_id", "score_date", "theme_id"):
        if not isinstance(payload.get(key), str) or not payload[key].strip():
            return False
    for key in ("hypothesis_hash", "score_hash"):
        if not isinstance(payload.get(key), str) or len(payload[key]) != 64:
            return False
    cap = payload.get("position_cap")
    if not isinstance(cap, str) or not cap.endswith("%"):
        return False
    try:
        value = float(cap[:-1])
    except ValueError:
        return False
    return math.isfinite(value) and 0 < value <= 100


def _read_env_of_day(cfg: Any, biz_date: _dt.date) -> dict[str, Any] | None | Unknown:
    """当日 ms_scan 情绪环境文件 (env_stage/env_coeff 权威读数).

    缺失 → ``None``（确定无当日读数）; 不可解析 / 读失败 → ``Unknown``（读值未知）;
    **结构非法（合法 JSON 但根非对象）** 返回 ``None``（确定不可用）—— 调用侧一律按
    「当日无权威读数」诚实降级；2026-09-14 前根非对象会在此后抛 ``AttributeError``
    （同为 JSON 未判型的同族缺陷）。

    exec-20260926 三态收敛: except 旧返回 ``None``（与「文件缺失」同形），迁
    ``Unknown`` 后消费点显式分派，行为不变（读失败与缺失同为「无权威读数」）。
    """
    from my_trader_pkg.intel.ms.pools import _env_file_path

    path = _env_file_path(cfg, biz_date)
    try:
        payload = json.loads(path.read_text(encoding="utf-8")) if path.exists() else None
    except (OSError, ValueError) as e:
        logger.warning("ms_env 当日读数读取失败 (读值未知) %s: %r", path, e)
        return Unknown("ms env unreadable")
    return payload if isinstance(payload, dict) else None


def _board_limit_pct(st: Any, code: str, biz_date: str) -> float:
    """连板型空间赔率 r (§6.3 板块涨停有效涨幅): 当日涨停序列行权威,
    缺失按档位权威兜底 (C-07, 2026-09-13: 原 10cm 硬编码 → momentum_entry 公开
    别名 limit_pct_for 前缀分档转发, 消除科创/创业 20cm 与北交 30cm 漏判边界; name 缺位不影响
    20cm/30cm 档, 主板 ST 名册缺失按新规 10cm 与权威一致, PIT 取 as_of)."""
    from my_trader_pkg.intel.momentum_entry import limit_pct_for

    for r in st.ms_board_series_rows(_dt.date.fromisoformat(biz_date)):
        if str(r.get("code")) == code and r.get("limit_pct") is not None:
            return float(r["limit_pct"])
    return limit_pct_for(code, as_of=_dt.date.fromisoformat(biz_date))


def cmd_approve(cfg: Any, args: argparse.Namespace) -> int:
    """人工第二签：同一假设/评分/当日环境全过闸后写研究池，不触发交易。"""
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.ms.review import review_binding
    from my_trader_pkg.intel.ms.review_publication import (
        ms_review_publication_lock,
        review_hold_reason,
    )
    from my_trader_pkg.intel.ms.scoring import (
        board_core_gate,
        board_space_odds,
        event_core_gate,
        event_space_odds,
        trend_core_gate,
        watch_gate,
    )
    from my_trader_pkg.intel.tradability import check_entry

    biz_date = _today(args)
    st = _store(cfg)
    publication = ExitStack()
    try:
        code = str(args.code).strip().split(".")[0]
        layer = args.layer
        if layer not in ("watch", "core") or len(code) != 6 or not code.isdigit():
            print("审批代码或层级非法", file=sys.stderr)
            return 2
        if biz_date != now_cn().date():
            print("人工审批只接受当日，历史复核不得改写当前池", file=sys.stderr)
            return 2
        try:
            publication.enter_context(ms_review_publication_lock(cfg))
        except OSError:
            print("审批拒绝: 无法取得同日周复核发布锁", file=sys.stderr)
            return 3
        hold = review_hold_reason(cfg, biz_date, code=code)
        if hold:
            print(f"审批拒绝: {hold}", file=sys.stderr)
            return 3
        existing = ag.active_entry(st.ms_pool_entries(layer=layer, active_only=True), code)
        force = bool(getattr(args, "force", False))
        if existing is not None and not force:
            print("审批拒绝: already_signed (同层活跃条目已存在, 需 --force 覆盖)", file=sys.stderr)
            return 3
        hyp = st.ms_hypothesis_get(args.hypothesis_id)
        # 评分按假设路径分型取行 (ms_scores 主键含 engine 维: 双引擎 + 事件引擎
        # 同日同码可各留一行, 2026-09-10 补缺): 不按路径过滤会取到另一引擎的
        # 行 → 恒判 score_path_mismatch, 且与复核期绑定不同快照.
        score = st.ms_latest_score(
            code,
            before=biz_date,
            path_type=str((hyp or {}).get("path_type") or "") or None,
        )
        latest = st.ms_latest_review(code, before=biz_date)
        v = (latest or {}).get("verdict") or {}
        reason = ""
        if not hyp or hyp.get("code") != code or hyp.get("status") != "active":
            reason = "hypothesis_not_active"
        elif not score or score.get("path_type") != hyp.get("path_type"):
            reason = "score_path_mismatch"
        elif latest is None or latest["biz_date"] != biz_date.isoformat():
            reason = "review_not_current"
        elif v.get("fit") is not True or v.get("failed") is not False:
            reason = "review_not_signed"
        elif any(v.get(k) != value for k, value in review_binding(score, hyp).items()):
            reason = "review_binding_changed"
        elif st.reentry_blocked(code, REENTRY_THEME, biz_date.isoformat()):
            reason = "reentry_cooldown"
        if reason:
            print(f"审批拒绝: {reason}", file=sys.stderr)
            return 3
        rejection = ag.scan_candidate_rejection(cfg, biz_date, code)
        if rejection:
            print(f"审批拒绝: {rejection} ({code})", file=sys.stderr)
            return 3
        assert score is not None and hyp is not None and latest is not None
        verdict = check_entry(cfg, code, biz_date, store=st)
        payload = score.get("payload") or {}
        if (
            verdict.banned
            or verdict.skipped
            or v.get("landmine_hit") is not False
            or payload.get("landmine_hit")
        ):
            print("审批拒绝: tradability_or_landmine", file=sys.stderr)
            return 3
        path_type = hyp["path_type"]
        total = _finite(score.get("total_score"))
        ok, reason = watch_gate(cfg, total)
        # 情绪环境权威 = 当日 ms_scan 落盘的环境文件 (§6.4: 宏观情绪只由环境
        # 闸消费, 仓位系数随情绪周期伸缩). trend 评分行 env_coeff 为盘后占位
        # 0.2、payload 无 env_stage, 不可当审批闸读数 (24h 审计 20260910
        # P2-3 修复). 缺失时退回 score 行值 (诚实降级, 不新增拒门).
        env_payload = _read_env_of_day(cfg, biz_date)
        env_today = {} if env_payload is None or is_unknown(env_payload) else env_payload
        env_stage = str(env_today.get("env_stage") or payload.get("env_stage") or "")
        env_coeff = _resolve_env_coeff(env_today, score)
        # 入闸空间赔率快照 (§6.3/§10.1): 入 core 时测算赔率 = 盈亏比兑现度的分子
        # 口径; watch 层不测算赔率, 快照恒空 (为 None 而非缺失, 供签名 payload 复用)
        space_odds: dict[str, float | None] = {
            "upside_u": None,
            "downside_d": None,
            "odds_ratio": None,
        }
        if layer == "core":
            watch = next(
                (
                    e
                    for e in st.ms_pool_entries(layer="watch", active_only=True)
                    if e["code"] == code
                ),
                None,
            )
            if (
                watch is None
                or watch.get("hypothesis_id") != hyp["hypothesis_id"]
                or ((watch.get("payload") or {}).get("dual_sign") != "human_and_review")
            ):
                print("审批拒绝: watch_not_signed", file=sys.stderr)
                return 3
            # 周度复核不能沿用旧日环境放行今天；当日扫描提供当前闸读数。
            if score["biz_date"] != biz_date.isoformat():
                ok, reason = False, "score_environment_stale"
            elif path_type == "board_leader":
                # 扫描期赔率在 H_path 历史库未积累时恒 None (§6.3); 人工假设
                # 补录的 board_h_path/board_h_now 必须在此消费重算, 否则 core
                # 审批恒拒为死路 (24h 审计 20260910 P2-3 修复).
                space_odds = {
                    "upside_u": _finite(score.get("upside_u")),
                    "downside_d": _finite(score.get("downside_d")),
                    "odds_ratio": _finite(score.get("odds_ratio")),
                }
                if space_odds["odds_ratio"] is None and hyp.get("board_h_path") is not None:
                    odds = board_space_odds(
                        r=_board_limit_pct(st, code, score["biz_date"]),
                        h_now=hyp.get("board_h_now"),
                        h_path=hyp.get("board_h_path"),
                        lambda_=float(cfg.ms_board_lambda),
                        downside_pessimistic=float(cfg.ms_board_downside_pessimistic),
                    )
                    space_odds = {
                        "upside_u": _finite(odds.get("upside_u")),
                        "downside_d": _finite(odds.get("downside_d")),
                        "odds_ratio": _finite(odds.get("odds_ratio")),
                    }
                ok, reason = board_core_gate(
                    cfg,
                    total_score=total,
                    odds_ratio=space_odds["odds_ratio"],
                    env_stage=env_stage,
                )
            elif path_type == "trend_surge":
                # 趋势型空间赔率 (§6.3): 扫描期已消费人工 EPS 三情景 (hypothesis
                # eps_bull/neutral/bear) + PE 目标机械代理算好并落 ms_scores
                # payload (trend_engine._trend_odds 单实现, 2026-09-10 补缺; 2026-09-12
                # 随引擎 B 拆出迁移); 审批期
                # 只读同一读数, 不另算一套 —— 双口径必然漂移.
                # 未录 EPS → insufficient_eps_scenario; 已录但 PE 代理不可算
                # (价/EPS 缺失) → insufficient_pe_data; 两者都诚实拒, 不出 core.
                eps_entered = any(
                    hyp.get(k) is not None for k in ("eps_bull", "eps_neutral", "eps_bear")
                )
                upside_bull = _finite(payload.get("upside_bull"))
                upside_neutral = _finite(payload.get("upside_neutral"))
                downside_bear = _finite(payload.get("downside_bear"))
                if upside_neutral is None:
                    upside_neutral = _finite(score.get("upside_u"))
                if downside_bear is None:
                    downside_bear = _finite(score.get("downside_d"))
                if not eps_entered:
                    ok, reason = False, "insufficient_eps_scenario"
                elif upside_bull is None and upside_neutral is None and downside_bear is None:
                    ok, reason = False, "insufficient_pe_data"
                else:
                    ok, reason = trend_core_gate(
                        cfg,
                        total_score=total,
                        upside_neutral=upside_neutral,
                        upside_bull=upside_bull,
                        downside_bear=downside_bear,
                        env_stage=env_stage,
                    )
                    space_odds = {
                        "upside_u": upside_neutral,
                        "downside_d": downside_bear,
                        "odds_ratio": (
                            round(upside_bull / abs(downside_bear), 4)
                            if upside_bull is not None
                            and downside_bear is not None
                            and downside_bear != 0
                            else None
                        ),
                    }
            else:
                # 事件型空间赔率 (§6.3, 2026-09-10 补缺): 上行 = 同类事件历史
                # 涨幅 p25 保守值 (cmd_event 人工录入, 存 hypothesis payload);
                # 下行 = 悲观情景 (config ms_event_downside_pct). 未录入 → 拒 (诚实).
                event_upside = _finite((hyp.get("payload") or {}).get("event_upside_pct"))
                ev_odds = event_space_odds(
                    event_upside_pct=event_upside,
                    downside_pct=float(cfg.ms_event_downside_pct),
                )
                ok, reason = event_core_gate(
                    cfg,
                    total_score=total,
                    odds_ratio=_finite(ev_odds.get("odds_ratio")),
                    env_stage=env_stage,
                )
                space_odds = {
                    "upside_u": _finite(ev_odds.get("upside_u")),
                    "downside_d": _finite(ev_odds.get("downside_d")),
                    "odds_ratio": _finite(ev_odds.get("odds_ratio")),
                }
            for getter in (st.mt_pool_entries, st.lt_pool_entries):
                if any(e["code"] == code for e in getter(layer="core", active_only=True)):
                    ok, reason = False, "core_owned_by_other_lane"
        if not ok:
            print(f"审批拒绝: {reason}", file=sys.stderr)
            return 3
        cap = (
            cfg.ms_board_single_cap_pct
            if path_type == "board_leader"
            else cfg.ms_trend_single_cap_pct
        )
        coeff = env_coeff
        if _finite(cap) is None or cap <= 0 or coeff is None or not 0 <= coeff <= 1:
            print("审批拒绝: invalid_position_cap", file=sys.stderr)
            return 3
        position_cap = float(cap) * coeff
        if layer == "core" and position_cap <= 0:
            print("审批拒绝: zero_position_cap", file=sys.stderr)
            return 3
        theme_id = str(payload.get("theme_id") or "")
        style_mix: dict[str, Any] | None = None
        if layer == "core":
            if not theme_id:
                print("审批拒绝: theme_missing", file=sys.stderr)
                return 3
            # 组合约束 (§9.1) 单一权威 = ms.portfolio (2026-09-11 审计 C7: 原实现
            # 在本处与 portfolio 各算一遍总仓/题材帽, 同语义双实现必然漂移). 此处
            # 只保留对存量条目的**结构**校验 (签名完整性), 数值口径全交 portfolio.
            # env_stage 透传 (§6.4 冰点/试错档「核心仓禁用连板型」硬闸, 2026-09-13
            # 裁决落地): 判定在本函数消费点, 读数缺失 fail-closed (见 portfolio).
            from my_trader_pkg.intel.ms.portfolio import (
                portfolio_constraint_check,
                style_mix_readout,
            )

            core_now = [
                e for e in st.ms_pool_entries(layer="core", active_only=True) if e["code"] != code
            ]
            for e in core_now:
                if not approved_payload_valid(e.get("payload") or {}):
                    print("审批拒绝: existing_core_cap_unknown", file=sys.stderr)
                    return 3
            ok_c, reason_c = portfolio_constraint_check(
                cfg,
                core_now,
                code=code,
                path_type=path_type,
                position_cap=position_cap,
                env_coeff=coeff,
                theme_id=theme_id,
                env_stage=env_stage,
            )
            if not ok_c:
                print(f"审批拒绝: {reason_c}", file=sys.stderr)
                return 3
            # 风格结构读数 (§9.1「发酵期趋势型 60% + 连板型 40% 参考」, 2026-09-12
            # 补缺): 只读留痕 —— 「参考」非硬闸, 判定全在上面的 portfolio 校验
            # (其中 §6.4 试错期「核心仓禁用连板型」硬闸已于 2026-09-13 落地, 读数
            # 的 note 同步改标注「已实施」)。落点 = 审批载荷 (ms_pool_entries.payload
            # + 台账 payload):
            # 该处不进 review_binding.score_hash (哈希输入 = 评分行 + 假设行, 与
            # 载荷键集无关), 亦不在扫描产物 payload_hash 覆盖域内 (后者只覆盖扫描
            # entries), 故加键不扰动双签绑定 (端到端断言见 style_mix 钉子用例).
            style_mix = style_mix_readout(
                cfg,
                core_now,
                path_type=path_type,
                position_cap=position_cap,
                env_stage=env_stage,
            )
        signed_payload = {
            **((existing or {}).get("payload") or {}),
            **review_binding(score, hyp),
            "dual_sign": "human_and_review",
            "actor": _actor(),
            "approved_at": now_cn().isoformat(),
            "review_date": latest["biz_date"],
            "position_cap": f"{position_cap:g}%",
            "review_fit": True,
            "theme_id": theme_id,
            "shadow": bool(cfg.ms_shadow),
            # 入 core 时测算的空间赔率快照 (§6.3/§10.1): 盈亏比兑现度的分子口径,
            # 事后按 ms_latest_score 反查会取到入池后的新分, 非入池时读数.
            "space_odds": space_odds,
            # 入 core 时的风格结构读数快照 (§9.1 风格结构, 2026-09-12 补缺):
            # 审批后视图读数, 只读留痕; watch 层无组合结构语义 → 不落键.
            **({"style_mix": style_mix} if style_mix is not None else {}),
        }
        entry_price = (existing or {}).get("entry_price")
        if existing is None:
            basis = _research_entry_basis(code, biz_date)
            entry_price = basis["price"]
            signed_payload["entry_basis"] = basis["meta"]
            if entry_price is None:
                print(
                    "提示: 缺同日收盘研究基准, entry_price 留空 (线闸 no-basis, 非实际成本)",
                    file=sys.stderr,
                )
        # 成员写与准入台账写同一事务 (MS-N07): 台账失败时成员不得已生效。
        admission_rows = ag.admission_rows_for_approve(
            existing=existing,
            force=force,
            biz_date=biz_date,
            layer=layer,
            code=code,
            signed_payload=signed_payload,
        )
        st.ms_pool_upsert_and_log(
            code,
            layer,
            path_type=path_type,
            hypothesis_id=hyp["hypothesis_id"],
            entered_at=(existing or {}).get("entered_at") or biz_date.isoformat(),
            entry_price=entry_price,
            next_review=add_trading_days(biz_date, 1).isoformat(),
            payload=signed_payload,
            admission_rows=admission_rows,
        )
        print(f"人工审批完成: ms.{layer} {code}（研究池，不触发交易）")
        return 0
    finally:
        publication.close()
        st.close()


def _research_entry_basis(code: str, biz_date: _dt.date) -> dict[str, Any]:
    """新入池条目的研究入场基准 = 审批业务日当日收盘 (MS-N03).

    只作线闸浮盈判断的研究基准, **不是实际成交成本** (真实成本权威独立);
    取不到同日 bar 时 price=None 并显式标注, 不造 0、不借旧日收盘。
    """
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
    from my_trader_pkg.intel.lt.factors import load_price_series_meta

    day = biz_date.strftime("%Y%m%d")
    sym = route_plain_to_xt_symbol(code)
    got = load_price_series_meta([sym], as_of=biz_date).get(sym) if sym else None
    closes = (got or {}).get("closes") or []
    price = _finite(closes[-1]) if closes and (got or {}).get("last_date") == day else None
    if price is not None and price <= 0:
        price = None
    return {
        "price": price,
        "meta": {
            "kind": "research_close",
            "status": "ok" if price is not None else "unavailable_same_day_close",
            "date": day,
            "is_trade_cost": False,
        },
    }


def cmd_show_pool(cfg: Any, args: argparse.Namespace) -> int:
    from my_trader_pkg.intel.ms.review_publication import (
        UNREADABLE_REVIEW_RECEIPT,
        review_hold_reason,
    )

    st = _store(cfg)
    try:
        biz_date = _today(args)
        hold = review_hold_reason(cfg, biz_date) if args.layer == "core" else None
        entries = st.ms_pool_entries(layer=args.layer, active_only=True)
        if args.code:
            code = str(args.code).strip().split(".")[0]
            entries = [e for e in entries if e["code"] == code]
        rows = []
        for e in entries:
            hyp = st.ms_hypothesis_get(e["hypothesis_id"]) if e.get("hypothesis_id") else None
            payload = e.get("payload") or {}
            row = {
                "code": e["code"],
                "layer": e["layer"],
                "path_type": e["path_type"],
                "hypothesis_id": e.get("hypothesis_id"),
                "thesis": hyp.get("thesis") if hyp else None,
                "review_fit": payload.get("review_fit"),
                "next_review": e["next_review"],
                "entered_at": e["entered_at"],
            }
            member_hold = (
                review_hold_reason(cfg, biz_date, code=e["code"])
                if hold == UNREADABLE_REVIEW_RECEIPT
                else hold
            )
            if member_hold:
                row.update(
                    source_biz_date=payload.get("review_date"),
                    needs_review=True,
                    execution_blocked=True,
                )
            rows.append(row)
        _print_json(rows)
        if hold and (not rows or any(row.get("needs_review") for row in rows)):
            print(f"中短线核心池待复核 ({hold})" if rows else "暂无有效池", file=sys.stderr)
        return 0
    finally:
        st.close()


def cmd_exit(cfg: Any, args: argparse.Namespace) -> int:
    st = _store(cfg)
    try:
        code = str(args.code).strip().split(".")[0]
        layer = args.layer
        if layer not in _EXIT_LAYERS:
            print(f"layer 非法: {layer!r} (可退层仅 {_EXIT_LAYERS})", file=sys.stderr)
            return 2
        reason = args.reason
        if reason not in EXIT_REASONS:
            print(f"reason 非法: {reason!r} (受控枚举: {sorted(EXIT_REASONS)})", file=sys.stderr)
            return 2
        now_iso = _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(timespec="seconds")
        entry = next(
            (e for e in st.ms_pool_entries(layer=layer, active_only=True) if e["code"] == code),
            None,
        )
        if entry is None:
            print(
                f"ms.{layer} 无此活跃条目: {code} (未做任何变更, 不写台账/不登冷却)",
                file=sys.stderr,
            )
            return 3
        reenterable: str | None = None
        if reason in _EXIT_WITH_COOLDOWN:
            # §8.2 冷却分路径: 连板型 10 / 趋势型 20 (event_pulse 按趋势型 20)
            cooldown = (
                cfg.ms_board_cooldown_trading_days
                if entry.get("path_type") == "board_leader"
                else cfg.ms_trend_cooldown_trading_days
            )
            reenterable = add_trading_days(cn_trading_day(), int(cooldown)).isoformat()
        # 退出 + 冷却 + 台账三写单事务 (2026-09-11 审计: 原三方法各自 commit,
        # 中断时退出生效但台账缺行、冷却与台账不一致)
        st.ms_pool_exit_and_log(
            code,
            layer,
            reason,
            exited_at=now_iso,
            admission_biz_date=cn_trading_day().isoformat(),
            admission_reason=reason,
            admission_payload=json.dumps({"actor": _actor()}, ensure_ascii=False, allow_nan=False),
            theme_id=REENTRY_THEME,
            reenterable_at=reenterable,
        )
        print(f"已退出 ms.{layer}: {code} (reason={reason})")
        return 0
    finally:
        st.close()


def cmd_deploy_preview(cfg: Any, args: argparse.Namespace) -> int:
    """核心池建议名单可投性预检 (tradability 权威单实现; 只出报告不部署).

    N19 (2026-09-11 审计 §7#11): 每行显式带 ``degraded`` (``verdict.skipped``
    非空 = 该码有闸未判定, 如可投域快照/限制名单不可用), 汇总与降级告警走
    stderr —— stdout 顶层保持既有数组契约 (既有 JSON 消费方可读);
    **放行方向不变** (2026-08-21 用户裁决: 不因数据缺失误杀), 故
    ``tradable`` 仍只由 ``verdict.banned`` 决定, ``degraded`` 只做显式化。
    """
    from my_trader_pkg.intel.ms.review_publication import (
        UNREADABLE_REVIEW_RECEIPT,
        review_hold_reason,
    )
    from my_trader_pkg.intel.tradability import check_entry

    biz_date = _today(args)
    st = _store(cfg)
    try:
        hold = review_hold_reason(cfg, biz_date)
        entries = st.ms_pool_entries(layer="core", active_only=True)
        if (
            hold == UNREADABLE_REVIEW_RECEIPT
            and entries
            and all(review_hold_reason(cfg, biz_date, code=e["code"]) is None for e in entries)
        ):
            hold = None
        if hold:
            _print_json([])
            print(f"部署预检暂停: {hold}", file=sys.stderr)
            return 3
        rows = []
        degraded_rows = 0
        skipped_gates: dict[str, int] = {}
        for e in entries:
            verdict = check_entry(cfg, e["code"], biz_date, store=st)
            skipped = list(verdict.skipped)
            if skipped:
                degraded_rows += 1
                for gate in skipped:
                    key = str(gate)
                    skipped_gates[key] = skipped_gates.get(key, 0) + 1
            rows.append(
                {
                    "code": e["code"],
                    "tradable": not verdict.banned,
                    "degraded": bool(skipped),
                    "reasons": list(verdict.reasons),
                    "skipped": skipped,
                }
            )
        _print_json(rows)
        summary = {
            "rows_n": len(rows),
            "degraded_rows": degraded_rows,
            "skipped_gates": skipped_gates,
        }
        # 汇总 (机读 JSON 行) + 降级告警一律走 stderr, 不污染 stdout 数组契约
        print(
            "deploy-preview 汇总: " + json.dumps(summary, ensure_ascii=False, allow_nan=False),
            file=sys.stderr,
        )
        if degraded_rows:
            print(
                f"降级预检: {degraded_rows}/{len(rows)} 行存在未判定闸 "
                f"(skipped={sorted(skipped_gates)}); tradable 未计入降级, "
                "预检结果不得当作门禁结论",
                file=sys.stderr,
            )
        if rows and degraded_rows == len(rows):
            print(
                "全部行降级: 可投域快照/限制名单等闸未判定, 本报告不得解读为「全部可投」",
                file=sys.stderr,
            )
        return 0
    finally:
        st.close()


def cmd_backfill(cfg: Any, args: argparse.Namespace) -> int:
    """涨停序列历史回建 (SPEC §7.1, 一次性批; 幂等重跑)."""
    from my_trader_pkg.intel.ms.pools import run_ms_board_backfill

    start = _dt.date.fromisoformat(args.start)
    end = _dt.date.fromisoformat(args.end)
    if start > end:
        print("start 不得晚于 end", file=sys.stderr)
        return 2
    """A4-11: 回建只补历史缺日; 今日/未来日与 16:25 日批同一张表, 拒绝写入。"""
    today = cn_trading_day()
    if end >= today:
        print(
            f"end 须早于今日 ({today.isoformat()}), 拒绝回建今日/未来日: {end.isoformat()}",
            file=sys.stderr,
        )
        return 2
    out = run_ms_board_backfill(cfg, start, end, dry_run=bool(args.dry_run))
    print(out["message"])
    _print_json({k: v for k, v in out.items() if k != "message"})
    return 0 if out.get("ok") else 1


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="中短线股票池 CLI (SPEC 20260909)")
    sub = p.add_subparsers(dest="command", required=True)

    ha = sub.add_parser("hypothesis", help="逻辑假设管理")
    hsub = ha.add_subparsers(dest="hcmd", required=True)
    hadd = hsub.add_parser("add", help="登记/修订逻辑假设 (连板型/趋势型人工录入)")
    hadd.add_argument("--code", required=True)
    hadd.add_argument("--thesis", required=True, help="投资逻辑 (必带)")
    hadd.add_argument(
        "--path-type", required=True, choices=("board_leader", "trend_surge", "event_pulse")
    )
    hadd.add_argument("--id", default="", help="hypothesis_id (默认自动生成)")
    hadd.add_argument("--catalyst", action="append", help="催化剂 (可多次)")
    hadd.add_argument("--falsify", action="append", help="证伪条件 (可多次)")
    hadd.add_argument("--board-h-path", type=int, help="连板型: 题材空间板高")
    hadd.add_argument("--board-h-now", type=int, help="连板型: 当前连板高度")
    hadd.add_argument("--eps-bull", type=float, help="趋势型: 乐观 EPS")
    hadd.add_argument("--eps-neutral", type=float, help="趋势型: 中性 EPS")
    hadd.add_argument("--eps-bear", type=float, help="趋势型: 悲观 EPS")
    hadd.add_argument("--stop-price", type=float, help="硬止损价")
    hadd.add_argument("--horizon-days", type=int, default=60)
    hadd.set_defaults(fn=cmd_hypothesis_add)
    hshow = hsub.add_parser("show", help="查看假设")
    hshow.add_argument("--id", default="")
    hshow.add_argument("--code", default="")
    hshow.set_defaults(fn=cmd_hypothesis_show)

    ev = sub.add_parser("event", help="事件脉冲型人工立项 (引擎 C, 双签第一签=人工)")
    ev.add_argument("--code", required=True)
    ev.add_argument("--thesis", required=True)
    ev.add_argument("--id", default="")
    ev.add_argument("--catalyst", action="append")
    ev.add_argument("--falsify", action="append")
    ev.add_argument("--stop-price", type=float)
    ev.add_argument("--horizon-days", type=int, default=60)
    ev.add_argument(
        "--event-upside",
        type=float,
        help="事件型: 同类事件历史涨幅分布 p25 保守值 (%, SPEC §6.3 人工通道)",
    )
    ev.set_defaults(fn=cmd_event)

    sh = sub.add_parser("show", help="池条目查看")
    sh.add_argument("--layer", required=True, choices=("watch", "core"))
    sh.add_argument("--code", default="")
    sh.set_defaults(fn=cmd_show_pool)

    ex = sub.add_parser("exit", help="人工退出池条目 (带再入冷却登记)")
    ex.add_argument("--code", required=True)
    ex.add_argument("--layer", required=True, choices=_EXIT_LAYERS)
    ex.add_argument("--reason", required=True, choices=sorted(EXIT_REASONS))
    ex.set_defaults(fn=cmd_exit)

    dp = sub.add_parser("deploy-preview", help="核心池可投性预检 (只出报告不部署)")
    dp.add_argument("--date", default="", type=_ymd, help="YYYYMMDD (默认今日)")
    dp.set_defaults(fn=cmd_deploy_preview)
    bf = sub.add_parser("backfill", help="涨停序列历史回建 (一次性, 幂等; SPEC §7.1 2023-01 起)")
    bf.add_argument("--start", required=True, help="YYYY-MM-DD")
    bf.add_argument("--end", required=True, help="YYYY-MM-DD")
    bf.add_argument(
        "--dry-run",
        action="store_true",
        help="只统计将写入的日/行数, 不落库 (写生产库前预览)",
    )
    bf.set_defaults(fn=cmd_backfill)
    ap = sub.add_parser("approve", help="人工第二签，审批进入研究观察池或核心池")
    ap.add_argument("--code", required=True)
    ap.add_argument("--hypothesis-id", required=True)
    ap.add_argument("--layer", required=True, choices=("watch", "core"))
    ap.add_argument("--date", default="", type=_ymd)
    ap.add_argument(
        "--force", action="store_true", help="同层活跃条目已存在时显式覆盖签名 (写覆盖台账)"
    )
    ap.set_defaults(fn=cmd_approve)
    return p


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    cfg = _cfg()
    return int(args.fn(cfg, args))


if __name__ == "__main__":
    raise SystemExit(main())
