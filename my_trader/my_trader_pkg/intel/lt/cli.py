"""长线股票池 CLI (SPEC 20260908 §7.3/§8): 人工维护入口.

子命令:
- scan/review/core/sector/watch-seed/promote  批单跑 (等价 run_batch, 供人工触发)
- hypothesis add/show                 逻辑假设人工录入 (EPS 三情景, 禁止自动预测)
- watch list / core list              池条目查看
- sign / approvals                    人工第二签登记 (REQ-L-011) / 审批留痕查询
- exit                                人工退出 (带再入冷却登记, 60 交易日)
- deploy-preview                      核心池建议名单可投性预检 (tradability 权威)

退出只适用 watch/core 两层 (primary 是周度初筛的文件产物, 无库条目),
且 --reason 必属 §8.3 受控枚举; 零行命中时诚实报错不写台账 (不假绿)。

`sign` 只落审批留痕 (lt_approvals), **绝不触达下单**: 第二签 = 转正的前置条件,
绑定的假设版本由 store.lt_hypothesis_version 唯一口径解析, 假设一经修订旧签即
失效; 无活跃假设 (或假设无版本指纹) 一律拒绝签署, 防「无依据的签」。

审计: 假设/退出/审批全程经 store 落盘留痕 (lt_hypotheses/lt_pool_entries/
lt_approvals/pool_admission_log/pool_reentry_log), actor 由环境变量/系统用户记录.
"""

from __future__ import annotations

import argparse
import datetime as _dt
import getpass
import json
import math
import sqlite3
import sys
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from my_trader_pkg.common.tz_utils import CN_TZ, cn_trading_day
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.intel.lt.pools import _EXIT_WITH_COOLDOWN, EXIT_REASONS, REENTRY_THEME
from my_trader_pkg.intel.lt.scoring import core_gate, three_multiplier, watch_gate
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.store_lt_hypothesis import lt_hypothesis_version

# 日历工具权威家 = my_trader_pkg.market.trading_session (st 审计 B07, 2026-09-12:
# 原先 lt 自带实现 + st 跨泳道 import lt.cli, 属依赖方向异味)。此处为**别名
# import**: ``lt.cli.add_trading_days`` 对既有调用方与测试保持可见 (禁同语义双实现)。
# 退役条件 (C-12, 2026-09-13): 本模块内部调用点 (cooldown 计算) 也改直连
# market.trading_session 后, 别名独立 PR 退役 —— 保留仅作兼容面, 非双实现。
# 顶层导入 = 原实现置于函数区需 noqa: E402, 直接推高 python_noqa 棘轮 (52>51)
# —— 移动不改语义, 顺手清债 (2026-09-12 补批)。
from my_trader_pkg.market.trading_session import add_trading_days

from my_trader_pkg.intel.lt.cli_parser import _parser

if TYPE_CHECKING:
    from my_trader_pkg.intel.store import IntelStore

# lt_pool_entries 真实存在的层 (primary 是周度初筛的**文件产物**
# lt_primary_YYYYMMDD.json, 库里永远没有 primary 行 —— 对它做 exit 是
# 零行空转, 2026-09-09 #4910 独立审计 P2)。
_EXIT_LAYERS = ("watch", "core")

# R2-03 诊断属性键 (唯一权威 = diagnostic_contract.diagnostic_fields 的键);
# 此处仅登记**键名**用于 CLI 顶层透出, 取值一律从产物取值, 不写字面量。
_DIAGNOSTIC_KEYS = (
    "valuation_kind",
    "engine_kind",
    "tradable_nav_available",
    "diagnostic_only",
    "nt_engine_run",
)


def _cfg(*, initialize: bool = True) -> Any:
    from my_trader_pkg.intel.config import IntelConfig

    cfg = IntelConfig.from_env()
    if initialize:
        cfg.ensure_dirs()
    return cfg


def _store(cfg: Any, *, read_only: bool = False) -> Any:
    from my_trader_pkg.intel.store import IntelStore

    if read_only:
        return IntelStore.open_read_only(cfg.db_path)
    return IntelStore(cfg.db_path)


def _actor() -> str:
    try:
        user = getpass.getuser()
    except Exception:
        user = "unknown"
    return f"{user}@{sys.platform}"


def _ymd(value: str) -> str:
    """argparse --date 格式闸: 非法日期走清晰用法错误 (exit 2), 不抛 traceback.

    空字符串必须直接放行 —— argparse 对**字符串 default** 也会跑一遍 type
    转换, 不放过空值会让 `--date` 缺省的每次调用在解析阶段就炸。
    """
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


def cmd_scan(cfg: Any, args: argparse.Namespace) -> int:
    current_day = business_day()
    day = _today(args) if getattr(args, "date", "") else current_day
    if day < current_day:
        _print_json(
            {
                "ok": False,
                "message": f"拒绝以日常扫描写入历史业务日 {day.isoformat()}，一致性核验请使用 recompute",
            }
        )
        return 1

    from my_trader_pkg.intel.lt.pools import run_lt_scan

    cfg.ensure_dirs()
    r = run_lt_scan(cfg, today=day)
    _print_json(r)
    return 0 if r["ok"] else 1


def cmd_sector(cfg: Any, args: argparse.Namespace) -> int:
    from my_trader_pkg.intel.lt.sectors import run_lt_sector

    r = run_lt_sector(cfg, today=_today(args))
    _print_json(r)
    return 0 if r["ok"] else 1


def cmd_review(cfg: Any, args: argparse.Namespace) -> int:
    from my_trader_pkg.intel.lt.review import run_lt_review

    r = run_lt_review(cfg, today=_today(args))
    _print_json(r)
    return 0 if r["ok"] else 1


def cmd_core(cfg: Any, args: argparse.Namespace) -> int:
    """盘后核心重组：硬闸要求显式行情包；历史日期一律拒绝（由历史回补入口承接）。"""
    from my_trader_pkg.intel.lt.market_input import load_lt_market_input_pack
    from my_trader_pkg.intel.lt.pools import run_lt_core

    if getattr(args, "date", ""):
        _print_json(
            {
                "ok": False,
                "degraded": True,
                "message": "lt_core 历史日期不可由 CLI 无包回放；必须经带行情包的历史回补入口",
            }
        )
        return 2
    path = str(getattr(args, "market_input_pack", "") or "")
    digest = str(getattr(args, "market_input_sha256", "") or "")
    if not path or not digest:
        _print_json(
            {
                "ok": False,
                "degraded": True,
                "message": "lt_core 盘后批必须显式提供 --market-input-pack 与 --market-input-sha256",
            }
        )
        return 2
    biz_date = _today(args)
    try:
        pack = load_lt_market_input_pack(
            path, expected_sha256=digest, business_day=biz_date, batch="lt_core"
        )
    except Exception as exc:
        _print_json(
            {
                "ok": False,
                "degraded": True,
                "message": f"lt_core 行情包读取/校验失败: {exc}",
            }
        )
        return 2
    r = run_lt_core(
        cfg,
        today=biz_date,
        market_input_pack=pack,
        require_market_input_pack=True,
    )
    _print_json(r)
    return 0 if r["ok"] else 1


def cmd_watch_seed(cfg: Any, args: argparse.Namespace) -> int:
    from my_trader_pkg.intel.lt.pools import seed_watch

    r = seed_watch(cfg, today=_today(args))
    _print_json(r)
    return 0 if r["ok"] else 1


def cmd_promote(cfg: Any, args: argparse.Namespace) -> int:
    """初筛候选晋级批 (primary → 六维快审 → watch 门槛 → 双签 → lt.watch)."""
    from my_trader_pkg.intel.lt.promotion import promote_primary_candidates

    r = promote_primary_candidates(cfg, today=_today(args), lookback_days=int(args.lookback_days))
    _print_json(r)
    return 0 if r["ok"] else 1


def cmd_sign(cfg: Any, args: argparse.Namespace) -> int:
    """人工第二签 (REQ-L-011): 只写审批留痕, 不触达下单, 不直接改池成员.

    转正由批消费本签: lt_promote 晋级 lt.watch / lt_core 过门槛后进核心建议;
    签绑定当前假设版本 —— 假设修订后旧签自动失效, 需重新签署。
    """
    from my_trader_pkg.intel.lt.promotion import (
        APPROVAL_DECISIONS,
        APPROVAL_STAGE_SECOND,
        PRIMARY_LOOKBACK_DAYS,
        candidate_scope,
    )
    from my_trader_pkg.intel.store import lt_hypothesis_version

    biz_date = _today(args)
    st = _store(cfg)
    try:
        code = str(args.code).strip().split(".")[0]
        if len(code) != 6 or not code.isdigit():
            print(f"code 非法 (须 6 位数字): {code!r}", file=sys.stderr)
            return 2
        if args.decision not in APPROVAL_DECISIONS:
            print(
                f"decision 非法: {args.decision!r} (受控枚举: {list(APPROVAL_DECISIONS)})",
                file=sys.stderr,
            )
            return 2
        signer = str(args.signer or "").strip()
        if not signer:
            print("signer 不能为空 (第二签须留真人署名)", file=sys.stderr)
            return 2
        if args.decision == "reject" and not str(args.note or "").strip():
            # reject 是撤回旧 approve 的生效动作 (LM-N16–N21 形态四), 原因必须留痕。
            print("reject 须在 --note 写明拒绝原因 (撤回留痕不可缺省)", file=sys.stderr)
            return 2
        scope = candidate_scope(cfg, st, biz_date, lookback_days=PRIMARY_LOOKBACK_DAYS)
        if code not in scope:
            # 签只对长线池域内标的开放, 防对无关代码刷签污染审批台账
            print(
                f"{code} 不在长线池可签域: 需为活跃 watch/core 条目或近 "
                f"{PRIMARY_LOOKBACK_DAYS} 日 lt.primary 入围候选 (未做任何变更)",
                file=sys.stderr,
            )
            return 3
        hypotheses = st.lt_hypotheses_list(code=code, status="active")
        hyp = hypotheses[-1] if hypotheses else None
        if hyp is None:
            print(
                f"{code} 无活跃逻辑假设: 第二签须绑定假设版本, 先 "
                f"`lt hypothesis add --code {code} --thesis ...` 登记逻辑",
                file=sys.stderr,
            )
            return 3
        version = lt_hypothesis_version(hyp)
        if not version:
            print(
                f"{code} 假设 {hyp.get('hypothesis_id')} 无版本指纹 "
                "(created_at/updated_at 均空), 拒绝签署",
                file=sys.stderr,
            )
            return 3
        before = len(st.lt_approvals_list(code=code, stage=APPROVAL_STAGE_SECOND))
        aid = st.lt_approval_add(
            code,
            hypothesis_id=str(hyp.get("hypothesis_id") or ""),
            hypothesis_version=version,
            stage=APPROVAL_STAGE_SECOND,
            decision=args.decision,
            signer=signer,
            layer=args.layer,
            note=args.note,
        )
        after = st.lt_approvals_list(code=code, stage=APPROVAL_STAGE_SECOND)
        print(
            f"第二签已登记: {code} decision={args.decision} signer={signer} "
            f"绑定假设 {hyp.get('hypothesis_id')}@{version} ({scope[code]})"
        )
        print(f"approval_id={aid}")
        if len(after) == before:
            print("(同假设版本/同决定/同署名人已签, 幂等未重复登记)")
        if args.decision == "approve":
            print("转正生效时点: 下一次 lt_promote 批晋级 lt.watch / lt_core 批过门槛后进核心建议")
        return 0
    finally:
        st.close()


def cmd_approvals(cfg: Any, args: argparse.Namespace) -> int:
    """审批留痕查询 (REQ-L-011 ③可查): 列签 + 当前第二签是否齐备且未失效."""
    from my_trader_pkg.intel.lt.promotion import APPROVAL_STAGES

    stage = args.stage or ""
    if stage and stage not in APPROVAL_STAGES:
        print(f"stage 非法: {stage!r} (受控枚举: {list(APPROVAL_STAGES)})", file=sys.stderr)
        return 2
    st = _store(cfg, read_only=True)
    try:
        code = str(args.code).strip().split(".")[0] if args.code else ""
        rows = st.lt_approvals_list(code=code or None, stage=stage or None)
        out: dict[str, Any] = {"approvals": rows}
        if code:
            hypotheses = st.lt_hypotheses_list(code=code, status="active")
            hyp = hypotheses[-1] if hypotheses else None
            hyp_id = str((hyp or {}).get("hypothesis_id") or "")
            out["code"] = code
            out["hypothesis_id"] = hyp_id
            status = (
                st.lt_second_signature_status(code, hyp_id)
                if hyp_id
                else {"state": "invalid", "ok": False}
            )
            out["second_signature_ok"] = bool(status["ok"])
            # 待人工冲突双方签署人/时间/版本随查询一起可见 (人工裁决沿用本查询面)。
            out["second_signature_status"] = status
        _print_json(out)
        return 0
    finally:
        st.close()


def cmd_hypothesis_add(cfg: Any, args: argparse.Namespace) -> int:
    st = _store(cfg)
    try:
        code = str(args.code).strip().split(".")[0]
        if len(code) != 6 or not code.isdigit():
            print(f"code 非法 (须 6 位数字): {code!r}", file=sys.stderr)
            return 2
        # 情景须有限、PE 与期限须为正 (与 mt 人工通道同口径; 负 EPS 属亏损合法不拦):
        # NaN 会被 sqlite 落成 NULL 静默丢情景, Inf 会让版本摘要 json.dumps 抛错。
        scenarios = [
            float(v)
            for v in (args.eps_bull, args.eps_neutral, args.eps_bear, args.pe_target, args.pe_bear)
            if v is not None
        ]
        if not all(math.isfinite(v) for v in scenarios):
            print("盈利情景及估值倍数须为有限数", file=sys.stderr)
            return 2
        if (
            any(float(v) <= 0 for v in (args.pe_target, args.pe_bear) if v is not None)
            or int(args.horizon_months) <= 0
        ):
            print("估值倍数及期限须为正数", file=sys.stderr)
            return 2
        hid = args.id or f"lt-{code}-{cn_trading_day():%Y%m%d}-{_actor().split('@')[0]}"
        # 假设写入与其人工台账同一事务（LM-V2-07）：台账失败时假设一并回滚，不留无留痕的假设。
        with st.publication_transaction():
            st.lt_hypothesis_upsert(
                hid,
                code,
                args.thesis,
                catalysts=[c for c in (args.catalyst or []) if c],
                falsify=[f for f in (args.falsify or []) if f],
                eps_bull=float(args.eps_bull) if args.eps_bull is not None else None,
                eps_neutral=float(args.eps_neutral) if args.eps_neutral is not None else None,
                eps_bear=float(args.eps_bear) if args.eps_bear is not None else None,
                pe_target=float(args.pe_target) if args.pe_target is not None else None,
                pe_bear=float(args.pe_bear) if args.pe_bear is not None else None,
                horizon_months=int(args.horizon_months),
            )
            st.log_admissions(
                [
                    (
                        cn_trading_day().isoformat(),
                        "lt_hypothesis",
                        code,
                        "admitted",
                        "manual_upsert",
                        json.dumps(
                            {"hypothesis_id": hid, "actor": _actor()},
                            ensure_ascii=False,
                            allow_nan=False,
                        ),
                    )
                ]
            )
        hyp = st.lt_hypothesis_get(hid)
        if hyp is not None:
            # 门槛预检口径 (2026-09-09 #4910 独立审计 P2): core_gate/watch_gate
            # 比的是**三乘数涨幅百分数** (中性 ≥100% / 悲观 ≥-35% / 观察 ≥60%),
            # 原实现直接把 eps_neutral/eps_bear (每股元) 当百分数传进去 ——
            # EPS 几乎永远 <100, 于是任何假设都被判 upside_below_threshold,
            # 人工录入看到的预检结论恒错且无信息量。先算三乘数再判。
            score = st.lt_latest_score(code)
            price = (score or {}).get("payload", {}).get("price") if score else None
            upside = three_multiplier(
                eps_bull=hyp.get("eps_bull"),
                eps_neutral=hyp.get("eps_neutral"),
                eps_bear=hyp.get("eps_bear"),
                pe_target=hyp.get("pe_target"),
                pe_bear=hyp.get("pe_bear"),
                price=price,
            )
            gate = core_gate(cfg, upside.get("neutral"), upside.get("bear"))
            wgate = watch_gate(cfg, upside.get("neutral"))
            print(f"假设已登记: {hid}")
            if price is None:
                # 无现价无法算三乘数 —— 诚实告知而不是拿 None 冒充门槛结论
                print(
                    "门槛预检: 无可用现价 (lt_scores 未覆盖该标或 payload 缺 price), "
                    "三乘数无法计算 —— 待 lt_scan 评分后重跑预检"
                )
            else:
                print(
                    f"门槛预检 (现价 {price}): 中性 {upside.get('neutral')}% / "
                    f"悲观 {upside.get('bear')}% → 核心池 {gate[1]} | 观察池 {wgate[1]}"
                )
        _print_json(hyp)
        return 0
    finally:
        st.close()


def cmd_hypothesis_show(cfg: Any, args: argparse.Namespace) -> int:
    st = _store(cfg, read_only=True)
    try:
        if args.id:
            _print_json(st.lt_hypothesis_get(args.id))
        elif args.code:
            _print_json(st.lt_hypotheses_list(code=str(args.code).strip().split(".")[0]))
        else:
            _print_json(st.lt_hypotheses_list())
        return 0
    finally:
        st.close()


def _record_mt_hypothesis(
    store: IntelStore,
    hypothesis: dict[str, Any],
    receipt: dict[str, Any],
    *,
    action: str,
    actor: str,
    day: _dt.date,
) -> dict[str, Any]:
    hypothesis_id = hypothesis["hypothesis_id"]
    payload = {**receipt, "hypothesis_id": hypothesis_id, "deployable": False}
    payload["registered_by" if action == "draft" else "signed_by"] = actor
    if action == "sign":
        payload["signed_on"] = day.isoformat()
    # 每次修订有独立假设标识，凭据自然键互不覆盖。
    store.log_admissions(
        [
            (
                day.isoformat(),
                "mt_hypothesis",
                hypothesis["code"],
                f"{action}:{hypothesis_id}",
                f"manual_{action}",
                json.dumps(payload, ensure_ascii=False, allow_nan=False),
            )
        ],
        _commit=False,
    )
    return {**hypothesis, **payload}


def _register_mt_draft(
    store: IntelStore, args: argparse.Namespace, *, actor: str, day: _dt.date
) -> dict[str, Any]:
    code = args.code.strip().split(".")[0]
    thesis = args.thesis.strip()
    evidence = [item.strip() for item in args.evidence if item.strip()]
    falsify = [item.strip() for item in args.falsify if item.strip()]
    if len(code) != 6 or not code.isascii() or not code.isdigit():
        raise ValueError("股票代码须为六位数字")
    if not thesis or not evidence or not falsify:
        raise ValueError("须填写研究逻辑、证伪条件和可复核来源")
    scenarios = (args.eps_bull, args.eps_neutral, args.eps_bear, args.pe_target, args.pe_bear)
    if not all(math.isfinite(value) for value in scenarios):
        raise ValueError("盈利情景及估值倍数须为有限数")
    if min(args.pe_target, args.pe_bear, args.horizon_months) <= 0:
        raise ValueError("估值倍数及期限须为正数")
    hypothesis_id = f"{store.MT_MANUAL_HYPOTHESIS_PREFIX}{uuid4().hex}"
    with store.mt_publication_transaction():
        previous = store.mt_hypothesis_receipt(code, "sign:%", as_of=day)
        store.mt_hypothesis_upsert(
            hypothesis_id,
            code,
            thesis,
            catalysts=[item.strip() for item in args.catalyst if item.strip()],
            falsify=falsify,
            eps_bull=args.eps_bull,
            eps_neutral=args.eps_neutral,
            eps_bear=args.eps_bear,
            pe_target=args.pe_target,
            pe_bear=args.pe_bear,
            horizon_months=args.horizon_months,
            status="draft",
            _commit=False,
        )
        hypothesis = store.mt_hypothesis_get(hypothesis_id)
        if hypothesis is None:
            raise RuntimeError("未能回读已登记假设")
        receipt = {
            "evidence": evidence,
            "version": lt_hypothesis_version(hypothesis),
            "supersedes": previous["hypothesis_id"] if previous else None,
        }
        return _record_mt_hypothesis(
            store, hypothesis, receipt, action="draft", actor=actor, day=day
        )


def _sign_mt_draft(
    store: IntelStore, hypothesis_id: str, *, actor: str, day: _dt.date
) -> dict[str, Any]:
    with store.mt_publication_transaction():
        hypothesis = store.mt_hypothesis_get(hypothesis_id)
        if hypothesis is None or not hypothesis_id.startswith(store.MT_MANUAL_HYPOTHESIS_PREFIX):
            raise ValueError("没有可核验的人工登记草稿")
        code = hypothesis["code"]
        signed = store.mt_hypothesis_receipt(code, f"sign:{hypothesis_id}", as_of=day)
        if signed is not None:
            return {**signed["hypothesis"], **signed, "status": hypothesis["status"]}
        receipt = store.mt_hypothesis_receipt(code, f"draft:{hypothesis_id}", as_of=day)
        if (
            hypothesis["status"] != "draft"
            or receipt is None
            or not receipt["evidence"]
            or receipt["version"] != lt_hypothesis_version(hypothesis)
        ):
            raise ValueError("没有可核验的人工登记草稿")
        previous = store.mt_hypothesis_receipt(code, "sign:%", as_of=day)
        if receipt["supersedes"] != (previous["hypothesis_id"] if previous else None):
            raise ValueError("登记后该股票已签认其他版本，请按当前证据重新登记")
        store.mt_hypothesis_set_status(hypothesis_id, "active", _commit=False)
        return _record_mt_hypothesis(
            store,
            {**hypothesis, "status": "active"},
            {**receipt, "hypothesis": hypothesis},
            action="sign",
            actor=actor,
            day=day,
        )


def cmd_mt_hypothesis(cfg: Any, args: argparse.Namespace) -> int:
    actor = _actor()
    if actor.startswith("unknown@"):
        print("无法确认研究负责人身份", file=sys.stderr)
        return 2
    st = _store(cfg)
    try:
        day = cn_trading_day()
        if args.hcmd == "mt-add":
            result = _register_mt_draft(st, args, actor=actor, day=day)
        else:
            result = _sign_mt_draft(st, args.id, actor=actor, day=day)
        _print_json(result)
        return 0
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    finally:
        st.close()


def cmd_show_pool(cfg: Any, args: argparse.Namespace) -> int:
    """show --layer watch|core: 池条目 (watch 附假设摘要)."""
    st = _store(cfg, read_only=True)
    try:
        entries = st.lt_pool_entries(layer=args.layer, active_only=True)
        if args.code:
            code = str(args.code).strip().split(".")[0]
            entries = [e for e in entries if e["code"] == code]
        if args.layer == "watch":
            rows = []
            for e in entries:
                hyp = st.lt_hypothesis_get(e["hypothesis_id"]) if e.get("hypothesis_id") else None
                rows.append(
                    {
                        "code": e["code"],
                        "name": (e.get("payload") or {}).get("name", ""),
                        "sector_id": (e.get("payload") or {}).get("sector_id", ""),
                        "observe_only": (e.get("payload") or {}).get("observe_only", True),
                        "next_review": e["next_review"],
                        "eps_neutral": hyp.get("eps_neutral") if hyp else None,
                        "eps_bear": hyp.get("eps_bear") if hyp else None,
                        "pe_target": hyp.get("pe_target") if hyp else None,
                        "pe_bear": hyp.get("pe_bear") if hyp else None,
                        "hypothesis_id": e.get("hypothesis_id"),
                    }
                )
            _print_json(rows)
        else:
            _print_json(entries)
        return 0
    finally:
        st.close()


def cmd_exit(cfg: Any, args: argparse.Namespace) -> int:
    st = _store(cfg)
    try:
        code = str(args.code).strip().split(".")[0]
        layer = args.layer
        if layer not in _EXIT_LAYERS:
            print(
                f"layer 非法: {layer!r} (可退层仅 {_EXIT_LAYERS}; "
                "lt.primary 是周度初筛文件产物, 无库条目可退)",
                file=sys.stderr,
            )
            return 2
        reason = args.reason
        # 退出理由是受控枚举 (§8.3): 自由文本拼错会静默跳过冷却登记
        if reason not in EXIT_REASONS:
            print(
                f"reason 非法: {reason!r} (受控枚举: {sorted(EXIT_REASONS)})",
                file=sys.stderr,
            )
            return 2
        now_iso = _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(timespec="seconds")
        # 退池、再入冷却与准入台账同一事务：任一步失败整体回滚，旧态保留、原命令可重试
        # （LM-V2-07；原先三笔各自提交，冷却写失败会留下已退池却无冷却和退出账的残缺状态）。
        with st.publication_transaction():
            hit = st.lt_pool_exit(code, layer, reason, exited_at=now_iso)
            if not hit:
                # 零行受影响 → 诚实报错 (2026-09-09 #4910 独立审计 P2): 原实现
                # 无论是否命中都打印「已退出」并返回 0 = 假绿, 还会往准入
                # 台账写 rejected、对从未入池的标的登记 60 交易日冷却。
                print(
                    f"lt.{layer} 无此活跃条目: {code} (未做任何变更, 不写台账/不登冷却)",
                    file=sys.stderr,
                )
                return 3
            if reason in _EXIT_WITH_COOLDOWN:
                reenterable = add_trading_days(cn_trading_day(), cfg.lt_cooldown_trading_days)
                st.record_reentry(
                    code,
                    theme_id=REENTRY_THEME,
                    exit_reason=reason,
                    exited_at=now_iso,
                    reenterable_at=reenterable.isoformat(),
                )
            st.log_admissions(
                [
                    (
                        cn_trading_day().isoformat(),
                        f"lt_{layer}",
                        code,
                        "rejected",
                        reason,
                        json.dumps({"actor": _actor()}, ensure_ascii=False, allow_nan=False),
                    )
                ]
            )
        print(f"已退出 lt.{layer}: {code} (reason={reason})")
        return 0
    finally:
        st.close()


def cmd_deploy_preview(cfg: Any, args: argparse.Namespace) -> int:
    """核心池建议名单可投性预检 (tradability 权威单实现; 只出报告不部署)."""
    from my_trader_pkg.intel.tradability import check_entry

    biz_date = _today(args)
    st = _store(cfg, read_only=True)
    try:
        rows = []
        for e in st.lt_pool_entries(layer="core", active_only=True):
            verdict = check_entry(cfg, e["code"], biz_date, store=st)
            rows.append(
                {
                    "code": e["code"],
                    "tradable": not verdict.banned,
                    "reasons": list(verdict.reasons),
                    "skipped": list(verdict.skipped),
                }
            )
        _print_json(rows)
        return 0
    finally:
        st.close()


def cmd_validate(cfg: Any, args: argparse.Namespace) -> int:
    """lt_validate 单跑 (与 run_batch --batch lt_validate 同一实现)."""
    from my_trader_pkg.intel.lt.validate import run_lt_validate

    r = run_lt_validate(cfg, today=_today(args))
    _print_json(r)
    return 0 if r["ok"] else 1


def _bridge_window(all_days: list[str]) -> tuple[_dt.date, _dt.date]:
    """撮合桥行情装载窗口 (首末信号日定界).

    首界 -5 自然日覆盖 entry 的 prev_close; 末界须覆盖桥事件循环终点
    entry+10 交易日 (含跌停顺延): 10 交易日常态 ≈14 自然日、跨春节可达
    ~20 自然日 —— 旧值 +12 自然日小于循环终点, 末端信号队的顺延/强平退出
    被系统性误分类 insufficient_bars (本机数据在也被判数据到头, 2026-09-15
    增量审计 IB-3)。取 +25 自然日富余覆盖。
    """
    start_day = _dt.date.fromisoformat(all_days[0]) - _dt.timedelta(days=5)
    end_day = _dt.date.fromisoformat(all_days[-1]) + _dt.timedelta(days=25)
    return start_day, end_day


def _matching_bridge(cfg: Any, series: dict[str, Any]) -> tuple[dict[str, Any] | None, str | None]:
    """撮合桥输入装载 (B5 #12): 成员行情 bars + 决策日 universe 截面 → bridge_lt_matching.

    行情主口径 xtdata 1d (回测总装 SPEC D-1, ``universe.load_daily_bars``);
    universe 截面 = ``universe_snapshots`` 决策日 PIT (adv_20d/name)。
    任何数据缺块返回 (None, reason) —— 撮合桥数据缺失不炸收益桥, 原因显式上抛。
    """
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
    from my_trader_pkg.intel.lt.matching_bridge import bridge_lt_matching
    from my_trader_pkg.intel.lt.pit_series import LAYERS, lt_pit_investable_members
    from my_trader_pkg.intel.lt.returns_bridge import _lazy_xtdata
    from my_trader_pkg.intel.universe import load_daily_bars

    need: dict[str, set[str]] = {}
    for layer in LAYERS:
        for day_text in (series.get("layers") or {}).get(layer) or {}:
            day = _dt.date.fromisoformat(day_text)
            codes = lt_pit_investable_members(series, day, layer)
            if codes:
                need.setdefault(day_text, set()).update(codes)
    if not need:
        return None, "序列无可投成员 (各层信号日均为空)"
    all_days = sorted(need)
    start_day, end_day = _bridge_window(all_days)
    sym_of: dict[str, str] = {}
    for code in sorted({c for s in need.values() for c in s}):
        sym = route_plain_to_xt_symbol(code)
        if sym:
            sym_of[code] = sym
    if not sym_of:
        return None, "成员代码路由失败 (route_plain_to_xt_symbol 全空)"
    try:
        xtdata = _lazy_xtdata()
    except Exception as exc:
        return None, f"xtquant 不可用: {exc!r}"
    # fill_data=False (2026-09-15 增量审计 IB-1): 桥的停牌/地平线模型依赖
    # 「期望日无 bar」; 缺省 True 会给停牌/陈旧成员铺前向填充合成平价 bar,
    # 合成 bar 上照常成交 = 编造交易 (同根因 lt/factors 装载路径已于
    # 2026-09-12 改 False, 本消费方漏跟)。
    bars_sym = load_daily_bars(xtdata, list(sym_of.values()), start_day, end_day, fill_data=False)
    if not bars_sym:
        return None, "xtdata 1d 行情为空 (本机数据目录无覆盖?)"
    bars_by_code = {code: bars_sym[sym] for code, sym in sym_of.items() if sym in bars_sym}
    st = _store(cfg)
    day_rows: dict[str, dict[str, dict[str, Any]]] = {}
    try:
        # 覆盖 entry/exit 全窗口日历日: 撮合桥逐日取 PIT is_st/name/adv (档位
        # 5 日持有期内变动建模; universe 缺日空 dict 由桥侧回退决策日 name)
        day_cursor = start_day
        while day_cursor <= end_day:
            rows: dict[str, dict[str, Any]] = {}
            for r in st.universe_rows(day_cursor):
                rows[str(r.get("code") or "")] = {
                    "adv_20d": r.get("adv_20d"),
                    "name": str(r.get("name") or ""),
                    "is_st": int(r.get("is_st") or 0),
                }
            day_rows[day_cursor.isoformat()] = rows
            day_cursor += _dt.timedelta(days=1)
    finally:
        st.close()
    try:
        return bridge_lt_matching(cfg, series, bars_by_code=bars_by_code, day_rows=day_rows), None
    except Exception as exc:
        return None, f"撮合桥执行失败: {exc!r}"


def cmd_pit(cfg: Any, args: argparse.Namespace) -> int:
    """独立 lt PIT 序列重建 + 收益桥 (REQ-L-017; 只读数据面, 不写池状态)."""
    from my_trader_pkg.intel.lt.pit_series import bridge_lt_returns, rebuild_lt_pit

    start = args.start
    end = args.end or _today(args).isoformat()
    series = rebuild_lt_pit(cfg, start, end)
    bridge = bridge_lt_returns(cfg, series)
    matching, matching_error = _matching_bridge(cfg, series)
    # 诊断属性透出 (R2-03): 撮合桥产物**非 NT** 产出 (engine_kind=not_applicable /
    # tradable_nav_available=False / diagnostic_only=True / nt_engine_run=False),
    # 此处按契约常量提升到 CLI 顶层, 使脚本化消费者能**机器判读权威口径**,
    # 无需展开 matching 全量。字段唯一来源 = diagnostic_contract。
    diagnostics = {key: (matching or {}).get(key) for key in _DIAGNOSTIC_KEYS}
    _print_json(
        {
            "series_path": series.get("path"),
            "series_stats": series.get("stats"),
            "series_payload_hash": series.get("payload_hash"),
            "bridge": {k: v for k, v in bridge.items() if k not in ("layers", "nav")},
            "matching": matching,
            "matching_error": matching_error,
            # 顶层口径判读区: 诊断对照口径 (非可交易净值)
            **diagnostics,
        }
    )
    # rc 同时反映撮合桥 (2026-09-15 增量审计 IB-9): 桥整段缺失 (matching is None)
    # 时 rc=1, 避免脚本化消费把「未产出」当成功 (失败详情见 JSON 的
    # matching/matching_error 字段)。**注**: 撮合桥产物为**诊断对照口径**
    # (engine_kind=not_applicable, 自建日历事件循环非 NT BacktestEngine.run()),
    # **不是**可交易净值权威口径 —— rc=0 仅表示诊断产物已产出, 不代表可交易净值可用。
    return 0 if (series.get("ok", True) and matching is not None) else 1


def cmd_coverage(cfg: Any, args: argparse.Namespace) -> int:
    """输出财务覆盖报告，达到覆盖阈值时返回零 (REQ-L-005)。"""
    from my_trader_pkg.intel.lt.data_probe import finance_coverage_probe

    r = finance_coverage_probe(cfg, _today(args), sample_n=args.sample_n)
    _print_json({k: v for k, v in r.items() if k != "report"})
    return 0 if r["ok"] and r["stats"]["conclusion"] == "ok" else 1


def cmd_recompute(cfg: Any, args: argparse.Namespace) -> int:
    """历史业务日重算一致性 (REQ-L-006; 真实重跑 lt_scan, 耗时随可投域规模)."""
    from my_trader_pkg.intel.lt.data_probe import recompute_consistency_check

    dates = None
    if args.dates:
        dates = [
            _dt.datetime.strptime(_ymd(x.strip()), "%Y%m%d").replace(tzinfo=CN_TZ).date()
            for x in args.dates.split(",")
            if x.strip()
        ]
    r = recompute_consistency_check(cfg, dates, runs=args.runs)
    _print_json({k: v for k, v in r.items() if k != "report"} | {"items": r["report"]["items"]})
    return 0 if r["report"]["conclusion"] == "consistent" else 1


def cmd_catalyst(cfg: Any, args: argparse.Namespace) -> int:
    """主链事件→催化日历/证伪提醒 (REQ-L-031)."""
    from my_trader_pkg.intel.lt.catalyst_calendar import build_catalyst_calendar

    r = build_catalyst_calendar(cfg, _today(args), window_days=args.window_days)
    _print_json({k: v for k, v in r.items() if k != "report"})
    return 0 if r["ok"] else 1


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if args.fn in (cmd_approvals, cmd_hypothesis_show, cmd_show_pool, cmd_deploy_preview):
        cfg = _cfg(initialize=False)
        try:
            return int(args.fn(cfg, args))
        except (OSError, sqlite3.Error) as exc:
            print(f"只读查询失败: {exc}", file=sys.stderr)
            return 1
    cfg = _cfg(initialize=False) if args.fn in (cmd_scan, cmd_recompute) else _cfg()
    return int(args.fn(cfg, args))


if __name__ == "__main__":
    raise SystemExit(main())
