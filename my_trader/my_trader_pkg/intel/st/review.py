"""短线池深度研究批 (SPEC 20260909 v1.1 §5.3/§8.1, P4).

对当日 st.scan 评分头部候选跑 DSH 六维快审 (st_review 口径, 六维 = 受益
纯度/排雷/技术位置/情绪/龙头梯队/席位资金): 复用高级池证据包模式, 零工具
调用单次批量判定, 输出 {code: {fit, score, reason, dims}}; LLM 不可用/解析
失败 → failed=True 诚实降级 (与 lt/mt_review 同纪律).

双签语义 (§5.3/§8.1): 本批 DSH 快审 fit=True 仅为第一签, st.watch 层不转
st.core; 第二签 (人工审批) 由 P5 st_core 盘前批承载。fit 者 upsert
st.watch + st_hypotheses (thesis=快审 reason, falsify=分型四闸机械映射,
catalysts 留 P5 事件接线)。

候选来源 = 当日 st_scores (st.scan 评分, 总分截断上限); §11 样例名单不入
watch (SPEC §14-7 裁决: 仅作 P2 影子期演示样本)。

产物: st_dir/reviews/st_review_YYYYMMDD.json + st_pool_entries watch 回写
(payload.reviewed_at/review_fit) + st_hypotheses + 准入留痕 (pool_layer=
st_watch)。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import sqlite3
from contextlib import ExitStack, nullcontext
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.intel.high_pool import load_preset
from my_trader_pkg.intel.pool_read_contract import PoolContractError, read_close_scan_artifact
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.st.pool_artifacts import (
    payload_hash,
    st_pool_file_path,
    st_scan_publication_lock,
)

logger = logging.getLogger("intel.st.review")

_PRESET = "st_review.md"
_ROLE_NAME = "短线六维深度研究官"
_TEMPERATURE = 0.0
_SCAN_INPUT_ERRORS = (OSError, ValueError, KeyError, TypeError, OverflowError, sqlite3.Error)
type _ScanInputs = tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]
#: 环境闸退潮档 (§6.4 一票否决) —— 五档共享家（E-8）薄引用，保留私有别名供本模块消费
from my_trader_pkg.intel.pool_enums import STAGE_RECEDE as _STAGE_RECEDE

_INSTRUCTION = (
    '输出 {"verdicts":[{"code","fit":true|false,"score":0.0-1.0,'
    '"dims":{"purity":0-1,"landmine":0-1,"technical":0-1,"sentiment":0-1,'
    '"leader":0-1,"capital":0-1},"reason":"≤60字"}]} —— 逐只判定 3~20 交易日'
    "短线超额逻辑适配性; 证据不足的维度保守给低分并在 reason 注明, 禁止编造; "
    "退潮档/监管命中/低吸族标定前/分型不可判一律不直接 fit."
)

# 分型 → 四闸证伪条件机械映射 (§8.3; 双签第一签自动登记, 第二签人工可改)
_FALSIFY_BY_PLAY = {
    "首板族": [
        "T+1 买入日收盘未封板 → T+2 开盘离场 (隔日闸)",
        "盘中破首板启动价 → T+2 开盘清仓 (破位闸)",
    ],
    "接力族": [
        "晋级失败日收盘未回封 → 次日开盘走 (隔日闸)",
        "断板日减仓 (破位闸)",
    ],
    "低吸族": [
        "收盘跌破低吸日低点 -2% → 次日开盘失效离场 (破位闸)",
        "买入起 3 日不反弹走人 (时间闸)",
    ],
    "启动族": [
        "启动日收盘未封板 → 次日开盘走人 (隔日闸)",
        "风向标转弱即走 (逻辑闸)",
    ],
    "骑乘族": [
        "浮盈 >30% 后自高点回撤 15% → 无条件降档 ≥50% (回撤铁律)",
        "断板日收盘未回封 → 清仓 (破位闸)",
        "监管信号 → 无条件清仓 (逻辑闸最高优先)",
    ],
}


def _evidence_id(code: str) -> str:
    return f"call_rule_st_review_{code.split('.')[0]}"


def _adm_reason(
    *,
    reg_hit: bool,
    env_recede: bool,
    cooldown: bool,
    play_type: str,
    fit: bool,
    one_to_two_gated: bool = False,
) -> str:
    """准入/淘汰留痕原因 (机械优先级): 监管逻辑闸 (§8.3) > 环境闸退潮档 (§6.4) >

    冷却再入闸 (§8.2) > 低吸观察 (P3 标定前) > 分型不可判 > 一进二闸 (§3.2,
    2026-09-12 裁决) > 快审不适配。

    **只对「快审已产出结论」的候选调用** —— 失败 (LLM 未产出) 候选一律不写
    准入台账, 故无 ``review_failed`` 分支 (2026-09-11 B03 审计 P2 修复, 理由见
    ``run_st_review`` 内注释)。
    """
    if reg_hit:
        return "regulatory_hit"
    if env_recede:
        return "env_retreat"
    if cooldown:
        return "cooldown"
    if play_type == "低吸族":
        return "low_pull_observe"
    if play_type == "":
        return "play_type_unknown"
    if one_to_two_gated and play_type == "首板族":
        return "one_to_two_gate"
    return "" if fit else "review_misfit"


def _coerce_score(raw: Any) -> float:
    """LLM score 字段健壮转 float: 非数值 → 0.0 诚实降级, 不炸批 (mt 同款)."""
    try:
        return float(raw or 0.0)
    except (TypeError, ValueError):
        return 0.0


def gate_first_sign(
    verdict: dict[str, Any] | None,
    *,
    reg_hit: bool,
    env_recede: bool,
    cooldown: bool,
    play_type: str,
    one_to_two: float | None,
    one_to_two_floor: float,
) -> tuple[bool, float, dict[str, Any], str]:
    """首签机械闸唯一实现：快审结论 → (fit, score, dims, reason)。

    生产 ``run_st_review`` 与一次性事后补评 ``st.posthoc_review`` 共用，禁止另写第二份。
    优先级同 ``_adm_reason``：监管逻辑闸 (§8.3) > 环境闸退潮档 (§6.4) > 冷却再入闸
    (§8.2) > 低吸观察 > 分型不可判 > 一进二闸 (§3.2) > 快审结论。
    ``verdict is None`` = 快审未产出，诚实降级为 fit=False / score=0。
    """
    if verdict is None:
        return False, 0.0, {}, "LLM 未产出, 诚实降级"
    score = _coerce_score(verdict.get("score"))
    raw_dims = verdict.get("dims")
    dims = raw_dims if isinstance(raw_dims, dict) else {}
    if reg_hit:
        # 监管信号命中 → 逻辑闸无条件否决 (§8.3 regulatory)
        return False, score, dims, "监管/减持解禁信号命中, 逻辑闸否决 (§8.3)"
    if env_recede:
        # 退潮档 → 环境闸一票否决 (§6.4, 与监管/低吸/空分型同机械层)
        return False, score, dims, "退潮档环境闸否决, 新开仓关闭 (§6.4)"
    if cooldown:
        # 冷却再入闸 (§8.2): 断板/破位/回撤退出后 5 交易日内不再入池
        return False, score, dims, "冷却再入未满 (断板/破位/回撤退出 5 交易日, §8.2)"
    if play_type == "低吸族":
        # 低吸族 P3 标定前按观察候选, 不直接 fit (§6.2/§12 P2)
        return False, score, dims, "低吸族标定前观察候选, 不直接 fit (§12 P2)"
    if play_type == "":
        # 分型不可判 → 不直接 fit, 强制人工研判
        return False, score, dims, "分型机械不可判, 强制人工研判"
    if one_to_two is not None and one_to_two * 100.0 < one_to_two_floor and play_type == "首板族":
        # §3.2 一进二闸 (2026-09-12 裁决 §1.2): 一进二 <10% = 首板潮无效,
        # 首板族当日不开新仓 (闸位 = 第一签准入层, 新仓创建点); 在册旧仓
        # 不受影响 (退出由四闸扫描承接)。
        return (
            False,
            score,
            dims,
            f"一进二 {one_to_two * 100.0:.1f}% < {one_to_two_floor:g}% 首板族当日不开新仓 (§3.2)",
        )
    return bool(verdict.get("fit")), score, dims, str(verdict.get("reason") or "")


def candidate_pack(score_row: dict[str, Any], reg_kinds: list[str]) -> str:
    """候选证据包公共入口（事后补评复用；不含任何日期字段）。"""
    return _candidate_pack(score_row, None, reg_kinds)


def review_verdicts(
    packs: list[str], *, llm_call_fn: Callable[..., str] | None, timeout: float
) -> dict[str, dict[str, Any]]:
    """快审调用公共入口（事后补评复用生产同一提示词与解析壳）。"""
    return _call_review(packs, llm_call_fn=llm_call_fn, timeout=timeout)


def _candidate_pack(
    score_row: dict[str, Any], hyp: dict[str, Any] | None, reg_kinds: list[str]
) -> str:
    """候选证据包 (六维快审输入): 五维评分/分型/三段标注/监管信号/封板因子."""
    payload = score_row.get("payload") or {}
    parts: list[str] = [
        f"{score_row['code']}",
        f"五维总分 {float(score_row.get('total_score') or 0):.1f} 分型 {score_row.get('play_type') or '不可判'}",
    ]
    if hyp is not None:
        parts.append(f"逻辑: {str(hyp.get('thesis') or '')[:120]}")
    dims = payload.get("dims") or {}
    if dims:
        parts.append(
            "维度分: " + ", ".join(f"{k}={v:.0f}" for k, v in sorted(dims.items()) if v is not None)
        )
    if payload.get("missing"):
        parts.append(f"缺失维: {payload.get('missing')}")
    if reg_kinds:
        parts.append("监管信号: " + "; ".join(reg_kinds[:3]))
    return " | ".join(parts)


def _call_review(
    packs: list[str],
    *,
    llm_call_fn: Callable[..., str] | None,
    timeout: float,
) -> dict[str, dict[str, Any]]:
    """快审薄壳 → intel.review_common.call_review (C-09, 2026-09-13 收敛).

    本函数保留旧签名 (调用方/测试 monkeypatch 不迁移), 只传 st 泳道常量.
    """
    from my_trader_pkg.intel.review_common import call_review

    return call_review(
        packs,
        llm_call_fn=llm_call_fn,
        timeout=timeout,
        preset_text=load_preset(_PRESET),
        system_intro=(
            "短线深度研究快审 (盘后, 无时限压力): 零工具调用, "
            "只基于下方候选证据包逐只输出六维判定; 证据不足如实保守, 禁止编造。"
        ),
        instruction=_INSTRUCTION,
        role_name=_ROLE_NAME,
        temperature=_TEMPERATURE,
    )


def watch_review_advances(biz_date: _dt.date) -> bool:
    """watch 日频重排是否应在该日推进（审计 W4-D8-1，2026-09-15）。

    lapse 计的是「连续落出**交易日**」而非批运行次数 —— 排期只认 MON-FRI 且批内
    无交易日闸，节假日与同日重跑都会虚增计数，达阈值即整池 seasonal_review 误杀。
    交易日历不可用 → 返回 True（fail-open，与 ``st/pools.py`` 同日历调用同纪律，
    绝不比现状更 fail-closed）。
    """
    from my_trader_pkg.market.trading_session import is_trading_day

    try:
        return is_trading_day(_dt.datetime.combine(biz_date, _dt.time(10)))
    except Exception:  # pragma: no cover - 日历不可用: 保持旧行为
        return True


def _read_scan_inputs(cfg: Any, store: Any, day: _dt.date) -> _ScanInputs:
    """核对评审实际消费的资料与同日提交的扫描结论。"""
    key = day.isoformat()
    env = store.st_env_by_date(key)
    score_rows = [row for row in store.st_scores_rows(day) if row.get("total_score") is not None]
    regulatory = store.st_signals_by_biz(key, signal_type="regulatory", parse_payload=False)
    payload, proof = read_close_scan_artifact(
        st_pool_file_path(cfg, "st.scan", day), day, env, payload_hash
    )
    # 扫描先写环境，再替换评分/信号，最后发布文件。读完再核环境，不能拼接重跑前后资料。
    if store.st_env_by_date(key) != env:
        raise PoolContractError("读取期间短线扫描版本已变更")
    meta = payload.get("meta", {})
    if not isinstance(meta, dict) or meta.get("daily_market_input") != env["payload"].get(
        "daily_market_input"
    ):
        raise PoolContractError("扫描产物与环境使用的日线输入身份不一致")

    expected = {}
    for entry in payload["entries"]:
        scan = entry["reviews"]["st_scan"]
        if scan["score"] is None:
            continue  # 未评分的观察条目在扫描文件中留痕，不写入评审候选评分表。
        code = entry["code"]
        if code in expected:
            raise PoolContractError("扫描产物的评分候选重复")
        expected[code] = (scan["score"], scan["play_type"], scan["dims"], scan["missing"])
    actual = {}
    for row in score_rows:
        score_payload = row["payload"]
        if not isinstance(score_payload, dict):
            raise PoolContractError("库内候选评分载荷非法")
        actual[row["code"]] = (
            row["total_score"],
            row["play_type"],
            score_payload.get("dims"),
            score_payload.get("missing"),
        )
    if actual != expected:
        raise PoolContractError("库内候选评分与同日扫描产物不一致")
    return env, score_rows, regulatory, proof


def _blocked_review(day: _dt.date, reason: str) -> dict[str, Any]:
    return {
        "ok": False,
        "degraded": True,
        "message": f"st_review {day}: {reason}",
        "stats": {"biz_date": day.isoformat(), "scan_error": reason},
    }


def st_review_failure_path(cfg: Any, day: _dt.date) -> Path:
    """与首签结论分开存放的同日评审故障收据。"""
    return cfg.st_dir / "reviews" / f"st_review_failure_{day:%Y%m%d}.json"


def _record_review_failure(
    path: Path,
    day: _dt.date,
    scan: dict[str, Any],
    reason: str,
    candidates_n: int,
    *,
    credentials_unavailable: bool,
) -> dict[str, Any]:
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_json(path, {"scan": scan, "reason": reason})
    logger.error("st_review %s：%s，暂停新增准入与部署", day, reason)
    return {
        "ok": not credentials_unavailable,
        "degraded": True,
        "message": f"st_review {day}：{reason}",
        "stats": {
            "scan": scan,
            "candidates_n": candidates_n,
            "fit_n": 0,
            "failed_n": candidates_n,
            "cooldown_n": 0,
            "llm_used": False,
            "review_unavailable": True,
            "path": str(path),
        },
    }


def _carry_over_window_open(day: _dt.date, moment: _dt.datetime) -> bool:
    """业务日 D 的跨零点正常生产窗口是否仍然开放（防御式复核）。

    2026-11-27 23:11 / 2026-11-30 用户裁决（``pool_contract.md``「生成时点与『正常生产』
    口径」）：D 的产物在 ``next_trading_day(D)`` 09:15 前完成落盘即属正常生产，跨零点
    运行仍以 D 为业务日。窗口只在批入口已核验过 ``carry_over_authorized`` 时启用；本函数
    只回答「现在是否仍在窗口内」，交易日历不可核一律按关闭处理（fail-closed）。
    """
    from my_trader_pkg.market.trading_session import carry_over_deadline, next_trading_day

    opened = False
    try:
        opened = next_trading_day(day) == moment.date() and moment < carry_over_deadline(day)
    except Exception:
        logger.warning("st_review 跨零点窗口无法核对（交易日历不可用），按关闭处理", exc_info=True)
        opened = False
    return opened


def _batch_claim_authorized(today: _dt.date | None) -> bool:
    """批入口未显式给 ``allow_carry_over`` 时, 现核原槽认领上下文 (P1-2)。

    2026-12-03 深度审计 P1-2: 只放行**受调度调用的同一业务日槽位**——复用
    ``run_batch.carry_over_authorized``（完整 MT_PROJECT_* 身份 + 账本 running 认领 +
    next_trading_day(D)==今日 且 now < 下一交易日 09:15）; 核不到或日历不可核一律
    False（裸历史 ``--date`` 仍被原日期闸拒绝）。交易日历异常按关闭处理，不放宽。
    """
    if today is None:
        return False
    from my_trader_pkg.intel.run_batch import carry_over_authorized
    from my_trader_pkg.intel.source_registry import business_day

    authorized = False
    try:
        authorized = carry_over_authorized("st_review", today, business_day())
    except Exception:
        logger.warning("st_review 跨零点认领上下文无法核对, 按未授权处理", exc_info=True)
        authorized = False
    return authorized


def _review_business_day_closed(
    day: _dt.date, moment: _dt.datetime, *, allow_carry_over: bool
) -> bool:
    """当前时刻是否已越过本批可写入的业务日窗口。

    同日运行始终未越界；跨零点只有「批入口核验过的认领上下文 + 仍在正常生产窗口内」
    才继续，否则沿用原「业务日已变更」拒绝（禁止裸删日期闸）。
    """
    if moment.date() == day:
        return False
    return not (allow_carry_over and _carry_over_window_open(day, moment))


def run_st_review(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    llm_call_fn: Callable[..., str] | None = None,
    allow_carry_over: bool = False,
) -> dict[str, Any]:
    """st_review 批: 当日 st.scan 评分头部 → DSH 六维快审 → fit 转 st.watch
    (双签第一签, 不转 core). 确认同日收盘扫描已提交后才写评审与观察池.

    ``allow_carry_over`` 为显式覆盖位；缺省时函数内自行调用
    ``run_batch.carry_over_authorized`` 现核「原槽 running 认领 + D 的下一交易日
    09:15 前」上下文（防御式双核：即使批入口未来漏传也不会放宽）。函数内部仍按同一
    窗口再核一次，未获授权时跨业务日一律拒绝。返回 {ok, degraded, message, stats} 同
    lt/mt_review 形态.
    """
    # 批次默认日界: 与 decision / mc 一样走 now_cn, 不跟机器 TZ 的 date.today()
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.st.exits import (
        EXIT_SEASONAL_REVIEW,
        REENTRY_THEME,
    )
    from my_trader_pkg.intel.st.exits import (
        t1_state as _st_t1_state,
    )
    from my_trader_pkg.intel.store import IntelStore

    now = now_cn()
    biz_date = business_day(today, now=now)
    carry_over_ok = allow_carry_over or _batch_claim_authorized(today)
    if _review_business_day_closed(biz_date, now, allow_carry_over=carry_over_ok):
        return _blocked_review(biz_date, f"评审只允许处理当前业务日 {now.date()}")

    def read_inputs() -> _ScanInputs:
        source = nullcontext(store) if store is not None else IntelStore.open_read_only(cfg.db_path)
        with source as reader:
            return _read_scan_inputs(cfg, reader, biz_date)

    try:
        inputs = read_inputs()
    except _SCAN_INPUT_ERRORS as exc:
        return _blocked_review(biz_date, f"无法核实同日收盘扫描: {exc}")

    env_row, score_rows, regulatory, scan_proof = inputs
    candidates = sorted(score_rows, key=lambda r: -float(r.get("total_score") or 0))[
        : cfg.st_review_max_candidates
    ]
    # 环境闸机械前置 (§6.4 一票否决, 快审结论不覆盖): 精确读当日退潮档。
    # §3.2 一进二闸: 一进二 < st_one_to_two_floor → 首板族当日不开新仓;
    # one_to_two 缺失 → 不判定 (限制性闸 fail-open)。
    env_stage = env_row["stage"]
    one_to_two_raw = env_row.get("one_to_two")
    one_to_two = float(one_to_two_raw) if isinstance(one_to_two_raw, (int, float)) else None
    first_board_gated = one_to_two is not None and one_to_two * 100.0 < float(
        cfg.st_one_to_two_floor
    )
    reg_by_code: dict[str, list[str]] = {}
    for row in regulatory:
        reg_by_code.setdefault(str(row["code"]), []).append(str(row["payload"])[:60])
    packs = [_candidate_pack(r, None, reg_by_code.get(r["code"]) or []) for r in candidates]
    verdicts = (
        _call_review(packs, llm_call_fn=llm_call_fn, timeout=cfg.st_review_timeout) if packs else {}
    )
    verdicts = {
        row["code"]: verdict
        for row in candidates
        if (verdict := verdicts.get(row["code"])) is not None
        and isinstance(verdict.get("fit"), bool)
    }
    failure_reason = ""
    credentials_unavailable = False
    if candidates and not verdicts:
        from my_trader_pkg.intel.llm import is_available

        credentials_unavailable = llm_call_fn is None and not is_available()
        failure_reason = (
            "当前进程无法读取评审密钥" if credentials_unavailable else "评审服务未返回有效结论"
        )

    with ExitStack() as publication:
        try:
            publication.enter_context(st_scan_publication_lock(cfg, blocking=False))
            if _review_business_day_closed(biz_date, now_cn(), allow_carry_over=carry_over_ok):
                return _blocked_review(biz_date, "快审期间业务日已变更")
            if read_inputs() != inputs:
                return _blocked_review(biz_date, "快审期间同日扫描输入已变更")
        except _SCAN_INPUT_ERRORS as exc:
            return _blocked_review(biz_date, f"写入前无法复核同日收盘扫描: {exc}")
        if _review_business_day_closed(biz_date, now_cn(), allow_carry_over=carry_over_ok):
            return _blocked_review(biz_date, "写入前业务日已变更")
        failure_path = st_review_failure_path(cfg, biz_date)
        failure_result = None
        if failure_reason:
            # 先写故障收据，后续观察池诊断回写即使中断，盘前批也不会采用旧首签。
            failure_result = _record_review_failure(
                failure_path,
                biz_date,
                scan_proof,
                failure_reason,
                len(candidates),
                credentials_unavailable=credentials_unavailable,
            )
            if credentials_unavailable:
                return failure_result
        st = publication.enter_context(
            nullcontext(store) if store is not None else IntelStore(cfg.db_path)
        )
        # 在册 watch 条目 (入池日权威 + 冷却再入闸判定用; 独立审计 P1 修复):
        # ① 连续在册的标的不得每日重写 entered_at —— 该字段是 T+1 双档语义的
        #    时钟锚 (t1_state), 每日重置会让四闸永远停在 t1 档不执行;
        # ② 冷却期内 (断板/破位/回撤退出 5 交易日) 不得再入池 —— 否则当日 upsert
        #    既绕过冷却, 又用 INSERT OR REPLACE 抹掉退出留痕 (§8.2/§15)。
        existing_watch = {
            str(e["code"]): e for e in st.st_pool_entries(layer="watch", active_only=True)
        }
        # 复核读盘和打开写库均可能等待，推进观察池之前重新确认业务日窗口。
        if _review_business_day_closed(biz_date, now_cn(), allow_carry_over=carry_over_ok):
            return _blocked_review(biz_date, "写入前业务日已变更")
        cooldown_codes: list[str] = []
        entries: list[dict[str, Any]] = []
        watch_retracted: list[str] = []
        # ST-N09: 多码池写 / 假设写 / 准入台账写同一事务, 任一码失败整批回滚 (不留半提交)。
        with st.st_review_batch():
            for r in candidates:
                code = r["code"]
                play_type = str(r.get("play_type") or "")
                v = verdicts.get(code)
                failed = v is None
                cooldown = bool(
                    st.reentry_blocked(code, REENTRY_THEME, biz_date.isoformat(), as_of=biz_date)
                )
                if cooldown:
                    cooldown_codes.append(code)
                reg_hit = bool(reg_by_code.get(code))
                fit, score_v, dims_out, reason = gate_first_sign(
                    v,
                    reg_hit=reg_hit,
                    env_recede=env_stage == _STAGE_RECEDE,
                    cooldown=cooldown,
                    play_type=play_type,
                    one_to_two=one_to_two,
                    one_to_two_floor=float(cfg.st_one_to_two_floor),
                )
                entries.append(
                    {
                        "code": code,
                        "reviews": {
                            "st_review": {
                                "fit": fit,
                                "score": score_v,
                                "dims": dims_out,
                                "reason": reason,
                                "failed": failed,
                                "reg_hit": reg_hit,
                                "evidence": [
                                    f"[{_evidence_id(code)}] {'快审完成' if not failed else '快审失败'}"
                                ],
                            }
                        },
                        "final": {
                            "admitted": fit,
                            "needs_review": failed or not fit,
                            "notes": "双签第一签 (DSH 快审); 第二签人工审批由 st_core 承载"
                            if fit
                            else "",
                        },
                    }
                )
                # 第一签失效回写 (2026-09-11 独立审计 A-B04-1 P1 修复): 有结论但
                # fit=False (快审不适配/监管/退潮/冷却/低吸观察/空分型) 时, 在册 watch
                # 条目必须回写 review_fit=False —— 旧实现只在 fit 分支写池, 失效的
                # 第一签永远停在 True, 次日 st_core 仍把该码拉进攻作清单, 与同日
                # pool_admission_log 的 rejected 留痕自相矛盾。无结论 (LLM 失败) 按
                # mt/lt_review 同族口径写 None (失败不是否决, 但也不是有效第一签);
                # 消费方一律按 `is True` 判定。只碰在册 (active) 条目, 不复活已退出行,
                # 入池日 (T+1 时钟锚) 与下次重评日原样保留。
                prev = existing_watch.get(code)
                # ST-N12: 整批无有效结论 (failure_reason 非空) 属基础设施故障, 只记故障
                # 收据, 不得把同日已发布的有效首签 review_fit 抹成 None; 部分失败沿用旧口径。
                if not fit and prev is not None and not failure_reason:
                    payload = dict(prev.get("payload") or {})
                    if failed:
                        payload["review_fit"] = None
                        payload["review_failed_at"] = biz_date.isoformat()
                    else:
                        payload["reviewed_at"] = biz_date.isoformat()
                        payload["review_fit"] = False
                    st.st_pool_upsert(
                        code,
                        "watch",
                        hypothesis_id=prev.get("hypothesis_id"),
                        entered_at=str(prev.get("entered_at") or "") or biz_date.isoformat(),
                        entry_ref=prev.get("entry_ref"),
                        next_review=str(prev.get("next_review") or "") or biz_date.isoformat(),
                        payload=payload,
                        _commit=False,
                    )
                if fit:
                    # 假设 id: **连续在册复用**既有行 (B07 审计 2026-09-12)。旧实现按日
                    # 重签 `st_{code}_{YYYYMMDD}` → 同一码连续在册每日新建一行, 旧行成
                    # 孤儿且恒 active (台账随天数线性堆积 = D10 四件套「录而不用」成因之一)。
                    # 复用时 = 同一逻辑假设被**修订** (store 侧 status=None 保留既有状态,
                    # 不把已 falsified 的行静默复活); 退出后再入 (不在 active watch 内)
                    # 仍发放新 id (新一段在册, 旧行留史)。
                    # 状态机流转 (active→falsified/realized/expired) 涉判定权与触发条件,
                    # 不在本批 (需裁决)。
                    prev_watch = existing_watch.get(code)
                    hyp_id = str((prev_watch or {}).get("hypothesis_id") or "") or (
                        f"st_{code}_{biz_date.strftime('%Y%m%d')}"
                    )
                    st.st_hypothesis_upsert(
                        hyp_id,
                        code,
                        thesis=reason or "DSH 快审通过, 逻辑待人工补全",
                        catalysts=[],
                        falsify=_FALSIFY_BY_PLAY.get(play_type, []),
                        play_type=play_type,
                        t2_mid=None,
                        t1_premium=None,
                        stop_ref=None,
                        _commit=False,
                    )
                    prev = existing_watch.get(code)
                    st.st_pool_upsert(
                        code,
                        "watch",
                        hypothesis_id=hyp_id,
                        # 连续在册保留首次入池日; 新入/退出后再入才重置 (T+1 时钟锚)
                        entered_at=(str(prev.get("entered_at") or "") if prev else "")
                        or biz_date.isoformat(),
                        entry_ref=None,
                        next_review=(biz_date + _dt.timedelta(days=1)).isoformat(),  # 次日盘后重评
                        payload={
                            "reviewed_at": biz_date.isoformat(),
                            "review_fit": True,
                            "play_type": play_type,
                            "total_score": r.get("total_score"),
                            "observe_only": True,  # 研究域只读 (§5.1)
                        },
                        # 只更新本批拥有的键, 保留 T+1 扫描写入的 pending_exit (B04 补批)
                        payload_merge=True,
                        _commit=False,
                    )
                # 失败候选不写准入台账 (2026-09-11 B03 审计 P2 修复): LLM 未产出是
                # 基础设施故障, **不是淘汰结论** —— 违 pool_write_retract_guard.md
                # §0/§3「报错分支不产生新结论: 数据源故障 ≠ 空结论」。旧实现以
                # _adm_reason(failed=True)="review_failed" 给每个失败候选落一条
                # decision='rejected' 行, 被 cohort._layer_events 当真实淘汰事件计入
                # validate 样本 (故障污染统计分母)。失败的留痕改由本批产物
                # entries[].reviews.st_review.failed + message/stats.failed_n 承担,
                # 信息不丢; 恢复后重跑会按当次真实结论补写台账。
                if not failed:
                    reason_adm = _adm_reason(
                        reg_hit=reg_hit,
                        env_recede=env_stage == _STAGE_RECEDE,
                        cooldown=cooldown,
                        play_type=play_type,
                        fit=fit,
                        one_to_two_gated=first_board_gated,
                    )
                    st.log_admissions(
                        [
                            (
                                biz_date.isoformat(),
                                "st_watch",
                                code,
                                "admitted" if fit else "rejected",
                                reason_adm,
                                json.dumps(
                                    {"fit": fit, "failed": failed},
                                    ensure_ascii=False,
                                    allow_nan=False,
                                ),
                            )
                        ],
                        _commit=False,
                    )
            # SM-2（2026-12-01）：同日有效重跑撤回本轮不再准入的旧 st_watch admitted
            # （ST-N02 只接了 st_scan 层）。仅在本批**有有效结论**时执行：整批无结论
            # 走故障收据早退，不在此撤回；部分候选无结论（LLM 未产出）是故障不是
            # 淘汰结论，其旧准入按 keep 集保旧（pool_write_retract_guard §0）。
            if not failure_reason:
                watch_retracted = st.retract_rerun_admissions(
                    biz_date,
                    "st_watch",
                    {
                        str(entry["code"])
                        for entry in entries
                        if entry["final"]["admitted"] or entry["reviews"]["st_review"]["failed"]
                    },
                    reason="rerun_not_reproduced",
                    trace={
                        "retracted_at": _dt.datetime.now(tz=_dt.UTC).isoformat(),
                        "scan_id": str(scan_proof.get("scan_id") or ""),
                    },
                    _commit=False,
                )
                if watch_retracted:
                    logger.info(
                        "st_review 同日重跑撤回上一轮旧准入 %d 只: %s",
                        len(watch_retracted),
                        watch_retracted,
                    )
        if failure_result is not None:
            failure_result["stats"]["cooldown_n"] = len(cooldown_codes)
            return failure_result

        # ---- watch 日频重排 (SPEC §8.2「st.scan/st.watch 每日盘后全量重算」+
        # §8.3 seasonal_review, 2026-09-12 裁决 §1.3): 在册 watch 条目不在当日
        # 候选集 → 落出计数 +1 (payload.lapse_days); 在候选集 → 清零。连续落出
        # ≥ st_watch_lapse_days 且 已过 T+2 窗口 且 无 pending_exit → seasonal_review
        # 移除 (不入冷却, 与 core 层同构)。T+1/T+2 双档处理中或 pending_exit 挂起
        # 的条目不移除 —— 退出由四闸扫描负责, 防抢跑 (独立审计 P1 修复同源问题:
        # 失效第一签永久滞留, st_core 持续拉入作战清单)。
        candidate_codes = {str(r["code"]) for r in candidates}
        watch_seasonal_exits: list[str] = []
        # 审计 W4-D8-1 (2026-09-15): 两道守卫防「批运行次数」冒充「落出交易日数」
        lapse_advances = watch_review_advances(biz_date)
        lapse_stamp = biz_date.isoformat()
        for e in st.st_pool_entries(layer="watch", active_only=True):
            code = str(e["code"])
            payload = dict(e.get("payload") or {})
            if code in candidate_codes:
                if payload.get("lapse_days"):
                    st.st_pool_patch_payload(code, "watch", {"lapse_days": 0})
                continue
            if payload.get("pending_exit"):
                continue  # T+1 双档挂起, 退出由四闸扫描落实
            if _st_t1_state(str(e.get("entered_at") or "")[:10], biz_date) != "t2+":
                continue  # T+1/T+2 窗口内, 隔日/破位闸负责退出, 不抢跑
            if not lapse_advances:
                continue  # 非交易日: 不推进落出计数 (审计 W4-D8-1)
            if str(payload.get("lapse_checked_date") or "") == lapse_stamp:
                continue  # 同日重跑幂等: 本日已计过 (审计 W4-D8-1)
            lapse = int(payload.get("lapse_days") or 0) + 1
            if lapse < int(cfg.st_watch_lapse_days):
                st.st_pool_patch_payload(
                    code, "watch", {"lapse_days": lapse, "lapse_checked_date": lapse_stamp}
                )
                continue
            st.st_pool_exit(code, "watch", EXIT_SEASONAL_REVIEW, exited_at=biz_date.isoformat())
            # B08 G9 遗留④ (2026-09-12): 日频重排出池 = 假设到期 → expired
            # (原 st_hypotheses 恒 active; 有假设挂链才流转, 无链静默跳过)。
            hyp_id = str(e.get("hypothesis_id") or "")
            if hyp_id:
                st.st_hypothesis_set_status(hyp_id, "expired")
            st.log_admissions(
                [
                    (
                        biz_date.isoformat(),
                        "st_watch",
                        code,
                        "rejected",
                        EXIT_SEASONAL_REVIEW,
                        json.dumps(
                            {"layer": "watch", "lapse_days": lapse},
                            ensure_ascii=False,
                            allow_nan=False,
                        ),
                    )
                ]
            )
            watch_seasonal_exits.append(code)

        # ---- D-4 到期语义收口（孤儿判定, 裁决建议文档 §2 D-4 建议 B, 2026-09-12）----
        # 「仅当假设的挂链条目在**所有层**都不再在册（孤儿）时流转 expired」：
        # ① 与 watch 层 lapse 的**持久性**口径不冲突 —— core 一日容量轮换不再单独
        #    触发到期（照搬会把仍在 watch 在册、逻辑仍活的假设过早判到期）；
        # ② 给「技术性退出（隔日/破位/回撤）后保持 active」的 dangling 假设一个
        #    生命周期终点。
        # 幂等：set_status 对不存在行空操作；本轮已 expired 的下轮不再进入 orphan 集。
        linked_ids = {
            str(e.get("hypothesis_id") or "")
            for e in st.st_pool_entries(active_only=True)
            if e.get("hypothesis_id")
        }
        orphan_expired: list[str] = []
        for hyp in st.st_hypotheses_rows(status="active"):
            hid = str(hyp.get("hypothesis_id") or "")
            if not hid or hid in linked_ids:
                continue
            st.st_hypothesis_set_status(hid, "expired")
            orphan_expired.append(hid)

        # ---- D-3 观测面（状态分布, 裁决建议文档 §2 D-3, 2026-09-12）----
        # 口径 = 库内 GROUP BY status 的**唯一读面** `st_hypotheses_rows()`；
        # 产物与 stats 同源同值（钉子断言两者与库内计数三方一致）。
        hyp_status_dist: dict[str, int] = {}
        for hyp in st.st_hypotheses_rows():
            key = str(hyp.get("status") or "")
            hyp_status_dist[key] = hyp_status_dist.get(key, 0) + 1

        cfg.st_dir.mkdir(parents=True, exist_ok=True)
        reviews_dir = cfg.st_dir / "reviews"
        reviews_dir.mkdir(parents=True, exist_ok=True)
        path = reviews_dir / f"st_review_{biz_date.strftime('%Y%m%d')}.json"
        atomic_write_json(
            path,
            {
                "date": biz_date.strftime("%Y%m%d"),
                "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
                "meta": {
                    "engine": "intel.llm-batch",
                    "llm_enabled": bool(verdicts),
                    "role": _ROLE_NAME,
                    "preset": _PRESET,
                    "dual_sign": "first_sign_dsh_quick_review",
                    "scan": scan_proof,
                },
                # D-3 观测面: 假设状态分布 (口径与库内 GROUP BY status 一致)
                "hypothesis_status": dict(sorted(hyp_status_dist.items())),
                "hypotheses_expired_orphan_n": len(orphan_expired),
                "entries": entries,
            },
        )
        failure_path.unlink(missing_ok=True)
        llm_used = any(not e["reviews"]["st_review"]["failed"] for e in entries)
        failed_n = sum(1 for e in entries if e["reviews"]["st_review"]["failed"])
        return {
            "ok": True,
            # 有效部分评审和无候选的合法空批仍沿用原合同。
            "degraded": False,
            "message": (
                f"st_review 完成: 候选 {len(candidates)} 只, 快审 fit "
                f"{sum(1 for e in entries if e['final']['admitted'])} 只, "
                f"诚实降级 {failed_n} 只 "
                f"→ {path} (双签第一签, watch 层不转 core)"
            ),
            "stats": {
                "scan": scan_proof,
                "candidates_n": len(candidates),
                "fit_n": sum(1 for e in entries if e["final"]["admitted"]),
                "failed_n": failed_n,
                "cooldown_n": len(cooldown_codes),
                "rerun_retracted": watch_retracted,
                "hypothesis_status": dict(sorted(hyp_status_dist.items())),
                "hypotheses_expired_orphan_n": len(orphan_expired),
                "watch_seasonal_exits_n": len(watch_seasonal_exits),
                "llm_used": llm_used,
                "path": str(path),
            },
        }


__all__ = ["candidate_pack", "gate_first_sign", "review_verdicts", "run_st_review"]
