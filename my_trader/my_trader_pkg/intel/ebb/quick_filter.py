"""退潮分歧日中级池 — 三 agent 快速过滤 (09:36 触发, 5 分钟时限).

编排模式 (与 intel.high_pool 同款, 2026-08-20 用户裁决的盘中评审形态):
盘中分钟级时限下 headless DSH 会话开销不达标 (§2.5 裁决在案), 故
**DSH 复用 = 人设复用**: 三角色口径直读 dsh/intel_review/presets/*.md
(唯一权威, 禁止复制改写) + intel.llm 批量快审 + 规则层证据 ID。
DSH headless 深度抽检通道另见 dsh/ebb_review/ebb_filter_goal.md (盘后
用, 不进盘中主链)。

三角色 (七角色裁剪, 分歧日时限内只做排雷/动能/风控三问):
- landmine (a2 人设): 硬排除类负向信号排查, 有否决位;
- technical (a3 人设): 退潮日动能/炸板风险视角打分;
- risk (a6 人设): admitted/grade/position_cap + 独立否决。

R5/R6 迭代 (2026-08-21 收盘 Top200 全时段回放裁决):
- R5 追入降级确认信号: 全时段回放证明盘中任何时点追涨 Top-N 平均
  收益均 <=0 (9:35 前 50 追入 -1.72% 胜率 42%) —— 本链不再承担
  「新开仓追入」职责, 只对当日已 fire 标的 (D1.5 09:31 动能确认层 /
  主链 D1) 做确认/加仓判定, 未 fire 标的一律机械否决;
- R6 主题延续度证据: 证据包新增 昨日涨停/活跃池主题/D1.5 已 fire 三
  字段; 「昨日启动主题的延续股」不再按无归属独苗处理 (technical
  0.4 门槛豁免), 风控独苗条款同步豁免 (医药个股先动板块后动的实证)。

降级链 (保守失败): LLM 全角色不可用 → fallback.rule_filter 规则兜底
(filter_mode=rule_fallback); 单角色失败 → 对应条目 needs_review;
风险角色 veto 位不可解析 → needs_review（与 mid/ebb 闸共用 resolve_veto 三态）。
落盘前经 ebb_gate 机械校验; admitted>0 → launcher 拉专用仿真引擎。

用法: python -m my_trader_pkg.intel.ebb.quick_filter [--date YYYYMMDD] [--no-launch]
"""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime as _dt
import json
import logging
import math
import sqlite3
from pathlib import Path
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.intel import llm
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.ebb import day_flag, ebb_gate, fallback, launcher
from my_trader_pkg.intel.mid_pool_gate import apply_gate_admitted, resolve_veto
from my_trader_pkg.intel.preset_paths import resolve_presets_dir
from my_trader_pkg.intel.heartbeat import write_heartbeat

logger = logging.getLogger("intel.ebb.quick_filter")


def _now_iso() -> str:
    from my_trader_pkg.common.tz_utils import now_cn

    return now_cn().isoformat()


# 人设口径唯一权威 = intel_review presets (DSH 资产复用, 只读不改写)
_PRESETS_DIR = resolve_presets_dir(Path(__file__))
_ROLE_PRESET = {"landmine": "a2_landmine.md", "technical": "a3_technical.md", "risk": "a6_risk.md"}
_QUICK_REVIEW_TEMPERATURE = 0.0  # 与 high_pool 同口径: 确定性最大化
_ROLE_TIMEOUT = 60.0
_MAX_CANDIDATES = 12  # 单次快审规模闸 (逐分钟 30 池: minute_mode 下放宽)
_MINUTE_MAX_CANDIDATES = 30


def _load_preset(role: str) -> str:
    p = _PRESETS_DIR / _ROLE_PRESET[role]
    preset_text = ""
    read_failed = False
    try:
        preset_text = p.read_text(encoding="utf-8").strip()
    except OSError:
        logger.warning("preset 缺失: %s", p)
        read_failed = True
    if read_failed:
        return ""
    return preset_text


def _landmine_pass(lm: dict[str, Any] | None) -> bool:
    """排雷通过: 仅接受布尔 True. 缺键/角色缺产出/字符串 "false" → False.

    模型偶发回 "pass":"false" 时 ``bool("false")`` 为 True, 否决位被吞,
    脏评审会进 admitted 被拉引擎. 只认 ``is True`` (fail-closed).
    """
    if not lm:
        return False
    return lm.get("pass") is True


def _evidence_id(code: str, dim: str) -> str:
    """规则层证据 ID (call_rule_ebb_<dim>_<code6>, 符合 gate TOOL_ID_RE)."""
    return f"call_rule_ebb_{dim}_{code.split('.')[0]}"


def _safe_float(raw: Any, default: float = 0.0) -> float:
    """证据包/板块字段转 float; 脏值回 default, 不炸整轮快审."""
    try:
        if raw is None or raw == "":
            return default
        return float(raw)
    except (TypeError, ValueError):
        logger.debug("证据包字段非数值, 保守按 %s: %r", default, raw)
        return default


def _boards_txt(boards: Any) -> str:
    """强势板块摘要: 跳过非 dict / 脏 chg, 全脏则「无」, 不让 format 炸链."""
    parts: list[str] = []
    for b in (boards or [])[:5]:
        if not isinstance(b, dict):
            continue
        name = b.get("name")
        if not name:
            continue
        chg = b.get("chg")
        try:
            if chg is None or chg == "":
                continue
            chg_f = float(chg)
        except (TypeError, ValueError):
            logger.debug("强势板块 chg 非数值, 跳过: name=%r chg=%r", name, chg)
            continue
        parts.append(f"{name}({chg_f:+.1f}%)")
    return ", ".join(parts) or "无"


def _candidate_pack(entry: dict[str, Any], boards_txt: str) -> str:
    """单候选证据包 (9:35 快照 + 板块上下文 + R6 主题延续度 → 角色快审输入)."""
    raw_leaders = entry.get("is_leader_of")
    if isinstance(raw_leaders, list):
        leaders = ", ".join(str(x) for x in raw_leaders) or "无(盲区: v1 仅领涨匹配)"
    else:
        leaders = "无(盲区: v1 仅领涨匹配)"
    cont = entry.get("continuation") or {}
    if not isinstance(cont, dict):
        cont = {}
    cont_parts: list[str] = []
    if cont.get("prev_limit"):
        cont_parts.append("昨日涨停(主题延续)")
    if cont.get("pool_theme"):
        cont_parts.append(f"活跃池: {str(cont['pool_theme'])[:40]}")
    if cont.get("d15_fired"):
        cont_parts.append("D1.5 09:31 已 fire")
    cont_txt = (" | 延续度: " + "; ".join(cont_parts)) if cont_parts else ""
    amt = _safe_float(entry.get("amount"))
    return (
        f"- {entry['code']} {entry.get('name', '')} 9:35涨幅 {entry.get('pct')}% "
        f"(全市场涨幅 rank {entry.get('rank')}, 成交额 {amt / 1e8:.2f}亿) "
        f"| 领涨归属: {leaders} | 强势板块: {boards_txt}{cont_txt}"
    )


def _fire_set(cfg: IntelConfig, today: _dt.date) -> set[str]:
    """当日可操作标的: D2 确认层优先, 回落 D1.5/D1 fire 并集 → {6位码}.

    R5 (2026-08-21): EBB 链不再独立新开仓, 只对已 fire 标的做确认/加仓
    判定 —— 无 fire 记录则视为无持仓语境, 机械否决。
    S3 (策略库 SPEC §6.2-2): R5 语义升格公共信号层 D2 (``intel/d2_confirm``)
    同日 D2 有信号时只认 confirm 态；同日空信封或缺少 D2 时，回落同日
    d15 ∪ d1 fire-set。错日 D2 不触发回落。读取一律经 signals_schema。
    """
    from my_trader_pkg.intel.signals_schema import load_signals

    stamp = today.strftime("%Y%m%d")
    sig_dir = cfg.data_dir / "signals"
    expected_date = today.isoformat()
    d2 = load_signals(sig_dir / f"d2_{stamp}.json")
    if d2 is not None and d2.date != expected_date:
        logger.warning("EBB fire-set 拒绝错日 D2 信封 %s，目标业务日 %s", d2.date, expected_date)
        return set()
    if d2 is not None and d2.signals:
        confirmed = {s.code.split(".")[0] for s in d2.signals if s.code and s.state == "confirm"}
        logger.info("fire-set 来自 D2 确认层: %d confirm", len(confirmed))
        return confirmed
    out: set[str] = set()
    for kind in ("d15", "d1"):
        doc = load_signals(sig_dir / f"{kind}_{stamp}.json")
        if doc is None:
            continue
        if doc.date != expected_date:
            logger.warning(
                "EBB fire-set 忽略错日 %s 信封 %s，目标业务日 %s", kind, doc.date, expected_date
            )
            continue
        for s in doc.signals:
            if s.code:
                out.add(s.code.split(".")[0])
    return out


def _pool_theme_map(cfg: IntelConfig) -> dict[str, str]:
    """活跃池主题摘要: {6位码: reason_summary 截断} (R6 主题延续证据)."""
    from my_trader_pkg.intel.store import read_only_rows

    theme_map: dict[str, str] = {}
    query_failed = False
    try:
        theme_map = {
            str(r[0]): str(r[1] or "")[:60]
            for r in read_only_rows(
                cfg.db_path, "select code, reason_summary from pool_entries where exited_at is null"
            )
        }
    except sqlite3.Error as e:
        # 非静默吞异常(棘轮 code_debt_silent_swallow): 留痕后保守置空
        logger.debug("活跃池查询失败, 保守置空: %r", e)
        query_failed = True
    if query_failed:
        return {}
    return theme_map


def _prev_limit_xt(xtdata: Any, plain: str) -> bool:
    """昨日涨停判定 (复用 decision._prev_limit 口径). 数据缺失保守 False."""
    if xtdata is None:
        return False
    is_limit = False
    check_failed = False
    try:
        from my_trader_pkg.intel.decision import _prev_limit

        is_limit = bool(_prev_limit(xtdata, plain))
    except Exception as e:
        # 非静默吞异常(棘轮 code_debt_silent_swallow): 留痕后保守按非连板
        logger.debug("昨日涨停判定失败, 保守按非连板: %s %r", plain, e)
        check_failed = True
    if check_failed:
        return False
    return is_limit


def _extract_json_obj(text: str) -> dict[str, Any] | None:
    start = text.find("{")
    end = text.rfind("}")
    if start < 0 or end <= start:
        return None
    obj: Any = None
    parse_failed = False
    try:
        obj = json.loads(text[start : end + 1])
    except json.JSONDecodeError:
        logger.debug("_extract_json_obj: JSON 解析失败，按无对象处理")
        parse_failed = True
    if parse_failed:
        return None
    return obj if isinstance(obj, dict) else None


def _call_role(
    role: str,
    instruction: str,
    packs: list[str],
    *,
    llm_call_fn: Any = None,
    timeout: float = _ROLE_TIMEOUT,
) -> dict[str, dict[str, Any]]:
    """单角色批量快审: 返回 {code: verdict_dict}; 失败返回空 dict."""
    if llm_call_fn is not None:
        call_fn = llm_call_fn
    else:

        def call_fn(system: str, user: str, *, tier: str, max_tokens: int, timeout: float) -> str:
            return llm.call(
                system,
                user,
                tier=tier,
                max_tokens=max_tokens,
                timeout=timeout,
                temperature=_QUICK_REVIEW_TEMPERATURE,
            )

    preset = _load_preset(role)
    system = (
        f"{preset}\n\n退潮分歧日盘中极速过滤模式 (5 分钟时限): 零工具调用, "
        f"只基于下方候选证据包逐只输出判定; 今日是退潮分歧日 (主链 D1 已空池), "
        f"评审从严: 退潮日追高/接盘风险优先于动能; 证据不足时如实给保守结论, "
        f"禁止编造。{instruction}"
    )
    user = "候选证据包:\n" + "\n".join(packs)
    text: Any = None
    llm_failed = False
    try:
        text = call_fn(system, user, tier="flash", max_tokens=2048, timeout=timeout)
    except llm.IntelLLMUnavailable as e:
        logger.warning("角色 %s LLM 不可用: %s", role, e)
        llm_failed = True
    if llm_failed:
        return {}
    parsed = _extract_json_obj(text)
    if not parsed or not isinstance(parsed.get("verdicts"), list):
        logger.warning("角色 %s 输出解析失败", role)
        return {}
    out: dict[str, dict[str, Any]] = {}
    for v in parsed["verdicts"]:
        if isinstance(v, dict) and v.get("code"):
            # B8-W5 (2026-08-28): LLM 回码键可能是全码 (600000.SH) 或裸 6 位码,
            # 统一归一为裸码 —— 与候选查找侧同键, 防形态漂移时整角色零命中。
            out[str(v["code"]).split(".")[0]] = v
    return out


def _clamp_cap(raw: Any, cap_pct: float) -> str:
    """仓位机械钳制: LLM 建议不得超过分歧日上限 (风控机械优先)."""
    try:
        v = float(str(raw).rstrip("%"))
    except (TypeError, ValueError):
        v = cap_pct
    return f"{min(v, cap_pct):g}%"


def _safe_score(tc: dict[str, Any] | None) -> float:
    """technical 分保守解析: 缺产出/非数值 → 0.0 (fail-closed 条目降级).

    模型回非数值 score 时按单角色产出失败降级该条目, 不得让 float() 把
    整个快审炸死 (mid_pool 不落盘 = 链停转, 违反降级链契约)。
    """
    if tc is None:
        return 0.0
    parsed_value = 0.0
    parse_failed = False
    try:
        parsed_value = float(tc.get("score") or 0.0)
    except (TypeError, ValueError):
        logger.warning("technical score 非数值, 保守按 0.0: %r", tc.get("score"))
        parse_failed = True
    if parse_failed:
        return 0.0
    if not math.isfinite(parsed_value):
        logger.warning("technical score 非有限, 保守按 0.0: %r", tc.get("score"))
        return 0.0
    return parsed_value


def run_quick_filter(
    cfg: IntelConfig,
    today: _dt.date,
    *,
    stamp: str = "",
    minute_mode: bool = False,
    llm_call_fn: Any = None,
    launch: bool = True,
    max_workers: int = 3,
    xtdata: Any = None,
) -> dict[str, Any]:
    """端到端: 读初级池 → 三角色并行快审 (失败规则兜底) → 过闸落盘 → 拉引擎.

    stamp 非空时消费/落盘带分钟后缀的文件 (逐分钟滚动编排):
    ebb_primary_pool_YYYYMMDD<stamp>.json → mid_pool_YYYYMMDD<stamp>.json
    (债-05: ebb 自产初级池统一 ebb_primary_pool_* 前缀, 三份同名消歧)。
    minute_mode=True 时 (逐分钟编排口径): 「无板块归属」不必然否决 ——
    板块归属是 v1 领涨匹配盲区, 逐分钟 2-7% 追买区间候选以动能与
    流动性为准; 「涨幅 >7% 不追」红线保留。

    R5/R6 (2026-08-21, 仅作用于 9:36 非逐分钟快审路径): 证据包挂主题
    延续度 (昨日涨停/活跃池主题/D1.5 已 fire); 本链只做已 fire 标的的
    确认/加仓, 未 fire 追入机械否决 (逐分钟编排路径保留 #3811 自身追买
    纪律, 两口径收敛裁决待用户)。
    """
    cfg.ensure_dirs()
    d = today.strftime("%Y%m%d")

    def _skip(reason: str) -> dict[str, Any]:
        note = {"date": today.isoformat(), "reason": reason}
        # R2-B8 (B8-1): 原子写
        from my_trader_pkg.common.atomic_io import atomic_write_json

        atomic_write_json(cfg.ebb_dir / f"filter_skip_{d}{stamp}.json", note)
        logger.info("退潮分歧日中级池跳过: %s", reason)
        # B8-W8 (2026-08-28): skip 路径原只落 filter_skip 文件不写心跳, 运维
        # 读数停在上一轮, 「跳过原因」在心跳里不可见 (watchdog 无法区分
        # 「正常跳过」与「未运行」)。
        write_heartbeat(
            "ebb_quick_filter",
            data_dir=cfg.data_dir,
            ts=_now_iso(),
            date=today,
            stamp=stamp or "",
            filter_mode="skip",
            entries_n=0,
            note=reason,
        )
        result: dict[str, Any] = {
            "date": today.isoformat(),
            "mode": "ebb_mid",
            "entries": [],
            "note": reason,
        }
        if launch:
            result["launch"] = launcher.observe_ebb_launch(cfg, today, None)
        return result

    day_mode, _flag = day_flag.resolve_day_mode(cfg, today)
    primary_path = cfg.ebb_dir / f"ebb_primary_pool_{d}{stamp}.json"
    if not primary_path.exists():
        return _skip("no_primary_pool")
    try:
        primary = json.loads(primary_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.warning("初级池读取失败 %s: %s", primary_path, exc)
        return _skip("primary_pool_unreadable")
    cap = _MINUTE_MAX_CANDIDATES if minute_mode else _MAX_CANDIDATES
    candidates = [
        e for e in (primary.get("entries") or []) if isinstance(e, dict) and e.get("code")
    ][:cap]
    boards_txt = _boards_txt(primary.get("strong_boards"))
    if not candidates:
        # v7 §4: 初级池空 → 中级池空合法, 不拉引擎 (禁止凑池)
        empty_result: dict[str, Any] = {
            "date": today.isoformat(),
            "mode": "ebb_mid",
            "filter_mode": "empty_primary",
            "day_mode": day_mode,
            "generated_at": _now_iso(),
            "entries": [],
            "note": "primary_pool_empty",
        }
        _write_mid(cfg, today, empty_result, stamp)
        if launch:
            empty_result["launch"] = launcher.observe_ebb_launch(cfg, today, [])
        return empty_result

    # R5/R6 上下文 (2026-08-21): 当日已 fire 标的 + 主题延续度证据
    fired = _fire_set(cfg, today)
    pool_themes = _pool_theme_map(cfg)
    if xtdata is None:
        try:
            from xtquant import xtdata as _xt
        except ImportError:
            # Linux / 无真 xtquant 时延续度字段走保守空值, 不阻断快审主链
            xtdata = None
        else:
            xtdata = _xt
    for cand in candidates:
        plain = str(cand["code"]).split(".")[0]
        cand["continuation"] = {
            "prev_limit": _prev_limit_xt(xtdata, plain),
            "pool_theme": pool_themes.get(plain, ""),
            "d15_fired": plain in fired,
        }

    packs = [_candidate_pack(e, boards_txt) for e in candidates]
    tech_tail = (
        "逐分钟追买口径: 以分钟动能持续性/量能/涨幅区间评动能, 无板块归属不必然低分 "
        "(v1 领涨匹配盲区)."
        if minute_mode
        else "退潮日整体从严给分, 无归属独苗 ≤0.4; 但「延续度」标注的主题延续股"
        " (昨日涨停/活跃池主题/D1.5已fire) 不受独苗条款约束 (R6)."
    )
    risk_tail = (
        "逐分钟追买口径: 无板块归属不必然否决 (v1 盲区), 以动能与流动性为准; "
        "涨幅>7% 不追红线保留; 空池合法, 禁止为凑数量放行不合格候选 "
        "(证据不足或动能/流动性不达标即不 admit, 不必凑满)."
        if minute_mode
        else "本链只做当日已 fire 标的 (D1.5/D1 信号) 的确认/加仓判定, 未 fire 的"
        " 追入式新开仓一律否决 (R5); 延续度标注的主题延续股不适用「独苗/无板块"
        " 归属默认不入池」条款 (R6); 其余独苗/无板块归属/涨幅>7% 默认不入池."
    )
    instructions = {
        "landmine": (
            '输出 {"verdicts":[{"code","pass":true|false,"flags":["负向结论或空"],'
            '"reason":"≤30字"}]} — 证据包可见范围内的减持/解禁/诉讼/业绩爆雷类'
            "负向信号排查; 证据包未覆盖的维度不臆断, pass 保守给 true 并在 reason 注明."
        ),
        "technical": (
            '输出 {"verdicts":[{"code","score":0.0-1.0,"notes":"≤40字"}]} — '
            f"退潮分歧日动能评审: 涨幅质量(是否独苗/有无板块归属)/炸板与冲高回落风险; {tech_tail}"
            + (
                ""
                if minute_mode
                else " 但「延续度」标注的主题延续股(昨日涨停/活跃池主题/D1.5已fire) "
                "不受独苗条款约束 (R6)."
            )
        ),
        "risk": (
            '输出 {"verdicts":[{"code","admitted":true|false,"grade":"S|A|B|C",'
            '"position_cap":"如5%","veto":true|false,"notes":"≤40字"}]} — '
            f"退潮分歧日风控终审: 独立否决权; position_cap 不得超过 {cfg.ebb_position_cap_pct:g}% "
            f"(分歧日仓位纪律, 超了也会被宿主钳制); {risk_tail}"
            + (
                ""
                if minute_mode
                else " 本链只做当日已 fire 标的 (D1.5/D1 信号) 的确认/加仓判定, "
                "未 fire 的追入式新开仓一律否决 (R5); 延续度标注的主题延续股不适用"
                "「独苗/无板块归属默认不入池」条款 (R6)."
            )
        ),
    }
    dim_results: dict[str, dict[str, dict[str, Any]]] = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as ex:
        futures = {
            ex.submit(_call_role, dim, instructions[dim], packs, llm_call_fn=llm_call_fn): dim
            for dim in ("landmine", "technical", "risk")
        }
        for fut in concurrent.futures.as_completed(futures):
            dim_results[futures[fut]] = fut.result()

    # B8-W5 (2026-08-28): 回码键形态漂移 (全码 vs 裸码) 或模型乱回码时, 角色
    # 「有产出」但对候选零命中 —— 原实现绕过下方 fallback 判定, 全候选
    # needs_review 假绿 (admitted_n=0 被当正常裁决)。对照 mc/agent_filter 的
    # zero_verdict_hit 守卫先例: 有产出但与候选集零交集的角色按失效清空,
    # 单角色失效 → 条目 needs_review; 全角色失效 → 走规则兜底。
    plain_codes = {str(c["code"]).split(".")[0] for c in candidates}
    for dim, verd in list(dim_results.items()):
        if verd and not any(k in plain_codes for k in verd):
            logger.warning("角色 %s 有产出但对候选零命中 (回码键漂移?) → 按角色失效处理", dim)
            dim_results[dim] = {}

    if not any(dim_results.values()):
        # LLM 全角色不可用 → 规则兜底 (08-19 余额耗尽事故先例, 不阻塞管线)
        logger.warning("三角色快审全部无产出 → 规则兜底")
        # R5 fire 闸只作用于 9:36 非逐分钟路径 (逐分钟编排保留 #3811 追买纪律)
        result: dict[str, Any] = fallback.rule_filter(
            cfg,
            candidates,
            today,
            xtdata=xtdata,
            fire_set=(None if minute_mode else fired),
        )
        result["day_mode"] = day_mode
        # R3-29 清账 (2026-09-17): 闸门终值落盘前回写 payload（兜底路径同款）。
        gate_report = ebb_gate.validate_mid_pool(result)
        apply_gate_admitted(result, gate_report)
        _write_mid(cfg, today, result, stamp)
        launch_result = _post_gate(cfg, today, stamp=stamp, launch=launch, report=gate_report)
        if launch_result is not None:
            result["launch"] = launch_result
        return result

    entries: list[dict[str, Any]] = []
    for cand in candidates:
        code = str(cand["code"])
        plain = code.split(".")[0]
        # B8-W5: 查找键与 _call_role 回码键统一为裸 6 位码 (双端同键)
        lm = (dim_results.get("landmine") or {}).get(plain)
        tc = (dim_results.get("technical") or {}).get(plain)
        rk = (dim_results.get("risk") or {}).get(plain)
        needs_review = any(v is None for v in (lm, tc, rk))
        lm_pass = _landmine_pass(lm)
        tc_score = _safe_score(tc)
        # ARC-05 P1 (2026-11-29): risk 角色 verdict 是 LLM 原样透传, veto 位可能是
        # ""/[]/{}/0.0 或词集外字符串 —— 统一走 mid/ebb 闸同一 resolve_veto。
        # 不可解析 = 风险未知 → needs_review (旧 bool() 会把未知读成未否决静默放行,
        # 或把「待复核」读成明确否决丢失复核状态); 缺省/null 口径与 BC-09 一致 = 未否决。
        raw_veto = (rk or {}).get("veto")
        veto, veto_violation = resolve_veto(raw_veto)
        veto_unknown = veto_violation is not None
        if veto_unknown:
            logger.warning("ebb 快审 %s final.veto 不可解析 %r ⇒ needs_review", code, raw_veto)
            needs_review = True
        cont = cand.get("continuation") or {}
        if not isinstance(cont, dict):
            cont = {}
        continuation = bool(cont.get("prev_limit") or cont.get("pool_theme"))
        # R6: 主题延续股 technical 0.4 门槛豁免 (独苗条款不适用)
        tc_min = 0.0 if continuation else 0.4
        # R5: 本链只做已 fire 标的 (D1.5/D1) 的确认/加仓, 未 fire 机械否决;
        # 逐分钟编排路径 (minute_mode) 保留 #3811 自身追买纪律, 不受此闸
        in_fire = plain in fired
        # admitted 只认布尔 True: 字符串 "false" 的 bool() 为 True, 会误放行
        admitted = (
            (rk or {}).get("admitted") is True
            and lm_pass
            and tc_score >= tc_min
            and not veto
            and (in_fire or minute_mode)
        )
        entry = dict(cand)
        entry["reviews"] = {
            "landmine": {
                "pass": _landmine_pass(lm),
                "flags": list(lm.get("flags") or []) if lm else [],
                "evidence": [
                    _evidence_id(code, "landmine"),
                    str((lm or {}).get("reason") or "角色缺产出"),
                ],
            },
            "technical": {
                "score": tc_score,
                "notes": f"[{_evidence_id(code, 'technical')}] {str((tc or {}).get('notes') or '角色缺产出')}",
                "evidence": [_evidence_id(code, "technical"), f"9:35 涨幅 {cand.get('pct')}%"],
            },
            "risk": {
                "notes": f"[{_evidence_id(code, 'risk')}] {str((rk or {}).get('notes') or '角色缺产出')}",
                "evidence": [_evidence_id(code, "risk"), "退潮分歧日仓位纪律"],
            },
        }
        final: dict[str, Any] = {
            "admitted": admitted and not needs_review,
            "grade": str((rk or {}).get("grade") or "C"),
            "position_cap": _clamp_cap((rk or {}).get("position_cap"), cfg.ebb_position_cap_pct),
            "veto": veto,
            "needs_review": needs_review,
            "filter": "llm_quick",
            "fire": in_fire,  # R5 追入降级确认信号: 是否当日已 fire
            "continuation": continuation,  # R6 主题延续度豁免标记
        }
        if veto_unknown:
            # 留痕（与 high_pool 的 unknown_risk_bits 同口径）：未知风险位逐项记录，
            # 不静默折成「明确未否决」。
            final["unknown_risk_bits"] = ["veto"]
        entry["final"] = final
        entries.append(entry)
    llm_result: dict[str, Any] = {
        "date": today.isoformat(),
        "mode": "ebb_mid",
        "filter_mode": "llm_quick",
        "day_mode": day_mode,
        "generated_at": _now_iso(),
        "strong_boards": primary.get("strong_boards") or [],
        "entries": entries,
    }
    # R3-29 清账 (2026-09-17): 闸门终值必须在**落盘前**回写 payload —— 旧实现只把
    # 闸结论写进旁路 gate_report，而 `ebb/minute_loop.py` 是按 `run_quick_filter` 的
    # **返回值**决定逐分钟纸面成交的 ⇒ 被闸门否决的条目照样成交（纸面持仓/成交与
    # 「ebb 池质量」统计同样被污染）。`mid_pool_gate.apply_gate_admitted` 的 docstring
    # 早已把该契约写明，另三个池（high_pool / call_auction_pool / horizon_pools）都在
    # 落盘前回写，ebb 是唯一漏网泳道。此处用**内存** payload 过闸并回写，不重读刚写的
    # 文件 ⇒ 无「先写脏稿再改」窗口；返回值 = 落盘内容 = 闸门终值，三者一次对齐。
    gate_report = ebb_gate.validate_mid_pool(llm_result)
    apply_gate_admitted(llm_result, gate_report)
    _write_mid(cfg, today, llm_result, stamp)
    launch_result = _post_gate(cfg, today, stamp=stamp, launch=launch, report=gate_report)
    if launch_result is not None:
        llm_result["launch"] = launch_result
    return llm_result


def _write_mid(cfg: IntelConfig, today: _dt.date, result: dict[str, Any], stamp: str = "") -> None:
    # R2-B8 (盲审F2-N2): 原子写 —— gate_ebb_mid_pool 读侧活读, 半写即炸链
    # (day_flag B8-W7 同型理由)
    from my_trader_pkg.common.atomic_io import atomic_write_json

    atomic_write_json(cfg.ebb_dir / f"mid_pool_{today.strftime('%Y%m%d')}{stamp}.json", result)
    write_heartbeat(
        "ebb_quick_filter",
        data_dir=cfg.data_dir,
        ts=_now_iso(),
        date=today,
        stamp=stamp or "",
        filter_mode=result.get("filter_mode"),
        entries_n=len(result.get("entries") or []),
    )


def _post_gate(
    cfg: IntelConfig,
    today: _dt.date,
    *,
    stamp: str = "",
    launch: bool,
    report: dict[str, Any] | Unknown | None = None,
) -> dict[str, Any] | None:
    """闸门校验 + 条件拉引擎 (admitted>0 才拉; 空池合法不拉).

    `report` 非空时直接消费调用方算好的报告并落盘 —— 避免重读刚写下的文件，
    也避免「算报告的输入」与「回写 payload 的输入」两条口径分叉；
    为空则退回「从盘上读 payload 过闸」的路径（CLI / 重跑）。
    """
    if report is None or is_unknown(report):
        report = ebb_gate.gate_ebb_mid_pool(cfg, today, stamp=stamp)
    else:
        ebb_gate.write_gate_report(cfg, today, report, stamp=stamp)
    if report is None or is_unknown(report):
        return launcher.observe_ebb_launch(cfg, today, None) if launch else None
    admitted = ebb_gate.admitted_codes_from_report(report)
    logger.info("ebb 闸门: %d 过 / %d 闸", report["admitted_n"], report["gated_n"])
    # A1 台账记账 (Agent SPEC §10.2): 快审+闸门跑完即落一行, 失败只告警不炸链
    try:
        from my_trader_pkg.intel.agent_ledger import record as _record_run

        _record_run(
            cfg.db_path,
            role="R2-fast",
            engine="intel.llm-batch",
            task="ebb_quick_filter",
            model_tier="flash",
            status="ok",
            n_outputs=len(admitted),
            artifacts=[],
            evidence_ids=[],
            gate=f"gated_n={report.get('gated_n')}",
            biz_date=today.isoformat(),
        )
    except Exception:
        logger.warning("agent_runs 记账失败 (ebb_quick_filter)", exc_info=True)
    if not launch:
        return None
    return launcher.observe_ebb_launch(cfg, today, admitted)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="退潮分歧日中级池快速过滤")
    parser.add_argument("--date", default="", help="YYYYMMDD (默认今日)")
    parser.add_argument("--no-launch", action="store_true", help="只出池不拉仿真引擎")
    args = parser.parse_args(argv)
    # 债-07 (L14 收敛): 委托 logging_setup 统一 drop-in (与各进程入口同格式).
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_LOG_FORMAT, ensure_basic_logging

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    # 计划任务 bat 独立入口不经过 run_batch, 须自加载 .env (GLM_API_KEY 等)
    try:
        from my_trader_pkg.env_utils import load_dotenv

        load_dotenv(Path(__file__).resolve().parents[3] / ".env")
    except Exception:
        logger.debug("load_dotenv 失败 (忽略)", exc_info=True)
    from my_trader_pkg.intel.source_registry import business_day

    today = (
        _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        if args.date
        else business_day()
    )
    cfg = IntelConfig.from_env()
    try:
        result = run_quick_filter(cfg, today, launch=not args.no_launch)
    except Exception:
        logger.exception("ebb quick_filter 失败")
        return 1
    logger.info(
        "完成: filter_mode=%s 条目 %d 仿真引擎=%s",
        result.get("filter_mode"),
        len(result.get("entries") or []),
        (result.get("launch") or {}).get("status"),
    )
    return 0


__all__ = ["run_quick_filter", "main", "_landmine_pass"]


if __name__ == "__main__":
    import sys

    sys.exit(main())
