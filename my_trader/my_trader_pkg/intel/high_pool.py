"""高级池生成 — 中级池 (规则版) 上的七角色极简快审 (09:28 前落盘; 用户裁决 2026-08-21).

两代并存裁决 (2026-09-13, 架构收敛 SPEC 20260913 C-01): 老漏斗链与五泳道
(lt/mt/ms/st/bc) **并行不替代** —— 本链维持运营 (当前唯一活跃池成员册);
转替代的量化门槛 = 连续 4 周新泳道各层成员册非空且老链对应层停止消费
(满足后须再行裁决, 不自动退役)。档案:
docs/architecture_decisions/archive/20260913-pool-two-gen-coexistence.md。

时序: 09:25 撮合 → auction_rank 规则过滤落中级池 (≤09:27) → 本模块
七角色极简快审落高级池 (≤09:28) → horizon 细分三池 (≤09:29:30) →
策略 09:30 消费 (2026-08-21 时序裁决: 09:29→09:28 收紧, 给细分池留窗口).

极简模式 (vs DSH 深度评审的边界):
- 批次 LLM 快审走 intel.llm (§2.5 裁决: 高频确定性批量推理自研轻客户端,
  DSH 会话开销不满足 2 分钟时限); 深度抽检仍走 DSH headless (P3-3.4).
- 每角色零工具调用、单次批量判定, 证据 = auction_rank 规则层查询结果
  (sqlite 真实查询), 证据 ID 命名 call_rule_<dim>_<code6> (符合
  mid_pool_gate TOOL_ID_RE; 口径登记于 workflow.md 极简模式节).
- 口径唯一权威 = dsh/intel_review/presets/*.md 运行时读入, 禁止复制改写.

角色 → 阶段: phase1 = A1/A2/A3/A4 并行; phase2 = A5 bull/bear 并行
(仅 A1-A4 全过标的); phase3 = A6 风控 (position_cap + 独立否决).
LLM 不可用/角色失败 → 对应条目 needs_review=true 诚实降级, 不编造.

**C1 快照不可变 (2026-09-29 实机事故回归)**: 同一业务日**只写一次**权威快照
``high_pool_<date>.json``; 晚跑 (哨兵收尸后的自动重跑 / 补跑) 一律**不覆盖**它,
改落归档快照 ``high_pool_<date>__r<NNN>.json`` (带 ``run_seq`` / ``snapshot_id``
区分)。事故: 2026-09-28 09:25 首跑 3 只 admitted → 11:29 哨兵判「疑似挂死」
收尸重跑 → 11:30 把同一路径覆写成 30 条全 rejected (角色失败形态) ⇒ D1 /
horizon / paper pf 泳道全链读到空池 (当日 ``no_universe`` 空跑)。
契约: ``.trae/rules/pool_contract.md`` §1 C1 + ``.trae/rules/pool_write_retract_guard.md``
§0「数据源失败 ≠ 空结论, 报错分支不撤回不覆盖」。

**只有「有效结论」才能占用权威快照槽 (2026-09-29 盲审 BLOCK P1 修复)**: 失败形态
payload (**上游不可得**: ``no_mid_pool`` / ``mid_pool_not_auction_rule`` / 竞价面零行的
``empty_mid_pool``; **LLM 角色全失败**: 逐条诚实降级、零 admitted, 见
``_llm_roles_all_failed``) **不占** ``high_pool_<date>.json`` (只落归档),
否则「失败首跑」会把空结论提升为不可变权威快照, 当日再无任何修复路径 (上游恢复
后的健康跑只落 ``__r002``, D1 / horizon / paper pf 当天永久空池, 契约 §6 的
「补跑修复」失效)。反向同理: 权威槽若已被失败形态 (含本次修复前代码留下的历史
形态) 占用, 首个**有效结论**可**接管**同一路径 —— 那不是「改写早于自己的快照」
(C1 保护的对象), 而是把非法占用换成当日第一份真结论。逐 note 定性见
``run_high_pool`` docstring 的规则表。

用法: python -m my_trader_pkg.intel.high_pool [--date YYYYMMDD]
"""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime as _dt
import json
import logging
import time
from pathlib import Path
from typing import Any

from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.intel import llm
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.heartbeat import write_heartbeat
from my_trader_pkg.intel.preset_paths import resolve_presets_dir
from my_trader_pkg.intel.scoring import safe_float

logger = logging.getLogger("intel.high_pool")

_PRESETS_DIR = resolve_presets_dir(Path(__file__))
# 快审温度 (2026-08-21 裁决): 0 = 确定性最大化, 压跑次间波动
# (一致性验收口径=重跑差异<10%; temperature=0 降低但无法完全消除
# 非确定性 — 采样平手/浮点噪声仍在, 验收期持续跟踪)
_QUICK_REVIEW_TEMPERATURE = 0.0
_ROLE_PRESET = {
    "purity": "a1_purity.md",
    "landmine": "a2_landmine.md",
    "technical": "a3_technical.md",
    "sentiment": "a4_sentiment.md",
    "bull": "a5_debate_bull.md",
    "bear": "a5_debate_bear.md",
    "risk": "a6_risk.md",
}
_PHASE1_TIMEOUT = 40.0  # 2026-08-21 收紧 45→40 (落盘时限 09:29→09:28)
_PHASE2_TIMEOUT = 30.0  # 40→30 同上
_PHASE3_TIMEOUT = 30.0  # 40→30 同上
# 墙钟总预算 (2026-08-22): 09:25 管线启动 → 必须 ≤09:28 落盘给 horizon
# 留窗. 08-21 实证 high_pool generated_at=09:55 —— 根因=requests timeout
# 只卡「无字节空窗」, GLM 慢吐 token 可拖十数分钟; as_completed 无总超时
# 把相位钉死. 墙钟到点即收口, 未完成角色当失败 → R10 规则兜底, 不断链.
_WALL_BUDGET_SEC = 90.0
# HP-N02：发布前保留余量 —— 合成条目、闸门校验与落盘不吃 LLM 阶段预算。
# 各阶段预算统一从「全段单调 deadline − 余量」派生，终审不另起第二个计时器。
_PUBLISH_RESERVE_SEC = 2.0
_MAX_CANDIDATES = 30  # 高级池快审规模闸 (超截断, 防 prompt 膨胀超时限)


def load_preset(filename: str) -> str:
    """读入 preset 口径文件 (缺失返空串 + WARN). 共用: horizon_pools 复用."""
    p = _PRESETS_DIR / filename
    try:
        return p.read_text(encoding="utf-8").strip()
    except OSError:
        logger.warning("preset 缺失: %s", p)
        return ""


def _evidence_id(code: str, kind: str) -> str:
    """规则层证据 ID (call_rule_<kind>_<code6>, 符合 gate TOOL_ID_RE)."""
    return f"call_rule_{kind}_{code.split('.')[0]}"


def _candidate_pack(entry: dict[str, Any]) -> str:
    """单候选证据包 (规则层查询结果 → 角色快审输入)."""
    ev = entry.get("evidence") or {}
    ann = "; ".join(d.get("title", "") for d in (ev.get("announcements") or [])[:3])
    news = "; ".join(d.get("title", "") for d in (ev.get("news") or [])[:3])
    # context 三信号 (2026-08-21 补盲: 赛意信息高位利好兑现实证)
    ctx = entry.get("context") or {}
    ctx_parts: list[str] = []
    g = ctx.get("gain_14d")
    if g is not None:
        ctx_parts.append(
            f"14日涨幅 {g * 100:+.1f}%" + (" (过热)" if ctx.get("overheat_14d") else "")
        )
    if ctx.get("us_overnight_negative"):
        ctx_parts.append("隔夜美股利空: " + ", ".join(ctx.get("us_down_names", [])[:3]))
    if ctx.get("theme_headwind"):
        ctx_parts.append("题材逆风(隔夜美股同题材下跌)")
    if ctx.get("theme_tailwind"):
        ctx_parts.append("题材顺风(隔夜美股同题材暴涨, R8)")
    ctx_txt = (" | 上下文: " + "; ".join(ctx_parts)) if ctx_parts else ""
    return (
        f"- {entry['code']} {entry.get('name', '')} 竞价涨幅 {entry.get('pct')}% "
        f"(rank {entry.get('rank')}, 初级池={'是' if entry.get('in_primary_pool') else '否'}"
        f"{', ' + str(entry.get('primary_grade')) + '级' if entry.get('primary_grade') else ''})"
        f" | 公告: {ann or '无'} | 新闻: {news or '无'} | 美股映射: {'有' if ev.get('us_map') else '无'}"
        f"{' | 初级池事件: ' + str(entry.get('primary_event') or '') if entry.get('primary_event') else ''}{ctx_txt}"
    )


extract_json_obj = llm.extract_json_obj  # 首个完整对象提取仅由 llm 实现。


def parse_research_verdicts(
    text: str,
    *,
    required_dims: tuple[str, ...] = (),
) -> dict[str, dict[str, Any]]:
    """长/中线研究快审共用的类型边界；非法结论视作未产出，不伪造否决。

    JSON 布尔值不得用字符串真值替代，评分和已提供维度须为 0..1 有限数。
    同码重复结论存在歧义，整只留待重审。调用方提供各泳道必需维，缺维不准入。
    """
    parsed = extract_json_obj(text)
    if not parsed or not isinstance(parsed.get("verdicts"), list):
        return {}
    out: dict[str, dict[str, Any]] = {}
    seen: set[str] = set()
    for verdict in parsed["verdicts"]:
        if not isinstance(verdict, dict):
            continue
        code = verdict.get("code")
        if not isinstance(code, str) or not code:
            continue
        if code in seen:
            out.pop(code, None)
            continue
        seen.add(code)
        dims = verdict.get("dims")
        if type(verdict.get("fit")) is not bool or not isinstance(dims, dict):
            continue
        if any(dim not in dims for dim in required_dims):
            continue
        values = [verdict.get("score"), *dims.values()]
        if any(type(v) not in (int, float) or not 0.0 <= v <= 1.0 for v in values):
            continue
        out[code] = verdict
    return out


def research_review_state(entry: dict[str, Any]) -> dict[str, Any]:
    """限定复核结果所属的池条目身份与写后版本。"""
    return {
        key: entry.get(key)
        for key in ("code", "entered_at", "hypothesis_id", "entry_price", "next_review", "payload")
    }


def restore_research_review_entries(
    entries: list[dict[str, Any]],
    admissions: list[dict[str, Any]],
    *,
    active_entries: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """发布前从同日同层已提交台账恢复结果，补齐进程中断时尚未发布的条目。"""
    current_states = {row["code"]: research_review_state(row) for row in active_entries}
    restored: dict[str, dict[str, Any]] = {}
    for row in admissions:
        try:
            payload = json.loads(row.get("payload") or "{}")
        except (TypeError, ValueError) as exc:
            logger.warning(
                "复核恢复跳过无效准入日志: code=%s error_type=%s",
                row.get("code"),
                type(exc).__name__,
            )
            continue
        item = payload.get("review_entry") if isinstance(payload, dict) else None
        code = row.get("code")
        if (
            isinstance(item, dict)
            and code in current_states
            and item.get("code") == code
            and payload.get("review_state") == current_states[code]
        ):
            restored[str(code)] = item
    # 本次失败或候选冲突覆盖历史成功，不能用旧结论遮住当前降级。
    for entry in entries:
        if entry["final"].get("needs_review") or entry["code"] in restored:
            restored[entry["code"]] = entry
    return list(restored.values())


_CAP_POSITION_PCT = 4.0  # 逆风档仓位上限 (%)


def _apply_context_cap(
    final: dict[str, Any], debate: dict[str, Any], ctx: dict[str, Any]
) -> dict[str, Any]:
    """机械降档: 过热/题材逆风 且非多方占优 → grade ≤B 且 cap ≤4%.

    2026-08-21 用户裁决补盲 (赛意信息实证): 14 交易日 +24%~38% 高位 +
    隔夜美股科技连跌, 公告利好高开即兑现收 -0.46% —— LLM 评级未吸收
    位置/外围风险, 规则层机械兜底 (风控机械优先, 不依赖 LLM 遵从)。
    多方占优不受限 (强趋势确认时可穿透逆风)。
    """
    headwind = bool(ctx.get("overheat_14d") or ctx.get("theme_headwind"))
    if not headwind or debate.get("verdict") == "多方占优":
        return final
    reasons: list[str] = []
    if ctx.get("overheat_14d"):
        reasons.append("14日过热")
    if ctx.get("theme_headwind"):
        reasons.append("题材逆风")
    changed = False
    if final.get("grade") in ("S", "A"):
        final["grade"] = "B"
        changed = True
    cap = str(final.get("position_cap") or "0%")
    try:
        cap_v = float(cap.rstrip("%"))
    except ValueError:
        cap_v = 0.0
    # ED-H12 / paper_portfolio.md 登记 (2026-08-22 未修遗留, 2026-09-22 落码):
    # 占位 "0%" 的 cap_v=0 此前不触发降档, 消费侧 compute_caps 对 <=0 走
    # PAPER_DEFAULT_CAP_PCT (10%) → 逆风档对占位条目事实性失效。按登记意图
    # 「在 _apply_context_cap 对占位补写 4%, 不要再改 compute_caps 把 0% 当禁开」:
    # cap_v<=0 (缺字段占位/非法值) 在逆风档显式落 4%, (0,4] 已比 4% 紧的保持原值。
    if cap_v > _CAP_POSITION_PCT or cap_v <= 0:
        final["position_cap"] = f"{_CAP_POSITION_PCT:g}%"
        changed = True
    if changed:
        final["notes"] = (
            str(final.get("notes") or "") + f" | 上下文降档({'/'.join(reasons)},非多方占优)"
        ).strip(" |")
    return final


def _call_role(
    role: str,
    instruction: str,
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
            # 生产路径: temperature=0 压跑次间波动 (一致性验收)
            return llm.call(
                system,
                user,
                tier=tier,
                max_tokens=max_tokens,
                timeout=timeout,
                temperature=_QUICK_REVIEW_TEMPERATURE,
            )

    preset = load_preset(_ROLE_PRESET[role])
    system = (
        f"{preset}\n\n极简快审模式 (开盘前时限): 零工具调用, 只基于下方候选证据包"
        f"逐只输出判定; 证据不足时如实给保守结论, 禁止编造。{instruction}"
    )
    user = "候选证据包:\n" + "\n".join(packs)
    try:
        text = call_fn(system, user, tier="flash", max_tokens=2048, timeout=timeout)
    except llm.IntelLLMUnavailable as e:
        logger.warning("角色 %s LLM 不可用: %s", role, e)
        return {}
    parsed = extract_json_obj(text)
    if not parsed or not isinstance(parsed.get("verdicts"), list):
        logger.warning("角色 %s 输出解析失败", role)
        return {}
    out: dict[str, dict[str, Any]] = {}
    for v in parsed["verdicts"]:
        if isinstance(v, dict) and v.get("code"):
            out[str(v["code"])] = v
    return out


def _wait_role_results(
    futures: dict[concurrent.futures.Future[Any], str],
    timeout: float,
) -> dict[str, dict[str, dict[str, Any]]]:
    """收相位结果; timeout 到点不再等 (未完成角色视为空 → 上层规则兜底).

    08-21 教训: as_completed 不带 timeout 时, 单次 HTTP 只要还在滴字节
    就不会触发 requests timeout, 相位可被拖到开盘后.
    """
    out: dict[str, dict[str, dict[str, Any]]] = {}
    if timeout <= 0:
        return out
    try:
        for fut in concurrent.futures.as_completed(futures, timeout=timeout):
            dim = futures[fut]
            try:
                out[dim] = fut.result(timeout=0)
            except Exception:
                logger.warning("角色 %s 异常", dim, exc_info=True)
                out[dim] = {}
    except concurrent.futures.TimeoutError:
        unfinished = [d for f, d in futures.items() if not f.done()]
        logger.warning("相位墙钟超时 %.1fs, 未完成角色=%s", timeout, unfinished)
    return out


def _stage_remaining(wall_start: float) -> float:
    """全段单调 deadline 的剩余可用于 LLM 阶段的秒数（已扣发布余量）。"""
    return _WALL_BUDGET_SEC - _PUBLISH_RESERVE_SEC - (time.monotonic() - wall_start)


def run_high_pool(
    cfg: IntelConfig,
    today: _dt.date,
    *,
    llm_call_fn: Any = None,
    max_workers: int = 4,
) -> dict[str, Any]:
    """读中级池 (规则版) → 三相位七角色快审 → 高级池 payload (未落盘).

    **结论定性规则表** (每值一行; ``conclusion_valid`` 键随之落盘, ``run_and_persist``
    据此决定本轮能否占用当日权威快照槽 —— 见 ``_next_snapshot_path``):

    - ``no_mid_pool`` → **失败形态** (不占权威槽)。依据: 当日
      ``mid_pool_<date>.json`` 不存在 —— ``auction_rank.run_auction_rank`` 只在
      ``fetch_open_rank`` 正常返回后才写该文件; 取数抛错则文件不落 (休市走
      ``skip_<date>.json`` + ``note=skipped``, 同样不落) ⇒ 文件缺席 = 上游未交付。
    - ``mid_pool_unreadable`` → **失败形态** (不占权威槽, HP-N03)。依据: 中级池文件在但
      损坏 / 不可读 / 形状不符, 上游产物不可用, 与 ``no_mid_pool`` 同待遇。
    - ``mid_pool_not_auction_rule`` → **失败形态** (不占权威槽)。依据: 文件在但
      ``mode != "auction_rule"``, 当日**规则版**上游结论不可得 —— 形态未知, 不猜、
      更不当「无候选」的空结论 (``pool_write_retract_guard`` §3: 取数函数失败形态
      禁止与正常空结果同形)。
    - ``empty_mid_pool`` 且 ``rank_total <= 0`` / 缺失 → **失败形态** (不占权威槽)。
      依据: ``rank_total = len(ranked)`` 是「竞价面交付」的唯一现存读数
      (``auction_rank.build_mid_pool``); 零行/无该键 = 排名未交付 (证不出),
      与「候选真的为空」不可区分 ⇒ 按失败形态处理。
    - ``empty_mid_pool`` 且 ``rank_total > 0`` → **有效结论** (可占权威槽)。依据:
      全市场竞价排名已交付, 空 entries 来自规则层 (可投性统一闸 / 消息面窗口) 逐条
      剔除 ⇒ 「无候选」是**结论**而非故障 —— 与 ``pool_write_retract_guard`` §3
      防复发清单「有效空结论 (无候选/动量缺失) → 仍撤回」同口径 (两态分钉: 见
      ``tests/audit_regression/test_audit_20260929_pool_snapshot_immutability.py``)。
    - 无 ``note`` 且 **LLM 角色全失败** → **失败形态** (不占权威槽)。判据见
      ``_llm_roles_all_failed``: 无一条终审来自 LLM (``llm_used=False``) + 逐条 A1-A4
      角色全部 ``reviews[*].failed`` + ``admitted_n == 0``。依据: 逐条终审都只是
      「角色无产出」的诚实降级 (``notes`` = 「角色失败, 诚实降级不编造」), 池空是
      **故障读数**而非「无候选」结论 —— 与 commit 正文对实机 11:30 那份 30 条全
      rejected 的定性同名; 若占槽, LLM 恢复后的健康跑只落 ``__r002`` ⇒ 当日
      D1 / horizon / paper 全链永久空池 (与上游失败形态占槽同型)。同一 helper 在读侧
      (历史 payload) 复用 ⇒ 修复前旧代码已落盘的同形态 canonical (无 ``conclusion_valid``
      键) 亦由健康晚跑接管 (见 ``_is_valid_conclusion`` 判据 2b)。
    - 其余无 ``note`` 形态 (三相位跑完, ``mode=auction_fast7``) → **有效结论** (可占
      权威槽)。含**部分**角色失败但仍有 LLM 产出的诚实降级条目 (``needs_review``
      逐条置位) —— 落盘形态不变, 由既有钉子
      (``tests/test_intel_auction_pipeline.py::TestHighPoolR10FailedDimsKillers``) 钉住。
    """
    mid_path = cfg.data_dir / "mid_pool" / f"mid_pool_{today.strftime('%Y%m%d')}.json"
    if not mid_path.exists():
        return _upstream_failure(today, "no_mid_pool")
    # HP-N03：中级池文件损坏 / 不可读 / 形状不符 = 上游产物不可用，走上游失败形态
    # （conclusion_valid=False，不占当日权威快照槽），保留已有有效快照；不得让异常逃逸
    # 成整批崩溃，也不得把坏文件读成「无候选」的有效空结论。
    try:
        mid = json.loads(mid_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:  # UnicodeDecodeError / JSONDecodeError ⊂ ValueError
        logger.warning("中级池文件不可读或损坏 %s: %r", mid_path, exc)
        return _upstream_failure(today, "mid_pool_unreadable")
    if not isinstance(mid, dict) or not isinstance(mid.get("entries", []), list):
        logger.warning("中级池文件形状不符 (非对象或 entries 非列表): %s", mid_path)
        return _upstream_failure(today, "mid_pool_unreadable")
    if mid.get("mode") != "auction_rule":
        return _upstream_failure(today, "mid_pool_not_auction_rule")
    candidates = list(mid.get("entries", []))[:_MAX_CANDIDATES]
    if not candidates:
        # 同一 note 两态分钉 (定性依据见 docstring 规则表): 竞价排名已交付
        # (``rank_total > 0``) 的空候选集是**结论**; 证不出交付 (零行/无键) 的是
        # 上游失败形态 —— 后者不得占用当日权威快照槽。
        rank_total = mid.get("rank_total")
        return {
            "date": today.isoformat(),
            "entries": [],
            "note": "empty_mid_pool",
            _CONCLUSION_VALID: isinstance(rank_total, int)
            and not isinstance(rank_total, bool)
            and rank_total > 0,
        }
    packs = [_candidate_pack(e) for e in candidates]

    # phase1: A1-A4 并行
    instructions = {
        "purity": (
            '输出 {"verdicts":[{"code","pass":true|false,"score":0.0-1.0,'
            '"reason":"≤30字"}]} — 逐只判受益纯度 (公告/新闻与标的主业的相关性).'
        ),
        "landmine": (
            '输出 {"verdicts":[{"code","pass":true|false,"flags":["负向结论或空"],'
            '"reason":"≤30字"}]} — 证据包中可见的解禁/ST/减持/诉讼类负向信号排查; '
            "证据包未覆盖的维度不臆断, pass 保守给 true 并在 reason 注明."
        ),
        "technical": (
            '输出 {"verdicts":[{"code","score":0.0-1.0,"notes":"≤40字"}]} — '
            "仅凭竞价涨幅/排名与情报强度给竞价动能分 (极简模式不拉 K 线)."
        ),
        "sentiment": (
            '输出 {"verdicts":[{"code","stage":"启动|发酵|高潮|退潮",'
            '"sector_rank":整数或null,"notes":"≤30字"}]} — 题材情绪阶段判断.'
        ),
    }
    wall_start = time.monotonic()
    deadline_hit = False
    # HP-N02：各阶段停因 (wall_timeout=阶段内逾限收口; budget_exhausted=开阶段前预算已尽)
    stage_stops: dict[str, str] = {}

    def _remain() -> float:
        return _stage_remaining(wall_start)

    dim_results: dict[str, dict[str, dict[str, Any]]] = {}
    p1_budget = min(_PHASE1_TIMEOUT, max(0.0, _remain()))
    ex1 = concurrent.futures.ThreadPoolExecutor(max_workers=max_workers)
    try:
        futures = {
            ex1.submit(
                _call_role,
                dim,
                instructions[dim],
                packs,
                llm_call_fn=llm_call_fn,
                timeout=p1_budget,
            ): dim
            for dim in _REVIEW_DIMS
        }
        dim_results = _wait_role_results(futures, p1_budget)
    finally:
        # wait=False: 墙钟到点后不等慢 LLM (with 退出默认 wait=True
        # 会把 08-21 的 30 分钟再等回来)
        ex1.shutdown(wait=False, cancel_futures=True)
    if len(dim_results) < len(_REVIEW_DIMS):
        deadline_hit = True
        stage_stops["phase1"] = "wall_timeout"

    # phase2: A5 bull/bear (仅 A1-A4 全过标的) 并行
    # HP-N01：两项必要裁决都须明确为真才进入后续付费与限时阶段；明确否决、缺键、
    # 词集外取值（未知）一律不进入，未知转待复核，不以真默认值放行。
    from my_trader_pkg.intel.mid_pool_gate import as_bool_tri as _as_bool_tri

    passed = [
        e
        for e in candidates
        if all(
            _as_bool_tri((dim_results.get(dim) or {}).get(e["code"], {}).get("pass")) is True
            for dim in ("purity", "landmine")
        )
    ]
    debate: dict[str, dict[str, str]] = {}
    p2_budget = min(_PHASE2_TIMEOUT, max(0.0, _remain()))
    if passed and p2_budget > 1.0:
        passed_packs = [_candidate_pack(e) for e in passed]
        ex2 = concurrent.futures.ThreadPoolExecutor(max_workers=2)
        try:
            futures2 = {
                ex2.submit(
                    _call_role,
                    "bull",
                    '输出 {"verdicts":[{"code","arg":"≤120字多方论证"}]} — 强制多方立场.',
                    passed_packs,
                    llm_call_fn=llm_call_fn,
                    timeout=p2_budget,
                ): "bull",
                ex2.submit(
                    _call_role,
                    "bear",
                    '输出 {"verdicts":[{"code","arg":"≤120字空方论证"}]} — 强制空方立场.',
                    passed_packs,
                    llm_call_fn=llm_call_fn,
                    timeout=p2_budget,
                ): "bear",
            }
            side = _wait_role_results(futures2, p2_budget)
        finally:
            ex2.shutdown(wait=False, cancel_futures=True)
        if "bull" not in side or "bear" not in side:
            deadline_hit = True
            stage_stops["phase2"] = "wall_timeout"
        bull_r, bear_r = side.get("bull") or {}, side.get("bear") or {}
        for e in passed:
            b = (bull_r.get(e["code"]) or {}).get("arg", "")
            s = (bear_r.get(e["code"]) or {}).get("arg", "")
            verdict = "分歧"
            if b and not s:
                verdict = "多方占优"
            elif s and not b:
                verdict = "空方占优"
            debate[e["code"]] = {"bull": b, "bear": s, "verdict": verdict}
    elif passed:
        deadline_hit = True
        stage_stops["phase2"] = "budget_exhausted"

    # phase3: A6 风控 (position_cap + 独立否决)
    # HP-N02：与阶段一、二同一套有界收口 (_wait_role_results + 非等待 shutdown)。
    # 旧实现同步 _call_role 只受 requests 的「无字节空窗」约束, 风控代理慢吐字节或
    # 自动重试即可把整段拖过 09:28。逾限/预算已尽 → 风控缺席, 不进 R10 规则放行。
    risk_r: dict[str, dict[str, Any]] = {}
    p3_budget = min(_PHASE3_TIMEOUT, max(0.0, _remain()))
    if passed and p3_budget > 1.0:
        passed_packs = [_candidate_pack(e) for e in passed]
        ex3 = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        try:
            futures3 = {
                ex3.submit(
                    _call_role,
                    "risk",
                    '输出 {"verdicts":[{"code","admitted":true|false,"grade":"S|A|B|C",'
                    '"position_cap":"如6%","veto":true|false,"notes":"≤40字"}]} — '
                    "position_cap 遵循 v3 §7 仓位表 (先手/半路 ≤6% 等), 一票否决独立行使. "
                    "上下文含过热(14日涨幅高)/题材逆风(隔夜美股同题材下跌)的标的, "
                    "非多方占优时 grade ≤B 且 position_cap ≤4% (高位利好兑现风险).",
                    passed_packs,
                    llm_call_fn=llm_call_fn,
                    timeout=p3_budget,
                ): "risk",
            }
            risk_side = _wait_role_results(futures3, p3_budget)
        finally:
            ex3.shutdown(wait=False, cancel_futures=True)
        if "risk" not in risk_side:
            deadline_hit = True
            stage_stops["phase3"] = "wall_timeout"
        risk_r = risk_side.get("risk") or {}
        if not risk_r and _remain() <= 0:
            deadline_hit = True
    elif passed:
        deadline_hit = True
        stage_stops["phase3"] = "budget_exhausted"
    risk_stop = stage_stops.get("phase3")

    # 合成 entries (schema 同 mid_pool_gate 校验口径)
    # R10 (2026-08-21): A6 风控角色无产出但 A1-A4 有结论 → 规则兜底终审
    # (2026-08-21 实证: A6 未产出致 29/30 拒收, 全链仅 1 只 admitted;
    # 复用 ebb fallback 同款口径: 追高>8% 剔 / 14日过热>30% 剔 /
    # 其余 admitted B 4%, filter=rule_fallback 与 LLM 快审口径分离)
    # 2026-08-26 修正 (审计实证): 兜底改按「逐条目 rv 缺失」判定 —— 08-26
    # A1 纯度拒 29/30 后 A6 只评审 1 只, risk_r 整体非空使旧条件失配, 29 只
    # 落入 else 分支被误标「A6 未产出, 默认拒收」(真实原因=未过 A1-A4) 且
    # needs_review 被闸门回写抹掉; 未过 A1-A4 独立分支如实归因, 不再怪罪 A6。
    passed_codes = {e["code"] for e in passed}
    entries: list[dict[str, Any]] = []
    # 审计 W1-D4-01 (2026-09-15): LLM 布尔位一律严格解析, 禁止 bool() 强转 ——
    # ``bool("false") is True`` 会把模型的否定读成通过, 机械闸看到的已是清洗过的
    # 真布尔, 无违例可拦。非 bool 且非明确真假字面量 → 回退既定缺省 (不猜)。
    from my_trader_pkg.intel.mid_pool_gate import as_bool_strict, as_bool_tri

    def _unparsed_pass_mark(verdict: dict[str, Any]) -> dict[str, str]:
        """pass 位不可解析的留痕：缺键 → missing；有值但词集外 → ambiguous。"""
        raw = verdict.get("pass")
        if as_bool_tri(raw) is not None:
            return {}
        return {"pass_unparsed": "missing" if raw is None else "ambiguous"}

    for e in candidates:
        code = e["code"]
        reviews: dict[str, Any] = {}
        for dim in _REVIEW_DIMS:
            v = (dim_results.get(dim) or {}).get(code)
            eid = _evidence_id(code, dim)
            if v is None:
                reviews[dim] = {
                    "pass": True,  # nosec B105 —— bandit 误报: 字典键 "pass" 被当密码变量, 实为快审通过标记
                    "score": 0.0,
                    "evidence": [f"[{eid}] 角色 {dim} 快审失败, 无结论"],
                    "failed": True,
                }
                continue
            if dim == "purity":
                reviews[dim] = {
                    "pass": as_bool_tri(v.get("pass")),
                    "score": safe_float(v.get("score")),
                    "evidence": [f"[{eid}] {v.get('reason', '')}"],
                    **_unparsed_pass_mark(v),
                }
            elif dim == "landmine":
                flags = [str(f) for f in (v.get("flags") or [])]
                reviews[dim] = {
                    "pass": as_bool_tri(v.get("pass")),
                    "flags": [
                        f"[{_evidence_id(code, 'lm' + str(i))}] {f}" for i, f in enumerate(flags)
                    ]
                    or [f"[{_evidence_id(code, 'lmok')}] 无负向信号"],
                    "evidence": [f"[{eid}] {v.get('reason', '')}"],
                    **_unparsed_pass_mark(v),
                }
            elif dim == "technical":
                reviews[dim] = {
                    "score": safe_float(v.get("score")),
                    "notes": f"[{eid}] {v.get('notes', '')}",
                    "evidence": [f"[{eid}] 竞价动能 {e.get('pct')}% rank{e.get('rank')}"],
                }
            else:  # sentiment
                # F-03 (2026-10-03 审计 D12-1): sector_rank 不再裸透传 —— LLM 输出
                # NaN 字面量经 json 解析成 float('nan') 直达 payload, 落盘点
                # atomic_write_json(allow_nan=False) 抛 ValueError → 当日高级池断链。
                # 与同段 score 的 safe_float 先例 (:556/:571) 一致消毒; prompt 允许
                # null (无排名), 保留 null 语义不折成 0.0 (UI/前端按 null 不显示)。
                sr = v.get("sector_rank")
                reviews[dim] = {
                    "stage": str(v.get("stage") or "启动"),
                    "sector_rank": None if sr is None else safe_float(sr),
                    "evidence": [f"[{eid}] {v.get('notes', '')}"],
                }
        db = debate.get(code) or {"bull": "", "bear": "", "verdict": "未辩论(未过A1-A4)"}
        rv = risk_r.get(code)
        failed_dims = [dim for dim in _REVIEW_DIMS if reviews[dim].get("failed")]
        # BC-N02：purity/landmine 的 pass 不可解析 → 风险位未知，不得读成通过。
        unknown_dims = [
            f"{dim}.pass" for dim in ("purity", "landmine") if reviews[dim].get("pass") is None
        ]
        # 明确否决（非角色失败）才是确定性拒收；缺失或不可解析走诚实降级待复核。
        explicit_reject = any(
            reviews[dim].get("pass") is False and not reviews[dim].get("failed")
            for dim in ("purity", "landmine")
        )
        if code not in passed_codes and explicit_reject:
            # 未过 A1 纯度/排雷快审 → A6 不评审该标的; 确定性拒收并如实归因
            # (08-26 实证: 29/30 属此类, 旧实现误标「A6 未产出, 默认拒收」)
            final = {
                "admitted": False,
                "grade": "C",
                "position_cap": "0%",
                "veto": False,
                "notes": "未过 A1 纯度/排雷快审, 不入风控评审",
                "needs_review": False,
                "filter": "phase1_reject",
            }
        elif rv is not None and code in passed_codes:
            veto_state = as_bool_tri(rv.get("veto"))
            unknown_bits = [*unknown_dims, *(["veto"] if veto_state is None else [])]
            final = {
                "admitted": as_bool_strict(rv.get("admitted"), default=False) and not unknown_bits,
                "grade": str(rv.get("grade") or "C"),
                "position_cap": str(rv.get("position_cap") or "0%"),
                "veto": bool(veto_state),
                "notes": str(rv.get("notes") or ""),
                "needs_review": bool(failed_dims) or bool(unknown_bits),
            }
            if unknown_bits:
                final["unknown_risk_bits"] = unknown_bits
        elif code in passed_codes and risk_stop is not None:
            # HP-N02：终审逾墙钟/预算已尽 → 风控缺席。R10 只覆盖「A6 及时返回但无产出」,
            # 逾限不得以规则兜底冒充完整终审事实; 诚实降级待复核、不准入, 并留阶段停因。
            final = {
                "admitted": False,
                "grade": "C",
                "position_cap": "0%",
                "veto": False,
                "notes": f"A6 风控终审未完成({risk_stop}), 诚实降级不编造 (R10 不覆盖逾限)",
                "needs_review": True,
                "filter": "rule_fallback",
                "risk_stage_stop": risk_stop,
            }
        elif failed_dims or unknown_dims:
            # 模块纪律：角色失败诚实降级。R10 只覆盖「A1-A4 有结论、仅 A6 空」。
            # 缺失 purity/landmine 曾被 .get("pass", True) 算进 passed，再被本分支
            # 写成 needs_review=False 放行，D1/paper 吃进未审票。
            final = {
                "admitted": False,
                "grade": "C",
                "position_cap": "0%",
                "veto": False,
                "notes": "角色失败, 诚实降级不编造 (R10 不覆盖 A1-A4 失败)",
                "needs_review": True,
                "filter": "rule_fallback",
            }
            if unknown_dims:
                final["unknown_risk_bits"] = list(unknown_dims)
        else:
            # A6 无产出 (整体或部分空产出) → 规则兜底终审 (R10):
            # 追高>8 剔 / 14日过热>30 剔 / 其余 B 4%
            from my_trader_pkg.intel.auction_rank import _OVERHEAT_GAIN_14D

            pct = float(e.get("pct") or 0.0)
            g = (e.get("context") or {}).get("gain_14d")
            if pct > 8.0:
                final = {
                    "admitted": False,
                    "grade": "C",
                    "position_cap": "0%",
                    "veto": True,
                    "notes": "规则兜底: 竞价涨幅>8% 不追 (R10)",
                    "needs_review": False,
                    "filter": "rule_fallback",
                }
            elif g is not None and g > _OVERHEAT_GAIN_14D:
                final = {
                    "admitted": False,
                    "grade": "C",
                    "position_cap": "0%",
                    "veto": True,
                    "notes": "规则兜底: 14日涨幅过热 (R10)",
                    "needs_review": False,
                    "filter": "rule_fallback",
                }
            else:
                final = {
                    "admitted": True,
                    "grade": "B",  # 规则兜底不给高分 (无 A6 评审背书)
                    "position_cap": "4%",
                    "veto": False,
                    "notes": "规则兜底: A6 无产出, 按追高/过热规则降级放行 (R10)",
                    "needs_review": False,
                    "filter": "rule_fallback",
                }
        final = _apply_context_cap(final, db, e.get("context") or {})
        entries.append(
            {
                "code": code,
                "event_id": f"{code}:auction_{today.strftime('%Y%m%d')}",
                "reviews": reviews,
                "debate": db,
                "final": final,
                "context": e.get("context") or {},
            }
        )
    elapsed_ms = int((time.monotonic() - wall_start) * 1000)
    if elapsed_ms > int(_WALL_BUDGET_SEC * 1000):
        deadline_hit = True
    from my_trader_pkg.intel.decision_meta import decision_meta

    llm_used = any((e.get("final") or {}).get("filter") != "rule_fallback" for e in entries)
    return {
        "date": today.isoformat(),
        "mode": "auction_fast7",
        "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
        "meta": decision_meta(engine="intel.llm-batch", llm_enabled=llm_used),
        "candidates_n": len(candidates),
        "elapsed_ms": elapsed_ms,
        "deadline_hit": deadline_hit,
        "stage_stops": stage_stops,
        "wall_budget_sec": _WALL_BUDGET_SEC,
        "entries": entries,
        # 三相位跑完 ⇒ 原则上有效结论 (可占当日权威快照槽; 角色失败已被逐条诚实降级)。
        # 例外: 「LLM 角色全失败」退化形态 (llm_used=False + 逐条角色 failed + 零 admitted)
        # 是**故障读数**而非结论 ⇒ 与上游失败形态同待遇, 不占槽 (2026-09-29 盲审 P1
        # 同型第二处; 判据见 ``_llm_roles_all_failed``)。
        _CONCLUSION_VALID: not _llm_roles_all_failed(entries, llm_used=llm_used),
    }


# ── 「有效结论 / 权威快照槽」判据已抽至 high_pool_conclusion (2026-09-29,
# 棘轮 python_large_files 大文件阈值): 保留**重导出**, 既有测试经
# high_pool.<name> 访问, 入口与语义不变。
# 合并注记 (2026-09-30, 独立审计 #6710): master #6697 的「瞬态读不接管」
# 四态化 (``_canonical_holds_valid_conclusion`` → ``_canonical_slot_state``)
# 已随抽取结构带入 high_pool_conclusion —— 两边语义并集, 入口仍在此。
from my_trader_pkg.intel.high_pool_conclusion import (
    _CONCLUSION_VALID,
    _REVIEW_DIMS,
    _SNAPSHOT_ARCHIVE_MARK as _SNAPSHOT_ARCHIVE_MARK,
    _canonical_slot_state as _canonical_slot_state,
    _is_valid_conclusion,
    _llm_roles_all_failed,
    _llm_used_from_evidence as _llm_used_from_evidence,
    _next_snapshot_path,
    _upstream_failure,
)


def run_and_persist(cfg: IntelConfig, today: _dt.date, **kwargs: Any) -> dict[str, Any]:
    """生成 + 落盘 + 心跳. LLM 全不可用时诚实产出 (全 needs_review).

    同一业务日**首份有效结论**写权威快照 ``high_pool_<date>.json`` (run_seq=1); 之后
    任何一轮 (**重跑/补跑**, 含哨兵收尸自动重跑) 都不改写它, 落归档快照
    ``high_pool_<date>__r<NNN>.json`` (run_seq≥2) —— 见 ``_next_snapshot_path``。

    **上游不可得的失败形态** (``conclusion_valid=False``: ``no_mid_pool`` /
    ``mid_pool_not_auction_rule`` / 竞价面零行的 ``empty_mid_pool``, 见
    ``run_high_pool`` 规则表) **不占**权威槽 (只落归档): 否则「失败首跑」会把空结论
    提升为不可变权威快照, 当日再无修复路径。反向自愈: 权威槽若被失败形态 (含修复前
    代码留下的历史形态) 占用, 首个有效结论接管同一路径。
    """
    payload = run_high_pool(cfg, today, **kwargs)
    out_dir = cfg.data_dir / "high_pool"
    out_dir.mkdir(parents=True, exist_ok=True)
    day = today.strftime("%Y%m%d")
    conclusion_valid = _is_valid_conclusion(payload)
    # 纪律闸门自动校验 (必要功能缺口补齐 2026-08-21): 高级池是最终防线,
    # 落盘前跑 mid_pool_gate 同口径 schema+证据 ID 校验, 产 gate_report;
    # 闸门强制后的 admitted/needs_review 经 apply_gate_admitted 回写 payload
    # —— 下游 (D1/horizon/策略 worker) 读到的即闸门终值, 否决/待复核条目
    # 不再漏入候选域 (2026-08-21 24h 复审写而不读缺口收口).
    from my_trader_pkg.common.atomic_io import atomic_write_json
    from my_trader_pkg.common.audit import exclusive_file_lock
    from my_trader_pkg.intel.mid_pool_gate import apply_gate_admitted, validate_mid_pool
    from my_trader_pkg.intel.pool_read_contract import attach_pool_envelope

    gate_report = validate_mid_pool(
        {"date": payload["date"], "entries": payload.get("entries", [])}
    )
    apply_gate_admitted(payload, gate_report)
    # 同池同日的选槽、快照及对应闸门报告共用一把锁，锁名避开快照前缀。
    with exclusive_file_lock(out_dir / f".high_pool_{day}.lock"):
        path, run_seq = _next_snapshot_path(out_dir, day, conclusion_valid=conclusion_valid)
        payload["run_seq"] = run_seq
        payload = attach_pool_envelope(
            payload,
            source="high_pool",
            snapshot_id=path.stem,
            as_of=_dt.datetime.now(tz=_dt.UTC),
            conclusion_valid=conclusion_valid,
        )
        report_path = out_dir / f"gate_report_{path.name}"
        atomic_write_json(path, payload)
        atomic_write_json(report_path, gate_report)
    if not conclusion_valid:
        # 可见信号 (不改契约): 失败形态不占槽 ⇒ **下游本轮拿不到池** (canonical 缺席,
        # ``decision.load_high_pool_candidates`` 读空)。日志 + 心跳 (``conclusion_valid``
        # / ``admitted_n`` / ``snapshot_id`` 指向归档) 双留痕, 不是静默丢结论。
        _entries = payload.get("entries") or []
        logger.warning(
            "本轮非有效结论 (note=%r, meta.llm_enabled=%s, entries=%d, admitted=%d) "
            "→ 不占当日权威快照槽, 下游本轮拿不到池; 落归档快照: %s",
            payload.get("note", ""),
            (payload.get("meta") or {}).get("llm_enabled"),
            len(_entries),
            sum(1 for e in _entries if (e.get("final") or {}).get("admitted")),
            path,
        )
    elif run_seq > 1:
        logger.warning(
            "同日权威快照已存在 → 本轮不覆盖它 (pool_contract C1), 落归档快照: %s",
            path,
        )
    # 准入留痕 (SPEC 20260824 §9.1): 闸门终值逐条落 pool_admission_log, 供周度
    # cohort 对照。SM-3 (2026-12-01): 只在**结论有效且写权威槽**时写 —— 归档轮
    # (``__rNNN``, 下游不消费) 的 admitted 与结论无效轮 (故障 ≠ 空结论) 的
    # rejected 都会伪造账本事实; 归档明细仍留在快照与心跳, 信息不丢。
    if conclusion_valid and run_seq == 1:
        from my_trader_pkg.intel.store import IntelStore

        st = IntelStore(cfg.db_path)
        try:
            admission_rows: list[tuple[str, str, str, str, str, str]] = []
            for e in payload.get("entries", []):
                code = str(e.get("code") or "").split(".")[0]
                if not code:
                    continue
                final = e.get("final") or {}
                if final.get("veto"):
                    admission_rows.append(
                        (today.isoformat(), "high", code, "rejected", "veto", "{}")
                    )
                elif final.get("admitted") and not final.get("needs_review"):
                    admission_rows.append((today.isoformat(), "high", code, "admitted", "", "{}"))
                elif final.get("needs_review"):
                    admission_rows.append(
                        (today.isoformat(), "high", code, "rejected", "needs_review", "{}")
                    )
                else:
                    admission_rows.append(
                        (today.isoformat(), "high", code, "rejected", "not_reviewed", "{}")
                    )
            st.log_admissions(admission_rows)
        finally:
            st.close()
    admitted = sum(1 for e in payload.get("entries", []) if e.get("final", {}).get("admitted"))
    write_heartbeat(
        "high_pool",
        data_dir=cfg.data_dir,
        date=today,
        entries_n=len(payload.get("entries", [])),
        admitted_n=admitted,
        gate_admitted_n=gate_report.get("admitted_n"),
        gate_ok=gate_report.get("ok"),
        elapsed_ms=payload.get("elapsed_ms"),
        deadline_hit=payload.get("deadline_hit", False),
        note=payload.get("note", ""),
        # 本轮定性 (失败形态 = 未占权威槽): 心跳是「最近一轮」信号, 必须自报
        # 它是失败形态还是有效结论 —— 否则 no_mid_pool 的空池读数会被当成结论。
        conclusion_valid=conclusion_valid,
        # 心跳是「最近一轮」信号 (必须每轮刷新, 否则哨兵判活失真), 但须自报
        # 它读的是哪份快照 —— 否则「心跳 admitted_n=0」与「权威快照 3 只」
        # 会被误读成同一天的自相矛盾。
        run_seq=run_seq,
        snapshot_id=payload["snapshot_id"],
    )
    logger.info(
        "高级池落盘: %s (entries %d, admitted %d, 闸门 admitted %d)",
        path,
        len(payload.get("entries", [])),
        admitted,
        gate_report.get("admitted_n"),
    )
    # A1 台账记账 (Agent SPEC §10.2): 跑完即落一行, 失败只告警不炸链
    try:
        from my_trader_pkg.intel.agent_ledger import record as _record_run

        _record_run(
            cfg.db_path,
            role="R2-fast",
            engine="intel.llm-batch",
            task="high_pool",
            model_tier="flash",
            status="ok",
            n_outputs=len(payload.get("entries", [])),
            artifacts=[str(path), str(report_path)],
            evidence_ids=[],
            gate=f"gate_ok={gate_report.get('ok')}",
            biz_date=today.isoformat(),
        )
    except Exception:
        logger.warning("agent_runs 记账失败 (high_pool)", exc_info=True)
    return payload


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="高级池七角色极简快审")
    parser.add_argument("--date", default="", help="YYYYMMDD (默认今日)")
    args = parser.parse_args(argv)
    # 债-07 (L14 收敛): 委托 logging_setup 统一 drop-in (与各进程入口同格式).
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_LOG_FORMAT, ensure_basic_logging

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    # 计划任务 bat 独立入口不经过 run_batch, 须自加载 .env (GLM_API_KEY 等),
    # 否则 LLM 全降级、高级池 admitted 恒 0 (2026-08-21 实盘缺口).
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
        logger.exception("high_pool 失败")
        # 计划任务跑在 pythonw (stderr 被吞), 崩溃 traceback 必须自落文件,
        # 否则链头静默失败无从排障 (2026-08-21 审计: 下游 decision 同款防御,
        # 链头两段此前缺失)
        import traceback

        err_dir = runtime_log_dir(root=Path(__file__).resolve().parents[2])
        try:
            err_dir.mkdir(parents=True, exist_ok=True)
            with (err_dir / "high_pool_error.log").open("a", encoding="utf-8") as f:
                f.write(f"--- {_project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat()} ---\n")
                f.write(traceback.format_exc())
        except OSError:
            logger.error("high_pool 崩溃日志写入失败", exc_info=True)
        return 1
    return 0


if __name__ == "__main__":
    import sys

    sys.exit(main())


__all__ = ["extract_json_obj", "load_preset", "run_and_persist", "run_high_pool"]
