"""高级池「有效结论 / 权威快照槽」判据与落盘路径 (自 high_pool 抽出).

抽取背景 (2026-09-29): high_pool.py 越过 1000 行棘轮上限, 把「结论定性 +
快照槽选择」这一整簇**逐字搬迁**到此, 语义/判据/顺序/日志文案零改动;
high_pool 侧保留同名再导出 (既有 high_pool.<name> 访问入口不变)。

_REVIEW_DIMS 一并迁入: 它是本簇 _llm_roles_all_failed 的判据维度, 父模块
run_high_pool 亦消费 —— 单一权威定义在此, 父模块经再导出使用 (非双实现)。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from pathlib import Path
from typing import Any

# 与父模块同一 logger 对象 (getLogger 单例) —— 日志名/级别/采集面零变化。
logger = logging.getLogger("intel.high_pool")

#: 快审 A1-A4 角色维度 (写侧与读侧判据共用)。
_REVIEW_DIMS = ("purity", "landmine", "technical", "sentiment")


# ── C1 快照不可变 (pool_contract §1; 2026-09-28 实机事故回归) ──────────────
# 同一业务日**首跑**写权威快照 ``high_pool_<date>.json``; 之后任何一轮 (哨兵
# 收尸后的自动重跑 / 补跑) 一律不改写它, 改落**归档快照**。理由是读侧形状:
# 5 个读方 (``decision.load_high_pool_candidates`` / ``horizon_pools`` /
# ``pool_universe_provider`` / ``pools_ui`` / ``consistency_batch``) 全部按
# **裸路径**读 ``high_pool_<date>.json`` 且不声明 as-of (契约 C2 未落地) ⇒
# 该路径只能承载「当日第一份」, 晚跑结论另立文件才叫「不覆盖旧快照」。
# 后缀**不含日期数字** ⇒ retention 按首段日期正常滚动清理 (不会落进
# 「区间命名不清理」分支); 命名与 ``snapshot_id`` 一一对应。
_SNAPSHOT_ARCHIVE_MARK = "__r"

#: 「本 payload 是有效结论」判据键 (2026-09-29 盲审 BLOCK P1)。``False`` = 上游/数据源
#: 不可得的**失败形态** ⇒ 不得占用当日权威快照槽 (逐 note 定性见 ``run_high_pool``)。
_CONCLUSION_VALID = "conclusion_valid"

#: 定性为「上游不可得」的 note 全集 (仅用于**旧版 payload** 无 ``_CONCLUSION_VALID``
#: 键时的兼容推断; 新写 payload 一律带显式键)。``empty_mid_pool`` 故意不在集合里 ——
#: 它是两态 note (rank_total 判交付), 旧版无 rank_total 时按 ``entries`` 为空判无效。
_UPSTREAM_FAILURE_NOTES = frozenset({"no_mid_pool", "mid_pool_not_auction_rule"})


def _llm_used_from_evidence(
    entries: list[dict[str, Any]], meta: dict[str, Any] | None
) -> bool | None:
    """**读侧**从 payload 自身证据反推「本轮终审是否来自 LLM」(``None`` = 不可判)。

    单源纪律: 本函数只负责把「payload 里写着什么」翻译成第一门条件的真值, 三条判据
    （含本门）仍只在 ``_llm_roles_all_failed`` 里判定一次 —— 写侧 (``run_high_pool``)
    显式传自算布尔值, 读侧 (历史 payload) 传 ``None`` 由本函数反推, 同一 helper /
    同一三门条件 ⇒ 同一 payload 不可能有两种判读。

    - ``meta.llm_enabled is True``, 或任一条目 ``final.filter`` 是**显式非**
      ``rule_fallback`` 的值 ⇒ ``True`` (LLM 参与过的直接证据, 优先采信; 冲突时
      取「有 LLM 参与」的保守方向);
    - ``meta.llm_enabled is False`` ⇒ ``False`` (审计面显式声明本轮 LLM 未参与);
    - 逐条 ``final.filter`` **显式**声明为 ``rule_fallback`` ⇒ ``False``
      (与写侧 ``any(filter != "rule_fallback")`` 表达式同一判据, 只是反向读);
    - 其余 (payload 不带这些证据字段 / 形态不可判) ⇒ ``None`` —— **无证据即保守**:
      调用方据此维持「有效结论」判读, 绝不推翻不可变权威槽的现有内容。
    """

    def _filter_of(entry: dict[str, Any]) -> Any:
        final = entry.get("final")
        return final.get("filter") if isinstance(final, dict) else None

    if isinstance(meta, dict) and meta.get("llm_enabled") is True:
        return True
    filters = [_filter_of(e) for e in entries]
    if any(f is not None and f != "rule_fallback" for f in filters):
        return True
    if isinstance(meta, dict) and meta.get("llm_enabled") is False:
        return False
    if filters and all(f == "rule_fallback" for f in filters):
        return False
    return None


def _llm_roles_all_failed(
    entries: list[dict[str, Any]],
    *,
    llm_used: bool | None = None,
    meta: dict[str, Any] | None = None,
) -> bool:
    """本 payload 是否为「LLM 角色全失败」退化形态 (⇒ 不得占用当日权威快照槽)。

    判据 (三条**同时**成立才判失败形态, 刻意收窄以免把部分失败形态误判 —— 「闸不得开得
    过大」, 后者由 ``TestHighPoolR10FailedDimsKillers`` 钉住):

    1. ``llm_used`` 为假 —— 没有任何条目的终审来自 LLM (``filter != "rule_fallback"``
       的条目一个都没有)。A6 有产出即便全数否决也属**有效结论** (池空是结论);
       **写侧**显式传入本轮自算的布尔值; **读侧** (历史已落盘 payload) 传 ``None``
       ⇒ 由 ``_llm_used_from_evidence`` 从 payload 自身证据反推, 反推不出
       (``None`` = 证据字段缺失 / 形态不可判) ⇒ 本判据**不成立** (缺证据绝不推翻
       不可变权威槽, 判为有效结论);
    2. 逐条 ``reviews`` 的 A1-A4 角色**全部**带 ``failed=True`` (``_REVIEW_DIMS``) ——
       「一个快审角色都没给出结论」;
    3. 无一条目 ``admitted`` —— 与 1/2 互为印证: 全角色失败时 ``passed`` 只是
       「结论缺失即默认放行」的假象, 终审一律诚实降级为 ``admitted=False`` +
       ``needs_review=True``。

    依据 ``pool_write_retract_guard.md`` §0「数据源失败 ≠ 空结论」+ 2026-09-28 实机
    11:30 重跑形态 (3 条候选逐条全 rejected): 这是**故障**读数 ⇒ 不占权威槽, 留给
    后续健康跑接管 (否则 LLM 恢复后的健康跑只落归档, 当日永久空池)。**读侧复用同一
    helper** 是为了让修复前旧代码已落盘的同形态 canonical (无 ``conclusion_valid`` 键)
    也能被健康晚跑接管 —— 自愈不止对新写 payload 生效。
    """
    if llm_used is None:
        llm_used = _llm_used_from_evidence(entries, meta)
        if llm_used is None:
            return False
    if llm_used or not entries:
        return False

    def _dim_failed(reviews: dict[str, Any], dim: str) -> bool:
        """``reviews[dim].failed is True`` 严格读数 (缺失/结构异常 ⇒ ``False``)。"""
        rv = reviews.get(dim)
        return isinstance(rv, dict) and rv.get("failed") is True

    for e in entries:
        final = e.get("final")
        if isinstance(final, dict) and final.get("admitted"):
            return False
        reviews = e.get("reviews")
        if not isinstance(reviews, dict):
            # 形态不可判 (历史 payload 无 ``reviews`` / 结构异常) ⇒ 不判失败形态:
            # 读侧入口面对的是盘上文件, 结构异常必须回落到保守分支而非抛异常。
            return False
        if not all(_dim_failed(reviews, dim) for dim in _REVIEW_DIMS):
            return False
    return True


def _upstream_failure(today: _dt.date, note: str) -> dict[str, Any]:
    """上游不可得的失败形态 payload (空 entries + 定性 note + 显式 ``conclusion_valid=False``)。

    与 ``run_high_pool`` 的正常返回**同形但不同性**: entries 为空是「无结论」, 不是
    「无候选」。依据 ``pool_write_retract_guard.md`` §0「数据源失败 ≠ 空结论」——
    该形态不得占当日权威快照槽, 否则当日池**再无修复路径** (P1)。
    """
    return {
        "date": today.isoformat(),
        "entries": [],
        "note": note,
        _CONCLUSION_VALID: False,
    }


def _is_valid_conclusion(payload: dict[str, Any]) -> bool:
    """高级池只认显式 conclusion_valid；旧数据仅由启动前转换器处理。"""
    # 一次迁移后仅显式严格布尔为结论权威，旧形状交启动前转换处理。
    return payload.get(_CONCLUSION_VALID) is True


def _canonical_slot_state(canonical: Path) -> str:
    """权威槽状态: "empty" / "invalid"(可被有效结论接管) / "valid"(不可动) / "unreadable"(不可动).

    2026-09-29 24h 审计: 瞬态读失败 (``OSError``: Windows 共享冲突/杀毒独占/
    瞬态 IO 错误, ``PermissionError`` 是其子类) 与内容损坏 (JSON 解析失败) 必须
    **分开** —— 前者无法证明槽内不是有效结论, 接管会无归档覆写当日唯一有效
    结论 (C1 不可变契约违约); fail-safe 判「不可动」, 本轮有效结论落归档槽
    (诚实留痕, 权威槽零覆写风险)。

    (本函数自 high_pool 抽出时即携带 master #6697 的四态化形态 —— 独立审计
    #6710 合并注记 2026-09-30, 取代抽取前的 ``_canonical_holds_valid_conclusion``
    两态形态; 分支语义以 OSError 不接管为准。)
    """
    try:
        canonical.stat()
    except FileNotFoundError:
        return "empty"
    except OSError:
        logger.warning(
            "权威快照槽不可检查；无法证明非有效结论，本轮不接管: %s", canonical, exc_info=True
        )
        return "unreadable"
    try:
        payload = json.loads(canonical.read_text(encoding="utf-8"))
    except ValueError:
        logger.warning(
            "权威快照内容损坏 (JSON 解析失败), 视为无效占用 (待有效结论接管): %s",
            canonical,
            exc_info=True,
        )
        return "invalid"
    except OSError:
        logger.warning(
            "权威快照瞬态不可读 (OSError) —— 无法证明非有效结论, 本轮不接管"
            " (有效结论落归档槽, 权威槽零覆写风险): %s",
            canonical,
            exc_info=True,
        )
        return "unreadable"
    if not isinstance(payload, dict):
        return "invalid"
    return "valid" if _is_valid_conclusion(payload) else "invalid"


def _next_snapshot_path(
    out_dir: Path, day: str, *, conclusion_valid: bool = True
) -> tuple[Path, int]:
    """本轮快照落盘路径 + ``run_seq`` (权威槽 = 1, 归档槽 ≥ 2)。

    规则 (2026-09-29 盲审 P1 起):

    - 本轮是**有效结论** 且 权威槽空缺或被**无效内容**占用 (失败形态/损坏) →
      写权威槽 (``run_seq`` = 1)。接管失败形态占用的路径**不是**改写旧快照
      (C1 保护的对象), 而是把非法占用换成当日第一份真结论; 权威槽**瞬态不可读**
      (OSError) 时不得接管 —— 无法证明非有效结论, 本轮落归档 (20260929 24h 审计)。
    - 其余一律落归档槽 ``high_pool_<day>__r<NNN>.json`` (``run_seq`` ≥ 2, 取「已有
      归档数 + 2」并跳过残留占用); ``conclusion_valid=False`` 的失败形态**永不**占
      权威槽, 但照样落归档 (诚实留痕: 失败轮次也要可观测)。
    """
    canonical = out_dir / f"high_pool_{day}.json"
    if conclusion_valid:
        state = _canonical_slot_state(canonical)
        if state in ("empty", "invalid"):
            if state == "invalid":
                logger.warning(
                    "权威快照内容是失败形态/损坏 → 本轮有效结论接管同一路径 "
                    "(契约 §6 补跑修复; 非改写旧快照): %s",
                    canonical,
                )
            return canonical, 1
    seq = len(list(out_dir.glob(f"high_pool_{day}{_SNAPSHOT_ARCHIVE_MARK}*.json"))) + 2
    while True:
        path = out_dir / f"high_pool_{day}{_SNAPSHOT_ARCHIVE_MARK}{seq:03d}.json"
        if not path.exists():
            return path, seq
        seq += 1
