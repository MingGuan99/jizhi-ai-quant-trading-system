"""采集源**注册元数据类型**与受控枚举 (2026-09-14 从 source_registry 拆出).

为什么拆
========
``source_registry.py`` 越过质量棘轮的 1000 行上限 (防固化 SPEC §2.4「新大文件零豁免」),
而该文件 76% 的体积是 ``SOURCES`` 注册表数据本身 —— 数据不能拆 (拆了就没有「源清单唯一
权威」), 故把**类型与受控枚举**这一层分开: 它们是**契约**(改值要评审), 而 ``SOURCES``
是**实例**(登记源)。

**唯一权威关系不变**: ``source_registry`` 仍 import 本模块并**原样再导出**
(``SOURCES`` / ``SourceSpec`` / 各枚举的导入路径全部保持兼容), 消费方与测试无需改 import。

档位语义 (``backfill`` 字段)
============================
**唯一权威 = 采集 SPEC §10.1 分级表** (L1 可按任意历史日期重抓重建 / L2 可回溯但深度·
覆盖受限 / L3 历史不可重抓)。各源 note 只登记该源的**实测能力证据** (如「零日期参数」
「单列表页 30 日窗」「max_time 可达 ≈3 天」), **不得另立定义** —— 2026-09-13 审计发现:
jin10 条量化深度 vs gov_central 条「不具备按任意历史日期重抓」读感不一, 语义一律以
SPEC §10.1 为准。
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class SourceSpec:
    """单条采集源的注册元数据 (frozen 不可变)."""

    source_id: str  # 受控枚举, 注册表唯一键
    name: str  # 中文名
    category: str  # 公告/研报/互动/盘面/分类/快讯/政策/行情/日历
    channels: tuple[str, ...]  # intel_events / knowledge_rag / theme_support / market_data
    primary: str  # "模块:函数" 说明
    backup: str  # 备通道 (无则 "")
    frequency: str  # preopen/preauction/live/afterclose/weekly/ondemand
    incremental: str  # watermark_date/watermark_cursor/snapshot_full/scan_dir
    backfill: str  # L1/L2/L3（语义见采集 SPEC §10.1, 见模块 docstring）
    authority: float  # 源默认权威度
    doc_type: str  # 受控枚举 (documents.doc_type)
    watermark_key: str  # watermarks 表键 (缺省=source_id; zt_pool/lhb 共享 "zt_lhb")
    extra_fields: tuple[str, ...]  # extra_json 落库白名单
    retry: str  # none/fixed3/polite
    status: str  # active/degraded/blocked_on_upstream/retired
    retired_at: str = ""  # 停用日期 YYYY-MM-DD (status=retired 必填)
    shadow_until: str = ""  # 新源观察期截止 YYYY-MM-DD (§14.1: 期内只记健康度不进下游)
    note: str = ""


# ---- 受控枚举 (登记新值必须先改这里, 单测按此校验) ----
CATEGORIES: frozenset[str] = frozenset(
    {"公告", "研报", "互动", "盘面", "分类", "快讯", "政策", "行情", "日历"}
)
CHANNELS: frozenset[str] = frozenset(
    {"intel_events", "knowledge_rag", "theme_support", "market_data"}
)
FREQUENCIES: frozenset[str] = frozenset(
    {"preopen", "preauction", "live", "afterclose", "weekly", "ondemand"}
)
INCREMENTAL_MODES: frozenset[str] = frozenset(
    {"watermark_date", "watermark_cursor", "snapshot_full", "scan_dir"}
)
BACKFILL_LEVELS: frozenset[str] = frozenset({"L1", "L2", "L3"})
DOC_TYPES: frozenset[str] = frozenset(
    {
        "announcement",
        "research",
        "zt_pool",
        "lhb",
        # 龙虎榜「后验涨幅」独立源 (2026-11-20): 只承载上榜后 D1..D30, 落专用表
        # lhb_postmove (不写 documents; doc_type 仍登记以便枚举一致与未来落库)
        "lhb_postmove",
        "lhb_yybph",
        "jgdy",
        "minutes",
        "irm",
        "ths_concept",
        "ths_flow",
        "hot_rank",
        "flash",
        "policy",
        "market",
        "calendar",
    }
)
RETRY_POLICIES: frozenset[str] = frozenset({"none", "fixed3", "polite"})
#: 源声明/能力态受控枚举。``blocked_on_upstream`` (2026-11-20 新增): 上游**根本没有**
#: 所需接口/字段（非本方缺陷、非临时失败、非降级可自愈）⇒ 停止日频取数并留登记，
#: 由 ``note`` 写清侦察证据与可选后续；与 ``degraded``（可恢复的能力劣化）区分。
STATUSES: frozenset[str] = frozenset({"active", "degraded", "blocked_on_upstream", "retired"})

__all__ = [
    "BACKFILL_LEVELS",
    "CATEGORIES",
    "CHANNELS",
    "DOC_TYPES",
    "FREQUENCIES",
    "INCREMENTAL_MODES",
    "RETRY_POLICIES",
    "STATUSES",
    "SourceSpec",
]
