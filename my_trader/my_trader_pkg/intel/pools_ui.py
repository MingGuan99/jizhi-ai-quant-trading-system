"""股票池 UI 目录与只读加载 —— 池身份 / SLA / 代码归一 / deployed 落盘.

设计权威: ``docs/股票池前端可视化_SPEC_20260823.md``.
路径只走 ``IntelConfig`` / ``McConfig``; 原子写复用 ``atomic_write_json``.
日期一律 ``now_cn().date()``. 禁止改写 ``high_pool``.

P2-17 大文件拆分（2026-10-23 起, 第四刀终态）: 本文件是拆分后的**纯 re-export 薄壳**
——身份注册表与只读文件基础见 ``pools_ui_registry``, 部署生命周期见
``pools_ui_deploy``, 分析查询见 ``pools_ui_analytics``, 成员加载见
``pools_ui_members``, 目录身份与读取净化基础（parse_biz_date / review_fields /
catalog / _identity）见 ``pools_ui_catalog``; 本模块 re-export 全量名单保持既有
import 面不变, 测试经 ``pools_ui.<name>`` 的 monkeypatch 缝以本模块属性为解析点.
壳内仅保留 ``now_cn`` 缝函数与 ``import time as _time`` 活缝
（test_pool_branch_gaps 经 ``pools_ui._time`` 补丁 sleep）.
"""

from __future__ import annotations

import logging
import time as _time
from datetime import datetime

from my_trader_pkg.intel.pools_ui_analytics import (
    _SIM_HOLDERS_CACHE,
    _SIM_HOLDERS_TTL_SEC,
    _parse_position_cap,
    attach_sim_holders,
    capacity_vs_turnover,
    clear_sim_holders_cache,
    cohort_evidence,
    cohort_performance,
    diff_pools,
    evidence,
    funnel,
    industry_distribution,
    member_trace,
    pool_conflicts,
    position_overlap,
    sim_holders_by_code,
    theme_concentration,
    universe_summary,
)
from my_trader_pkg.intel.pools_ui_catalog import (
    _DEBATE_KEYS,
    _FINAL_KEYS_BOOL,
    _FINAL_KEYS_TEXT,
    _FOUR_Q_KEYS,
    _LIST_MAX,
    _TEXT_MAX,
    _admitted_of,
    _as_float,
    _as_int,
    _clip_list,
    _clip_text,
    _decorate_deployed_meta,
    _extract_codes,
    _extract_json_codes,
    _identity,
    _json_entries,
    _member_base,
    _sanitize_debate,
    _sanitize_dim,
    _sanitize_final,
    _sanitize_reviews,
    _sla_state,
    _synthesize_mc_reviews,
    _version_label,
    catalog,
    load_catalog_node,
    load_current_members,
    parse_biz_date,
    review_fields,
)
from my_trader_pkg.intel.pools_ui_deploy import (
    DEPLOYABLE,
    HashConflict,
    PoolUiError,
    _deployed_lock,
    _deployed_path,
    _exclusive_lock,
    approve_deployed,
    d1_consumption_events,
    deploy_requires_review,
    find_d1_consumed_deployed,
    is_d1_consumed,
    is_deploy_default_member,
    list_deployed_archives,
    mark_d1_consumed,
    next_cn_trading_day,
    preview_deploy,
    previous_deploy_diff,
    read_deployed_for_d1,
    revoke_deployed,
    today_d1_likely_done,
    write_deployed,
)
from my_trader_pkg.intel.pools_ui_members import (
    BC_FUSING_NOTE,
    BC_HISTORICAL_NOTE,
    _BC_FUSING_NORMAL,
    _DATE_RE,
    _MS_TREND_PREFIX,
    _bc_projection_matches,
    _decorate_bc_env,
    _ebb_path,
    _horizon_path,
    _load_bc_primary,
    _load_json_members,
    _load_ms_trend_members,
    _load_primary,
    _mc_path,
    _st_preopen_result_proof,
    _st_projection_matches,
    bc_historical_pool_file_path,
    bc_pool_file_path,
    load_members,
)
from my_trader_pkg.intel.pools_ui_registry import (
    LANES,
    POOL_REGISTRY,
    PoolSpec,
    _BY_ID,
    _mtime_iso,
    _read_json,
    _read_json_document,
    _verify_dated_projection,
    content_hash,
    get_spec,
    normalize_code,
)

logger = logging.getLogger("intel.pools_ui")


def now_cn() -> datetime:
    from my_trader_pkg.common.tz_utils import now_cn as _now

    return _now()


__all__ = [
    "DEPLOYABLE",
    "HashConflict",
    "POOL_REGISTRY",
    "PoolSpec",
    "PoolUiError",
    "approve_deployed",
    "attach_sim_holders",
    "capacity_vs_turnover",
    "catalog",
    "cohort_performance",
    "content_hash",
    "d1_consumption_events",
    "deploy_requires_review",
    "diff_pools",
    "evidence",
    "find_d1_consumed_deployed",
    "funnel",
    "get_spec",
    "industry_distribution",
    "is_d1_consumed",
    "is_deploy_default_member",
    "list_deployed_archives",
    "load_catalog_node",
    "load_current_members",
    "load_members",
    "mark_d1_consumed",
    "member_trace",
    "next_cn_trading_day",
    "normalize_code",
    "parse_biz_date",
    "pool_conflicts",
    "position_overlap",
    "preview_deploy",
    "previous_deploy_diff",
    "read_deployed_for_d1",
    "review_fields",
    "revoke_deployed",
    "sim_holders_by_code",
    "theme_concentration",
    "today_d1_likely_done",
    "write_deployed",
]
