/** 回测域 localStorage / 持久化 key 单一事实源（R-P2-3） */

export const LS_BACKTEST_DRAFT = 'bt_draft'
export const LS_WF_DRAFT = 'bt_wf_draft'
export const LS_GRID_DRAFT = 'bt_grid_draft'
export const LS_TEMPLATES = 'bt_config_templates'
export const LS_JOB_TAGS = 'bt_tags'

/** Dashboard 结果备注（后接 jobId） */
export const LS_NOTES_PREFIX = 'bt_notes_'

/** Dashboard CollapsibleSection 开合记忆 */
export const LS_DASH_SECTION_CORE_CHARTS = 'bt_dash_section_core_charts'
export const LS_DASH_SECTION_TRADE_ANALYSIS = 'bt_dash_section_trade_analysis'
export const LS_DASH_SECTION_ANALYSIS = 'bt_dash_section_analysis'
export const LS_DASH_SECTION_BASELINE_DEPLOY = 'bt_dash_section_baseline_deploy'
export const LS_DASH_SECTION_NOTES = 'bt_dash_section_notes'

/** 密度模式（与历史 useDensity 的 bt_density 同 key，UiStore 为唯一权威） */
export const LS_DENSITY_MODE = 'bt_density'

// A2-1（2026-07-24）：向导高级步低频区块折叠状态
export const LS_WIZ_SECTION_EXTRA_VENUES = 'bt_wiz_section_extra_venues'
export const LS_WIZ_SECTION_EXEC_ALGOS = 'bt_wiz_section_exec_algos'
export const LS_WIZ_SECTION_CONDITIONAL = 'bt_wiz_section_conditional'
export const LS_WIZ_SECTION_DATA_QUALITY = 'bt_wiz_section_data_quality'
