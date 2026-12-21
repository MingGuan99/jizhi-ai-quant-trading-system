/**
 * 题材五态展示色调 (M3 概念层, SPEC §6.4.2)
 *
 * 纯展示语义 —— 影子期零行为消费: 该色调只用于面板徽标配色, 不参与任何评分/
 * 门槛/交易决策。五态判定唯一权威在后端 `intel/theme_stage.py`, 前端只渲染。
 *
 * 独立文件而非从 MarketStatePanel 导出: 组件文件导出非组件常量会触发
 * react-refresh/only-export-components 警告 (本仓「无新增警告」纪律)。
 */
export function themeStageTone(stage: string): string {
  if (stage === '发酵') return 'bg-emerald-100 text-emerald-700'
  if (stage === '启动') return 'bg-sky-100 text-sky-700'
  if (stage === '高潮') return 'bg-amber-100 text-amber-700'
  if (stage === '退潮') return 'bg-orange-100 text-orange-700'
  if (stage === '冰点') return 'bg-slate-100 text-slate-600'
  return 'bg-muted text-muted-foreground'
}
