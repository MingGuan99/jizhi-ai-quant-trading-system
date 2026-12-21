export { BacktestPage } from './BacktestPage'
// P1-3 修复 (2026-07-22): re-export SharedBacktestView 供 App.tsx 通过目录路径引用,
// 消除 arch-convergence-gate dead module 误判 (扫描仅检测 backtest 目录内相对 import).
// 使用 import + export (非 export...from) 让 arch-gate 的 import 正则能匹配到.
import { SharedBacktestView } from './SharedBacktestView'
export { SharedBacktestView }