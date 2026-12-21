/**
 * P2-3 命名约定 (2026-07-23):
 * - 路由/对外壳：BacktestView（本文件）
 * - 装配实现：BacktestPage（components/backtest/BacktestPage.tsx）
 * - 子域组件：*View / *Panel / *Dialog
 *
 * App 懒加载本模块；测试可直接引用 BacktestPage 或本别名。
 */
export { BacktestPage as BacktestView } from '@/components/backtest'