/**
 * StepAdvanced 选项常量与轻量工具（从 God 组件拆出，便于单测与复用）。
 */

export interface DataTypeInfo {
  value: string
  label: string
  /** 后端契约必返; 标 optional 对齐 catalog/data-types, undefined 走「无数据」分支 */
  has_data?: boolean
  description?: string
}

export const OMS_OPTIONS = [
  { value: 'NETTING', label: 'NETTING (净额结算)', description: '同一标的买卖相互抵消, 持仓为净额; 适合大多数单账户策略' },
  { value: 'HEDGING', label: 'HEDGING (对冲账户)', description: '买卖独立挂账可同时持有多空头寸; 适合套利/对冲策略' },
]

export const ACCOUNT_OPTIONS = [
  { value: 'CASH', label: 'CASH (现金账户)', description: '不允许融资, 仅用可用现金买入; 适合股票现货策略' },
  { value: 'MARGIN', label: 'MARGIN (保证金账户)', description: '允许融资融券, 支持杠杆; 适合期货/期权/做空策略' },
  { value: 'BETTING', label: 'BETTING (博彩账户)', description: '差价合约式结算, 不持标的; 仅供特殊场景' },
]

/** 与后端 _VALID_BOOK_TYPES 对齐：L1_MBP / L2_MBP / L3_MBO */
export const BOOK_OPTIONS = [
  { value: 'L1_MBP', label: 'L1 主买主卖 (仅最优买卖一档)' },
  { value: 'L2_MBP', label: 'L2 主买主卖 (多档价格簿)' },
  { value: 'L3_MBO', label: 'L3 主买卖盘 (含逐单委托)' },
]

export const CURRENCY_OPTIONS = [
  { value: 'CNY', label: 'CNY (人民币)' },
  { value: 'USD', label: 'USD (美元)' },
  { value: 'USDT', label: 'USDT (泰达币, 加密资产)' },
  { value: 'HKD', label: 'HKD (港币)' },
]

export const FILL_PRICE_MODE_OPTIONS = [
  { value: 'close', label: '当根收盘 (close)' },
  { value: 'next_open', label: '次日开盘 (next_open)' },
]

export const ADJUST_MODE_OPTIONS = [
  { value: 'none', label: '不复权' },
  { value: 'front', label: '前复权' },
  { value: 'back', label: '后复权' },
]

/** 2026-08-04 datadir 改造: 数据周期选项（与后端 _XT_PERIODS_WIRE 白名单对齐）.
 * '' = 默认（不传 data_period, 后端 legacy 行为） */
export const DATA_PERIOD_OPTIONS = [
  { value: '', label: '默认（日线）' },
  { value: '1m', label: '1 分钟' },
  { value: '5m', label: '5 分钟' },
  { value: '15m', label: '15 分钟' },
  { value: '30m', label: '30 分钟' },
  { value: '60m', label: '60 分钟' },
  { value: '1d', label: '日线' },
  { value: '1w', label: '周线' },
  { value: '1M', label: '月线' },
]

/** F2 收敛：catalog/data-types 失败时的本地兜底 */
export const DATA_TYPE_FALLBACK: DataTypeInfo[] = [
  { value: 'bar', label: 'bar K线', has_data: true },
  { value: 'tick', label: 'tick 逐笔（需 tick 数据）', has_data: false },
  { value: 'orderbook_deltas', label: 'orderbook_deltas 订单簿增量（需 L2/L3 数据）', has_data: false },
]

export const SIZING_METHOD_OPTIONS = [
  { value: 'equal_weight', label: '等权重', description: '每个标的分配相同权重, 不考虑波动率与相关性; 适合标的数少且风险相近的组合' },
  { value: 'kelly', label: 'Kelly 公式', description: '基于历史胜率与盈亏比的最优杠杆; 激进, 实战建议用 kelly_fraction 折减防过拟合' },
  { value: 'fixed_fractional', label: '固定比例', description: '每笔交易风险固定占总资金的比例 (如 2%); 简单稳健, 适合趋势策略' },
  { value: 'risk_parity', label: '风险平价', description: '按各标的波动率倒数分配权重, 使每项风险贡献相等; 适合多资产配置' },
  { value: 'volatility_target', label: '波动率目标', description: '动态调仓使组合年化波动率逼近目标值 (如 15%); 适合绝对收益策略' },
]

/** 与后端 _VALID_EXEC_ALGOS 对齐 */
export const EXEC_ALGORITHM_OPTIONS = [
  { value: 'TWAP', label: 'TWAP — 时间加权平均价' },
  { value: 'VWAP', label: 'VWAP — 成交量加权平均价' },
  { value: 'POV', label: 'POV — 占比参与率' },
  { value: 'ICEBERG', label: 'ICEBERG — 冰山单' },
]

/** 根据当前选中值查找 description */
export function findOptionDescription(
  options: Array<{ value: string; description?: string }>,
  value: string,
): string | undefined {
  return options.find((o) => o.value === value)?.description
}
