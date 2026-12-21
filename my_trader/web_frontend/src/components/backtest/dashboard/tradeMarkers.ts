/**
 * R1 修复 (2026-07-25 实测): 交易 → 最近权益点匹配。
 *
 * 旧实现（EquityDrawdownChart 内联）：每笔交易对整个时间轴线性扫描找最近点，
 * O(trades × points)。实测 10,000 笔 × 50,000 点 = 5×10⁸ 次迭代，
 * 主线程单长任务冻结 19.5s（tab 重挂载再冻一遍）。
 *
 * 本模块：先对时间轴建一次性的「最近点查找器」——
 *   - 时间轴单调（常规情形，权益曲线按时间有序）：直接二分，O(log n)/笔；
 *   - 时间轴非单调（防御分支）：先 argsort 再二分，仍 O((n+m) log n) 整体。
 * 结果与旧线性扫描一致（取 |Δt| 最小者；平局取先出现者）。
 * 已知退化例外：时间轴含重复时间戳且目标恰落在平局中点时，
 * 二分可能取到重复值中的后一个（旧实现取首个）——真实权益曲线为
 * 时间单调递增快照，不会触发；单调无重复时间轴下与旧实现完全一致。
 */

export interface TradeMarkerInput {
  time: number
  side: string
  price: number
  quantity: number
}

export interface TradeMarker {
  time: number
  value: number
  side: string
  price: number
  quantity: number
}

/** 单调数组上的二分最近点；平局偏向索引更小者（与旧线性扫描的「首个最小差」一致） */
function nearestIndexSorted(times: number[], target: number): number {
  let lo = 0
  let hi = times.length - 1
  // 边界快路
  if (target <= times[lo]) return lo
  if (target >= times[hi]) return hi
  while (hi - lo > 1) {
    const mid = (lo + hi) >> 1
    if (times[mid] <= target) lo = mid
    else hi = mid
  }
  return target - times[lo] <= times[hi] - target ? lo : hi
}

/**
 * 构建最近点查找函数。
 * 一次性 O(n) 检测单调性：单调则零额外开销；非单调则退化为 argsort 索引。
 */
export function buildNearestIndexFinder(times: number[]): (target: number) => number {
  let monotonic = true
  for (let i = 1; i < times.length; i++) {
    if (times[i] < times[i - 1]) {
      monotonic = false
      break
    }
  }
  if (monotonic) {
    return (target) => nearestIndexSorted(times, target)
  }
  // 防御：非单调时间轴。按时间升序重排索引后二分；平局取原数组中先出现者。
  const order = times.map((_, i) => i).sort((a, b) => times[a] - times[b] || a - b)
  return (target) => {
    let lo = 0
    let hi = order.length - 1
    if (target <= times[order[lo]]) return order[lo]
    if (target >= times[order[hi]]) return order[hi]
    while (hi - lo > 1) {
      const mid = (lo + hi) >> 1
      if (times[order[mid]] <= target) lo = mid
      else hi = mid
    }
    const dLo = target - times[order[lo]]
    const dHi = times[order[hi]] - target
    return dLo < dHi || (dLo === dHi && order[lo] < order[hi]) ? order[lo] : order[hi]
  }
}

/** 交易列表 → 叠加在权益曲线上的标记点（每笔记 nearest 权益值） */
export function buildTradeMarkers(
  times: number[],
  values: number[],
  trades: TradeMarkerInput[] | undefined,
): TradeMarker[] {
  if (!trades || trades.length === 0 || times.length === 0) return []
  const nearest = buildNearestIndexFinder(times)
  const markers: TradeMarker[] = []
  for (const trade of trades) {
    const idx = nearest(trade.time)
    markers.push({
      time: trade.time,
      value: values[idx],
      side: trade.side,
      price: trade.price,
      quantity: trade.quantity,
    })
  }
  return markers
}
