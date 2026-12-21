/**
 * 时间线单个小时格内的点位布局：横向按分钟定位，挤在一起的点错到下一行。
 *
 * 点的横坐标必须真实反映分钟数 —— 零派发空窗是按时间区间叠色的，点若全挤在格子左侧，
 * 17:50 的点会落进 16:28–17:20 的空窗里，读图的人会得出错误结论。
 */
import { beijingMinuteOfDay, type TimeValue } from './beijingTime'

export interface PlacedDot<T> {
  item: T
  /** 在小时格内的横向位置，0–100（百分比）。 */
  left: number
  /** 行号，从 0 起。 */
  lane: number
}

/** 相邻两点的最小横向间距（占小时格宽度的百分比），略大于一个点的宽度。 */
export const MIN_DOT_GAP_PCT = 11

export function layoutHour<T>(items: readonly T[], slotOf: (item: T) => TimeValue): { dots: PlacedDot<T>[]; lanes: number } {
  const positioned = items
    .map((item) => {
      const minute = beijingMinuteOfDay(slotOf(item))
      return minute === null ? null : { item, left: ((minute % 60) / 60) * 100 }
    })
    .filter((entry): entry is { item: T; left: number } => entry !== null)
    .sort((a, b) => a.left - b.left)
  const laneEnds: number[] = []
  const dots = positioned.map(({ item, left }) => {
    let lane = laneEnds.findIndex((end) => left - end >= MIN_DOT_GAP_PCT)
    if (lane === -1) {
      lane = laneEnds.length
      laneEnds.push(left)
    } else {
      laneEnds[lane] = left
    }
    return { item, left, lane }
  })
  return { dots, lanes: Math.max(1, laneEnds.length) }
}
