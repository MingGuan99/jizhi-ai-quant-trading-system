import type { PoolMember, PoolNode } from './poolTypes'

export const ENGINE_WATCHED_NOTE = '引擎订阅为运行期缓存，不在此展示'

/** 把前端自选合约列表收成成分行；可投性保持未知，不假装已跑闸。 */
export function membersFromWatchlist(ids: string[]): PoolMember[] {
  return ids
    .map((id) => id.trim())
    .filter(Boolean)
    .map((id) => {
      const code = id.includes('.') ? id.split('.')[0] ?? '' : id
      return {
        code,
        instrument_id: id.includes('.') ? id : null,
        name: '',
        tradability: { state: 'unknown', label: '未知', reasons: ['看盘自选，未跑可投性'] },
      }
    })
}

/** API 看盘节点固定空表；计数与空态必须跟本地自选走，否则中栏会被「空池合法」挡住。 */
export function hydrateWatchlistNode(node: PoolNode, ids: string[]): {
  node: PoolNode
  members: PoolMember[]
} {
  const members = membersFromWatchlist(ids)
  return {
    members,
    node: {
      ...node,
      exists: true,
      empty: members.length === 0,
      count: members.length,
      engine_watched_note: node.engine_watched_note || ENGINE_WATCHED_NOTE,
    },
  }
}
