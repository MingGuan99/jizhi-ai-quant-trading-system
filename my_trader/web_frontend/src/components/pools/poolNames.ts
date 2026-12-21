/**
 * poolNames.ts —— 成分名称补全（纯函数）
 *
 * 池产物不保证带名称（冰川初筛池 347 只成分全部没有 `name`），表格此前直接退到
 * `instrument_id`，名称列显示的是代码。这里用全市场名称表补上中文简称；补全后的
 * 行同时供搜索、CSV 导出与详情使用，保证“看到的名称”和“搜得到的名称”一致。
 */

import { getInstrumentName } from '@/lib/format'
import type { InstrumentBasic } from '@/types'
import type { PoolMember } from './poolTypes'

/**
 * 给缺名称的成分补上名称表里的中文简称。
 *
 * 池产物自带的名称优先（不覆盖）；名称表里查不到、或只有代码占位的，保持缺名。
 * 没有任何一行需要补时**原样返回入参**，避免无谓的整表重渲。
 */
export function resolveMemberNames(
  members: PoolMember[],
  instruments: Map<string, InstrumentBasic>,
): PoolMember[] {
  let changed = false
  const out = members.map((member) => {
    if (member.name || !member.instrument_id) return member
    const name = getInstrumentName(member.instrument_id, null, instruments)
    if (!name || name === member.instrument_id) return member
    changed = true
    return { ...member, name }
  })
  return changed ? out : members
}
