/**
 * 四源对照：判断哪些来源与「清单期望」不一致，供详情概览标红。
 *
 * 不可读的来源不算不一致（也不算一致），单独呈现为「不可读」，绝不当作正常。
 */
import type { TaskSources } from '@/lib/scheduledTasksApi'

export type SourceKey = 'manifest' | 'registration' | 'physical' | 'runtime'
export type SourceVerdict = 'ok' | 'mismatch' | 'unreadable'

export function compareSources(sources: TaskSources, applicable = true): Record<SourceKey, SourceVerdict> {
  const verdict = (readable: boolean, mismatch: boolean): SourceVerdict =>
    !readable ? 'unreadable' : mismatch && applicable ? 'mismatch' : 'ok'
  const expectedEnabled = sources.manifest.readable ? sources.manifest.enabled : null
  const { registration, physical } = sources
  const registrationMismatch =
    expectedEnabled === true
      ? registration.registered === false || registration.disabled === true
      : expectedEnabled === false
        ? registration.disabled === false
        : false
  const physicalMismatch =
    expectedEnabled === true
      ? physical.state === 'disabled' || physical.state === 'missing'
      : expectedEnabled === false
        ? physical.state === 'enabled'
        : false
  return {
    manifest: verdict(sources.manifest.readable, false),
    registration: verdict(registration.readable, registrationMismatch),
    physical: verdict(physical.readable, physicalMismatch),
    runtime: verdict(sources.runtime.readable, false),
  }
}
