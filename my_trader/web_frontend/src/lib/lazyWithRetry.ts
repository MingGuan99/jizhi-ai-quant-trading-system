/**
 * 任务 #20 (2026-08-05): 动态 import 失败重试包装器。
 *
 * 背景：用户浏览器遥测「Failed to fetch dynamically imported module:
 * .../BacktestView.tsx」。React.lazy 的动态 import 一旦失败（dev server
 * 重启/网络抖动/Vite transform 瞬断），rejected promise 会被 React 永久
 * 缓存，ErrorBoundary 的「重试」无法原地恢复，用户只能整页刷新。
 *
 * 本模块提供两层治本能力：
 *  1. importWithRetry —— 瞬时失败自动指数退避重试（默认 2 次，
 *     300ms 起步），覆盖 dev server 重启/网络抖动的多数场景；
 *  2. isChunkLoadError —— 识别 chunk 加载失败类错误，供 ErrorBoundary
 *     展示「模块加载失败，刷新页面」专属兜底（重试耗尽后的最终防线）。
 *
 * 用法（路由级懒加载）：
 *   const BacktestView = lazyWithRetry(() =>
 *     import('@/components/views/BacktestView').then(m => ({ default: m.BacktestView })))
 */
import { lazy, type ComponentType, type LazyExoticComponent } from 'react'

export interface RetryOptions {
  /** 首次失败后的重试次数，默认 2（总计最多尝试 3 次） */
  retries?: number
  /** 首次重试前等待毫秒数，后续指数翻倍，默认 300 */
  delayMs?: number
}

/**
 * 带重试的动态 import 包装。仅对 reject 生效；resolve 后的模块语义
 * 与原生 import() 完全一致。重试耗尽后抛出最后一次的原始错误，
 * 交由上层 ErrorBoundary（配合 isChunkLoadError）兜底。
 */
export function importWithRetry<T>(
  factory: () => Promise<T>,
  opts: RetryOptions = {},
): Promise<T> {
  const { retries = 2, delayMs = 300 } = opts
  const attempt = (remaining: number, delay: number): Promise<T> =>
    factory().catch((err: unknown) => {
      if (remaining <= 0) throw err
      return new Promise<void>((resolve) => {
        setTimeout(resolve, delay)
      }).then(() => attempt(remaining - 1, delay * 2))
    })
  return attempt(retries, delayMs)
}

/**
 * chunk / 动态模块加载失败类错误识别。
 * 覆盖 Chrome / Firefox / Safari / Vite / webpack 常见文案。
 * 注意刻意不匹配泛化的 "Failed to fetch ..."（那是业务 API 请求失败）。
 */
const CHUNK_ERROR_PATTERN =
  /(failed to fetch dynamically imported module|error loading dynamically imported module|importing a module[\s\S]*failed|loading chunk \S+ failed|loading css chunk \S+ failed|unable to preload css|error during component lazy)/i

export function isChunkLoadError(error: unknown): boolean {
  if (error == null) return false
  const message = error instanceof Error ? error.message : String(error)
  return CHUNK_ERROR_PATTERN.test(message)
}

/**
 * React.lazy + 自动重试。签名模式与 React.lazy 完全一致
 * （T extends ComponentType<object>，React 官方 lazy 签名的非 any 形态），
 * 保证带 props 视图的类型推断不丢失，可直接替换路由级
 * `lazy(() => import(...))` 调用点。
 * 重试耗尽后抛出原始错误，交由 ErrorBoundary（isChunkLoadError）
 * 展示「模块加载失败，刷新页面」兜底。
 */
export function lazyWithRetry<T extends ComponentType<object>>(
  factory: () => Promise<{ default: T }>,
  opts?: RetryOptions,
): LazyExoticComponent<T> {
  return lazy(() => importWithRetry(factory, opts))
}
