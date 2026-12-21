import type { StorybookConfig } from '@storybook/react-vite'

/**
 * 2026-08-05: 根 vite.config.ts 的 vite-plugin-pwa 在 storybook build 时因
 * sb-manager 产物超 workbox 预缓存上限（2 MiB）报错终止 preview 构建；
 * Storybook 静态产物无需 service worker，viteFinal 中剔除 PWA 插件族。
 */
function isPwaPlugin(p: unknown): boolean {
  const name = (p as { name?: string } | null)?.name
  return typeof name === 'string' && name.startsWith('vite-plugin-pwa')
}

const config: StorybookConfig = {
  stories: ['../src/**/*.stories.@(ts|tsx|mdx)'],
  // 2026-08-05: Storybook 10 已将 essentials 功能（controls/actions/docs 等）内置于核心，
  // 旧 @storybook/addon-essentials@8.x 与 storybook@10 不兼容（manager 构建报
  // NoMatchingExportError），移除该 addon 声明恢复 build-storybook。
  addons: [],
  framework: { name: '@storybook/react-vite', options: {} },
  core: { disableTelemetry: true },
  async viteFinal(viteConfig) {
    return {
      ...viteConfig,
      plugins: (viteConfig.plugins ?? []).flat().filter((p) => !isPwaPlugin(p)),
    }
  },
}

export default config
