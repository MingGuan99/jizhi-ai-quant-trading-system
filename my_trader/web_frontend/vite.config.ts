import { defineConfig, createLogger, type LogErrorOptions } from 'vite'
import react from '@vitejs/plugin-react'
import tailwindcss from '@tailwindcss/vite'
import { VitePWA } from 'vite-plugin-pwa'
import { fileURLToPath } from 'node:url'

// 动态审计 P3-⑤ (2026-07-25 实测): Vite 自己的 proxy error 监听器在 configure 之后挂载,
// 无条件 logger.error 打完整堆栈 —— configure 里的过滤根本拦不住它。
// 后端未启动（ECONNREFUSED）是最常见的开发降级场景, 改用 customLogger 按错误码静默瞬断,
// Vite 监听器仍照常回 500（响应语义不变, 只滤日志）。
const PROXY_TRANSIENT_CODES = ['ECONNABORTED', 'ECONNRESET', 'EPIPE', 'ECONNREFUSED']
const logger = createLogger()
const loggerError = logger.error.bind(logger)
logger.error = (msg: string, options?: LogErrorOptions) => {
  const code = (options?.error as NodeJS.ErrnoException | null | undefined)?.code
  if (msg.includes('http proxy error') && PROXY_TRANSIENT_CODES.includes(code ?? '')) return
  loggerError(msg, options)
}

// https://vite.dev/config
// 在 Tauri 容器中由 src-tauri/tauri.conf.json 的 beforeDevCommand 调起
export default defineConfig({
  // P3-⑤: 接管日志输出，过滤 Vite 自带 proxy error 监听器对瞬断错误码打的完整堆栈
  customLogger: logger,
  plugins: [
    react(),
    tailwindcss(),
    VitePWA({
      registerType: 'autoUpdate',
      strategies: 'generateSW',
      includeAssets: ['favicon.ico', 'apple-touch-icon.png'],
      manifest: {
        name: '极智AI量化交易终端',
        short_name: '极智AI',
        description: 'NautilusTrader + 迅投 QMT · 量化交易桌面终端',
        theme_color: '#0b0f14',
        background_color: '#0b0f14',
        display: 'standalone',
        icons: [
          { src: '/icons/128x128.png', sizes: '128x128', type: 'image/png' },
          { src: '/icons/128x128@2x.png', sizes: '256x256', type: 'image/png' },
        ],
      },
      workbox: {
        // 离线只读：缓存静态资源 + 非关键 API GET
        globPatterns: ['**/*.{js,css,html,svg,png,woff2,wasm}'],
        // XTBUG-20260829-SW：Tauri 桌面壳的 SW 自毁守卫（实现见 public/sw-tauri-guard.js）。
        // 桌面资产内嵌 exe 无需预缓存；旧 SW 反而把 index.html+全部 chunk 钉死在
        // WebView2 用户目录，应用升级后仍回放旧前端。守卫在 tauri.localhost 激活即
        // 清缓存+注销；web 模式 hostname 非 tauri.localhost，PWA 行为不变。
        importScripts: ['sw-tauri-guard.js'],
        runtimeCaching: [
          // 动态审计 P3-④ (2026-07-25): 行情/持仓/订单/资金/账户/仪表盘/引擎状态/告警
          // 等交易关键 GET 绝不走缓存（NetworkFirst 3s 超时会回退最长 5 分钟陈旧数据），
          // 一律 NetworkOnly；workbox 按声明顺序匹配，本规则须保持在通用规则之前。
          // D-7 修复 (2026-08-04): /api/backtest/* 一并列入白名单。E2E 发现任务列表
          // 手动刷新后仅显示 1/8 —— 后端抖动/冻结期间 GET /api/backtest/jobs 超过 3s
          // 超时, NetworkFirst 回退早期陈旧缓存快照(仅 1 条任务时刻), 造成列表与
          // 真实 API 响应(8 条)不一致。回测任务列表/进度/结果实时变化, 与交易
          // 关键数据同级, 禁止陈旧回退。
          // 注意：验证本规则时必须确认加载的是 vite.config.ts —— 仓库曾存在
          // tsc -b 编译产物 vite.config.js 影子文件（.js 优先加载），2026-07-25 已清除。
          // 任务 #20 扩围 (2026-08-05): /api/algo/orders 与 /api/factors/pipeline/status
          // 两条动态 GET API 与 D-7 同构（实时变化, NetworkFirst 3s 超时回退陈旧缓存
          // 会展示过期数据）, 一并纳入 NetworkOnly（David 评审 #2976 登记的扩围项）。
          // 任务 #23 锚定放宽 (2026-08-05, Hunk 评审 #3004 备案): 精确路径锚定从 `$`
          // 放宽为 `(\?|$)` —— 允许后接查询串（如 /api/algo/orders?page=1）, 否则带
          // query 的 URL 不命中白名单会落入通用 NetworkFirst（与 D-7 同构的陈旧缓存
          // 风险）; 仍不匹配子路径（/api/algo/orders/history 不命中 orders 规则）。
          // engine_status 同构一并放宽（DiagnosticsView 调用方当前亦为无 query 纯 GET）。
          // 任务 #24 首组 query 缺口修复 (2026-08-05, Simon 评审 #3014 发现):
          // 首组顶级名锚定 `(\/|$)` 不容忍「顶级名后直接接 query」——
          // /api/orders?limit=500（initialData.ts 订单首屏加载, 交易关键数据）、
          // /api/quotes?t=1 等全部 GAP 落入通用 NetworkFirst（3s 超时回退 300s
          // 陈旧缓存, 与 D-7 同构故障模式）。放宽为 `(\/|\?|$)` —— 语义仍为
          // 「允许子路径」, 额外容忍查询串, 单向收紧无副作用; 近名路径
          // (/api/ordersX) 仍不命中。
          // 任务 #25 (2026-08-05, David 评审 #3016 全量比对发现): /api/strategies
          // （策略列表/运行状态）不在白名单——initialData.ts 首屏 GET 加载, 且是
          // WebSocket 五路实时事件流之一（stores/websocket.ts）, 实时变化、交易
          // 相关, 与 orders/backtest 完全同构（后端抖动超 3s 首屏回退 300s 陈旧
          // 策略状态缓存）。纳入首组顶级名清单（锚定已是 (\/|\?|$), 仅加名）;
          // 仿真确认不误伤近名路由（/api/strategy/*、/api/strategiesX）。
          // 任务 #26 系列最终收口 (2026-08-06, Kim 终核发现): /api/system/metrics
          // —— initialData.ts 首屏 GET + websocket.ts 订阅 system.metrics topic,
          // 实时变化, 当前落通用 NetworkFirst（3s 超时回退 300s 陈旧缓存）。
          // 关键两级路径约束: 以精确路径规则加入第二组（与 engine_status/algo/orders
          // 同组同锚定）, 严禁把 system 加入首组顶级名 —— 后端 /api/system/* 未来
          // 可能新增低频端点（如 config）, 顶级名会误伤整个命名空间; 仅 metrics
          // 实时。近名（/api/system/metricsX、/api/system/health）不命中属预期。
          // 信息采集与市场自适应的鉴权读响应直接取网络，避免会话切换后回用旧数据。
          {
            urlPattern:
              /^https?:\/\/[^/]+\/api\/((quotes|positions|orders|trades|funds|accounts|dashboard|monitor|risk|strategies|backtest|pools|diagnostics)(\/|\?|$)|commands\/engine_status(\?|$)|algo\/orders(\?|$)|factors\/pipeline\/status(\?|$)|system\/metrics(\?|$)|nt-sim-accounts(\?|$)|market-state(\?|$)|intel\/(ops|collection)(\/|\?|$))/,
            handler: 'NetworkOnly',
          },
          {
            urlPattern: ({ url }) => url.pathname.startsWith('/api') && url.pathname !== '/api/auth/login',
            handler: 'NetworkFirst',
            options: {
              cacheName: 'hx-api',
              expiration: { maxEntries: 100, maxAgeSeconds: 300 },
              networkTimeoutSeconds: 3,
            },
          },
        ],
        navigateFallback: '/index.html',
        navigateFallbackDenylist: [/^\/api/, /^\/ws/],
      },
      devOptions: { enabled: false },
    }),
  ],
  resolve: {
    alias: {
      '@': fileURLToPath(new URL('./src', import.meta.url)),
    },
  },
  server: {
    // 主树桌面 dev（tauri.conf.json devUrl）默认 1420；其他 worktree 的纯 web dev
    // 须用 VITE_PORT 环境变量错开（如 VITE_PORT=1421 pnpm run dev），勿与主树抢 1420
    // （2026-08-28 实测：web-dev-1420 工作树与主树 tauri dev 互踩 strictPort 端口）。
    port: Number(process.env.VITE_PORT) || 1420,
    strictPort: true,
    host: 'localhost',
    watch: {
      // P3-⑥ (2026-07-25 实测): Playwright e2e 运行期会加载/写入 e2e/ 与 test-results/，
      // chokidar 把变化当成内容变更向页面推 full-reload，用例跑到一半页面被重载白屏。
      // 这些目录不参与 HMR，从 watcher 中排除。
      // src-tauri (2026-08-28 实测): tauri dev 重编译期间 cargo 会锁定
      // target/debug/deps/*.dll，chokidar watch 加锁中的 DLL 直接 EBUSY 崩溃
      // （vite 进程退出 → beforeDevCommand 非 0 → 整条 dev 链退出）。
      // Rust 侧变更由 tauri dev 自建的 src-tauri watcher 负责重建，与 vite 无关。
      ignored: ['**/src-tauri/**', '**/e2e/**', '**/test-results/**', '**/playwright-report/**', '**/visual-baseline/**'],
    },
    // e2e 实测专用隔离开关：VITE_NO_HMR=1 时彻底关闭 HMR 推送（含 full-reload）。
    // 仓库有任何进程改文件（含并行会话）都不会把被测页面重载。日常开发勿设。
    hmr: process.env.VITE_NO_HMR === '1' ? false : undefined,
    proxy: {
      // 默认对齐后端 .env 的 MT_WEB_PORT=8765（start_web.py 默认值）；
      // CI / 多端口部署可用 VITE_API_URL / VITE_WS_URL 覆盖。
      // configure 里的 error 监听只负责两件事：保证 http-proxy 的 'error' 事件始终有处理器
      // （不会变成 unhandled），以及对非瞬断错误降级为单行 warn。
      // 瞬断错误码（ECONNABORTED/ECONNRESET/EPIPE/ECONNREFUSED）的日志静默由上方
      // customLogger 完成 —— Vite 自己的 proxy error 监听器在 configure 之后才挂载，
      // 无条件 logger.error，configure 拦不住它（P3-⑤ 实测）。
      '/api': {
        target: process.env.VITE_API_URL || 'http://127.0.0.1:8765',
        changeOrigin: true,
        configure: (proxy) => {
          proxy.on('error', (err: NodeJS.ErrnoException) => {
            if (err && ['ECONNABORTED', 'ECONNRESET', 'EPIPE', 'ECONNREFUSED'].includes(err.code ?? '')) return
            console.warn('[vite] api proxy error:', err?.message ?? err)
          })
        },
      },
      '/ws': {
        target: process.env.VITE_WS_URL || 'ws://127.0.0.1:8765',
        ws: true,
        configure: (proxy) => {
          proxy.on('error', (err: NodeJS.ErrnoException) => {
            if (err && ['ECONNABORTED', 'ECONNRESET', 'EPIPE', 'ECONNREFUSED'].includes(err.code ?? '')) return
            console.warn('[vite] ws proxy error:', err?.message ?? err)
          })
          proxy.on('econnreset', () => {})
        },
      },
    },
  },
  worker: { format: 'es' },
  build: {
    target: 'esnext',
    minify: 'esbuild',
    sourcemap: false,
    rollupOptions: {
      output: {
        manualChunks: {
          react: ['react', 'react-dom'],
          charts: ['klinecharts'],
          icons: ['lucide-react'],
          echarts: ['echarts', 'echarts-for-react'],
          dockview: ['dockview-react', 'dockview', 'dockview-core'],
          sentry: ['@sentry/react'],
        },
      },
    },
  },
  esbuild: {
    drop: process.env.NODE_ENV === 'production' ? ['console', 'debugger'] : [],
  },
})
