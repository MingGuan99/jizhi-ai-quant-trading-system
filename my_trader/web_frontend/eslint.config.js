// 前端 ESLint 配置 (flat config, ESLint v10 强制要求)
//
// 设计原则（与 .github/workflows/ci.yml#web-frontend、tsconfig.json 协同）:
//
//   1. 与 tsc 互补，不重复报告
//      tsconfig.json 已开 strict + noUnusedLocals + noUnusedParameters，
//      tsc 已经把这部分管住了。这里关掉 ts-eslint 对应规则，避免一份问题
//      被报两次（CI 里同一行错误两次会被噪音淹没）。
//
//   2. Hard gate 守 "真 bug"，对"风格债"放行
//      可阻塞 CI 的 error：react-hooks/rules-of-hooks、exhaustive-deps、
//      no-empty-pattern、no-case-declarations 等会引入运行时 bug 的规则。
//      风格 / 历史债（~291 处 ': any'、38 处 console.*）暂不阻塞，留给
//      单独的债务清理 PR，避免本次接 hard gate 时一次性炸掉数百处。
//
//   3. react-refresh 仅 warn，不阻塞
//      Vite HMR 友好度建议，不是 bug；CI 用 --max-warnings=0 提升为
//      实质 hard gate（任何 warn 也 fail），让债务"显形 → 修复"。
//
// 用法（package.json 脚本）:
//   npm run lint       开发时，等价于 eslint src/（仅 error 阻塞 exit code）
//   npm run lint:ci    CI 用，加 --max-warnings=0（债务已归零，棘轮锁定）
//                      ← 任何 error / warning 即 fail；天花板由
//                        quality_ratchets/baselines/frontend_eslint_max_warnings.json
//                        + scripts/quality_ratchet.py 统一看守，禁止回升。
//   npm run lint:fix   带 --fix 自动修复可修复项

import js from '@eslint/js'
import tseslint from 'typescript-eslint'
import reactHooks from 'eslint-plugin-react-hooks'
import reactRefresh from 'eslint-plugin-react-refresh'

export default tseslint.config(
  // ── 全局 ignore（兜底；ESLint 默认还会读 .gitignore）──
  {
    ignores: [
      'dist/**',
      'build/**',
      'coverage/**',
      'storybook-static/**',
      'test-results/**',
      'playwright-report/**',
      'src-tauri/target/**',
      // Vite 偶发产物（.gitignore 已 ignore *.js 但 .d.ts 未列）
      'vite.config.d.ts',
      // 自身配置/构建脚本不参与 lint
      'eslint.config.js',
      'vite.config.ts',
      'vitest.config.ts',
      'playwright.config.ts',
      '.storybook/**',
      // 自动生成（由 scripts/gen_ts_types.py 从 wire_schema.py 派生）
      'src/types/wire-generated.ts',
    ],
  },

  // ── 基础：JS recommended + TS recommended（不带 type-info，CI 上更快）──
  js.configs.recommended,
  ...tseslint.configs.recommended,

  // ── src/ 下所有 TS/TSX：叠加 React hooks + react-refresh ──
  {
    files: ['src/**/*.{ts,tsx}'],
    plugins: {
      'react-hooks': reactHooks,
      'react-refresh': reactRefresh,
    },
    languageOptions: {
      ecmaVersion: 2022,
      sourceType: 'module',
      parserOptions: {
        ecmaFeatures: { jsx: true },
      },
    },
    rules: {
      // react-hooks v7 flat 预设（含 rules-of-hooks / exhaustive-deps / 以及
      // v7 新增的 React-Compiler 系列规则: set-state-in-effect、immutability、
      // refs、preserve-manual-memoization、incompatible-library 等）
      ...reactHooks.configs.recommended.rules,

      // react-refresh Vite 预设
      ...reactRefresh.configs.vite.rules,

      // ── 与 tsc 互补：未用变量交给 tsc 报告，ts-eslint 这条关掉 ──
      '@typescript-eslint/no-unused-vars': 'off',

      // 生产代码 any 已归零 (2026-08-19 门禁覆盖扩大): 测试文件的存量
      // 由下方测试块豁免, 生产 src 一律 error 硬拦新增 any。
      '@typescript-eslint/no-explicit-any': 'error',

      // 历史债：测试与少量适配代码用空函数占位，不阻塞
      '@typescript-eslint/no-empty-function': 'off',

      // ── React-Compiler 系列：v7 默认 error，但触发面广 + 修复需要组件
      //    重构（拆 hooks、不在 effect setState 等），不是常规意义"bug"。
      //    本次接 hard gate 只阻塞 rules-of-hooks 这类一定违反 React 模型
      //    的规则，其余先 warn 显形，留作专项 PR 逐项清理。──
      'react-hooks/set-state-in-effect': 'warn',
      'react-hooks/immutability': 'warn',
      'react-hooks/refs': 'warn',
      'react-hooks/preserve-manual-memoization': 'warn',
      'react-hooks/incompatible-library': 'warn',

      // 风格建议，不是 bug；Vite HMR 友好度提示
      'react-refresh/only-export-components': [
        'warn',
        { allowConstantExport: true },
      ],
    },
  },

  // ── 测试与 mock：进一步放宽 ──
  {
    files: [
      'src/**/*.test.{ts,tsx}',
      'src/**/*.spec.{ts,tsx}',
      'src/test/**/*.{ts,tsx}',
    ],
    rules: {
      // 测试用例故意构造非常规输入，允许 ! 与 any 风格
      '@typescript-eslint/no-non-null-assertion': 'off',
      // 测试存量 931 处 any (2026-08-19): 生产归零, 测试豁免, 逐测清偿
      '@typescript-eslint/no-explicit-any': 'off',
      // 测试里的空 catch / 空回调常用作占位
      '@typescript-eslint/no-empty-function': 'off',
      'no-empty': ['error', { allowEmptyCatch: true }],
      // Mock WebSocket 等场景需要在 constructor 里把 this 暴露给闭包
      '@typescript-eslint/no-this-alias': 'off',
    },
  },

  // ── 回测域 (P3-4 / 2026-07-23): mount 拉数 / props→state 同步为既定模式 ──
  // Compiler 的 set-state-in-effect 与 co-located helper 的 react-refresh 在此域降噪；
  // 回测路径以 error=0 + exhaustive-deps 已修项为准；全局棘轮仍由 lint:ci 收紧。
  {
    files: ['src/components/backtest/**/*.{ts,tsx}'],
    rules: {
      'react-hooks/set-state-in-effect': 'off',
      'react-refresh/only-export-components': 'off',
    },
  },
)
