/// <reference types="vite/client" />

declare module '*.css' {
  const content: string
  export default content
}

// Vite 环境变量类型由 /// <reference types="vite/client" />（line 1）提供，
// 历史遗留的 VITE_API_URL / VITE_WS_URL 自定义声明全仓无 import.meta.env 引用方，已移除。

export {}
