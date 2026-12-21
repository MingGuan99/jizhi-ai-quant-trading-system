/** 因子表达式解析端点的结果，研究页与表达式编辑器共用。 */
export interface ParseResult {
  expression: string
  simplified: string | null
  node_count: number
  depth: number
  variables: string[]
  functions: string[]
}

/** 因子端点统一响应信封；列表响应可带 count。 */
export type ApiResponse<T> = { success: boolean; data: T; error?: string; count?: number }
