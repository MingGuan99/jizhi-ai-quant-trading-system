import { apiUrl, fetchWithAuth } from '@/lib/auth'

export interface LakehouseApiResult<T> {
  data: T | null
  ok: boolean
  status: number
}

/**
 * Lakehouse 只通过统一 auth/REST client 访问。
 * 组件保留业务错误映射，但不再自行拼接 credentials、Authorization 或 401 处理。
 */
export function lakehouseGet<T>(path: string): Promise<LakehouseApiResult<T>> {
  return fetchWithAuth<T>(apiUrl(path))
}

export function lakehousePost<T, B>(path: string, body: B): Promise<LakehouseApiResult<T>> {
  return fetchWithAuth<T>(apiUrl(path), {
    method: 'POST',
    body: JSON.stringify(body),
  })
}
