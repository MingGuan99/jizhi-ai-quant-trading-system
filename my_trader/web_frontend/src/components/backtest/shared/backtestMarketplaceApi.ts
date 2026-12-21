/**
 * I1-022R (2026-08-17 二轮盲核) 拆分自 backtestApi.ts（god-component 行数棘轮
 * 650 上限）：模板市场传输层 —— 模板列表 / 详情拉取。
 */
import { fetchWithAuth } from '@/lib/auth'

export interface MarketplaceTemplate {
  template_id: string
  name: string
  description: string
}

export async function getMarketplaceTemplates(): Promise<MarketplaceTemplate[]> {
  const { data } = await fetchWithAuth<{ templates: MarketplaceTemplate[] }>('/api/marketplace/templates')
  return data?.templates ?? []
}

/** 市场模板详情（GET /api/marketplace/templates/{id} 经 Engine IPC 返回）。
 *
 * 模板本身是参数化蓝图（params 参数 schema + 默认值），**没有** BacktestDraft。
 * 向导「应用」需要的是注册策略 id + 参数 JSON —— 由 IPC handler 附带
 * ``strategy_id``（_STRATEGY_TO_TEMPLATE 反向映射），前端按 params 默认值
 * 构造 parameters（I1-022R：旧实现按 draft 取键，模板详情无 draft 恒失败）。 */
export interface MarketplaceTemplateDetail {
  template_id?: string
  name?: string
  description?: string
  params?: Array<{ name: string; type?: string; default?: unknown }>
  strategy_id?: string | null
}

export async function fetchMarketplaceTemplate(
  templateId: string,
): Promise<{ ok: boolean; data?: MarketplaceTemplateDetail }> {
  const res = await fetchWithAuth<Record<string, unknown>>(
    `/api/marketplace/templates/${encodeURIComponent(templateId)}`,
  )
  if (!res.ok || !res.data) return { ok: false }
  const rec = res.data as {
    template?: Record<string, unknown>
    strategy_id?: string | null
  }
  const tpl = rec.template ?? {}
  return {
    ok: true,
    data: {
      template_id: typeof tpl.template_id === 'string' ? tpl.template_id : templateId,
      name: typeof tpl.name === 'string' ? tpl.name : undefined,
      description: typeof tpl.description === 'string' ? tpl.description : undefined,
      params: Array.isArray(tpl.params)
        ? (tpl.params as MarketplaceTemplateDetail['params'])
        : undefined,
      strategy_id: typeof rec.strategy_id === 'string' ? rec.strategy_id : null,
    },
  }
}
