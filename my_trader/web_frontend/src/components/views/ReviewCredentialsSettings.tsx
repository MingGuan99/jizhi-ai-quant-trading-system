import { useEffect, useState } from 'react'
import { fetchWithAuth } from '@/lib/auth'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'

type Provider = 'deepseek' | 'glm'
type Status = Record<Provider, boolean | null>
const providers: { id: Provider; label: string }[] = [
  { id: 'deepseek', label: 'DeepSeek（主）' },
  { id: 'glm', label: '智谱 GLM（备）' },
]

function errorText(status: number, action: string): string {
  if (status === 401) return `${action}失败：请重新登录`
  if (status === 403) return `${action}失败：权限不足`
  return `${action}失败，请稍后重试`
}

export default function ReviewCredentialsSettings() {
  const [status, setStatus] = useState<Status>({ deepseek: null, glm: null })
  const [keys, setKeys] = useState<Record<Provider, string>>({ deepseek: '', glm: '' })
  const [loading, setLoading] = useState(true)
  const [busy, setBusy] = useState<Provider | null>(null)
  const [message, setMessage] = useState('')

  useEffect(() => {
    let active = true
    async function load() {
      try {
        const result = await fetchWithAuth<Status>('/api/settings/review-credentials')
        if (!active) return
        if (result.ok && typeof result.data?.deepseek === 'boolean' && typeof result.data?.glm === 'boolean') {
          setStatus({ deepseek: result.data.deepseek, glm: result.data.glm })
        } else {
          setMessage(errorText(result.status, '读取配置'))
        }
      } catch {
        if (active) setMessage('读取配置失败，请检查网络后重试')
      } finally {
        if (active) setLoading(false)
      }
    }
    void load()
    return () => { active = false }
  }, [])

  async function save(provider: Provider) {
    if (!keys[provider].trim()) {
      setMessage('请输入密钥后保存')
      return
    }
    setBusy(provider)
    setMessage('')
    try {
      const result = await fetchWithAuth<{ configured: boolean }>(`/api/settings/review-credentials/${provider}`, {
        method: 'PUT', body: JSON.stringify({ key: keys[provider] }),
      })
      if (!result.ok || result.data?.configured !== true) {
        setMessage(errorText(result.status, '保存'))
        return
      }
      setStatus((current) => ({ ...current, [provider]: true }))
      setKeys((current) => ({ ...current, [provider]: '' }))
      setMessage(`${providers.find((item) => item.id === provider)?.label}密钥已保存`)
    } catch {
      setMessage('保存失败，请检查网络后重试')
    } finally {
      setBusy(null)
    }
  }

  return (
    <section aria-label="股票池评审密钥">
      <div className="mb-2 text-xs font-semibold">股票池评审密钥</div>
      <p className="mb-2 text-[10px] text-muted-foreground">供需要评审的股票池泳道及定时任务共用，可分别保存或更新。</p>
      <div className="space-y-2">
        {providers.map(({ id, label }) => (
          <div key={id}>
            <label htmlFor={`review-key-${id}`} className="text-xs">{label}：{status[id] === null ? '状态未知' : (status[id] ? '已配置' : '未配置')}</label>
            <div className="mt-1 flex gap-2">
              <Input id={`review-key-${id}`} type="password" autoComplete="off" value={keys[id]} disabled={busy === id}
                onChange={(event) => setKeys((current) => ({ ...current, [id]: event.target.value }))}
                className="h-7 text-xs" />
              <Button size="sm" className="h-7 text-xs" disabled={loading || busy !== null} onClick={() => void save(id)}>
                {busy === id ? '保存中…' : '保存'}
              </Button>
            </div>
          </div>
        ))}
      </div>
      {message && <p role="status" className="mt-2 text-xs">{message}</p>}
    </section>
  )
}
