import { useState, useEffect } from 'react'
import { User, LogOut } from 'lucide-react'
import { Popover } from '@/components/ui/popover'
import { Separator } from '@/components/ui/separator'
import { Badge } from '@/components/ui/badge'
import { useAppStore } from '@/stores/app'
import { authHeaders, apiUrl, handleAuthError } from '@/lib/auth'
import { toast } from 'sonner'
import { devNoop } from '@/lib/utils'

export function UserProfileDropdown() {
  const username = useAppStore((s) => s.username) ?? ''
  const initials = username.slice(0, 2).toUpperCase()
  const userRole = useAppStore((s) => s.userRole)
  const logout = useAppStore((s) => s.logout)
  const [userInfo, setUserInfo] = useState<{ username: string; role: string } | null>(null)

  useEffect(() => {
    async function fetchMe() {
      try {
        // 关键：必须显式 credentials: 'include'，否则 fetch 默认 'same-origin' 在
        // 某些场景（老 service worker 拦截 / PWA 缓存 / 浏览器策略）会丢 cookie，
        // 后端 401 → handleAuthError 触发 logout → 后端 delete_cookie 清掉 hx_token
        // → 主界面其他组件批量 401 → 整个 session 雪崩，UI 闪回登录页。
        const res = await fetch(apiUrl('/api/auth/me'), {
          headers: await authHeaders(),
          credentials: 'include',
        })
        // R40-02：/api/auth/me 是身份核对端点 — session 过期时立即踢登而非静默吞
        if (await handleAuthError(res)) return
        if (res.ok) {
          const data = await res.json()
          setUserInfo(data)
        }
      } catch (e) { devNoop('UserProfileDropdown:fetchMe', e) }
    }
    fetchMe()
  }, [])

  return (
    <Popover
      align="end"
      trigger={
        <button
          className="flex h-9 w-9 flex-col items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-muted hover:text-foreground"
          aria-label={`用户菜单（${userInfo?.username || username || '未登录'}）`}
        >
          <User className="h-3.5 w-3.5" aria-hidden="true" />
          <span className="text-[6px]" aria-hidden="true">{initials}</span>
        </button>
      }
    >
      <div className="space-y-2 p-1">
        <div className="flex items-center gap-2 px-2 py-1">
          <div className="flex h-8 w-8 items-center justify-center rounded-full bg-primary/15 text-xs font-bold text-primary">
            {initials}
          </div>
          <div>
            <div className="text-xs font-semibold">{userInfo?.username || username}</div>
            <Badge variant={userRole === 'admin' ? 'info' : 'secondary'} className="text-[8px]">
              {userRole === 'admin' ? '管理员' : '观察者'}
            </Badge>
          </div>
        </div>
        <Separator />
        <button
          className="flex w-full items-center gap-2 rounded px-2 py-1.5 text-xs text-muted-foreground hover:bg-muted hover:text-foreground"
          onClick={() => { logout(); toast.info('已退出登录') }}
        >
          <LogOut className="h-3.5 w-3.5" />
          退出登录
        </button>
      </div>
    </Popover>
  )
}
