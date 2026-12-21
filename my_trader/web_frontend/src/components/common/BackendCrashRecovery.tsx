import { useCallback, useEffect, useRef, useState } from 'react'
import { toast } from 'sonner'

import { Button } from '@/components/ui/button'
import {
  appendCrashLog,
  buildRestoreGuidance,
  CRASH_LOG_TAIL_LINES,
  formatCrashDiagnosticBundle,
  GIVE_UP_EVENT,
  LOG_TAIL_DISCLOSURE,
  parseCrashCount,
  SAFE_MODE_COMMAND,
} from '@/lib/backendRecovery'
import { getIsTauri } from '@/lib/tauri'

interface TauriEvent {
  payload?: unknown
}

type ListenFn = (
  name: string,
  handler: (event: TauriEvent) => void,
) => Promise<() => void>

/**
 * 后端崩溃自救通道（R11-C-5①）。
 *
 * 缺口：Rust 侧退避重启在 5 次崩溃后 `emit("backend-restart-gave-up")` 就不管了，
 * 而**前端此前零消费**这个事件 —— 客户看到的是「窗口还在、界面不动、什么都点不动」，
 * 没有任何提示、没有下一步动作，只能打电话。本组件把「放弃之后」补上：
 * 弹窗 + 最近的日志尾 + 三条出路（导出诊断包 / 安全模式重启 / 备份恢复指引）。
 *
 * 为什么日志尾来自**事件缓冲**而不是后端接口：本弹窗出现的场景就是后端已经死了，
 * 那时任何 `/api/...` 都不可达 —— 从死掉的后端取日志是最典型的设计错位。
 * 桌面壳捕获的子进程输出绕开了这个死结。
 */
export function BackendCrashRecovery() {
  // 惰性初始化而非 effect：Tauri 判定是纯同步量，放 effect 里只会多一轮渲染
  // （eslint `react-hooks/set-state-in-effect` 也会拦）。
  const [isTauri] = useState(() => getIsTauri())
  const [open, setOpen] = useState(false)
  const [crashes, setCrashes] = useState(0)
  const [logTail, setLogTail] = useState<string[]>([])
  const [busy, setBusy] = useState(false)
  const logRef = useRef<string[]>([])

  useEffect(() => {
    if (!isTauri) return
    const w = window as unknown as { __TAURI__?: { event?: { listen?: ListenFn } } }
    const listen = w.__TAURI__?.event?.listen
    if (!listen) return

    const unlistenFns: Array<() => void> = []
    const events: Array<{ name: string; handler: (event: TauriEvent) => void }> = [
      {
        name: 'backend-log',
        handler: (e) => {
          // 只更新 ref：日志行每秒可能好几条，走 state 会把整个壳重渲染。
          logRef.current = appendCrashLog(logRef.current, String(e.payload ?? ''))
        },
      },
      {
        name: GIVE_UP_EVENT,
        handler: (e) => {
          setCrashes(parseCrashCount(e.payload))
          setLogTail(logRef.current.slice(-CRASH_LOG_TAIL_LINES))
          setOpen(true)
        },
      },
      {
        // 新一轮启动成功即收摊：自救入口不该在恢复后还赖着。
        name: 'backend-started',
        handler: () => setOpen(false),
      },
    ]

    Promise.all(
      events.map(({ name, handler }) =>
        listen(name, handler)
          .then((fn) => {
            unlistenFns.push(fn)
          })
          .catch(() => {}),
      ),
    )

    return () => unlistenFns.forEach((fn) => fn())
  }, [isTauri])

  const onExportBundle = useCallback(() => {
    const text = formatCrashDiagnosticBundle({
      crashes,
      generatedAt: new Date().toLocaleString('zh-CN', { timeZone: 'Asia/Shanghai' }),
      logTail,
    })
    try {
      const blob = new Blob([text], { type: 'text/plain;charset=utf-8' })
      const url = URL.createObjectURL(blob)
      const a = document.createElement('a')
      a.href = url
      a.download = `hx-backend-crash-${Date.now()}.txt`
      document.body.appendChild(a)
      a.click()
      a.remove()
      URL.revokeObjectURL(url)
      toast.success('诊断包已导出，请发给支持')
    } catch {
      // 下载被拦（部分 WebView 策略）时退化为复制，别让客户两头落空。
      void navigator.clipboard?.writeText(text).then(
        () => toast.success('诊断信息已复制到剪贴板'),
        () => toast.error('导出失败，请手动截图上方日志'),
      )
    }
  }, [crashes, logTail])

  /**
   * 「安全模式重启」v1 = 复制安全模式命令（CLI 通道）。
   *
   * 为什么不是真正一键重启：那需要 Rust 侧 `start_backend` 新增 `safe` 参数
   * 并在桌面壳里透传 `--safe`，而**本机无法验证 Rust 编译**（`cargo check`
   * 实测被两件事挡住：PortableGit 的 GNU ``link.exe`` 抢占 MSVC 链接器 ⇒
   * 「link: extra operand」；改用 cmd/vcvars 通道又被沙箱拦）。按「不提交
   * 无法验证的改动」原则，此处如实降级为 CLI 通道 —— launcher 侧 `--safe`
   * 本身已实现并单测（`tests/test_r11_c2_c5_launcher.py`），命令行是可用的。
   */
  const onSafeRestart = useCallback(async () => {
    setBusy(true)
    try {
      await navigator.clipboard?.writeText(SAFE_MODE_COMMAND)
      toast.info(`已复制安全模式命令：${SAFE_MODE_COMMAND}（在安装目录执行，或联系支持）`)
    } catch {
      toast.error(`请手动执行：${SAFE_MODE_COMMAND}`)
    } finally {
      setBusy(false)
    }
  }, [])

  const onCopyGuidance = useCallback(() => {
    const text = `${SAFE_MODE_COMMAND}\n\n${buildRestoreGuidance()}`
    void navigator.clipboard?.writeText(text).then(
      () => toast.success('命令已复制'),
      () => toast.error('复制失败，请手动抄写'),
    )
  }, [])

  if (!open) return null

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/50 p-4"
      data-testid="backend-crash-recovery"
    >
      <div className="w-full max-w-2xl rounded-lg border bg-background p-4 shadow-lg">
        <h2 className="text-base font-semibold text-red-600">后端多次启动失败</h2>
        <p className="mt-1 text-sm text-muted-foreground">
          自动重启已尝试 {crashes} 次后放弃（连续崩溃）。行情与交易均已停止，请按下述方式处理。
        </p>
        {/* ⚖C-7（2026-09-24）：不建遥测接收端 —— 诊断信息只在本机，导出与提供均由客户决定 */}
        <p className="mt-1 text-xs text-muted-foreground">
          诊断信息仅在本机留存，不会自动上传；「导出诊断包」生成的文件也只保存在本机，是否发给支持由你决定。
        </p>

        <div className="mt-3">
          <div className="text-xs font-medium">最近后端输出</div>
          <p className="mt-1 text-xs text-muted-foreground">{LOG_TAIL_DISCLOSURE}</p>
          <pre
            className="mt-1 max-h-56 overflow-auto rounded border bg-muted p-2 text-xs"
            data-testid="backend-crash-log-tail"
          >
            {logTail.length > 0 ? logTail.join('\n') : '（桌面壳未捕获到后端输出）'}
          </pre>
        </div>

        <div className="mt-3 rounded border p-2">
          <div className="text-xs font-medium">备份恢复指引（CLI）</div>
          <pre className="mt-1 text-xs text-muted-foreground" data-testid="restore-guidance">
            {buildRestoreGuidance()}
          </pre>
        </div>

        <div className="mt-4 flex flex-wrap justify-end gap-2">
          <Button variant="outline" onClick={onCopyGuidance} data-testid="crash-copy-cmd">
            复制命令
          </Button>
          <Button variant="outline" onClick={onExportBundle} data-testid="crash-export-bundle">
            导出诊断包
          </Button>
          <Button onClick={() => void onSafeRestart()} disabled={busy} data-testid="crash-safe-restart">
            {busy ? '重启中…' : '安全模式重启'}
          </Button>
        </div>
        <p className="mt-2 text-xs text-muted-foreground">
          安全模式会跳过用户热配置、只用默认标的、强制 dry-run，且不启动 Worker/AI ——
          用来在配置受损时把终端先救起来。
        </p>
      </div>
    </div>
  )
}
