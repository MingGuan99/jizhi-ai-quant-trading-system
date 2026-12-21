/**
 * 后端崩溃自救通道的纯逻辑（R11-C-5①③）—— 与 UI 分离，便于单测。
 *
 * 为什么单独一个文件：弹窗本身要监听 Tauri 事件、做 Blob 下载，直接在组件里
 * 测成本高；而「日志尾保留多少行」「诊断包里放什么」「命令行怎么写」这三件事
 * 是纯字符串逻辑，是真正会写错的地方。分开后组件测试只需验「事件来了弹不弹」。
 */

/** 弹窗里保留/展示的日志尾部行数（够看清最后几次启动失败，又不至于糊满屏）。 */
export const CRASH_LOG_TAIL_LINES = 80

/** Tauri 事件名（Rust 侧 `lib.rs` 发射；R11-C-5① 之前前端零消费）。 */
export const GIVE_UP_EVENT = 'backend-restart-gave-up'

/**
 * 解析 gave-up 事件载荷（Rust 发 `{crashes: N}`）。
 *
 * 形状不对时回落 0 而非 NaN/undefined：这个数字会直接渲染进弹窗标题，
 * 出现「已尝试 undefined 次」比不显示更伤信任。
 */
export function parseCrashCount(payload: unknown): number {
  const n = (payload as { crashes?: unknown } | null)?.crashes
  return typeof n === 'number' && Number.isFinite(n) ? n : 0
}

/** 诊断包/日志区展示的路径提示（后端已死时无法去读文件，只能如实给出位置）。 */
export const LOG_TAIL_DISCLOSURE =
  '后端进程未运行，以下为桌面壳捕获的最近输出；完整日志见 logs/stack_launch.log。'

/**
 * 往环形缓冲里追加一行，保留最后 `max` 行。
 *
 * 返回新数组（不就地改），供 React setState 直接使用。空行/纯空白行丢弃 ——
 * 子进程输出里大量空行会把尾部窗口撑满，反而看不到关键错误。
 */
export function appendCrashLog(
  buffer: readonly string[],
  line: string,
  max: number = CRASH_LOG_TAIL_LINES,
): string[] {
  const text = String(line ?? '')
  if (!text.trim()) return buffer as string[]
  const next = buffer.length >= max ? buffer.slice(buffer.length - max + 1) : buffer.slice()
  next.push(text)
  return next
}

/** 诊断包文本（.txt，客户可直接发给支持）。 */
export interface CrashDiagnosticInput {
  crashes: number
  generatedAt: string
  appVersion?: string
  buildCommit?: string
  logTail: readonly string[]
}

/**
 * 生成诊断包正文。
 *
 * 刻意用**纯文本**而非 zip：后端已死时前端拿不到 state_db/配置，用 zip 只会
 * 给客户一个「里面是空的」的假包；纯文本尾巴 + 版本信息是此刻唯一能真拿到的
 * 东西，也是支持定位「五次崩溃分别死在什么上」最直接的输入。
 */
export function formatCrashDiagnosticBundle(input: CrashDiagnosticInput): string {
  const lines = [
    '极智AI量化交易终端 · 后端启动失败诊断包',
    `生成时间: ${input.generatedAt}`,
    `连续崩溃次数: ${input.crashes}`,
    `版本: ${input.appVersion || '未知'}`,
    `构建提交: ${input.buildCommit || '未知'}`,
    LOG_TAIL_DISCLOSURE,
    '',
    '──── 最近后端输出 ────',
  ]
  const tail = input.logTail.length > 0 ? input.logTail : ['（桌面壳未捕获到后端输出）']
  return [...lines, ...tail, '', '──── 输出结束 ────'].join('\n')
}

/** 安全模式启动命令（C-5②的前端入口在桌面壳里；这条是给客户/支持的对等通道）。 */
export const SAFE_MODE_COMMAND = 'run_xtquant_launcher.py --safe'

/**
 * 从日度备份恢复的 CLI 指引（C-5③，v1 = 指引文案，GUI 化后置）。
 *
 * 为什么 v1 只给命令：本仓 `scripts/restore_and_verify.py` 的**现有**能力是
 * 「列出/校验备份」，**没有**「回写 state_db」子命令；在没有真正恢复实现之前
 * 让一个按钮去「恢复」，等于用一个假按钮替换一个坏状态。故这里如实给出
 * 「先校验、再备份现库、再由支持执行替换」三步。
 */
export const RESTORE_GUIDANCE_STEPS: readonly string[] = [
  '1) 列出并校验可用备份：python scripts/restore_and_verify.py verify-local',
  '2) 恢复前先备份当前库（复制 state_db 到别处），本步骤不可跳过',
  '3) 用校验通过的备份替换 state_db，重启终端后核对持仓/委托是否一致',
]

/** 把恢复步骤拼成可复制的文本。 */
export function buildRestoreGuidance(): string {
  return RESTORE_GUIDANCE_STEPS.join('\n')
}
