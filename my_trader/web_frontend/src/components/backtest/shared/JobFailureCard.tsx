/**
 * A2-2（2026-07-24）：统一失败呈现——「发生了什么 / 可能原因 / 建议动作」三段式。
 *
 * B1 落地后优先按 ``error_code`` 精确映射；无码时仍走错误文本启发式，
 * 保证旧任务 / 旧后端兼容。
 *
 * 消费方：JobErrorPanel（页顶横幅，完整三段式）、BacktestProgressPanel（紧凑档）。
 * 文案单一来源——禁止在消费方另写失败归因文案。
 */
import { AlertTriangle, HelpCircle, Wrench } from 'lucide-react'
import { cn } from '@/lib/utils'

export interface FailureExplanation {
  /** 用户语言的一句话结论 */
  what: string
  /** 可能原因（按可能性排序） */
  causes: string[]
  /** 建议动作 */
  actions: string[]
}

const CODE_EXPLANATIONS: Record<string, FailureExplanation> = {
  DATA_NOT_FOUND: {
    what: '回测所需数据缺失。',
    causes: [
      'catalog 未覆盖所选标的 / 区间',
      '开发环境 --fake-quotes 只有实时行情、无历史 K 线',
      '数据源路径配置有误',
    ],
    actions: [
      '在确认步查看预检结果或高级步「数据质量检查」',
      '更换数据类型（bar/tick）或调整回测区间',
      '补齐历史数据后再提交',
    ],
  },
  DATA_INSUFFICIENT: {
    what: '可用数据不足，无法完成暖机或可靠回测。',
    causes: ['区间内交易日覆盖过低', '标的停牌 / 上市日晚于起始日'],
    actions: ['扩大回测区间', '更换覆盖更完整的标的'],
  },
  STRATEGY_PARAM_INVALID: {
    what: '策略参数校验失败，回测未能启动。',
    causes: ['参数类型或取值非法', '缺少必填字段'],
    actions: ['回到参数步核对字段', '使用策略默认参数后重试'],
  },
  STRATEGY_IMPORT_ERROR: {
    what: '策略或依赖导入失败，回测无法启动。',
    causes: ['策略文件引用了缺失依赖', '策略 ID 对应的模块被移动或删除'],
    actions: ['查看「日志」Tab 的完整报错定位缺失模块', '确认策略在策略列表中仍可见'],
  },
  ENGINE_CRASH: {
    what: '回测引擎异常退出。',
    causes: ['运行期未捕获异常', '环境依赖或内存问题'],
    actions: ['查看「日志」Tab 的 traceback', '缩小区间 / 减少标的后重跑'],
  },
  CANCELLED: {
    what: '任务已被取消。',
    causes: ['用户手动取消，或批量操作波及'],
    actions: ['如需结果，直接重跑该任务'],
  },
  TIMEOUT: {
    what: '任务执行超时被终止。',
    causes: ['回测区间过长或标的过多', '数据加载缓慢', '机器资源被并行任务挤占'],
    actions: ['缩短回测区间或减少标的后重跑', '错峰提交'],
  },
}

/** 错误文本 / 错误码 → 三段式解释 */
export function explainJobError(error: string, errorCode?: string | null): FailureExplanation {
  const code = (errorCode || '').trim().toUpperCase()
  if (code && CODE_EXPLANATIONS[code]) {
    return CODE_EXPLANATIONS[code]
  }

  const e = error.toLowerCase()

  if (/取消|cancell?ed/.test(e)) {
    return CODE_EXPLANATIONS.CANCELLED
  }
  if (/内存|oom|out of memory|memory/.test(e)) {
    return {
      what: '回测因内存不足被终止。',
      causes: ['标的池过大或回测区间过长导致内存峰值超限', '并行任务过多挤占内存'],
      actions: ['缩小标的池 / 缩短区间后重跑', '错峰提交，减少并行回测数'],
    }
  }
  if (/超时|timeout/.test(e)) {
    return CODE_EXPLANATIONS.TIMEOUT
  }
  if (/importerror|modulenotfounderror|no module named/.test(e)) {
    return CODE_EXPLANATIONS.STRATEGY_IMPORT_ERROR
  }
  if (/(无结果文件|退出码|exit code|returncode)/.test(e)) {
    return {
      what: '回测子进程异常退出，未产出结果文件。',
      causes: [
        '历史数据缺失：catalog 无该标的/区间的数据（开发环境 --fake-quotes 只有实时行情、无历史 K 线）',
        '策略参数非法或策略运行期抛异常',
        '运行环境问题（依赖缺失 / 内存不足）',
      ],
      actions: [
        '查看「日志」Tab 的引擎日志定位真实报错',
        '在高级步「数据质量检查」确认数据覆盖所选标的与区间',
        '调整参数或缩小区间后重跑',
      ],
    }
  }
  if (/(数据|catalog|no data|not found|p0-4|拒绝静默回退合成)/.test(e)) {
    return CODE_EXPLANATIONS.DATA_NOT_FOUND
  }
  return {
    what: '任务执行失败。',
    causes: ['见下方原始错误信息'],
    actions: ['查看「日志」Tab 的引擎日志定位报错', '如反复失败，携带任务 ID 与日志排查'],
  }
}

interface JobFailureCardProps {
  error: string
  /** B1：后端结构化错误码，优先于文本启发式 */
  errorCode?: string | null
  /** 紧凑档：只显示结论 + 首条建议（用于 ProgressPanel）；缺省完整三段式 */
  compact?: boolean
  className?: string
}

export function JobFailureCard({
  error,
  errorCode,
  compact = false,
  className,
}: JobFailureCardProps) {
  const exp = explainJobError(error, errorCode)

  if (compact) {
    return (
      <div
        data-testid="job-failure-card-compact"
        className={cn('rounded bg-destructive/10 px-2 py-1.5 text-[var(--bt-font-sm)]', className)}
      >
        <div className="font-medium text-destructive">{exp.what}</div>
        {exp.actions[0] && (
          <div className="mt-0.5 text-muted-foreground">建议：{exp.actions[0]}</div>
        )}
      </div>
    )
  }

  return (
    <div
      data-testid="job-failure-card"
      className={cn('space-y-2 rounded-md border border-destructive/30 bg-destructive/5 p-3 text-[var(--bt-font-sm)]', className)}
    >
      <div className="flex items-start gap-2">
        <AlertTriangle className="mt-0.5 h-3.5 w-3.5 shrink-0 text-destructive" aria-hidden="true" />
        <span className="font-medium text-destructive">{exp.what}</span>
      </div>
      <div className="flex items-start gap-2">
        <HelpCircle className="mt-0.5 h-3.5 w-3.5 shrink-0 text-muted-foreground" aria-hidden="true" />
        <div>
          <span className="text-muted-foreground">可能原因：</span>
          <ul className="mt-0.5 list-disc space-y-0.5 pl-4 text-muted-foreground">
            {exp.causes.map((c) => <li key={c}>{c}</li>)}
          </ul>
        </div>
      </div>
      <div className="flex items-start gap-2">
        <Wrench className="mt-0.5 h-3.5 w-3.5 shrink-0 text-muted-foreground" aria-hidden="true" />
        <div>
          <span className="text-muted-foreground">建议动作：</span>
          <ul className="mt-0.5 list-disc space-y-0.5 pl-4 text-muted-foreground">
            {exp.actions.map((a) => <li key={a}>{a}</li>)}
          </ul>
        </div>
      </div>
    </div>
  )
}
