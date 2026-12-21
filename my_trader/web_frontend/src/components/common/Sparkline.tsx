import { memo, useState, useRef, useCallback, useMemo, useId } from 'react'
import { cn } from '@/lib/utils'

/**
 * 迷你走势线（sparkline）—— 顶级金融终端 KPI 卡 / HUD 标配
 *
 * SVG 实现，无外部依赖；自动 minmax 归一化到画布。
 * - tone='auto': 末尾 ≥ 起点 → up（红，A 股），否则 → down（绿）
 * - tone='up' / 'down' / 'neutral': 强制色
 * - 数据 < 2 条时不绘制路径，仅显示一条中线占位
 *
 * 交互：mousemove 时浮一个数字 tooltip（值 + 可选时间戳 + 相对起点的 ±%），
 * 同时画 vertical hover line + dot。退出时隐藏。``interactive=false`` 关掉。
 *
 * 性能：memo + 浅比较 props（data 是引用对比，调用方需要复用 array 引用或频率不高）。
 * 60 点典型用例下 SVG 路径生成 < 0.1ms。
 */

export interface SparklineProps {
  data: number[]
  width?: number
  height?: number
  /** auto: 按末尾 vs 起点判断；up=红，down=绿，neutral=主题灰 */
  tone?: 'auto' | 'up' | 'down' | 'neutral'
  strokeWidth?: number
  /** 是否填充曲线下方区域 */
  area?: boolean
  /** 末点高亮圆点（默认 true）*/
  showLastDot?: boolean
  className?: string
  /** 起点参考线（如 pre_close），传入则画虚线零轴 */
  baseline?: number
  /** 与 ``data`` 同长度的时间戳数组（毫秒），传入则 hover tooltip 显示
   *  ``HH:MM:SS``。常用：dashboard.equity_curve.map(p => p.time)。 */
  timestamps?: number[]
  /** hover 数字格式化（默认 toFixed(2)）*/
  formatValue?: (v: number) => string
  /** 是否启用 hover 浮层；默认 true。设 false 退化成纯绘制（性能场景）*/
  interactive?: boolean
}

function toneToColor(tone: NonNullable<SparklineProps['tone']>, data: number[]): string {
  if (tone === 'up') return 'hsl(var(--up))'
  if (tone === 'down') return 'hsl(var(--down))'
  if (tone === 'neutral') return 'hsl(var(--muted-foreground))'
  // auto
  if (data.length < 2) return 'hsl(var(--muted-foreground))'
  const first = data[0]
  const last = data[data.length - 1]
  if (last > first) return 'hsl(var(--up))'
  if (last < first) return 'hsl(var(--down))'
  return 'hsl(var(--muted-foreground))'
}

function fmtTime(ms: number): string {
  if (!Number.isFinite(ms) || ms <= 0) return ''
  return new Date(ms).toLocaleTimeString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })
}

export const Sparkline = memo(function Sparkline({
  data,
  width = 80,
  height = 24,
  tone = 'auto',
  strokeWidth = 1.25,
  area = true,
  showLastDot = true,
  className,
  baseline,
  timestamps,
  formatValue = (v) => v.toFixed(2),
  interactive = true,
}: SparklineProps) {
  const svgRef = useRef<SVGSVGElement | null>(null)
  const [hoverIdx, setHoverIdx] = useState<number | null>(null)
  // 用 useId 生成真唯一 gradient id,避免同页多个同尺寸同色 Sparkline 产生相同 gradient id 互相覆盖
  const reactId = useId()

  // 过滤 NaN/Infinity (useMemo 让引用稳定 + 在所有 hooks 之前算出来,
  // 使 handleMove 的 useCallback 能放在 early return 前满足 rules-of-hooks)
  const clean = useMemo(() => data.filter((v) => Number.isFinite(v)), [data])

  // hover 处理 (必须放在 early return 之前,满足 react-hooks/rules-of-hooks).
  // stepX 在 callback 内部按需重算,避免依赖 early return 后才声明的局部 const.
  const handleMove = useCallback((e: React.MouseEvent<SVGSVGElement>) => {
    if (!interactive) return
    if (clean.length < 2) return
    const svg = svgRef.current
    if (!svg) return
    const rect = svg.getBoundingClientRect()
    // 兜底 rect.width=0 / stepX=0(jsdom + 单点)情况,避免 NaN idx
    const w = Math.max(rect.width, 1)
    const stepX = width / (clean.length - 1)
    const sx = Math.max(stepX, 1)
    const x = ((e.clientX - rect.left) / w) * width
    const raw = Math.round(x / sx)
    const idx = Number.isFinite(raw)
      ? Math.max(0, Math.min(clean.length - 1, raw))
      : clean.length - 1
    setHoverIdx(idx)
  }, [interactive, width, clean])
  const handleLeave = useCallback(() => setHoverIdx(null), [])

  if (clean.length < 2) {
    return (
      <svg width={width} height={height} className={cn('shrink-0', className)} aria-hidden="true">
        <line
          x1={0} y1={height / 2} x2={width} y2={height / 2}
          stroke="hsl(var(--border))" strokeWidth={1} strokeDasharray="2 2"
        />
      </svg>
    )
  }

  let min = Math.min(...clean)
  let max = Math.max(...clean)
  if (baseline != null && Number.isFinite(baseline)) {
    min = Math.min(min, baseline)
    max = Math.max(max, baseline)
  }
  if (min === max) {
    // 全部相同：留 1px padding 防止 / 0
    min -= 0.5
    max += 0.5
  }
  const range = max - min
  const padY = 1.5  // 顶/底各留 1.5px 防 stroke 被裁
  const usableH = height - padY * 2

  const stepX = clean.length > 1 ? width / (clean.length - 1) : 0
  const points = clean.map((v, i) => {
    const x = i * stepX
    const y = padY + usableH * (1 - (v - min) / range)
    return [x, y] as const
  })

  const pathD = points.map(([x, y], i) => (i === 0 ? `M${x},${y}` : `L${x},${y}`)).join(' ')
  const areaD = `${pathD} L${width},${height} L0,${height} Z`

  const color = toneToColor(tone, clean)
  const last = points[points.length - 1]
  const baselineY =
    baseline != null && Number.isFinite(baseline)
      ? padY + usableH * (1 - (baseline - min) / range)
      : null

  // 唯一 gradient id（useId 保证同页多 sparkline 即便同尺寸同色也不互相覆盖）
  const gradId = `sl-grad-${reactId.replace(/:/g, '')}`

  // 屏幕阅读器可访问名:末值 + 涨跌方向(auto 按末值 vs 起点判断)
  const lastValue = clean[clean.length - 1]
  const direction =
    tone === 'up' ? '上涨'
      : tone === 'down' ? '下跌'
        : tone === 'neutral' ? '持平'
          : clean.length >= 2 && lastValue > clean[0] ? '上涨'
            : clean.length >= 2 && lastValue < clean[0] ? '下跌'
              : '持平'
  const sparklineAriaLabel = `迷你走势图，末值 ${formatValue(lastValue)}，${direction}`

  // hover tooltip 内容 (handleMove/handleLeave 已在 early return 之前定义)
  const hoverPoint = hoverIdx != null ? points[hoverIdx] : null
  const hoverValue = hoverIdx != null ? clean[hoverIdx] : null
  const hoverTs =
    hoverIdx != null && timestamps && timestamps[hoverIdx] != null
      ? fmtTime(timestamps[hoverIdx])
      : ''
  const hoverDelta =
    hoverValue != null && clean.length > 0 && Number.isFinite(clean[0])
      ? ((hoverValue - clean[0]) / Math.max(Math.abs(clean[0]), 1e-9)) * 100
      : null

  return (
    <span className={cn('relative inline-block shrink-0', className)} style={{ width, height }}>
      <svg
        ref={svgRef}
        width={width}
        height={height}
        onMouseMove={interactive ? handleMove : undefined}
        onMouseLeave={interactive ? handleLeave : undefined}
        role="img"
        aria-label={sparklineAriaLabel}
      >
        {area && (
          <>
            <defs>
              <linearGradient id={gradId} x1="0" x2="0" y1="0" y2="1">
                <stop offset="0%" stopColor={color} stopOpacity="0.35" />
                <stop offset="100%" stopColor={color} stopOpacity="0" />
              </linearGradient>
            </defs>
            <path d={areaD} fill={`url(#${gradId})`} />
          </>
        )}
        {baselineY != null && (
          <line
            x1={0} y1={baselineY} x2={width} y2={baselineY}
            stroke="hsl(var(--border))" strokeWidth={1} strokeDasharray="2 2" opacity={0.6}
          />
        )}
        <path d={pathD} fill="none" stroke={color} strokeWidth={strokeWidth} strokeLinejoin="round" strokeLinecap="round" />
        {showLastDot && (
          <circle cx={last[0]} cy={last[1]} r={1.6} fill={color} />
        )}
        {/* hover 垂直辅助线 + 高亮点 */}
        {hoverPoint && (
          <>
            <line
              x1={hoverPoint[0]} y1={0} x2={hoverPoint[0]} y2={height}
              stroke="hsl(var(--foreground))" strokeWidth={0.8} strokeDasharray="1.5 1.5" opacity={0.5}
            />
            <circle cx={hoverPoint[0]} cy={hoverPoint[1]} r={2.5} fill={color} stroke="hsl(var(--background))" strokeWidth={1} />
          </>
        )}
      </svg>
      {/* 数字浮层：紧贴 svg 上方左/右（看 cursor 在哪一半），避免遮挡曲线 */}
      {hoverPoint && hoverValue != null && (
        <span
          role="tooltip"
          className="pointer-events-none absolute z-10 whitespace-nowrap rounded border border-border bg-popover px-1.5 py-0.5 font-mono text-[9px] tabular-nums text-popover-foreground shadow-md"
          style={{
            // tooltip 锚到 hover 点上方：左半边时 left 对齐 cursor，右半边时 right 对齐
            left: hoverPoint[0] < width / 2 ? hoverPoint[0] : undefined,
            right: hoverPoint[0] >= width / 2 ? width - hoverPoint[0] : undefined,
            bottom: height + 2,
          }}
        >
          <span className="font-semibold">{formatValue(hoverValue)}</span>
          {hoverDelta != null && (
            <span className={cn('ml-1', hoverDelta > 0 ? 'text-up' : hoverDelta < 0 ? 'text-down' : 'text-muted-foreground')}>
              {hoverDelta >= 0 ? '+' : ''}{hoverDelta.toFixed(2)}%
            </span>
          )}
          {hoverTs && <span className="ml-1 text-muted-foreground">{hoverTs}</span>}
        </span>
      )}
    </span>
  )
})
