// L-37 (2026-07-21): JSON 语法高亮 textarea.
//
// 旧实现 StepParameters 在 JSON 模式下渲染裸 <textarea>, 无语法高亮:
// 长参数对象/数组难读, 键名/字符串/数字/布尔混色, 拼写错误难发现.
//
// JsonTextarea 采用经典的 "透明 textarea 叠在 <pre> 上" 模式:
//   - <pre> 渲染高亮后的 HTML (dangerouslySetInnerHTML, 已 escape)
//   - <textarea> 字体透明 (caret 可见), 与 pre 对齐 (同 font-family/padding)
//   - 用户键入直接进 textarea.value,onChange 触发高亮重渲染
//
// 安全: highlightJson 先 & < > escape, 防 XSS; 正则只匹配字面量,
// 不解析 JS 表达式. 同模式见 StructuredParamsEditor.highlightJson
// (2026-07-21 P3-3 先例), 此处抽公共组件去重.

import { useMemo, useRef } from 'react'
import { CHART_COLORS } from '@/lib/chart-theme'
import { escapeHtml } from '@/lib/format'

/** R-P2-2: 语法高亮色走 chart-theme，禁止组件内裸 hex */
const JSON_HL = {
  key: CHART_COLORS.series[4],
  string: CHART_COLORS.info,
  number: CHART_COLORS.ma[2],
  keyword: CHART_COLORS.oos,
} as const

// X-011 + D-022 合并 (2026-08-16): 五字符 OWASP escapeHtml 权威实现收敛在
// @/lib/format(顶部已导入), 不再保留本地副本; F-019 分段转义保高亮 + 引号也转义,
// 与 master 安全口径一致。

function highlightJson(text: string): string {
  // F-019 (2026-08-16 审计修复轮): 语法切分必须在原始文本上做（正则依赖裸引号），
  // 切分后的 token 与未匹配间隙再逐段 escapeHtml——先全量转义会把引号变 &quot;
  // 导致 key/string 正则全部失配（高亮静默失效）。逐段转义保住 XSS 防线。
  const RE =
    /("(?:[^"\\]|\\.)*")\s*:|("(?:[^"\\]|\\.)*")|(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)|(\btrue\b|\bfalse\b|\bnull\b)/g
  let out = ''
  let last = 0
  for (let m: RegExpExecArray | null; (m = RE.exec(text)) !== null; ) {
    out += escapeHtml(text.slice(last, m.index))
    const [match, key, str, num, keyword] = m
    if (key) out += `<span class="json-key">${escapeHtml(key)}</span>:`
    else if (str) out += `<span class="json-string">${escapeHtml(str)}</span>`
    else if (num) out += `<span class="json-number">${escapeHtml(num)}</span>`
    else if (keyword) out += `<span class="json-keyword">${escapeHtml(keyword)}</span>`
    else out += escapeHtml(match)
    last = m.index + match.length
  }
  return out + escapeHtml(text.slice(last))
}

interface JsonTextareaProps {
  value: string
  onChange: (v: string) => void
  rows?: number
  placeholder?: string
  /** data-testid 透传 */
  testId?: string
  ariaLabel?: string
}

export function JsonTextarea({
  value,
  onChange,
  rows = 6,
  placeholder,
  testId,
  ariaLabel,
}: JsonTextareaProps) {
  // useMemo 仅依赖 value (text), 切换时重算高亮; 字符串长度通常 < 10KB, 性能可接受.
  const highlighted = useMemo(() => highlightJson(value) + '\n', [value])
  // I1-049: 高亮层 ref（滚动同步）
  const preRef = useRef<HTMLPreElement>(null)

  return (
    <div className="relative rounded-md border border-input bg-background shadow-sm transition-colors focus-within:ring-1 focus-within:ring-ring">
      <pre
        ref={preRef}
        className="absolute inset-0 px-2.5 py-1.5 text-sm font-mono pointer-events-none overflow-hidden whitespace-pre-wrap break-all"
        aria-hidden="true"
        dangerouslySetInnerHTML={{ __html: highlighted }}
      />
      <textarea
        value={value}
        onChange={(e) => onChange(e.target.value)}
        onScroll={(e) => {
          // I1-049: 高亮层随 textarea 滚动 —— 旧实现 pre 固定不动，长 JSON
          // 滚动后高亮与文字错位
          if (preRef.current) preRef.current.scrollTop = e.currentTarget.scrollTop
        }}
        rows={rows}
        placeholder={placeholder}
        aria-label={ariaLabel}
        data-testid={testId}
        spellCheck={false}
        // 文本透明, 仅 caret 可见 — 让下层 <pre> 的高亮显示
        className="relative block w-full resize-none bg-transparent px-2.5 py-1.5 text-sm font-mono text-transparent caret-foreground placeholder:text-muted-foreground focus-visible:outline-none disabled:cursor-not-allowed disabled:opacity-50"
      />
      <style>{`
        .json-key { color: ${JSON_HL.key}; }
        .json-string { color: ${JSON_HL.string}; }
        .json-number { color: ${JSON_HL.number}; }
        .json-keyword { color: ${JSON_HL.keyword}; }
      `}</style>
    </div>
  )
}
