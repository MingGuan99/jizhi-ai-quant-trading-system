import { Fragment } from 'react'
import { safeHref } from '@/lib/utils'

function Inline({ text }: { text: string }) {
  return <>{text.split(/(\*\*[^*]+\*\*|\[[^\]]+\]\([^\n)]+\))/g).map((part, i) => {
    if (part.startsWith('**') && part.endsWith('**')) return <strong key={i}>{part.slice(2, -2)}</strong>
    const link = /^\[([^\]]+)\]\((\S+?)(?:\s+"[^"]*")?\)$/.exec(part)
    if (link) {
      const href = safeHref(link[2])
      return href ? <a key={i} href={href} target="_blank" rel="noopener noreferrer" className="text-primary underline">{link[1]}</a> : <span key={i} title={link[2]}>{link[1]}</span>
    }
    return <Fragment key={i}>{part}</Fragment>
  })}</>
}

/** 研究报告的只读文档排版；原始 HTML 作为文本，不执行。 */
export function ReportDocument({ markdown }: { markdown: string }) {
  const lines = markdown.split(/\r?\n/)
  const blocks = []
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i].trim()
    if (!line) continue
    if (line.startsWith('|') && /^\|[\s:|-]+\|$/.test(lines[i + 1]?.trim() ?? '')) {
      const cells = (row: string) => row.trim().replace(/^\||\|$/g, '').split('|').map(cell => cell.trim())
      const headers = cells(line)
      const rows = []
      i += 2
      while (i < lines.length && lines[i].trim().startsWith('|')) rows.push(cells(lines[i++]))
      i--
      blocks.push(<table key={i} className="my-6 w-full table-auto border-collapse text-sm leading-6"><thead><tr>{headers.map((cell, j) => <th key={j} className="break-words border bg-muted p-3 text-left font-semibold"><Inline text={cell} /></th>)}</tr></thead><tbody>{rows.map((row, j) => <tr key={j}>{row.map((cell, k) => <td key={k} className="break-words border p-3 align-top"><Inline text={cell} /></td>)}</tr>)}</tbody></table>)
    } else if (/^#{1,6}\s/.test(line)) {
      blocks.push(<h2 key={i} className="mb-4 mt-8 text-xl font-semibold"><Inline text={line.replace(/^#+\s*/, '')} /></h2>)
    } else {
      blocks.push(<p key={i} className="my-3 whitespace-pre-wrap break-words text-base leading-8"><Inline text={line} /></p>)
    }
  }
  return <article aria-label="日报全文">{blocks}</article>
}
