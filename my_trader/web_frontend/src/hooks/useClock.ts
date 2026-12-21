import { useEffect, useState } from 'react'

const CST_FMT = new Intl.DateTimeFormat('zh-CN', {
  timeZone: 'Asia/Shanghai',
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  hour12: false,
})

const CST_DATE_FMT = new Intl.DateTimeFormat('zh-CN', {
  timeZone: 'Asia/Shanghai',
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
})

export function useClock() {
  const [now, setNow] = useState(() => new Date())
  useEffect(() => {
    const t = setInterval(() => setNow(new Date()), 1000)
    return () => clearInterval(t)
  }, [])

  const timeParts = CST_FMT.formatToParts(now)
  const h = timeParts.find((p) => p.type === 'hour')?.value ?? '00'
  const m = timeParts.find((p) => p.type === 'minute')?.value ?? '00'
  const s = timeParts.find((p) => p.type === 'second')?.value ?? '00'

  const dateParts = CST_DATE_FMT.formatToParts(now)
  const y = dateParts.find((p) => p.type === 'year')?.value ?? '0000'
  const mo = dateParts.find((p) => p.type === 'month')?.value ?? '01'
  const d = dateParts.find((p) => p.type === 'day')?.value ?? '01'

  return {
    clock: `${h}:${m}:${s}`,
    date: `${y}-${mo}-${d}`,
  }
}
