import { useState, useEffect, useRef } from 'react'
import { ArrowRightLeft, RefreshCw, ArrowDownToLine, ArrowUpFromLine, Wallet, FileDown, Landmark } from 'lucide-react'
import { Card, CardHeader, CardTitle, CardDescription, CardContent } from '@/components/ui/card'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Badge } from '@/components/ui/badge'
import { fetchWithAuth, apiUrl, authHeaders, handleAuthError } from '@/lib/auth'
import { fmtCny, parseNumberInput, normalizeTimestamp } from '@/lib/format'
import { filenameFromContentDisposition, saveBlobPreferDialog } from '@/lib/export'
import { useConfirm } from '@/hooks/useConfirm'
import { toast } from 'sonner'

// 调拨金额绝对上限（1 亿）——与后端 FundsTransferManager 默认 _MAX_TRANSFER_AMOUNT 一致
// （后端可由 MT_MAX_TRANSFER_AMOUNT 上调，此处仅防多输位数级误操作）。
// F-044（2026-08-16 C 组预审）：出金可用资金的前置校验由本组件提交前完成
// （后端实测无余额核对，勿再宣称「后端权威校验」；后端补齐属 F 组移交项）。
const MAX_TRANSFER_AMOUNT = 100_000_000

interface Balance {
  available_fund?: number
  total_asset?: number
  frozen_fund?: number
  fetch_balance?: number
}

interface TransferRecord {
  transfer_id: string
  amount: number
  direction: string
  status: string
  created_at: number
  created_iso?: string
  error?: string
}

/**
 * R11-B-2（2026-09-23）：柜台侧流水行（`source=counter`，柜台权威账）。
 *
 * 字段由引擎适配器 `_map_bank_transfer_record` 收敛而来，银行账号**只有脱敏尾 4 位**
 * （`bank_account_masked`）—— 后端永不回传全量账号，前端也无从展示。
 */
interface CounterRecord {
  transfer_no: string
  date: string
  time: string
  direction: string
  amount: number | null
  bank_no: string
  bank_name: string
  bank_account_masked: string
  money_type: string
  remark: string
}

/** 本地台账行 + 柜台流水行的并集（按 `source` 分流渲染）。 */
type HistoryRow = Partial<TransferRecord & CounterRecord>

/** 流水来源：本地台账（本终端发起） / 柜台流水（权威账）。 */
type HistorySource = 'local' | 'counter'

/** 来源中文名（表格角标与降级文案共用，避免两处不一致）。 */
const SOURCE_LABEL: Record<HistorySource, string> = {
  local: '本地台账',
  counter: '柜台流水',
}

/** 归一为 8 位数字日（`2024-11-25` / `20241125` 同源）；非法返回 null。 */
function normDate8(raw: string): string | null {
  const digits = raw.replace(/\D/g, '')
  return digits.length === 8 ? digits : null
}

export function FundsTransferView() {
  const [amount, setAmount] = useState('')
  const [direction, setDirection] = useState<'in' | 'out'>('in')
  const [password, setPassword] = useState('')
  // R11-B-1 (2026-09-22) 银证转账银行参数打通：银行编号 / 银行账号此前只能靠引擎侧
  // env（XT_BANK_NO / XT_BANK_ACCOUNT）配置，界面上无处可填 —— 未配置时后端
  // fail-closed 拒转，客户第一笔入金必然失败且无自救路径。此处补两个可选输入框，
  // **v1 会话级**：只存在组件 state，不落 localStorage / 不入 URL（账号属敏感信息）。
  // 留空 → 不下传，仍由引擎侧读 env（行为与本次改造前逐字相同）。
  const [bankNo, setBankNo] = useState('')
  const [bankAccount, setBankAccount] = useState('')
  // R11-B-1：调拨失败时把后端**原文**留在表单内（如「银行编号 / 银行账号」填写指引），
  // toast 转瞬即逝，配置类失败需要用户照着指引回填。仅原样展示，不做前端判类。
  const [submitError, setSubmitError] = useState<string | null>(null)
  const [submitting, setSubmitting] = useState(false)
  const [balance, setBalance] = useState<Balance | null>(null)
  const [balanceLoading, setBalanceLoading] = useState(false)
  // G9 修复 (2026-08): 后端余额查询不可用 (柜台未接线 → 503) 时记录原因,
  // UI 显示明确降级文案而非各字段恒「—」.
  const [balanceError, setBalanceError] = useState<string | null>(null)
  const [history, setHistory] = useState<HistoryRow[]>([])
  const [historyLoading, setHistoryLoading] = useState(false)
  // R11-B-2（2026-09-23）：流水来源切换。默认 local —— 与改造前行为逐字相同。
  const [historySource, setHistorySource] = useState<HistorySource>('local')
  // 柜台流水的查询区间（可空 → 后端取近 30 自然日）。会话级，不落盘。
  const [counterStart, setCounterStart] = useState('')
  const [counterEnd, setCounterEnd] = useState('')
  // 柜台流水**查询失败**的原文（未接线 / 未封装 / 日期非法…）。与「查到了但没有
  // 记录」必须区分开：修复前统一渲染「暂无记录」会把「查不到」伪装成「没有」，
  // 客户据此以为柜台确认无流水（资金类误判）。
  const [historyError, setHistoryError] = useState<string | null>(null)
  // R11-B-3（2026-09-23）：交割单 / 对账单导出（admin）。
  const [exportStart, setExportStart] = useState('')
  const [exportEnd, setExportEnd] = useState('')
  const [exporting, setExporting] = useState(false)
  // R58：资金调拨是真金白银操作，调拨前必须二次确认（与 R58 全站标准一致）
  const { confirm: confirmDialog, ConfirmDialog: TransferConfirmDialog } = useConfirm()

  // 巡检修复 (2026-08-08)：按钮 disabled 口径与 handleSubmit 校验对齐。
  // 旧实现仅 `!amount` 判空串 —— 输入 "-100" / "0" 等非法金额时按钮可点，
  // 用户点击后才收到 toast 错误（注定失败的操作不应可触发）。
  const amountParsed = parseNumberInput(amount)
  const amountValid = Number.isFinite(amountParsed) && amountParsed > 0
  // R39-05：组件挂载状态 ref — fetchBalance / fetchHistory 在 setState 前检查，
  // 防止 in-flight 请求 resolve 时对已卸载组件 setState（React 18 警告 + 状态泄漏）。
  const mountedRef = useRef(true)
  // R11-B-2：15s 轮询 / 顶栏刷新按钮都走事件闭包，拿不到最新的来源 state —— 用 ref
  // 兜住，否则切到「柜台流水」后下一次轮询会用 local 结果覆写用户正在看的表格。
  const historySourceRef = useRef<HistorySource>('local')
  useEffect(() => {
    mountedRef.current = true
    return () => { mountedRef.current = false }
  }, [])

  async function fetchBalance() {
    if (!mountedRef.current) return
    setBalanceLoading(true)
    try {
      const { data, ok } = await fetchWithAuth<{ success: boolean; detail?: string } & Balance>('/api/funds/balance')
      if (!mountedRef.current) return
      // G9 修复: 旧实现不管成败都 setBalance(data) —— Engine 未接柜台时
      // 响应无 available_fund 等字段, 页面各余额字段恒「—」且无提示.
      // 现在仅成功且有字段时展示; 失败时记录原因供降级文案展示.
      // (含 PR-4 评审修复: 必须同时判 ok, 否则 500/422 时把错误体写进 balance state)
      if (ok && data && data.success !== false && data.available_fund != null) {
        setBalance(data)
        setBalanceError(null)
      } else {
        setBalance(null)
        setBalanceError(data?.detail || '余额查询不可用（未连接交易柜台）')
      }
    } catch {
      // balance endpoint may not be available yet
      if (mountedRef.current) {
        setBalance(null)
        setBalanceError('余额查询不可用（后端不可达）')
      }
    } finally {
      if (mountedRef.current) setBalanceLoading(false)
    }
  }

  async function fetchHistory(src?: HistorySource) {
    const useSrc: HistorySource = src ?? historySourceRef.current
    if (!mountedRef.current) return
    setHistoryLoading(true)
    try {
      let path = '/api/funds/history'
      if (useSrc === 'counter') {
        const params = new URLSearchParams({ source: 'counter' })
        const s = normDate8(counterStart)
        const e = normDate8(counterEnd)
        if (s) params.set('start', s)
        if (e) params.set('end', e)
        path = `/api/funds/history?${params.toString()}`
      }
      const { data, ok } = await fetchWithAuth<{
        success?: boolean
        records?: HistoryRow[]
        transfers?: HistoryRow[]
        error?: string
      }>(path)
      if (!mountedRef.current) return
      if (!ok) {
        // 传输层失败：显式报错（区别于「查到了但为空」）
        setHistory([])
        setHistoryError('查询失败（后端不可达或返回异常）')
        return
      }
      if (!data) {
        setHistory([])
        return
      }
      // 后端权威字段是 `records`；`transfers` 仅作历史消费方兼容保留。
      // 巡检修复（R11-B-2）：旧实现只读 `transfers`，而后端一直返回 `records` ——
      // 本地台账表格恒为空（「暂无调拨记录」），客户以为从未发生过调拨。
      const rows = Array.isArray(data.records)
        ? data.records
        : Array.isArray(data.transfers)
          ? data.transfers
          : []
      setHistory(rows)
      // 明确区分「查询失败」与「查到了但没有记录」：后端对未接线的柜台流水返回
      // success=false + error，不得静默渲染成空流水。
      setHistoryError(
        data.success === false ? (data.error || '柜台流水查询失败（原因未知）') : null,
      )
    } catch {
      if (mountedRef.current) {
        setHistory([])
        setHistoryError('网络错误，无法查询流水')
      }
    } finally {
      if (mountedRef.current) setHistoryLoading(false)
    }
  }

  function switchSource(src: HistorySource) {
    if (src === historySource) return
    historySourceRef.current = src
    setHistorySource(src)
    setHistory([])
    setHistoryError(null)
    void fetchHistory(src)
  }

  /**
   * R11-B-3：导出交割单 / 对账单。
   *
   * 引擎侧把文件**固定**写入用户可写状态根 `<state_root>/exports/settlement/`，
   * 本端点以 FileResponse 回传文件流；前端只从 `Content-Disposition` 取文件名，
   * 绝不信任响应体以外的任何路径信息。
   */
  async function handleExportSettlement() {
    const s = exportStart.trim() ? normDate8(exportStart) : null
    const e = exportEnd.trim() ? normDate8(exportEnd) : null
    if (exportStart.trim() && !s) {
      toast.error('起始日期格式无效：请填 8 位日期（如 20260101）')
      return
    }
    if (exportEnd.trim() && !e) {
      toast.error('截止日期格式无效：请填 8 位日期（如 20260131）')
      return
    }
    if (s && e && s > e) {
      toast.error('起始日期晚于截止日期')
      return
    }
    setExporting(true)
    try {
      const params = new URLSearchParams({ type: 'deal' })
      if (s) params.set('start', s)
      if (e) params.set('end', e)
      const res = await fetch(apiUrl(`/api/funds/settlement/export?${params.toString()}`), {
        method: 'GET',
        headers: await authHeaders(false),
        credentials: 'include',
      })
      if (await handleAuthError(res)) return
      if (!res.ok) {
        let detail = `导出失败（HTTP ${res.status}）`
        try {
          const j = await res.json()
          detail = j?.detail || detail
        } catch {
          // 非 JSON 错误体：保留 HTTP 状态文案
        }
        toast.error(String(detail))
        return
      }
      const blob = await res.blob()
      const stamp = `${s || 'all'}_${e || 'all'}`
      const fallback = `settlement_deal_${stamp}.csv`
      const filename =
        filenameFromContentDisposition(res.headers.get('Content-Disposition')) || fallback
      const saved = await saveBlobPreferDialog(blob, filename)
      // 用户取消另存为 → saveBlobPreferDialog 已给出「已取消保存」提示，不重复 toast 成功
      if (saved) toast.success(`对账单已导出：${filename}`)
    } catch {
      toast.error('网络错误，无法导出对账单')
    } finally {
      setExporting(false)
    }
  }

  async function handleSubmit() {
    // R54-01：严格 parseNumberInput 拒绝 "100,50" / "1,000.50" / "100abc" 等"半数字"
    // 资金调拨是真金白银操作，绝不能让用户以为转入 A 实际转入 B
    const amt = parseNumberInput(amount)
    if (!Number.isFinite(amt) || amt <= 0) {
      toast.error('请输入有效的调拨金额')
      return
    }
    // 人民币最小单位是分: 超过两位小数的输入 (如 0.001) 后端必然拒绝或截断,
    // 前端直接拦截, 避免确认框显示金额与实际提交金额不一致。
    // 用字符串判定小数位, 规避浮点误差; 同时挡掉 "1e3" 这类科学计数法输入
    // (P3 修复: 文案同时点明两种原因, 修复前科学计数法也报「两位小数」误导)。
    if (!/^\d+(\.\d{1,2})?$/.test(amount.trim())) {
      toast.error('金额格式无效：仅支持数字，最多两位小数（分），不支持科学计数法')
      return
    }
    if (amt > MAX_TRANSFER_AMOUNT) {
      toast.error(`调拨金额超出上限 ${fmtCny(MAX_TRANSFER_AMOUNT)}，请检查是否多输了位数`)
      return
    }

    // F-044（P1）：出金前置校验 —— 金额不得超过可取资金（fetch_balance 优先、
    // 缺失回退可用资金）。后端当前无余额核对（extras.py / funds_transfer.py 三层
    // 均只查正数有限），本组件是出金路径唯一防线。注意：余额未加载（balance 为
    // null）时本校验被跳过，而后端同样不会拦 —— 余额不可用期间的超额出金可直达
    // 柜台，属已知缺口（后端补校验为 F 组移交项），勿宣称「后端兜底」。
    if (direction === 'out' && balance) {
      const withdrawable = balance.fetch_balance ?? balance.available_fund
      if (withdrawable != null && Number.isFinite(withdrawable) && amt > withdrawable) {
        toast.error(`出金金额超过可取资金（可取 ${fmtCny(withdrawable)}）`)
        return
      }
    }
    // XFU-126 (2026-08-19, P-cand-3): 余额不可用时校验被跳过 —— 此前完全静默,
    // 用户不知道本次出金未经余额核对直达柜台。显式警示（不改校验逻辑,
    // 后端补校验仍为 F 组移交项）。
    if (direction === 'out' && !balance) {
      toast.warning('余额信息不可用，本次出金金额未经余额校验，请自行核对后确认')
    }

    // R58：资金调拨前必须二次确认（与全站 useConfirm 标准一致），避免误操作
    // fmtCny: 金额确认必须「分毫不差」(千分位+两位小数), 概览型 fmtAmt 会把
    // 9999.99 显示为 "10000"、0.5 显示为 "1", 资金路径禁用。
    const directionLabel = direction === 'in' ? '入金（银行 → 证券）' : '出金（证券 → 银行）'
    const ok = await confirmDialog({
      title: `确认${direction === 'in' ? '入金' : '出金'}`,
      message: `${directionLabel}：${fmtCny(amt)}。此操作不可撤销，请确认金额与方向无误。`,
      confirmLabel: '确认调拨',
      variant: 'destructive',
    })
    if (!ok) return

    setSubmitting(true)
    setSubmitError(null)
    try {
      const res = await fetch(apiUrl('/api/funds/transfer'), {
        method: 'POST',
        headers: await authHeaders(true),
        credentials: 'include',
        body: JSON.stringify({
          amount: amt,
          direction,
          password: password || undefined,
          // R11-B-1：银行参数随提交带上（留空则不下传，引擎侧仍读 env）。
          // 账号类字段一律 trim 后以字符串提交（前端 input 本就是字符串）。
          bank_no: bankNo.trim() || undefined,
          bank_account: bankAccount.trim() || undefined,
        }),
      })
      // R40-01：session 过期需立刻踢登；调拨是金额操作，决不能在"假登录"状态下吃哑巴亏
      if (await handleAuthError(res)) return
      const result = await res.json().catch(() => ({ success: false, detail: '响应解析失败' }))
      if (!res.ok) {
        // R11-B-1：后端原文（含「银行编号 / 银行账号」配置指引）同时留痕在表单内
        const detail = result?.detail || '未知错误'
        setSubmitError(String(detail))
        toast.error(`资金调拨失败: ${detail}`)
        return
      }
      if (result.success) {
        toast.success(
          `${direction === 'in' ? '入金' : '出金'}成功: ${fmtCny(amt)} (${result.transfer_id})`
        )
        setAmount('')
        void fetchBalance()
        void fetchHistory()
      } else {
        const errText = result.error || '未知错误'
        setSubmitError(String(errText))
        toast.error(`调拨失败: ${errText}`)
      }
    } catch {
      toast.error('网络错误，无法执行资金调拨')
    } finally {
      // P3 修复：无论成功失败均清空密码（修复前仅成功清空，失败后凭据滞留 state）
      setPassword('')
      setSubmitting(false)
    }
  }

  function formatTime(ts: number): string {
    if (!ts) return '--'
    // BUG-F1 修复：created_at 单位（秒/毫秒）未归一会导致 1970 年日期，用 normalizeTimestamp 自适应
    const d = new Date(normalizeTimestamp(ts))
    return d.toLocaleString('zh-CN', {
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      timeZone: 'Asia/Shanghai',
    })
  }

  useEffect(() => {
    // 初始拉取 + 15s 轮询 — fetchBalance/fetchHistory 内部 setState 是 async 之后, 不构成 cascading render
    // eslint-disable-next-line react-hooks/set-state-in-effect
    void fetchBalance()
    void fetchHistory()
    const t = setInterval(() => {
      void fetchBalance()
      void fetchHistory()
    }, 15000)
    return () => clearInterval(t)
    // fetchHistory intentionally remains outside the dependency list: this polling loop
    // reads the latest source/date refs and must not restart on every render.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  return (
    <div className="flex h-full flex-col overflow-hidden">
      <div className="flex items-center gap-3 border-b bg-card px-3 py-1.5">
        <ArrowRightLeft className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">资金调拨</span>
        <div className="flex-1" />
        <Button
          variant="ghost"
          size="sm"
          onClick={() => { void fetchBalance(); void fetchHistory() }}
          disabled={balanceLoading || historyLoading}
          aria-label="刷新余额与调拨历史"
          title="刷新"
        >
          <RefreshCw className={`h-3 w-3 ${(balanceLoading || historyLoading) ? 'animate-spin' : ''}`} aria-hidden="true" />
        </Button>
      </div>

      <div className="flex-1 overflow-auto p-3 space-y-3">
        {/* Balance Card */}
        <Card>
          <CardHeader className="pb-1">
            <CardTitle className="text-[11px] flex items-center gap-1.5">
              <Wallet className="h-3 w-3" />账户余额
            </CardTitle>
          </CardHeader>
          <CardContent>
            {balance ? (
              <div className="grid grid-cols-2 gap-x-6 gap-y-2">
                <div>
                  <span className="text-[10px] text-muted-foreground">可用资金</span>
                  <p className="text-xs font-mono font-semibold text-up">
                    {fmtCny(balance.available_fund)}
                  </p>
                </div>
                <div>
                  <span className="text-[10px] text-muted-foreground">总资产</span>
                  <p className="text-xs font-mono font-semibold">
                    {fmtCny(balance.total_asset)}
                  </p>
                </div>
                <div>
                  <span className="text-[10px] text-muted-foreground">冻结资金</span>
                  <p className="text-xs font-mono text-muted-foreground">
                    {fmtCny(balance.frozen_fund)}
                  </p>
                </div>
                <div>
                  <span className="text-[10px] text-muted-foreground">可取资金</span>
                  <p className="text-xs font-mono">
                    {fmtCny(balance.fetch_balance)}
                  </p>
                </div>
              </div>
            ) : (
              <p className="text-[10px] text-muted-foreground">
                {balanceLoading ? '加载中...' : `暂无余额数据${balanceError ? `（${balanceError}）` : '（需连接交易柜台）'}`}
              </p>
            )}
          </CardContent>
        </Card>

        {/* Transfer Form */}
        <Card>
          <CardHeader className="pb-1">
            <CardTitle className="text-[11px]">调拨操作</CardTitle>
            <CardDescription className="text-[10px]">
              入金（银行 → 证券）/ 出金（证券 → 银行）
            </CardDescription>
          </CardHeader>
          <CardContent className="space-y-2.5">
            <div className="flex gap-2">
              <Button
                size="sm"
                variant={direction === 'in' ? 'default' : 'outline'}
                className="flex-1 h-7 text-[10px]"
                onClick={() => setDirection('in')}
              >
                <ArrowDownToLine className="h-3 w-3 mr-1" />
                入金
              </Button>
              <Button
                size="sm"
                variant={direction === 'out' ? 'default' : 'outline'}
                className="flex-1 h-7 text-[10px]"
                onClick={() => setDirection('out')}
              >
                <ArrowUpFromLine className="h-3 w-3 mr-1" />
                出金
              </Button>
            </div>

            <div className="flex items-center gap-2">
              <span className="text-[10px] text-muted-foreground w-12 shrink-0">金额</span>
              <Input
                type="number"
                value={amount}
                onChange={(e) => setAmount(e.target.value)}
                className="h-7 text-[10px]"
                placeholder="请输入调拨金额"
                min="0.01"
                step="0.01"
              />
              <span className="text-[10px] text-muted-foreground shrink-0">CNY</span>
            </div>

            <div className="flex items-center gap-2">
              <span className="text-[10px] text-muted-foreground w-12 shrink-0">密码</span>
              <Input
                type="password"
                value={password}
                onChange={(e) => setPassword(e.target.value)}
                className="h-7 text-[10px]"
                placeholder="资金密码（可选）"
                autoComplete="off"
              />
            </div>

            {/* R11-B-1：银证转账银行参数（可选，会话级不落盘）。
                留空 → 引擎侧读 env（XT_BANK_NO / XT_BANK_ACCOUNT）；两者都没有时
                后端 fail-closed 拒转并回传填写指引，原文展示在下方 submitError。 */}
            <div className="flex items-center gap-2">
              <span className="text-[10px] text-muted-foreground w-12 shrink-0">银行编号</span>
              <Input
                type="text"
                value={bankNo}
                onChange={(e) => setBankNo(e.target.value)}
                className="h-7 text-[10px]"
                placeholder="银行编号（可选）"
                autoComplete="off"
                spellCheck={false}
              />
            </div>

            <div className="flex items-center gap-2">
              <span className="text-[10px] text-muted-foreground w-12 shrink-0">银行账号</span>
              <Input
                type="text"
                value={bankAccount}
                onChange={(e) => setBankAccount(e.target.value)}
                className="h-7 text-[10px]"
                placeholder="银行账号（可选）"
                autoComplete="off"
                spellCheck={false}
              />
            </div>

            {submitError && (
              <p className="text-[10px] text-destructive break-all" role="alert">
                调拨失败：{submitError}
              </p>
            )}

            <Button
              size="sm"
              className="w-full h-7 text-[10px]"
              onClick={handleSubmit}
              disabled={submitting || !amountValid}
            >
              <ArrowRightLeft className="h-3 w-3 mr-1" />
              {submitting ? '执行中...' : direction === 'in' ? '确认入金' : '确认出金'}
            </Button>
          </CardContent>
        </Card>

        {/* History Table —— R11-B-2：本地台账 / 柜台流水 双来源 */}
        <Card>
          <CardHeader className="pb-1">
            <div className="flex items-center gap-2">
              <CardTitle className="text-[11px]">资金流水</CardTitle>
              <Badge variant="outline" className="text-[8px] h-3" data-testid="funds-source-badge">
                {SOURCE_LABEL[historySource]}
              </Badge>
              <div className="flex-1" />
              {/* 来源切换：本地台账只记「本终端发起」的动作，换机 / 网银或柜台侧发起的
                  转账只有柜台流水能看到 —— 两者是不同口径，并列而非替换。 */}
              <Button
                size="sm"
                variant={historySource === 'local' ? 'default' : 'outline'}
                className="h-6 text-[10px] px-2"
                aria-pressed={historySource === 'local'}
                onClick={() => switchSource('local')}
              >
                本地台账
              </Button>
              <Button
                size="sm"
                variant={historySource === 'counter' ? 'default' : 'outline'}
                className="h-6 text-[10px] px-2"
                aria-pressed={historySource === 'counter'}
                onClick={() => switchSource('counter')}
              >
                柜台流水
              </Button>
            </div>
            {historySource === 'counter' && (
              <CardDescription className="text-[10px]">
                柜台权威账：含换机 / 网银 / 柜台侧发起的转账。留空则查近 30 个自然日。
              </CardDescription>
            )}
          </CardHeader>
          <CardContent>
            {historySource === 'counter' && (
              <div className="flex items-center gap-2 pb-2">
                <span className="text-[10px] text-muted-foreground shrink-0">起</span>
                <Input
                  type="text"
                  value={counterStart}
                  onChange={(ev) => setCounterStart(ev.target.value)}
                  className="h-6 text-[10px]"
                  placeholder="YYYYMMDD"
                  aria-label="柜台流水起始日期"
                  spellCheck={false}
                />
                <span className="text-[10px] text-muted-foreground shrink-0">止</span>
                <Input
                  type="text"
                  value={counterEnd}
                  onChange={(ev) => setCounterEnd(ev.target.value)}
                  className="h-6 text-[10px]"
                  placeholder="YYYYMMDD"
                  aria-label="柜台流水截止日期"
                  spellCheck={false}
                />
                <Button
                  size="sm"
                  variant="outline"
                  className="h-6 text-[10px] px-2 shrink-0"
                  onClick={() => void fetchHistory('counter')}
                  disabled={historyLoading}
                >
                  查询
                </Button>
              </div>
            )}
            {historyError && (
              <p className="text-[10px] text-destructive break-all pb-1" role="alert">
                {SOURCE_LABEL[historySource]}查询失败：{historyError}
              </p>
            )}
            {history.length === 0 ? (
              <p className="text-[10px] text-muted-foreground">
                {historyError
                  ? '（结果不可用，原因见上）'
                  : historySource === 'counter'
                    ? '柜台侧无流水记录'
                    : '暂无调拨记录'}
              </p>
            ) : (
              <div className="max-h-48 overflow-auto">
                <table className="w-full text-[10px]">
                  <thead>
                    <tr className="border-b text-muted-foreground sticky top-0 bg-card">
                      <th className="text-left py-1 font-normal">时间</th>
                      <th className="text-left py-1 font-normal">方向</th>
                      <th className="text-right py-1 font-normal">金额</th>
                      {historySource === 'local' ? (
                        <>
                          <th className="text-right py-1 font-normal">状态</th>
                          <th className="text-left py-1 font-normal">编号</th>
                        </>
                      ) : (
                        <>
                          <th className="text-left py-1 font-normal">银行</th>
                          <th className="text-left py-1 font-normal">账号</th>
                          <th className="text-left py-1 font-normal">流水号</th>
                        </>
                      )}
                    </tr>
                  </thead>
                  <tbody>
                    {history.map((r, idx) => (
                      <tr
                        key={(r.transfer_id || r.transfer_no || '') + String(idx)}
                        className="border-b last:border-0"
                      >
                        <td className="py-0.5 text-muted-foreground font-mono">
                          {historySource === 'counter'
                            ? `${r.date || '--'} ${r.time || ''}`.trim()
                            : r.created_iso
                              ? r.created_iso.slice(0, 19).replace('T', ' ')
                              : formatTime(r.created_at ?? 0)}
                        </td>
                        <td className="py-0.5">
                          <Badge variant="outline" className="text-[8px] h-3">
                            {r.direction === 'in' ? '入金' : r.direction === 'out' ? '出金' : (r.direction || '未知')}
                          </Badge>
                        </td>
                        <td className="py-0.5 text-right font-mono">
                          {r.amount == null ? '--' : fmtCny(r.amount)}
                        </td>
                        {historySource === 'local' ? (
                          <>
                            <td className="py-0.5 text-right">
                              <Badge
                                variant={r.status === 'SUCCESS' ? 'default' : r.status === 'PENDING' ? 'outline' : 'destructive'}
                                className="text-[8px] h-3"
                              >
                                {r.status === 'SUCCESS' ? '成功' : r.status === 'PENDING' ? '处理中' : '失败'}
                              </Badge>
                            </td>
                            <td className="py-0.5 text-muted-foreground font-mono text-right">
                              {r.transfer_id}
                            </td>
                          </>
                        ) : (
                          <>
                            <td className="py-0.5 text-muted-foreground">
                              {r.bank_name || r.bank_no || '--'}
                            </td>
                            {/* 后端只回传脱敏尾 4 位；此处不做二次拼接，避免「看起来是完整账号」 */}
                            <td className="py-0.5 text-muted-foreground font-mono">
                              {r.bank_account_masked || '--'}
                            </td>
                            <td className="py-0.5 text-muted-foreground font-mono text-right">
                              {r.transfer_no}
                            </td>
                          </>
                        )}
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </CardContent>
        </Card>

        {/* R11-B-3：对账单 / 交割单导出（admin）。引擎侧把文件固定写入用户可写
            状态根 <state_root>/exports/settlement/，本页只做「导出 → 下载」。 */}
        <Card>
          <CardHeader className="pb-1">
            <CardTitle className="text-[11px] flex items-center gap-1.5">
              <Landmark className="h-3 w-3" />对账单导出
            </CardTitle>
            <CardDescription className="text-[10px]">
              导出柜台交割单 / 对账单（需管理员权限）。日期留空则导全区间。
            </CardDescription>
          </CardHeader>
          <CardContent className="space-y-2">
            <div className="flex items-center gap-2">
              <span className="text-[10px] text-muted-foreground shrink-0">起</span>
              <Input
                type="text"
                value={exportStart}
                onChange={(ev) => setExportStart(ev.target.value)}
                className="h-7 text-[10px]"
                placeholder="YYYYMMDD"
                aria-label="对账单起始日期"
                spellCheck={false}
              />
              <span className="text-[10px] text-muted-foreground shrink-0">止</span>
              <Input
                type="text"
                value={exportEnd}
                onChange={(ev) => setExportEnd(ev.target.value)}
                className="h-7 text-[10px]"
                placeholder="YYYYMMDD"
                aria-label="对账单截止日期"
                spellCheck={false}
              />
            </div>
            <Button
              size="sm"
              variant="outline"
              className="w-full h-7 text-[10px]"
              onClick={() => void handleExportSettlement()}
              disabled={exporting}
            >
              <FileDown className="h-3 w-3 mr-1" />
              {exporting ? '导出中...' : '导出对账单'}
            </Button>
          </CardContent>
        </Card>

        <div className="text-[10px] text-muted-foreground space-y-0.5">
          <p>入金：银行账户 → 证券账户（实时到账）</p>
          <p>出金：证券账户 → 银行账户（T+1 到账）</p>
          <p>大额出金可能需要额外审批，请提前联系券商</p>
        </div>
      </div>
      {/* R58：useConfirm 二次确认对话框 portal 渲染 */}
      <TransferConfirmDialog />
    </div>
  )
}
