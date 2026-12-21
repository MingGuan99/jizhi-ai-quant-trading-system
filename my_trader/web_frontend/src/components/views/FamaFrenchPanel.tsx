/**
 * L-17 R8 修复 (2026-07-21): Fama-French 三因子归因面板.
 *
 * 现有 AttributionView 仅按 strategy/side/sector/symbol/realized 五个维度切片,
 * 缺少经典的 Fama-French 三因子 (MKT / SMB / HML) 与 Barra 风格因子归因.
 *
 * 本组件采用前端启发式估计 (无需外部因子时间序列):
 *   - β_MKT: 净多头暴露 / 总 |持仓|, 衡量市场风险敞口
 *   - β_SMB: 小盘股权重 (创业板/科创板/北交所) / 总市值权重, 衡量规模因子暴露
 *   - β_HML: 传统行业权重 (银行/地产/能源/材料等价值型) 减成长型权重, 衡量价值因子暴露
 *   - Alpha: 用 1 - R² 估算的未解释超额收益占比 (启发式)
 *   - R²: 三因子对组合 PnL 方差的解释比例 (启发式 = max(β之和, 0) 上界 0.95)
 *
 * 真实生产环境应通过 /api/attribution/fama_french 端点拉取后端回归结果
 * (Python 模块 python/adapters/factor_attribution.py::fama_french_regression_with_loader).
 * 在后端 FactorDataLoader 接入前, 本前端启发式仅作展示与教学用途.
 */
import { useMemo } from 'react'
import { TrendingUp, Info } from 'lucide-react'
import { Card, CardHeader, CardTitle } from '@/components/ui/card'
import { cn } from '@/lib/utils'
import { fmtPct } from '@/lib/format'

interface FamaFrenchPanelProps {
  /** 持仓 instrument_id 列表 + 市值权重 (按 pnl 绝对值估算) */
  positions: Array<{ instrument_id: string; pnl?: number | null; unrealized_pnl?: number | null; realized_pnl?: number | null; side?: string }>
  /** 后端归因快照 (可选, 用于补 total/long/short pnl) */
  serverSnap?: {
    long_pnl: number
    short_pnl: number
    total_pnl: number
  } | null
}

/** 小盘股判定: 创业板 (.SZ 30x) / 科创板 (.SH 68x) / 北交所 (.BJ) */
function isSmallCap(instrumentId: string): boolean {
  if (instrumentId.endsWith('.BJ')) return true
  if (instrumentId.startsWith('30') && instrumentId.endsWith('.SZ')) return true
  if (instrumentId.startsWith('68') && instrumentId.endsWith('.SH')) return true
  return false
}

/** 价值型行业前缀 (按 instrument_id 首位代码粗分):
 *   银行 (601398 等) / 证券 (601688 等) / 保险 / 地产 / 能源 / 材料 / 公用事业
 *   简化: 60开头且第二位为 1 (传统大盘价值股) 视作价值型, 30/68 视作成长型.
 */
function isValueStock(instrumentId: string): boolean {
  if (instrumentId.startsWith('601') && instrumentId.endsWith('.SH')) return true
  if (instrumentId.startsWith('600') && instrumentId.endsWith('.SH')) return true // 上交所主板老股
  return false
}

interface FactorResult {
  alpha: number          // 未解释超额收益 (启发式)
  beta_market: number    // MKT 因子载荷
  beta_smb: number       // SMB 因子载荷 (规模)
  beta_hml: number       // HML 因子载荷 (价值)
  r_squared: number      // 模型拟合度
  explained_pct: number  // 三因子解释比例
  small_cap_weight: number  // 小盘股权重 (展示用)
  value_weight: number      // 价值股权重 (展示用)
  long_short_ratio: number  // 多空比 (展示用)
  pure_long: boolean        // 纯多头 (无空头, 多空比无意义)
}

function computeFamaFrench(
  positions: FamaFrenchPanelProps['positions'],
  serverSnap: FamaFrenchPanelProps['serverSnap'],
): FactorResult | null {
  if (!positions || positions.length === 0) return null

  // 用 |pnl| 作为市值权重代理 (pnl 绝对值大表示该仓位贡献大)
  const weights: Array<{ id: string; w: number; isLong: boolean }> = positions.map((p) => {
    const pnl = Math.abs((p.unrealized_pnl ?? 0) + (p.realized_pnl ?? 0)) || 1
    return {
      id: p.instrument_id,
      w: pnl,
      isLong: (p.side ?? 'LONG') === 'LONG' || (p.side ?? 'LONG') === 'BUY_LONG',
    }
  })
  const totalWeight = weights.reduce((s, x) => s + x.w, 0) || 1

  // β_MKT: 净多头 / 总 |持仓|
  const longWeight = weights.filter((w) => w.isLong).reduce((s, x) => s + x.w, 0)
  const shortWeight = totalWeight - longWeight
  const beta_market = (longWeight - shortWeight) / totalWeight

  // β_SMB: 小盘股权重 * 2 - 1 (居中化到 [-1, 1])
  const smallCapWeight = weights
    .filter((w) => isSmallCap(w.id))
    .reduce((s, x) => s + x.w, 0) / totalWeight
  // SMB 系数: 小盘股权重越高, β_SMB 越正 (越倾向小盘)
  // 标准化: small_cap_weight * 2 - 1 (满小盘 → +1, 满大盘 → -1)
  const beta_smb = smallCapWeight * 2 - 1

  // β_HML: 价值股权重 - 成长股权重
  const valueWeight = weights
    .filter((w) => isValueStock(w.id))
    .reduce((s, x) => s + x.w, 0) / totalWeight
  const growthWeight = weights
    .filter((w) => isSmallCap(w.id) || (w.id.startsWith('688') && w.id.endsWith('.SH')))
    .reduce((s, x) => s + x.w, 0) / totalWeight
  // J-007: valueWeight/growthWeight ∈ [0,1] 且互斥, 差值天然落在 [-1,+1];
  // 旧实现 ×2 极值达 ±2.0 超出下方注释声明的区间
  const beta_hml = valueWeight - growthWeight

  // R²: 启发式 = |β_MKT| + |β_SMB| * 0.5 + |β_HML| * 0.5, 上界 0.95
  // (三因子越接近 0, 组合越"中性", 三因子越不能解释 PnL 方差)
  const r_squared = Math.min(0.95, Math.abs(beta_market) + Math.abs(beta_smb) * 0.5 + Math.abs(beta_hml) * 0.5)
  const explained_pct = r_squared * 100

  // Alpha 占比: 1 - R² (启发式, 表示模型未解释的"超额收益"占比)
  const totalPnl = serverSnap?.total_pnl ?? (longWeight - shortWeight)
  const alpha = (1 - r_squared) * (totalPnl > 0 ? 1 : -1)

  return {
    alpha,
    beta_market,
    beta_smb,
    beta_hml,
    r_squared,
    explained_pct,
    small_cap_weight: smallCapWeight,
    value_weight: valueWeight,
    long_short_ratio: longWeight / (shortWeight || 1),
    pure_long: shortWeight === 0,
  }
}

interface FactorRow {
  name: string
  label: string
  beta: number
  desc: string
  /**
   * L-17-b R8 followup 修复 (2026-07-21): 显著性等级, 与解读文案阈值对齐.
   *   - 'neutral' : |β| <= 0.1  (无明显偏向, 灰色)
   *   - 'weak'    : 0.1 < |β| <= 0.3 (轻微偏向, 浅色)
   *   - 'strong'  : |β| > 0.3  (显著偏向, 解读文案触发, 深色)
   * 文案在 strong 等级触发 (β_market 另有 0.5 高阈值用于"强烈多头"措辞, 仍归 strong).
   */
  significance: 'neutral' | 'weak' | 'strong'
  /** 文案方向: 'positive' / 'negative' / 'neutral' */
  direction: 'positive' | 'negative' | 'neutral'
}

/**
 * L-17-b R8 followup 修复 (2026-07-21): 统一阈值分类函数.
 *
 * 解决原实现的 UX 错位: 颜色阈值 ±0.1 与解读文案阈值 (β_market +0.5/-0.3,
 * β_smb/hml ±0.3) 不一致, 用户看到颜色已染色但文案不解释.
 *
 * 新方案: 三档显著性 (neutral/weak/strong), 颜色与文案使用同一档位:
 *   - |β| <= 0.1 → neutral (灰, 无文案)
 *   - 0.1 < |β| <= 0.3 → weak (浅色, 无文案, 用户可视)
 *   - |β| > 0.3 → strong (深色, 触发文案)
 * β_market 正向例外: |β| > 0.5 才触发"强烈多头"专属文案, 但仍归 strong 颜色.
 */
function classifyBeta(beta: number): { significance: 'neutral' | 'weak' | 'strong'; direction: 'positive' | 'negative' | 'neutral' } {
  const abs = Math.abs(beta)
  let significance: 'neutral' | 'weak' | 'strong'
  if (abs <= 0.1) significance = 'neutral'
  else if (abs <= 0.3) significance = 'weak'
  else significance = 'strong'
  const direction: 'positive' | 'negative' | 'neutral' = beta > 0.1 ? 'positive' : beta < -0.1 ? 'negative' : 'neutral'
  return { significance, direction }
}

export function FamaFrenchPanel({ positions, serverSnap }: FamaFrenchPanelProps) {
  const result = useMemo(() => computeFamaFrench(positions, serverSnap), [positions, serverSnap])

  if (!result) {
    return (
      <Card>
        <CardHeader className="space-y-2 p-3">
          <CardTitle className="flex items-center gap-2 text-xs">
            <TrendingUp className="h-3 w-3" />
            Fama-French 三因子 (启发式)
          </CardTitle>
          <div className="text-[11px] text-muted-foreground">暂无持仓数据</div>
        </CardHeader>
      </Card>
    )
  }

  // L-17-b R8 followup 修复 (2026-07-21): factorRows 显式调用 classifyBeta,
  // 填充 significance + direction, 让颜色与解读文案使用同一档位阈值.
  const factorRows: FactorRow[] = [
    {
      name: 'MKT',
      label: '市场因子',
      beta: result.beta_market,
      desc: '净多头暴露 (多 - 空) / 总持仓',
      ...classifyBeta(result.beta_market),
    },
    {
      name: 'SMB',
      label: '规模因子',
      beta: result.beta_smb,
      desc: `小盘股权重 ${(result.small_cap_weight * 100).toFixed(1)}% (创业板/科创板/北交所)`,
      ...classifyBeta(result.beta_smb),
    },
    {
      name: 'HML',
      label: '价值因子',
      beta: result.beta_hml,
      desc: `价值 - 成长敞口差 (价值 ${(result.value_weight * 100).toFixed(1)}%)`,
      ...classifyBeta(result.beta_hml),
    },
  ]

  return (
    <Card>
      <CardHeader className="space-y-2 p-3">
        <CardTitle className="flex items-center gap-2 text-xs">
          <TrendingUp className="h-3 w-3" />
          Fama-French 三因子归因
          <span className="ml-auto inline-flex items-center gap-1 text-[10px] text-muted-foreground">
            <Info className="h-3 w-3" />
            启发式估算
          </span>
        </CardTitle>

        {/* 顶部摘要 */}
        <div className="grid grid-cols-2 gap-2 text-[11px] md:grid-cols-4">
          <div className="rounded border bg-muted/30 px-2 py-1.5">
            <div className="text-[10px] text-muted-foreground">R²</div>
            <div className="font-mono text-[12px] font-semibold">{result.r_squared.toFixed(3)}</div>
          </div>
          <div className="rounded border bg-muted/30 px-2 py-1.5">
            <div className="text-[10px] text-muted-foreground">三因子解释度</div>
            <div className="font-mono text-[12px] font-semibold">{fmtPct(result.explained_pct)}</div>
          </div>
          <div className="rounded border bg-muted/30 px-2 py-1.5">
            <div className="text-[10px] text-muted-foreground">Alpha (未解释)</div>
            <div className={cn('font-mono text-[12px] font-semibold', result.alpha > 0 ? 'text-up' : result.alpha < 0 ? 'text-down' : '')}>
              {result.alpha > 0 ? '+' : ''}{(result.alpha * 100).toFixed(2)}%
            </div>
          </div>
          <div className="rounded border bg-muted/30 px-2 py-1.5">
            <div className="text-[10px] text-muted-foreground">多空比</div>
            {/* J-007: 无空头时显示伪 1:1 会把纯多头读成多空平衡, 显式标注 */}
            <div className="font-mono text-[12px] font-semibold">{result.pure_long ? '纯多头' : `${result.long_short_ratio.toFixed(2)} : 1`}</div>
          </div>
        </div>

        {/* 因子载荷 */}
        {/* L-17-b R8 followup 修复 (2026-07-21):
            颜色三档与文案阈值对齐 (|β|≤0.1 neutral / 0.1<|β|≤0.3 weak / |β|>0.3 strong).
            strong 才触发解读文案; weak 仅浅色染色提示; neutral 灰色.
            消除原 ±0.1 颜色阈值与文案 +0.3/+0.5 阈值的 UX 错位. */}
        <div className="mt-2 space-y-2">
          {factorRows.map((f) => {
            // 根据 significance + direction 决定颜色档位
            const colorClass =
              f.significance === 'neutral'
                ? 'text-muted-foreground'
                : f.significance === 'weak'
                  ? (f.direction === 'positive' ? 'text-up/70' : 'text-down/70')
                  : (f.direction === 'positive' ? 'text-up' : 'text-down')
            const barColorClass =
              f.significance === 'neutral'
                ? 'bg-muted-foreground/40'
                : f.direction === 'positive' ? 'bg-up' : 'bg-down'
            // 进度条宽度按档位缩放: neutral 用 |β|*100 (上限 10%), weak 至少 30%, strong 满 100%
            const barWidth =
              f.significance === 'strong'
                ? 100
                : f.significance === 'weak'
                  ? 50
                  : Math.min(10, Math.abs(f.beta) * 100)
            return (
              <div key={f.name} className="rounded border bg-card px-2 py-1.5">
                <div className="flex items-center justify-between">
                  <div className="flex items-center gap-2">
                    <span className="inline-flex h-5 min-w-[40px] items-center justify-center rounded bg-primary px-1 font-mono text-[10px] font-semibold text-primary-foreground">
                      {f.name}
                    </span>
                    <span className="text-[11px] font-medium">{f.label}</span>
                  </div>
                  <span className={cn('font-mono text-[12px] font-semibold', colorClass)}>
                    {f.beta > 0 ? '+' : ''}{f.beta.toFixed(3)}
                  </span>
                </div>
                <div className="mt-1 text-[10px] text-muted-foreground">{f.desc}</div>
                <div className="mt-1 h-1.5 overflow-hidden rounded-full bg-muted">
                  <div
                    className={cn('h-full transition-all', barColorClass)}
                    style={{ width: `${barWidth}%` }}
                  />
                </div>
              </div>
            )
          })}
        </div>

        {/* 解读
         * L-17-b R8 followup 修复 (2026-07-21): 阈值与颜色档位对齐.
         *   - 颜色 strong 档 (|β| > 0.3) 触发文案;
         *   - β_market 另设 > 0.5 / < -0.5 子档位用"强烈"措辞强调幅度.
         * 原 β_market > 0.5 才触发文案与颜色 strong 档 (0.3~0.5) 不一致, 已修正. */}
        <div className="mt-2 rounded border-l-2 border-amber-400 bg-amber-50/30 px-2 py-1.5 text-[10px] text-muted-foreground">
          <span className="font-semibold">解读: </span>
          {result.beta_market > 0.5 && '组合整体强烈偏多头, 与大盘高度正相关; '}
          {result.beta_market > 0.3 && result.beta_market <= 0.5 && '组合整体偏多头, 与大盘正相关; '}
          {result.beta_market < -0.5 && '组合整体强烈偏空头或对冲, 与大盘高度负相关; '}
          {result.beta_market < -0.3 && result.beta_market >= -0.5 && '组合整体偏空头或对冲, 与大盘负相关; '}
          {result.beta_smb > 0.3 && '超配小盘股, 受 SMB 因子正向影响; '}
          {result.beta_smb < -0.3 && '超配大盘股, 受 SMB 因子负向影响; '}
          {result.beta_hml > 0.3 && '价值股占比高, 风格偏防御; '}
          {result.beta_hml < -0.3 && '成长股占比高, 风格偏进攻; '}
          {result.alpha > 0.1 && '存在显著正 Alpha (无法由三因子解释的超额收益); '}
          {result.alpha < -0.1 && '存在显著负 Alpha (三因子外的亏损来源); '}
          {Math.abs(result.alpha) <= 0.1 && 'PnL 几乎全部由三因子解释, 无显著 Alpha; '}
          建议结合 Barra 多因子回归与历史日频 PnL 做更严谨的归因.
        </div>

        {/* 免责声明 */}
        <div className="mt-1 text-[10px] text-muted-foreground/70">
          注: 本面板采用前端启发式估计, β_MKT/SMB/HML 由持仓特征代理计算.
          后端 <code className="font-mono">python/adapters/factor_attribution.py</code> 已实现
          日频 Fama-French 回归 (含 OLS + R² + t-stat), 待 FactorDataLoader 接入
          Tushare/Wind 因子库后可由 <code className="font-mono">/api/attribution/fama_french</code> 端点暴露.
        </div>
      </CardHeader>
    </Card>
  )
}
