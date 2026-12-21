import { Select } from '@/components/ui/select'
import { Input } from '@/components/ui/input'
import type { BacktestDataType } from '../../shared/types'
import { DATA_PERIOD_OPTIONS } from '../stepAdvancedOptions'

interface DataConfigSectionProps {
  dataType?: BacktestDataType
  dataSource?: string
  dataTypeOptions: Array<{ value: string; label: string }>
  onDataTypeChange: (v: BacktestDataType) => void
  onDataSourceChange: (v: string) => void
  /** 2026-08-04 datadir 改造: 数据周期（仅 bar 类型展示; '' = 默认不传） */
  dataPeriod?: string
  onDataPeriodChange?: (v: string) => void
}

/** 数据类型 + 数据周期 + 数据源 */
export function DataConfigSection({
  dataType,
  dataSource,
  dataTypeOptions,
  onDataTypeChange,
  onDataSourceChange,
  dataPeriod,
  onDataPeriodChange,
}: DataConfigSectionProps) {
  const isBar = (dataType ?? 'bar') === 'bar'
  return (
    <div className="border-t pt-3">
      <div className="mb-2 text-[var(--bt-font-sm)] font-semibold text-muted-foreground uppercase tracking-wider">
        数据
      </div>
      <div className="space-y-4">
        <div className="space-y-2">
          <label htmlFor="dc-data-type" className="text-sm font-medium">数据类型</label>
          <Select
            id="dc-data-type"
            data-testid="data-type-select"
            options={dataTypeOptions}
            value={dataType ?? 'bar'}
            onChange={(e) => onDataTypeChange(e.target.value as BacktestDataType)}
            className="w-full"
          />
          <p className="text-xs text-muted-foreground">
            tick / orderbook_deltas 需对应粒度数据，缺失时回退合成数据
          </p>
        </div>
        {isBar && onDataPeriodChange && (
          <div className="space-y-2">
            <label htmlFor="dc-data-period" className="text-sm font-medium">数据周期</label>
            <Select
              id="dc-data-period"
              data-testid="data-period-select"
              options={DATA_PERIOD_OPTIONS}
              value={dataPeriod ?? ''}
              onChange={(e) => onDataPeriodChange(e.target.value)}
              className="w-full"
            />
            <p className="text-xs text-muted-foreground">
              分钟级/日线真实数据优先读 QMT 终端本地缓存，缺失区间经 MiniQMT 实时回补
            </p>
          </div>
        )}
        <div className="space-y-2">
          <label htmlFor="dc-data-source" className="text-sm font-medium">数据源</label>
          <Input
            id="dc-data-source"
            data-testid="data-source-input"
            value={dataSource ?? ''}
            onChange={(e) => onDataSourceChange(e.target.value)}
            placeholder="留空=catalog 默认；.csv/.parquet 路径（replay:// 已退役，输入将显式报错）"
          />
          <p className="text-xs text-muted-foreground">
            留空走数据目录默认（无真实数据时为合成数据）；合成数据指标不可作为生产评估依据
          </p>
        </div>
      </div>
    </div>
  )
}
