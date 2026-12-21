import { useEffect, useId, useMemo, useCallback } from 'react'
import { Input } from '@/components/ui/input'
import { Switch } from '@/components/ui/switch'
import { Select } from '@/components/ui/select'
import type { StrategyConfigSchema, StrategyConfigField } from '../shared/types'

interface DynamicParamsFormProps {
  schema: StrategyConfigSchema
  parameters: string
  onChange: (json: string) => void
}

function parseJsonSafe(json: string): Record<string, unknown> | null {
  try {
    const parsed = JSON.parse(json)
    return typeof parsed === 'object' && parsed !== null && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : null
  } catch {
    return null
  }
}

function defaultValuesFromSchema(schema: StrategyConfigSchema): Record<string, unknown> {
  const values: Record<string, unknown> = {}
  for (const field of schema.fields) {
    if (field.default !== undefined) {
      values[field.name] = field.default
    }
  }
  return values
}

function getFieldValue(values: Record<string, unknown>, field: StrategyConfigField): unknown {
  if (field.name in values) return values[field.name]
  return field.default ?? ''
}

function parseFieldValue(type: StrategyConfigField['type'], raw: string): unknown {
  if (raw === '') return null
  if (type === 'int') {
    const n = Number(raw)
    return Number.isNaN(n) ? null : Math.round(n)
  }
  if (type === 'float' || type === 'decimal') {
    const n = Number(raw)
    return Number.isNaN(n) ? null : n
  }
  return raw
}

function formatFieldValue(type: StrategyConfigField['type'], value: unknown): string {
  if (value === null || value === undefined) return ''
  if (type === 'bool') return value ? 'true' : 'false'
  return String(value)
}

function FieldLabel({ field, htmlFor }: { field: StrategyConfigField; htmlFor: string }) {
  return (
    <label htmlFor={htmlFor} className="block text-sm font-medium">
      {field.name}
      {field.optional && <span className="ml-1 text-xs text-muted-foreground">(可选)</span>}
    </label>
  )
}

interface FieldComponentProps {
  field: StrategyConfigField
  value: unknown
  onChange: (v: unknown) => void
  /** 同一页面可渲染多个 DynamicParamsForm (多策略模式), 用 useId 前缀保证控件 id 唯一 */
  idPrefix: string
}

function NumberField({
  field,
  value,
  onChange,
  idPrefix,
}: FieldComponentProps) {
  const text = formatFieldValue(field.type, value)
  const numericValue = typeof value === 'number' ? value : Number(value)
  const hasSlider = typeof field.min === 'number' && typeof field.max === 'number'
  const inputId = `${idPrefix}-${field.name}`

  const handleTextChange = (raw: string) => {
    if (raw === '') {
      onChange(field.optional ? null : 0)
      return
    }
    const parsed = parseFieldValue(field.type, raw)
    // I1-048 (2026-08-17 盲核): 文本输入不夹逼 min/max —— 滑块夹逼、文本原样
    // 越界写入（min/max 此前只是 HTML 属性不拦受控输入）
    if (typeof parsed === 'number' && Number.isFinite(parsed)) {
      if (typeof field.min === 'number' && parsed < field.min) {
        onChange(field.min)
        return
      }
      if (typeof field.max === 'number' && parsed > field.max) {
        onChange(field.max)
        return
      }
    }
    onChange(parsed)
  }

  return (
    <div className="space-y-1.5">
      <FieldLabel field={field} htmlFor={inputId} />
      <div className="flex items-center gap-2">
        <Input
          id={inputId}
          type="number"
          value={text}
          onChange={(e) => handleTextChange(e.target.value)}
          className="h-8 text-sm"
          step={field.step}
          min={field.min}
          max={field.max}
          aria-label={field.name}
        />
        <span className="min-w-[3rem] text-right text-xs tabular-nums text-muted-foreground">
          {text}
        </span>
      </div>
      {hasSlider && (
        <input
          type="range"
          min={field.min}
          max={field.max}
          step={field.step ?? (field.type === 'int' ? 1 : 0.1)}
          value={Number.isFinite(numericValue) ? numericValue : (field.min ?? 0)}
          onChange={(e) => onChange(parseFieldValue(field.type, e.target.value))}
          className="w-full accent-primary"
          data-testid={`range-${field.name}`}
          aria-label={`${field.name} 滑块`}
        />
      )}
    </div>
  )
}

function EnumField({
  field,
  value,
  onChange,
  idPrefix,
}: FieldComponentProps) {
  const options = useMemo(
    () =>
      (field.options ?? []).map((opt) => ({
        // I1-048 (2026-08-17 盲核): 数字型 enum 选项 String 归一 —— 旧实现
        // value===string 才回显（数字选项永不选中）、回写变字符串写回 JSON
        value: String(opt),
        label: String(opt),
      })),
    [field.options],
  )
  const selectId = `${idPrefix}-${field.name}`
  return (
    <div className="space-y-1.5">
      <FieldLabel field={field} htmlFor={selectId} />
      <Select
        id={selectId}
        value={value != null ? String(value) : ''}
        onChange={(e) => onChange(e.target.value)}
        options={options}
        className="w-full text-sm"
        aria-label={field.name}
      />
    </div>
  )
}

function BoolField({
  field,
  value,
  onChange,
  idPrefix,
}: FieldComponentProps) {
  const switchId = `${idPrefix}-${field.name}`
  return (
    <div className="flex items-center justify-between rounded-md border border-input bg-background px-3 py-2">
      <FieldLabel field={field} htmlFor={switchId} />
      <Switch
        id={switchId}
        checked={Boolean(value)}
        onCheckedChange={(checked) => onChange(checked)}
        label={field.name}
      />
    </div>
  )
}

function StringField({
  field,
  value,
  onChange,
  idPrefix,
}: FieldComponentProps) {
  const inputId = `${idPrefix}-${field.name}`
  return (
    <div className="space-y-1.5">
      <FieldLabel field={field} htmlFor={inputId} />
      <Input
        id={inputId}
        type="text"
        value={typeof value === 'string' ? value : ''}
        onChange={(e) => onChange(e.target.value)}
        className="h-8 text-sm"
        aria-label={field.name}
      />
    </div>
  )
}

/**
 * Stage 4 修复 (2026-07-21): 基于策略 Config schema 动态渲染参数表单.
 * - 支持 int / float / decimal (数字+可选滑块) / enum (select) / bool (switch) / string (text).
 * - schema 切换时若 parameters 为空或解析失败, 用 schema 默认值回填 (通过 onChange 上抛).
 * - 字段值缺失时回退到 schema default, 保证表单始终可编辑.
 */
export function DynamicParamsForm({ schema, parameters, onChange }: DynamicParamsFormProps) {
  const currentValues = useMemo(() => parseJsonSafe(parameters) ?? {}, [parameters])
  // useId 含冒号 (:r0:), HTML id 合法但做 CSS 选择器需转义; 这里只用于 htmlFor 关联, 去掉冒号更干净
  const idPrefix = `dpf${useId().replace(/:/g, '')}`

  useEffect(() => {
    if (!schema.fields.length) return
    const parsed = parseJsonSafe(parameters)
    if (parsed === null || Object.keys(parsed).length === 0) {
      const defaults = defaultValuesFromSchema(schema)
      if (Object.keys(defaults).length > 0) {
        onChange(JSON.stringify(defaults, null, 2))
      }
    }
  }, [schema, parameters, onChange])

  const handleFieldChange = useCallback(
    (name: string, value: unknown) => {
      const next = { ...currentValues, [name]: value }
      onChange(JSON.stringify(next, null, 2))
    },
    [currentValues, onChange],
  )

  return (
    <div className="space-y-3">
      {schema.fields.map((field) => {
        const value = getFieldValue(currentValues, field)
        const common = { field, value, onChange: (v: unknown) => handleFieldChange(field.name, v), idPrefix }
        switch (field.type) {
          case 'int':
          case 'float':
          case 'decimal':
            return <NumberField key={field.name} {...common} />
          case 'enum':
            return <EnumField key={field.name} {...common} />
          case 'bool':
            return <BoolField key={field.name} {...common} />
          case 'string':
          default:
            return <StringField key={field.name} {...common} />
        }
      })}
    </div>
  )
}
