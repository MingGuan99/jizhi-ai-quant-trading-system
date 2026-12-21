/**
 * I1-043 (2026-08-17): 向导日期校验权威源。
 *
 * 原实现 dateValidation 仅在 StepParameters 展示红字，不拦「下一步」导航 ——
 * start>end / 缺日期 / 超区间等错误可以一路走到确认页。抽为共享纯函数后，
 * StepParameters（展示）与 ConfigWizard.canProceed（闸口）共用同一口径：
 *   - 两端日期必填且可解析；
 *   - 开始不得晚于结束；
 *   - 周期不超过 10000 天（前端护栏，后端 run/precheck 无此校验）。
 *
 * BUG-BT-F401 (2026-08-19): 同日区间（start == end）放行 —— 后端 /run 与
 * /precheck 均只拦 start > end，SOP「T0 日内用 none 复权」即同日场景；
 * 旧实现 `diffDays < 1` 把同日判「至少需要1天」，前端凭空加严拦截合法 T0 回测。
 */
export function validateWizardDates(startDate: string, endDate: string): string[] {
  const errors: string[] = []
  if (!startDate) {
    errors.push('请选择开始日期')
  }
  if (!endDate) {
    errors.push('请选择结束日期')
  }
  if (startDate && endDate) {
    const start = new Date(startDate)
    const end = new Date(endDate)
    if (isNaN(start.getTime()) || isNaN(end.getTime())) {
      errors.push('日期格式无效')
    } else if (start > end) {
      errors.push('开始日期不能晚于结束日期')
    } else {
      const diffDays = Math.round((end.getTime() - start.getTime()) / (1000 * 60 * 60 * 24))
      if (diffDays > 10000) {
        errors.push('回测周期不能超过10000天')
      }
    }
  }
  return errors
}
