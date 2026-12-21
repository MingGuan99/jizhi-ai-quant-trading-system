// Lakehouse SQL 控制台的前端 SELECT-only 校验。
//
// 从 LakehouseView.tsx 抽出 —— 组件 (.tsx) 文件只应导出组件, 否则触发
// eslint react-refresh/only-export-components 警告; 纯逻辑 helper 归 lib/ 并就近单测。
//
// 后端有同样的校验, 这里仅给用户 instant feedback 避免来回 400。
// 与 routers/lakehouse.py::_FORBIDDEN_KEYWORDS 关键字一致。任何一边新增/删除
// keyword 都必须同步另一边, 否则用户会看到"前端通过、后端 400"的困惑体验, 或反过来。
export const FORBIDDEN_SQL = [
  // DDL / DML / 系统命令
  'insert', 'update', 'delete', 'drop', 'alter', 'create', 'truncate',
  'replace', 'merge', 'attach', 'detach', 'copy', 'export', 'import',
  'pragma', 'set', 'load', 'install', 'vacuum', 'checkpoint', 'force', 'call',
  // DuckDB 表函数族 (P0 修复 2026-05-24 — 防止 admin 越权读 lakehouse 外文件)
  'read_csv', 'read_csv_auto', 'read_parquet', 'read_json', 'read_json_auto',
  'read_blob', 'read_text', 'sniff_csv', 'glob', 'parquet_scan', 'iceberg_scan',
  // K2-129 (2026-08-16)：DuckDB 扩展安装时其余可读外部文件的表函数 ——
  // 旧清单与后端 _FORBIDDEN_KEYWORDS 同步缺失。与后端 lakehouse.py 同步补齐，勿单边增删。
  'delta_scan', 'sqlite_scan', 'postgres_scan', 'mysql_scan',
]

export function frontValidateSql(sql: string): string | null {
  const s = sql.trim().toLowerCase()
  if (!s) return 'SQL 不能为空'
  const firstToken = s.split(/\s+/, 1)[0] ?? ''
  if (!['select', 'with', 'describe', 'show', 'explain'].includes(firstToken)) {
    return `首词必须是 select / with / describe / show / explain (当前: ${firstToken})`
  }
  if (s.includes(';') || s.includes('--') || s.includes('/*') || s.includes('*/')) {
    return '禁止多语句分号或注释 (-- /* */)'
  }
  for (const kw of FORBIDDEN_SQL) {
    if (new RegExp(`\\b${kw}\\b`).test(s)) return `禁用关键字: ${kw}`
  }
  return null
}
