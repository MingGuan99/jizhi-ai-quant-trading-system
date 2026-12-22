/** 首启帮助块文案：公开源码版的密码只在本机首次启动时随机生成。 */

export interface FirstRunHintCopy {
  summary: string
  location: string
  recovery: string
}

export function firstRunHintCopy(): FirstRunHintCopy {
  return {
    summary:
      '首次登录：账号固定为 admin，初始密码由本机在首次启动时随机生成，' +
      '请查看配置根下的「首启登录信息.txt」。首次登录后必须修改密码。',
    location:
      '公开源码版的默认配置根是 %LOCALAPPDATA%\\jizhi-ai-quant-public；' +
      '启动日志也会打印实际配置根与首启登录信息文件的位置。',
    recovery:
      '恢复密码分两种机器状态：未改密机器删除配置根下的 credentials.env 后重启，' +
      '会重新生成本机随机密码；已改密机器请使用修改后的密码，' +
      '删除配置根下的 auth_state.json 后重启会重新生成本机随机密码（已登录会话会失效）。',
  }
}
