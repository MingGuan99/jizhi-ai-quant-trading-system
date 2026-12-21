/**
 * 首启帮助块文案（2026-12-02 1.0.76 安装态现场）。
 *
 * 现场：登录页把配置根写死成 `%LOCALAPPDATA%\hx-terminal`，并称「退出终端后删除同目录
 * credentials.env 再启动会重新生成为交付方给你的这组密码」。而本机实际配置根由
 * `MT_TASK_STATE_ROOT` 解析（`D:\mynautilustrader-state`），且已改密机器的
 * `auth_state.json` 让该恢复步骤不成立（必须删 `auth_state.json`）。客户照页面指引反复
 * 失败，触发 5 次/15 分钟的账号锁定。
 *
 * 页面是浏览器渲染，拿不到后端进程的解析结果；这里**不猜目录**，改为：
 * - 明说真实配置根由终端启动时打印（首启登录信息.txt / 启动日志），不再写死用户目录；
 * - 恢复步骤按机器状态分两支写清，删除目标明确到文件名。
 */

export interface FirstRunHintCopy {
  summary: string
  location: string
  recovery: string
}

export function firstRunHintCopy(): FirstRunHintCopy {
  return {
    summary:
      '首次登录：账号固定为 admin，密码用交付方提供给你的登录凭证' +
      '（安装包已预设；同一版本预设一致，已改密机器例外）。',
    location:
      '桌面版在本机也记着这组密码：打开配置根下的「首启登录信息.txt」即见账号密码，' +
      '启动日志同样会打印该配置根的**实际路径**（安装切换时由 MT_TASK_STATE_ROOT 指定）；' +
      '本页不再写死用户目录。',
    recovery:
      '恢复密码分两种机器状态：未改密机器删除配置根下的 credentials.env 后重启，' +
      '会重新生成为交付方给你的这组预设密码；已改密机器安装包预设不生效，' +
      '须删除配置根下的 auth_state.json 后重启（删除后已登录会话失效，需要重新登录）。',
  }
}
