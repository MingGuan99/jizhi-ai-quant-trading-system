use std::sync::Mutex;

use tauri::{
    menu::{Menu, MenuItem, PredefinedMenuItem},
    tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent},
    AppHandle, Emitter, Manager, State, WebviewUrl, WebviewWindowBuilder,
};
use tauri_plugin_shell::process::CommandChild;
use tauri_plugin_shell::ShellExt;

/// Windows 桌面壳是 GUI 子系统（`main.rs` 的 `windows_subsystem = "windows"`），
/// **进程本身没有控制台**。在这种宿主下按默认方式启动控制台程序（python / taskkill /
/// tasklist / powershell …），Windows 会为该子进程**新分配一个控制台**；Win11 默认终端是
/// Windows Terminal 时，它就表现为一个可见窗口（标题 = 该子进程的镜像路径），用户看到「弹窗」。
///
/// 2026-10-02 实机归因：打包壳（无控制台）拉起 Python 时弹窗标题正是解释器路径
/// （`…\.venv\Scripts\python.exe`）；该解释器再派生的 git / tasklist 也会各自再弹一个。
/// 仓库既有同型加固只在 Python 侧（`tests/test_engine_spawn_no_console_20260915.py` 钉住
/// `CREATE_NO_WINDOW`），Rust 侧一直缺 —— 本助手补齐该口径。
///
/// ⇒ 本壳所有「启动控制台程序」一律走 [`hidden_command`]，Windows 上加 `CREATE_NO_WINDOW`。
#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

/// 构造「不分配可见控制台」的子进程命令（口径说明见 `CREATE_NO_WINDOW`）。
///
/// 非 Windows 平台不加任何标志，行为与 `std::process::Command::new` 一致。
fn hidden_command(program: impl AsRef<std::ffi::OsStr>) -> std::process::Command {
    let command = std::process::Command::new(program);
    #[cfg(windows)]
    let command = {
        use std::os::windows::process::CommandExt as _;
        let mut command = command;
        command.creation_flags(CREATE_NO_WINDOW);
        command
    };
    command
}

/// 公开源码版的独立运行状态根。
///
/// 不读取内部版默认的 `%LOCALAPPDATA%\hx-terminal`：独立构建应使用自己的
/// 首启凭据、auth_state、锁和日志目录。显式设置 `MT_TASK_STATE_ROOT` 时仍优先采用。
fn public_state_root() -> std::path::PathBuf {
    if let Some(value) = std::env::var_os("MT_TASK_STATE_ROOT") {
        return std::path::PathBuf::from(value);
    }
    let base = std::env::var_os("LOCALAPPDATA")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    base.join("jizhi-ai-quant-public")
}

/// 判断现有窗口 URL 是否已指向目标（仅比 path + query，忽略 origin）。
fn window_already_at(current: &str, target: &str) -> bool {
    if target.is_empty() || current == target {
        return true;
    }
    // current 多为完整 URL（tauri://localhost/?… / http://localhost:1420/?…）；
    // target 多为 App 相对路径 "/?view=backtest&compareJobs=…"
    if target.starts_with('/') {
        if let Some(rest) = current.split("://").nth(1) {
            if let Some(path_q) = rest.find('/').map(|i| &rest[i..]) {
                return path_q == target;
            }
        }
        return current.ends_with(target);
    }
    current == target
}

/// URL 白名单：仅允许 App 相对路径（/ 开头）或本机开发地址（localhost / 127.0.0.1）。
/// 其余一律拒绝，防止桌面壳被用于打开任意外部 URL（钓鱼/协议注入）。
/// 必须解析后比对 host：`starts_with("http://localhost")` 会被
/// `http://localhost.evil.com`（后缀欺骗）与 `http://localhost@evil.com`
/// （userinfo 欺骗，真实 host = evil.com）绕过（2026-09-15 发行链审计 A1）。
/// 相对路径分支同样要防 scheme-relative：`//evil.com` / `/\evil.com` 是 RFC 3986
/// network-path reference，Tauri `WebviewUrl::App` 内部走 `Url::join` 会解析成
/// 外部 origin（独立审计 #1 实证到 tauri manager/webview.rs 的 join 行为）。
fn is_allowed_window_url(url: &str) -> bool {
    if url.starts_with('/') {
        let second = url.as_bytes().get(1);
        return !matches!(second, Some(b'/') | Some(b'\\'));
    }
    let Ok(parsed) = url::Url::parse(url) else {
        return false;
    };
    if parsed.scheme() != "http" {
        return false;
    }
    matches!(parsed.host_str(), Some("localhost") | Some("127.0.0.1"))
}

/// 打开二级窗口（多屏交易员把标的撕出到独立显示器用）。
/// Q-P1-1: 同 label 已存在时，若 URL 变化则导航/reload，避免对比子窗停留陈旧 compareJobs。
#[allow(clippy::too_many_arguments)]
#[tauri::command]
async fn open_window(
    app: AppHandle,
    label: String,
    url: String,
    title: String,
    width: Option<f64>,
    height: Option<f64>,
    x: Option<f64>,
    y: Option<f64>,
) -> Result<(), String> {
    if let Some(existing) = app.get_webview_window(&label) {
        existing.set_focus().map_err(|e| e.to_string())?;
        let current = existing
            .url()
            .ok()
            .map(|u| u.to_string())
            .unwrap_or_default();
        if !window_already_at(&current, &url) {
            if !is_allowed_window_url(&url) {
                return Err(format!("安全限制: 不允许打开外部 URL: {url}"));
            }
            if url.starts_with('/') {
                let js = format!(
                    "window.location.replace({})",
                    serde_json::to_string(&url).map_err(|e| e.to_string())?
                );
                existing.eval(&js).map_err(|e| e.to_string())?;
            } else {
                // is_allowed_window_url 已保证 http + localhost/127.0.0.1
                let parsed: url::Url = url.parse().map_err(|e: url::ParseError| e.to_string())?;
                existing.navigate(parsed).map_err(|e| e.to_string())?;
            }
        }
        let _ = existing.set_title(&title);
        return Ok(());
    }

    if !is_allowed_window_url(&url) {
        return Err(format!("安全限制: 不允许打开外部 URL: {url}"));
    }
    let window_url = if url.starts_with('/') {
        WebviewUrl::App(url.into())
    } else {
        WebviewUrl::External(url.parse().map_err(|e: url::ParseError| e.to_string())?)
    };

    let mut builder = WebviewWindowBuilder::new(&app, &label, window_url)
        .title(&title)
        .inner_size(width.unwrap_or(1400.0), height.unwrap_or(900.0))
        .min_inner_size(800.0, 600.0)
        .resizable(true)
        .decorations(false);

    if let (Some(x), Some(y)) = (x, y) {
        builder = builder.position(x, y);
    }

    builder.build().map_err(|e| e.to_string())?;

    Ok(())
}

/// 获取所有当前打开的 Tauri 窗口状态（label、位置、尺寸、URL）。
/// 用于"保存当前多屏布局为预设"功能。
#[tauri::command]
async fn get_window_state(app: AppHandle) -> Vec<serde_json::Value> {
    let mut states: Vec<serde_json::Value> = Vec::new();
    for (label, window) in app.webview_windows().iter() {
        let pos = window.outer_position().ok();
        let size = window.outer_size().ok();
        let url = window.url().ok();
        states.push(serde_json::json!({
            "label": label,
            "x": pos.map(|p| p.x),
            "y": pos.map(|p| p.y),
            "width": size.map(|s| s.width),
            "height": size.map(|s| s.height),
            "url": url.map(|u| u.to_string()),
        }));
    }
    states
}

#[tauri::command]
async fn close_window(app: AppHandle, label: String) -> Result<(), String> {
    if let Some(window) = app.get_webview_window(&label) {
        if label == "main" {
            // 主窗保持托盘语义：hide 即可（销毁主窗 = 退出应用，归托盘「退出」管）。
            window.hide().map_err(|e| e.to_string())?;
            return Ok(());
        }
        // destroy 直接销毁、不触发 CloseRequested——on_window_event 对关闭请求一律
        // prevent_close + hide（主窗托盘语义）。若用 close()，二级窗口会被同一拦截
        // 逻辑挡成 hide，永远无法销毁，反复开关持续累积 webview 进程内存
        // （2026-09-15 发行链审计 A3）。
        window.destroy().map_err(|e| e.to_string())?;
    }
    Ok(())
}

#[tauri::command]
async fn list_windows(app: AppHandle) -> Vec<String> {
    app.webview_windows().keys().cloned().collect()
}

// ============================================================
// 系统托盘 + 前端推送的状态文本（PnL / 连接 / leader 标识）
// ============================================================

/// 托盘 tooltip / 标题文本，由前端调 ``set_tray_status`` 更新（每秒一次足够）。
struct TrayState {
    tooltip: Mutex<String>,
}

/// 按 UTF-8 字符边界安全截断到 ``max_bytes`` 字节以内。
/// 直接 ``text[..max_bytes]`` 在边界落在多字节字符中间时会 panic，
/// 托盘状态含中文（"浮盈 +12345.67 元"），长文本必须走字符安全截断。
fn truncate_tooltip(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_string()
}

#[tauri::command]
fn set_tray_status(
    app: AppHandle,
    state: State<'_, TrayState>,
    text: String,
) -> Result<(), String> {
    let truncated = truncate_tooltip(&text, 200);
    if let Ok(mut guard) = state.tooltip.lock() {
        *guard = truncated.clone();
    }
    if let Some(tray) = app.tray_by_id("xtquant-main") {
        let _ = tray.set_tooltip(Some(&truncated));
    }
    Ok(())
}

/// 显示主窗口（托盘菜单 + 双击图标用）。
fn show_main(app: &AppHandle) {
    if let Some(win) = app.get_webview_window("main") {
        let _ = win.show();
        let _ = win.unminimize();
        let _ = win.set_focus();
    }
}

// ============================================================
// SSH 隧道：用 tauri-plugin-shell 拉起 ``ssh -N -L`` + 失败自动重启
// ============================================================

#[derive(Default)]
struct TunnelState {
    child: Mutex<Option<CommandChild>>,
    config: Mutex<Option<TunnelConfig>>,
    generation: Mutex<u64>,
}

#[derive(Clone, serde::Deserialize, serde::Serialize)]
struct TunnelConfig {
    /// 远端 SSH 用户和主机，例如 ``hxuser@colo.example.com``
    user_host: String,
    /// 本机绑定端口，例如 8000
    local_port: u16,
    /// 远端要 forward 的端口，例如 8000
    remote_port: u16,
    /// 远端绑定的 host，通常 127.0.0.1
    #[serde(default = "default_remote_host")]
    remote_host: String,
    /// 额外 ssh 参数，可留空
    #[serde(default)]
    extra_args: Vec<String>,
}

fn default_remote_host() -> String {
    "127.0.0.1".to_string()
}

/// ssh extra_args 白名单：仅放行 `-i <identity_file>` 与 `-p <port>`（可组合、各至多一次、-i 前 -p 后）。
/// 这是 SSH 隧道链路的**唯一有效防线**：隧道走 Rust 侧 `Shell::command()`，
/// 该路径不经 tauri-plugin-shell 的 capability/scope 校验（独立审计 #2 实证
/// scope.rs 校验只覆盖 IPC `plugin:shell|execute` 面）——前端校验放行什么，
/// ssh 就真执行什么。历史白名单放行的 `-F`（任意配置文件，文件内可写
/// ProxyCommand）/ `-S`（ControlPath 旗标形式）/ 自由 `-o` 因此是真实攻击面，
/// 2026-09-15 发行链审计 A2 随收敛一并根除。capability 文件仍约束渲染层
/// 直 invoke IPC 的正交边界，形态对拍钉见 pytest。
fn validate_extra_args(args: &[String]) -> Result<(), String> {
    let mut i = 0;
    let mut seen_i = false;
    let mut seen_p = false;
    while i < args.len() {
        let arg = args[i].as_str();
        match arg {
            "-i" | "-p" => {
                let seen = if arg == "-i" {
                    &mut seen_i
                } else {
                    &mut seen_p
                };
                if *seen {
                    return Err(format!("ssh extra_args: {arg} 重复"));
                }
                *seen = true;
                i += 1;
                if i >= args.len() {
                    return Err(format!("ssh extra_args: {arg} 缺少参数值"));
                }
                let value = args[i].as_str();
                if arg == "-p" {
                    // 端口合法域 1..=65535：`-p 0/99999` 能过校验，但 ssh spawn 成功后
                    // 立即退出 → Terminated 事件走 delay_secs=1 的无上限快退重启循环
                    // （独立审计 #2 附带；快退上限另行裁决，先在源头拒非法端口）。
                    let Ok(port_num) = value.parse::<u32>() else {
                        return Err(format!("ssh extra_args: -p 端口须为数字: {value}"));
                    };
                    if !(1..=65535).contains(&port_num) {
                        return Err(format!("ssh extra_args: -p 端口超出 1-65535: {value}"));
                    }
                } else {
                    // 与 capability validator ^[A-Za-z0-9._\-/:\\]+$ 对齐
                    if value.is_empty()
                        || !value
                            .chars()
                            .all(|c| c.is_ascii_alphanumeric() || "._-/:\\".contains(c))
                    {
                        return Err(format!("ssh extra_args: -i 路径含非法字符: {value}"));
                    }
                }
            }
            other => {
                return Err(format!(
                    "ssh extra_args: 不支持的参数 {other}（仅放行 -i <key> / -p <port>）"
                ));
            }
        }
        i += 1;
    }
    // -i 与 -p 同现时顺序钉死 -i 前 -p 后（理由见上）
    if seen_i && seen_p {
        let pos_i = args.iter().position(|a| a == "-i").unwrap();
        let pos_p = args.iter().position(|a| a == "-p").unwrap();
        if pos_p < pos_i {
            return Err(
                "ssh extra_args: -i 与 -p 同现时须 -i 在前（与 capability 形态对齐）".into(),
            );
        }
    }
    Ok(())
}

/// user_host 白名单校验：仅允许 ASCII 字母数字 @ . - _（防 shell 注入）。
/// 注意必须用 is_ascii_alphanumeric：Unicode is_alphanumeric 对 CJK 也返回 true。
fn validate_user_host(user_host: &str) -> Result<(), String> {
    if user_host.is_empty()
        || !user_host
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "@.-_".contains(c))
    {
        return Err("user_host 含非法字符".into());
    }
    Ok(())
}

/// SSH 重启退避：首次失败 1s，之后每次翻倍，封顶 30s。
/// SSH 快退重启上限（B 轨清偿 2026-09-16）：spawn 成功但稳定窗口内即退出的
/// 连续次数；达上限放弃（事件 `ssh-tunnel-gave-up`，reason=fast-exit）。
const MAX_SSH_FAST_EXITS: u32 = 10;
/// 快退判定窗口：进程存活 ≥ 该秒数视为稳定运行（网络抖动），快退计数清零。
const SSH_STABLE_UPTIME_SECS: u64 = 60;

/// 第 `fast_exits` 次快退后是否继续重启（纯函数，供单测锁定边界语义）。
fn ssh_fast_exit_continues(fast_exits: u32) -> bool {
    fast_exits < MAX_SSH_FAST_EXITS
}

fn next_restart_delay(delay_secs: u64) -> u64 {
    if delay_secs == 0 {
        1
    } else {
        (delay_secs * 2).min(30)
    }
}

fn build_ssh_args(config: &TunnelConfig) -> Vec<String> {
    let bind = format!(
        "{}:{}:{}",
        config.local_port, config.remote_host, config.remote_port,
    );
    let mut args: Vec<String> = vec![
        "-N".into(),
        "-L".into(),
        bind,
        "-o".into(),
        "ServerAliveInterval=30".into(),
        "-o".into(),
        "ServerAliveCountMax=3".into(),
        "-o".into(),
        "ExitOnForwardFailure=yes".into(),
        "-o".into(),
        "BatchMode=yes".into(),
    ];
    args.extend(config.extra_args.clone());
    args.push(config.user_host.clone());
    args
}

#[tauri::command]
async fn start_ssh_tunnel(
    app: AppHandle,
    state: State<'_, TunnelState>,
    config: TunnelConfig,
) -> Result<serde_json::Value, String> {
    // 递增 generation → 旧的 monitor loop 检测后自动退出
    let gen = {
        let mut guard = state.generation.lock().map_err(|e| e.to_string())?;
        *guard = guard.wrapping_add(1);
        *guard
    };

    // 已有 → 先停
    {
        let mut guard = state.child.lock().map_err(|e| e.to_string())?;
        if let Some(child) = guard.take() {
            let _ = child.kill();
        }
    }

    // 校验：user_host 白名单验证，仅允许字母数字 @ . - _（防注入）
    validate_user_host(&config.user_host)?;
    // 校验：extra_args 白名单，禁止 ProxyCommand 等危险选项
    validate_extra_args(&config.extra_args)?;

    {
        let mut cfg = state.config.lock().map_err(|e| e.to_string())?;
        *cfg = Some(config.clone());
    }

    let app_for_task = app.clone();
    tauri::async_runtime::spawn(async move {
        tunnel_monitor_loop(app_for_task, gen).await;
    });

    Ok(serde_json::json!({"running": true}))
}

async fn tunnel_monitor_loop(app: AppHandle, my_gen: u64) {
    use tauri_plugin_shell::process::CommandEvent;

    let mut delay_secs: u64 = 0;
    // spawn 连续失败计数：权限层拒绝 / ssh 缺失等永久性错误靠退避重试永远
    // 不会成功，达上限即放弃（与后端崩溃上限同语义，2026-09-15 发行链审计 A2）。
    let mut spawn_failures: u32 = 0;
    const MAX_SSH_SPAWN_FAILURES: u32 = 5;
    // 进程快退计数：spawn 成功但 SSH_STABLE_UPTIME_SECS 内即退出（配置错/网络
    // 不可达等永久性故障），连续达上限放弃——旧实现固定 delay_secs=1 无上限
    // 重启，只会在事件流里刷日志（B 轨清偿 2026-09-16；-p 非法端口已在白名单层拒）。
    let mut fast_exits: u32 = 0;

    loop {
        {
            let st: State<TunnelState> = app.state();
            let current_gen = st.generation.lock().ok().map(|g| *g).unwrap_or(0);
            if current_gen != my_gen {
                break;
            }
        }

        if delay_secs > 0 {
            tokio::time::sleep(std::time::Duration::from_secs(delay_secs)).await;
        }

        // 再次检查 generation（sleep 后可能已过期）
        {
            let st: State<TunnelState> = app.state();
            let current_gen = st.generation.lock().ok().map(|g| *g).unwrap_or(0);
            if current_gen != my_gen {
                break;
            }
        }

        let cfg = {
            let st: State<TunnelState> = app.state();
            match st.config.lock().ok().and_then(|g| g.clone()) {
                Some(c) => c,
                None => break,
            }
        };

        let args = build_ssh_args(&cfg);
        let shell = app.shell();
        let cmd = shell.command("ssh").args(&args);
        let ssh_started_at = std::time::Instant::now();
        let (mut rx, child) = match cmd.spawn() {
            Ok(result) => {
                spawn_failures = 0;
                result
            }
            Err(e) => {
                spawn_failures += 1;
                let _ = app.emit(
                    "ssh-tunnel-restart-failed",
                    format!("ssh spawn 失败 ({spawn_failures}/{MAX_SSH_SPAWN_FAILURES}): {e}"),
                );
                if spawn_failures >= MAX_SSH_SPAWN_FAILURES {
                    let _ = app.emit(
                        "ssh-tunnel-gave-up",
                        serde_json::json!({"failures": spawn_failures}),
                    );
                    break;
                }
                delay_secs = next_restart_delay(delay_secs);
                continue;
            }
        };

        let pid = child.pid();

        {
            let st: State<TunnelState> = app.state();
            if let Ok(mut guard) = st.child.lock() {
                // 只写入当前 generation 的 child，防止旧任务覆盖新任务的 child
                let current_gen = st.generation.lock().ok().map(|g| *g).unwrap_or(0);
                if current_gen == my_gen {
                    *guard = Some(child);
                }
            };
        }

        if delay_secs > 0 {
            let _ = app.emit(
                "ssh-tunnel-restarted",
                serde_json::json!({"after_secs": delay_secs, "pid": pid}),
            );
        }

        while let Some(event) = rx.recv().await {
            match event {
                CommandEvent::Stdout(line) => {
                    let _ = app.emit("ssh-tunnel-log", String::from_utf8_lossy(&line).to_string());
                }
                CommandEvent::Stderr(line) => {
                    let _ = app.emit("ssh-tunnel-log", String::from_utf8_lossy(&line).to_string());
                }
                CommandEvent::Terminated(payload) => {
                    let _ = app.emit(
                        "ssh-tunnel-exit",
                        serde_json::json!({"code": payload.code, "signal": payload.signal}),
                    );
                    break;
                }
                _ => {}
            }
        }

        // 移除已死亡 child（仅当仍为当前 generation）
        {
            let st: State<TunnelState> = app.state();
            let current_gen = st.generation.lock().ok().map(|g| *g).unwrap_or(0);
            if current_gen == my_gen {
                if let Ok(mut guard) = st.child.lock() {
                    *guard = None;
                };
            }
        }

        // 快退判定：稳定运行过（≥ SSH_STABLE_UPTIME_SECS）视为网络抖动，计数清零；
        // 每次都快速退出则累计，达上限放弃（与 spawn 失败上限双轨）。
        if ssh_started_at.elapsed().as_secs() >= SSH_STABLE_UPTIME_SECS {
            fast_exits = 0;
        } else {
            fast_exits += 1;
            if !ssh_fast_exit_continues(fast_exits) {
                let _ = app.emit(
                    "ssh-tunnel-gave-up",
                    serde_json::json!({
                        "reason": "fast-exit",
                        "fast_exits": fast_exits,
                        "stable_uptime_secs": SSH_STABLE_UPTIME_SECS,
                    }),
                );
                break;
            }
        }

        let should_restart = {
            let st: State<TunnelState> = app.state();
            st.config.lock().map(|c| c.is_some()).unwrap_or(false)
        };

        if !should_restart {
            break;
        }

        delay_secs = 1;
    }
}

#[tauri::command]
async fn stop_ssh_tunnel(state: State<'_, TunnelState>) -> Result<(), String> {
    // 递增 generation → 当前 monitor loop 自动退出
    {
        let mut guard = state.generation.lock().map_err(|e| e.to_string())?;
        *guard = guard.wrapping_add(1);
    }
    {
        let mut cfg = state.config.lock().map_err(|e| e.to_string())?;
        *cfg = None;
    }
    let mut guard = state.child.lock().map_err(|e| e.to_string())?;
    if let Some(child) = guard.take() {
        child.kill().map_err(|e| e.to_string())?;
    }
    Ok(())
}

#[tauri::command]
fn tunnel_status(state: State<'_, TunnelState>) -> serde_json::Value {
    let running = state.child.lock().map(|g| g.is_some()).unwrap_or(false);
    let config = state.config.lock().ok().and_then(|g| g.clone());
    serde_json::json!({"running": running, "config": config})
}

// ============================================================
// OS Keyring（Windows Credential Manager / macOS Keychain / Linux Secret Service）
// ============================================================

/// Keyring 中存储的 service 名称，固定在 Rust 侧，前端只能传 user 字段。
/// 2026-09-16 B 轨清偿：单通道终端去华鑫标识，自 "huaxin-trader-desktop" 迁来；
/// 旧名条目由 load 路径单向迁移（读到旧值 → 写新名 → 删旧名），save 只写新名。
const KEYRING_SERVICE: &str = "xtquant-trader-desktop";

/// 迁移源（2026-09-16 前的发行版凭证家）：只读 + 迁移后清理，不再写入。
const LEGACY_KEYRING_SERVICE: &str = "huaxin-trader-desktop";

fn keyring_entry(service: &str, key: &str) -> Result<keyring::Entry, String> {
    keyring::Entry::new(service, key).map_err(|e| e.to_string())
}

/// 旧 service 凭证单向迁移到新 service：读到旧值 → 写新名 → 删旧名。
/// 迁移中间步骤失败不阻断（本次返回旧值，下次启动再试清理）。
fn migrate_legacy_keyring(new_entry: &keyring::Entry, key: &str) -> Option<String> {
    let legacy = keyring_entry(LEGACY_KEYRING_SERVICE, key).ok()?;
    match legacy.get_password() {
        Ok(value) => {
            if new_entry.set_password(&value).is_ok() {
                let _ = legacy.delete_credential();
            }
            Some(value)
        }
        Err(_) => None,
    }
}

/// key 白名单校验：只允许字母、数字、- 和 _，防止奇怪字符影响 OS 凭证存储。
fn validate_keyring_key(key: &str) -> Result<(), String> {
    if !key.is_empty()
        && key
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        Ok(())
    } else {
        Err("keyring key 只允许 ASCII 字母/数字/'-'/'_'".into())
    }
}

/// 写入凭证到 OS Keychain（user_host 等敏感字段）。只写新 service 名。
#[tauri::command]
fn save_credential_to_keyring(key: String, value: String) -> Result<(), String> {
    validate_keyring_key(&key)?;
    let entry = keyring_entry(KEYRING_SERVICE, &key)?;
    entry.set_password(&value).map_err(|e| e.to_string())
}

/// 从 OS Keychain 读取凭证；键不存在时尝试旧 service 迁移（2026-09-16 改名
/// 前的用户凭证不丢），仍无则返回 None（非错误，前端据此判断首次使用）。
#[tauri::command]
fn load_credential_from_keyring(key: String) -> Result<Option<String>, String> {
    validate_keyring_key(&key)?;
    let entry = keyring_entry(KEYRING_SERVICE, &key)?;
    match entry.get_password() {
        Ok(val) => Ok(Some(val)),
        Err(keyring::Error::NoEntry) => Ok(migrate_legacy_keyring(&entry, &key)),
        Err(e) => Err(e.to_string()),
    }
}

/// 删除 OS Keychain 中的凭证；新旧两个 service 一并清理（迁移遗留），键不存在时静默成功。
#[tauri::command]
fn delete_credential_from_keyring(key: String) -> Result<(), String> {
    validate_keyring_key(&key)?;
    let entry = keyring_entry(KEYRING_SERVICE, &key)?;
    match entry.delete_credential() {
        Ok(()) | Err(keyring::Error::NoEntry) => {}
        Err(e) => return Err(e.to_string()),
    }
    if let Ok(legacy) = keyring_entry(LEGACY_KEYRING_SERVICE, &key) {
        match legacy.delete_credential() {
            Ok(()) | Err(keyring::Error::NoEntry) => {}
            Err(e) => return Err(e.to_string()),
        }
    }
    Ok(())
}

// ============================================================
// 后端进程管理 (Python Web Monitor + HFT Engine)
// ============================================================

#[derive(Default)]
struct BackendState {
    child_pid: Mutex<Option<u32>>,
    generation: Mutex<u64>,
    /// 当前生效的 web 端口
    web_port: Mutex<u16>,
    /// Python 解释器路径 (探测结果)
    python_path: Mutex<Option<String>>,
    /// 后端进程 stdout/stderr 环形缓冲（最近 N 行）。启动失败时错误信息
    /// 直接附带尾部日志 —— 登录页在鉴权门控下渲染，用户到不了设置页，
    /// 「请到设置页查看后端日志」指向一个不可达的页面（2026-08-28 实证）。
    recent_logs: Mutex<std::collections::VecDeque<String>>,
}

/// 环形缓冲容量：够覆盖一次冷启动崩溃的 traceback（含 launcher 头部输出）。
const BACKEND_LOG_BUFFER_LINES: usize = 40;

fn push_backend_log(state: &BackendState, line: String) {
    if let Ok(mut guard) = state.recent_logs.lock() {
        if guard.len() >= BACKEND_LOG_BUFFER_LINES {
            guard.pop_front();
        }
        guard.push_back(line);
    }
}

/// 取最近日志尾部（保留最靠近崩溃点的行，总长截到 `max_chars`；
/// 至少保留最新一行，即使它单独就超限）。
fn take_recent_backend_logs(state: &BackendState, max_chars: usize) -> String {
    let guard = match state.recent_logs.lock() {
        Ok(g) => g,
        Err(_) => return String::new(),
    };
    let mut out = String::new();
    for (i, line) in guard.iter().rev().enumerate() {
        if i > 0 && out.len() + line.len() + 1 > max_chars {
            break;
        }
        out.insert_str(0, "\n");
        out.insert_str(0, line);
    }
    out
}

/// 探测 QMT 安装并返回结果 (JSON)。
/// 调用 Python adapter 的 qmt_finder 模块。
#[tauri::command]
async fn detect_qmt(
    app: AppHandle,
    state: State<'_, BackendState>,
) -> Result<serde_json::Value, String> {
    let python = find_python(app.clone(), state).await?;
    let python_dir = find_my_trader_python_dir(&app);

    let python_code = qmt_finder_probe_code(&python_dir)?;

    // 管道 UTF-8 口径（R11-C-4）：中文 Windows 的 ANSI 活动代码页是 GBK，Python 的
    // stdio **默认按 locale 编码**，而壳侧一律按 UTF-8 解码管道 —— 两侧口径不一致在
    // 这里后果最直接：本探针 `print(json.dumps(..., ensure_ascii=False))` 输出的中文
    // （QMT 装在中文路径时 installs/env 必然含中文）会被编成 GBK 字节，壳侧
    // `from_utf8_lossy` 替换成 U+FFFD ⇒ JSON 解析失败，前端误报「未安装 QMT」。
    // 与计划任务 bat 链同款口径（`my_trader/scripts/register_common.py` 生成的 bat 头
    // 已 `set PYTHONUTF8=1`）；PYTHONIOENCODING 再显式钉一层 stdio，避免任何
    // 残留 locale 影响。
    //
    // 安装目录零写入（2026-09-25 R12-D 真机验收）：本探针 `sys.path.insert` 的正是
    // `<INSTDIR>\resources\app`，`import my_trader_pkg...` 会让 CPython 把 .pyc 写到该
    // 目录内的 `__pycache__` —— 这半**不在 MSI `File` 表载荷内**，卸载不清、随使用无限
    // 增长（实测一次运行 25 文件 / 354,328 B；另一半 365 文件 / 7,620,515 B 落在
    // `resources\.python-embedded\**`，属载荷但每次重装后首跑必重写、mtime 漂移）。
    // 同族铁律：`delivery_chain_reconciliation.md` §1 铁律 3「运行期写绝不可落在安装
    // 目录」。`PYTHONDONTWRITEBYTECODE`（= `python -B`）只禁 .pyc 落盘、不改导入/执行
    // 语义，且随进程树继承 ⇒ 连 launcher 派生的 web/engine/worker/ai 四个孙进程一并
    // 覆盖（给直接子进程逐个加 `-B` 做不到这点）。本文件另三处解释器调用点
    // （backend_monitor_loop / python_probe_ok / find_python）同款打点，理由同此；
    // 静态把守见 `scripts/pack_release_invariants_check.py` 第 7 项。
    let output = hidden_command(&python)
        .args(["-c", &python_code])
        .env("PYTHONUTF8", "1")
        .env("PYTHONIOENCODING", "utf-8")
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .output()
        .map_err(|e| format!("启动 Python 失败: {e}"))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(format!("qmt_finder 执行失败: {stderr}"));
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    parse_qmt_finder_stdout(&stdout)
}

/// 构造 `detect_qmt` 交给 `python -c` 的探针脚本。
///
/// **每行都是顶层语句，行首必须顶格。** `python -c` 按顶层脚本解析一段完整的
/// 源文件，任何行首空白都是 `IndentationError: unexpected indent`；而 Rust 的
/// `r#"…"#` 会把源码缩进原样带进字符串、编译器不会有任何提示。
/// 2026-09-28 真机事故：`sys.path.insert` 一行随 Rust 源码缩进 8 个空格，
/// 用户点「探测 QMT 安装」必得 `qmt_finder 执行失败: … IndentationError`
/// （探测 100% 失败，且报错文本看着像 qmt_finder 模块内部出错，与真实原因无关）。
/// 因此正文改为**逐行拼接**（不再整块 raw string 插值），并钉一条
/// 「行首零缩进」单测：`qmt_probe_code_tests::every_line_starts_at_column_zero`。
///
/// 路径经 JSON 序列化成双引号字符串字面量（Python 同样解析 `\\` 与 `\"`）——
/// 旧实现 r'...' 单引号插值，路径含单引号直接语法错误（2026-09-15 发行链审计 A10）；
/// JSON 转义顺带挡住换行注入（路径含 `\n` 也只会落成字面量里的转义序列）。
fn qmt_finder_probe_code(python_dir: &str) -> Result<String, String> {
    let python_dir_lit = serde_json::to_string(python_dir).map_err(|e| e.to_string())?;
    Ok([
        "import json, sys".to_string(),
        format!("sys.path.insert(0, {python_dir_lit})"),
        "from my_trader_pkg.adapters.xtquant.qmt_finder import find_qmt_installations, format_qmt_findings, detect_and_configure_env".to_string(),
        "installs = find_qmt_installations()".to_string(),
        "env = detect_and_configure_env()".to_string(),
        concat!(
            r#"print(json.dumps({"installs": [i.to_dict() for i in installs], "#,
            r#""env": env, "text": format_qmt_findings(installs)}, ensure_ascii=False))"#,
        )
        .to_string(),
    ]
    .join("\n"))
}

/// 从 qmt_finder 的 stdout 取出带 `installs` 的 JSON。
/// Python 偶发往 stdout 打日志时，整段 from_str 会失败；失败不得返回 JSON null。
fn parse_qmt_finder_stdout(stdout: &str) -> Result<serde_json::Value, String> {
    let trimmed = stdout.trim();
    if trimmed.is_empty() {
        return Err("qmt_finder 无输出".into());
    }
    if let Ok(v) = serde_json::from_str::<serde_json::Value>(trimmed) {
        return ensure_qmt_installs_object(v);
    }
    for line in trimmed.lines().rev() {
        let line = line.trim();
        if line.starts_with('{') {
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(line) {
                return ensure_qmt_installs_object(v);
            }
        }
    }
    Err(format!("解析 JSON 失败\n输出: {stdout}"))
}

fn ensure_qmt_installs_object(v: serde_json::Value) -> Result<serde_json::Value, String> {
    if v.get("installs").map(|x| x.is_array()).unwrap_or(false) {
        return Ok(v);
    }
    Err(format!("qmt_finder JSON 缺少 installs 数组: {v}"))
}

/// 探测本机 `host:port` 是否已有服务在监听。
/// TCP connect 成功只表示端口占用，**不等于**本后端就绪（别的进程占 8765
/// 也会让这里变 true）。复用决策必须再过 `backend_health_ok`。
fn port_is_listening(host: &str, port: u16) -> bool {
    match format!("{host}:{port}").parse::<std::net::SocketAddr>() {
        Ok(addr) => {
            std::net::TcpStream::connect_timeout(&addr, std::time::Duration::from_millis(500))
                .is_ok()
        }
        Err(_) => false,
    }
}

/// GET `/api/health`：端口被占用且响应体含本后端 `status=ok` 才算就绪。
/// 只 TCP 探测会把「别的进程占 8765」误判成 `already_running` 假绿。
fn backend_health_ok(host: &str, port: u16) -> bool {
    use std::io::{Read, Write};
    let addr: std::net::SocketAddr = match format!("{host}:{port}").parse() {
        Ok(a) => a,
        Err(_) => return false,
    };
    let mut stream = match std::net::TcpStream::connect_timeout(
        &addr,
        std::time::Duration::from_millis(400),
    ) {
        Ok(s) => s,
        Err(_) => return false,
    };
    let _ = stream.set_read_timeout(Some(std::time::Duration::from_millis(400)));
    let _ = stream.set_write_timeout(Some(std::time::Duration::from_millis(400)));
    let req = format!(
        "GET /api/health HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\n\r\n"
    );
    if stream.write_all(req.as_bytes()).is_err() {
        return false;
    }
    // uvicorn (h11) 把 headers 与 body 分两次 write，本地回环上也实测分成
    // 两个 TCP 段 —— 原实现只 read 一次，永远只拿到 headers、body 解析
    // 失败，冷启动健康检查恒 false（2026-08-28 实证：服务端连续 200 OK，
    // 登录页却 60s「未就绪」超时）。循环读直到 EOF（Connection: close）/
    // 超时 / 64KB 上限，再统一解析。
    let mut buf: Vec<u8> = Vec::with_capacity(4096);
    let mut chunk = [0u8; 2048];
    loop {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                if buf.len() > 64 * 1024 {
                    break;
                }
            }
            Err(_) => break,
        }
    }
    parse_health_response(&String::from_utf8_lossy(&buf))
}

/// 解析 `/api/health` 响应：HTTP 200 且 body JSON 的 `status` 精确等于
/// "ok"。24h 审计追修: 原 `contains("status") && contains("ok")` 子串匹配,
/// 任意外部服务的 200 响应都能通过 (误判 already_running 假绿)。
/// degraded 维持原 false 语义；解析失败按非本后端处理。
fn parse_health_response(text: &str) -> bool {
    let head_ok = text.starts_with("HTTP/1.") && text.contains(" 200 ");
    if !head_ok {
        return false;
    }
    let body = match text.split_once("\r\n\r\n") {
        Some((_, b)) => b,
        None => return false,
    };
    serde_json::from_str::<serde_json::Value>(body)
        .map(|v| v.get("status").and_then(|s| s.as_str()) == Some("ok"))
        .unwrap_or(false)
}

/// 二次 `start_backend` 决策。冷启动窗口里端口尚未监听时，不得杀掉已有 child，
/// 否则登录页重试会把正在拉起的进程砍掉，8765 永远起不来（登录「网络错误」老毛病）。
/// 端口在听但 `/api/health` 不是本后端、且没有 in-flight child → `OccupiedForeign`。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BackendStartAction {
    ReuseListening,
    WaitForChild,
    OccupiedForeign,
    SpawnNew,
}

fn decide_backend_start(
    force: bool,
    port_listening: bool,
    health_ok: bool,
    has_child: bool,
) -> BackendStartAction {
    if force {
        return BackendStartAction::SpawnNew;
    }
    if port_listening && health_ok {
        return BackendStartAction::ReuseListening;
    }
    if port_listening && !health_ok && !has_child {
        return BackendStartAction::OccupiedForeign;
    }
    if has_child {
        return BackendStartAction::WaitForChild;
    }
    BackendStartAction::SpawnNew
}

fn resolve_launcher_script(app_root: &str) -> Result<String, String> {
    let path = std::path::Path::new(app_root)
        .join("my_trader_pkg")
        .join("run_xtquant_launcher.py");
    if path.is_file() {
        Ok(path.to_string_lossy().into_owned())
    } else {
        Err(format!(
            "找不到启动脚本: {}。安装包资源可能不完整，请重装或到设置页查看后端日志。",
            path.display()
        ))
    }
}

async fn wait_until_backend_ready(host: &str, port: u16, timeout: std::time::Duration) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    while std::time::Instant::now() < deadline {
        if backend_health_ok(host, port) {
            return true;
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    false
}

/// 启动后端服务。公开源码版通过 Python launcher 以 `--web-only` 拉起 Web Monitor，
/// 不探测 QMT、不启动交易引擎、不注册计划任务。
#[tauri::command]
async fn start_backend(
    app: AppHandle,
    state: State<'_, BackendState>,
    symbols: Option<Vec<String>>,
    web_port: Option<u16>,
    account: Option<String>,
    force: Option<bool>,
) -> Result<serde_json::Value, String> {
    let port = web_port.unwrap_or(8765);
    let force = force.unwrap_or(false);
    let has_child = state.child_pid.lock().map(|g| g.is_some()).unwrap_or(false);
    let listening = port_is_listening("127.0.0.1", port);
    let healthy = listening && backend_health_ok("127.0.0.1", port);

    match decide_backend_start(force, listening, healthy, has_child) {
        BackendStartAction::ReuseListening => {
            if let Ok(mut guard) = state.web_port.lock() {
                *guard = port;
            }
            return Ok(serde_json::json!({
                "running": true,
                "already_running": true,
                "web_port": port,
                "web_url": format!("http://127.0.0.1:{}", port),
            }));
        }
        BackendStartAction::WaitForChild => {
            if wait_until_backend_ready("127.0.0.1", port, std::time::Duration::from_secs(60)).await
            {
                return Ok(serde_json::json!({
                    "running": true,
                    "already_running": true,
                    "web_port": port,
                    "web_url": format!("http://127.0.0.1:{}", port),
                }));
            }
            let log_tail = take_recent_backend_logs(&state, 500);
            return Err(format!(
                "后端仍在启动但 {port} 的 /api/health 未就绪。最近日志：{log_tail}"
            ));
        }
        BackendStartAction::OccupiedForeign => {
            return Err(format!(
                "{port} 已被其他进程占用，且 /api/health 不是本后端。请结束占用进程或换端口，禁止把 already_running 当就绪。"
            ));
        }
        BackendStartAction::SpawnNew => {}
    }

    // 先解析解释器与启动脚本，失败不得先杀 in-flight child。
    let python = find_python(app.clone(), state.clone()).await?;
    let python_dir = find_my_trader_python_dir(&app);
    let launcher = resolve_launcher_script(&python_dir)?;

    let gen = {
        let mut guard = state.generation.lock().map_err(|e| e.to_string())?;
        *guard = guard.wrapping_add(1);
        *guard
    };

    // 新一代进程从零开始记日志：旧缓冲是上一次崩溃的尾巴，混入会误导归因。
    if let Ok(mut guard) = state.recent_logs.lock() {
        guard.clear();
    }

    {
        let mut guard = state.child_pid.lock().map_err(|e| e.to_string())?;
        if let Some(pid) = guard.take() {
            kill_process(pid);
        }
    }

    {
        let mut guard = state.web_port.lock().map_err(|e| e.to_string())?;
        *guard = port;
    }

    let syms = symbols.unwrap_or_else(|| vec!["600000.SH".into()]);
    let symbols_arg = syms.join(",");

    let mut args = vec![
        launcher,
        "--web-only".to_string(),
        "--symbols".to_string(),
        symbols_arg,
        "--web-port".to_string(),
        port.to_string(),
    ];
    if let Some(acct) = account.as_deref().filter(|s| !s.trim().is_empty()) {
        args.push("--account".to_string());
        args.push(acct.trim().to_string());
    }

    let app_for_task = app.clone();
    std::thread::spawn(move || {
        backend_monitor_loop(app_for_task, python, args, gen);
    });

    if wait_until_backend_ready("127.0.0.1", port, std::time::Duration::from_secs(60)).await {
        return Ok(serde_json::json!({
            "running": true,
            "web_port": port,
            "web_url": format!("http://127.0.0.1:{}", port),
        }));
    }

    let child_gone = state.child_pid.lock().map(|g| g.is_none()).unwrap_or(true);
    let log_tail = take_recent_backend_logs(&state, 500);
    if child_gone {
        return Err(format!(
            "后端进程已退出，{port} 的 /api/health 未就绪。最近日志：{log_tail}"
        ));
    }
    Err(format!(
        "后端启动超时：{port} 的 /api/health 未就绪，或从托盘退出后重开。最近日志：{log_tail}"
    ))
}

/// 后端意外退出的重启策略（2026-08-28）：连续快速崩溃按指数退避重启
/// （1s→2s→4s→…封顶 30s，与 SSH 隧道 next_restart_delay 同语义）；
/// 连续崩溃达 BACKEND_MAX_CONSECUTIVE_CRASHES 次后放弃（返回 None），
/// 避免坏环境（如嵌入式 Python 缺依赖）无限循环重启刷日志。
/// 进程存活超过 BACKEND_STABLE_UPTIME_SECS 视为稳定运行，计数重置。
const BACKEND_MAX_CONSECUTIVE_CRASHES: u32 = 5;
const BACKEND_STABLE_UPTIME_SECS: u64 = 60;

fn backend_next_restart_delay(consecutive_crashes: u32) -> Option<u64> {
    if consecutive_crashes == 0 || consecutive_crashes >= BACKEND_MAX_CONSECUTIVE_CRASHES {
        return None;
    }
    Some((1u64 << (consecutive_crashes - 1).min(5)).min(30))
}

fn backend_monitor_loop(app: AppHandle, python: String, args: Vec<String>, my_gen: u64) {
    let gen_is_current = |app: &AppHandle| {
        let st: State<BackendState> = app.state();
        st.generation
            .lock()
            .ok()
            .map(|g| *g == my_gen)
            .unwrap_or(false)
    };

    let mut consecutive_crashes: u32 = 0;
    loop {
        if !gen_is_current(&app) {
            return;
        }

        let started_at = std::time::Instant::now();
        // 管道 UTF-8 口径（R11-C-4，主修点）：后端 stdout/stderr 由本壳按 UTF-8 读
        // （`BufReader::lines()`），Python 默认按 GBK 活动代码页写 —— 中文日志乱码只是
        // 表象，更严重的是 `lines()` 遇非法 UTF-8 返回 Err，而下游是
        // `map_while(Result::ok)`：**首条坏行之后的所有日志被静默截断**，日志窗表现为
        // 「跑着跑着不输出了」，排障时误导性极强。口径同 bat 链（见 detect_qmt 注释）。
        // 安装目录零写入（R12-D，理由见 detect_qmt 上方说明）：launcher 由
        // `<INSTDIR>\resources\.python-embedded\python.exe` 运行 ⇒ 它自己 import 的
        // 模块（stdlib / site-packages / my_trader_pkg）默认都会在安装目录内写
        // `__pycache__`。此处置位后随进程树继承，连它派生的四个子进程一并覆盖。
        let uptime_stable = match hidden_command(&python)
            .args(&args)
            .env("MT_TASK_STATE_ROOT", public_state_root())
            .env("PYTHONUTF8", "1")
            .env("PYTHONIOENCODING", "utf-8")
            .env("PYTHONDONTWRITEBYTECODE", "1")
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
        {
            Ok(mut child) => {
                let pid = child.id();

                {
                    let st: State<BackendState> = app.state();
                    if let Ok(mut guard) = st.child_pid.lock() {
                        let current_gen = st.generation.lock().ok().map(|g| *g).unwrap_or(0);
                        if current_gen == my_gen {
                            *guard = Some(pid);
                        }
                    };
                }

                let _ = app.emit("backend-started", serde_json::json!({"pid": pid}));

                // 读取 stdout 和 stderr 在独立线程中（转发事件 + 入环形缓冲）
                let stdout = child.stdout.take();
                let stderr = child.stderr.take();

                let app_stdout = app.clone();
                if let Some(stdout) = stdout {
                    std::thread::spawn(move || {
                        use std::io::BufRead;
                        let reader = std::io::BufReader::new(stdout);
                        for line in reader.lines().map_while(Result::ok) {
                            push_backend_log(&app_stdout.state(), line.clone());
                            let _ = app_stdout.emit("backend-log", line);
                        }
                    });
                }

                let app_stderr = app.clone();
                if let Some(stderr) = stderr {
                    std::thread::spawn(move || {
                        use std::io::BufRead;
                        let reader = std::io::BufReader::new(stderr);
                        for line in reader.lines().map_while(Result::ok) {
                            push_backend_log(&app_stderr.state(), line.clone());
                            let _ = app_stderr.emit("backend-log", line);
                        }
                    });
                }

                // 等待进程退出
                let status = child.wait();
                let exit_code = status.as_ref().ok().and_then(|s| s.code());
                let exit_signal = status
                    .as_ref()
                    .map(|s| s.to_string())
                    .unwrap_or_else(|e| e.to_string());

                let _ = app.emit(
                    "backend-exit",
                    serde_json::json!({
                        "code": exit_code,
                        "signal": exit_signal,
                    }),
                );

                started_at.elapsed().as_secs() >= BACKEND_STABLE_UPTIME_SECS
            }
            Err(e) => {
                let _ = app.emit(
                    "backend-start-failed",
                    serde_json::json!({"error": format!("{e}")}),
                );
                push_backend_log(&app.state(), format!("[spawn-failed] {e}"));
                // spawn 失败同样按一次崩溃计：瞬时故障（路径暂不可用等）可自愈。
                false
            }
        };

        // 移除已死亡 child（gen 未变时）
        {
            let st: State<BackendState> = app.state();
            let current_gen = st.generation.lock().ok().map(|g| *g).unwrap_or(0);
            if current_gen == my_gen {
                if let Ok(mut guard) = st.child_pid.lock() {
                    *guard = None;
                };
            }
        }

        // stop_backend / 新 start_backend（generation 变化）→ 不重启，退出。
        if !gen_is_current(&app) {
            return;
        }

        if uptime_stable {
            consecutive_crashes = 0;
        }
        consecutive_crashes += 1;

        match backend_next_restart_delay(consecutive_crashes) {
            Some(delay_secs) => {
                let _ = app.emit(
                    "backend-restarting",
                    serde_json::json!({
                        "attempt": consecutive_crashes,
                        "delay_secs": delay_secs,
                    }),
                );
                // 分段 sleep：等待期间 generation 变化即时退出，不再复活。
                let deadline =
                    std::time::Instant::now() + std::time::Duration::from_secs(delay_secs);
                while std::time::Instant::now() < deadline {
                    if !gen_is_current(&app) {
                        return;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(200));
                }
            }
            None => {
                let _ = app.emit(
                    "backend-restart-gave-up",
                    serde_json::json!({"crashes": consecutive_crashes}),
                );
                return;
            }
        }
    }
}

/// 停止后端服务。
#[tauri::command]
async fn stop_backend(state: State<'_, BackendState>) -> Result<(), String> {
    // 递增 generation → monitor loop 自动退出
    {
        let mut guard = state.generation.lock().map_err(|e| e.to_string())?;
        *guard = guard.wrapping_add(1);
    }
    let mut guard = state.child_pid.lock().map_err(|e| e.to_string())?;
    if let Some(pid) = guard.take() {
        kill_process(pid);
    }
    Ok(())
}

/// 获取后端运行状态。
#[tauri::command]
async fn backend_status(app: AppHandle) -> Result<serde_json::Value, String> {
    // async + AppHandle::state 形态：sync command 在主线程执行，port_is_listening
    // / backend_health_ok 的阻塞 TCP 探测（最坏 ~1s）会卡 UI（顺带修复）。
    let state = app.state::<BackendState>();
    let has_child = state.child_pid.lock().map(|g| g.is_some()).unwrap_or(false);
    let stored_port = state.web_port.lock().map(|g| *g).unwrap_or(0);
    let port = if stored_port == 0 { 8765 } else { stored_port };
    let listening = port_is_listening("127.0.0.1", port);
    // 端口在听 ≠ 本后端就绪：foreign 进程占用 8765 时「running=true」会误导前端
    // 跳过启动，而 start_backend 在同场景明确报 OccupiedForeign —— 两侧语义必须
    // 对齐（2026-09-15 发行链审计 A4）。无 in-flight child 时以 /api/health 为准。
    let healthy = listening && backend_health_ok("127.0.0.1", port);
    let running = has_child || healthy;
    Ok(serde_json::json!({
        "running": running,
        "port_listening": listening,
        "health_ok": healthy,
        "foreign_occupied": listening && !healthy && !has_child,
        "web_port": port,
        "web_url": format!("http://127.0.0.1:{}", port),
    }))
}

/// 跨平台杀掉进程。
#[cfg(target_os = "windows")]
fn kill_process(pid: u32) {
    let _ = hidden_command("taskkill")
        .args(["/PID", &pid.to_string(), "/F", "/T"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn();
}

#[cfg(not(target_os = "windows"))]
fn kill_process(pid: u32) {
    // Unix: 发送 SIGTERM
    let _ = hidden_command("kill")
        .args(["-TERM", &pid.to_string()])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn();
}

/// 解释器依赖探针（2026-08-28）：`--version` 只证明二进制能跑，不证明依赖
/// 齐全 —— 陈旧嵌入式环境（缺 readerwriterlock）照样通过，登录页拉起即崩。
/// 探针 import Web + launcher 启动路径的硬依赖，坏环境自动降级到下一候选
/// （dev 机器落到 .venv）。
const PYTHON_DEPS_PROBE: &str = "import fastapi, uvicorn, readerwriterlock, orjson";

fn python_probe_ok(path_str: &str) -> bool {
    // UTF-8 口径与其余 Python 调用点统一（R11-C-4）。本探针 stdout/stderr 置空、只看
    // 退出码，当前**无管道解码面** ⇒ 此处功能中性；统一口径是为了避免后续有人给探针
    // 加回显时又踩 GBK 坑（口径说明见 detect_qmt）。
    // 安装目录零写入（R12-D，理由见 detect_qmt 上方说明）：本探针 import 的是
    // `.python-embedded\Lib\site-packages` 下的 fastapi/uvicorn/... ⇒ 不置位就在
    // 安装目录内写 `__pycache__`。
    let probe = hidden_command(path_str)
        .args(["-c", PYTHON_DEPS_PROBE])
        .env("PYTHONUTF8", "1")
        .env("PYTHONIOENCODING", "utf-8")
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output();
    matches!(probe, Ok(o) if o.status.success())
}

/// 查找 Python 解释器 (优先嵌入式 Python, 其次 venv, 最后系统 Python)。
async fn find_python(app: AppHandle, state: State<'_, BackendState>) -> Result<String, String> {
    // 先查缓存
    if let Ok(guard) = state.python_path.lock() {
        if let Some(ref path) = *guard {
            if std::path::Path::new(path).exists() {
                return Ok(path.clone());
            }
        }
    }

    let resource_dir = app
        .path()
        .resource_dir()
        .map_err(|e| format!("无法获取资源目录: {e}"))?;

    let mut candidates = embedded_python_candidates(&resource_dir);

    // 2. venv Python (开发模式)：resource_dir 上溯四层到 my_trader/ 源码根
    //    （原 ../../../ 只到 web_frontend/.venv，恒 miss —— 嵌入式环境损坏时
    //    dev 机器没有任何降级路径，2026-08-28 实证修复；../../.venv 死候选删除）
    if let Ok(canonical) = std::fs::canonicalize(&resource_dir) {
        candidates.push(canonical.join("../../../../.venv/Scripts/python.exe"));
    }

    // 3. 系统 Python (回退)
    candidates.push(std::path::PathBuf::from("python3.12"));
    candidates.push(std::path::PathBuf::from("python3"));
    candidates.push(std::path::PathBuf::from("python"));

    for path in &candidates {
        let path_str = path.to_string_lossy().to_string();
        let exists = if path.is_absolute() {
            path.exists()
        } else {
            // 对于纯命令名（如 "python3.12"），检查是否在 PATH 中
            which::which(&path_str).is_ok()
        };

        if exists {
            // 验证能正常运行 + 关键依赖可 import（见 PYTHON_DEPS_PROBE 注释）
            // UTF-8 口径同其余 Python 调用点（R11-C-4）：此处只取退出码，功能中性，
            // 统一口径防后续回显踩 GBK 坑（口径说明见 detect_qmt）。
            // 安装目录零写入（R12-D，理由见 detect_qmt 上方说明）：`--version` 启动
            // 同样会走 site 初始化并写字节码，故与其余解释器调用点统一打点。
            let check_result = hidden_command(&path_str)
                .args(["--version"])
                .env("PYTHONUTF8", "1")
                .env("PYTHONIOENCODING", "utf-8")
                .env("PYTHONDONTWRITEBYTECODE", "1")
                .output();

            if let Ok(output) = check_result {
                if output.status.success() && python_probe_ok(&path_str) {
                    if let Ok(mut guard) = state.python_path.lock() {
                        *guard = Some(path_str.clone());
                    }
                    return Ok(path_str);
                }
            }
        }
    }

    Err("未找到可用的 Python 3.12 解释器（或解释器缺关键依赖 fastapi/uvicorn/readerwriterlock/orjson）。请确保嵌入式 Python 已打包且依赖完整，或安装 Python 3.12 并配好依赖。".into())
}

/// 生成嵌入式 Python 解释器的候选路径列表（按优先级）。
/// tauri.conf.json 里 resources 声明 "resources/.python-embedded/**/*"，
/// 官方 MSI 安装后解包到 <INSTDIR>\resources\.python-embedded\python.exe。
/// 旧 NSIS/`python-backend` 兼容候选已随 2026-09-15 发行链审计删除（A11：
/// 官方链从来不经 python-backend，死候选只会拖慢探测并误导排障）。
fn embedded_python_candidates(resource_dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    vec![
        // 1. 嵌入式 Python（随安装包分发，优先级最高）：官方 MSI 布局
        resource_dir.join("resources/.python-embedded/python.exe"),
        // 2. 资源目录直接子级（手动布局 / 开发排障）
        resource_dir.join(".python-embedded/python.exe"),
    ]
}

/// 查找 my_trader/python 目录的绝对路径。
/// 在 dev 模式与打包安装后寻找多个候选位置（资源可能被推入 _up_ 层）。
fn find_my_trader_python_dir(app: &AppHandle) -> String {
    let resource_dir = app.path().resource_dir().ok();
    if let Some(dir) = resource_dir {
        for app_root in python_dir_candidates(&dir) {
            if !app_root_has_launcher(&app_root) {
                continue;
            }
            if let Ok(canonical) = std::fs::canonicalize(&app_root) {
                return canonical.to_string_lossy().to_string();
            }
            return app_root.to_string_lossy().into_owned();
        }
        return String::new();
    }
    python_dir_or_empty(std::path::Path::new("."))
}

fn app_root_has_launcher(dir: &std::path::Path) -> bool {
    dir.join("my_trader_pkg")
        .join("run_xtquant_launcher.py")
        .is_file()
}

/// 候选全 miss 时：只有 fallback 目录里真有启动脚本才返回该路径，禁止回退假路径。
fn python_dir_or_empty(fallback: &std::path::Path) -> String {
    if app_root_has_launcher(fallback) {
        fallback.to_string_lossy().into_owned()
    } else {
        String::new()
    }
}

/// 应用源码根（含 `my_trader_pkg/`）候选。只认官方 MSI 暂存树，不保留旧 NSIS / `python/` 兼容路径。
/// `sys.path` 只插这一层，禁止再插 `my_trader_pkg/` 本身。
fn python_dir_candidates(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut candidates = Vec::new();
    // dev 活代码树（2026-08-28）：dev 模式 resource_dir 是
    // <repo>/my_trader/web_frontend/src-tauri/target/debug，上溯四层
    // （debug→target→src-tauri→web_frontend→my_trader）即源码根。
    // 放在 staged 树之前 —— dev 迭代跑活代码，而非上次打包的快照
    // （快照滞后会复现「登录页拉起即崩」类问题且难归因）。打包模式该路径
    // 不存在（INSTDIR 上层无源码树），自然落到官方 MSI staged 树候选；
    // app_root_has_launcher 兜底存在性判定。
    if let Ok(canonical) = std::fs::canonicalize(dir) {
        candidates.push(canonical.join("../../../../"));
    }
    candidates.push(dir.join("resources").join("app")); // 官方 MSI：resource_dir/resources/app
    candidates.push(dir.join("app")); // 资源映射到 app
    candidates.push(dir.to_path_buf()); // resource_dir 本身即应用根（dev）
    candidates
}

// ============================================================
// 入口
// ============================================================

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    let builder = tauri::Builder::default()
        // R10-B-3（2026-09-22 第十轮复核）：双开闸放在链首 —— 第二个实例在其它
        // 插件/状态初始化之前就被识别，聚焦已有主窗口后自行退出。叠加 launcher 侧
        // terminal.lock 单实例闸（不依赖桌面壳的兜底），防「双击两次 = 双引擎对同一
        // 资金账户并行下单流 + QMT 会话互踢」。
        .plugin(tauri_plugin_single_instance::init(|app, _argv, _cwd| {
            if let Some(win) = app.get_webview_window("main") {
                let _ = win.unminimize();
                let _ = win.set_focus();
            }
        }))
        .plugin(tauri_plugin_shell::init())
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_fs::init())
        .plugin(tauri_plugin_notification::init())
        .plugin(tauri_plugin_clipboard_manager::init())
        .plugin(tauri_plugin_window_state::Builder::new().build())
        .plugin(tauri_plugin_store::Builder::new().build())
        .manage(TrayState {
            tooltip: Mutex::new("极智AI量化交易终端".into()),
        })
        .manage(TunnelState::default())
        .manage(BackendState::default());


    builder
        .setup(|app| {
            // 系统托盘：菜单 + 双击图标 → 显示主窗口
            let show_item = MenuItem::with_id(app, "show", "显示主窗口", true, None::<&str>)?;
            let estop_item = MenuItem::with_id(
                app,
                "emergency_stop",
                "⚡ 紧急停止 (Kill Switch)",
                true,
                None::<&str>,
            )?;
            let sep = PredefinedMenuItem::separator(app)?;
            let quit_item = MenuItem::with_id(app, "quit", "退出", true, None::<&str>)?;
            let menu = Menu::with_items(app, &[&show_item, &estop_item, &sep, &quit_item])?;

            let _tray = TrayIconBuilder::with_id("xtquant-main")
                .icon(app.default_window_icon().cloned().expect("missing icon"))
                .tooltip("极智AI量化交易终端")
                .menu(&menu)
                .show_menu_on_left_click(false)
                .on_menu_event(|app, event| match event.id.as_ref() {
                    "show" => show_main(app),
                    "emergency_stop" => {
                        // 让前端通过 listen('tray-emergency-stop') 调 triggerEmergencyStop()
                        let _ = app.emit("tray-emergency-stop", serde_json::json!({}));
                        show_main(app);
                    }
                    "quit" => {
                        app.exit(0);
                    }
                    _ => {}
                })
                .on_tray_icon_event(|tray, event| {
                    if let TrayIconEvent::Click {
                        button: MouseButton::Left,
                        button_state: MouseButtonState::Up,
                        ..
                    } = event
                    {
                        show_main(tray.app_handle());
                    }
                })
                .build(app)?;

            Ok(())
        })
        .on_window_event(|window, event| {
            if let tauri::WindowEvent::CloseRequested { api, .. } = event {
                let label = window.label();
                if label == "main" {
                    // 关闭主窗口 → 隐藏到托盘（不退出）；右键托盘选退出才完全退出。
                    let _ = window.hide();
                    api.prevent_close();
                }
                // 二级窗口放行默认关闭（销毁）：旧实现对所有窗口 prevent_close+hide，
                // Alt+F4/任务栏「关闭窗口」被挡成永久隐藏，配合时间戳新 label
                // 仍会累积 webview 进程（A3 残余，独立审计 #4）。
            }
        })
        .invoke_handler(tauri::generate_handler![
            open_window,
            close_window,
            list_windows,
            get_window_state,
            set_tray_status,
            start_ssh_tunnel,
            stop_ssh_tunnel,
            tunnel_status,
            save_credential_to_keyring,
            load_credential_from_keyring,
            delete_credential_from_keyring,
            detect_qmt,
            start_backend,
            stop_backend,
            backend_status,
        ])
        .build(tauri::generate_context!())
        .expect("error while building tauri application")
        .run(|app_handle, event| match event {
            tauri::RunEvent::Ready => {
                // 桌面发行版启动即拉起后端（不依赖前端 WebView 是否加载成功），
                // 幂等复用 start_backend（端口已被占用时直接跳过）。仅 release 构建触发，
                // dev 走前端 SetupView 手动启动，避免与 dev server 冲突。
                //
                // 注意：不能放在 `setup` 闭包里调用 async_runtime::spawn——setup 阶段
                // async runtime 尚未进入运行循环，任务不会被调度（静默失效，表现为
                // 启动后 8765 不监听、无 python 进程）。必须在 RunEvent::Ready 触发，
                // 此时事件循环已就绪。
                if !cfg!(debug_assertions) {
                    let handle = app_handle.clone();
                    tauri::async_runtime::spawn(async move {
                        let state = handle.state::<BackendState>();
                        if let Err(e) =
                            start_backend(handle.clone(), state, None, None, None, Some(false))
                                .await
                        {
                            let _ = handle
                                .emit("backend-start-failed", serde_json::json!({"error": e}));
                        }
                    });
                }
            }
            tauri::RunEvent::Exit => {
                // 退出时终止后端进程树，避免 orphan 占用 8765 导致下次启动「网络错误」。
                let pid = app_handle
                    .state::<BackendState>()
                    .child_pid
                    .lock()
                    .ok()
                    .and_then(|mut guard| guard.take());
                if let Some(pid) = pid {
                    kill_process(pid);
                }
                // SSH 隧道子进程一并终止：`ssh -N -L` 孤儿会占住本地转发端口，
                // 下次启动隧道绑定失败（2026-09-15 发行链审计 A5）。
                let tunnel_child = app_handle
                    .state::<TunnelState>()
                    .child
                    .lock()
                    .ok()
                    .and_then(|mut guard| guard.take());
                if let Some(child) = tunnel_child {
                    let _ = child.kill();
                }
            }
            _ => {}
        });
}
