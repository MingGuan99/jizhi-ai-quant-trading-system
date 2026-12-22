//! MiniQMT 终端安装引导：预检通过后对同目录 MSI 执行 msiexec。
//! 预检清单与 `checklist.json` / `windows_setup_precheck.py` 对齐。

#![allow(clippy::print_stdout, clippy::print_stderr)]

use std::env;
use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

const APP_PROCESS: &str = "xtquant-trader-desktop.exe";
const MIN_DISK_FREE_MB: u64 = 2048;
const WEBVIEW2_CLIENT_ID: &str = "{F3017226-FE2A-4295-8BDF-00C3A9A7E4C5}";
const WEBVIEW2_URL: &str = "https://developer.microsoft.com/microsoft-edge/webview2/";
// 与 tauri.conf.json 的 WiX upgradeCode 同源；不要改成产品名或 ProductCode。
const UPGRADE_CODE: &str = "{755BAA9E-8B55-422B-8F33-94AAB70C13FC}";
const PRODUCT_NAME: &str = "极智AI量化交易终端（公开源码版）";
// 改名前的产品名：1.0.75 及更早版本的卸载登记 DisplayName 仍是这个，
// 预检提示要能把「你机器上那个旧名字的安装」说清楚，否则改名后升级现场对不上号。
const LEGACY_PRODUCT_NAME: &str = "迅投 MiniQMT 量化交易终端";
const KNOWN_BLOCKED_VERSION: &str = "1.0.9";
const INSTALLER_REGISTRY_VIEWS: [&str; 2] = ["64", "32"];
const INSTALLER_REGISTRY_ROOTS: [&str; 2] = [
    r"HKLM\SOFTWARE\Classes\Installer",
    r"HKCU\Software\Classes\Installer",
];
// R10-C-3（2026-09-23）：数据目录名 ``%LOCALAPPDATA%\<此名>``。
// 权威 = ``my_trader_pkg/common/runtime_paths.py`` 的 ``STATE_DIR_NAME``（禁第二份布局）；
// 与 APP_PROCESS / WEBVIEW2_CLIENT_ID 同款做法 —— 此处按字面值复述，由钉子
// ``test_bootstrap_state_dir_constant_matches_authority`` 锁两处一致。
const STATE_DIR_NAME: &str = "jizhi-ai-quant-public";
// 杀软指引随包文件名（客户可见的处置步骤来源；缺失时告警文案只描述做法不指路文件）。
const AV_GUIDE_HINT: &str = "杀软兼容与安装运维指引";

fn main() -> ExitCode {
    if env::args().any(|a| a == "--print-checklist") {
        print_checklist();
        return ExitCode::SUCCESS;
    }
    let dry_run = env::args().any(|a| a == "--dry-run");

    println!("极智AI量化交易终端（公开源码版） — 安装引导");
    println!("预检：架构 / WebView2 / 旧进程 / 磁盘 / 同 UpgradeCode 旧版；MiniQMT、Node、Defender 仅警告。");
    println!();

    let exe_dir = match exe_dir() {
        Ok(p) => p,
        Err(msg) => {
            eprintln!("{msg}");
            return pause_before_exit(3);
        }
    };

    let msi = match find_sibling_msi(&exe_dir) {
        Ok(p) => p,
        Err(msg) => {
            eprintln!("{msg}");
            return pause_before_exit(4);
        }
    };

    if let Err(msg) = run_prechecks(&msi) {
        eprintln!("预检失败：{msg}");
        eprintln!("未启动 MSI（保证安装事务不被半成品打断）。");
        return pause_before_exit(2);
    }

    if dry_run {
        println!("dry-run：预检通过，未启动 msiexec，也未修改现有安装。\n");
        return ExitCode::SUCCESS;
    }

    println!("预检通过。正在以 Windows Installer 事务安装：");
    println!("  {}", msi.display());

    #[cfg(windows)]
    {
        match launch_msiexec(&msi) {
            Ok(code) => pause_before_exit(code),
            Err(msg) => {
                eprintln!("{msg}");
                pause_before_exit(5)
            }
        }
    }
    #[cfg(not(windows))]
    {
        println!("（当前非 Windows，跳过 msiexec。正式出包在 Windows 实机执行。）");
        ExitCode::SUCCESS
    }
}

/// R10-D-3（2026-09-22 第十轮复核）：失败路径退出前等待回车。
///
/// 本程序是控制台子系统 EXE，客户从资源管理器双击时窗口随进程退出即关，
/// 预检/安装失败的黑窗错误一闪而过，客户感知为「双击没反应」。失败码
/// 退出前等待一次回车，让客户读得到错误文案与补救指引。
/// 非交互调用（stdin 非控制台：脚本 / CI / msiexec 链）不等待，防挂死。
fn pause_before_exit(code: u8) -> ExitCode {
    if code != 0 && std::io::stdin().is_terminal() {
        println!();
        println!("按回车键退出…");
        let mut buf = String::new();
        let _ = std::io::stdin().read_line(&mut buf);
    }
    ExitCode::from(code)
}

fn print_checklist() {
    println!("arch_x64=fail");
    println!("webview2=fail");
    println!("app_not_running=fail");
    println!("disk_free_mb=fail");
    println!("existing_upgrade_code=fail");
    println!("miniqmt=warn");
    println!("node_runtime=warn");
    println!("defender=warn");
    println!("app_process={APP_PROCESS}");
    println!("min_disk_free_mb={MIN_DISK_FREE_MB}");
    println!("webview2_client_id={WEBVIEW2_CLIENT_ID}");
    println!("upgrade_code={UPGRADE_CODE}");
}

fn exe_dir() -> Result<PathBuf, String> {
    let exe = env::current_exe().map_err(|e| format!("无法定位引导程序自身: {e}"))?;
    exe.parent()
        .map(Path::to_path_buf)
        .ok_or_else(|| "引导程序路径无父目录".into())
}

fn find_sibling_msi(dir: &Path) -> Result<PathBuf, String> {
    let mut found = Vec::new();
    let entries =
        std::fs::read_dir(dir).map_err(|e| format!("读取目录失败 {}: {e}", dir.display()))?;
    for ent in entries {
        let ent = ent.map_err(|e| e.to_string())?;
        let path = ent.path();
        if path
            .extension()
            .and_then(|s| s.to_str())
            .is_some_and(|e| e.eq_ignore_ascii_case("msi"))
        {
            found.push(path);
        }
    }
    match found.len() {
        0 => Err(format!(
            "同目录未找到 MSI。引导 EXE 必须与 WiX 产物放在一起：{}",
            dir.display()
        )),
        1 => Ok(found.remove(0)),
        n => Err(format!(
            "同目录发现 {n} 个 MSI，拒绝猜测。请只留当前版本一个 MSI。"
        )),
    }
}

fn run_prechecks(msi: &Path) -> Result<(), String> {
    check_arch_x64()?;
    check_webview2()?;
    check_existing_upgrade_code(msi)?;
    check_app_not_running()?;
    check_disk_free()?;
    if let Err(msg) = check_miniqmt() {
        println!("警告（不阻断）：{msg}");
    }
    if let Err(msg) = check_node_runtime() {
        println!("警告（不阻断）：{msg}");
    }
    // 本机实测（2026-09-23）：PowerShell 冷启动 + Defender 查询单次约 62 秒。
    // 先给出可见进度 —— 否则客户看到的是「双击后卡住的黑窗」，比等待本身更糟。
    println!("正在检查 Windows Defender 排除项（需调用 PowerShell，首次可能数十秒）...");
    if let Err(msg) = check_defender() {
        println!("警告（不阻断）：{msg}");
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct InstalledProduct {
    product_code: String,
    version: String,
}

/// 阻断已知会在 ``RemoveExistingProducts`` 阶段失败的同族安装。
///
/// 这里只读 Windows Installer 的 ``UpgradeCodes`` / ``Products`` 注册表键，
/// 不调用 ``msiexec /x``、不删除文件，也不修改注册表。这样在 Setup 预检阶段
/// 就能把当前机器上的 1.0.9 事实说清楚，而不是让 MSI 先删旧版再以 1603 失败。
#[cfg(windows)]
fn check_existing_upgrade_code(_msi: &Path) -> Result<(), String> {
    let products = installed_products_for_upgrade_code()?;
    if products.is_empty() {
        return Ok(());
    }
    let details = products
        .iter()
        .map(|product| {
            format!(
                "版本 {}，ProductCode {}",
                product.version, product.product_code
            )
        })
        .collect::<Vec<_>>()
        .join("；");
    Err(format!(
        "检测到已安装同一 UpgradeCode ({UPGRADE_CODE}) 的产品（现名 {PRODUCT_NAME}，旧版登记名「{LEGACY_PRODUCT_NAME}」）：{details}。\n\
当前 Setup 不允许覆盖现有安装；继续运行会在 RemoveExistingProducts 阶段失败（现有 {KNOWN_BLOCKED_VERSION} 已知返回 1603）。\n\
请先在 Windows 设置 → 应用 → 已安装的应用中卸载该版本并重启，再重新运行 Setup；\n\
若需保留现有版本，请改用没有该产品的干净 Windows VM/实体机，或使用明确支持并行安装的变体。\n\
本次预检未卸载、未删除、未修改现有安装。"
    ))
}

#[cfg(not(windows))]
fn check_existing_upgrade_code(_msi: &Path) -> Result<(), String> {
    Ok(())
}

#[cfg(windows)]
fn installed_products_for_upgrade_code() -> Result<Vec<InstalledProduct>, String> {
    let packed_upgrade_code = pack_windows_installer_guid(UPGRADE_CODE)?;
    let mut packed_product_codes = Vec::new();
    for root in INSTALLER_REGISTRY_ROOTS {
        let upgrade_path = format!(r"{root}\UpgradeCodes\{packed_upgrade_code}");
        for view in INSTALLER_REGISTRY_VIEWS {
            match query_registry(&upgrade_path, view)? {
                Some(output) => {
                    for product in parse_upgrade_product_codes(&output) {
                        if !packed_product_codes.iter().any(|item| item == &product) {
                            packed_product_codes.push(product);
                        }
                    }
                }
                None => {}
            }
        }
    }

    packed_product_codes
        .into_iter()
        .map(|packed_product_code| {
            let product_code = unpack_windows_installer_guid(&packed_product_code)?;
            let mut record = None;
            for root in INSTALLER_REGISTRY_ROOTS {
                let product_path = format!(r"{root}\Products\{packed_product_code}");
                for view in INSTALLER_REGISTRY_VIEWS {
                    if let Some(output) = query_registry(&product_path, view)? {
                        record = Some(parse_product_record(&output));
                        break;
                    }
                }
                if record.is_some() {
                    break;
                }
            }
            let version = record
                .and_then(|fields| fields.version)
                .unwrap_or_else(|| "未知".to_string());
            Ok(InstalledProduct {
                product_code,
                version,
            })
        })
        .collect()
}

#[derive(Default)]
struct ProductRecord {
    version: Option<String>,
}

#[cfg(windows)]
fn query_registry(path: &str, view: &str) -> Result<Option<String>, String> {
    let output = std::process::Command::new("reg.exe")
        .args(["query", path, "/s", &format!("/reg:{view}")])
        .output()
        .map_err(|error| format!("无法读取 Windows Installer 注册表：{error}"))?;
    if output.status.success() {
        return Ok(Some(String::from_utf8_lossy(&output.stdout).into_owned()));
    }
    if output.status.code() == Some(1) {
        return Ok(None);
    }
    let detail = String::from_utf8_lossy(&output.stderr).trim().to_string();
    Err(format!(
        "无法确认同 UpgradeCode 旧版（reg.exe 退出码 {}{}）",
        output.status.code().unwrap_or(-1),
        if detail.is_empty() {
            String::new()
        } else {
            format!(": {detail}")
        }
    ))
}

fn parse_upgrade_product_codes(output: &str) -> Vec<String> {
    output
        .lines()
        .filter_map(|line| {
            let fields: Vec<&str> = line.split_whitespace().collect();
            let name = fields.first().copied()?;
            if fields.get(1).is_some_and(|kind| kind.starts_with("REG_"))
                && name.len() == 32
                && name.chars().all(|ch| ch.is_ascii_hexdigit())
            {
                Some(name.to_ascii_uppercase())
            } else {
                None
            }
        })
        .collect()
}

fn parse_product_record(output: &str) -> ProductRecord {
    let mut record = ProductRecord::default();
    for line in output.lines() {
        let mut fields = line.split_whitespace();
        let Some(name) = fields.next() else { continue };
        let Some(kind) = fields.next() else { continue };
        if !kind.starts_with("REG_") {
            continue;
        }
        let value = fields.collect::<Vec<_>>().join(" ");
        if name.eq_ignore_ascii_case("Version") {
            record.version = parse_msi_registry_version(&value);
        }
    }
    record
}

fn parse_msi_registry_version(raw: &str) -> Option<String> {
    let value = raw.trim();
    let packed = value
        .strip_prefix("0x")
        .and_then(|hex| u32::from_str_radix(hex, 16).ok())
        .or_else(|| value.parse::<u32>().ok())?;
    Some(format!(
        "{}.{}.{}",
        (packed >> 24) & 0xff,
        (packed >> 16) & 0xff,
        packed & 0xffff
    ))
}

fn pack_windows_installer_guid(guid: &str) -> Result<String, String> {
    let compact = guid
        .trim()
        .trim_start_matches('{')
        .trim_end_matches('}')
        .replace('-', "")
        .to_ascii_uppercase();
    if compact.len() != 32 || !compact.chars().all(|ch| ch.is_ascii_hexdigit()) {
        return Err(format!("UpgradeCode 不是有效 GUID：{guid}"));
    }
    let mut packed = String::with_capacity(32);
    packed.extend(compact[..8].chars().rev());
    packed.extend(compact[8..12].chars().rev());
    packed.extend(compact[12..16].chars().rev());
    for pair in compact[16..].as_bytes().chunks_exact(2) {
        packed.push(pair[1] as char);
        packed.push(pair[0] as char);
    }
    Ok(packed)
}

fn unpack_windows_installer_guid(packed: &str) -> Result<String, String> {
    if packed.len() != 32 || !packed.chars().all(|ch| ch.is_ascii_hexdigit()) {
        return Err(format!(
            "Windows Installer ProductCode 不是有效压缩 GUID：{packed}"
        ));
    }
    let mut compact = String::with_capacity(32);
    compact.extend(packed[..8].chars().rev());
    compact.extend(packed[8..12].chars().rev());
    compact.extend(packed[12..16].chars().rev());
    for pair in packed[16..].as_bytes().chunks_exact(2) {
        compact.push(pair[1] as char);
        compact.push(pair[0] as char);
    }
    Ok(format!(
        "{{{}-{}-{}-{}-{}}}",
        &compact[..8],
        &compact[8..12],
        &compact[12..16],
        &compact[16..20],
        &compact[20..]
    ))
}

fn check_arch_x64() -> Result<(), String> {
    if cfg!(target_pointer_width = "64") {
        Ok(())
    } else {
        Err("本安装包仅支持 64 位 Windows。".into())
    }
}

fn check_app_not_running() -> Result<(), String> {
    if process_running(APP_PROCESS) {
        Err(format!(
            "检测到 {APP_PROCESS} 仍在运行。请先托盘右键「退出」，再运行本引导程序。"
        ))
    } else {
        Ok(())
    }
}

fn check_disk_free() -> Result<(), String> {
    let dir = exe_dir().unwrap_or_else(|_| env::temp_dir());
    match disk_free_mb(&dir) {
        None => {
            println!("警告：无法读取剩余磁盘，继续安装。");
            Ok(())
        }
        Some(mb) if mb >= MIN_DISK_FREE_MB => Ok(()),
        Some(mb) => Err(format!(
            "磁盘剩余约 {mb} MB，需要至少 {MIN_DISK_FREE_MB} MB。"
        )),
    }
}

fn check_webview2() -> Result<(), String> {
    if webview2_present() {
        Ok(())
    } else {
        Err(format!(
            "未检测到 Microsoft Edge WebView2 Runtime。请先安装：{WEBVIEW2_URL}"
        ))
    }
}

fn check_miniqmt() -> Result<(), String> {
    if miniqmt_hint_present() {
        Ok(())
    } else {
        Err("未探测到本机 MiniQMT。安装完成后仍须单独安装迅投 MiniQMT，否则无法交易。".into())
    }
}

fn check_node_runtime() -> Result<(), String> {
    if node_present() {
        Ok(())
    } else {
        Err(
            "未检测到 Node.js。AI 研究控制台（DSH）为增强可选功能，安装 Node 后方可使用：https://nodejs.org/"
                .into(),
        )
    }
}

fn node_present() -> bool {
    let exe_path = |dir: PathBuf| -> bool { dir.join("node.exe").is_file() };
    if let Ok(path) = env::var("PATH") {
        for dir in env::split_paths(&path) {
            if exe_path(dir) {
                return true;
            }
        }
    }
    let pf = env::var("ProgramFiles").unwrap_or_else(|_| "C:\\Program Files".into());
    exe_path(Path::new(&pf).join("nodejs"))
}

// ── R10-C-3：杀毒/安全软件干扰软检查（warn，不阻断）────────────────────────
// 四进程 + SQLite 高频写 + 内嵌 Python + 计划任务，是 Defender/第三方杀软经典
// 误杀/锁文件/拦端口面（客户侧症状 → 真因对照见随包《杀软兼容与安装运维指引》）。
// 引导侧此前**完全不含此面**（六项预检里没有杀软），客户只能靠猜。
//
// 本检查只做一件事：**Defender 实时保护开着、但安装目录或数据目录不在排除列表**。
// 判不出来（第三方杀软接管 / 无 Defender 模块 / 查询失败）一律**不告警** ——
// 绝不把「未知」当结论（同款纪律见 my_trader_pkg/common/host_resources.py：
// 采样失败按未知跳过，不用未知冒充达标或告警）。
//
// 为什么只做 Defender 不做第三方厂商名列表：厂商进程名清单需要长期维护且误报面大，
// 属另一半待裁决项（指引 §3 第二条），不在本项范围内 —— 指引 §3 已如实标注。

fn check_defender() -> Result<(), String> {
    match defender_exclusion_gap() {
        Some(gap) => Err(gap),
        None => Ok(()),
    }
}

/// 返回「有实证缺口」的描述；``None`` = 不适用（Defender 未实时防护）或判不出来。
///
/// **只发起一次 PowerShell 调用**（2026-09-23 实测：本机单次 `Get-MpComputerStatus`
/// 冷启动约 **62 秒**，两次实测 61.9s / 62.0s）。分成两次查会把这个代价翻倍，而引导
/// 是客户双击后干等的窗口 —— 累计两分钟无输出，客户感知就是「双击没反应」。
#[cfg(windows)]
fn defender_exclusion_gap() -> Option<String> {
    // 两条查询合并为一次调用：先打 RTP 行，再打 EXPATH 段。
    // 任一 cmdlet 失败 ⇒ 整条命令非零退出 ⇒ 返回 None（判不出来不告警）。
    let raw = powershell_stdout(
        "$s=Get-MpComputerStatus; $p=Get-MpPreference; \
         'RTP=' + $s.RealTimeProtectionEnabled; 'EXPATH'; $p.ExclusionPath",
    )?;
    let mut lines = raw.lines().map(str::trim);
    let rtp_line = lines.find(|line| line.starts_with("RTP="))?;
    let rtp_value = rtp_line.trim_start_matches("RTP=").trim();
    // Defender 未在实时防护（第三方接管 / 已关闭）⇒ 本检查不适用，不猜更不警告。
    if !rtp_value.eq_ignore_ascii_case("true") {
        return None;
    }
    let exclusions: Vec<String> = lines
        .skip_while(|line| !line.eq_ignore_ascii_case("EXPATH"))
        .skip(1)
        .filter(|line| !line.is_empty())
        .map(str::to_string)
        .collect();
    let mut missing: Vec<String> = Vec::new();
    if let Ok(install_dir) = exe_dir() {
        if !exclusion_covers(&exclusions, &install_dir) {
            missing.push(format!("安装目录 {}", install_dir.display()));
        }
    }
    if let Some(data_dir) = state_dir() {
        if !exclusion_covers(&exclusions, &data_dir) {
            missing.push(format!("数据目录 {}", data_dir.display()));
        }
    }
    if missing.is_empty() {
        return None;
    }
    Some(format!(
        "Windows Defender 实时保护已开启，但{}不在排除列表。四进程 + SQLite 高频写 + \
         内嵌 Python 是杀软误杀/锁文件的经典面（详见随包《{AV_GUIDE_HINT}》），\
         建议只把这两个目录加入排除项，不要整机放行 python.exe。",
        missing.join("、")
    ))
}

#[cfg(not(windows))]
fn defender_exclusion_gap() -> Option<String> {
    None
}

/// 终端数据目录 ``%LOCALAPPDATA%\<STATE_DIR_NAME>``（回退 ``USERPROFILE``，与
/// ``runtime_paths.terminal_state_root`` 同一套回退语义，不新造第二种）。
#[cfg(windows)]
fn state_dir() -> Option<PathBuf> {
    let base = env::var("LOCALAPPDATA")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| {
            env::var("USERPROFILE")
                .ok()
                .filter(|value| !value.trim().is_empty())
        })?;
    Some(Path::new(base.trim()).join(STATE_DIR_NAME))
}

#[cfg(not(windows))]
fn state_dir() -> Option<PathBuf> {
    None
}

/// 排除项是否覆盖 ``dir``（自身或祖先）。
///
/// Windows 路径大小写不敏感、分隔符两种都出现，且排除项常带尾部反斜杠 ⇒ 先归一化。
/// 整盘排除（``C:\``）必须仍然覆盖其下所有目录：归一化后若是裸盘根则补回反斜杠，
/// 否则 ``"c:\\program files\\x".starts_with("c:")`` 之外的写法会漏判、造成假警告。
fn exclusion_covers(exclusions: &[String], dir: &Path) -> bool {
    let target = normalize_win_path(&dir.to_string_lossy());
    if target.is_empty() {
        return false;
    }
    exclusions.iter().any(|raw| {
        let entry = normalize_win_path(raw);
        if entry.is_empty() {
            return false;
        }
        target == entry || target.starts_with(&format!("{entry}\\"))
    })
}

fn normalize_win_path(raw: &str) -> String {
    let replaced = raw.trim().trim_matches('"').replace('/', "\\");
    let trimmed = replaced.trim_end_matches('\\');
    // 裸盘根（``C:\`` ⇒ ``C:``）补回反斜杠，否则前缀比较恒假。
    let restored = if trimmed.len() == 2 && trimmed.ends_with(':') {
        format!("{trimmed}\\")
    } else {
        trimmed.to_string()
    };
    restored.to_ascii_lowercase()
}

#[cfg(windows)]
fn powershell_stdout(script: &str) -> Option<String> {
    // ``-NonInteractive``：某些客户机上首次加载 Defender 模块会等待交互确认，
    // 引导程序是控制台 EXE，卡在这里对客户就是「双击没反应」。
    //
    // 输出编码钉死 UTF-8（G10 审计 F-2，2026-10-01）：PowerShell 管道输出编码随
    // **调用方控制台 CP** 漂移（中文客户机 = GBK），本函数末尾的
    // ``from_utf8_lossy`` 会把 ``ExclusionPath`` 里的中文路径打成 U+FFFD ⇒
    // ``exclusion_covers`` 与 UTF-16 真实路径永不相等 ⇒ 客户已正确添加排除仍恒
    // 告警（假红比不查更坏）。同族纪律见 ``os_tool_output_codec.md``：编码有开关
    // 的工具在生产端钉死。
    let pinned = format!("[Console]::OutputEncoding=[System.Text.Encoding]::UTF8; {script}");
    let out = std::process::Command::new("powershell")
        .args(["-NoProfile", "-NonInteractive", "-Command", &pinned])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&out.stdout).to_string())
}

#[cfg(not(windows))]
fn powershell_stdout(_script: &str) -> Option<String> {
    None
}

#[cfg(windows)]
fn process_running(name: &str) -> bool {
    let needle = name.to_ascii_lowercase();
    let ok = std::process::Command::new("tasklist")
        .args(["/FO", "CSV", "/NH"])
        .output();
    match ok {
        Ok(out) if out.status.success() => {
            let text = String::from_utf8_lossy(&out.stdout).to_ascii_lowercase();
            text.contains(&needle)
        }
        _ => false,
    }
}

#[cfg(not(windows))]
fn process_running(_name: &str) -> bool {
    false
}

#[cfg(windows)]
fn disk_free_mb(path: &Path) -> Option<u64> {
    let script = format!(
        "(Get-PSDrive -PSProvider FileSystem | Where-Object {{ '{}' -like ($_.Root + '*') }} | Select-Object -First 1).Free",
        path.display()
    );
    let out = std::process::Command::new("powershell")
        .args(["-NoProfile", "-Command", &script])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
    s.parse::<u64>().ok().map(|b| b / (1024 * 1024))
}

#[cfg(not(windows))]
fn disk_free_mb(_path: &Path) -> Option<u64> {
    Some(MIN_DISK_FREE_MB)
}

#[cfg(windows)]
fn webview2_present() -> bool {
    let id = WEBVIEW2_CLIENT_ID;
    let keys = [
        format!(r"HKLM\SOFTWARE\WOW6432Node\Microsoft\EdgeUpdate\Clients\{id}"),
        format!(r"HKLM\SOFTWARE\Microsoft\EdgeUpdate\Clients\{id}"),
        format!(r"HKCU\SOFTWARE\Microsoft\EdgeUpdate\Clients\{id}"),
    ];
    for key in keys {
        let out = std::process::Command::new("reg")
            .args(["query", &key, "/v", "pv"])
            .output();
        if let Ok(o) = out {
            if o.status.success() {
                return true;
            }
        }
    }
    which_cmd("msedgewebview2.exe")
}

#[cfg(not(windows))]
fn webview2_present() -> bool {
    true
}

#[cfg(windows)]
fn miniqmt_hint_present() -> bool {
    let env_keys = ["MINIQMT_PATH", "XTQUANT_QMT_PATH"];
    if env_keys.iter().any(|k| env::var_os(k).is_some()) {
        return true;
    }
    which_cmd("XtMiniQmt.exe") || which_cmd("MiniQMT.exe")
}

#[cfg(not(windows))]
fn miniqmt_hint_present() -> bool {
    true
}

#[cfg(windows)]
fn which_cmd(name: &str) -> bool {
    std::process::Command::new("where")
        .arg(name)
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

#[cfg(windows)]
fn launch_msiexec(msi: &Path) -> Result<u8, String> {
    let status = std::process::Command::new("msiexec")
        .args(["/i", &msi.to_string_lossy(), "/passive", "/norestart"])
        .status()
        .map_err(|e| format!("启动 msiexec 失败: {e}"))?;
    // Windows Installer 退出码是 u32：直接 `as u8` 会把 3010
    // （ERROR_SUCCESS_REBOOT_REQUIRED，成功但需重启）截断成 178，
    // 成功安装被判失败（2026-09-15 发行链审计 A7）。
    // 0 与 3010 统一按成功返回 0；其余打印原码并归一为 1（区分不了的具体
    // 码值对最终用户无意义，原始码已在 stdout 里可查）。
    let code = status.code().unwrap_or(1);
    match code {
        0 => Ok(0),
        3010 => {
            println!("安装成功，需要重启 Windows 后生效（msiexec 3010）。");
            Ok(0)
        }
        other => {
            println!("msiexec 退出码：{other}");
            Ok(1)
        }
    }
}
