// 在 release 模式下隐藏控制台窗口（仅 Windows）
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

fn main() {
    xtquant_trader_lib::run()
}
