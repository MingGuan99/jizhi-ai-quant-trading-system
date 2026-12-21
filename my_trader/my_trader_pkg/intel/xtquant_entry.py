"""不经 run_batch 的独立入口复用 xtquant 连接配置修补（审计 20261120 H3）.

安装路径含中文时 ``xtdatacenter`` 读不了连接配置，直连 xtdata 一律报
「无法连接xtquant服务」（2026-11-19 对照实验实证）。``run_batch`` 入口已修补
（#10913）；本模块让竞价、盘中温度计、ebb、历史回补等独立入口复用同一份
权威实现 ``ensure_xtdata_ini``，不另写第二份。
"""

from __future__ import annotations


def prepare_xtquant_entry() -> None:
    """进程内修补一次 xtquant 行情配置指针；SDK 不可用时静默返回，从不抛错。"""
    from my_trader_pkg.adapters.xtquant import ensure_xtdata_ini

    ensure_xtdata_ini()
