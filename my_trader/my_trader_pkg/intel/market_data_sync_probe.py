"""行情同步起跑前的 xtquant 连接探针（2026-11-19 现场事故，独立成模块控大文件棘轮）。

现场事实（2026-11-19 对照实验更正）：发行版装在含中文的路径时，xtdatacenter 读不了
连接配置，进程连接前不调用 ``ensure_xtdata_ini()`` 就会让 ``xtdata.get_client()`` 抛
「无法连接xtquant服务」，而 MiniQMT 本身正常（早先「时区换日半死态」的归因已证伪）。
``run_batch`` 入口已统一修补；本探针仍保留：旧实现直到 private_stage / 抓数阶段才失败，
15:40 主批与 16:05 重试批各白跑一轮，心跳只剩一句笼统的「行情同步异常」。

本模块只做两件事：调官方 ``get_client()`` 判活；失败时构造 fail-closed 批结果
（不下载、不发布行情包、不推进水位）。真实同步主体仍只在
``market_data_sync.run_market_data_sync``，不在此另起实现。

``market_data_sync_gate.py`` 的抽取同款：纯函数、可单测、不反向 import 同步模块。
"""

from __future__ import annotations

import datetime as _dt
from typing import Any

from my_trader_pkg.common.clock import clock

PROBE_REASON_UNREACHABLE = "xtquant_service_unreachable"
PROBE_HINT = (
    "请检查 MiniQMT 进程（XtMiniQmt.exe/miniquote.exe）是否开启，"
    "并核对本进程连接前是否已执行 ensure_xtdata_ini()：安装路径含中文等非 ASCII 字符时，"
    "xtdatacenter 读不到连接配置（端口仍监听但 xtquant 服务不可达）"
)


def probe_xtdata_service(xtdata: Any) -> dict[str, Any]:
    """起跑前调 ``xtdata.get_client()`` 判活，返回含 ``probe_ms`` 的诊断 dict。

    - 成功：``{"ok": True, "probe_ms": <ms>}``；
    - 服务不可达/抛异常/返回空客户端：``ok=False`` + ``reason_code`` + 原始异常
      ``error``（``repr``），由调用方 fail-closed；
    - SDK 无 ``get_client``（旧版本/测试替身）：记 ``probe_skipped`` 并放行，不把
      「没有该 API」误判成「服务不可达」；真实不可达仍会在首次取数时可见失败。
    """
    started = clock.perf_sec()
    get_client = getattr(xtdata, "get_client", None)
    if not callable(get_client):
        return {
            "ok": True,
            "probe_ms": round((clock.perf_sec() - started) * 1000.0, 3),
            "probe_skipped": "get_client_unavailable",
        }
    try:
        client = get_client()
        if client is None:
            raise RuntimeError("xtdata.get_client() 返回空客户端")
    except Exception as exc:  # 探针只负责判活，异常形态一律转诊断
        return {
            "ok": False,
            "probe_ms": round((clock.perf_sec() - started) * 1000.0, 3),
            "reason_code": PROBE_REASON_UNREACHABLE,
            "error": repr(exc),
        }
    return {"ok": True, "probe_ms": round((clock.perf_sec() - started) * 1000.0, 3)}


def preflight(
    xtdata: Any, biz_date: _dt.date, started: float
) -> tuple[dict[str, Any] | None, float]:
    """返回 ``(fail-closed 结果 | None, probe_ms)``；成功时第一项为 None。"""
    probe = probe_xtdata_service(xtdata)
    if probe["ok"]:
        return None, probe["probe_ms"]
    result = {
        "ok": False,
        "degraded": False,
        "message": (f"xtquant 服务不可达，已在抓数前 fail-closed: {probe['error']}；{PROBE_HINT}"),
        "stats": {
            "biz_date": biz_date.isoformat(),
            "business_day": biz_date.isoformat(),
            "reason_code": probe["reason_code"],
            "probe_ms": probe["probe_ms"],
            "probe": probe,
            "probe_error": probe["error"],
            "preserve_previous": True,
            "executable_set": [],
            "elapsed_s": round(clock.perf_sec() - started, 3),
        },
    }
    return result, probe["probe_ms"]
