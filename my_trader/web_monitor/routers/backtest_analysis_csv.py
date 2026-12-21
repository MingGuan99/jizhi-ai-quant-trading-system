"""回测导出的 CSV 文本构建器（自 backtest_analysis 拆出）。

2026-10-30 拆出以收边 python_large_files 棘轮大文件线：纯文本构建，
无路由/无 IO 落盘/无资金语义；导出路由仍在本包 backtest_analysis 内。
"""

from __future__ import annotations

from typing import Any


def _csv_guard_cell(v: object) -> object:
    """I2-025 (2026-08-16): 防 CSV 公式注入 — 文本字段以 = + @ 开头时加单引号前缀.

    仅作用于字符串字段 (symbol/side/time 等); 数值字段 (price/quantity/pnl,
    含负值) 保持原样, Excel 按数字解析不会触发公式执行.
    """
    if isinstance(v, str) and v and v[0] in ("=", "+", "@"):
        return "'" + v
    return v


def _result_trades_csv_text(result: dict[str, Any]) -> str:
    """生成 trades CSV 文本 (csv / zip 导出共用, 2026-07-22 抽提)."""
    import csv
    from io import StringIO

    trades = result.get("trades", [])
    output = StringIO()
    writer = csv.writer(output)
    writer.writerow(["time", "symbol", "side", "price", "quantity", "pnl"])
    for t in trades:
        writer.writerow(
            [
                _csv_guard_cell(t.get("time", "")),
                _csv_guard_cell(t.get("symbol", "")),
                _csv_guard_cell(t.get("side", "")),
                t.get("price", 0),
                t.get("quantity", 0),
                t.get("pnl", 0),
            ]
        )
    return output.getvalue()


def _result_equity_csv_text(result: dict[str, Any]) -> str:
    """生成 equity curve CSV 文本 (zip 导出)."""
    import csv
    from io import StringIO

    output = StringIO()
    writer = csv.writer(output)
    writer.writerow(["time", "value"])
    for p in result.get("equity_curve", []) or []:
        if isinstance(p, dict):
            writer.writerow([p.get("time", ""), p.get("value", "")])
        else:
            writer.writerow(["", p])
    return output.getvalue()
