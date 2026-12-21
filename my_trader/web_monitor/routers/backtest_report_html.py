"""回测报告 HTML 模板（``backtest_analysis`` 的导出用纯模板函数）.

2026-09-13 自 ``web_monitor/routers/backtest_analysis.py`` 拆出 —— 质量棘轮
``python_large_files`` 零豁免且 ceiling 顶线 (73 = 73, 零余量): 宿主 1023 行 > 1000,
属**已被计数**的超标文件, 任何新增行都会顶着棘轮。本模块只搬**纯字符串模板**
(无 IO、无状态), 口径一字不改。

I2-026 (2026-08-16) 纪律在此延续: 所有插值字段经 ``html.escape`` —— metrics 键/值、
trade 字段、strategy_id/symbol 等虽多为 Engine 生成或正则白名单, 转义属纵深防御
(HTML/PDF 双消费此模板)。
"""

from __future__ import annotations

from typing import Any


def _generate_backtest_report_html(result: dict[str, Any]) -> str:
    """生成回测报告 HTML 内容（供 PDF/HTML 导出）。

    I2-026 (2026-08-16): 所有插值字段经 html.escape — metrics 键/值、trade
    字段、strategy_id/symbol 等虽多为 Engine 生成或正则白名单, 转义属纵深防御
    (HTML/PDF 双消费此模板).
    """
    import html as _html

    def _esc(v: object) -> str:
        return _html.escape(str(v))

    metrics = result.get("metrics", {})
    equity_curve = result.get("equity_curve", [])
    trades = result.get("trades", [])
    manifest = result.get("job_manifest")
    manifest = manifest if isinstance(manifest, dict) else {}
    evidence_html = (
        f"<p>执行引擎: {_esc(manifest.get('engine', 'unknown'))} / "
        f"语义: {_esc(manifest.get('semantic_mode', 'unknown'))}</p>"
        f"<p>输入证据: {_esc(manifest.get('evidence_status', 'unverified'))} / "
        f"历史可得性: {_esc(manifest.get('pit_status', 'unknown'))}</p>"
        f"<p>仅限研究: {_esc(result.get('research_only', 'unknown'))} / "
        f"允许晋级: {_esc(result.get('promotion_allowed', 'unknown'))}</p>"
    )

    # B8-08 (2026-10-25): legacy 导出数据的字段形态守卫 —— 旧 job 残留可能出现
    # None / 非 dict 行, 直接 .items()/.get 会 AttributeError 炸掉整页导出。
    # 字段级收紧 + 异常行跳过, 合法载荷渲染路径不变。
    if not isinstance(metrics, dict):
        metrics = {}
    if not isinstance(equity_curve, (list, tuple)):
        equity_curve = []
    if not isinstance(trades, (list, tuple)):
        trades = []

    metrics_html = "<table border='1' cellpadding='4' cellspacing='0'>"
    metrics_html += "<tr><th>指标</th><th>值</th></tr>"
    for k, v in metrics.items():
        metrics_html += f"<tr><td>{_esc(k)}</td><td>{_esc(v)}</td></tr>"
    metrics_html += "</table>"

    equity_html = "<table border='1' cellpadding='4' cellspacing='0'>"
    equity_html += "<tr><th>时间</th><th>净值</th><th>PnL</th></tr>"
    for p in equity_curve[:50]:
        if not isinstance(p, dict):
            continue
        equity_html += (
            f"<tr><td>{_esc(p.get('time', ''))}</td><td>{_esc(p.get('value', ''))}</td>"
            f"<td>{_esc(p.get('pnl', ''))}</td></tr>"
        )
    if len(equity_curve) > 50:
        equity_html += f"<tr><td colspan='3'>... 共 {len(equity_curve)} 条记录</td></tr>"
    equity_html += "</table>"

    trades_html = "<table border='1' cellpadding='4' cellspacing='0'>"
    trades_html += (
        "<tr><th>时间</th><th>标的</th><th>方向</th><th>价格</th><th>数量</th><th>PnL</th></tr>"
    )
    for t in trades[:50]:
        if not isinstance(t, dict):
            continue
        trades_html += (
            f"<tr><td>{_esc(t.get('time', ''))}</td><td>{_esc(t.get('symbol', ''))}</td>"
            f"<td>{_esc(t.get('side', ''))}</td><td>{_esc(t.get('price', ''))}</td>"
            f"<td>{_esc(t.get('quantity', ''))}</td><td>{_esc(t.get('pnl', ''))}</td></tr>"
        )
    if len(trades) > 50:
        trades_html += f"<tr><td colspan='6'>... 共 {len(trades)} 条交易</td></tr>"
    trades_html += "</table>"

    html = f"""
<!DOCTYPE html>
<html>
<head>
    <meta charset="UTF-8">
    <title>回测报告 - {_esc(result.get("job_id", ""))}</title>
    <style>
        body {{ font-family: Arial, sans-serif; margin: 20px; }}
        h1 {{ color: #2c3e50; border-bottom: 2px solid #3498db; padding-bottom: 10px; }}
        h2 {{ color: #3498db; margin-top: 30px; }}
        table {{ width: 100%; margin-top: 10px; }}
        th {{ background-color: #ecf0f1; text-align: left; }}
    </style>
</head>
<body>
    <h1>回测报告</h1>
    <p>策略: {_esc(result.get("strategy_id", ""))}</p>
    <p>标的: {_esc(result.get("symbol", ""))}</p>
    <p>时间范围: {_esc(result.get("start_date", ""))} ~ {_esc(result.get("end_date", ""))}</p>
    
    <h2>关键指标</h2>
    {evidence_html}
    {metrics_html}
    
    <h2>权益曲线</h2>
    {equity_html}
    
    <h2>交易记录</h2>
    {trades_html}
</body>
</html>
"""
    return html
