"""回测导出构建与响应装配（自 ``backtest_analysis`` 拆出的低耦合块）。

2026-11-02 质量棘轮 ``python_large_files`` 清偿：宿主 ``backtest_analysis.py``
（1044 行 > 1000 阈值）中的导出段 —— zip / parquet / xlsx / pdf 构造器与导出端点
响应装配 —— 整体平移到本模块；宿主保留 ``GET /api/backtest/export/{job_id}/{format}``
路由函数与注册位置，仅委托 :func:`build_backtest_export_response`。构建口径、
依赖缺失的 503 契约、异常与日志文案逐字平移，行为零变化。

缝约定（与 ``extras_*`` 子模块同口径）：宿主命名空间中的功能缝 —— CSV 文本构造器
``_result_trades_csv_text`` / ``_result_equity_csv_text``、报告模板
``_generate_backtest_report_html`` 与三个 job/result 取数 helper —— 在本模块内一律
函数级 ``from web_monitor.routers.backtest_analysis import <缝>``，调用时取宿主属性
现值，补丁可见；禁止模块级导入宿主（回环）。
"""

from __future__ import annotations

import asyncio
import json
import logging
from io import BytesIO
from typing import Any

from fastapi import HTTPException

from ..auth import User
from ..public_error import internal_http

logger = logging.getLogger(__name__)


# 导出构建由工作线程调用，统一保留完整执行证据。
def _build_export_zip_buffer(result: dict[str, Any], params: dict[str, Any]) -> BytesIO:
    import zipfile

    from web_monitor.routers.backtest_analysis import (
        _result_equity_csv_text,
        _result_trades_csv_text,
    )

    buffer = BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("trades.csv", _result_trades_csv_text(result))
        zf.writestr("equity.csv", _result_equity_csv_text(result))
        zf.writestr(
            "metrics.json",
            json.dumps(
                result.get("metrics", {}) or {},
                ensure_ascii=False,
                indent=2,
                default=str,
                allow_nan=False,
            ),
        )
        zf.writestr(
            "params.json",
            json.dumps(
                params,
                ensure_ascii=False,
                indent=2,
                default=str,
                allow_nan=False,
            ),
        )
        zf.writestr("result.json", json.dumps(result, ensure_ascii=False, allow_nan=False))
    buffer.seek(0)
    return buffer


def _build_export_parquet_buffer(result: dict[str, Any]) -> tuple[BytesIO, str]:
    # 审计 F3 (2026-09-15): import 探测须等价旧「import 失败 → 503」契约 ——
    # 装坏/二进制不兼容的 pandas/pyarrow 在此抛 ImportError 时转 503, 而非 500.
    try:
        import pandas as pd
    except ImportError:
        raise HTTPException(
            status_code=503, detail="pandas/pyarrow not available for parquet export"
        ) from None

    trades = result.get("trades") or []
    equity = result.get("equity_curve") or []
    if trades:
        table_name, df = "trades", pd.DataFrame(trades)
    elif equity:
        table_name, df = "equity", pd.DataFrame(equity)
    else:
        raise HTTPException(status_code=404, detail="无 trades/equity 数据可导出")
    buffer = BytesIO()
    try:
        df.to_parquet(buffer, index=False)
    except ImportError:
        # pyarrow 缺失/装坏由 to_parquet 的惰性依赖抛出
        raise HTTPException(
            status_code=503, detail="pandas/pyarrow not available for parquet export"
        ) from None
    buffer.seek(0)
    return buffer, table_name


def _build_export_xlsx_buffer(result: dict[str, Any]) -> BytesIO:
    # 审计 F3: 同上 —— pandas 装坏 / openpyxl 缺失 (ExcelWriter 惰性引擎) 均转 503.
    try:
        import pandas as pd

        buffer = BytesIO()
        with pd.ExcelWriter(buffer) as writer:
            metrics_df = pd.DataFrame.from_dict(
                result.get("metrics", {}), orient="index", columns=["value"]
            )
            metrics_df.to_excel(writer, sheet_name="metrics")
            if result.get("equity_curve"):
                equity_df = pd.DataFrame(result["equity_curve"])
                equity_df.to_excel(writer, sheet_name="equity", index=False)
            if result.get("trades"):
                trades_df = pd.DataFrame(result["trades"])
                trades_df.to_excel(writer, sheet_name="trades", index=False)
    except ImportError:
        raise HTTPException(status_code=503, detail="pandas not available") from None
    buffer.seek(0)
    return buffer


def _build_export_pdf_bytes(result: dict[str, Any]) -> bytes:
    from web_monitor.routers.backtest_analysis import _generate_backtest_report_html

    html_content = _generate_backtest_report_html(result)
    from weasyprint import HTML

    return HTML(string=html_content).write_pdf()


async def build_backtest_export_response(job_id: str, format: str, user: User) -> Any:
    """按 ``format`` 装配导出响应。

    导出端点文档串（含 2026-07-22 / A-8 明细）保留在宿主路由函数上，OpenAPI 描述
    不变；本函数承接原端点函数体，校验顺序、异常码与响应头逐字平移。
    """
    from web_monitor.routers.backtest_analysis import (
        _ensure_job_owner_loaded_async,
        _generate_backtest_report_html,
        _get_job_with_db_fallback_async,
        _get_result_with_db_fallback_async,
        _result_trades_csv_text,
    )

    if len(job_id) > 64 or not all(c.isalnum() or c in ".-_" for c in job_id):
        raise HTTPException(status_code=400, detail="Invalid job_id format")
    if format not in {"pdf", "html", "xlsx", "csv", "json", "zip", "parquet"}:
        raise HTTPException(
            status_code=400, detail="format must be one of pdf/html/xlsx/csv/json/zip/parquet"
        )

    # L-38 修复 (2026-07-21): 收敛到公共 helper (内存 → DB fallback + owner 校验前补齐).
    if await _ensure_job_owner_loaded_async(job_id, user) is None:
        # helper 内 _check_job_owner 在 job_id 已知但非 owner 时抛 403,
        # 这里仅在 job_id 既不在内存也不在 DB 时返回 404.
        raise HTTPException(status_code=404, detail="Result not found")

    result = await _get_result_with_db_fallback_async(job_id)
    if result is None:
        raise HTTPException(status_code=404, detail="Result not found")

    if format == "json":
        from fastapi.responses import JSONResponse

        # I2-015 (2026-08-16): Starlette JSONResponse allow_nan=False — 内存态 result
        # 含 NaN 时整端点 500. 复用 persistence 消毒 helper (NaN/±inf → None).
        from my_trader_pkg.engine.persistence import _sanitize_for_json

        return JSONResponse(_sanitize_for_json(result), media_type="application/json")

    if format == "csv":
        from fastapi.responses import PlainTextResponse

        # I2-024 (2026-08-16): 补 Content-Disposition 附件头 (与 zip/xlsx/parquet 口径一致)
        return PlainTextResponse(
            _result_trades_csv_text(result),
            media_type="text/csv",
            headers={"Content-Disposition": f"attachment; filename=backtest_{job_id}_trades.csv"},
        )

    if format == "zip":
        from fastapi.responses import StreamingResponse

        job = await _get_job_with_db_fallback_async(job_id) or {}
        params = job.get("parameters") or result.get("parameters") or {}
        # A-8: zip 打包 (CSV 文本生成 + deflate 压缩) 下沉工作线程.
        buffer = await asyncio.to_thread(_build_export_zip_buffer, result, params)
        return StreamingResponse(
            buffer,
            media_type="application/zip",
            headers={"Content-Disposition": f"attachment; filename=backtest_{job_id}.zip"},
        )

    if format == "parquet":
        from fastapi.responses import StreamingResponse

        # A-8: DataFrame 物化 + to_parquet 编码下沉工作线程;
        # 依赖缺失/装坏的 503 契约由 builder 内 ImportError 捕获单源负责.
        buffer, table_name = await asyncio.to_thread(_build_export_parquet_buffer, result)
        return StreamingResponse(
            buffer,
            media_type="application/octet-stream",
            headers={
                "Content-Disposition": f"attachment; filename=backtest_{job_id}_{table_name}.parquet",
                "X-Parquet-Table": table_name,
            },
        )

    if format == "xlsx":
        from fastapi.responses import StreamingResponse

        # A-8: ExcelWriter 多 sheet 写入下沉工作线程 (503 契约在 builder 内).
        buffer = await asyncio.to_thread(_build_export_xlsx_buffer, result)
        return StreamingResponse(
            buffer,
            media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            headers={"Content-Disposition": f"attachment; filename=backtest_{job_id}.xlsx"},
        )

    if format == "html":
        from fastapi.responses import HTMLResponse

        # A-8: HTML 报告拼装 (大 trades 表序列化) 同样下沉工作线程.
        html_content = await asyncio.to_thread(_generate_backtest_report_html, result)
        return HTMLResponse(html_content)

    try:
        from io import BytesIO

        from fastapi.responses import StreamingResponse

        # A-8: weasyprint 排版渲染是秒级 CPU 密集操作 (含 HTML 拼装), 下沉工作线程.
        pdf_bytes = await asyncio.to_thread(_build_export_pdf_bytes, result)
        buffer = BytesIO(pdf_bytes)
        buffer.seek(0)
        return StreamingResponse(
            buffer,
            media_type="application/pdf",
            headers={"Content-Disposition": f"attachment; filename=backtest_{job_id}.pdf"},
        )
    except ImportError as exc:
        raise HTTPException(
            status_code=503, detail="weasyprint not available for PDF export"
        ) from exc
    except Exception as e:
        logger.exception(f"PDF export failed for {job_id}")
        raise internal_http(500, "pdf_generation_failed", e, logger) from e
