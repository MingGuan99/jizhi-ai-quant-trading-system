"""采集覆盖不完整时携带已取得事实及覆盖诊断的异常合同。"""

from __future__ import annotations

from typing import Any

from my_trader_pkg.errors import MyTraderError


class FetchCoverageError(MyTraderError, RuntimeError):
    """成功结果仍为列表；覆盖不完整由调用方显式处置。"""

    def __init__(
        self, source: str, partial_rows: list[dict[str, Any]], coverage: dict[str, Any]
    ) -> None:
        self.source = source
        self.partial_rows = partial_rows
        self.coverage = coverage
        super().__init__(f"{source} 采集覆盖不完整")
