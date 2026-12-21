"""Lakehouse REST 响应模型（response_model_debt 清偿 2026-10-26 Q18 批）.

自 ``lakehouse.py`` 拆出 —— 该文件恰在 ``python_large_files`` 1000 行棘轮线上,
无净增余量; 响应模型独立成子模块对齐 P2-17 大文件拆分先例。

六端点返回键集均固定；``health`` 的 ``error`` 与 ``table_stats`` 的
``row_count``/``latest_ts`` 为恒在可空键（值 null 不删键），故全部**不剔 None**。
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class LakehouseHealthOut(BaseModel):
    """来源：GET /api/lakehouse/health。"""

    success: bool
    catalog_ok: bool
    namespace: str
    sources: dict[str, str]
    table_count: int
    error: str | None = None
    hardening: str
    hardening_reasons: list[str]


class LakehouseCatalogOut(BaseModel):
    """来源：GET /api/lakehouse/catalog。"""

    success: bool
    namespace: str
    tables: list[dict[str, Any]]
    catalog_ok: bool
    sources_unavailable: dict[str, str]


class LakehouseTableStatsOut(BaseModel):
    """来源：GET /api/lakehouse/tables/{table}/stats。"""

    success: bool
    table: str
    namespace: str
    kind: str
    exists: bool
    row_count: int | None = None
    latest_ts: str | None = None
    field_count: int
    fields: list[dict[str, Any]]
    stats_degraded: bool
    note: str


class LakehousePreviewOut(BaseModel):
    """来源：GET /api/lakehouse/tables/{table}/preview。"""

    success: bool
    table: str
    rows: list[dict[str, Any]]
    columns: list[str]
    limit: int
    exists: bool


class LakehouseFeatureViewsOut(BaseModel):
    """来源：GET /api/lakehouse/feature_views。"""

    success: bool
    implementation: str
    implementation_note: str
    total: int
    views: list[dict[str, Any]]


class LakehouseQueryOut(BaseModel):
    """来源：POST /api/lakehouse/query。"""

    success: bool
    columns: list[str]
    rows: list[dict[str, Any]]
    row_count: int
    truncated: bool
    max_rows: int


class LakehouseFeatureOnlineRequest(BaseModel):
    """POST /api/lakehouse/features/online 请求。"""

    model_config = ConfigDict(extra="forbid")

    entity_rows: list[dict[str, Any]]
    features: list[str]


class LakehouseFeatureHistoricalRequest(LakehouseFeatureOnlineRequest):
    """POST /api/lakehouse/features/historical 请求。"""

    event_timestamp_column: str = Field("event_timestamp", min_length=1, max_length=64)


class LakehouseFeatureHistoricalOut(BaseModel):
    """来源：POST /api/lakehouse/features/historical。"""

    success: bool
    columns: list[str]
    rows: list[dict[str, Any]]
    row_count: int
    feature_count: int


class LakehouseFeatureOnlineOut(BaseModel):
    """来源：POST /api/lakehouse/features/online。"""

    success: bool
    features: dict[str, list[Any]]
    row_count: int
    feature_count: int
