"""FeatureStore 只读 Web 服务；构造与 DuckDB 使用均限定在 lakehouse 单 worker。"""

from __future__ import annotations

import logging
import re
import threading
from datetime import datetime
from typing import Any

from fastapi import APIRouter, Body, Depends, HTTPException, Request

from . import lakehouse_schemas as _ls

try:
    from ..auth import User, get_current_user
except ImportError:
    from web_monitor.auth import User, get_current_user

logger = logging.getLogger(__name__)

feature_router = APIRouter(tags=["lakehouse"])

MAX_FEATURE_REQUEST_BYTES = 64 * 1024
MAX_FEATURES = 32
MAX_ENTITY_ROWS = 1000
_FEATURE_REF_RE = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*):([A-Za-z_][A-Za-z0-9_]*)$")

_feature_store_lock = threading.Lock()
_feature_store_singleton: Any = None


def _lakehouse() -> Any:
    try:
        from . import lakehouse
    except ImportError:
        from web_monitor.routers import lakehouse
    return lakehouse


def _get_feature_store() -> Any:
    global _feature_store_singleton
    if _feature_store_singleton is not None:
        return _feature_store_singleton
    with _feature_store_lock:
        if _feature_store_singleton is None:
            from my_trader_pkg.lakehouse.feature_server import FeatureStore
            from my_trader_pkg.lakehouse.feature_views import register_standard_views

            store = FeatureStore()
            register_standard_views(store)
            _feature_store_singleton = store
    return _feature_store_singleton


def _reset_feature_store() -> None:
    """测试辅助：清空进程内 store；调用方须确保没有运行中的读取。"""
    global _feature_store_singleton
    with _feature_store_lock:
        if _feature_store_singleton is not None:
            _feature_store_singleton.close()
        _feature_store_singleton = None


async def _check_request_budget(request: Request, body: Any) -> None:
    raw = await request.body()
    if len(raw) > MAX_FEATURE_REQUEST_BYTES:
        raise HTTPException(status_code=413, detail="feature_request_too_large")
    if not body.features:
        raise HTTPException(status_code=400, detail="features_required")
    if len(body.features) > MAX_FEATURES:
        raise HTTPException(status_code=413, detail="too_many_features")
    if not body.entity_rows:
        raise HTTPException(status_code=400, detail="entity_rows_required")
    if len(body.entity_rows) > MAX_ENTITY_ROWS:
        raise HTTPException(status_code=413, detail="too_many_entity_rows")


def _validated_rows(
    store: Any,
    features: list[str],
    entity_rows: list[dict[str, Any]],
    event_timestamp_column: str | None,
) -> list[dict[str, Any]]:
    views: dict[str, Any] = {}
    for ref in features:
        match = _FEATURE_REF_RE.fullmatch(ref)
        if match is None:
            raise HTTPException(status_code=400, detail="invalid_feature_ref")
        view_name, feature_name = match.groups()
        try:
            view = store.get_view(view_name)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail="feature_view_not_registered") from exc
        if feature_name not in view.feature_names:
            raise HTTPException(status_code=400, detail="feature_not_in_view")
        views[view_name] = view

    required = {key for view in views.values() for key in view.entity_join_keys}
    if event_timestamp_column is not None:
        required.add(event_timestamp_column)
    normalized: list[dict[str, Any]] = []
    for row in entity_rows:
        if required - row.keys():
            raise HTTPException(status_code=400, detail="entity_columns_missing")
        out = dict(row)
        if event_timestamp_column is not None:
            value = out[event_timestamp_column]
            if isinstance(value, str):
                text = value.strip()
                if text.endswith("Z"):
                    text = text[:-1] + "+00:00"
                try:
                    value = datetime.fromisoformat(text)
                except ValueError as exc:
                    raise HTTPException(status_code=400, detail="invalid_event_timestamp") from exc
            if not isinstance(value, datetime):
                raise HTTPException(status_code=400, detail="invalid_event_timestamp")
            out[event_timestamp_column] = value
        normalized.append(out)
    return normalized


def _run_historical(body: _ls.LakehouseFeatureHistoricalRequest) -> Any:
    store = _get_feature_store()
    rows = _validated_rows(store, body.features, body.entity_rows, body.event_timestamp_column)
    try:
        return store.get_historical_features(
            entity_df=rows,
            features=body.features,
            event_timestamp_column=body.event_timestamp_column,
        )
    except Exception as exc:
        logger.warning("FeatureStore historical 来源不可用: %s", exc)
        raise HTTPException(status_code=503, detail="source_unavailable") from exc


def _run_online(body: _ls.LakehouseFeatureOnlineRequest) -> dict[str, list[Any]]:
    store = _get_feature_store()
    rows = _validated_rows(store, body.features, body.entity_rows, None)
    try:
        return store.get_online_features(entity_rows=rows, features=body.features)
    except Exception as exc:
        logger.warning("FeatureStore online 查询失败: %s", exc)
        raise HTTPException(status_code=500, detail="online_query_failed") from exc


@feature_router.post("/features/historical", response_model=_ls.LakehouseFeatureHistoricalOut)
async def historical_features(
    request: Request,
    body: _ls.LakehouseFeatureHistoricalRequest = Body(...),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    await _check_request_budget(request, body)
    lakehouse = _lakehouse()
    table = await lakehouse._reader_call(_run_historical, body)
    rows = [
        {key: lakehouse._jsonable(value) for key, value in row.items()} for row in table.to_pylist()
    ]
    return {
        "success": True,
        "columns": list(table.schema.names),
        "rows": rows,
        "row_count": len(rows),
        "feature_count": len(body.features),
    }


@feature_router.post("/features/online", response_model=_ls.LakehouseFeatureOnlineOut)
async def online_features(
    request: Request,
    body: _ls.LakehouseFeatureOnlineRequest = Body(...),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    await _check_request_budget(request, body)
    lakehouse = _lakehouse()
    features = await lakehouse._reader_call(_run_online, body)
    return {
        "success": True,
        "features": {
            key: [lakehouse._jsonable(value) for value in values]
            for key, values in features.items()
        },
        "row_count": len(body.entity_rows),
        "feature_count": len(body.features),
    }


__all__ = ["feature_router"]
