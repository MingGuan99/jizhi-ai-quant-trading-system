"""股票池复核服务密钥的管理员设置接口。"""

from __future__ import annotations

import asyncio
import logging
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from pydantic import BaseModel, ConfigDict, Field, SecretStr

from my_trader_pkg.intel import review_credentials

from ..auth import require_admin

logger = logging.getLogger(__name__)
review_credentials_router = APIRouter(
    prefix="/api/settings/review-credentials",
    tags=["settings"],
    dependencies=[Depends(require_admin)],
)


class ReviewCredentialIn(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True, strict=True)

    key: SecretStr = Field(repr=False)


class ReviewCredentialStatus(BaseModel):
    model_config = ConfigDict(strict=True)

    deepseek: bool
    glm: bool


class ReviewCredentialSaved(BaseModel):
    configured: Literal[True]


@review_credentials_router.get("", response_model=ReviewCredentialStatus)
async def get_review_credentials(response: Response) -> ReviewCredentialStatus:
    """查询各服务是否已配置密钥。"""
    try:
        configured = await asyncio.to_thread(review_credentials.review_key_status)
        status = ReviewCredentialStatus.model_validate(configured)
    except Exception:
        # 存取异常可能携带后端细节，日志和响应均使用固定文案。
        logger.warning("读取复核服务密钥配置状态失败")
        raise HTTPException(status_code=503, detail="暂时无法读取复核服务密钥配置") from None
    response.headers["Cache-Control"] = "no-store"
    return status


@review_credentials_router.put(
    "/{provider}",
    response_model=ReviewCredentialSaved,
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {"application/json": {"schema": ReviewCredentialIn.model_json_schema()}},
        }
    },
)
async def put_review_credential(provider: str, request: Request) -> ReviewCredentialSaved:
    """为选定的复核服务保存密钥。"""
    media_type = request.headers.get("content-type", "").partition(";")[0].strip().lower()
    if media_type != "application/json":
        raise HTTPException(status_code=415, detail="请使用 JSON 提交复核服务密钥")
    # 在路由内校验请求体，避免 FastAPI 422 明细携带原始输入。
    try:
        body = await request.json()
        if not isinstance(body, dict) or len(body) != 1:
            raise ValueError("请求须为单字段对象")
        payload = ReviewCredentialIn(key=body["key"])
    except (KeyError, ValueError):
        raise HTTPException(status_code=422, detail="复核服务密钥请求格式无效") from None
    try:
        await asyncio.to_thread(
            review_credentials.save_review_key, provider, payload.key.get_secret_value()
        )
    except ValueError:
        raise HTTPException(status_code=422, detail="复核服务或密钥格式无效") from None
    except Exception:
        logger.warning("保存复核服务密钥失败")
        raise HTTPException(status_code=503, detail="暂时无法保存复核服务密钥") from None
    return ReviewCredentialSaved(configured=True)
