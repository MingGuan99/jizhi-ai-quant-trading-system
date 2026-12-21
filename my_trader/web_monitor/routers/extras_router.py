"""extras_router 载体 —— extras 拆分子模块与薄壳共用的 APIRouter 实例.

P2-17 extras.py 拆分第二批第一刀（2026-10-24）: ``extras.py`` 由单文件拆为薄壳 +
``extras_deploy`` 等子模块. 为免子模块模块级回环导入壳, ``extras_router`` 对象唯一在
本载体定义（原 ``extras.py`` L121 逐字平移）, 壳与子模块均从本载体导入 —— 同一
APIRouter 实例, ``app.include_router(extras_router)`` 注册面与
``extras.extras_router`` 内省面不变.
"""

from __future__ import annotations

from fastapi import APIRouter

extras_router = APIRouter(tags=["extras"])
