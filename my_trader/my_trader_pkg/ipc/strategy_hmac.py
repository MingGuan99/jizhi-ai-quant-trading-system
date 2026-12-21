"""策略通道 HMAC 挑战-响应认证 mixin（信任边界专项 2026-09-15, F-2）.

从 ``strategy_server.StrategyIPCServer`` 拆出独立模块：
- 保持 strategy_server.py 低于千行棘轮线（python_large_files）；
- 与 Engine↔Web、HFT↔AI 通道认证同构：有 IPC 密钥必验（``hmac.compare_digest``
  常量时间比较）；无密钥时生产白名单 / MT_IPC_REQUIRE_HMAC 恒拒（fail-closed），
  非生产跳过。

兼容性限定：dev 兼容（零回归）仅指**完全无密钥**的非生产环境 —— 部署一旦存在
IPC 密钥（引擎自举的 ``.ipc_secret`` 或发行 launcher 注入），旧版 Worker 无法
响应 challenge 帧会被拒（fail-closed），需随新版本升级。

复现测试：``tests/audit_regression/test_audit_trust_boundary_20260915.py``（T-01）。
"""

from __future__ import annotations

import asyncio
import hmac
import logging
from typing import TYPE_CHECKING, Any

from my_trader_pkg.common.clock import clock

from . import messages
from .strategy_protocol import CMD_STRATEGY_HMAC_RESPONSE, EVT_STRATEGY_HMAC_CHALLENGE

if TYPE_CHECKING:
    from .strategy_server import _WorkerSession

logger = logging.getLogger(__name__)


class StrategyHmacMixin:
    """为 StrategyIPCServer 提供 ``_handshake_hmac`` / ``_verify_peer_hmac``."""

    async def _handshake_hmac(
        self: Any, reader: asyncio.StreamReader, session: _WorkerSession
    ) -> bool:
        """策略通道 HMAC 挑战-响应认证（首帧之后、HELLO 处理之前调用）。

        - 有 IPC 密钥: 必须通过 HMAC 验证, 否则关连接;
        - 无密钥: 生产白名单 / MT_IPC_REQUIRE_HMAC 环境恒拒 (fail-closed),
          非生产跳过 (dev 兼容, 行为与改造前一致).
        """
        secret = messages.get_ipc_secret()
        if not secret:
            from my_trader_pkg.configs import get_config

            if messages.require_hmac_when_no_secret(get_config().get_str("env.name", "")):
                logger.error(
                    "[strategy_ipc] 生产/强制 HMAC 环境缺 IPC 密钥 "
                    "(MT_IPC_SECRET / .ipc_secret)，拒绝连接 worker=%s",
                    session.worker_id,
                )
                return False
            return True
        return await self._verify_peer_hmac(reader, session, secret)

    async def _verify_peer_hmac(
        self: Any, reader: asyncio.StreamReader, session: _WorkerSession, secret: str
    ) -> bool:
        """发送 challenge、校验响应（hmac.compare_digest 常量时间比较）。

        传输层失败（超时/EOF/协议错位/摘要不匹配）统一走单出口返回 False,
        由 _handle_client 的 finally 拆除 session。
        """
        challenge = messages.generate_challenge()
        self._enqueue_to_session_raw(
            session,
            messages.encode_frame(
                messages.create_message(EVT_STRATEGY_HMAC_CHALLENGE, {"challenge": challenge})
            ),
        )
        resp, err = await self._read_hmac_response(reader)
        if err is not None:
            logger.warning(
                "[strategy_ipc] HMAC 认证失败 worker=%s: %s，关闭连接", session.worker_id, err
            )
            return False
        if resp is None:
            logger.warning("[strategy_ipc] HMAC 认证 EOF worker=%s，关闭连接", session.worker_id)
            return False
        if str(resp.get("type", "")) != CMD_STRATEGY_HMAC_RESPONSE:
            logger.warning(
                "[strategy_ipc] HMAC 认证协议错位 (type=%r) worker=%s，关闭连接",
                resp.get("type"),
                session.worker_id,
            )
            return False
        resp_payload = resp.get("payload") or {}
        if not isinstance(resp_payload, dict):
            resp_payload = {}
        given = str(resp_payload.get("hmac", ""))
        if not hmac.compare_digest(given, messages.compute_ipc_hmac(secret, challenge)):
            logger.warning("[strategy_ipc] HMAC 认证不匹配 worker=%s，关闭连接", session.worker_id)
            return False
        session.last_recv_monotonic = clock.monotonic_sec()
        return True

    @staticmethod
    async def _read_hmac_response(
        reader: asyncio.StreamReader,
    ) -> tuple[dict[str, Any] | None, str | None]:
        """读取 HMAC 响应帧, 返回 ``(resp, err)``; err 非空表示传输层失败。"""
        resp: dict[str, Any] | None = None
        err: str | None = None
        try:
            resp = await asyncio.wait_for(messages.read_frame(reader), timeout=5.0)
        except TimeoutError:
            err = "响应超时"
        except (ValueError, asyncio.IncompleteReadError, ConnectionError, OSError) as e:
            err = f"响应读取失败 {e}"
        return resp, err
