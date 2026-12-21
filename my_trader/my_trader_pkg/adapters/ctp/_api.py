"""CTP API 后端选择(M1).

两个 pip 包提供**同名模块/类**但**协议不同**:

- ``openctp-ctp`` —— 官方 CTP API,连真实经纪商柜台 / SimNow;
- ``openctp-tts`` —— openctp TTS 仿真专用。

连 openctp TTS 必须用 ``openctp-tts``;用 ``openctp-ctp`` 连 TTS 会在握手期被秒断
(``OnFrontDisconnected`` reason 4097,``OnFrontConnected`` 不触发)。反之连真实柜台
/SimNow 用 ``openctp-ctp``。

由环境变量 ``CTP_API_BACKEND`` 选择:``"tts"`` → ``openctp_tts``;否则(默认)→
``openctp_ctp``。§11 审计 P2-6:**显式指定**后端而该包未装时**直接 raise**(不回退到协议
不兼容的另一个 —— 用 openctp-ctp 连 TTS 会握手期 reason=4097 秒断,静默回退会把"装错包"
掩盖成"连接超时");仅**未指定**(默认)时才回退("装了哪个用哪个")。``tapi`` / ``mapi``
为 None 表示两个后端都没装(最小环境)。
"""

from __future__ import annotations

import importlib
import logging
import os
from typing import Any

logger = logging.getLogger(__name__)

BACKEND_ENV = "CTP_API_BACKEND"


def _resolve_backend() -> tuple[Any, Any, str | None]:
    raw = os.environ.get(BACKEND_ENV)
    pref = (raw or "ctp").strip().lower()
    primary = "openctp_tts" if pref == "tts" else "openctp_ctp"
    fallback = "openctp_ctp" if primary == "openctp_tts" else "openctp_tts"
    # 用户是否**显式**指定后端(空串视作未指定)。
    explicit = bool(raw and raw.strip())
    try:
        t = importlib.import_module(f"{primary}.thosttraderapi")
        m = importlib.import_module(f"{primary}.thostmduserapi")
        return t, m, primary
    except ImportError:
        logger.debug("默认 CTP 后端 %s 不可用，尝试回退 %s", primary, fallback, exc_info=True)
        pass
    if explicit:
        # §11 审计 P2-6:显式指定后端却未装 → 直接 raise,绝不回退到协议不兼容后端
        # (openctp-ctp 连 TTS 会 reason=4097 秒断,静默回退把"装错包"掩盖成"连接超时")。
        raise ImportError(
            f"CTP_API_BACKEND={pref!r} 指定的后端 {primary} 未安装。"
            f"连 TTS 必须装 openctp-tts(仅装 openctp-ctp 连 TTS 会握手期 reason=4097 秒断);"
            f'连真实柜台/SimNow 装 openctp-ctp。请 uv pip install ".[ctp]" 或安装对应包。'
        )
    # 未显式指定(默认 ctp)且 primary 不可用 → 回退另一后端(装了哪个用哪个)。
    try:
        t = importlib.import_module(f"{fallback}.thosttraderapi")
        m = importlib.import_module(f"{fallback}.thostmduserapi")
        logger.warning(
            "CTP API 未指定后端、默认 %s 不可用,回退到 %s(装了哪个用哪个)", primary, fallback
        )
        return t, m, fallback
    except ImportError:
        return None, None, None


tapi, mapi, ACTIVE_BACKEND = _resolve_backend()
HAS_API: bool = tapi is not None


__all__ = ["ACTIVE_BACKEND", "BACKEND_ENV", "HAS_API", "mapi", "tapi"]
