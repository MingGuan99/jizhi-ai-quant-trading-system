"""股票池评审密钥的共享入口。"""

from __future__ import annotations

import ctypes
import sys
from ctypes import wintypes
from dataclasses import dataclass, field
from functools import cache

from my_trader_pkg.env_utils import env_str

DEEPSEEK_KEY_ENV = "DEEPSEEK_API_KEY"
GLM_KEY_ENV = "GLM_API_KEY"
DEEPSEEK_OFFICIAL_ORIGIN = "https://api.deepseek.com"
GLM_OFFICIAL_BASE_URL = "https://open.bigmodel.cn/api/anthropic"
_KEY_ENV_NAMES = {"deepseek": DEEPSEEK_KEY_ENV, "glm": GLM_KEY_ENV}
_TARGET_PREFIX = "MynautilusTrader/Review/"
_CRED_TYPE_GENERIC = 1
_CRED_PERSIST_LOCAL_MACHINE = 2
_CRED_MAX_CREDENTIAL_BLOB_SIZE = 5 * 512
_ERROR_NOT_FOUND = 1168


class ReviewCredentialError(RuntimeError):
    """操作系统凭据存储不可用，或评审密钥读写失败。"""


@dataclass(frozen=True)
class ReviewCredential:
    key: str = field(repr=False)
    official_endpoint_only: bool = False


class _Credential(ctypes.Structure):
    # CREDENTIALW 中 Attributes 使用同宽的通用指针，无需解析其内容。
    _fields_ = [
        ("Flags", wintypes.DWORD),
        ("Type", wintypes.DWORD),
        ("TargetName", wintypes.LPWSTR),
        ("Comment", wintypes.LPWSTR),
        ("LastWritten", wintypes.FILETIME),
        ("CredentialBlobSize", wintypes.DWORD),
        ("CredentialBlob", ctypes.c_void_p),
        ("Persist", wintypes.DWORD),
        ("AttributeCount", wintypes.DWORD),
        ("Attributes", ctypes.c_void_p),
        ("TargetAlias", wintypes.LPWSTR),
        ("UserName", wintypes.LPWSTR),
    ]


_CredentialPointer = ctypes.POINTER(_Credential)


@cache
def _windows_credentials_api() -> ctypes.CDLL | None:
    """惰性加载系统接口，只缓存函数绑定。"""
    if sys.platform != "win32":
        return None
    try:
        api = ctypes.WinDLL("advapi32.dll", use_last_error=True)
        api.CredReadW.argtypes = [
            wintypes.LPCWSTR,
            wintypes.DWORD,
            wintypes.DWORD,
            ctypes.POINTER(_CredentialPointer),
        ]
        api.CredReadW.restype = wintypes.BOOL
        api.CredWriteW.argtypes = [_CredentialPointer, wintypes.DWORD]
        api.CredWriteW.restype = wintypes.BOOL
        api.CredFree.argtypes = [ctypes.c_void_p]
        api.CredFree.restype = None
    except (AttributeError, OSError):
        raise ReviewCredentialError("无法初始化 Windows 凭据管理器") from None
    return api


def _windows_error_code() -> int:
    if sys.platform == "win32":
        return ctypes.get_last_error()
    return 0


def _env_name(provider: str) -> str:
    if not isinstance(provider, str) or provider not in _KEY_ENV_NAMES:
        raise ValueError("不支持的评审密钥供应商")
    return _KEY_ENV_NAMES[provider]


def _valid_key(key: str) -> bool:
    # 两家供应商的 API 密钥使用可打印 ASCII，通过 HTTP 请求头发送。
    return 0 < len(key) <= _CRED_MAX_CREDENTIAL_BLOB_SIZE and all(
        "!" <= char <= "~" for char in key
    )


def _read_windows_key(api: ctypes.CDLL, target: str) -> str | None:
    credential = _CredentialPointer()
    if not api.CredReadW(target, _CRED_TYPE_GENERIC, 0, ctypes.byref(credential)):
        error = _windows_error_code()
        if error == _ERROR_NOT_FOUND:
            return None
        raise ReviewCredentialError(f"无法读取评审密钥（Windows 错误 {error}）")
    try:
        entry = credential.contents
        blob, size = entry.CredentialBlob, entry.CredentialBlobSize
        if not blob or not 0 < size <= _CRED_MAX_CREDENTIAL_BLOB_SIZE:
            raise ReviewCredentialError("评审密钥的存储内容无效")
        key = ctypes.string_at(blob, size).decode("ascii")
        if not _valid_key(key):
            raise ReviewCredentialError("评审密钥的存储内容无效")
        return key
    except UnicodeDecodeError:
        raise ReviewCredentialError("评审密钥的存储内容无效") from None
    finally:
        api.CredFree(credential)


def resolve_review_credential(provider: str) -> ReviewCredential:
    """同时获取本次密钥和目的地约束。凭据库保存的密钥仅可发给官方端点。"""
    env_name = _env_name(provider)
    api = _windows_credentials_api()
    if api is not None:
        key = _read_windows_key(api, f"{_TARGET_PREFIX}{provider}")
        if key is not None:
            return ReviewCredential(key, official_endpoint_only=True)
    return ReviewCredential(env_str(env_name, "").strip())


def get_review_key(provider: str) -> str:
    """获取生效密钥。发送评审请求的调用方须使用带目的地约束的解析入口。"""
    return resolve_review_credential(provider).key


def save_review_key(provider: str, key: str) -> None:
    """保存或替换当前 Windows 用户的评审密钥。"""
    _env_name(provider)
    normalized = key.strip() if isinstance(key, str) else ""
    if not _valid_key(normalized):
        raise ValueError("评审密钥须为非空、无内嵌空白的可打印 ASCII，最多 2560 字符")
    api = _windows_credentials_api()
    if api is None:
        raise ReviewCredentialError("Windows 凭据管理器不可用")
    blob = bytearray(normalized, "ascii")
    buffer = (ctypes.c_char * len(blob)).from_buffer(blob)
    credential = _Credential(
        Type=_CRED_TYPE_GENERIC,
        TargetName=f"{_TARGET_PREFIX}{provider}",
        CredentialBlobSize=len(blob),
        CredentialBlob=ctypes.addressof(buffer),
        Persist=_CRED_PERSIST_LOCAL_MACHINE,
    )
    try:
        if not api.CredWriteW(ctypes.byref(credential), 0):
            raise ReviewCredentialError(f"无法保存评审密钥（Windows 错误 {_windows_error_code()}）")
    finally:
        ctypes.memset(buffer, 0, len(blob))


def review_key_status() -> dict[str, bool]:
    """只报告每家供应商是否配置了生效密钥。读取故障交由调用方报告。"""
    return {provider: bool(get_review_key(provider)) for provider in _KEY_ENV_NAMES}
