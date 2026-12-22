"""Decode bytes returned by Windows system tools."""

from __future__ import annotations

import locale
import logging
import sys

_LOG = logging.getLogger(__name__)

#: cp1252 等单字节码页把 GBK 字节「成功」解成 U+0080-U+00FF 的乱码字符集。
_LATIN1_SUPPLEMENT = range(0x0080, 0x0100)
#: 真 GBK 中文落在 CJK 统一表意文字基本区。
_CJK = range(0x4E00, 0xA000)
#: win32 的 ANSI 回退编码（= ACP，不受 PYTHONUTF8 影响）；单测可替换以覆盖目标码页形态。
_WINDOWS_ANSI_CODEC = "mbcs"


def _count_latin1_supplement(text: str) -> int:
    return sum(1 for char in text if ord(char) in _LATIN1_SUPPLEMENT)


def _count_cjk(text: str) -> int:
    return sum(1 for char in text if ord(char) in _CJK)


def _prefer_gb18030(ansi_text: str, gb18030_text: str) -> bool:
    """按内容判别是否为 GBK 输出。

    ACP=1252（以及同类单字节码页）下 GBK 字节会被 mbcs **严格解码成功**成
    U+0080-U+00FF 乱码，0 处 U+FFFD，静默错值；而真 GBK 中文字节几乎不可能是
    合法 UTF-8，用 gb18030 解则落 CJK。故仅当 mbcs 结果含 >=2 个
    U+0080-U+00FF 字符且 gb18030 结果含 >=1 个 CJK 时判为 GBK，避免把
    cp1252 正常西文（如 "Café"）误判。
    """
    return _count_latin1_supplement(ansi_text) >= 2 and _count_cjk(gb18030_text) >= 1


def _decode_strict(raw: bytes, codec: str) -> str | None:
    try:
        return raw.decode(codec)
    except (LookupError, UnicodeDecodeError):
        _LOG.debug("候选编码 %s 解码失败，继续尝试下一个", codec, exc_info=True)
        return None


def _decode_windows_ansi(raw: bytes) -> str:
    """win32 的 ANSI 回退：mbcs 与 gb18030 并试，按内容判别选真值。"""
    ansi_text = _decode_strict(raw, _WINDOWS_ANSI_CODEC)
    gb18030_text = _decode_strict(raw, "gb18030")
    if ansi_text is None:
        if gb18030_text is not None:
            _LOG.debug("ANSI 码页严格解码失败，采用 gb18030 结果")
            return gb18030_text
        _LOG.warning(
            "ANSI 码页与 gb18030 均无法严格解码，以 errors=replace 兜底（可能产生 U+FFFD）"
        )
        return raw.decode(_WINDOWS_ANSI_CODEC, errors="replace")
    if gb18030_text is not None and _prefer_gb18030(ansi_text, gb18030_text):
        _LOG.debug("ANSI 码页结果为单字节乱码、gb18030 结果含 CJK，判定为 GBK 输出")
        return gb18030_text
    return ansi_text


def _decode_locale_fallback(raw: bytes) -> str:
    preferred = locale.getpreferredencoding(False)
    candidates = [preferred]
    if preferred.replace("-", "").lower() in {"utf8", "utf"}:
        candidates.append("gb18030")
    for codec in candidates:
        text = _decode_strict(raw, codec)
        if text is not None:
            return text
    _LOG.warning(
        "候选编码 %s 均无法严格解码，最后一次以 errors=replace 兜底（可能产生 U+FFFD）",
        candidates,
    )
    return raw.decode(candidates[-1], errors="replace")


def decode_os_output(raw: bytes) -> str:
    """Decode UTF-8 first, then the platform ANSI code page.

    Windows 上 UTF-8 严格解码失败后，mbcs（= ACP）与 gb18030 并试并按内容判别：
    ACP=1252 会把 GBK 字节静默解成乱码（0 处替换字符），此时以真 CJK 结果为准；
    其余情形保持 mbcs，避免把 ANSI 单字节西文误判为 GBK。
    """

    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        _LOG.debug("UTF-8 严格解码失败，回退平台 ANSI 码页", exc_info=True)
    if sys.platform == "win32":
        return _decode_windows_ansi(raw)
    return _decode_locale_fallback(raw)


__all__ = ["decode_os_output"]
