"""Windows-compat PyArrowFileIO 子类 (Phase 2 S2.2 PR-A, 2026-05-15).

为什么需要这个?
==============
pyiceberg 0.11.x 在 Windows 上有路径解析 bug:

1. **裸路径 ``C:/path``**: ``urlparse`` 把 ``C`` 当 scheme → 抛 "Unrecognized
   filesystem type in URI: c"。
2. **URI 路径 ``file:///C:/path``**: ``urlparse`` 抽出 path=``/C:/path``;
   pyiceberg 把它当 Windows OS API 路径用 → WinError 123 (路径语法错误)。

本模块通过子类 ``WindowsCompatPyArrowFileIO``:

- 覆盖 ``parse_location``: 把 ``file://`` URI 的 path 部分剥掉前导 ``/``,
  把 ``C:/path`` 这种裸路径直接当 local fs path, 不走 urlparse 的 scheme
  抽取逻辑。
- Linux/macOS 上行为与父类完全一致 (path 没有 drive letter)。

使用
====
通过 ``py-io-impl`` 属性传给 SqlCatalog (catalog 工厂会自动 wire;
全限定 ``my_trader_pkg.`` 前缀 —— 单包根转正后裸名无法 import):

::

    SqlCatalog(
        "hx",
        uri=...,
        warehouse=...,
        **{"py-io-impl": "my_trader_pkg.lakehouse._windows_fileio.WindowsCompatPyArrowFileIO"},
    )
"""

from __future__ import annotations
from typing import Any

import os
import re
from urllib.parse import urlparse

from pyiceberg.io.pyarrow import PyArrowFileIO

# 例: file:///C:/Users/x -> drive='C', tail='/Users/x'
_WIN_FILE_URI_PATH = re.compile(r"^/([A-Za-z]):/(.*)$")

# 例: C:/Users/x 或 C:\Users\x
_WIN_BARE_PATH = re.compile(r"^([A-Za-z]):[/\\](.*)$")


def _is_windows() -> bool:
    return os.name == "nt"


class WindowsCompatPyArrowFileIO(PyArrowFileIO):
    """与 PyArrowFileIO 行为一致, 仅 Windows 上修 path 解析。

    Linux/macOS 上自动 fallback 到父类逻辑, 零性能差异。
    """

    @staticmethod
    def parse_location(location: str, properties: Any = None) -> tuple[str, str, str]:
        # 非 Windows 直接用父类
        if not _is_windows():
            return PyArrowFileIO.parse_location(location, properties or {})

        # Windows: 修两类问题
        # 1) file:///C:/path → 抽 path 时要剥前导 ``/`` 让它变成 C:/path
        # 2) C:/path 这种裸路径 → 不要走 urlparse, 直接当 file scheme + 本地路径
        bare = _WIN_BARE_PATH.match(location)
        if bare:
            drive, tail = bare.group(1), bare.group(2)
            return "file", "", f"{drive}:/{tail}".replace("\\", "/")

        uri = urlparse(location)
        if uri.scheme == "file":
            # uri.path 形如 "/C:/Users/..."; 剥前导 "/" → "C:/Users/..."
            m = _WIN_FILE_URI_PATH.match(uri.path)
            if m:
                drive, tail = m.group(1), m.group(2)
                return "file", uri.netloc, f"{drive}:/{tail}"
            # 否则按 Linux 风格的 file URI 处理 (e.g. file:///etc/...)
            return "file", uri.netloc, uri.path

        if not uri.scheme:
            return "file", "", os.path.abspath(location).replace("\\", "/")

        # 其他 scheme (s3 / hdfs 等) → 父类
        return PyArrowFileIO.parse_location(location, properties or {})


__all__ = ["WindowsCompatPyArrowFileIO"]
