"""产品版本的唯一运行时解析实现（跨进程单一权威读取）。

登记：`.trae/rules/authority_sources.md`「产品版本号」行。

## 为什么需要这个模块

「读产品版本」此前有**三份同语义的独立实现**，各自复制了一段
``tomllib.load(pyproject.toml)["project"]["version"]`` + 失败回落：

- ``web_monitor/app.py::_resolve_product_version``（R10-D-4 引入）；
- ``web_monitor/__init__.py::_resolve_product_version``（同批，为避开包内循环导入
  又抄了一份，注释自述「两处必须同步修改」—— 那正是双实现的典型征兆）；
- 以及 ``my_trader_pkg/run_xtquant_launcher.py`` 里的**第四处**：启动 banner
  直接硬编码 ``v0.1.0``（与 R10-D-4 修掉的 ``app.py`` 硬编码同型缺陷），
  版本一升级就与「关于」面板、MSI 版本、Sentry release 自相矛盾。

本模块把「读权威」收敛成**一份实现**，三处消费方全部委托。版本**权威本身**仍是
``pyproject.toml`` 的 ``project.version`` —— 本模块只读，不定义第二个权威。
配套的**写入面**是 ``scripts/set_product_version.py``（出包链 ``-Version`` 的实现，
覆盖六处机械副本）。

## 契约

- 权威文件 = ``pyproject.toml``，相对包根 ``my_trader/``。发行树内为
  ``resources/app/pyproject.toml``，已由 ``tauri.conf.json`` 的 ``resources`` glob
  随包分发（``stage_windows_release_tree.py`` 亦单独拷贝该文件）。
- 解析失败**必须留痕**：WARNING 且消息含「版本解析失败」，再回落
  :data:`FALLBACK_VERSION`。静默回落会让版本面异常毫无痕迹（F-F-03 清偿，2026-09-22）。
- **不阻断启动**：版本不可读属可恢复的观测面缺陷，不该让终端起不来。
"""

from __future__ import annotations

import logging
import tomllib
from pathlib import Path

logger = logging.getLogger(__name__)

#: 解析失败时的回落值。刻意**不是**合法 ``X.Y.Z`` —— 让「没读到权威」一眼可辨，
#: 而不是伪装成一个看起来正常的版本号。
FALLBACK_VERSION = "0.0.0+unknown"

#: 权威文件相对路径（相对包根 ``my_trader/``）。
AUTHORITY_RELPATH = "pyproject.toml"


def authority_path() -> Path:
    """权威文件绝对路径。

    本模块位于 ``<包根>/my_trader_pkg/common/product_version.py``，
    故 ``parents[2]`` 即包根（``my_trader/``）。
    """
    return Path(__file__).resolve().parents[2] / AUTHORITY_RELPATH


def resolve_product_version() -> str:
    """读产品版本权威（``pyproject.toml`` 的 ``project.version``）。

    任何失败（文件缺失 / TOML 损坏 / 键缺失）都留 WARNING 后回落
    :data:`FALLBACK_VERSION`，**不抛异常**（见模块 docstring 的契约段）。
    """
    try:
        raw = authority_path().read_bytes().decode("utf-8-sig")
        return str(tomllib.loads(raw)["project"]["version"])
    except Exception:
        logger.warning(
            "版本解析失败，回落 %s（发行树缺 pyproject.toml？）",
            FALLBACK_VERSION,
            exc_info=True,
        )
        return FALLBACK_VERSION
