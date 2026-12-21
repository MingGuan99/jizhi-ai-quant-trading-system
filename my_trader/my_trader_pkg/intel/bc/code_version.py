"""bc 研究链的代码版本指纹（强制重研收据与回滚留痕共用的唯一实现）。

研究链多模块联合哈希：``intel/bc/*.py`` + 批入口 ``intel/run_batch.py`` + 存储层
``intel/store.py``。原为 ``run_batch._bc_code_version``；回滚留痕（``bc.research_report``）
曾延迟导入批入口私有符号取版本，属分层倒置，故提到本中立模块，两处都从这里取。
只读源文件字节，不导入被哈希的模块、不碰状态目录。
"""

from __future__ import annotations

import hashlib
import logging
from pathlib import Path
from typing import Any

logger = logging.getLogger("intel.bc.code_version")


def bc_code_version() -> dict[str, Any]:
    """研究链代码版本：``package_root`` + ``modules_n`` + ``modules_sha256``。

    源文件不可读时记 ``unreadable``（收据照写、版本标不可读），不抛异常：取版本是旁证，
    不得因此阻断强制重研收据或回滚留痕。
    """
    root = Path(__file__).resolve().parent.parent
    files = sorted((root / "bc").glob("*.py")) + [root / "run_batch.py", root / "store.py"]
    digest = hashlib.sha256()
    unreadable = ""
    try:
        for path in files:
            digest.update(path.relative_to(root).as_posix().encode("utf-8") + b"\0")
            digest.update(path.read_bytes())
    except OSError as exc:
        logger.warning("bc 研究链代码版本取不到（记不可读）: %r", exc)
        unreadable = repr(exc)
    if unreadable:
        return {"package_root": str(root.parent), "unreadable": unreadable}
    return {
        "package_root": str(root.parent),
        "modules_n": len(files),
        "modules_sha256": digest.hexdigest(),
    }


__all__ = ["bc_code_version"]
