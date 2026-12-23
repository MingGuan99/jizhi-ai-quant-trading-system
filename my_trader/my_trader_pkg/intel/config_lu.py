"""打板泳道（lu）产物目录（自 ``intel/config.py`` 拆出，2026-12-20）。

``config.py`` 已达大文件阈值；``IntelConfig`` 继承本混入取得 ``lu_dir``（SPEC 20261218 §7.2：
``IntelConfig.lu_dir`` = ``data/intel/lu_pools``），调用方写法与其他泳道目录一致。
本模块只依赖 ``data_dir`` 字段，不导入泳道包。
"""

from __future__ import annotations

from pathlib import Path


class IntelLuDirMixin:
    """为 ``IntelConfig`` 提供打板泳道目录；``data_dir`` 由数据类字段提供。"""

    data_dir: Path

    @property
    def lu_dir(self) -> Path:
        """打板泳道产物目录（初筛池日文件 ``lu_b{n}_scan_YYYYMMDD.json`` 与同日归档）。"""
        return self.data_dir / "lu_pools"


__all__ = ["IntelLuDirMixin"]
