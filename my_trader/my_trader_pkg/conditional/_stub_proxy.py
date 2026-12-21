"""向后兼容 stub 的转发代理基类。

条件单引擎迁入 ``conditional`` 包后，``adapters.huaxin.conditional_*`` 保留为
向后兼容 stub。普通 import 路径已在 stub 内把 ``sys.modules`` 别名到真实模块；
但按文件直载 stub 的旧测试会持有 stub 模块对象本身，对其属性打桩无法命中真实
模块全局。本代理把 stub 对象的属性读写转发到真实模块，两种加载路径行为一致。
"""

from __future__ import annotations
from typing import Any

import types


class ForwardingModule(types.ModuleType):
    """模块级属性读写转发到 ``self._real`` 的 ModuleType 子类。"""

    def __getattr__(self: Any, name: str) -> None:
        return getattr(self._real, name)

    def __setattr__(self: Any, name: str, value: Any) -> None:
        if name.startswith("__") and name.endswith("__"):
            object.__setattr__(self, name, value)
        else:
            setattr(self._real, name, value)

    def __delattr__(self, name: str) -> None:
        delattr(self._real, name)
