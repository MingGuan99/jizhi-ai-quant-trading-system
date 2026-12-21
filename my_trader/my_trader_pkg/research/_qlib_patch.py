"""Qlib 最小依赖补丁：为 ``qlib.workflow.expm`` 提供 mlflow 存根.

pyqlib 官方包硬编码 ``import mlflow`` 为必选依赖，实际路径：
``qlib.init() → config.C.register() → workflow.__init__ → expm.ExpManager → import mlflow``

本项目只用 Qlib 的 D.features / Alpha158 / DatasetH，不需要 MLflow 实验管理.
此补丁通过 ``sys.meta_path`` 注入一个自动发现器，任何 ``mlflow.*`` 子模块导入
都会返回存根模块，所有缺失属性自动生成哑值，从而绕开 84+ 个重型包.

用法：在首次 ``import qlib`` 之前执行 ``from research._qlib_patch import activate; activate()``.
"""

from __future__ import annotations

import sys
from importlib.util import find_spec as _find_spec
from types import ModuleType
from typing import Any, Literal


class _StubModule(ModuleType):
    """存根模块：任何缺失属性自动返回哑类型/函数.

    对以大写字母开头的名字返回空类型（模拟类），
    对其他名字返回新的 _StubModule（模拟子模块）.
    """

    def __init__(self, name: str) -> None:
        super().__init__(name)
        self.__path__: list[str] = []

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_") and name != "__path__":
            raise AttributeError(name)
        val: Any
        if name[0].isupper():
            val = type(name, (), {})
        else:
            val = _StubModule(f"{self.__name__}.{name}")
            sys.modules[val.__name__] = val
        setattr(self, name, val)
        return val


class _MlflowStubFinder:
    """Meta path finder：任何 ``mlflow.*`` 导入都返回存根模块."""

    def find_spec(self: Any, fullname: str, path: Any = None, target: Any = None) -> Any:
        if fullname == "mlflow" or fullname.startswith("mlflow."):
            from importlib.machinery import ModuleSpec

            # self 同时充当 loader（鸭子类型: 实现了 create_module/exec_module），
            # mypy 无法识别非 importlib.abc.Loader 子类的 loader。
            spec = ModuleSpec(fullname, self)
            if fullname.count(".") <= 1:
                spec.submodule_search_locations = []
            return spec
        return None

    def create_module(self: Any, spec: Any) -> Any:
        if spec.name in sys.modules:
            return sys.modules[spec.name]
        m = _StubModule(spec.name)
        sys.modules[spec.name] = m
        return m

    def exec_module(self: Any, module: Any) -> None:
        if module.__name__ == "mlflow":
            module.__version__ = "0.0.0-stub"
            # 预注册常用子模块（避免 __getattr__ 延迟生成时路径错乱）
            for _sub in (
                "mlflow.exceptions",
                "mlflow.entities",
                "mlflow.tracking",
                "mlflow.projects",
                "mlflow.store",
                "mlflow.utils",
                "mlflow.models",
                "mlflow.pyfunc",
            ):
                if _sub not in sys.modules:
                    m = _StubModule(_sub)
                    sys.modules[_sub] = m
            # mlflow.exceptions 特殊属性 —— recorder.py 需精确匹配
            _exc: Any = sys.modules["mlflow.exceptions"]
            _exc.MlflowException = Exception
            import http

            _exc.RESOURCE_ALREADY_EXISTS = http.HTTPStatus.CONFLICT
            _exc.ErrorCode = type(
                "ErrorCode", (), {"INVALID_PARAMETER_VALUE": "INVALID_PARAMETER_VALUE"}
            )()
            # mlflow.entities
            _ent: Any = sys.modules["mlflow.entities"]
            _ent.ViewType = type("ViewType", (), {"ACTIVE_ONLY": 1, "DELETED_ONLY": 2, "ALL": 3})
            # 根模块常用 API
            module.MlflowClient = type("MlflowClient", (), {})

            # N-042 (2026-08-16): ActiveRun 原为裸 type, 不支持 with 协议 →
            # qlib_baseline 的 `with mlflow.start_run(...)` 永远 TypeError,
            # 宣称的 MLflow 记录从不发生. 补 __enter__/__exit__ (真 no-op).
            class _ActiveRunStub:
                def __enter__(self) -> _ActiveRunStub:
                    return self

                def __exit__(self, *exc: object) -> Literal[False]:
                    return False

            module.ActiveRun = _ActiveRunStub
            module.create_experiment = lambda *a, **kw: "0"
            module.set_experiment = lambda *a, **kw: None
            module.start_run = lambda *a, **kw: _ActiveRunStub()
            module.active_run = lambda *a, **kw: None
            module.end_run = lambda *a, **kw: None
            module.set_tracking_uri = lambda *a, **kw: None
            module.search_runs = lambda *a, **kw: []
            module.get_artifact_uri = lambda *a, **kw: ""
            module.get_experiment_by_name = lambda *a, **kw: None
            module.log_param = lambda *a, **kw: None
            module.log_metric = lambda *a, **kw: None
            module.log_params = lambda *a, **kw: None
            module.log_metrics = lambda *a, **kw: None
            module.log_artifact = lambda *a, **kw: None
            module.log_artifacts = lambda *a, **kw: None
            module.log_dict = lambda *a, **kw: None
            module.log_text = lambda *a, **kw: None
            module.set_tag = lambda *a, **kw: None
            module.set_tags = lambda *a, **kw: None
            # mlflow.tracking
            _trk: Any = sys.modules["mlflow.tracking"]
            _trk.MlflowClient = module.MlflowClient


_FINDER = _MlflowStubFinder()


def activate() -> None:
    if any(isinstance(f, _MlflowStubFinder) for f in sys.meta_path):
        return
    # N-049 (2026-08-16): 真 mlflow 可导入时不装存根 —— 原无条件插入
    # sys.meta_path[0], 会劫持整个进程后续所有 mlflow import (即使真包已装).
    # find_spec 探测不产生 import 副作用, 也无需绑定名.
    if _find_spec("mlflow") is not None:
        return
    sys.meta_path.insert(0, _FINDER)


__all__ = ["activate"]
