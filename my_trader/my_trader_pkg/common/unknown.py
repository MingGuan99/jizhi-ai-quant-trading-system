"""三态读值权威 —— 确定值 / 确定空 / 未知（UNKNOWN）。

背景（2026-09-15 类型层三态收敛，第一批）
----------------------------------------
全仓约 350 处 ``except ...: pass/continue`` 与 ``except ...: return 0/{}/[]/None``
把「读取失败 / 数据不可知」静默折叠成确定空值继续传播（fail-open 长尾）。
已修的 15 处高危（risk 三连 / 紧急平仓 / kg）各自为政：

  - EPG ``LedgerReadError`` / NEG ``LedgerEnumerationError`` —— 异常上抛形态
  - IR ``_compute_position_mv_unlocked -> float | None`` —— None 语义形态
    （债-11，2026-09-14）

本模块把这些局部约定收敛成**共享类型权威**：读接口返回
``T | Unknown``，使「未知被当空用」在三层可检出：

  1. 类型层：mypy 对 ``int | Unknown`` 返回值的不处理消费点报错
  2. 运行时哨兵：``UNKNOWN`` 参与布尔判断 / 算术运算立即 ``TypeError``
     （fail-noisy，禁止静默折叠）
  3. 棘轮层：``scan_code_debt.py`` 的 ``fail_open_returns`` 池计量
     「except 后 return 确定空值」站点数，只减不增

三态语义（None 保留给「确定不存在」，与债-11 ``float | None`` 先例对齐）
--------------------------------------------------------------------
  - **确定值**: ``42`` / ``0.0`` / ``{}`` —— 数据源已确认的值
    （``0.0`` = 确认真仓市值为零，如真空仓）
  - **确定空**: ``None`` / 空容器 —— 数据源确认「无该键 / 无记录」
  - **未知**:   ``UNKNOWN`` / ``Unknown("原因")`` —— 读取失败 / 超时 /
    数据不可知；**禁止折叠为确定值**

消费纪律（二分，见交接 SPEC）
----------------------------
  - **guard 类**（下单 / 风控路径）: ``is_unknown(v) → 拒单``
    （fail-closed，同 EPG / NEG / 债-11 语义；产出的判定仍走
    ``common/guard_result.py`` 权威 —— Unknown 是数据层，GuardResult
    是判定层，互补不重复）
  - **展示类**（UI / 日志 / 导出）: ``display(v)`` 占位 ``"--"``，
    禁止显示 ``0``

使用方式::

    from my_trader_pkg.common.unknown import UNKNOWN, Unknown, is_unknown

    def get_position(iid: str) -> int | Unknown:
        try:
            ...
        except LedgerError as e:
            return Unknown(f"ledger read failed: {e}")

    qty = get_position("600000.SH")
    if is_unknown(qty):
        return GuardResult.deny("持仓读值未知，拒单")
    assert isinstance(qty, int)  # TypeGuard 后类型收窄
"""

from __future__ import annotations

from typing import Any, TypeIs


class Unknown:
    """读值未知 sentinel —— 读接口「数据不可知」的三态第三值。

    - 单例 ``UNKNOWN`` 供无上下文场景；带原因用 ``Unknown("原因")``
      （``is_unknown`` 按 ``isinstance`` 判，不依赖单例身份）
    - 布尔化 / 算术 / 比较排序一律 ``TypeError`` —— 强制消费方显式
      ``is_unknown()`` 分派，把 fail-open 变 fail-noisy
    - 可序列化边界（json 等）由消费方先 ``display()`` / ``unwrap`` 处理，
      直透会在序列化处炸（同样 fail-noisy，符合预期）
    """

    __slots__ = ("reason",)

    def __init__(self, reason: str = "") -> None:
        self.reason = reason

    def __repr__(self) -> str:
        return f"UNKNOWN({self.reason})" if self.reason else "UNKNOWN"

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Unknown):
            return self.reason == other.reason
        # 与任何确定值比较 → False（未知不等于任何确定值，包括 None/0）
        return False

    def __ne__(self, other: object) -> bool:
        return not self.__eq__(other)

    def __hash__(self) -> int:
        return hash(("Unknown", self.reason))

    def __bool__(self) -> bool:
        raise TypeError(
            "Unknown 不可布尔化 —— 用 is_unknown() 显式分派，"
            "禁止把「读值未知」折叠成 False/空值继续传播"
        )

    def __lt__(self, other: object) -> bool:
        raise TypeError("Unknown 不可排序 —— 用 is_unknown() 显式分派")

    def __add__(self, other: Any) -> Any:
        raise TypeError("Unknown 不可参与算术 —— 用 is_unknown() 显式分派")

    __radd__ = __add__
    __sub__ = __add__
    __rsub__ = __add__
    __mul__ = __add__
    __rmul__ = __add__
    __truediv__ = __add__
    __rtruediv__ = __add__


#: 全局单例：无上下文的「未知」（需要失败原因时用 ``Unknown("原因")`` 新实例）
UNKNOWN = Unknown()


def is_unknown(value: object) -> TypeIs[Unknown]:
    """判定读值是否「未知」（``isinstance`` 判，不依赖单例身份）。

    ``TypeIs``（而非 TypeGuard）: 双向收窄 —— True 分支收窄为 ``Unknown``,
    False/早返回分支收窄回确定值类型, mypy 对 ``is_unknown(x)`` 早返回后的
    ``x + 1`` 等算术放行、对漏检的 UNKNOWN 混入聚合运算报错。
    """
    return isinstance(value, Unknown)


def display(value: object, placeholder: str = "--") -> str:
    """展示类消费入口：未知 → 占位符，确定值 → ``str()``。

    禁止展示层直接 ``str(UNKNOWN)`` 或隐式 ``f"{v}"``（会打出 ``UNKNOWN``，
    用户无从分辨是数据缺失还是数值）；统一走本入口落占位符。
    """
    if is_unknown(value):
        return placeholder
    return str(value)


def strict_bool_or_none(value: object) -> bool | None:
    """外部布尔位的严格读取：只认真 ``bool``，其余（字符串、数字、缺失）一律 ``None``。

    ``bool("false")`` 为真、缺失被强转成 False 都会把「未知」读成确定结论；
    可序列化边界（JSON 响应）用 ``None`` 表示未知，消费方须显式分派。
    """
    return value if isinstance(value, bool) else None
