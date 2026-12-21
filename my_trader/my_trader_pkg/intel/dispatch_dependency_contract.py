"""派发就绪对 afterclose 依赖的分支表（冰川池审计 A-06）。

``configs/scheduled_tasks.toml`` 里 bc_scan / bc_scan_retry 声明 ``depends_on`` 含
``mynautilustrader_intel_afterclose``，而 ``project_dispatch_evidence.readiness`` 对 bc_scan
从不核 afterclose：声明与实现不一致，被杀到一半的 afterclose 也照常放行（12-02 现场）。

本表让两者一致且可机械核对：

- ``business_inputs``：就绪分支直接核该依赖产出的真实物料（st_scan 由 ``_st_inputs`` 读当日
  与前一交易日涨停池文档并跑 ``scan_input_readiness``）。
- ``soft``：清单 ``soft_depends_on`` 显式声明软依赖，值写明真正需要的物料。bc_scan 只需要
  afterclose 产出的**涨停池**（``zt_pool``）；不核 afterclose 账本或心跳，涨停池缺失时扫描
  照常发布并记 ``transient_upstream`` 降级，由重试槽按 A-05 合同重跑。涨停池「健康行就绪
  或 16:50 兜底」的派发判据由 B-02 第 4 步统一实现，本表不另造第二份判据。

不在表内的消费者对 afterclose 没有已核合同，派发一律阻断（保持原 fail-closed）。
``depends_on`` 本身不改：它仍是补跑排序与根因链的等待边。
"""

from __future__ import annotations

from typing import Any, Mapping

AFTERCLOSE_TASK = "mynautilustrader_intel_afterclose"
#: 消费者批 → afterclose 依赖的核验方式（重试槽按其主批名归一后查表）。
AFTERCLOSE_READINESS: Mapping[str, str] = {"st_scan": "business_inputs", "bc_scan": "soft"}
#: 软依赖声明里允许写的「真正需要的物料」。
AFTERCLOSE_SOFT_MATERIALS = frozenset({"zt_pool"})


def soft_dependencies(runtime: Mapping[str, Any]) -> Mapping[str, Any]:
    """清单 ``soft_depends_on``（依赖任务名 → 所需物料）；缺省为空，形状非法按空处理。"""
    declared = runtime.get("soft_depends_on")
    return declared if isinstance(declared, Mapping) else {}


def afterclose_contract_holds(batch: str, runtime: Mapping[str, Any]) -> bool:
    """该消费者对 afterclose 依赖是否有已核合同；``False`` 即派发阻断。

    ``soft`` 档还要求清单真的声明了软依赖且物料受控，否则同样阻断——清单删掉声明而代码
    仍放行，会重新回到「声明硬依赖、实现不核」的不一致。
    """
    kind = AFTERCLOSE_READINESS.get(batch)
    if kind == "business_inputs":
        return True
    if kind == "soft":
        return soft_dependencies(runtime).get(AFTERCLOSE_TASK) in AFTERCLOSE_SOFT_MATERIALS
    return False


__all__ = [
    "AFTERCLOSE_READINESS",
    "AFTERCLOSE_SOFT_MATERIALS",
    "AFTERCLOSE_TASK",
    "afterclose_contract_holds",
    "soft_dependencies",
]
