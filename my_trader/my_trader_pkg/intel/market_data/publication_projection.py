"""行情发布收据与消费侧共享的只读降级契约。"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any


#: 降级契约字段（``executable_set`` 之外的读侧子集；见 :func:`publication_degradation`）。
_DEGRADATION_KEYS = ("degraded", "degraded_batches", "blocked_batches", "excluded_inputs")


def publication_state(publication_metadata: Mapping[str, Any] | None) -> dict[str, Any]:
    """把发布元数据收敛成回执/心跳可直接判读的降级契约。

    **降级判据只有两条**：发布方显式声明 ``degraded``，或 ``excluded_inputs`` 非空
    （有输入被判无效而剔除）。``blocked_batches`` / ``degraded_batches`` 只是
    「这份包能跑哪些泳道」的信息面，**不得**参与 ``degraded`` 判定：

    分批采集的包天然只会声明部分可选输入（如某日没采 ``sector_members``），
    于是 ``mt_scan`` 等泳道一直不可执行 —— 那是正常的分档，不是缩水。把它们
    也算降级会让**每一个正常包**都判降级，批心跳天天报「行情包降级发布」，
    把真告警淹掉（2026-11-16 回归：``test_valid_display_only_dataset_remains_in_pack``）。

    该判据只说明「这份包是否缩水」，不构成「缩水可以照发」的许可：
    ``publication.commit_pack_publication`` 的同日防缩水闸只放行能被
    ``excluded_inputs`` 逐项归因的丢失（丢失的材料名全部记名，且丢失泳道本次
    新缺的 required 输入也全部记名）；未被记名的静默丢失、泳道减少与观察时点
    前移仍按原合同拒绝。

    本函数不改变 PASS/rc=0 的可用性，也不改写调用方给出的业务身份字段。
    ``missing_required_datasets`` / ``supplement_merge`` 是「补件已捕获但未合入」的
    可见面，同样**不**参与 ``degraded`` 判定：它们只在确实有封存补件可用、却没有进入
    本包时出现，不是缩水证据。
    """
    source = dict(publication_metadata or {})
    executable = source.get("executable_set")
    executable_set = (
        [str(item) for item in executable] if isinstance(executable, (list, tuple)) else []
    )
    blocked_raw = source.get("blocked_batches")
    blocked_batches = dict(blocked_raw) if isinstance(blocked_raw, Mapping) else {}
    excluded_raw = source.get("excluded_inputs")
    excluded_inputs = dict(excluded_raw) if isinstance(excluded_raw, Mapping) else {}
    declared_raw = source.get("degraded_batches")
    declared_batches = (
        [str(item) for item in declared_raw] if isinstance(declared_raw, (list, tuple, set)) else []
    )
    degraded_batches = sorted(set(blocked_batches) | set(declared_batches))
    missing_raw = source.get("missing_required_datasets")
    missing_required = (
        sorted({str(item) for item in missing_raw})
        if isinstance(missing_raw, (list, tuple, set))
        else []
    )
    supplement_raw = source.get("supplement_merge")
    merge = dict(supplement_raw) if isinstance(supplement_raw, Mapping) else None
    # 基础设施错误（OSError 家族）与业务拒绝的分流字段：只透传、不参与 degraded
    # 判定（判据仍只有「显式声明 or excluded_inputs 非空」）。失败记录经本函数
    # 归一后仍能读出 errno/路径/最多路径长度，而不是只剩一句「缺少输入」。
    error_kind = source.get("error_kind")
    infra_raw = source.get("infra_error")
    infra = dict(infra_raw) if isinstance(infra_raw, Mapping) else None
    return {
        "executable_set": executable_set,
        "degraded": bool(source.get("degraded")) or bool(excluded_inputs),
        "degraded_batches": degraded_batches,
        "blocked_batches": blocked_batches,
        "excluded_inputs": excluded_inputs,
        # 「补件已捕获但未合入」的唯一可见面：只列被阻断泳道要求、且封存补件已持有的
        # required 输入。正常分批包的天然缺项（可选/未采集）不进这里，避免天天误报。
        "missing_required_datasets": missing_required,
        **({"supplement_merge": merge} if merge is not None else {}),
        **({"error_kind": str(error_kind)} if error_kind else {}),
        **({"infra_error": infra} if infra is not None else {}),
    }


def publication_degradation(publication: Mapping[str, Any] | None) -> dict[str, Any]:
    """:func:`publication_state` 的降级子集（**不含** ``executable_set``）。

    调度侧（``caller.resolve_scheduled_input``）返回的 ``executable_set`` 是
    「本次调用被授权的单批」，不能被包级可执行集合覆盖，故此处只透传降级面；
    判据仍由 :func:`publication_state` 唯一提供，禁止第二份实现。
    """
    state = publication_state(publication)
    return {key: state[key] for key in _DEGRADATION_KEYS}
