"""批入口行情输入参数的只读兼容解析。

P2 将三批的 ``daily_market_input`` 迁移为统一的 ``market_input``。迁移窗内
只能在一个地方解析旧参数，并且旧参数只能被读取，不能被重新写入收据或作为
第二条候选链。该模块不读取文件、不选择 provider，调用方仍须把返回的引用交给
对应的 ``MarketInputPack``/provider 读取器。
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Literal


MARKET_INPUT_KEY: Literal["market_input"] = "market_input"
LEGACY_MARKET_INPUT_KEY: Literal["daily_market_input"] = "daily_market_input"
_SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")


class MarketInputArgumentError(ValueError):
    """行情输入参数不满足成对、单一来源合同。"""


@dataclass(frozen=True, slots=True)
class MarketInputReference:
    """单一行情输入引用。

    ``source_key`` 只用于迁移期审计；消费者应始终使用 ``canonical_key``，避免
    在同一收据中同时产生新旧键。
    """

    path: str
    sha256: str
    source_key: Literal["market_input", "daily_market_input"]

    @property
    def canonical_key(self) -> Literal["market_input"]:
        return MARKET_INPUT_KEY

    @property
    def is_legacy(self) -> bool:
        return self.source_key == LEGACY_MARKET_INPUT_KEY


def _normalise_text(value: str | Path | None) -> str:
    if value is None:
        return ""
    if isinstance(value, Path):
        value = str(value)
    return str(value).strip()


def _normalise_sha256(value: str | None, *, argument: str) -> str:
    digest = _normalise_text(value)
    if not _SHA256_RE.fullmatch(digest):
        raise MarketInputArgumentError(f"{argument} 必须是 64 位十六进制 SHA256")
    return digest.lower()


def resolve_market_input_reference(
    *,
    market_input: str | Path | None = None,
    market_input_sha256: str | None = None,
    daily_market_input: str | Path | None = None,
    daily_market_sha256: str | None = None,
    allow_legacy: bool = True,
) -> MarketInputReference | None:
    """解析新旧 CLI 参数，返回至多一个只读引用。

    新旧参数必须各自成对；两组同时出现会被拒绝，避免调用方双读后择优。
    ``allow_legacy=False`` 可供 P2 原子切换后的批入口关闭旧参数。空参数表示
    调用方没有显式输入，返回 ``None``；本函数不会隐式扫描 ``latest`` 或环境目录。
    """

    new_path = _normalise_text(market_input)
    new_sha = _normalise_text(market_input_sha256)
    old_path = _normalise_text(daily_market_input)
    old_sha = _normalise_text(daily_market_sha256)
    new_present = bool(new_path or new_sha)
    old_present = bool(old_path or old_sha)
    if new_present and old_present:
        raise MarketInputArgumentError(
            "不得同时提供 --market-input 与 --daily-market-input；行情输入只允许一条引用"
        )
    if not new_present and not old_present:
        return None
    if new_present:
        if not new_path or not new_sha:
            raise MarketInputArgumentError("--market-input 与 --market-input-sha256 必须同时提供")
        return MarketInputReference(
            path=new_path,
            sha256=_normalise_sha256(new_sha, argument="--market-input-sha256"),
            source_key=MARKET_INPUT_KEY,
        )
    if not allow_legacy:
        raise MarketInputArgumentError(
            "旧参数 --daily-market-input 已在当前批次切换中禁用，请改用 --market-input"
        )
    if not old_path or not old_sha:
        raise MarketInputArgumentError("--daily-market-input 与 --daily-market-sha256 必须同时提供")
    return MarketInputReference(
        path=old_path,
        sha256=_normalise_sha256(old_sha, argument="--daily-market-sha256"),
        source_key=LEGACY_MARKET_INPUT_KEY,
    )


__all__ = [
    "LEGACY_MARKET_INPUT_KEY",
    "MARKET_INPUT_KEY",
    "MarketInputArgumentError",
    "MarketInputReference",
    "resolve_market_input_reference",
]
