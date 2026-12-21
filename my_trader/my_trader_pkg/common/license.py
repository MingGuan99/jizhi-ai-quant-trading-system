"""License Gate —— Edition A/B/C 三版本运行时校验 (架构 §6.3 第三层).

设计目标
========
1. **离线校验**: HMAC-SHA256 对称签名, 不依赖网络 / 不依赖证书链.
2. **三层防御**:
   - 层 1: ``pyproject.toml`` extras 决定**能装上**哪些依赖 (Edition A 装不上华鑫 SDK).
   - 层 2: ``venue_router.load_active_channels()`` 决定**会 import** 哪些 adapter.
   - 层 3: 本模块 ``LicenseGate`` 在运行时**门禁**通道选择与 AI 工具白名单.
3. **fail-closed**: license 缺失 / 过期 / 签名不匹配 → 拒绝启动 (live 模式),
   仅 ``MT_LICENSE_DEV_MODE=1`` 下退化为 dev license (允许全功能, 但日志显著标注).
4. **零 NT 依赖**: 本模块在 AI Service 进程也可 import (架构 §2 三进程域).

License 格式
============
``<base64url(payload_json)>.<base64url(hmac_sha256(payload, secret))>``

payload_json 示例::

    {
      "edition": "enterprise",
      "customer_id": "ACME-FUND-001",
      "issued_at": "2026-05-15T00:00:00Z",
      "expires_at": "2027-05-15T00:00:00Z",
      "max_concurrent_instruments": 5000,
      "max_accounts": 20,
      "allowed_channels": ["huaxin", "xtquant_miniqmt"],
      "allowed_ai_tools": null,        # null = 完整集; list = 显式白名单
      "extra_features": ["dr_orchestrator", "cross_channel_hedge"]
    }

签发流程 (内部工具, 不在仓库)
============================
``tools/issue_license.py --edition enterprise --customer-id ... --expires 2027-05-15``
读取 ``MT_LICENSE_SIGNING_KEY`` 环境变量做 HMAC, 输出 license string.

不变式
======
- License 不在仓库存储, 由部署时 ``MT_LICENSE_KEY`` 环境变量注入.
- 签名密钥 ``MT_LICENSE_SIGNING_KEY`` 仅签发服务持有; 验证端只需 verify 密钥
  (本实现采用对称密钥, 内部工具与运行时共享; 后续可升级到非对称).
- ``EditionFeatures`` 是 frozen dataclass; 任何"突破限制"的修改必须重新签发.

红线对应 (AI_NATIVE_PLATFORM_ARCHITECTURE.md)
============================================
- R3: ``allowed_channels`` 直接被 venue_router 读取, 防止 A 版用户私自 import huaxin.
- AI 域隔离: ``allowed_ai_tools`` 由 ``ToolRegistry`` 在注册时校验 (架构 §6.4).
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
import os
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal, Mapping, cast

logger = logging.getLogger("hx.license")

# ──────────────────────────────────────────────────────────────────
# 类型与常量
# ──────────────────────────────────────────────────────────────────

EditionName = Literal["standard", "pro", "enterprise"]

# 支持的 edition → 默认能力上限. 用户 license 中字段可在此基础上调整 (≤ 上限).
DEFAULT_LIMITS: dict[str, dict[str, Any]] = {
    "standard": {
        "max_concurrent_instruments": 200,
        "max_accounts": 1,
        "allowed_channels": frozenset({"xtquant_miniqmt"}),
    },
    "pro": {
        "max_concurrent_instruments": 1000,
        "max_accounts": 3,
        "allowed_channels": frozenset({"huaxin"}),
    },
    "enterprise": {
        "max_concurrent_instruments": 10_000,
        "max_accounts": 100,
        "allowed_channels": frozenset({"huaxin", "xtquant_miniqmt"}),
    },
}

# Dev license: 仅 MT_LICENSE_DEV_MODE=1 时启用; 给开发 / 测试 / CI 用.
# 上限仍按 enterprise 给, 但每次 invoke 都会 log.warning.
DEV_LICENSE_PAYLOAD: dict[str, Any] = {
    "edition": "enterprise",
    "customer_id": "DEV-LOCAL",
    "issued_at": "2026-01-01T00:00:00Z",
    "expires_at": "2099-12-31T23:59:59Z",  # 不过期 (dev only)
    "max_concurrent_instruments": 10_000,
    "max_accounts": 100,
    "allowed_channels": ["huaxin", "xtquant_miniqmt"],
    "allowed_ai_tools": None,
    "extra_features": ["dr_orchestrator", "cross_channel_hedge"],
    "_dev_mode": True,
}


class LicenseError(RuntimeError):
    """License 校验失败 (签名 / 格式 / 过期 / 通道越权)."""


# ──────────────────────────────────────────────────────────────────
# 数据结构
# ──────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class EditionFeatures:
    """已校验的 license 派生出的能力描述符 (架构 §6.3).

    Notes
    -----
    - frozen=True: 任何代码不得在运行时改写 (突破限制必须重新签发 license).
    - allowed_ai_tools=None 表示"完整集" (按 edition 默认开放), 非空 frozenset
      表示"显式白名单" (仅这些工具可注册).
    - expires_at 是 UTC; 调用方用 ``is_expired(now=...)`` 判断.
    """

    edition: EditionName
    customer_id: str
    issued_at: datetime
    expires_at: datetime
    max_concurrent_instruments: int
    max_accounts: int
    allowed_channels: frozenset[str]
    allowed_ai_tools: frozenset[str] | None  # None = 完整集
    extra_features: frozenset[str] = field(default_factory=frozenset)
    is_dev_mode: bool = False

    def is_expired(self, *, now: datetime | None = None) -> bool:
        ts = now if now is not None else datetime.now(UTC)
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=UTC)
        return ts >= self.expires_at

    def channel_allowed(self, channel_id: str) -> bool:
        return channel_id in self.allowed_channels

    def ai_tool_allowed(self, tool_name: str) -> bool:
        """白名单为 None 时全部允许; 否则严格匹配."""
        if self.allowed_ai_tools is None:
            return True
        return tool_name in self.allowed_ai_tools

    def has_feature(self, feature: str) -> bool:
        return feature in self.extra_features

    def to_dict(self) -> dict[str, Any]:
        """供 Web / 审计日志展示 (脱敏: customer_id 截断)."""
        return {
            "edition": self.edition,
            "customer_id": self.customer_id[:4] + "***" if len(self.customer_id) > 4 else "***",
            "issued_at": self.issued_at.isoformat(),
            "expires_at": self.expires_at.isoformat(),
            "max_concurrent_instruments": self.max_concurrent_instruments,
            "max_accounts": self.max_accounts,
            "allowed_channels": sorted(self.allowed_channels),
            "allowed_ai_tools": (
                sorted(self.allowed_ai_tools) if self.allowed_ai_tools is not None else None
            ),
            "extra_features": sorted(self.extra_features),
            "is_dev_mode": self.is_dev_mode,
        }


# ──────────────────────────────────────────────────────────────────
# 编码 / 解码 / 签名
# ──────────────────────────────────────────────────────────────────


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(s: str) -> bytes:
    padding = 4 - (len(s) % 4)
    if padding != 4:
        s = s + ("=" * padding)
    return base64.urlsafe_b64decode(s.encode("ascii"))


def sign_license(payload: dict[str, Any], secret: str) -> str:
    """签发 license string (内部签发服务用; 校验端不调用本函数).

    Parameters
    ----------
    payload : dict
        见模块级 docstring 的字段示例.
    secret : str
        HMAC-SHA256 共享密钥.

    Returns
    -------
    str
        ``<base64url(payload)>.<base64url(sig)>``
    """
    payload_bytes = json.dumps(
        payload, separators=(",", ":"), sort_keys=True, allow_nan=False
    ).encode("utf-8")
    sig = hmac.new(secret.encode("utf-8"), payload_bytes, hashlib.sha256).digest()
    return f"{_b64url_encode(payload_bytes)}.{_b64url_encode(sig)}"


def verify_license(license_str: str, secret: str) -> dict[str, Any]:
    """校验 license string 并返回 payload dict.

    Raises
    ------
    LicenseError
        格式错误 / 签名不匹配 / payload 解析失败.
    """
    if not license_str or "." not in license_str:
        raise LicenseError("license 格式无效 (缺少 '.' 分隔符)")

    parts = license_str.split(".", 1)
    if len(parts) != 2 or not parts[0] or not parts[1]:
        raise LicenseError("license 格式无效 (payload 或 signature 为空)")

    try:
        payload_bytes = _b64url_decode(parts[0])
        sig_provided = _b64url_decode(parts[1])
    except Exception as e:
        raise LicenseError(f"license base64 解码失败: {e}") from e

    sig_expected = hmac.new(secret.encode("utf-8"), payload_bytes, hashlib.sha256).digest()
    if not hmac.compare_digest(sig_provided, sig_expected):
        raise LicenseError("license 签名不匹配 (密钥错误或被篡改)")

    try:
        payload = json.loads(payload_bytes.decode("utf-8"))
    except Exception as e:
        raise LicenseError(f"license payload JSON 解析失败: {e}") from e

    if not isinstance(payload, dict):
        raise LicenseError(f"license payload 必须是 JSON object, got {type(payload).__name__}")

    return payload


# ──────────────────────────────────────────────────────────────────
# Payload → EditionFeatures
# ──────────────────────────────────────────────────────────────────


def _parse_iso_datetime(s: str, *, field_name: str) -> datetime:
    try:
        # Python 3.11+ fromisoformat 支持 'Z' 后缀; 降级处理 3.10.
        normalized = s.replace("Z", "+00:00") if s.endswith("Z") else s
        dt = datetime.fromisoformat(normalized)
    except Exception as e:
        raise LicenseError(f"license 字段 {field_name} 不是合法 ISO datetime: {s!r}") from e
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt


def features_from_payload(payload: dict[str, Any]) -> EditionFeatures:
    """payload dict → 不可变 EditionFeatures.

    会做以下校验:
    - edition 必须是 str 且在 standard/pro/enterprise 之一
      （list/dict 等非法类型归一为 LicenseError，不得漏成 TypeError 穿透 bootstrap）
    - allowed_channels 必须是 DEFAULT_LIMITS[edition].allowed_channels 的**子集**
      (license 不能比 edition 默认开放更多通道; 升级要重新签发更高 edition)
    - max_concurrent_instruments / max_accounts 必须是合法整数且 ≤ DEFAULT_LIMITS 上限
      （非法类型归一为 LicenseError，不得漏成 ValueError 穿透 bootstrap）
    """
    edition_raw = payload.get("edition")
    # list/dict 等不可 hash 类型做 `in` 会抛 TypeError，必须先挡类型，
    # 否则逃出 LicenseError，bootstrap 只能 except LicenseError → traceback + exit 1。
    if not isinstance(edition_raw, str) or edition_raw not in DEFAULT_LIMITS:
        raise LicenseError(
            f"license 字段 edition 非法: {edition_raw!r}, 必须在 {list(DEFAULT_LIMITS)}"
        )
    edition = cast(EditionName, edition_raw)

    customer_id = payload.get("customer_id", "")
    if not isinstance(customer_id, str) or not customer_id.strip():
        raise LicenseError("license 缺少有效的 customer_id")

    issued_at = _parse_iso_datetime(payload.get("issued_at", ""), field_name="issued_at")
    expires_at = _parse_iso_datetime(payload.get("expires_at", ""), field_name="expires_at")

    defaults = DEFAULT_LIMITS[edition]
    try:
        max_inst = int(
            payload.get("max_concurrent_instruments", defaults["max_concurrent_instruments"])
        )
    except (TypeError, ValueError, OverflowError) as e:
        # int(inf) 抛 OverflowError，不在 ValueError 谱系，漏捕会穿透 bootstrap
        raise LicenseError(
            f"license 字段 max_concurrent_instruments 不是合法整数: "
            f"{payload.get('max_concurrent_instruments')!r}"
        ) from e
    try:
        max_acc = int(payload.get("max_accounts", defaults["max_accounts"]))
    except (TypeError, ValueError, OverflowError) as e:
        raise LicenseError(
            f"license 字段 max_accounts 不是合法整数: {payload.get('max_accounts')!r}"
        ) from e
    if max_inst > defaults["max_concurrent_instruments"]:
        raise LicenseError(
            f"license max_concurrent_instruments={max_inst} 超过 edition {edition} "
            f"上限 {defaults['max_concurrent_instruments']}"
        )
    if max_acc > defaults["max_accounts"]:
        raise LicenseError(
            f"license max_accounts={max_acc} 超过 edition {edition} 上限 {defaults['max_accounts']}"
        )

    allowed_channels_raw = payload.get("allowed_channels", list(defaults["allowed_channels"]))
    if not isinstance(allowed_channels_raw, (list, tuple)):
        raise LicenseError("license allowed_channels 必须是 list")
    allowed_channels = frozenset(str(c) for c in allowed_channels_raw)
    invalid = allowed_channels - defaults["allowed_channels"]
    if invalid:
        raise LicenseError(
            f"license allowed_channels {sorted(invalid)} 不在 edition {edition} "
            f"允许集合 {sorted(defaults['allowed_channels'])} 内"
        )

    allowed_ai_tools_raw = payload.get("allowed_ai_tools")
    allowed_ai_tools: frozenset[str] | None
    if allowed_ai_tools_raw is None:
        allowed_ai_tools = None  # 完整集
    else:
        if not isinstance(allowed_ai_tools_raw, (list, tuple)):
            raise LicenseError("license allowed_ai_tools 必须是 list 或 null")
        allowed_ai_tools = frozenset(str(t) for t in allowed_ai_tools_raw)

    extra_features_raw = payload.get("extra_features", [])
    if not isinstance(extra_features_raw, (list, tuple)):
        raise LicenseError("license extra_features 必须是 list")

    return EditionFeatures(
        edition=edition,
        customer_id=customer_id,
        issued_at=issued_at,
        expires_at=expires_at,
        max_concurrent_instruments=max_inst,
        max_accounts=max_acc,
        allowed_channels=allowed_channels,
        allowed_ai_tools=allowed_ai_tools,
        extra_features=frozenset(str(f) for f in extra_features_raw),
        is_dev_mode=bool(payload.get("_dev_mode", False)),
    )


# ──────────────────────────────────────────────────────────────────
# 授权文件态检查（R11-C-2：Web「关于」面板 + 发行 launcher 秒退归因共用）
# ──────────────────────────────────────────────────────────────────

#: 授权校验密钥环境变量名（R10-D-1 方案 B）：优先 verify 专名，兼容既有 signing 名。
#: 三个消费者（web 的 ``/api/license``、发行 launcher 的秒退归因、引擎
#: ``load_from_env``）必须同源，否则会出现「web 说已授权、launcher 说没授权」。
LICENSE_VERIFY_KEY_ENVS = ("MT_LICENSE_VERIFY_KEY", "MT_LICENSE_SIGNING_KEY")

#: 到期提醒两档阈值（天）。≤7 天为 critical，≤30 天为 warning。
LICENSE_EXPIRY_WARN_DAYS = 30
LICENSE_EXPIRY_CRITICAL_DAYS = 7


def license_verify_key_from_env(env: Mapping[str, str] | None = None) -> str:
    """按 ``LICENSE_VERIFY_KEY_ENVS`` 顺序取校验密钥；未配置返回空串。

    显式入参而非直接读 ``os.environ``：launcher 要在**子进程 env 视角**下判定
    （它自己也是从 ``os.environ`` 起步，但注入后的 env 才是子进程真值）。
    """
    src = os.environ if env is None else env
    for name in LICENSE_VERIFY_KEY_ENVS:
        value = str(src.get(name, "") or "").strip()
        if value:
            return value
    return ""


def days_until_expiry(expires_at: datetime, *, now: datetime | None = None) -> int:
    """距到期还剩几个自然日（向下取整；已过期为负数）。

    按 UTC 瞬时差计算再做 ``.days`` 截断：到期时刻当天算 0 天（"今天到期"），
    到期日之后为负 —— 与 ``EditionFeatures.is_expired()``（``now >= expires_at``）
    的分界线一致：``days < 0`` 蕴含已过期。
    """
    ts = now if now is not None else datetime.now(UTC)
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=UTC)
    return (expires_at - ts).days


def inspect_license_file(
    path: Path,
    *,
    verify_key: str = "",
    now: datetime | None = None,
) -> dict[str, Any]:
    """读取并（密钥可用时）校验授权文件，返回给 UI / launcher 共用的状态块。

    与 ``EditionFeatures`` 的关系：``expires_at`` 是权威到期时刻，本函数只做
    「文件态 + 校验结果 + 剩余天数」的**只读**汇总，不改任何许可语义。

    统一三种形态（R10-D-1 原口径不变，新增 ``days_left``）：

    - ``not_licensed``：文件不存在
    - ``verify_key_missing``：有文件但部署未配校验密钥（无法判定真假）
    - ``invalid_signature``：签名校验失败
    - ``expired``：校验通过但已过期（``licensed`` 置 False）
    - ``ok``：校验通过且未过期

    ``days_left`` 仅在 ``ok`` / ``expired`` 两种「签名可信」形态下有值 ——
    签名都验不过时报剩余天数是假精度。

    所有分支都不抛：授权状态展示不得让页面或 launcher 炸掉。
    """
    status: dict[str, Any] = {
        "licensed": False,
        "path": str(path),
        "file_present": path.is_file(),
        "edition": None,
        "customer_id": None,
        "expires_at": None,
        "expired": None,
        "days_left": None,
        "reason": "not_licensed",
    }
    if not path.is_file():
        return status
    if not verify_key:
        status["reason"] = "verify_key_missing"
        return status
    try:
        payload = verify_license(path.read_text(encoding="utf-8").strip(), verify_key)
        features = features_from_payload(payload)
        left = days_until_expiry(features.expires_at, now=now)
        status.update(
            {
                "licensed": True,
                "reason": "ok",
                "edition": str(getattr(features, "edition", "") or payload.get("edition", "")),
                "customer_id": str(payload.get("customer_id", "")),
                "expires_at": str(payload.get("expires_at", "")),
                "expired": bool(features.is_expired(now=now)),
                "days_left": left,
            }
        )
        if status["expired"]:
            status["licensed"] = False
            status["reason"] = "expired"
    except Exception as e:
        logger.warning("授权文件校验失败: %s", e)
        status["reason"] = "invalid_signature"
    return status


def expiry_alert_level(days_left: int | None) -> str | None:
    """把剩余天数折算成告警档位：``critical`` / ``warning`` / ``None``（无需提醒）。

    只对「签名可信且未过期」的剩余天数有意义；``None`` 一律不提醒
    （未授权 / 无法校验 / 已过期 —— 已过期由 fail-closed 自身承担，不靠提醒）。
    """
    if days_left is None or days_left < 0:
        return None
    if days_left <= LICENSE_EXPIRY_CRITICAL_DAYS:
        return "critical"
    if days_left <= LICENSE_EXPIRY_WARN_DAYS:
        return "warning"
    return None


# ──────────────────────────────────────────────────────────────────
# License Gate (运行时门禁单例)
# ──────────────────────────────────────────────────────────────────


class LicenseGate:
    """License 校验与运行时门禁.

    生命周期:
    - 启动早期 (在 venue_router / ToolRegistry 之前) 调用 ``load_from_env()``
      或 ``load_from_string(...)`` 完成初始化.
    - 此后所有"通道选择 / AI 工具注册 / 账户上限校验" 都通过 ``current()``
      取到全局单例做查询.

    fail-closed 策略:
    - ``MT_LICENSE_KEY`` 缺失 → 抛 LicenseError (除非 ``MT_LICENSE_DEV_MODE=1``)
    - 过期 → 抛 LicenseError
    - 签名错 → 抛 LicenseError
    - dev license 启用时, 每个查询都 log.warning 提示
    """

    def __init__(self, features: EditionFeatures) -> None:
        self._features = features
        if features.is_dev_mode:
            logger.warning(
                "License Gate: 启用 DEV LICENSE (edition=%s, expires=%s) — 仅用于开发/测试; "
                "生产环境必须使用签发的 license!",
                features.edition,
                features.expires_at.isoformat(),
            )
        else:
            logger.info(
                "License Gate: edition=%s customer=%s expires=%s channels=%s tools=%s",
                features.edition,
                features.customer_id[:4] + "***",
                features.expires_at.isoformat(),
                sorted(features.allowed_channels),
                "FULL" if features.allowed_ai_tools is None else len(features.allowed_ai_tools),
            )

    @property
    def features(self) -> EditionFeatures:
        return self._features

    def assert_channel_allowed(self, channel_id: str) -> None:
        """venue_router.load_active_channels() 在 import adapter 前调用.

        Raises
        ------
        LicenseError
            通道不在白名单内.
        """
        if self._features.is_expired():
            raise LicenseError(f"license 已过期 (expires={self._features.expires_at.isoformat()})")
        if not self._features.channel_allowed(channel_id):
            raise LicenseError(
                f"channel {channel_id!r} 不在 license 允许集合 "
                f"{sorted(self._features.allowed_channels)} 内 "
                f"(edition={self._features.edition})"
            )

    def assert_ai_tool_allowed(self, tool_name: str) -> None:
        """ToolRegistry.register() 在每个工具注册时调用.

        Raises
        ------
        LicenseError
            工具不在白名单内 (license 设置了显式白名单时).
        """
        if self._features.is_expired():
            raise LicenseError(f"license 已过期 (expires={self._features.expires_at.isoformat()})")
        if not self._features.ai_tool_allowed(tool_name):
            raise LicenseError(
                f"AI tool {tool_name!r} 不在 license 允许集合内 (edition={self._features.edition})"
            )

    def filter_ai_tools(self, tool_names: list[str]) -> list[str]:
        """非抛错版本: 过滤出允许的工具列表 (供 registry 启动批量注册).

        - 白名单为 None (完整集) → 返回全部
        - 白名单非空 → 取交集
        - license 过期 → 返回空列表 (并 log.error)
        """
        if self._features.is_expired():
            logger.error("license 已过期, 拒绝所有 AI tool 注册")
            return []
        if self._features.allowed_ai_tools is None:
            return list(tool_names)
        return [t for t in tool_names if t in self._features.allowed_ai_tools]


# ──────────────────────────────────────────────────────────────────
# 全局单例 + 启动入口
# ──────────────────────────────────────────────────────────────────


_gate_singleton: LicenseGate | None = None


def current() -> LicenseGate | None:
    """返回当前 License Gate; 未初始化时返回 None.

    调用方应在使用前先确认非 None; venue_router / registry 在 fail-closed 模式
    下应 ``raise LicenseError`` 而不是静默放行.
    """
    return _gate_singleton


def set_gate(gate: LicenseGate | None) -> None:
    """主要供测试 reset; 生产用 ``load_from_env()`` / ``load_from_string()``."""
    global _gate_singleton
    _gate_singleton = gate


def load_from_string(
    license_str: str,
    *,
    secret: str | None = None,
) -> LicenseGate:
    """从字符串校验并安装 LicenseGate (供 CLI / 单元测试).

    Parameters
    ----------
    license_str : str
        ``sign_license(...)`` 输出.
    secret : str, optional
        HMAC 密钥; 缺省读 ``MT_LICENSE_SIGNING_KEY``.

    Raises
    ------
    LicenseError
        缺密钥 / 签名失败 / 载荷非法 / **已过期**（装载入口 fail-closed）。
    """
    if secret is None:
        secret = os.environ.get("MT_LICENSE_SIGNING_KEY", "")
    if not secret:
        raise LicenseError("缺少 MT_LICENSE_SIGNING_KEY 环境变量 (HMAC 校验密钥)")
    payload = verify_license(license_str, secret)
    features = features_from_payload(payload)
    if features.is_expired():
        raise LicenseError(f"license 已过期 (expires={features.expires_at.isoformat()})")
    gate = LicenseGate(features)
    set_gate(gate)
    return gate


def load_from_env() -> LicenseGate:
    """启动入口: 从环境变量装载 license.

    优先级:
    1. ``MT_LICENSE_KEY`` (字符串本体)
    2. ``MT_LICENSE_FILE`` (文件路径)
    3. ``MT_LICENSE_DEV_MODE=1`` → 装载 dev license (仅开发/测试)
    4. 都没有 → 抛 LicenseError (fail-closed)
    """
    license_str = os.environ.get("MT_LICENSE_KEY", "").strip()
    if not license_str:
        license_file = os.environ.get("MT_LICENSE_FILE", "").strip()
        if license_file:
            try:
                license_str = Path(license_file).read_text(encoding="utf-8").strip()
            except Exception as e:
                raise LicenseError(f"读取 MT_LICENSE_FILE={license_file!r} 失败: {e}") from e

    if license_str:
        return load_from_string(license_str)

    if os.environ.get("MT_LICENSE_DEV_MODE", "").strip() in ("1", "true", "yes"):
        # dev mode: 不做签名校验, 直接构造 EditionFeatures.
        # M-02 fix: dev license 过期时间改为动态 30 天后，避免永不过期的弱配置
        _dev_payload = dict(DEV_LICENSE_PAYLOAD)
        _dev_payload["expires_at"] = (
            (datetime.now(UTC) + timedelta(days=30)).isoformat().replace("+00:00", "Z")
        )
        # dev license 的 edition 跟随 ``MT_EDITION`` —— 否则进程入口的
        # ``edition_bootstrap`` 会因 "license.edition != MT_EDITION" fail-closed
        # 退出 (dev license 默认 enterprise, 用户显式跑 standard/pro 时不一致)。
        # 同步把上限与通道收敛到该 edition 的 DEFAULT_LIMITS, 否则 enterprise 的
        # max(10000/100) 与双通道会超出 standard/pro 上限触发 features_from_payload 校验错。
        _dev_edition = (os.environ.get("MT_EDITION") or "").strip().lower()
        if _dev_edition in DEFAULT_LIMITS:
            _dev_limits = DEFAULT_LIMITS[_dev_edition]
            _dev_payload["edition"] = _dev_edition
            _dev_payload["max_concurrent_instruments"] = _dev_limits["max_concurrent_instruments"]
            _dev_payload["max_accounts"] = _dev_limits["max_accounts"]
            _dev_payload["allowed_channels"] = sorted(_dev_limits["allowed_channels"])
        features = features_from_payload(_dev_payload)
        gate = LicenseGate(features)
        set_gate(gate)
        return gate

    raise LicenseError(
        "未找到 license: 请设置 MT_LICENSE_KEY 或 MT_LICENSE_FILE; "
        "开发环境可临时设置 MT_LICENSE_DEV_MODE=1"
    )


def reset_gate() -> None:
    """测试用: 清除单例. 不要在生产代码中调用."""
    global _gate_singleton
    _gate_singleton = None


__all__ = [
    "DEFAULT_LIMITS",
    "DEV_LICENSE_PAYLOAD",
    "EditionFeatures",
    "EditionName",
    "LICENSE_EXPIRY_CRITICAL_DAYS",
    "LICENSE_EXPIRY_WARN_DAYS",
    "LICENSE_VERIFY_KEY_ENVS",
    "LicenseError",
    "LicenseGate",
    "current",
    "days_until_expiry",
    "expiry_alert_level",
    "features_from_payload",
    "inspect_license_file",
    "license_verify_key_from_env",
    "load_from_env",
    "load_from_string",
    "reset_gate",
    "set_gate",
    "sign_license",
    "verify_license",
]
