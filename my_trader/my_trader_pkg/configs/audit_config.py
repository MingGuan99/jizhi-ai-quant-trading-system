"""配置管理领域访问器 —— 审计配置 (D-06 收敛, 2026-05-07)"""

from __future__ import annotations

from ._accessor import current_config as _get_config


class AuditConfig:
    """审计日志配置 (类型化便捷访问器)."""

    @staticmethod
    def max_bytes() -> int:
        return _get_config().get_int("audit.max_bytes", 104_857_600)

    @staticmethod
    def backup_count() -> int:
        return _get_config().get_int("audit.backup_count", 30)

    @staticmethod
    def check_every() -> int:
        return _get_config().get_int("audit.check_every", 100)

    @staticmethod
    def hmac_key() -> str:
        return _get_config().get_str("audit.hmac_key", "")


audit_config = AuditConfig()
