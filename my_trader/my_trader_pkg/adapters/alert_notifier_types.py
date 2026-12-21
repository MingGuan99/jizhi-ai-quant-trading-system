"""alert_notifier 的公共数据类型（机械抽取自 alert_notifier.py，2026-09-29）。

Alert dataclass 原样搬入；alert_notifier.py 重导出保兼容。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime

from my_trader_pkg.common.tz_utils import _CN_TZ


@dataclass
class Alert:
    level: str = "warning"
    category: str = "system"
    title: str = ""
    message: str = ""
    # 文案时间用中国时区 (2026-09-15 T3 审计): 收信人在国内, UTC 需心算 +8h;
    # isoformat 带 +08:00 偏移可辨识。静默判定的时钟口径 (_CN_TZ) 同源。
    timestamp: str = field(default_factory=lambda: datetime.now(_CN_TZ).isoformat())
    source: str = "my_trader"
