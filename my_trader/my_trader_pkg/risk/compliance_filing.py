"""程序化交易合规报备模块.

根据沪深交易所穿透式监管要求，提供程序化交易报备信息的配置和
定期更新提醒功能.

参考规范
--------
- 沪深交易所《程序化交易管理实施细则》
- 中国证监会《证券市场程序化交易管理规定（试行）》

字段说明
--------
- **软件名称/版本**: 交易系统名称与版本号
- **策略类型**: 趋势跟踪、套利、做市、高频等
- **主要交易品种**: 股票、可转债、ETF、期权
- **报备状态**: 已报备/待报备/需更新
- **报备有效期**: 下次需更新报备的日期
"""

from __future__ import annotations

import json
import logging
import threading
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

from my_trader_pkg.env_utils import env_str
from my_trader_pkg.common.tz_utils import cn_trading_day

logger = logging.getLogger("hx.compliance_filing")
_DATA_DIR = Path(
    env_str(
        "HX_COMPLIANCE_DATA_DIR",
        str(Path.home() / "my_trader" / "data"),
    )
)
_DATA_FILE = _DATA_DIR / ".compliance_filing.json"
_LEGACY_DATA_FILE = Path(__file__).resolve().parent.parent / ".compliance_filing.json"


def _migrate_legacy_data() -> None:
    if _LEGACY_DATA_FILE.is_file() and not _DATA_FILE.is_file():
        _DATA_DIR.mkdir(parents=True, exist_ok=True)
        _LEGACY_DATA_FILE.replace(_DATA_FILE)
        logger.info(
            "合规报备数据已从旧路径迁移: %s -> %s",
            _LEGACY_DATA_FILE,
            _DATA_FILE,
        )


# V4-C-08 收敛 (2026-05-10): 合规报备 schema 版本号.
# 当前 schema_version=1 含字段集: software_name / software_version /
# strategy_types / trading_instruments / filing_status / filing_date /
# renewal_due_date / exchange / filing_id / notes.
# 监管字段更新 (例: 沪深 2024 算法策略 ID) 时递增本号,
# _load 内按 schema_version 走对应 migration; 同时旧 JSON 兼容性保留.
COMPLIANCE_FILING_SCHEMA_VERSION: int = 1


@dataclass
class ComplianceFilingRecord:
    software_name: str = "my_trader"
    software_version: str = ""
    strategy_types: list[str] = field(default_factory=list)
    trading_instruments: list[str] = field(default_factory=list)
    filing_status: str = "NOT_FILED"
    filing_date: str = ""
    renewal_due_date: str = ""
    exchange: str = ""
    filing_id: str = ""
    notes: str = ""
    # V4-C-08: 每条记录绑定生成时的 schema_version, 跨版本 load 可识别.
    schema_version: int = COMPLIANCE_FILING_SCHEMA_VERSION


class ComplianceFilingManager:
    """程序化交易报备管理器.

    管理报备记录，检查报备状态，提醒到期更新.
    """

    _RENEWAL_REMINDER_DAYS = 30

    def __init__(self) -> None:
        self._records: list[ComplianceFilingRecord] = []
        self._load()

    def _load(self) -> None:
        _migrate_legacy_data()
        if not _DATA_FILE.exists():
            logger.warning(
                "合规报备文件不存在: %s.请完成程序化交易报备后创建.",
                _DATA_FILE,
            )
            return
        try:
            raw = json.loads(_DATA_FILE.read_text(encoding="utf-8"))
            # V4-C-08 收敛 (2026-05-10): 加载时 schema_version 兼容性检查.
            # 旧 JSON (无 schema_version 字段) 视为 schema_version=1 (本版),
            # 字段缺失走 dataclass 默认值; 高版本 JSON (跨升级 + 降级回退) 警告
            # 但仍尝试加载, 让运维有机会人工迁移.
            for item in raw:
                if not isinstance(item, dict):
                    continue
                # 第八轮 G2 修复: 逐条 try。旧实现整循环单 try，任一坏记录中断
                # 加载——其后记录被丢弃，且下一次 _save 全量覆写磁盘造成未加载
                # 记录被永久删除（静默丢数据）。坏记录跳过并留警告，不影响其余。
                try:
                    self._records.append(self._parse_item(item))
                except Exception as e:
                    logger.warning(
                        "合规报备记录解析失败 (跳过该条, 不影响其余): %s",
                        e,
                    )
                continue
        except Exception as e:
            logger.error("合规报备文件解析失败: %s - %s", _DATA_FILE, e)
        else:
            self._finish_load_log()

    def _parse_item(self, item: dict) -> ComplianceFilingRecord:
        _item_sv = int(item.get("schema_version") or COMPLIANCE_FILING_SCHEMA_VERSION)
        if _item_sv > COMPLIANCE_FILING_SCHEMA_VERSION:
            logger.warning(
                "[V4-C-08] 合规报备记录 schema_version=%d 高于本端 %d, "
                "请升级 my_trader 或降级数据文件: filing_id=%s",
                _item_sv,
                COMPLIANCE_FILING_SCHEMA_VERSION,
                item.get("filing_id", ""),
            )
        # 仅取 dataclass 已知字段, 避免 unknown kwarg 致 TypeError.
        _known = {f.name for f in ComplianceFilingRecord.__dataclass_fields__.values()}
        _filtered = {k: v for k, v in item.items() if k in _known}
        return ComplianceFilingRecord(**_filtered)

    def _finish_load_log(self) -> None:
        logger.info(
            "已加载 %d 条合规报备记录 from %s (schema_version=%d)",
            len(self._records),
            _DATA_FILE,
            COMPLIANCE_FILING_SCHEMA_VERSION,
        )

    def _save(self) -> None:
        data = []
        for r in self._records:
            data.append(
                {
                    "schema_version": r.schema_version,  # V4-C-08
                    "software_name": r.software_name,
                    "software_version": r.software_version,
                    "strategy_types": r.strategy_types,
                    "trading_instruments": r.trading_instruments,
                    "filing_status": r.filing_status,
                    "filing_date": r.filing_date,
                    "renewal_due_date": r.renewal_due_date,
                    "exchange": r.exchange,
                    "filing_id": r.filing_id,
                    "notes": r.notes,
                }
            )
        _DATA_DIR.mkdir(parents=True, exist_ok=True)
        _DATA_FILE.write_text(
            json.dumps(data, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        logger.debug("合规报备数据已保存: %s", _DATA_FILE)

    def add_filing(self, record: ComplianceFilingRecord) -> None:
        self._records.append(record)
        self._save()
        logger.info("已添加报备记录: %s %s", record.exchange, record.software_name)

    def get_filings(self, exchange: str = "") -> list[ComplianceFilingRecord]:
        if exchange:
            return [r for r in self._records if r.exchange == exchange]
        return list(self._records)

    def check_reminders(self) -> list[str]:
        """返回需要关注的事项列表."""
        today = cn_trading_day()
        reminders: list[str] = []

        if not self._records:
            reminders.append(
                "未配置任何程序化交易报备记录.请根据沪深交易所《程序化交易管理实施细则》完成报备."
            )
            return reminders

        for r in self._records:
            if r.filing_status == "NOT_FILED":
                reminders.append(f"待报备: {r.exchange} {r.software_name} 尚未完成报备")
            elif r.filing_status == "FILED" and r.renewal_due_date:
                try:
                    due = date.fromisoformat(r.renewal_due_date)
                    days_left = (due - today).days
                    if days_left <= 0:
                        reminders.append(
                            f"报备已过期: {r.exchange} {r.software_name} "
                            f"到期日 {r.renewal_due_date}，需立即更新"
                        )
                    elif days_left <= self._RENEWAL_REMINDER_DAYS:
                        reminders.append(
                            f"报备即将到期: {r.exchange} {r.software_name} "
                            f"还剩 {days_left} 天（到期日 {r.renewal_due_date}）"
                        )
                except ValueError:
                    reminders.append(
                        f"报备到期日格式异常: {r.exchange} renewal_due_date={r.renewal_due_date}"
                    )

        return reminders

    def startup_check(self) -> None:
        """启动时检查报备状态，如有问题记录告警日志."""
        reminders = self.check_reminders()
        if reminders:
            for msg in reminders:
                logger.warning("合规报备提醒: %s", msg)
        else:
            logger.info("合规报备状态: 正常")


_compliance_manager: ComplianceFilingManager | None = None
_compliance_manager_lock = threading.Lock()


def get_compliance_filing_manager() -> ComplianceFilingManager:
    """全局单例（双重检查锁）.

    旧实现无锁，并发首访可能各自 new 一份 → ComplianceFilingManager 内部
    持有的 _DATA_FILE 写句柄被多个实例共用，监管报送记录互相覆盖.
    """
    global _compliance_manager
    if _compliance_manager is None:
        with _compliance_manager_lock:
            if _compliance_manager is None:
                _compliance_manager = ComplianceFilingManager()
    return _compliance_manager


__all__ = [
    "ComplianceFilingManager",
    "ComplianceFilingRecord",
    "get_compliance_filing_manager",
]
