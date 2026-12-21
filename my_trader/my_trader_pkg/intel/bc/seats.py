"""bc 知名席位名册（SPEC §6.1 席位溢价因子的**营业部口径**；2026-09-13 方案落地）。

**口径（自建滚动活跃名册，PIT 安全）**：
- 名册 = 近 ``window_days`` 个**有席位数据的交易日**内出现 ≥ ``min_hits`` 次的营业部；
- **排除结构类席位**（``exclude``：机构专用 / 深股通专用 / 沪股通专用）—— 它们不是「营业部」，
  且实测「机构专用」单日覆盖 52% 的榜上股，混入会使因子退化为「是否有机构参与」
  （机构维度已由 ``机构买入净额`` 口径单独承载）；
- **PIT**：名册只用构建时传入的行集（调用方保证 ≤ 目标日前一交易日）；席位名**精确匹配**
  （去首尾空白），不做模糊归一（营业部更名/分支差异属已知局限，匹配失败如实留痕）；
- 名册为空（未建成/数据不足）→ 调用方按**机构专用口径 fallback**（`bc.pools`），并标
  ``seat_source=institution``，不把 fallback 冒充「知名营业部」。

**缓存**：``<bc_dir>/bc_seat_roster.json`` —— ``bc_validate``（周批）刷新、``bc_scan``（日批）只读；
与作顶成交额校准 / 披露日历同款「重源离线、轻源在线」模式。缓存缺失 → 名册不可用（走 fallback）。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable

from my_trader_pkg.common.atomic_io import atomic_write_json

logger = logging.getLogger("intel.bc.seats")

CACHE_NAME = "bc_seat_roster.json"


@dataclass(frozen=True)
class Roster:
    """活跃席位名册快照（构建即冻结；只读消费）。"""

    as_of: str
    window_days: int
    min_hits: int
    exclude: tuple[str, ...]
    seats: dict[str, int] = field(default_factory=dict)  # 席位名 → 窗口内出现次数
    days_used: tuple[str, ...] = ()  # 参与构建的交易日（升序）

    @property
    def size(self) -> int:
        return len(self.seats)


def _seat_name(item: Any) -> str:
    """席位元素 → 规范名（dict 取 ``营业部``；str 直用；空白剔除）。"""
    if isinstance(item, dict):
        return str(item.get("营业部") or "").strip()
    return str(item or "").strip()


def build_roster(
    rows: Iterable[dict[str, Any]],
    *,
    as_of: _dt.date | str,
    window_days: int,
    min_hits: int,
    exclude: tuple[str, ...],
) -> Roster:
    """按「窗口内出现频次」构建名册（纯函数）。

    ``rows`` 每项 = ``{"biz_date": "YYYY-MM-DD", "seats": [ {营业部: ...} | "席位名" ]}``；
    窗口 = 行集中**出现过的交易日**取最近 ``window_days`` 个（升序尾部），非自然日近似
    —— 席位数据只在交易日产生，故按数据日切窗即 PIT 正确。
    """
    excl = {str(x).strip() for x in exclude}
    seats_by_day: dict[str, set[str]] = {}
    for row in rows:
        day = str(row.get("biz_date") or "")
        if not day:
            continue
        seen = seats_by_day.setdefault(day, set())
        for item in row.get("seats") or []:
            name = _seat_name(item)
            if name and name not in excl:
                seen.add(name)
    used = tuple(sorted(seats_by_day)[-max(1, int(window_days)) :])
    hits: dict[str, int] = {}
    for day in used:
        for name in seats_by_day[day]:
            hits[name] = hits.get(name, 0) + 1
    kept = {name: n for name, n in hits.items() if n >= max(1, int(min_hits))}
    return Roster(
        as_of=str(as_of),
        window_days=int(window_days),
        min_hits=int(min_hits),
        exclude=tuple(sorted(excl)),
        seats=dict(sorted(kept.items(), key=lambda kv: (-kv[1], kv[0]))),
        days_used=used,
    )


def roster_hits(roster: Roster, seats: Iterable[Any]) -> list[str]:
    """标的席位中命中名册的席位名（升序去重；空 = 未命中/名册空）。"""
    if not roster.seats:
        return []
    excl = set(roster.exclude)
    out: set[str] = set()
    for item in seats:
        name = _seat_name(item)
        if name and name not in excl and name in roster.seats:
            out.add(name)
    return sorted(out)


def _parse_roster(payload: Any) -> Roster:
    """校验席位名册原件，格式或字段错误时拒绝构造。"""
    if not isinstance(payload, dict):
        raise ValueError("根对象不是字典")
    seats = payload.get("seats")
    if not isinstance(seats, dict):
        raise ValueError("seats 不是字典")
    as_of = payload.get("as_of")
    try:
        parsed_date = _dt.date.fromisoformat(as_of) if isinstance(as_of, str) else None
    except ValueError as exc:
        raise ValueError(f"as_of 非有效 ISO 日期 {as_of!r}") from exc
    if parsed_date is None or parsed_date.isoformat() != as_of:
        raise ValueError(f"as_of 非有效 ISO 日期 {as_of!r}")

    def positive_int(value: Any) -> int:
        if isinstance(value, bool) or not isinstance(value, (int, str)):
            raise ValueError("数字字段类型错误")
        number = int(value)
        if number <= 0:
            raise ValueError("数字字段必须为正")
        return number

    def text_items(field: str) -> tuple[str, ...]:
        value = payload.get(field)
        if value is None:
            return ()
        if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
            raise ValueError(f"{field} 必须为文本列表")
        return tuple(value)

    return Roster(
        as_of=parsed_date.isoformat(),
        window_days=positive_int(payload.get("window_days")),
        min_hits=positive_int(payload.get("min_hits")),
        exclude=text_items("exclude"),
        seats={name: positive_int(n) for name, n in seats.items()},
        days_used=text_items("days_used"),
    )


def load_roster(cfg: Any) -> Roster | None:
    """读名册缓存；缺失/损坏 → None（调用方走机构口径 fallback，不伪造名册）。"""
    path: Path = cfg.bc_dir / CACHE_NAME
    try:
        roster = _parse_roster(json.loads(path.read_text(encoding="utf-8")))
    except (OSError, ValueError) as exc:
        if not isinstance(exc, FileNotFoundError):
            logger.warning("席位名册缓存不可用: %s", exc)
        return None
    return roster if roster.seats else None


def save_roster(cfg: Any, roster: Roster) -> Path:
    """名册落缓存（幂等：同输入同内容；``bc_validate`` 调用）。"""
    cfg.bc_dir.mkdir(parents=True, exist_ok=True)
    path = cfg.bc_dir / CACHE_NAME
    atomic_write_json(
        path,
        {
            "as_of": roster.as_of,
            "window_days": roster.window_days,
            "min_hits": roster.min_hits,
            "exclude": list(roster.exclude),
            "days_used": list(roster.days_used),
            "size": roster.size,
            "seats": roster.seats,
        },
    )
    return path


__all__ = [
    "CACHE_NAME",
    "Roster",
    "build_roster",
    "load_roster",
    "roster_hits",
    "save_roster",
]
