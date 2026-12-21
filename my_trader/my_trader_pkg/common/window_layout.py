"""窗口布局保存/恢复模块

支持交易员自定义窗口布局，保存/恢复多屏窗口位置和视图配置.

设计原则
--------
- **JSON 持久化**：布局配置保存为 JSON 文件
- **多工作区**：支持多个命名工作区（如"开盘"、"收盘"、"复盘"）
- **自动保存**：窗口位置变化时自动保存（防抖 2s）
- **Tauri 集成**：通过 Tauri 命令读写布局
- **默认布局**：首次使用时提供默认布局

布局格式
--------
{
  "name": "开盘",
  "updated_at": "2026-04-28T09:30:00",
  "main_window": {
    "x": 0, "y": 0, "width": 1920, "height": 1080,
    "view": "classic_trader"
  },
  "floating_windows": [
    {
      "label": "600000.SH",
      "x": 1920, "y": 0, "width": 800, "height": 600,
      "instrument_id": "600000.SH"
    }
  ],
  "sidebar_collapsed": false,
  "active_view": "classic_trader"
}
"""

from __future__ import annotations

import json
import logging
import os
from my_trader_pkg.common.tz_utils import now_cn
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

_LAYOUTS_DIR = os.environ.get(
    "MT_LAYOUTS_DIR",
    str(Path.home() / "my_trader" / "data" / "layouts"),
)

_DEFAULT_LAYOUT = {
    "name": "默认",
    "updated_at": "",
    "main_window": {
        "x": 0,
        "y": 0,
        "width": 1600,
        "height": 1000,
        "view": "classic_trader",
    },
    "floating_windows": [],
    "sidebar_collapsed": False,
    "active_view": "classic_trader",
}


def _ensure_dir() -> None:
    Path(_LAYOUTS_DIR).mkdir(parents=True, exist_ok=True)


def list_layouts() -> list[dict[str, Any]]:
    """列出所有已保存的布局."""
    _ensure_dir()
    layouts = []
    for fp in sorted(Path(_LAYOUTS_DIR).glob("*.json")):
        try:
            with open(fp, encoding="utf-8") as f:
                data = json.load(f)
            data["_filename"] = fp.stem
            layouts.append(data)
        except Exception as e:
            logger.warning(f"布局文件读取失败 {fp}: {e}")
    return layouts


def _safe_layout_path(name: str) -> Path:
    """把 name 解析为布局目录下的安全文件路径.

    R4-03-WEB 修复 + 二次审计修补(2026-06-12): 旧实现
    `Path(_LAYOUTS_DIR) / f"{name}.json"` 不校验 `..` / symlink, 攻击者
    可写/删 _LAYOUTS_DIR 之外任意 .json (如覆盖 auth 旁路配置). 第一次
    修复用 `if ".." in name` 黑名单, 误伤合法文件名如 "v2..backup" /
    "prod..v3" (行情录制 `IF2501..morning.bin` 同样). 二次修补:
    删掉 `..` 黑名单, 改用 resolve().is_relative_to 兜底 (fast-path 仅
    挡绝对路径前缀和路径分隔符, 不再误伤 `..` 字面值).
    """
    if not name or "/" in name or "\\" in name or name.startswith("."):
        raise ValueError(f"非法的布局名: {name!r}")
    layouts_dir = Path(_LAYOUTS_DIR).resolve()
    filepath = (layouts_dir / f"{name}.json").resolve()
    try:
        filepath.relative_to(layouts_dir)
    except ValueError as exc:
        raise ValueError(f"布局路径越界: {name!r}") from exc
    return filepath


def load_layout(name: str) -> dict[str, Any] | None:
    """加载指定名称的布局."""
    _ensure_dir()
    filepath: Path | None = None
    try:
        filepath = _safe_layout_path(name)
    except ValueError:
        logger.warning(f"布局名非法，按不存在处理: {name!r}")
        filepath = None
    if filepath is None:
        return None
    if not filepath.exists():
        return None
    loaded: Any = None
    load_failed = False
    try:
        with open(filepath, encoding="utf-8") as f:
            loaded = json.load(f)
    except Exception as e:
        logger.error(f"布局加载失败 {name}: {e}")
        load_failed = True
    if load_failed:
        return None
    return loaded


def save_layout(name: str, layout: dict[str, Any]) -> bool:
    """保存布局."""
    _ensure_dir()
    filepath: Path | None = None
    try:
        filepath = _safe_layout_path(name)
    except ValueError as e:
        logger.error(f"布局保存失败: {e}")
        filepath = None
    if filepath is None:
        return False
    layout["name"] = name
    layout["updated_at"] = now_cn().isoformat()
    write_failed = False
    try:
        with open(filepath, "w", encoding="utf-8") as f:
            json.dump(layout, f, ensure_ascii=False, indent=2, allow_nan=False)
        logger.info(f"布局已保存: {name}")
    except Exception as e:
        logger.error(f"布局保存失败 {name}: {e}")
        write_failed = True
    return not write_failed


def delete_layout(name: str) -> bool:
    """删除布局."""
    if name == "默认":
        logger.warning("不能删除默认布局")
        return False
    filepath: Path | None = None
    try:
        filepath = _safe_layout_path(name)
    except ValueError as e:
        logger.error(f"布局删除失败: {e}")
        filepath = None
    if filepath is None:
        return False
    delete_failed = False
    try:
        if filepath.exists():
            filepath.unlink()
            logger.info(f"布局已删除: {name}")
    except Exception as e:
        logger.error(f"布局删除失败 {name}: {e}")
        delete_failed = True
    return not delete_failed


def get_default_layout() -> dict[str, Any]:
    """获取默认布局（首次使用时自动创建）."""
    existing = load_layout("默认")
    if existing is not None:
        return existing
    layout = dict(_DEFAULT_LAYOUT)
    layout["updated_at"] = now_cn().isoformat()
    save_layout("默认", layout)
    return layout


def capture_current_layout(
    name: str,
    main_window: dict[str, Any],
    floating_windows: list[dict[str, Any]],
    sidebar_collapsed: bool = False,
    active_view: str = "classic_trader",
) -> bool:
    """从当前窗口状态捕获并保存布局."""
    layout = {
        "name": name,
        "updated_at": now_cn().isoformat(),
        "main_window": main_window,
        "floating_windows": floating_windows,
        "sidebar_collapsed": sidebar_collapsed,
        "active_view": active_view,
    }
    return save_layout(name, layout)
