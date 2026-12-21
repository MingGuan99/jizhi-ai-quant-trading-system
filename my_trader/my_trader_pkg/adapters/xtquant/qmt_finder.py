"""迅投 MiniQMT 安装位置自动探测。

扫描最终用户 Windows 电脑上的迅投极速策略交易系统安装目录，
自动定位 ``userdata_mini/`` 路径，无需用户手工配置 ``XTQUANT_USERDATA_DIR``。

探测策略（按实现优先级 —— 第八轮 C1b-4 对齐 find_primary_qmt 实际顺序）：
1. WinReg: 读取迅投 QMT 注册表安装信息
2. 磁盘扫描: 遍历 C:/D:/E: 根目录下的常见安装文件夹名
3. 进程探测: 通过 tasklist 查找运行的 XtMiniQmt.exe 进程路径
4. xtquant 包路径: 若 xtquant 已 pip 安装，从 xtdata 模块推断 data_dir

有效安装必须同时具备 ``userdata_mini/`` **和** ``XtMiniQmt.exe``。
仅有 ``userdata_mini`` 的券商完整 QMT / 投研版 / 残留数据目录一律拒绝
（2026-08-22：本机 ``D:\\华鑫QMT``、浙商金桥版等曾被误当成 MiniQMT）。
"""

from __future__ import annotations

import logging
import os
import re
import subprocess
import sys
from contextvars import ContextVar

logger = logging.getLogger(__name__)
_probe_errors: ContextVar[list[Exception] | None] = ContextVar("qmt_probe_errors", default=None)


def _record_registry_error(error: Exception) -> None:
    # 不存在的键或值是正常现象，访问拒绝等其他错误属于不完整探测。
    if isinstance(error, subprocess.CalledProcessError):
        message = (error.stderr or "").lower()
        if "unable to find" in message or "找不到" in message or "无法找到" in message:
            return
    _record_probe_error(error)


def _record_probe_error(error: Exception) -> None:
    errors = _probe_errors.get()
    if errors is not None:
        errors.append(error)


# pythonw（无控制台）宿主下调 reg/tasklist/wmic 等控制台工具，不带
# CREATE_NO_WINDOW 会经 Win11 默认终端分配可见控制台：卸载表枚举每秒一窗
# 抢焦点，且终端 COM 激活失败时 reg.exe 以 0xc0000142 弹硬错误框
# （2026-09-14 弹窗风暴实证）；非 Windows 平台该常量为 0，等价不传。
_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)

# 常见 MiniQMT 安装根目录名（按优先级排序：独立 MiniQMT 先于券商品牌 QMT）
_KNOWN_QMT_DIR_PATTERNS: list[str] = [
    "MiniQMT",
    "迅投极速策略交易系统交易终端",
    "QMT",
    "迅投极速策略交易系统交易终端 华鑫证券",
    "迅投极速策略交易系统交易终端 华鑫证券QMT",
    "迅投极速策略交易系统交易终端 华鑫证券QMT实盘",
]

# MiniQMT 主程序（完整 QMT 是 QMT.exe，不得当作 MiniQMT）
_XTMINIQMT_EXE: str = "XtMiniQmt.exe"
_XTMINIQMT_RELATIVE_PATHS: tuple[str, ...] = (
    os.path.join("bin.x64", _XTMINIQMT_EXE),
    os.path.join("bin", _XTMINIQMT_EXE),
    _XTMINIQMT_EXE,
)

# 常见安装盘符
_DEFAULT_SCAN_ROOTS: list[str] = ["D:\\", "C:\\", "E:\\", "F:\\"]

# QMT 安装目录下必须包含的路径特征
_USERDATA_MINI_DIRNAME: str = "userdata_mini"
_XTQUANT_DIRNAME: str = "bin.x64"  # xtquant 通常在此目录下


def _read_registry_uninstall() -> list[str]:
    """从 Windows 注册表读取已安装程序列表, 筛选含 QMT/迅投 的条目.

    Returns:
        匹配的安装路径列表 (可能为空).
    """
    from . import is_windows

    if not is_windows():
        return []

    results: list[str] = []
    # 标准卸载信息注册表路径
    reg_roots = [
        r"HKLM\SOFTWARE\Microsoft\Windows\CurrentVersion\Uninstall",
        r"HKLM\SOFTWARE\WOW6432Node\Microsoft\Windows\CurrentVersion\Uninstall",
        r"HKCU\SOFTWARE\Microsoft\Windows\CurrentVersion\Uninstall",
    ]

    for reg_root in reg_roots:
        try:
            output = subprocess.check_output(  # nosec B607 —— reg 只读查询卸载注册表根键, 参数由本模块构造
                ["reg", "query", reg_root],
                text=True,
                encoding="gbk",
                errors="replace",
                timeout=10,
                creationflags=_NO_WINDOW,
                stderr=subprocess.PIPE,
            )
        except (
            subprocess.CalledProcessError,
            FileNotFoundError,
            OSError,
            subprocess.TimeoutExpired,
        ) as error:
            _record_registry_error(error)
            logger.debug("注册表根键查询失败按跳过该根键: %r", reg_root, exc_info=True)
            continue
        # P2 (独立审计 2026-08-13; 2026-09-14 修复): 中文 Windows 的 reg 输出为
        # GBK 而进程 locale 为 UTF-8 时, text=True 解码失败发生在 Popen 内部
        # reader 线程, 异常被线程机制吞掉 → check_output 返回 None。已显式
        # encoding="gbk" + errors="replace" 修掉 (与 stack_watchdog 同配方);
        # None 检查保留为防御 (check_output 契约外兜底)。
        if not output:
            continue

        for line in output.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                sub_output = subprocess.check_output(  # nosec B607 —— reg 只读查询 DisplayName, 键路径来自上方查询结果
                    ["reg", "query", line, "/v", "DisplayName"],
                    text=True,
                    encoding="gbk",
                    errors="replace",
                    timeout=5,
                    creationflags=_NO_WINDOW,
                    stderr=subprocess.PIPE,
                )
                if not sub_output:
                    continue  # 同根因: 解码失败被吞 → None
                if any(
                    kw in sub_output for kw in ("迅投", "QMT", "极速策略", "XtMiniQmt", "MiniQMT")
                ):
                    # 获取 InstallLocation
                    try:
                        loc_output = subprocess.check_output(  # nosec B607 —— reg 只读查询 InstallLocation, 键路径来自上方查询结果
                            ["reg", "query", line, "/v", "InstallLocation"],
                            text=True,
                            encoding="gbk",
                            errors="replace",
                            timeout=5,
                            creationflags=_NO_WINDOW,
                            stderr=subprocess.PIPE,
                        )
                        if not loc_output:
                            continue  # 同根因: 解码失败被吞 → None
                        m = re.search(r"REG_SZ\s+(.+)", loc_output)
                        if m:
                            path = m.group(1).strip()
                            if os.path.isdir(path):
                                results.append(path)
                    except (
                        subprocess.CalledProcessError,
                        OSError,
                        subprocess.TimeoutExpired,
                    ) as error:
                        _record_registry_error(error)
                        logger.debug("InstallLocation 查询失败按跳过: %r", line, exc_info=True)
                        pass
            except (subprocess.CalledProcessError, OSError, subprocess.TimeoutExpired) as error:
                _record_registry_error(error)
                logger.debug("DisplayName 查询失败按跳过该键: %r", line, exc_info=True)
                continue

    return results


def _scan_disk_roots(
    roots: list[str] | None = None,
    patterns: list[str] | None = None,
) -> list[str]:
    """遍历盘符根目录, 查找匹配 QMT 安装特征的目录.

    Args:
        roots: 要扫描的盘符列表, 默认 ``["D:\\", "C:\\", "E:\\", "F:\\"]``.
        patterns: 目录名匹配模式列表.

    Returns:
        同时含 ``userdata_mini/`` 与 ``XtMiniQmt.exe`` 的候选路径列表.
    """
    if roots is None:
        roots = _DEFAULT_SCAN_ROOTS
    if patterns is None:
        patterns = _KNOWN_QMT_DIR_PATTERNS

    results: list[str] = []

    for root in roots:
        # 同盘符内按 basename 去重（精确+模糊各扫一遍）；跨盘符同名
        # MiniQMT 是两套安装，不得因共享 seen 丢掉第二盘。
        seen_basenames: set[str] = set()
        if not os.path.isdir(root):
            continue
        try:
            entries = os.listdir(root)
        except PermissionError as error:
            _record_probe_error(error)
            logger.debug("盘符根目录列举权限不足按跳过: %r", root, exc_info=True)
            continue
        except OSError as error:
            _record_probe_error(error)
            logger.debug("盘符根目录列举失败按跳过: %r", root, exc_info=True)
            continue

        # 先精确匹配已知模式
        for entry in entries:
            if entry not in seen_basenames:
                for pattern in patterns:
                    if entry == pattern or pattern.lower() in entry.lower():
                        full = os.path.join(root, entry)
                        if os.path.isdir(full) and _validate_candidate(full):
                            results.append(full)
                        seen_basenames.add(entry)
                        break

        # 其次模糊匹配（包含 "迅投" 或 "QMT" 或 "极速"）
        for entry in entries:
            if entry not in seen_basenames:
                entry_lower = entry.lower()
                if any(kw in entry_lower for kw in ("迅投", "qmt", "极速", "xtminiqmt", "miniqmt")):
                    full = os.path.join(root, entry)
                    if os.path.isdir(full) and _validate_candidate(full):
                        results.append(full)
                    seen_basenames.add(entry)

    return results


def _probe_running_qmt_process() -> list[str]:
    """通过 ``tasklist`` 查找正在运行的 XtMiniQmt.exe 进程,
    返回其所在目录路径.

    不探测 ``QMT.exe``（完整/投研 QMT，不是 MiniQMT）。

    Returns:
        运行中的 MiniQMT 进程所在目录列表.
    """
    from . import is_windows

    if not is_windows():
        return []

    results: list[str] = []
    # 先用轻量 tasklist /fi 直接过滤进程名（不走 /v verbose，避免超时）
    for target_name in (_XTMINIQMT_EXE,):
        try:
            output = subprocess.check_output(  # nosec B607 —— tasklist 只读进程列表查询, 过滤条件为本模块常量
                [
                    "tasklist",
                    "/fi",
                    f"IMAGENAME eq {target_name}",
                    "/fo",
                    "csv",
                    "/nh",
                ],
                text=True,
                encoding="gbk",
                errors="replace",
                timeout=5,
                creationflags=_NO_WINDOW,
                stderr=subprocess.DEVNULL,
            )
        except (
            subprocess.CalledProcessError,
            FileNotFoundError,
            OSError,
            subprocess.TimeoutExpired,
        ) as error:
            _record_probe_error(error)
            logger.debug("tasklist 进程探测失败按跳过本轮: %r", target_name, exc_info=True)
            continue
        # P2 (独立审计 2026-08-13; 2026-09-14 修复): 同根因已用显式
        # encoding="gbk" + errors="replace" 修掉; None 检查保留为防御。
        if not output:
            continue

        for line in output.splitlines():
            line = line.strip().strip('"')
            if not line or "No tasks" in line:
                continue
            # CSV: "ImageName","PID","SessionName","Session#","Mem Usage"
            parts = line.split('","')
            if not parts:
                continue
            image_name = parts[0].strip('"').lower()
            if image_name != target_name.lower():
                continue
            # 用 wmic 获取完整路径
            try:
                wmic_out = subprocess.check_output(  # nosec B607 —— wmic 只读查询进程可执行路径, 条件为本模块常量
                    [
                        "wmic",
                        "process",
                        "where",
                        f"name='{target_name}'",
                        "get",
                        "ExecutablePath",
                        "/format:csv",
                    ],
                    text=True,
                    encoding="gbk",
                    errors="replace",
                    timeout=8,
                    creationflags=_NO_WINDOW,
                    stderr=subprocess.DEVNULL,
                )
                for wline in wmic_out.splitlines():
                    wline = wline.strip()
                    if wline.lower().endswith(f"\\{target_name.lower()}"):
                        exe_path = wline.rsplit(",", 1)[-1].strip()
                        parent = os.path.dirname(exe_path)
                        # QMT 主目录通常是 exe 所在目录的上上级
                        # (bin.x64/XtMiniQmt.exe → root/)
                        grandparent = os.path.dirname(parent)
                        mini_path = os.path.join(grandparent, _USERDATA_MINI_DIRNAME)
                        if os.path.isdir(mini_path):
                            results.append(grandparent)
                        else:
                            # 也可能在 parent 自身
                            mini_path2 = os.path.join(parent, _USERDATA_MINI_DIRNAME)
                            if os.path.isdir(mini_path2):
                                results.append(parent)
            except FileNotFoundError as error:
                _record_probe_error(error)
                # 第八轮 C1b: wmic 在新 Windows 已被移除（MS 已弃用）—— 进程探测
                # 源在目标 OS 静默失效必须留痕, 否则 QMT 定位链无声少一环。
                logger.warning(
                    "wmic 不可用（已从系统移除）—— QMT 进程探测跳过, 仅剩 registry/盘扫/包路径"
                )
            except (OSError, subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
                _record_probe_error(error)
                logger.debug("wmic 路径查询失败按跳过该进程: %r", target_name, exc_info=True)
                pass

    return results


def _infer_from_xtquant_package() -> str | None:
    """若 xtquant 已 pip 安装，尝试从 xtdata 模块推断 QMT 安装根目录.

    xtdata 连接后会通过 ``xtdata.get_data_dir()`` 返回 ``userdata_mini/datadir``,
    其父目录向上两级即 QMT 根目录 (root/userdata_mini/datadir → root/).

    Returns:
        QMT 根目录路径, 或 None.
    """
    xtdata_imported = False
    root = None
    try:
        from xtquant import xtdata

        xtdata_imported = True
        if getattr(xtdata, "__file__", None) is not None:
            # 官方接口返回本地数据路径；异常由发现入口统一记录。
            data_dir = xtdata.get_data_dir()
            if data_dir:
                parent = os.path.dirname(os.path.normpath(data_dir))
                candidate = os.path.dirname(parent)
                if os.path.isdir(os.path.join(candidate, _USERDATA_MINI_DIRNAME)):
                    root = candidate
    except Exception as error:
        missing_package = (
            not xtdata_imported
            and isinstance(error, ModuleNotFoundError)
            and error.name == "xtquant"
        )
        if not missing_package:
            _record_probe_error(error)
            logger.debug("xtquant 数据目录探测失败", exc_info=True)
    return root


def _find_xtminiqmt_exe(root: str) -> str | None:
    """在候选根目录下定位 ``XtMiniQmt.exe``（bin.x64 / bin / 根）.

    Returns:
        可执行文件绝对路径, 或 None.
    """
    for rel in _XTMINIQMT_RELATIVE_PATHS:
        candidate = os.path.join(root, rel)
        if os.path.isfile(candidate):
            return os.path.normpath(candidate)
    return None


def _is_named_miniqmt(root: str) -> bool:
    """目录名是否明确写成 MiniQMT / XtMiniQmt（相对券商品牌 QMT 优先）."""
    name = os.path.basename(root).lower()
    return "miniqmt" in name or "xtminiqmt" in name


def _is_broker_qmt_brand(root: str) -> bool:
    """目录名是否是券商品牌 QMT（华鑫/浙商/国金等），且未自称 MiniQMT."""
    if _is_named_miniqmt(root):
        return False
    name = os.path.basename(root)
    return any(brand in name for brand in ("华鑫", "浙商", "国金"))


def _validate_candidate(root: str) -> bool:
    """验证候选目录是否是有效的 MiniQMT 安装根目录.

    条件: 同时存在 ``userdata_mini/`` 与 ``XtMiniQmt.exe``.
    仅有 userdata_mini 的完整 QMT / 残留数据目录不算 MiniQMT.
    """
    mini_path = os.path.join(root, _USERDATA_MINI_DIRNAME)
    if not os.path.isdir(mini_path):
        return False
    return _find_xtminiqmt_exe(root) is not None


class QmtInstallInfo:
    """QMT 安装信息结构化结果."""

    def __init__(
        self,
        root_dir: str,
        userdata_dir: str,
        source: str,
        datadir: str | None = None,
        exe_path: str | None = None,
    ):
        self.root_dir: str = root_dir  # QMT 安装根目录
        self.userdata_dir: str = userdata_dir  # userdata_mini 路径
        self.datadir: str = datadir or os.path.join(userdata_dir, "datadir")  # 行情缓存目录
        self.source: str = source  # 探测来源 (registry/disk_scan/process/xtquant_pkg)
        self.exe_path: str = exe_path or (_find_xtminiqmt_exe(root_dir) or "")

    def to_dict(self) -> dict:
        return {
            "root_dir": self.root_dir,
            "userdata_dir": self.userdata_dir,
            "datadir": self.datadir,
            "source": self.source,
            "exe_path": self.exe_path,
        }

    def __repr__(self) -> str:
        return f"QmtInstallInfo(root={self.root_dir!r}, source={self.source!r})"


def find_qmt_installations(*, raise_on_failure: bool = False) -> list[QmtInstallInfo]:
    """探测本机所有 QMT 安装位置.

    按优先级依次尝试: 注册表 → 磁盘扫描 → 运行进程 → xtquant 包推断.
    返回去重后所有包含 ``userdata_mini/`` 的有效安装。

    Returns:
        ``QmtInstallInfo`` 列表, 可能为空 (探测不到时也不抛异常, 交上层给用户提示).
    """
    found: list[QmtInstallInfo] = []
    seen_roots: set[str] = set()
    probe_errors: list[Exception] = []

    def _add(root: str, source: str) -> None:
        root = os.path.normpath(root)
        if root in seen_roots:
            return
        if not _validate_candidate(root):
            return
        seen_roots.add(root)
        found.append(
            QmtInstallInfo(
                root_dir=root,
                userdata_dir=os.path.join(root, _USERDATA_MINI_DIRNAME),
                source=source,
                exe_path=_find_xtminiqmt_exe(root),
            )
        )

    # 1. 注册表
    # P2 (独立审计 2026-08-13): 每个探测源独立 try/except 兜底 —— 本函数契约
    # 「探测不到时也不抛异常」, 但任一探测源内部异常 (如 reg 输出解码失败被
    # reader 线程吞成 None 后 TypeError) 此前会直接击穿整个探测 → 前端拿不到
    # 「未检测到」的优雅降级提示。单源失败只跳过该源, 其余源继续.
    for _probe, _source in (
        (_read_registry_uninstall, "registry"),
        (_scan_disk_roots, "disk_scan"),
        (_probe_running_qmt_process, "process"),
    ):
        token = _probe_errors.set(probe_errors)
        try:
            for path in _probe():
                _add(path, _source)
        except Exception as e:  # 探测源失败仅跳过该源 (契约: 不抛异常)
            logger.warning("QMT 探测源 %s 失败 (non-fatal): %s", _source, e)
            probe_errors.append(e)
        finally:
            _probe_errors.reset(token)

    # 4. xtquant 包推断
    token = _probe_errors.set(probe_errors)
    try:
        inferred = _infer_from_xtquant_package()
    except Exception as e:
        logger.warning("QMT 探测源 xtquant_pkg 失败 (non-fatal): %s", e)
        probe_errors.append(e)
        inferred = None
    finally:
        _probe_errors.reset(token)
    if inferred:
        _add(inferred, "xtquant_pkg")

    if not found:
        if raise_on_failure and probe_errors:
            raise RuntimeError("MiniQMT 探测未完成") from probe_errors[0]
        logger.warning(
            "未检测到 MiniQMT 安装（须同时有 userdata_mini/ 与 XtMiniQmt.exe）。"
            "券商完整 QMT / 仅有数据目录的残留不算 MiniQMT。"
            "请安装并启动迅投 MiniQMT（XtMiniQmt.exe）后重试。"
        )

    return found


def find_primary_qmt(installs: list[QmtInstallInfo] | None = None) -> QmtInstallInfo | None:
    """返回最优 MiniQMT 安装.

    排序：目录名自称 MiniQMT 优先于券商品牌 QMT；同档再按
    registry > process > disk_scan > xtquant_pkg.

    Returns:
        ``QmtInstallInfo`` 或 ``None``.
    """
    if installs is None:
        installs = find_qmt_installations()
    if not installs:
        return None

    # 优先级: registry > process > disk_scan > xtquant_pkg
    priority = {"registry": 0, "process": 1, "disk_scan": 2, "xtquant_pkg": 3}
    installs.sort(
        key=lambda i: (
            0 if _is_named_miniqmt(i.root_dir) else 1,
            1 if _is_broker_qmt_brand(i.root_dir) else 0,
            priority.get(i.source, 99),
        )
    )
    return installs[0]


def format_qmt_findings(installs: list[QmtInstallInfo]) -> str:
    """将探测结果格式化为人类可读字符串 (供前端/日志展示)."""
    if not installs:
        return "未检测到 MiniQMT 安装。"
    lines = [f"检测到 {len(installs)} 个 MiniQMT 安装:"]
    for i, info in enumerate(installs, 1):
        exe_line = f"\n      XtMiniQmt:     {info.exe_path}" if info.exe_path else ""
        lines.append(
            f"  [{i}] {info.root_dir}\n"
            f"      userdata_mini: {info.userdata_dir}\n"
            f"      datadir:       {info.datadir}\n"
            f"      来源:          {info.source}"
            f"{exe_line}"
        )
    return "\n".join(lines)


def detect_and_configure_env(installs: list[QmtInstallInfo] | None = None) -> dict | None:
    """一键探测并返回可直接注入环境变量的配置 dict.

    供启动脚本/前端 Tauri 命令调用, 免除用户手工设 ``XTQUANT_USERDATA_DIR``。

    Returns:
        ``{"XTQUANT_USERDATA_DIR": ..., "XTQUANT_DATA_ENABLED": "1", ...}``
        或 ``None`` (未检测到时).
    """
    primary = find_primary_qmt() if installs is None else find_primary_qmt(installs)
    if primary is None:
        return None

    return {
        "XTQUANT_USERDATA_DIR": primary.userdata_dir,
        "XTQUANT_DATA_ENABLED": "1",
        "XTQUANT_ONLY": "1",
        "XTQUANT_WHOLE_MARKET": "1",
        "XTQUANT_SUBSCRIBE_MODE": "callback",
        "XTQUANT_CONN_MODE": "local",
        "XTQUANT_TRADER_ENABLED": "1",
        # 第八轮 C1b-4: 删 _QMT_ROOT_DIR/_QMT_DATADIR/_QMT_DETECT_SOURCE 三键
        # （生产零消费, 探测来源已由 detect 日志留痕）。
    }


def detect_and_configure_env_fallback() -> dict[str, str] | None:
    """现有探测链为空时的 ``userdata_mini`` 兜底（xtquant 数据自愈，2026-12-03）。

    现场事故：MiniQMT 装在 ``D:\\QMT``，常规四源 finder 未命中 ⇒ launcher 未注入
    ``XTQUANT_USERDATA_DIR`` / ``XTQUANT_DATA_ENABLED=1`` ⇒ HFT 引擎「前置地址未配置」
    退出。本函数只在 :func:`find_qmt_installations` **正常返回空**（探测器未抛错）
    时被 launcher 调用，候选顺序与探测口径见
    ``my_trader_pkg.common.xtquant_selfheal_io.iter_userdata_candidates``：

    ① ``XTQUANT_USERDATA_DIR`` 环境变量；② 常见安装路径；③ 运行中 XtMiniQmt.exe
    进程路径；④ 注册表 uninstall ``InstallLocation``。命中即构造最小三键 env 并
    best-effort 持久化 ``HKCU\\Environment``（失败仅告警，不影响本次启动）。

    Returns:
        最小注入 env（三键）或 ``None``（四源全部未命中）。
    """
    from my_trader_pkg.common import xtquant_selfheal_io as selfheal_io

    userdata_dir = selfheal_io.detect_userdata_dir()
    if not userdata_dir:
        return None
    env = selfheal_io.build_xtquant_env(userdata_dir)
    persisted = False
    try:
        persisted = selfheal_io.persist_user_env(
            {
                selfheal_io.XTQUANT_USERDATA_DIR_ENV: userdata_dir,
                selfheal_io.XTQUANT_DATA_ENABLED_ENV: "1",
            }
        )
    except Exception:  # 持久化失败仅告警：本次启动用进程内 env，不影响引擎注入
        logger.warning(
            "userdata_mini 兜底命中后持久化用户环境变量失败（仅告警，不影响本次启动）",
            exc_info=True,
        )
    logger.info(
        "MiniQMT 常规探测为空，按 userdata_mini 兜底命中: %s（用户环境变量持久化=%s）",
        userdata_dir,
        "成功" if persisted else "尽力而为失败",
    )
    return env
