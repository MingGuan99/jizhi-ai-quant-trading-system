"""主机资源水位与时钟漂移采样（R10-B-2 / R10-C-4 / R10-C-5，2026-09-22 第十轮复核）。

## 覆盖的三个缺口

- **R10-B-2**：行情缓存（QMT ``userdata_mini/datadir``）与运行期磁盘水位零监控 ——
  只有启动一次的 ``DiskSpaceCheck``，且不含 QMT 数据盘；磁盘写满会把 SQLite 写失败
  误判成「本地抖动」进而把柜台熔断器打到 OPEN（``submit_order_impl.py`` 已有实证注释）。
- **R10-C-5**：运行期无内存水位感知 —— 客户机被其他软件挤爆后四进程被 OOM/换页拖死，
  看门狗只能事后重启。
- **R10-C-4**：系统时钟漂移/回拨无检测 —— 条件单 ``TIME_AT``、EOD 日界、审计链时间戳
  全部静默错位，且无任何信号让人发现「是钟错了」。

## 设计要点

- 纯采样 + 跳变判定，除读磁盘/内存统计外无副作用，便于单测；
- **跳变语义**：进入低水位/高漂移只报一次，恢复再报一次（防「恒红指标」式刷屏）；
- 阈值可由 env 覆盖；采样失败（权限/路径不存在）按「未知」跳过该路径 ——
  绝不用未知值冒充「达标」或「告警」；
- 时钟漂移估算取**窗口内最小增量** ``min(local_wall − exchange_ts)``：最小时延样本
  最接近真实钟差，避免把行情积压误报成钟漂；文案对两种成因如实并列，不假装能分辨。
"""

from __future__ import annotations

import logging
import os
import shutil
import time
from collections import deque
from dataclasses import dataclass
from pathlib import Path

from my_trader_pkg.env_utils import env_str_raw

logger = logging.getLogger(__name__)

#: 默认阈值（env 可覆盖）
DEFAULT_DISK_MIN_FREE_PCT = 10.0
DEFAULT_DISK_MIN_FREE_GB = 2.0
DEFAULT_MEM_MIN_AVAILABLE_MB = 300.0
DEFAULT_CLOCK_DRIFT_THRESHOLD_SEC = 2.0
#: 行情缓存容量上限（GB）；**默认 0 = 不启用**（R10-B-2 只要求「约定上限」，
#: 具体阈值属客户环境决策，平台不预设 —— 先给能力与可见性，不替客户定数）
DEFAULT_CACHE_MAX_GB = 0.0
#: 目录占用 TTL 缓存时长（秒）—— datadir 单市场分钟线 2.4 万+ 文件，逐次扫描会把
#: 「关于」页拖到秒级；占用属展示数据，60s 陈旧完全可接受
DEFAULT_USAGE_CACHE_TTL_SEC = 60.0
#: 漂移判定需要的连续命中样本数（防单次积压脉冲误报）
DEFAULT_CLOCK_DRIFT_MIN_SAMPLES = 5
#: 漂移估算窗口（保留最近 N 个样本取最小值）
_DRIFT_WINDOW = 240


@dataclass(frozen=True)
class DiskSample:
    """单个路径的磁盘水位（``None`` 表示采样失败/路径不可达）。"""

    label: str
    path: str
    free_gb: float | None
    pct_free: float | None

    @property
    def ok(self) -> bool:
        return self.free_gb is not None


@dataclass(frozen=True)
class MemorySample:
    """主机可用内存（``None`` 表示采样失败）。"""

    available_mb: float | None
    pct_available: float | None

    @property
    def ok(self) -> bool:
        return self.available_mb is not None


@dataclass(frozen=True)
class DirUsage:
    """单个目录的占用（``total_bytes is None`` 表示采样失败）。

    R10-B-2 的「占用查看」此前**名不副实**：``sample_disk`` 回答的是「这个盘还剩
    多少」，不是「行情缓存占了多少」—— 两者会同时为真（盘大但缓存已吃掉几百 GB）。
    """

    label: str
    path: str
    total_bytes: int | None
    file_count: int | None
    oldest_mtime: float | None
    newest_mtime: float | None

    @property
    def ok(self) -> bool:
        return self.total_bytes is not None

    @property
    def total_gb(self) -> float | None:
        return None if self.total_bytes is None else self.total_bytes / (1024**3)


def dir_usage(path: Path | str, *, label: str = "") -> DirUsage:
    """递归统计目录占用：总字节 + 文件数 + mtime 极值。

    设计取舍：

    - 走 ``os.scandir`` 迭代栈而非 ``rglob``：行情缓存单市场分钟线就有 2.4 万+
      文件（``.trae/rules/xtquant_datadir.md`` §1 实地勘验），逐条 ``stat`` 的
      总量必须可控；
    - **不跟随符号链接**（``follow_symlinks=False``）：机器上的 junction/软链
      会造出环，递归跟随即死循环；
    - 单条目 ``OSError`` **跳过而非整体失败**：占用是**展示**用途，「少数文件读不到」
      不该让整页空白；但**一条都读不到**时按「未知」返回 ``None`` 而不报 0 GB
      —— 0 会被读成「缓存是空的」，是比不报更坏的假绿；
    - mtime 极值一并返回：后续按 LRU 清理时复用同一趟扫描，不二次遍历。
    """
    root = Path(path)
    try:
        is_dir = root.is_dir()
    except OSError:
        is_dir = False
    if not is_dir:
        return DirUsage(
            label=label,
            path=str(root),
            total_bytes=None,
            file_count=None,
            oldest_mtime=None,
            newest_mtime=None,
        )

    total = 0
    files = 0
    oldest: float | None = None
    newest: float | None = None
    readable = False
    stack: list[Path] = [root]
    while stack:
        current = stack.pop()
        try:
            with os.scandir(current) as it:
                entries = list(it)
            readable = True
        except OSError as e:
            logger.debug("目录占用采样跳过不可读目录 %s: %s", current, e)
            continue
        for entry in entries:
            try:
                if entry.is_dir(follow_symlinks=False):
                    stack.append(Path(entry.path))
                    continue
                if not entry.is_file(follow_symlinks=False):
                    continue
                st = entry.stat(follow_symlinks=False)
            except OSError as e:
                logger.debug("目录占用采样跳过条目 %s: %s", entry.path, e)
                continue
            total += int(st.st_size)
            files += 1
            mt = float(st.st_mtime)
            if oldest is None or mt < oldest:
                oldest = mt
            if newest is None or mt > newest:
                newest = mt

    if not readable:
        return DirUsage(
            label=label,
            path=str(root),
            total_bytes=None,
            file_count=None,
            oldest_mtime=None,
            newest_mtime=None,
        )
    return DirUsage(
        label=label,
        path=str(root),
        total_bytes=total,
        file_count=files,
        oldest_mtime=oldest,
        newest_mtime=newest,
    )


def sample_dir_usage(paths: dict[str, Path | str]) -> list[DirUsage]:
    """按 ``{标签: 路径}`` 批量统计目录占用（逐条独立，互不阻断）。"""
    return [dir_usage(raw_path, label=label) for label, raw_path in paths.items()]


#: 进程内目录占用缓存：``{label\x00path: (采样时刻, 结果)}``
_usage_cache: dict[str, tuple[float, DirUsage]] = {}


def cached_dir_usage(
    path: Path | str,
    *,
    label: str = "",
    ttl_sec: float = DEFAULT_USAGE_CACHE_TTL_SEC,
    now: float | None = None,
) -> DirUsage:
    """带 TTL 的 ``dir_usage``（Web 展示面用；同路径 TTL 内复用上次结果）。

    ``ttl_sec <= 0`` ⇒ 不读也不写缓存（每次直算）—— 测试与「强制刷新」用。
    ``now`` 可注入（测试里免 sleep）。

    缓存只存**展示用**的目录占用，不进任何控制流：告警与清理各自独立采样，
    不因缓存陈旧而漏判。
    """
    key = f"{label}\x00{path}"
    ts = time.monotonic() if now is None else float(now)
    if ttl_sec > 0:
        hit = _usage_cache.get(key)
        if hit is not None and ts - hit[0] < ttl_sec:
            return hit[1]
    result = dir_usage(path, label=label)
    if ttl_sec > 0:
        _usage_cache[key] = (ts, result)
    return result


def clear_usage_cache() -> None:
    """清空目录占用缓存（测试隔离 / 手动强制刷新）。"""
    _usage_cache.clear()


def _env_float_raw(name: str, default: float) -> float:
    """直读进程环境的浮点读取（env_utils 无 *_raw 浮点版本，本模块局部实现）。

    「显式设置」语义键必须直读进程环境：``env_float`` 的 ConfigManager 第二优先级
    会把首次冻结快照里的旧值回声回来（``env_utils.py:221-230`` 登记的 2026-08-26
    实证教训）。解析失败/空值回落 ``default``，不抛。
    """
    raw = env_str_raw(name, "").strip()
    if not raw:
        return float(default)
    try:
        return float(raw)
    except ValueError:
        logger.warning("%s=%r 非法，回落默认 %s", name, raw, default)
        return float(default)


def disk_thresholds() -> tuple[float, float]:
    """返回 ``(min_free_pct, min_free_gb)``（env 覆盖，非法/非正回落默认）。"""
    pct = _env_float_raw("MT_DISK_MIN_FREE_PCT", DEFAULT_DISK_MIN_FREE_PCT)
    gb = _env_float_raw("MT_DISK_MIN_FREE_GB", DEFAULT_DISK_MIN_FREE_GB)
    if pct <= 0:
        pct = DEFAULT_DISK_MIN_FREE_PCT
    if gb <= 0:
        gb = DEFAULT_DISK_MIN_FREE_GB
    return pct, gb


def mem_threshold_mb() -> float:
    """可用内存下限（MB，env 覆盖，非法/非正回落默认）。"""
    mb = _env_float_raw("MT_MEM_MIN_AVAILABLE_MB", DEFAULT_MEM_MIN_AVAILABLE_MB)
    return mb if mb > 0 else DEFAULT_MEM_MIN_AVAILABLE_MB


def clock_drift_threshold_sec() -> float:
    """时钟漂移告警阈值（秒，env 覆盖，非法/非正回落默认）。"""
    th = _env_float_raw("MT_CLOCK_DRIFT_THRESHOLD_SEC", DEFAULT_CLOCK_DRIFT_THRESHOLD_SEC)
    return th if th > 0 else DEFAULT_CLOCK_DRIFT_THRESHOLD_SEC


def cache_max_gb() -> float:
    """行情缓存容量告警上限（GB，env ``XTQUANT_DATA_CACHE_MAX_GB``）。

    返回 ``<= 0`` 表示**不启用**该告警 —— 这是默认值，不是错误（见模块常量注释）。
    """
    return _env_float_raw("XTQUANT_DATA_CACHE_MAX_GB", DEFAULT_CACHE_MAX_GB)


def sample_disk(paths: dict[str, Path | str]) -> list[DiskSample]:
    """按 ``{标签: 路径}`` 采样磁盘水位；路径不存在时沿父目录上溯到最近已存在祖先。

    上溯是必要的：发行形态下 data/logs 目录可能尚未创建，但**它们将要落盘的盘**才是
    真正要盯的对象。
    """
    samples: list[DiskSample] = []
    for label, raw_path in paths.items():
        p = Path(raw_path)
        probe = p
        for _ in range(8):
            if probe.exists():
                break
            if probe.parent == probe:
                break
            probe = probe.parent
        try:
            usage = shutil.disk_usage(probe)
        except OSError as e:
            logger.debug("磁盘水位采样失败 %s (%s): %s", label, probe, e)
            samples.append(DiskSample(label=label, path=str(p), free_gb=None, pct_free=None))
            continue
        total = float(usage.total)
        pct = (float(usage.free) / total * 100.0) if total > 0 else None
        samples.append(
            DiskSample(
                label=label,
                path=str(p),
                free_gb=float(usage.free) / (1024**3),
                pct_free=pct,
            )
        )
    return samples


def sample_memory() -> MemorySample:
    """采样主机可用内存（psutil；不可用返回空样本，不猜）。"""
    try:
        import psutil

        vm = psutil.virtual_memory()
        total = float(vm.total)
        available = float(vm.available)
        return MemorySample(
            available_mb=available / (1024**2),
            pct_available=(available / total * 100.0) if total > 0 else None,
        )
    except Exception as e:
        logger.debug("内存水位采样失败: %s", e)
        return MemorySample(available_mb=None, pct_available=None)


def qmt_data_paths() -> dict[str, Path]:
    """QMT 数据盘采样点（R10-B-2：行情缓存只增不减，此前完全不在监控面内）。

    依据 QMT 安装区 ``userdata_mini``（``XTQUANT_USERDATA_DIR``）：采样其
    ``datadir``（行情缓存落点）与安装区本身；env 缺失返回空 dict（不猜路径）。
    """
    userdata = env_str_raw("XTQUANT_USERDATA_DIR", "").strip()
    if not userdata:
        return {}
    base = Path(userdata)
    return {
        "QMT 行情缓存盘": base / "datadir",
        "QMT 安装盘": base,
    }


class ResourceGuard:
    """磁盘/内存水位跳变判定（进入低水位与恢复各报一次）。"""

    def __init__(
        self,
        *,
        min_free_pct: float | None = None,
        min_free_gb: float | None = None,
        min_available_mb: float | None = None,
    ) -> None:
        _pct, _gb = disk_thresholds()
        self.min_free_pct = _pct if min_free_pct is None else float(min_free_pct)
        self.min_free_gb = _gb if min_free_gb is None else float(min_free_gb)
        self.min_available_mb = (
            mem_threshold_mb() if min_available_mb is None else float(min_available_mb)
        )
        self._disk_low: set[str] = set()
        self._mem_low = False
        self._cache_over: set[str] = set()

    def evaluate(
        self,
        *,
        disk_samples: list[DiskSample],
        memory: MemorySample,
        dir_samples: list[DirUsage] | None = None,
    ) -> list[tuple[str, str]]:
        """返回跳变事件 ``[(kind, message)]``。

        kind：``disk:<label>``（进入低水位）/ ``disk_ok:<label>``（恢复）/
        ``mem`` / ``mem_ok`` / ``cache:<label>`` / ``cache_ok:<label>``。

        ``dir_samples`` 为**可选**新增面（R10-B-2 缓存容量）：不传即与旧行为完全
        一致，既有调用方（引擎 ``resource_guard_loop``）无需改动；缓存上限
        ``<= 0`` 时一律不判 —— 「没设上限」不等于「上限为 0 GB」。
        """
        events: list[tuple[str, str]] = []
        for s in disk_samples:
            if s.free_gb is None:
                continue
            low = (s.pct_free is not None and s.pct_free < self.min_free_pct) or (
                s.free_gb < self.min_free_gb
            )
            if low and s.label not in self._disk_low:
                self._disk_low.add(s.label)
                pct_txt = "未知" if s.pct_free is None else f"{s.pct_free:.1f}%"
                events.append(
                    (
                        f"disk:{s.label}",
                        f"{s.label} 剩余 {s.free_gb:.1f} GB（{pct_txt}），低于阈值 "
                        f"{self.min_free_gb:.1f} GB / {self.min_free_pct:.0f}% → {s.path}",
                    )
                )
            elif not low and s.label in self._disk_low:
                self._disk_low.discard(s.label)
                events.append(
                    (
                        f"disk_ok:{s.label}",
                        f"{s.label} 磁盘水位恢复：剩余 {s.free_gb:.1f} GB",
                    )
                )
        if memory.available_mb is not None:
            low_mem = memory.available_mb < self.min_available_mb
            if low_mem and not self._mem_low:
                self._mem_low = True
                events.append(
                    (
                        "mem",
                        f"可用内存仅 {memory.available_mb:.0f} MB，低于阈值 "
                        f"{self.min_available_mb:.0f} MB（四进程可能被换页拖慢/被杀）",
                    )
                )
            elif not low_mem and self._mem_low:
                self._mem_low = False
                events.append(("mem_ok", f"可用内存恢复：{memory.available_mb:.0f} MB"))
        limit_gb = cache_max_gb()
        if limit_gb > 0:
            for d in dir_samples or []:
                if d.total_gb is None:
                    continue
                key = f"cache:{d.label}"
                if d.total_gb > limit_gb and key not in self._cache_over:
                    self._cache_over.add(key)
                    events.append(
                        (
                            key,
                            f"{d.label} 已占用 {d.total_gb:.1f} GB，超过上限 "
                            f"{limit_gb:.1f} GB → {d.path}"
                            "（「关于」页可查看占用；清理请走受控脚本，勿手工删 .DAT）",
                        )
                    )
                elif d.total_gb <= limit_gb and key in self._cache_over:
                    self._cache_over.discard(key)
                    events.append(
                        (
                            f"cache_ok:{d.label}",
                            f"{d.label} 占用回落到 {d.total_gb:.1f} GB（上限 {limit_gb:.1f} GB）",
                        )
                    )
        return events


class ClockDriftEstimator:
    """以「本地到达时刻 − 交易所时间戳」的最小值估算钟差（R10-C-4）。

    输入单位统一为秒（浮点）。窗口内取最小值：最小时延样本最接近真实钟差；
    行情积压会抬高单次增量，但很少能持续压低最小样本，因此需要
    ``min_samples`` 个连续命中才判「疑似漂移」。
    """

    def __init__(
        self,
        *,
        threshold_sec: float | None = None,
        min_samples: int = DEFAULT_CLOCK_DRIFT_MIN_SAMPLES,
        window: int = _DRIFT_WINDOW,
    ) -> None:
        self.threshold_sec = (
            clock_drift_threshold_sec() if threshold_sec is None else float(threshold_sec)
        )
        self.min_samples = max(1, int(min_samples))
        self._deltas: deque[float] = deque(maxlen=max(1, int(window)))
        self._hits = 0
        self._suspected = False

    def note(self, *, exchange_sec: float, local_wall_sec: float) -> None:
        """登记一个样本（交易所时间戳与本地到达时刻，单位秒）。"""
        delta = float(local_wall_sec) - float(exchange_sec)
        # 负增量（本地早于交易所）在真实系统里通常意味着 ts_event 用了本地钟或
        # 时钟回拨 —— 同样纳入窗口，最小值可能是负值。
        # 24h 审计清偿（2026-09-22，F-D-03）：时钟跳变后，min() 会被窗口内
        # （maxlen=240，默认 60s 采样 ≈ 4 小时）的**跳变前旧样本**压住，漂移/
        # 回拨告警最长延迟 240 轮才可能触发 —— 单样本相对当前最小值位移超过阈值
        # 即判「钟已跳变」，丢弃旧样本以新样本重播种：min 立即反映跳变后钟差，
        # 连续命中计数随之快速满足。行情积压脉冲（单向抬高）最多制造一次孤立
        # 命中，随后样本回落会再次清窗，min_samples 连续命中不被满足 —— 不误报。
        if self._deltas and abs(delta - min(self._deltas)) > self.threshold_sec:
            self._deltas.clear()
            self._hits = 0
        self._deltas.append(delta)

    @property
    def sample_count(self) -> int:
        return len(self._deltas)

    def estimate_sec(self) -> float | None:
        """窗口内最小增量（秒）；无样本返回 ``None``。"""
        if not self._deltas:
            return None
        return min(self._deltas)

    def evaluate(self) -> tuple[bool, float | None, str | None]:
        """返回 ``(suspected, estimate_sec, transition)``。

        ``transition`` ∈ ``{"drift", "recovered", None}``：跳变时刻各报一次。
        """
        est = self.estimate_sec()
        if est is None:
            return self._suspected, None, None
        if abs(est) > self.threshold_sec:
            self._hits += 1
            if self._hits >= self.min_samples and not self._suspected:
                self._suspected = True
                return True, est, "drift"
        else:
            self._hits = 0
            if self._suspected:
                self._suspected = False
                return False, est, "recovered"
        return self._suspected, est, None

    def reset(self) -> None:
        """清空窗口与状态（测试隔离/手动吞掉一次已知跳变）。"""
        self._deltas.clear()
        self._hits = 0
        self._suspected = False
