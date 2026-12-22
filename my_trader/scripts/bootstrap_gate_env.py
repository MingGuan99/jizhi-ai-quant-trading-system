"""门禁环境供给器 bootstrap_gate_env —— 给 local_gate 提供隔离、稳定、零重建的 gate-venv。

为什么有这个脚本
----------------
全量本地门禁 (local_gate.py 的 pytest) 需要一个装齐依赖 (含 nautilus_trader) 的
3.13 venv（P1-b 起）。但项目原有的共享 ``my_trader/.venv`` 有三个致命脆弱点:

1. **被并行 session 清空**: 别的 session 跑 ``uv sync`` 会先清空 .venv 再重装,
   正在跑全量 pytest 的本会话被连累 (实测主 venv 一度只剩 11 个包、连 nautilus
   都没了)。历史上曾出现 nautilus 版本漂移 (磁盘源 vs pyproject pin 不一致),
   ``uv sync`` 解析直接失败,失败前已把 .venv 清空 —— 这就是"共享 venv 被清空"。
2. **nautilus editable 构建脆弱/慢**: nautilus 用 poetry-core + Cython + Rust 全量
   构建 (build.py, COPY_TO_SOURCE=true),每次 ``uv sync`` 都重编整套 Cython/Rust,
   Windows 上慢且易失败。而磁盘源树里其实**已经编好了 .pyd**。
3. **``../nautilus_trader`` 相对路径只在主工作树成立**: 从
   ``.claude/worktrees/<名>/my_trader`` 解析 ``../nautilus_trader`` 指向不存在的目录。

本脚本造一个**专用 gate-venv**,从根上规避以上三点:

- 位置独立 (默认 ``<规范根>/.gate-venv``),**永不 ``uv sync``**,只增量
  ``uv pip install`` → 不会被清空。
- nautilus_trader / xtquant **不走 editable 构建**,改用 ``.pth`` 复用磁盘上已编好的
  ``.pyd`` → 零 Cython/Rust 重编。
- 用**规范根绝对路径**定位 nautilus/xtquant 源 → 从任意 worktree 都成立。
- 供给阶段加跨进程文件锁,多 session 并发只一个真正供给,其余复用。
- manifest + 健康探针做幂等快路径,健康则秒回。

用法
----
  python scripts/bootstrap_gate_env.py            # 确保 gate-venv 就绪 (幂等)
  python scripts/bootstrap_gate_env.py --force    # 强制重供给 (忽略健康探针)
  python scripts/bootstrap_gate_env.py --print    # 只打印 gate-venv 的 python 路径
  python scripts/bootstrap_gate_env.py --probe    # 只跑完整性/可写性探针并打印结果

被 ``local_gate.py`` import 时调 ``ensure_gate_env()`` 即可拿到 gate-py 绝对路径。
供给链在启动前做**完整性级别 + 可写性**探针（2026-11-23）：命中 Low 完整性桶时先自动
复制到无 Low 标签的 Medium 镜像并重验；修复失败则 fail-closed，禁止把写盘拒绝伪装成代码红。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path

_SCRIPTS = Path(__file__).resolve().parent
if str(_SCRIPTS) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS))

from git_bin import resolve_git_bin  # noqa: E402

# P1-b（2026-10-28）：uv trampoline venv 的 python.exe（uv venv 造的 .venv/
# gate-venv 均是）启动时会给子进程注入 ``PYTHONHOME=<驱动 venv 的 base 安装树>``
# （``UV_INTERNAL__PYTHONHOME`` 同源）。驱动方与 gate-venv 同为 3.12 时无害；
# P1-b 后驱动 3.12 / gate-venv 3.13 版本分裂，探针/ensurepip 子进程会被强塞
# 3.12 stdlib 配 3.13 解释器 → ``SRE module mismatch``（供给与探针全崩，
# 实测 2026-10-28 三轮 fast 均红于此）。本模块被 local_gate import 即净化进程
# 环境：后续所有 subprocess 不再交叉污染（正常解释器不依赖 PYTHONHOME，
# 设着才是异常态；uv trampoline 的引导用值只该作用于它自己 spawn 的那次）。
for _pollutant in ("PYTHONHOME", "UV_INTERNAL__PYTHONHOME"):
    os.environ.pop(_pollutant, None)
del _pollutant

# 2026-11-23: 门禁子进程统一 UTF-8。Windows 控制台默认代码页（实测 cp1252/GBK）会让
# 中文日志/测试输出抛 UnicodeEncodeError，把整批打成假红（实测 fast-r2 轮 14 行栈）。
# 本模块是所有门禁入口（local_gate / CLI）的必经导入点，setdefault 只在宿主未显式
# 指定时兜底；显式 PYTHONUTF8=0 或其它 PYTHONIOENCODING 仍以宿主意愿为准。
# gate_child_env 另给 local_gate 显式构造的子进程 env 用同一口径（单点，不双实现）。
os.environ.setdefault("PYTHONUTF8", "1")
os.environ.setdefault("PYTHONIOENCODING", "utf-8")

# Windows 控制台默认 GBK, 下面的中文/符号会触发 UnicodeEncodeError 让脚本崩。
# 与 scripts/local_gate.py / check_module_coverage.py 同款避雷。
if sys.platform == "win32" and hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[union-attr]
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[union-attr]

# 本脚本位于 my_trader/scripts/bootstrap_gate_env.py → 项目根 (my_trader) 是上两级。
REPO = Path(__file__).resolve().parent.parent

# ED-G01 / AR-03 收口 (2026-09-22): 单飞 O_EXCL pid 锁统一走共享原语
# my_trader_pkg/common/singleflight_lock.py（唯一定义点，包域轻量 stdlib-only）。
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))
from my_trader_pkg.common.tz_utils import now_cn as _project_now_cn
from my_trader_pkg.common.singleflight_lock import SingleFlightPidLock  # noqa: E402

# 健康探针要确认可导入的关键模块 (缺一即判不健康 → 重供给)。
# nautilus_trader 会被真正 import (走 .pyd),其余只查 spec 存在即可。
HEALTH_IMPORTS = [
    "nautilus_trader",
    "pytest",
    "ruff",
    "mypy",
    "coverage",
    "fastapi",
    "pydantic",  # web_monitor/schemas 顶层 import; 缺则 pytest 收集 ERROR
    "httpx",
    "hypothesis",
    "numpy",
    "msgspec",  # nautilus hard dep
    "portion",  # nautilus persistence.catalog hard dep
    "pandas",
    "pyiceberg",
    # 每个 extra 取 1~2 个代表模块, 让"装了但又被卸掉一部分"的破损环境也能被探针抓到
    # (lock_sha/extras 名没变时的兜底; 注意 pyjwt 的导入名是 ``jwt`` 而非 ``pyjwt``)。
    "uvicorn",  # web / e2e
    "annotated_doc",  # FastAPI >=0.115 transitive runtime import used by web_monitor
    "bcrypt",  # web
    "jwt",  # web (pyjwt)
    "duckdb",  # e2e
    "websockets",  # e2e / 主依赖
    # openctp_ctp 随 ctp extra 纳入(NT1228 当时移除的前提「openctp-ctp 既不在 pyproject
    # extras 也不在 uv.lock」已失效: pyproject 已声明 ctp extra、uv.lock 已锁
    # openctp-ctp>=6.7.11, 故 F1(2026-10-25 用户裁决)把 ctp 纳入 DEFAULT_EXTRAS 并恢复本探针,
    # 让「装了但又被卸掉一部分」的 ctp 面也能被探针抓到。
    "openctp_ctp",  # ctp
    # openctp_tts 不在硬探针面：3.13 Windows 无 cp313 wheel（P1-b 已拆到 ctp-tts
    # extra）；3.12 需要 TTS 仿真面时装 --extra ctp-tts，缺失只输出 note 不 fail。
    "cryptography",  # credential_store AES-GCM; 缺则 web HTTP 批 auth 测试 fail-closed
    # redis 随 bigqmt-rpc extra 纳入(2026-11-12 L3 轮实证): 生产
    # adapters/xtquant/factories.py 内 ``import redis`` 构造 BigQMT 连接池,
    # test_xtquant_factories 的 10 项「配置透传不建连」用例在无该包时
    # setup 即 ImportError, 属缺了硬红而非缺失即 skip。redis 为纯 Python 轻包。
    "redis",  # bigqmt-rpc
]

# gate-venv 默认 extras —— 必须镜像"全量(not slow)测试 + 综合覆盖率≥70%"所需环境。
# dev/e2e/web 是测试基座 (pytest / pytest-cov / ruff / mypy / hypothesis / httpx /
# duckdb / pyarrow / fastapi / uvicorn / pyjwt / bcrypt ...), 恒装。其余按两条准则纳入:
#   (1) 缺了会让 pytest **收集 ERROR 中断**(模块顶层无守卫 import): 实测仅 iceberg
#       (pyiceberg) —— test_{iceberg_schemas,feature_*} 等顶层硬 import
#       pyiceberg, 缺则 collect ERROR (非 skip; 湖仓重设计 A4 已退役
#       factor_signal_writer 系测试, 清单随之收窄)。
#   (2) 其代码在 cov source (python / strategies) 内、且测试用 ``importorskip`` 守卫:
#       缺了测试 skip → 该代码零覆盖 → 拖低综合覆盖率击穿门禁。``ctp`` 即此类 ——
#       adapters/ctp (已并入 master, 数百行) 的 SPI 桥接测试 importorskip openctp_ctp;
#       openctp-ctp 是干净 cp312 预编 wheel (uv.lock 已锁), 无特殊源/无重依赖。
# 不纳入: xtquant(测试一律 mock; 装真包反而会让某些 importorskip 测试尝试连真 MiniQMT 而失败);
#         research(其脚本已在 [tool.coverage.run].omit 排除, 不进覆盖率分母, 且需 qlib 特殊源);
#         ai / kafka / edition / audit-worm-* / security(测试有 try-import 守卫即缺失即 skip,
#         其代码在基线覆盖率里本就未计入, 纳入只会装重依赖/特殊源拖慢供给)。
# lightgbm 按准则(1)纳入(2026-11-03 L3 轮实证): test_{model_artifact_persistence,shap_attribution,
#   predict_training_fingerprint} 顶层硬 import, 且 research/rolling_train 模块级硬 import 连带
#   test_{daily_alpha_signal_completion,phase2_t9_research_pure_helpers,research_rolling_train_killers_s1,
#   audit_regression/test_audit_n_group_rolling_consumer} 收集 ERROR 中断 core 分块 —— 属"缺了
#   收集中断"而非"缺失即 skip"(研究域可选依赖语义只对非门禁环境生效)。uv.lock 已锁 4.6.0,
#   干净 wheel 无特殊源。
DEFAULT_EXTRAS = ["dev", "e2e", "web", "lakehouse", "ctp", "lightgbm", "bigqmt-rpc"]

# 真 xtquant 适配器档位 (local_gate --with-xtquant-real): extras 追加 xtquant-real,
# 并用 XTQUANT_SRC (默认 <规范根>/xtquant_250807) 走 .pth 复用本地真包。
XTQUANT_REAL_EXTRA = "xtquant-real"


def resolve_extras(extras: Iterable[str] | None = None) -> list[str]:
    """解析供给 extras: 显式参数 > GATE_EXTRAS 环境变量(逗号分隔) > DEFAULT_EXTRAS。"""
    if extras is not None:
        return list(extras)
    env = os.environ.get("GATE_EXTRAS")
    if env:
        return [e.strip() for e in env.split(",") if e.strip()]
    return list(DEFAULT_EXTRAS)


def xtquant_source(root: Path | None = None) -> Path | None:
    """真 xtquant 源根: XTQUANT_SRC 环境变量优先, 其次 <规范根>/xtquant_250807。

    返回含 ``xtquant/`` 包的父目录; 找不到返回 None (.pth 不写悬空路径)。
    """
    root = root or canonical_root()
    env = os.environ.get("XTQUANT_SRC")
    cands = [Path(env)] if env else [xtquant_src(root)]
    for c in cands:
        if (c / "xtquant").is_dir():
            return c
    return None


# 走 .pth 复用已编 .pyd 的本地 path 包, 相对规范根:
#   nautilus_trader 包在 <根>/nautilus_trader/nautilus_trader → .pth 加 <根>/nautilus_trader
#   xtquant        包在 <根>/xtquant_250807/xtquant          → .pth 加 <根>/xtquant_250807
_PTH_FILENAME = "_gate_local_paths.pth"


# ── 路径解析 (全部以"规范根"为锚, 从任意 worktree 都成立) ──────────────────────


def _primary_checkout_root(repo: Path) -> Path | None:
    """linked git worktree 的 primary checkout 根 (共享 nautilus / gate-venv)。

    优先 ``--path-format=absolute``; 旧 git 不认该旗标时回退普通 ``--git-common-dir``。
    """
    if not repo.exists():
        return None
    git_bin = resolve_git_bin()
    if git_bin is None:
        return None
    for extra in (["--path-format=absolute"], []):
        try:
            r = subprocess.run(
                [git_bin, "-C", str(repo), "rev-parse", *extra, "--git-common-dir"],
                capture_output=True,
                text=True,
                errors="replace",
                timeout=15,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired):
            return None
        if r.returncode != 0 or not r.stdout.strip():
            continue
        gd = Path(r.stdout.strip())
        if not gd.is_absolute():
            gd = (repo / gd).resolve()
        primary = gd.parent
        if (primary / "nautilus_trader").is_dir() or (primary / "my_trader").is_dir():
            return primary
    return None


def _path_shape_root(repo: Path) -> Path | None:
    """无 git 时的路径形状回退（单测假路径 / 非仓库目录）。

    ``<根>/.claude/worktrees/<名>/my_trader`` → ``<根>``;
    ``<根>/.worktrees/<名>/my_trader`` → ``<根>``;
    ``<根>/my_trader/.worktrees/<名>/my_trader`` → ``<根>``（切完若名为 my_trader 再上一级）。
    """
    parts = repo.parts
    if ".claude" in parts:
        i = parts.index(".claude")
        if i + 1 < len(parts) and parts[i + 1] == "worktrees" and i > 0:
            return Path(*parts[:i])
    if ".worktrees" in parts:
        i = parts.index(".worktrees")
        if i == 0:
            return None
        root = Path(*parts[:i])
        if root.name == "my_trader":
            return root.parent
        return root
    return None


def canonical_root(repo: Path = REPO) -> Path:
    """从 my_trader 路径推出项目规范根 (含 nautilus_trader / xtquant_250807 的目录)。

    权威算法（path_home_authority.md D1）：``git-common-dir`` 优先；无 git 才走
    路径形状回退。实现只许本函数一处 ``def canonical_root``。
    """
    primary = _primary_checkout_root(repo)
    if primary is not None:
        return primary
    shaped = _path_shape_root(repo)
    if shaped is not None:
        return shaped
    return repo.parent


def nautilus_src(root: Path | None = None) -> Path:
    return (root or canonical_root()) / "nautilus_trader"


def xtquant_src(root: Path | None = None) -> Path:
    return (root or canonical_root()) / "xtquant_250807"


def gate_venv_dir(repo: Path = REPO, extras: Iterable[str] | None = None) -> Path:
    """gate-venv 目录: 环境变量 GATE_VENV 优先, 否则按 uv.lock 指纹分桶
    ``<规范根>/.gate-venv-<lock_sha256()[:12]>`` (无 uv.lock 时 ``.gate-venv-nolock``)。

    为什么按 lock 指纹分桶 (审计 P2 的彻底解): venv 目录全 worktree 共享, 而
    ``is_healthy`` 按【当前 worktree 的 uv.lock】判健康。若两个 worktree 的 uv.lock
    不同 (例: 一个分支改了依赖) 且并发跑门禁, 共用一个 ``.gate-venv`` 会互相判
    "lock 变了"→ 在文件锁内反复 ``uv pip install`` 重供给: ① 健康快路径失效 (慢);
    ② 小概率"A 供给(写 venv) 撞 B 跑 pytest(读 venv)"致 B 运行中的测试偶发 import
    错 (假 FAIL)。按指纹分桶后: 同 lock 的 worktree 命中同一目录 (无谓重供给消失),
    不同 lock 各自独立目录 (并发互不踩)。

    GATE_VENV 显式覆盖时按其原值返回 (不追加指纹) —— 留给用户/CI 完全掌控的逃生口。
    """
    env = os.environ.get("GATE_VENV")
    if env:
        return Path(env)
    sha = lock_sha256(repo)
    suffix = sha[:12] if sha else "nolock"
    ex = resolve_extras(extras)
    if sorted(ex) != sorted(DEFAULT_EXTRAS):
        # 非默认 extras (如 xtquant-real) 独立分桶, 绝不污染共享默认 gate-venv。
        fx = hashlib.sha256(",".join(sorted(ex)).encode("utf-8")).hexdigest()[:8]
        suffix = f"{suffix}-x{fx}"
    return canonical_root(repo) / f".gate-venv-{suffix}"


def gate_python(venv: Path | None = None) -> Path:
    venv = venv or gate_venv_dir()
    if sys.platform == "win32":
        return venv / "Scripts" / "python.exe"
    return venv / "bin" / "python"


_GATE_TMP_RUN: Path | None = None
_GATE_ARTIFACT_ROOT: Path | None = None
_GATE_STATE_ROOT: Path | None = None
_GATE_PROCESS_TEMP: Path | None = None


def gate_tmp_dir() -> Path:
    """门禁临时目录: 环境变量 GATE_TMP 优先, 否则 ``<规范根>/.gate-tmp/run-<ts>-<pid>``。

    全量门禁 ~19000 测试的 tmp_path/sqlite/parquet/rustc 临时文件量很大; 默认系统
    temp 常在系统盘 (Windows 多为 C:), 撑满即 ENOSPC, 让一批写盘测试与 cargo test
    报"磁盘空间不足"假失败。把 temp 落到仓库所在盘 (规范根, 空间充足) 即根治。
    local_gate 跑检查前会把 TEMP/TMP/TMPDIR 指到这里。

    per-run 隔离 (2026-08-16): 历史实现直接指向 .gate-tmp 根, pytest tmp_path 目录
    与测试自身 tempfile.mkdtemp 泄漏产物无限累积 (实测 19 万顶层条目), 目录枚举 /
    文件创建 / sqlite WAL 切换全部级联退化, L3 全量门禁连续 TIMEOUT (00:01 / 09:36
    轮均打不满 42/52 桶)。改为每进程一个 run- 子目录, 根条目数常数级; 过期 run
    目录由 local_gate 起跑时回收 (``_cleanup_stale_gate_runs``)。GATE_TMP 显式设置
    时保持旧语义 (调用方自管生命周期)。同进程内缓存, 多次调用一致。

    注意: 本目录仍较深, 只用于**产物/台账**; 子进程的 TEMP/TMP/TMPDIR 走
    :func:`gate_process_temp_dir` 的短根, 避免发布链深路径顶破 Windows MAX_PATH。
    """
    env = os.environ.get("GATE_TMP")
    if env:
        return Path(env)
    global _GATE_TMP_RUN
    if _GATE_TMP_RUN is None:
        root = canonical_root() / ".gate-tmp"
        root.mkdir(parents=True, exist_ok=True)
        _GATE_TMP_RUN = root / f"run-{_project_now_cn().strftime('%Y%m%d-%H%M%S')}-{os.getpid()}"
    return _GATE_TMP_RUN


#: 短 temp 根单次冷启动清理的目录数上限与墙钟预算（2026-12-01 行为变更）。
#: 上限存在的理由：清理是每个进程冷启动的同步旁路，其工作量由**宿主机历史**
#: 决定，与本轮门禁要验证的内容无关，不能让它决定门禁启动延迟。
_PRUNE_MAX_ENTRIES = 8
_PRUNE_MAX_SECONDS = 5.0


def _is_link_like(entry: Path | os.DirEntry[str]) -> bool:
    """条目是否 symlink / Windows junction / 其它 reparse point（一律**不跟进**）。

    为什么必须有这层判断（2026-12-01 审计阻断项）：Windows junction 的
    ``is_symlink()`` 为 False，但 ``is_dir(follow_symlinks=False)`` 为 True；只按
    ``is_dir`` 判递归会进入 junction 目标目录并逐个 unlink ⇒ 越过临时树边界删
    外部文件（旧 ``shutil.rmtree`` 有 ``_rmtree_islink`` 特判，不会穿透）。判定
    原语与 ``prune_stale_worktrees.junction_children`` 一致：``Path.is_junction``
    按 reparse tag 判，另加 ``st_file_attributes & FILE_ATTRIBUTE_REPARSE_POINT``
    覆盖 mount point 等其它重解析点。判定取不到时按链接处理（保守不递归）。
    """
    try:
        if entry.is_symlink():
            return True
        is_junction = getattr(entry, "is_junction", None)
        if is_junction is not None and is_junction():
            return True
        st = entry.stat(follow_symlinks=False)
    except OSError:
        return True
    reparse = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    return bool(getattr(st, "st_file_attributes", 0) & reparse)


def _rmtree_bounded(path: Path, deadline: float) -> bool:
    """删除 ``path`` 整棵树；到 ``deadline`` 立即停手（返回 False，留待下次）。

    与 ``shutil.rmtree(ignore_errors=True)`` 的差别有三处：① 逐条目检查
    ``time.monotonic()``，单个超大目录不会把调用方拖过预算；② 只读文件/目录先
    去掉只读属性再删（Windows 下 git objects 这类 attr=33 条目会让 rmtree 静默
    零删除，见 ``_prune_stale_process_temps`` 的实测）；③ 链接类条目（symlink /
    junction / 其它 reparse point）**只摘链接、不递归**（见 :func:`_is_link_like`）。
    其余语义对齐 rmtree：单个条目失败只留痕不中止整棵树。返回 True 表示整棵树已删净。
    """
    log = logging.getLogger(__name__)
    complete = True

    def _unlink(target: str) -> None:
        try:
            os.unlink(target)
        except PermissionError:
            # Windows 只读属性（实测 git objects attr=33）会让 unlink 直接拒绝。
            # 原实现 rmtree(ignore_errors=True) 对这类目录**永远删不掉**，却每次
            # 冷启动都把整棵树重走一遍 —— 192 个过期目录 × 2k–6k 文件的永久税。
            os.chmod(target, stat.S_IWRITE)
            os.unlink(target)

    def _rmdir(target: str) -> None:
        try:
            os.rmdir(target)
        except PermissionError:
            os.chmod(target, stat.S_IWRITE)
            os.rmdir(target)

    def _remove_link(target: str) -> None:
        # 只摘链接本身：Windows 目录 reparse point（junction / 目录符号链接）用
        # rmdir（RemoveDirectory 只删重解析点），其它平台的符号链接用 unlink。
        # 绝不 chmod：chmod 会顺着 reparse 改到**目标**目录的属性。
        try:
            os.unlink(target)
        except OSError:
            os.rmdir(target)

    stack: list[tuple[str, bool]] = [(str(path), False)]
    while stack:
        if time.monotonic() >= deadline:
            return False
        current, visited = stack.pop()
        if visited:
            try:
                _rmdir(current)
            except OSError as exc:
                log.debug("短 temp 根目录删除未完成 %s: %s", current, exc)
                complete = False
            continue
        stack.append((current, True))
        try:
            with os.scandir(current) as scandir_it:
                for entry in scandir_it:
                    if time.monotonic() >= deadline:
                        return False
                    try:
                        if _is_link_like(entry):
                            _remove_link(entry.path)
                        elif entry.is_dir(follow_symlinks=False):
                            stack.append((entry.path, False))
                        else:
                            _unlink(entry.path)
                    except OSError as exc:
                        log.debug("短 temp 根条目删除跳过 %s: %s", entry.path, exc)
                        complete = False
        except OSError as exc:
            log.debug("短 temp 根目录不可枚举 %s: %s", current, exc)
            complete = False
    return complete


def _prune_stale_process_temps(
    parent: Path,
    max_age_s: float = 24 * 3600,
    *,
    max_entries: int | None = None,
    budget_s: float | None = None,
) -> int:
    """回收短 temp 根下宿主已死且陈旧的 ``r<pid>`` 目录 (best-effort, **有界**)。

    2026-12-01 行为变更（L3 同型第二次红）：原实现对每个过期 ``r<pid>`` 目录做
    **无界**递归删除，且失败目录每次冷启动都被重试。实测同盘 ``gate-tmp`` 累积
    358 个 r 目录（192 个过期，单目录 1.4k–6.2k 文件）；父目录枚举本身只有
    370 条目 / 1ms —— 瓶颈是逐文件删除，不是目录扫描。更糟的是这些目录里有
    **只读文件**（git objects，实测 attr=33）：``rmtree(ignore_errors=True)``
    每个目录要走 0.88–1.66s，却一个字节都没删掉（192 个目录 ⇒ 每次冷启动 ≥200s
    且永不收敛）。满载（多批并行 + 6–8 路门禁）时这段清理把门禁启动拖到分钟级，
    并把嵌入 ``local_gate.main()`` 的编排单测拖过 pytest 超时被杀（pytest-5d / pytest-5h）。

    现在单次调用最多删 ``max_entries`` 个目录、最多用 ``budget_s`` 秒；**预算在树内
    也生效**（``_rmtree_bounded`` 逐条目检查 deadline，单个超大/被占用目录不会把
    调用方拖过预算）。超出的过期目录留待后续门禁启动继续回收（积压逐轮收敛）。
    排除四类条目：非 ``r<digits>``、链接类条目（symlink / junction / 其它 reparse
    point，跟进会越过临时树边界）、本进程自己的 ``r<本进程 pid>``（PID 复用时该
    目录可能带上次的旧 mtime，删它等于删自己正在使用的 temp 根）、未过期目录。
    删除失败只留痕不阻断，并把该目录 mtime 推后（``os.utime``）——否则一个删不掉
    的大目录会让之后**每次**冷启动都白吃一份预算，形成永久启动税。

    返回本次确认删净的目录数（有界性的定向用例断言它 <= ``max_entries``）。
    """
    limit = _PRUNE_MAX_ENTRIES if max_entries is None else max(0, int(max_entries))
    budget = _PRUNE_MAX_SECONDS if budget_s is None else max(0.0, float(budget_s))
    cutoff = time.time() - max_age_s
    deadline = time.monotonic() + budget
    own = f"r{os.getpid()}"
    log = logging.getLogger(__name__)
    removed = 0
    attempted = 0
    deferred = 0
    stop = False
    try:
        for entry in parent.iterdir():
            name = entry.name
            if not name.startswith("r") or not name[1:].isdigit():
                continue
            if name == own:
                # 本进程正在用的短 temp 根，任何 mtime 都不删。
                continue
            try:
                if _is_link_like(entry) or not entry.is_dir(follow_symlinks=False):
                    # 顶层 junction/符号链接一律不碰：跟进会越界，摘链接又可能摘掉
                    # 别的进程正在用的活目录（审计阻断项，2026-12-01）。
                    continue
                if entry.stat(follow_symlinks=False).st_mtime >= cutoff:
                    continue
            except OSError as exc:
                log.debug("短 temp 根条目不可判定 %s: %s", entry, exc)
                continue
            if stop or attempted >= limit or time.monotonic() >= deadline:
                deferred += 1
                continue
            attempted += 1
            if not _rmtree_bounded(entry, deadline):
                # 预算用尽 / 条目被占用：留残骸下次再删，并推后 mtime 防永久启动税。
                log.debug("短 temp 根清理未完成（预算或占用）%s", entry)
                try:
                    os.utime(entry, None)
                except OSError as exc:
                    log.debug("短 temp 根 mtime 推后失败 %s: %s", entry, exc)
                if time.monotonic() >= deadline:
                    stop = True
                    deferred += 1
                continue
            removed += 1
    except OSError as exc:
        log.debug("短 temp 根父目录不可枚举 %s: %s", parent, exc)
        return removed
    if deferred:
        log.info(
            "短 temp 根清理达到单次上限（%d 个目录 / %.1fs，本次删净 %d 个），"
            "剩余 %d 个过期目录留待后续门禁启动回收: %s",
            limit,
            budget,
            removed,
            deferred,
            parent,
        )
    return removed


def gate_process_temp_dir() -> Path:
    """门禁子进程 TEMP/TMP/TMPDIR 的**短根**, 给 Windows MAX_PATH 留足余量。

    背景 (2026-11-22): 子进程 temp 原先指向 ``.gate-tmp/run-<ts>-<pid>`` (~55 字符),
    pytest 再拼 ``pytest-of-<user>/pytest-<n>/<用例名>0``, 行情包发布链的
    ``market-input-pack-runs/<64 位包摘要>/.market-input-pack.json.tmp.<...>.tmp``
    实测合成 267 字符, 顶破 MAX_PATH(260) ⇒ 写盘 ``[Errno 2]`` ⇒ 发布 BLOCKED
    (表现为随机批次假红, 与并发无关)。短根取 ``<规范根父目录>/gate-tmp/r<pid>``
    (~18 字符, 与 ``gate-venvs`` 同为盘级兄弟目录), 同一路径压到 ~230 字符。

    规范根父目录不可写时退回 per-run 门禁目录 (旧行为, 只保证空间不保证长度)。
    过期 ``r<pid>`` 目录在本次调用时按 24h mtime 回收, **单次有界**
    （见 :func:`_prune_stale_process_temps`：默认最多 8 个目录 / 5s，其余留待
    后续门禁启动继续回收）；本进程自己的 ``r<pid>`` 永不删除。
    """
    global _GATE_PROCESS_TEMP
    if _GATE_PROCESS_TEMP is None:
        parent = canonical_root().parent / "gate-tmp"
        candidate = parent / f"r{os.getpid()}"
        try:
            candidate.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            logging.getLogger(__name__).debug("短 temp 根不可创建 %s: %s", candidate, exc)
            return gate_tmp_dir()
        _prune_stale_process_temps(parent)
        _GATE_PROCESS_TEMP = candidate
    return _GATE_PROCESS_TEMP


def gate_artifact_root() -> Path:
    """返回本轮门禁运行期产物根目录。

    门禁进程可能在 linked worktree 内执行，但覆盖率、junit 和测试日志不应
    写回受测源码树。显式 ``GATE_ARTIFACT_ROOT`` 仍优先，未设置时落到
    ``<规范根>/.gate-tmp/run-<时间戳>-<pid>/artifacts``；后者位于规范根的
    门禁临时区，并与受测 worktree 隔离。调用方负责创建目录，保持路径解析
    函数无隐藏写盘副作用。
    """
    configured = os.environ.get("GATE_ARTIFACT_ROOT")
    if configured:
        return Path(configured)
    global _GATE_ARTIFACT_ROOT
    if _GATE_ARTIFACT_ROOT is None:
        _GATE_ARTIFACT_ROOT = gate_tmp_dir() / "artifacts"
    return _GATE_ARTIFACT_ROOT


def gate_state_root() -> Path:
    """返回跨轮门禁状态根目录。

    运行产物按轮隔离，但 gate_junit/history.jsonl 与 cid 首见台账必须跨轮
    保留，不能随单轮目录一起回收。默认状态根仍在规范根的 `.gate-tmp` 外置
    区，并按当前 worktree 名隔离；可用 ``GATE_STATE_ROOT`` 指定持久化位置。
    """
    configured = os.environ.get("GATE_STATE_ROOT")
    if configured:
        return Path(configured)
    global _GATE_STATE_ROOT
    if _GATE_STATE_ROOT is None:
        # 多 worktree 并发门禁不可共享 history，否则不同树的 cid/耗时会互相
        # 污染。取**受测树自己的目录名**：主树为规范根目录名，linked worktree
        # 为 worktree 目录名（REPO.parent.parent.name 在 linked 树下恒为
        # `.worktrees`，会把所有工作树并进同一台账，2026-11-22 修正）。
        worktree_scope = REPO.parent.name or REPO.parent.parent.name or "default"
        _GATE_STATE_ROOT = canonical_root() / ".gate-tmp" / "state" / worktree_scope
    return _GATE_STATE_ROOT


def _pth_paths(root: Path | None = None, extras: Iterable[str] | None = None) -> list[str]:
    # NT 1.228 升级后 nautilus 改从 PyPI 装入 site-packages, 不再 .pth 复用共享源码树;
    # 仅真 xtquant 走 .pth 复用本地包: 显式 XTQUANT_SRC 须带 xtquant-real extras
    # (独立分桶, 避免污染共享默认 gate-venv); 规范根默认路径保持旧行为 (存在即链)。
    root = root or canonical_root()
    ex = resolve_extras(extras)
    src = xtquant_source(root)
    if src is not None and (XTQUANT_REAL_EXTRA in ex or src == xtquant_src(root)):
        return [str(src)]
    return []


def pth_content(root: Path | None = None, extras: Iterable[str] | None = None) -> str:
    """.pth 文件内容: 每行一个本地 path 包的根目录绝对路径。"""
    return "\n".join(_pth_paths(root, extras)) + "\n"


# ── manifest / 健康探针 ───────────────────────────────────────────────────────


def lock_sha256(repo: Path = REPO) -> str:
    lock = repo / "uv.lock"
    if not lock.exists():
        return ""
    return hashlib.sha256(lock.read_bytes()).hexdigest()


def python_pin(repo: Path = REPO) -> str:
    pv = repo / ".python-version"
    if not pv.exists():
        raise RuntimeError(f"缺少 .python-version（P1-b 后版本唯一权威）: {pv}")
    pin = pv.read_text(encoding="utf-8").strip()
    if not pin:
        raise RuntimeError(f".python-version 为空: {pv}")
    return pin


def manifest_path(venv: Path) -> Path:
    return venv / ".gate-manifest.json"


def read_manifest(venv: Path) -> dict:
    p = manifest_path(venv)
    if not p.exists():
        return {}
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return {}


def write_manifest(
    venv: Path,
    *,
    python_version: str,
    nautilus_version: str,
    lock_sha: str,
    extras: list[str],
) -> None:
    data = {
        "python_version": python_version,
        "nautilus_version": nautilus_version,
        "lock_sha256": lock_sha,
        "extras": sorted(extras),
        "created_ts": int(time.time()),
    }
    manifest_path(venv).write_text(
        json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
    )


def probe_imports(py: Path) -> tuple[bool, str]:
    """在 gate-venv 跑 import 探针。返回 (是否全过, nautilus 版本或错误信息)。

    其余模块只查 ``find_spec`` (快、无副作用); nautilus_trader 真正 import
    (会加载 .pyd, 顺带验证 .pth 链接正确)。
    """
    code = (
        "import importlib.util,sys\n"
        f"mods={HEALTH_IMPORTS!r}\n"
        "miss=[m for m in mods if importlib.util.find_spec(m) is None]\n"
        "if miss:\n"
        "    print('MISSING:'+','.join(miss));sys.exit(1)\n"
        "import nautilus_trader\n"
        # rc7 把 LiveMarketDataClient 并入 live.clients.MarketDataClient（1.231 在
        # live.data_client）；双栈与 adapters/ctp/live_data_client.py 的 P1-a 兼容同款。
        "try:\n"
        "    from nautilus_trader.live.clients import MarketDataClient as LiveMarketDataClient\n"
        "except ImportError:\n"
        "    from nautilus_trader.live.data_client import LiveMarketDataClient\n"
        "assert LiveMarketDataClient is not object\n"
        "print(getattr(nautilus_trader,'__version__','?'))\n"
        "vi=sys.version_info[:2]\n"
        "if importlib.util.find_spec('openctp_tts') is None:\n"
        "    _tts=('openctp_tts 缺失：3.13 Windows 无 cp313 wheel，按已知豁免不记失败（真实 CTP/SimNow 用 openctp_ctp）' if vi>=(3,13) else 'openctp_tts 缺失：TTS 仿真面不可用，需要时装 --extra ctp-tts')\n"
        "    print(_tts,file=sys.stderr)\n"
    )
    try:
        r = subprocess.run(
            [str(py), "-c", code], capture_output=True, text=True, errors="replace", timeout=120
        )
    except Exception as e:  # noqa: BLE001 — 探针失败一律判不健康
        return False, f"probe-error: {e}"
    out = (r.stdout or "").strip()
    if r.returncode != 0:
        return False, out or (r.stderr or "").strip()
    note = (r.stderr or "").strip()
    if note:
        print(f"  [gate-env] 探针提示: {note}", flush=True)
    return True, out


def site_packages(py: Path) -> Path | None:
    """查询 gate-venv 的 purelib (site-packages) 目录 —— .pth 写到这里才会被加载。"""
    try:
        r = subprocess.run(
            [str(py), "-c", "import sysconfig;print(sysconfig.get_paths()['purelib'])"],
            capture_output=True,
            text=True,
            errors="replace",
            timeout=60,
        )
        if r.returncode == 0 and r.stdout.strip():
            return Path(r.stdout.strip())
    except Exception:  # noqa: BLE001
        logging.getLogger(__name__).debug("忽略异常继续", exc_info=True)
        pass
    return None


def is_healthy(
    venv: Path, repo: Path = REPO, extras: Iterable[str] | None = None
) -> tuple[bool, str]:
    """判断 gate-venv 是否健康 (可跳过重供给)。返回 (健康?, 原因)。"""
    extras = resolve_extras(extras)
    py = gate_python(venv)
    if not py.exists():
        return False, "gate-venv 不存在"
    m = read_manifest(venv)
    if m.get("lock_sha256") != lock_sha256(repo):
        return False, "uv.lock 已变 (依赖需重装)"
    if sorted(m.get("extras", [])) != sorted(extras):
        return False, "extras 集合变化"
    ok, info = probe_runtime_health(py, repo)
    if not ok:
        return False, info
    # pip-audit 依赖 stdlib ensurepip / pip 模块；历史 gate-venv 曾缺 pip → L3 硬红
    try:
        r = subprocess.run(
            [str(py), "-c", "import pip"],
            capture_output=True,
            text=True,
            errors="replace",
            timeout=30,
        )
        if r.returncode != 0:
            return False, "gate-venv 缺少 pip 模块（pip-audit 会红）"
    except (OSError, subprocess.TimeoutExpired) as e:
        return False, f"pip 探针失败: {e}"
    return True, f"健康 (nautilus {info})"


def probe_runtime_health(py: Path, repo: Path = REPO) -> tuple[bool, str]:
    """所有解释器选择出口共用导入和实际版本契约，不依赖供给 manifest。"""
    ok, info = probe_imports(py)
    if not ok:
        return False, f"import 探针失败: {info}"
    actual_python = _probe_python_version(py)
    expected_python = python_pin(repo)
    if actual_python != expected_python:
        return False, f"Python 版本不匹配: {actual_python or '未知'} != {expected_python}"
    nt_error = _nautilus_version_error(info, repo)
    if nt_error:
        return False, nt_error
    return True, info


def _probe_python_version(py: Path) -> str | None:
    """读取实际解释器补丁号，不能用供给时写入的 manifest 冒充运行时。"""
    try:
        result = subprocess.run(
            [str(py), "-c", "import platform;print(platform.python_version())"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=30,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    return result.stdout.strip() if result.returncode == 0 else None


def _nautilus_version_error(actual: str, repo: Path) -> str | None:
    """热复用与冷供给共用同一版本判据，不采信安装退出码或旧 manifest。"""
    spec = _nautilus_pypi_spec(repo)
    expected = spec.partition("==")[2].split(";", 1)[0].strip()
    if not expected or actual != expected:
        return f"nautilus 版本不匹配: {actual} != {spec}"
    return None


# ── 跨进程文件锁 (只锁"供给"阶段, 跑 pytest 的只读不加锁) ──────────────────────


class GateLockTimeout(RuntimeError):
    """等待供给锁超时。"""


class FileLock:
    """极简跨进程文件锁: O_CREAT|O_EXCL 占坑 + 超时等待 + 陈旧锁破锁。

    - timeout: 最长等待别的 session 供给完的秒数, 超时抛 GateLockTimeout。
    - stale:   锁文件存活超过此秒数即视为陈旧 (持有者很可能已崩) → 破锁重抢。
               供给只是建 venv + pip install + 写 .pth (零 nautilus 重编, 数分钟级),
               stale 设得远大于此即安全。

    ED-G01 / AR-03 收口 (2026-09-22): O_EXCL 占坑 / 破锁 / 超时编排 / 释放
    属主自证 (LV-B7-03) 委托共享原语 ``common/singleflight_lock.SingleFlightPidLock``，
    参数 (timeout=1200 / stale=1800 / poll=2.0) 保持原值零行为变化；本类保留
    mtime 心跳线程 (LV-B7-02) 与 fd 生命周期站点语义。
    """

    def __init__(
        self, path: str | Path, timeout: float = 1200.0, stale: float = 1800.0, poll: float = 2.0
    ) -> None:
        self.path = Path(path)
        self.timeout = timeout
        self.stale = stale
        self.poll = poll
        self.fd: int | None = None
        self._hb_stop: threading.Event | None = None
        self._hb_thread: threading.Thread | None = None
        self._sf = SingleFlightPidLock(
            path,
            owner_content="pid_ts",
            open_extra=os.O_RDWR,
            logger=logging.getLogger(__name__),
        )

    def acquire(self) -> None:
        def _on_claimed(fd: int) -> None:
            self.fd = fd
            self._start_heartbeat()

        self._sf.acquire_blocking(
            wait_s=self.timeout,
            poll_s=self.poll,
            holder_dead=self._is_stale,
            timeout_exc_factory=lambda e: GateLockTimeout(
                f"等待 gate-venv 供给锁超时 ({self.timeout:.0f}s): {self.path}"
            ),
            clock=time.time,
            on_claimed=_on_claimed,
            # LV-B7-01: 破锁失败 (Windows 活句柄占用) 后不得 continue 绕过
            # timeout 检查 —— 统一走共享原语的「超时判定 + sleep 轮询」路径。
            retry_immediately_after_break=False,
        )

    def _start_heartbeat(self) -> None:
        """持有期 mtime 心跳 (LV-B7-02, 2026-09-16).

        最长合法供给 ≈5400s (_pip_install timeout 2400×2 + _create_venv 600 +
        ensurepip 120) 远超 stale=1800s —— 持有期间不刷新 mtime 时, POSIX 上
        晚到 waiter 会把**活持有者**当崩溃破锁 → 并发 _provision 污染同一
        gate-venv。心跳每 stale/3 刷一次锁文件 mtime: 持有者存活即锁龄永不
        超 stale; 崩溃持有者心跳即断, 超 stale 后按原语义破锁恢复。
        """
        interval = max(1.0, self.stale / 3.0)
        stop = threading.Event()
        self._hb_stop = stop

        def _beat() -> None:
            # 闭包捕获局部 stop 而非 self._hb_stop: mypy 对 Optional 属性闭包引用
            # 报 union-attr (release 中途置 None), 局部变量在赋值后必非 None。
            while not stop.wait(interval):
                try:
                    os.utime(self.path, None)
                except OSError as e:
                    # 棘轮清偿: 心跳刷新失败留 debug 痕 (锁龄暂不退, 持有者仍活)
                    logging.getLogger(__name__).debug("锁心跳 utime 失败: %s", e)

        self._hb_thread = threading.Thread(target=_beat, daemon=True, name="filelock-hb")
        self._hb_thread.start()

    def _is_stale(self) -> bool:
        try:
            return (time.time() - self.path.stat().st_mtime) > self.stale
        except FileNotFoundError:
            return False

    def release(self) -> None:
        hb_stop = self._hb_stop
        hb_thread = self._hb_thread
        if hb_stop is not None:
            hb_stop.set()
        # 等心跳线程退出后再删除锁文件，避免旧持有者在新持有者
        # O_EXCL 成功后执行延迟的 os.utime，污染新锁的活动时间。
        if hb_thread is not None and hb_thread is not threading.current_thread():
            hb_thread.join(timeout=1.0)
        self._hb_stop = None
        self._hb_thread = None
        # LV-B7-03 属主自证 + fd 关闭 + 删除统一走共享原语 release
        # (本进程被判死破锁后、新持有者已建新锁时, 不得删掉新锁)。
        self._sf.release(self.fd)
        self.fd = None

    def __enter__(self) -> FileLock:
        self.acquire()
        return self

    def __exit__(self, *exc: object) -> None:
        self.release()


# ── 完整性/可写性探针与 Medium 自愈 (2026-11-23) ─────────────────────────────
#
# 现场取证（2026-11-20，my_trader/docs/ops/门禁低完整性标签写盘被拒_根因与三种绕过_20261120.md）:
# 规范根目录带显式 Low 强制标签 (OI)(CI)(NW)，.gate-venv-* 的 Scripts/python.exe
# 继承 Low:(I)(NW)；Windows 建进程取 min(父进程完整性级别, 映像标签完整性级别),
# 门禁解释器因此被降为 Low。强制完整性控制只允许 write-down：Low 进程写作业区
# (Medium) 与系统临时目录全部 EACCES —— ruff/mypy 缓存、sqlite state 库、pytest
# 临时目录同时被拒，表现为 sqlite3.OperationalError / PermissionError 假红。
# 供给链必须在开始跑检查之前证明"解释器进程完整性 >= Medium 且各写盘点可写"；
# 探针失败先自动复制到无 Low 标签的 Medium 镜像并重验，仍失败则 fail-closed。

_SECURITY_MANDATORY_LOW_RID = 0x1000
_SECURITY_MANDATORY_MEDIUM_RID = 0x2000
_INTEGRITY_RID_NAMES = {
    0x0000: "Untrusted",
    0x1000: "Low",
    0x2000: "Medium",
    0x3000: "High",
    0x4000: "System",
}

# 在目标解释器内读自己的令牌完整性级别（纯 ctypes，无第三方依赖）。
# 输出格式固定为 "INTEGRITY:<SID>"，父进程只解析这一行。
_PROCESS_INTEGRITY_CODE = r"""
import ctypes
import ctypes.wintypes as wt

adv = ctypes.WinDLL("advapi32")
k = ctypes.WinDLL("kernel32")
k.GetCurrentProcess.restype = wt.HANDLE
adv.OpenProcessToken.argtypes = [wt.HANDLE, wt.DWORD, ctypes.POINTER(wt.HANDLE)]
adv.GetTokenInformation.argtypes = [
    wt.HANDLE, ctypes.c_int, ctypes.c_void_p, wt.DWORD, ctypes.POINTER(wt.DWORD)
]
adv.ConvertSidToStringSidW.argtypes = [
    ctypes.c_void_p, ctypes.POINTER(ctypes.c_wchar_p)
]
token = wt.HANDLE()
adv.OpenProcessToken(k.GetCurrentProcess(), 8, ctypes.byref(token))


class SidAndAttributes(ctypes.Structure):
    _fields_ = [("Sid", ctypes.c_void_p), ("Attributes", wt.DWORD)]


size = wt.DWORD(0)
adv.GetTokenInformation(token, 25, None, 0, ctypes.byref(size))
buf = ctypes.create_string_buffer(size.value + 16)
adv.GetTokenInformation(
    token, 25, ctypes.cast(buf, ctypes.c_void_p), size.value, ctypes.byref(size)
)
sid_text = ctypes.c_wchar_p()
adv.ConvertSidToStringSidW(
    ctypes.cast(buf, ctypes.POINTER(SidAndAttributes)).contents.Sid,
    ctypes.byref(sid_text),
)
print("INTEGRITY:" + (sid_text.value or ""))
"""


def integrity_rid(sid: str | None) -> int | None:
    """把完整性 SID 转成 RID；非 S-1-16-* 返回 None（不冒充已判定）。"""
    if not sid:
        return None
    parts = sid.strip().split("-")
    if len(parts) != 4 or parts[0] != "S" or parts[1] != "1" or parts[2] != "16":
        return None
    try:
        return int(parts[3])
    except ValueError:
        return None


def integrity_name(rid: int) -> str:
    """完整性 RID 的可读名（未知值原样给出十六进制，不猜）。"""
    return _INTEGRITY_RID_NAMES.get(rid, f"0x{rid:04x}")


def probe_process_integrity(py: Path, timeout: float = 60.0) -> tuple[str | None, str]:
    """用目标解释器读它自己的令牌完整性 SID。返回 (SID, 说明)。

    SID 为 None 表示无法判定（非 Windows 平台或探针失败）；Windows 上无法判定
    一律按不可信处理（fail-closed），不允许"探针坏了就当 Medium 放行"。
    """
    if sys.platform != "win32":
        return None, "非 Windows 平台，完整性级别不适用"
    try:
        result = subprocess.run(
            [str(py), "-c", _PROCESS_INTEGRITY_CODE],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return None, f"完整性探针异常: {type(exc).__name__}: {exc}"
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip()
        return None, f"完整性探针退出码 {result.returncode}: {detail}"
    for line in (result.stdout or "").splitlines():
        if line.startswith("INTEGRITY:"):
            sid = line.partition(":")[2].strip()
            if sid:
                return sid, ""
            break
    return None, "完整性探针未输出 INTEGRITY 行"


def _dir_write_error(directory: Path) -> str | None:
    """在目录里真实建/删一个探针文件；返回 None 表示可写，否则返回错误文本。

    不用 os.access：Windows 上它不反映强制完整性控制（Low 进程对 Medium 目录
    仍可能报可写），会放过本次根因。
    """
    try:
        fd, name = tempfile.mkstemp(prefix=".gate-env-probe-", dir=str(directory))
    except OSError as exc:
        return f"{type(exc).__name__}: {exc}"
    try:
        os.close(fd)
    finally:
        try:
            os.unlink(name)
        except OSError:
            # 探针文件清理失败不影响可写性结论，但必须留痕：scripts 侧
            # 静默吞没棘轮 ceiling=0，裸 pass 即新增债务。
            logging.getLogger(__name__).debug("门禁探针文件清理失败", exc_info=True)
    return None


def gate_write_dirs(repo: Path = REPO) -> list[Path]:
    """门禁检查会落盘的作业区目录（只列，不创建）。"""
    dirs = [repo / "logs", repo / "data"]
    state_db = os.environ.get("MT_STATE_DB", "").strip()
    if state_db:
        parent = Path(state_db).expanduser().parent
        if parent not in dirs:
            dirs.append(parent)
    return dirs


def ensure_gate_write_dirs(repo: Path = REPO) -> list[Path]:
    """门禁启动前预建写盘目录（只建目录，不写任何数据）。"""
    dirs = gate_write_dirs(repo)
    for directory in dirs:
        directory.mkdir(parents=True, exist_ok=True)
    return dirs


def assess_python_environment(
    py: Path,
    repo: Path = REPO,
    *,
    integrity_probe: Callable[[Path], tuple[str | None, str]] | None = None,
) -> list[str]:
    """检查解释器进程完整性与作业区写盘点；返回问题清单（空 = 可用）。

    integrity_probe 仅供单测注入（模拟 Low/不可判定）；生产路径在 Windows 上
    使用 probe_process_integrity，其它平台跳过完整性维度。
    """
    issues: list[str] = []
    if not py.exists():
        issues.append(f"门禁解释器不存在: {py}")
        return issues
    probe = integrity_probe
    if probe is None and sys.platform == "win32":
        probe = probe_process_integrity
    if probe is not None:
        sid, note = probe(py)
        rid = integrity_rid(sid)
        if rid is None:
            issues.append(f"无法确认门禁解释器完整性级别（{note or '未知'}）")
        elif rid < _SECURITY_MANDATORY_MEDIUM_RID:
            issues.append(
                f"门禁解释器进程完整性为 {integrity_name(rid)}（{sid}），低于 Medium；"
                "Windows 只允许 write-down，写作业区/临时目录会被拒绝"
            )
    try:
        write_dirs = ensure_gate_write_dirs(repo)
    except OSError as exc:
        issues.append(f"预建门禁写盘目录失败: {type(exc).__name__}: {exc}")
        write_dirs = []
    for directory in write_dirs:
        error = _dir_write_error(directory)
        if error is not None:
            issues.append(f"目录不可写: {directory} -> {error}")
    return issues


def assess_gate_environment(
    venv: Path,
    repo: Path = REPO,
    *,
    integrity_probe: Callable[[Path], tuple[str | None, str]] | None = None,
) -> list[str]:
    """在 assess_python_environment 之上再验 gate-venv 自身目录可写。"""
    issues = assess_python_environment(gate_python(venv), repo, integrity_probe=integrity_probe)
    if not issues:
        error = _dir_write_error(venv)
        if error is not None:
            issues.append(f"gate-venv 目录不可写: {venv} -> {error}")
    return issues


class GateEnvironmentUnusable(RuntimeError):
    """门禁解释器环境不可用（Low 完整性/写盘拒绝）；必须 fail-closed。"""


def gate_venv_mirror_root() -> Path:
    """Low 桶的 Medium 镜像根：GATE_VENV_MIRROR_ROOT 优先，默认规范根父目录。

    默认刻意落在规范根**之外**（同盘兄弟目录 gate-venvs）：规范根子树带 Low
    标签时，放在其内部复制出来的副本会重新继承 Low，等于没修。
    """
    configured = os.environ.get("GATE_VENV_MIRROR_ROOT", "").strip()
    if configured:
        return Path(configured).expanduser()
    return canonical_root().parent / "gate-venvs"


def gate_child_env(base: Mapping[str, str] | None = None) -> dict[str, str]:
    """构造门禁子进程环境：宿主未显式指定时统一 UTF-8（cp1252 会造编码假红）。"""
    env = dict(os.environ if base is None else base)
    env.setdefault("PYTHONUTF8", "1")
    env.setdefault("PYTHONIOENCODING", "utf-8")
    return env


def format_gate_environment_guidance(venv: Path, issues: Iterable[str]) -> str:
    """把探针问题转成可直接执行的处置指引（fail-closed 时打印）。"""
    mirror = gate_venv_mirror_root() / venv.name
    lines = ["[gate-env][FAIL] 门禁环境探针未通过，已 fail-closed（不会用该解释器产出检查结论）:"]
    lines.extend(f"  - {issue}" for issue in issues)
    lines.extend(
        [
            "可执行处置（任选其一，修复后重跑同一命令）:",
            "  1) 复制到无 Low 标签的 Medium 目录，再用 GATE_VENV 指向（脚本已先尝试自动复制）:",
            f'     robocopy "{venv}" "{mirror}" /MIR /NFL /NDL /NJH /NJS /NC /NS',
            f"     set GATE_VENV={mirror}",
            "  2) 具备 SeSecurityPrivilege 的提权 shell 修正该桶强制标签:",
            f'     icacls "{venv}" /setintegritylevel (OI)(CI)Medium /T /C',
            "  3) 自检（应打印 PASS）:",
            f'     "{gate_python(venv)}" scripts\\bootstrap_gate_env.py --probe',
            "参考: my_trader/docs/ops/门禁低完整性标签写盘被拒_根因与三种绕过_20261120.md",
        ]
    )
    return "\n".join(lines)


def _mirror_venv_for(venv: Path) -> Path:
    return gate_venv_mirror_root() / venv.name


def _mirror_is_usable(mirror: Path, repo: Path, extras: Iterable[str]) -> bool:
    """镜像快速复用：解释器存在 + 环境探针全过 + manifest 与当前锁/extras 一致。

    这里不重跑 import 探针（原始桶的 is_healthy 已跑过，镜像是逐字节复制），
    避免在每轮门禁上重复付数秒导入成本。
    """
    if not gate_python(mirror).exists():
        return False
    if assess_gate_environment(mirror, repo):
        return False
    manifest = read_manifest(mirror)
    return manifest.get("lock_sha256") == lock_sha256(repo) and sorted(
        manifest.get("extras", [])
    ) == sorted(resolve_extras(extras))


def _copy_venv_tree(source: Path, target: Path) -> None:
    """整树复制 gate-venv；先写 staging 再原子换位，失败不毁已有镜像。"""
    target.parent.mkdir(parents=True, exist_ok=True)
    stamp = f"{os.getpid()}-{int(time.time())}"
    staging = target.with_name(f"{target.name}.tmp-{stamp}")
    stale = target.with_name(f"{target.name}.stale-{stamp}")
    if staging.exists():
        shutil.rmtree(staging, ignore_errors=True)
    try:
        shutil.copytree(source, staging, symlinks=True)
    except (OSError, shutil.Error):
        # 半截 staging 不能留：一次失败可能残留近 1GB（下次重试也不复用它）。
        shutil.rmtree(staging, ignore_errors=True)
        raise
    swapped = False
    if target.exists():
        os.replace(target, stale)
        swapped = True
    try:
        os.replace(staging, target)
    except OSError:
        if swapped and stale.exists() and not target.exists():
            os.replace(stale, target)
        raise
    finally:
        if staging.exists():
            shutil.rmtree(staging, ignore_errors=True)
    if stale.exists():
        shutil.rmtree(stale, ignore_errors=True)


def repair_gate_environment(
    venv: Path,
    repo: Path = REPO,
    extras: Iterable[str] | None = None,
    quiet: bool = False,
) -> Path | None:
    """把内容健康的 Low 桶复制成 Medium 镜像并重验；返回镜像解释器或 None。

    只在原始桶**内容健康**时复制（坏桶复制过去仍是坏桶，交给正常供给路径）。
    显式 GATE_VENV_REPAIR=0/false/no/off 可关闭自动复制（审计/排障时用）。
    """
    wanted = resolve_extras(extras)
    if os.environ.get("GATE_VENV_REPAIR", "").strip().lower() in {"0", "false", "no", "off"}:
        _log(quiet, "GATE_VENV_REPAIR 已关闭，跳过自动复制")
        return None
    try:
        ok, why = is_healthy(venv, repo, wanted)
    except Exception as exc:  # noqa: BLE001 — 源桶探针异常时不复制
        _log(quiet, f"源 gate-venv 健康探针异常，跳过复制: {exc}")
        return None
    if not ok:
        _log(quiet, f"源 gate-venv 内容不健康（{why}），跳过复制")
        return None
    mirror = _mirror_venv_for(venv)
    if _mirror_is_usable(mirror, repo, wanted):
        print(f"[gate-env] 复用 Medium 镜像: {gate_python(mirror)}", flush=True)
        return gate_python(mirror)
    try:
        mirror.parent.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        print(
            f"[gate-env][WARN] Medium 镜像根不可创建 {mirror.parent}: {exc}",
            file=sys.stderr,
            flush=True,
        )
        return None
    try:
        with FileLock(str(mirror) + ".lock"):
            if _mirror_is_usable(mirror, repo, wanted):
                print(f"[gate-env] 复用 Medium 镜像: {gate_python(mirror)}", flush=True)
                return gate_python(mirror)
            _copy_venv_tree(venv, mirror)
            issues = assess_gate_environment(mirror, repo)
            if issues:
                print(
                    "[gate-env][WARN] 复制后环境探针仍失败: " + "; ".join(issues),
                    file=sys.stderr,
                    flush=True,
                )
                return None
            ok_copy, why_copy = is_healthy(mirror, repo, wanted)
            if not ok_copy:
                print(
                    f"[gate-env][WARN] 复制后内容探针失败: {why_copy}",
                    file=sys.stderr,
                    flush=True,
                )
                return None
            print(f"[gate-env] 已自动复制 Medium 桶: {gate_python(mirror)}", flush=True)
            return gate_python(mirror)
    except (OSError, GateLockTimeout, shutil.Error) as exc:
        print(
            f"[gate-env][WARN] 自动复制 Medium 桶失败: {exc}",
            file=sys.stderr,
            flush=True,
        )
        return None


def finalize_gate_environment(
    venv: Path,
    repo: Path = REPO,
    extras: Iterable[str] | None = None,
    quiet: bool = False,
) -> str:
    """健康桶的最后一道环境闸：可用则原样返回，Low/不可写则自愈或 fail-closed。"""
    wanted = resolve_extras(extras)
    issues = assess_gate_environment(venv, repo)
    if not issues:
        return str(gate_python(venv))
    print("[gate-env] 环境探针失败: " + "; ".join(issues), file=sys.stderr, flush=True)
    mirror = _mirror_venv_for(venv)
    if _mirror_is_usable(mirror, repo, wanted):
        print(f"[gate-env] 复用 Medium 镜像: {gate_python(mirror)}", flush=True)
        return str(gate_python(mirror))
    repaired = repair_gate_environment(venv, repo, wanted, quiet=quiet)
    if repaired is not None:
        return str(repaired)
    raise GateEnvironmentUnusable(format_gate_environment_guidance(venv, issues))


# ── 依赖清单 (优先 uv export, 回退 pyproject 解析) ────────────────────────────


def _uv() -> str:
    return shutil.which("uv") or "uv"


# nautilus 自 1.228 改由 _provision 显式 ``uv pip install`` PyPI wheel、xtquant 走 .pth,
# 两者都不进 export/fallback 的第三方清单, 故都在此登记为"本地处理"包被排除。
_LOCAL_PKG_PREFIXES = ("nautilus_trader", "nautilus-trader", "xtquant")


def _is_local_path_pkg(req: str) -> bool:
    name = req.strip().lower()
    return name.startswith(_LOCAL_PKG_PREFIXES)


def export_requirements(repo: Path, extras: Iterable[str]) -> str | None:
    """``uv export`` 出第三方依赖清单 (排除 nautilus/xtquant, 两者另行处理)。

    nautilus_trader 自 1.228 由 _provision 显式 ``uv pip install`` PyPI 预编 wheel,
    xtquant 走 .pth 复用本地包, 故两者都用 ``--no-emit-package`` 从清单排除; 但它们的
    传递依赖 (msgspec/pyarrow ...) 仍在清单里。失败 (网络/lock 不一致) 返回 None。
    """
    base = [
        _uv(),
        "export",
        "--format",
        "requirements-txt",
        "--no-emit-project",
        "--no-emit-package",
        "nautilus-trader",
        "--no-emit-package",
        "xtquant",
        "--no-hashes",
    ]
    for e in extras:
        base += ["--extra", e]
    # 先试 --frozen (用现成 lock, 不联网 re-lock); 失败再不带 (允许 re-lock)。
    for extra_flag in (["--frozen"], []):
        try:
            r = subprocess.run(
                base + extra_flag,
                cwd=repo,
                capture_output=True,
                text=True,
                errors="replace",
                timeout=600,
            )
        except (OSError, subprocess.TimeoutExpired):
            return None
        if r.returncode == 0 and r.stdout.strip():
            return r.stdout
    return None


def _nautilus_runtime_deps(root: Path) -> list[str]:
    """nautilus 走 .pth 时 pip 不会拉其传递依赖, 须从源树元数据补齐。

    优先 ``pyproject.toml``; 仅有 wheel 解包树 (``*.dist-info/METADATA``) 时回退读
    ``Requires-Dist`` (跳过带 extra / 平台标记的可选依赖)。
    """
    import tomllib

    nroot = nautilus_src(root)
    toml = nroot / "pyproject.toml"
    if toml.exists():
        ndata = tomllib.loads(toml.read_text(encoding="utf-8"))
        return list(ndata.get("project", {}).get("dependencies", []))

    deps: list[str] = []
    for meta in sorted(nroot.glob("nautilus_trader-*.dist-info/METADATA")):
        for line in meta.read_text(encoding="utf-8").splitlines():
            if not line.startswith("Requires-Dist:"):
                continue
            spec = line.split(":", 1)[1].strip()
            if " extra ==" in spec or "sys_platform" in spec:
                continue
            deps.append(spec)
        break
    return deps


def _purge_pip_nautilus(sp: Path) -> None:
    """移除 site-packages 里 pip 装的 nautilus, 避免遮蔽 .pth 链到磁盘 1.227 .pyd。"""
    for pattern in ("nautilus_trader", "nautilus_trader-*.dist-info"):
        for p in sp.glob(pattern):
            if p.is_dir():
                shutil.rmtree(p, ignore_errors=True)
            else:
                try:
                    p.unlink()
                except OSError:
                    logging.getLogger(__name__).debug("忽略异常继续", exc_info=True)
                    pass


def fallback_requirements(repo: Path, extras: Iterable[str]) -> str:
    """``uv export`` 不可用时, 直接从 pyproject 拼依赖清单。

    包含: my_trader 主依赖 + 选定 extras + **nautilus 自身的运行时依赖**
    (nautilus 走 .pth, pip 不会替它拉, 必须从 nautilus 元数据补)。
    排除本地 path 包 (nautilus_trader / xtquant)。
    """
    import tomllib

    root = canonical_root(repo)
    data = tomllib.loads((repo / "pyproject.toml").read_text(encoding="utf-8"))
    proj = data.get("project", {})
    deps: list[str] = list(proj.get("dependencies", []))
    opt = proj.get("optional-dependencies", {})
    for e in extras:
        deps += list(opt.get(e, []))
    deps += _nautilus_runtime_deps(root)

    seen: set[str] = set()
    out: list[str] = []
    for d in deps:
        if _is_local_path_pkg(d):
            continue
        if d not in seen:
            seen.add(d)
            out.append(d)
    return "\n".join(out) + "\n"


# ── 供给 ──────────────────────────────────────────────────────────────────────


def _log(quiet: bool, msg: str) -> None:
    if not quiet:
        print(f"  [gate-env] {msg}")


def _create_venv(venv: Path, pin: str) -> None:
    """``uv venv`` 建 gate-venv (幂等)。pin 版本不可得时 fail-loud（P1-b：禁止回退 3.12.13）。

    - venv 已在且 python 健在 → **复用** (再供给只需增量 pip install + 改 .pth),
      不重建, 不清空已装的包。
    - 目录在但 python 缺 (上次供给中途崩了的残骸) → 加 ``--clear`` 重建。
    - 都没有 → 全新建。
    """
    if gate_python(venv).exists():
        actual = _probe_python_version(gate_python(venv))
        if actual != pin:
            raise RuntimeError(
                f"已有 gate-venv Python {actual or '未知'} != {pin}；"
                "拒绝原地重建共享环境，请使用符合版本的独立桶"
            )
        return
    clear = ["--clear"] if venv.exists() else []
    for python_arg in (pin,):
        try:
            r = subprocess.run(
                [_uv(), "venv", str(venv), "--python", python_arg, *clear],
                capture_output=True,
                text=True,
                errors="replace",
                timeout=600,
            )
        except (OSError, subprocess.TimeoutExpired) as e:
            raise RuntimeError(f"uv venv 执行失败: {e}") from e
        if r.returncode == 0:
            return
    raise RuntimeError(f"uv venv 失败:\n{(r.stderr or r.stdout).strip()}")


def _pip_install(py: Path, reqs_text: str) -> None:
    """把依赖清单**增量**装进 gate-venv (uv pip install, 绝不 sync → 不会清空)。"""
    fd, tmp = tempfile.mkstemp(prefix="gate-reqs-", suffix=".txt")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(reqs_text)
        try:
            r = subprocess.run(
                [_uv(), "pip", "install", "--python", str(py), "-r", tmp],
                capture_output=True,
                text=True,
                # 中文 Windows 下 uv 输出含非 ASCII, 显式 utf-8+replace 防解码崩
                # (本仓已知坑: text=True 缺 errors 处理会静默给出空 stdout)。
                encoding="utf-8",
                errors="replace",
                timeout=2400,
            )
        except (OSError, subprocess.TimeoutExpired) as e:
            raise RuntimeError(f"uv pip install 执行失败: {e}") from e
        if r.returncode != 0:
            tail = ((r.stderr or "") + (r.stdout or ""))[-800:].strip() or "(uv 无输出)"
            raise RuntimeError(f"uv pip install 失败 (退出码 {r.returncode}); uv 输出尾部:\n{tail}")
    finally:
        try:
            os.unlink(tmp)
        except OSError:
            logging.getLogger(__name__).debug("忽略异常继续", exc_info=True)
            pass


def write_pth(py: Path, root: Path, extras: Iterable[str] | None = None) -> Path:
    """把 nautilus/xtquant 源根写进 gate-venv 的 .pth (复用已编 .pyd, 零重建)。"""
    sp = site_packages(py)
    if sp is None:
        raise RuntimeError("找不到 gate-venv 的 site-packages —— 无法写 .pth")
    pth = sp / _PTH_FILENAME
    pth.write_text(pth_content(root, extras), encoding="utf-8")
    return pth


# 同规范根下 .gate-venv-* 若超过这么多天没再被供给 (manifest mtime 判), 视为候选废弃桶。
_STALE_BUCKET_DAYS = 14.0


def prune_stale_buckets(
    current: Path,
    root: Path | None = None,
    *,
    max_age_days: float = _STALE_BUCKET_DAYS,
    quiet: bool = False,
) -> list[Path]:
    """回收同规范根下废弃的旧 gate-venv 分桶。返回实际删除的目录列表。

    默认**只记日志、不删** (零风险); 设环境变量 ``GATE_PRUNE_BUCKETS=1`` 才真删。
    真删时仍保守: 仅当目录 ① 不是当前桶 ② 没有并发 ``<dir>.lock`` (供给锁) ③ 最近一次
    供给 (manifest mtime, 缺则目录 mtime) 距今 > ``max_age_days`` 天, 三者全满足才删。

    ⚠️ 残留风险: 跑 pytest (读 venv) **不持锁** (设计上只有供给阶段加锁), 故"无锁 +
    够旧"无法 100% 证明没人在用该桶 —— 这正是默认不删、需显式 opt-in 的原因。删除
    失败 (Windows 文件占用等) 只记日志不抛, 绝不让清理打断供给主流程。
    """
    root = root or canonical_root()
    opted_in = os.environ.get("GATE_PRUNE_BUCKETS", "") == "1"
    removed: list[Path] = []
    now = time.time()
    try:
        entries = sorted(root.glob(".gate-venv-*"))
    except OSError:
        return removed
    # 裸 .gate-venv 是旧命名方案(无 lock 后缀)的孤儿: 当前 gate_venv_dir 只产出
    # .gate-venv-<sha> 分桶, 不会再创建裸名; 但 glob(".gate-venv-*") 不匹配裸名 →
    # 它会永远漏网堆积。这类孤儿常是上个大版本(如 NT 1.227)的残骸, .pth 还链着旧
    # 源码树, 手动诊断若误抓它会得到与当前 master 不符的假报。纳入回收候选, 仍受循环里
    # "非当前 + 无锁 + 够旧"三重保护(若用户用 GATE_VENV 指向裸名, current==裸名会被跳过)。
    bare = root / ".gate-venv"
    if bare.is_dir() and bare not in entries:
        entries.append(bare)
    for d in entries:
        if not d.is_dir():
            continue  # 跳过 .gate-venv-<sha>.lock 之类的文件
        try:
            if d.resolve() == current.resolve():
                continue  # 当前正在用的桶
        except OSError:
            logging.getLogger(__name__).debug("忽略异常继续", exc_info=True)
            continue
        if Path(str(d) + ".lock").exists():
            continue  # 有人持供给锁 (可能正被供给/使用), 保守跳过
        man = manifest_path(d)
        try:
            ts = man.stat().st_mtime if man.exists() else d.stat().st_mtime
        except OSError:
            logging.getLogger(__name__).debug("忽略异常继续", exc_info=True)
            continue
        age_days = (now - ts) / 86400.0
        if age_days <= max_age_days:
            continue  # 还新, 留着
        if not opted_in:
            _log(
                quiet,
                f"发现废弃 gate-venv 分桶 {d.name} ({age_days:.0f} 天未供给); "
                "未删 (设 GATE_PRUNE_BUCKETS=1 启用回收)",
            )
            continue
        try:
            shutil.rmtree(d)
            removed.append(d)
            _log(quiet, f"回收废弃 gate-venv 分桶 ({age_days:.0f} 天未供给): {d.name}")
        except OSError as e:  # 单个删除失败不影响其余, 保守跳过
            _log(quiet, f"回收 {d.name} 失败 (跳过): {e}")
    return removed


def _nautilus_pypi_spec(repo: Path = REPO) -> str:
    """从 pyproject.toml 的 dependencies 提取 nautilus_trader 的 PyPI pin (单一事实源)。"""
    import tomllib

    data = tomllib.loads((repo / "pyproject.toml").read_text(encoding="utf-8"))
    for dep in data.get("project", {}).get("dependencies", []):
        if dep.strip().lower().startswith(("nautilus_trader", "nautilus-trader")):
            return dep.strip()
    return "nautilus_trader"  # 兜底: pyproject 无 pin 时装最新


# ── pip 自身漏洞面 (2026-09-21) ──────────────────────────────────────────────
# 依据：`scripts/pip_audit_gate.py` 的输入面是 **gate-venv 内的全部已安装包**
# （`python -m pip freeze`，**含 pip 自身**），而 gate-venv 由 `uv venv` 建成 ——
# uv 默认**不装 pip** ⇒ 原实现「缺 pip 则 `ensurepip --upgrade`」装到的是
# **CPython 内置 pip**，其版本随解释器冻结：Python 3.12.13 → pip 25.0.1
# （携 6 条 CVE，是本保障机制的出处）；Python 3.13.16 → pip 26.2.1（实测
# 2026-10-28）已 ≥ 最低安全版本，ensurepip 后无需再走升级通道，但保障逻辑保留
# —— 解释器补丁升级仍可能冻结出旧 pip，达标判定不因「当前恰好达标」而退役。
_PIP_MIN_SAFE_VERSION = "26.2"

# 单个升级通道的超时。实测：无竞争时数秒~数十秒即可完成；有 uv 缓存锁竞争时
# `uv pip install` 可 >300s 不返回 ⇒ 取 300s/通道，并配 `python -m pip` 回退通道。
_PIP_UPGRADE_TIMEOUT_SEC = 300


def _parse_version_tuple(text: str) -> tuple[int, ...]:
    """取版本号的前导数字段：``"26.1.2"`` → ``(26, 1, 2)``、``"26.0.dev0"`` → ``(26, 0)``."""
    parts: list[int] = []
    for chunk in text.strip().split("."):
        digits = ""
        for ch in chunk:
            if not ch.isdigit():
                break
            digits += ch
        if not digits:
            break
        parts.append(int(digits))
    return tuple(parts)


def _probe_pip_version(py: Path) -> str | None:
    """读 gate-venv 的 pip 版本；pip 缺失或探针失败返回 ``None``."""
    try:
        r = subprocess.run(
            [str(py), "-c", "import pip;print(pip.__version__)"],
            capture_output=True,
            text=True,
            errors="replace",
            timeout=30,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if r.returncode != 0:
        return None
    return r.stdout.strip() or None


def ensure_secure_pip(py: Path, *, quiet: bool = False) -> tuple[bool, str]:
    """确保 gate-venv 的 pip **存在且 ≥** ``_PIP_MIN_SAFE_VERSION``。

    返回 ``(ok, note)``：``ok=True`` 表示已达标（本就达标或升级成功）。
    ``ok=False`` 时由**调用方**决定是否阻断 —— 供给路径 (`_provision`) 阻断
    （供给本就联网，静默降级会留下一个"必然红"的 venv）；快路径
    (`ensure_gate_env`) 仅告警（venv 本身可用，不该让整个门禁起不来）。

    升级后**二次探针复核版本**，不采信退出码（S4「失败但 exit 0」）。

    升级走**两条通道**（`uv pip install` → `python -m pip install --ignore-installed
    --no-deps`）。前者快且不依赖 RECORD，但会取 uv 缓存锁（并发跑门禁时可 >300s
    不返回，实测）；后者用 venv 自带 pip、不碰 uv 锁，**必须带 `--ignore-installed`**
    —— `--upgrade` 与 `--upgrade --force-reinstall` 在 `ensurepip` 造的 venv 上均因
    「pip 无 RECORD ⇒ 拒绝自我卸载」而失败（两条均有实测记录）。

    且**每次尝试后一律探针复核（含超时/报错分支）**：实测存在「命令 300s 被判超时、
    但 pip 实际已升级成功」的情形，按「超时即失败」处理会把成功误判为失败，
    进而在供给路径触发 `raise`（即便 pip 已修好，venv 仍建不出来）。
    **退出口径唯一：探针说达标才算达标。** 各通道皆未达标才判 ``False``。
    """
    cur = _probe_pip_version(py)
    if cur is not None and _parse_version_tuple(cur) >= _parse_version_tuple(_PIP_MIN_SAFE_VERSION):
        return True, f"pip {cur} 已达标 (≥{_PIP_MIN_SAFE_VERSION})"

    # pip 完全缺失时必须先 ensurepip —— 升级动作本身要有一个可用的 pip。
    if cur is None:
        _log(quiet, "gate-venv 缺 pip，先 ensurepip 以获得可用 pip")
        try:
            ep = subprocess.run(
                [str(py), "-m", "ensurepip", "--upgrade"],
                capture_output=True,
                text=True,
                errors="replace",
                timeout=120,
            )
        except (OSError, subprocess.TimeoutExpired) as e:
            return False, f"ensurepip 执行失败: {e}"
        if ep.returncode != 0:
            return False, f"ensurepip 失败: {ep.stderr[-300:]}"

    spec = f"pip>={_PIP_MIN_SAFE_VERSION}"
    # 两条通道按序尝试（2026-09-21 全部实测定形，非设计臆测）：
    #   ① `uv pip install` —— 快，且**不依赖 RECORD**（uv 自己的安装器）。
    #      但会取 uv 缓存锁：并发跑门禁时 gate 自身在跑 `uv tool run pip-audit`，
    #      本机实测该调用可 >300s 不返回 ⇒ 必须有回退。
    #   ② `python -m pip install --ignore-installed --no-deps` —— 用 venv 自带 pip，
    #      不碰 uv 缓存锁。**必须是 `--ignore-installed`**：
    #        · `--upgrade` 失败：`not uninstall pip / no RECORD file was found for pip`
    #          （`ensurepip` 装的 pip 不写 RECORD ⇒ 现代 pip 拒绝自我卸载）
    #        · `--upgrade --force-reinstall --no-deps` **同样失败**（同上）
    #        · `--ignore-installed` 语义上**跳过卸载**、直接覆盖 ⇒ 实测定版
    #          （25.0.1 → 26.2.1）。
    #      ⚠ pip 常见显示怪癖：成功后它可能打印 `Successfully installed pip-<自身模块版本>`
    #        （如 `pip-25.0.1`）⇒ **绝不能看输出判成败**，一律以下方二次探针为准（S4）。
    # 两条都失败才判 False。
    channels: list[tuple[str, list[str]]] = []
    uv = shutil.which("uv")
    if uv:
        channels.append(("uv", [uv, "pip", "install", "--python", str(py), "--upgrade", spec]))
    channels.append(
        (
            "pip",
            [
                str(py),
                "-m",
                "pip",
                "install",
                "--ignore-installed",
                "--no-deps",
                spec,
            ],
        )
    )

    errs: list[str] = []
    min_t = _parse_version_tuple(_PIP_MIN_SAFE_VERSION)
    for name, argv in channels:
        try:
            r = subprocess.run(
                argv,
                capture_output=True,
                text=True,
                errors="replace",
                timeout=_PIP_UPGRADE_TIMEOUT_SEC,
            )
        except (OSError, subprocess.TimeoutExpired) as e:
            errs.append(f"{name}: {e}")
        else:
            if r.returncode != 0:
                errs.append(f"{name}: exit {r.returncode} {r.stderr[-200:]}")

        # ★ 每次尝试之后**一律探针复核**，且**必须在异常分支上也复核**：
        #   实测（2026-09-21）—— 通道 ② 在 300s 处被判定 TimeoutExpired，
        #   但目标 venv 的 pip **实际已完成升级**（25.0.1 → 26.2.1）。
        #   若按「超时即失败」处理，会把一次成功误判为失败，进而在供给路径
        #   触发 `raise` ⇒ **即便 pip 已修好，venv 仍建不出来**（回归）。
        #   这与 S4「失败但 exit 0」是同一枚硬币的两面：**成功但报失败**。
        #   故退出口径唯一：**探针说达标才算达标**。
        now = _probe_pip_version(py)
        if now is not None and _parse_version_tuple(now) >= min_t:
            note = f"pip {cur or '缺失'} → {now}"
            if errs:
                note += f"（{name} 通道超时/报错但探针复核已达标）"
            return True, note

    return (
        False,
        f"升级 pip 失败（各通道均未达标，末次探针 "
        f"{_probe_pip_version(py) or '不可读'}）: " + " | ".join(errs),
    )


def _provision(venv: Path, root: Path, repo: Path, extras: list[str], quiet: bool) -> None:
    pin = python_pin(repo)
    _log(quiet, f"建 venv ({pin}) @ {venv}")
    _create_venv(venv, pin)
    py = gate_python(venv)

    reqs = export_requirements(repo, extras)
    source = "uv export"
    if reqs is None:
        _log(quiet, "uv export 不可用, 回退 pyproject 依赖清单")
        reqs = fallback_requirements(repo, extras)
        source = "pyproject 回退"
    _log(quiet, f"装第三方依赖 ({source}, extras={extras})")
    _pip_install(py, reqs)

    # NT 1.228: nautilus 改从 PyPI 显式装官方预编 wheel (而非 .pth 复用 1.227 源码树);
    # 版本取自 pyproject 的 nautilus_trader pin (单一事实源, 不漂移)。
    nspec = _nautilus_pypi_spec(repo)
    _log(quiet, f"装 nautilus PyPI 预编 wheel ({nspec})")
    _pip_install(py, nspec + "\n")

    # 保证 pip **存在且 ≥ 最低安全版本**（见 _PIP_MIN_SAFE_VERSION 说明）。
    # 「仅存在」不够：CPython 内置 pip 25.0.1 自带 6 条 pip CVE，会让
    # pip-audit 在 L3 恒红。此处 FAIL 是刻意的 fail-loud —— 静默留下一个
    # "必然红"的 venv，比供给直接失败更难排查（S4「失败但无信号」）。
    pip_ok, pip_note = ensure_secure_pip(py, quiet=quiet)
    if not pip_ok:
        raise RuntimeError(f"pip 安全版本保障失败: {pip_note}")
    _log(quiet, f"pip 就绪: {pip_note}")

    # 不再 _purge_pip_nautilus、也不写 nautilus 的 .pth (否则 1.227 源码树会遮蔽 1.228);
    # 仅真 xtquant 走 .pth 复用本地包 (xtquant-real 档位或规范根默认路径存在时)。
    _log(quiet, f"写 .pth 链接本地包 (extras={extras})")
    write_pth(py, root, extras)

    ok, ver = probe_imports(py)
    if not ok:
        raise RuntimeError(f"供给后 import 探针仍失败: {ver}")
    nt_error = _nautilus_version_error(ver, repo)
    if nt_error:
        raise RuntimeError(nt_error)
    write_manifest(
        venv,
        python_version=pin,
        nautilus_version=ver,
        lock_sha=lock_sha256(repo),
        extras=extras,
    )
    _log(quiet, f"供给完成 (nautilus {ver})")
    # 顺带回收同规范根下废弃的旧分桶 (默认只记日志; best-effort, 失败不影响供给)。
    prune_stale_buckets(venv, root, quiet=quiet)


def ensure_gate_env(
    *,
    force: bool = False,
    extras: Iterable[str] | None = None,
    repo: Path = REPO,
    quiet: bool = False,
) -> str:
    """确保 gate-venv 就绪, 返回其 python 绝对路径。幂等: 健康则秒回。

    供给前先做无锁健康探针 (快路径); 需供给才抢文件锁, 抢到后**再探一次**
    (期间别的 session 可能已供给好) 避免重复劳动。
    """
    extras = resolve_extras(extras)
    venv = gate_venv_dir(repo, extras)
    root = canonical_root(repo)

    # NT 1.228: nautilus 从 PyPI 装, 不再依赖规范根的 nautilus_trader 源码树, 故不检查。
    if not force:
        ok, why = is_healthy(venv, repo, extras)
        if ok:
            # 快路径**就地** pip 安全版本修复：刻意不重建 venv —— 重建要重装
            # 全部依赖，成本高且会与并发跑门禁的会话争抢。失败仅告警不阻断
            # （venv 本身可用，不该让整个门禁起不来），但必须**响亮**：否则
            # pip-audit 报的 pip 自身漏洞会被误当成项目依赖漏洞去排查。
            # 健康只证明 pip 可导入，安全升级仍会写共享 site-packages。
            # 达标路径纯读；需要升级时与完整供给共用同一把锁，锁内再探针复核。
            pip_version = _probe_pip_version(gate_python(venv))
            if pip_version is not None and _parse_version_tuple(
                pip_version
            ) >= _parse_version_tuple(_PIP_MIN_SAFE_VERSION):
                pip_ok, pip_note = True, f"pip {pip_version} 已达标"
            else:
                venv.parent.mkdir(parents=True, exist_ok=True)
                with FileLock(str(venv) + ".lock"):
                    pip_ok, pip_note = ensure_secure_pip(gate_python(venv), quiet=quiet)
            if not pip_ok and not quiet:
                print(
                    f"[WARN] gate-venv 的 pip 未达安全版本 {_PIP_MIN_SAFE_VERSION}: "
                    f"{pip_note} —— pip-audit 可能仍报 pip 自身漏洞（非项目依赖）",
                    file=sys.stderr,
                )
            _log(quiet, f"gate-venv {why}, 跳过供给 ({pip_note})")
            # 2026-11-23: 内容健康不等于能跑 —— Low 完整性桶/只读目录会在这里被拦下。
            # 先尝试自动复制 Medium 镜像并重验；修不好就 fail-closed，禁止静默用坏桶
            # 把 sqlite/PermissionError 写盘拒绝伪装成代码红。
            return finalize_gate_environment(venv, repo, extras, quiet=quiet)
        _log(quiet, f"gate-venv 需供给: {why}")

    venv.parent.mkdir(parents=True, exist_ok=True)
    with FileLock(str(venv) + ".lock"):
        ready = False
        if not force:
            ok, _ = is_healthy(venv, repo, extras)
            if ok:
                _log(quiet, "另一进程已供给好 gate-venv, 直接复用")
                ready = True
        if not ready:
            _provision(venv, root, repo, extras, quiet)
    return finalize_gate_environment(venv, repo, extras, quiet=quiet)


# ── CLI ───────────────────────────────────────────────────────────────────────


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description="门禁环境供给器 —— 造/复用隔离的 gate-venv (零 nautilus 重建)",
    )
    ap.add_argument("--force", action="store_true", help="强制重供给 (忽略健康探针)")
    ap.add_argument(
        "--print",
        dest="print_only",
        action="store_true",
        help="只打印 gate-venv 的 python 路径 (不供给)",
    )
    ap.add_argument(
        "--probe",
        action="store_true",
        help="只跑完整性/可写性探针并打印结果 (失败 exit 1)",
    )
    ap.add_argument(
        "--extra",
        action="append",
        dest="extras",
        metavar="NAME",
        help=f"覆盖默认 extras (可多次); 默认 {DEFAULT_EXTRAS}",
    )
    args = ap.parse_args(argv)

    if args.print_only:
        venv = gate_venv_dir()
        printed_py = gate_python(venv)
        if printed_py.exists():
            # 2026-11-23: 打印面也要避开 Low 桶 —— 审计/脚本常用 --print 取解释器，
            # 直接给出 Low 路径会把写盘拒绝带进后续命令。已有 Medium 镜像时优先它；
            # 否则保留原路径但响亮警告（--print 契约是不供给，不在此触发复制）。
            issues = assess_python_environment(printed_py, REPO)
            mirror = _mirror_venv_for(venv)
            if issues and _mirror_is_usable(mirror, REPO, resolve_extras(None)):
                print(gate_python(mirror))
                return 0
            if issues:
                print(
                    "[gate-env][WARN] 该解释器环境探针未通过（" + "; ".join(issues) + "）: "
                    "先跑 scripts/bootstrap_gate_env.py --probe 自愈或看处置指引",
                    file=sys.stderr,
                )
        print(printed_py)
        return 0

    extras = resolve_extras(args.extras)
    try:
        py = ensure_gate_env(force=args.force, extras=extras)
    except GateEnvironmentUnusable as e:
        # fail-closed: 指引已在异常文本里，不再伪装成普通供给失败。
        print(str(e))
        return 1
    except Exception as e:  # noqa: BLE001 — CLI 边界统一兜底成清晰错误码
        print(f"  [gate-env] [FAIL] 供给失败: {e}")
        return 1
    if args.probe:
        print(f"[gate-env] 环境探针 PASS: {py}")
    print(py)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print("\n已中断 (Ctrl+C)。")
        sys.exit(130)
