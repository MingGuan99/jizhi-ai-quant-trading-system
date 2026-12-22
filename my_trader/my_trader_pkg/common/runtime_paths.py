"""发行终端运行时状态落点的**唯一权威**（R9-A-1，2026-09-22）。

对外四个**惰性**解析器：``terminal_state_root()`` / ``runtime_data_dirs()``
/ ``log_dir()`` / ``hot_config_dir()`` —— 后两者 R11-A-6 补入，承接原先散落在
``dependency_health`` / ``compliance_report`` / ``configs.hot_watcher`` /
``configs.manager._persist_to_hot`` 的内联默认（CWD 相对或锚只读代码根）。

运行时状态根只接受显式环境变量或单机默认 STATE 落点；活动运行树判据已退役。

## 为什么需要这一个模块

安装态的代码根是 ``C:\\Program Files\\<产品名>``：Tauri 的 WiX 模板是
``InstallScope="perMachine"`` + ``$(var.PlatformProgramFilesFolder)``（实测已构建
产物 ``target/release/wix/x64/main.wxs:28`` 与 ``:91-92``），非管理员**只读**。
而平台的状态落点默认值分两类，安装态**两类全废**：

① **锚定代码根的绝对默认** —— ``data/intel``（``intel/config.py``）、``logs``、
   ``backups``、``configs/hot``：写只读目录 ⇒ 失败；
② **继承 CWD 的相对默认** —— ``"logs"``（``engine_snapshot``）、
   ``"data/reconciliation"``、``"logs/reports"``、``"logs/dependency-health"``：
   schtasks → wscript → bat 这条链**从不 cd**（``register_common.bat_head`` 与
   ``run_hidden.vbs`` 的 ``sh.Run`` 都不设工作目录），计划任务进程 CWD =
   ``C:\\Windows\\System32`` ⇒ 写系统目录，非管理员必败。

叠加「``.env`` 不随包、``stage_windows_release_tree`` 不注入任何 env」⇒ 客户机上
没有任何一层把这些默认值掰到可写位置。

## 为什么两侧必须共用这一份

R10-B-1（#5996）已给**常驻四进程**注入用户目录五键，但那份布局内联在
``run_xtquant_launcher._build_secure_runtime_env`` 里，而**批次计划任务链不经过
launcher**（schtasks 直接拉 bat）。更关键的是读写必须同源：
``web_monitor/routers/api.py`` 有六处 ``env_str("MT_INTEL_DATA_DIR", <仓库根默认>)``
—— 若批次把池数据写进用户目录、而 Web 仍读安装目录，前端 ``PoolsView`` 恒空，
即 R9-A-1 的原始症状原样复现。故布局抽成本模块，launcher 与 bat 两侧共用，
**禁止第二份**（``authority_sources.md``）。

本模块**模块级**只依赖 stdlib、不 import 任何项目内模块，因为 ``scripts/`` 下的
注册器要在 ``my_trader_pkg`` 尚未上 sys.path 的早期阶段就能拿到落点（它们只用
``terminal_state_root`` / ``runtime_data_dirs`` / ``runtime_data_env`` 三者）。

## 覆盖键读取归属（R11-A-6 判据）

``MT_WEB_LOG_DIR`` / ``MT_HOT_CONFIG_DIR`` 两个覆盖键在 ``log_dir()`` /
``hot_config_dir()`` 的**调用期**、经 ``env_utils.env_str_raw`` 读（仓内「显式 env
覆盖」直读白名单，同 ``MT_STATE_DB``）—— 本模块不裸读 ``os.environ`` 取覆盖键。
理由：棘轮 ``code_debt_env_bypass`` 对 configs 域外的裸直读「只减不增」（该池语义 =
绕过 ConfigManager 单一权威源；白名单读法即权威读法），而这两键恰是「显式覆盖」
语义。缺省锚点仍只由本模块给出，调用方不复制布局。

``terminal_state_root()`` 的两个**平台**变量（``LOCALAPPDATA`` / ``USERPROFILE``）
同款走白名单（2026-09-26 补全，L3 清红 T6）：此前它是本模块仅剩的 2 处裸直读，而
``os.environ.get(name, "")`` 与 ``env_str_raw(name)`` 语义逐字等价（后者内部
``_os_env_raw`` 同样是「strip 后空值视同缺失」）⇒ 零行为变更。改后本模块**零**裸读。
「模块级只依赖 stdlib」的早期加载约束不受影响：``env_utils`` 仍是**调用期**导入，
与 ``log_dir()`` / ``hot_config_dir()`` 同款；且任何调用方都必先
``from my_trader_pkg.common.runtime_paths import …``，那一刻 ``my_trader_pkg``
已然可导入（全仓无按文件路径加载本模块的先例）。
"""

from __future__ import annotations

import json
import logging
import os
import sys
from collections.abc import Sequence
from pathlib import Path

#: 模块级 logger（stdlib 依赖，不引入项目内模块 —— 见模块 docstring 的早期加载约束）。
logger = logging.getLogger(__name__)

#: 用户可写状态根目录名（与既有 ``%LOCALAPPDATA%\\hx-terminal`` 凭证落点同源，
#: 见 ``run_xtquant_launcher._terminal_config_dir`` 的历史结论）。
STATE_DIR_NAME = "jizhi-ai-quant-public"

#: ``LOCALAPPDATA`` 缺失时的回退环境变量（服务账户/精简环境可能没有前者）。
_FALLBACK_ENV = "USERPROFILE"

#: 日志根覆盖键（R10-B-1 五键之一，由 ``runtime_data_env`` 注入子进程/bat）。
LOG_DIR_ENV = "MT_WEB_LOG_DIR"

#: 热配置目录覆盖键（R11-A-6 登记）。已在 ``configs/manager._persist_to_hot``、
#: ``configs.hot_watcher``、``configs.get_hot_watcher`` 三处消费，此前各自内联解析。
HOT_CONFIG_DIR_ENV = "MT_HOT_CONFIG_DIR"

# 单机安装和计划任务共用的显式 STATE 根；由安装切换时的用户环境持久绑定。
STATE_ROOT_ENV = "MT_TASK_STATE_ROOT"

#: 客户态代码根自证键（H-4，2026-11-18）：``register_common.bat_head`` 在客户态 bat
#: 里显式下发，批入口据此拒绝「拿着 A 树的环境执行 B 树代码」的跨树执行。
#: 与 ``scripts/register_common.ROOT_ENV`` 同值 —— 注册器早期加载阶段不能 import
#: 本模块，故字面值两处登记，一致性由 ``tests/test_run_batch_env_20261118.py`` 锁死。
CODE_ROOT_ENV = "MT_TASK_RUNTIME_ROOT"

#: 状态根授权 ACE 的权限位：``(OI)(CI)(M)`` = 目录/文件继承的 Modify。
#: 用 Modify 而非只读：留痕/收据/心跳既要非提权读，也要非提权进程能补写。
_STATE_ROOT_ACE = "(OI)(CI)(M)"

#: 状态根 ``icacls`` 授权调用的超时（秒）。icacls 对单个目录是毫秒级，超时只防卡死。
_STATE_ROOT_ACL_TIMEOUT_S = 30.0


def terminal_state_root(root: Path | None = None) -> Path:
    """发行终端 STATE 根：显式绑定优先，缺省为用户目录。

    与安装目录（只读）严格分离。``LOCALAPPDATA`` 缺失时回退用户主目录 —— 保持与
    既有凭证落点同一套回退语义，不新造第二种。

    两个平台变量经 ``env_utils.env_str_raw``（**调用期**导入）读，口径见模块
    docstring「覆盖键读取归属」：与 ``os.environ.get(name, "")`` 逐字等价。
    """
    from my_trader_pkg.env_utils import env_str_raw

    explicit = str(root) if root is not None else env_str_raw(STATE_ROOT_ENV).strip()
    if explicit:
        target = Path(explicit)
        if not target.is_absolute() or is_under_readonly_anchor(target):
            raise RuntimeError(f"STATE 根必须是安装/系统目录之外的绝对路径: {explicit}")
        return target
    local = env_str_raw("LOCALAPPDATA").strip()
    if not local:
        local = env_str_raw(_FALLBACK_ENV).strip() or str(Path.home())
    return Path(local) / STATE_DIR_NAME


def writable_runtime_roots() -> tuple[Path, ...]:
    """运行时文件**允许写入**的根集合（唯一判据来源）。

    客户安装态只有一个根：``terminal_state_root()``（``%LOCALAPPDATA%\\hx-terminal``）。
    """
    roots: list[Path] = [terminal_state_root()]
    return tuple(roots)


def _norm_abs(p: Path) -> str:
    """解析真实绝对路径用于前缀比较（Windows 大小写不敏感）。

    ``abspath`` 只规范字面路径，无法识别目录联接点 / 符号链接：攻击者可把白名单
    状态根指向 ``Program Files`` 或 ``Windows``，让写入越过黑名单锚点。用
    ``realpath`` 解析现有路径组件；目标尚不存在时仍保留正常的字面规范化语义。
    """
    return os.path.normcase(os.path.realpath(os.path.abspath(str(p))))


def _is_under(candidate: Path, root: Path) -> bool:
    """``candidate`` 是否等于 ``root`` 或位于其**子树**之下（带分隔符前缀，防误配）。"""
    normalized: tuple[str, str] | None = None
    try:
        normalized = (_norm_abs(candidate), _norm_abs(root))
    except (OSError, ValueError) as exc:
        logger.debug("运行时路径规范化失败（按不在根下处理）: %s", exc)
    if normalized is None:
        return False
    c, r = normalized
    return c == r or c.startswith(r.rstrip("\\/") + os.sep)


#: 只读锚点环境变量（安装目录 / 系统目录）。运行时写入落其下在客户机上必败。
_READONLY_ANCHOR_ENVS: tuple[str, ...] = (
    "ProgramFiles",
    "ProgramFiles(x86)",
    "ProgramW6432",
    "SystemRoot",
    "windir",
)


def readonly_anchors() -> tuple[Path, ...]:
    """已知**只读**锚点（Program Files / Windows 目录），经白名单读法取环境。

    经 ``env_utils.env_str_raw``（调用期导入）读 —— 本模块**零裸读** ``os.environ``，
    与 ``terminal_state_root`` 同一口径（棘轮 ``code_debt_env_bypass`` 只减不增）。
    """
    from my_trader_pkg.env_utils import env_str_raw

    out: list[Path] = []
    seen: set[str] = set()
    for name in _READONLY_ANCHOR_ENVS:
        raw = env_str_raw(name).strip()
        if not raw:
            continue
        key = os.path.normcase(os.path.abspath(raw))
        if key in seen:
            continue
        seen.add(key)
        out.append(Path(raw))
    return tuple(out)


def is_under_readonly_anchor(candidate: str | Path) -> bool:
    """``candidate`` 是否落在只读锚点（Program Files / Windows）之下。"""
    normalized: Path | None = None
    try:
        normalized = Path(str(candidate)).expanduser()
    except (OSError, ValueError, TypeError) as exc:
        logger.debug("只读锚点路径解析失败（按不在锚点下处理）: %s", exc)
    if normalized is None:
        return False
    return any(_is_under(normalized, a) for a in readonly_anchors())


def is_under_writable_runtime_root(
    candidate: str | Path, *, roots: Sequence[Path] | None = None
) -> bool:
    """``candidate`` 是否等于某个可写运行时根或位于其**子树**之下，且不在只读锚点下。

    前缀比较带分隔符（``<root>\\`` / ``<root>/``），避免 ``C:\\a\\bc`` 被误判在
    ``C:\\a\\b`` 之下。路径可不存在（只做字符串规范化，不触碰文件系统）。
    """
    normalized: Path | None = None
    try:
        normalized = Path(str(candidate)).expanduser()
    except (OSError, ValueError, TypeError) as exc:
        logger.debug("可写根路径解析失败（按不在根下处理）: %s", exc)
    if normalized is None:
        return False
    if is_under_readonly_anchor(normalized):
        return False
    allowed = tuple(roots) if roots is not None else writable_runtime_roots()
    return any(_is_under(normalized, r) for r in allowed)


def assert_writable_runtime_path(
    path: str | Path,
    *,
    roots: Sequence[Path] | None = None,
    context: str = "",
) -> Path:
    """fail-closed 守卫：运行时写入目标必须落在**用户可写运行时根**之下。

    为什么必须有这一闸
    ------------------
    安装态代码根是 ``C:\\Program Files\\<产品名>``（WiX ``perMachine``），非管理员
    **只读**；计划任务链（schtasks → wscript → bat）从不 ``cd`` ⇒ CWD 相对默认落到
    ``C:\\Windows\\System32``，同样不可写。把运行时文件（状态库 / 日志 / 缓存 / 凭证）
    写到这两处的代码在客户机上**必然写失败**，且往往在运行期首写才暴露，排障成本极高
    （R9-A-1 原始症状：前端股票池恒空）。

    判定为**两道合取**（缺一不可，失败即 fail-closed）：
    1. **白名单**：目标位于 ``roots``（缺省 :func:`writable_runtime_roots`）之一或其子树；
    2. **黑名单**：目标**不得**位于只读锚点（:func:`readonly_anchors`，Program Files /
       Windows 目录）之下。

    第 2 道不是冗余：只读锚点是**绝对**不可写的物理事实，即便有人把状态根显式配置到
    ``C:\\Program Files\\...``（配置写错 / 迁移残留），也必须拒绝而不是"照配照写"。

    Parameters
    ----------
    path : str | Path
        待写入目标（文件或目录，**可不存在**；只做路径规范化，不触碰文件系统）。
    roots : Sequence[Path], optional
        允许根覆盖（测试 / 特殊布局）。缺省 = :func:`writable_runtime_roots`。
    context : str
        归因前缀（如 ``"launcher"`` / ``"state_db"``），进异常文案便于定位调用点。

    Returns
    -------
    Path
        原样返回 ``path``，便于 ``p = assert_writable_runtime_path(p)`` 链式使用。

    Raises
    ------
    RuntimeError
        目标不在允许根之下、或落在只读锚点之下；畸形输入（如 ``None``）同样 fail-closed。
    """
    tag = context or "unknown"
    try:
        candidate = Path(str(path)).expanduser()
    except (TypeError, ValueError) as e:
        raise RuntimeError(f"运行时写入路径非法（{tag}）: {path!r}") from e
    if is_under_readonly_anchor(candidate):
        raise RuntimeError(
            f"拒绝向只读安装/系统目录写入运行时文件（{tag}）: {candidate}。"
            f"Program Files 与 Windows 目录非管理员不可写，运行时文件一律走 "
            f"terminal_state_root()。"
        )
    if not is_under_writable_runtime_root(candidate, roots=roots):
        allowed = tuple(roots) if roots is not None else writable_runtime_roots()
        shown = ", ".join(str(r) for r in allowed)
        raise RuntimeError(
            f"拒绝向非可写运行时根写入（{tag}）: {candidate}；"
            f"允许根: {shown}。安装目录（Program Files）与 CWD 相对默认均只读，"
            f"运行时文件一律走 terminal_state_root()。"
        )
    return candidate


def assert_code_root_matches_runtime_env(code_root: str | Path | None = None) -> None:
    """fail-closed 守卫：本进程代码根必须与 ``MT_TASK_RUNTIME_ROOT`` 一致。

    为什么必须有这一闸
    ------------------
    客户态计划任务由 ``register_common.bat_head`` 生成 bat，bat 里的
    ``MT_TASK_RUNTIME_ROOT`` 是**该任务应执行的代码根**。人工恢复/手工批若把
    另一棵树的代码（常见：开发主树）套上客户态任务状态根来跑，进程会用错误版本
    的代码读写生产状态（2026-11-17 实证：23:52 那轮加载了开发主树 ``.env``，
    而 22:05/22:49 是安装树代码）—— 状态库跨树写、批产物口径漂移，均无告警。

    判定与边界
    ----------
    - ``MT_TASK_RUNTIME_ROOT`` **未设** ⇒ 直接返回，保持开发态原有行为（本闸只
      在客户态下发该键时生效，不改变开发机零行为）。
    - 已设且与本进程代码根（缺省 ``Path(__file__).resolve().parents[2]``）
      **不一致** ⇒ :class:`RuntimeError` fail-loud；入口捕获后以退出码 2 拒绝
      （批契约致命码）。
    - 比较走 :func:`_norm_abs`（真实绝对路径 + 大小写规范化），容忍尾部分隔符、
      大小写差异、目录联接/符号链接与 Windows 长路径前缀。

    Parameters
    ----------
    code_root : str | Path, optional
        待核对代码根（测试/特殊入口注入）。缺省 = ``my_trader/``。

    Raises
    ------
    RuntimeError
        代码根与 ``MT_TASK_RUNTIME_ROOT`` 不一致（跨树执行）。
    """
    from my_trader_pkg.env_utils import env_str_raw

    declared = env_str_raw(CODE_ROOT_ENV).strip()
    if not declared:
        return
    current = Path(code_root) if code_root is not None else Path(__file__).resolve().parents[2]
    if _norm_abs(Path(declared)) == _norm_abs(current):
        return
    raise RuntimeError(
        f"拒绝跨树执行：本进程代码根 {current} 与 {CODE_ROOT_ENV}={declared} 不一致。"
        f"客户态计划任务/人工恢复必须使用 {CODE_ROOT_ENV} 声明的代码树执行；"
        "如确需在另一棵树运行，请先清除该环境变量（开发态不设此变量）。"
    )


def runtime_data_dirs(root: Path | None = None) -> dict[str, Path]:
    """状态根下的目录布局（唯一权威；改名/搬家只改这里）。"""
    base = root or terminal_state_root()
    data = base / "data"
    eod = data / "eod"
    return {
        "base": base,
        "data": data,
        "logs": base / "logs",
        "eod": eod,
        "intel": data / "intel",
        "quotes": data / "quotes",
        "lakehouse": data / "lakehouse",
    }


def runtime_data_env(root: Path | None = None) -> dict[str, str]:
    """需要注入子进程 / 计划任务 bat 的状态落点 env 块。

    含 R10-B-1 的五键（保持逐字不变，钉子
    ``tests/test_launcher_runtime_data_env_r10.py`` 锁死），外加批次链主状态
    ``MT_INTEL_DATA_DIR`` —— 读写同源，理由见模块 docstring。

    第七键 ``MT_STRATEGY_DATA_DIR``（24h 审计清偿，2026-09-22）：``strategies/registry``
    的策略状态台账与 ``backtest_scheduler`` 等一批消费方用**绝对默认**（代码根
    ``data/``）—— 安装态 Program Files 只读，写失败即「退役策略重启复活成
    ACTIVE」（R8-C-4 洞在发行态原样存在）。``cd /d`` 收口只救相对默认，救不了
    绝对默认，故此键必须显式注入；开发机无注入、行为零变化。

    第八至十键（湖仓分析面重设计 A0，2026-09-26，同型 T3 洞）：
    ``MT_HIST_DIR`` / ``MT_LAKEHOUSE_CATALOG_URI`` / ``MT_LAKEHOUSE_WAREHOUSE``。
    三者的代码内缺省**都是代码根绝对路径** —— 行情录制落点
    ``market/historical.py:43``·``kline_aggregator.py:106``·``tick_diff_suppressor.py:65``，
    Iceberg catalog 与 warehouse ``lakehouse/iceberg_catalog.py:_default_data_dir``
    （``parents[2]/"data"/"lakehouse"``）。安装态该树只读 ⇒ 录制直接写失败、
    catalog.db 建不起来（分析面 6 端点恒 503 的**第二个**根因，第一个是依赖未随包）。
    两个 lakehouse 键的字符串形态按消费方要求给：catalog URI 用 ``sqlite:///`` +
    正斜杠（SQLAlchemy 解析口径，见 ``iceberg_catalog.resolved_catalog_uri`` 注释），
    warehouse 用 POSIX 风格绝对路径（pyiceberg FileIO 对 ``file:///C:/`` 前缀在部分
    fsspec 版本会错解析成 ``/C:/``，故不加前缀）。
    """
    d = runtime_data_dirs(root)
    lakehouse = d["lakehouse"]
    lakehouse_posix = str(lakehouse).replace("\\", "/")
    return {
        STATE_ROOT_ENV: str(d["base"]),
        "MT_STATE_DB": str(d["data"] / "hx_state.db"),
        "MT_WEB_LOG_DIR": str(d["logs"]),
        "MT_EOD_REPORT_DIR": str(d["eod"] / "reports"),
        "MT_EOD_OPENING_BASELINE_DIR": str(d["eod"] / "baseline"),
        "MT_EOD_JOURNAL_DB_DIR": str(d["eod"] / "journal"),
        "MT_INTEL_DATA_DIR": str(d["intel"]),
        "MT_STRATEGY_DATA_DIR": str(d["data"]),
        "MT_HIST_DIR": str(d["quotes"]),
        "MT_LAKEHOUSE_CATALOG_URI": f"sqlite:///{lakehouse_posix}/catalog.db",
        "MT_LAKEHOUSE_WAREHOUSE": f"{lakehouse_posix}/warehouse",
        # 盘后日线阶段与 Iceberg catalog 共用同一湖仓 HOME。缺少该显式键时，
        # daily_history_sync 会拒绝写入并回退为降级，导致后续 universe/st_scan
        # 无法消费当日固定日线输入；这里必须与 catalog.db 父目录逐字一致。
        "MT_LAKEHOUSE_DAILY_STATE_DIR": str(lakehouse),
    }


#: EOD 三键首期换根口径（SPEC §4.1 原文唯一权威）。
#:
#: **只有一种布局，没有选择器**（SPEC v3.1 §0.1「不建兼容层」）：
#: 三键均为 ``<STATE>\\logs`` —— **仅换根，不顺便改子目录**。SPEC §4.1 明文
#: 「当前 report/baseline/journal 默认均在旧 ``logs`` 时，新路径均为 ``STATE\\logs``；
#: 其他实际覆盖必须成对映射，不能照搬 ``runtime_data_env()`` 的 ``data\\eod\\*`` 默认」。
#:
#: 旧版曾提供 ``EOD_LAYOUT_DATA_EOD``（复刻 ``data/eod/*``）作为第二布局，2026-09-29
#: 按用户裁决「一步到位、无过渡期、无兼容层」**已删除**：双布局＋选择参数本身就是一个
#: 兼容层（同一批键有两套落点解法），且 M0 实证当前覆盖就是旧 ``logs``，第二布局从未被
#: 真实使用。需要 ``data/eod/*`` 时应改 SPEC，不得在本模块私留第二实现。
EOD_LAYOUT_ROOT_SWAP = "root-swap"


def log_dir(root: Path | None = None) -> Path:
    """日志根目录（**惰性**）：``MT_WEB_LOG_DIR`` → 缺省 ``<state_root>/logs``。

    R11-A-6：此前 ``logs/...`` 系落点（``dependency_health`` 的
    ``logs/dependency-health``、``compliance_report`` 的 ``logs/reports``）各自内联
    CWD 相对默认，计划任务链 CWD=``C:\\Windows\\System32`` 时写系统目录必败。派生
    子目录一律走本函数，收敛成一处。

    覆盖键在**调用期**经 ``env_utils.env_str_raw`` 读（见模块 docstring「覆盖键读取
    归属」）：只认进程环境、否则回退状态根 —— 与既往 ``os.environ.get`` 语义逐字相同。
    """
    from my_trader_pkg.env_utils import env_str_raw

    raw = env_str_raw(LOG_DIR_ENV).strip()
    if raw:
        return Path(raw)
    return runtime_data_dirs(root)["logs"]


def hot_config_dir(root: Path | None = None) -> Path:
    """热配置（``runtime_overrides.yaml`` / ``risk.yaml``）目录（**惰性**）。

    ``MT_HOT_CONFIG_DIR`` → 缺省 ``<state_root>/configs/hot``。发行态代码根
    （Program Files）只读，旧默认 ``<代码根>/configs/hot`` 写即失败（模块 docstring
    ①「锚定代码根的绝对默认」）；读侧 ``HotConfigWatcher`` 与写侧
    ``ConfigManager._persist_to_hot`` 必须**同源**，否则 ``set_persist`` 落盘的文件
    永不被 watcher 读到（钉子 ``tests/audit_regression/test_audit_opus48_cfg_hotdir.py``）。

    覆盖键读取归属同 ``log_dir()``（调用期 ``env_str_raw``，见模块 docstring）。
    """
    from my_trader_pkg.env_utils import env_str_raw

    raw = env_str_raw(HOT_CONFIG_DIR_ENV).strip()
    if raw:
        return Path(raw)
    return (root or terminal_state_root()) / "configs" / "hot"


def current_user_sid() -> str | None:
    """当前进程用户的 SID 字符串（Windows）；非 Windows 或解析失败返回 ``None``。

    提权（UAC）不改变用户 SID：同一账号的普通令牌与提权令牌返回同一 SID，
    因此它同时是「运行用户」与「安装用户」的判据（SYSTEM 进程除外，见
    :func:`ensure_state_root_acl` 的边界说明）。

    走 ``ctypes`` 调 ``OpenProcessToken`` / ``GetTokenInformation``，不依赖
    pywin32，也不起子进程 —— 状态根初始化点必须能在最小运行环境里执行。

    平台门用 ``sys.platform``（不用 ``os.name``）是有意的：mypy 只按
    ``sys.platform == "win32"`` 做平台窄化，``ctypes.WinDLL`` /
    ``ctypes.get_last_error`` 是 Windows-only 符号。
    """
    if sys.platform != "win32":
        return None
    import ctypes
    from ctypes import wintypes

    advapi32 = ctypes.WinDLL("advapi32", use_last_error=True)
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)

    class _SidAndAttributes(ctypes.Structure):
        _fields_ = [("Sid", ctypes.c_void_p), ("Attributes", wintypes.DWORD)]

    class _TokenUser(ctypes.Structure):
        _fields_ = [("User", _SidAndAttributes)]

    kernel32.GetCurrentProcess.restype = wintypes.HANDLE
    advapi32.OpenProcessToken.argtypes = [
        wintypes.HANDLE,
        wintypes.DWORD,
        ctypes.POINTER(wintypes.HANDLE),
    ]
    advapi32.OpenProcessToken.restype = wintypes.BOOL
    advapi32.GetTokenInformation.argtypes = [
        wintypes.HANDLE,
        ctypes.c_int,
        ctypes.c_void_p,
        wintypes.DWORD,
        ctypes.POINTER(wintypes.DWORD),
    ]
    advapi32.GetTokenInformation.restype = wintypes.BOOL
    advapi32.ConvertSidToStringSidW.argtypes = [
        ctypes.c_void_p,
        ctypes.POINTER(wintypes.LPWSTR),
    ]
    advapi32.ConvertSidToStringSidW.restype = wintypes.BOOL
    kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel32.LocalFree.argtypes = [ctypes.c_void_p]

    token = wintypes.HANDLE()
    # TokenUser = 1；TOKEN_QUERY = 0x0008
    if not advapi32.OpenProcessToken(kernel32.GetCurrentProcess(), 0x0008, ctypes.byref(token)):
        logger.debug("状态根 ACL：OpenProcessToken 失败（%s）", ctypes.get_last_error())
        return None
    try:
        size = wintypes.DWORD(0)
        advapi32.GetTokenInformation(token, 1, None, 0, ctypes.byref(size))
        if size.value <= 0:
            return None
        buffer = (ctypes.c_byte * size.value)()
        if not advapi32.GetTokenInformation(token, 1, buffer, size, ctypes.byref(size)):
            logger.debug("状态根 ACL：GetTokenInformation 失败（%s）", ctypes.get_last_error())
            return None
        token_user = ctypes.cast(buffer, ctypes.POINTER(_TokenUser)).contents
        sid_text = wintypes.LPWSTR()
        if not advapi32.ConvertSidToStringSidW(token_user.User.Sid, ctypes.byref(sid_text)):
            logger.debug("状态根 ACL：ConvertSidToStringSidW 失败（%s）", ctypes.get_last_error())
            return None
        try:
            return str(sid_text.value)
        finally:
            kernel32.LocalFree(sid_text)
    finally:
        kernel32.CloseHandle(token)


def ensure_state_root_acl(root: Path | None = None) -> bool:
    """给状态根补「运行用户可继承 Modify」ACE（Windows；幂等；失败不抛）。

    ## 为什么必须在代码里补

    状态根下的留痕/收据/心跳**只靠父目录继承**获得 DACL。现场（审计 #10883 F4）
    实测：状态根由提权进程创建/硬化后，DACL 只有 ``SYSTEM`` / ``Administrators``
    / ``OWNER RIGHTS``，所有后代继承同一份管理员-only DACL ⇒ 非提权的哨兵读
    ``plan_tasks_registration.json`` / ``project_scheduler_registration.json`` /
    ``data\\intel\\heartbeat\\*.json`` 全部 ``PermissionError``，告警链失明、
    ``register_customer_tasks.py --verify`` 读不了留痕。

    这里在**状态根创建/初始化**（:func:`ensure_runtime_dirs` 与客户机注册器）一次性
    显式授予运行用户 ``(OI)(CI)(M)``：之后由提权子进程新建的文件同样继承该 ACE；
    ``icacls`` 会给父目录打 ``SE_DACL_AUTO_INHERITED`` 并把新 ACE **传播到已存在的
    子对象**，故现场 6 万余个旧对象也无需要求提权逐文件重授权。

    ## 边界（不依赖提权）

    - 以**运行进程的用户 SID** 为准：UAC 提权不换 SID，注册/派发器与交互会话同一
      账号时正是「安装用户」；若状态根由 SYSTEM 创建且所有者已不是该用户，普通令牌
      没有 ``WRITE_DAC``，本函数只会记警告（rc≠0），由用户会话首启的
      :func:`ensure_runtime_dirs` 再补 —— **不**引入任何提权依赖。
    - 非 Windows、目标不存在、SID 解析失败、``icacls`` 失败一律返回 ``False``，
      绝不抛异常：ACL 失败不得阻断首启（告警链失明的修复不能变成启动失败的新原因）。

    Returns
    -------
    bool
        ``True`` = ACE 已下发（或已存在，重复调用被 ``icacls`` 合并为同一条）；
        ``False`` = 未执行/未成功（原因已记日志）。
    """
    if sys.platform != "win32":
        return False
    base = root if root is not None else terminal_state_root()
    if not base.is_dir():
        return False
    sid = current_user_sid()
    if not sid:
        logger.warning("状态根 ACL：无法解析当前用户 SID，跳过授权（%s）", base)
        return False
    import shutil
    import subprocess

    icacls = shutil.which("icacls") or "icacls"
    granted = False
    try:
        completed = subprocess.run(  # nosec B603 B607 —— icacls 固定系统命令，argv 数组不经常量拼接
            [icacls, str(base), "/grant", f"*{sid}:{_STATE_ROOT_ACE}"],
            capture_output=True,
            check=False,
            timeout=_STATE_ROOT_ACL_TIMEOUT_S,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
    except (OSError, subprocess.SubprocessError) as exc:
        logger.warning("状态根 ACL：icacls 调用失败（%s）：%s", base, exc)
    else:
        if completed.returncode != 0:
            logger.warning(
                "状态根 ACL：icacls rc=%s（%s）；非提权进程可能仍读不到该根下的留痕/心跳",
                completed.returncode,
                base,
            )
        else:
            granted = True
    return granted


def ensure_runtime_dirs(root: Path | None = None) -> list[Path]:
    """建出状态目录（幂等）。返回**建成/已存在**的目录，失败的不进列表。

    「缺目录时首写即失败」的窗口消灭在启动点（R10-B-1 同款意图）。调用方按
    返回值判断降级，不靠异常。

    状态根（``base``）创建/确认后立即调用 :func:`ensure_state_root_acl`：必须早于
    子目录与留痕写入，子对象才能在创建时继承到运行用户的 Modify ACE。
    """
    d = runtime_data_dirs(root)
    ready: list[Path] = []
    for key in ("base", "data", "logs", "eod", "intel"):
        try:
            d[key].mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            logger.debug("运行时目录创建失败（跳过，不进 ready）: %s: %s", d[key], exc)
            continue
        ready.append(d[key])
        if key == "base":
            ensure_state_root_acl(d[key])
    return ready


__all__ = [
    "STATE_DIR_NAME",
    "LOG_DIR_ENV",
    "HOT_CONFIG_DIR_ENV",
    "CODE_ROOT_ENV",
    "EOD_LAYOUT_ROOT_SWAP",
    "terminal_state_root",
    "writable_runtime_roots",
    "readonly_anchors",
    "is_under_readonly_anchor",
    "is_under_writable_runtime_root",
    "assert_writable_runtime_path",
    "assert_code_root_matches_runtime_env",
    "current_user_sid",
    "ensure_state_root_acl",
    "runtime_data_dirs",
    "runtime_data_env",
    "log_dir",
    "hot_config_dir",
    "ensure_runtime_dirs",
]
