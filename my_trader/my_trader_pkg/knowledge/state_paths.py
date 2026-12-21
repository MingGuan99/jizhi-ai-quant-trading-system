r"""knowledge / RAG 三个落点键的**唯一权威**（2026-10-15 Windows 侧接线）。

背景（Windows 侧 RAG 从未登记，落点三键全员缺省）
================================================
``knowledge`` 摄取链的三个落点在 Windows 上**从来没有被登记过**：

- 向量库 ``MT_QDRANT_PATH``：摄取写 ``<STATE>/data/qdrant/collection/knowledge_zh_v1``，
  而 ``ai_tools/tools/rag.py`` 的检索默认锚在**代码根** ``<my_trader>/data/qdrant``
  （发行树里根本不存在）⇒ ``rag_search`` 恒空；
- 去重水位 ``MT_KNOWLEDGE_DIR``：生产水位实际落 ``<STATE>/logs/knowledge/dedup.sqlite``；
- HF 缓存 ``HF_HOME``：``sentence-transformers`` 首次下载默认落用户目录
  （``%USERPROFILE%\\.cache\\huggingface``），既不进 STATE，也没人预置。

三个键必须**同源派生**，否则同一台机器上「摄取写哪儿 / 检索读哪儿 / 模型缓存在哪儿」
各说各话（H-010「同机两套库互不可见」的 env 化变体）。

派生式（本模块是唯一权威，禁第二份实现）
========================================
::

    MT_QDRANT_PATH    = <MT_INTEL_DATA_DIR>\knowledge_rag\qdrant
    MT_KNOWLEDGE_DIR  = <MT_WEB_LOG_DIR>\knowledge
    HF_HOME           = <MT_INTEL_DATA_DIR>\knowledge_rag\hf-cache

**刻意复用** ``runtime_paths.runtime_data_env`` 注入的
``MT_INTEL_DATA_DIR`` 与 ``MT_WEB_LOG_DIR``，避免在此处复制路径布局。

落点解析顺序（调用方一律走 :func:`resolve_knowledge_dir` / :func:`resolve_qdrant_path`）
=====================================================================================
1. **显式覆盖键**（``MT_KNOWLEDGE_DIR`` / ``MT_QDRANT_PATH``）—— 最高优先，语义不变；
2. **派生**：``MT_INTEL_DATA_DIR`` 与 ``MT_WEB_LOG_DIR`` **同时在场**
   ⇒ 按上式派生。刻意要求**两键同时在场**：只设 ``MT_WEB_LOG_DIR`` 的旧形态不得改变
   水位落点（``tests/test_knowledge_dedup_anchor_f20_20261004.py`` 的 F-20 裁决：
   「水位是持久状态不是日志」，单设日志键不得把水位搬去 ``logs/knowledge``）；
3. 既有 data 根（``MT_STRATEGY_DATA_DIR``，去重水位专用）—— 开发机/历史形态兼容；
4. 派生输入不成对时记 WARNING 并回落代码根缺省；
5. 普通开发机保留代码根缺省，开发/单测行为零变化。

为什么必须 fail-loud：``<my_trader>/data/qdrant`` 在开发机存在、在安装目录里不存在；
直接启动会把落点写进代码根，检索侧读到的是**空库**（``rag_search`` 恒空却不报错）。
"""

from __future__ import annotations

import logging
from pathlib import Path

logger = logging.getLogger("knowledge.state_paths")

#: knowledge/RAG 根子目录（相对 ``<intel_data_dir>``）。
KNOWLEDGE_RAG_SUBDIR = "knowledge_rag"
#: 本地 Qdrant 库子目录（相对 knowledge/RAG 根）。
QDRANT_SUBDIR = "qdrant"
#: HF 模型缓存子目录（相对 knowledge/RAG 根）。
HF_CACHE_SUBDIR = "hf-cache"
#: 去重水位子目录（相对 ``<log_dir>``；与生产实测落点 ``<STATE>/logs/knowledge`` 一致）。
KNOWLEDGE_SUBDIR = "knowledge"
#: 开发机代码根锚点下的 Qdrant 子目录（``<my_trader>/data/qdrant``，既有行为）。
CODE_ROOT_QDRANT_SUBDIR = "qdrant"

#: 三个派生键。
QDRANT_PATH_ENV = "MT_QDRANT_PATH"
KNOWLEDGE_DIR_ENV = "MT_KNOWLEDGE_DIR"
HF_HOME_ENV = "HF_HOME"

#: 派生输入键（既有权威键，命名与 ``runtime_paths`` 逐字一致）。
INTEL_DATA_DIR_ENV = "MT_INTEL_DATA_DIR"
LOG_DIR_ENV = "MT_WEB_LOG_DIR"
#: 去重水位的既有 data 根（F-20 收敛后的运行态覆盖键）。
STRATEGY_DATA_DIR_ENV = "MT_STRATEGY_DATA_DIR"

#: 派生结果键序（bat 注入 / 单测对账用，防调用方各挑一半）。
DERIVED_ENV_KEYS = (QDRANT_PATH_ENV, KNOWLEDGE_DIR_ENV, HF_HOME_ENV)


def _env_raw(name: str) -> str:
    """显式覆盖键读取口径：``env_utils.env_str_raw``（strip 后空值视同缺失）。

    与 ``runtime_paths`` 的覆盖键读取归属同一口径（仓内「显式 env 覆盖」直读白名单），
    **不裸读** ``os.environ`` —— 棘轮 ``code_debt_env_bypass`` 只减不增。
    """
    from my_trader_pkg.env_utils import env_str_raw

    return env_str_raw(name).strip()


def knowledge_rag_root(intel_data_dir: Path | str) -> Path:
    """``<intel_data_dir>/knowledge_rag``（Qdrant 库与 HF 缓存的共同父目录）。"""
    return Path(intel_data_dir) / KNOWLEDGE_RAG_SUBDIR


def knowledge_state_env() -> dict[str, str]:
    """按派生式产出三键；派生输入缺失即 ``RuntimeError``（fail-loud）。

    调用方 = 批处理 bat 的对账基准 / 运行时注入器 / 单测。**不读**显式覆盖键 ——
    本函数就是「从 ``MT_INTEL_DATA_DIR`` + ``MT_WEB_LOG_DIR`` 派生」这一件事，
    显式键优先级由 :func:`resolve_knowledge_dir` / :func:`resolve_qdrant_path` 承担。

    Raises:
        RuntimeError: ``MT_INTEL_DATA_DIR`` 或 ``MT_WEB_LOG_DIR`` 缺失/空白。
    """
    intel_raw = _env_raw(INTEL_DATA_DIR_ENV)
    log_raw = _env_raw(LOG_DIR_ENV)
    missing = [
        name for name, raw in ((INTEL_DATA_DIR_ENV, intel_raw), (LOG_DIR_ENV, log_raw)) if not raw
    ]
    if missing:
        raise RuntimeError(
            f"knowledge/RAG 落点派生缺输入键 {missing} —— 三键"
            f"（{QDRANT_PATH_ENV} / {KNOWLEDGE_DIR_ENV} / {HF_HOME_ENV}）由"
            f" {INTEL_DATA_DIR_ENV} + {LOG_DIR_ENV} 派生，二者必须同时在场；"
            "拒绝猜测落点（缺失即 fail-loud，不回落代码根）。"
        )
    rag_root = knowledge_rag_root(intel_raw)
    return {
        QDRANT_PATH_ENV: str(rag_root / QDRANT_SUBDIR),
        KNOWLEDGE_DIR_ENV: str(Path(log_raw) / KNOWLEDGE_SUBDIR),
        HF_HOME_ENV: str(rag_root / HF_CACHE_SUBDIR),
    }


def derived_knowledge_state_env() -> dict[str, str] | None:
    """两输入键**同时在场**时返回派生三键，否则 ``None``（不抛）。

    返回 ``None`` 的两种合法形态都必须与「显式键在场」区分开：
    - 普通开发机：两键都没有（保留代码根缺省）；
    - 旧形态：只设了 ``MT_WEB_LOG_DIR``（F-20：日志键不得单独搬水位）。
    """
    if not _env_raw(INTEL_DATA_DIR_ENV) or not _env_raw(LOG_DIR_ENV):
        return None
    return knowledge_state_env()


def _guard_code_root_fallback(*, key: str, code_root: Path, code_default: Path) -> None:
    """回落代码根前检查派生输入是否只设置了一半。"""
    intel_raw = _env_raw(INTEL_DATA_DIR_ENV)
    log_raw = _env_raw(LOG_DIR_ENV)
    if bool(intel_raw) != bool(log_raw):
        present = INTEL_DATA_DIR_ENV if intel_raw else LOG_DIR_ENV
        absent = LOG_DIR_ENV if intel_raw else INTEL_DATA_DIR_ENV
        logger.warning(
            "knowledge/RAG 落点派生输入不成对（已设 %s、缺 %s）：%s 回落代码根 %s。"
            "三键由两键**同时在场**派生；请补齐 %s 或显式设置 %s。",
            present,
            absent,
            key,
            code_default,
            absent,
            key,
        )
        return


def resolve_knowledge_dir(code_root: Path) -> Path:
    """去重水位目录（``MT_KNOWLEDGE_DIR`` 语义）：显式 > 派生 > data 根 > 守卫后缺省。

    ``code_root`` = 代码根（``<my_trader>``，调用方按自身模块位置给出）。
    半配置时由 :func:`_guard_code_root_fallback` 记录告警后回落。
    """
    explicit = _env_raw(KNOWLEDGE_DIR_ENV)
    if explicit:
        return Path(explicit)
    derived = derived_knowledge_state_env()
    if derived is not None:
        return Path(derived[KNOWLEDGE_DIR_ENV])
    strategy_root = _env_raw(STRATEGY_DATA_DIR_ENV)
    if strategy_root:
        return Path(strategy_root) / KNOWLEDGE_SUBDIR
    code_default = Path(code_root) / "data" / KNOWLEDGE_SUBDIR
    _guard_code_root_fallback(
        key=KNOWLEDGE_DIR_ENV, code_root=Path(code_root), code_default=code_default
    )
    return code_default


def resolve_qdrant_path(code_root: Path) -> str:
    """本地 Qdrant 库路径：显式 > 派生 > 守卫（fail-loud）> 代码根探测（开发机）。

    返回**字符串**（与 ``QdrantConfig.path`` / env 注入同形态）；开发机上代码根
    ``data/qdrant`` 不存在时返回 ``""``（既有 fail-soft 语义：交由调用方决定
    是否退化内存 / 报错）；runtime 模式 / 半配置 ⇒ ``RuntimeError``。
    """
    explicit = _env_raw(QDRANT_PATH_ENV)
    if explicit:
        return explicit
    derived = derived_knowledge_state_env()
    if derived is not None:
        return derived[QDRANT_PATH_ENV]
    anchor = Path(code_root) / "data" / CODE_ROOT_QDRANT_SUBDIR
    _guard_code_root_fallback(key=QDRANT_PATH_ENV, code_root=Path(code_root), code_default=anchor)
    return str(anchor) if anchor.is_dir() else ""


def default_code_root() -> Path:
    """本包默认代码根（``<my_trader>``）—— 供不经调用方传参的落点解析复用。"""
    return Path(__file__).resolve().parents[2]


def qdrant_collection_dir(qdrant_path: str | Path) -> Path:
    """本地 Qdrant 库内 collection 目录（搬迁/盘点命令的唯一口径）。

    ``qdrant-client`` 本地模式把每个 collection 落在 ``<path>/collection/<name>``
    （生产实测 ``<STATE>/data/qdrant/collection/knowledge_zh_v1``）。
    """
    return Path(qdrant_path) / "collection"


__all__ = [
    "CODE_ROOT_QDRANT_SUBDIR",
    "DERIVED_ENV_KEYS",
    "HF_CACHE_SUBDIR",
    "HF_HOME_ENV",
    "INTEL_DATA_DIR_ENV",
    "KNOWLEDGE_DIR_ENV",
    "KNOWLEDGE_RAG_SUBDIR",
    "KNOWLEDGE_SUBDIR",
    "LOG_DIR_ENV",
    "QDRANT_PATH_ENV",
    "QDRANT_SUBDIR",
    "STRATEGY_DATA_DIR_ENV",
    "default_code_root",
    "derived_knowledge_state_env",
    "knowledge_rag_root",
    "knowledge_state_env",
    "qdrant_collection_dir",
    "resolve_knowledge_dir",
    "resolve_qdrant_path",
]
