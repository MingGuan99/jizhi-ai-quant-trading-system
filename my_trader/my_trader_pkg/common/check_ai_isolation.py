"""R1 红线守卫: 静态检查 AI 域代码不依赖 HFT 域 (Phase 1 S1.8, 2026-05-14).

定位
----
在 CI 阶段静态分析 ``my_trader_pkg/run_ai_service.py`` / ``my_trader_pkg/ai_tools/`` /
``my_trader_pkg/ipc/ai_bridge.py`` 的 import 树, 确保它们**不引入**任何 HFT 域核心
模块. 这是 ``AI_NATIVE_PLATFORM_ARCHITECTURE.md`` 红线 R1 的代码层落地证据.

为什么静态而不只是运行时
------------------------
``run_ai_service.py`` 内的 ``_enforce_r1_isolation()`` 只检查"启动时已加载",
但开发者可能在某个 lazy import 路径里偷偷拉入 HFT 模块, 导致只有特定 code path
才触发. 静态扫描 ``ast`` import 表能在 PR 阶段就 fail-fast.

用法
----
::

    .venv/Scripts/python.exe my_trader_pkg/common/check_ai_isolation.py
    # 失败时退出码 1, 列出每条违规 (文件:行号:被禁 import)

门禁集成 (D-007 更正, 2026-08-16)
----------------------------------
GitHub Actions 已停用; 云效 ``pr-gate.yml`` 已退役 (2026-08-22). 实际接线:
1. ``scripts/local_gate.py`` 的 ``r1-ai-isolation`` 检查 (``--fast`` 也执行);
2. 每日 master 兜底门禁 (``daily_master_gate.py`` → local_gate 全量).

历史: ``.github/workflows/hft_perf_guard.yml`` 在 PR 触发, 第一步就跑本脚本.
"""

from __future__ import annotations

import argparse
import ast
import logging
import sys
from pathlib import Path

# Windows GBK 终端无法打印 emoji 与中文 → 强制 UTF-8 (与其他 python/ 入口一致)
try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[union-attr]
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[union-attr]
except (AttributeError, OSError):
    logging.getLogger(__name__).debug("标准流重配失败，按原编码继续: %r", sys.stdout, exc_info=True)
    pass

logger = logging.getLogger("hx.ai.isolation_guard")

# AI 域的入口文件 + 必须保持纯净的模块
AI_DOMAIN_ROOTS: tuple[str, ...] = (
    "my_trader_pkg/run_ai_service.py",
    "my_trader_pkg/ai_tools/__init__.py",
    "my_trader_pkg/ai_tools/schema.py",
    "my_trader_pkg/ai_tools/registry.py",
    # 集成审计 2026-05-20 收敛: AI 工具注册单一事实源 (HFT Engine / MCP
    # 两进程共用 ALL_TOOL_MODULES). 守卫确保它不偷偷 import HFT.
    "my_trader_pkg/ai_tools/bootstrap.py",
    "my_trader_pkg/ipc/ai_bridge.py",
    # AI Native Sprint 1 / 路线图 §4.6: AI/Worker → HFT 单向信号 SHM 传输层
    # 写侧虽然在 AI/Worker 域, 但也会被 HFT 域 (bridge_actor) 间接调用,
    # 因此必须双向纯净 — 既不 import HFT 业务模块, 也不 import AI 业务模块.
    "my_trader_pkg/ipc/signal_shm_layout.py",
    "my_trader_pkg/ipc/signal_shm_writer.py",
    # AI Native Sprint 1-B / 路线图 §4.4: WORM 决策审计 sink. ai_tools/audit.py
    # 在 hook 内引入 common.worm, 守卫确保链 / 双写逻辑不偷偷 import HFT 模块.
    "my_trader_pkg/ai_tools/audit.py",
    "my_trader_pkg/common/worm/__init__.py",
    "my_trader_pkg/common/worm/store.py",
    "my_trader_pkg/common/worm/local.py",
    "my_trader_pkg/common/worm/s3.py",
    # AI Native Sprint 2-B / 路线图 §4.2: 知识库 ETL → Qdrant
    # knowledge/ 入口 + ingestion + CLI 必须保持纯净 — embedding 计算可能耗 GPU
    # 秒级, 显然不能进 HFT, 也不应该被 HFT 间接拉入.
    "my_trader_pkg/knowledge/__init__.py",
    "my_trader_pkg/knowledge/cli.py",
    "my_trader_pkg/knowledge/ingestion/__init__.py",
    # H-122 修复：ingestion 契约基类与知识层核心文件补登记（此前逐文件枚举
    # 漏 base.py 及 knowledge 顶层多文件，R1 守卫存在盲区）。
    "my_trader_pkg/knowledge/ingestion/base.py",
    "my_trader_pkg/knowledge/chunker.py",
    "my_trader_pkg/knowledge/dedup.py",
    "my_trader_pkg/knowledge/embedder.py",
    "my_trader_pkg/knowledge/rag_retriever.py",
    "my_trader_pkg/knowledge/vector_store.py",
    "my_trader_pkg/knowledge/qdrant_store.py",
    "my_trader_pkg/knowledge/ingestion/research_report.py",
    "my_trader_pkg/knowledge/ingestion/news_feed.py",
    "my_trader_pkg/knowledge/ingestion/announcement.py",
    # AI Native Sprint 3-C / 路线图 §4.2: 知识层真实数据抓取器子包.
    # 直连 httpx (巨潮/东财) + akshare 兜底, import 树必须保持纯净
    # (财联社 cls.py 已随 2026-08-18 双通道失效退役删除).
    "my_trader_pkg/knowledge/ingestion/fetchers/__init__.py",
    "my_trader_pkg/knowledge/ingestion/fetchers/_http.py",
    "my_trader_pkg/knowledge/ingestion/fetchers/cninfo.py",
    "my_trader_pkg/knowledge/ingestion/fetchers/eastmoney.py",
    "my_trader_pkg/knowledge/ingestion/fetchers/akshare_source.py",
    # DSH 迁移 (2026-08-17): multimodal/ 全家已随自研 AI 层退役删除,
    # 原登记条目一并移除.
    # AI Native Sprint 3-A / 路线图 §5.1 A 线: KG ingest 三源
    # CLI + 三 ingestor 是 AI 域离线批处理入口, 必须保持纯净 — 既不进 HFT,
    # 也不在 HFT 启动期被间接拉入 (xtquant universe 走 universes_xt lazy import).
    "my_trader_pkg/kg/__init__.py",
    "my_trader_pkg/kg/cli.py",
    "my_trader_pkg/kg/ingest/__init__.py",
    "my_trader_pkg/kg/ingest/xtquant_universe.py",
    "my_trader_pkg/kg/ingest/sw_industry.py",
    "my_trader_pkg/kg/ingest/announcement_event.py",
    "my_trader_pkg/ai_tools/tools/kg.py",
    # Sprint 4-A 工具补全: cf 工具暴露 (rlhf 工具已随自研 AI 层退役删除)
    "my_trader_pkg/ai_tools/tools/cf.py",
    # D-002 (2026-08-16, AI 层 D 组预审): bootstrap 用 ``__import__`` 动态加载
    # 全部工具模块, AST 扫描 bootstrap.py 本身看不到它们 —— 工具模块必须逐一
    # 登记, 否则 R1 守卫对 AI 进程真实加载的主力模块零覆盖. 一致性由
    # tests/audit_regression/test_audit_d_group_20260816.py 钉死
    # (ALL_TOOL_MODULES ⊆ AI_DOMAIN_ROOTS), 新增工具模块漏登记即红.
    "my_trader_pkg/ai_tools/tools/__init__.py",
    "my_trader_pkg/ai_tools/tools/ab_live.py",
    "my_trader_pkg/ai_tools/tools/after_hours.py",
    "my_trader_pkg/ai_tools/tools/cash_management.py",
    "my_trader_pkg/ai_tools/tools/compliance.py",
    "my_trader_pkg/ai_tools/tools/conditional.py",
    "my_trader_pkg/ai_tools/tools/info.py",
    "my_trader_pkg/ai_tools/tools/intel_research.py",
    "my_trader_pkg/ai_tools/tools/lakehouse.py",
    "my_trader_pkg/ai_tools/tools/market_data.py",
    "my_trader_pkg/ai_tools/tools/ops.py",
    "my_trader_pkg/ai_tools/tools/rag.py",
    "my_trader_pkg/ai_tools/tools/research.py",
    "my_trader_pkg/ai_tools/tools/risk_query.py",
    "my_trader_pkg/ai_tools/tools/strategy_research.py",
    "my_trader_pkg/ai_tools/tools/trading.py",
)

# 禁止 AI 域 import 的 HFT 模块. 本清单是**唯一权威源** (D-008, 2026-08-16):
# ``run_ai_service.py`` 的运行时兜底守卫直接 import 本清单, 不再双份维护.
FORBIDDEN_HFT_MODULES: tuple[str, ...] = (
    "nautilus_trader",
    "bridge_actor",
    "tick_diff_suppressor",
    "uds_connector",
    "ipc_dispatcher",
    "engine_assembly",
    "node_builder",
    "huaxin_client",
    "huaxin_adapter",
    "run_hft_engine",
    "strategy_bridge_actor",
)

# 例外: 这些"看起来像 HFT"但实际是中性的允许通过
ALLOWED_PREFIXES: tuple[str, ...] = (
    "ipc.socket_utils",  # 纯协议工具, 双方共用
    "ipc.messages",  # 仅常量定义
)


# ──────────────────────────────────────────────────────────────────
# 反向守卫: HFT 域不能 import AI 模块 (架构 §附录 B "R1 否决清单")
# ──────────────────────────────────────────────────────────────────

# HFT 域入口 — import 树必须保持纯净, 严禁拉入 AI 模块.
HFT_DOMAIN_ROOTS: tuple[str, ...] = (
    "my_trader_pkg/run_hft_engine.py",
    "my_trader_pkg/engine/engine_assembly.py",
)

# 禁止 HFT 域 import 的 AI 模块. 用顶层包名前缀匹配.
# DSH 迁移 (2026-08-17): agents / rlhf / multimodal / ml.llm_gateway 已随
# 自研 AI 层退役删除, 原条目一并移除.
FORBIDDEN_AI_MODULES: tuple[str, ...] = (
    "ai_tools",
    "knowledge",
    "counterfactual",
    "shadow",
    "ab_live",
    "kg",
    "run_ai_service",
    # ml.* 里 AI 推理网关不允许进 HFT
    "ml.inference_gateway",
    "ml.feature_server",
    # IPC 通道也禁: AI 桥仅给 AI Service 进程使用
    "ipc.ai_bridge",
    # MCP 协议适配
    "mcp_server",
    "ai_tools.mcp_server",
)

# 反方向允许的"看似是 AI 但实际是中性"模块 (目前为空, 留 hook 给未来调整)
ALLOWED_AI_PREFIXES: tuple[str, ...] = ()

# ──────────────────────────────────────────────────────────────────
# HFT 入口的"逐文件 + 逐模块"窄白名单 (架构有据的例外, 2026-06-17)
# ──────────────────────────────────────────────────────────────────
#
# 为什么需要这个白名单
# --------------------
# ``run_hft_engine.py`` 在引擎装配末尾托管 ``AIIPCServer`` —— 它是 **AI→HFT 执行桥
# 的 server 端点**: AI Service 进程经 IPC 把"工具调用"投递进来, 由 ``ApprovalGate``
# 走与人工 UI 同一套审批 + ``PreTradeRiskPipeline`` + ``MT_LIVE_TRADING_ALLOW`` 后,
# 落到 HFT 引擎里真实执行 (写工具在 AI Service 侧只有占位 handler, 真实执行必须
# 回到 HFT 进程, 见 ``ai_tools/bootstrap.py`` 的 StubDispatcher). 这正是架构
# ``AI_NATIVE_PLATFORM_ARCHITECTURE.md`` §"HFT 域改动占比 < 1%(仅 source 标签 +
# IPC server 接 AI socket, 纯加法)" 所明确预期的设计.
#
# 为什么这不破坏 R1 红线
# ----------------------
# R1 的实质是"AI/LLM/RAG/Agent **推理** 绝不在 HFT 进程内执行, HFT 延迟不退化".
# 这三个 import 不引入任何推理:
#   - ``ai_tools.registry`` / ``ai_tools.approvals``: 顶层仅 stdlib + ``ai_tools.schema``,
#     且工具注册表早已由 ``ipc_dispatcher.install_handlers()`` (HFT 域既有的"工具
#     注册边", 不在 ``HFT_DOMAIN_ROOTS`` 内, 守卫一向放行) 常驻本进程 —— 这三个
#     import 的边际依赖重量 ≈ 0;
#   - ``ipc.ai_bridge``: 纯 socket 层 (stdlib + ipc.socket_utils).
# 且托管块是 lazy import + try/except 非 fail-fast: AI Service 没连时优雅降级, 对
# HFT 主流程零影响. HFT 延迟红线另由 ``hft_perf_guard.yml`` 的端到端 bench 把守.
#
# 白名单是"逐文件 + 精确模块名"的最窄粒度: 仅 ``run_hft_engine.py`` 这一个入口,
# 仅这三个精确模块名. 任何其它 AI import (含 ``ai_tools.tools.*`` 等子模块) 仍被
# 拦截 —— 守卫继续能抓住未来误注入.
HFT_ROOT_ALLOWED_AI_IMPORTS: dict[str, frozenset[str]] = {
    "my_trader_pkg/run_hft_engine.py": frozenset(
        {
            "ai_tools.approvals",
            "ai_tools.registry",
            "ipc.ai_bridge",
        }
    ),
}


def _logical_module(module: str) -> str:
    """去掉唯一合法包前缀, 再和禁止/放行短名比对.

    生产代码只认 ``my_trader_pkg.*``; 清单仍用逻辑名 (``ai_tools`` / ``ipc.messages``).
    这不是第二身份, 只是守卫认识官方包前缀。
    """
    prefix = "my_trader_pkg."
    if module.startswith(prefix):
        return module[len(prefix) :]
    return module


def _ai_module_is_forbidden(module: str) -> str | None:
    """与 :func:`_module_is_forbidden` 对称的反向版本: HFT 域不应 import AI 模块."""
    module = _logical_module(module)
    for allow in ALLOWED_AI_PREFIXES:
        if module == allow or module.startswith(allow + "."):
            return None
    for forb in FORBIDDEN_AI_MODULES:
        if module == forb or module.startswith(forb + "."):
            return forb
    return None


def check_hft_isolation(repo_root: Path) -> tuple[int, list[str]]:
    """扫描 ``HFT_DOMAIN_ROOTS``: 任一 HFT 入口若直接 import AI 模块 → 违规.

    注意: 这里只扫直接 import (一层), 不做 import 树深度递归 —— HFT 入口文件
    本身就是审查门口. 间接传染 (HFT 模块再 import 中间模块) 由调用方代码评审
    + ``run_hft_engine.py`` 的 ``_enforce_isolation()`` 运行时兜底处理.
    """
    violations: list[str] = []
    for rel in HFT_DOMAIN_ROOTS:
        path = repo_root / rel
        if not path.exists():
            logger.warning("HFT 域文件不存在: %s", path)
            continue
        # 该入口架构有据的精确放行模块名 (默认空集). 精确匹配, 不做前缀放行 ——
        # 放行 ``ai_tools.registry`` 不等于放行 ``ai_tools.tools.trading``.
        allowed = HFT_ROOT_ALLOWED_AI_IMPORTS.get(rel, frozenset())
        try:
            imports = _collect_imports(path)
        except SyntaxError as e:
            # D-017: 无法解析 = 无法验证 → 记违规 (fail-closed), 绝不静默放行
            violations.append(f"R1 违规: {rel} 语法错误无法解析 ({e.msg}, 行 {e.lineno})")
            continue
        for lineno, mod in imports:
            forb = _ai_module_is_forbidden(mod)
            if forb is not None:
                if _logical_module(mod) in allowed:
                    logger.info(
                        "[R1 守卫] 白名单放行: %s:%d import %r (架构有据例外)", rel, lineno, mod
                    )
                    continue
                violations.append(f"R1 违规: {rel}:{lineno} import {mod!r} (AI 模块前缀 {forb!r})")
    return len(violations), violations


def _module_is_forbidden(module: str) -> str | None:
    """返回违规的 forbidden 模块名 (匹配最长前缀); 不违规返回 None."""
    module = _logical_module(module)
    for allow in ALLOWED_PREFIXES:
        if module == allow or module.startswith(allow + "."):
            return None
    for forb in FORBIDDEN_HFT_MODULES:
        if module == forb or module.startswith(forb + "."):
            return forb
    return None


def _absolute_package_of(path: object) -> str:
    """推导 ``path`` 所属的绝对包点路径（CMND-02: 相对 import 解析用）.

    自 ``path.parent`` 向上收集含 ``__init__.py`` 的目录链，再拼接剩余祖先，
    得到与顶层 import（如 ``my_trader_pkg.ai_tools``）可比的绝对名。
    顶层文件（不在任何包内）返回空串 —— 其相对 import（level>=1）无意义。
    防御：非真实 Path（测试替身 MagicMock 等）直接返回空串，防止
    ``.exists()`` 恒 truthy 的模拟对象让向上回溯死循环；深度上限兜底。
    """
    if not isinstance(path, Path):
        return ""
    parts: list[str] = []
    cur = path.parent
    for _ in range(64):  # 深度上限：真实包链不可能超过（仓库最深 6 层）
        if not (cur / "__init__.py").exists():
            break
        parts.append(cur.name)
        cur = cur.parent
    return ".".join(reversed(parts))


def _collect_imports(path: Path) -> list[tuple[int, str]]:
    """从一个 .py 文件里收集 import 语句, 返回 ``[(lineno, module_name), ...]``.

    D-017 (2026-08-16 独立审计): 语法错误**向上抛出**而非吞掉返回空清单 ——
    空清单会让守卫对无法解析的根文件直接放行 (fail-open), 恰与守卫初衷相反.
    由 ``check_isolation`` / ``check_hft_isolation`` 捕获并记为违规 (fail-closed).
    """
    src = path.read_text(encoding="utf-8", errors="replace")
    tree = ast.parse(src, filename=str(path))
    results: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                results.append((node.lineno, alias.name))
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            # CMND-02 (anchor-wave3): `from . import <pkg>`（module=None, level>=1）
            # 旧实现整条丢弃 —— AI→HFT 与 HFT→AI 两方向对门禁完全不可见（探针
            # 实证 4 条 import 只收到 2 条）。按 path 推导包名补齐: 既匹配
            # `.<level 个点><module>` 前缀形态, 也匹配 `from . import pkg` 的
            # names 形态（names 即被导入的子包/模块名）。
            resolved = mod
            if node.level:
                base_parts = (
                    _absolute_package_of(path).split(".") if _absolute_package_of(path) else []
                )
                # level=1 → 当前包; level=k → 上溯 (k-1) 层
                if len(base_parts) >= node.level:
                    base = ".".join(base_parts[: len(base_parts) - (node.level - 1)])
                    if mod:
                        resolved = f"{base}.{mod}"
                    else:
                        # `from . import <pkg>`: names 即被导入的子包/模块名
                        for alias in node.names:
                            results.append((node.lineno, f"{base}.{alias.name}"))
                        continue
            if resolved:
                results.append((node.lineno, resolved))
    return results


def check_isolation(repo_root: Path) -> tuple[int, list[str]]:
    """扫描 ``AI_DOMAIN_ROOTS``, 返回 ``(violation_count, [violation_message, ...])``."""
    violations: list[str] = []
    for rel in AI_DOMAIN_ROOTS:
        path = repo_root / rel
        if not path.exists():
            logger.warning("AI 域文件不存在: %s", path)
            continue
        try:
            imports = _collect_imports(path)
        except SyntaxError as e:
            # D-017: 无法解析 = 无法验证 → 记违规 (fail-closed), 绝不静默放行
            violations.append(f"R1 违规: {rel} 语法错误无法解析 ({e.msg}, 行 {e.lineno})")
            continue
        for lineno, mod in imports:
            forb = _module_is_forbidden(mod)
            if forb is not None:
                violations.append(f"R1 违规: {rel}:{lineno} import {mod!r} (被禁前缀 {forb!r})")
    return len(violations), violations


def main() -> int:
    ap = argparse.ArgumentParser(description="R1 红线守卫: AI 域 ↔ HFT 域 import 隔离静态检查")
    ap.add_argument(
        "--repo-root",
        default=str(Path(__file__).resolve().parent.parent.parent),
        help="仓库根目录 (默认: 本脚本上两级)",
    )
    ap.add_argument(
        "--direction",
        choices=("both", "ai_to_hft", "hft_to_ai"),
        default="both",
        help="守卫方向: both (默认) / ai_to_hft (AI→HFT 反向) / hft_to_ai (HFT→AI 正向)",
    )
    args = ap.parse_args()
    repo_root = Path(args.repo_root).resolve()

    print(f"[R1 守卫] 仓库根目录: {repo_root}")

    total_count = 0
    total_msgs: list[str] = []

    if args.direction in ("both", "ai_to_hft"):
        print(f"[R1 守卫] [方向 AI→HFT] 扫描 AI 域文件: {len(AI_DOMAIN_ROOTS)} 个")
        c, msgs = check_isolation(repo_root)
        total_count += c
        total_msgs.extend(msgs)

    if args.direction in ("both", "hft_to_ai"):
        print(f"[R1 守卫] [方向 HFT→AI] 扫描 HFT 域文件: {len(HFT_DOMAIN_ROOTS)} 个")
        c, msgs = check_hft_isolation(repo_root)
        total_count += c
        total_msgs.extend(msgs)

    if total_count == 0:
        print("[R1 守卫] ✅ 通过: AI 域与 HFT 域 import 双向隔离均合规")
        return 0

    print(f"\n[R1 守卫] ❌ 失败: 发现 {total_count} 处违规")
    for m in total_msgs:
        print(f"  {m}")
    print(
        "\n[R1 守卫] 修复建议:\n"
        "  - 把跨域的逻辑通过 IPC (my_trader_pkg/ipc/ai_bridge.py) 暴露, 不要直接 import\n"
        "  - 若是工具函数, 拆到 ipc/socket_utils.py 等中性模块\n"
        "  - 临时不要绕过此守卫; 若确属误报, 在 ALLOWED_PREFIXES / ALLOWED_AI_PREFIXES\n"
        "    中增加并附 PR 说明"
    )
    return 1


if __name__ == "__main__":
    try:
        from my_trader_pkg.common.logging_setup import ensure_basic_logging

        ensure_basic_logging(level=logging.INFO, fmt="%(message)s", datefmt=None)
    except ImportError:
        # 独立运行 (python my_trader_pkg/common/check_ai_isolation.py, 脚本目录为
        # sys.path[0]) 时回退 stdlib basicConfig (门禁检查器自身豁免形态)
        logging.basicConfig(level=logging.INFO, format="%(message)s")
    sys.exit(main())
