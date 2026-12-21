"""产业链映射知识库直查 — v11 §3.3「免费大餐」与 §4.4 第一级映射.

题材库 SQLite 权威 (SPEC 2026-08-24 G1): 题材本体存 intel.sqlite 的
themes/theme_members 表 (数据资产不入 git, 干净 clone 由 config 种子
ensure_knowledge_seeds 自愈); 本模块只做内存索引与直查, 无 JSON 读取.
缺失/空库时返回空映射, 管线退化为「公告主体即标的」(公告源自带代码,
零映射成本依然成立).

双轨分工 (施工进度控制 1C-⑧, P1 复用复审 2026-08-19)
=====================================================
本模块承载**知识库直查轨** (约 80% 日常流量): 代码/关键词命中已有题材
条目, 纯 Python 热路径, 零 LLM 成本 —— 此轨 DSH 无拟合点.
**新题材草案轨** 走 DSH-goal: 提议节点 → zygc 主营校验 → web-search
取证 → 观察池 (themes.status=observed) → 人工审核转正 —— 多步取证/
人机协作型工作, 由 DSH 会话驱动, 不在本模块内实现.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from my_trader_pkg.intel.store import IntelStore

logger = logging.getLogger("intel.chain_map")

_CODE_RE = re.compile(r"^(\d{6})")


@dataclass(frozen=True)
class ChainNode:
    theme_id: str
    theme_name: str
    code: str  # 归一 6 位码 (无后缀)
    display_code: str  # 带后缀原码
    name: str
    chain_role: str
    relevance: str  # 核心|主要|沾边
    business_pct: float | None
    weight: float = 0.0  # 受益权重 (SPEC §7.2 raw 值)
    elasticity: float | None = None  # 弹性 β (指标层回填)
    verified: bool = False


def norm_code(raw: str) -> str:
    """``600519.SH`` / ``600519`` → ``600519``."""
    m = _CODE_RE.match((raw or "").strip())
    return m.group(1) if m else ""


class ChainMap:
    """知识库内存索引: 代码直查 + 关键词主题命中 (SQLite 权威)."""

    def __init__(self, themes: list[dict]) -> None:
        self._by_code: dict[str, list[ChainNode]] = {}
        self._by_code_theme: dict[str, list[ChainNode]] = {}
        self._themes: dict[str, dict] = {}
        for t in themes:
            tid = str(t.get("theme_id") or "")
            if not tid:
                continue
            self._themes[tid] = t
            for n in t.get("nodes", []):
                code = norm_code(str(n.get("code") or ""))
                if not code:
                    continue
                pct = n.get("business_pct")
                # 逐节点容错 (B3 审计): 单节点脏值 (weight 非数值等) 若上抛,
                # from_store 整体降空 = 全部题材映射静默失效, 批仍「成功」
                try:
                    node = ChainNode(
                        theme_id=tid,
                        theme_name=str(t.get("name") or tid),
                        code=code,
                        display_code=str(n.get("code")),
                        name=str(n.get("name") or ""),
                        chain_role=str(n.get("chain_role") or ""),
                        relevance=str(n.get("relevance") or "沾边"),
                        business_pct=float(pct) if isinstance(pct, (int, float)) else None,
                        weight=float(n.get("weight") or 0.0),
                        elasticity=(
                            float(n["elasticity"])
                            if isinstance(n.get("elasticity"), (int, float))
                            else None
                        ),
                        verified=bool(n.get("verified")),
                    )
                except (TypeError, ValueError) as e:
                    logger.warning(
                        "题材 %s 节点 %s 构造失败 (脏值跳过, 不降级全库): %r", tid, code, e
                    )
                    continue
                self._by_code.setdefault(code, []).append(node)
                self._by_code_theme.setdefault(tid, []).append(node)

    @classmethod
    def load(cls, db_path: Path | str) -> ChainMap:
        """从 intel.sqlite 加载活跃题材 (status='active' 含节点)."""
        from my_trader_pkg.intel.store import IntelStore

        p = Path(db_path)
        if not p.exists():
            logger.warning("intel 库不存在: %s (管线退化为公告主体映射)", p)
            return cls([])
        try:
            st = IntelStore(p)
        except Exception as e:
            # 损坏库降级 (旧 JSON 版同语义, PR #4070 审计 F-1): 不降级会把
            # sqlite3.DatabaseError 上抛给 auction_rank 竞价盘中批 → 中级池整批失败
            logger.error("intel 库打开失败: %s (管线退化为公告主体映射)", e)
            return cls([])
        try:
            return cls(st.theme_dicts())
        except Exception as e:
            logger.error("intel 库加载失败: %s (管线退化为公告主体映射)", e)
            return cls([])
        finally:
            st.close()

    @classmethod
    def from_store(cls, st: IntelStore) -> ChainMap:
        """从已打开的 IntelStore 建索引 (批进程内复用同一连接)."""
        return cls(st.theme_dicts())

    # ---- 查询 ----
    def match_code(self, code: str) -> list[ChainNode]:
        """按标的代码直查其所属题材 (公告源零成本映射的主路径)."""
        return self._by_code.get(norm_code(code), [])

    def match_text(self, text: str, limit: int = 3) -> list[tuple[str, str, int]]:
        """按关键词命中题材 (宏观/政策/海外类无标的事件用).

        返回 [(theme_id, theme_name, 命中数)] 按命中数降序.
        """
        scores: dict[str, int] = {}
        names: dict[str, str] = {}
        for tid, t in self._themes.items():
            keywords = t.get("keywords") or []
            hits = sum(1 for kw in keywords if kw and kw in text)
            if hits:
                scores[tid] = hits
                names[tid] = str(t.get("name") or tid)
        ranked = sorted(scores.items(), key=lambda kv: -kv[1])[:limit]
        return [(tid, names[tid], n) for tid, n in ranked]

    def theme_size(self, theme_id: str) -> int:
        return len(self._by_code_theme.get(theme_id, []))

    def theme_nodes(self, theme_id: str) -> list[ChainNode]:
        """按主题取全部节点 (海外映射链: 题材级事件 → 节点级入池)."""
        return self._by_code_theme.get(theme_id, [])

    def core_codes(self, relevance: tuple[str, ...] = ("核心", "主要")) -> list[str]:
        """核心/主要节点代码去重列表 (互动易等按个股查源的查询清单)."""
        seen: list[str] = []
        for nodes in self._by_code.values():
            for n in nodes:
                if n.relevance in relevance and n.code not in seen:
                    seen.append(n.code)
        return seen

    def theme_name(self, theme_id: str) -> str:
        t = self._themes.get(theme_id) or {}
        return str(t.get("name") or theme_id)

    def theme_ids(self) -> list[str]:
        return list(self._themes)

    def __bool__(self) -> bool:
        return bool(self._by_code)


__all__ = ["ChainMap", "ChainNode", "norm_code"]
