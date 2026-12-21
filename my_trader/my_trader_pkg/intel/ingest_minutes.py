"""纪要 watch 目录采集器 — 电话会议纪要人工投喂 (v4 §1/§8 唯一合规渠道).

目录: ``data/intel/inbox/minutes/`` 下的 ``*.md`` / ``*.txt`` (PDF 转文本后
放入亦可). 文件名建议带 6 位股票代码 (如 ``600900_某公司业绩会纪要.md``),
正文出现代码同样会被提取 —— 纪要多无结构化标的字段, 代码提取是零成本
映射的前置.

双轨分工 (施工进度控制 1A-④, P1 复用复审 2026-08-19)
=====================================================
本模块只承载**批量结构化轨**: 目录扫描 → 代码提取 → Document 入库 →
参与打分入池 (确定性/缓存/预算闸门, DSH 无拟合点).
**交互式深读轨** 在 DSH 会话侧: dsh-tool-fs 读 PDF 原文 + 49 只读工具
交叉验证 (纪要↔公告互证、指引与风险的追问) + 会话留痕 —— 属人机协作/
多步取证型工作, 不在此批处理管线内实现.

Document.source 复用 ``research`` (三源枚举外的扩展需动 knowledge 契约,
纪要按 v4 分工本就属"发酵确认"类, 与研报同池). ``extra["doc_type"]=
"minutes"`` 供下游区分.

版本身份 (2026-10-15, 采集 SPEC §9.1 幂等键 / §9.5 修订语义)
=============================================================
人工纪要无稳定业务键, 身份来源只能是 ``file://`` 路径; 而路径单独作键时
**同名实质修订**与初稿逐字节同 ``doc_id`` ⇒ 咽喉 ``INSERT OR IGNORE`` 命中主键
返回 False ⇒ 修订被静默去重、永不进入加工链 (与 SPEC §9.5「修订作为新文档进入,
历史记录永不 in-place 覆盖」相悖)。故版本身份 = ``<路径身份>-v<内容指纹>``:

- 路径身份复用 :meth:`Document.make_doc_id` (全仓唯一 (source,url) 派生权威,
  不自建第二套通用文档版本系统);
- 内容指纹 = ``sha256(落库内容).hexdigest()[:16]`` —— 摘要范围**恰为**写入
  ``Document.content`` 的同一字节串 (``content[:_MAX_CONTENT]``), **不做**去空白 /
  截断 / 大小写 / 前缀包含等归一化, 与咽喉 ``store.content_identity`` 所比对
  ``content`` 列逐字节同口径;
- ``mtime`` **不入键** ⇒ 仅 touch 不产生新版本, 同内容重扫恒得同一 id (幂等);
- 同路径不同版本共享路径身份前缀 ⇒ 原文件与新版本关系机械可追溯; 修订的首次可得
  时间由该版本扫描时读到的 ``publish_date`` (mtime 日) 承载, 不倒填为旧版本时间。
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import logging
import re
from pathlib import Path

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.knowledge.ingestion.base import SOURCE_RESEARCH, Document

logger = logging.getLogger("intel.ingest_minutes")

# 代码边界用 lookaround 而非 \b (24h 审计 F7): Python re 下汉字属于 \w,
# 「中际旭创300308」中 \b 在汉字与数字间不成立 → CJK 紧邻代码漏提取;
# (?<!\d)/(?!\d) 只排除数字紧邻 (防 7 位以上串误切), 允许任意文字贴邻.
_CODE_RE = re.compile(r"(?<!\d)([036]\d{5})(?!\d)")
_MAX_CONTENT = 8000
#: 版本身份分隔符 (``<路径身份>-v<内容指纹>``); 独立常量防格式散落.
_VERSION_TAG = "-v"


def extract_codes(text: str) -> tuple[str, ...]:
    """从文本提取 A 股 6 位代码 (00/30/60/68 开头去重保序)."""
    seen: list[str] = []
    for m in _CODE_RE.finditer(text or ""):
        code = m.group(1)
        if code[:2] in ("00", "30", "60", "68") and code not in seen:
            seen.append(code)
    return tuple(seen[:8])


def _content_fingerprint(content: str) -> str:
    """落库内容指纹 (16 hex): 对**写入** ``Document.content`` 的同一字节串求 sha256.

    摘要范围 = 传入 ``content`` 原样 (调用方已按 ``_MAX_CONTENT`` 截断), **不做**
    去空白 / 截断 / 大小写 / 前缀包含等归一化 —— 与咽喉 ``store.content_identity``
    所比对 ``content`` 列逐字节同口径; 否则会出现「doc_id 判不同版本、同一性判据却
    判同一篇」的自相矛盾面。
    """
    return hashlib.sha256(content.encode("utf-8")).hexdigest()[:16]


def _minute_doc_id(path_url: str, fingerprint: str) -> str:
    """人工纪要版本身份: ``<路径身份>-v<内容指纹>``.

    路径身份走 :meth:`Document.make_doc_id` (全仓唯一 ``(source, url)`` 派生权威),
    版本指纹来自 :func:`_content_fingerprint`。同路径不同版本共享路径身份前缀 ⇒ 原文件
    与新版本关系可机械追溯; 同内容 (含仅 touch, mtime 不入键) 恒得同一 id ⇒ 幂等。
    """
    return f"{Document.make_doc_id(SOURCE_RESEARCH, path_url)}{_VERSION_TAG}{fingerprint}"


def iter_minute_documents(inbox: Path, *, since: _dt.date) -> list[Document]:
    """扫描 watch 目录产出 Document 列表 (按文件 mtime 过滤增量).

    版本身份见模块 docstring: ``doc_id = <路径身份>-v<内容指纹>``, 指纹范围与落库
    ``content`` 同串 (``content[:_MAX_CONTENT]``), mtime 不入键。
    """
    if not inbox.exists():
        return []
    docs: list[Document] = []
    skipped_old = 0
    for path in sorted(inbox.glob("*")):
        if path.suffix.lower() not in (".md", ".txt") or not path.is_file():
            continue
        try:
            # R2-B2: stat 竞态防护 —— 投喂者与 15:45 批竞态删文件时 OSError
            # 原在 try 外直接炸整个 afterclose 批
            mtime = _dt.datetime.fromtimestamp(path.stat().st_mtime, tz=CN_TZ).date()
        except OSError as e:
            logger.warning("纪要文件 stat 失败 (扫描中被删/权限?), 跳过 %s: %s", path, e)
            continue
        if mtime < since:
            # R2-B2: 旧 mtime 跳过留痕 —— Windows 复制保留源 mtime, 离线准备的
            # 纪要复制进 inbox 会因 mtime 早于增量窗口被永久静默跳过 (幂等键锚
            # 路径, 重扫也不入); 留痕提示投喂者 touch
            skipped_old += 1
            continue
        try:
            content = path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            logger.debug("纪要文件读取失败跳过: path=%r", path, exc_info=True)
            continue
        title = path.stem.strip() or path.name
        symbols = extract_codes(f"{title}\n{content[:2000]}")
        # 截取范围与指纹范围**同源**: 先按 _MAX_CONTENT 截断, 同一字节串既入
        # Document.content 也算指纹 —— 咽喉同一性判据比对的就是这一列。
        stored_content = content[:_MAX_CONTENT]
        fingerprint = _content_fingerprint(stored_content)
        url = f"file://{path.as_posix()}"
        docs.append(
            Document(
                doc_id=_minute_doc_id(url, fingerprint),
                source=SOURCE_RESEARCH,
                url=url,
                title=title,
                content=stored_content,
                publish_date=mtime,
                symbols=symbols,
                author="manual",
                extra={"doc_type": "minutes", "content_sha256": fingerprint},
            )
        )
    if skipped_old:
        logger.info(
            "纪要投喂 %d 个文件 mtime 早于增量窗口 %s 被跳过 (复制保旧 mtime 形态, 需投喂后 touch)",
            skipped_old,
            since,
        )
    return docs


__all__ = ["extract_codes", "iter_minute_documents"]
