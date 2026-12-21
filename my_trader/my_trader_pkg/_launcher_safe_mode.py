"""发行终端 launcher 安全模式 / 入参收敛面 (自 run_xtquant_launcher 抽出)。

抽取背景 (2026-11-13, L1 质量棘轮 ``python_large_files`` 清偿): launcher 行数
1016 → 越过「>1000 行 / allowed=0」硬阈值。本模块把「启动器**入参 → 落点**折算」
这一簇 (安全模式一次性空热配置目录 ``_make_safe_hot_dir`` + ``--symbols`` 注入面
收敛 ``_sanitize_symbols`` 及其两个常量) **逐字搬迁**至此, 语义/判据/日志文案零
改动; launcher 侧保留同名再导出 (``launcher.<name>`` 访问入口不变, 既有测试
``launcher._make_safe_hot_dir()`` / ``launcher.SAFE_DEFAULT_SYMBOLS`` /
``monkeypatch.setattr(launcher, "_make_safe_hot_dir", ...)`` 三种形态都继续可用)。

logger 名沿用 "hx.launcher" —— 与父模块同一 Logger 对象 (getLogger 单例),
日志过滤与断言口径不变。

导入方向单向: 本模块不 import run_xtquant_launcher (``_ROOT`` / SPA 判据仍属父
模块), 无环。
"""

from __future__ import annotations

import logging
import tempfile

logger = logging.getLogger("hx.launcher")

#: 安全模式（--safe）用的空热配置目录名（每次启动新建，见 ``_make_safe_hot_dir``）。
SAFE_HOT_DIR_PREFIX = "hx-safe-hot-"

#: 安全模式下的默认标的（忽略用户在配置/参数里挑过的标的）。
SAFE_DEFAULT_SYMBOLS = "600000.SH"


def _make_safe_hot_dir() -> str:
    """安全模式专用空热配置目录（R11-C-5②）。

    每次启动**新建一个空目录**并把 ``MT_HOT_CONFIG_DIR`` 指过去：热配置的
    写方（``configs.manager._persist_to_hot``）与读方（``hot_watcher`` /
    ``configs.get_hot_watcher``）都以该键为唯一权威，故指到空目录即等价于
    「用户热配置整体不生效」。用一次性临时目录而非固定目录，是防「安全模式下
    改了设置 → 写进那个目录 → 下次进安全模式又被读回」这条回环。
    """
    return tempfile.mkdtemp(prefix=SAFE_HOT_DIR_PREFIX)


def _sanitize_symbols(raw: str) -> list[str]:
    """把 ``--symbols`` 原始串折算成**安全的**位置参数列表（2026-09-29 加固）。

    事故形态（发行版「不得编造行情」族）：``--symbols`` 是**用户自由文本**
    （首启向导「监盘标的」输入框，也可命令行给定），本启动器按 ``,`` 切分后
    **原样作位置参数**交给 ``run_hft_engine.py``（``args = [py, engine, *symbols]``）
    ⇒ 用户输入 ``600000.SH,--fake-quotes`` 时，引擎的
    ``fake_quotes = "--fake-quotes" in argv``（裸 argv 扫串，**不是** argparse 结果）
    命中 ⇒ 整机改跑合成行情（含主图 K 线）。

    修法：剔除一切以 ``-`` 开头的 token —— 合法 A 股/指数代码永不以 ``-`` 开头，
    故这是**零误报**的注入面收敛（不是格式校验，合法但拼错的代码仍按原样透传，
    由引擎与行情端各按既有口径处理）。同时去空白、去重，全部被剔除时由调用方回落默认标的。
    """
    out: list[str] = []
    for token in (raw or "").split(","):
        symbol = token.strip()
        if not symbol:
            continue
        if symbol.startswith("-"):
            # 不静默：留痕便于排障「为什么某个标的没起」。
            logger.warning("忽略疑似 CLI 开关的 --symbols 片段（不得注入引擎参数）: %r", symbol)
            continue
        if symbol not in out:
            out.append(symbol)
    return out
