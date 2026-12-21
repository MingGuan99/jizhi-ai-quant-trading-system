"""xtdata 连接配置自愈（中性模块，非通道适配器）。

``ensure_xtdata_ini`` 的唯一实现从 ``my_trader_pkg.adapters.xtquant`` 迁到本模块：
研究域（intel/ai_tools/...）可直接复用，无需 import 通道适配器；适配器包保留
同名再导出，既有调用点与 monkeypatch 面不变。本模块只改行情 SDK 的连接配置指针
与 ``xtdata.ini`` 数据文件，不触碰交易 API、不派发、不下单。
"""

from __future__ import annotations

import sys

from my_trader_pkg.env_utils import env_str


def ensure_xtdata_ini(*, xtdata_available: bool = True) -> None:
    """确保 venv 的 ``xtquant/xtdata.ini`` 存在（venv 重建会丢失此连接配置）。

    迅投 xtquant 的 ``xtdata.ini`` 是 ``xtdatacenter.try_create_client`` 加载行情
    连接配置（``[client_xtdata] address=127.0.0.1:58610``）的必需文件。用 pip/uv
    重建 venv 时该数据文件可能未被还原 → ``load_config`` 失败 → 行情连不上
    （报 "无法连接xtquant服务"，但 MiniQMT 行情服务其实正常）。

    本函数从项目内置备份 ``configs/xtquant/xtdata.ini`` 幂等补回，避免 venv
    重建后行情链路无声中断（2026-05 实盘事故根因）。在每次 xtdata 连接前调用。
    embedded Python 的包资源路径含中文时，``xtdatacenter`` 的私有
    ``__rpc_config_file`` 可能因 SDK 内部解析器只接受 ASCII 路径而加载失败；
    QMT 运行根与 ``datadir`` 保持现有 ASCII 路径。此时先使用解释器旁
    ``Lib/site-packages/xtquant/xtdata.ini`` 中可读的 ASCII 配置，再回退到
    ``MT_XTQUANT_CONFIG_FILE`` / ``XTQUANT_CONFIG_FILE`` 或 ``MT_TASK_STATE_ROOT/xtquant/xtdata.ini``，
    并只改行情 SDK 的私有配置指针；不触碰交易 API。失败只 warn 不抛——自愈逻辑绝不阻断连接主流程。

    ``xtdata_available=False`` 时保持原口径静默返回（适配器包按自身探测结果传入）。
    """
    if not xtdata_available:
        return
    import logging
    import os
    import shutil

    log = logging.getLogger(__name__)
    try:
        from xtquant import xtdata as _xt

        xt_dir = os.path.dirname(os.path.abspath(_xt.__file__))
        target = os.path.join(xt_dir, "xtdata.ini")
        backup = os.path.normpath(
            os.path.join(
                os.path.dirname(os.path.abspath(__file__)),  # my_trader_pkg/common
                "..",
                "..",
                "configs",
                "xtquant",
                "xtdata.ini",
            )
        )
        if not os.path.exists(target):
            if not os.path.exists(backup):
                log.warning("xtdata.ini 缺失且项目备份不存在(%s)；行情可能连不上", backup)
            else:
                shutil.copy2(backup, target)
                log.warning(
                    "xtquant/xtdata.ini 缺失(疑似 venv 重建)，已从项目备份补回: %s ← %s",
                    target,
                    backup,
                )

        # embedded Python 的包资源路径可能含中文；xtdatacenter 的配置解析器在此场景下会对
        # 默认路径返回 ``load_config -240``。只处理行情 SDK 的私有指针，保持
        # Linux/mock（无该模块或无该属性）完全 no-op。
        try:
            from xtquant import xtdatacenter as _xtdc
        except (ImportError, AttributeError):
            _xtdc = None
        if _xtdc is None:
            return
        raw_rpc_path = _xtdc.__dict__.get("__rpc_config_file")
        if raw_rpc_path in (None, ""):
            return
        rpc_path = os.fsdecode(os.fspath(raw_rpc_path))
        if not str(rpc_path).isascii():
            # QMT 的运行根和 datadir 本身不需改动；优先复用同一解释器
            # 旁的现成 ASCII 配置（例如 D:\\QMT\\Lib\\site-packages\\xtquant\\xtdata.ini）。
            installed_candidates: list[str] = []
            # 从 SDK 私有路径反推 QMT 根：若资源位于某个中文子目录下，
            # 同根的标准 ``Lib/site-packages`` 往往仍有可读 ASCII 配置。
            for marker in ("/Lib/site-packages", "\\Lib\\site-packages"):
                marker_index = rpc_path.lower().find(marker.lower())
                if marker_index >= 0:
                    installed_candidates.append(
                        os.path.join(
                            rpc_path[:marker_index],
                            "Lib",
                            "site-packages",
                            "xtquant",
                            "xtdata.ini",
                        )
                    )
                    break
            installed_candidates.extend(
                (
                    os.path.join(sys.prefix, "Lib", "site-packages", "xtquant", "xtdata.ini"),
                    os.path.join(
                        os.path.dirname(os.path.abspath(sys.executable)),
                        "Lib",
                        "site-packages",
                        "xtquant",
                        "xtdata.ini",
                    ),
                )
            )
            ascii_config = next(
                (
                    candidate
                    for candidate in installed_candidates
                    if str(candidate).isascii()
                    and os.path.isfile(candidate)
                    and os.access(candidate, os.R_OK)
                ),
                "",
            )
            source = rpc_path if os.path.isfile(rpc_path) else backup
            if ascii_config:
                _xtdc.__dict__["__rpc_config_file"] = ascii_config
                log.warning(
                    "xtdatacenter 包资源路径含非 ASCII，已复用解释器旁 ASCII 配置: %s ← %s",
                    ascii_config,
                    rpc_path,
                )
                return

            explicit = env_str("MT_XTQUANT_CONFIG_FILE", "") or env_str("XTQUANT_CONFIG_FILE", "")
            if explicit:
                ascii_config = os.path.abspath(os.path.expanduser(str(explicit)))
            else:
                state_root = env_str("MT_TASK_STATE_ROOT", "")
                if not state_root:
                    log.warning(
                        "xtdatacenter 配置路径含非 ASCII，但未设置 MT_XTQUANT_CONFIG_FILE "
                        "或 MT_TASK_STATE_ROOT；保留原路径: %s",
                        rpc_path,
                    )
                    return
                ascii_config = os.path.abspath(
                    os.path.join(str(state_root), "xtquant", "xtdata.ini")
                )
            if not str(ascii_config).isascii():
                log.warning(
                    "xtdatacenter ASCII 配置候选仍含非 ASCII，保留原路径: %s",
                    ascii_config,
                )
                return
            if not os.path.exists(ascii_config):
                if not os.path.exists(source):
                    log.warning(
                        "xtdatacenter 配置源不存在，保留原路径: %s (source=%s)",
                        rpc_path,
                        source,
                    )
                    return
                parent = os.path.dirname(ascii_config)
                if parent:
                    os.makedirs(parent, exist_ok=True)
                shutil.copy2(source, ascii_config)
            _xtdc.__dict__["__rpc_config_file"] = ascii_config
            log.warning(
                "xtdatacenter 配置路径含非 ASCII，已重映射到 ASCII 文件: %s ← %s",
                ascii_config,
                source,
            )
    except Exception as e:
        # 自愈逻辑绝不阻断连接主流程；SDK 私有结构变化、只读目录、路径编码
        # 异常均按 fail-closed 处理，交由后续连接调用报告真实失败原因。
        log.warning("ensure_xtdata_ini 自愈失败(不阻断): %s", e)
