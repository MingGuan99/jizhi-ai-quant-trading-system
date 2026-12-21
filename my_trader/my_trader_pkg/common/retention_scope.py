"""保留清理**作用域包含性校验** helper —— 四处文件删除候选面共用的唯一判据 (2026-10-06).

背景 (junction 穿透隐患, A 档破坏性路径行为)
--------------------------------------------
``intel.raw_archive.cleanup_raw`` / ``intel.retention.cleanup_decision_artifacts`` /
``intel.retention.cleanup_intraday_snapshots`` / ``market.data_retention.sweep_quotes_retention``
四处原先只按遍历**文本路径**判归属, 而 Windows 目录联接 (junction) 会在 ``glob``/``rglob``/
``iterdir`` 时被"穿过": ``raw/<junction>/X.jsonl`` 文本上看着在 ``raw/`` 之下, 真实落点却在
域外。``os.path.islink`` 对 junction 实测返回 ``False`` ⇒ 任何基于该属性的防御都拦不住它
(实测 pre-fix 实现下 ``removed == 1`` 且域外目标文件**真被删除**; 牙齿组见
``tests/test_intel_retention_scope_containment_20261006.py``)。

判据 (为什么这是**正确性保证**, 不是尽力而为)
----------------------------------------------
唯一判据 = ``Path.resolve()`` 后 ``is_relative_to(scope_root.resolve())``:

- 判定对象是**内核最终解析出的真实落点** (Windows 经句柄取终名), junction / symlink /
  ``..`` / 大小写与 8.3 短名等一切重定向都在 ``resolve()`` 里被统一解开 ⇒ 不存在"某种
  链接形态绕过"的第二条路;
- 两侧都取 ``resolve()`` 结果 ⇒ 比较在同一坐标系下的规范形式上完成, 与调用方用什么
  API 遍历、用什么属性判断**无关**。属性判断最多是性能优化, **不得**充当判据 —— 本模块
  刻意不用 ``os.path.islink``: 它对本隐患的主角 junction 恒为 ``False``;
- 越界候选一律「跳过 + 记一行 WARNING」, 不抛异常也不静默 —— 与仓库铁律「永不删规范根
  ``releases/`` 与 ``.worktrees/`` 出包作业区」同向: 一条能穿到域外真删文件的遍历路径
  违反该铁律的意图。

边界 (不得夸大)
----------------
- 这是**候选判定**, 不是原子操作: 若将来重新启用删除, 破坏性调用必须紧接同一次校验
  结果 (本批四个删除面已按 2026-10-06 用户裁决整体关停, 当前无该校验-删除窗口);
- ``resolve()`` 失败 (环形链接 / 权限 / 竞态) ⇒ 按**越界**处理 (fail-closed: 不判不删);
- ``rglob_in_scope`` 的**目录级剪枝 + 同一真实目录只下钻一次**是遍历侧的必要工程手段
  (3.12 的 ``rglob`` 会跟随 junction, 越界子树会被整棵枚举; 自指 junction 更会路径爆炸,
  实测 pre-fix ``rglob`` 对自指 junction 产出 64 条重复候选) —— 剪枝**不替代**包含性
  校验, 校验才是判据。
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Iterator
from pathlib import Path

from my_trader_pkg.common.unknown import Unknown, is_unknown

logger = logging.getLogger("hx.common.retention_scope")

#: 越界跳过留痕的固定前缀 —— 运维按此串 grep 即可捞出全部被包含性校验拦下的候选。
SCOPE_SKIP_PREFIX = "保留清理作用域外跳过"


def _resolve_lenient(path: Path) -> Path | Unknown:
    """``path.resolve()``; 不可解析 (环形链接 / 权限 / 竞态) ⇒ ``Unknown``。

    三态纪律 (``common/unknown.py`` 权威): 读取失败**不得折叠成确定空值** ——
    返回 ``Unknown("原因")`` 而非 ``None``, 使「未知被当空用」在类型层可见
    (棘轮项 ``code_debt_fail_open_returns`` 的清偿方向即此处, 只减不增)。
    消费侧一律经 ``is_unknown()`` 收窄, 不得参与布尔/算术判断。
    """
    try:
        return Path(path).resolve()
    except (OSError, RuntimeError) as exc:
        # 留痕而非静默吞没 (棘轮项 code_debt_silent_swallow 口径: 捕获后必须留痕)
        logger.debug("%s: 路径不可解析, 按未知处理 %s (%s)", SCOPE_SKIP_PREFIX, path, exc)
        return Unknown(f"path resolve failed: {exc}")


def resolve_in_scope(path: Path, scope_root: Path) -> Path | None:
    """包含性校验: 解析后仍在 ``scope_root`` 之下 ⇒ 返回**解析路径**, 否则 ``None``。

    Args:
        path: 候选路径 (待删候选 / 待下钻目录); 文本上是否"看着在域内"无关紧要。
        scope_root: 调用方**声明的**作用域根 (该遍历面自己声明的扫描根)。

    Returns:
        解析后的真实落点 (域内) 或 ``None`` (域外 / 不可解析 —— 两者同等按越界处理)。
    """
    resolved = _resolve_lenient(path)
    if is_unknown(resolved):
        return None
    root = _resolve_lenient(scope_root)
    if is_unknown(root):
        return None
    return resolved if resolved.is_relative_to(root) else None


def log_out_of_scope(
    path: Path,
    scope_root: Path,
    *,
    strategy: str,
    log: logging.Logger | None = None,
) -> None:
    """记一行「越界跳过」留痕 (WARNING; 不抛异常, 也不静默)。

    Args:
        path: 被拦下的候选路径。
        scope_root: 声明的作用域根。
        strategy: 调用方策略名 (与 ``retention_trace.sweep_summary`` 的 ``strategy`` 同形,
            便于把跳过与命中留痕按同一策略名串起来)。
        log: 调用方的 logger (缺省用本模块 logger) —— 让跳过事件落在运维实际查看的
            模块日志流里, 而不是埋进共享层。
    """
    resolved = _resolve_lenient(path)
    place = "不可解析(按越界处理)" if is_unknown(resolved) else str(resolved)
    target = log if log is not None else logger
    target.warning(
        "%s[%s]: 候选路径解析后越出作用域根, 跳过 (候选=%s; 实际落点=%s; 作用域根=%s)",
        SCOPE_SKIP_PREFIX,
        strategy,
        path,
        place,
        scope_root,
    )


def filter_in_scope(
    paths: Iterable[Path],
    scope_root: Path,
    *,
    strategy: str,
    log: logging.Logger | None = None,
) -> Iterator[Path]:
    """逐个候选做包含性校验: 域内**原样保序**产出, 域外跳过并记一行留痕。

    调用方须把候选收集 (``glob`` / ``iterdir``) 的结果**先过本函数再计数** ——
    ``scanned`` / 判龄 / 命中一律只面域内候选, 越界路径连计数都不进 (否则
    留痕会报出"若不关停会删域外文件"这种自相矛盾的观测)。
    """
    for path in paths:
        if resolve_in_scope(path, scope_root) is None:
            log_out_of_scope(path, scope_root, strategy=strategy, log=log)
            continue
        yield path


def rglob_in_scope(
    root: Path,
    pattern: str,
    *,
    scope_root: Path | None = None,
    strategy: str,
    log: logging.Logger | None = None,
) -> list[Path]:
    """``sorted(root.rglob(pattern))`` 的作用域包含版 —— 返回**排序后**的域内候选清单。

    与 ``rglob`` 的差异只有两类, 且都不改变**正常树**上的候选集合与顺序:

    - 越界 (resolve 后出作用域) 的候选/目录一律跳过并记一行留痕; 越界目录整棵子树
      不进候选 (也不被枚举) —— 避免为判定而先把域外子树读一遍, 同时掐掉越界子树形成的环;
    - **同一真实目录只下钻一次**: 防 ``scope_root`` 内自指 junction 造成的无限递归 /
      路径爆炸 (实测 pre-fix ``rglob`` 对自指 junction 产出 64 条重复候选)。

    命中模式的**目录**仍进候选 (``rglob`` 对名为 ``a.json`` 的目录同样产出该条目, 且照样
    下钻) —— 域内既有口径不因本修复改变。

    Args:
        root: 遍历根。
        pattern: 文件名模式 (``glob`` 语义, 如 ``"*.json"``)。
        scope_root: 声明作用域根; 缺省 = ``root``。
        strategy: 策略名 (进留痕)。
        log: 调用方 logger。
    """
    base = Path(root)
    scope = Path(scope_root) if scope_root is not None else base
    if resolve_in_scope(base, scope) is None:
        log_out_of_scope(base, scope, strategy=strategy, log=log)
        return []
    found: list[Path] = []
    seen: set[Path] = set()
    root_resolved = _resolve_lenient(base)
    if not is_unknown(root_resolved):
        seen.add(root_resolved)
    stack = [base]
    while stack:
        current = stack.pop()
        try:
            entries = list(current.iterdir())
        except OSError as exc:
            # 留痕而非静默吞没 (棘轮项 code_debt_silent_swallow 口径: 捕获后必须留痕)。
            # 不可读目录不炸批 (与旧 rglob 的旁路降级同侧), 但必须可观测。
            logger.debug("%s: 目录不可读, 跳过下钻 %s (%s)", SCOPE_SKIP_PREFIX, current, exc)
            continue
        for entry in entries:
            is_dir = entry.is_dir()
            matched = entry.match(pattern)
            if not (is_dir or matched):
                continue  # 既不命中模式也不是目录: 不进候选也不下钻 (与 rglob 同面)
            resolved = resolve_in_scope(entry, scope)
            if resolved is None:
                log_out_of_scope(entry, scope, strategy=strategy, log=log)
                continue
            if matched:
                found.append(entry)
            if is_dir:
                if resolved in seen:
                    logger.debug(
                        "%s[%s]: 真实目录已下钻过, 跳过重复路径 %s",
                        SCOPE_SKIP_PREFIX,
                        strategy,
                        entry,
                    )
                    continue
                seen.add(resolved)
                stack.append(entry)
    return sorted(found)


__all__ = [
    "SCOPE_SKIP_PREFIX",
    "filter_in_scope",
    "log_out_of_scope",
    "resolve_in_scope",
    "rglob_in_scope",
]
