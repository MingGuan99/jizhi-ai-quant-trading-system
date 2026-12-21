"""申万一级行业映射拉取与缓存.

为什么用申万一级
----------------
- 31 类（粒度合适：粗到能稳定中性化、细到不丢真实结构）
- akshare ``index_component_sw(symbol="801xxx")`` 接口稳定（不像东财行业总被限速）
- A 股研究的事实标准

产出
----
``data/industry/sw_l1.parquet``，列：

| 列 | 类型 | 含义 |
|---|---|---|
| qlib_symbol | str | ``sh600000`` |
| code | str | 6 位 |
| industry_code | str | ``801010`` |
| industry_name | str | ``农林牧渔`` |
| weight | float | 在该行业指数的流通权重（流通市值占比%）|
| asof_date | str | akshare 返回的"调整日期"|

CLI
::

    python -m my_trader_pkg.research.industry_map --out-dir data/industry

设计要点
--------
- **缓存优先**：本函数离线生成；行业归属几乎不变，月度刷新足够
- **覆盖校验**：拉取后校验行业覆盖率 ≥ 90% 且无失败行业，不达标拒绝覆盖缓存（fail-closed，避免数据源残缺面静默替换旧完整缓存）
- 抗限速：每只行业请求 1.0s 间隔 + 2 次重试
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
from dataclasses import dataclass
from pathlib import Path

import pandas as pd
from my_trader_pkg.common.retry import RetryPolicy
from my_trader_pkg.common.logging_setup import ensure_basic_logging

logger = logging.getLogger(__name__)


def _code_to_qlib_symbol(code: str) -> str | None:
    """6 位 A 股代码 → ``sh600000`` / ``sz000001`` / ``bj430123`` 风格.

    申万板块里可能混入港股或不在 A 股标的，这里返回 None 表示忽略.
    """
    code = str(code).strip().zfill(6)
    if not code.isdigit() or len(code) != 6:
        return None
    if code.startswith(("60", "68")):  # 沪市主板 + 科创板
        return f"sh{code}"
    if code.startswith(("00", "30")):  # 深市主板 + 创业板
        return f"sz{code}"
    if code.startswith(("4", "8", "92")):  # 北交所 (N-048: 补 920xxx 新码段)
        return f"bj{code}"
    return None


@dataclass
class IndustryMapResult:
    n_industries: int
    n_stocks: int
    failed_industries: list[str]
    out_path: str


# ────────────────────────────────────────────────────────────────────────────
# 拉取
# ────────────────────────────────────────────────────────────────────────────
def fetch_industry_map(
    *,
    out_dir: str | Path = "data/industry",
    request_interval: float = 1.0,
    max_retries: int = 2,
    retry_backoff: float = 5.0,
) -> IndustryMapResult:
    """拉申万一级行业 → 成分股映射，缓存到 ``<out_dir>/sw_l1.parquet``."""
    try:
        import akshare as ak
    except ImportError as e:
        raise RuntimeError("akshare 未安装") from e

    out_path = Path(out_dir).resolve()
    out_path.mkdir(parents=True, exist_ok=True)

    # 1. 先取所有一级行业
    logger.info("拉取申万一级行业列表 ...")
    df_industries = ak.sw_index_first_info()
    df_industries.columns = [
        "industry_code",
        "industry_name",
        "n_constituents",
        "static_pe",
        "ttm_pe",
        "pb",
        "div_yield",
    ]
    # 行业代码示例：801010.SI → 取前 6 位
    df_industries["industry_code"] = df_industries["industry_code"].str.split(".").str[0]
    logger.info("一级行业 %d 个", len(df_industries))

    # 2. 逐个拉成分股
    _retry_policy = RetryPolicy(
        max_attempts=max_retries,
        base_delay=retry_backoff,
        backoff_factor=2.0,
        jitter=False,
    )
    rows: list[dict[str, object]] = []
    failed: list[str] = []
    for i, row in df_industries.iterrows():
        if i > 0:
            time.sleep(request_interval)
        ic, name = row["industry_code"], row["industry_name"]
        cons = None
        attempt_failed = False
        for attempt in range(1, _retry_policy.max_attempts + 1):
            try:
                cons = ak.index_component_sw(symbol=ic)
                break
            except Exception as exc:
                if attempt < _retry_policy.max_attempts:
                    sleep_s = _retry_policy.delay_for_attempt(attempt)
                    logger.info(
                        "%s (%s) 第 %d 次失败: %s；%.1fs 后重试", ic, name, attempt, exc, sleep_s
                    )
                    time.sleep(sleep_s)
                else:
                    failed.append(f"{ic} ({name}): {exc!s}"[:120])
                    attempt_failed = True
                    logger.warning("%s (%s) 拉成分股失败：%s", ic, name, exc)
        if cons is None:
            # RSHA-04: 无异常返回 None 同样计失败（异常耗尽路径上面已记录, 不双计）
            if not attempt_failed:
                failed.append(f"{ic} ({name}): 返回 None"[:120])
            continue
        if cons.empty:
            # RSHA-04: 空成分股与异常同记失败 —— 申万一级行业不会为空,
            # 空结果即数据源异常, 不得从 failed 面里静默消失.
            failed.append(f"{ic} ({name}): 空成分股"[:120])
            continue
        # 列名：序号/证券代码/证券名称/流通权重/调整日期
        cons.columns = ["seq", "code", "name", "weight", "asof_date"]
        for _, c in cons.iterrows():
            qsym = _code_to_qlib_symbol(c["code"])
            if qsym is None:
                continue
            rows.append(
                {
                    "qlib_symbol": qsym,
                    "code": str(c["code"]).zfill(6),
                    "industry_code": ic,
                    "industry_name": name,
                    "weight": float(c["weight"]) if pd.notna(c["weight"]) else 0.0,
                    "asof_date": str(c["asof_date"]),
                }
            )
        logger.info("[%2d/%d] %s (%s) → %d 只", i + 1, len(df_industries), name, ic, len(cons))

    if not rows:
        raise RuntimeError("没有任何行业成分股拉取成功")

    df = pd.DataFrame(rows)
    # 同一只股票可能在多个行业出现（极端少见，申万正交）；保留权重最大的那条
    df = df.sort_values("weight", ascending=False).drop_duplicates("qlib_symbol", keep="first")
    df = df.sort_values("qlib_symbol").reset_index(drop=True)

    # RSHA-04 (anchor-wave3): 数据源失败 ≠ 空结论 —— 部分行业拉取失败/空成分时,
    # 残缺面直接覆盖旧完整缓存, 下游行业中性化会把丢失行业的股票全部打入
    # _unknown 伪行业. 按池类写入口撤回守卫口径 fail-closed: 有失败行业或覆盖率
    # < 90% (docstring 既定承诺) 时拒绝覆盖, 保留旧缓存, 保留完整 failed 清单.
    coverage = df["industry_name"].nunique() / max(len(df_industries), 1)
    if failed or coverage < 0.9:
        raise RuntimeError(
            "行业映射不完整, 拒绝覆盖缓存 (旧缓存保留): "
            f"failed={len(failed)} 个 {failed[:3]} coverage={coverage:.0%}"
        )

    target = out_path / "sw_l1.parquet"
    _write_parquet_atomic(df, target)
    logger.info(
        "行业映射 → %s (%d 行，%d 个不同行业)", target, len(df), df["industry_name"].nunique()
    )

    return IndustryMapResult(
        n_industries=df["industry_name"].nunique(),
        n_stocks=len(df),
        failed_industries=failed,
        out_path=str(target),
    )


# ────────────────────────────────────────────────────────────────────────────
# 加载（用于 signal_publisher）
# ────────────────────────────────────────────────────────────────────────────
def _write_parquet_atomic(df: pd.DataFrame, target: Path) -> None:
    """N-048: 原子落盘 (tmp + os.replace), 与 signal_publisher 口径一致."""
    tmp = target.with_suffix(".parquet.tmp")
    df.to_parquet(tmp, index=False)
    os.replace(tmp, target)


def load_industry_map(
    cache_dir: str | Path = "data/industry",
    *,
    name_or_code: str = "industry_name",
) -> dict[str, str]:
    """读 ``sw_l1.parquet``，返回 ``{qlib_symbol: industry}`` 字典.

    name_or_code : ``industry_name`` (默认) 或 ``industry_code``
    """
    target = Path(cache_dir) / "sw_l1.parquet"
    if not target.exists():
        raise FileNotFoundError(f"行业映射缓存不存在: {target}（先跑 industry_map CLI）")
    df = pd.read_parquet(target)
    if name_or_code not in df.columns:
        raise KeyError(f"列 {name_or_code} 不在缓存里 (cols={list(df.columns)})")
    return dict(zip(df["qlib_symbol"], df[name_or_code], strict=False))


# ────────────────────────────────────────────────────────────────────────────
# CLI
# ────────────────────────────────────────────────────────────────────────────
def main() -> int:
    p = argparse.ArgumentParser("industry_map")
    p.add_argument("--out-dir", default="data/industry")
    p.add_argument("--interval", type=float, default=1.0)
    args = p.parse_args()

    ensure_basic_logging(
        level=logging.INFO, fmt="%(asctime)s [%(levelname)s] %(message)s", datefmt=None
    )
    result = fetch_industry_map(out_dir=args.out_dir, request_interval=args.interval)
    print(
        json.dumps(
            {
                "n_industries": result.n_industries,
                "n_stocks": result.n_stocks,
                "failed_industries": result.failed_industries,
                "out_path": result.out_path,
            },
            ensure_ascii=False,
            indent=2,
            allow_nan=False,
        )
    )
    return 0


__all__ = ["IndustryMapResult", "fetch_industry_map", "load_industry_map"]


if __name__ == "__main__":
    raise SystemExit(main())
