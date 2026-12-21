"""因子表达式 DSL —— 词法/语法解析 + 计算图求值

定义一种类 Python 的因子表达式语言，支持：

- **算术**: ``+`` ``-`` ``*`` ``/``，括号分组
- **单目**: ``-x``, ``abs``, ``log``, ``sqrt``, ``sign(x)``, ``rank(x)``,
  ``scale(x)``, ``delay(x, d)``, ``delta(x, d)``
- **滚动窗口（一元）**: ``ts_mean(x, d)``, ``ts_std(x, d)``,
  ``ts_max(x, d)``, ``ts_min(x, d)``, ``ts_sum(x, d)``,
  ``ts_zscore(x, d)``, ``ts_rank(x, d)``, ``ts_skew(x, d)``,
  ``ts_kurt(x, d)``, ``ts_quantile(x, d, q)``
- **滚动窗口（二元）**: ``ts_corr(x, y, d)``, ``ts_cov(x, y, d)``
- **截面**: ``cross_rank(x)``, ``cross_zscore(x)``

数据要求
--------
求值时传入 ``DataFrame``，index=datetime, columns=instrument_id.
每个 cell 是 OHLCV 字段（如 ``close``、``volume``）的实际值.
因子表达式中的变量名（如 ``close``）会被映射为 DataFrame 的子集.

示例::

    ts_mean(close, 5) / ts_mean(close, 20) - 1
    rank(ts_corr(close, volume, 20))
    ts_zscore(ts_delta(close, 1), 252)

设计要点
--------
- 纯 Python 递归下降解析器，零外部依赖
- 表达式树可序列化为字符串（用于因子库存储）
- 数值求值时整个表达式在 pandas 上向量化执行（逐列滚动统计）
"""

from __future__ import annotations

import logging
import re
from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass

import numpy as np
import pandas as pd
from my_trader_pkg.errors import ParseError as _ProjectParseError
from my_trader_pkg.errors import create_adapter_error_bridge

# ExpressionParseError 通过 create_adapter_error_bridge 桥接项目级与适配器层异常;
# 因本模块需要 dataclass 字段 (msg, pos), 在桥接类基础上附加字段.
_ParseErrorBase = create_adapter_error_bridge(
    "ParseErrorBase",
    _ProjectParseError,
)


@dataclass
class ExpressionParseError(_ParseErrorBase):  # type: ignore[valid-type, misc]
    """表达式解析错误 (E-03 收敛 2026-05-07 v3, P2-01 统一桥接).

    多继承桥接 ``errors.ParseError`` (项目级 MyTraderError 子树) 与 ``HuaxinError``;
    保留 dataclass 形态, ``__init__(msg, pos)`` 由 dataclass 生成.
    """

    msg: str
    pos: int = -1


logger = logging.getLogger(__name__)


# ═══════════════════════════════════════════════════════════════════════════
# Token / Lexer
# ═══════════════════════════════════════════════════════════════════════════

_TOKEN_RE = re.compile(
    r"""
    (?P<NUMBER>\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)
    |
    (?P<IDENTIFIER>[a-zA-Z_][a-zA-Z0-9_]*)
    |
    (?P<LPAREN>\()
    |
    (?P<RPAREN>\))
    |
    (?P<COMMA>,)
    |
    (?P<PLUS>\+)
    |
    (?P<MINUS>-)
    |
    (?P<STAR>\*)
    |
    (?P<SLASH>/)
    |
    (?P<SKIP>\s+)
    |
    (?P<ERROR>.)
    """,
    re.VERBOSE,
)


@dataclass(frozen=True)
class Token:
    type: str
    value: str
    pos: int


def tokenize(expr: str) -> list[Token]:
    tokens: list[Token] = []
    for m in _TOKEN_RE.finditer(expr):
        kind = m.lastgroup
        if kind is None:
            continue
        if kind == "SKIP":
            continue
        if kind == "ERROR":
            raise SyntaxError(f"unexpected character {m.group()!r} at pos {m.start()}")
        tokens.append(Token(kind, m.group(), m.start()))
    return tokens


# ═══════════════════════════════════════════════════════════════════════════
# AST Nodes
# ═══════════════════════════════════════════════════════════════════════════

# 求值上下文：data 是 dict[str, pd.DataFrame]，每个 key 是字段名（如 close），
# value 是 column=instrument 的 DataFrame（index=datetime）.
EvalContext = dict[str, pd.DataFrame]


class ExprNode(ABC):
    @abstractmethod
    def evaluate(self, ctx: EvalContext) -> pd.DataFrame: ...

    @abstractmethod
    def to_expression(self) -> str: ...

    @abstractmethod
    def node_count(self) -> int: ...

    @abstractmethod
    def depth(self) -> int: ...

    def children(self) -> list[ExprNode]:
        return []


@dataclass
class NumberNode(ExprNode):
    value: float

    def evaluate(self, ctx: EvalContext) -> pd.DataFrame:
        # RSHA-10: 空 ctx 裸 StopIteration 无诊断信息 —— 显式契约错误.
        if not ctx:
            raise KeyError(
                "NumberNode.evaluate: 空 EvalContext (常量节点需至少一个变量序列对齐索引/列)"
            )
        first_key = next(iter(ctx.values()))
        return pd.DataFrame(self.value, index=first_key.index, columns=first_key.columns)

    def to_expression(self) -> str:
        v = self.value
        if v == int(v):
            return str(int(v))
        return f"{v:g}"

    def node_count(self) -> int:
        return 1

    def depth(self) -> int:
        return 1


@dataclass
class VariableNode(ExprNode):
    name: str

    def evaluate(self, ctx: EvalContext) -> pd.DataFrame:
        if self.name not in ctx:
            raise KeyError(f"variable {self.name!r} not in eval context. Available: {list(ctx)}")
        return ctx[self.name].copy()

    def to_expression(self) -> str:
        return self.name

    def node_count(self) -> int:
        return 1

    def depth(self) -> int:
        return 1


@dataclass
class UnaryOpNode(ExprNode):
    op: str
    operand: ExprNode

    def evaluate(self, ctx: EvalContext) -> pd.DataFrame:
        v = self.operand.evaluate(ctx)
        if self.op == "-":
            return -v
        if self.op == "+":
            return v
        raise ValueError(f"unknown unary op: {self.op}")

    def to_expression(self) -> str:
        inner = self.operand.to_expression()
        if self.operand.__class__ in (BinaryOpNode, FuncCallNode) or (
            isinstance(self.operand, UnaryOpNode)
        ):
            inner = f"({inner})"
        return f"{self.op}{inner}"

    def node_count(self) -> int:
        return 1 + self.operand.node_count()

    def depth(self) -> int:
        return 1 + self.operand.depth()

    def children(self) -> list[ExprNode]:
        return [self.operand]


@dataclass
class BinaryOpNode(ExprNode):
    op: str
    left: ExprNode
    right: ExprNode

    def evaluate(self, ctx: EvalContext) -> pd.DataFrame:
        lv = self.left.evaluate(ctx)
        rv = self.right.evaluate(ctx)
        if self.op == "+":
            return lv + rv
        if self.op == "-":
            return lv - rv
        if self.op == "*":
            return lv * rv
        if self.op == "/":
            with np.errstate(divide="ignore", invalid="ignore"):
                result = lv / rv
                result = result.replace([np.inf, -np.inf], np.nan)
            return result
        raise ValueError(f"unknown binary op: {self.op}")

    def to_expression(self) -> str:
        left_s = self.left.to_expression()
        right_s = self.right.to_expression()
        if isinstance(self.left, BinaryOpNode) and self._precedence(
            self.left.op
        ) < self._precedence(self.op):
            left_s = f"({left_s})"
        if isinstance(self.right, BinaryOpNode) and self._precedence(
            self.right.op
        ) <= self._precedence(self.op):
            right_s = f"({right_s})"
        if self.op == "/" and isinstance(self.right, BinaryOpNode):
            right_s = f"({right_s})"
        return f"{left_s} {self.op} {right_s}"

    @staticmethod
    def _precedence(op: str) -> int:
        if op in ("+", "-"):
            return 1
        if op in ("*", "/"):
            return 2
        return 0

    def node_count(self) -> int:
        return 1 + self.left.node_count() + self.right.node_count()

    def depth(self) -> int:
        return 1 + max(self.left.depth(), self.right.depth())

    def children(self) -> list[ExprNode]:
        return [self.left, self.right]


@dataclass
class FuncCallNode(ExprNode):
    name: str
    args: list[ExprNode]

    def evaluate(self, ctx: EvalContext) -> pd.DataFrame:
        arg_vals = [a.evaluate(ctx) for a in self.args]
        try:
            fn = _FUNC_REGISTRY[self.name]
        except KeyError as e:
            raise KeyError(
                f"unknown function {self.name!r}. Available: {sorted(_FUNC_REGISTRY)}"
            ) from e
        return fn(*arg_vals)

    def to_expression(self) -> str:
        args_s = ", ".join(a.to_expression() for a in self.args)
        return f"{self.name}({args_s})"

    def node_count(self) -> int:
        return 1 + sum(a.node_count() for a in self.args)

    def depth(self) -> int:
        return 1 + max((a.depth() for a in self.args), default=0)

    def children(self) -> list[ExprNode]:
        return list(self.args)


# ═══════════════════════════════════════════════════════════════════════════
# Parser (recursive descent)
# ═══════════════════════════════════════════════════════════════════════════


class Parser:
    def __init__(self, tokens: list[Token]):
        self.tokens = tokens
        self.pos = 0

    @property
    def _cur(self) -> Token | None:
        if self.pos < len(self.tokens):
            return self.tokens[self.pos]
        return None

    def _advance(self) -> Token:
        t: Token | None = self._cur
        if t is None:
            raise ExpressionParseError("unexpected end of expression", -1)
        self.pos += 1
        return t

    def _peek(self, *types: str) -> bool:
        t: Token | None = self._cur
        return t is not None and t.type in types

    def _expect(self, *types: str) -> Token:
        t = self._advance()
        if t.type not in types:
            raise ExpressionParseError(f"expected {types}, got {t.type}({t.value!r})", t.pos)
        return t

    def parse(self) -> ExprNode:
        node = self._expr()
        if self._cur is not None:
            raise ExpressionParseError(
                f"unexpected token {self._cur.type}({self._cur.value!r}) at pos {self._cur.pos}",
                self._cur.pos,
            )
        return node

    def _expr(self) -> ExprNode:
        left = self._term()
        while self._peek("PLUS", "MINUS"):
            op = self._advance().type
            op_map = {"PLUS": "+", "MINUS": "-"}
            right = self._term()
            left = BinaryOpNode(op_map[op], left, right)
        return left

    def _term(self) -> ExprNode:
        left = self._primary()
        while self._peek("STAR", "SLASH"):
            op = self._advance().type
            op_map = {"STAR": "*", "SLASH": "/"}
            right = self._primary()
            left = BinaryOpNode(op_map[op], left, right)
        return left

    def _primary(self) -> ExprNode:
        if self._peek("MINUS", "PLUS"):
            op_token = self._advance()
            operand = self._primary()
            return UnaryOpNode(op_token.value, operand)

        if self._peek("IDENTIFIER"):
            ident = self._advance()
            if self._peek("LPAREN"):
                return self._func_call(ident.value, ident.pos)
            return VariableNode(ident.value)

        if self._peek("NUMBER"):
            t = self._advance()
            return NumberNode(
                float(t.value) if "." in t.value or "e" in t.value.lower() else int(t.value)
            )

        if self._peek("LPAREN"):
            self._advance()
            node = self._expr()
            self._expect("RPAREN")
            return node

        unexpected: Token | None = self._cur
        pos: int = unexpected.pos if unexpected else -1
        raise ExpressionParseError(f"unexpected token {unexpected!r}", pos)

    def _func_call(self, name: str, name_pos: int) -> FuncCallNode:
        self._expect("LPAREN")
        args: list[ExprNode] = []
        if not self._peek("RPAREN"):
            args.append(self._expr())
            while self._peek("COMMA"):
                self._advance()
                args.append(self._expr())
        self._expect("RPAREN")
        arity = _FUNC_ARITY.get(name)
        if arity is not None and len(args) not in arity:
            raise ExpressionParseError(
                f"function {name} expects {arity} arguments, got {len(args)}", name_pos
            )
        return FuncCallNode(name, args)


# ═══════════════════════════════════════════════════════════════════════════
# Built-in functions
# ═══════════════════════════════════════════════════════════════════════════


def _reject_lookahead_window(delay_d: int) -> None:
    """N-026 (2026-08-16): 负窗口 = shift(-n) 引用未来数据 (前视直通通道).

    所有时序位移算子 (delay/delta/ts_delta/ts_pct_change) 共用此守卫;
    delay(x, 0) 为恒等变换不拦截, 仅拒绝负数.
    """
    if delay_d < 0:
        raise ValueError(f"窗口参数不得为负 (收到 {delay_d}): 负窗口会引用未来数据, 属前视偏差")


def _window_apply(
    series: pd.Series,
    window: int,
    fn: Callable[[pd.Series], float],
    min_periods: int = 1,
) -> pd.Series:
    return series.rolling(window, min_periods=min_periods).apply(fn, raw=True)


def _window1(df: pd.DataFrame, window: int, fn: Callable[[np.ndarray], float]) -> pd.DataFrame:
    result = pd.DataFrame(np.nan, index=df.index, columns=df.columns)
    for col in df.columns:
        s = df[col]
        result[col] = s.rolling(window, min_periods=max(1, window // 2)).apply(fn, raw=True)
    return result


def _window2(
    a: pd.DataFrame, b: pd.DataFrame, window: int, fn: Callable[[np.ndarray, np.ndarray], float]
) -> pd.DataFrame:
    result = pd.DataFrame(np.nan, index=a.index, columns=a.columns)
    common_cols = a.columns.intersection(b.columns)
    for col in common_cols:
        sa, sb = a[col], b[col]
        combined = pd.concat([sa, sb], axis=1).fillna(method="ffill")
        result[col] = (
            combined.iloc[:, 0]
            .rolling(window, min_periods=max(1, window // 2))
            .apply(
                # 默认参数绑定 combined: .apply() 在同迭代内同步调用, 杜绝 late-binding
                lambda x, _combined=combined: fn(x, _combined.iloc[x.index, 1].values),
                raw=False,
            )
        )
    return result


def _ts_mean(df: pd.DataFrame, w: pd.DataFrame) -> pd.DataFrame:
    window = int(w.iloc[0, 0])
    return df.rolling(window, min_periods=max(1, window // 2)).mean()


def _ts_std(df: pd.DataFrame, w: pd.DataFrame) -> pd.DataFrame:
    window = int(w.iloc[0, 0])
    return df.rolling(window, min_periods=max(1, window // 2)).std()


def _ts_max(df: pd.DataFrame, w: pd.DataFrame) -> pd.DataFrame:
    window = int(w.iloc[0, 0])
    return df.rolling(window, min_periods=max(1, window // 2)).max()


def _ts_min(df: pd.DataFrame, w: pd.DataFrame) -> pd.DataFrame:
    window = int(w.iloc[0, 0])
    return df.rolling(window, min_periods=max(1, window // 2)).min()


def _ts_sum(df: pd.DataFrame, w: pd.DataFrame) -> pd.DataFrame:
    window = int(w.iloc[0, 0])
    return df.rolling(window, min_periods=max(1, window // 2)).sum()


def _ts_zscore(df: pd.DataFrame, w: pd.DataFrame) -> pd.DataFrame:
    window = int(w.iloc[0, 0])
    m = df.rolling(window, min_periods=max(1, window // 2)).mean()
    s = df.rolling(window, min_periods=max(1, window // 2)).std()
    # N-027 (2026-08-16): 原 fillna(0.0) 把 warmup 期/零方差伪造成有效因子值 0,
    # 与其他 ts_* 算子的 NaN 口径不一致 (IC 计算的 dropna 会保留这些假 0).
    return (df - m) / s.replace(0, np.nan)


def _ts_rank(df: pd.DataFrame, w: pd.DataFrame) -> pd.DataFrame:
    window = int(w.iloc[0, 0])
    return df.rolling(window, min_periods=max(1, window // 2)).apply(
        lambda x: (np.argsort(np.argsort(x))[-1] + 1) / len(x) if len(x) > 0 else np.nan, raw=True
    )


def _ts_skew(df: pd.DataFrame, w: pd.DataFrame) -> pd.DataFrame:
    window = int(w.iloc[0, 0])
    return df.rolling(window, min_periods=max(1, window // 2)).skew()


def _ts_kurt(df: pd.DataFrame, w: pd.DataFrame) -> pd.DataFrame:
    window = int(w.iloc[0, 0])
    return df.rolling(window, min_periods=max(1, window // 2)).kurt()


def _ts_quantile_3(df: pd.DataFrame, w: pd.DataFrame, q: pd.DataFrame) -> pd.DataFrame:
    window = int(w.iloc[0, 0])
    quantile_val = float(q.iloc[0, 0])
    return df.rolling(window, min_periods=max(1, window // 2)).quantile(quantile_val)


def _ts_delta(df: pd.DataFrame, d: pd.DataFrame) -> pd.DataFrame:
    delay_d = int(d.iloc[0, 0])
    _reject_lookahead_window(delay_d)
    return df - df.shift(delay_d)


def _ts_pct_change(df: pd.DataFrame, d: pd.DataFrame) -> pd.DataFrame:
    delay_d = int(d.iloc[0, 0])
    _reject_lookahead_window(delay_d)
    return df.pct_change(delay_d)


def _ts_corr(a: pd.DataFrame, b: pd.DataFrame, w: pd.DataFrame) -> pd.DataFrame:
    window = int(w.iloc[0, 0])
    return a.rolling(window, min_periods=max(2, window // 2)).corr(b)


def _ts_cov(a: pd.DataFrame, b: pd.DataFrame, w: pd.DataFrame) -> pd.DataFrame:
    window = int(w.iloc[0, 0])
    return a.rolling(window, min_periods=max(2, window // 2)).cov(b)


def _fn_abs(df: pd.DataFrame) -> pd.DataFrame:
    return df.abs()


def _fn_log(df: pd.DataFrame) -> pd.DataFrame:
    with np.errstate(divide="ignore", invalid="ignore"):
        return np.log(df.clip(lower=1e-9))


def _fn_sqrt(df: pd.DataFrame) -> pd.DataFrame:
    return np.sqrt(df.clip(lower=0))


def _fn_sign(df: pd.DataFrame) -> pd.DataFrame:
    return np.sign(df)


def _fn_rank(df: pd.DataFrame) -> pd.DataFrame:
    return df.rank(axis=1, pct=True)


def _fn_scale(df: pd.DataFrame) -> pd.DataFrame:
    # RSHA-11: 与 _fn_cross_zscore 原为逐行同实现 (同语义双实现), 收敛为委托;
    # 零方差口径同步 N-027 —— 伪 0 不可当有效值, 输出 NaN 交给 IC 的 dropna.
    return _fn_cross_zscore(df)


def _fn_delay(df: pd.DataFrame, d: pd.DataFrame) -> pd.DataFrame:
    delay_d = int(d.iloc[0, 0])
    _reject_lookahead_window(delay_d)
    return df.shift(delay_d)


def _fn_delta(df: pd.DataFrame, d: pd.DataFrame) -> pd.DataFrame:
    delay_d = int(d.iloc[0, 0])
    _reject_lookahead_window(delay_d)
    return df - df.shift(delay_d)


def _fn_cross_rank(df: pd.DataFrame) -> pd.DataFrame:
    return df.rank(axis=1, pct=True, ascending=True)


def _fn_cross_zscore(df: pd.DataFrame) -> pd.DataFrame:
    # RSHA-11: 零方差截面 replace(0,1.0) 输出全 0 假值 —— 对齐 N-027 (ts_zscore)
    # 的 NaN 口径, 全同值截面输出 NaN (下游 dropna), 不再以伪 0 参与 IC.
    mu = df.mean(axis=1)
    sg = df.std(axis=1).replace(0, np.nan)
    return df.sub(mu, axis=0).div(sg, axis=0)


def _ts_ema(df: pd.DataFrame, w: pd.DataFrame) -> pd.DataFrame:
    window = int(w.iloc[0, 0])
    return df.ewm(span=window, min_periods=max(1, window // 2), adjust=False).mean()


def _ts_rsi(df: pd.DataFrame, w: pd.DataFrame) -> pd.DataFrame:
    window = int(w.iloc[0, 0])
    delta = df.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.ewm(span=window, min_periods=max(1, window // 2), adjust=False).mean()
    avg_loss = loss.ewm(span=window, min_periods=max(1, window // 2), adjust=False).mean()
    rs = avg_gain / avg_loss.replace(0, np.nan)
    return 100.0 - (100.0 / (1.0 + rs))


def _ts_beta_log_price(df: pd.DataFrame, w: pd.DataFrame) -> pd.DataFrame:
    """滚动对数价格回归斜率 (proxy for trend strength)，均值为 0."""
    window = int(w.iloc[0, 0])
    result = pd.DataFrame(np.nan, index=df.index, columns=df.columns)
    log_p = np.log(df.clip(lower=1e-9))
    x = np.arange(window, dtype=np.float64)

    def _slope(y: np.ndarray) -> float:
        # RSHA-02: min_periods=max(2, window//2) < window 时 pandas 以部分窗口
        # (长度 2..w-1, 序列头部) 调用本函数, x 需取前 len(y) 个位置并按实际
        # 窗长重算分母 —— 否则与全窗 x_demean 广播失败, ts_beta 对 window>=3
        # 必抛 ValueError (该算子结构性不可用).
        xw = x[: y.shape[0]]
        xw_demean = xw - xw.mean()
        d = float((xw_demean**2).sum())
        if d == 0.0:
            return float("nan")
        return float(((y - y.mean()) * xw_demean).sum() / d)

    if window < 2:
        return result
    for col in df.columns:
        s = log_p[col]
        rolled = s.rolling(window, min_periods=max(2, window // 2))
        result[col] = rolled.apply(_slope, raw=True)
    return result


def _cross_mad(df: pd.DataFrame) -> pd.DataFrame:
    med = df.median(axis=1)
    return df.sub(med, axis=0).abs().median(axis=1).to_frame()


_FUNC_REGISTRY: dict[str, Callable[..., pd.DataFrame]] = {
    "ts_mean": _ts_mean,
    "ts_std": _ts_std,
    "ts_max": _ts_max,
    "ts_min": _ts_min,
    "ts_sum": _ts_sum,
    "ts_zscore": _ts_zscore,
    "ts_rank": _ts_rank,
    "ts_skew": _ts_skew,
    "ts_kurt": _ts_kurt,
    "ts_quantile": _ts_quantile_3,
    "ts_delta": _ts_delta,
    "ts_pct_change": _ts_pct_change,
    "ts_corr": _ts_corr,
    "ts_cov": _ts_cov,
    "ts_ema": _ts_ema,
    "ts_rsi": _ts_rsi,
    "ts_beta": _ts_beta_log_price,
    "abs": _fn_abs,
    "log": _fn_log,
    "sqrt": _fn_sqrt,
    "sign": _fn_sign,
    "rank": _fn_rank,
    "scale": _fn_scale,
    "delay": _fn_delay,
    "delta": _fn_delta,
    "cross_rank": _fn_cross_rank,
    "cross_zscore": _fn_cross_zscore,
    "cross_mad": _cross_mad,
}

_FUNC_ARITY: dict[str, list[int]] = {
    "ts_mean": [2],
    "ts_std": [2],
    "ts_max": [2],
    "ts_min": [2],
    "ts_sum": [2],
    "ts_zscore": [2],
    "ts_rank": [2],
    "ts_skew": [2],
    "ts_kurt": [2],
    "ts_quantile": [3],
    "ts_delta": [2],
    "ts_pct_change": [2],
    "ts_corr": [3],
    "ts_cov": [3],
    "ts_ema": [2],
    "ts_rsi": [2],
    "ts_beta": [2],
    "abs": [1],
    "log": [1],
    "sqrt": [1],
    "sign": [1],
    "rank": [1],
    "scale": [1],
    "delay": [2],
    "delta": [2],
    "cross_rank": [1],
    "cross_zscore": [1],
    "cross_mad": [1],
}


# ═══════════════════════════════════════════════════════════════════════════
# Public API
# ═══════════════════════════════════════════════════════════════════════════


def parse(expr: str) -> ExprNode:
    """解析因子表达式字符串，返回 AST 根节点.

    ::
        tree = parse("ts_mean(close, 5) / ts_mean(close, 20) - 1")
    """
    tokens = tokenize(expr)
    parser = Parser(tokens)
    try:
        return parser.parse()
    except RecursionError as e:
        # N-038 (2026-08-16): 深嵌套括号原触发裸 RecursionError; 统一为
        # ExpressionParseError 走项目错误契约 (未来经 web/API 入库时防 DoS).
        raise ExpressionParseError("expression too deeply nested (recursion limit)") from e


def evaluate(
    expr: str | ExprNode,
    data: EvalContext,
) -> pd.DataFrame:
    """解析并求值因子表达式.

    Parameters
    ----------
    expr : 因子表达式字符串或已解析的 AST 节点.
    data : ``{字段名: DataFrame}`` 字典.每个 DataFrame index=datetime, columns=instrument_id.
    """
    tree = expr if isinstance(expr, ExprNode) else parse(expr)
    return tree.evaluate(data)


# ═══════════════════════════════════════════════════════════════════════════
# Expression utilities
# ═══════════════════════════════════════════════════════════════════════════


@dataclass
class ExpressionInfo:
    expr_str: str
    node_count: int
    depth: int
    variables: list[str]
    functions: list[str]


def inspect_expr(expr: str | ExprNode) -> ExpressionInfo:
    """返回表达式的结构信息."""
    tree = expr if isinstance(expr, ExprNode) else parse(expr)

    variables: list[str] = []
    functions: list[str] = []

    def _collect(node: ExprNode) -> None:
        if isinstance(node, VariableNode):
            if node.name not in variables:
                variables.append(node.name)
        elif isinstance(node, FuncCallNode) and node.name not in functions:
            functions.append(node.name)
        for c in node.children():
            _collect(c)

    _collect(tree)
    return ExpressionInfo(
        expr_str=tree.to_expression(),
        node_count=tree.node_count(),
        depth=tree.depth(),
        variables=variables,
        functions=functions,
    )


def simplify(expr: str | ExprNode) -> ExprNode:
    """代数恒等简化：x+0→x, x-0→x, 0+x→x, x*1→x, 1*x→x, x/1→x, 0/x→0, -(-x)→x.

    返回简化后的 AST，不去除统计上无影响的冗余.
    """
    tree = expr if isinstance(expr, ExprNode) else parse(expr)

    def _simplify(node: ExprNode) -> ExprNode:
        if isinstance(node, BinaryOpNode):
            left = _simplify(node.left)
            right = _simplify(node.right)
            if isinstance(left, NumberNode) and isinstance(right, NumberNode):
                try:
                    lv = left.value
                    rv = right.value
                    if node.op == "+":
                        return NumberNode(lv + rv)
                    if node.op == "-":
                        return NumberNode(lv - rv)
                    if node.op == "*":
                        return NumberNode(lv * rv)
                    if node.op == "/" and rv != 0:
                        return NumberNode(lv / rv)
                except Exception:
                    logger.debug("常量折叠失败, 保留未折叠节点", exc_info=True)
            if node.op == "+":
                if isinstance(left, NumberNode) and left.value == 0:
                    return right
                if isinstance(right, NumberNode) and right.value == 0:
                    return left
            if node.op == "-" and isinstance(right, NumberNode) and right.value == 0:
                return left
            if node.op == "*":
                if isinstance(left, NumberNode) and left.value == 0:
                    return NumberNode(0)
                if isinstance(right, NumberNode) and right.value == 0:
                    return NumberNode(0)
                if isinstance(left, NumberNode) and left.value == 1:
                    return right
                if isinstance(right, NumberNode) and right.value == 1:
                    return left
            if node.op == "/":
                if isinstance(left, NumberNode) and left.value == 0:
                    return NumberNode(0)
                if isinstance(right, NumberNode) and right.value == 1:
                    return left
            return BinaryOpNode(node.op, left, right)

        if isinstance(node, UnaryOpNode):
            inner = _simplify(node.operand)
            if node.op == "-" and isinstance(inner, UnaryOpNode) and inner.op == "-":
                return _simplify(inner.operand)
            if node.op == "+":
                return inner
            return UnaryOpNode(node.op, inner)

        if isinstance(node, FuncCallNode):
            new_args = [_simplify(a) for a in node.args]
            return FuncCallNode(node.name, new_args)

        return node

    return _simplify(tree)


__all__ = [
    "_FUNC_ARITY",
    "_FUNC_REGISTRY",
    "BinaryOpNode",
    "EvalContext",
    "ExprNode",
    "ExpressionInfo",
    "ExpressionParseError",
    "FuncCallNode",
    "NumberNode",
    "UnaryOpNode",
    "VariableNode",
    "evaluate",
    "inspect_expr",
    "parse",
    "simplify",
    "tokenize",
]
