"""Level2 服务端深度图渲染器

使用 Pillow 在机房内渲染完整十档盘口深度图.
输出调色板 PNG，供 Layer 4 合规兜底使用.

设计约束
--------
- 不依赖 GPU / OpenGL
- 使用系统 DejaVuSansMono 字体（Ubuntu 默认安装）
- 单帧渲染时间 < 50ms
- 输出文件大小 < 10KB (8-bit 调色板 PNG)
"""

from __future__ import annotations
from typing import Any

import io

WIDTH = 400
HEIGHT = 500

BG = (11, 15, 20)
GRID = (27, 34, 48)
BID_COLOR = (16, 185, 122)
ASK_COLOR = (226, 76, 75)
BID_FILL = (16, 185, 122, 46)
ASK_FILL = (226, 76, 75, 46)
TEXT_COLOR = (213, 219, 227)
MUTED = (107, 114, 128)
LAST_LINE = (245, 166, 35)
HIGHLIGHT = (245, 166, 35)

PAD_LEFT = 40
PAD_RIGHT = 60
PAD_TOP = 20
PAD_BOTTOM = 30

_FONT_PATH = "/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf"
_FONT_SIZE = 10
_FONT_SM = 8


def _try_load_font(size: int) -> Any:
    from PIL import ImageFont

    try:
        return ImageFont.truetype(_FONT_PATH, size)
    except OSError:
        return ImageFont.load_default()


def render_depth_chart_png(
    bid_prices: list[float],
    bid_sizes: list[float],
    ask_prices: list[float],
    ask_sizes: list[float],
    last_price: float | None = None,
    instrument_name: str = "",
) -> bytes:
    from PIL import Image, ImageDraw

    font = _try_load_font(_FONT_SIZE)
    font_sm = _try_load_font(_FONT_SM)

    img = Image.new("RGB", (WIDTH, HEIGHT), BG)
    draw = ImageDraw.Draw(img, "RGBA")

    plot_w = WIDTH - PAD_LEFT - PAD_RIGHT
    plot_h = HEIGHT - PAD_TOP - PAD_BOTTOM

    valid_bid = [(p, s) for p, s in zip(bid_prices, bid_sizes, strict=False) if p > 0 and s > 0]
    valid_ask = [(p, s) for p, s in zip(ask_prices, ask_sizes, strict=False) if p > 0 and s > 0]

    if not valid_bid and not valid_ask:
        draw.text((WIDTH // 2 - 30, HEIGHT // 2), "无数据", fill=MUTED, font=font)
        buf = io.BytesIO()
        img.save(buf, format="PNG", optimize=True, colors=64)
        return buf.getvalue()

    all_prices = [p for p, _ in valid_bid + valid_ask]
    min_p = min(all_prices)
    max_p = max(all_prices)
    price_range = max_p - min_p or 1.0

    cum_bid = 0.0
    bid_steps: list[tuple[float, float]] = []
    for p, s in valid_bid:
        cum_bid += s
        bid_steps.append((p, cum_bid))

    cum_ask = 0.0
    ask_steps: list[tuple[float, float]] = []
    for p, s in valid_ask:
        cum_ask += s
        ask_steps.append((p, cum_ask))

    max_cum = max(cum_bid, cum_ask, 1.0)

    def _px(p: float) -> float:
        return PAD_LEFT + (p - min_p) / price_range * plot_w

    def _py(c: float) -> float:
        return PAD_TOP + plot_h - c / max_cum * plot_h

    # grid
    for i in range(5):
        y = PAD_TOP + (plot_h / 4) * i
        draw.line([(PAD_LEFT, y), (PAD_LEFT + plot_w, y)], fill=GRID, width=1)

    # ── bid area ────────────────────────────────────────────────────
    if bid_steps:
        poly = [(_px(bid_steps[0][0]), _py(0))]
        for p, c in bid_steps:
            poly.append((_px(p), _py(c)))
        poly.append((_px(bid_steps[-1][0]), _py(0)))
        draw.polygon([(int(x), int(y)) for x, y in poly], fill=BID_FILL)
        for i in range(len(bid_steps) - 1):
            draw.line(
                [
                    (int(_px(bid_steps[i][0])), int(_py(bid_steps[i][1]))),
                    (int(_px(bid_steps[i + 1][0])), int(_py(bid_steps[i + 1][1]))),
                ],
                fill=BID_COLOR,
                width=2,
            )

    # ── ask area ────────────────────────────────────────────────────
    if ask_steps:
        poly = [(_px(ask_steps[0][0]), _py(0))]
        for p, c in ask_steps:
            poly.append((_px(p), _py(c)))
        poly.append((_px(ask_steps[-1][0]), _py(0)))
        draw.polygon([(int(x), int(y)) for x, y in poly], fill=ASK_FILL)
        for i in range(len(ask_steps) - 1):
            draw.line(
                [
                    (int(_px(ask_steps[i][0])), int(_py(ask_steps[i][1]))),
                    (int(_px(ask_steps[i + 1][0])), int(_py(ask_steps[i + 1][1]))),
                ],
                fill=ASK_COLOR,
                width=2,
            )

    # ── last price line ─────────────────────────────────────────────
    if last_price and min_p <= last_price <= max_p:
        lx = int(_px(last_price))
        draw.line([(lx, PAD_TOP), (lx, PAD_TOP + plot_h)], fill=LAST_LINE, width=2)

    # ── axis labels ─────────────────────────────────────────────────
    for i in range(6):
        p = min_p + (price_range / 5) * i
        x = int(_px(p))
        t = f"{p:.2f}"
        bbox = draw.textbbox((0, 0), t, font=font_sm)
        tw = bbox[2] - bbox[0]
        draw.text((x - tw // 2, HEIGHT - 18), t, fill=MUTED, font=font_sm)

    for i in range(5):
        c = max_cum / 4 * (4 - i)
        y = int(PAD_TOP + (plot_h / 4) * i)
        label = f"{c / 10000:.0f}万" if c >= 10000 else str(int(c))
        draw.text((WIDTH - 55, y - 5), label, fill=MUTED, font=font_sm)

    if instrument_name:
        draw.text((8, 4), instrument_name[:20], fill=TEXT_COLOR, font=font_sm)

    buf = io.BytesIO()
    img.save(buf, format="PNG", optimize=True, colors=64)
    return buf.getvalue()
