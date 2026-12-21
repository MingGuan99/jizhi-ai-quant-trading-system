"""MiniQuote/xtdata 实时主行情 provider 公开入口。"""

from .miniquote import MINIQUOTE_REALTIME_CAPABILITIES, MiniquoteRealtimeProvider

__all__ = ["MINIQUOTE_REALTIME_CAPABILITIES", "MiniquoteRealtimeProvider"]
