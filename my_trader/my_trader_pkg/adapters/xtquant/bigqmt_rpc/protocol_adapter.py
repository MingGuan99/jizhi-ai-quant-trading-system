"""协议握手兼容入口；权威实现位于 ``protocol.py``。"""

from .protocol import HandshakeResult, ProtocolAdapter

__all__ = ["HandshakeResult", "ProtocolAdapter"]
