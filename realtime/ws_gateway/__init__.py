"""Fixed-name, read-only WebSocket gateway for real-time streams."""

from realtime.ws_gateway.app import create_app
from realtime.ws_gateway.audit import JsonlGatewayAuditSink
from realtime.ws_gateway.security import (
    GatewayAuditRecord,
    GatewaySecurityError,
    GatewayPrincipal,
    HmacJwtIdentityProvider,
    InMemoryGatewayAuditSink,
    PublicWsSecurityPolicy,
    TrustedIntranetIdentityProvider,
)

__all__ = [
    "GatewayAuditRecord",
    "GatewaySecurityError",
    "GatewayPrincipal",
    "HmacJwtIdentityProvider",
    "InMemoryGatewayAuditSink",
    "JsonlGatewayAuditSink",
    "PublicWsSecurityPolicy",
    "TrustedIntranetIdentityProvider",
    "create_app",
]
