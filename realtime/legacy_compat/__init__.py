"""Legacy consumer contracts served by the replacement data-platform facade."""

from realtime.legacy_compat.app import (
    LegacyCompatibilityConfig,
    create_legacy_candidate_app,
    install_legacy_compatibility,
)

__all__ = [
    "LegacyCompatibilityConfig",
    "create_legacy_candidate_app",
    "install_legacy_compatibility",
]
