from __future__ import annotations

import os


if os.environ.get("DATA_PLATFORM_QMT_SIMULATOR_ALLOWED") != "1":
    raise RuntimeError(
        "test-only xtquant simulator refused to load without explicit test approval"
    )

__version__ = "qmt-simulator-1"
