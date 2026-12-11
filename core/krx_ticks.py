"""One-way legacy shim delegating KRX equity tick rules to `v4.core.rules.kr_equity`."""
from __future__ import annotations

from v4.core.rules.kr_equity import add_krx_ticks, get_krx_tick_size, round_to_krx_tick

__all__ = ["add_krx_ticks", "get_krx_tick_size", "round_to_krx_tick"]
