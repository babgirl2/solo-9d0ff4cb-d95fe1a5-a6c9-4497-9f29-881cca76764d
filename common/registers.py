"""Register map for the shift-handover sample (交班取样).

The pump-station handover needs the instantaneous flow and the cumulative
total recorded together.  The meter exposes them as two fixed holding-register
segments; the last register of each segment carries the sampling round
(采样轮次) so the reader can prove both halves came from the same round:

* instantaneous flow @ ``INSTANT_ADDRESS`` (2 registers): ``[flow, round]``
* cumulative total @ ``TOTAL_ADDRESS`` (3 registers): ``[total_hi, total_lo, round]``

A read only counts as a sample-segment read when it matches a segment exactly
(start address and quantity); anything else is ordinary register content.
Both the meter (serving the values) and the web UI (interpreting them) import
from here so the map has a single source of truth.
"""

from __future__ import annotations

INSTANT_ADDRESS = 300
INSTANT_QUANTITY = 2
TOTAL_ADDRESS = 302
TOTAL_QUANTITY = 3

# start address -> (segment name, exact read length)
SAMPLE_SEGMENTS = {
    INSTANT_ADDRESS: ("instant", INSTANT_QUANTITY),
    TOTAL_ADDRESS: ("total", TOTAL_QUANTITY),
}

SEGMENT_NAMES = ("instant", "total")

# Offset of the round register inside each segment reply (always the last one).
ROUND_OFFSETS = {name: length - 1 for name, length in SAMPLE_SEGMENTS.values()}


def instant_flow_value(round_: int) -> int:
    """Deterministic instantaneous flow (m³/h) for a sampling round."""
    return (1000 + 13 * round_) & 0xFFFF


def total_value(round_: int) -> int:
    """Deterministic cumulative total (m³) for a sampling round (32 bit)."""
    return 500000 + 97 * round_
