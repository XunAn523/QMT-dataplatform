"""Explicit source-progress fixtures for legacy Bar computation unit tests.

These calls represent processed source observations, not elapsed server time.
Integration tests must deliver actual raw inputs; clock-isolation tests call
lane.tick directly and must never use this helper to advance a stalled source.
"""

def source_tick(lane, source_ns, **kwargs):
    lane.source_clock.observe(source_ns,lane.symbols[0])
    lane._source_initialized=True
    return lane.tick(source_ns,**kwargs)
