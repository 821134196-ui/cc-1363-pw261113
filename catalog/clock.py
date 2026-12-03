"""Clocks. Production uses time.time; tests and benchmarks use ManualClock so
override TTLs expire deterministically."""

from __future__ import annotations


class ManualClock:
    def __init__(self, start: float = 1_000.0):
        self.now = float(start)

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        self.now += seconds
        return self.now
