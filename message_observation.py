"""Local measurement model, not a telemetry exporter."""
from collections import Counter
from dataclasses import dataclass

STAGES = ("publish", "receive", "effect")
OUTCOMES = ("ok", "error", "unknown")
BUCKETS_MS = (10, 100, 1000, 10000)


class Observations:
    def __init__(self):
        self._counts = Counter()
        self._durations = Counter()

    def record(self, stage, outcome, elapsed_ms):
        if stage not in STAGES or outcome not in OUTCOMES:
            raise ValueError("unbounded dimension")
        if type(elapsed_ms) is not int or elapsed_ms < 0:
            raise ValueError("nonnegative integer duration required")
        key = (stage, outcome)
        self._counts[key] += 1
        for bound in BUCKETS_MS:
            if elapsed_ms <= bound:
                self._durations[(*key, bound)] += 1

    def snapshot(self, stage, outcome):
        if stage not in STAGES or outcome not in OUTCOMES:
            raise ValueError("unknown dimension")
        key = (stage, outcome)
        return {
            "count": self._counts[key],
            "buckets_ms": {
                bound: self._durations[(*key, bound)]
                for bound in BUCKETS_MS
            },
            "above_max": self._counts[key] -
            self._durations[(*key, BUCKETS_MS[-1])],
        }


@dataclass(frozen=True)
class Age:
    oldest_ms: int | None
    future_timestamps: int
    pending: int


def pending_age(now_ms, timestamps_ms):
    """Use one explicit clock domain; flag future times as suspect."""
    if type(now_ms) is not int:
        raise ValueError("integer timestamp required")
    ages = []
    future = 0
    for timestamp in timestamps_ms:
        if type(timestamp) is not int:
            raise ValueError("integer timestamp required")
        if timestamp > now_ms:
            future += 1
        else:
            ages.append(now_ms - timestamp)
    return Age(max(ages, default=None), future, len(ages) + future)
