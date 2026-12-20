"""Snapshot educational compaction and replay arithmetic, not Kafka."""
from dataclasses import dataclass


@dataclass(frozen=True)
class Update:
    offset: int
    key: str
    value: str | None


def check(records):
    records = tuple(records)
    last = -1
    for r in records:
        if (type(r.offset) is not int or r.offset <= last
            or not isinstance(r.key, str) or not r.key
            or (r.value is not None and not isinstance(r.value, str))):
            raise ValueError("invalid ordered keyed records")
        last = r.offset
    return records


def compact(records, *, expire_tombstones=False):
    """Idealized complete compaction of a finite, single-partition snapshot."""
    latest = {r.key: r for r in check(records)}
    return tuple(sorted((r for r in latest.values()
                         if not expire_tombstones or r.value is not None),
                        key=lambda r: r.offset))


def project(records, initial=None):
    state = dict(initial or {})
    for r in check(records):
        if r.value is None:
            state.pop(r.key, None)
        else:
            state[r.key] = r.value
    return state


def recovery_seconds(backlog, arrival, completion):
    """Integer constant-rate estimate, rounded up; None if no drain."""
    if any(type(x) is not int or x < 0
           for x in (backlog, arrival, completion)):
        raise ValueError("nonnegative integer inputs required")
    if backlog == 0:
        return 0
    net = completion - arrival
    return (backlog + net - 1) // net if net > 0 else None
