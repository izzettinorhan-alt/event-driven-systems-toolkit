"""Deterministic ordering examples; not Kafka offset or broker APIs."""
from dataclasses import dataclass
from collections import OrderedDict

@dataclass(frozen=True)
class Event:
    key: str
    sequence: int
    payload: str

class SequenceGate:
    """Per-key dense business sequences beginning at 1.

    One local gate per key. Future and recent history are bounded. Older
    duplicates whose content cannot be verified are reported, not reapplied.
    This does not persist state or coordinate an external application effect.
    """
    def __init__(self, key: str, limit: int = 8, history: int = 8):
        if not key or type(limit) is not int or limit < 1:
            raise ValueError("Invalid key or pending limit")
        if type(history) is not int or history < 1:
            raise ValueError("Invalid history limit")
        self.key = key
        self.limit = limit
        self.history = history
        self.next_sequence = 1
        self._pending = {}
        self._recent = OrderedDict()

    def offer(self, event: Event) -> tuple[str, tuple[Event, ...]]:
        if (event.key != self.key or type(event.sequence) is not int
                or event.sequence < 1 or not isinstance(event.payload, str)):
            raise ValueError("Invalid event")
        n = event.sequence
        if n < self.next_sequence:
            if n not in self._recent:
                return "STALE_UNVERIFIED", ()
            if self._recent[n] != event:
                raise ValueError("Conflicting prior event")
            return "DUPLICATE", ()
        if n in self._pending:
            if self._pending[n] != event:
                raise ValueError("Conflicting pending event")
            return "DUPLICATE_PENDING", ()
        if n > self.next_sequence:
            if len(self._pending) >= self.limit:
                return "FULL", ()
            self._pending[n] = event
            return "GAP", ()
        released = [event]
        self.next_sequence += 1
        while self.next_sequence in self._pending:
            released.append(self._pending.pop(self.next_sequence))
            self.next_sequence += 1
        for item in released:
            self._recent[item.sequence] = item
            while len(self._recent) > self.history:
                self._recent.popitem(last=False)
        return "READY", tuple(released)

class DenseCompletion:
    """Track completion of a bounded window of dense synthetic work IDs."""
    def __init__(self, start: int, capacity: int):
        if type(start) is not int or start < 0:
            raise ValueError("Invalid starting position")
        if type(capacity) is not int or capacity < 1:
            raise ValueError("Invalid capacity")
        self._start = start
        self.next_safe = start
        self.capacity = capacity
        self._next_issue = start
        self._finished = set()

    def issue(self) -> int | None:
        if self._next_issue - self.next_safe >= self.capacity:
            return None
        n = self._next_issue
        self._next_issue += 1
        return n

    def complete(self, n: int) -> int:
        if type(n) is not int or n < self._start or n >= self._next_issue:
            raise ValueError("Unknown issued ID")
        if n < self.next_safe:
            return self.next_safe
        self._finished.add(n)
        while self.next_safe in self._finished:
            self._finished.remove(self.next_safe)
            self.next_safe += 1
        return self.next_safe
