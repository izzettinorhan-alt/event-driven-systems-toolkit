"""Bounded, deterministic local admission/credit model; no broker or clock."""
from collections import deque
from dataclasses import dataclass

@dataclass(frozen=True)
class Item:
    token: int
    payload: bytes

class CreditQueue:
    """Count and payload-byte budget includes pending and in-flight items.

    Payload bytes omit transport, metadata, Python object and storage overhead.
    This model is not thread-safe or persistent.
    """
    def __init__(self, max_items: int, max_bytes: int, credit: int):
        if any(type(n) is not int or n < 1
               for n in (max_items, max_bytes, credit)):
            raise ValueError("Limits must be positive integers")
        self.max_items = max_items
        self.max_bytes = max_bytes
        self.credit = credit
        self._pending = deque()
        self._inflight = {}
        self._next = 0
        self.bytes_used = 0

    @property
    def outstanding(self) -> int:
        return len(self._pending) + len(self._inflight)

    def offer(self, payload: bytes) -> int | None:
        if not isinstance(payload, bytes) or not payload:
            raise ValueError("Require nonempty immutable payload")
        if (self.outstanding >= self.max_items
                or self.bytes_used + len(payload) > self.max_bytes):
            return None
        self._next += 1
        self._pending.append(Item(self._next, payload))
        self.bytes_used += len(payload)
        return self._next

    def receive(self) -> Item | None:
        if len(self._inflight) >= self.credit or not self._pending:
            return None
        item = self._pending.popleft()
        self._inflight[item.token] = item
        return item

    def acknowledge(self, token: int) -> None:
        self.bytes_used -= len(self._inflight.pop(token).payload)

    def retry(self, token: int) -> None:
        self._pending.append(self._inflight.pop(token))

def backlog_step(backlog: int, arrivals: int, capacity: int) -> int:
    """Fluid/count approximation for one interval; no queue-overflow policy."""
    if any(type(n) is not int or n < 0
           for n in (backlog, arrivals, capacity)):
        raise ValueError("Nonnegative integer counts required")
    return max(0, backlog + arrivals - capacity)
