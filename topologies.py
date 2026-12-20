"""Deterministic, single-process transport models, not broker implementations."""
from collections import deque
from dataclasses import dataclass

@dataclass(frozen=True)
class Delivery:
    token: int
    message: str

class WorkQueue:
    def __init__(self):
        self._ready = deque()
        self._inflight = {}
        self._next = 0

    def publish(self, message: str) -> None:
        self._ready.append(message)

    def receive(self, worker: str) -> Delivery | None:
        if not self._ready:
            return None
        value = self._ready.popleft()
        self._next += 1
        self._inflight[self._next] = (worker, value)
        return Delivery(self._next, value)

    def acknowledge(self, worker: str, token: int) -> None:
        owner, _ = self._inflight[token]
        if owner != worker:
            raise PermissionError("Delivery owned by another worker")
        del self._inflight[token]

    def disconnect(self, worker: str) -> None:
        for token, (owner, message) in list(self._inflight.items()):
            if owner == worker:
                self._ready.append(message)
                del self._inflight[token]

class Fanout:
    def __init__(self):
        self._subscriptions = {}

    def subscribe(self, name: str) -> WorkQueue:
        if name not in self._subscriptions:
            self._subscriptions[name] = WorkQueue()
        return self._subscriptions[name]

    def publish(self, message: str) -> None:
        for queue in self._subscriptions.values():
            queue.publish(message)

class RetainedLog:
    """One partition; positions are next offsets. No expiry or persistence."""
    def __init__(self):
        self._records = []
        self._committed = {}
        self._positions = {}

    def append(self, message: str) -> int:
        self._records.append(message)
        return len(self._records) - 1

    def open(self, group: str, start: str = "earliest") -> None:
        if start not in ("earliest", "latest"):
            raise ValueError("Unknown start policy")
        self._positions[group] = self._committed.get(
            group, 0 if start == "earliest" else len(self._records)
        )

    def read(self, group: str) -> tuple[int, str] | None:
        offset = self._positions[group]
        if offset == len(self._records):
            return None
        self._positions[group] = offset + 1
        return offset, self._records[offset]

    def commit(self, group: str) -> None:
        self._committed[group] = self._positions[group]

    def seek(self, group: str, offset: int) -> None:
        if group not in self._positions:
            raise KeyError(group)
        if type(offset) is not int or not 0 <= offset <= len(self._records):
            raise ValueError("Invalid offset")
        self._positions[group] = offset
