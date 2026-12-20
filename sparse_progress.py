"""One partition, ordered fetch evidence, local epoch; not Kafka API."""
from dataclasses import dataclass


@dataclass(frozen=True)
class Work:
    epoch: str
    offset: int


class Progress:
    def __init__(self, epoch, start, capacity):
        if not epoch or type(start) is not int or start < 0:
            raise ValueError("epoch and nonnegative start required")
        if type(capacity) is not int or capacity < 1:
            raise ValueError("positive capacity required")
        self.epoch = epoch
        self.frontier = start
        self.capacity = capacity
        self.pending = {}
        self.active = True

    def register(self, offsets, next_position):
        """Caller certifies complete ordered fetch from current frontier."""
        xs = tuple(offsets)
        if not self.active or type(next_position) is not int:
            raise ValueError("inactive or invalid position")
        if next_position < self.frontier or any(
            type(x) is not int or not self.frontier <= x < next_position
            for x in xs
        ) or tuple(sorted(set(xs))) != xs:
            raise ValueError("invalid ordered fetch evidence")
        if len(self.pending) + len(xs) > self.capacity:
            raise ValueError("capacity exceeded")
        work = tuple(Work(self.epoch, x) for x in xs)
        self.pending.update((w, False) for w in work)
        self.frontier = next_position
        return work

    def complete(self, work):
        if not self.active or work not in self.pending:
            raise ValueError("unknown or revoked work")
        self.pending[work] = True
        while self.pending and next(iter(self.pending.values())):
            del self.pending[next(iter(self.pending))]
        return self.safe_position

    @property
    def safe_position(self):
        if not self.active:
            raise ValueError("assignment revoked")
        return next(iter(self.pending)).offset if self.pending else self.frontier

    def revoke(self):
        self.active = False
