"""In-memory queue/log experiment: no broker or performance claims."""
from collections import deque
from dataclasses import dataclass


@dataclass(frozen=True)
class Job:
    identity: str
    units: int

    def __post_init__(self):
        if not isinstance(self.identity, str) or not self.identity:
            raise ValueError("identity required")
        if type(self.units) is not int or self.units <= 0:
            raise ValueError("positive integer units required")


class Effect:
    def __init__(self):
        self.seen = {}
        self.units = 0

    def apply(self, job):
        if job.identity in self.seen:
            if self.seen[job.identity] != job.units:
                raise ValueError("identity conflict")
            return False
        self.seen[job.identity] = job.units
        self.units += job.units
        return True


class WorkQueue:
    def __init__(self, jobs):
        self._pending = deque(jobs)
        self._inflight = {}
        self._next = 0

    def receive(self):
        if not self._pending:
            return None
        token = self._next
        self._next += 1
        job = self._pending.popleft()
        self._inflight[token] = job
        return token, job

    def ack(self, token):
        del self._inflight[token]

    def lose(self, token):
        self._pending.appendleft(self._inflight.pop(token))


class RetainedLog:
    def __init__(self, jobs):
        self._jobs = tuple(jobs)
        self._progress = {}

    def receive(self, group):
        offset = self._progress.get(group, 0)
        if offset == len(self._jobs):
            return None
        return offset, self._jobs[offset]

    def commit(self, group, offset):
        if (type(offset) is not int or
                offset != self._progress.get(group, 0) or
                offset >= len(self._jobs)):
            raise ValueError("expected next delivered offset")
        self._progress[group] = offset + 1
