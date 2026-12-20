"""Single-process migration reconciliation model, NOT a distributed fence."""
from dataclasses import dataclass
from hashlib import sha256


@dataclass(frozen=True)
class Record:
    identity: str
    payload: bytes


def inventory(records):
    result = {}
    for r in records:
        if not isinstance(r.identity, str) or not r.identity:
            raise ValueError("invalid identity")
        if type(r.payload) is not bytes:
            raise ValueError("payload must be bytes")
        digest = sha256(r.payload).hexdigest()
        if r.identity in result and result[r.identity] != digest:
            raise ValueError("conflicting identity within inventory")
        result[r.identity] = digest
    return result


@dataclass(frozen=True)
class Difference:
    missing: tuple
    unexpected: tuple
    changed: tuple

    @property
    def clean(self):
        return not (self.missing or self.unexpected or self.changed)


def reconcile(expected, observed):
    a, b = inventory(expected), inventory(observed)
    return Difference(tuple(sorted(a.keys() - b.keys())),
                      tuple(sorted(b.keys() - a.keys())),
                      tuple(sorted(k for k in a.keys() & b.keys()
                                   if a[k] != b[k])))


class Cutover:
    """An explicit local state machine; external quiescence is an input."""
    def __init__(self):
        self.owner = "old"
        self.epoch = 0

    def switch(self, *, expected_epoch, source_quiescent, difference):
        if type(expected_epoch) is not int or expected_epoch != self.epoch:
            raise ValueError("stale epoch")
        if source_quiescent is not True or not difference.clean:
            raise ValueError("cutover prerequisites not met")
        self.owner = "new" if self.owner == "old" else "old"
        self.epoch += 1

    def permits(self, owner, epoch):
        return owner == self.owner and epoch == self.epoch
