"""Explicit educational partitioning and retained offsets; not Kafka."""
from dataclasses import dataclass
from hashlib import sha256


def partition_for(key: bytes, count: int) -> int:
    if not isinstance(key, bytes) or not key:
        raise ValueError("nonempty bytes key required")
    if type(count) is not int or count < 1:
        raise ValueError("positive partition count required")
    return int.from_bytes(sha256(key).digest()[:8], "big") % count


@dataclass(frozen=True)
class Record:
    offset: int
    key: bytes
    value: bytes


class Partition:
    def __init__(self):
        self.start = 0
        self.end = 0
        self.records = []

    def append(self, key, value):
        if not isinstance(key, bytes) or not isinstance(value, bytes):
            raise ValueError("bytes required")
        r = Record(self.end, key, value)
        self.records.append(r)
        self.end += 1
        return r

    def read(self, offset):
        if type(offset) is not int or not self.start <= offset <= self.end:
            raise ValueError("offset outside retained range")
        return tuple(self.records[offset - self.start:])

    def expire_before(self, offset):
        if type(offset) is not int or not self.start <= offset <= self.end:
            raise ValueError("offset outside retained range")
        self.records = self.records[offset - self.start:]
        self.start = offset
