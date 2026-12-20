"""Restricted channel-epoch accounting model, not AMQP."""
from dataclasses import dataclass


@dataclass(frozen=True)
class Delivery:
    epoch: str
    tag: int
    logical_id: str
    consumer: str


class Channel:
    def __init__(self, epoch, prefetch):
        if not epoch or type(prefetch) is not int or prefetch < 1:
            raise ValueError("finite positive credit and epoch required")
        self.epoch = epoch
        self.prefetch = prefetch
        self.next_tag = 1
        self.pending = {}
        self.closed = False

    def deliver(self, consumer, logical_id):
        if self.closed or not consumer or not logical_id:
            raise ValueError("invalid channel or identity")
        if sum(d.consumer == consumer for d in self.pending.values()) >= self.prefetch:
            return None
        d = Delivery(self.epoch, self.next_tag, logical_id, consumer)
        self.next_tag += 1
        self.pending[d.tag] = d
        return d

    def settle(self, delivery, committed, *, multiple=False):
        """Require a durable outcome for every delivery selected by ack."""
        if self.closed or self.pending.get(delivery.tag) != delivery:
            raise ValueError("unknown or stale delivery")
        selected = (
            [d for tag, d in self.pending.items() if tag <= delivery.tag]
            if multiple else [delivery]
        )
        if not all(d in committed for d in selected):
            raise ValueError("uncommitted delivery in ack range")
        for d in selected:
            del self.pending[d.tag]
        return tuple(selected)

    def close(self):
        unresolved = tuple(self.pending.values())
        self.pending.clear()
        self.closed = True
        return unresolved
