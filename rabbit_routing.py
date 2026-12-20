"""Small teaching model, not RabbitMQ or an AMQP implementation."""
from functools import lru_cache


def topic_matches(pattern: str, key: str) -> bool:
    # The lab accepts nonempty, dot-separated words only.
    p, k = pattern.split("."), key.split(".")
    if not all(p) or not all(k) or any(x in ("*", "#") for x in k):
        raise ValueError("use nonempty literal routing-key words")

    @lru_cache(None)
    def match(i, j):
        if i == len(p):
            return j == len(k)
        if p[i] == "#":
            return match(i + 1, j) or (
                j < len(k) and match(i, j + 1)
            )
        return (
            j < len(k)
            and (p[i] == "*" or p[i] == k[j])
            and match(i + 1, j + 1)
        )
    return match(0, 0)


class Exchange:
    def __init__(self, kind):
        if kind not in ("direct", "topic", "fanout"):
            raise ValueError("unsupported exchange")
        self.kind = kind
        self.bindings = set()

    def bind(self, queue, pattern):
        self.bindings.add((queue, pattern))

    def routes(self, key):
        return {
            q for q, p in self.bindings
            if self.kind == "fanout"
            or (self.kind == "direct" and key == p)
            or (self.kind == "topic" and topic_matches(p, key))
        }
