"""Local serial rehearsal using three independent SQLite files.

No HTTP server, broker, authentication, distributed fencing, or shipments.
All calls assume one trusted coordinator and one worker/relay.
"""
import hashlib
import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path
import outbox
from contracts import decode


@contextmanager
def transaction(db):
    db.execute("BEGIN IMMEDIATE")
    try:
        yield
        db.commit()
    except BaseException:
        db.rollback()
        raise


def validate(raw):
    # Chapter 2 decoder intentionally recognizes only StockReserved.
    # Validate rejected outcomes with the same shape, keeping original bytes.
    message = json.loads(raw)
    if isinstance(message, dict) and message.get("type") == "StockRejected":
        # First reject duplicate keys and invalid constants through strict
        # parsing. Never operate on the rewritten serialization as identity.
        def pairs(items):
            result = {}
            for key, val in items:
                if key in result:
                    raise ValueError("duplicate field")
                result[key] = val
            return result
        message = json.loads(raw, object_pairs_hook=pairs)
        message["type"] = "StockReserved"
        parsed = decode(json.dumps(message, allow_nan=False))
    else:
        parsed = decode(raw)
    if parsed.kind != "event" or parsed.source != "inventory":
        raise ValueError("unexpected source or event kind")
    return parsed


class Rehearsal:
    def __init__(self, root):
        root = Path(root)
        root.mkdir(parents=True, exist_ok=True)
        self.source = outbox.connect(root / "source.db")
        self.target = outbox.connect(root / "target.db")
        self.transport = sqlite3.connect(root / "transport.db",
                                         isolation_level=None)
        self.transport.executescript("""
        CREATE TABLE IF NOT EXISTS deliveries (
            ticket INTEGER PRIMARY KEY, payload TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'ready'
                CHECK(status IN ('ready','done','quarantined')));
        CREATE TABLE IF NOT EXISTS cases (
            ticket INTEGER PRIMARY KEY, digest TEXT NOT NULL,
            reason TEXT NOT NULL, replay_ticket INTEGER,
            operator TEXT);
        """)

    def close(self):
        self.source.close()
        self.target.close()
        self.transport.close()

    def seed(self, sku, quantity):
        if type(quantity) is not int or quantity < 0:
            raise ValueError("invalid stock")
        self.source.execute("INSERT INTO stock VALUES (?,?)", (sku, quantity))

    def submit(self, command_id, sku, quantity, *, fail=False):
        return outbox.reserve(self.source, "orders", command_id,
                              sku, quantity, fail=fail)

    def publish_raw(self, payload):
        if type(payload) is not str:
            raise ValueError("text fixture required")
        return self.transport.execute(
            "INSERT INTO deliveries(payload) VALUES (?)", (payload,)).lastrowid

    def relay(self, *, lose_reply=False, fail_after_confirm=False):
        def accept(_identity, raw):
            self.publish_raw(raw)
            return not lose_reply
        return outbox.relay_one(self.source, accept,
                               fail_after_confirm=fail_after_confirm)

    def _quarantine(self, ticket, raw, reason):
        digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
        with transaction(self.transport):
            self.transport.execute("INSERT INTO cases(ticket,digest,reason) "
                                   "VALUES (?,?,?)", (ticket, digest, reason))
            self.transport.execute("UPDATE deliveries SET status='quarantined' "
                                   "WHERE ticket=?", (ticket,))
        return "QUARANTINED"

    def work(self, *, unavailable_skus=(), fail_before_effect=False,
             fail_after_effect=False):
        row = self.transport.execute(
            "SELECT ticket,payload FROM deliveries WHERE status='ready' "
            "ORDER BY ticket LIMIT 1").fetchone()
        if row is None:
            return "EMPTY"
        ticket, raw = row
        try:
            parsed = validate(raw)
        except (ValueError, TypeError, KeyError):
            return self._quarantine(ticket, raw, "invalid-contract")
        if parsed.sku in unavailable_skus:
            return self._quarantine(ticket, raw, "handler-unavailable")
        try:
            status = outbox.consume(self.target, raw, fail=fail_before_effect)
        except ValueError:
            return self._quarantine(ticket, raw, "identity-conflict")
        if fail_after_effect:
            raise RuntimeError("after effect, before progress")
        self.transport.execute("UPDATE deliveries SET status='done' "
                               "WHERE ticket=?", (ticket,))
        return status

    def redrive(self, ticket, digest, operator):
        # One approved requeue per case; no authenticated operator here.
        if not isinstance(operator, str) or not operator.strip():
            raise ValueError("operator label required")
        with transaction(self.transport):
            row = self.transport.execute(
                "SELECT c.digest,c.reason,c.replay_ticket,d.payload "
                "FROM cases c JOIN deliveries d ON d.ticket=c.ticket "
                "WHERE c.ticket=?", (ticket,)).fetchone()
            if not row:
                raise ValueError("unknown case")
            actual, reason, replay, raw = row
            if digest != actual or hashlib.sha256(raw.encode()).hexdigest() != actual:
                raise ValueError("digest mismatch")
            if reason != "handler-unavailable" or replay is not None:
                raise ValueError("not eligible for replay")
            new = self.publish_raw(raw)
            self.transport.execute("UPDATE cases SET replay_ticket=?,operator=? "
                                   "WHERE ticket=?", (new, operator, ticket))
            return new

    def view(self):
        """Rebuild a small outcome summary from authoritative receiver inbox."""
        counts = {"StockReserved": 0, "StockRejected": 0}
        for raw, in self.target.execute("SELECT payload FROM inbox"):
            obj = json.loads(raw)
            counts[obj["type"]] += 1
        counts["dispatch_intents"] = self.target.execute(
            "SELECT count(*) FROM dispatch").fetchone()[0]
        return counts

    def evidence(self):
        expected = dict(self.source.execute("SELECT event_id,payload FROM outbox"))
        observed = dict(self.target.execute(
            "SELECT event_id,payload FROM inbox WHERE source='inventory'"))
        return {
            "missing": sorted(expected.keys() - observed.keys()),
            "unexpected": sorted(observed.keys() - expected.keys()),
            "changed": sorted(k for k in expected.keys() & observed.keys()
                              if expected[k] != observed[k]),
            "unsent": self.source.execute(
                "SELECT count(*) FROM outbox WHERE sent=0").fetchone()[0],
            "ready": self.transport.execute(
                "SELECT count(*) FROM deliveries WHERE status='ready'").fetchone()[0],
            "cases": self.transport.execute("SELECT count(*) FROM cases").fetchone()[0],
        }
