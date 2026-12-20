"""A local file-backed SQLite example: scoped identity and terminal result."""
import sqlite3
from dataclasses import dataclass
from typing import Callable

@dataclass(frozen=True)
class Result:
    state: str
    repeated: bool

def initialize(db: sqlite3.Connection) -> None:
    db.executescript("""
        CREATE TABLE IF NOT EXISTS stock (
            sku TEXT PRIMARY KEY,
            available INTEGER NOT NULL CHECK(available >= 0)
        );
        CREATE TABLE IF NOT EXISTS processed (
            source TEXT NOT NULL,
            message_id TEXT NOT NULL,
            sku TEXT NOT NULL,
            quantity INTEGER NOT NULL CHECK(quantity > 0),
            outcome TEXT NOT NULL CHECK(outcome IN ('RESERVED','REJECTED')),
            PRIMARY KEY(source, message_id)
        );
    """)

def reserve(db: sqlite3.Connection, source: str, message_id: str,
            sku: str, quantity: int, *,
            before_commit: Callable[[], None] | None = None) -> Result:
    """One version-1 ReserveStock contract only. Caller authenticates source.

    A rejected reservation is terminal for this identity. A new business
    attempt after restocking needs a new authorized command identity.
    before_commit is a teaching fault-injection hook.
    """
    if any(not isinstance(s, str) or not s.strip()
           for s in (source, message_id, sku)):
        raise ValueError("Invalid identity or SKU")
    if type(quantity) is not int or not 0 < quantity <= 2**63 - 1:
        raise ValueError("Invalid quantity")
    if db.in_transaction:
        raise RuntimeError("Caller already has an active transaction")
    db.execute("BEGIN IMMEDIATE")
    try:
        row = db.execute(
            "SELECT sku, quantity, outcome FROM processed "
            "WHERE source=? AND message_id=?", (source, message_id)
        ).fetchone()
        if row is not None:
            if tuple(row[:2]) != (sku, quantity):
                raise ValueError("Identity reused for different intent")
            db.commit()
            return Result(row[2], True)
        changed = db.execute(
            "UPDATE stock SET available=available-? "
            "WHERE sku=? AND available>=?", (quantity, sku, quantity)
        ).rowcount
        outcome = "RESERVED" if changed == 1 else "REJECTED"
        db.execute("INSERT INTO processed VALUES (?,?,?,?,?)",
                   (source, message_id, sku, quantity, outcome))
        if before_commit is not None:
            before_commit()
        db.commit()
        return Result(outcome, False)
    except BaseException:
        db.rollback()
        raise

def apply_message(db: sqlite3.Connection, message, trusted_source: str) -> Result:
    """Connect the v1 decoder's command contract to the scoped inbox.

    Only call after authenticating and authorizing the sender. The gate
    checks the claimed source and type, not actual network credentials.
    """
    from contracts import require_reservation_command
    require_reservation_command(message, trusted_source)
    if type(message.version) is not int or message.version != 1:
        raise ValueError("Unsupported version")
    return reserve(db, message.source, message.id, message.sku, message.quantity)
