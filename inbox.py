"""A deliberately small SQLite experiment: inventory update plus duplicate tracking."""
import sqlite3

def initialize(db: sqlite3.Connection) -> None:
    db.executescript("""
    CREATE TABLE IF NOT EXISTS inventory (
        sku TEXT PRIMARY KEY, available INTEGER NOT NULL CHECK (available >= 0));
    CREATE TABLE IF NOT EXISTS inbox (
        event_id TEXT PRIMARY KEY, sku TEXT NOT NULL, quantity INTEGER NOT NULL);
    """)

def reserve(db: sqlite3.Connection, event_id: str, sku: str, quantity: int,
            *, fail_before_commit: bool = False) -> bool:
    if not event_id or not sku or type(quantity) is not int or quantity <= 0:
        raise ValueError("Invalid message")
    # Caller must supply a connection outside a transaction.
    if db.in_transaction:
        raise RuntimeError("Transaction already active")
    db.execute("BEGIN IMMEDIATE")
    try:
        previous = db.execute(
            "SELECT sku, quantity FROM inbox WHERE event_id=?", (event_id,)
        ).fetchone()
        if previous is not None:
            if previous != (sku, quantity):
                raise ValueError("Event identity reused with different payload")
            db.commit()
            return False
        updated = db.execute(
            "UPDATE inventory SET available=available-? "
            "WHERE sku=? AND available>=?", (quantity, sku, quantity)
        )
        if updated.rowcount != 1:
            raise ValueError("Unknown SKU or insufficient stock")
        db.execute("INSERT INTO inbox VALUES (?, ?, ?)", (event_id, sku, quantity))
        if fail_before_commit:
            raise RuntimeError("Injected failure before commit")
        db.commit()
        return True
    except BaseException:
        db.rollback()
        raise
