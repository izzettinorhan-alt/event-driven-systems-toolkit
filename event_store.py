"""Restricted SQLite event-sourced inventory aggregate, no broker publication."""
import sqlite3
from uuid import uuid4


def connect(path):
    db=sqlite3.connect(path,isolation_level=None)
    db.execute("""CREATE TABLE IF NOT EXISTS events(
        stream TEXT NOT NULL, revision INTEGER NOT NULL,
        event_id TEXT NOT NULL UNIQUE, kind TEXT NOT NULL,
        quantity INTEGER NOT NULL CHECK(quantity>0),
        PRIMARY KEY(stream,revision))""")
    return db


def load(db, stream):
    balance=0
    revision=0
    for rev,kind,qty in db.execute(
        "SELECT revision,kind,quantity FROM events WHERE stream=? ORDER BY revision",
        (stream,)):
        if rev != revision+1 or type(qty) is not int or qty <= 0:
            raise ValueError("invalid stream")
        if kind == "StockAdded":
            balance += qty
        elif kind == "StockReserved":
            balance -= qty
        else:
            raise ValueError("unknown event")
        if balance < 0:
            raise ValueError("invalid historical balance")
        revision=rev
    return revision,balance


def execute(db, stream, expected, kind, qty, *, fail=False):
    """Single command, expected revision checked with append in same transaction."""
    if (not isinstance(stream,str) or not stream.strip()
        or type(expected) is not int or expected < 0
        or type(qty) is not int or not 0 < qty <= 2**63-1
        or kind not in ("StockAdded","StockReserved")):
        raise ValueError("invalid command")
    db.execute("BEGIN IMMEDIATE")
    try:
        revision,balance=load(db,stream)
        if revision != expected:
            raise ValueError("revision conflict")
        if kind == "StockReserved" and balance < qty:
            raise ValueError("insufficient stock")
        eid=str(uuid4())
        db.execute("INSERT INTO events VALUES (?,?,?,?,?)",
                   (stream,revision+1,eid,kind,qty))
        if fail:
            raise RuntimeError("before commit")
        db.commit()
        return revision+1,eid
    except BaseException:
        db.rollback()
        raise
