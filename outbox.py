"""Local SQLite transaction + single-relay demonstration; not broker."""
import json
import sqlite3
from uuid import uuid4


def connect(path):
    db = sqlite3.connect(path, isolation_level=None)
    db.executescript("""
        CREATE TABLE IF NOT EXISTS stock (
            sku TEXT PRIMARY KEY, available INTEGER NOT NULL CHECK(available>=0));
        CREATE TABLE IF NOT EXISTS commands (
            source TEXT, id TEXT, sku TEXT, qty INTEGER, outcome TEXT,
            event_id TEXT UNIQUE, PRIMARY KEY(source,id));
        CREATE TABLE IF NOT EXISTS outbox (
            sequence INTEGER PRIMARY KEY, event_id TEXT UNIQUE NOT NULL,
            payload TEXT NOT NULL, sent INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS inbox (
            source TEXT, event_id TEXT, payload TEXT,
            PRIMARY KEY(source,event_id));
        CREATE TABLE IF NOT EXISTS dispatch (
            source TEXT, event_id TEXT, payload TEXT,
            PRIMARY KEY(source,event_id));
    """)
    return db


def reserve(db, source, command_id, sku, qty, *, fail=False):
    if any(not isinstance(x, str) or not x.strip()
           for x in (source, command_id, sku)):
        raise ValueError("invalid command")
    if type(qty) is not int or not 0 < qty <= 2**63-1:
        raise ValueError("invalid quantity")
    db.execute("BEGIN IMMEDIATE")
    try:
        row = db.execute("SELECT sku,qty,outcome,event_id FROM commands "
                         "WHERE source=? AND id=?", (source,command_id)).fetchone()
        if row:
            if tuple(row[:2]) != (sku,qty):
                raise ValueError("command identity collision")
            db.commit()
            return tuple(row[2:])
        n = db.execute("UPDATE stock SET available=available-? "
                       "WHERE sku=? AND available>=?", (qty,sku,qty)).rowcount
        outcome = "RESERVED" if n else "REJECTED"
        eid = str(uuid4())
        payload = json.dumps({"source":"inventory","id":eid,"kind":"event",
                              "type":"StockReserved" if n else "StockRejected",
                              "version":1,"correlation_id":command_id,
                              "causation_id":command_id,
                              "data":{"sku":sku,"quantity":qty}},
                             sort_keys=True,separators=(",",":"))
        db.execute("INSERT INTO commands VALUES (?,?,?,?,?,?)",
                   (source,command_id,sku,qty,outcome,eid))
        db.execute("INSERT INTO outbox(event_id,payload) VALUES (?,?)",(eid,payload))
        if fail:
            raise RuntimeError("before commit")
        db.commit()
        return outcome,eid
    except BaseException:
        db.rollback()
        raise


def relay_one(db, publish, *, fail_after_confirm=False):
    """One live relay only. Callback True means specified acceptance observed."""
    if db.in_transaction:
        raise ValueError("relay must not hold transaction across publish")
    row = db.execute("SELECT event_id,payload FROM outbox WHERE sent=0 "
                     "ORDER BY sequence LIMIT 1").fetchone()
    if row is None:
        return "EMPTY"
    eid,payload = row
    if publish(eid,payload) is not True:
        return "UNRESOLVED"
    if fail_after_confirm:
        raise RuntimeError("after confirm, before marking sent")
    db.execute("UPDATE outbox SET sent=1 WHERE event_id=? AND sent=0",(eid,))
    return "MARKED"


def consume(db, payload, *, fail=False):
    """Trusted local synthetic fixture only; real adapter must validate/authenticate."""
    obj = json.loads(payload)
    source,eid = obj["source"],obj["id"]
    if source != "inventory" or not isinstance(eid,str) or not eid:
        raise ValueError("invalid identity")
    if obj["type"] not in ("StockReserved","StockRejected"):
        raise ValueError("unsupported event")
    db.execute("BEGIN IMMEDIATE")
    try:
        prior = db.execute("SELECT payload FROM inbox WHERE source=? AND event_id=?",
                           (source,eid)).fetchone()
        if prior is not None:
            if prior[0] != payload:
                raise ValueError("identity reused with different bytes")
            db.commit()
            return "DUPLICATE"
        db.execute("INSERT INTO inbox VALUES (?,?,?)",(source,eid,payload))
        if obj["type"] == "StockReserved":
            db.execute("INSERT INTO dispatch VALUES (?,?,?)",(source,eid,payload))
        if fail:
            raise RuntimeError("before consumer commit")
        db.commit()
        return "APPLIED"
    except BaseException:
        db.rollback()
        raise
