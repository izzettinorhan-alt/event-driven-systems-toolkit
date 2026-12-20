"""Durable local quarantine and bounded single-relay redrive teaching model."""
import hashlib
import sqlite3


def connect(path):
    db=sqlite3.connect(path,isolation_level=None)
    db.execute("""CREATE TABLE IF NOT EXISTS quarantine(
        source TEXT NOT NULL, event_id TEXT NOT NULL, payload BLOB NOT NULL,
        digest TEXT NOT NULL, reason TEXT NOT NULL,
        approved_by TEXT, destination TEXT, attempts INTEGER NOT NULL DEFAULT 0,
        max_attempts INTEGER, confirmed INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY(source,event_id))""")
    return db


def quarantine(db,source,eid,payload,reason):
    if any(not isinstance(x,str) or not x.strip() for x in (source,eid,reason)):
        raise ValueError("identity and reason required")
    if not isinstance(payload,bytes) or not payload:
        raise ValueError("nonempty raw bytes required")
    digest=hashlib.sha256(payload).hexdigest()
    db.execute("BEGIN IMMEDIATE")
    try:
        row=db.execute("SELECT payload,digest FROM quarantine WHERE source=? AND event_id=?",
                       (source,eid)).fetchone()
        if row is None:
            db.execute("INSERT INTO quarantine(source,event_id,payload,digest,reason) "
                       "VALUES (?,?,?,?,?)",(source,eid,payload,digest,reason))
        elif row!=(payload,digest):
            raise ValueError("identity collision")
        db.commit()
        return digest
    except BaseException:
        db.rollback()
        raise


def approve(db,source,eid,digest,operator,destination,max_attempts):
    """Trusted operator boundary only; authentication and allowlist external."""
    if (any(not isinstance(x,str) or not x.strip() for x in (operator,destination))
        or type(max_attempts) is not int or not 1 <= max_attempts <= 64):
        raise ValueError("invalid approval")
    n=db.execute("UPDATE quarantine SET approved_by=?,destination=?,max_attempts=? "
                 "WHERE source=? AND event_id=? AND digest=? AND approved_by IS NULL",
                 (operator,destination,max_attempts,source,eid,digest)).rowcount
    if n!=1:
        raise ValueError("missing, mismatched or already approved case")


def attempt(db,source,eid,publish,*,fail_after_confirm=False):
    """Single relay. True callback result represents verified destination acceptance."""
    db.execute("BEGIN IMMEDIATE")
    try:
        row=db.execute("SELECT payload,digest,destination,attempts,max_attempts,confirmed "
                       "FROM quarantine WHERE source=? AND event_id=?",(source,eid)).fetchone()
        if row is None:
            raise ValueError("unknown case")
        payload,digest,dest,n,limit,confirmed=row
        if confirmed:
            db.commit()
            return "CONFIRMED"
        if not dest or limit is None:
            db.commit()
            return "UNAPPROVED"
        if n>=limit:
            db.commit()
            return "EXHAUSTED"
        if hashlib.sha256(payload).hexdigest()!=digest:
            raise ValueError("payload integrity failure")
        db.execute("UPDATE quarantine SET attempts=attempts+1 "
                   "WHERE source=? AND event_id=?",(source,eid))
        db.commit()
    except BaseException:
        db.rollback()
        raise
    if publish(dest,source,eid,payload) is not True:
        return "UNRESOLVED"
    if fail_after_confirm:
        raise RuntimeError("after acceptance before local marker")
    db.execute("UPDATE quarantine SET confirmed=1 WHERE source=? AND event_id=?",
               (source,eid))
    return "CONFIRMED"
