"""SQLite shadow projection over the Chapter 21 immutable event store."""
import sqlite3


def connect(path):
    db=sqlite3.connect(path,isolation_level=None)
    db.executescript("""
        CREATE TABLE IF NOT EXISTS view_state (
            stream TEXT PRIMARY KEY, revision INTEGER NOT NULL,
            available INTEGER NOT NULL CHECK(available>=0));
        CREATE TABLE IF NOT EXISTS applied (
            stream TEXT, revision INTEGER, event_id TEXT UNIQUE,
            kind TEXT, quantity INTEGER, PRIMARY KEY(stream,revision));
    """)
    return db


def apply(db, stream, rows, *, fail=False):
    """One stream's ordered immutable suffix; commit effects and evidence together."""
    rows=tuple(rows)
    db.execute("BEGIN IMMEDIATE")
    try:
        state=db.execute("SELECT revision,available FROM view_state WHERE stream=?",
                         (stream,)).fetchone()
        rev,balance=state or (0,0)
        for n,eid,kind,qty in rows:
            if (type(n) is not int or n <= 0 or not isinstance(eid,str)
                or not eid or type(qty) is not int or qty <= 0
                or kind not in ("StockAdded","StockReserved")):
                raise ValueError("invalid event")
            if n <= rev:
                prior=db.execute("SELECT event_id,kind,quantity FROM applied "
                                 "WHERE stream=? AND revision=?",(stream,n)).fetchone()
                if prior != (eid,kind,qty):
                    raise ValueError("conflicting replay")
                continue
            if n != rev+1:
                raise ValueError("revision gap")
            balance += qty if kind=="StockAdded" else -qty
            if not 0 <= balance <= 2**63-1:
                raise ValueError("invalid projected balance")
            db.execute("INSERT INTO applied VALUES (?,?,?,?,?)",(stream,n,eid,kind,qty))
            rev=n
        db.execute("INSERT INTO view_state VALUES (?,?,?) "
                   "ON CONFLICT(stream) DO UPDATE SET revision=excluded.revision,"
                   "available=excluded.available",(stream,rev,balance))
        if fail:
            raise RuntimeError("injected before projection commit")
        db.commit()
        return rev,balance
    except BaseException:
        db.rollback()
        raise


def catch_up(source, target, stream, *, through=None):
    """Read one immutable stream prefix in a single source SELECT."""
    query="SELECT revision,event_id,kind,quantity FROM events WHERE stream=?"
    args=[stream]
    if through is not None:
        query+=" AND revision<=?"
        args.append(through)
    rows=source.execute(query+" ORDER BY revision",args).fetchall()
    return apply(target,stream,rows)
