"""Durable local orchestrator teaching fixture, no external service calls."""
import sqlite3

# An outcome is valid only for its expected participant and command.
TRANSITIONS={
    ("WAIT_STOCK","inventory","RESERVE","RESERVED"):("WAIT_CARRIER","BOOK"),
    ("WAIT_STOCK","inventory","RESERVE","REJECTED"):("FAILED",None),
    ("WAIT_CARRIER","carrier","BOOK","BOOKED"):("COMPLETE",None),
    ("WAIT_CARRIER","carrier","BOOK","REJECTED"):("WAIT_RELEASE","RELEASE"),
    ("WAIT_RELEASE","inventory","RELEASE","RELEASED"):("COMPENSATED",None),
    ("WAIT_RELEASE","inventory","RELEASE","REJECTED"):("RECONCILE",None),
}


def connect(path):
    db=sqlite3.connect(path,isolation_level=None)
    db.executescript("""
      CREATE TABLE IF NOT EXISTS saga (
        id TEXT PRIMARY KEY, sku TEXT, quantity INTEGER,
        state TEXT, overdue INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS command (
        saga_id TEXT, step TEXT, command_id TEXT UNIQUE,
        PRIMARY KEY(saga_id,step));
      CREATE TABLE IF NOT EXISTS outcome (
        participant TEXT, event_id TEXT, saga_id TEXT,
        command_id TEXT, result TEXT, PRIMARY KEY(participant,event_id));
    """)
    return db


def enqueue(db,sid,step):
    cid=sid+":"+step
    db.execute("INSERT INTO command VALUES (?,?,?)",(sid,step,cid))


def start(db,sid,sku,qty):
    if any(not isinstance(x,str) or not x.strip() for x in (sid,sku)):
        raise ValueError("invalid identity")
    if type(qty) is not int or not 0<qty<=2**63-1:
        raise ValueError("invalid quantity")
    db.execute("BEGIN IMMEDIATE")
    try:
        row=db.execute("SELECT sku,quantity,state FROM saga WHERE id=?",(sid,)).fetchone()
        if row is not None:
            if row[:2]!=(sku,qty):
                raise ValueError("conflicting saga identity")
            result=row[2]
        else:
            db.execute("INSERT INTO saga VALUES (?,?,?,'WAIT_STOCK',0)",(sid,sku,qty))
            enqueue(db,sid,"RESERVE")
            result="WAIT_STOCK"
        db.commit()
        return result
    except BaseException:
        db.rollback()
        raise


def overdue(db,sid):
    db.execute("UPDATE saga SET overdue=1 WHERE id=? AND state IN "
               "('WAIT_STOCK','WAIT_CARRIER','WAIT_RELEASE')",(sid,))


def observe(db,sid,participant,event_id,command_id,result,*,fail=False):
    """Caller authenticates participant and validates fixture before calling."""
    if any(not isinstance(x,str) or not x.strip()
           for x in (sid,participant,event_id,command_id,result)):
        raise ValueError("invalid outcome")
    db.execute("BEGIN IMMEDIATE")
    try:
        prior=db.execute("SELECT saga_id,command_id,result FROM outcome "
                         "WHERE participant=? AND event_id=?",
                         (participant,event_id)).fetchone()
        state=db.execute("SELECT state FROM saga WHERE id=?",(sid,)).fetchone()
        if state is None:
            raise ValueError("unknown saga")
        if prior is not None:
            if prior!=(sid,command_id,result):
                raise ValueError("conflicting outcome identity")
            db.commit()
            return state[0]
        step=db.execute("SELECT step FROM command WHERE saga_id=? AND command_id=?",
                        (sid,command_id)).fetchone()
        key=(state[0],participant,step[0] if step else "",result)
        if key not in TRANSITIONS:
            raise ValueError("unexpected or conflicting outcome")
        nxt,action=TRANSITIONS[key]
        db.execute("INSERT INTO outcome VALUES (?,?,?,?,?)",
                   (participant,event_id,sid,command_id,result))
        db.execute("UPDATE saga SET state=?,overdue=0 WHERE id=?",(nxt,sid))
        if action:
            enqueue(db,sid,action)
        if fail:
            raise RuntimeError("before saga commit")
        db.commit()
        return nxt
    except BaseException:
        db.rollback()
        raise
