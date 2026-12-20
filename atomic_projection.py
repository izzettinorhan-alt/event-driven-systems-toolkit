"""Real SQLite transaction of derived records + local cursor; not Kafka EOS."""
import sqlite3


def connect(path):
    con = sqlite3.connect(path, isolation_level=None)
    con.execute("PRAGMA foreign_keys=ON")
    con.execute("""CREATE TABLE IF NOT EXISTS cursor_state (
        stream TEXT PRIMARY KEY, next_offset INTEGER NOT NULL)""")
    con.execute("""CREATE TABLE IF NOT EXISTS derived (
        stream TEXT NOT NULL, source_offset INTEGER NOT NULL,
        value TEXT NOT NULL, PRIMARY KEY(stream, source_offset),
        FOREIGN KEY(stream) REFERENCES cursor_state(stream))""")
    return con


def initialize(con, stream, start):
    if not stream or type(start) is not int or start < 0:
        raise ValueError("invalid stream or start")
    con.execute("INSERT INTO cursor_state VALUES (?,?)", (stream, start))


def apply(con, stream, expected, records, next_position, *, fail=False):
    """Caller supplies complete ordered source range [expected,next_position)."""
    records = tuple(records)
    offsets = tuple(x for x, _ in records)
    if (type(expected) is not int or type(next_position) is not int
        or expected < 0 or next_position < expected
        or any(type(x) is not int or not expected <= x < next_position
               or not isinstance(v, str) for x, v in records)
        or tuple(sorted(set(offsets))) != offsets):
        raise ValueError("invalid range")
    con.execute("BEGIN IMMEDIATE")
    try:
        row = con.execute("SELECT next_offset FROM cursor_state WHERE stream=?",
                          (stream,)).fetchone()
        if row != (expected,):
            raise ValueError("stale or missing cursor")
        con.executemany("INSERT INTO derived VALUES (?,?,?)",
                        ((stream, x, v) for x, v in records))
        if fail:
            raise RuntimeError("injected before checkpoint")
        con.execute("UPDATE cursor_state SET next_offset=? WHERE stream=?",
                    (next_position, stream))
        con.commit()
    except BaseException:
        con.rollback()
        raise
