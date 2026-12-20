"""Local authorization and retention model; no identity authentication."""
import sqlite3


class Policy:
    def __init__(self, grants):
        # Each tuple: trusted principal, tenant, action, resource.
        self._grants = frozenset(grants)

    def require(self, principal, tenant, action, resource):
        if (principal, tenant, action, resource) not in self._grants:
            raise PermissionError("operation not granted")


class TenantStore:
    def __init__(self, connection: sqlite3.Connection, policy: Policy):
        self.db = connection
        self.policy = policy
        self.db.execute("""
        CREATE TABLE IF NOT EXISTS retained_events (
          tenant TEXT NOT NULL, source TEXT NOT NULL, event_id TEXT NOT NULL,
          payload BLOB NOT NULL, expires_at INTEGER NOT NULL,
          hold INTEGER NOT NULL CHECK (hold IN (0,1)),
          PRIMARY KEY (tenant, source, event_id)
        )""")

    def put(self, principal, tenant, source, event_id, payload, expires_at,
            *, hold=False):
        self.policy.require(principal, tenant, "write", source)
        if not all(isinstance(x, str) and x
                   for x in (tenant, source, event_id)):
            raise ValueError("nonempty identifiers required")
        if type(payload) is not bytes or type(expires_at) is not int:
            raise ValueError("bytes payload and integer expiry required")
        if type(hold) is not bool:
            raise ValueError("boolean hold required")
        with self.db:
            row = self.db.execute(
                "SELECT payload, expires_at, hold FROM retained_events "
                "WHERE tenant=? AND source=? AND event_id=?",
                (tenant, source, event_id),
            ).fetchone()
            if row is not None:
                if row != (payload, expires_at, int(hold)):
                    raise ValueError("identity conflict")
                return False
            self.db.execute("INSERT INTO retained_events VALUES (?,?,?,?,?,?)",
                            (tenant, source, event_id, payload, expires_at,
                             int(hold)))
        return True

    def read(self, principal, tenant, source, event_id):
        self.policy.require(principal, tenant, "read", source)
        return self.db.execute(
            "SELECT payload FROM retained_events "
            "WHERE tenant=? AND source=? AND event_id=?",
            (tenant, source, event_id),
        ).fetchone()

    def purge(self, principal, tenant, source, cutoff):
        self.policy.require(principal, tenant, "purge", source)
        if type(cutoff) is not int:
            raise ValueError("integer cutoff required")
        with self.db:
            return self.db.execute(
                "DELETE FROM retained_events WHERE tenant=? AND source=? "
                "AND expires_at < ? AND hold=0",
                (tenant, source, cutoff),
            ).rowcount
