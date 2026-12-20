"""One mandatory attempt at a time on an educational channel epoch."""
from enum import Enum


class Outcome(Enum):
    UNRESOLVED = "unresolved"
    RETURNED = "returned"
    CONFIRMED_ROUTED = "confirmed_routed"
    NACK = "nack"
    UNKNOWN = "unknown"


class Attempt:
    """Assumes mandatory publishing, return-before-confirm ordering."""
    def __init__(self, logical_id, attempt_id):
        if not logical_id or not attempt_id:
            raise ValueError("identities required")
        self.logical_id = logical_id
        self.attempt_id = attempt_id
        self.outcome = Outcome.UNRESOLVED
        self.return_observed = False
        self.closed = False

    def _check(self, attempt_id):
        if self.closed or attempt_id != self.attempt_id:
            raise ValueError("stale or mismatched observation")

    def returned(self, attempt_id):
        self._check(attempt_id)
        if self.return_observed:
            raise ValueError("duplicate return")
        self.return_observed = True

    def confirm(self, attempt_id, *, positive):
        self._check(attempt_id)
        self.outcome = (
            Outcome.RETURNED if self.return_observed else
            Outcome.CONFIRMED_ROUTED if positive else Outcome.NACK
        )
        self.closed = True
        return self.outcome

    def disconnected(self):
        if not self.closed:
            self.outcome = (
                Outcome.RETURNED if self.return_observed else Outcome.UNKNOWN
            )
            self.closed = True
        return self.outcome
