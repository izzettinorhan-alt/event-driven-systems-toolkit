"""Local operation-state model. Does not implement durable storage or a broker."""
from dataclasses import dataclass, replace
from enum import Enum

class State(str, Enum):
    PENDING = "PENDING"
    RESERVED = "RESERVED"
    REJECTED = "REJECTED"

@dataclass(frozen=True)
class Operation:
    identity: str
    sku: str
    quantity: int
    state: State = State.PENDING
    overdue: bool = False
    outcome_id: str | None = None
    outcome_reason: str | None = None

class Workflow:
    def __init__(self):
        self._operations = {}

    def submit(self, identity: str, sku: str, quantity: int) -> Operation:
        if (not isinstance(identity, str) or not identity.strip()
                or not isinstance(sku, str) or not sku.strip()
                or type(quantity) is not int or quantity <= 0):
            raise ValueError("Invalid request")
        previous = self._operations.get(identity)
        if previous:
            if (previous.sku, previous.quantity) != (sku, quantity):
                raise ValueError("Conflicting request")
            return previous
        op = Operation(identity, sku, quantity)
        self._operations[identity] = op
        return op

    def mark_overdue(self, identity: str) -> Operation:
        op = self._operations[identity]
        if op.state is State.PENDING:
            op = replace(op, overdue=True)
            self._operations[identity] = op
        return op

    def record_outcome(self, identity: str, outcome_id: str,
                       state: State, *, trusted_source: str,
                       reason: str | None = None) -> Operation:
        if trusted_source != "inventory-service":
            raise PermissionError("Unauthorized outcome source")
        if (not isinstance(outcome_id, str) or not outcome_id.strip()
                or not isinstance(state, State)
                or state not in (State.RESERVED, State.REJECTED)):
            raise ValueError("Invalid outcome")
        if state is State.REJECTED and (
            not isinstance(reason, str) or not reason.strip()
        ):
            raise ValueError("Rejection requires reason")
        if state is State.RESERVED and reason is not None:
            raise ValueError("Reservation must not have rejection reason")
        op = self._operations[identity]
        if op.state is not State.PENDING:
            if (op.outcome_id, op.state, op.outcome_reason) != (
                outcome_id, state, reason
            ):
                raise ValueError("Conflicting terminal outcome")
            return op
        op = replace(op, state=state, outcome_id=outcome_id,
                     outcome_reason=reason)
        self._operations[identity] = op
        return op
