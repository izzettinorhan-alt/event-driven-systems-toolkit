"""Static ISR acknowledgment teaching model, not broker or protocol."""
from enum import Enum


class Outcome(Enum):
    NO_SERVER_EVIDENCE = "no_server_evidence"
    LEADER_ONLY = "leader_only"
    ALL_ISR = "all_isr"
    BELOW_MINIMUM = "below_minimum"
    UNKNOWN = "unknown"


def classify(acks, leader, isr, minimum, observed):
    """Fixed ISR snapshot, ELR excluded; observed are modeled replica writes."""
    if acks not in ("0", "1", "all"):
        raise ValueError("unsupported acks")
    if type(minimum) is not int or minimum < 1:
        raise ValueError("minimum must be positive")
    isr, observed = set(isr), set(observed)
    if not leader or leader not in isr or not observed <= isr:
        raise ValueError("invalid replica snapshot")
    if acks == "0":
        return Outcome.NO_SERVER_EVIDENCE
    if acks == "1":
        return Outcome.LEADER_ONLY if leader in observed else Outcome.UNKNOWN
    if len(isr) < minimum:
        return Outcome.BELOW_MINIMUM
    if isr <= observed:
        return Outcome.ALL_ISR
    return Outcome.UNKNOWN


def valid_idempotent_settings(acks, retries, in_flight):
    return (
        acks == "all"
        and type(retries) is int and retries > 0
        and type(in_flight) is int and 1 <= in_flight <= 5
    )
