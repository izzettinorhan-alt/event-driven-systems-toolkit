"""Deterministic failure-window experiment; no distributed durability implied."""
from dataclasses import dataclass
from enum import Enum

class Policy(Enum):
    SETTLE_FIRST = "settle-first"
    APPLY_FIRST = "apply-first"
    APPLY_ONCE = "apply-once"

class Failure(Enum):
    NONE = "none"
    AFTER_SETTLEMENT = "after-settlement"
    AFTER_EFFECT = "after-effect"

@dataclass(frozen=True)
class Evidence:
    deliveries: int
    effects: int
    settled: bool

def experiment(policy: Policy, failure: Failure) -> Evidence:
    """One request; at most one interruption and one recovery attempt.

    The modeled transport retries unsettled work; effects and settlement
    survive the simulated interruption. APPLY_ONCE models an atomic inbox.
    """
    if not isinstance(policy, Policy) or not isinstance(failure, Failure):
        raise ValueError("Use a known policy and failure point")
    settled = False
    effects = 0
    inbox = False
    deliveries = 0
    for attempt in range(2):
        if settled:
            break
        deliveries += 1
        injected = failure if attempt == 0 else Failure.NONE
        if policy is Policy.SETTLE_FIRST:
            settled = True
            if injected is Failure.AFTER_SETTLEMENT:
                continue
        if policy is not Policy.APPLY_ONCE or not inbox:
            effects += 1
            if policy is Policy.APPLY_ONCE:
                inbox = True
        if injected is Failure.AFTER_EFFECT:
            continue
        if policy is not Policy.SETTLE_FIRST:
            settled = True
            if injected is Failure.AFTER_SETTLEMENT:
                continue
    return Evidence(deliveries, effects, settled)

@dataclass(frozen=True)
class Publication:
    attempts: int
    accepted_copies: int
    confirmed: bool

def publish_with_lost_reply(*, accepted_before_loss: bool,
                            deduplicate: bool) -> Publication:
    """Both branches retry once with the same logical identity.

    Deduplication is an assumed atomic broker capability in this model,
    not a claim about any client, session, or broker configuration.
    """
    accepted = int(accepted_before_loss)
    if not (deduplicate and accepted):
        accepted += 1
    return Publication(2, accepted, True)
