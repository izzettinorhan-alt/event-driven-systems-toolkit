"""Deterministic retry planner; no wall clock, network or scheduler."""
from dataclasses import dataclass
from enum import Enum


class Failure(Enum):
    TRANSIENT = "transient"
    UNKNOWN_EFFECT = "unknown_effect"
    PERMANENT = "permanent"


@dataclass(frozen=True)
class Retry:
    delay_ms: int
    timeout_ms: int


@dataclass(frozen=True)
class Policy:
    max_attempts: int
    base_ms: int
    cap_ms: int
    attempt_ms: int

    def __post_init__(self):
        if (any(type(x) is not int or x <= 0 for x in
                (self.max_attempts,self.base_ms,self.cap_ms,self.attempt_ms))
            or self.max_attempts > 64 or self.base_ms > self.cap_ms):
            raise ValueError("invalid bounded policy")

    def plan(self, *, attempts, remaining_ms, failure, safe_replay, rng):
        """Attempts includes the failed attempt; deadline budget supplied by caller."""
        if (type(attempts) is not int or not 1 <= attempts <= self.max_attempts
            or type(remaining_ms) is not int or remaining_ms < 0
            or not isinstance(failure,Failure) or type(safe_replay) is not bool):
            raise ValueError("invalid observation")
        if (attempts >= self.max_attempts or remaining_ms < self.attempt_ms
            or failure is Failure.PERMANENT
            or (failure is Failure.UNKNOWN_EFFECT and not safe_replay)):
            return None
        ceiling=min(self.cap_ms,self.base_ms*2**(attempts-1))
        delay=rng.randrange(ceiling+1)
        if delay+self.attempt_ms > remaining_ms:
            return None
        return Retry(delay,self.attempt_ms)
