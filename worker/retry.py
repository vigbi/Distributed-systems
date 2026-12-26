"""Retry policy (Day 4): what to retry, how long to wait, when to give up.

Retry transient failures (429, 5xx, timeouts, connection errors).
Never retry permanent ones (other 4xx: the same request fails every time).
Wait = exponential backoff, capped, with optional full jitter (AWS 2015).
"""
import random
from dataclasses import dataclass

RETRY, FATAL, OK = "retry", "fatal", "ok"


def classify(status: int | None) -> str:
    """status=None means no HTTP response (timeout / connection error)."""
    if status is None:
        return RETRY
    if 200 <= status < 300:
        return OK
    if status == 429 or status >= 500:
        return RETRY
    return FATAL


@dataclass
class Policy:
    base: float = 0.5        # s, window for the first retry
    cap: float = 20.0        # s, max window
    max_attempts: int = 6
    jitter: str = "full"     # "full" | "none"

    def backoff(self, attempt: int) -> float:
        """Delay after failed attempt number `attempt` (1-based)."""
        window = min(self.cap, self.base * 2 ** (attempt - 1))
        return random.uniform(0, window) if self.jitter == "full" else window

    def next_step(self, status: int | None, attempt: int) -> tuple[str, float]:
        """-> (OK|RETRY|FATAL, delay). RETRY becomes FATAL once attempts are used up."""
        kind = classify(status)
        if kind == RETRY and attempt >= self.max_attempts:
            return FATAL, 0.0
        return kind, (self.backoff(attempt) if kind == RETRY else 0.0)
