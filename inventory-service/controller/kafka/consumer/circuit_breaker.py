"""
A hand-rolled circuit breaker (no library).

States:
  CLOSED     -> calls flow normally; consecutive failures are counted.
  OPEN       -> the dependency is considered down; calls are refused (fail fast)
                for `reset_timeout` seconds.
  HALF_OPEN  -> after the cooldown, ONE trial call is allowed. Success closes the
                breaker; failure re-opens it.

In this service the "call" is the DB-dependent processing of one message. When
the breaker is OPEN the consumer pauses instead of dead-lettering healthy
messages — that's the whole point.
"""
import time


class CircuitBreaker:
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"

    def __init__(self, failure_threshold: int, reset_timeout: float):
        self.failure_threshold = failure_threshold
        self.reset_timeout = reset_timeout
        self._failures = 0
        self._state = self.CLOSED
        self._opened_at = 0.0

    @property
    def state(self) -> str:
        # Lazily flip OPEN -> HALF_OPEN once the cooldown has elapsed.
        if self._state == self.OPEN and (
            time.monotonic() - self._opened_at
        ) >= self.reset_timeout:
            self._state = self.HALF_OPEN
        return self._state

    @property
    def failures(self) -> int:
        return self._failures

    def allow(self) -> bool:
        """True if a call may proceed (CLOSED, or a single HALF_OPEN probe)."""
        return self.state != self.OPEN

    def record_success(self) -> None:
        self._failures = 0
        self._state = self.CLOSED

    def record_failure(self) -> None:
        self._failures += 1
        # A failure while probing, or too many in a row, (re)opens the breaker.
        if self._state == self.HALF_OPEN or self._failures >= self.failure_threshold:
            self._state = self.OPEN
            self._opened_at = time.monotonic()

    def seconds_until_half_open(self) -> float:
        if self._state != self.OPEN:
            return 0.0
        return max(0.0, self.reset_timeout - (time.monotonic() - self._opened_at))
