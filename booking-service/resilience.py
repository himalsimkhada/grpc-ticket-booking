"""The three patterns at the core of this project: deadline, retry with backoff, circuit breaker.

Written by hand (no library) so every line can be explained.
"""
import logging
import random
import threading
import time

import grpc
from opentelemetry import metrics

log = logging.getLogger(__name__)

# Errors that may go away on a second try. Business errors (seat taken, not found, ...) are never retried.
RETRYABLE = {grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED}

# metrics: how often we retry, and what the circuit breakers do
meter = metrics.get_meter("resilience")
retries = meter.create_counter(
    "resilience.retries", unit="{retry}", description="Retries after a failed attempt, by target and error")
transitions = meter.create_counter(
    "resilience.circuit.transitions", unit="{transition}", description="Circuit breaker state changes")
fail_fast = meter.create_counter(
    "resilience.circuit.rejected", unit="{call}", description="Calls rejected without trying because the circuit was open")

STATE_VALUE = {"CLOSED": 0, "HALF_OPEN": 1, "OPEN": 2}


class CircuitOpenError(Exception):
    pass


class NoTimeLeftError(Exception):
    """Our own caller's deadline has (almost) passed, so there is no point in calling anyone."""


class CircuitBreaker:
    """CLOSED -> (N failures in a row) -> OPEN -> (wait) -> HALF_OPEN -> one test call -> CLOSED or OPEN."""

    all = []  # every breaker, for the state gauge

    def __init__(self, target, failure_threshold=3, open_seconds=10):
        self.target = target
        self.failure_threshold = failure_threshold
        self.open_seconds = open_seconds
        self.lock = threading.Lock()
        self.state = "CLOSED"
        self.failures = 0
        self.opened_at = 0.0
        self.trial_running = False
        CircuitBreaker.all.append(self)

    def _set(self, state):
        if state != self.state:
            log.warning("circuit %s: %s -> %s", self.target, self.state, state)
            transitions.add(1, {"target": self.target, "from": self.state, "to": state})
            self.state = state

    def allow(self):
        """May a call go through right now?"""
        with self.lock:
            if self.state == "OPEN" and time.monotonic() - self.opened_at >= self.open_seconds:
                self._set("HALF_OPEN")
            if self.state == "CLOSED":
                return True
            if self.state == "HALF_OPEN" and not self.trial_running:
                self.trial_running = True  # let exactly one test call through
                return True
            return False

    def record_success(self):
        with self.lock:
            self.failures = 0
            self.trial_running = False
            self._set("CLOSED")

    def record_failure(self):
        with self.lock:
            self.failures += 1
            self.trial_running = False
            if self.state == "HALF_OPEN" or self.failures >= self.failure_threshold:
                self.opened_at = time.monotonic()
                self._set("OPEN")

    def status(self):
        with self.lock:
            state = self.state
            if state == "OPEN" and time.monotonic() - self.opened_at >= self.open_seconds:
                state = "HALF_OPEN"  # the next call will be the test call
            return self.target, state, self.failures


def _breaker_states(options):
    return [metrics.Observation(STATE_VALUE[state], {"target": target})
            for target, state, _ in (b.status() for b in CircuitBreaker.all)]


meter.create_observable_gauge("resilience.circuit.state", callbacks=[_breaker_states], unit="{state}",
                              description="Circuit breaker state: 0 closed, 1 half-open, 2 open")


def call(fn, request, *, breaker, context, label, deadline, max_attempts=3, base_delay=0.2):
    """Call a gRPC method with a deadline per attempt, retry with backoff, behind a circuit breaker.

    context: the incoming call's context. Its remaining time caps everything we do (deadline propagation).
    """
    for attempt in range(1, max_attempts + 1):
        if not breaker.allow():
            log.error("%s: circuit OPEN, failing fast without calling", label)
            fail_fast.add(1, {"target": breaker.target})
            raise CircuitOpenError(f"circuit for {breaker.target} is OPEN")

        # deadline: never wait longer than our own caller still waits for us
        remaining = context.time_remaining()
        timeout = deadline if remaining is None else min(deadline, remaining - 0.05)
        if timeout <= 0:
            raise NoTimeLeftError(f"{label}: caller deadline passed")

        try:
            result = fn(request, timeout=timeout)
            breaker.record_success()
            if attempt > 1:
                log.info("%s: succeeded on attempt %d", label, attempt)
            return result
        except grpc.RpcError as e:
            if e.code() not in RETRYABLE:
                breaker.record_success()  # the service answered: it is healthy, the request was the problem
                raise  # business error: no retry
            breaker.record_failure()
            log.warning("%s: attempt %d/%d failed with %s", label, attempt, max_attempts, e.code().name)
            if attempt == max_attempts:
                raise
            # exponential backoff with jitter: 0.2s, 0.4s, 0.8s ... plus a random part
            sleep = base_delay * 2 ** (attempt - 1) * random.uniform(0.5, 1.5)
            remaining = context.time_remaining()
            if remaining is not None and sleep >= remaining:
                log.warning("%s: no time left for another attempt", label)
                raise
            retries.add(1, {"target": breaker.target, "error": e.code().name})
            log.info("%s: retrying in %.2fs", label, sleep)
            time.sleep(sleep)