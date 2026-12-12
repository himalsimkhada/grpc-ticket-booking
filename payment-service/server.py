"""payment-service: charges bookings, stored in Postgres. Can be made slow or broken at runtime for the failure demo.

Charging is idempotent: the booking_id is the key, so a retry from booking-service never charges twice,
even if the retry lands on another replica.
"""
import logging
import os
import random
import signal
import threading
import time
import uuid
from concurrent import futures

import grpc
import grpc_observability
import psycopg
from grpc_health.v1 import health, health_pb2, health_pb2_grpc
from opentelemetry import metrics
from psycopg_pool import ConnectionPool

import ticket_pb2
import ticket_pb2_grpc

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s payment-service %(message)s")
log = logging.getLogger(__name__)

PORT = os.getenv("PORT", "50053")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://ticket:ticket@localhost:5432/payments")
SHUTDOWN_GRACE = float(os.getenv("SHUTDOWN_GRACE_SECONDS", "5"))
MODES = ("normal", "slow", "down", "flaky")

# business metrics of this service (request count and latency come from the gRPC OpenTelemetry plugin)
meter = metrics.get_meter("payment-service")
charges = meter.create_counter(
    "payment.charges", unit="{charge}", description="Charge attempts, by result and demo mode")


def require(context, **fields):
    """Input check: every field must be filled in, otherwise INVALID_ARGUMENT (HTTP 400 at the gateway)."""
    missing = [name for name, value in fields.items() if not value]
    if missing:
        context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"missing field(s): {', '.join(missing)}")


def setup_database(pool):
    """Create the tables once. Safe when several replicas start at the same time."""
    with pool.connection() as conn:
        conn.execute("SELECT pg_advisory_xact_lock(1)")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS payments (
                booking_id   TEXT PRIMARY KEY,   -- one payment per booking: the idempotency key
                payment_id   TEXT NOT NULL,
                amount_cents BIGINT NOT NULL,
                created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
            )
        """)
        # the demo switch, shared by all replicas (exactly one row)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS demo_mode (
                id            INT PRIMARY KEY CHECK (id = 1),
                mode          TEXT NOT NULL,
                delay_seconds DOUBLE PRECISION NOT NULL,
                fail_rate     DOUBLE PRECISION NOT NULL
            )
        """)
        conn.execute("INSERT INTO demo_mode VALUES (1, %s, %s, %s) ON CONFLICT DO NOTHING",
                     (os.getenv("MODE", "normal"), float(os.getenv("DELAY_SECONDS", "3")),
                      float(os.getenv("FAIL_RATE", "0.5"))))
    log.info("database ready")


class PaymentService(ticket_pb2_grpc.PaymentServiceServicer):
    def __init__(self, pool):
        self.pool = pool

    def _db(self, context, sql, params=()):
        """Run one SQL statement and return its rows. Database down -> UNAVAILABLE (booking-service retries it)."""
        try:
            with self.pool.connection(timeout=2) as conn:
                return conn.execute(sql, params).fetchall()
        except (psycopg.OperationalError, TimeoutError) as e:
            log.error("database unavailable: %s", e)
            context.abort(grpc.StatusCode.UNAVAILABLE, "database unavailable")

    def Charge(self, request, context):
        require(context, booking_id=request.booking_id)
        if request.amount_cents <= 0:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "amount_cents must be positive")
        mode, delay, fail_rate = self._db(context, "SELECT mode, delay_seconds, fail_rate FROM demo_mode")[0]

        # demo failures
        if mode == "down":
            log.error("charge for booking %s refused: mode=down", request.booking_id)
            charges.add(1, {"result": "refused", "mode": mode})
            context.abort(grpc.StatusCode.UNAVAILABLE, "payment-service is down (demo mode)")
        if mode == "flaky" and random.random() < fail_rate:
            log.error("charge for booking %s failed: mode=flaky", request.booking_id)
            charges.add(1, {"result": "failed", "mode": mode})
            context.abort(grpc.StatusCode.UNAVAILABLE, "payment-service failed randomly (demo mode)")
        if mode == "slow":
            log.warning("charge for booking %s: slow mode, sleeping %ss", request.booking_id, delay)
            time.sleep(delay)
            if not context.is_active():
                # the caller already gave up (deadline exceeded), so don't charge
                log.warning("charge for booking %s cancelled: caller deadline passed", request.booking_id)
                charges.add(1, {"result": "cancelled", "mode": mode})
                return ticket_pb2.ChargeReply()

        # idempotent: insert only if this booking has no payment yet, otherwise return the existing one
        rows = self._db(context, """
            INSERT INTO payments (booking_id, payment_id, amount_cents) VALUES (%s, %s, %s)
            ON CONFLICT (booking_id) DO NOTHING
            RETURNING payment_id
        """, (request.booking_id, str(uuid.uuid4()), request.amount_cents))
        if rows:
            payment_id = rows[0][0]
            log.info("charged %s cents for booking %s, payment %s",
                     request.amount_cents, request.booking_id, payment_id)
            charges.add(1, {"result": "charged", "mode": mode})
        else:
            payment_id = self._db(context, "SELECT payment_id FROM payments WHERE booking_id = %s",
                                  (request.booking_id,))[0][0]
            log.info("booking %s already charged as %s (retry)", request.booking_id, payment_id)
            charges.add(1, {"result": "already_charged", "mode": mode})
        return ticket_pb2.ChargeReply(payment_id=payment_id)

    def SetMode(self, request, context):
        if request.mode not in MODES:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"mode must be one of {', '.join(MODES)}")
        # 0 means "keep the current value"
        mode, delay, fail_rate = self._db(context, """
            UPDATE demo_mode SET mode = %s,
                delay_seconds = CASE WHEN %s > 0 THEN %s ELSE delay_seconds END,
                fail_rate     = CASE WHEN %s > 0 THEN %s ELSE fail_rate END
            WHERE id = 1
            RETURNING mode, delay_seconds, fail_rate
        """, (request.mode, request.delay_seconds, request.delay_seconds, request.fail_rate, request.fail_rate))[0]
        log.warning("mode set to %s (delay=%ss, fail_rate=%s)", mode, delay, fail_rate)
        return ticket_pb2.SetModeReply(mode=mode, delay_seconds=delay, fail_rate=fail_rate)


def main():
    # gRPC's own OpenTelemetry plugin: request count, duration and message sizes per method and status.
    # Must be registered before the server is created.
    grpc_otel = grpc_observability.OpenTelemetryPlugin(meter_provider=metrics.get_meter_provider())
    grpc_otel.register_global()

    # up to 10 connections, one per gRPC worker thread; wait until the database answers
    pool = ConnectionPool(DATABASE_URL, min_size=1, max_size=10, open=True)
    pool.wait(timeout=30)
    setup_database(pool)

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    ticket_pb2_grpc.add_PaymentServiceServicer_to_server(PaymentService(pool), server)

    # standard gRPC health service, asked by the Docker healthcheck (common/healthcheck.py)
    health_servicer = health.HealthServicer()
    health_pb2_grpc.add_HealthServicer_to_server(health_servicer, server)

    server.add_insecure_port(f"[::]:{PORT}")
    server.start()
    health_servicer.set("", health_pb2.HealthCheckResponse.SERVING)
    log.info("listening on port %s", PORT)

    # graceful shutdown: on docker stop (SIGTERM) or Ctrl+C (SIGINT), report NOT_SERVING,
    # stop taking new requests and give running ones up to SHUTDOWN_GRACE seconds to finish
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    stop.wait()
    log.info("shutting down, waiting up to %ss for running requests", SHUTDOWN_GRACE)
    health_servicer.enter_graceful_shutdown()
    server.stop(grace=SHUTDOWN_GRACE).wait()
    pool.close()
    grpc_otel.deregister_global()  # stops the plugin's background thread, otherwise the process never exits
    log.info("stopped")


if __name__ == "__main__":
    main()