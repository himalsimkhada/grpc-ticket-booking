"""booking-service: creates bookings. Reserves a seat (seat-service), then charges it (payment-service).

Every call to another service goes through resilience.call(): deadline, retry with backoff, circuit breaker.
If the payment fails, the seat is released again (compensation), so no seat stays blocked.
Calls are spread over all replicas of seat-service and payment-service (gRPC round_robin).
Bookings are stored in Postgres with their status, so any replica can answer GetBooking.
"""
import logging
import os
import signal
import threading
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
from resilience import CircuitBreaker, CircuitOpenError, NoTimeLeftError, call

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s booking-service %(message)s")
log = logging.getLogger(__name__)

PORT = os.getenv("PORT", "50052")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://ticket:ticket@localhost:5432/bookings")
SEAT_ADDR = os.getenv("SEAT_ADDR", "localhost:50051")
PAYMENT_ADDR = os.getenv("PAYMENT_ADDR", "localhost:50053")
SEAT_DEADLINE = float(os.getenv("SEAT_DEADLINE_SECONDS", "1"))
PAYMENT_DEADLINE = float(os.getenv("PAYMENT_DEADLINE_SECONDS", "1"))
MAX_ATTEMPTS = int(os.getenv("RETRY_MAX_ATTEMPTS", "3"))
BASE_DELAY = float(os.getenv("RETRY_BASE_DELAY_SECONDS", "0.2"))
CB_THRESHOLD = int(os.getenv("CB_FAILURE_THRESHOLD", "3"))
CB_OPEN_SECONDS = float(os.getenv("CB_OPEN_SECONDS", "10"))
PRICE_CENTS = int(os.getenv("PRICE_CENTS", "4999"))
SHUTDOWN_GRACE = float(os.getenv("SHUTDOWN_GRACE_SECONDS", "5"))

# business metrics of this service (request count and latency come from the gRPC OpenTelemetry plugin)
meter = metrics.get_meter("booking-service")
bookings_counter = meter.create_counter(
    "booking.bookings", unit="{booking}", description="Booking attempts, by result")


def require(context, **fields):
    """Input check: every field must be filled in, otherwise INVALID_ARGUMENT (HTTP 400 at the gateway)."""
    missing = [name for name, value in fields.items() if not value]
    if missing:
        context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"missing field(s): {', '.join(missing)}")


def channel(addr):
    """A channel that spreads calls over all replicas behind a name.

    dns:/// asks Docker's DNS for all IPs of the service, round_robin rotates the calls over them.
    (gRPC's default would connect to one IP and send everything there.)
    """
    target = addr if ":///" in addr or addr.startswith("ipv4:") else f"dns:///{addr}"
    return grpc.insecure_channel(target, options=[("grpc.lb_policy_name", "round_robin")])


def setup_database(pool):
    """Create the table once. Safe when several replicas start at the same time."""
    with pool.connection() as conn:
        conn.execute("SELECT pg_advisory_xact_lock(1)")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS bookings (
                booking_id TEXT PRIMARY KEY,
                event_id   TEXT NOT NULL,
                seat       TEXT NOT NULL,
                customer   TEXT NOT NULL,
                status     TEXT NOT NULL,      -- PENDING, CONFIRMED, FAILED
                payment_id TEXT,
                reason     TEXT,               -- why it failed
                created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
            )
        """)
    log.info("database ready")


class BookingService(ticket_pb2_grpc.BookingServiceServicer):
    def __init__(self, pool):
        self.pool = pool
        self.seat = ticket_pb2_grpc.SeatServiceStub(channel(SEAT_ADDR))
        self.payment = ticket_pb2_grpc.PaymentServiceStub(channel(PAYMENT_ADDR))
        # one circuit breaker per downstream service
        self.seat_breaker = CircuitBreaker("seat-service", CB_THRESHOLD, CB_OPEN_SECONDS)
        self.payment_breaker = CircuitBreaker("payment-service", CB_THRESHOLD, CB_OPEN_SECONDS)

    def _db(self, context, sql, params=()):
        """Run one SQL statement and return its rows. Database down -> UNAVAILABLE."""
        try:
            with self.pool.connection(timeout=2) as conn:
                cur = conn.execute(sql, params)
                return cur.fetchall() if cur.description else []
        except (psycopg.OperationalError, TimeoutError) as e:
            log.error("database unavailable: %s", e)
            context.abort(grpc.StatusCode.UNAVAILABLE, "database unavailable")

    def _call(self, fn, request, breaker, deadline, context, label):
        return call(fn, request, breaker=breaker, context=context, label=label,
                    deadline=deadline, max_attempts=MAX_ATTEMPTS, base_delay=BASE_DELAY)

    def _fail(self, context, booking_id, code, msg):
        """Mark the booking as FAILED and end the call with the error."""
        log.error("booking %s failed: %s", booking_id, msg)
        self._db(context, "UPDATE bookings SET status = 'FAILED', reason = %s, updated_at = now() "
                          "WHERE booking_id = %s", (msg, booking_id))
        bookings_counter.add(1, {"result": "failed", "code": code.name})
        context.abort(code, msg)

    @staticmethod
    def _error(e, service):
        """Turn what went wrong into a gRPC status code and a message."""
        if isinstance(e, CircuitOpenError):
            return grpc.StatusCode.UNAVAILABLE, f"{e}, try again later"
        if isinstance(e, NoTimeLeftError):
            return grpc.StatusCode.DEADLINE_EXCEEDED, str(e)
        return e.code(), f"{service}: {e.details()}"

    def CreateBooking(self, request, context):
        require(context, event_id=request.event_id, seat=request.seat, customer=request.customer)
        booking_id = str(uuid.uuid4())
        log.info("booking %s: event=%s seat=%s customer=%s",
                 booking_id, request.event_id, request.seat, request.customer)
        self._db(context, "INSERT INTO bookings (booking_id, event_id, seat, customer, status) "
                          "VALUES (%s, %s, %s, %s, 'PENDING')",
                 (booking_id, request.event_id, request.seat, request.customer))

        # 1. reserve the seat
        try:
            self._call(self.seat.ReserveSeat,
                       ticket_pb2.ReserveSeatRequest(booking_id=booking_id, event_id=request.event_id,
                                                     seat=request.seat),
                       self.seat_breaker, SEAT_DEADLINE, context, f"booking {booking_id} reserve seat")
        except (CircuitOpenError, NoTimeLeftError, grpc.RpcError) as e:
            self._fail(context, booking_id, *self._error(e, "seat-service"))

        # 2. charge it
        try:
            reply = self._call(self.payment.Charge,
                               ticket_pb2.ChargeRequest(booking_id=booking_id, amount_cents=PRICE_CENTS),
                               self.payment_breaker, PAYMENT_DEADLINE, context, f"booking {booking_id} payment")
        except (CircuitOpenError, NoTimeLeftError, grpc.RpcError) as e:
            code, msg = self._error(e, "payment-service")
            self._release_seat(booking_id, request)  # compensation: undo step 1
            self._fail(context, booking_id, code, msg)

        self._db(context, "UPDATE bookings SET status = 'CONFIRMED', payment_id = %s, updated_at = now() "
                          "WHERE booking_id = %s", (reply.payment_id, booking_id))
        bookings_counter.add(1, {"result": "confirmed", "code": "OK"})
        log.info("booking %s confirmed, payment %s", booking_id, reply.payment_id)
        return ticket_pb2.Booking(booking_id=booking_id, event_id=request.event_id, seat=request.seat,
                                  customer=request.customer, status="CONFIRMED", payment_id=reply.payment_id)

    def _release_seat(self, booking_id, request):
        """Compensation: undo the seat reservation when the payment failed."""
        try:
            self.seat.ReleaseSeat(
                ticket_pb2.ReleaseSeatRequest(booking_id=booking_id, event_id=request.event_id, seat=request.seat),
                timeout=SEAT_DEADLINE,
            )
            log.info("booking %s: seat %s released again", booking_id, request.seat)
        except grpc.RpcError as e:
            log.error("booking %s: could not release seat %s: %s", booking_id, request.seat, e.code().name)

    def GetBooking(self, request, context):
        require(context, booking_id=request.booking_id)
        rows = self._db(context, "SELECT booking_id, event_id, seat, customer, status, coalesce(payment_id, '') "
                                 "FROM bookings WHERE booking_id = %s", (request.booking_id,))
        if not rows:
            context.abort(grpc.StatusCode.NOT_FOUND, f"booking {request.booking_id} not found")
        b, e, s, c, st, p = rows[0]
        return ticket_pb2.Booking(booking_id=b, event_id=e, seat=s, customer=c, status=st, payment_id=p)

    def GetResilienceStatus(self, request, context):
        breakers = []
        for b in (self.seat_breaker, self.payment_breaker):
            target, state, failures = b.status()
            breakers.append(ticket_pb2.BreakerStatus(target=target, state=state, consecutive_failures=failures))
        return ticket_pb2.ResilienceStatus(breakers=breakers)


def main():
    # gRPC's own OpenTelemetry plugin: server metrics, and client metrics per attempt (every retry is an attempt).
    # Must be registered before the server and the channels are created.
    grpc_otel = grpc_observability.OpenTelemetryPlugin(meter_provider=metrics.get_meter_provider())
    grpc_otel.register_global()

    # up to 10 connections, one per gRPC worker thread; wait until the database answers
    pool = ConnectionPool(DATABASE_URL, min_size=1, max_size=10, open=True)
    pool.wait(timeout=30)
    setup_database(pool)

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    ticket_pb2_grpc.add_BookingServiceServicer_to_server(BookingService(pool), server)

    # standard gRPC health service, asked by the Docker healthcheck (common/healthcheck.py)
    health_servicer = health.HealthServicer()
    health_pb2_grpc.add_HealthServicer_to_server(health_servicer, server)

    server.add_insecure_port(f"[::]:{PORT}")
    server.start()
    health_servicer.set("", health_pb2.HealthCheckResponse.SERVING)
    log.info("listening on port %s; seat-service %s, payment-service %s; deadlines %ss/%ss; "
             "retries %d; breaker %d failures, open %ss",
             PORT, SEAT_ADDR, PAYMENT_ADDR, SEAT_DEADLINE, PAYMENT_DEADLINE,
             MAX_ATTEMPTS, CB_THRESHOLD, CB_OPEN_SECONDS)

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