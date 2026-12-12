"""seat-service: keeps the seats of each event in Postgres and reserves them.

The state lives in the database, not in the process, so several replicas can run side by side
and never sell the same seat twice.
"""
import logging
import os
import signal
import threading
from concurrent import futures

import grpc
import grpc_observability
import psycopg
from grpc_health.v1 import health, health_pb2, health_pb2_grpc
from opentelemetry import metrics
from psycopg_pool import ConnectionPool

import ticket_pb2
import ticket_pb2_grpc

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s seat-service %(message)s")
log = logging.getLogger(__name__)

PORT = os.getenv("PORT", "50051")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://ticket:ticket@localhost:5432/seats")
SEATS_PER_EVENT = int(os.getenv("SEATS_PER_EVENT", "10"))
EVENTS = os.getenv("EVENTS", "concert,football").split(",")
SHUTDOWN_GRACE = float(os.getenv("SHUTDOWN_GRACE_SECONDS", "5"))

# business metrics of this service (request count and latency come from the gRPC OpenTelemetry plugin)
meter = metrics.get_meter("seat-service")
reservations = meter.create_counter(
    "seat.reservations", unit="{reservation}", description="Seat reservation attempts, by event and result")
releases = meter.create_counter(
    "seat.releases", unit="{release}", description="Seat releases (compensation), by event and result")


def require(context, **fields):
    """Input check: every field must be filled in, otherwise INVALID_ARGUMENT (HTTP 400 at the gateway)."""
    missing = [name for name, value in fields.items() if not value]
    if missing:
        context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"missing field(s): {', '.join(missing)}")


def setup_database(pool):
    """Create the table and the seats once. Safe when several replicas start at the same time."""
    with pool.connection() as conn:
        # only one replica at a time runs this block (lock is released at the end of the transaction)
        conn.execute("SELECT pg_advisory_xact_lock(1)")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS seats (
                event_id   TEXT NOT NULL,
                seat       TEXT NOT NULL,
                booking_id TEXT,              -- NULL = free
                PRIMARY KEY (event_id, seat)
            )
        """)
        for event in EVENTS:
            for i in range(1, SEATS_PER_EVENT + 1):
                conn.execute("INSERT INTO seats (event_id, seat) VALUES (%s, %s) ON CONFLICT DO NOTHING",
                             (event, f"A{i}"))
    log.info("database ready: events %s with %d seats each", ", ".join(EVENTS), SEATS_PER_EVENT)


class SeatService(ticket_pb2_grpc.SeatServiceServicer):
    def __init__(self, pool):
        self.pool = pool

    def _db(self, context, sql, params):
        """Run one SQL statement and return its rows. Database down -> UNAVAILABLE (booking-service retries it)."""
        try:
            with self.pool.connection(timeout=2) as conn:
                return conn.execute(sql, params).fetchall()
        except (psycopg.OperationalError, TimeoutError) as e:
            log.error("database unavailable: %s", e)
            context.abort(grpc.StatusCode.UNAVAILABLE, "database unavailable")

    def _check_event(self, context, event_id):
        if not self._db(context, "SELECT 1 FROM seats WHERE event_id = %s LIMIT 1", (event_id,)):
            context.abort(grpc.StatusCode.NOT_FOUND, f"event {event_id} not found")

    def ReserveSeat(self, request, context):
        require(context, booking_id=request.booking_id, event_id=request.event_id, seat=request.seat)
        # atomic: only takes the seat if it is free, or already held by this same booking (retry).
        # Two replicas can run this at the same time; the database makes sure only one wins.
        rows = self._db(context, """
            UPDATE seats SET booking_id = %(b)s
            WHERE event_id = %(e)s AND seat = %(s)s AND (booking_id IS NULL OR booking_id = %(b)s)
            RETURNING seat
        """, {"b": request.booking_id, "e": request.event_id, "s": request.seat})
        if rows:
            log.info("reserved seat %s/%s for booking %s", request.event_id, request.seat, request.booking_id)
            reservations.add(1, {"event": request.event_id, "result": "reserved"})
            return ticket_pb2.ReserveSeatReply(reserved=True)

        # not reserved: find out why
        self._check_event(context, request.event_id)
        if not self._db(context, "SELECT 1 FROM seats WHERE event_id = %s AND seat = %s",
                        (request.event_id, request.seat)):
            reservations.add(1, {"event": request.event_id, "result": "not_found"})
            context.abort(grpc.StatusCode.NOT_FOUND, f"seat {request.seat} not found")
        log.warning("seat %s/%s already taken", request.event_id, request.seat)
        reservations.add(1, {"event": request.event_id, "result": "taken"})
        context.abort(grpc.StatusCode.ALREADY_EXISTS, f"seat {request.seat} is already taken")

    def ReleaseSeat(self, request, context):
        require(context, booking_id=request.booking_id, event_id=request.event_id, seat=request.seat)
        self._check_event(context, request.event_id)
        # only the booking that holds the seat can release it
        rows = self._db(context, """
            UPDATE seats SET booking_id = NULL
            WHERE event_id = %s AND seat = %s AND booking_id = %s
            RETURNING seat
        """, (request.event_id, request.seat, request.booking_id))
        if rows:
            log.info("released seat %s/%s of booking %s", request.event_id, request.seat, request.booking_id)
        releases.add(1, {"event": request.event_id, "result": "released" if rows else "not_held"})
        return ticket_pb2.ReleaseSeatReply(released=bool(rows))

    def ListSeats(self, request, context):
        require(context, event_id=request.event_id)
        rows = self._db(context, """
            SELECT seat, booking_id IS NULL FROM seats
            WHERE event_id = %s
            ORDER BY length(seat), seat
        """, (request.event_id,))
        if not rows:
            context.abort(grpc.StatusCode.NOT_FOUND, f"event {request.event_id} not found")
        return ticket_pb2.ListSeatsReply(seats=[ticket_pb2.Seat(seat=s, free=free) for s, free in rows])


def main():
    # gRPC's own OpenTelemetry plugin: request count, duration and message sizes per method and status.
    # Must be registered before the server is created.
    grpc_otel = grpc_observability.OpenTelemetryPlugin(meter_provider=metrics.get_meter_provider())
    grpc_otel.register_global()

    # up to 10 connections, one per gRPC worker thread; wait until the database answers
    pool = ConnectionPool(DATABASE_URL, min_size=1, max_size=10, open=True)
    pool.wait(timeout=30)
    setup_database(pool)

    def free_seats(options):
        """Read on every metrics scrape: free seats per event, straight from the database."""
        try:
            with pool.connection(timeout=1) as conn:
                rows = conn.execute("SELECT event_id, count(*) FILTER (WHERE booking_id IS NULL) "
                                    "FROM seats GROUP BY event_id").fetchall()
        except (psycopg.OperationalError, TimeoutError):
            return []  # database down: report nothing instead of failing the scrape
        return [metrics.Observation(free, {"event": event}) for event, free in rows]

    meter.create_observable_gauge("seats.free", callbacks=[free_seats], unit="{seat}",
                                  description="Free seats per event")

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    ticket_pb2_grpc.add_SeatServiceServicer_to_server(SeatService(pool), server)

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