"""seat-service: keeps the seats of each event in memory and reserves them."""
import logging
import os
import signal
import threading
from concurrent import futures

import grpc
from grpc_health.v1 import health, health_pb2, health_pb2_grpc

import ticket_pb2
import ticket_pb2_grpc

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s seat-service %(message)s")
log = logging.getLogger(__name__)

PORT = os.getenv("PORT", "50051")
SEATS_PER_EVENT = int(os.getenv("SEATS_PER_EVENT", "10"))
EVENTS = os.getenv("EVENTS", "concert,football").split(",")
SHUTDOWN_GRACE = float(os.getenv("SHUTDOWN_GRACE_SECONDS", "5"))


def require(context, **fields):
    """Input check: every field must be filled in, otherwise INVALID_ARGUMENT (HTTP 400 at the gateway)."""
    missing = [name for name, value in fields.items() if not value]
    if missing:
        context.abort(grpc.StatusCode.INVALID_ARGUMENT, f"missing field(s): {', '.join(missing)}")


class SeatService(ticket_pb2_grpc.SeatServiceServicer):
    def __init__(self):
        self.lock = threading.Lock()
        # event_id -> {seat: booking_id or None}
        self.seats = {e: {f"A{i}": None for i in range(1, SEATS_PER_EVENT + 1)} for e in EVENTS}

    def _event(self, event_id, context):
        if event_id not in self.seats:
            context.abort(grpc.StatusCode.NOT_FOUND, f"event {event_id} not found")
        return self.seats[event_id]

    def ReserveSeat(self, request, context):
        require(context, booking_id=request.booking_id, event_id=request.event_id, seat=request.seat)
        with self.lock:
            seats = self._event(request.event_id, context)
            if request.seat not in seats:
                context.abort(grpc.StatusCode.NOT_FOUND, f"seat {request.seat} not found")
            holder = seats[request.seat]
            if holder == request.booking_id:
                log.info("seat %s/%s already reserved by same booking %s (retry)",
                         request.event_id, request.seat, request.booking_id)
                return ticket_pb2.ReserveSeatReply(reserved=True)
            if holder is not None:
                log.warning("seat %s/%s already taken", request.event_id, request.seat)
                context.abort(grpc.StatusCode.ALREADY_EXISTS, f"seat {request.seat} is already taken")
            seats[request.seat] = request.booking_id
        log.info("reserved seat %s/%s for booking %s", request.event_id, request.seat, request.booking_id)
        return ticket_pb2.ReserveSeatReply(reserved=True)

    def ReleaseSeat(self, request, context):
        require(context, booking_id=request.booking_id, event_id=request.event_id, seat=request.seat)
        with self.lock:
            seats = self._event(request.event_id, context)
            if seats.get(request.seat) == request.booking_id:
                seats[request.seat] = None
                log.info("released seat %s/%s of booking %s", request.event_id, request.seat, request.booking_id)
                return ticket_pb2.ReleaseSeatReply(released=True)
        return ticket_pb2.ReleaseSeatReply(released=False)

    def ListSeats(self, request, context):
        require(context, event_id=request.event_id)
        with self.lock:
            seats = self._event(request.event_id, context)
            return ticket_pb2.ListSeatsReply(
                seats=[ticket_pb2.Seat(seat=s, free=b is None) for s, b in seats.items()]
            )


def main():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    ticket_pb2_grpc.add_SeatServiceServicer_to_server(SeatService(), server)

    # standard gRPC health service, asked by the Docker healthcheck (common/healthcheck.py)
    health_servicer = health.HealthServicer()
    health_pb2_grpc.add_HealthServicer_to_server(health_servicer, server)

    server.add_insecure_port(f"[::]:{PORT}")
    server.start()
    health_servicer.set("", health_pb2.HealthCheckResponse.SERVING)
    log.info("listening on port %s, events: %s", PORT, ", ".join(EVENTS))

    # graceful shutdown: on docker stop (SIGTERM) or Ctrl+C (SIGINT), report NOT_SERVING,
    # stop taking new requests and give running ones up to SHUTDOWN_GRACE seconds to finish
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    stop.wait()
    log.info("shutting down, waiting up to %ss for running requests", SHUTDOWN_GRACE)
    health_servicer.enter_graceful_shutdown()
    server.stop(grace=SHUTDOWN_GRACE).wait()
    log.info("stopped")


if __name__ == "__main__":
    main()