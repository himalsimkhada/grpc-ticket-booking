"""gateway: REST entry point. Turns HTTP requests into gRPC calls and gRPC errors into HTTP status codes.

The only service reachable from outside (later behind Traefik). All calls go to the other services over gRPC,
spread over their replicas with round_robin.
"""
import logging
import os
from contextlib import asynccontextmanager

import grpc
import grpc_observability
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from opentelemetry import metrics
from pydantic import BaseModel

import ticket_pb2
import ticket_pb2_grpc

BOOKING_ADDR = os.getenv("BOOKING_ADDR", "localhost:50052")
SEAT_ADDR = os.getenv("SEAT_ADDR", "localhost:50051")
PAYMENT_ADDR = os.getenv("PAYMENT_ADDR", "localhost:50053")
# the overall time budget of one request; booking-service's retries must fit into it
DEADLINE = float(os.getenv("GATEWAY_DEADLINE_SECONDS", "8"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s gateway %(message)s")
log = logging.getLogger(__name__)


class SkipHealthChecks(logging.Filter):
    """Docker and Traefik call /health every 5s each: hide the successful ones, still log any failure."""

    def filter(self, record):
        # uvicorn access record args: (client, method, path, http_version, status_code)
        args = record.args if isinstance(record.args, tuple) else ()
        return not (len(args) == 5 and args[2] == "/health" and args[4] == 200)


logging.getLogger("uvicorn.access").addFilter(SkipHealthChecks())

# gRPC's own OpenTelemetry plugin: client metrics per attempt. Must be registered before the channels are created.
grpc_otel = grpc_observability.OpenTelemetryPlugin(meter_provider=metrics.get_meter_provider())
grpc_otel.register_global()


def channel(addr):
    """dns:/// gives all replicas behind the name, round_robin rotates the calls over them."""
    target = addr if ":///" in addr or addr.startswith("ipv4:") else f"dns:///{addr}"
    return grpc.insecure_channel(target, options=[("grpc.lb_policy_name", "round_robin")])


booking = ticket_pb2_grpc.BookingServiceStub(channel(BOOKING_ADDR))
seat = ticket_pb2_grpc.SeatServiceStub(channel(SEAT_ADDR))
payment = ticket_pb2_grpc.PaymentServiceStub(channel(PAYMENT_ADDR))

# gRPC status code -> HTTP status code
HTTP_STATUS = {
    grpc.StatusCode.INVALID_ARGUMENT: 400,
    grpc.StatusCode.NOT_FOUND: 404,
    grpc.StatusCode.ALREADY_EXISTS: 409,
    grpc.StatusCode.UNAVAILABLE: 503,
    grpc.StatusCode.DEADLINE_EXCEEDED: 504,
}


@asynccontextmanager
async def lifespan(app):
    yield
    # on shutdown: stop the plugin's background thread, otherwise the process never exits
    grpc_otel.deregister_global()


app = FastAPI(title="ticket-booking gateway", lifespan=lifespan)


class BookingIn(BaseModel):
    event_id: str
    seat: str
    customer: str


class PaymentModeIn(BaseModel):
    mode: str                  # normal, slow, down, flaky
    delay_seconds: float = 0   # for slow (0 = keep current)
    fail_rate: float = 0       # for flaky (0 = keep current)


def call(fn, request, name):
    """One gRPC call with the gateway's deadline; a gRPC error becomes an HTTP error (and a log line)."""
    try:
        return fn(request, timeout=DEADLINE)
    except grpc.RpcError as e:
        log.warning("%s failed: %s %s", name, e.code().name, e.details())
        raise HTTPException(status_code=HTTP_STATUS.get(e.code(), 500),
                            detail={"grpc_code": e.code().name, "message": e.details()})


def booking_json(b):
    return {"booking_id": b.booking_id, "event_id": b.event_id, "seat": b.seat,
            "customer": b.customer, "status": b.status, "payment_id": b.payment_id}


@app.get("/", include_in_schema=False)
def ui():
    """The small web UI: seat map, circuit breakers, payment demo mode, AI explainer button."""
    return FileResponse(os.path.join(os.path.dirname(__file__), "static", "index.html"))


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/events/{event_id}/seats")
def list_seats(event_id: str):
    reply = call(seat.ListSeats, ticket_pb2.ListSeatsRequest(event_id=event_id), "ListSeats")
    return [{"seat": s.seat, "free": s.free} for s in reply.seats]


@app.post("/bookings", status_code=201)
def create_booking(body: BookingIn):
    b = call(booking.CreateBooking,
             ticket_pb2.CreateBookingRequest(event_id=body.event_id, seat=body.seat, customer=body.customer),
             "CreateBooking")
    return booking_json(b)


@app.get("/bookings/{booking_id}")
def get_booking(booking_id: str):
    return booking_json(call(booking.GetBooking, ticket_pb2.GetBookingRequest(booking_id=booking_id), "GetBooking"))


# ---------- demo controls ----------

@app.get("/admin/circuits")
def circuits():
    reply = call(booking.GetResilienceStatus, ticket_pb2.ResilienceStatusRequest(), "GetResilienceStatus")
    return [{"target": b.target, "state": b.state, "consecutive_failures": b.consecutive_failures}
            for b in reply.breakers]


@app.post("/admin/payment-mode")
def set_payment_mode(body: PaymentModeIn):
    r = call(payment.SetMode, ticket_pb2.SetModeRequest(mode=body.mode, delay_seconds=body.delay_seconds,
                                                        fail_rate=body.fail_rate), "SetMode")
    return {"mode": r.mode, "delay_seconds": r.delay_seconds, "fail_rate": r.fail_rate}