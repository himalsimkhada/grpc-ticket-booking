# Ticket booking – how failures spread and how to contain them

PVL for **Modern Distributed Systems**, HFT Stuttgart, winter semester 2026/27 – Himal Simkhada (solo).

A small ticket booking system with three gRPC services behind a REST gateway. One service can be made slow or broken on purpose. The system shows how that failure spreads to the other services, and how **deadlines, retry with backoff and a circuit breaker** stop it. Everything is visible in Grafana (metrics and logs), and a local AI model explains what went wrong.

**Topic in the spreadsheet:** #10 Service retries & circuit breakers.

---

## Contents

1. [What the system demonstrates](#1-what-the-system-demonstrates)
2. [Architecture](#2-architecture)
3. [Run it](#3-run-it)
4. [Demo](#4-demo)
5. [Tests](#5-tests)
6. [Design decisions](#6-design-decisions)
7. [Limitations](#7-limitations)
8. [How AI was used](#8-how-ai-was-used)
9. [Project structure](#9-project-structure)

---

## 1. What the system demonstrates

In a distributed system, one slow or broken service can pull down everything that calls it: callers wait, their callers wait, threads fill up, and soon nothing answers. This project shows that problem and three patterns against it. All three are in [`booking-service/resilience.py`](booking-service/resilience.py), implemented directly in the code without a library, so every line can be read and explained.

| Pattern | What it does here |
|---|---|
| **Deadline** | Every call to another service waits at most 1 s. The deadline of the incoming request also caps it: booking-service never waits longer than its own caller is still waiting for it (deadline propagation). |
| **Retry with backoff** | `UNAVAILABLE` and `DEADLINE_EXCEEDED` are retried up to 3 times. The waiting time doubles each time (0.2 s, 0.4 s, …) with a random part (jitter), so many clients do not retry at the same moment. Business errors (seat taken, not found) are never retried. |
| **Circuit breaker** | One per downstream service. After 3 failures in a row it **opens**: calls fail at once, without waiting and without putting more load on the broken service. After 10 s it lets **one** test call through (**half-open**). If that works, it **closes** again. |

Two more things make retries safe:

- **Idempotency:** a retry sends the same `booking_id`. seat-service and payment-service treat a repeat as the same request, so a retry never reserves a seat twice or charges twice – also when the retry lands on another replica.
- **Compensation:** if the payment fails, booking-service releases the seat again, so no seat stays blocked by a failed booking.

**Why this topic:** At work I manage infrastructure and deployment of fintech products, where one slow dependency can block a whole chain of services. I wanted to see these patterns in my own code instead of only configuring them, and to see the failure and the recovery in metrics and logs. I also wanted to play around with gRPC instead of REST APIs, and see how OTel collects logs and metrics from the application.

---

## 2. Architecture

### Request path

```mermaid
flowchart LR
    user([Browser / curl]) -->|HTTP :80| traefik[Traefik]
    traefik -->|/| gateway[gateway<br/>REST + web UI]
    traefik -->|/explain| explainer[ai-explainer]
    traefik -->|/grafana| grafana[Grafana]
    gateway -->|gRPC| booking[booking-service<br/>deadline · retry<br/>circuit breaker]
    booking -->|gRPC| seat[seat-service]
    booking -->|gRPC| payment[payment-service<br/>demo modes]
    booking --> pgb[(bookings)]
    seat --> pgs[(seats)]
    payment --> pgp[(payments)]
```

The three databases live in one Postgres container (one database per service).

### Observability

```mermaid
flowchart LR
    services[gateway · booking · seat<br/>payment · ai-explainer] -->|OTLP logs| alloy[Alloy] --> loki[(Loki)]
    pglogs[postgres] -->|stdout, read via Docker| alloy
    prometheus[(Prometheus)] -->|scrapes /metrics<br/>of every replica| services
    prometheus -->|scrapes| others[Traefik ·<br/>postgres-exporter]
    grafana[Grafana] --> prometheus
    grafana --> loki
    explainer[ai-explainer] -->|reads errors and recovery events| loki
    explainer -->|asks| ollama[Ollama<br/>qwen2.5:1.5b]
```

### Services

| Service | Talks via | What it does |
|---|---|---|
| **traefik** | HTTP | The only public entry point (port 80). Routes `/` to the gateway, `/explain` to the explainer, `/grafana` to Grafana. Finds them through Docker labels. |
| **gateway** | REST → gRPC | Turns HTTP requests into gRPC calls and gRPC errors into HTTP codes. Serves the web UI. |
| **booking-service** | gRPC | Creates a booking: reserves the seat, then charges it. Uses the three patterns for every call. |
| **seat-service** | gRPC | Keeps the seats in Postgres and reserves them atomically. |
| **payment-service** | gRPC | Charges bookings. Can be switched to `slow`, `down` or `flaky` at runtime for the demo. |
| **ai-explainer** | REST | Reads errors, warnings and recovery events of the last minutes from Loki. Code works out the facts (which service had problems first, when it recovered, what is still failing), and Ollama puts them into words. |
| **postgres** | SQL | One database per service: `seats`, `payments`, `bookings`. |
| **prometheus**, **grafana** | – | Metrics and the dashboard. |
| **alloy**, **loki** | OTLP | Log pipeline: services → Alloy → Loki. Alloy also reads the postgres container's logs from Docker. |
| **postgres-exporter** | – | Postgres server metrics for Prometheus. |
| **ollama** (+ `ollama-pull`) | HTTP | Local LLM; `ollama-pull` downloads the model once and exits. |

The contract between the gRPC services is [`proto/ticket.proto`](proto/ticket.proto). Each Dockerfile generates the Python code from it in a first build stage.

### A booking, step by step

1. `POST /bookings` → Traefik → gateway (deadline for the whole request: 8 s)
2. gateway → booking-service `CreateBooking` (gRPC)
3. booking-service saves the booking as `PENDING`, then calls seat-service `ReserveSeat` (deadline, retry, breaker)
4. booking-service calls payment-service `Charge` (deadline, retry, breaker)
5. success → `CONFIRMED`; payment failed → seat released again → `FAILED` with the reason

### Observability

- **Metrics:** every service exposes `/metrics` (OpenTelemetry with the Prometheus exporter). gRPC metrics come from gRPC's own OpenTelemetry plugin; each retry shows up as its own client attempt. Prometheus finds **every replica** through Docker's DNS.
- **Logs:** OpenTelemetry sends every log line over OTLP to Alloy, and Alloy sends them to Loki. Each line carries the service name, level and **trace_id**. Traces are not stored, but they are still created, so the trace_id is passed along over gRPC and one request can be followed through all services.
- **Postgres logs:** Postgres can't send OTLP, so Alloy reads its container logs from Docker and labels them `service_name="postgres"`. Postgres is set to log slow SQL (over 200 ms) and which database each line is about. They show in their own dashboard panel.

---

## 3. Run it

**Needs:** Docker with Compose. About 4 GB of free memory (Ollama with the model needs 1.5–2 GB of it).

```bash
docker compose up -d --build
```

The first start downloads the AI model (about 1 GB). Watch it with `docker compose logs -f ollama-pull`; it says `success` and exits when ready.

Check that everything is up:

```bash
docker compose ps
```

All services should show `(healthy)` or `running`; `ollama-pull` shows `Exited (0)`.

### What to open

| URL | What |
|---|---|
| http://localhost/ | Web UI: seat map, circuit breakers, payment demo mode, AI explainer |
| http://localhost/grafana | Grafana dashboard "Ticket booking – resilience" (no login) |
| http://localhost/docs | API docs with "Try it out" |
| http://localhost/explain | AI explanation of what went wrong in the last 10 minutes (JSON) |

### Ports

Only **port 80** (Traefik) has to be open. All other services are reachable only inside the Docker network.

> While developing, a few more ports are published for testing and are marked `testing only` in `compose.yaml`: gRPC 50051–50053, metrics 9464–9467, Prometheus 9090, Traefik dashboard 8081, Alloy UI 12345.

### Start fresh

```bash
docker compose down -v
```

`-v` also deletes the database and the downloaded model.

---

## 4. Demo

The easiest way is the web UI at http://localhost/ with the Grafana dashboard open next to it.

### 4.1 Failure and recovery (about 1 minute)

| Step | In the UI | What happens |
|---|---|---|
| 1 | Click a free seat | `201`, booking confirmed |
| 2 | Click **slow (3s)**, then a seat | Each attempt hits the 1 s deadline, 3 attempts with backoff, then `504` after about 3.5 s. The seat is released again. The payment breaker turns **OPEN** (red). |
| 3 | Click another seat | `503` in about 0.01 s – the breaker fails fast, payment-service is not called at all |
| 4 | Click **normal**, wait about 10 s | The badge turns **HALF_OPEN** by itself |
| 5 | Click a seat | The test call works: `201`, breaker **CLOSED** again |
| 6 | Click **Explain what went wrong** | The AI says which service failed first, what happened after and what recovered, and shows the facts and timeline it used |

The same with curl:

```bash
curl -X POST localhost/admin/payment-mode -H 'content-type: application/json' -d '{"mode":"slow","delay_seconds":3}'
curl -i -X POST localhost/bookings -H 'content-type: application/json' -d '{"event_id":"concert","seat":"A2","customer":"himal"}'
curl localhost/admin/circuits
curl -X POST localhost/admin/payment-mode -H 'content-type: application/json' -d '{"mode":"normal"}'
curl -s localhost/explain
```

### 4.2 In Grafana

http://localhost/grafana shows:

- **Circuit breaker state** over time (green / yellow / red)
- **Retries** and **calls rejected by the open circuit** per second
- **Attempts from booking-service** – every retry is one attempt
- Bookings and payment charges by result (`already_charged` = a retry that was not charged twice)
- gRPC calls and p95 latency per method, gateway and Traefik status codes
- Postgres: up/down, connections, transactions, sizes
- **Logs:** errors from all services, and a box for a `trace_id` – paste one in and see that one booking through gateway → booking → seat → payment, in order
- **AI explanations**

### 4.3 Retries hide short failures

Click **flaky (30%)** and book a few seats. Most bookings still succeed – the retries hide the failures. In Grafana, the retry rate goes up while the error rate stays low.

### 4.4 The database goes away

```bash
docker compose stop postgres
```

seat-service and payment-service answer `UNAVAILABLE`, booking-service retries, the breakers open, the "Postgres up" panel turns red.

```bash
docker compose start postgres
```

Everything recovers by itself, no service restarts needed.

### 4.5 The AI is optional

```bash
docker compose stop ollama
curl -s localhost/explain
```

The explainer still answers, with `"ai_available": false` and the facts and timeline worked out by code. The AI is an extra, so losing it breaks nothing – the same idea as the rest of the system.

### 4.6 Scaling and load balancing

The state is in Postgres, not in the processes, so seat-service can run as several replicas. booking-service and the gateway spread their calls over all replicas with gRPC's `round_robin`.

```bash
docker compose up -d --scale seat-service=3
```

(seat-service must not have published `ports:` for this, because replicas cannot share a host port.)

- In Grafana, the **Targets scraped by Prometheus** panel shows three seat-service boxes – Prometheus finds every replica through Docker's DNS.
- Book a few seats, then look at `docker compose logs seat-service`: the `reserved seat` lines come from `seat-service-1`, `-2` and `-3` in turn. With gRPC's default (`pick_first`) they would all come from one replica.
- Two replicas can never sell the same seat: the reservation is one atomic `UPDATE … WHERE booking_id IS NULL` in Postgres.

---

## 5. Tests

The test scripts are in [`tests/`](tests/). They call the services with [grpcurl](https://github.com/fullstorydev/grpcurl) (gRPC) and curl (REST), and each line has a comment with the expected result.

| Script | Tests |
|---|---|
| [`tests/test-seat-service.sh`](tests/test-seat-service.sh) | seat-service: list, reserve, a retry is idempotent, seat taken, not found, invalid input, release |
| [`tests/test-payment-service.sh`](tests/test-payment-service.sh) | payment-service: charge, a retry never charges twice, input checks, demo modes (down, flaky, slow with a deadline) |
| [`tests/test-booking-service.sh`](tests/test-booking-service.sh) | booking-service: the booking flow, seat taken, payment failures, circuit breaker open and recovery |
| [`tests/test-gateway-service.sh`](tests/test-gateway-service.sh) | the REST API through Traefik: bookings, seats, HTTP status codes, demo controls |

The gRPC tests need the service's gRPC port published (the `testing only` ports in `compose.yaml`).

---

## 6. Design decisions

| Decision | Why |
|---|---|
| **gRPC between services, REST at the edge** | A strict contract (`.proto`), binary and fast, typed client code. Browsers and curl still use plain REST through the gateway. |
| **Patterns implemented without a library** | So all the logic is visible in one file and every line can be explained. In production a library or a service mesh would do this. |
| **Only `UNAVAILABLE` and `DEADLINE_EXCEEDED` are retried** | These can go away on a second try. A taken seat stays taken, so retrying it only adds load. |
| **One breaker per downstream service** | A broken payment-service should not stop seat reservations. |
| **Postgres, one database per service** | Makes the services stateless, so they can run as replicas. Services never read each other's tables; they only talk over gRPC. |
| **Client-side load balancing (`round_robin`)** | gRPC keeps one long HTTP/2 connection. A simple (L4) load balancer picks a replica only when the connection opens, so all requests would stay on one replica. |
| **Idempotency key = `booking_id`** | Makes retries safe, also across replicas (`INSERT … ON CONFLICT`, atomic `UPDATE … WHERE booking_id IS NULL`). |
| **OpenTelemetry for metrics and logs** | Vendor neutral. The backends (Prometheus, Loki) can be swapped through environment variables, without code changes. |
| **Alloy between services and Loki** | Services only know "send to Alloy". Batching, retries and the choice of backend are in one place. |
| **Health checks + graceful shutdown** | Services start only when what they need is ready (`depends_on: service_healthy`). On `docker stop` they finish running requests first (12-factor: disposability). |
| **All settings as environment variables** | Deadlines, retries, breaker limits, addresses – all in `compose.yaml` (12-factor: config). |
| **Monorepo** | So the whole system starts with one command. In production each service could have its own repository and release cycle (12-factor: one codebase per app). |

---

## 7. Limitations

- **No TLS yet.** Traefik serves plain HTTP on port 80, and traffic inside the Docker network is not encrypted. Next steps would be HTTPS at Traefik and mTLS between the services.
- **The circuit breaker lives in each booking-service replica.** Every replica decides on its own. That is normal, but two replicas can be in different states for a short time.
- **Traefik and Alloy mount the Docker socket** (Traefik to find containers and their labels, Alloy to read the postgres logs). Even mounted read-only, that socket gives full control over Docker. A real setup would put a socket proxy (e.g. `tecnativa/docker-socket-proxy`) in between that only allows read requests like listing containers and streaming events.
- **Demo passwords** are in `compose.yaml`. A real setup would use secrets and a read-only user for the exporter.
- **One Postgres.** The services scale, the database does not. It is a single point of failure (demo 4.4 shows what happens).
- **Traces are not stored.** Only their trace_id is used, in the logs. Exporting them to Jaeger or Tempo would add a waterfall view of each request.
- **The AI model is small** (1.5B parameters, CPU only in Docker). On its own it often got the order of events wrong, so code works out the facts first and the model only puts them into words. Its wording can still be odd; the facts it was given are shown next to its answer.
- **The explainer reads only logs.** A container that crashes (instead of being stopped) writes no "stopped" line, so its outage only shows as missing log lines until it logs "listening" again. Next steps would be: take up/down times from Prometheus (`up` metric) and circuit states from the `resilience_circuit_state` metric, so code works out the exact periods and the model only puts them into words; let the admin configure the time range (start/end, with a maximum); and add an "Explain this time range" link in Grafana that passes the dashboard's time picker.

---

## 8. How AI was used

- **To build the project:** I used an AI assistant (Claude) to write code, Dockerfiles, configuration and test scripts. I chose the topic and the architecture, made the design decisions above, ran and tested every part myself, and went through the code file by file so I can explain it.
- **Inside the system:** the `ai-explainer` service uses a local LLM (Ollama, `qwen2.5:1.5b`) to put the facts that code worked out from the logs into words. It runs fully local, no data leaves the machine.

---

## 9. Project structure

```
proto/ticket.proto            gRPC contract for all services
gateway/                      REST → gRPC, web UI (static/index.html)
booking-service/              booking flow; resilience.py = deadline, retry, circuit breaker
seat-service/                 seats in Postgres
payment-service/              payments in Postgres, demo modes
ai-explainer/                 Loki + Ollama
common/healthcheck.py         Docker health check for the gRPC services
postgres/init.sql             creates the payments and bookings databases
observability/                Prometheus, Grafana (dashboard + provisioning), Alloy
tests/                        test scripts (grpcurl and curl)
compose.yaml                  the whole system
```

### Run a service without Docker

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install grpcio-tools==1.86.0 -r seat-service/requirements.txt
python -m grpc_tools.protoc -Iproto --python_out=seat-service --grpc_python_out=seat-service proto/ticket.proto
cp common/healthcheck.py seat-service/
```

Then `python server.py` in `seat-service/` (it needs Postgres; see `DATABASE_URL` in its code). The same works for the other gRPC services.