# Ticket booking – how failures spread and how to contain them

PVL for **Modern Distributed Systems**, HFT Stuttgart, winter semester 2026/27 – Himal Simkhada (solo).

A small ticket booking system with three gRPC services behind a REST gateway. One service can be made slow or broken on purpose. The system shows how that failure spreads to the other services, and how **deadlines, retry with backoff and a circuit breaker** stop it. Everything is visible in Grafana (metrics and logs), and a local AI model explains what went wrong.

**Topic in the spreadsheet:** #10 Service retries & circuit breakers, extended with observability (Prometheus, Loki, Grafana) and an AI explainer for failures.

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
| **Deadline** | Every call to another service waits at most 1s (configurable). The deadline of the incoming request also caps it: booking-service never waits longer than its own caller is still waiting for it (deadline propagation). |
| **Retry with backoff** | `UNAVAILABLE` and `DEADLINE_EXCEEDED` are retried up to 3 times (configurable). The waiting time doubles each time with a random part (jitter), so many clients do not retry at the same moment. Business errors (seat taken, not found) are never retried. |
| **Circuit breaker** | One per downstream service. After 3 failures (configurable) in a row it **opens**: calls fail at once, without waiting and without putting more load on the broken service. After 10s (configurable) it lets **one** test call through (**half-open**). If that works, it **closes** again. |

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

### Configuration

Everything is set through environment variables in `compose.yaml`. After a change, run `docker compose up -d` (not `restart`: a restart keeps the old values).

**booking-service** – the resilience settings

| Variable | Value | What it does |
|---|---|---|
| `SEAT_DEADLINE_SECONDS` | `1` | Deadline for one call to seat-service |
| `PAYMENT_DEADLINE_SECONDS` | `1` | Deadline for one call to payment-service. Deadlines are set by the **caller**, so this is here and not in payment-service. |
| `RETRY_MAX_ATTEMPTS` | `3` | Attempts **in total** per call (1 = no retry) |
| `RETRY_BASE_DELAY_SECONDS` | `1` | Wait before the first retry; doubles each time, with a random part (jitter, ×0.5–1.5) |
| `CB_FAILURE_THRESHOLD` | `3` | Failed attempts in a row that open a breaker. Every attempt counts, so with 3 attempts one failed booking can open it. |
| `CB_OPEN_SECONDS` | `10` | How long a breaker stays open before it lets one test call through (half-open) |
| `SEAT_ADDR`, `PAYMENT_ADDR` | `seat-service:50051`, `payment-service:50053` | Where the services are (gRPC, `round_robin` over all replicas) |
| `DATABASE_URL` | `…/bookings` | Its database |
| `PORT` | `50052` | gRPC port |
| `PRICE_CENTS` | not set (`4999`) | Price charged per booking |
| `SHUTDOWN_GRACE_SECONDS` | not set (`5`) | On stop, how long running requests may finish |

**payment-service**

| Variable | Value | What it does |
|---|---|---|
| `MODE` | `normal` | Demo mode **at the first start**: `normal`, `slow`, `down`, `flaky`. After that the mode is stored in the database and changed at runtime (UI or `POST /admin/payment-mode`), so it is the same on all replicas. |
| `DELAY_SECONDS` | `3` | Delay in `slow` mode (first start; the UI button also sends 3) |
| `FAIL_RATE` | `0.5` | Share of failing charges in `flaky` mode (first start; the UI button sends 0.3) |
| `DATABASE_URL`, `PORT` | `…/payments`, `50053` | Its database and gRPC port |
| `SHUTDOWN_GRACE_SECONDS` | not set (`5`) | As above |

**seat-service**

| Variable | Value | What it does |
|---|---|---|
| `EVENTS` | `concert,football` | Events created at the first start |
| `SEATS_PER_EVENT` | `10` | Seats per event (A1, A2, …) |
| `DATABASE_URL`, `PORT` | `…/seats`, `50051` | Its database and gRPC port |
| `SHUTDOWN_GRACE_SECONDS` | not set (`5`) | As above |

Events and seats are only created when the database is empty: after changing them, start fresh with `docker compose down -v`.

**gateway**

| Variable | Value | What it does |
|---|---|---|
| `GATEWAY_DEADLINE_SECONDS` | `8` | Deadline for a whole request. booking-service sees what is left of it and never waits longer (deadline propagation). |
| `BOOKING_ADDR`, `SEAT_ADDR`, `PAYMENT_ADDR` | service names with their ports | Where the gRPC services are |

**ai-explainer**

| Variable | Value | What it does |
|---|---|---|
| `LOKI_URL` | `http://loki:3100` | Where it reads the logs |
| `OLLAMA_URL` | `http://ollama:11434` | Where the model runs (`http://host.docker.internal:11434` for Ollama installed on a Mac) |
| `OLLAMA_MODEL` | `qwen2.5:1.5b` | The model; a bigger one (e.g. `qwen2.5:3b`) words things better but is slower. Change the `ollama-pull` command too. |
| `OLLAMA_TIMEOUT_SECONDS` | `60` | How long to wait for an answer (the first one also loads the model) |
| `MAX_TIMELINE` | not set (`30`) | Most timeline lines given to the model; longer timelines keep the start and the end |
| `GROUP_GAP_SECONDS` | not set (`60`) | Repeats of the same message closer together than this become one line (`x4`) |
| `MAX_LINES` | not set (`30`) | Most log lines read for the latest failed request |

**OpenTelemetry** – the same in every Python service

| Variable | Value | What it does |
|---|---|---|
| `OTEL_SERVICE_NAME` | the service name | The `service_name` label in Prometheus and Loki |
| `OTEL_METRICS_EXPORTER` | `prometheus` | Metrics on `:9464/metrics` for Prometheus to scrape |
| `OTEL_EXPORTER_PROMETHEUS_HOST`, `…_PORT` | `0.0.0.0`, `9464` | Where that endpoint listens |
| `OTEL_LOGS_EXPORTER` | `otlp` | Logs are sent over OTLP … |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://alloy:4317` | … to Alloy |
| `OTEL_TRACES_EXPORTER` | `none` | Traces are created (for the trace_id) but not sent anywhere |
| `OTEL_PYTHON_GRPC_EXCLUDED_SERVICES` | `grpc.health.v1.Health` | Health checks are left out of the metrics |
| `OTEL_SEMCONV_STABILITY_OPT_IN` | `http` (gateway, explainer) | Use the current names for HTTP metrics |

**Other settings in `compose.yaml`**

| Where | Value | What it does |
|---|---|---|
| `deploy.replicas` (seat, payment, booking) | `1` | Number of replicas; or `docker compose up -d --scale seat-service=3` |
| postgres `command` | `log_min_duration_statement=200`, `log_line_prefix=… db=%d` | Log SQL slower than 200 ms, and which database each line is about |
| Traefik labels | `PathPrefix(...)`, health check `/health` every 5 s | Routes and the gateway health check |
| `healthcheck` per service | every 5 s, 3 retries | Used by `depends_on: service_healthy` |
| `ollama-pull` | `ollama pull qwen2.5:1.5b` | The model downloaded at the first start |

### Start fresh

```bash
docker compose down -v
```

`-v` also deletes the database and the downloaded model.

---

## 4. Demo

The easiest way is the web UI at http://localhost/ with the Grafana dashboard open next to it.

### 4.1 Failure and recovery (about 1 minute)

**1. Click a free seat.** `201`, booking confirmed. Both breakers are **CLOSED**.

**2. Click slow (3s), then a seat.** Each attempt hits the 1 s deadline: 3 attempts with backoff (waits of about 1 s and 2 s), then `504` after about 5–7 s. The seat is released again (compensation), and the payment breaker turns **OPEN** (red).

![Slow mode: the booking hit the 1 s deadline on every attempt and failed with 504 after 6.5 s, the payment breaker opened, and seat A2 was released again](docs/ui-breaker-open.png)

**3. Click another seat.** `503` in about 0.02 s: the breaker fails fast, payment-service is not called at all.

**4. Click normal and wait about 10 s.** The badge turns **HALF_OPEN** by itself: the next booking will be the test call.

**5. Click a seat.** The test call works: `201`, and the breaker is **CLOSED** again. (A booking within the 10 s still fails fast with `503`, as in the screenshot.)

![Back to normal: within the 10 s the next booking still failed fast (503 in 0.03 s), after that the test call worked (201) and both breakers are closed again](docs/ui-closed-after-normal.png)

**6. Click Explain what went wrong.** The AI says which service failed first, what happened after and what recovered. Below its answer are the facts worked out by code and the timeline it used.

![The AI explainer after a longer session (seat-service stopped and started, then payment slow): the model's answer, and below it the facts worked out by code](docs/ai-explainer.png)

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

![Grafana: circuit breaker state over time (green CLOSED, yellow HALF_OPEN, red OPEN), retries per second, and every attempt from booking-service by result](docs/grafana-resilence.png)

What the screenshot shows (the resilience row of the dashboard):

- **Circuit breaker state:** one row per downstream service; green = CLOSED, yellow = HALF_OPEN, red = OPEN. Around 15:08 both breakers are green after a successful booking. Then payment-service turns red (slow mode, the booking hit its deadline 3 times) and afterwards yellow: the open time is over, and it waits for a test call. seat-service shows the same later, when the service was stopped. A breaker stays yellow until a call reaches it, which is why the yellow parts are long.
- **Retries per second:** the spike around 15:09 is booking-service retrying payment-service after `DEADLINE_EXCEEDED`, while payment was slow.
- **Rejected by open circuit:** calls the open breaker refused without calling payment-service (step 3 of 4.1). It is still 0 here; the fail-fast bookings came a few minutes after the screenshot.
- **Attempts from booking-service:** every single gRPC attempt by method and result: `Charge DEADLINE_EXCEEDED` (slow), `Charge UNAVAILABLE` (down) and `Charge OK`. One booking with 3 attempts shows up 3 times here. (The `opentelemetry…LogsService` line in this screenshot is the log export to Alloy; the current dashboard filters it out.)

![Errors and warnings from all services in Loki: booking-service fails fast while the payment breaker is open, and payment-service cancels a charge because its caller's deadline had passed (deadline propagation)](docs/grafana-error-logs.png)

What the screenshot shows (newest line at the top, so read it from the bottom up):

- **15:15:34 – payment-service, `charge … cancelled: caller deadline`:** payment was slow, booking-service stopped waiting after 1 s, and payment-service noticed that and did not charge. This is deadline propagation, visible in the logs.
- **15:15:35 and 15:15:37 – one failed booking each, in three lines:** booking-service's `resilience.py` refuses the call (`payment: circuit OPEN, failing fast without calling`), booking-service marks the booking as failed (`booking … failed: circuit for payment-service is OPEN`), and the gateway answers the browser (`CreateBooking failed: UNAVAILABLE …`). All within a few milliseconds, because nothing waits for payment-service.
- **`scope_name`** shows which part of the code wrote the line: `resilience` = `resilience.py`, `__main__` = booking-service's `server.py`, `main` = the gateway.

To get a trace_id: click a `booking … failed` line in the errors panel and copy `trace_id` from its details, or take `latest_failed_trace_id` from the explainer. Set the dashboard refresh (top right) to **Off** first, otherwise the panels reload every 5 s.

### 4.3 Retries hide short failures

Click **flaky (30%)** and book a few seats. Most bookings still succeed – the retries hide the failures. In Grafana, the retry rate goes up while the error rate stays low.

![Flaky mode: 8 of 9 bookings succeed, the slower ones needed retries, one failed after 3 attempts, and both breakers stay closed](docs/ui-flaky.png)

What the screenshot shows:

- **Fast `201`s (0.01–0.03 s):** the first attempt worked.
- **Slower `201`s (0.77–2.37 s):** the first attempt failed, booking-service waited (backoff of about 1 s, then about 2 s) and the retry worked. The user only sees a slower booking, not an error.
- **One `503` after 3.16 s** (`payment-service failed randomly`): all 3 attempts failed. The seat (A2) was released again, so it is still free in the seat map.
- **Both breakers stay CLOSED:** every success resets the failure count, so with 30 % failures there are rarely 3 failures in a row. A flaky service is handled by retries; the breaker is for a service that is really broken.

### 4.4 The database goes away

Open the UI first and do not reload it during this demo (loading the seats needs the database too). Then:

```bash
docker compose stop postgres
```

Click a seat in the UI, or:

```bash
curl -i -X POST localhost/bookings -H 'content-type: application/json' -d '{"event_id":"concert","seat":"A5","customer":"himal"}'
```

booking-service cannot save the booking (its first step) and answers `503 database unavailable` at once. The breakers stay **closed**: seat-service and payment-service are never called, so they never fail. That is correct – the breaker protects against a broken service, not against the caller's own database. The seat map stays visible with a warning that it could not be refreshed.

![Database stopped: the booking fails at once with 503 database unavailable, both breakers stay closed, and the seat map shows the last known seats with a warning](docs/ui-database-down.png)

In Grafana, the Database row shows it too:

![Grafana Database row while Postgres is stopped: Postgres up shows DOWN, the connection and transaction graphs stop, and the Postgres logs panel shows the shutdown](docs/grafana-database-down.png)

What the screenshot shows:

- **Postgres up:** red, `DOWN` – postgres-exporter cannot reach the database.
- **Connections** and **transactions per database:** the lines stop when Postgres stops, and come back when it starts again.
- **SQL query time p95:** the services' own view of their SQL queries; it has no values while the database is gone.
- **Postgres logs:** the shutdown, read by Alloy from the container (`checkpoint complete`, `database system is shut down`). Postgres writes plain text without a level, so Loki shows `UNK` (unknown) as the level.

```bash
docker compose start postgres
```

Everything recovers by itself, no service restarts needed: the next booking works again (`201`).

### 4.5 A service is stopped

```bash
docker compose stop seat-service
```

Bookings fail after the retries with `503`, and the seat-service breaker opens. After 10 s it shows **HALF_OPEN**: the next booking is let through as a test call. A breaker only changes when calls reach it: every booking now fails at the seat step, so payment-service is never called. If its breaker was open before, it stays **HALF_OPEN** until a booking gets past the seat step again.

![seat-service stopped: the booking fails after the retries (503, connection refused), the seat map cannot load, and both breakers wait for a test call](docs/ui-seat-service-down.png)

```bash
docker compose start seat-service
```

The next booking is the test call; it works and the breaker closes.

### 4.6 The AI is optional

```bash
docker compose stop ollama
```

Click **Explain what went wrong** (or `curl -s localhost/explain`). The explainer still answers, with `"ai_available": false` and the facts and timeline worked out by code. The AI is an extra, so losing it breaks nothing – the same idea as the rest of the system.

![Ollama stopped: the explainer says AI not available (ConnectError) and still shows the facts worked out by code](docs/ui-ai-unavailable.png)

What the screenshot shows:

- **`AI not available (ConnectError)`:** the explainer could not reach Ollama and says why, instead of failing or waiting forever.
- **The facts below still work:** they come from code, not from the model. Here they describe the demos run just before: the database stopped and recovered (4.4), then payment-service switched to flaky mode with random failures that were retried (4.3).

```bash
docker compose start ollama
```

The next explanation uses the model again (the first one can take a few seconds while the model loads).

The same holds one level up – when the whole explainer is stopped:

```bash
docker compose stop ai-explainer
```

![ai-explainer stopped: the UI shows Explainer not available (404), while booking and the circuit breakers work as before](docs/ui-ai-explainer-unavailable.png)

The UI shows `Explainer not available (404)`, and everything else keeps working. Why 404: Traefik sees the container stop and removes its `/explain` route at once. The request then matches the gateway's catch-all route `/`, and the gateway has no `/explain`, so it answers 404. Start it again with `docker compose start ai-explainer`, and Traefik adds the route back by itself.

### 4.7 Scaling and load balancing

The state is in Postgres, not in the processes, so seat-service can run as several replicas. booking-service and the gateway spread their calls over all replicas with gRPC's `round_robin`.

```bash
docker compose up -d --scale seat-service=3
```

```bash
docker compose restart booking-service gateway
```

gRPC looks up the replicas in DNS when it starts (and again when a connection breaks), not all the time. The restart makes booking-service and the gateway see the new replicas. (seat-service must not have published `ports:` for this, because replicas cannot share a host port.)

- In Grafana, the **Targets scraped by Prometheus** panel shows three seat-service boxes – Prometheus finds every replica through Docker's DNS.
- Book a few seats, then look at `docker compose logs seat-service`: the `reserved seat` lines come from `seat-service-1`, `-2` and `-3` in turn. With gRPC's default (`pick_first`) they would all come from one replica.
- Two replicas can never sell the same seat: the reservation is one atomic `UPDATE … WHERE booking_id IS NULL` in Postgres.

![Prometheus finds all three seat-service replicas through Docker's DNS, each with its own IP](docs/grafana-scaling.png)

What the screenshot shows: three **seat-service** boxes, each with its own container IP (`172.18.0.15`, `.17`, `.8`). Nobody configured them – Prometheus asks Docker's DNS for `seat-service` and scrapes every IP it gets back.

![Five bookings in a row, spread over the three replicas in turn](docs/scaling-logs.png)

What the screenshot shows: five bookings, A1 to A5. Sorted by time they went to replica **1 → 2 → 3 → 1 → 2** – that is `round_robin`. (`docker compose logs` groups the lines by container, so they are not printed in time order; the timestamps show the order.)

Scale back with `docker compose up -d --scale seat-service=1`.

---

## 5. Tests

The test scripts are in [`tests/`](tests/). They call the services with [grpcurl](https://github.com/fullstorydev/grpcurl) (gRPC) and curl (REST), and each line has a comment with the expected result.

| Script | Tests |
|---|---|
| [`tests/test-seat-service.sh`](tests/test-seat-service.sh) | seat-service: list, reserve, a retry is idempotent, seat taken, not found, invalid input, release |
| [`tests/test-payment-service.sh`](tests/test-payment-service.sh) | payment-service: charge, a retry never charges twice, input checks, demo modes (down, flaky, slow with a deadline) |
| [`tests/test-booking-service.sh`](tests/test-booking-service.sh) | booking-service: the booking flow, seat taken, payment failures, circuit breaker open and recovery |
| [`tests/test-gateway-service.sh`](tests/test-gateway-service.sh) | the REST API through Traefik: bookings, seats, HTTP status codes, demo controls |

The gRPC tests need the service's gRPC port reachable from your machine. Publish it for the test (e.g. add `ports: ["50051:50051"]` to seat-service and run `docker compose up -d`), and remove it again afterwards: published ports break scaling (4.7).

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
- **Traefik and Alloy mount the Docker socket** (Traefik to find containers and their labels, Alloy to read the postgres logs). Even mounted read-only, that socket gives full control over Docker. A real setup would put a socket proxy in between that only allows read requests like listing containers and streaming events.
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