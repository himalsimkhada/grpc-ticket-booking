"""ai-explainer: reads what went wrong from Loki and asks a local LLM (Ollama) to explain it.

  GET /explain?minutes=10
    1. Loki: all errors and warnings of all services in the last N minutes, plus the lines that show
       recovery (service started/stopped, booking confirmed, retry succeeded), oldest first
    2. drop noise: business answers like "seat already taken" and gateway lines that only repeat booking-service
    3. code works out the facts per service: first problem, what kind, recovered when, still failing?
       (a 1.5B model is bad at getting order and end state right from raw lines, code is not)
    4. group repeats into a short timeline (from-to time, how often)
    5. Ollama gets the facts plus the timeline and only puts them into words
    6. answer as JSON, and as a log line (so the explanation shows up in Grafana too)

The explainer is decoupled from the system: it only reads from Loki. If Ollama is slow or down,
it returns the facts and the timeline with "AI not available" instead of failing.
"""
import logging
import os
import re
import time
from datetime import datetime, timezone

import httpx
from fastapi import FastAPI, HTTPException, Query
from opentelemetry import metrics

LOKI_URL = os.getenv("LOKI_URL", "http://localhost:3100")
OLLAMA_URL = os.getenv("OLLAMA_URL", "http://localhost:11434")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "qwen2.5:1.5b")
OLLAMA_TIMEOUT = float(os.getenv("OLLAMA_TIMEOUT_SECONDS", "60"))  # the first answer also loads the model
MAX_TIMELINE = int(os.getenv("MAX_TIMELINE", "30"))                 # keep the prompt small for a small model
GROUP_GAP = int(os.getenv("GROUP_GAP_SECONDS", "60"))               # a repeat after a longer pause starts a new line
MAX_LINES = int(os.getenv("MAX_LINES", "30"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s ai-explainer %(message)s")
log = logging.getLogger(__name__)
logging.getLogger("httpx").setLevel(logging.WARNING)  # no log line for every request to Loki/Ollama

meter = metrics.get_meter("ai-explainer")
explanations = meter.create_counter(
    "explainer.requests", unit="{request}", description="Explain requests, by result")
llm_duration = meter.create_histogram(
    "explainer.llm.duration", unit="s", description="Time Ollama needed for one explanation",
    explicit_bucket_boundaries_advisory=[0.5, 1, 2, 5, 10, 20, 30, 60])

PROMPT = """You help debug a small microservice system for ticket booking.
Services: gateway (REST entry point) -> booking-service -> seat-service and payment-service (gRPC).
booking-service already retries failed calls with backoff and has a circuit breaker per service.

Facts worked out from the logs by code. They are correct, base your answer on them:

{facts}

What the messages in the timeline mean:
- "cannot connect to ... (connection refused)": that service is not running or not reachable.
- "Deadline Exceeded" / DEADLINE_EXCEEDED: that service answered too slowly.
- "circuit for X is OPEN": booking-service stopped calling X because X failed before. This is a consequence, not the cause.
- "mode=down", "mode=slow", "mode=flaky", "demo mode": payment-service was switched into a failure mode on purpose.
- "database unavailable": that service cannot reach Postgres.
- "shutting down" / "stopped": that service was stopped. "listening on port": that service (re)started.
- "circuit X: HALF_OPEN -> CLOSED": X works again. "booking <id> confirmed": bookings work at that time.
- "succeeded on attempt 2": a retry fixed a short failure.

Timeline of important events from all services in the last {minutes} minutes, oldest first
(time in UTC, IDs replaced by <id>, "(x4)" means the same message 4 times in that time span):

{timeline}

Answer in 5 short sentences, in plain English, with times:
1. Which service had problems first, and why?
2. What happened after that?
3. What recovered, and when? (say "nothing recovered" if nothing did)
4. What is still broken at the end of the timeline? (say "everything works again" if nothing is)
5. What should be checked or fixed?"""

app = FastAPI(title="ai-explainer")

ID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}|test-\d+-b\d+")
SECONDS = re.compile(r"\d+\.\d+s")
# gRPC's long connect error, e.g. "connections to all backends failing; last error: UNKNOWN: ipv4:1.2.3.4:50053:
# Failed to connect to remote host: Connection refused" -> "cannot connect to 1.2.3.4:50053 (connection refused)".
# The "UNKNOWN" in there is not the real status code (that is UNAVAILABLE) and confuses a small model.
CONNECT = re.compile(r"connections to all backends failing; last error: \w+: (?:ipv4:)?(\S+): "
                     r"Failed to connect to remote host: Connection refused")


# INFO lines that tell a service started, stopped or works again
RECOVERY = "listening on port|shutting down|stopped|confirmed|succeeded on attempt"


# answers that are part of normal business, not failures of the system
BUSINESS = re.compile(r"already taken|not found|missing field")


def simplify(line):
    return CONNECT.sub(r"cannot connect to \1 (connection refused)", line)


def loki(query, minutes, limit, direction):
    """Run a LogQL query against Loki's HTTP API, return (ns timestamp, labels, line) tuples."""
    now = time.time_ns()
    r = httpx.get(f"{LOKI_URL}/loki/api/v1/query_range", timeout=5, params={
        "query": query, "start": now - minutes * 60 * 10**9, "end": now,
        "limit": limit, "direction": direction})
    r.raise_for_status()
    rows = [(int(ts), stream["stream"], line)
            for stream in r.json()["data"]["result"] for ts, line in stream["values"]]
    return sorted(rows, key=lambda row: row[0], reverse=(direction == "backward"))


def clock(ns):
    return datetime.fromtimestamp(ns / 1e9, timezone.utc).strftime("%H:%M:%S")


def is_noise(labels, line):
    """Business answers, and gateway lines that only repeat what booking-service already logged."""
    if BUSINESS.search(line):
        return True
    return labels.get("service_name") == "gateway" and re.search(r"seat|payment|circuit", line) is not None


def about(service, line):
    """Which service a log line is about: booking-service logs problems of the services it calls."""
    if "database unavailable" in line:
        return "postgres"
    if service in ("seat-service", "payment-service"):
        return service
    if service == "gateway":  # the gateway only calls booking-service (its other lines are dropped as noise)
        return "booking-service"
    lower = line.lower()
    if "payment" in lower:
        return "payment-service"
    if "seat" in lower:
        return "seat-service"
    return service


def problem_kind(line):
    """Short name for what went wrong, or None if the line is not a problem."""
    for pattern, kind in [
            (r"mode set to (slow|down|flaky)", r"switched to \1 mode on purpose"),
            (r"mode=down|is down \(demo mode\)", "down (demo mode)"),
            (r"mode=flaky", "random failures (flaky demo mode)"),
            (r"shutting down|stopped", "stopped"),
            (r"connection refused|connections to all backends failing", "not reachable"),
            (r"[Dd]eadline|DEADLINE_EXCEEDED|slow mode", "too slow"),
            (r"database unavailable", "database not reachable"),
            (r"-> OPEN|circuit OPEN|is OPEN", "circuit opened (consequence)"),
            (r"attempt \d+/\d+ failed", "calls failed and were retried")]:
        m = re.search(pattern, line)
        if m:
            return m.expand(kind)
    return None


def recovery_kind(line):
    """Short name for a sign that something works again, or None."""
    for pattern, kind in [(r"mode set to normal", "switched back to normal mode"),
                          (r"listening on port", "started again"),
                          (r"HALF_OPEN -> CLOSED", "circuit closed again"),
                          (r"succeeded on attempt", "a retry worked")]:
        if re.search(pattern, line):
            return kind
    return None


def build_facts(rows):
    """Per service: its problem episodes (start, end, what kind, how it recovered) and the state at the end.
    A problem after a recovery starts a new episode, so "slow, recovered, then down" stays two episodes."""
    episodes = {}  # service -> list of {"first", "last", "kinds", "recovered", "how"}
    last_confirmed = None
    for ns, labels, line in sorted(rows, key=lambda row: row[0]):
        if "confirmed" in line:  # a confirmed booking means seat-service, payment-service and postgres work
            last_confirmed = ns
            for eps in episodes.values():
                if eps[-1]["recovered"] is None:
                    eps[-1]["recovered"], eps[-1]["how"] = ns, "bookings confirmed again"
            continue
        target = about(labels.get("service_name", "?"), line)
        kind, fixed = problem_kind(line), recovery_kind(line)
        eps = episodes.get(target, [])
        if kind:
            if not eps or eps[-1]["recovered"] is not None:  # first problem, or a new one after a recovery
                eps = episodes.setdefault(target, [])
                eps.append({"first": ns, "last": ns, "kinds": [], "recovered": None, "how": ""})
            ep = eps[-1]
            ep["last"] = ns
            if kind not in ep["kinds"]:
                ep["kinds"].append(kind)
        elif fixed and eps and eps[-1]["recovered"] is None:
            eps[-1]["recovered"], eps[-1]["how"] = ns, fixed

    all_eps = sorted(((ep["first"], service, ep) for service, eps in episodes.items() for ep in eps),
                     key=lambda item: item[0])
    if not all_eps:
        return ["No problems found."]
    facts = [f"First service with problems: {all_eps[0][1]}."]
    for first, service, ep in all_eps:
        fact = f"{clock(first)} {service}: problem ({'; '.join(ep['kinds'])}), last seen {clock(ep['last'])}. "
        if ep["recovered"]:
            fact += f"Recovered at {clock(ep['recovered'])} ({ep['how']})."
        else:
            fact += "Not recovered."
        facts.append(fact)
    broken = [service for service, eps in episodes.items() if eps and eps[-1]["recovered"] is None]
    if broken:
        facts.append(f"At the end: still failing: {', '.join(broken)}.")
    else:
        facts.append("At the end: everything works again"
                     + (f" (last booking confirmed at {clock(last_confirmed)})." if last_confirmed else "."))
    return facts


def build_timeline(rows):
    """Group repeated messages: same service + same text (IDs and timings removed) -> one line with a count.
    A repeat after a pause longer than GROUP_GAP starts a new line, so "booking confirmed" before and
    after an outage stay two lines and the outage stays visible."""
    groups, open_group = [], {}  # open_group: key -> [first ns, last ns, count, service, level, text]
    for ns, labels, line in sorted(rows, key=lambda row: row[0]):
        service, level = labels.get("service_name", "?"), labels.get("severity_text", "")
        text = SECONDS.sub("<t>", ID.sub("<id>", simplify(line)))
        key = (service, text)
        g = open_group.get(key)
        if g and ns - g[1] <= GROUP_GAP * 10**9:
            g[1], g[2] = ns, g[2] + 1
        else:
            open_group[key] = [ns, ns, 1, service, level, text]
            groups.append(open_group[key])
    lines = [f"{clock(first)}{'' if n == 1 else f'-{clock(last)}'} {service} {level}"
             f"{'' if n == 1 else f' (x{n})'}: {text}"
             for first, last, n, service, level, text in groups]
    if len(lines) > MAX_TIMELINE:  # keep how it started and how it ends, cut the middle
        head = MAX_TIMELINE // 3
        tail = MAX_TIMELINE - head
        lines = lines[:head] + [f"... {len(lines) - MAX_TIMELINE} more events left out ..."] + lines[-tail:]
    return lines


def ask_ollama(prompt):
    """Ask the model for an explanation. Raises on timeout or error (the caller falls back)."""
    start = time.perf_counter()
    r = httpx.post(f"{OLLAMA_URL}/api/chat", timeout=OLLAMA_TIMEOUT, json={
        "model": OLLAMA_MODEL, "stream": False,
        "options": {"temperature": 0.2, "num_predict": 250},
        "messages": [{"role": "user", "content": prompt}]})
    r.raise_for_status()
    llm_duration.record(time.perf_counter() - start)
    return r.json()["message"]["content"].strip()


@app.get("/explain/health")
def health():
    return {"status": "ok"}


@app.get("/explain")
def explain(minutes: int = Query(10, ge=1, le=60, description="look this far back")):
    # 1. every error and warning in the window, plus the lines that show recovery
    services = '{service_name=~".+", service_name!="ai-explainer"}'
    try:
        rows = loki(f'{services} | severity_text=~"ERROR|WARN.*"', minutes, 1000, "forward")
        rows += loki(f'{services} | severity_text="INFO" |~ "{RECOVERY}"', minutes, 1000, "forward")
    except httpx.HTTPError as e:
        explanations.add(1, {"result": "loki_unavailable"})
        raise HTTPException(503, f"Loki not reachable: {e}")
    # 2. drop noise
    rows = [(ns, labels, line) for ns, labels, line in rows if not is_noise(labels, line)]
    if not any(labels.get("severity_text") == "ERROR" for _, labels, _ in rows):
        explanations.add(1, {"result": "no_errors"})
        return {"message": f"no errors in the last {minutes} minutes"}

    # 3. facts worked out by code, 4. short timeline
    facts = build_facts(rows)
    timeline = build_timeline(rows)

    # the most recent failed request, as extra detail for the UI (an all-zero trace_id means "not part of a request")
    failed = [(ns, labels) for ns, labels, _ in rows
              if labels.get("severity_text") == "ERROR" and labels.get("trace_id", "").strip("0")]
    request_lines, trace_id = [], None
    if failed:
        last_ns, labels = failed[-1]
        trace_id = labels["trace_id"]
        request_lines = [f'{clock(ns)} {lb.get("service_name", "?")} {lb.get("severity_text", "")}: {simplify(line)}'
                         for ns, lb, line in loki(f'{{service_name=~".+"}} | trace_id="{trace_id}"',
                                                  minutes, MAX_LINES, "forward")]

    # 5. ask the model; if it is slow or down, still return what we found
    prompt = PROMPT.format(minutes=minutes, facts="\n".join(facts), timeline="\n".join(timeline))
    try:
        explanation, ai_available = ask_ollama(prompt), True
        explanations.add(1, {"result": "explained"})
    except (httpx.HTTPError, KeyError) as e:
        reason = type(e).__name__
        if isinstance(e, httpx.HTTPStatusError):
            reason = f"{e.response.status_code} {e.response.text[:200]}"
        explanation, ai_available = f"AI not available ({reason}), here are the facts and the timeline", False
        explanations.add(1, {"result": "ai_unavailable"})
        log.warning("Ollama not available: %s", reason)

    # 6. log it, so the explanation is in Loki/Grafana next to the errors
    log.info("explanation for the last %d minutes (latest failed trace %s): %s",
             minutes, trace_id, explanation.replace("\n", " "))
    return {"minutes": minutes, "ai_available": ai_available, "model": OLLAMA_MODEL,
            "explanation": explanation, "facts": facts, "timeline": timeline,
            "latest_failed_trace_id": trace_id, "latest_failed_request": request_lines}