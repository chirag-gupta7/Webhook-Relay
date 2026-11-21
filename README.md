# Webhook Delivery Relay

A hand-built, production-oriented Flask service that receives GitHub webhooks,
verifies their HMAC signatures, persists them in PostgreSQL, and delivers them
asynchronously to configured destinations through Redis/RQ. Failed deliveries are
retried on a durable schedule, then dead-lettered for authenticated operator replay.

This repository is a **learning project built by hand**. Every component — signature
verification, atomic deduplication, row locking, leases, backoff, reconciliation, SSRF
defense, CSRF protection, structured logging, migrations, and the multi-process
deployment — was implemented deliberately to understand the concept behind it, not
generated from a framework template. This README documents not only *what* the code
does but *how it was built* and *why every design decision was made*.

The system provides **at-least-once delivery**. It does not claim exactly-once HTTP
delivery: a worker can crash after a destination accepted a request but before the
success was committed, so the destination may see the same event twice. Every
outbound request carries a stable idempotency key so destinations can deduplicate.

---

## Table of contents

- [Part 1 — What this project is and why it exists](#part-1--what-this-project-is-and-why-it-exists)
- [Part 2 — The concepts, explained from first principles](#part-2--the-concepts-explained-from-first-principles)
- [Part 3 — Architecture and data flow](#part-3--architecture-and-data-flow)
- [Part 4 — Technology stack and why each piece was chosen](#part-4--technology-stack-and-why-each-piece-was-chosen)
- [Part 5 — Repository layout, file by file](#part-5--repository-layout-file-by-file)
- [Part 6 — Data model in detail](#part-6--data-model-in-detail)
- [Part 7 — End-to-end flows, step by step](#part-7--end-to-end-flows-step-by-step)
- [Part 8 — How this project was built (the build order)](#part-8--how-this-project-was-built-the-build-order)
- [Part 9 — Design decisions, failure analysis, and tradeoffs](#part-9--design-decisions-failure-analysis-and-tradeoffs)
- [Part 10 — Security design](#part-10--security-design)
- [Part 11 — Local installation and running](#part-11--local-installation-and-running)
- [Part 12 — Testing](#part-12--testing)
- [Part 13 — Deployment](#part-13--deployment)
- [Part 14 — Demonstration walkthrough](#part-14--demonstration-walkthrough)
- [Part 15 — Interview explanation](#part-15--interview-explanation)
- [Part 16 — Known limitations](#part-16--known-limitations)
- [Part 17 — Concept-to-code map and learning takeaways](#part-17--concept-to-code-map-and-learning-takeaways)

---

## Part 1 — What this project is and why it exists

### 1.1 The problem

Receiving a webhook and delivering it downstream are **two different reliability
problems** that are easy to accidentally mix together.

A naive relay does something like this:

```text
receive HTTP POST -> call downstream HTTP endpoint -> return 200 to GitHub
```

That design has several failure modes:

- If the downstream call is slow, GitHub times out and retries the webhook. Now you
  have duplicates you did not plan for.
- If the process crashes after accepting the request but before the downstream call,
  the event is lost forever.
- If Redis (used as a queue) is down at the exact moment the event arrives, the event
  is dropped or the response hangs.
- If delivery keeps failing, the relay retries forever with no dead-letter path, or
  gives up after one try with no audit trail.

This project separates the two concerns:

- **Ingestion** is fast and durable: verify, deduplicate, commit to PostgreSQL, reply.
- **Delivery** is asynchronous and observable: a queue dispatches work, workers make
  the HTTP call, the database records every attempt.
- **Recovery** is independent: a scheduler reconciles what PostgreSQL says is owed
  against what is actually queued, so a lost enqueue or a dead worker is healed.

### 1.2 The goals the implementation had to satisfy

1. **Never lose an accepted event.** The database commit is the acknowledgement point.
2. **Deduplicate upstream retries.** GitHub redelivers on timeout; the same delivery ID
   must never create two rows, even under concurrency.
3. **Authenticate the sender.** Verify the HMAC signature over the *raw bytes* GitHub
   signed.
4. **Deliver asynchronously** so a slow or broken destination cannot block ingestion.
5. **Retry with backoff** and a hard attempt budget, then dead-letter.
6. **Recover from crashes and outages** without a transactional outbox or extra broker.
7. **Expose an operator UI** to inspect history and manually replay dead letters.
8. **Be secure by default** against forged signatures, SSRF, CSRF, and credential leaks.
9. **Be observable** with structured logs, health checks, and metrics.

---

## Part 2 — The concepts, explained from first principles

This part is the "what I learned by building it" section. Each concept is explained in
terms of what problem it solves, how it is implemented here, and where to find it.

### 2.1 Webhooks and HMAC-SHA256 signature verification

**The concept.** A webhook is an HTTP callback: GitHub sends a `POST` to your URL when
something happens. Because anyone on the internet can POST to your URL, you must prove
the request actually came from GitHub and was not tampered with. GitHub and you share a
secret. GitHub computes an HMAC-SHA256 over the **exact raw bytes** of the body and puts
it in `X-Hub-Signature-256: sha256=<64 hex chars>`.

**Why raw bytes matter.** If you parse JSON and re-serialize it, whitespace and key order
change, the HMAC no longer matches, and verification fails. So the receiver reads the
body once with `request.get_data(cache=True)` and verifies that exact byte string before
doing anything else with it.

**Why constant-time comparison.** `==` on strings can leak timing information (it may
stop comparing at the first differing byte). `hmac.compare_digest` compares in constant
time, so an attacker cannot learn the secret byte-by-byte.

**Implementation** — `app/security.py`:

```python
_SIGNATURE_RE = re.compile(r"^sha256=([0-9a-fA-F]{64})$")

def verify_signature(secret, raw_body, received_signature):
    if not secret or not raw_body or not received_signature:
        return False
    match = _SIGNATURE_RE.match(received_signature.strip())
    if match is None:
        return False
    expected = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, match.group(1).lower())
```

The strict regex rejects malformed, wrong-prefix, and wrong-length signatures before
any comparison. `sign_body` is the matching helper used by the demo script and tests to
produce GitHub-compatible signatures.

The secret (`Destination.secret_token`) is **inbound only**: it is never sent outbound,
never logged, and never rendered in the dashboard.

### 2.2 Idempotency, deduplication, and `INSERT ... ON CONFLICT DO NOTHING`

**The concept.** Network retries are normal. GitHub may send the same delivery more than
once. An *idempotent* operation produces the same result whether it runs once or many
times. Deduplication means recognizing a repeat and not creating a second record.

**The naive approach and its race.** Check "does this delivery ID exist?" then insert.
Two concurrent requests both check, both see nothing, both insert — you get duplicates.
A pre-check is not authority.

**The correct approach.** Put a unique constraint on `(source, source_id)` and let the
database enforce it with a single atomic statement:

```sql
INSERT INTO incoming_webhooks (source, source_id, payload, status, cycle)
VALUES (..., 'delivery-1', ..., 'active', 1)
ON CONFLICT (source, source_id) DO NOTHING
RETURNING id;
```

The database either inserts one row and returns the new ID, or returns no ID because a
row already exists. There is no gap between check and insert, so concurrency is safe.
The receiver returns `202 Accepted` for a new event and `200 duplicate` for a repeat.
This is implemented with SQLAlchemy's PostgreSQL `insert()` dialect in
`app/routes/webhooks.py` (`pg_insert(...).on_conflict_do_nothing(...).returning(...)`).

The same idea appears in outbound delivery: an `Idempotency-Key` header
(`source:delivery_id`) lets the *destination* deduplicate if it ever receives the same
event twice.

### 2.3 Queues, brokers, and "the database is the source of truth"

**The concept.** A queue decouples receiving from processing. Ingestion drops a small
job ("deliver webhook #42") onto a Redis-backed RQ queue and replies immediately. A
separate worker process picks jobs up and does the slow HTTP call. This is a classic
producer/consumer design.

**The subtle problem.** Redis and PostgreSQL are two separate systems. A commit can
succeed in PostgreSQL while the enqueue into Redis fails (Redis down, network blip).
If Redis were the source of truth, the event would be lost. The design decision here:

> PostgreSQL is the authoritative ledger of accepted events and owed work. Redis/RQ
> is only an acceleration/dispatch mechanism.

So `enqueue_delivery` is **best-effort**: it fails fast during a Redis outage and the
webhook simply stays `active` in PostgreSQL. A periodic reconciler later finds active
webhooks with no attempt (or a due retry) and enqueues them. This is how the "DB commit
succeeded but Redis enqueue failed" gap is closed without a transactional outbox.

### 2.4 The Flask application factory, blueprints, and config classes

**Application factory** (`create_app` in `app/__init__.py`) builds a fresh `Flask`
instance per call. Benefits: tests can create multiple apps with different config
(overrides), and there is no single global app object with mutated state.

**Blueprints** are Flask's way of grouping routes into reusable modules:
`auth_bp` (login/logout), `dashboard_bp` (operator UI), `webhooks_bp` (ingestion API),
`health_bp` (health/metrics). They are registered on the app in `create_app`.

**Config classes** (`app/config.py`): a base `Config` reads environment variables with
small helpers (`env_bool`, `env_int`, `env_float`), and `DevelopmentConfig`,
`TestingConfig`, `ProductionConfig` override it. `CONFIG_MAP` selects one from `APP_ENV`.
Production adds validation: missing `SECRET_KEY` or `ADMIN_PASSWORD_HASH`, or insecure
cookie settings, cause startup to fail rather than silently running insecurely.

`resolve_admin_password_hash` lets development use a plain `ADMIN_PASSWORD` (hashed at
startup) while production requires a precomputed `ADMIN_PASSWORD_HASH`.

### 2.5 ORM models and migrations

**SQLAlchemy 2 declarative models** (`app/models.py`) map Python classes to tables.
Relationships are expressed as foreign keys, plus explicit unique constraints, check
constraints, and indexes declared in `__table_args__`.

**Alembic/Flask-Migrate** manage schema versions. `migrations/env.py` loads `.env`, wires
the database URL from `Config`, and uses `db.metadata` for autogenerate support. The
migration chain is:

```text
ba5bf13149a7 -> fb1f5c1dc45e -> 1cba893ec847 -> 7c1e9b2a4f60
```

The final migration, `7c1e9b2a4f60_harden_delivery_workflow.py`, is a real-world lesson
in evolving a schema safely: it renames typo columns (`responce_code`,
`responce_message`), renames `created_at` to `attempted_at`, converts naive timestamps
to timezone-aware ones with `... AT TIME ZONE 'UTC'`, converts a string response code
to an integer using a guarded regex `CASE`, adds `cycle`, `duration_ms`,
`lease_expires_at`, the composite unique constraint, new indexes, check constraints,
and the `manual_retry` audit table. Its `downgrade()` carefully reverses every step.
This teaches that a migration is a *versioned, reversible program*, not just a SQL dump.

### 2.6 Row-level locking, leases, and two-phase delivery

This is the heart of the concurrency design.

**Why lock?** Two workers may pull duplicate RQ jobs for the same webhook. Only one may
own a given attempt. PostgreSQL row locks serialize the bookkeeping.

**`SELECT ... FOR UPDATE`** locks the webhook row inside a short transaction. In
`claim_delivery` (`app/delivery.py`), the worker:

1. Locks the webhook row.
2. Refuses it if it is no longer `active`.
3. Inspects the latest attempt: refuses an active lease (`already_processing`), respects
   a not-yet-due backoff (`not_due`), recovers stale `processing`/`pending` attempts.
4. Reserves the next attempt number, inserts a `processing` attempt with a
   `lease_expires_at` timestamp, **captures the claim data via `flush()`**, and commits.
5. The row lock is released **before** the network call — the HTTP request never runs
   while a DB lock is held.

**The lease** is a timeout on ownership. If a worker crashes after claiming, its attempt
stays `processing` with a lease that eventually expires. The reconciler (or the next
claim) finalizes an expired lease as failed with `worker_lease_expired` and schedules the
next retry. This is how a "lost worker" is detected without a heartbeat subsystem.

**Two-phase finalize.** After the HTTP call, `record_delivery_success` /
`record_delivery_failure` lock both the attempt and webhook rows, verify the attempt is
still `processing`, and write the result. If another process already recovered the
attempt, the late worker gets `stale_attempt` and does not overwrite history.
`sanitize_text` strips control characters, collapses whitespace, and caps text at 500
characters so no secret or huge response body is stored in logs/DB.

### 2.7 Retry backoff and dead-letter queues

**Backoff** means waiting progressively longer between retries so a struggling
destination is not hammered. `app/retry.py` defines exactly five attempts per cycle
(the first attempt plus four retries) with delays:

| Failed attempt | Wait before next |
|----------------|------------------|
| 1 | 1 minute |
| 2 | 5 minutes |
| 3 | 30 minutes |
| 4 | 2 hours |
| 5 | none — `dead_letter` |

`calculate_next_retry(attempt_number, now)` is deterministic and timezone-aware; it
returns `None` when the budget is spent. The next time is persisted in
`next_retry_at` in PostgreSQL. **The database is the durable timer** — RQ's delayed-job
scheduling is not relied upon, because a delayed job living only in Redis would be lost
in an outage.

**Dead-letter queue (DLQ).** After five failed attempts the webhook becomes
`dead_letter`. All five attempt records are preserved as a forensic history. Operators
can inspect and replay from the dashboard, which creates a new *cycle* with a fresh
five-attempt budget rather than deleting history and starting over.

### 2.8 Reconciliation — healing the DB/Redis gap

The dangerous window is:

```text
PostgreSQL COMMIT succeeded  ->  Redis enqueue failed
```

The event is durable but no job exists. `app/reconciler.py` runs periodically
(`scheduler.py`) or on demand (`flask relay reconcile`). One pass:

1. **Recover expired leases** — finalize `processing` attempts whose lease elapsed.
2. **Repair inconsistent statuses** — e.g. an `active` webhook whose latest attempt is
   `delivered`, or a failed final attempt with no `next_retry_at` (should be dead-letter).
3. **Find due work** — active webhooks with no attempt, a `pending` attempt, a `failed`
   attempt whose `next_retry_at` is due, or a `processing` attempt with an expired lease.
4. **Enqueue** each eligible webhook (best-effort, with dedupe).
5. **Log counts** (due/enqueued/failed) as structured events.

`find_due_webhook_ids` uses a SQL window function (`row_number() over (partition by
webhook, cycle order by attempt_number desc)`) to pick only the latest attempt per
cycle. Duplicate scanner passes and duplicate RQ jobs are safe because the DB claim
rejects them.

### 2.9 Manual retries, cycles, and audit

Only `dead_letter` events can be replayed. `start_manual_retry` uses a single guarded
SQL update:

```sql
UPDATE incoming_webhooks
SET status = 'active', cycle = cycle + 1
WHERE id = :id AND status = 'dead_letter'
RETURNING cycle;
```

Exactly one concurrent request can win the `WHERE status = 'dead_letter'` predicate, so
concurrent clicks are idempotent. A `ManualRetry` row records the actor, new cycle, and
timestamp. The outbound idempotency key stays `source:delivery_id` across cycles because
it identifies the *same upstream event* — destinations that enforce idempotency should
treat a replay as a duplicate.

### 2.10 SSRF defense and DNS rebinding

**SSRF (Server-Side Request Forgery)** is when an attacker makes your server issue HTTP
requests to internal/private resources. Here the destination URL is operator-controlled,
but the code still validates it as a matter of defense in depth.

`app/url_safety.py`:

- allow only `http`/`https`, require HTTPS in production;
- reject credentials embedded in the URL;
- reject known cloud metadata hostnames (`metadata`, `metadata.google.internal`, etc.);
- resolve DNS with `socket.getaddrinfo` and require **all** resolved addresses to be
  public — block private, loopback, link-local, reserved, multicast, unspecified, and
  IPv4-mapped IPv6 forms;
- `allow_private=True` (dev/compose only) relaxes the IP check for local demos.

The delivery client uses `allow_redirects=False`, so a public URL cannot 3xx-redirect to
an internal address. `safe_display_url` strips userinfo, query strings, and fragments
before any URL is shown in logs or the dashboard.

**Documented limitation:** `requests` resolves DNS again when it connects, so there is a
small TOCTOU (time-of-check-time-of-use) window for DNS rebinding. Fully closing it
requires pinning the validated IP while preserving TLS SNI/certificate verification.

### 2.11 CSRF, session auth, and rate limiting

**Session auth** — a single operator account. `app/auth.py` stores the username in the
session. The password is checked with `check_password_hash`; username comparison uses
`hmac.compare_digest`, and the hash check always runs even for a wrong username to avoid
timing leakage. Cookies are `HttpOnly`, `SameSite=Lax`, and `Secure` in production.

**CSRF (Cross-Site Request Forgery)** — an attacker tricking a logged-in user's browser
into submitting a state-changing form. `get_csrf_token` stores a random token in the
session; every state-changing request must include it as a form field or
`X-CSRF-Token` header. `protect_csrf` compares with `compare_digest` and aborts `400` on
mismatch. Login and logout are protected too.

**Rate limiting** — `app/ratelimit.py` implements a Redis fixed-window counter:
`ratelimit:<key>:<bucket>` where bucket is `int(time.time() // window_seconds)`. `INCR`
plus `EXPIRE` on first hit. It **fails open** on Redis errors so an outage never drops
valid traffic. Applied per source on ingestion and per client IP on login.

### 2.12 Structured logging, health checks, and metrics

**Structured JSON logs** — `app/logging_config.py` defines a `JsonFormatter` that emits a
fixed whitelist of extra fields (`event`, `webhook_id`, `cycle`, `attempt_number`,
`source`, `delivery_id`, `duration_ms`, `outcome`, `http_status`, `error_category`, ...).
Payloads, signatures, response bodies, and secrets are never logged.

**Health endpoints** — `app/routes/health.py`:
- `GET /healthz` — liveness, no dependencies.
- `GET /readyz` — DB `SELECT 1` and Redis `PING`; `503` if either fails.
- `GET /metrics` — Prometheus text metrics computed from PostgreSQL: webhook counts,
  attempt counts, delivery duration sum/count, dead-letter count, uptime.

**Security headers** — added in `create_app.after_request`: `X-Content-Type-Options:
nosniff`, `X-Frame-Options: DENY`, `Referrer-Policy: no-referrer`, a restrictive CSP, and
HSTS when secure cookies are on. Dashboard/login responses get `Cache-Control: no-store`.

### 2.13 Multi-process architecture

The system runs as separate processes, each with one job:

- **Web** (`run.py`, Gunicorn in production) — ingestion + dashboard + health/metrics.
- **Worker** (`worker.py`) — blocks on Redis dequeue and runs delivery jobs. Uses
  `socket_timeout=None` because it must block; chooses `SimpleWorker` on Windows and
  `Worker` on Linux.
- **Scheduler** (`scheduler.py`) — loops every `SCHEDULER_POLL_SECONDS` running
  reconciliation, or runs once with `--once` for cron.

Separating them means a slow delivery can never exhaust the web server, and the worker's
blocking Redis connection never affects the web app's fail-fast Redis timeouts.

---

## Part 3 — Architecture and data flow

### 3.1 Component diagram

```mermaid
flowchart TD
    GH[GitHub] -->|POST + X-Hub-Signature-256| WEB[Flask receiver]
    WEB --> HMAC[HMAC-SHA256 verification]
    HMAC --> RATE[Per-source rate limit]
    RATE --> DEDUPE[Atomic insert<br/>ON CONFLICT DO NOTHING]
    DEDUPE --> PG[(PostgreSQL)]
    DEDUPE -->|best effort| REDIS[(Redis / RQ)]
    REDIS --> WORKER[RQ worker]
    WORKER --> CLAIM[Claim attempt<br/>short DB lock]
    CLAIM --> HTTP[Outbound HTTPS POST<br/>no redirects]
    HTTP -->|2xx| OK[Attempt delivered<br/>webhook delivered]
    HTTP -->|non-2xx / error| FAIL[Attempt failed]
    FAIL --> SCHED[calculate_next_retry<br/>1m, 5m, 30m, 2h]
    SCHED -->|attempt < 5| PG
    SCHED -->|attempt 5| DEAD[dead_letter]
    PG --> SCANNER[Scheduler / reconciler]
    SCANNER -->|never-enqueued, due,<br/>or expired lease| REDIS
    DASH[Dashboard + manual retry] --> PG
    DASH -->|new cycle| REDIS
```

### 3.2 Text form

```text
GitHub
   |
   v
Flask receiver
   +--> rate limit
   +--> HMAC verification
   +--> PostgreSQL atomic insert (source, delivery ID)
   +--> Redis/RQ enqueue (best effort)
             |
             v
         RQ worker
             |
             v
      Destination server
      +------+------+
      |             |
   2xx            failure
      |             |
  delivered    retry schedule
                  |
             attempt 5 -> dead_letter
                  |
             manual replay -> new cycle
```

### 3.3 Webhook status state machine

```text
                 (new, accepted)
                       |
                       v
                    ACTIVE --- attempt 5 fails / destination gone ---> DEAD_LETTER
                    /   \
           attempt    attempt
           succeeds    fails
              |           |
              v           v
          DELIVERED     ACTIVE (next_retry_at set)
                            |
                       scheduler re-enqueues -> ACTIVE
                            |
                       manual replay (only from DEAD_LETTER)
                            |
                            v
                       ACTIVE, cycle + 1
```

### 3.4 Attempt status state machine

```text
   pending -> processing -> delivered
                |
                +-> failed -> (retry scheduled, webhook stays active)
                |
                +-> failed with next_retry_at = NULL (dead-letter / no retry)
```

A `processing` attempt holds a lease; an expired lease is recovered to `failed` with
`worker_lease_expired`.

---

## Part 4 — Technology stack and why each piece was chosen

| Component | Choice | Why |
|-----------|--------|-----|
| Language | Python 3.12+ (3.12.11 in deployment) | Modern typing, broad library support |
| Web framework | Flask 3.1.3 | Small, explicit, good for learning the request lifecycle |
| ORM | SQLAlchemy 2.0.51 | Expressive queries, row locks, PostgreSQL dialect features |
| DB | PostgreSQL 16 | `ON CONFLICT`, `FOR UPDATE`, `TIMESTAMPTZ`, JSONB, real concurrency |
| Migrations | Alembic 1.19 / Flask-Migrate 4.0.5 | Versioned, reversible schema changes |
| Queue | Redis 7 + RQ 2.12 | Simple, well-understood producer/consumer; blocking dequeue |
| HTTP client | requests 2.34 | Timeouts, streaming responses, redirect control |
| Driver | psycopg2-binary 2.9 | Mature PostgreSQL driver |
| Config loading | python-dotenv 1.2 | `.env` for local dev, env vars for production |
| Server | Gunicorn 23 | Multi-worker production WSGI server on Linux |
| UI | Jinja2 templates + plain CSS | No frontend build step; easy to inspect |
| Tests | pytest 8 + pytest-mock + fakeredis | Isolated Redis, real PostgreSQL for locking semantics |
| Lint | ruff 0.17 | Fast linting/import sorting |

**Why PostgreSQL for locking, not Redis?** Row-level `FOR UPDATE` locks give us
correctness under real concurrency. Redis locks would need careful distributed-lock
semantics; the database already provides transactional row locks and is the source of
truth, so using it for claims keeps correctness in one place.

---

## Part 5 — Repository layout, file by file

### Entry points

- **`run.py`** — loads `.env`, builds the app with `create_app()`, and runs the Flask
  development server on `HOST`/`PORT` (default `127.0.0.1:5000`). In production Gunicorn
  imports `runner` from this module.
- **`worker.py`** — builds the app, creates a Redis connection with a long/blocking
  socket timeout, defines the `webhooks` queue, selects `SimpleWorker` on Windows or
  `Worker` elsewhere, logs `worker_started`, and calls `work()`.
- **`scheduler.py`** — reconciliation loop. `--once` runs one pass and exits (cron
  friendly); otherwise it loops on `SCHEDULER_POLL_SECONDS`, logging each pass and
  swallowing exceptions so the loop survives transient failures.

### `app/` — the application package

- **`app/__init__.py`** — the application factory. Selects config, configures logging,
  resolves the admin password hash, enforces production guards, initializes `db` and
  `migrate`, builds the Redis connection (short timeouts for fail-fast ingestion) and
  the delivery queue, optionally installs `ProxyFix`, registers all four blueprints and
  CLI commands, installs template context/filters, defines `/` redirect, request timing,
  the `after_request` security-header hook, and JSON/HTML error handlers for 400/404/405/413/500.
- **`app/config.py`** — env helpers plus `Config`, `DevelopmentConfig`, `TestingConfig`,
  `ProductionConfig`, `CONFIG_MAP`, and `resolve_admin_password_hash`.
- **`app/extensions.py`** — creates the shared `db = SQLAlchemy()` and `migrate = Migrate()`
  extension objects (defined separately to avoid circular imports).
- **`app/models.py`** — the four models: `IncomingWebhook`, `Destination`, `RetryAttempt`,
  `ManualRetry`, with their constraints and indexes. `utcnow()` returns timezone-aware UTC.
- **`app/security.py`** — `verify_signature`, `sign_body`, and the strict signature regex.
- **`app/ratelimit.py`** — `check_rate_limit`, a fail-open fixed-window Redis counter.
- **`app/url_safety.py`** — `validate_destination_url`, DNS/SSRF checks, `safe_display_url`,
  and the `UnsafeDestinationError` / `DestinationResolutionError` exception types.
- **`app/queueing.py`** — `enqueue_delivery`: computes a per-cycle/attempt job identity,
  takes a short Redis dedupe lock (`SET NX EX`), enqueues `app.jobs.deliver_webhook`, and
  cleans up the lock on failure.
- **`app/delivery.py`** — the concurrency core: `claim_delivery`, `_load_locked`,
  `record_delivery_success`, `record_delivery_failure`, `start_manual_retry`, and
  `sanitize_text`, plus the `DeliveryClaim` / `ClaimResult` / `ManualRetryResult` dataclasses.
- **`app/jobs.py`** — `deliver_webhook`, the RQ entry point. Creates an app context if
  needed, claims the attempt, validates the URL, builds outbound headers, POSTs with
  timeouts/no redirects/streaming, categorizes exceptions, records the outcome, and logs.
- **`app/retry.py`** — `MAX_ATTEMPTS = 5`, `RETRY_DELAYS_SECONDS`, `utcnow`, and
  `calculate_next_retry`.
- **`app/reconciler.py`** — `recover_expired_leases`, `repair_inconsistent_webhooks`,
  `find_due_webhook_ids`, and `reconcile_deliveries`.
- **`app/logging_config.py`** — `JsonFormatter` and `configure_logging` with the field
  whitelist.
- **`app/auth.py`** — `auth_bp`, CSRF helpers, `login_required`, login/logout routes.
- **`app/cli.py`** — `register_cli`: the `flask relay` command group:
  `add-destination`, `list-destinations`, `reconcile`, `deliver`, `make-due`,
  `disable-destination`.
- **`app/routes/webhooks.py`** — `webhooks_bp`: the `POST /webhooks/<source>` ingestion
  endpoint.
- **`app/routes/dashboard.py`** — `dashboard_bp`: overview, webhook list, detail, dead
  letters, and the retry action.
- **`app/routes/health.py`** — `health_bp`: `/healthz`, `/readyz`, `/metrics`.
- **`app/routes/__init__.py`** — makes `routes` a package.
- **`app/templates/`** — `base.html`, `login.html`, `overview.html`, `webhooks.html`,
  `webhook_detail.html`, `dead_letters.html`, `error.html`.
- **`app/static/style.css`** — all dashboard styling; no JS build tooling.

### Other directories and files

- **`migrations/`** — Alembic environment (`env.py`), `script.py.mako`, `README`, a local
  `alembic.ini`, and the four revision files under `versions/`.
- **`tests/`** — nine test modules plus `conftest.py` with fixtures (see Part 12).
- **`scripts/send_test_webhook.py`** — signs and sends a GitHub-style webhook locally.
- **`scripts/demo_receiver.py`** — a tiny `http.server` that prints received delivery
  headers and returns a configurable status code (200 or 500) for demos.
- **`Dockerfile`** — `python:3.12-slim`, non-root user `relay` (uid 10001), installs
  requirements, runs `flask db upgrade` then Gunicorn.
- **`docker-compose.yml`** — services: `db` (postgres:16), `redis` (redis:7), `app`
  (Gunicorn on :8000), `worker`, `scheduler`; healthchecks, named volumes, and a shared
  `x-app-environment` anchor.
- **`render.yaml`** — production blueprint: one web service and two worker services
  (delivery worker + scheduler) with managed env vars.
- **`requirements.txt` / `requirements-dev.txt`** — pinned runtime and test dependencies.
- **`pyproject.toml`** — pytest and ruff configuration (line length 100, target py312).
- **`.env.example`** — documented placeholders for every setting; `.env` is gitignored.
- **`.gitignore` / `.dockerignore`** — keep secrets, venv, caches, and build artifacts out.

---

## Part 6 — Data model in detail

### 6.1 Entity relationship diagram

```mermaid
erDiagram
    INCOMING_WEBHOOKS ||--o{ RETRY_ATTEMPT : has
    DESTINATION ||--o{ RETRY_ATTEMPT : targeted_by
    INCOMING_WEBHOOKS ||--o{ MANUAL_RETRY : audited_by

    INCOMING_WEBHOOKS {
        int id PK
        string source
        string source_id
        jsonb payload
        timestamptz received_at
        enum status "active|delivered|dead_letter"
        int cycle
    }
    DESTINATION {
        int id PK
        string source UK
        string url
        string secret_token
        bool is_active
    }
    RETRY_ATTEMPT {
        int id PK
        int incoming_webhook_id FK
        int destination_id FK
        int cycle
        int attempt_number
        enum status "pending|processing|delivered|failed"
        int response_code
        text response_message
        text error_message
        timestamptz attempted_at
        int duration_ms
        timestamptz next_retry_at
        timestamptz lease_expires_at
    }
    MANUAL_RETRY {
        int id PK
        int incoming_webhook_id FK
        string actor
        int new_cycle
        timestamptz created_at
    }
```

### 6.2 Table and column meanings

**`incoming_webhooks`** — the authoritative ledger of accepted events.

| Column | Meaning |
|--------|---------|
| `id` | Primary key, used in job arguments and URLs |
| `source` | Destination key from the URL path (`/webhooks/github`) |
| `source_id` | Upstream `X-GitHub-Delivery` ID; unique with `source` |
| `payload` | JSONB body; preserved as parsed JSON |
| `received_at` | Timezone-aware UTC acceptance time (`server_default now()`) |
| `status` | `active`, `delivered`, or `dead_letter` |
| `cycle` | Delivery cycle; starts at 1, incremented by manual replay |

**`destination`** — one row per source; where to deliver and the inbound secret.

| Column | Meaning |
|--------|---------|
| `source` | Unique key matching the webhook source |
| `url` | Outbound URL (up to 2048 chars) |
| `secret_token` | Inbound HMAC secret — never sent, logged, or displayed |
| `is_active` | Allows disabling a source without deleting history |

**`retry_attempt`** — immutable-ish history of every delivery attempt.

| Column | Meaning |
|--------|---------|
| `incoming_webhook_id`, `destination_id` | Foreign keys to webhook and destination |
| `cycle`, `attempt_number` | Position in a cycle; unique as a triple with webhook ID |
| `status` | `pending`, `processing`, `delivered`, `failed` |
| `response_code`, `response_message` | Sanitized destination HTTP result (code stored as int) |
| `error_message` | Sanitized failure category/detail |
| `attempted_at` | When the attempt was reserved |
| `duration_ms` | How long the HTTP call took |
| `next_retry_at` | Durable timer for the next attempt; `NULL` means no more retries |
| `lease_expires_at` | Ownership lease while `processing` |

**`manual_retry`** — audit trail of operator replays.

| Column | Meaning |
|--------|---------|
| `incoming_webhook_id` | Webhook that was replayed |
| `actor` | Operator username (truncated to 150 chars) |
| `new_cycle` | Cycle created by the replay |
| `created_at` | Timestamp of the action |

### 6.3 Integrity rules

- `UNIQUE (source, source_id)` prevents duplicate upstream deliveries.
- `UNIQUE (incoming_webhook_id, cycle, attempt_number)` prevents double attempt numbers.
- Check constraints enforce `cycle >= 1`, `attempt_number >= 1`, and
  `duration_ms IS NULL OR duration_ms >= 0`.
- Foreign keys tie attempts/audits to their webhook (and attempts to a destination).
- Indexes support status dashboards, per-source history, due retries, and lease recovery:
  `(status, next_retry_at)`, `(status, lease_expires_at)`, `(incoming_webhook_id, cycle)`,
  `(status, received_at)`, `(source, received_at)`.
- All timestamps are timezone-aware UTC (`TIMESTAMPTZ`).
- **Attempt history is never deleted to reset retries.** Replay opens a new cycle and
  preserves all prior attempts.

---

## Part 7 — End-to-end flows, step by step

### 7.1 Ingestion (`POST /webhooks/<source>`)

1. Read the raw body once with `request.get_data(cache=True)`.
2. Look up an active `Destination` for the path `source`; `404` if none or disabled.
3. Require `X-Hub-Signature-256`; `401` if missing or invalid (verified over raw bytes).
4. Require a non-empty `X-GitHub-Delivery` of at most 255 chars; `400` otherwise.
5. Apply the per-source Redis rate limit (fail-open); `429` with `Retry-After: 60` if over.
6. Parse the body as JSON; require a JSON object; `400` otherwise.
7. Atomic `INSERT ... ON CONFLICT DO NOTHING RETURNING id` and **commit**.
8. If no ID returned: log `webhook_duplicate` and return `200 {"status":"duplicate"}`.
9. If inserted: best-effort `enqueue_delivery(webhook_id)`, log acceptance with the
   outcome (`enqueued` or `pending_reconciliation`), return `202` with the new ID and a
   `queued` boolean.

Response codes: `202` accepted, `200` duplicate, `401` missing/invalid signature,
`400` invalid delivery ID/JSON, `404` unknown or disabled source, `429` rate limit,
`413` oversized body (`MAX_CONTENT_LENGTH`).

### 7.2 Delivery (`app.jobs.deliver_webhook`)

1. If there is no Flask app context (normal worker case), create one with `create_app()`.
2. `claim_delivery(webhook_id)` — lock, check status/lease/backoff, reserve attempt,
   insert a `processing` attempt with a lease, commit. Any non-`claimed` status is a
   logged skip (`already_delivered`, `not_due`, `webhook_delivered`, etc.).
3. `validate_destination_url(...)` — an `UnsafeDestinationError` dead-letters immediately
   (non-retryable); a `DestinationResolutionError` schedules a retry.
4. Build headers: `User-Agent`, `Idempotency-Key` and `X-Webhook-Relay-Delivery`
   (both `source:delivery_id`, stable across retries and cycles), `X-Webhook-Relay-Cycle`,
   `X-Webhook-Relay-Attempt`, `X-GitHub-Delivery`.
5. `requests.post(..., timeout=(connect, read), allow_redirects=False, stream=True)`.
6. Read at most 500 bytes of the response as a preview and close the response.
7. `2xx` -> `record_delivery_success` (attempt `delivered`, webhook `delivered`, clear
   timers/lease). Anything else -> `record_delivery_failure` with category
   `http_<code>` and a retry if budget remains.
8. Exceptions are categorized (`timeout`, `connection_error`, `request_error`,
   `unexpected_error`) without leaking secret details.
9. Log `delivery_finished` with sanitized metadata; `finally: db.session.remove()`.

### 7.3 Retry and dead-letter

1. A failed attempt gets `next_retry_at = calculate_next_retry(attempt_number, now)`.
2. The webhook stays `active`; no new job is created immediately.
3. The scheduler's reconcile pass finds it when `next_retry_at <= now` and enqueues it.
4. The next claim reserves attempt N+1. On attempt 5, `calculate_next_retry` returns
   `None`, so `record_delivery_failure` sets the webhook to `dead_letter`.
5. No sixth automatic attempt is ever created.

### 7.4 Crash recovery / the Redis gap

- **Commit succeeded, enqueue failed:** the webhook is active with no attempt; the
  reconciler finds and enqueues it.
- **Worker died mid-flight:** its attempt is `processing` with a lease. After expiry,
  `recover_expired_leases` (or a fresh claim) marks it `failed` with
  `worker_lease_expired` and schedules the next retry — or dead-letters attempt 5.
- **Crash between two writes:** `repair_inconsistent_webhooks` reconciles webhook status
  with the latest attempt status.
- **Duplicate RQ jobs:** only one worker can claim an attempt; the rest get skips.

### 7.5 Manual replay

1. Operator clicks Retry on a dead-lettered event in the dashboard.
2. `start_manual_retry(webhook_id, actor)` runs the guarded `UPDATE ... WHERE status =
   'dead_letter' RETURNING cycle`; concurrent second click wins nothing.
3. A `ManualRetry` audit row is inserted and committed.
4. A delivery is enqueued for the new cycle; the scheduler would recover it if enqueue
   failed.
5. Attempts from the previous cycle stay in the detail timeline.

---

## Part 8 — How this project was built (the build order)

This is the practical "how I built it" narrative — the order in which the pieces were
written and why each step enabled the next.

1. **Bootstrap the Flask skeleton.** Created the application factory, extension objects,
   config classes, `.env` loading, and basic error handlers. This established a clean
   place to plug in everything else.
2. **Model the domain and migrate it.** Wrote the four SQLAlchemy models with all
   constraints/indexes, then generated Alembic revisions. The later "harden" revision
   fixed early design mistakes (misspelled columns, naive timestamps, string response
   codes) — a deliberate lesson in schema evolution.
3. **Implement ingestion.** Added HMAC verification, header validation, rate limiting,
   the atomic `ON CONFLICT` insert, and best-effort enqueue. At this point a signed POST
   produced a durable `active` row.
4. **Add the queue and the worker.** Wired Redis/RQ, created `enqueue_delivery` with a
   dedupe lock, and wrote `jobs.deliver_webhook` with the outbound HTTP call, safe
   headers, timeouts, and no redirects.
5. **Implement the claim/finalize protocol.** Moved concurrency correctness into
   `delivery.py`: row locks, leases, two-phase commits, stale-attempt protection, and
   text sanitization. This is what makes duplicate jobs harmless.
6. **Add retry, backoff, and dead letters.** Introduced `retry.py` with the deterministic
   five-attempt schedule and persisted `next_retry_at`.
7. **Add the scheduler/reconciler.** Implemented lease recovery, status repair, due-work
   discovery with a window function, and enqueue counting. This closed the DB/Redis gap.
8. **Build the dashboard and auth.** Added session login with CSRF, the four protected
   pages, and the manual-retry action with an audit table and guarded update.
9. **Harden security.** Added SSRF URL validation, DNS resolution checks, redirect
   refusal, rate limits, security headers, CSP, and secret/URL redaction.
10. **Add observability and deployment.** Structured JSON logging, `/healthz`, `/readyz`,
    `/metrics`, a Dockerfile, docker-compose stack, and a Render blueprint.
11. **Write tests for every concept.** A test module per concern, using real PostgreSQL
    (so locks and conflicts are genuine) and fakeredis (so queue/rate-limit state is
    isolated).
12. **Document everything.** This README.

---

## Part 9 — Design decisions, failure analysis, and tradeoffs

### 9.1 The crash-window table

| Failure point | What is left in the DB | Recovery |
|---------------|------------------------|----------|
| Signature failed | Nothing | Sender retries with a correct signature |
| Commit succeeded, Redis down | `active` webhook, no attempt | Reconciler sees no attempt, enqueues |
| Enqueue succeeded, worker crashed before claim | `active`, job in queue | RQ redelivers or reconciler re-enqueues |
| Claimed, worker crashed before HTTP | `processing` with lease | Lease expires -> `worker_lease_expired`, retry |
| HTTP succeeded, crash before success commit | `processing` with lease | Lease expires -> retry -> **duplicate downstream** (at-least-once) |
| HTTP failed, result committed | `failed`, `next_retry_at` set | Scheduler enqueues when due |
| Attempt 5 failed | `dead_letter`, five attempts kept | Operator manual replay -> new cycle |

The one case that can produce a duplicate downstream request is the fifth row. That is
the explicit price of at-least-once delivery, and the reason for the stable
`Idempotency-Key`.

### 9.2 Guarantees

- Duplicate RQ jobs are safe (claim rejects them).
- Two workers cannot own the same attempt simultaneously.
- A crashed worker's lease is expired and rescheduled, or dead-lettered on attempt 5.
- Attempt history is never silently overwritten by a late worker (`stale_attempt`).
- Manual retries are atomic under concurrency.

### 9.3 Non-guarantees

- **Not exactly-once.** A crash after downstream success but before local commit causes
  a retry; destinations should dedupe on `Idempotency-Key`.
- **No transactional outbox.** Reconciliation is a periodic scan. It is simple and robust
  at this scale; an outbox would reduce duplicate *job creation*, not change the
  at-least-once *delivery* property.
- **Fail-open rate limiting.** A Redis outage allows traffic rather than dropping valid
  webhooks; this is a documented availability-over-strictness choice.
- **DNS rebinding window** remains because the HTTP client re-resolves at connect time.

---

## Part 10 — Security design

### Inbound

- Constant-time HMAC-SHA256 verification over raw bytes.
- Strict signature format validation; secrets never logged or rendered.
- Unique delivery IDs with atomic deduplication.
- Per-source Redis fixed-window rate limit, fail-open on Redis outage (documented).
- `MAX_CONTENT_LENGTH` (default 5 MiB) bounds request bodies.
- Proxy headers ignored unless `TRUST_PROXY_HOPS` is explicitly set.

### Outbound (SSRF hardening)

- Only `http`/`https`; HTTPS required by default in production.
- No credentials in URLs; metadata hostnames rejected.
- DNS resolved before delivery; all resolved addresses must be public.
- Blocks loopback, private, link-local, reserved, multicast, unspecified, and IPv4-mapped
  addresses.
- Redirects never followed (`allow_redirects=False`); 3xx is a failure.
- Local/private destinations require `ALLOW_PRIVATE_DESTINATIONS=true` (dev/compose).
- Documented DNS-rebinding TOCTOU limitation.

### Dashboard

- Session authentication with a single operator account and password hash.
- Login rate limiting by client IP (fail-open on Redis outage).
- CSRF token required on every state-changing request, including login/logout.
- `HttpOnly`, `SameSite=Lax`, `Secure` (production default) session cookies.
- Security headers: CSP, `X-Frame-Options: DENY`, `nosniff`, no-referrer, HSTS.
- Payloads and destination secrets are never rendered; URLs in the UI are sanitized.
- Manual retries are audited in `manual_retry`.

### Secrets

No secrets are hardcoded. `.env` is gitignored; `.env.example` contains placeholders only.
Production startup fails if `SECRET_KEY` or `ADMIN_PASSWORD_HASH` is missing.

---

## Part 11 — Local installation and running

Prerequisites: Python 3.12+, PostgreSQL, Redis. Docker Compose can supply the services.
On Windows, use `venv\Scripts\activate`; RQ uses `SimpleWorker` there.

```bash
python -m venv venv
venv\Scripts\activate          # Windows
# source venv/bin/activate     # Linux/macOS
pip install -r requirements.txt
pip install -r requirements-dev.txt
copy .env.example .env         # Windows
# cp .env.example .env         # Linux/macOS
```

Start PostgreSQL and Redis:

```bash
docker compose up -d db redis
```

Apply migrations:

```bash
flask --app run db upgrade
# or: alembic upgrade head
```

Configure a destination (uses the inbound HMAC secret; it is never echoed):

```bash
flask --app run relay add-destination github http://127.0.0.1:9000/hook
# or non-interactive:
flask --app run relay add-destination github http://127.0.0.1:9000/hook --secret dev-secret
```

For `localhost`/private destinations, `.env` must contain:

```dotenv
ALLOW_PRIVATE_DESTINATIONS=true
REQUIRE_HTTPS_DESTINATIONS=false
```

Start the four processes in separate terminals:

```bash
python run.py          # http://127.0.0.1:5000
python worker.py
python scheduler.py
python scripts/demo_receiver.py --port 9000 --status 200
```

Open `http://127.0.0.1:5000`, sign in with `ADMIN_USERNAME` and the password from
`.env` (default local placeholder `admin` / `change-me` — change it).

Send a signed test webhook:

```bash
python scripts/send_test_webhook.py --secret dev-secret --delivery-id demo-1
```

Expected: `HTTP 202`, a queue job, a successful delivery, and a `delivered` row with
attempt 1 and HTTP 200.

Other CLI commands:

```bash
flask --app run relay list-destinations
flask --app run relay disable-destination github
flask --app run relay reconcile
flask --app run relay deliver <webhook_id>
flask --app run relay make-due <webhook_id>
```

---

## Part 12 — Testing

The suite uses a **real PostgreSQL** database (so row locking and `ON CONFLICT` are
genuine) and **fakeredis** for queue/rate-limit isolation. It does not call GitHub or
real destinations.

```bash
# Default test DB:
# postgresql://admin:1234@localhost:5432/webhook_relay_test
createdb -h localhost -p 5432 -U admin webhook_relay_test

pytest -q
ruff check .
```

`tests/conftest.py` refuses to run against a database whose name does not contain
`test`, recreates the `public` schema once per session with `db.create_all()`, and
`TRUNCATE`s all tables before each test. `fakeredis.FakeRedis` replaces the app's Redis
connection and queue for each test. A `fixed_now` fixture patches `utcnow` in both
`app.delivery` and `app.reconciler` for deterministic backoff assertions.

Test modules and what they cover:

| Module | Coverage |
|--------|----------|
| `test_ingestion.py` | valid persist+enqueue, invalid/missing/malformed signature, unknown/inactive source, bad delivery ID, invalid/non-object JSON, duplicate + concurrent duplicate, enqueue-failure recovery, rate limit, invalid signature not consuming quota, no attempt before worker runs |
| `test_delivery.py` | 2xx success (200/201/204), non-2xx failure (400/429/500), connection/timeout errors, secret non-leakage, already-delivered no-op, duplicate-worker claim, missing/disabled destination, fifth-attempt dead-letter with no sixth, due/backoff behavior, success after failures, redirect refusal, SSRF block, response truncation, serialized RQ job, no secrets in logs |
| `test_reconciler.py` | never-enqueued recovery, enqueue dedupe, before/after backoff due, delivered/dead not replayed, expired lease recovery (normal + final), active lease respected, inconsistent status repair, claim refuses sixth attempt, manual retry new cycle + history, manual retry rejection, concurrent manual retry atomicity |
| `test_retry.py` | `calculate_next_retry` delays, budget exhaustion, validation |
| `test_security.py` | signature verification cases, constant-time call |
| `test_url_safety.py` | scheme/HTTPS/credentials/metadata checks, private IP blocking, redirect policy, display URL sanitization |
| `test_dashboard.py` | auth, CSRF, filters, pagination, secret redaction, retry action |
| `test_health.py` | health/readiness/metrics |

The last recorded local run was **107 passed**.

Override the test database with `TEST_DATABASE_URL`. The Alembic chain is verified
separately with a full upgrade/downgrade/upgrade cycle:

```bash
DATABASE_URL=postgresql://... alembic upgrade head
DATABASE_URL=postgresql://... alembic downgrade 1cba893ec847
DATABASE_URL=postgresql://... alembic upgrade head
```

---

## Part 13 — Deployment

`render.yaml` defines three services:

- a **web** service running `flask db upgrade` then Gunicorn, with `/healthz` checks;
- a background **RQ worker** (`python worker.py`);
- a continuous **scheduler** (`python scheduler.py`).

Externally managed values in Render:

| Variable | Source |
|----------|--------|
| `DATABASE_URL` | Neon PostgreSQL, include `?sslmode=require` |
| `REDIS_URL` | Managed Redis URL (`rediss://` for TLS) |
| `ADMIN_PASSWORD_HASH` | `python -c "from werkzeug.security import generate_password_hash; print(generate_password_hash('...'))"` |
| `SECRET_KEY` | Render-generated |

Production defaults enforced by configuration: `APP_ENV=production`,
`SESSION_COOKIE_SECURE=true`, `ALLOW_PRIVATE_DESTINATIONS=false`,
`REQUIRE_HTTPS_DESTINATIONS=true`, and startup fails if `SECRET_KEY` or
`ADMIN_PASSWORD_HASH` is missing.

Operational notes:

- The worker must run continuously (RQ blocks on dequeue).
- The scheduler must run continuously or as a cron every minute
  (`python scheduler.py --once`).
- Verify your Redis provider supports RQ's blocking dequeue commands. If a serverless
  Redis rejects `BLPOP`/`BLMOVE`, use a standard Redis provider; Upstash compatibility
  is **not verified here**.
- With multiple web replicas, run migrations once as a release step rather than in every
  start command.
- Render worker/cron availability and billing depend on the selected plan; no live
  deployment is performed by this repository.

Docker alternative:

```bash
docker compose up --build
```

Compose starts PostgreSQL, Redis, Gunicorn, the worker, and the scheduler. The app is at
`http://127.0.0.1:8000`.

---

## Part 14 — Demonstration walkthrough

1. Start services and processes as in Part 11.
2. Send a valid event:

   ```bash
   python scripts/send_test_webhook.py --secret dev-secret --delivery-id demo-success
   ```

   The dashboard shows `delivered`, attempt 1, HTTP 200.

3. Send the same delivery ID again: API returns `200 duplicate`, one row remains.
4. Send an invalid signature:

   ```bash
   curl -i -X POST http://127.0.0.1:5000/webhooks/github \
     -H "X-GitHub-Delivery: demo-bad" \
     -H "X-Hub-Signature-256: sha256=deadbeef" \
     -H "Content-Type: application/json" \
     -d '{"zen":"bad"}'
   ```

   Expected `401` and no persisted row.

5. Simulate failure: restart the receiver with `--status 500` and send a new event. The
   detail page shows attempt 1 failed with HTTP 500 and a next retry one minute later.
6. Observe automatic retry: after the scheduler poll interval and the due time, attempt 2
   appears.
7. Advance retries for a quick demo instead of waiting:

   ```bash
   flask --app run relay make-due <webhook_id>
   ```

   Repeat until attempt 5; with the receiver still failing, the webhook becomes
   `dead_letter`.
8. Restart the receiver with `--status 200`, open **Dead letters**, click **Retry**.
   This starts cycle 2 with a fresh budget. Attempts 1–5 from cycle 1 remain in the
   timeline, and the audit card records the operator action.
9. In the dashboard, confirm the manual retry succeeded and the event is `delivered`.

---

## Part 15 — Interview explanation

> I built a webhook relay that acknowledges GitHub quickly, persists accepted events
> in PostgreSQL, and delivers asynchronously through Redis/RQ. The hard part was not the
> HTTP call; it was reliability around it. Ingestion uses an HMAC check over raw bytes
> and an atomic `ON CONFLICT` insert for deduplication. PostgreSQL, not Redis, is the
> source of truth. If the commit succeeds but Redis is down, a reconciler scans active
> events with no attempt or due retry and re-enqueues them.
>
> Workers claim an attempt under a short row lock, insert a processing attempt with a
> lease, release the lock, then make the outbound call with connect/read timeouts and
> redirects disabled. Results are committed in a second short transaction. A crashed
> worker leaves a lease that the reconciler expires and reschedules. Five attempts use
> 1m, 5m, 30m, and 2h backoff, then dead-letter; operators can replay from an
> authenticated, CSRF-protected dashboard, starting a new cycle without deleting history.
>
> The delivery guarantee is at-least-once, not exactly-once: a crash after the
> destination accepted a request but before the success commit can produce a duplicate.
> I send a stable idempotency key so destinations can deduplicate, and I explicitly
> document that tradeoff rather than overclaiming. Outbound URLs are SSRF-checked by
> resolving DNS, blocking private/link-local/metadata addresses, requiring HTTPS in
> production, and refusing redirects.

---

## Part 16 — Known limitations

- At-least-once delivery; duplicate downstream requests are possible by design.
- Payloads are stored as JSONB and re-serialized for delivery, so whitespace and object
  key order can differ from the original upstream bytes (JSON content is preserved).
  Response previews are capped at 500 bytes.
- DNS is re-resolved by the HTTP client after validation, leaving a DNS-rebinding TOCTOU
  window; IP pinning with TLS SNI would be required to close it fully.
- A single operator account; no role-based access control or SSO.
- Rate limiting is a fixed window shared through Redis and fails open on outages.
- Manual retry is only available for dead-lettered events, not arbitrary active events.
- No automatic data retention/archival policy; attempt history is durable and grows with
  traffic.
- No outbound request signing; the inbound secret is deliberately not reused for
  outbound authentication.
- Metrics are computed from PostgreSQL on scrape and suit a small deployment, not
  high-cardinality production analytics.
- RQ worker and scheduler availability depend on the hosting plan; no live deployment is
  included in this repository.

---

## Part 17 — Concept-to-code map and learning takeaways

| Concept | Where it lives in this project |
|---------|--------------------------------|
| Webhook authenticity | `app/security.py` — HMAC-SHA256, raw bytes, `compare_digest` |
| Idempotency / dedupe | `app/routes/webhooks.py` — `ON CONFLICT DO NOTHING RETURNING` |
| Async processing | `app/queueing.py`, `app/jobs.py`, `worker.py` — Redis/RQ |
| Source of truth | PostgreSQL models + `app/reconciler.py` |
| App factory / blueprints / config | `app/__init__.py`, `app/config.py` |
| ORM + schema evolution | `app/models.py`, `migrations/` |
| Concurrency safety | `app/delivery.py` — `FOR UPDATE`, leases, two-phase commit |
| Retry / backoff / DLQ | `app/retry.py`, `app/delivery.py` |
| Reconciliation | `app/reconciler.py`, `scheduler.py` |
| Audit + replay | `app/delivery.py::start_manual_retry`, `ManualRetry` model |
| SSRF / DNS rebinding | `app/url_safety.py` |
| CSRF / session auth / rate limit | `app/auth.py`, `app/ratelimit.py` |
| Observability | `app/logging_config.py`, `app/routes/health.py` |
| Secure deployment | `Dockerfile`, `docker-compose.yml`, `render.yaml`, `app/config.py` |

**The biggest lessons from building this by hand:**

1. Correctness under concurrency comes from database constraints and locks, not from
   application-level checks.
2. The moment you introduce a second datastore (Redis + PostgreSQL), you must decide
   which one is authoritative and build recovery around that decision.
3. "Exactly once" is usually a myth in distributed HTTP; design for at-least-once and
   give downstream systems a stable idempotency key.
4. Timeouts and leases turn "a process disappeared" into a recoverable state instead of
   a permanent stuck job.
5. Security is a set of small, deliberate checks at trust boundaries: raw-byte
   signatures, constant-time compares, output encoding, URL validation, CSRF tokens,
   and header policies.
6. Writing the test that tries to break a concept (two workers claiming the same
   attempt, a duplicate delivery, an expired lease) is what proves you actually
   understood it.

---

*Built by hand to understand the concepts. PostgreSQL is the source of truth. Delivery
is at-least-once. All timestamps are UTC.*
