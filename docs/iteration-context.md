# Per-Iteration Context and HTTP Overrides

`RequestOptions.on_iteration` lets a Python test select data per virtual user and
iteration and override parts of the HTTP request. It is intended for functional
and pytest-driven load tests where each VU needs its own account, token, or
payload.

```python
from strobengine import HttpOverrides, IterationContext, RequestOptions, StrobEngine

users = [
    {"id": "alice", "token": "token-alice"},
    {"id": "bob", "token": "token-bob"},
]


def on_iteration(context: IterationContext) -> HttpOverrides | None:
    user = users[context.vu_id % len(users)]
    return HttpOverrides(
        url=f"http://localhost:8080/users/{user['id']}",
        method="GET",
        headers=[("Authorization", f"Bearer {user['token']}")],
    )


engine = StrobEngine(
    url="http://localhost:8080/health",
    concurrency=2,
    duration=30,
    options=RequestOptions(
        scenario="checkout",
        on_iteration=on_iteration,
    ),
)
summary = engine.run()
```

Returning `None` leaves the statically configured request unchanged.

## Context

`IterationContext` exposes three read-only fields:

| Field | Description |
|-------|-------------|
| `vu_id` | Stable virtual-user slot, starting at `0` |
| `iter` | Zero-based iteration counter for that slot |
| `scenario` | The optional `scenario` label from `RequestOptions` |

- **Constant profiles** use slots `0..concurrency-1`. Each slot has one worker
  and a monotonic counter.
- **Dynamic profiles** use a fixed pool of `0..max_concurrency-1` slots. Scale-up
  activates the lowest inactive slot; scale-down stops the highest active slot.
  Counters persist when a slot is deactivated and reactivated later in the run.
- Slot assignment is deterministic within a run for a given profile schedule.
  Across runs it is best-effort because ramp timing depends on the machine.

`iter` advances once per attempted iteration, before the callback runs. It is
not reset when a dynamic slot is reused.

## Overrides

`HttpOverrides` accepts:

| Field | Effect |
|-------|--------|
| `url` | Replaces the target URL (HTTP/HTTPS only) |
| `method` | Replaces the HTTP method |
| `headers` | Adds or replaces request headers |
| `form` | URL-encodes `list[tuple[str, str]]` and sets the form content type |
| `body` | Replaces the request body |

`form` takes precedence over `body` when both are set. A body override defaults
to `application/json` when neither the static configuration nor the override
headers set a content type.

Overrides apply to plain HTTP/HTTPS targets only. WebSocket, gRPC, GraphQL,
SOAP, SSE, STOMP, database, and HTTP/3 runs reject `on_iteration` with a
`ValueError`; distributed runs do not accept Python callbacks.

## Failure Semantics

A callback failure aborts the run and raises `AbortedError` after clean teardown:

- a Python exception,
- a return value other than `HttpOverrides` or `None`,
- invalid URLs, methods, or headers,
- a callback that exceeds the request `timeout`.

The error message includes the VU/iteration and the underlying exception.
Callbacks are synchronous; `async def` callbacks are rejected when
`RequestOptions` is constructed.

A timed-out callback runs on a blocking thread that Python cannot forcibly
interrupt. The run aborts, but the thread may continue until the callback
returns; avoid callbacks that can block indefinitely.

## Performance

Each callback reacquires the GIL and is dispatched through Tokio's blocking
pool. Multiple VUs therefore serialize on Python while the callback runs, which
makes per-iteration callbacks unsuitable for high-RPS benchmarks.

For throughput-sensitive tests, prefer one of:

- `RequestOptions.rng_for(vu_id, iter)` to build deterministic data inside the
  callback without shared mutable state,
- a precomputed table indexed by `vu_id` and `iter`,
- static request configuration when no per-iteration data is needed.

The callback path is opt-in; runs without `on_iteration` keep the existing
worker fast path.
