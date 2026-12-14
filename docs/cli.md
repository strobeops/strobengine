# CLI Reference

strobengine provides a CLI for running load tests from the terminal.

> Distributed runs across multiple machines use separate Rust binaries
> (`strobengine-master` / `strobengine-worker`), not the `strobengine` CLI.
> See [Distributed Load Testing](distributed.md).

## Default Behavior

By default, this spawns **10 concurrent workers** for **10 seconds** with a **10-second request timeout**. Results are displayed as a formatted table with total requests, errors, requests/sec, and latency percentiles (min, avg, p50, p90, p95, p99, max).

**Graceful stop:** the first SIGINT stops scheduling new iterations and waits up to
`--grace-period` seconds for in-flight iterations to finish. The same drain applies
when a profile scales down. The run returns a partial summary with
`TestSummary.stopped=true` and `stop_reason="SIGINT"`; the CLI prints/exports it and
exits with code 130. A second SIGINT aborts immediately (`AbortedError`).
This applies to local worker/profile runs; distributed STOP/ABORT semantics are
described in [Distributed Load Testing](distributed.md).

## Multiple Target URLs

All subcommands accept multiple positional URLs. The same request options and
profile settings apply to every target:

```bash
strobengine load http://a:8080/health http://b:8080/health -c 10 -d 30
strobengine stress http://a:8080 http://b:8080 --from 10 --to 200 --ramp 60 --hold 30
strobengine http://a:8080 http://b:8080 -c 10 -d 30   # implicit load
```

All targets must use the same protocol family (HTTP/HTTPS, WebSocket, gRPC,
STOMP, database, or HTTP/3). `-c`, `--from`, `--to`, and other concurrency
settings are per target, so total configured VUs are the sum across all URLs.
Use `--max-parallel` to limit how many target engines run at once.

Multi-target runs print a compact per-target table and an aggregate summary.
`--json` emits an envelope with `runs` and `aggregate`; single-target `--json`
keeps the existing `TestSummary` schema. Each target still persists its own
JSON report unless `--no-save` is set. `--html`, `--markdown`, `--junit`, `--csv`,
and `--compare-to` remain single-target only. See
[Concurrent Multi-Target Runs](run-many.md) for aggregate limitations.

## Subcommands

| Subcommand | Description |
|------------|-------------|
| `load` | Constant load test (default if no subcommand given) |
| `stress` | Ramp from starting to target concurrency, then hold |
| `spike` | Baseline -> peak -> baseline |

## Load Subcommand Options

| Flag | Default | Description |
|------|---------|-------------|
| `-c`, `--concurrency` | `10` | Number of concurrent workers |
| `-d`, `--duration` | `10` | Duration in seconds |
| `-t`, `--timeout` | `10` | Per-request timeout in seconds |
| `--grace-period` | `5` | Max seconds to drain in-flight iterations after a stop (0 = immediate) |
| `--seed` | `0` | Run seed for deterministic Python-side per-VU data (chaos unaffected) |
| `--scenario` | none | Optional run/scenario label recorded in reports |
| `--method` | `GET` | HTTP method (GET, POST, PUT, DELETE, PATCH, HEAD, OPTIONS) |
| `--body` | none | Request body (raw string) |
| `--form` | none | Form data body (e.g. key1=val1&key2=val2) |
| `--header` | none | Custom header key:value (repeatable) |
| `--chaos` | off | Enable fault injection (~10%% of requests) |
| `--no-progress` | off | Suppress live progress bar |
| `--max-parallel` | all | Maximum target URLs to run simultaneously |
| `-v`, `-vv`, `-vvv` | warn | Increase verbosity (INFO, DEBUG, TRACE) |
| `-q`, `--quiet` | off | Suppress all output |
| `--log-file <path>` | none | Write logs to file |
| `--json` | off | Output raw JSON instead of formatted table |
| `--ws-mode` | `handshake` | WebSocket mode: `handshake`, `ping_pong`, `stream` |
| `--ws-payload` | none | WebSocket text payload for stream mode |
| `--ws-role` | none | WebSocket Pub/Sub role: `publisher`, `subscriber` |
| `--ws-publish-interval` | none | Publisher send interval in milliseconds |
| `--grpc-service` | none | gRPC service name (e.g. helloworld.Greeter) |
| `--grpc-method` | none | gRPC method name (e.g. SayHello) |
| `--grpc-payload` | none | Base64-encoded protobuf payload |
| `--grpc-deadline-ms` | none | gRPC deadline in milliseconds |
| `--quic-zero-rtt` | off | Enable QUIC 0-RTT connection testing |
| `--quic-max-idle-timeout` | none | QUIC max idle timeout in ms |
| `--sse/--no-sse` | off | Enable SSE streaming mode |
| `--sse-max-events` | none | Maximum events to receive per connection |
| `--graphql-query` | none | GraphQL query/mutation document (HTTP POST, or a subscription over `ws://`/`wss://`) |
| `--graphql-variables` | none | JSON object of GraphQL variables |
| `--graphql-operation-name` | none | Named GraphQL operation to execute |
| `--soap/--no-soap` | off | Enable SOAP mode: POST the XML envelope from `--body` |
| `--soap-action` | none | SOAP operation: 1.1 `SOAPAction` header / 1.2 `action=` parameter |
| `--soap-version` | `1.1` | SOAP protocol version: `1.1` or `1.2` |
| `--stomp-destination` | none | STOMP (JMS broker) queue/topic destination (e.g. `/queue/orders`); required for `stomp://` URLs |
| `--stomp-message` | none | STOMP message body to publish |
| `--stomp-mode` | `produce` | STOMP mode: `produce` (`SEND`) or `consume` (`SUBSCRIBE`/`MESSAGE`) |
| `--stomp-ack` | `auto` | STOMP subscription ack mode: `auto`, `client`, `client-individual` |
| `--stomp-receipt/--no-stomp-receipt` | off | Await a broker `RECEIPT` per `SEND` (true ack latency) instead of fire-and-forget |
| `--stomp-header` | none | Custom STOMP header key:value (repeatable) |
| `--db-query` | none | SQL query executed per iteration (`postgres://`, `mysql://`, `sqlite://` URLs); required for database URLs |
| `--db-pool-size` | none | Maximum pooled database connections (default: concurrency) |
| `--db-fetch/--no-db-fetch` | off | Fetch and count returned rows instead of using rows affected |
| `--db-max-rows` | `10000` | Cap rows fetched per query (`0` = unlimited) |
| `--db-param` | none | SQL bind parameter as text (repeatable, positional) |
| `--slo-p95-ms` | none | Fail the run if P95 latency exceeds this (ms) |
| `--slo-p99-ms` | none | Fail the run if P99 latency exceeds this (ms) |
| `--slo-error-rate` | none | Fail the run if the error rate exceeds this (percent) |
| `--slo-min-rps` | none | Fail the run if RPS falls below this |
| `--timeline-interval` | `1000` | RPS/latency timeline sample interval in ms (0 disables) |
| `--sys-sample-interval` | `1000` | Resource monitor sample interval in ms (0 to disable) |

## Stress Subcommand Options

| Flag | Default | Description |
|------|---------|-------------|
| `--from` | `10` | Starting concurrency |
| `--to` | `200` | Target concurrency |
| `--ramp` | `60` | Ramp duration in seconds |
| `--hold` | `30` | Hold duration at target concurrency |
| `-t`, `--timeout` | `10` | Per-request timeout in seconds |
| `--grace-period` | `5` | Max seconds to drain in-flight iterations after a stop (0 = immediate) |
| `--seed` | `0` | Run seed for deterministic Python-side per-VU data (chaos unaffected) |
| `--scenario` | none | Optional run/scenario label recorded in reports |
| `--method` | `GET` | HTTP method (GET, POST, PUT, DELETE, PATCH, HEAD, OPTIONS) |
| `--body` | none | Request body (raw string) |
| `--form` | none | Form data body (e.g. key1=val1&key2=val2) |
| `--header` | none | Custom header key:value (repeatable) |
| `--chaos` | off | Enable fault injection (~10%% of requests) |
| `--no-progress` | off | Suppress live progress bar |
| `--max-parallel` | all | Maximum target URLs to run simultaneously |
| `-v`, `-vv`, `-vvv` | warn | Increase verbosity (INFO, DEBUG, TRACE) |
| `-q`, `--quiet` | off | Suppress all output |
| `--log-file <path>` | none | Write logs to file |
| `--json` | off | Output raw JSON |
| `--ws-mode` | `handshake` | WebSocket mode: `handshake`, `ping_pong`, `stream` |
| `--ws-payload` | none | WebSocket text payload for stream mode |
| `--ws-role` | none | WebSocket Pub/Sub role: `publisher`, `subscriber` |
| `--ws-publish-interval` | none | Publisher send interval in milliseconds |
| `--grpc-service` | none | gRPC service name (e.g. helloworld.Greeter) |
| `--grpc-method` | none | gRPC method name (e.g. SayHello) |
| `--grpc-payload` | none | Base64-encoded protobuf payload |
| `--grpc-deadline-ms` | none | gRPC deadline in milliseconds |
| `--quic-zero-rtt` | off | Enable QUIC 0-RTT connection testing |
| `--quic-max-idle-timeout` | none | QUIC max idle timeout in ms |
| `--sse/--no-sse` | off | Enable SSE streaming mode |
| `--sse-max-events` | none | Maximum events to receive per connection |
| `--graphql-query` | none | GraphQL query/mutation document (HTTP POST, or a subscription over `ws://`/`wss://`) |
| `--graphql-variables` | none | JSON object of GraphQL variables |
| `--graphql-operation-name` | none | Named GraphQL operation to execute |
| `--soap/--no-soap` | off | Enable SOAP mode: POST the XML envelope from `--body` |
| `--soap-action` | none | SOAP operation: 1.1 `SOAPAction` header / 1.2 `action=` parameter |
| `--soap-version` | `1.1` | SOAP protocol version: `1.1` or `1.2` |
| `--stomp-destination` | none | STOMP (JMS broker) queue/topic destination (e.g. `/queue/orders`); required for `stomp://` URLs |
| `--stomp-message` | none | STOMP message body to publish |
| `--stomp-mode` | `produce` | STOMP mode: `produce` (`SEND`) or `consume` (`SUBSCRIBE`/`MESSAGE`) |
| `--stomp-ack` | `auto` | STOMP subscription ack mode: `auto`, `client`, `client-individual` |
| `--stomp-receipt/--no-stomp-receipt` | off | Await a broker `RECEIPT` per `SEND` (true ack latency) instead of fire-and-forget |
| `--stomp-header` | none | Custom STOMP header key:value (repeatable) |
| `--db-query` | none | SQL query executed per iteration (`postgres://`, `mysql://`, `sqlite://` URLs); required for database URLs |
| `--db-pool-size` | none | Maximum pooled database connections (default: concurrency) |
| `--db-fetch/--no-db-fetch` | off | Fetch and count returned rows instead of using rows affected |
| `--db-max-rows` | `10000` | Cap rows fetched per query (`0` = unlimited) |
| `--db-param` | none | SQL bind parameter as text (repeatable, positional) |
| `--slo-p95-ms` | none | Fail the run if P95 latency exceeds this (ms) |
| `--slo-p99-ms` | none | Fail the run if P99 latency exceeds this (ms) |
| `--slo-error-rate` | none | Fail the run if the error rate exceeds this (percent) |
| `--slo-min-rps` | none | Fail the run if RPS falls below this |
| `--timeline-interval` | `1000` | RPS/latency timeline sample interval in ms (0 disables) |
| `--sys-sample-interval` | `1000` | Resource monitor sample interval in ms (0 to disable) |

## Spike Subcommand Options

| Flag | Default | Description |
|------|---------|-------------|
| `--baseline` | `5` | Baseline concurrency |
| `--peak` | `500` | Peak concurrency |
| `--pre-spike` | `5` | Pre-spike duration in seconds |
| `--spike-duration` | `10` | Spike duration in seconds |
| `--post-spike` | `5` | Post-spike duration in seconds |
| `-t`, `--timeout` | `10` | Per-request timeout in seconds |
| `--grace-period` | `5` | Max seconds to drain in-flight iterations after a stop (0 = immediate) |
| `--seed` | `0` | Run seed for deterministic Python-side per-VU data (chaos unaffected) |
| `--scenario` | none | Optional run/scenario label recorded in reports |
| `--method` | `GET` | HTTP method (GET, POST, PUT, DELETE, PATCH, HEAD, OPTIONS) |
| `--body` | none | Request body (raw string) |
| `--form` | none | Form data body (e.g. key1=val1&key2=val2) |
| `--header` | none | Custom header key:value (repeatable) |
| `--chaos` | off | Enable fault injection (~10%% of requests) |
| `--no-progress` | off | Suppress live progress bar |
| `--max-parallel` | all | Maximum target URLs to run simultaneously |
| `-v`, `-vv`, `-vvv` | warn | Increase verbosity (INFO, DEBUG, TRACE) |
| `-q`, `--quiet` | off | Suppress all output |
| `--log-file <path>` | none | Write logs to file |
| `--json` | off | Output raw JSON |
| `--ws-mode` | `handshake` | WebSocket mode: `handshake`, `ping_pong`, `stream` |
| `--ws-payload` | none | WebSocket text payload for stream mode |
| `--ws-role` | none | WebSocket Pub/Sub role: `publisher`, `subscriber` |
| `--ws-publish-interval` | none | Publisher send interval in milliseconds |
| `--grpc-service` | none | gRPC service name (e.g. helloworld.Greeter) |
| `--grpc-method` | none | gRPC method name (e.g. SayHello) |
| `--grpc-payload` | none | Base64-encoded protobuf payload |
| `--grpc-deadline-ms` | none | gRPC deadline in milliseconds |
| `--quic-zero-rtt` | off | Enable QUIC 0-RTT connection testing |
| `--quic-max-idle-timeout` | none | QUIC max idle timeout in ms |
| `--sse/--no-sse` | off | Enable SSE streaming mode |
| `--sse-max-events` | none | Maximum events to receive per connection |
| `--graphql-query` | none | GraphQL query/mutation document (HTTP POST, or a subscription over `ws://`/`wss://`) |
| `--graphql-variables` | none | JSON object of GraphQL variables |
| `--graphql-operation-name` | none | Named GraphQL operation to execute |
| `--soap/--no-soap` | off | Enable SOAP mode: POST the XML envelope from `--body` |
| `--soap-action` | none | SOAP operation: 1.1 `SOAPAction` header / 1.2 `action=` parameter |
| `--soap-version` | `1.1` | SOAP protocol version: `1.1` or `1.2` |
| `--stomp-destination` | none | STOMP (JMS broker) queue/topic destination (e.g. `/queue/orders`); required for `stomp://` URLs |
| `--stomp-message` | none | STOMP message body to publish |
| `--stomp-mode` | `produce` | STOMP mode: `produce` (`SEND`) or `consume` (`SUBSCRIBE`/`MESSAGE`) |
| `--stomp-ack` | `auto` | STOMP subscription ack mode: `auto`, `client`, `client-individual` |
| `--stomp-receipt/--no-stomp-receipt` | off | Await a broker `RECEIPT` per `SEND` (true ack latency) instead of fire-and-forget |
| `--stomp-header` | none | Custom STOMP header key:value (repeatable) |
| `--db-query` | none | SQL query executed per iteration (`postgres://`, `mysql://`, `sqlite://` URLs); required for database URLs |
| `--db-pool-size` | none | Maximum pooled database connections (default: concurrency) |
| `--db-fetch/--no-db-fetch` | off | Fetch and count returned rows instead of using rows affected |
| `--db-max-rows` | `10000` | Cap rows fetched per query (`0` = unlimited) |
| `--db-param` | none | SQL bind parameter as text (repeatable, positional) |
| `--slo-p95-ms` | none | Fail the run if P95 latency exceeds this (ms) |
| `--slo-p99-ms` | none | Fail the run if P99 latency exceeds this (ms) |
| `--slo-error-rate` | none | Fail the run if the error rate exceeds this (percent) |
| `--slo-min-rps` | none | Fail the run if RPS falls below this |
| `--timeline-interval` | `1000` | RPS/latency timeline sample interval in ms (0 disables) |
| `--sys-sample-interval` | `1000` | Resource monitor sample interval in ms (0 to disable) |

## Global Options

| Flag | Description |
|------|-------------|
| `-V`, `--version` | Show version and exit |

## Verbosity Levels

| Flag | Level | Shows |
|------|-------|-------|
| (default) | `warn` | Errors and warnings only |
| `-v` | `info` | Engine start/stop, test configuration |
| `-vv` | `debug` | Worker spawn, HTTP errors, connection events |
| `-vvv` | `trace` | Per-request latency, status codes, chaos injection |
| `-q` | off | Suppress all log output (progress bar remains) |

Logs stream to **stderr** by default, keeping stdout clean for JSON output piping:

```bash
strobengine load http://localhost:8080/api/health -vv --json > results.json
```

## Live Progress Bar

During test execution, a live progress bar displays on stderr with real-time telemetry:

```
⠋ [00:00:05] [==============>-------------] 40% | 1250 req/s | 20 VUs | 12 err | avg 4.2ms
```

- **RPS**: Instantaneous requests per second (sampled every 200ms)
- **VUs**: Active virtual users / concurrent workers
- **Errors**: Total error count
- **Avg latency**: Running average across all completed requests

The progress bar auto-detects non-TTY environments (CI/CD, piped output) and suppresses itself. Use `--no-progress` to explicitly disable it on interactive terminals.
