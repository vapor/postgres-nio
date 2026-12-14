# Query pipelining

Set `configuration.options.maximumPipelineDepth = 8` before creating a `PostgresConnection` or `PostgresClient`. The allowed range is 1 through 8. The default of 1 keeps the existing serial behavior. The benchmark build flag only includes the timing harness.

Mark independent statements with `pipelined()` and submit them concurrently on the same connection. For example, inside a single `client.withConnection` closure, given a connection and logger, use the following pattern.

```swift
let a: PostgresQuery = "SELECT 1"
let b: PostgresQuery = "SELECT 2"
async let first = connection.query(a.pipelined(), logger: logger).collect()
async let second = connection.query(b.pipelined(), logger: logger).collect()
let results = try await (first, second)
```

A pool that leases a new connection per call needs separate integration to share slots across callers.

## Ordering and safety

- The depth includes the query currently receiving results. Extra requests wait in the driver's FIFO. The depth limits outstanding wire requests. Callers should also bound their submission rate and queue size.
- PostgreSQL executes statements in order. Each request ends with its own `Sync`. A SQL error in an implicit transaction affects only its caller. The next `ReadyForQuery` advances the decoder and frees a slot.
- Only mark independent, unnamed statements. All unmarked queries, prepared operations, COPY, listener commands and type lookups are barriers. The driver leaves them in FIFO order and waits for them to finish before sending more work. It also suspends pipelining while the server reports an open or failed transaction.
- The driver does not parse SQL or track session ownership. Keep the connection exclusively leased for the entire transaction or session-specific workflow. Never mark transaction control, session-changing commands or a query that depends on the previous result.
- Consume each stream promptly. Waiting for a later result while holding an unconsumed earlier stream can block progress. The driver pauses additional writes under socket backpressure.
- Cancelling an async query before transmission removes it from the queue. After transmission the driver drains its reply. The statement can still take effect. A transport failure fails outstanding work without automatic retries because the outcome of an already sent write may be unknown.

## Run locally

From the repository root, start the test database and wait for it to accept connections. Skip this step if you already have a local test instance.

```sh
docker compose up -d psql-18
docker compose exec psql-18 pg_isready -U test_username -d test_database
```

```sh
swift test --filter QueryPipeline
PIPELINE_RTT_MS=140 PIPELINE_SLEEP_MS=0 PIPELINE_ROUNDS=16 \
  swift test -c release -Xswiftc -enable-testing \
  -Xswiftc -DPOSTGRES_NIO_PIPELINE_BENCHMARK --filter QueryPipelineBenchmark
```

The test connects only to `127.0.0.1` with TLS disabled. Override the Compose defaults with `POSTGRES_PORT`, `POSTGRES_USER`, `POSTGRES_PASSWORD` and `POSTGRES_DB`. If you started the Compose service, stop it afterwards with `docker compose stop psql-18`.

- `PIPELINE_RTT_MS` adds a fixed delay to each outbound query after authentication. Set it to zero for a local baseline. The timers overlap. Replies travel over loopback.
- `PIPELINE_SLEEP_MS` requests a PostgreSQL sleep per query to simulate server work. Actual sleep time depends on server scheduling.
- `PIPELINE_ROUNDS` sets the number of measured queries per slot. Each slot issues a replacement as soon as its result arrives. One full window warms up each case.

## What is measured

Each connection has one outstanding query in stock mode and 4 or 8 in pipeline mode. All connections use one event loop. Each query binds a unique integer and a sleep duration, returns one row, and checks its integer against the submitting caller's token. The CSV reports total throughput and per-query latency from submission through decoding. Connection setup and pool checkout are excluded.

## Sample results

PostgreSQL 18.6 on Apple silicon, Swift 6.2.4 release build, 140 ms added delay and 16 rounds per slot. Throughput is in queries per second across the specified connections.

| Depth | 1 conn, 0 ms sleep | 3 conns, 0 ms | 6 conns, 0 ms | 6 conns, 10 ms | p95 with 6 conns, 10 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 (stock) | 7.04 | 21.04 | 42.06 | 38.82 | 160 ms |
| 4 | 28.13 | 83.86 | 166.96 | 152.68 | 161 ms |
| 8 | 56.18 | 167.52 | 331.35 | 296.37 | 169 ms |

With six connections and 10 ms of server sleep, depth 8 raised throughput by 7.6×. The p99 latency increased from 160 to 229 ms. These are short runs with different sample counts, so the tail estimates are indicative.

The earlier prototype also tested depths 16 and 32. With 10 ms of server sleep on six connections, doubling depth from 16 to 32 gained about 3% throughput while increasing p95 by 164 ms. These depths are unavailable in the bounded implementation.

This test isolates round-trip delay. It does not model packet loss, retransmissions, jitter, lock contention, large result streams or a production workload. Validate depths 4 and 8 with a representative mix of queries through the application pool before choosing a limit.
