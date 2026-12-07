# Performance notes

## Kafka failover

`perf/failover.sh <users> <messages>` starts the load client, stops `chat-2` after five
seconds, samples the API request rate from Prometheus while the survivors take over the
partition, then prints the load-client output and restarts `chat-2`.

The expected shape is a short dip or flat interval of a few seconds (the Kafka session
timeout and group rebalance), followed by recovery on `chat-1` and `chat-3`. Requests
already published to Kafka are replayed, so the load client must finish with zero errors.

Measured on this branch with 50 users x 100 messages (5000 sends), stopping `chat-2`
fifteen seconds into the run:

| Phase | Kafka commands/s | Errors |
| --- | ---: | ---: |
| before stop | ~79 | 0 |
| after stop / rebalance | ~55 | 0 |
| final load result | 23 average over 217 s | 0 |

The drop is the lost 1/3 of worker capacity; the survivors keep accepting commands and
the load client reports zero failed sends.

Useful Prometheus queries:

```promql
sum(rate(archlabs_kafka_commands_total{result="ok"}[30s]))
histogram_quantile(0.95, rate(archlabs_kafka_command_latency_seconds_bucket[1m]))
```

## Load client

`perf/load.sh` compiles a dependency-free JDK HTTP client and drives the api layer:

```shell
perf/load.sh <users> <messages-per-user> [base-url]
perf/load.sh 10 20
perf/load.sh 50 20
```

It creates the users, sends messages concurrently on virtual threads, records the
elapsed time and error count, then disconnects the users. Connect and disconnect time
are outside the measured send interval.

## Results

Environment: JDK 25, Docker 29.6.2, 14.3 GiB RAM, Docker Compose sharded stack
(`api -> chat-1..3 -> storage-1..3`). These numbers are from the **previous lab** stack:
synchronous gRPC storage with an H2 file and `WRITE_DELAY=0` so each message is durable.
Each row sends 20 messages per user; the reported duration covers sends only.

| Users | Messages | Duration | Throughput | Errors |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 20 | 6.536 s | 3.1 req/s | 0 |
| 10 | 200 | 12.990 s | 15.4 req/s | 0 |
| 50 | 1000 | 42.677 s | 23.4 req/s | 0 |

## What the numbers mean

- Throughput rises from one client to ten clients because requests overlap while
  waiting for the storage commit. It rises only modestly at fifty clients, where the
  H2 writer and per-message fsync saturated first.
- The api and chat containers stayed at low CPU during the runs. That is expected:
  their work is small compared with the synchronous storage transaction.
- In the previous stack each storage shard was a single-writer limit for the users it
  owned. The current stack removes the database from the request path: the chat worker
  replies after producing to Kafka, and the storage consumer applies the batch.
- To compare a component change, keep the client, users, and message count fixed and
  use the same Prometheus scrape interval. The counters are
  `archlabs_requests_total` and `archlabs_notifications_total`.

Prometheus scrapes the containers over the compose network at `http://localhost:9090`
(only api `8080` and Prometheus `9090` are published on the host). The scrape targets are
api `api:9100`, chat workers `chat-N:9101`, and storage shards `storage-N:9102`; the
individual endpoints are not reachable from the host.

## Sharded stack

The current stack runs three chat workers in the `chat-service` consumer group and three
PostgreSQL shards. A client command is keyed by user, so one worker handles it; the worker
publishes message persistence for the sender's shard and notification persistence for each
recipient's shard. History fans out to all storage shards and merges the result.

The previous lab used the same FNV-1a mapping (`FNV-1a(user) mod 3`) directly in the api
layer and fanned a normal send out to the other two shards over gRPC. Measure the current
workload with:

```shell
docker compose up -d --build
perf/load.sh 10 20
perf/load.sh 50 20
```

The Kafka command path and the async persistence consumers are visible in
`archlabs_kafka_commands_total`, `archlabs_kafka_command_latency_seconds`, and
`archlabs_persist_records_consumed_total`. The legacy api fan-out counters
(`api_send`, `api_deliver`, `api_status`) still exist for the direct-gRPC gateway.
