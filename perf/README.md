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
(`api -> chat-1..3 -> storage-1..3`), H2 file storage with `WRITE_DELAY=0` so each
message is durable. Each row sends 20 messages per user; the reported duration covers
sends only.

| Users | Messages | Duration | Throughput | Errors |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 20 | 6.536 s | 3.1 req/s | 0 |
| 10 | 200 | 12.990 s | 15.4 req/s | 0 |
| 50 | 1000 | 42.677 s | 23.4 req/s | 0 |

## What the numbers mean

- Throughput rises from one client to ten clients because requests overlap while
  waiting for the storage commit. It rises only modestly at fifty clients, where the
  per-shard H2 writer and per-message fsync saturate first.
- The api and chat containers stayed at low CPU during the runs. That is expected:
  their work is small compared with the synchronous storage transaction.
- The api layer is stateless and can be replicated behind a load balancer. The chat
  layer keeps live sessions and their listener queues in memory, so replicas need
  sticky sessions or an external session/notification bus. Each storage shard is a
  single-writer limit for the users it owns; PostgreSQL or more shards is the next
  scaling step.
- To compare a component change, keep the client, users, and message count fixed and
  use the same Prometheus scrape interval. The counters are
  `archlabs_requests_total` and `archlabs_notifications_total`.

Prometheus scrapes all layers at `http://localhost:9090`; the individual metric
endpoints are api `:9100`, chat shards `:9101`–`:9103`, and storage shards
`:9111`–`:9113`.

## Sharded stack

Three identical chat/storage pairs back the input container. The api routes each user
with `FNV-1a(user) mod 3` and fans a normal send out to the other two shards, so the send
path performs one storage commit on the sender's shard and two notification-only
`Deliver` calls. Measure the workload with:

```shell
docker compose up -d --build
perf/load.sh 10 20
perf/load.sh 50 20
```

The per-shard metrics show that three writers now commit in parallel instead of one H2
writer serializing all users. The api fan-out and the synchronous gather are the new
costs on top of the request; they are visible as `api_send`, `api_deliver`, and
`api_status` counters on the api endpoint.
