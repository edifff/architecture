# Arch Labs: Chat System

A layered chat system. The runtime on this branch uses Kafka for command distribution and
PostgreSQL for storage: the input container (`api`) publishes every client command to
Kafka, a consumer group of `chat-service` workers executes it, and the storage containers
persist the resulting events into three PostgreSQL shards. The API owns the HTTP and SSE
connections, so chat workers can die and be replaced during a consumer-group rebalance
without closing client streams.

ZooKeeper and H2 belonged to the previous lab and are no longer part of the runtime. The
historical design is summarized at the end of this file.

## Code style

```shell
mvn checkstyle:check
```

Checkstyle runs during `validate`; `var` is forbidden. The project intentionally uses no
Javadoc comments, so Javadoc checks and repeated-string checks in tests are suppressed in
`suppressions.xml`.

## Architecture

```text
HTTP/SSE clients
        |
        v
+------------------------- api (input) --------------------------+
| Netty HTTP/SSE, ChatFacades, JSON                               |
| KafkaChatGateway                                                |
|   produce chat.commands  (key = user, FNV-1a partition)         |
|   consume chat.replies   (unique group per API instance)        |
|   consume chat.events    (unique group per API instance) -> SSE |
+-----------------+------------------------------+-----------------+
                  | commands                     ^ replies
                  v                              |
+------------------------------ Kafka ----------------------------+
| chat.commands | chat.replies | chat.events                      |
| chat.users (compacted) | chat.persist.messages                 |
| chat.persist.notifications | chat.acks                        |
+------+------------------+------------------+---------------------+
       |                  |                  |
       v                  v                  v
   chat-1             chat-2             chat-3      group "chat-service"
   local UserStateStore replayed from chat.users
   command handler, session map, event and persistence publishers
       |  gRPC reads (FNV(user)) and persistence (FNV(key))
       v
 storage-1          storage-2          storage-3
 (partition 0)      (partition 1)      (partition 2)
       |                  |                  |
       v                  v                  v
  postgres-1         postgres-2         postgres-3
```

| Layer | Module / container | Responsibility |
| --- | --- | --- |
| Input | `api` / `api` | Netty HTTP/SSE, facades, validation, JSON, Kafka request/reply |
| Domain | `chat-service` / `chat-N` | command workers, session state, delivery policy, event publishing |
| Storage | `storage-service` / `storage-N` | gRPC read model, Kafka persistence consumers, PostgreSQL via JDBC |
| Contracts | `proto` | `common.proto`, `chat.proto`, `storage.proto`, `messaging.proto` |
| Messaging | `messaging` | topic names, Kafka clients, FNV-1a partitions, topic creation |
| Core | `core` | domain records, policies, in-memory adapter, metrics |
| Deployment | `compose.yaml`, `Dockerfile` | one image per module (`MODULE` build arg) |

The `coordination` module and its ZooKeeper/Curator dependencies were removed from the
reactor.

### Contracts

- `proto/src/main/proto/common.proto` — `ChatMessage`, `UserState`, `ChatNotification`,
  `Empty`.
- `proto/src/main/proto/chat.proto` — `ChatService` with `Connect`, `Disconnect`, `Send`,
  `Deliver`, `SendStatus`, `History`, `LocalHistory`, `SetNotifications`, `GetUser`, and
  server-streaming `Subscribe`.
- `proto/src/main/proto/storage.proto` — `StorageService` with presence, message, history,
  outbox, and acknowledgement operations.
- `proto/src/main/proto/messaging.proto` — `ChatCommand`/`ChatReply` (`CONNECT`,
  `DISCONNECT`, `SEND`, `STATUS`, `HISTORY`, `SET_NOTIFICATIONS`, `GET_USER`, `PENDING`,
  `ACK`), `ChatEvent`, `UserStateEvent`, `MessagePersist`, `NotificationPersist`,
  `AckPersist`.

`ChatGateway` is the seam between HTTP and the runtime. `KafkaChatGateway`,
`GrpcChatGateway`, and `ShardedChatGateway` all implement it, so facades and handlers do
not depend on the transport. `ChatApplication` selects one at startup:

- `KAFKA_BOOTSTRAP_SERVERS` set — Kafka command/reply runtime (used by compose);
- otherwise `CHAT_SHARDS` set — deterministic FNV-1a fan-out to gRPC shards (legacy);
- otherwise — one chat target at `CHAT_HOST:CHAT_PORT` (legacy layered deployment).

## HTTP API

| Method | Path | Body | Result |
| --- | --- | --- | --- |
| `POST` | `/sessions/{user}` | empty | `201` + user state |
| `DELETE` | `/sessions/{user}` | empty | `204` |
| `GET` | `/users/{user}` | — | `200` + user state |
| `POST` | `/messages/{user}` | `{"text":"..."}` | `201` + message |
| `GET` | `/messages/{user}?limit=50` | — | `200` + message array |
| `PUT` | `/notifications/{user}` | `{"enabled":true}` | `204` |
| `GET` | `/events/{user}` | — | `200` + `text/event-stream` |
| `POST` | `/status/{user}` | `{"text":"..."}` | `200` + status report |
| `GET` | `/shards/{user}` | — | `200` + partition assignment |

The history limit defaults to `50` and is capped at `1000`.

The event stream sends the message JSON on the `message` event:

```text
event: message
data: {"id":1,"sender":"bob","text":"hello","createdAt":"..."}
```

Errors use `{"error":"..."}` and map validation to `400`, unknown users to `404`, no
available worker or a reply timeout to `503`, and unexpected failures to `500`. The legacy
gateway also maps duplicate/closed sessions to `409`; the Kafka handler resumes or creates
sessions instead, so a few statuses differ:

- a repeated `POST /sessions/{user}` returns `201` (it resumes the session) instead of
  `409`;
- `POST /messages/{user}` and `POST /status/{user}` create an unknown user and return
  `201`/`200`;
- `DELETE /sessions/{unknown}` returns `204`;
- a known but offline user gets `409` from history, notification settings, and events.

`GET /shards/{user}` no longer reads a ZooKeeper assignment. It returns the Kafka
partition that owns the user:

```json
{"user":"alice","shard":"2","shardCount":3}
```

`shardCount` comes from `CHAT_PARTITIONS` and `shard` is the FNV-1a partition index. This
is the same partition that receives `chat.commands` for the user and the one the traffic
would move between workers on a rebalance.

## Kafka topics

| Topic | Partitions | Key | Cleanup | Producer | Consumer |
| --- | ---: | --- | --- | --- | --- |
| `chat.commands` | 3 | user | delete | api | `chat-service` group |
| `chat.replies` | 3 | request id | delete | chat worker | every API instance (unique group) |
| `chat.events` | 3 | user | delete | chat worker | every API instance (unique group) |
| `chat.users` | 3 | user | **compact** | chat worker | every chat worker (own group) + storage-N, partition N |
| `chat.persist.messages` | 3 | sender | delete | chat worker | storage-N, partition N |
| `chat.persist.notifications` | 3 | recipient | delete | chat worker | storage-N, partition N |
| `chat.acks` | 3 | recipient | delete | chat worker | storage-N, partition N |

`TopicInitializer` creates the topics idempotently on startup (three partitions,
replication factor 1). Keep `CHAT_PARTITIONS=3`: the command worker publishes replies to
the fixed `KafkaTopics.PARTITIONS` (3), and `SHARD_COUNT` must equal the topic partition
count so storage shard N consumes partition N.

Client settings in `KafkaClients`:

- producers are idempotent with `acks=all`, `max.in.flight.requests.per.connection=1`, and
  unlimited retries;
- consumers use manual commits, `auto.offset.reset=earliest`, `session.timeout.ms=6000`,
  `heartbeat.interval.ms=2000`, and `max.poll.records=50`;
- the API reply and event consumers seek to the end on their first partition assignment,
  so a restarted API does not replay old replies or events;
- `chat.users` consumers replay from the beginning because that topic is compacted and is
  the authoritative user projection.

`Partitions.shardOf` is the single mapping used everywhere: FNV-1a over the key modulo the
partition count. Commands and user state are keyed by user, persistence records by sender
or recipient, and replies by request id. The same user therefore always reaches the same
command partition and only one live worker owns it at a time.

## Command flows

### Connect

1. The API publishes `CONNECT{user}` to `chat.commands`, keyed by user.
2. The partition owner resumes an existing local session or creates one, reading the user
   from `UserStateStore` first and falling back to one storage read.
3. The worker publishes the updated `UserStateEvent` to `chat.users` with `acks=all` and
   replies. No storage write happens on this path.

### Send and status

1. The worker ensures a session (it resumes from `UserStateStore` if the partition moved).
2. It creates a message id deterministically from the command request id (positive 63-bit
   SHA-256 prefix) and produces `MessagePersist` to `chat.persist.messages`, partitioned by
   the sender.
3. For every known user with `online == false` and notifications enabled it produces
   `NotificationPersist` to `chat.persist.notifications`, partitioned by the recipient.
   The notification id is derived from `(messageId, recipient)`, so a replayed command
   produces the same ids.
4. It publishes `ChatEvent` to `chat.events` and replies immediately. The API returns
   `201` (or the status report) without waiting for PostgreSQL.

The status response keeps the previous JSON shape but is produced by one worker:

- `chats` — users in that worker's projection;
- `queued` — offline recipients with notifications enabled;
- `delivered` — `0` in this runtime, because the API owns SSE fan-out;
- `shardCount` — `1`, with one report whose `shard` is `"kafka"`.

### History and user reads

- `HISTORY` requires an online session. It fans out to all storage shards through gRPC,
  merges by `(createdAt, id)`, and returns the last `limit` messages.
- `GET_USER` reads `UserStateStore` and falls back to the user's storage shard.
- `SET_NOTIFICATIONS` updates the local projection and publishes a `chat.users` event.

History is a read of the materialized view, so it can lag the newest send until the
storage consumer applies it. That is an accepted trade-off of the write-behind path.

### SSE and pending notifications

1. `GET /events/{user}` requires an online session, then the API registers a local SSE
   listener. The listener belongs to the API process, not to a chat worker.
2. The API sends `PENDING{user}`, writes any returned notifications to that listener, and
   sends `ACK{ids}`.
3. Broadcast events reach all local listeners (single-room semantics); targeted events
   reach one user. The API deduplicates by message id over the last 10,000 events.
4. Killing a chat worker does not close the SSE socket. The next command for the user is
   handled by the new partition owner.

### Disconnect

`DISCONNECT` closes the local session, sets `online = false`, and publishes the user event.
No storage write happens on this path either.

## Storage

Each storage container owns one PostgreSQL 16 database:

- `storage-1` → `postgres-1:5432/chat`, `storage-2` → `postgres-2`, `storage-3` →
  `postgres-3`;
- Flyway applies `V1__chat.sql` on startup: `users`, `messages`, `notifications`;
- `messages_created_idx` supports `ORDER BY created_at DESC, id DESC`; history is ordered
  by creation time rather than by the hashed id;
- HikariCP provides the JDBC pool.

Writes are applied only by the partition-N persistence consumer:

| Record | Sink operation | Idempotency |
| --- | --- | --- |
| `chat.users` | `mergeUser` | `ON CONFLICT (name) DO UPDATE` |
| `chat.persist.messages` | `insertMessageIfAbsent` | `ON CONFLICT (id) DO NOTHING` |
| `chat.persist.notifications` | `insertNotificationIfAbsent` | `ON CONFLICT (id) DO NOTHING` |
| `chat.acks` | `markNotificationDelivered` | update by notification id |

On startup the shard clears its presence flags and replays its partition of the compacted
`chat.users` topic, so `online` is rebuilt from Kafka rather than from a stale row. A
crashed worker publishes no offline event, so a user whose last `chat.users` record was
`online = true` can be restored as online after a storage restart. The consumer commits
after each record; a failed record is retried from the same offset.

Messages live on the sender's shard, notifications and acknowledgements on the recipient's
shard, and user rows on the user's shard. History fans out because the sender's shard is
the only place a message is stored.

## Delivery guarantees, failover and retries

- Kafka assigns each command partition to exactly one live consumer. When a worker dies,
  the broker detects the missed heartbeat and reassigns the partition to a survivor. With
  the 6 s session timeout and 2 s heartbeat the takeover takes a few seconds.
- A worker commits a command offset only after the reply was produced and acknowledged
  with `acks=all`. A crash before the commit replays the command.
- Deterministic message and notification ids plus `ON CONFLICT DO NOTHING` make replayed
  writes idempotent. The runtime is at-least-once, not exactly-once: a client retry with a
  new request id can create a second message.
- When a reply times out, the API cancels the pending request, retries the same command
  once with the same request id, and throws `ChatUnavailableException` (`503`) only if the
  second attempt also times out. `CHAT_REPLY_TIMEOUT_MS` applies per attempt and defaults
  to `30000`.
- SSE sockets stay open across worker death because the API owns them. Its Kafka consumers
  re-subscribe automatically after a rebalance.
- If a storage shard is down, persistence for its users stalls while the command path keeps
  replying. Reads that need that shard fail; history fails because it fans out to every
  shard.
- Perf measurement of a real stop: `perf/failover.sh` stops `chat-2` under load. With 50
  users × 100 messages and the stop at 15 s, throughput dropped from about 79 to 55
  commands/s and the load client reported zero errors. See `perf/README.md`.

`perf/failover.sh 50 20` runs the same check. The script fails if the load client reports
a single error.

## Sharding and scaling

- Partition count equals storage shard count. The FNV-1a mapping is shared by the API,
  chat workers, and storage consumers through the `messaging` module.
- Chat ownership is not stored anywhere. Kafka moves a user's partition to a survivor
  automatically; there is no persistent assignment to clean up.
- Storage-N assigns only partition N of the persistence topics, which keeps the
  one-database-per-user-shard model without ZooKeeper.
- Adding a worker adds consumer capacity; adding a partition or shard changes the mapping
  for some users and requires a new topic layout, so keep the counts aligned.
- All RPC reads from chat to storage are synchronous, but every write is off the request
  path.

## Configuration

| Component | Variable | Default | Meaning |
| --- | --- | --- | --- |
| api | `KAFKA_BOOTSTRAP_SERVERS` | empty | enables the Kafka runtime |
| api | `CHAT_PARTITIONS` | `3` | partitions per topic and FNV modulus |
| api | `CHAT_REPLY_TIMEOUT_MS` | `30000` | reply wait per attempt |
| api | `ARCHLABS_HTTP_PORT` | `8080` | Netty HTTP/SSE port |
| api | `ARCHLABS_METRICS_PORT` | `9100` | metrics and health port |
| api | `CHAT_SHARDS` | empty | legacy deterministic `id@host:port` list |
| api | `CHAT_HOST`, `CHAT_PORT` | `localhost`, `9091` | legacy single gRPC target |
| chat | `KAFKA_BOOTSTRAP_SERVERS` | empty | selects the Kafka runtime |
| chat | `CHAT_ID` | `chat-1` | worker id used in logs and the state consumer group |
| chat | `CHAT_PARTITIONS` | `3` | partition count |
| chat | `STORAGE_TARGETS` | `localhost:9092` | comma-separated storage gRPC targets |
| chat | `CHAT_METRICS_PORT` | `9101` | metrics and health port |
| chat | `CHAT_PORT`, `SHARD_INDEX`, `SHARD_ID` | `9091`, `0`, `chat-<index>` | legacy gRPC mode |
| storage | `STORAGE_PORT` | `9092` | storage gRPC port |
| storage | `STORAGE_METRICS_PORT` | `9102` | metrics and health port |
| storage | `SHARD_INDEX`, `SHARD_COUNT` | `0`, `1` | partition and FNV modulus |
| storage | `SHARD_ID` | `storage-<index>` | report id |
| storage | `ARCHLABS_DB_URL` | `jdbc:postgresql://localhost:5432/chat-<index>` | JDBC URL |
| storage | `ARCHLABS_DB_USER`, `ARCHLABS_DB_PASSWORD` | `postgres` | credentials |
| all | `HEALTH_PORT` | module metrics port | Docker healthcheck target |

## Run

```shell
docker compose up -d --build
docker compose ps
```

Published ports are loopback-only: api `127.0.0.1:8080` and Prometheus
`127.0.0.1:9090`. The `kafka` container listens on `9092`, the `postgres-N` containers on
`5432`, and both are reachable only inside the internal `backend` network. Chat gRPC `9091`
and storage gRPC `9092` (on the `storage-N` containers) also stay internal; the Kafka
runtime does not use the chat gRPC port. Metrics and health endpoints are `api:9100`,
`chat-N:9101`, and `storage-N:9102`.

Smoke test:

```shell
for user in alice bob carol; do
  curl -s -X POST "http://localhost:8080/sessions/$user" >/dev/null
done
curl -s http://localhost:8080/shards/alice
curl -s -X POST http://localhost:8080/messages/bob \
  -H 'Content-Type: application/json' -d '{"text":"hello from bob"}'
sleep 1
curl -s 'http://localhost:8080/messages/alice?limit=10'
curl -s -N http://localhost:8080/events/alice
```

The one-second pause before history is deliberate: the message is durable in PostgreSQL
only after the persistence consumer applies it. Without the pause the newest message may
still be missing.

Inspect the runtime:

```shell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic chat.commands
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group chat-service
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group storage-0
docker compose exec postgres-1 psql -U postgres -d chat -c 'select count(*) from messages'
```

Restart check: stop a chat worker and connect the same user again; the partition moves to
a survivor, the session is recreated from `chat.users`, and the API keeps its SSE socket.

```shell
docker compose stop chat-2
curl -s -X POST http://localhost:8080/sessions/alice
docker compose start chat-2
```

Restart check for storage: PostgreSQL data lives in the named `postgres-N-data` volumes.

```shell
docker compose restart storage-2 postgres-2
curl -s -X POST http://localhost:8080/sessions/alice
curl -s 'http://localhost:8080/messages/alice?limit=10'
```

## Tests

```shell
mvn test
docker compose --profile test run --rm tests
```

`mvn test` needs no Docker: `storage-service` starts an embedded PostgreSQL through Zonky.
The test container runs the same reactor.

| Test | What it proves |
| --- | --- |
| `ProtoRoundTripTest` | messages round-trip; service descriptors exist |
| `PartitionsTest` | FNV-1a values match the shared mapping and whitespace is normalized |
| `InMemoryChatServerTest`, `ChatMetricsTest` | domain behavior, metrics |
| `ChatServerContractTest` | contract behavior, duplicate connections, concurrent sends |
| `ChatServerEventStreamTest` | event-stream delivery mode |
| `MessageIdsTest` | deterministic message and notification ids |
| `PostgresChatStorageTest`, `PersistentChatServerTest` | Flyway schema, idempotent inserts, history ordering, restart |
| `KafkaPersistenceConsumerTest` | user, message, notification, and ack records applied to a shard |
| `StorageGrpcServiceTest` | storage contract over gRPC |
| `ChatCommandHandlerTest` | connect/send resume, unknown-user errors, event publishing |
| `LocalWriteModelChatStorageTest` | local state updates, offline notifications, ack partition key |
| `UserStateStoreTest` | compacted-topic replay and last-event-wins |
| `ChatGrpcServiceTest` | legacy domain contract over gRPC |
| `FacadesTest`, `ChatHttpServerTest` | input parsing, Netty HTTP/SSE |
| `ChatUnavailableHttpTest` | an unavailable gateway maps to `503` |
| `KafkaChatGatewayTest` | command/reply correlation, error mapping, retry after timeout |
| `KafkaEventStreamTest` | duplicate event ids are delivered once |
| `ShardRouterTest`, `ShardSpecTest` | legacy deterministic shard selection |
| `ShardedChatGatewayTest` | legacy three-shard routing, delivery, merged history |
| `InMemoryShardStorageTest` | in-memory shards never generate the same message id |

Concurrency coverage:

| Layer | Test | Contention |
| --- | --- | --- |
| Core | `concurrentSendsBeyondCoreCountKeepEveryMessage` | more senders than cores; every message and id is retained |
| Core | `concurrentConnectBeyondCoreCountAllowsExactlyOneSession` | many simultaneous logins for one user; exactly one wins |
| Chat gRPC | `concurrentSendsBeyondCoreCountKeepEveryMessage` | concurrent `Send` calls plus one live subscriber |
| API | `handlesMoreConcurrentClientsThanCores` | more Netty clients than cores |
| API | `concurrentDuplicateConnectsBeyondCoreCountCreateOneSession` | HTTP race on one user: one `201`, the rest `409` |

Worker failover is a property of the Kafka consumer group, so it is exercised by
`perf/failover.sh` against the compose stack rather than by an in-process unit test.

## Metrics

Every application container (`api`, `chat-N`, `storage-N`) exposes Prometheus text on its
metrics port:

| Metric | Type | Where |
| --- | --- | --- |
| `archlabs_kafka_commands_total{operation,result}` | counter | API and chat workers |
| `archlabs_kafka_command_latency_seconds{operation}` | histogram | API and chat workers |
| `archlabs_kafka_inflight_commands` | gauge | API |
| `archlabs_sse_events_total` | counter | API |
| `archlabs_kafka_rebalances_total` | counter | chat workers |
| `archlabs_sessions_resumed_total` | counter | chat workers |
| `archlabs_persist_records_produced_total{kind}` | counter | chat workers |
| `archlabs_persist_records_consumed_total{kind}` | counter | storage shards |
| `archlabs_requests_total`, `archlabs_notifications_total`, `archlabs_online_users` | counter/gauge | domain |

Useful Prometheus queries:

```promql
sum(rate(archlabs_kafka_commands_total{result="ok"}[30s]))
histogram_quantile(0.95, rate(archlabs_kafka_command_latency_seconds_bucket[1m]))
```

## Known limitations

- One KRaft broker with replication factor 1. Kafka is a hard dependency for commands;
  broker loss stops command processing. Production would need replication.
- At-least-once delivery. Deterministic ids make storage writes idempotent, but a client
  retry with a new request id can create a second message.
- Read-after-write lag: history and pending notifications may miss the newest applied
  record until the storage consumer commits it.
- A down storage shard delays persistence for its users; the command path still replies.
- Every worker replays the compacted `chat.users` topic, so memory grows with the number of
  known users.
- A poison command or persistence record blocks its partition: both consumers seek back to
  the failed offset and retry forever, with no backoff or dead-letter topic.
- The healthcheck is process liveness only. `/metrics` returns `200` even when Kafka or
  PostgreSQL is unreachable.

## Previous lab (history): ZooKeeper and H2

The earlier lab used the same HTTP contract with a different distribution and storage
layer:

- `api` proposed a user key in ZooKeeper; chat services published their online-user count
  as ephemeral nodes and voted for the least-loaded owner. The winner wrote its id into
  `/archlabs/keys/<base64url(user)>`, and the API polled that key before routing.
- Assignments were persistent and never moved automatically: a dead owner kept failing its
  keys until it returned.
- `chat-service` called `storage-service` synchronously over gRPC, and each storage shard
  wrote to its own embedded H2 file. H2 data was not migrated to PostgreSQL.
- The previous README is still available from git history, for example:

```shell
git show 9521a24^:README.md
git show 9521a24^:README.ru.md
```

Uncommitted H2 files and the `zookeeper-data` volume are not used by the current stack and
can be removed.
