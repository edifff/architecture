# Kafka-based chat distribution, failover and PostgreSQL storage — design

**Date:** 2026-12-06
**Branch:** `feature/kafka-service-failover`
**Status:** Proposed

## 1. Context

Today the input container (`api`) chooses a chat shard by asking ZooKeeper which
service claimed a user key. Chat services publish their online-user count to
ZooKeeper, vote for unclaimed keys, and the winner owns every request for that user.
This has three costs:

- ZooKeeper is a hard runtime dependency and a second consistency system.
- A user's key is permanently assigned to one service. When that service dies, its
  keys keep failing until it returns; ownership is not transferred automatically.
- Every write goes through `chat-service -> storage-service -> H2` synchronously, so
  a send waits for a database fsync.

## 2. Goals

1. Remove ZooKeeper from the runtime. Kafka becomes the distribution layer.
2. Every client command is published to Kafka and distributed across chat-service
   instances by a consumer group.
3. Kill one chat-service instance during load; the survivors take over its partitions
   and no client message is lost.
4. Keep the existing HTTP/JSON and SSE contract, including `/events/{user}`.
5. Keep live SSE streams open when a chat-service instance dies. The API owns client
   connections; chat-service replicas become replaceable workers.
6. Make **all** writes asynchronous. `connect`, `disconnect`, settings, notifications
   and messages become Kafka events. Chat-service never calls storage for writes.
7. Replace the embedded H2 storage with an external PostgreSQL database, one database
   per storage shard. Existing H2 data is not migrated; every deployment starts from
   an empty database.
8. Expose metrics that show the throughput/latency dip caused by the failover.

## 3. Non-goals

- Migrating existing H2 data. The current database is treated as empty; a deployment
  creates the PostgreSQL schema from migrations. The storage-service contract stays as
  a read model and durable materialized view.
- Exactly-once end-to-end command processing. The design provides at-least-once
  processing plus idempotent writes.
- Multi-datacenter or multi-broker Kafka. The lab deployment uses one KRaft broker.
- Strong read-after-write consistency. History and pending notifications may lag
  briefly behind the command reply. This is an accepted trade-off.

## 4. Decisions

| Decision | Choice | Reason |
| --- | --- | --- |
| Failover semantics | Transparent to HTTP/SSE clients | User selected this option. API keeps the SSE socket; workers can die freely. |
| Command transport | Kafka request/reply for all chat commands | One distribution mechanism for connect/send/status/history/user/settings. |
| Session ownership | Kafka partition keyed by user, one consumer group | Kafka serializes a user's commands to one live worker and reassigns on death. |
| Persistence | All writes asynchronous through Kafka | User selected this option. The chat request path never waits for the database. |
| Authoritative state | Compacted `chat.users` topic consumed by every worker | A new worker can resume users without a synchronous database read. |
| Storage role | Read model / materialized view | Storage consumers apply Kafka events idempotently; reads serve history and pending notifications. |
| Storage backend | PostgreSQL, one database per shard | User requested replacing H2. PostgreSQL gives `ON CONFLICT`, real concurrency and standard tooling. No data migration: the schema is created empty. |
| Storage sharding | Preserved via explicit FNV partitions | Any worker can serve any user, regardless of which storage shard owns the user. |
| SSE source | API consumes `chat.events` | SSE survives worker death and does not depend on a gRPC stream to one worker. |

## 5. Architecture

```text
 HTTP/SSE clients
        |
        v
 +---------------- api ----------------+
 | Facades / Netty HTTP / SSE          |
 | KafkaChatGateway                    |
 |   produce chat.commands (key=user)  |
 |   consume chat.replies              |
 | EventStream consumes chat.events    |
 +-----------+--------------+----------+
             |              ^
   commands  |              | replies / events
             v              |
 +---------------- Kafka ----------------+
 | chat.commands            (3 partitions) |
 | chat.replies             (3 partitions) |
 | chat.events              (3 partitions) |
 | chat.users   compacted   (3 partitions) |
 | chat.persist.messages    (3 partitions) |
 | chat.persist.notifications(3 partitions)|
 | chat.acks                (3 partitions) |
 +---+-----------+-----------+------------+
     |           |           |
     v           v           v
  chat-1      chat-2      chat-3        consumer group "chat-service"
  local user-state cache (replayed from chat.users)
  command handler, session registry, event publisher
     |           |           |
     +----- gRPC storage router ------+
                 |
        +--------+--------+
        |        |        |
     storage-1 storage-2 storage-3
        ^        ^        ^
        |        |        |
   Kafka persistence consumers (partition 0/1/2)
                 |
        PostgreSQL volumes
```

### 5.1 Kafka topics

| Topic | Partitions | Key | Cleanup | Producer | Consumer |
| --- | ---: | --- | --- | --- | --- |
| `chat.commands` | 3 | user | delete | API | chat-service group |
| `chat.replies` | 3 | request id | delete | chat-service | API (unique group per API instance) |
| `chat.events` | 3 | user | delete | chat-service | API event stream (unique group per API instance) |
| `chat.users` | 3 | user | **compact** | chat-service | all chat workers (unique group each) + storage-N (partition N) |
| `chat.persist.messages` | 3 | sender | delete | chat-service | storage-N (partition N) |
| `chat.persist.notifications` | 3 | recipient | delete | chat-service | storage-N (partition N) |
| `chat.acks` | 3 | recipient | delete | chat-service | storage-N (partition N) |

Partition count equals the storage shard count. Producers set the partition
explicitly with `FNV-1a(user) mod shardCount`. Storage-N assigns only partition N for
the persistence topics, preserving the one-database-per-user-shard model without
ZooKeeper.

### 5.2 Local write model

Every chat worker runs a `UserStateStore` that consumes the compacted `chat.users`
topic from the beginning with a unique group id (`chat-state-<instance>`). It keeps a
global map of:

```text
user -> { online, notificationsEnabled, lastSeen }
```

The store is the authoritative view for command handling. It is updated on every
command that changes state, and the same update is produced to `chat.users` before
the command reply. Because these events are keyed by user and command ownership is
also per user, only one worker writes a user's state at a time. Every worker still
consumes all user events, so any worker can compute who is offline and resume any
user after a rebalance.

Sessions (listeners, live presence) remain local to the worker that currently owns
the user's command partition. A new owner recreates a session lazily from
`UserStateStore` when the next command for that user arrives.

### 5.3 Command and reply envelope

Commands are protobuf messages (new `messaging.proto`) carrying:

- `requestId` — UUID generated by the API.
- `operation` — `CONNECT`, `DISCONNECT`, `SEND`, `STATUS`, `HISTORY`,
  `SET_NOTIFICATIONS`, `GET_USER`, `PENDING`, `ACK`.
- `user`, `text`, `limit`, `enabled`, `notificationIds` as applicable.

Replies carry `requestId`, `ok`, an error code/message, and a typed payload. The API
maps domain errors to the existing HTTP statuses exactly as `GrpcErrors` does today.

## 6. Request flows

### 6.1 Connect

1. API publishes `CONNECT{user}` to `chat.commands`.
2. One worker owns the user's partition. If it already has a local session, it
   returns the current state (idempotent).
3. Otherwise it reads `UserStateStore`:
   - user present and `online == true`: create the in-memory session (`resume`);
     this is the normal path after a worker was killed.
   - user missing or offline: create/update the local state to `online = true`
     (`notificationsEnabled` defaults to `true` for a new user).
4. Produce the updated `UserState` to `chat.users` with `acks=all`.
5. Reply with `UserState`. No storage call happens on this path.

### 6.2 Send and status

1. API publishes `SEND{user,text}` or `STATUS{user,text}`.
2. Worker ensures a session (resume from `UserStateStore` if needed), then:
   - generate a deterministic message id from `requestId` (positive 63-bit hash) and
     a Snowflake id when no command context exists;
   - update no persistent state synchronously;
   - produce `MessagePersist{message}` to `chat.persist.messages`, partition =
     shard(sender);
   - for every user in `UserStateStore` with `online == false` and
     `notificationsEnabled == true`, produce `NotificationPersist{recipient,message}`
     to `chat.persist.notifications`, partition = shard(recipient). Notification ids
     are derived deterministically from `(messageId, recipient)` so replays are
     idempotent;
   - return the `Message` immediately.
3. Worker publishes `ChatEvent{message}` to `chat.events`.
4. Worker replies. The API returns `201` (`POST /messages`) or the status report
   (`POST /status`) without waiting for PostgreSQL.
5. API's event stream pushes the message to every local SSE subscriber.

`STATUS` is the same write path with the status message text. The status report now
comes from one logical worker rather than per-shard fan-out; the HTTP shape keeps
`shardCount`, `chats`, `delivered` and `queued` fields, with `delivered` reflecting
the API's SSE fan-out and `queued` the number of offline users.

### 6.3 History, user reads and settings

- `HISTORY` fans out to all storage shards, merges by `(createdAt, id)`, and trims to
  the requested limit. This is a read-only path and may miss the newest message until
  the storage consumer applies it.
- `GET_USER` reads `UserStateStore`; if the user is missing it falls back to one
  storage read and caches the result.
- `SET_NOTIFICATIONS` updates `UserStateStore` and produces a `chat.users` event.
  No storage write.
- `PENDING` reads the user's storage shard. `ACK` updates the local model and
  produces a `chat.acks` event; no storage write.

### 6.4 SSE and pending notifications

1. `GET /events/{user}` verifies the user exists and is online through `GET_USER`.
2. The API registers a local listener in the event stream.
3. The API sends `PENDING{user}`, writes each returned notification to the SSE stream,
   then sends `ACK{ids}`.
4. Live `ChatEvent`s are pushed to all subscribers (single-room semantics), while
   pending notifications go only to their user.
5. Killing a chat worker does not close the SSE socket; it is owned by the API. The
   next command is handled by the new partition owner.

### 6.5 Disconnect

`DISCONNECT` closes the local session, updates `UserStateStore` to `online = false`,
and produces the user event. No storage write. If the worker was killed earlier, the
new owner performs the same update when the disconnect command arrives.

## 7. Failure and no-loss behavior

- Kafka assigns each user's partition to exactly one live consumer. On worker death,
  the broker detects the missed heartbeat and reassigns the partition to a survivor.
  With `session.timeout.ms=6000` and `heartbeat.interval.ms=2000`, takeover is a few
  seconds, which is the visible dip in the metrics.
- The worker commits a command offset only after the reply and all produced records
  (user state, message persist, notifications, events) have been acknowledged by
  Kafka with `acks=all`. A crash before the commit replays the command.
- Deterministic message ids derived from `requestId` make replayed message appends
  idempotent. Storage inserts use the message id as the primary key and ignore
  duplicates.
- A compacted `chat.users` topic gives the new owner the latest user state even when
  the storage materialized view is behind.
- A crash after the persistence records are produced but before the reply may cause
  the API to time out; a client retry with a new request id may create a second
  message. **No committed message is lost.**
- SSE streams are API-owned and stay open. The API reconnects its Kafka consumers
  automatically after broker rebalances.

## 8. Metrics

New metrics (Prometheus text endpoint already exists on each container):

| Component | Metric | Type | Purpose |
| --- | --- | --- | --- |
| API | `archlabs_kafka_commands_total{operation,result}` | counter | accepted/failed commands |
| API | `archlabs_kafka_command_latency_seconds{operation}` | histogram | end-to-end command latency |
| API | `archlabs_kafka_inflight_commands` | gauge | requests waiting for replies |
| API | `archlabs_sse_events_total` | counter | events pushed to SSE clients |
| chat | `archlabs_kafka_commands_consumed_total{operation}` | counter | worker throughput |
| chat | `archlabs_kafka_command_processing_seconds{operation}` | histogram | worker processing time |
| chat | `archlabs_kafka_rebalances_total` | counter | partition reassignments |
| chat | `archlabs_sessions_resumed_total` | counter | lazy takeover of users |
| chat | `archlabs_user_state_events_total` | counter | local state updates |
| chat | `archlabs_persist_records_produced_total{kind}` | counter | async persistence output |
| storage | `archlabs_persist_records_consumed_total{kind}` | counter | async persistence input |
| storage | `archlabs_persist_consumer_lag` | gauge | pending persistence records |
| storage | `archlabs_db_pool_active` | gauge | active PostgreSQL connections |
| storage | `archlabs_db_query_seconds{operation}` | histogram | PostgreSQL latency |
| storage | `archlabs_db_errors_total` | counter | failed PostgreSQL operations |

The failover demonstration compares the request rate and
`archlabs_kafka_command_latency_seconds` before, during, and after
`docker compose stop chat-2`. The expected shape is a short flat/zero interval
followed by recovery on chat-1/chat-3.

## 9. Deployment changes

`compose.yaml`:

- Remove `zookeeper` and its volume.
- Add a single-node KRaft Kafka service on the internal `backend` network.
- Create the topics from the applications on startup (idempotent `AdminClient`).
- `api` depends on Kafka and the chat services; chat services depend on Kafka and the
  storage service(s).
- `chat-N` receives `KAFKA_BOOTSTRAP_SERVERS`, `CHAT_ID`, and `STORAGE_TARGETS` (or
  one `STORAGE_HOST`/`STORAGE_PORT`) instead of `ZOOKEEPER_CONNECT`.
- `api` receives `KAFKA_BOOTSTRAP_SERVERS` and the HTTP/metrics ports.
- Add `postgres-1`, `postgres-2`, `postgres-3` on the internal `backend` network with
  a named volume each, a healthcheck and no published ports.
- Storage services receive `KAFKA_BOOTSTRAP_SERVERS`, `SHARD_INDEX`, `SHARD_COUNT`,
  `ARCHLABS_DB_URL=jdbc:postgresql://postgres-N:5432/chat`, `ARCHLABS_DB_USER` and
  `ARCHLABS_DB_PASSWORD`. They no longer mount H2 volumes. On startup each storage
  service applies the schema migrations, resets its `online` flags and replays the
  compacted `chat.users` partition from the beginning before serving reads, so user
  presence is rebuilt from Kafka.
- Remove the H2 dependency from the build. The database is always created empty; no
  migration or import step is provided.

The `coordination` module and its ZooKeeper dependencies are removed from the
reactor and from `api`/`chat-service` dependencies once the Kafka path is in place.

## 10. Testing strategy

- Unit tests for command/reply codecs and partition selection (FNV parity with the
  storage router).
- `KafkaChatGatewayTest` with an in-process fake command bus: correlation, timeout,
  error mapping, pending/ack.
- `ChatCommandWorkerTest` with a fake bus and in-memory user state: connect, resume
  after simulated ownership loss, send, history, pending/ack, idempotent replay.
- `WriteBehindStorageTest`: message id determinism, explicit persistence partition,
  offline recipient filtering, duplicate insert ignored.
- `UserStateStoreTest`: compacted-topic replay, offline/online transitions, settings.
- Storage tests run against a real PostgreSQL started by embedded-postgres (Zonky) so
  `mvn test` stays Docker-free. The tests cover schema creation from migrations,
  idempotent `ON CONFLICT` inserts, `MERGE`-equivalent user state, restart and
  concurrent appends.
- Existing core/HTTP tests remain green with the legacy gRPC/in-process gateway; the
  HTTP contract is unchanged.
- A Docker Compose failover script (`perf/failover.sh`) starts load, stops `chat-2`,
  keeps sending, and records errors plus Prometheus metrics. Manual acceptance:
  zero lost sends, a visible dip, and recovery without restarting `api`.

## 11. Risks and trade-offs

- **Kafka becomes a hard dependency.** Broker loss stops command processing. The lab
  uses one broker; production would need replication. This replaces one hard
  dependency (ZooKeeper) with another (Kafka).
- **Two-hop latency.** Every command waits for produce, consume, process, produce,
  consume. Throughput improves on writes because the database is off the path, but
  per-request latency may be higher than direct gRPC.
- **External database latency and pool pressure.** PostgreSQL adds a network hop and
  connection limits. The persistence consumer is the only writer, and reads use a
  bounded HikariCP pool; slow queries must not block Kafka consumption.
- **Read-after-write lag.** History can miss the newest send until the storage
  consumer commits it. Pending notifications can lag for the same reason.
- **Local state memory.** Every worker replays the compacted user topic, so memory
  grows with the number of known users. The lab uses a small user set.
- **At-least-once duplicates.** Deterministic ids make message appends idempotent, but
  a client retry with a new request id creates a second message.
- **Storage shard failure.** A down storage shard or PostgreSQL instance delays
  persistence for its users; the chat command path still accepts messages. This is out
  of scope but should be documented.
