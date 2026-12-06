# Kafka distribution, PostgreSQL storage and failover — implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace ZooKeeper routing with Kafka, make all chat writes asynchronous, keep SSE alive across chat-worker failure, and replace embedded H2 with external PostgreSQL.

**Architecture:** API publishes commands to `chat.commands` and consumes replies/events. Chat workers form one consumer group, keep a local user-state cache replayed from a compacted `chat.users` topic, and publish persistence events instead of writing storage. Storage services consume partition N of the persistence topics and materialize PostgreSQL. SSE is owned by the API, so killing a chat worker does not drop client sockets.

**Tech Stack:** Java 21, Maven, Kafka 3.9 clients, protobuf, Netty, Prometheus simpleclient, PostgreSQL 16, HikariCP, Flyway, embedded-postgres (Zonky) for tests.

**Spec:** `docs/superpowers/specs/2026-12-06-kafka-failover-design.ru.md`
(English mirror: `docs/superpowers/specs/2026-12-06-kafka-failover-design.md`)

## Global Constraints

- Java release 21; compiler runs with `-Werror`; checkstyle treats warnings as failures.
- No `var`; explicit types only. Javadoc required on types and protected methods.
- Import order: `java`, `javax`, `com`, `io`, `org`, `lombok`, `reactor`, `ru.archlabs`, separated by blank lines.
- No star imports, no static imports, no TODO comments, no trailing whitespace.
- All Kafka producers use `acks=all`; consumers commit only after the reply and produced records are acknowledged.
- Every storage write is idempotent by primary key (`ON CONFLICT DO NOTHING` or `MERGE`).
- No H2 runtime or test dependency remains after Task 8.
- No data migration from H2. Every deployment starts with an empty PostgreSQL database.

## Review Focus

- A command replayed after a worker crash must not create a duplicate message or notification.
- A user whose session lived on the killed worker must be resumed by the new partition owner without a storage write.
- Killing `chat-2` must not close `/events/{user}` sockets or leave the API waiting forever.
- A `CONNECT` followed immediately by `SEND` must work even when PostgreSQL has not yet applied the connect event.
- Storage idempotency must survive consumer rebalance and duplicate records.

## File Structure

```text
messaging/                         new shared Kafka module
  src/main/java/ru/archlabs/chat/messaging/
    KafkaTopics.java               topic names and partition count
    Partitions.java                FNV partition selection
    KafkaClients.java              producer/consumer/admin factories
    TopicInitializer.java          idempotent topic creation
proto/src/main/proto/messaging.proto
storage-service/
  src/main/resources/db/migration/V1__chat.sql
  src/main/java/ru/archlabs/chat/storage/
    PostgresChatStorage.java       PostgreSQL adapter
    KafkaPersistenceConsumer.java  partition-N persistence consumer
chat-service/
  src/main/java/ru/archlabs/chat/chat/
    UserStateStore.java            compacted user-topic cache
    ShardedChatStorage.java        gRPC read router by user
    LocalWriteModelChatStorage.java write-behind ChatStorage
    ChatCommandHandler.java        command dispatch
    ChatCommandWorker.java         Kafka loop
api/
  src/main/java/ru/archlabs/chat/api/
    KafkaChatGateway.java          ChatGateway over Kafka
    KafkaEventStream.java          chat.events -> local SSE listeners
core/
  src/main/java/ru/archlabs/chat/service/ChatServerImpl.java (modify)
  src/main/java/ru/archlabs/chat/service/ChatSessionImpl.java (modify)
  src/main/java/ru/archlabs/chat/domain/MessageIds.java
perf/failover.sh
compose.yaml                       Kafka + PostgreSQL, ZooKeeper removed
```

---

### Task 1: Kafka messaging module and protobuf contract

**Files:**
- Create: `messaging/pom.xml`
- Modify: `pom.xml` (add module, kafka version and dependency management)
- Create: `proto/src/main/proto/messaging.proto`
- Create: `messaging/src/main/java/ru/archlabs/chat/messaging/KafkaTopics.java`
- Create: `messaging/src/main/java/ru/archlabs/chat/messaging/Partitions.java`
- Create: `messaging/src/main/java/ru/archlabs/chat/messaging/KafkaClients.java`
- Create: `messaging/src/main/java/ru/archlabs/chat/messaging/TopicInitializer.java`
- Test: `messaging/src/test/java/ru/archlabs/chat/messaging/PartitionsTest.java`

**Interfaces:**
- Produces:
  - `KafkaTopics.COMMANDS = "chat.commands"`, `REPLIES`, `EVENTS`, `USERS`, `PERSIST_MESSAGES`, `PERSIST_NOTIFICATIONS`, `ACKS`.
  - `Partitions.shardOf(String user, int shardCount) -> int` (FNV-1a, same result as `ShardRouter`).
  - `KafkaClients.producer(String bootstrap) -> Producer<String, byte[]>`
  - `KafkaClients.consumer(String bootstrap, String group) -> Consumer<String, byte[]>`
  - `KafkaClients.admin(String bootstrap) -> Admin`
  - `TopicInitializer.ensureTopics(String bootstrap, int partitions)`

- [ ] **Step 1: Add the protobuf contract**

Create `proto/src/main/proto/messaging.proto`:

```proto
syntax = "proto3";
package archlabs.messaging;
option java_package = "ru.archlabs.proto.messaging";
option java_multiple_files = true;
import "common.proto";
import "chat.proto";

enum Operation {
  CONNECT = 0;
  DISCONNECT = 1;
  SEND = 2;
  STATUS = 3;
  HISTORY = 4;
  SET_NOTIFICATIONS = 5;
  GET_USER = 6;
  PENDING = 7;
  ACK = 8;
}

message ChatCommand {
  string request_id = 1;
  Operation operation = 2;
  string user = 3;
  string text = 4;
  int32 limit = 5;
  bool enabled = 6;
  repeated int64 notification_ids = 7;
}

message ChatReply {
  string request_id = 1;
  bool ok = 2;
  string error_code = 3;
  string error_message = 4;
  archlabs.common.UserState user = 5;
  archlabs.common.ChatMessage message = 6;
  repeated archlabs.common.ChatMessage messages = 7;
  repeated archlabs.common.ChatNotification notifications = 8;
  archlabs.chat.DeliveryReport report = 9;
}

message ChatEvent {
  archlabs.common.ChatMessage message = 1;
  string target_user = 2;
  bool broadcast = 3;
}

message UserStateEvent {
  string user = 1;
  bool online = 2;
  bool notifications_enabled = 3;
  int64 last_seen_epoch_millis = 4;
}

message MessagePersist {
  archlabs.common.ChatMessage message = 1;
}

message NotificationPersist {
  string recipient = 1;
  int64 notification_id = 2;
  archlabs.common.ChatMessage message = 3;
}

message AckPersist {
  string recipient = 1;
  repeated int64 notification_ids = 2;
}
```

- [ ] **Step 2: Create the module and version properties**

Add to the parent `pom.xml` `<modules>`: `messaging` after `proto`.
Add properties `kafka.version` (3.9.1), `postgresql.version` (42.7.4), `hikari.version` (6.2.1), `flyway.version` (10.21.0), `zonky.version` (2.1.0).
Create `messaging/pom.xml` with dependencies on `arch-labs-proto`, `org.apache.kafka:kafka-clients`, and JUnit (test).

- [ ] **Step 3: Write the failing partition test**

```java
@Test
void shardOfMatchesKnownFnvValues() {
    assertEquals(2, Partitions.shardOf("alice", 3));
    assertEquals(0, Partitions.shardOf("bob", 3));
    assertEquals(1, Partitions.shardOf("carol", 3));
}
```

Compute the three expected values once with the existing `ShardRouter` in a scratch JVM and
pin them as literals; the messaging module must not depend on the api module.

- [ ] **Step 4: Run the test and verify it fails**

Run: `mvn -pl messaging -am test -Dtest=PartitionsTest`
Expected: compilation failure because `Partitions` does not exist.

- [ ] **Step 5: Implement `Partitions`, `KafkaTopics` and `KafkaClients`**

`Partitions.shardOf` must copy the FNV-1a loop from `api/.../ShardRouter.java` exactly. `KafkaClients` sets `acks=all`, `enable.idempotence=true`, `max.in.flight.requests.per.connection=1`, string/byte serializers, `session.timeout.ms=6000`, `heartbeat.interval.ms=2000`, and `auto.offset.reset=earliest` for consumers. `TopicInitializer` creates `chat.users` with `cleanup.policy=compact` and the other topics with `cleanup.policy=delete`, all with `partitions` partitions and replication factor 1. `KafkaTopics` also exposes `int PARTITIONS = 3`.

- [ ] **Step 6: Run tests**

Run: `mvn -pl messaging -am test`
Expected: PASS.

- [ ] **Step 7: Commit**

```bash
git add pom.xml messaging proto/src/main/proto/messaging.proto
git commit -m "feat(messaging): add Kafka contract and partition helpers"
```

---

### Task 2: PostgreSQL storage adapter

**Files:**
- Modify: `pom.xml` (PostgreSQL, HikariCP, Flyway, Zonky properties)
- Modify: `storage-service/pom.xml`
- Create: `storage-service/src/main/resources/db/migration/V1__chat.sql`
- Create: `storage-service/src/main/java/ru/archlabs/chat/storage/PostgresChatStorage.java`
- Modify: `storage-service/src/main/java/ru/archlabs/chat/storage/StorageMain.java`
- Delete: `storage-service/src/main/java/ru/archlabs/chat/storage/JdbcChatStorage.java`
- Test: `storage-service/src/test/java/ru/archlabs/chat/storage/PostgresChatStorageTest.java`
- Modify: `storage-service/src/test/java/ru/archlabs/chat/storage/StorageGrpcServiceTest.java`
- Modify: `storage-service/src/test/java/ru/archlabs/chat/PersistentChatServerTest.java`

**Interfaces:**
- Consumes: `ChatStorage`, `Message`, `ChatUser`, `Notification`.
- Produces:
  - `PostgresChatStorage(String jdbcUrl, String user, String password, int shardIndex, int shardCount)`
  - `void insertMessageIfAbsent(Message message)`
  - `void insertNotificationIfAbsent(Notification notification)`
  - `void mergeUser(ChatUser user)`
  - `void markDelivered(long notificationId, Instant at)`

- [ ] **Step 1: Add the schema migration**

Create `V1__chat.sql`:

```sql
CREATE TABLE users (
    name VARCHAR(64) PRIMARY KEY,
    online BOOLEAN NOT NULL DEFAULT FALSE,
    notifications_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    last_seen BIGINT NOT NULL
);

CREATE TABLE messages (
    id BIGINT PRIMARY KEY,
    sender VARCHAR(64) NOT NULL,
    body VARCHAR(4000) NOT NULL,
    created_at BIGINT NOT NULL
);
CREATE INDEX messages_created_idx ON messages(created_at, id);

CREATE TABLE notifications (
    id BIGINT PRIMARY KEY,
    recipient VARCHAR(64) NOT NULL,
    message_id BIGINT NOT NULL,
    sender VARCHAR(64) NOT NULL,
    body VARCHAR(4000) NOT NULL,
    message_created_at BIGINT NOT NULL,
    created_at BIGINT NOT NULL,
    delivered_at BIGINT
);
CREATE INDEX notifications_pending_idx ON notifications(recipient, delivered_at);
```

- [ ] **Step 2: Write the failing storage test**

```java
@Test
void insertMessageIsIdempotent() {
    Message message = new Message(42L, "alice", "hello", Instant.ofEpochMilli(1000));
    storage.insertMessageIfAbsent(message);
    storage.insertMessageIfAbsent(message);
    assertEquals(1, storage.history(10).size());
}
```

Use an `EmbeddedPostgres` instance in `@BeforeAll`; pass its JDBC URL to `PostgresChatStorage`.

- [ ] **Step 3: Run it and verify failure**

Run: `mvn -pl storage-service -am test -Dtest=PostgresChatStorageTest`
Expected: compile failure because `PostgresChatStorage` does not exist.

- [ ] **Step 4: Implement `PostgresChatStorage`**

Use HikariCP for the `DataSource`. `initialize()` runs Flyway migrations, then ensures the schema. Implement all `ChatStorage` methods with PostgreSQL SQL:

- `connect`: `INSERT ... ON CONFLICT (name) DO UPDATE SET online = TRUE, last_seen = EXCLUDED.last_seen`.
- `disconnect`: `UPDATE users SET online = FALSE, last_seen = ? WHERE name = ?`.
- `setNotificationsEnabled`: `UPDATE users SET notifications_enabled = ? WHERE name = ?`; throw `ChatNotFoundException` when 0 rows.
- `findUser`, `allUsers`, `history`: plain `SELECT`.
- `insertMessageIfAbsent`: `INSERT ... ON CONFLICT (id) DO NOTHING`.
- `insertNotificationIfAbsent`: `INSERT ... ON CONFLICT (id) DO NOTHING`.
- `enqueueNotification`: generate notification id (see `MessageIds.notificationId`) and call `insertNotificationIfAbsent`.
- `pendingNotifications`: `WHERE recipient = ? AND delivered_at IS NULL ORDER BY id`.
- `markNotificationDelivered`: `UPDATE notifications SET delivered_at = ? WHERE id = ?`.
- `resetOnlineUsers`: `UPDATE users SET online = FALSE`.

- [ ] **Step 5: Update `StorageMain`**

Read `ARCHLABS_DB_URL`, `ARCHLABS_DB_USER`, `ARCHLABS_DB_PASSWORD`, `SHARD_INDEX`, `SHARD_COUNT`. Construct `PostgresChatStorage`. Keep the gRPC server and metrics server. Do not reset online users here; the Kafka consumer will reset and replay.

- [ ] **Step 6: Update storage tests**

Replace H2 URLs with `EmbeddedPostgres`. Add tests for duplicate notification insert, user merge, restart, and concurrent appends.

- [ ] **Step 7: Run storage tests**

Run: `mvn -pl storage-service -am test`
Expected: PASS.

- [ ] **Step 8: Commit**

```bash
git add pom.xml storage-service
git commit -m "feat(storage): replace H2 with PostgreSQL"
```

---

### Task 3: Storage Kafka persistence consumer

**Files:**
- Create: `storage-service/src/main/java/ru/archlabs/chat/storage/KafkaPersistenceConsumer.java`
- Modify: `storage-service/src/main/java/ru/archlabs/chat/storage/StorageMain.java`
- Test: `storage-service/src/test/java/ru/archlabs/chat/storage/KafkaPersistenceConsumerTest.java`

**Interfaces:**
- Consumes: `KafkaClients`, `KafkaTopics`, `PostgresChatStorage`, protobuf `MessagePersist`, `NotificationPersist`, `UserStateEvent`, `AckPersist`.
- Produces: `void start()`, `void close()`.

- [ ] **Step 1: Write the failing handler test**

```java
@Test
void appliesMessageAndUserEventsToLocalShard() {
    consumer.onUser(userEvent("alice", true, true));
    consumer.onMessage(messagePersist(7L, "alice", "hi"));
    assertEquals(1, storage.history(10).size());
}
```

- [ ] **Step 2: Run and verify failure**

Run: `mvn -pl storage-service -am test -Dtest=KafkaPersistenceConsumerTest`
Expected: compile failure.

- [ ] **Step 3: Implement the consumer**

Create one Kafka consumer per storage service, manually assign partition `SHARD_INDEX` for topics `chat.users`, `chat.persist.messages`, `chat.persist.notifications`, `chat.acks`. Decode protobuf and call the storage methods. Commit offsets after the database write. On startup, call `resetOnlineUsers()`, seek `chat.users` to the beginning (compacted state replay), and seek the persistence topics to their committed offsets (or the beginning on first start). Add counters for consumed records and lag.

- [ ] **Step 4: Wire into `StorageMain`**

Start the consumer before the gRPC server; close it in the shutdown hook.

- [ ] **Step 5: Run tests**

Run: `mvn -pl storage-service -am test`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add storage-service
git commit -m "feat(storage): consume asynchronous persistence topics"
```

---

### Task 4: Message ids and local user state

**Files:**
- Create: `core/src/main/java/ru/archlabs/chat/domain/MessageIds.java`
- Create: `chat-service/src/main/java/ru/archlabs/chat/chat/UserStateStore.java`
- Modify: `core/src/main/java/ru/archlabs/chat/service/ChatServerImpl.java`
- Modify: `core/src/main/java/ru/archlabs/chat/service/ChatSessionImpl.java`
- Test: `core/src/test/java/ru/archlabs/chat/domain/MessageIdsTest.java`
- Test: `chat-service/src/test/java/ru/archlabs/chat/chat/UserStateStoreTest.java`

**Interfaces:**
- Produces:
  - `MessageIds.messageId(String requestId) -> long` (positive 63-bit hash)
  - `MessageIds.notificationId(long messageId, String recipient) -> long`
  - `MessageIds.withCommand(String requestId, Supplier<T> action) -> T`
  - `UserStateStore.find(String user) -> Optional<LocalUser>`
  - `UserStateStore.put(LocalUser user)`
  - `UserStateStore.all() -> List<LocalUser>`
  - `UserStateStore.onEvent(UserStateEvent event)`

- [ ] **Step 1: Write the failing id test**

```java
@Test
void messageIdIsStableAndPositive() {
    long first = MessageIds.messageId("req-1");
    long second = MessageIds.messageId("req-1");
    assertEquals(first, second);
    assertTrue(first > 0);
}
```

- [ ] **Step 2: Implement `MessageIds`**

Use SHA-256 over the request id, take the first 8 bytes, and mask the sign bit. `withCommand` stores the request id in a `ThreadLocal`; `messageId()` without a context falls back to a Snowflake-like timestamp/counter. Clear the `ThreadLocal` in a `finally` block.

- [ ] **Step 3: Implement `UserStateStore`**

Keep a `ConcurrentHashMap<String, LocalUser>`. `onEvent` replaces the entry. Add `LocalUser` as a record with `name`, `online`, `notificationsEnabled`, `lastSeen`. `all()` returns a snapshot. The store is fed by the compacted `chat.users` consumer and by successful commands.

- [ ] **Step 4: Add the delivery mode to `ChatServerImpl`**

Add `enum DeliveryMode { LOCAL, EVENT_STREAM }` and a constructor overload. In `EVENT_STREAM`:
- `connect` does not deliver pending notifications;
- `send`/`sendStatus` do not call `delivery.deliver`;
- still enqueue notifications for offline recipients via `notifications.enqueue`.
Add `public ChatSession findSession(String user)` returning the local session or `null`,
and `public void disconnect(String user)` that closes the local session when present and
otherwise updates storage presence. Default `LOCAL` keeps all existing tests green.

- [ ] **Step 5: Run tests**

Run: `mvn -pl core,chat-service -am test`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add core chat-service
git commit -m "feat(core): add deterministic ids and event-stream delivery mode"
```

---

### Task 5: Chat command worker and write-behind storage

**Files:**
- Create: `chat-service/src/main/java/ru/archlabs/chat/chat/LocalWriteModelChatStorage.java`
- Create: `chat-service/src/main/java/ru/archlabs/chat/chat/ChatCommandHandler.java`
- Create: `chat-service/src/main/java/ru/archlabs/chat/chat/ChatCommandWorker.java`
- Create: `chat-service/src/main/java/ru/archlabs/chat/chat/ShardedChatStorage.java`
- Modify: `chat-service/src/main/java/ru/archlabs/chat/chat/ChatMain.java`
- Test: `chat-service/src/test/java/ru/archlabs/chat/chat/ChatCommandHandlerTest.java`
- Test: `chat-service/src/test/java/ru/archlabs/chat/chat/LocalWriteModelChatStorageTest.java`

**Interfaces:**
- Consumes: `KafkaClients`, `KafkaTopics`, `UserStateStore`, `ChatServerImpl`, `ShardedChatStorage` (new, routes reads by FNV).
- Produces:
  - `ChatCommandHandler.handle(ChatCommand command) -> ChatReply`
  - `LocalWriteModelChatStorage(ChatStorage readDelegate, Producer<String, byte[]> producer, UserStateStore state, String shardKey)`
  - `ChatCommandWorker.start()/close()`

- [ ] **Step 1: Write the failing handler test**

```java
@Test
void sendAfterOwnershipLossResumesSession() {
    state.put(new LocalUser("alice", true, true, 1L));
    ChatReply reply = handler.handle(command("req-1", SEND, "alice", "hello"));
    assertTrue(reply.getOk());
    assertEquals("hello", reply.getMessage().getText());
    assertEquals(1, producedMessages.size());
}
```

- [ ] **Step 2: Implement `LocalWriteModelChatStorage`**

Implement `ChatStorage`. Reads delegate to a `ShardedChatStorage` built from `STORAGE_TARGETS`. Writes:
- `connect`/`disconnect`/`setNotificationsEnabled`: update `UserStateStore`, publish `UserStateEvent`.
- `appendMessage`: build `Message` with `MessageIds.messageId()`, publish `MessagePersist`, return it.
- `enqueueNotification`: build `Notification` with `MessageIds.notificationId`, publish `NotificationPersist`, return it.
- `markNotificationDelivered`: publish `AckPersist`.
- `history`, `allUsers`, `pendingNotifications`: reads only.
- `findUser`: check `UserStateStore` first and return the local user when present; only
  fall back to the delegate when the user is unknown. This is required because
  `UserAccountService.connect` calls `connect` and then `require` immediately, before
  PostgreSQL has applied the connect event.
- `initialize`/`resetOnlineUsers`: no-op.

- [ ] **Step 3: Implement `ShardedChatStorage`**

A `ChatStorage` that owns one gRPC `GrpcChatStorage` per `STORAGE_TARGETS` entry. Route user-specific calls by `Partitions.shardOf(user, targets.size())`. `allUsers` and `history` fan out and merge (`history` sorted by `createdAt` then `id`; `allUsers` concatenated).

- [ ] **Step 4: Implement `ChatCommandHandler`**

Create a `ChatServerImpl` with `EVENT_STREAM` mode and `LocalWriteModelChatStorage`.
Keep a `ConcurrentHashMap<String, ChatSession>` of local sessions in the handler (like
`ChatGrpcService` does). `handle` switches on `Operation`:
- `CONNECT`: return `server.findSession(user)` when present; otherwise `server.connect(user)`
  and put the returned session in the map; on `ChatConflictException` return the current
  user state; on missing user create.
- `DISCONNECT`: remove the session from the map and call `server.disconnect(user)`.
- `SEND`/`STATUS`: get the session from the map or `server.findSession(user)`; if absent,
  `server.connect(user)` and put it (this is the lazy resume path after a rebalance);
  then `session.send` or `session.broadcastStatus`; publish `ChatEvent`; build
  `ChatReply`.
- `HISTORY`: `server.history(limit)`.
- `SET_NOTIFICATIONS`: `session.setNotificationsEnabled`.
- `GET_USER`: `server.user(user)`.
- `PENDING`: `storage.pendingNotifications(user)`.
- `ACK`: `storage.markNotificationDelivered` for each id.
Wrap each in `MessageIds.withCommand(command.getRequestId(), ...)` and catch domain exceptions to fill `errorCode`.

- [ ] **Step 5: Implement `ChatCommandWorker`**

Consume `chat.commands` as group `chat-service`. For each record, call `handler.handle`, produce `ChatReply` to `chat.replies` keyed by `requestId`, commit the offset. Add a `ConsumerRebalanceListener` incrementing `archlabs_kafka_rebalances_total` and logging assigned partitions. Use `max.poll.records=50`.

- [ ] **Step 6: Wire `ChatMain`**

Read `KAFKA_BOOTSTRAP_SERVERS`, `CHAT_ID`, `STORAGE_TARGETS`. Start `UserStateStore` (consumes compacted `chat.users` from earliest), `ChatCommandWorker`, the existing gRPC server (for legacy/tests), and metrics. Close all in the shutdown hook.

- [ ] **Step 7: Run tests**

Run: `mvn -pl chat-service -am test`
Expected: PASS.

- [ ] **Step 8: Commit**

```bash
git add chat-service
git commit -m "feat(chat): add Kafka command worker and write-behind storage"
```

---

### Task 6: API Kafka gateway and SSE event stream

**Files:**
- Create: `api/src/main/java/ru/archlabs/chat/api/KafkaChatGateway.java`
- Create: `api/src/main/java/ru/archlabs/chat/api/KafkaEventStream.java`
- Modify: `api/src/main/java/ru/archlabs/chat/ChatApplication.java`
- Modify: `api/src/main/java/ru/archlabs/chat/api/ShardAssignment.java` (or keep and map to Kafka partition)
- Test: `api/src/test/java/ru/archlabs/chat/api/KafkaChatGatewayTest.java`
- Test: `api/src/test/java/ru/archlabs/chat/api/KafkaEventStreamTest.java`

**Interfaces:**
- Consumes: `KafkaClients`, `KafkaTopics`, `Partitions`, protobuf `ChatCommand`, `ChatReply`, `ChatEvent`.
- Produces:
  - `KafkaChatGateway(String bootstrap, int partitions, Duration timeout)`
  - `AutoCloseable subscribe(String user, Consumer<Message> listener)`
  - `ShardAssignment shardAssignment(String user)` returns the Kafka partition id.

- [ ] **Step 1: Write the failing gateway test**

```java
@Test
void sendCompletesWhenReplyArrives() {
    gateway.send("alice", "hello");
    assertEquals(1, bus.publishedCommands().size());
    assertEquals(SEND, bus.publishedCommands().get(0).getOperation());
}
```

Use a fake `CommandBus` (publish to an in-memory map, complete replies from the test).

- [ ] **Step 2: Implement `KafkaChatGateway`**

Publish a `ChatCommand` to `chat.commands` with `partition = Partitions.shardOf(user, partitions)` and key `user`. Register a `CompletableFuture` in a pending map keyed by `requestId`. A replies consumer on a unique group completes the future. Apply the timeout; map `DEADLINE_EXCEEDED` to `ChatUnavailableException`. Map `errorCode` values to the same domain exceptions as `GrpcErrors`.

Implement `subscribe`:
1. `user(user)` to check online.
2. Register a listener in `KafkaEventStream`.
3. Send `PENDING`, emit notifications to the listener, then send `ACK`.
Return a handle that removes the listener.

- [ ] **Step 3: Implement `KafkaEventStream`**

Consume `chat.events` with a unique group (`api-events-<uuid>`). For each event:
- if `broadcast`, deliver to every local listener;
- if `target_user` is set, deliver only to that user's listeners.
Keep a bounded per-user buffer for events that arrive before the SSE attaches; drain it on subscribe. Increment `archlabs_sse_events_total`.

- [ ] **Step 4: Wire `ChatApplication`**

If `KAFKA_BOOTSTRAP_SERVERS` is set, use `KafkaChatGateway`; otherwise keep the existing gRPC/deterministic path for tests. Start/close the event stream with the gateway.

- [ ] **Step 5: Run tests**

Run: `mvn -pl api -am test`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add api
git commit -m "feat(api): route chat commands through Kafka and stream SSE events"
```

---

### Task 7: Compose, Kafka topics, metrics and failover script

**Files:**
- Modify: `compose.yaml`
- Modify: `perf/prometheus.yml`
- Create: `perf/failover.sh`
- Modify: `Dockerfile` (no H2-specific env; keep ports)
- Modify: `README.md`, `README.ru.md` (deployment and failover sections)

**Interfaces:**
- No new Java interfaces.

- [ ] **Step 1: Add Kafka and PostgreSQL to compose**

Remove `zookeeper` and `zookeeper-data`. Add one KRaft Kafka service on `backend` with topics auto-created by `TopicInitializer`. Add `postgres-1..3` with volumes `postgres-1-data..3`, healthchecks, and no published ports. Set `ARCHLABS_DB_URL`, `ARCHLABS_DB_USER`, `ARCHLABS_DB_PASSWORD` on storage services. Set `KAFKA_BOOTSTRAP_SERVERS` on api/chat/storage. Set `STORAGE_TARGETS=storage-1:9092,storage-2:9092,storage-3:9092` on chat services.

- [ ] **Step 2: Add topic initialization**

Call `TopicInitializer.ensureTopics(bootstrap, partitions)` from `ChatApplication` and `ChatMain` before starting consumers. Create `chat.users` with `cleanup.policy=compact`; all others with `cleanup.policy=delete`.

- [ ] **Step 3: Write the failover script**

`perf/failover.sh <users> <messages>`:
1. start `perf/load.sh` in the background;
2. sleep 5 seconds;
3. `docker compose stop chat-2`;
4. sleep 10 seconds;
5. wait for the load client;
6. query Prometheus for `rate(archlabs_kafka_commands_total[1m])` and
   `histogram_quantile(0.95, rate(archlabs_kafka_command_latency_seconds_bucket[1m]))`;
7. print a table with the before/during/after values.

- [ ] **Step 4: Update metrics scrape config**

Keep the same targets; add a storage job label. Add a `perf/README.md` section explaining the expected dip and the queries.

- [ ] **Step 5: Validate compose**

Run: `docker compose config`
Expected: valid configuration with `kafka`, `postgres-1..3`, no `zookeeper`.

- [ ] **Step 6: Commit**

```bash
git add compose.yaml Dockerfile perf README.md README.ru.md
git commit -m "feat(deploy): add Kafka and PostgreSQL, remove ZooKeeper"
```

---

### Task 8: Remove ZooKeeper and H2 leftovers

**Files:**
- Modify: `pom.xml` (remove `coordination` module, H2 property)
- Delete: `coordination/`
- Modify: `api/pom.xml`, `chat-service/pom.xml` (remove coordination dependency)
- Delete: `api/src/main/java/ru/archlabs/chat/api/ZooKeeperShardSelector.java`
- Delete: `api/src/test/java/ru/archlabs/chat/api/ZooKeeper*Test.java`
- Delete: `chat-service/.../GrpcChatStorage.java` only if unused; otherwise keep for the legacy gRPC path.
- Modify: `README.md`, `README.ru.md` to remove ZooKeeper instructions.

- [ ] **Step 1: Remove the module**

Delete the `coordination` directory and its `<module>` entry. Remove `curator` from properties and dependencies.

- [ ] **Step 2: Remove runtime references**

`ChatApplication` must not import `ZooKeeper*`. `ChatMain` must not import `ZooKeeper*`. Remove `ZOOKEEPER_CONNECT` from compose.

- [ ] **Step 3: Run the full build**

Run: `mvn -B test`
Expected: PASS. If a legacy test still references ZooKeeper, delete it rather than keeping the dependency.

- [ ] **Step 4: Commit**

```bash
git add -A
git commit -m "chore: remove ZooKeeper coordination"
```

---

### Task 9: End-to-end verification

**Files:**
- No production files; fix defects found here.

- [ ] **Step 1: Build and start the stack**

```bash
docker compose up -d --build
docker compose ps
```

Expected: `kafka`, `postgres-1..3`, `storage-1..3`, `chat-1..3`, `api`, `prometheus` healthy; no `zookeeper`.

- [ ] **Step 2: Run a smoke flow**

```bash
for user in alice bob carol; do
  curl -s -X POST "http://localhost:8080/sessions/$user" >/dev/null
done
curl -s -X POST http://localhost:8080/messages/bob \
  -H 'Content-Type: application/json' -d '{"text":"across shards"}'
curl -s 'http://localhost:8080/messages/alice?limit=10'
```

Expected: `201`, then the message appears in history after the storage consumer applies it (poll for up to 5 seconds).

- [ ] **Step 3: Run the failover test**

```bash
perf/failover.sh 10 20
```

Expected: zero request errors, a visible throughput dip around `chat-2` stop, full recovery, and `chat-1`/`chat-3` processing the replayed commands.

- [ ] **Step 4: Verify no synchronous writes**

Grep the chat-service runtime path for calls to `storage.connect`, `storage.appendMessage`, `storage.enqueueNotification`, `storage.markNotificationDelivered`. Only `LocalWriteModelChatStorage` may reference them, and it must publish instead of calling the delegate.

- [ ] **Step 5: Commit fixes**

```bash
git add -A
git commit -m "test: verify Kafka failover and PostgreSQL persistence"
```
