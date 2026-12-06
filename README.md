# Arch Labs: Chat System

> **Kafka/PostgreSQL branch:** the runtime now uses Kafka for command distribution and
> PostgreSQL for storage. ZooKeeper and H2 are removed. The ZooKeeper/H2 sections below
> describe the previous lab and are kept for history. See
> `docs/superpowers/specs/2026-12-06-kafka-failover-design.md` for the current design.

A layered chat system. The input container exposes Netty HTTP/SSE, the domain container
serves gRPC, and the storage container owns an embedded H2 database. The chat and storage
layers are sharded by user into three identical stacks, with the input container acting
as the scatter-gather aggregator and proposing each user key to ZooKeeper, where the chat
services elect its owner.

## Code style

```shell
mvn checkstyle:check
```

Checkstyle runs during `validate`; `var` is forbidden. The project intentionally uses
no Javadoc comments, so Javadoc checks and repeated-string checks in tests are
suppressed in `suppressions.xml`.

## Architecture

```text
api (Netty HTTP/SSE + Facades) --gRPC chat.proto--> chat (domain)
chat (domain) --gRPC storage.proto--> storage (JDBC/H2) --JDBC--> H2 file
api --key proposals--> ZooKeeper
chat --votes and ephemeral online-session load--> ZooKeeper
```

| Layer | Module / container | Responsibility | Contract |
| --- | --- | --- | --- |
| Input | `api` / `api` | Netty HTTP/SSE, Facade parsing, validation, protobuf conversion | `chat.proto` |
| Domain | `chat-service` / `chat-N` | sessions, delivery, notification fan-out | `chat.proto`, `storage.proto` |
| Storage | `storage-service` / `storage-N` | JDBC/H2, transactions, crash recovery | `storage.proto` |
| Contracts | `proto` | protobuf schemas and gRPC codegen | — |
| Core | `core` | domain records, policies, in-memory adapter, metrics | — |
| Coordination | `coordination` | Curator client, key election, live service nodes | ZooKeeper |

### Contracts

- `proto/common.proto` — `ChatMessage`, `UserState`, `ChatNotification`, `Empty`.
- `proto/chat.proto` — `ChatService` with `Connect`, `Disconnect`, `Send`, `Deliver`,
  `SendStatus`, `History`, `LocalHistory`, `SetNotifications`, `GetUser`, and
  server-streaming `Subscribe`.
- `proto/storage.proto` — `StorageService` with presence, message, history, outbox, and
  acknowledgement operations.

`ChatGrpcService` maps domain failures to gRPC statuses. `GrpcChatStorage` maps them
back to domain exceptions for the chat layer. `GrpcChatGateway` does the same for the
api layer, so HTTP status mapping stays independent of protobuf details.

### Input element

The input element is the `ChatFacades` group: one facade for sessions, messages,
notifications, and users. A facade parses JSON, validates it, and converts it into the
internal command represented by `ChatGateway`. In the layered deployment
`GrpcChatGateway` converts that internal call into a protobuf request; in the sharded
deployment `ShardedChatGateway` routes and aggregates across chat shards.

| Category | Facade | Netty handler |
| --- | --- | --- |
| Sessions | `SessionFacade` | `SessionsHandler` |
| Messages | `MessageFacade` | `MessagesHandler` |
| Notifications | `NotificationFacade` | `NotificationsHandler` |
| Users | `UserFacade` | `UsersHandler` |
| Event stream | `NotificationFacade` | `EventsHandler` |
| Shard assignment | `ShardFacade` | `ShardHandler` |

`ChatFacades` groups the facades. `ChatRequestRouter` chooses a route by method and
path, and `ResponseWriter` owns HTTP serialization. The HTTP layer depends on
`ChatGateway`, not on Netty internals or storage.

### Protocol

| Method | Path | Body | Result |
| --- | --- | --- | --- |
| `POST` | `/sessions/{user}` | empty | `201` + user state |
| `DELETE` | `/sessions/{user}` | empty | `204` |
| `GET` | `/users/{user}` | — | `200` + user state |
| `POST` | `/messages/{user}` | `{"text":"..."}` | `201` + message |
| `GET` | `/messages/{user}?limit=50` | — | `200` + message array |
| `PUT` | `/notifications/{user}` | `{"enabled":true}` | `204` |
| `GET` | `/events/{user}` | — | `200` + `text/event-stream` |
| `POST` | `/status/{user}` | `{"text":"..."}` | `200` + aggregated status report |
| `GET` | `/shards/{user}` | — | `200` + deterministic shard assignment |

The event stream sends:

```text
event: message
data: {"id":1,"sender":"bob","text":"hello","createdAt":"..."}
```

Errors use `{"error":"..."}` and map validation to `400`, duplicate/closed sessions to
`409`, unknown users to `404`, no eligible processing service to `503`, and unexpected
failures to `500`.

## Server-initiated load sharing with ZooKeeper

The layered system is split into three identical chat/storage stacks. The user is the
request key. The input container does not choose a shard: it proposes the key in
ZooKeeper, and the chat services vote for the right to serve it.

```text
                         ┌──────────────────────────── api (input) ──────────────────────────┐
HTTP/SSE clients ───────►│ Facade: propose key; chat services vote in ZooKeeper               │
                         │ per-user calls ──► elected shard    general calls ──► all shards   │
                         └───────┬───────────────────┬───────────────────┬───────────────────┘
                                 │ gRPC              │ gRPC              │ gRPC
                           chat-1│             chat-2│             chat-3│
                                 │ gRPC              │ gRPC              │ gRPC
                         storage-1            storage-2            storage-3
                                 │ JDBC              │ JDBC              │ JDBC
                          H2 volume 1          H2 volume 2          H2 volume 3
```

### ZooKeeper layout

| Path | Mode | Data | Written by |
| --- | --- | --- | --- |
| `/archlabs/services/chat-N` | ephemeral | `host\nport\nonlineUsers` | each chat service |
| `/archlabs/keys/<base64url(user)>` | persistent | empty = voting, `chat-N` = owner | the api facade and the winning chat service |
| `/archlabs/elections/<base64url(user)>/vote-...` | ephemeral sequential | `chat-N:onlineUsers` | every chat service that votes |

Each chat service publishes its current online-session count once per second. The node
is ephemeral, so a stopped container disappears from the directory automatically. The
`base64url` key encoding keeps arbitrary user names valid as znode names.

### Election flow

1. Read `/archlabs/keys/<base64url(user)>`. If it already contains a service id, use it.
2. Otherwise create an empty persistent key. This is the facade's only routing action.
3. Every chat service watches `/archlabs/keys`. On a new empty key, a service with
   `onlineUsers < CHAT_CAPACITY` creates an ephemeral sequential vote under
   `/archlabs/elections/<base64url(user)>/` with its id and current load. A full service
   abstains.
4. After a short vote window (200 ms by default), every voter reads the candidacies and
   picks the one with the smallest `onlineUsers`; ties go to the lexicographically
   smaller service id.
5. The winner writes its id into the key with `setData().withVersion(0)`. Exactly one
   service can win; the others see the version conflict and read the winner.
6. The facade polls the key until it becomes non-empty, then routes the request. The
   first request for a key pays the vote window; later requests read the stored owner.

If no winner appears within `CHAT_ASSIGNMENT_TIMEOUT_MS` (default 5000), the facade
deletes the still-empty key with a versioned delete and returns `503`. The next request
proposes the key again and starts a fresh election.

Assignments are persistent, so they survive api restarts. The named ZooKeeper volume
also keeps them across `docker compose restart`. `GET /shards/{user}` returns the stored
assignment; calling it for a new user triggers an election even before the first session.

Inspection:

```shell
docker compose exec zookeeper zkCli.sh -server localhost:2181 ls /archlabs/services
docker compose exec zookeeper zkCli.sh -server localhost:2181 ls /archlabs/elections
docker compose exec zookeeper zkCli.sh -server localhost:2181 get /archlabs/services/chat-1
docker compose exec zookeeper zkCli.sh -server localhost:2181 get /archlabs/keys/YWxpY2U
```

`YWxpY2U` is the base64url encoding of `alice`. To forget all assignments and let the
services elect owners again:

```shell
docker compose exec zookeeper zkCli.sh -server localhost:2181 deleteall /archlabs/keys
docker compose exec zookeeper zkCli.sh -server localhost:2181 deleteall /archlabs/elections
```

The facade recreates `/archlabs/keys` on the next proposal. Live chat services also
recreate `/archlabs/elections` when they vote.

### Live load demonstration

With the stack running, connect users one second apart so each service sees the updated
online count before the next election:

```shell
for user in alice bob carol dave eve frank; do
  curl -s -X POST "http://localhost:8080/sessions/$user" >/dev/null
  sleep 1
done
docker compose exec zookeeper zkCli.sh -server localhost:2181 ls /archlabs/services
docker compose exec zookeeper zkCli.sh -server localhost:2181 get /archlabs/services/chat-1
```

The `onlineUsers` field follows the number of connected users per shard. The winner of
each election is the least loaded **voter**, not a service chosen by the facade.

Compose sets `CHAT_CAPACITY=3` per chat service. A service at capacity stops voting; once
all three are full, a new key waits for the assignment timeout and returns `503`. Raise
`CHAT_CAPACITY` in `compose.yaml` for longer demos.

### Deterministic fallback

Set `ZOOKEEPER_CONNECT` to empty and keep `CHAT_SHARDS` to get the previous FNV-1a
mapping. The list must be identical and in the same order on every api replica. Each
entry is `host:port`, or `id@host:port` when the report id should differ from the host:
`CHAT_SHARDS=chat-1@chat-1:9091,chat-2@chat-2:9091,chat-3@chat-3:9091`. The compose
deployment always uses ZooKeeper.

### Failure behaviour

- ZooKeeper is a hard dependency for per-key routing. If it is unreachable, user-scoped
  requests return `500`.
- No service votes when all services are at `CHAT_CAPACITY`; the facade times out,
  removes the pending key, and returns `503`. A later request starts a new election.
- A chat service that stops disappears from `/archlabs/services` and stops voting. Keys
  already assigned to it keep failing until it returns; assignments are not moved
  automatically. This is the manual part of the load sharing.
- Fan-out calls still include every configured shard, so one stopped shard fails
  `history` and `status` even if no new key is assigned there. That is the same fail-fast
  behaviour as the earlier labs.
- Removing a shard from `CHAT_SHARDS` while its keys are still assigned makes those keys
  fail with “assigned to an unavailable shard”. Delete the assignments before changing
  the shard list.

### How a request flows

| Request | Input element behaviour |
| --- | --- |
| session, user, notification preference, subscription | one sub-request to the chat service assigned to `user` |
| send a message | store and deliver on `assigned(sender)`, then fan out `Deliver` to the other shards |
| history | validate the session on `assigned(user)`, fetch `LocalHistory` from every shard, merge and trim by time |
| status to all chats | one `SendStatus` plus `Deliver` on every other shard, then aggregate the reports |

The assigned service is read from ZooKeeper on every per-key call; a missing key is
proposed by the facade and elected by the chat services on first use.

The input container waits for all parallel gRPC calls with `CompletableFuture.join()`
before it writes the HTTP response. The fan-out runs on virtual threads. A request
either returns a complete aggregate or a mapped error, so the caller never sees a
half-built response.

### General operation: status for every chat

`POST /status/{user}` sends a status message from the user to every chat in the system.
The chat option models one shared room, so every user's chat is a view of the same
conversation and the set of chats related to the user is the set of all user chats. This
is exactly the operation that cannot be served by one shard, so it exercises the whole
pattern: the input element splits it into one sub-request per shard, every shard applies
it to the chats it owns and reports counters, and the input element combines the
per-shard counters into one response.

```shell
curl -X POST http://localhost:8080/status/alice \
  -H 'Content-Type: application/json' -d '{"text":"maintenance at 22:00"}'
```

```json
{
  "sender": "alice",
  "message": {"id": 7, "sender": "alice", "text": "maintenance at 22:00", "createdAt": "..."},
  "shardCount": 3,
  "chats": 4,
  "delivered": 2,
  "queued": 2,
  "shards": [
    {"shard": "chat-3", "chats": 1, "delivered": 1, "queued": 0},
    {"shard": "chat-1", "chats": 2, "delivered": 1, "queued": 1},
    {"shard": "chat-2", "chats": 1, "delivered": 0, "queued": 1}
  ]
}
```

`chats` is the number of user chats owned by each shard, `delivered` counts live
sessions with notifications enabled, and `queued` counts offline users whose pending
notifications were stored. The message itself is stored once, on the sender's shard;
other shards keep self-contained notification rows, so cross-shard delivery does not
need a foreign key to a message owned by another shard.

### Storage shard details

- Each storage container has its own H2 file in its own named volume.
- Identities are offset per shard: shard `i` starts at `i + 1` and increments by
  `shardCount`, so message ids stay unique after histories are merged.
- Notifications copy the message fields (`sender`, `body`, `message_created_at`).
  A notification can therefore reference a message that lives on a different shard.
- `StorageMain` reads `SHARD_INDEX`, `SHARD_COUNT`, and `SHARD_ID`; the chat container
  reads `SHARD_ID` for its delivery reports.

### Sharding trade-offs

- Fan-out cost is O(number of shards) per message and per status request.
- There is no replication inside a shard, so a stopped shard fails the requests whose
  users it owns; the system shows the pattern, not high availability.
- New keys are balanced by the services' live online sessions, but existing assignments
  are never moved. Rebalancing is manual: delete the key and election subtrees and let
  the services vote again.
- The first request per key pays the vote window (~200 ms); the facade only proposes the
  key and waits for the services' decision.
- Assignments and live service nodes make ZooKeeper a hard dependency of the input
  layer. The deterministic FNV-1a fallback is still available when ZooKeeper is not set.
- The input layer keeps no per-user state beyond ZooKeeper, so it can be replicated
  behind a load balancer without sticky sessions.

## Run

The only supported deployment is the sharded stack with one database per storage shard:

```shell
docker compose up -d --build
docker compose ps
```

Only two ports are published, both on loopback: api `127.0.0.1:8080` and Prometheus
`127.0.0.1:9090`. ZooKeeper listens on `2181` only inside the `backend` network and owns
the named `zookeeper-data` volume. Every shard listens on the same internal ports — chat
gRPC `9091` and metrics `9101`, storage gRPC `9092` and metrics `9102` — on the internal
`backend` network. Those ports are not reachable from the host: `api` reaches `chat-N`,
and each chat shard reaches `storage-N`, by service name through Docker's embedded DNS.
`frontend` carries only the published `api` and `prometheus` endpoints.

To inspect the internal network instead of publishing ports:

```shell
docker compose exec chat-1 getent hosts storage-1   # Docker DNS inside the network
docker compose exec chat-1 sh                       # debug from inside a container
curl -s http://127.0.0.1:8080/shards/alice          # still via the single ingress
```

```shell
for user in alice bob carol dave; do
  curl -s -X POST "http://localhost:8080/sessions/$user" >/dev/null
done
curl -s http://localhost:8080/shards/alice
curl -s http://localhost:8080/shards/bob
curl -s -X POST http://localhost:8080/messages/bob \
  -H 'Content-Type: application/json' -d '{"text":"across shards"}'
curl -s 'http://localhost:8080/messages/alice?limit=10'
curl -s -X POST http://localhost:8080/status/alice \
  -H 'Content-Type: application/json' -d '{"text":"maintenance at 22:00"}'
```

The `shards` calls show the assignments stored in ZooKeeper; because load is live, two
new users may land on the same shard until its online count is published. The history
request proves the input layer merged messages written to different shards. The status
response shows a non-zero `chats` count on every shard that owns at least one user.

Persistence check for one shard:

```shell
curl -s http://localhost:8080/shards/alice       # for example chat-3 / storage-3
docker compose restart chat-3 storage-3
curl -s -X POST http://localhost:8080/sessions/alice
curl -s 'http://localhost:8080/messages/alice?limit=10'
```

### Tests

```shell
mvn test
docker compose --profile test run --rm tests
```

The separate test container runs the full reactor with no Docker-in-Docker dependency
because the storage tests use embedded H2.

| Test | What it proves |
| --- | --- |
| `ProtoRoundTripTest` | messages round-trip; service descriptors exist |
| `InMemoryChatServerTest`, `ChatMetricsTest` | domain behavior, concurrency, metrics |
| `JdbcChatStorageTest`, `PersistentChatServerTest` | H2, restart, crash recovery, disjoint shard identities |
| `StorageGrpcServiceTest` | storage contract over gRPC |
| `ChatGrpcServiceTest` | domain contract, `Deliver`, `SendStatus`, `LocalHistory` over gRPC |
| `FacadesTest`, `ChatHttpServerTest`, `GrpcChatGatewayTest` | input parsing, Netty HTTP/SSE, gRPC gateway |
| `ChatUnavailableHttpTest` | no eligible processing service maps to `503` |
| `ShardRouterTest`, `DeterministicShardSelector` usage | stable FNV-1a fallback assignments and balanced distribution |
| `ShardedChatGatewayTest` | three in-process shards: routing, cross-shard live delivery, offline queueing, merged history, aggregated status |
| `ZooKeeperKeyRegistryTest` | key creation, persistent assignments, live service loads, unusual key names |
| `ZooKeeperServiceLoadPublisherTest` | ephemeral service node, load updates, removal on close |
| `ZooKeeperKeyElectionTest` | least-loaded vote wins, full services abstain, current load is used, one winner under concurrency |
| `ZooKeeperShardSelectorTest` | key proposal, wait for a winner, timeout, stale-shard rejection |
| `ZooKeeperShardedGatewayTest` | three in-process shards plus embedded ZooKeeper: server-side voting, reuse across a facade restart, end-to-end messaging, all-full timeout |
| `InMemoryShardStorageTest` | in-memory shards never generate the same message id |

### Concurrency and failure tests

Every concurrency layer has a stress test with
`Runtime.getRuntime().availableProcessors() + 4` workers, so the worker count is always
greater than the core count.

| Layer | Test | Contention / failure |
| --- | --- | --- |
| Core | `concurrentSendsBeyondCoreCountKeepEveryMessage` | more senders than cores; every message and id is retained |
| Core | `concurrentConnectBeyondCoreCountAllowsExactlyOneSession` | many simultaneous logins for one user; exactly one wins |
| Storage | `concurrentFirstConnectsBeyondCoreCountAreSafe` | many simultaneous first-time `connect` calls on one H2 row |
| Storage | `concurrentAppendsBeyondCoreCountKeepIdsUnique` | parallel H2 transactions, unique identity values |
| Chat gRPC | `concurrentSendsBeyondCoreCountKeepEveryMessage` | concurrent `Send` calls plus one live subscriber |
| API | `handlesMoreConcurrentClientsThanCores` | more Netty clients than cores, merged history verified |
| API | `concurrentDuplicateConnectsBeyondCoreCountCreateOneSession` | HTTP race on one user: one `201`, the rest `409` |
| Sharding | `handlesMoreConcurrentUsersThanCoresAcrossShards` | concurrent users across all three shards and cross-shard delivery |
| Sharding | `concurrentDuplicateConnectBeyondCoreCountCreatesOneSession` | race on the shard-selected user |
| Sharding | `failsWhenOneShardIsUnavailable` | one shard is stopped; general calls fail fast, single-shard reads still work |
| ZooKeeper | `exactlyOneServiceWinsUnderConcurrency` | many services vote for one key at once; exactly one assignment wins |

Five real races were exposed and fixed by these tests:

- H2 `connect` used `UPDATE` followed by `INSERT`, so simultaneous first-time connects
  could violate the primary key. It now uses `MERGE INTO users ... KEY(name)`, which
  preserves the notification preference for existing users.
- gRPC server-stream observers are not thread-safe. Concurrent sends could call
  `onNext` from several threads, so the subscription listener now serializes stream
  writes.
- Curator's `PersistentNode.setData` writes in the background, so a facade could read
  the old service load immediately after a publish. The publisher now also performs a
  synchronous `setData` and retries while the ephemeral node is being recreated.
- A chat service could miss a key created while its `CuratorCache` was still starting.
  The election now waits for the cache's `initialized` event and replays existing keys
  before accepting new ones.
- A failed election left an empty key behind, so services that had abstained never voted
  for it again after capacity became available. The facade now deletes a still-empty key
  on timeout with a versioned delete; the next request starts a fresh election.

The unavailable-shard test deliberately breaks the system: `POST /status/{user}` and
merged history raise `ChatInternalException` when any shard is down, while
`GET /users/{user}` for a user on a live shard still succeeds. That is the expected
fail-fast behaviour without replication.

## Performance

The load client and measured scaling data are in `perf/README.md`.

```shell
perf/load.sh 1 20
perf/load.sh 10 20
perf/load.sh 50 20
```
