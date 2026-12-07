# Arch Labs: Chat System

Многослойная чат-система. Runtime этой ветки использует Kafka для распределения команд и
PostgreSQL для хранения: входной контейнер (`api`) публикует каждую клиентскую команду в
Kafka, consumer group из `chat-service` воркеров выполняет её, а контейнеры хранения
применяют порождённые события к трём шардам PostgreSQL. HTTP- и SSE-соединения принадлежат
API, поэтому chat-воркеры могут падать и заменяться при ребалансировке consumer group, не
закрывая клиентские потоки.

ZooKeeper и H2 относились к предыдущей лабораторной и больше не входят в runtime.
Исторический дизайн кратко описан в конце файла.

## Стиль кода

```shell
mvn checkstyle:check
```

Checkstyle запускается на фазе `validate`; `var` запрещён. Проект намеренно не использует
Javadoc-комментарии, поэтому проверки Javadoc и повторяющихся строк в тестах отключены в
`suppressions.xml`.

## Архитектура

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
   локальный UserStateStore, восстановленный из chat.users
   обработчик команд, карта сессий, публикация событий и persistence
       |  gRPC-чтения (FNV(user)) и persistence (FNV(key))
       v
 storage-1          storage-2          storage-3
 (partition 0)      (partition 1)      (partition 2)
       |                  |                  |
       v                  v                  v
  postgres-1         postgres-2         postgres-3
```

| Слой | Модуль / контейнер | Ответственность |
| --- | --- | --- |
| Входной | `api` / `api` | Netty HTTP/SSE, фасады, валидация, JSON, Kafka request/reply |
| Домен | `chat-service` / `chat-N` | воркеры команд, состояние сессий, политика доставки, публикация событий |
| Хранение | `storage-service` / `storage-N` | gRPC read model, Kafka persistence consumers, PostgreSQL через JDBC |
| Контракты | `proto` | `common.proto`, `chat.proto`, `storage.proto`, `messaging.proto` |
| Обмен сообщениями | `messaging` | имена топиков, Kafka-клиенты, FNV-1a партиции, создание топиков |
| Ядро | `core` | доменные записи, политики, in-memory адаптер, метрики |
| Развёртывание | `compose.yaml`, `Dockerfile` | один образ на модуль (build arg `MODULE`) |

Модуль `coordination` и его зависимости от ZooKeeper/Curator удалены из reactor.

### Контракты

- `proto/src/main/proto/common.proto` — `ChatMessage`, `UserState`, `ChatNotification`,
  `Empty`.
- `proto/src/main/proto/chat.proto` — `ChatService` с `Connect`, `Disconnect`, `Send`,
  `Deliver`, `SendStatus`, `History`, `LocalHistory`, `SetNotifications`, `GetUser` и
  серверным стримингом `Subscribe`.
- `proto/src/main/proto/storage.proto` — `StorageService` с операциями присутствия,
  сообщений, истории, outbox и подтверждения доставки.
- `proto/src/main/proto/messaging.proto` — `ChatCommand`/`ChatReply` (`CONNECT`,
  `DISCONNECT`, `SEND`, `STATUS`, `HISTORY`, `SET_NOTIFICATIONS`, `GET_USER`, `PENDING`,
  `ACK`), `ChatEvent`, `UserStateEvent`, `MessagePersist`, `NotificationPersist`,
  `AckPersist`.

`ChatGateway` — шов между HTTP и runtime. `KafkaChatGateway`, `GrpcChatGateway` и
`ShardedChatGateway` реализуют его, поэтому фасады и обработчики не зависят от транспорта.
`ChatApplication` выбирает реализацию при старте:

- задан `KAFKA_BOOTSTRAP_SERVERS` — runtime Kafka command/reply (используется в compose);
- иначе задан `CHAT_SHARDS` — детерминированный fan-out по FNV-1a на gRPC-шарды (legacy);
- иначе — одна chat-цель `CHAT_HOST:CHAT_PORT` (legacy многослойное развёртывание).

## HTTP API

| Метод | Путь | Тело | Результат |
| --- | --- | --- | --- |
| `POST` | `/sessions/{user}` | пусто | `201` + состояние пользователя |
| `DELETE` | `/sessions/{user}` | пусто | `204` |
| `GET` | `/users/{user}` | — | `200` + состояние пользователя |
| `POST` | `/messages/{user}` | `{"text":"..."}` | `201` + сообщение |
| `GET` | `/messages/{user}?limit=50` | — | `200` + массив сообщений |
| `PUT` | `/notifications/{user}` | `{"enabled":true}` | `204` |
| `GET` | `/events/{user}` | — | `200` + `text/event-stream` |
| `POST` | `/status/{user}` | `{"text":"..."}` | `200` + отчёт о статусе |
| `GET` | `/shards/{user}` | — | `200` + назначение партиции |

Лимит истории по умолчанию `50`, максимум `1000`.

Поток событий отправляет JSON сообщения в событии `message`:

```text
event: message
data: {"id":1,"sender":"bob","text":"hello","createdAt":"..."}
```

Ошибки используют `{"error":"..."}` и маппятся так: валидация — `400`, неизвестные
пользователи — `404`, отсутствие доступного воркера или таймаут ответа — `503`,
непредвиденные сбои — `500`. Legacy gateway дополнительно маппит дублирующиеся или
закрытые сессии в `409`; Kafka-обработчик возобновляет или создаёт сессии, поэтому
несколько статусов отличаются:

- повторный `POST /sessions/{user}` возвращает `201` (сессия возобновляется), а не `409`;
- `POST /messages/{user}` и `POST /status/{user}` создают неизвестного пользователя и
  возвращают `201`/`200`;
- `DELETE /sessions/{unknown}` возвращает `204`;
- известный, но офлайн-пользователь получает `409` от history, настроек уведомлений и
  events.

`GET /shards/{user}` больше не читает назначение из ZooKeeper. Он возвращает Kafka-
партицию, которой принадлежит пользователь:

```json
{"user":"alice","shard":"2","shardCount":3}
```

`shardCount` берётся из `CHAT_PARTITIONS`, а `shard` — индекс партиции FNV-1a. Это та же
партиция, в которую попадают `chat.commands` пользователя и между воркерами которой
трафик перераспределяется при ребалансировке.

## Топики Kafka

| Топик | Партиции | Ключ | Очистка | Producer | Consumer |
| --- | ---: | --- | --- | --- | --- |
| `chat.commands` | 3 | user | delete | api | группа `chat-service` |
| `chat.replies` | 3 | request id | delete | chat worker | каждый экземпляр API (своя группа) |
| `chat.events` | 3 | user | delete | chat worker | каждый экземпляр API (своя группа) |
| `chat.users` | 3 | user | **compact** | chat worker | каждый chat worker (своя группа) + storage-N, партиция N |
| `chat.persist.messages` | 3 | sender | delete | chat worker | storage-N, партиция N |
| `chat.persist.notifications` | 3 | recipient | delete | chat worker | storage-N, партиция N |
| `chat.acks` | 3 | recipient | delete | chat worker | storage-N, партиция N |

`TopicInitializer` идемпотентно создаёт топики при старте (три партиции, replication
factor 1). Держите `CHAT_PARTITIONS=3`: воркер команд публикует ответы в фиксированный
`KafkaTopics.PARTITIONS` (3), а `SHARD_COUNT` должен совпадать с числом партиций топика,
чтобы шард хранения N читал партицию N.

Настройки клиентов в `KafkaClients`:

- producers идемпотентны, с `acks=all`, `max.in.flight.requests.per.connection=1` и
  неограниченными retry;
- consumers используют ручной commit, `auto.offset.reset=earliest`,
  `session.timeout.ms=6000`, `heartbeat.interval.ms=2000`, `max.poll.records=50`;
- consumer ответов и событий в API делает `seekToEnd` при первом назначении партиций,
  поэтому перезапущенный API не воспроизводит старые ответы и события;
- consumers `chat.users` читают с начала, потому что топик компактится и является
  авторитетной проекцией пользователей.

`Partitions.shardOf` — единственное отображение, используемое везде: FNV-1a по ключу по
модулю числа партиций. Команды и состояние пользователя ключуются по user, записи
persistence — по sender или recipient, ответы — по request id. Поэтому один и тот же
пользователь всегда попадает в одну и ту же партицию команд, и ей в каждый момент владеет
только один живой воркер.

## Потоки команд

### Connect

1. API публикует `CONNECT{user}` в `chat.commands` с ключом user.
2. Владелец партиции возобновляет существующую локальную сессию или создаёт новую,
   сначала читая пользователя из `UserStateStore`, а при промахе — из storage.
3. Воркер публикует обновлённый `UserStateEvent` в `chat.users` с `acks=all` и отвечает.
   Записи в базу на этом пути нет.

### Send и status

1. Воркер обеспечивает сессию (восстанавливает её из `UserStateStore`, если партиция
   переехала).
2. Он детерминированно строит id сообщения из request id команды (положительный 63-битный
   префикс SHA-256) и публикует `MessagePersist` в `chat.persist.messages` с партицией по
   отправителю.
3. Для каждого известного пользователя с `online == false` и включёнными уведомлениями он
   публикует `NotificationPersist` в `chat.persist.notifications` с партицией по
   получателю. Id уведомления строится из `(messageId, recipient)`, поэтому повторная
   команда даёт те же id.
4. Он публикует `ChatEvent` в `chat.events` и сразу отвечает. API возвращает `201` (или
   отчёт о статусе), не ожидая PostgreSQL.

Ответ status сохраняет прежнюю JSON-форму, но формируется одним воркером:

- `chats` — пользователи в проекции этого воркера;
- `queued` — офлайн-получатели с включёнными уведомлениями;
- `delivered` — `0` в этом runtime, потому что SSE fan-out выполняет API;
- `shardCount` — `1`, с одним отчётом, у которого `shard` равен `"kafka"`.

### History и чтение пользователей

- `HISTORY` требует онлайн-сессию. Запрос идёт во все шарды хранения по gRPC, результаты
  сливаются по `(createdAt, id)`, возвращаются последние `limit` сообщений.
- `GET_USER` читает `UserStateStore`, при промахе — шард хранения пользователя.
- `SET_NOTIFICATIONS` обновляет локальную проекцию и публикует событие `chat.users`.

История читает материализованное представление, поэтому может отставать от последней
отправки, пока storage consumer её не применит. Это принятый компромисс write-behind пути.

### SSE и отложенные уведомления

1. `GET /events/{user}` требует онлайн-сессию, после чего API регистрирует локального
   SSE-слушателя. Слушатель принадлежит процессу API, а не chat-воркеру.
2. API отправляет `PENDING{user}`, пишет полученные уведомления этому слушателю и
   отправляет `ACK{ids}`.
3. Broadcast-события доходят до всех локальных слушателей (семантика одной комнаты),
   адресные — до одного пользователя. API дедуплицирует по id сообщения в пределах
   последних 10 000 событий.
4. Остановка chat-воркера не закрывает SSE-сокет. Следующую команду пользователя выполнит
   новый владелец партиции.

### Disconnect

`DISCONNECT` закрывает локальную сессию, ставит `online = false` и публикует событие
пользователя. Записи в базу на этом пути тоже нет.

## Хранение

Каждый контейнер хранения владеет одной базой PostgreSQL 16:

- `storage-1` → `postgres-1:5432/chat`, `storage-2` → `postgres-2`, `storage-3` →
  `postgres-3`;
- Flyway при старте применяет `V1__chat.sql`: таблицы `users`, `messages`,
  `notifications`;
- `messages_created_idx` обслуживает `ORDER BY created_at DESC, id DESC`; история
  упорядочена по времени создания, а не по хешированному id;
- HikariCP предоставляет пул JDBC.

Записи применяет только persistence consumer партиции N:

| Запись | Операция sink | Идемпотентность |
| --- | --- | --- |
| `chat.users` | `mergeUser` | `ON CONFLICT (name) DO UPDATE` |
| `chat.persist.messages` | `insertMessageIfAbsent` | `ON CONFLICT (id) DO NOTHING` |
| `chat.persist.notifications` | `insertNotificationIfAbsent` | `ON CONFLICT (id) DO NOTHING` |
| `chat.acks` | `markNotificationDelivered` | update по id уведомления |

При старте шард сбрасывает флаги присутствия и воспроизводит свою партицию компактного
топика `chat.users`, поэтому `online` восстанавливается из Kafka, а не из устаревшей
строки. Упавший воркер не публикует событие offline, поэтому пользователь, чья последняя
запись `chat.users` была `online = true`, может снова стать онлайн после перезапуска
хранения. Consumer коммитит после каждой записи; упавшая запись повторяется с того же
offset.

Сообщения лежат на шарде отправителя, уведомления и подтверждения — на шарде получателя,
строки пользователей — на шарде пользователя. История делает fan-out, потому что
сообщение хранится только на шарде отправителя.

## Гарантии доставки, failover и повторы

- Kafka назначает каждую партицию команд ровно одному живому consumer. Когда воркер
  умирает, брокер замечает пропущенный heartbeat и переназначает партицию выжившему. При
  session timeout 6 с и heartbeat 2 с перехват занимает несколько секунд.
- Воркер коммитит offset команды только после того, как ответ опубликован и подтверждён с
  `acks=all`. Падение до коммита приводит к повторному выполнению команды.
- Детерминированные id сообщений и уведомлений вместе с `ON CONFLICT DO NOTHING` делают
  повторные записи идемпотентными. Runtime работает по схеме at-least-once, а не
  exactly-once: повторный запрос клиента с новым request id может создать второе
  сообщение.
- При таймауте ответа API отменяет ожидание, повторяет ту же команду один раз с тем же
  request id и выбрасывает `ChatUnavailableException` (`503`), только если вторая попытка
  тоже не уложилась. `CHAT_REPLY_TIMEOUT_MS` действует на попытку и по умолчанию равен
  `30000`.
- SSE-сокеты переживают смерть воркера, потому что принадлежат API. Его Kafka-consumers
  автоматически переподписываются после ребалансировки.
- Если шард хранения недоступен, persistence его пользователей останавливается, а путь
  команд продолжает отвечать. Чтения, которым нужен этот шард, падают; история падает,
  потому что делает fan-out во все шарды.
- Измерение реальной остановки: `perf/failover.sh` останавливает `chat-2` под нагрузкой.
  При 50 пользователях × 100 сообщениях и остановке на 15-й секунде пропускная способность
  упала примерно с 79 до 55 команд/с, а клиент нагрузки сообщил ноль ошибок. См.
  `perf/README.md`.

`perf/failover.sh 50 20` запускает ту же проверку. Скрипт завершается ошибкой, если клиент
нагрузки сообщил хотя бы об одной ошибке.

## Шардирование и масштабирование

- Число партиций равно числу шардов хранения. Отображение FNV-1a общее для API,
  chat-воркеров и storage consumers через модуль `messaging`.
- Владение чатом нигде не хранится. Kafka сама переносит партицию пользователя на
  выжившего; постоянного назначения, которое нужно чистить, нет.
- Storage-N назначает только партицию N persistence-топиков, что сохраняет модель «одна
  база на шард пользователей» без ZooKeeper.
- Добавление воркера добавляет ёмкость consumer group; добавление партиции или шарда
  меняет отображение для части пользователей и требует новой раскладки топиков, поэтому
  держите количества согласованными.
- Все RPC-чтения из chat в storage синхронные, но каждая запись находится вне пути
  запроса.

## Конфигурация

| Компонент | Переменная | По умолчанию | Значение |
| --- | --- | --- | --- |
| api | `KAFKA_BOOTSTRAP_SERVERS` | пусто | включает Kafka runtime |
| api | `CHAT_PARTITIONS` | `3` | партиции на топик и модуль FNV |
| api | `CHAT_REPLY_TIMEOUT_MS` | `30000` | ожидание ответа на попытку |
| api | `ARCHLABS_HTTP_PORT` | `8080` | порт Netty HTTP/SSE |
| api | `ARCHLABS_METRICS_PORT` | `9100` | порт метрик и health |
| api | `CHAT_SHARDS` | пусто | legacy список `id@host:port` |
| api | `CHAT_HOST`, `CHAT_PORT` | `localhost`, `9091` | legacy одна gRPC-цель |
| chat | `KAFKA_BOOTSTRAP_SERVERS` | пусто | выбирает Kafka runtime |
| chat | `CHAT_ID` | `chat-1` | id воркера в логах и группе state consumer |
| chat | `CHAT_PARTITIONS` | `3` | число партиций |
| chat | `STORAGE_TARGETS` | `localhost:9092` | список gRPC-целей storage через запятую |
| chat | `CHAT_METRICS_PORT` | `9101` | порт метрик и health |
| chat | `CHAT_PORT`, `SHARD_INDEX`, `SHARD_ID` | `9091`, `0`, `chat-<index>` | legacy gRPC режим |
| storage | `STORAGE_PORT` | `9092` | порт storage gRPC |
| storage | `STORAGE_METRICS_PORT` | `9102` | порт метрик и health |
| storage | `SHARD_INDEX`, `SHARD_COUNT` | `0`, `1` | партиция и модуль FNV |
| storage | `SHARD_ID` | `storage-<index>` | id в отчётах |
| storage | `ARCHLABS_DB_URL` | `jdbc:postgresql://localhost:5432/chat-<index>` | JDBC URL |
| storage | `ARCHLABS_DB_USER`, `ARCHLABS_DB_PASSWORD` | `postgres` | учётные данные |
| все | `HEALTH_PORT` | порт метрик модуля | цель Docker healthcheck |

## Запуск

```shell
docker compose up -d --build
docker compose ps
```

Наружу опубликованы только loopback-порты: api `127.0.0.1:8080` и Prometheus
`127.0.0.1:9090`. Контейнер `kafka` слушает `9092`, контейнеры `postgres-N` — `5432`, и оба
порта доступны только во внутренней сети `backend`. Chat gRPC `9091` и storage gRPC `9092`
(на контейнерах `storage-N`) тоже остаются внутренними; Kafka runtime не использует порт
chat gRPC. Метрики и health: `api:9100`, `chat-N:9101`, `storage-N:9102`.

Дымовой тест:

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

Пауза в одну секунду перед запросом истории сделана намеренно: сообщение становится
доступным в PostgreSQL только после того, как persistence consumer его применит. Без
паузы последнее сообщение может отсутствовать.

Просмотр runtime:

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

Проверка перезапуска: остановите chat-воркер и подключите того же пользователя снова;
партиция переедет на выжившего, сессия восстановится из `chat.users`, а API сохранит свой
SSE-сокет.

```shell
docker compose stop chat-2
curl -s -X POST http://localhost:8080/sessions/alice
docker compose start chat-2
```

Проверка перезапуска хранения: данные PostgreSQL лежат в именованных томах
`postgres-N-data`.

```shell
docker compose restart storage-2 postgres-2
curl -s -X POST http://localhost:8080/sessions/alice
curl -s 'http://localhost:8080/messages/alice?limit=10'
```

## Тесты

```shell
mvn test
docker compose --profile test run --rm tests
```

`mvn test` не требует Docker: `storage-service` поднимает встроенный PostgreSQL через
Zonky. Тестовый контейнер запускает тот же reactor.

| Тест | Что доказывает |
| --- | --- |
| `ProtoRoundTripTest` | сообщения проходят туда-обратно; дескрипторы сервисов существуют |
| `PartitionsTest` | значения FNV-1a совпадают с общим отображением, пробелы нормализуются |
| `InMemoryChatServerTest`, `ChatMetricsTest` | поведение домена, метрики |
| `ChatServerContractTest` | контракт, дублирующиеся подключения, конкурентные отправки |
| `ChatServerEventStreamTest` | режим доставки через поток событий |
| `MessageIdsTest` | детерминированные id сообщений и уведомлений |
| `PostgresChatStorageTest`, `PersistentChatServerTest` | схема Flyway, идемпотентные вставки, порядок истории, перезапуск |
| `KafkaPersistenceConsumerTest` | записи user, message, notification и ack применяются к шарду |
| `StorageGrpcServiceTest` | контракт хранения по gRPC |
| `ChatCommandHandlerTest` | возобновление connect/send, ошибки неизвестного пользователя, публикация событий |
| `LocalWriteModelChatStorageTest` | обновление локального состояния, офлайн-уведомления, ключ партиции ack |
| `UserStateStoreTest` | воспроизведение компактного топика, побеждает последнее событие |
| `ChatGrpcServiceTest` | legacy доменный контракт по gRPC |
| `FacadesTest`, `ChatHttpServerTest` | разбор входных данных, Netty HTTP/SSE |
| `ChatUnavailableHttpTest` | недоступный gateway маппится в `503` |
| `KafkaChatGatewayTest` | корреляция command/reply, маппинг ошибок, повтор после таймаута |
| `KafkaEventStreamTest` | дублирующиеся id событий доставляются один раз |
| `ShardRouterTest`, `ShardSpecTest` | legacy детерминированный выбор шарда |
| `ShardedChatGatewayTest` | legacy маршрутизация на три шарда, доставка, объединённая история |
| `InMemoryShardStorageTest` | in-memory шарды никогда не генерируют одинаковый id сообщения |

Покрытие конкурентности:

| Слой | Тест | Конкуренция |
| --- | --- | --- |
| Ядро | `concurrentSendsBeyondCoreCountKeepEveryMessage` | отправителей больше, чем ядер; каждое сообщение и id сохраняются |
| Ядро | `concurrentConnectBeyondCoreCountAllowsExactlyOneSession` | множество одновременных входов одного пользователя; побеждает ровно один |
| gRPC чата | `concurrentSendsBeyondCoreCountKeepEveryMessage` | конкурентные `Send` плюс один живой подписчик |
| API | `handlesMoreConcurrentClientsThanCores` | Netty-клиентов больше, чем ядер |
| API | `concurrentDuplicateConnectsBeyondCoreCountCreateOneSession` | HTTP-гонка на одного пользователя: один `201`, остальные `409` |

Failover воркера — свойство Kafka consumer group, поэтому он проверяется скриптом
`perf/failover.sh` на compose-стеке, а не in-process unit-тестом.

## Метрики

Каждый прикладной контейнер (`api`, `chat-N`, `storage-N`) отдаёт Prometheus text на своём
порту метрик:

| Метрика | Тип | Где |
| --- | --- | --- |
| `archlabs_kafka_commands_total{operation,result}` | counter | API и chat-воркеры |
| `archlabs_kafka_command_latency_seconds{operation}` | histogram | API и chat-воркеры |
| `archlabs_kafka_inflight_commands` | gauge | API |
| `archlabs_sse_events_total` | counter | API |
| `archlabs_kafka_rebalances_total` | counter | chat-воркеры |
| `archlabs_sessions_resumed_total` | counter | chat-воркеры |
| `archlabs_persist_records_produced_total{kind}` | counter | chat-воркеры |
| `archlabs_persist_records_consumed_total{kind}` | counter | шарды хранения |
| `archlabs_requests_total`, `archlabs_notifications_total`, `archlabs_online_users` | counter/gauge | домен |

Полезные запросы Prometheus:

```promql
sum(rate(archlabs_kafka_commands_total{result="ok"}[30s]))
histogram_quantile(0.95, rate(archlabs_kafka_command_latency_seconds_bucket[1m]))
```

## Известные ограничения

- Один KRaft-брокер с replication factor 1. Kafka — жёсткая зависимость для команд;
  потеря брокера останавливает их обработку. Для production нужно реплицирование.
- Доставка at-least-once. Детерминированные id делают записи в хранилище идемпотентными,
  но повторный запрос клиента с новым request id может создать второе сообщение.
- Отставание чтения после записи: история и отложенные уведомления могут не видеть
  последнюю запись, пока storage consumer её не закоммитит.
- Недоступный шард хранения задерживает persistence своих пользователей; путь команд при
  этом продолжает отвечать.
- Каждый воркер воспроизводит компактный топик `chat.users`, поэтому память растёт с
  числом известных пользователей.
- «Ядовитая» команда или запись persistence блокирует свою партицию: оба consumer'а
  возвращаются к упавшему offset и повторяют его бесконечно, без backoff и dead-letter
  топика.
- Healthcheck проверяет только живость процесса. `/metrics` возвращает `200`, даже если
  Kafka или PostgreSQL недоступны.

## Предыдущая лабораторная (история): ZooKeeper и H2

В прошлой лабораторной использовался тот же HTTP-контракт, но другой слой распределения и
хранения:

- `api` предлагал ключ пользователя в ZooKeeper; chat-сервисы публиковали число
  онлайн-сессий как эфемерные узлы и голосовали за наименее загруженного владельца.
  Победитель записывал свой id в `/archlabs/keys/<base64url(user)>`, а API опрашивал этот
  ключ перед маршрутизацией.
- Назначения были persistent и никогда не переносились автоматически: мёртвый владелец
  продолжал валить свои ключи до возвращения.
- `chat-service` синхронно вызывал `storage-service` по gRPC, и каждый шард хранения писал
  в собственный файл встроенной H2. Данные H2 в PostgreSQL не переносились.
- Прежний README по-прежнему доступен из истории git, например:

```shell
git show 9521a24^:README.md
git show 9521a24^:README.ru.md
```

Файлы H2 и том `zookeeper-data`, оставшиеся от прошлой лабораторной, текущим стеком не
используются и могут быть удалены.
