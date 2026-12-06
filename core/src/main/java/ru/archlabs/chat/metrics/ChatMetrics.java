package ru.archlabs.chat.metrics;

import io.prometheus.client.CollectorRegistry;
import io.prometheus.client.Counter;
import io.prometheus.client.Gauge;
import io.prometheus.client.Histogram;

/**
 * Prometheus counters for processed requests and delivered/stored notifications.
 */
public final class ChatMetrics {
    private static final String OPERATION = "operation";
    private static final String KIND = "kind";

    private final CollectorRegistry registry = new CollectorRegistry();
    private final Counter requests;
    private final Counter notifications;
    private final Gauge onlineUsers;
    private final Counter kafkaCommands;
    private final Histogram kafkaLatency;
    private final Gauge kafkaInflight;
    private final Counter sseEvents;
    private final Counter kafkaRebalances;
    private final Counter sessionsResumed;
    private final Counter persistProduced;
    private final Counter persistConsumed;

    public ChatMetrics() {
        requests =
                Counter.build()
                        .name("archlabs_requests_total")
                        .help("Number of chat requests processed")
                        .labelNames(OPERATION)
                        .register(registry);
        notifications =
                Counter.build()
                        .name("archlabs_notifications_total")
                        .help("Number of notifications by kind")
                        .labelNames(KIND)
                        .register(registry);
        onlineUsers =
                Gauge.build()
                        .name("archlabs_online_users")
                        .help("Current number of online users")
                        .register(registry);
        kafkaCommands =
                Counter.build()
                        .name("archlabs_kafka_commands_total")
                        .help("Number of Kafka chat commands")
                        .labelNames(OPERATION, "result")
                        .register(registry);
        kafkaLatency =
                Histogram.build()
                        .name("archlabs_kafka_command_latency_seconds")
                        .help("Kafka chat command latency")
                        .labelNames(OPERATION)
                        .register(registry);
        kafkaInflight =
                Gauge.build()
                        .name("archlabs_kafka_inflight_commands")
                        .help("Commands waiting for a reply")
                        .register(registry);
        sseEvents =
                Counter.build()
                        .name("archlabs_sse_events_total")
                        .help("Events pushed to SSE clients")
                        .register(registry);
        kafkaRebalances =
                Counter.build()
                        .name("archlabs_kafka_rebalances_total")
                        .help("Kafka consumer rebalances")
                        .register(registry);
        sessionsResumed =
                Counter.build()
                        .name("archlabs_sessions_resumed_total")
                        .help("Sessions resumed after a partition move")
                        .register(registry);
        persistProduced =
                Counter.build()
                        .name("archlabs_persist_records_produced_total")
                        .help("Persistence records produced")
                        .labelNames(KIND)
                        .register(registry);
        persistConsumed =
                Counter.build()
                        .name("archlabs_persist_records_consumed_total")
                        .help("Persistence records consumed")
                        .labelNames(KIND)
                        .register(registry);
    }

    public void kafkaCommand(String operation, String result) {
        kafkaCommands.labels(operation, result).inc();
    }

    public void kafkaLatency(String operation, double seconds) {
        kafkaLatency.labels(operation).observe(seconds);
    }

    public void kafkaInflight(int count) {
        kafkaInflight.set(count);
    }

    public void sseEvent() {
        sseEvents.inc();
    }

    public void kafkaRebalance() {
        kafkaRebalances.inc();
    }

    public void sessionResumed() {
        sessionsResumed.inc();
    }

    public void persistProduced(String kind) {
        persistProduced.labels(kind).inc();
    }

    public void persistConsumed(String kind) {
        persistConsumed.labels(kind).inc();
    }

    public void requestProcessed(String operation) {
        requests.labels(operation).inc();
    }

    public void notificationDelivered(String kind, int count) {
        if (count > 0) {
            notifications.labels(kind).inc(count);
        }
    }

    public void notificationStored(int count) {
        notificationDelivered("stored", count);
    }

    public void onlineUsers(int count) {
        onlineUsers.set(count);
    }

    public double requestCount(String operation) {
        return requests.labels(operation).get();
    }

    public double notificationCount(String kind) {
        return notifications.labels(kind).get();
    }

    public double onlineUsers() {
        return onlineUsers.get();
    }

    public CollectorRegistry registry() {
        return registry;
    }
}
