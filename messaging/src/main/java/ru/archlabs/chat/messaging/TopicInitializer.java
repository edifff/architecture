package ru.archlabs.chat.messaging;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.TopicExistsException;

/**
 * Creates the chat topics idempotently.
 */
public final class TopicInitializer {
    private TopicInitializer() {
    }

    /**
     * Ensures every chat topic exists with the requested partition count.
     *
     * @param bootstrap Kafka bootstrap servers
     * @param partitions number of partitions per topic
     */
    public static void ensureTopics(String bootstrap, int partitions) {
        try (Admin admin = KafkaClients.admin(bootstrap)) {
            List<NewTopic> topics = new ArrayList<NewTopic>();
            topics.add(topic(KafkaTopics.COMMANDS, partitions, TopicConfig.CLEANUP_POLICY_DELETE));
            topics.add(topic(KafkaTopics.REPLIES, partitions, TopicConfig.CLEANUP_POLICY_DELETE));
            topics.add(topic(KafkaTopics.EVENTS, partitions, TopicConfig.CLEANUP_POLICY_DELETE));
            topics.add(topic(KafkaTopics.USERS, partitions, TopicConfig.CLEANUP_POLICY_COMPACT));
            topics.add(
                    topic(
                            KafkaTopics.PERSIST_MESSAGES,
                            partitions,
                            TopicConfig.CLEANUP_POLICY_DELETE));
            topics.add(
                    topic(
                            KafkaTopics.PERSIST_NOTIFICATIONS,
                            partitions,
                            TopicConfig.CLEANUP_POLICY_DELETE));
            topics.add(topic(KafkaTopics.ACKS, partitions, TopicConfig.CLEANUP_POLICY_DELETE));
            create(admin, topics);
        }
    }

    private static NewTopic topic(String name, int partitions, String cleanupPolicy) {
        NewTopic topic = new NewTopic(name, partitions, (short) 1);
        return topic.configs(Map.of(TopicConfig.CLEANUP_POLICY_CONFIG, cleanupPolicy));
    }

    private static void create(Admin admin, List<NewTopic> topics) {
        try {
            admin.createTopics(topics).all().get();
        } catch (ExecutionException exception) {
            if (exception.getCause() instanceof TopicExistsException) {
                return;
            }
            throw new IllegalStateException("Cannot create Kafka topics", exception);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while creating Kafka topics", exception);
        }
    }
}
