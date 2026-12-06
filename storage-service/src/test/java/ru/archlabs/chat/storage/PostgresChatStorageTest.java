package ru.archlabs.chat.storage;

import java.sql.Connection;
import java.sql.Statement;
import java.time.Instant;
import java.util.List;

import javax.sql.DataSource;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import ru.archlabs.chat.domain.ChatUser;
import ru.archlabs.chat.domain.Message;
import ru.archlabs.chat.domain.Notification;

final class PostgresChatStorageTest {
    private static EmbeddedPostgres postgres;
    private static DataSource dataSource;

    @BeforeAll
    static void startPostgres() throws Exception {
        postgres = EmbeddedPostgres.builder().start();
        dataSource = postgres.getPostgresDatabase();
    }

    @AfterAll
    static void stopPostgres() throws Exception {
        postgres.close();
    }

    @BeforeEach
    void cleanSchema() throws Exception {
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("DROP SCHEMA public CASCADE");
            statement.execute("CREATE SCHEMA public");
        }
    }

    @Test
    void insertMessageIsIdempotent() {
        PostgresChatStorage storage = new PostgresChatStorage(dataSource, 0, 1);
        storage.initialize();
        Message message = new Message(42L, "alice", "hello", Instant.ofEpochMilli(1000));

        storage.insertMessageIfAbsent(message);
        storage.insertMessageIfAbsent(message);

        Assertions.assertEquals(1, storage.history(10).size());
        Assertions.assertEquals(message, storage.history(10).getFirst());
    }

    @Test
    void insertNotificationIsIdempotent() {
        PostgresChatStorage storage = new PostgresChatStorage(dataSource, 0, 1);
        storage.initialize();
        Message message = new Message(42L, "alice", "hello", Instant.ofEpochMilli(1000));
        Notification notification =
                new Notification(7L, "bob", message, Instant.ofEpochMilli(1001));

        storage.insertNotificationIfAbsent(notification);
        storage.insertNotificationIfAbsent(notification);

        Assertions.assertEquals(1, storage.pendingNotifications("bob").size());
    }

    @Test
    void mergeUserKeepsLatestPresenceAndSettings() {
        PostgresChatStorage storage = new PostgresChatStorage(dataSource, 0, 1);
        storage.initialize();
        Instant first = Instant.ofEpochMilli(1000);
        Instant second = Instant.ofEpochMilli(2000);

        storage.mergeUser(new ChatUser("alice", true, true, first));
        storage.mergeUser(new ChatUser("alice", false, false, second));

        ChatUser user = storage.findUser("alice").orElseThrow();
        Assertions.assertFalse(user.online());
        Assertions.assertFalse(user.notificationsEnabled());
        Assertions.assertEquals(second, user.lastSeen());
    }

    @Test
    void historyOrdersByCreatedAtNotHashedId() {
        PostgresChatStorage storage = new PostgresChatStorage(dataSource, 0, 1);
        storage.initialize();
        storage.insertMessageIfAbsent(
                new Message(100L, "alice", "old", Instant.ofEpochMilli(1000)));
        storage.insertMessageIfAbsent(
                new Message(1L, "alice", "new", Instant.ofEpochMilli(2000)));

        Assertions.assertEquals("new", storage.history(1).getFirst().text());
    }

    @Test
    void committedMessagesSurviveReopen() {
        Instant at = Instant.ofEpochMilli(1000);
        PostgresChatStorage first = new PostgresChatStorage(dataSource, 0, 1);
        first.initialize();
        first.connect("alice", at);
        first.appendMessage("bob", "hello", List.of("alice"), at);

        PostgresChatStorage second = new PostgresChatStorage(dataSource, 0, 1);
        second.initialize();

        Assertions.assertEquals(1, second.history(10).size());
        Assertions.assertEquals("hello", second.history(10).getFirst().text());
        Assertions.assertEquals(1, second.pendingNotifications("alice").size());
        Assertions.assertTrue(second.findUser("alice").orElseThrow().online());
    }
}
