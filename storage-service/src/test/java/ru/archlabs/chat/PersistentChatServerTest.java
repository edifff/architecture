package ru.archlabs.chat;

import java.sql.Connection;
import java.sql.Statement;

import javax.sql.DataSource;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import ru.archlabs.chat.domain.ChatUser;
import ru.archlabs.chat.service.ChatServerImpl;
import ru.archlabs.chat.storage.PostgresChatStorage;


final class PersistentChatServerTest extends ChatServerContractTest {
    private static EmbeddedPostgres postgres;
    private static DataSource dataSource;

    private ChatServer server;

    @BeforeAll
    static void startPostgres() throws Exception {
        postgres = EmbeddedPostgres.builder().start();
        dataSource = postgres.getPostgresDatabase();
    }

    @AfterAll
    static void stopPostgres() throws Exception {
        postgres.close();
    }

    @Override
    ChatServer createServer() {
        resetSchema();
        server = new ChatServerImpl(new PostgresChatStorage(dataSource, 0, 1));
        return server;
    }

    private static void resetSchema() {
        try (Connection connection = dataSource.getConnection();
                Statement statement = connection.createStatement()) {
            statement.execute("DROP SCHEMA public CASCADE");
            statement.execute("CREATE SCHEMA public");
        } catch (Exception exception) {
            throw new IllegalStateException("Cannot reset PostgreSQL schema", exception);
        }
    }

    @Override
    void closeEnvironment() {
        if (server != null) {
            server.close();
        }
    }

    @Override
    int concurrentSenders() {
        return 4;
    }

    @Override
    int messagesPerSender() {
        return 10;
    }

    @Override
    int stressMessagesPerSender() {
        return 1;
    }

    @Test
    void normalRestartKeepsStateAndBufferedNotifications() throws Exception {
        ChatServerImpl first = new ChatServerImpl(new PostgresChatStorage(dataSource, 0, 1));
        ChatSession alice = first.connect("alice");
        alice.setNotificationsEnabled(false);
        alice.close();
        first.connect("bob").send("persisted while disabled");
        first.close();

        try (ChatServerImpl second = new ChatServerImpl(new PostgresChatStorage(dataSource, 0, 1))) {
            ChatUser state = second.user("alice");
            Assertions.assertFalse(state.online());
            Assertions.assertFalse(state.notificationsEnabled());
            Assertions.assertEquals(1, second.history(10).size());

            ChatServerContractTest.Inbox inbox = new Inbox();
            ChatSession reconnected = second.connect("alice");
            reconnected.addListener(inbox::accept);
            Assertions.assertNull(inbox.poll());

            reconnected.setNotificationsEnabled(true);
            Assertions.assertNotNull(inbox.await());
        }
    }

    @Test
    void crashRestartMarksUsersOfflineAndKeepsNotificationsPending() throws Exception {
        ChatServerImpl first = new ChatServerImpl(new PostgresChatStorage(dataSource, 0, 1));
        first.connect("alice").close();
        first.connect("bob").send("sent before crash");

        try (ChatServerImpl second = new ChatServerImpl(new PostgresChatStorage(dataSource, 0, 1))) {
            Assertions.assertFalse(second.user("alice").online());

            ChatServerContractTest.Inbox inbox = new Inbox();
            second.connect("alice").addListener(inbox::accept);
            Assertions.assertNotNull(inbox.await());
        } finally {
            first.close();
        }
    }

}
