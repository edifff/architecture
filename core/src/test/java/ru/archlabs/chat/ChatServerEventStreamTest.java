package ru.archlabs.chat;

import java.time.Clock;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import ru.archlabs.chat.metrics.ChatMetrics;
import ru.archlabs.chat.service.ChatServerImpl;
import ru.archlabs.chat.storage.InMemoryChatStorage;

final class ChatServerEventStreamTest {
    @Test
    void eventStreamModeDoesNotDeliverPendingNotificationsLocally() {
        InMemoryChatStorage storage = new InMemoryChatStorage();
        try (ChatServerImpl first = new ChatServerImpl(storage)) {
            ChatSession alice = first.connect("alice");
            alice.setNotificationsEnabled(false);
            alice.close();
            first.connect("bob").send("pending");
        }

        try (ChatServerImpl second =
                new ChatServerImpl(
                        storage,
                        new ChatMetrics(),
                        Clock.systemUTC(),
                        ChatServerImpl.DeliveryMode.EVENT_STREAM)) {
            ChatServerContractTest.Inbox inbox = new ChatServerContractTest.Inbox();
            ChatSession alice = second.connect("alice");
            alice.addListener(inbox::accept);

            Assertions.assertNull(inbox.poll());
            Assertions.assertNotNull(second.findSession("alice"));
        }
    }

    @Test
    void disconnectByNameWorksWithoutALocalSession() {
        try (ChatServerImpl server =
                new ChatServerImpl(
                        new InMemoryChatStorage(),
                        new ChatMetrics(),
                        Clock.systemUTC(),
                        ChatServerImpl.DeliveryMode.EVENT_STREAM)) {
            server.connect("alice");
            server.disconnect("alice");

            Assertions.assertNull(server.findSession("alice"));
            Assertions.assertFalse(server.user("alice").online());
        }
    }
}
