package ru.archlabs.chat.domain;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

final class MessageIdsTest {
    @Test
    void messageIdIsStableAndPositive() {
        long first = MessageIds.messageId("req-1");
        long second = MessageIds.messageId("req-1");

        Assertions.assertEquals(first, second);
        Assertions.assertTrue(first > 0);
    }

    @Test
    void commandContextMakesNextMessageDeterministic() {
        long first = MessageIds.withCommand("req-2", MessageIds::nextMessageId);
        long second = MessageIds.withCommand("req-2", MessageIds::nextMessageId);

        Assertions.assertEquals(first, second);
        Assertions.assertTrue(MessageIds.nextMessageId() > 0);
    }

    @Test
    void notificationIdDependsOnRecipient() {
        Assertions.assertNotEquals(
                MessageIds.notificationId(7L, "alice"),
                MessageIds.notificationId(7L, "bob"));
    }
}
