package ru.archlabs.chat.api;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import ru.archlabs.chat.domain.Message;
import ru.archlabs.proto.common.ChatMessage;
import ru.archlabs.proto.messaging.ChatEvent;

final class KafkaEventStreamTest {
    @Test
    void duplicateMessageEventIsDeliveredOnce() {
        KafkaEventStream stream = new KafkaEventStream();
        List<Message> received = new ArrayList<Message>();
        stream.subscribe("alice", received::add);
        ChatEvent event =
                ChatEvent.newBuilder()
                        .setBroadcast(true)
                        .setMessage(
                                ChatMessage.newBuilder()
                                        .setId(7L)
                                        .setSender("bob")
                                        .setText("hello")
                                        .setCreatedAtEpochMillis(1000))
                        .build();

        stream.onEvent(event);
        stream.onEvent(event);

        Assertions.assertEquals(1, received.size());
        stream.close();
    }
}
