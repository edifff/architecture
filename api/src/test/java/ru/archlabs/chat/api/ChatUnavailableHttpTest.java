package ru.archlabs.chat.api;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import ru.archlabs.chat.http.ChatHttpServer;

final class ChatUnavailableHttpTest {
    @Test
    void mapsUnavailableServiceTo503() throws Exception {
        FakeChatGateway gateway = new FakeChatGateway();
        gateway.unavailable(true);
        ChatHttpServer http = new ChatHttpServer(ChatFacades.over(gateway), 0);
        http.start();
        try {
            HttpClient client =
                    HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
            URI uri = http.baseUri().resolve("/sessions/alice");
            HttpRequest request =
                    HttpRequest.newBuilder(uri)
                            .POST(HttpRequest.BodyPublishers.noBody())
                            .build();

            HttpResponse<String> response =
                    client.send(request, HttpResponse.BodyHandlers.ofString());

            Assertions.assertEquals(503, response.statusCode());
            Assertions.assertTrue(response.body().contains("No chat service is available"));
        } finally {
            http.close();
        }
    }
}
