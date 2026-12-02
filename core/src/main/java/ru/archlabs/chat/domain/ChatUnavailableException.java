package ru.archlabs.chat.domain;

/**
 * No processing service is currently able to accept the request.
 */
public final class ChatUnavailableException extends ChatException {
    public ChatUnavailableException(String message) {
        super(message);
    }
}
