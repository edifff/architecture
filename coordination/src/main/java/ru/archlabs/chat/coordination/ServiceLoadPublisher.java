package ru.archlabs.chat.coordination;

/**
 * A service that publishes its live online-session count.
 */
public interface ServiceLoadPublisher extends AutoCloseable {
    void publish(int onlineUsers);

    @Override
    void close();
}
