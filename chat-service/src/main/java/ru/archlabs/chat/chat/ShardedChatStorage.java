package ru.archlabs.chat.chat;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

import ru.archlabs.chat.domain.ChatUser;
import ru.archlabs.chat.domain.Message;
import ru.archlabs.chat.domain.Notification;
import ru.archlabs.chat.messaging.Partitions;
import ru.archlabs.chat.storage.ChatStorage;

/**
 * Routes storage reads to the shard that owns a user key.
 */
public final class ShardedChatStorage implements ChatStorage {
    private final List<GrpcChatStorage> shards;
    private final List<ManagedChannel> channels;

    private ShardedChatStorage(List<GrpcChatStorage> shards, List<ManagedChannel> channels) {
        this.shards = List.copyOf(shards);
        this.channels = List.copyOf(channels);
    }

    /**
     * Opens gRPC connections from a comma-separated {@code host:port} list.
     *
     * @param spec storage targets
     * @return sharded storage
     */
    public static ShardedChatStorage fromSpec(String spec) {
        if (spec == null || spec.isBlank()) {
            throw new IllegalArgumentException("Storage target list must not be blank");
        }
        ArrayList<GrpcChatStorage> shards = new ArrayList<GrpcChatStorage>();
        ArrayList<ManagedChannel> channels = new ArrayList<ManagedChannel>();
        for (String raw : spec.split(",")) {
            String target = raw.strip();
            if (target.isEmpty()) {
                continue;
            }
            int colon = target.lastIndexOf(':');
            if (colon <= 0 || colon == target.length() - 1) {
                throw new IllegalArgumentException("Invalid storage target: " + target);
            }
            String host = target.substring(0, colon).strip();
            int port = Integer.parseInt(target.substring(colon + 1).strip());
            ManagedChannel channel =
                    ManagedChannelBuilder.forAddress(host, port).usePlaintext().build();
            channels.add(channel);
            shards.add(new GrpcChatStorage(channel));
        }
        if (shards.isEmpty()) {
            throw new IllegalArgumentException("At least one storage target is required");
        }
        return new ShardedChatStorage(shards, channels);
    }

    @Override
    public void initialize() {
    }

    @Override
    public void connect(String name, Instant at) {
        shardFor(name).connect(name, at);
    }

    @Override
    public void disconnect(String name, Instant at) {
        shardFor(name).disconnect(name, at);
    }

    @Override
    public void setNotificationsEnabled(String name, boolean enabled) {
        shardFor(name).setNotificationsEnabled(name, enabled);
    }

    @Override
    public Optional<ChatUser> findUser(String name) {
        return shardFor(name).findUser(name);
    }

    @Override
    public List<ChatUser> allUsers() {
        ArrayList<ChatUser> users = new ArrayList<ChatUser>();
        for (ChatStorage shard : shards) {
            users.addAll(shard.allUsers());
        }
        return List.copyOf(users);
    }

    @Override
    public Message appendMessage(
            String sender, String text, List<String> notificationRecipients, Instant at) {
        return shardFor(sender).appendMessage(sender, text, notificationRecipients, at);
    }

    @Override
    public List<Message> history(int limit) {
        ArrayList<Message> merged = new ArrayList<Message>();
        for (ChatStorage shard : shards) {
            merged.addAll(shard.history(limit));
        }
        merged.sort(
                Comparator.comparingLong((Message message) -> message.createdAt().toEpochMilli())
                        .thenComparingLong(Message::id));
        int from = Math.max(0, merged.size() - limit);
        return List.copyOf(merged.subList(from, merged.size()));
    }

    @Override
    public Notification enqueueNotification(String recipient, Message message, Instant at) {
        return shardFor(recipient).enqueueNotification(recipient, message, at);
    }

    @Override
    public List<Notification> pendingNotifications(String recipient) {
        return shardFor(recipient).pendingNotifications(recipient);
    }

    @Override
    public void markNotificationDelivered(long notificationId, Instant at) {
        for (ChatStorage shard : shards) {
            shard.markNotificationDelivered(notificationId, at);
        }
    }

    @Override
    public void resetOnlineUsers() {
        for (ChatStorage shard : shards) {
            shard.resetOnlineUsers();
        }
    }

    @Override
    public void close() {
        for (ManagedChannel channel : channels) {
            channel.shutdownNow();
        }
    }

    private ChatStorage shardFor(String user) {
        Objects.requireNonNull(user, "user");
        int index = Partitions.shardOf(user, shards.size());
        return shards.get(index);
    }
}
