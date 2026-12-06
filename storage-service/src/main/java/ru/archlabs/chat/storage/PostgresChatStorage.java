package ru.archlabs.chat.storage;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import javax.sql.DataSource;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import org.flywaydb.core.Flyway;

import ru.archlabs.chat.domain.ChatNotFoundException;
import ru.archlabs.chat.domain.ChatUser;
import ru.archlabs.chat.domain.ChatValidationException;
import ru.archlabs.chat.domain.Message;
import ru.archlabs.chat.domain.Notification;

/**
 * PostgreSQL storage for one shard. Every operation uses a short-lived pooled connection.
 */
public final class PostgresChatStorage implements ChatStorage, PersistenceSink {
    private static final String AT = "at";
    private static final String USER_SELECT =
            "SELECT name, online, notifications_enabled, last_seen ";
    private static final String SENDER_COLUMN = "sender";
    private static final String BODY_COLUMN = "body";
    private static final String INSERT_NOTIFICATION =
            "INSERT INTO notifications(recipient, message_id, sender, body, message_created_at, "
                    + "created_at) VALUES (?, ?, ?, ?, ?, ?)";
    private static final String MESSAGE_COLUMNS = "id, sender, body, created_at";
    private static final String MESSAGE = "message";
    private static final String INSERT_USER =
            "INSERT INTO users(name, online, notifications_enabled, last_seen) ";
    private static final String LAST_SEEN_UPDATE = "last_seen = EXCLUDED.last_seen";
    private static final String MERGE_TAIL =
            "ON CONFLICT (name) DO UPDATE SET online = EXCLUDED.online, "
                    + "notifications_enabled = EXCLUDED.notifications_enabled, "
                    + LAST_SEEN_UPDATE;

    private final HikariDataSource dataSource;

    /**
     * Creates a PostgreSQL storage backed by a new Hikari pool.
     *
     * @param jdbcUrl PostgreSQL JDBC URL
     * @param user database user
     * @param password database password
     * @param shardIndex zero-based shard index
     * @param shardCount total number of shards
     */
    public PostgresChatStorage(
            String jdbcUrl, String user, String password, int shardIndex, int shardCount) {
        this(dataSource(jdbcUrl, user, password), shardIndex, shardCount);
    }

    /**
     * Creates a PostgreSQL storage over an existing data source.
     *
     * @param dataSource PostgreSQL data source
     * @param shardIndex zero-based shard index
     * @param shardCount total number of shards
     */
    public PostgresChatStorage(DataSource dataSource, int shardIndex, int shardCount) {
        Objects.requireNonNull(dataSource, "dataSource");
        if (shardCount < 1 || shardIndex < 0 || shardIndex >= shardCount) {
            throw new IllegalArgumentException("Invalid shard index/count");
        }
        if (dataSource instanceof HikariDataSource hikari) {
            this.dataSource = hikari;
        } else {
            HikariConfig config = new HikariConfig();
            config.setDataSource(dataSource);
            config.setMaximumPoolSize(10);
            this.dataSource = new HikariDataSource(config);
        }
    }

    @Override
    public void initialize() {
        Flyway.configure().dataSource(dataSource).load().migrate();
    }

    @Override
    public void connect(String name, Instant at) {
        String user = requireName(name);
        Objects.requireNonNull(at, AT);
        try (Connection connection = open();
                PreparedStatement statement =
                        connection.prepareStatement(
                                INSERT_USER
                                        + "VALUES (?, TRUE, TRUE, ?) "
                                        + "ON CONFLICT (name) DO UPDATE SET online = TRUE, "
                                        + LAST_SEEN_UPDATE)) {
            statement.setString(1, user);
            statement.setLong(2, at.toEpochMilli());
            statement.executeUpdate();
        } catch (SQLException exception) {
            throw new StorageException("Cannot connect user " + user, exception);
        }
    }

    @Override
    public void disconnect(String name, Instant at) {
        String user = requireName(name);
        Objects.requireNonNull(at, AT);
        try (Connection connection = open();
                PreparedStatement statement =
                        connection.prepareStatement(
                                "UPDATE users SET online = FALSE, last_seen = ? WHERE name = ?")) {
            statement.setLong(1, at.toEpochMilli());
            statement.setString(2, user);
            statement.executeUpdate();
        } catch (SQLException exception) {
            throw new StorageException("Cannot disconnect user " + user, exception);
        }
    }

    @Override
    public void setNotificationsEnabled(String name, boolean enabled) {
        String user = requireName(name);
        try (Connection connection = open();
                PreparedStatement statement =
                        connection.prepareStatement(
                                "UPDATE users SET notifications_enabled = ? WHERE name = ?")) {
            statement.setBoolean(1, enabled);
            statement.setString(2, user);
            if (statement.executeUpdate() == 0) {
                throw new ChatNotFoundException("Unknown user: " + user);
            }
        } catch (SQLException exception) {
            throw new StorageException("Cannot update user " + user, exception);
        }
    }

    @Override
    public Optional<ChatUser> findUser(String name) {
        String user = requireName(name);
        try (Connection connection = open();
                PreparedStatement statement =
                        connection.prepareStatement(
                                USER_SELECT + "FROM users WHERE name = ?")) {
            statement.setString(1, user);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return Optional.empty();
                }
                return Optional.of(readUser(result));
            }
        } catch (SQLException exception) {
            throw new StorageException("Cannot read user " + user, exception);
        }
    }

    @Override
    public List<ChatUser> allUsers() {
        try (Connection connection = open();
                Statement statement = connection.createStatement();
                ResultSet result =
                        statement.executeQuery(USER_SELECT + "FROM users ORDER BY name")) {
            ArrayList<ChatUser> users = new ArrayList<ChatUser>();
            while (result.next()) {
                users.add(readUser(result));
            }
            return List.copyOf(users);
        } catch (SQLException exception) {
            throw new StorageException("Cannot read users", exception);
        }
    }

    @Override
    public Message appendMessage(
            String sender, String text, List<String> notificationRecipients, Instant at) {
        String author = requireName(sender);
        String body = requireText(text, "Message");
        Objects.requireNonNull(notificationRecipients, "notificationRecipients");
        Objects.requireNonNull(at, AT);
        try (Connection connection = open()) {
            connection.setAutoCommit(false);
            try {
                Message message = insertMessage(connection, author, body, at);
                insertNotifications(connection, message, notificationRecipients, at);
                connection.commit();
                return message;
            } catch (SQLException | RuntimeException exception) {
                connection.rollback();
                throw exception;
            }
        } catch (SQLException exception) {
            throw new StorageException("Cannot append message", exception);
        }
    }

    /**
     * Inserts a message with an explicit id, ignoring a replay of the same id.
     *
     * @param message message to persist
     */
    public void insertMessageIfAbsent(Message message) {
        Objects.requireNonNull(message, MESSAGE);
        try (Connection connection = open();
                PreparedStatement statement =
                        connection.prepareStatement(
                                "INSERT INTO messages(id, sender, body, created_at) "
                                        + "VALUES (?, ?, ?, ?) ON CONFLICT (id) DO NOTHING")) {
            statement.setLong(1, message.id());
            statement.setString(2, message.sender());
            statement.setString(3, message.text());
            statement.setLong(4, message.createdAt().toEpochMilli());
            statement.executeUpdate();
        } catch (SQLException exception) {
            throw new StorageException("Cannot insert message " + message.id(), exception);
        }
    }

    @Override
    public List<Message> history(int limit) {
        if (limit <= 0) {
            throw new ChatValidationException("History limit must be positive");
        }
        try (Connection connection = open();
                PreparedStatement statement =
                        connection.prepareStatement(
                                "SELECT "
                                        + MESSAGE_COLUMNS
                                        + " FROM messages ORDER BY created_at DESC, id DESC "
                                        + "LIMIT ?")) {
            statement.setInt(1, limit);
            try (ResultSet result = statement.executeQuery()) {
                ArrayList<Message> messages = new ArrayList<Message>();
                while (result.next()) {
                    messages.add(
                            readMessage(
                                    result, "id", SENDER_COLUMN, BODY_COLUMN, "created_at"));
                }
                Collections.reverse(messages);
                return List.copyOf(messages);
            }
        } catch (SQLException exception) {
            throw new StorageException("Cannot read history", exception);
        }
    }

    @Override
    public Notification enqueueNotification(String recipient, Message message, Instant at) {
        String target = requireName(recipient);
        Objects.requireNonNull(message, MESSAGE);
        Objects.requireNonNull(at, AT);
        try (Connection connection = open()) {
            return insertNotification(connection, target, message, at);
        } catch (SQLException exception) {
            throw new StorageException("Cannot enqueue notification", exception);
        }
    }

    /**
     * Inserts a notification with an explicit id, ignoring a replay of the same id.
     *
     * @param notification notification to persist
     */
    public void insertNotificationIfAbsent(Notification notification) {
        Objects.requireNonNull(notification, "notification");
        try (Connection connection = open();
                PreparedStatement statement =
                        connection.prepareStatement(
                                "INSERT INTO notifications(id, recipient, message_id, sender, body, "
                                        + "message_created_at, created_at) "
                                        + "VALUES (?, ?, ?, ?, ?, ?, ?) "
                                        + "ON CONFLICT (id) DO NOTHING")) {
            statement.setLong(1, notification.id());
            statement.setString(2, notification.recipient());
            statement.setLong(3, notification.message().id());
            statement.setString(4, notification.message().sender());
            statement.setString(5, notification.message().text());
            statement.setLong(6, notification.message().createdAt().toEpochMilli());
            statement.setLong(7, notification.createdAt().toEpochMilli());
            statement.executeUpdate();
        } catch (SQLException exception) {
            throw new StorageException(
                    "Cannot insert notification " + notification.id(), exception);
        }
    }

    /**
     * Applies a user-state event idempotently.
     *
     * @param user latest user state
     */
    public void mergeUser(ChatUser user) {
        Objects.requireNonNull(user, "user");
        try (Connection connection = open();
                PreparedStatement statement =
                        connection.prepareStatement(
                                INSERT_USER + "VALUES (?, ?, ?, ?) " + MERGE_TAIL)) {
            statement.setString(1, user.name());
            statement.setBoolean(2, user.online());
            statement.setBoolean(3, user.notificationsEnabled());
            statement.setLong(4, user.lastSeen().toEpochMilli());
            statement.executeUpdate();
        } catch (SQLException exception) {
            throw new StorageException("Cannot merge user " + user.name(), exception);
        }
    }

    @Override
    public List<Notification> pendingNotifications(String recipient) {
        String target = requireName(recipient);
        try (Connection connection = open();
                PreparedStatement statement =
                        connection.prepareStatement(
                                """
                                SELECT id AS notification_id, recipient, message_id, sender, body,
                                       message_created_at, created_at AS notified_at
                                FROM notifications
                                WHERE recipient = ? AND delivered_at IS NULL
                                ORDER BY id
                                """)) {
            statement.setString(1, target);
            try (ResultSet result = statement.executeQuery()) {
                ArrayList<Notification> pending = new ArrayList<Notification>();
                while (result.next()) {
                    Message message =
                            new Message(
                                    result.getLong("message_id"),
                                    result.getString(SENDER_COLUMN),
                                    result.getString(BODY_COLUMN),
                                    Instant.ofEpochMilli(result.getLong("message_created_at")));
                    pending.add(
                            new Notification(
                                    result.getLong("notification_id"),
                                    result.getString("recipient"),
                                    message,
                                    Instant.ofEpochMilli(result.getLong("notified_at"))));
                }
                return List.copyOf(pending);
            }
        } catch (SQLException exception) {
            throw new StorageException("Cannot read pending notifications", exception);
        }
    }

    @Override
    public void markNotificationDelivered(long notificationId, Instant at) {
        Objects.requireNonNull(at, AT);
        try (Connection connection = open();
                PreparedStatement statement =
                        connection.prepareStatement(
                                "UPDATE notifications SET delivered_at = ? "
                                        + "WHERE id = ? AND delivered_at IS NULL")) {
            statement.setLong(1, at.toEpochMilli());
            statement.setLong(2, notificationId);
            statement.executeUpdate();
        } catch (SQLException exception) {
            throw new StorageException("Cannot mark notification delivered", exception);
        }
    }

    @Override
    public void resetOnlineUsers() {
        try (Connection connection = open();
                Statement statement = connection.createStatement()) {
            statement.executeUpdate("UPDATE users SET online = FALSE");
        } catch (SQLException exception) {
            throw new StorageException("Cannot reset online users", exception);
        }
    }

    @Override
    public void close() {
        dataSource.close();
    }

    private Message insertMessage(
            Connection connection, String sender, String text, Instant at) throws SQLException {
        try (PreparedStatement statement =
                connection.prepareStatement(
                        "INSERT INTO messages(sender, body, created_at) VALUES (?, ?, ?) "
                                + "RETURNING id")) {
            statement.setString(1, sender);
            statement.setString(2, text);
            statement.setLong(3, at.toEpochMilli());
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new SQLException("PostgreSQL did not return a message id");
                }
                return new Message(result.getLong(1), sender, text, at);
            }
        }
    }

    private void insertNotifications(
            Connection connection,
            Message message,
            List<String> recipients,
            Instant at)
            throws SQLException {
        LinkedHashSet<String> unique = new LinkedHashSet<String>();
        for (String recipient : recipients) {
            unique.add(requireName(recipient));
        }
        if (unique.isEmpty()) {
            return;
        }
        try (PreparedStatement statement = connection.prepareStatement(INSERT_NOTIFICATION)) {
            for (String recipient : unique) {
                bindNotification(statement, recipient, message, at);
                statement.addBatch();
            }
            statement.executeBatch();
        }
    }

    private Notification insertNotification(
            Connection connection, String recipient, Message message, Instant at)
            throws SQLException {
        try (PreparedStatement statement =
                connection.prepareStatement(INSERT_NOTIFICATION + " RETURNING id")) {
            bindNotification(statement, recipient, message, at);
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    throw new SQLException("PostgreSQL did not return a notification id");
                }
                return new Notification(result.getLong(1), recipient, message, at);
            }
        }
    }

    private static void bindNotification(
            PreparedStatement statement, String recipient, Message message, Instant at)
            throws SQLException {
        statement.setString(1, recipient);
        statement.setLong(2, message.id());
        statement.setString(3, message.sender());
        statement.setString(4, message.text());
        statement.setLong(5, message.createdAt().toEpochMilli());
        statement.setLong(6, at.toEpochMilli());
    }

    private static ChatUser readUser(ResultSet result) throws SQLException {
        return new ChatUser(
                result.getString("name"),
                result.getBoolean("online"),
                result.getBoolean("notifications_enabled"),
                Instant.ofEpochMilli(result.getLong("last_seen")));
    }

    private static Message readMessage(
            ResultSet result, String id, String sender, String body, String createdAt)
            throws SQLException {
        return new Message(
                result.getLong(id),
                result.getString(sender),
                result.getString(body),
                Instant.ofEpochMilli(result.getLong(createdAt)));
    }

    private Connection open() throws SQLException {
        return dataSource.getConnection();
    }

    private static String requireName(String value) {
        if (value == null || value.isBlank()) {
            throw new ChatValidationException("Username must not be blank");
        }
        return value.strip();
    }

    private static String requireText(String value, String label) {
        if (value == null || value.isBlank()) {
            throw new ChatValidationException(label + " must not be blank");
        }
        return value.strip();
    }

    private static HikariDataSource dataSource(String url, String user, String password) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(url);
        config.setUsername(user);
        config.setPassword(password);
        config.setMaximumPoolSize(10);
        return new HikariDataSource(config);
    }
}
