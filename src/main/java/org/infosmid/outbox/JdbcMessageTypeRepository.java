package org.infosmid.outbox;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.support.GeneratedKeyHolder;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

/**
 * Stores and reads the message registry: message types, their destinations, and the subscribers that track the
 * deliveries to the destinations. The repository uses the unit of work that is bound to the thread.
 */
public final class JdbcMessageTypeRepository {

    /** The name and kind of the one subscriber that all untracked relay handlers share (UC-003 BR-004). */
    public static final String UNTRACKED_SUBSCRIBER_NAME = "outbox-relay";

    public static final String UNTRACKED_SUBSCRIBER_KIND = "RELAY_UNTRACKED";

    /** The PostgreSQL channel that announces a change of the message registry within the outbox. */
    public static final String CHANGE_CHANNEL = "outbox_message_type";

    private static final String COLUMNS = """
            id, message_type, owner, delivery_channel, destination_type, retention_days, retry_delay_ms,
            max_retry_delay_ms, max_retries, message_size_limit_bytes, reply_size_limit_bytes, broker_timeout_ms,
            deactivated_at
            """;

    private final JdbcTemplate jdbc;

    public JdbcMessageTypeRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** Serializes the changes of the message registry until the unit of work ends. */
    public void lockRegistry() {
        jdbc.query("SELECT pg_advisory_xact_lock(hashtext('outbox_message_type'))", rs -> {
        });
    }

    public Optional<MessageTypeRow> findByName(String name) {
        return jdbc.query("SELECT " + COLUMNS + " FROM outbox_message_type WHERE message_type = ?", ROW, name)
                .stream().findFirst();
    }

    /** The names of the message types of every owner other than the given one. */
    public List<String> findNamesOfOtherOwners(String owner) {
        return jdbc.queryForList("SELECT message_type FROM outbox_message_type WHERE owner <> ?", String.class,
                owner);
    }

    /** Stores a new message type and returns its id. */
    public long insert(MessageTypeRow row) {
        GeneratedKeyHolder keys = new GeneratedKeyHolder();
        jdbc.update(connection -> {
            PreparedStatement statement = connection.prepareStatement("""
                    INSERT INTO outbox_message_type (message_type, owner, delivery_channel, destination_type,
                        retention_days, retry_delay_ms, max_retry_delay_ms, max_retries, message_size_limit_bytes,
                        reply_size_limit_bytes, broker_timeout_ms)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """, new String[]{"id"});
            bind(statement, row);
            return statement;
        }, keys);
        return keys.getKeyAs(Long.class);
    }

    /** Replaces the definition of a registered message type; its name, owner, and activity stay. */
    public void update(MessageTypeRow row) {
        jdbc.update(connection -> {
            PreparedStatement statement = connection.prepareStatement("""
                    UPDATE outbox_message_type SET message_type = ?, owner = ?, delivery_channel = ?,
                        destination_type = ?, retention_days = ?, retry_delay_ms = ?, max_retry_delay_ms = ?,
                        max_retries = ?, message_size_limit_bytes = ?, reply_size_limit_bytes = ?,
                        broker_timeout_ms = ?
                    WHERE id = ?
                    """, Statement.NO_GENERATED_KEYS);
            bind(statement, row);
            statement.setLong(12, row.id());
            return statement;
        });
    }

    /** Records the database clock time as the time of deactivation, when the message type is active. */
    public void deactivate(long id) {
        jdbc.update("UPDATE outbox_message_type SET deactivated_at = clock_timestamp() "
                + "WHERE id = ? AND deactivated_at IS NULL", id);
    }

    public void reactivate(long id) {
        jdbc.update("UPDATE outbox_message_type SET deactivated_at = NULL WHERE id = ?", id);
    }

    public List<DestinationRow> findDestinations(long messageTypeId) {
        return jdbc.query("""
                SELECT id, destination_kind, destination_name, subscriber_id, start_at, deactivated_at
                FROM outbox_message_type_destination WHERE message_type_id = ? ORDER BY id
                """, (rs, n) -> new DestinationRow(rs.getLong("id"),
                DestinationKind.valueOf(rs.getString("destination_kind")), rs.getString("destination_name"),
                rs.getLong("subscriber_id"), instant(rs, "start_at"), instant(rs, "deactivated_at")), messageTypeId);
    }

    // UC-005 BR-008: Start point is change time less relay message age.
    public void insertDestination(long messageTypeId, DestinationKind kind, String name, long subscriberId,
            long relayMessageAgeMillis) {
        jdbc.update("""
                INSERT INTO outbox_message_type_destination (message_type_id, destination_kind, destination_name,
                    subscriber_id, start_at)
                VALUES (?, ?, ?, ?, clock_timestamp() - ? * interval '1 millisecond')
                """, messageTypeId, kind.name(), name, subscriberId, relayMessageAgeMillis);
    }

    // UC-005 BR-008: A destination named again gets a new start point.
    public void restartDestination(long destinationId, long subscriberId, long relayMessageAgeMillis) {
        jdbc.update("""
                UPDATE outbox_message_type_destination
                SET subscriber_id = ?, start_at = clock_timestamp() - ? * interval '1 millisecond',
                    deactivated_at = NULL
                WHERE id = ?
                """, subscriberId, relayMessageAgeMillis, destinationId);
    }

    public void deactivateDestination(long destinationId) {
        jdbc.update("UPDATE outbox_message_type_destination SET deactivated_at = clock_timestamp() WHERE id = ?",
                destinationId);
    }

    /** Finds the subscriber with the name and kind, and registers it first when it does not exist. */
    public long findOrCreateSubscriber(String name, String kind) {
        jdbc.update("""
                INSERT INTO outbox_subscriber (name, subscriber_kind, auto_acknowledge, created_at, updated_at)
                VALUES (?, ?, false, clock_timestamp(), clock_timestamp())
                ON CONFLICT (name, subscriber_kind) DO NOTHING
                """, name, kind);
        return jdbc.queryForObject("SELECT id FROM outbox_subscriber WHERE name = ? AND subscriber_kind = ?",
                Long.class, name, kind);
    }

    /** Tells the outbox relay of every application instance, after the commit, that the registry changed. */
    public void announceChange() {
        jdbc.query("SELECT pg_notify('" + CHANGE_CHANNEL + "', '')", rs -> {
        });
    }

    private static void bind(PreparedStatement statement, MessageTypeRow row) throws SQLException {
        statement.setString(1, row.name());
        statement.setString(2, row.owner());
        statement.setString(3, row.deliveryChannel());
        statement.setString(4, String.join(",", row.destinationTypes()));
        statement.setInt(5, row.retentionDays());
        statement.setObject(6, row.retryDelayMs());
        statement.setObject(7, row.maxRetryDelayMs());
        statement.setObject(8, row.maxRetries());
        statement.setObject(9, row.messageSizeLimitBytes());
        statement.setObject(10, row.replySizeLimitBytes());
        statement.setObject(11, row.brokerTimeoutMs());
    }

    private static Instant instant(ResultSet rs, String column) throws SQLException {
        Timestamp timestamp = rs.getTimestamp(column);
        return timestamp == null ? null : timestamp.toInstant();
    }

    private static Integer integer(ResultSet rs, String column) throws SQLException {
        return rs.getObject(column, Integer.class);
    }

    private static final RowMapper<MessageTypeRow> ROW = (rs, n) -> new MessageTypeRow(rs.getLong("id"),
            rs.getString("message_type"), rs.getString("owner"), rs.getString("delivery_channel"),
            Arrays.asList(rs.getString("destination_type").split(",")), rs.getInt("retention_days"),
            integer(rs, "retry_delay_ms"), integer(rs, "max_retry_delay_ms"), integer(rs, "max_retries"),
            integer(rs, "message_size_limit_bytes"), integer(rs, "reply_size_limit_bytes"),
            integer(rs, "broker_timeout_ms"), instant(rs, "deactivated_at"));

    /** A row of OUTBOX_MESSAGE_TYPE; {@code id} is 0 before the row is stored. */
    public record MessageTypeRow(long id, String name, String owner, String deliveryChannel,
            List<String> destinationTypes, int retentionDays, Integer retryDelayMs, Integer maxRetryDelayMs,
            Integer maxRetries, Integer messageSizeLimitBytes, Integer replySizeLimitBytes, Integer brokerTimeoutMs,
            Instant deactivatedAt) {
    }

    /** A row of OUTBOX_MESSAGE_TYPE_DESTINATION. */
    public record DestinationRow(long id, DestinationKind kind, String name, long subscriberId, Instant startAt,
            Instant deactivatedAt) {
    }
}
