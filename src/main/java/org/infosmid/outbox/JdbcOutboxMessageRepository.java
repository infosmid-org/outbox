package org.infosmid.outbox;

import org.springframework.jdbc.core.JdbcTemplate;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Stores and reads outbox messages and the message types they name, on plain {@link JdbcTemplate}.
 *
 * <p>The repository does not open a transaction. It uses the transaction that is bound to the
 * thread, so the caller decides the unit of work (UC-001 BR-001).
 */
public final class JdbcOutboxMessageRepository {

    private static final String FIND_MESSAGE_TYPES = """
            SELECT id, message_type, message_size_limit_bytes, deactivated_at IS NOT NULL AS deactivated
            FROM outbox_message_type
            WHERE message_type = ANY (?)
            """;

    // UC-001 BR-004: The database clock stamps each message when it is stored.
    private static final String INSERT_MESSAGE = """
            INSERT INTO outbox_message (id, message_type_id, correlation_id, payload, size_bytes, created_at)
            VALUES (?, ?, ?, CAST(? AS jsonb), ?, clock_timestamp())
            """;

    private static final String INSERT_PROPERTY = """
            INSERT INTO outbox_message_property (message_id, name, value)
            VALUES (?, ?, ?)
            """;

    private static final String FIND_CREATED_AT = """
            SELECT id, created_at FROM outbox_message WHERE id = ANY (?)
            """;

    private final JdbcTemplate jdbc;

    public JdbcOutboxMessageRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Finds the registered message types with the given names.
     *
     * @return the message types by name; a name that is not registered has no entry
     */
    public Map<String, MessageTypeRecord> findMessageTypes(Collection<String> names) {
        Map<String, MessageTypeRecord> found = new HashMap<>();
        if (names.isEmpty()) {
            return found;
        }
        jdbc.query(FIND_MESSAGE_TYPES, rs -> {
            Integer limit = rs.getObject("message_size_limit_bytes", Integer.class);
            MessageTypeRecord type = new MessageTypeRecord(rs.getLong("id"), rs.getString("message_type"),
                    limit, rs.getBoolean("deactivated"));
            found.put(type.name(), type);
        }, (Object) names.toArray(String[]::new));
        return found;
    }

    /**
     * Stores the messages and their properties in the current unit of work, in the given order.
     *
     * @return the receipt timestamp the database clock gave each message, by message id
     */
    // UC-001 BR-002: The repository only inserts messages and properties; it never changes them.
    public Map<UUID, Instant> insert(List<NewMessage> messages) {
        List<Object[]> rows = new ArrayList<>(messages.size());
        List<Object[]> properties = new ArrayList<>();
        for (NewMessage message : messages) {
            rows.add(new Object[]{message.id(), message.messageTypeId(), message.correlationId(),
                    message.payload(), message.sizeBytes()});
            // UC-001 step 5: The properties are stored in the order given.
            for (OutboxProperty property : message.properties()) {
                properties.add(new Object[]{message.id(), property.name(), property.value()});
            }
        }
        jdbc.batchUpdate(INSERT_MESSAGE, rows);
        if (!properties.isEmpty()) {
            jdbc.batchUpdate(INSERT_PROPERTY, properties);
        }
        Map<UUID, Instant> createdAt = new HashMap<>();
        jdbc.query(FIND_CREATED_AT, rs -> {
            Timestamp timestamp = rs.getTimestamp("created_at");
            createdAt.put(rs.getObject("id", UUID.class), timestamp.toInstant());
        }, (Object) messages.stream().map(NewMessage::id).toArray(UUID[]::new));
        return createdAt;
    }

    /**
     * A registered message type, as the publisher needs it.
     *
     * @param messageSizeLimitBytes the message size limit of the type; {@code null} means the global limit
     */
    public record MessageTypeRecord(long id, String name, Integer messageSizeLimitBytes, boolean deactivated) {
    }

    /** A message to store. */
    public record NewMessage(UUID id, long messageTypeId, String correlationId, String payload, int sizeBytes,
            List<OutboxProperty> properties) {
    }
}
