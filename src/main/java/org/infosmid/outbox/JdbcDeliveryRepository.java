package org.infosmid.outbox;

import org.springframework.jdbc.core.JdbcTemplate;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Stores and reads direct subscribers, their subscriptions and reservations, and the deliveries of messages to
 * subscribers. The repository uses the unit of work that is bound to the thread.
 */
public final class JdbcDeliveryRepository {

    public static final String DIRECT = "DIRECT";

    private final JdbcTemplate jdbc;

    public JdbcDeliveryRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    // Subscribers and subscriptions

    // UC-004 BR-001: The subscriber record of the name and the kind DIRECT is the subscription.
    public Optional<SubscriberRow> findDirectSubscriber(String name) {
        return jdbc.query("""
                SELECT id, name, correlation_id, auto_acknowledge, start_at FROM outbox_subscriber
                WHERE name = ? AND subscriber_kind = 'DIRECT'
                """, (rs, n) -> new SubscriberRow(rs.getLong("id"), rs.getString("name"),
                rs.getString("correlation_id"), rs.getBoolean("auto_acknowledge"), instant(rs, "start_at")), name)
                .stream().findFirst();
    }

    /**
     * Records a new direct subscriber with its starting point: the database clock time less the message age.
     *
     * @return the id, or empty when a subscriber with the name was recorded at the same moment
     */
    public Optional<Long> createDirectSubscriber(String name, String correlationId, boolean autoAcknowledge,
            long messageAgeMillis) {
        return jdbc.queryForList("""
                INSERT INTO outbox_subscriber (name, subscriber_kind, correlation_id, auto_acknowledge, start_at,
                    created_at, updated_at)
                VALUES (?, 'DIRECT', ?, ?, clock_timestamp() - ? * interval '1 millisecond', clock_timestamp(),
                    clock_timestamp())
                ON CONFLICT (name, subscriber_kind) DO NOTHING
                RETURNING id
                """, Long.class, name, correlationId, autoAcknowledge, messageAgeMillis).stream().findFirst();
    }

    public void updateCriteria(long subscriberId, String correlationId, boolean autoAcknowledge) {
        jdbc.update("""
                UPDATE outbox_subscriber SET correlation_id = ?, auto_acknowledge = ?, updated_at = clock_timestamp()
                WHERE id = ?
                """, correlationId, autoAcknowledge, subscriberId);
    }

    public void replaceMessageTypes(long subscriberId, Collection<Long> messageTypeIds) {
        jdbc.update("DELETE FROM outbox_message_type_subscription WHERE subscriber_id = ?", subscriberId);
        List<Object[]> rows = new ArrayList<>();
        for (Long id : messageTypeIds) {
            rows.add(new Object[]{subscriberId, id});
        }
        jdbc.batchUpdate("INSERT INTO outbox_message_type_subscription (subscriber_id, message_type_id) VALUES (?, ?)",
                rows);
    }

    // Reservations

    /**
     * Reserves the subscriber for one call when no other call holds an unexpired reservation.
     *
     * @return the epoch of the new reservation, or empty when another call holds the subscriber
     */
    public Optional<Long> reserve(long subscriberId, String owner, long reservationMillis) {
        return jdbc.queryForList("""
                INSERT INTO outbox_lease (subscriber_id, owner, epoch, lease_until, updated_at)
                VALUES (?, ?, 1, clock_timestamp() + ? * interval '1 millisecond', clock_timestamp())
                ON CONFLICT (subscriber_id) DO UPDATE
                SET owner = EXCLUDED.owner, epoch = outbox_lease.epoch + 1, lease_until = EXCLUDED.lease_until,
                    updated_at = EXCLUDED.updated_at
                WHERE outbox_lease.owner IS NULL OR outbox_lease.lease_until <= clock_timestamp()
                RETURNING epoch
                """, Long.class, subscriberId, owner, reservationMillis).stream().findFirst();
    }

    public void release(long subscriberId, String owner, long epoch) {
        jdbc.update("""
                UPDATE outbox_lease SET owner = NULL, lease_until = clock_timestamp(), updated_at = clock_timestamp()
                WHERE subscriber_id = ? AND owner = ? AND epoch = ?
                """, subscriberId, owner, epoch);
    }

    // Ready messages

    /**
     * The messages that are ready for the direct subscriber and match its subscription, oldest first.
     */
    public List<ReadyMessage> findReady(long subscriberId, int limit) {
        // UC-004 BR-002: Every criterion given matches; without message types, every type matches.
        // UC-004 BR-003: Only messages received at or after the starting point.
        // UC-002 BR-002, UC-004 BR-007: Oldest first, by the receipt timestamp and then the message id.
        // UC-004 BR-008: A Pending delivery is handed over again.
        // UC-002 BR-006: Without a delivery, Pending, or Retry with its retry time reached; and no earlier
        // message of the same type with a delivery in Retry.
        return jdbc.query("""
                SELECT m.id, t.message_type, m.message_type_id, m.correlation_id, m.payload::text AS payload,
                    m.size_bytes, m.created_at, t.reply_size_limit_bytes, d.id AS delivery_id
                FROM outbox_subscriber s
                JOIN outbox_message m ON m.created_at >= s.start_at
                JOIN outbox_message_type t ON t.id = m.message_type_id
                LEFT JOIN outbox_delivery d ON d.message_id = m.id AND d.subscriber_id = s.id
                WHERE s.id = ?
                  AND (s.correlation_id IS NULL OR m.correlation_id = s.correlation_id)
                  AND (NOT EXISTS (SELECT 1 FROM outbox_message_type_subscription x WHERE x.subscriber_id = s.id)
                       OR EXISTS (SELECT 1 FROM outbox_message_type_subscription x
                                  WHERE x.subscriber_id = s.id AND x.message_type_id = m.message_type_id))
                  AND (d.id IS NULL OR d.state = 'Pending'
                       OR (d.state = 'Retry' AND d.retry_at <= clock_timestamp()))
                  AND NOT EXISTS (
                      SELECT 1 FROM outbox_delivery r JOIN outbox_message rm ON rm.id = r.message_id
                      WHERE r.subscriber_id = s.id AND r.state = 'Retry'
                        AND rm.message_type_id = m.message_type_id
                        AND (rm.created_at, rm.id) < (m.created_at, m.id))
                ORDER BY m.created_at, m.id
                LIMIT ?
                """, (rs, n) -> new ReadyMessage(rs.getObject("id", UUID.class), rs.getString("message_type"),
                rs.getString("correlation_id"), rs.getString("payload"), rs.getInt("size_bytes"),
                instant(rs, "created_at"), rs.getObject("reply_size_limit_bytes", Integer.class),
                rs.getObject("delivery_id", Long.class)), subscriberId, limit);
    }

    /** The properties of the messages, in the order they were published. */
    public Map<UUID, List<OutboxProperty>> findProperties(Collection<UUID> messageIds) {
        Map<UUID, List<OutboxProperty>> properties = new HashMap<>();
        if (messageIds.isEmpty()) {
            return properties;
        }
        jdbc.query("SELECT message_id, name, value FROM outbox_message_property WHERE message_id = ANY (?) "
                + "ORDER BY id", rs -> {
            properties.computeIfAbsent(rs.getObject("message_id", UUID.class), id -> new ArrayList<>())
                    .add(new OutboxProperty(rs.getString("name"), rs.getString("value")));
        }, (Object) messageIds.toArray(UUID[]::new));
        return properties;
    }

    /** The earliest retry time of the subscriber's deliveries in Retry, or empty. */
    public Optional<Instant> findNextRetryTime(long subscriberId) {
        Timestamp next = jdbc.queryForObject("""
                SELECT min(retry_at) FROM outbox_delivery WHERE subscriber_id = ? AND state = 'Retry'
                """, Timestamp.class, subscriberId);
        return Optional.ofNullable(next).map(Timestamp::toInstant);
    }

    // Deliveries

    /**
     * Holds the deliveries that no report holds now, until the unit of work ends; skips the others.
     *
     * @return the ids of the deliveries that this unit of work now holds
     */
    public Set<Long> holdIfFree(Collection<Long> deliveryIds) {
        if (deliveryIds.isEmpty()) {
            return Set.of();
        }
        return new HashSet<>(jdbc.queryForList(
                "SELECT id FROM outbox_delivery WHERE id = ANY (?) ORDER BY id FOR UPDATE SKIP LOCKED", Long.class,
                (Object) deliveryIds.toArray(Long[]::new)));
    }

    /** Records a Pending delivery for a message handed to the subscriber for the first time. */
    // UC-002 BR-008: The progress of each subscriber on a message is recorded on its own delivery.
    public long insertPending(UUID messageId, long subscriberId) {
        return jdbc.queryForObject("""
                INSERT INTO outbox_delivery (message_id, subscriber_id, state, retries, created_at, state_changed_at)
                VALUES (?, ?, 'Pending', 0, clock_timestamp(), clock_timestamp())
                RETURNING id
                """, Long.class, messageId, subscriberId);
    }

    /**
     * Finds and holds the deliveries of the messages to the subscriber until the unit of work ends; waits for a
     * delivery that another unit of work holds.
     */
    public Map<UUID, DeliveryRow> holdDeliveries(long subscriberId, Collection<UUID> messageIds) {
        Map<UUID, DeliveryRow> rows = new LinkedHashMap<>();
        if (messageIds.isEmpty()) {
            return rows;
        }
        jdbc.query("""
                SELECT d.id, d.message_id, d.state, d.retries, t.retry_delay_ms, t.max_retry_delay_ms, t.max_retries
                FROM outbox_delivery d
                JOIN outbox_message m ON m.id = d.message_id
                JOIN outbox_message_type t ON t.id = m.message_type_id
                WHERE d.subscriber_id = ? AND d.message_id = ANY (?)
                ORDER BY d.id
                FOR UPDATE OF d
                """, rs -> {
            DeliveryRow row = new DeliveryRow(rs.getLong("id"), rs.getObject("message_id", UUID.class),
                    DeliveryState.valueOf(rs.getString("state").toUpperCase()), rs.getInt("retries"),
                    rs.getObject("retry_delay_ms", Integer.class), rs.getObject("max_retry_delay_ms", Integer.class),
                    rs.getObject("max_retries", Integer.class));
            rows.put(row.messageId(), row);
        }, subscriberId, messageIds.toArray(UUID[]::new));
        return rows;
    }

    public void complete(Collection<Long> deliveryIds) {
        if (deliveryIds.isEmpty()) {
            return;
        }
        jdbc.update("""
                UPDATE outbox_delivery SET state = 'Complete', retry_at = NULL, state_changed_at = clock_timestamp()
                WHERE id = ANY (?) AND state IN ('Pending', 'Retry')
                """, (Object) deliveryIds.toArray(Long[]::new));
    }

    /**
     * Records a failed attempt and sets the delivery to Retry with its retry time, or to Failed.
     *
     * @param retryDelayMillis the delay until the retry time; ignored for Failed
     */
    public void recordFailure(long deliveryId, String error, boolean failed, long retryDelayMillis) {
        jdbc.update("""
                INSERT INTO outbox_delivery_attempt (delivery_id, attempt_number, failed_at, error)
                SELECT id, retries + 1, clock_timestamp(), ? FROM outbox_delivery WHERE id = ?
                """, error, deliveryId);
        jdbc.update("""
                UPDATE outbox_delivery
                SET retries = retries + 1, error = ?, state = ?, state_changed_at = clock_timestamp(),
                    retry_at = CASE WHEN ? THEN NULL ELSE clock_timestamp() + ? * interval '1 millisecond' END
                WHERE id = ?
                """, error, failed ? "Failed" : "Retry", failed, retryDelayMillis, deliveryId);
    }

    public void discard(long deliveryId, String reason) {
        jdbc.update("""
                UPDATE outbox_delivery SET state = 'Discarded', error = ?, retry_at = NULL,
                    state_changed_at = clock_timestamp()
                WHERE id = ?
                """, reason, deliveryId);
    }

    private static Instant instant(ResultSet rs, String column) throws SQLException {
        Timestamp timestamp = rs.getTimestamp(column);
        return timestamp == null ? null : timestamp.toInstant();
    }

    /** A direct subscriber and its subscription. */
    public record SubscriberRow(long id, String name, String correlationId, boolean autoAcknowledge,
            Instant startAt) {
    }

    /** A message that is ready for a subscriber, with its delivery when one exists. */
    public record ReadyMessage(UUID id, String messageType, String correlationId, String payload, int sizeBytes,
            Instant receivedAt, Integer replySizeLimitBytes, Long deliveryId) {
    }

    /** A held delivery, with the retry settings of its message type ({@code null} means the global ones). */
    public record DeliveryRow(long id, UUID messageId, DeliveryState state, int retries, Integer retryDelayMs,
            Integer maxRetryDelayMs, Integer maxRetries) {
    }
}
