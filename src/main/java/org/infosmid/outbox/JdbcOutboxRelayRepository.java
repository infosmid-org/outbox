package org.infosmid.outbox;

import org.springframework.jdbc.core.JdbcTemplate;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Persistence layer for the outbox relay (UC-003 Run Outbox Relay).
 */
public class JdbcOutboxRelayRepository {

    private final JdbcTemplate jdbc;

    public JdbcOutboxRelayRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * UC-003 steps 2 and 4, A8: Finds or creates a subscriber with the given name and kind.
     */
    public long findOrCreateSubscriber(String name, String kind) {
        jdbc.update("""
                INSERT INTO outbox_subscriber (name, subscriber_kind, auto_acknowledge, created_at, updated_at)
                VALUES (?, ?, false, clock_timestamp(), clock_timestamp())
                ON CONFLICT (name, subscriber_kind) DO NOTHING
                """, name, kind);
        return jdbc.queryForObject("SELECT id FROM outbox_subscriber WHERE name = ? AND subscriber_kind = ?",
                Long.class, name, kind);
    }

    /**
     * UC-003 step 2: Reads all registered message types and their active destinations.
     */
    public List<MessageTypeWithDestinations> readRegisteredMessageTypes() {
        Map<Long, List<DestinationRow>> destinationsByTypeId = new HashMap<>();
        jdbc.query("""
                SELECT id, message_type_id, destination_kind, destination_name, subscriber_id, start_at,
                       deactivated_at
                FROM outbox_message_type_destination
                WHERE deactivated_at IS NULL
                ORDER BY id
                """, rs -> {
            long typeId = rs.getLong("message_type_id");
            DestinationRow row = new DestinationRow(
                    rs.getLong("id"),
                    DestinationKind.valueOf(rs.getString("destination_kind")),
                    rs.getString("destination_name"),
                    rs.getLong("subscriber_id"),
                    instant(rs, "start_at"),
                    instant(rs, "deactivated_at")
            );
            destinationsByTypeId.computeIfAbsent(typeId, k -> new ArrayList<>()).add(row);
        });

        return jdbc.query("""
                SELECT id, message_type, delivery_channel, destination_type, retry_delay_ms, max_retry_delay_ms,
                       max_retries, deactivated_at
                FROM outbox_message_type
                ORDER BY id
                """, (rs, rowNum) -> {
            long id = rs.getLong("id");
            String dt = rs.getString("destination_type");
            List<String> destinationTypes = dt != null && !dt.isBlank()
                    ? Arrays.asList(dt.split(",")) : List.of();
            return new MessageTypeWithDestinations(
                    id,
                    rs.getString("message_type"),
                    rs.getString("delivery_channel"),
                    destinationTypes,
                    rs.getObject("retry_delay_ms", Integer.class),
                    rs.getObject("max_retry_delay_ms", Integer.class),
                    rs.getObject("max_retries", Integer.class),
                    instant(rs, "deactivated_at"),
                    destinationsByTypeId.getOrDefault(id, List.of())
            );
        });
    }

    /**
     * UC-003 A8: Updates a destination to point to a new subscriber with a new start point.
     */
    // UC-003 BR-011: Destination start point is set when subscriber changes.
    public void updateDestinationSubscriberAndStartPoint(long destinationId, long newSubscriberId,
                                                         Instant newStartPoint) {
        jdbc.update("""
                UPDATE outbox_message_type_destination
                SET subscriber_id = ?, start_at = ?
                WHERE id = ?
                """, newSubscriberId, Timestamp.from(newStartPoint), destinationId);
    }

    /**
     * UC-003 A9: Finds an open delivery of an old subscriber that is due (Pending, or Retry with passed retry time).
     */
    // UC-003 BR-011: Old subscriber keeps its deliveries; Pending and Retry become Failed at max retries.
    public Optional<DueOldSubscriberDelivery> findOldSubscriberDueDelivery() {
        List<DueOldSubscriberDelivery> rows = jdbc.query("""
                SELECT d.id, d.message_id, d.subscriber_id, d.retries, t.message_type,
                       t.retry_delay_ms AS type_retry_delay_ms,
                       t.max_retry_delay_ms AS type_max_retry_delay_ms, t.max_retries AS type_max_retries
                FROM outbox_delivery d
                JOIN outbox_subscriber s ON s.id = d.subscriber_id
                JOIN outbox_message m ON m.id = d.message_id
                JOIN outbox_message_type t ON t.id = m.message_type_id
                WHERE s.subscriber_kind != 'DIRECT'
                  AND (d.state = 'Pending' OR (d.state = 'Retry' AND d.retry_at <= clock_timestamp()))
                  AND NOT EXISTS (
                      SELECT 1 FROM outbox_message_type_destination td
                      WHERE td.message_type_id = m.message_type_id
                        AND td.subscriber_id = d.subscriber_id
                        AND td.deactivated_at IS NULL
                  )
                ORDER BY d.id
                FOR UPDATE OF d SKIP LOCKED
                LIMIT 1
                """, (rs, rowNum) -> new DueOldSubscriberDelivery(
                rs.getLong("id"),
                rs.getObject("message_id", UUID.class),
                rs.getLong("subscriber_id"),
                rs.getInt("retries"),
                rs.getString("message_type"),
                rs.getObject("type_retry_delay_ms", Integer.class),
                rs.getObject("type_max_retry_delay_ms", Integer.class),
                rs.getObject("type_max_retries", Integer.class)
        ));
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    /**
     * UC-003 step 6: Finds a message that is ready for a tracked destination's relay handler.
     */
    // UC-003 BR-007: Order per message type and relay handler; C-003: Row locking with SKIP LOCKED.
    public Optional<TrackedReadyMessage> findTrackedReadyMessage() {
        List<TrackedReadyMessage> rows = jdbc.query("""
                SELECT m.id, m.message_type_id, t.message_type, m.correlation_id, m.payload::text AS payload,
                       m.size_bytes, m.created_at, td.id AS destination_id, td.destination_kind, td.destination_name,
                       td.subscriber_id, t.delivery_channel, t.retry_delay_ms, t.max_retry_delay_ms, t.max_retries,
                       d.id AS delivery_id, d.retries, d.state AS delivery_state
                FROM outbox_message_type_destination td
                JOIN outbox_subscriber s ON s.id = td.subscriber_id
                JOIN outbox_message_type t ON t.id = td.message_type_id
                JOIN outbox_message m ON m.message_type_id = td.message_type_id AND m.created_at >= td.start_at
                LEFT JOIN outbox_delivery d ON d.message_id = m.id AND d.subscriber_id = td.subscriber_id
                WHERE td.deactivated_at IS NULL
                  AND s.subscriber_kind != 'RELAY_UNTRACKED'
                  AND (d.id IS NULL OR (d.state = 'Retry' AND d.retry_at <= clock_timestamp()))
                  AND NOT EXISTS (
                      SELECT 1 FROM outbox_message m_prev
                      LEFT JOIN outbox_delivery d_prev ON d_prev.message_id = m_prev.id
                           AND d_prev.subscriber_id = td.subscriber_id
                      WHERE m_prev.message_type_id = m.message_type_id
                        AND m_prev.created_at >= td.start_at
                        AND (m_prev.created_at, m_prev.id) < (m.created_at, m.id)
                        AND (d_prev.id IS NULL OR d_prev.state NOT IN ('Complete', 'Failed', 'Discarded'))
                  )
                ORDER BY m.created_at, m.id
                FOR UPDATE OF m SKIP LOCKED
                LIMIT 1
                """, (rs, rowNum) -> new TrackedReadyMessage(
                rs.getObject("id", UUID.class),
                rs.getLong("message_type_id"),
                rs.getString("message_type"),
                rs.getString("correlation_id"),
                rs.getString("payload"),
                rs.getInt("size_bytes"),
                instant(rs, "created_at"),
                rs.getLong("destination_id"),
                DestinationKind.valueOf(rs.getString("destination_kind")),
                rs.getString("destination_name"),
                rs.getLong("subscriber_id"),
                rs.getString("delivery_channel"),
                rs.getObject("retry_delay_ms", Integer.class),
                rs.getObject("max_retry_delay_ms", Integer.class),
                rs.getObject("max_retries", Integer.class),
                rs.getObject("delivery_id", Long.class),
                rs.getObject("retries", Integer.class),
                rs.getString("delivery_state")
        ));
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    /**
     * UC-003 step 6: Finds a message ready for the shared untracked subscriber.
     */
    // UC-003 BR-004: Untracked relay handlers share one subscriber.
    public Optional<UntrackedReadyMessage> findUntrackedReadyMessage(long untrackedSubscriberId) {
        List<UntrackedReadyMessage> rows = jdbc.query("""
                SELECT m.id, m.message_type_id, t.message_type, m.correlation_id, m.payload::text AS payload,
                       m.size_bytes, m.created_at, t.delivery_channel
                FROM outbox_message m
                JOIN outbox_message_type t ON t.id = m.message_type_id
                WHERE EXISTS (
                    SELECT 1 FROM outbox_message_type_destination td
                    WHERE td.message_type_id = m.message_type_id
                      AND td.subscriber_id = ?
                      AND td.deactivated_at IS NULL
                      AND m.created_at >= td.start_at
                )
                AND NOT EXISTS (
                    SELECT 1 FROM outbox_delivery d
                    WHERE d.message_id = m.id AND d.subscriber_id = ?
                )
                ORDER BY m.created_at, m.id
                FOR UPDATE OF m SKIP LOCKED
                LIMIT 1
                """, (rs, rowNum) -> new UntrackedReadyMessage(
                rs.getObject("id", UUID.class),
                rs.getLong("message_type_id"),
                rs.getString("message_type"),
                rs.getString("correlation_id"),
                rs.getString("payload"),
                rs.getInt("size_bytes"),
                instant(rs, "created_at"),
                rs.getString("delivery_channel")
        ), untrackedSubscriberId, untrackedSubscriberId);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    /**
     * UC-003 step 7: Finds all active untracked destinations that receive this message.
     */
    public List<DestinationInfo> findUntrackedDestinations(long messageTypeId, Instant messageCreatedAt) {
        return jdbc.query("""
                SELECT td.destination_kind, td.destination_name
                FROM outbox_message_type_destination td
                JOIN outbox_subscriber s ON s.id = td.subscriber_id
                WHERE td.message_type_id = ?
                  AND s.subscriber_kind = 'RELAY_UNTRACKED'
                  AND td.deactivated_at IS NULL
                  AND td.start_at <= ?
                ORDER BY td.id
                """, (rs, rowNum) -> new DestinationInfo(
                DestinationKind.valueOf(rs.getString("destination_kind")),
                rs.getString("destination_name")
        ), messageTypeId, Timestamp.from(messageCreatedAt));
    }

    /**
     * Reads properties for a message.
     */
    public List<OutboxProperty> findProperties(UUID messageId) {
        return jdbc.query("""
                SELECT name, value FROM outbox_message_property WHERE message_id = ? ORDER BY id
                """, (rs, rowNum) -> new OutboxProperty(rs.getString("name"), rs.getString("value")), messageId);
    }

    /**
     * UC-003 step 8: Records successful tracked delivery as Complete.
     */
    // UC-003 BR-005: Handing over and recording the outcome happen in one unit of work.
    public void recordTrackedSuccess(UUID messageId, long subscriberId, Long deliveryId) {
        if (deliveryId == null) {
            jdbc.update("""
                    INSERT INTO outbox_delivery (message_id, subscriber_id, state, retries, created_at, state_changed_at)
                    VALUES (?, ?, 'Complete', 0, clock_timestamp(), clock_timestamp())
                    """, messageId, subscriberId);
        } else {
            jdbc.update("""
                    UPDATE outbox_delivery
                    SET state = 'Complete', retry_at = NULL, error = NULL, state_changed_at = clock_timestamp()
                    WHERE id = ?
                    """, deliveryId);
        }
    }

    /**
     * UC-003 A5, A6: Records failed tracked delivery as Retry or Failed, and records the attempt.
     */
    // UC-003 BR-006: Rejected message offered again at retry time, becomes Failed at max retries.
    public void recordTrackedFailure(UUID messageId, long subscriberId, Long deliveryId, int nextRetries,
                                     String error, boolean failed, long retryDelayMillis) {
        long effectiveDeliveryId;
        if (deliveryId == null) {
            effectiveDeliveryId = jdbc.queryForObject("""
                    INSERT INTO outbox_delivery (message_id, subscriber_id, state, retries, error, retry_at,
                                                created_at, state_changed_at)
                    VALUES (?, ?, ?, ?, ?,
                            CASE WHEN ? THEN NULL ELSE clock_timestamp() + ? * interval '1 millisecond' END,
                            clock_timestamp(), clock_timestamp())
                    RETURNING id
                    """, Long.class, messageId, subscriberId, failed ? "Failed" : "Retry", nextRetries, error,
                    failed, retryDelayMillis);
        } else {
            effectiveDeliveryId = deliveryId;
            jdbc.update("""
                    UPDATE outbox_delivery
                    SET retries = ?, error = ?, state = ?, state_changed_at = clock_timestamp(),
                        retry_at = CASE WHEN ? THEN NULL ELSE clock_timestamp() + ? * interval '1 millisecond' END
                    WHERE id = ?
                    """, nextRetries, error, failed ? "Failed" : "Retry", failed, retryDelayMillis, deliveryId);
        }
        jdbc.update("""
                INSERT INTO outbox_delivery_attempt (delivery_id, attempt_number, failed_at, error)
                VALUES (?, ?, clock_timestamp(), ?)
                """, effectiveDeliveryId, nextRetries, error);
    }

    /**
     * UC-003 step 8, A4: Records outcome for the shared untracked subscriber.
     */
    // UC-003 BR-004: Delivery is created Complete or Failed, one per message for all untracked handlers.
    public void recordUntrackedOutcome(UUID messageId, long untrackedSubscriberId, boolean allSucceeded,
                                       String error) {
        if (allSucceeded) {
            jdbc.update("""
                    INSERT INTO outbox_delivery (message_id, subscriber_id, state, retries, created_at, state_changed_at)
                    VALUES (?, ?, 'Complete', 0, clock_timestamp(), clock_timestamp())
                    """, messageId, untrackedSubscriberId);
        } else {
            long deliveryId = jdbc.queryForObject("""
                    INSERT INTO outbox_delivery (message_id, subscriber_id, state, retries, error, created_at,
                                                state_changed_at)
                    VALUES (?, ?, 'Failed', 1, ?, clock_timestamp(), clock_timestamp())
                    RETURNING id
                    """, Long.class, messageId, untrackedSubscriberId, error);
            jdbc.update("""
                    INSERT INTO outbox_delivery_attempt (delivery_id, attempt_number, failed_at, error)
                    VALUES (?, 1, clock_timestamp(), ?)
                    """, deliveryId, error);
        }
    }

    /**
     * UC-003 A9: Records failure on an old subscriber delivery.
     */
    // UC-003 BR-011: Pending and Retry deliveries become Failed at max retries.
    public void recordOldSubscriberFailure(long deliveryId, int nextRetries, String error, boolean failed,
                                          long retryDelayMillis) {
        jdbc.update("""
                INSERT INTO outbox_delivery_attempt (delivery_id, attempt_number, failed_at, error)
                VALUES (?, ?, clock_timestamp(), ?)
                """, deliveryId, nextRetries, error);
        jdbc.update("""
                UPDATE outbox_delivery
                SET retries = ?, error = ?, state = ?, state_changed_at = clock_timestamp(),
                    retry_at = CASE WHEN ? THEN NULL ELSE clock_timestamp() + ? * interval '1 millisecond' END
                WHERE id = ?
                """, nextRetries, error, failed ? "Failed" : "Retry", failed, retryDelayMillis, deliveryId);
    }

    private static Instant instant(ResultSet rs, String column) throws SQLException {
        Timestamp timestamp = rs.getTimestamp(column);
        return timestamp == null ? null : timestamp.toInstant();
    }

    public record DueOldSubscriberDelivery(long deliveryId, UUID messageId, long subscriberId, int retries,
            String messageType, Integer typeRetryDelayMs, Integer typeMaxRetryDelayMs, Integer typeMaxRetries) {
    }

    public record TrackedReadyMessage(UUID messageId, long messageTypeId, String messageType, String correlationId,
            String payload, int sizeBytes, Instant createdAt, long destinationId, DestinationKind destinationKind,
            String destinationName, long subscriberId, String deliveryChannel, Integer typeRetryDelayMs,
            Integer typeMaxRetryDelayMs, Integer typeMaxRetries, Long deliveryId, Integer deliveryRetries,
            String deliveryState) {
    }

    public record UntrackedReadyMessage(UUID messageId, long messageTypeId, String messageType, String correlationId,
            String payload, int sizeBytes, Instant createdAt, String deliveryChannel) {
    }

    public record DestinationInfo(DestinationKind kind, String name) {
    }

    public record MessageTypeWithDestinations(long id, String name, String deliveryChannel,
            List<String> destinationTypes, Integer retryDelayMs, Integer maxRetryDelayMs, Integer maxRetries,
            Instant deactivatedAt, List<DestinationRow> destinations) {
    }

    public record DestinationRow(long id, DestinationKind kind, String name, long subscriberId, Instant startAt,
            Instant deactivatedAt) {
    }
}
