package org.infosmid.outbox;

import org.springframework.jdbc.core.JdbcTemplate;

import java.sql.Array;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * The relay's SQL, on {@link JdbcTemplate}.
 *
 * <p>Three statements carry the whole design:
 *
 * <ol>
 *   <li>{@link #acquireNext} is a single data-modifying CTE. It selects one free queue with
 *       pending messages, locks that lease row with {@code FOR UPDATE SKIP LOCKED}, and
 *       updates it in the same statement. One round trip, atomic without an explicit
 *       transaction, and two workers cannot acquire the same queue.</li>
 *   <li>{@link #claimBatch} reads the queue's outstanding rows in {@code created_at} order,
 *       fenced by the lease's epoch.</li>
 *   <li>{@link #acknowledge} marks a whole batch with one {@code UPDATE ... WHERE id = ANY},
 *       again fenced, so a worker that lost its lease writes nothing.</li>
 * </ol>
 *
 * <p>jOOQ would be a reasonable choice here too, and the translated queries are included
 * below each method. They are sketches, not compiled code: jOOQ's value is compile-time
 * schema safety and dynamic predicates, and this repository has neither. For a larger
 * application with many optional filters, moving {@link #claimBatch} to jOOQ is the natural
 * first step because it is the only query with a shape that varies.
 */
public final class JdbcOutboxLeaseRepository implements OutboxLeaseRepository {

    /**
     * One statement: find a free queue that has work, lock its lease row, take it.
     *
     * <p>{@code ORDER BY lease_until} is fairness: the queue that has been available longest
     * goes first, so a busy queue does not starve the others.
     */
    private static final String ACQUIRE = """
            WITH candidate AS (
                SELECT l.queue
                  FROM outbox_queue_lease l
                 WHERE l.lease_until <= clock_timestamp()
                   AND EXISTS (SELECT 1
                                 FROM outbox_message m
                                WHERE m.queue = l.queue
                                  AND m.published_at IS NULL)
                 ORDER BY l.lease_until
                 LIMIT 1
                 FOR UPDATE OF l SKIP LOCKED
            )
            UPDATE outbox_queue_lease l
               SET owner       = ?,
                   epoch       = l.epoch + 1,
                   lease_until = clock_timestamp() + make_interval(secs => ?),
                   updated_at  = clock_timestamp()
              FROM candidate c
             WHERE l.queue = c.queue
            RETURNING l.queue, l.owner, l.epoch
            """;

    private static final String RENEW = """
            UPDATE outbox_queue_lease
               SET lease_until = clock_timestamp() + make_interval(secs => ?),
                   updated_at  = clock_timestamp()
             WHERE queue = ?
               AND owner = ?
               AND epoch = ?
            """;

    private static final String RELEASE = """
            UPDATE outbox_queue_lease
               SET owner       = NULL,
                   lease_until = clock_timestamp() + make_interval(secs => ?),
                   updated_at  = clock_timestamp()
             WHERE queue = ?
               AND owner = ?
               AND epoch = ?
            """;

    /**
     * Every outstanding message for the queue, oldest first. The id is the tie-break so the
     * order is total even when two rows share a timestamp. Properties come back as two
     * parallel arrays in insertion order, so a batch is still one round trip.
     */
    private static final String CLAIM_ALL = """
            SELECT m.id, m.queue, m.type, m.payload::text AS payload, m.created_at, m.attempts,
                   p.names AS property_names, p.property_values
              FROM outbox_message m
              LEFT JOIN LATERAL (SELECT array_agg(mp.name ORDER BY mp.id) AS names,
                                        array_agg(mp.value ORDER BY mp.id) AS property_values
                                   FROM outbox_message_property mp
                                  WHERE mp.message_id = m.id) p ON true
             WHERE m.queue = ?
               AND m.published_at IS NULL
               AND EXISTS (SELECT 1
                             FROM outbox_queue_lease l
                            WHERE l.queue = m.queue
                              AND l.owner = ?
                              AND l.epoch = ?)
             ORDER BY m.created_at, m.id
            """;

    private static final String CLAIM_LIMIT = CLAIM_ALL + " LIMIT ?\n";

    private static final String ACKNOWLEDGE = """
            UPDATE outbox_message m
               SET published_at = clock_timestamp()
             WHERE m.id = ANY(?)
               AND EXISTS (SELECT 1
                             FROM outbox_queue_lease l
                            WHERE l.queue = m.queue
                              AND l.owner = ?
                              AND l.epoch = ?)
            """;

    private static final String RECORD_FAILURE = """
            UPDATE outbox_message m
               SET attempts   = m.attempts + 1,
                   last_error = ?
             WHERE m.id = ANY(?)
               AND EXISTS (SELECT 1
                             FROM outbox_queue_lease l
                            WHERE l.queue = m.queue
                              AND l.owner = ?
                              AND l.epoch = ?)
            """;

    private static final int MAX_ERROR_LENGTH = 2000;

    private final JdbcTemplate jdbc;

    public JdbcOutboxLeaseRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public Optional<QueueLease> acquireNext(String owner, Duration leaseDuration) {
        /*
         * jOOQ sketch:
         *
         * var candidate = dsl.select(OUTBOX_QUEUE_LEASE.QUEUE)
         *         .from(OUTBOX_QUEUE_LEASE)
         *         .where(OUTBOX_QUEUE_LEASE.LEASE_UNTIL.le(currentTimestamp()))
         *         .andExists(selectOne().from(OUTBOX_MESSAGE)
         *                 .where(OUTBOX_MESSAGE.QUEUE.eq(OUTBOX_QUEUE_LEASE.QUEUE))
         *                 .and(OUTBOX_MESSAGE.PUBLISHED_AT.isNull()))
         *         .orderBy(OUTBOX_QUEUE_LEASE.LEASE_UNTIL)
         *         .limit(1)
         *         .forUpdate().of(OUTBOX_QUEUE_LEASE).skipLocked();
         *
         * return dsl.update(OUTBOX_QUEUE_LEASE)
         *         .set(OUTBOX_QUEUE_LEASE.OWNER, owner)
         *         .set(OUTBOX_QUEUE_LEASE.EPOCH, OUTBOX_QUEUE_LEASE.EPOCH.plus(1))
         *         .set(OUTBOX_QUEUE_LEASE.LEASE_UNTIL, intervalSeconds(seconds))
         *         .where(OUTBOX_QUEUE_LEASE.QUEUE.in(candidate))
         *         .returning(OUTBOX_QUEUE_LEASE.QUEUE, OUTBOX_QUEUE_LEASE.OWNER,
         *                 OUTBOX_QUEUE_LEASE.EPOCH)
         *         .fetchOptional(this::toLease);
         *
         * Note that jOOQ cannot nest a FOR UPDATE subquery inside UPDATE ... FROM as
         * directly as SQL can; the CTE form is still the clearest expression of the intent,
         * which is an argument for keeping this particular statement as SQL.
         */
        List<QueueLease> rows = jdbc.query(ACQUIRE,
                (rs, rowNum) -> new QueueLease(
                        rs.getString("queue"), rs.getString("owner"), rs.getLong("epoch")),
                owner, seconds(leaseDuration));
        return rows.stream().findFirst();
    }

    @Override
    public boolean renew(QueueLease lease, Duration leaseDuration) {
        /*
         * jOOQ sketch:
         *
         * return dsl.update(OUTBOX_QUEUE_LEASE)
         *         .set(OUTBOX_QUEUE_LEASE.LEASE_UNTIL, intervalSeconds(seconds))
         *         .where(OUTBOX_QUEUE_LEASE.QUEUE.eq(lease.queue()))
         *         .and(OUTBOX_QUEUE_LEASE.OWNER.eq(lease.owner()))
         *         .and(OUTBOX_QUEUE_LEASE.EPOCH.eq(lease.epoch()))
         *         .execute() == 1;
         */
        return jdbc.update(RENEW, seconds(leaseDuration),
                lease.queue(), lease.owner(), lease.epoch()) == 1;
    }

    @Override
    public void release(QueueLease lease, Duration unavailableFor) {
        /*
         * jOOQ sketch:
         *
         * dsl.update(OUTBOX_QUEUE_LEASE)
         *    .setNull(OUTBOX_QUEUE_LEASE.OWNER)
         *    .set(OUTBOX_QUEUE_LEASE.LEASE_UNTIL, intervalSeconds(seconds))
         *    .where(OUTBOX_QUEUE_LEASE.QUEUE.eq(lease.queue()))
         *    .and(OUTBOX_QUEUE_LEASE.OWNER.eq(lease.owner()))
         *    .and(OUTBOX_QUEUE_LEASE.EPOCH.eq(lease.epoch()))
         *    .execute();
         */
        jdbc.update(RELEASE, seconds(unavailableFor),
                lease.queue(), lease.owner(), lease.epoch());
    }

    @Override
    public List<OutboxMessage> claimBatch(QueueLease lease, int maxEvents) {
        /*
         * jOOQ sketch:
         *
         * var query = dsl.select(OUTBOX_MESSAGE.ID, OUTBOX_MESSAGE.QUEUE, OUTBOX_MESSAGE.TYPE,
         *                 OUTBOX_MESSAGE.PAYLOAD, OUTBOX_MESSAGE.CREATED_AT, OUTBOX_MESSAGE.ATTEMPTS,
         *                 multiset(select(OUTBOX_MESSAGE_PROPERTY.NAME, OUTBOX_MESSAGE_PROPERTY.VALUE)
         *                         .from(OUTBOX_MESSAGE_PROPERTY)
         *                         .where(OUTBOX_MESSAGE_PROPERTY.MESSAGE_ID.eq(OUTBOX_MESSAGE.ID))
         *                         .orderBy(OUTBOX_MESSAGE_PROPERTY.ID)))
         *         .from(OUTBOX_MESSAGE)
         *         .where(OUTBOX_MESSAGE.QUEUE.eq(lease.queue()))
         *         .and(OUTBOX_MESSAGE.PUBLISHED_AT.isNull())
         *         .andExists(selectOne().from(OUTBOX_QUEUE_LEASE)
         *                 .where(OUTBOX_QUEUE_LEASE.QUEUE.eq(OUTBOX_MESSAGE.QUEUE))
         *                 .and(OUTBOX_QUEUE_LEASE.OWNER.eq(lease.owner()))
         *                 .and(OUTBOX_QUEUE_LEASE.EPOCH.eq(lease.epoch())))
         *         .orderBy(OUTBOX_MESSAGE.CREATED_AT, OUTBOX_MESSAGE.ID);
         *
         * if (maxEvents > 0) {
         *     query = query.limit(maxEvents);
         * }
         * return query.fetch(this::toMessage);
         *
         * This is the method where jOOQ is genuinely nicer: the optional LIMIT is a builder
         * call rather than a second SQL string.
         */
        if (maxEvents > 0) {
            return jdbc.query(CLAIM_LIMIT, this::mapMessage,
                    lease.queue(), lease.owner(), lease.epoch(), maxEvents);
        }
        return jdbc.query(CLAIM_ALL, this::mapMessage,
                lease.queue(), lease.owner(), lease.epoch());
    }

    @Override
    public int acknowledge(QueueLease lease, List<OutboxMessage> messages) {
        /*
         * jOOQ sketch:
         *
         * return dsl.update(OUTBOX_MESSAGE)
         *         .set(OUTBOX_MESSAGE.PUBLISHED_AT, currentTimestamp())
         *         .where(OUTBOX_MESSAGE.ID.in(ids))
         *         .andExists(selectOne().from(OUTBOX_QUEUE_LEASE)
         *                 .where(OUTBOX_QUEUE_LEASE.QUEUE.eq(OUTBOX_MESSAGE.QUEUE))
         *                 .and(OUTBOX_QUEUE_LEASE.OWNER.eq(lease.owner()))
         *                 .and(OUTBOX_QUEUE_LEASE.EPOCH.eq(lease.epoch())))
         *         .execute();
         */
        return updateWithIds(ACKNOWLEDGE, lease, messages, null);
    }

    @Override
    public void recordFailure(QueueLease lease, List<OutboxMessage> messages, Throwable error) {
        String message = error.getClass().getSimpleName() + ": " + String.valueOf(error.getMessage());
        if (message.length() > MAX_ERROR_LENGTH) {
            message = message.substring(0, MAX_ERROR_LENGTH);
        }
        updateWithIds(RECORD_FAILURE, lease, messages, message);
    }

    /**
     * Binds a UUID array and the lease fence. {@code id = ANY(?)} keeps a whole batch in one
     * statement instead of one round trip per message.
     */
    private int updateWithIds(String sql, QueueLease lease, List<OutboxMessage> messages, String error) {
        UUID[] ids = messages.stream().map(OutboxMessage::id).toArray(UUID[]::new);
        return jdbc.update(connection -> {
            PreparedStatement statement = connection.prepareStatement(sql);
            int index = 1;
            if (error != null) {
                statement.setString(index++, error);
            }
            statement.setArray(index++, connection.createArrayOf("uuid", ids));
            statement.setString(index++, lease.owner());
            statement.setLong(index, lease.epoch());
            return statement;
        });
    }

    private OutboxMessage mapMessage(ResultSet rs, int rowNum) throws SQLException {
        return new OutboxMessage(
                rs.getObject("id", UUID.class),
                rs.getString("queue"),
                rs.getString("type"),
                rs.getString("payload"),
                properties(rs),
                rs.getObject("created_at", OffsetDateTime.class).toInstant(),
                rs.getInt("attempts"));
    }

    private static Map<String, String> properties(ResultSet rs) throws SQLException {
        Array names = rs.getArray("property_names");
        if (names == null) {
            return Map.of();
        }
        Array values = rs.getArray("property_values");
        String[] nameArray = (String[]) names.getArray();
        String[] valueArray = (String[]) values.getArray();
        Map<String, String> properties = new LinkedHashMap<>(nameArray.length);
        for (int i = 0; i < nameArray.length; i++) {
            properties.put(nameArray[i], valueArray[i]);
        }
        names.free();
        values.free();
        return Collections.unmodifiableMap(properties);
    }

    private static double seconds(Duration duration) {
        return duration.toNanos() / 1_000_000_000.0;
    }
}
