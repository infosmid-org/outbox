package org.infosmid.outbox;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The behaviour that separates this design from plain {@code SKIP LOCKED} polling: parallelism
 * exists across queues, never inside one.
 */
class OutboxRelayConcurrencyTest extends OutboxTestSupport {

    private JdbcTemplate jdbc;
    private final Instant base = Instant.parse("2026-01-01T00:00:00Z");
    private OutboxRelay relay;

    @BeforeEach
    void setUp() {
        jdbc = freshJdbc();
    }

    @AfterEach
    void tearDown() {
        if (relay != null) {
            relay.stop();
        }
    }

    @Test
    void fourWorkersProcessDifferentQueuesButNeverTheSameQueueAtOnce() {
        int queues = 6;
        int perQueue = 8;
        for (int q = 0; q < queues; q++) {
            for (int i = 0; i < perQueue; i++) {
                insert(jdbc, "queue-" + q, "m-" + i, base.plusMillis(i));
            }
        }

        Map<String, AtomicInteger> inFlight = new ConcurrentHashMap<>();
        Map<String, AtomicInteger> maxInFlight = new ConcurrentHashMap<>();
        Map<String, AtomicInteger> batches = new ConcurrentHashMap<>();

        OutboxHandler handler = (queue, messages) -> {
            int now = inFlight.computeIfAbsent(queue, key -> new AtomicInteger()).incrementAndGet();
            maxInFlight.computeIfAbsent(queue, key -> new AtomicInteger()).accumulateAndGet(now, Math::max);
            batches.computeIfAbsent(queue, key -> new AtomicInteger()).incrementAndGet();
            try {
                Thread.sleep(30);
            } finally {
                inFlight.get(queue).decrementAndGet();
            }
        };

        relay = new OutboxRelay(new JdbcOutboxLeaseRepository(jdbc), handler,
                properties(4, Duration.ofSeconds(5), Duration.ofMillis(10)));
        relay.start();

        await(Duration.ofSeconds(20), () -> pendingTotal(jdbc) == 0);

        assertThat(maxInFlight).hasSize(queues);
        assertThat(maxInFlight.values()).allSatisfy(max -> assertThat(max.get()).isEqualTo(1));
        assertThat(batches.values()).allSatisfy(count -> assertThat(count.get()).isEqualTo(1));
        assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox_message", Integer.class))
                .isEqualTo(queues * perQueue);
    }

    @Test
    void aSlowHandlerKeepsItsLeaseSoNobodyElseDeliversTheSameBatch() {
        for (int i = 0; i < 3; i++) {
            insert(jdbc, "orders", "o-" + i, base.plusMillis(i));
        }

        AtomicInteger deliveries = new AtomicInteger();
        OutboxHandler slow = (queue, messages) -> {
            deliveries.incrementAndGet();
            Thread.sleep(1500);
        };

        // Lease is 600 ms and the handler takes 1500 ms: without renewal the second worker
        // would take the queue at 600 ms and deliver the same three messages again.
        relay = new OutboxRelay(new JdbcOutboxLeaseRepository(jdbc), slow,
                properties(2, Duration.ofMillis(600), Duration.ofMillis(10)));
        relay.start();

        await(Duration.ofSeconds(15), () -> pendingTotal(jdbc) == 0);

        assertThat(deliveries.get()).isEqualTo(1);
        assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM outbox_message WHERE published_at IS NULL", Integer.class)).isZero();
    }

    @Test
    void workersReportAtMostOneActiveQueueEach() {
        for (int q = 0; q < 4; q++) {
            insert(jdbc, "queue-" + q, "m", base);
        }

        relay = new OutboxRelay(new JdbcOutboxLeaseRepository(jdbc), (queue, messages) -> Thread.sleep(200),
                properties(4, Duration.ofSeconds(5), Duration.ofMillis(10)));
        relay.start();

        await(Duration.ofSeconds(5), () -> relay.activeQueues().size() == 4);
        assertThat(relay.activeQueues()).hasSize(4);
        assertThat(relay.activeQueues()).doesNotHaveDuplicates();
    }
}
