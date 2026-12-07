package org.infosmid.outbox;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxRelayOrderingTest extends OutboxTestSupport {

    private JdbcTemplate jdbc;
    private final Instant base = Instant.parse("2026-01-01T00:00:00Z");
    private final Map<String, List<List<String>>> calls = new ConcurrentHashMap<>();
    private OutboxRelay relay;

    @BeforeEach
    void setUp() {
        jdbc = freshJdbc();
        calls.clear();
    }

    @AfterEach
    void tearDown() {
        if (relay != null) {
            relay.stop();
        }
    }

    @Test
    void deliversEveryPendingMessageForAQueueAsOneBatchInTimestampOrder() {
        // Inserted deliberately out of timestamp order: the relay must sort by created_at,
        // not by insertion order or by id.
        List<Integer> insertionOrder = List.of(5, 0, 11, 3, 1, 9, 2, 10, 4, 8, 6, 7);
        for (int i : insertionOrder) {
            insert(jdbc, "orders", "o-" + i, base.plusMillis(i));
        }
        for (int i = 0; i < 6; i++) {
            insert(jdbc, "payments", "p-" + i, base.plusMillis(i));
        }

        relay = new OutboxRelay(new JdbcOutboxLeaseRepository(jdbc), recordingHandler(),
                properties(1, Duration.ofSeconds(5), Duration.ofMillis(20)));
        relay.start();

        await(Duration.ofSeconds(15), () -> pendingTotal(jdbc) == 0);

        assertThat(calls.get("orders")).hasSize(1);
        assertThat(calls.get("orders").get(0)).containsExactly(
                "o-0", "o-1", "o-2", "o-3", "o-4", "o-5",
                "o-6", "o-7", "o-8", "o-9", "o-10", "o-11");

        assertThat(calls.get("payments")).hasSize(1);
        assertThat(calls.get("payments").get(0)).containsExactly(
                "p-0", "p-1", "p-2", "p-3", "p-4", "p-5");
    }

    @Test
    void doesNotDeliverAQueueTwiceWhileItHoldsTheLease() {
        for (int i = 0; i < 5; i++) {
            insert(jdbc, "orders", "o-" + i, base.plusMillis(i));
        }

        relay = new OutboxRelay(new JdbcOutboxLeaseRepository(jdbc), recordingHandler(),
                properties(1, Duration.ofSeconds(5), Duration.ofMillis(20)));
        relay.start();

        await(Duration.ofSeconds(10), () -> pendingTotal(jdbc) == 0);
        relay.stop();
        relay = null;

        assertThat(calls.get("orders")).hasSize(1);
        assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM outbox_message WHERE published_at IS NULL", Integer.class)).isZero();
    }

    @Test
    void picksUpWorkThatArrivesAfterTheQueueWasDrained() {
        insert(jdbc, "orders", "first", base);

        relay = new OutboxRelay(new JdbcOutboxLeaseRepository(jdbc), recordingHandler(),
                properties(1, Duration.ofSeconds(5), Duration.ofMillis(20)));
        relay.start();

        await(Duration.ofSeconds(10), () -> pendingTotal(jdbc) == 0);

        insert(jdbc, "orders", "second", base.plusSeconds(1));
        relay.wake();

        await(Duration.ofSeconds(10), () -> pendingTotal(jdbc) == 0);

        assertThat(calls.get("orders")).hasSize(2);
        assertThat(calls.get("orders").get(1)).containsExactly("second");
    }

    private OutboxHandler recordingHandler() {
        return (queue, messages) -> {
            List<String> payloads = new ArrayList<>();
            messages.forEach(message -> payloads.add(label(message)));
            calls.computeIfAbsent(queue, key -> Collections.synchronizedList(new ArrayList<>()))
                    .add(payloads);
        };
    }
}
