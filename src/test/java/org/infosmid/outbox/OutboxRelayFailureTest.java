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
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxRelayFailureTest extends OutboxTestSupport {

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
    void aFailedBatchStaysUnpublishedAndIsRedeliveredInTheSameOrder() {
        for (int i = 0; i < 5; i++) {
            insert(jdbc, "orders", "o-" + i, base.plusMillis(i));
        }

        AtomicBoolean failFirst = new AtomicBoolean(true);
        OutboxHandler handler = (queue, messages) -> {
            if (failFirst.getAndSet(false)) {
                throw new IllegalStateException("broker unavailable");
            }
            List<String> payloads = new ArrayList<>();
            messages.forEach(message -> payloads.add(label(message)));
            calls.computeIfAbsent(queue, key -> Collections.synchronizedList(new ArrayList<>()))
                    .add(payloads);
        };

        OutboxProperties properties = properties(1, Duration.ofSeconds(5), Duration.ofMillis(20));
        properties.setRetryBackoff(Duration.ofMillis(100));
        properties.setRetryBackoffMax(Duration.ofMillis(500));
        relay = new OutboxRelay(new JdbcOutboxLeaseRepository(jdbc), handler, properties);
        relay.start();

        await(Duration.ofSeconds(15), () -> pendingTotal(jdbc) == 0);

        assertThat(calls.get("orders")).hasSize(1);
        assertThat(calls.get("orders").get(0)).containsExactly("o-0", "o-1", "o-2", "o-3", "o-4");

        List<Integer> attempts = jdbc.queryForList(
                "SELECT attempts FROM outbox_message ORDER BY created_at", Integer.class);
        assertThat(attempts).containsOnly(1);

        String lastError = jdbc.queryForObject(
                "SELECT last_error FROM outbox_message ORDER BY created_at LIMIT 1", String.class);
        assertThat(lastError).contains("broker unavailable");
    }

    @Test
    void aPermanentlyFailingQueueDoesNotBlockOtherQueues() {
        for (int i = 0; i < 3; i++) {
            insert(jdbc, "poison", "bad-" + i, base.plusMillis(i));
        }
        insert(jdbc, "healthy", "good-0", base);

        OutboxHandler handler = (queue, messages) -> {
            if ("poison".equals(queue)) {
                throw new IllegalStateException("always fails");
            }
            calls.computeIfAbsent(queue, key -> Collections.synchronizedList(new ArrayList<>()))
                    .add(messages.stream().map(OutboxTestSupport::label).toList());
        };

        OutboxProperties properties = properties(2, Duration.ofSeconds(5), Duration.ofMillis(20));
        properties.setRetryBackoff(Duration.ofMillis(200));
        relay = new OutboxRelay(new JdbcOutboxLeaseRepository(jdbc), handler, properties);
        relay.start();

        await(Duration.ofSeconds(10), () -> pending(jdbc, "healthy") == 0);

        assertThat(calls.get("healthy")).hasSize(1);
        assertThat(pending(jdbc, "poison")).isEqualTo(3);
        assertThat(jdbc.queryForObject(
                "SELECT min(attempts) FROM outbox_message WHERE queue = 'poison'", Integer.class))
                .isGreaterThanOrEqualTo(1);
    }
}
