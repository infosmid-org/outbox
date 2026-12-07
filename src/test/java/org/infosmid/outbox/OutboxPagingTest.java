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

/**
 * A bounded claim size must page a backlog through the handler without breaking order.
 */
class OutboxPagingTest extends OutboxTestSupport {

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
    void pagesABacklogInOrder() {
        for (int i = 0; i < 10; i++) {
            insert(jdbc, "orders", "o-" + i, base.plusMillis(i));
        }

        OutboxProperties properties = properties(1, Duration.ofSeconds(5), Duration.ofMillis(20));
        properties.setMaxEventsPerClaim(3);

        relay = new OutboxRelay(new JdbcOutboxLeaseRepository(jdbc), (queue, messages) -> {
            List<String> payloads = new ArrayList<>();
            messages.forEach(message -> payloads.add(label(message)));
            calls.computeIfAbsent(queue, key -> Collections.synchronizedList(new ArrayList<>()))
                    .add(payloads);
        }, properties);
        relay.start();

        await(Duration.ofSeconds(15), () -> pendingTotal(jdbc) == 0);

        assertThat(calls.get("orders")).hasSize(4);
        assertThat(calls.get("orders")).extracting(List::size).containsExactly(3, 3, 3, 1);

        List<String> flat = new ArrayList<>();
        calls.get("orders").forEach(flat::addAll);
        assertThat(flat).containsExactly(
                "o-0", "o-1", "o-2", "o-3", "o-4", "o-5", "o-6", "o-7", "o-8", "o-9");
    }
}
