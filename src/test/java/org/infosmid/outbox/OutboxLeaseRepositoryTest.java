package org.infosmid.outbox;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxLeaseRepositoryTest extends OutboxTestSupport {

    private JdbcTemplate jdbc;
    private OutboxLeaseRepository repository;
    private final Instant base = Instant.parse("2026-01-01T00:00:00Z");

    @BeforeEach
    void setUp() {
        jdbc = freshJdbc();
        repository = new JdbcOutboxLeaseRepository(jdbc);
    }

    @Test
    void aQueueIsExclusiveUntilItsLeaseExpires() throws InterruptedException {
        insert(jdbc, "orders", "o-0", base);

        QueueLease first = repository.acquireNext("worker-a", Duration.ofMillis(200)).orElseThrow();
        assertThat(repository.acquireNext("worker-b", Duration.ofMillis(200))).isEmpty();

        Thread.sleep(400);

        QueueLease second = repository.acquireNext("worker-b", Duration.ofSeconds(5)).orElseThrow();
        assertThat(second.queue()).isEqualTo("orders");
        assertThat(second.epoch()).isEqualTo(first.epoch() + 1);
    }

    @Test
    void aStaleLeaseCannotAcknowledge() throws InterruptedException {
        insert(jdbc, "orders", "o-0", base);

        QueueLease stale = repository.acquireNext("worker-a", Duration.ofMillis(200)).orElseThrow();
        Thread.sleep(400);
        QueueLease current = repository.acquireNext("worker-b", Duration.ofSeconds(5)).orElseThrow();

        List<OutboxMessage> messages = repository.claimBatch(current, 0);
        assertThat(messages).hasSize(1);

        assertThat(repository.acknowledge(stale, messages)).isZero();
        assertThat(pending(jdbc, "orders")).isEqualTo(1);

        assertThat(repository.acknowledge(current, messages)).isEqualTo(1);
        assertThat(pending(jdbc, "orders")).isZero();
    }

    @Test
    void onlyQueuesWithPendingMessagesAreAcquired() {
        insert(jdbc, "orders", "o-0", base);

        QueueLease lease = repository.acquireNext("worker-a", Duration.ofSeconds(5)).orElseThrow();
        repository.acknowledge(lease, repository.claimBatch(lease, 0));
        repository.release(lease, Duration.ZERO);

        assertThat(repository.acquireNext("worker-a", Duration.ofSeconds(5))).isEmpty();
    }

    @Test
    void releaseWithBackoffHidesTheQueueUntilTheDelayPasses() throws InterruptedException {
        insert(jdbc, "orders", "o-0", base);

        QueueLease lease = repository.acquireNext("worker-a", Duration.ofSeconds(5)).orElseThrow();
        repository.release(lease, Duration.ofMillis(300));

        assertThat(repository.acquireNext("worker-b", Duration.ofSeconds(5))).isEmpty();

        Thread.sleep(400);
        assertThat(repository.acquireNext("worker-b", Duration.ofSeconds(5))).isPresent();
    }

    @Test
    void claimBatchPagesFromTheOldestMessageAndStaysFenced() {
        for (int i = 0; i < 7; i++) {
            insert(jdbc, "orders", "o-" + i, base.plusMillis(i));
        }

        QueueLease lease = repository.acquireNext("worker-a", Duration.ofSeconds(5)).orElseThrow();

        List<OutboxMessage> first = repository.claimBatch(lease, 3);
        assertThat(first).extracting(OutboxTestSupport::label).containsExactly("o-0", "o-1", "o-2");

        repository.acknowledge(lease, first);

        List<OutboxMessage> second = repository.claimBatch(lease, 3);
        assertThat(second).extracting(OutboxTestSupport::label).containsExactly("o-3", "o-4", "o-5");

        List<OutboxMessage> unbounded = repository.claimBatch(lease, 0);
        assertThat(unbounded).extracting(OutboxTestSupport::label).containsExactly("o-3", "o-4", "o-5", "o-6");
    }
}
