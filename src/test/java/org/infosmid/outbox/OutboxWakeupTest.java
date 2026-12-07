package org.infosmid.outbox;

import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.util.unit.DataSize;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * With a 30-second poll interval, polling cannot explain delivery within a few seconds: only
 * the PostgreSQL notification can.
 */
class OutboxWakeupTest extends OutboxTestSupport {

    @Test
    void notificationWakesAnIdleWorkerLongBeforeThePollInterval() {
        JdbcTemplate jdbc = freshJdbc();
        OutboxProperties properties = properties(1, Duration.ofSeconds(10), Duration.ofSeconds(30));
        OutboxRelay relay = new OutboxRelay(new JdbcOutboxLeaseRepository(jdbc),
                (queue, messages) -> { }, properties);
        PgNotifyWakeup wakeup = new PgNotifyWakeup(dataSource(), relay, "outbox_message");

        relay.start();
        wakeup.start();
        try {
            await(Duration.ofSeconds(10), wakeup::isListening);

            new JdbcOutboxPublisher(new JdbcOutboxMessageRepository(jdbc),
                    new DataSourceTransactionManager(dataSource()), DataSize.ofKilobytes(100), signals(relay))
                    .publish("orders.v1.OrderPlaced", "{\"n\":1}");

            await(Duration.ofSeconds(5), () -> pendingTotal(jdbc) == 0);
            assertThat(pendingTotal(jdbc)).isZero();
        } finally {
            wakeup.stop();
            relay.stop();
        }
    }
}
