package org.infosmid.outbox;

import org.infosmid.outbox.usecase.UseCase;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * UC-004 A9 and A10, which no API test can cause: the reply cannot be written, or its writing times out.
 */
@SpringBootTest
class UC004ManageSubscriptionsServiceTest {

    private static final String ORDERS = "orders.v1.OrderPlaced";

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry registry) {
        OutboxTestAccess.emptyOutbox();
        registry.add("spring.datasource.url", OutboxTestAccess::schemaUrl);
        registry.add("spring.datasource.username", OutboxTestAccess::user);
        registry.add("spring.datasource.password", OutboxTestAccess::password);
    }

    @Autowired
    private SubscriptionService subscriptions;

    @Autowired
    private OutboxPublisher publisher;

    @Autowired
    private JdbcTemplate jdbc;

    @BeforeEach
    void setUp() {
        OutboxTestAccess.emptyOutbox();
        jdbc.update("""
                INSERT INTO outbox_message_type (message_type, owner, delivery_channel, destination_type,
                    retention_days, retry_delay_ms, max_retries)
                VALUES (?, 'shop', 'orders', 'internal:topic', 7, 1000, 3)
                """, ORDERS);
    }

    @Test
    @UseCase(id = "UC-004", scenario = "A9: Reply cannot be written to the Subscriber", businessRules = {"BR-011"})
    void undoes_the_deliveries_of_a_reply_that_cannot_be_written() {
        publisher.publish(ORDERS, "{}");

        assertThatThrownBy(() -> subscriptions.subscribe(subscribe(true), reply -> {
            throw new IOException("connection reset");
        })).isInstanceOf(UncheckedIOException.class);

        assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox_delivery", Integer.class)).isZero();
        assertThat(subscriptions.subscribe(subscribe(false), reply -> { })).hasSize(1);
    }

    @Test
    @UseCase(id = "UC-004", scenario = "A10: Writing the reply times out", businessRules = {"BR-011"})
    void sets_every_delivery_of_the_reply_to_retry_with_the_error_timeout() {
        publisher.publish(ORDERS, "{}");
        publisher.publish(ORDERS, "{}");

        subscriptions.subscribe(subscribe(true), reply -> {
            throw new ReplyTimeoutException(new SocketTimeoutException("write timed out"));
        });

        assertThat(jdbc.queryForList("SELECT state || '/' || error || '/' || retries FROM outbox_delivery",
                String.class)).containsExactly("Retry/timeout/1", "Retry/timeout/1");
        assertThat(jdbc.queryForList("SELECT error FROM outbox_delivery_attempt", String.class))
                .containsExactly("timeout", "timeout");
    }

    private static Subscribe subscribe(boolean autoAcknowledge) {
        return new Subscribe("shop", Duration.ofMinutes(1), Duration.ZERO, 0, null, List.of(ORDERS),
                autoAcknowledge);
    }
}
