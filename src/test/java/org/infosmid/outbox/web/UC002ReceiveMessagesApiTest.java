package org.infosmid.outbox.web;

import org.infosmid.outbox.OutboxPublisher;
import org.infosmid.outbox.OutboxTestAccess;
import org.infosmid.outbox.PublishedMessage;
import org.infosmid.outbox.usecase.UseCase;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.test.web.servlet.assertj.MvcTestResult;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * UC-002 Receive Messages, tested through the REST API against PostgreSQL. The global retry settings are the
 * defaults: 5,000 ms, 300,000 ms, and 10 retries. The backoff factors are 2 and 3, so the tests show that the
 * last factor repeats (UC-002 BR-007).
 */
@SpringBootTest(properties = "outbox.retry.backoff-factors=2,3")
@AutoConfigureMockMvc
class UC002ReceiveMessagesApiTest {

    private static final String ORDERS = "orders.v1.OrderPlaced";
    private static final String STRICT = "orders.v1.Strict";

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry registry) {
        OutboxTestAccess.emptyOutbox();
        registry.add("spring.datasource.url", OutboxTestAccess::schemaUrl);
        registry.add("spring.datasource.username", OutboxTestAccess::user);
        registry.add("spring.datasource.password", OutboxTestAccess::password);
    }

    @Autowired
    private MockMvcTester mvc;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private OutboxPublisher publisher;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @BeforeEach
    void setUp() {
        OutboxTestAccess.emptyOutbox();
        jdbc.update("""
                INSERT INTO outbox_message_type (message_type, owner, delivery_channel, destination_type,
                    retention_days)
                VALUES (?, 'shop', 'orders', 'internal:topic', 7)
                """, ORDERS);
        // A message type with its own retry settings: 1,000 ms, at most 4,000 ms, and 2 retries.
        jdbc.update("""
                INSERT INTO outbox_message_type (message_type, owner, delivery_channel, destination_type,
                    retention_days, retry_delay_ms, max_retry_delay_ms, max_retries)
                VALUES (?, 'shop', 'orders', 'internal:topic', 7, 1000, 4000, 2)
                """, STRICT);
    }

    // Main success scenario

    @Test
    @UseCase(id = "UC-002", businessRules = {"BR-004", "BR-005"})
    void records_an_acknowledged_delivery_as_complete() {
        UUID message = handOver(ORDERS);

        MvcTestResult result = report("shop", outcome(message, "ACKNOWLEDGE", null));

        assertThat(result).hasStatusOk();
        assertThat(result).bodyJson().extractingPath("$[0].state").asString().isEqualTo("Complete");
        assertThat(result).bodyJson().extractingPath("$[0].handedOver").isEqualTo(true);
        assertThat(result).bodyJson().extractingPath("$[0].changed").isEqualTo(true);
        assertThat(delivery(message)).containsEntry("state", "Complete");
        assertThat(jdbc.queryForObject("SELECT state_changed_at > created_at FROM outbox_delivery", Boolean.class))
                .isTrue();
    }

    @Test
    @UseCase(id = "UC-002", businessRules = {"BR-003"})
    void records_each_message_of_a_report_on_its_own() {
        UUID acknowledged = handOver(ORDERS);
        UUID failed = handOver(STRICT);
        UUID unknown = UUID.randomUUID();

        MvcTestResult result = report("shop", outcome(acknowledged, "ACKNOWLEDGE", null),
                outcome(unknown, "ACKNOWLEDGE", null), outcome(failed, "FAILURE", "broken"));

        assertThat(result).bodyJson().extractingPath("$[*].state").asArray()
                .containsExactly("Complete", null, "Retry");
    }

    // A1: Unknown subscriber name

    @Test
    @UseCase(id = "UC-002", scenario = "A1: Unknown subscriber name")
    void refuses_a_report_under_an_unknown_subscriber_name() {
        UUID message = handOver(ORDERS);

        MvcTestResult result = report("nobody", outcome(message, "ACKNOWLEDGE", null));

        assertThat(result).hasStatus(404).hasContentType(MediaType.APPLICATION_PROBLEM_JSON);
        assertThat(result).bodyJson().extractingPath("$.type").asString()
                .isEqualTo("urn:problem:UnknownSubscriberException");
        assertThat(delivery(message)).containsEntry("state", "Pending");
    }

    // A2: Message was not handed to the Subscriber

    @Test
    @UseCase(id = "UC-002", scenario = "A2: Message was not handed to the Subscriber", businessRules = {"BR-001"})
    void reports_a_message_that_was_not_handed_to_the_subscriber_and_records_nothing() {
        handOver(ORDERS);
        PublishedMessage notHandedOver = publisher.publish(ORDERS, "{}");

        MvcTestResult result = report("shop", outcome(notHandedOver.messageId(), "ACKNOWLEDGE", null));

        assertThat(result).bodyJson().extractingPath("$[0].handedOver").isEqualTo(false);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox_delivery WHERE message_id = ?", Integer.class,
                notHandedOver.messageId())).isZero();
    }

    // A3: Delivery is held by another report

    @Test
    @UseCase(id = "UC-002", scenario = "A3: Delivery is held by another report", businessRules = {"BR-010"})
    void waits_for_another_report_and_then_sees_the_outcome_it_recorded() throws Exception {
        UUID message = handOver(ORDERS);
        CountDownLatch held = new CountDownLatch(1);
        CompletableFuture<Void> other = CompletableFuture.runAsync(() ->
                new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
                    jdbc.queryForList("SELECT id FROM outbox_delivery WHERE message_id = ? FOR UPDATE", message);
                    held.countDown();
                    sleep(500);
                    jdbc.update("UPDATE outbox_delivery SET state = 'Complete', state_changed_at = clock_timestamp() "
                            + "WHERE message_id = ?", message);
                }));
        held.await();

        MvcTestResult result = report("shop", outcome(message, "FAILURE", "late"));

        other.get();
        assertThat(result).bodyJson().extractingPath("$[0].state").asString().isEqualTo("Complete");
        assertThat(result).bodyJson().extractingPath("$[0].changed").isEqualTo(false);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox_delivery_attempt", Integer.class)).isZero();
    }

    @Test
    @UseCase(id = "UC-002", scenario = "A3: Delivery is held by another report", businessRules = {"BR-010"})
    void does_not_hand_a_message_over_again_while_a_report_holds_its_delivery() throws Exception {
        UUID message = handOver(ORDERS);
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch subscribed = new CountDownLatch(1);
        CompletableFuture<Void> report = CompletableFuture.runAsync(() ->
                new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
                    jdbc.queryForList("SELECT id FROM outbox_delivery WHERE message_id = ? FOR UPDATE", message);
                    held.countDown();
                    await(subscribed);
                }));
        held.await();

        MvcTestResult whileHeld = subscribe("shop", List.of(ORDERS));
        subscribed.countDown();
        report.get();

        assertThat(whileHeld).bodyJson().extractingPath("$").asArray().isEmpty();
        // The delivery is Pending again after the report ends, so the next call hands the message over.
        assertThat(subscribe("shop", List.of(ORDERS))).bodyJson().extractingPath("$[*].messageId").asArray()
                .containsExactly(message.toString());
    }

    // A4: Delivery already finished

    @Test
    @UseCase(id = "UC-002", scenario = "A4: Delivery already finished", businessRules = {"BR-005", "BR-010"})
    void leaves_a_finished_delivery_unchanged_and_reports_its_state() {
        UUID message = handOver(ORDERS);
        report("shop", outcome(message, "DISCARD", "not needed"));

        MvcTestResult result = report("shop", outcome(message, "ACKNOWLEDGE", null));

        assertThat(result).bodyJson().extractingPath("$[0].state").asString().isEqualTo("Discarded");
        assertThat(result).bodyJson().extractingPath("$[0].changed").isEqualTo(false);
        assertThat(delivery(message)).containsEntry("state", "Discarded").containsEntry("error", "not needed");
    }

    // A5: Subscriber reports a failure

    @Test
    @UseCase(id = "UC-002", scenario = "A5: Subscriber reports a failure", businessRules = {"BR-007", "BR-008"})
    void sets_a_failed_delivery_to_retry_after_the_retry_delay_of_its_message_type() {
        UUID message = handOver(STRICT);

        report("shop", outcome(message, "FAILURE", "database down"));

        assertThat(delivery(message)).containsEntry("state", "Retry").containsEntry("error", "database down")
                .containsEntry("retries", 1).containsEntry("delay_ms", 1000L);
        assertThat(jdbc.queryForList("SELECT attempt_number || '/' || error FROM outbox_delivery_attempt",
                String.class)).containsExactly("1/database down");
    }

    @Test
    @UseCase(id = "UC-002", scenario = "A5: Subscriber reports a failure", businessRules = {"BR-007"})
    void uses_the_global_retry_delay_for_a_message_type_without_one() {
        UUID message = handOver(ORDERS);

        report("shop", outcome(message, "FAILURE", "busy"));

        assertThat(delivery(message)).containsEntry("delay_ms", 5000L);
    }

    @Test
    @UseCase(id = "UC-002", scenario = "A5: Subscriber reports a failure", businessRules = {"BR-007"})
    void multiplies_the_delay_by_the_backoff_factor_up_to_the_maximum_retry_delay() {
        jdbc.update("UPDATE outbox_message_type SET max_retries = 10 WHERE message_type = ?", STRICT);
        UUID message = handOver(STRICT);
        long[] expected = {1000, 2000, 4000, 4000};

        for (long delay : expected) {
            report("shop", outcome(message, "FAILURE", "again"));
            assertThat(delivery(message)).containsEntry("delay_ms", delay);
        }
    }

    @Test
    @UseCase(id = "UC-002", scenario = "A5: Subscriber reports a failure", businessRules = {"BR-007"})
    void uses_every_backoff_factor_in_turn_repeats_the_last_and_stops_at_the_global_maximum_retries() {
        UUID message = handOver(ORDERS);
        // The global settings apply: 5,000 ms first, factors 2 then 3 repeating, at most 300,000 ms, 10 retries.
        long[] expected = {5_000, 10_000, 30_000, 90_000, 270_000, 300_000, 300_000, 300_000, 300_000, 300_000};

        for (long delay : expected) {
            report("shop", outcome(message, "FAILURE", "again"));
            assertThat(delivery(message)).containsEntry("state", "Retry").containsEntry("delay_ms", delay);
        }
        report("shop", outcome(message, "FAILURE", "last"));

        assertThat(delivery(message)).containsEntry("state", "Failed").containsEntry("retries", 11);
    }

    @Test
    @UseCase(id = "UC-002", scenario = "A5: Subscriber reports a failure", businessRules = {"BR-006"})
    void hands_over_a_delivery_in_retry_alone_once_its_retry_time_is_reached() {
        UUID first = handOver(STRICT);
        PublishedMessage second = publisher.publish(STRICT, "{}");
        report("shop", outcome(first, "FAILURE", "busy"));
        jdbc.update("UPDATE outbox_delivery SET retry_at = clock_timestamp() - interval '1 second'");

        assertThat(subscribe("shop", List.of(STRICT))).bodyJson().extractingPath("$[*].messageId").asArray()
                .containsExactly(first.toString());
        assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox_delivery WHERE message_id = ?", Integer.class,
                second.messageId())).isZero();
    }

    @Test
    @UseCase(id = "UC-002", scenario = "A5: Subscriber reports a failure", businessRules = {"BR-006"})
    void holds_back_the_later_messages_of_the_type_while_a_delivery_is_in_retry() {
        UUID first = handOver(STRICT);
        PublishedMessage second = publisher.publish(STRICT, "{}");
        report("shop", outcome(first, "FAILURE", "busy"));
        jdbc.update("UPDATE outbox_delivery SET retry_at = clock_timestamp() + interval '1 hour'");

        assertThat(subscribe("shop", List.of(STRICT))).bodyJson().extractingPath("$").asArray().isEmpty();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox_delivery WHERE message_id = ?", Integer.class,
                second.messageId())).isZero();
    }

    // A6: Maximum retries reached

    @Test
    @UseCase(id = "UC-002", scenario = "A6: Maximum retries reached", businessRules = {"BR-005", "BR-006"})
    void sets_the_delivery_to_failed_at_the_maximum_retries_and_releases_the_later_messages() {
        UUID first = handOver(STRICT);
        PublishedMessage second = publisher.publish(STRICT, "{}");

        report("shop", outcome(first, "FAILURE", "one"));
        report("shop", outcome(first, "FAILURE", "two"));
        assertThat(delivery(first)).containsEntry("state", "Retry");
        report("shop", outcome(first, "FAILURE", "three"));

        assertThat(delivery(first)).containsEntry("state", "Failed").containsEntry("error", "three")
                .containsEntry("retries", 3);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox_delivery_attempt", Integer.class)).isEqualTo(3);
        assertThat(subscribe("shop", List.of(STRICT))).bodyJson().extractingPath("$[*].messageId").asArray()
                .containsExactly(second.messageId().toString());
    }

    // A7: Subscriber discards a message

    @Test
    @UseCase(id = "UC-002", scenario = "A7: Subscriber discards a message", businessRules = {"BR-009"})
    void discards_a_message_with_the_reason_as_its_error_and_records_no_attempt() {
        UUID message = handOver(ORDERS);

        report("shop", outcome(message, "DISCARD", "duplicate order"));

        assertThat(delivery(message)).containsEntry("state", "Discarded").containsEntry("error", "duplicate order");
        assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox_delivery_attempt", Integer.class)).isZero();
    }

    // Failure postconditions

    @Test
    @UseCase(id = "UC-002", scenario = "Failure postcondition: other subscribers are not affected",
            businessRules = {"BR-008"})
    void leaves_the_delivery_of_another_subscriber_unchanged() {
        PublishedMessage message = publisher.publish(ORDERS, "{}");
        subscribe("shop", List.of(ORDERS));
        subscribe("billing", List.of(ORDERS));
        String messageBefore = messageRow(message.messageId());

        report("shop", outcome(message.messageId(), "FAILURE", "broken"));

        assertThat(messageRow(message.messageId())).isEqualTo(messageBefore);

        assertThat(jdbc.queryForMap("""
                SELECT d.state, d.retries, d.error FROM outbox_delivery d
                JOIN outbox_subscriber s ON s.id = d.subscriber_id WHERE s.name = 'billing'
                """)).containsEntry("state", "Pending").containsEntry("retries", 0).containsEntry("error", null);
        assertThat(jdbc.queryForObject("""
                SELECT count(*) FROM outbox_delivery_attempt a JOIN outbox_delivery d ON d.id = a.delivery_id
                JOIN outbox_subscriber s ON s.id = d.subscriber_id WHERE s.name = 'billing'
                """, Integer.class)).isZero();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM outbox_message", Integer.class)).isEqualTo(1);
    }

    @Test
    @UseCase(id = "UC-002", scenario = "Success postcondition: no delivery of the report is held any longer",
            businessRules = {"BR-010"})
    void holds_no_delivery_any_longer_after_a_report() {
        UUID acknowledged = handOver(ORDERS);
        UUID failed = handOver(STRICT);
        UUID discarded = handOver(ORDERS);

        report("shop", outcome(acknowledged, "ACKNOWLEDGE", null), outcome(failed, "FAILURE", "busy"),
                outcome(discarded, "DISCARD", "not needed"));

        // The test thread takes the lock of every delivery at once: a held delivery would be skipped.
        assertThat(jdbc.queryForList("SELECT id FROM outbox_delivery FOR UPDATE SKIP LOCKED", Long.class))
                .hasSize(3);
    }

    // BR-009: Error message and discard reason

    @Test
    @UseCase(id = "UC-002", scenario = "A5: Subscriber reports a failure", businessRules = {"BR-009"})
    void records_no_error_given_for_a_failure_without_an_error_message() {
        UUID message = handOver(ORDERS);

        report("shop", outcome(message, "FAILURE", null));

        assertThat(delivery(message)).containsEntry("error", "No error given");
    }

    @Test
    @UseCase(id = "UC-002", scenario = "A7: Subscriber discards a message", businessRules = {"BR-009"})
    void records_no_reason_given_for_a_discard_without_a_reason() {
        UUID message = handOver(ORDERS);

        report("shop", outcome(message, "DISCARD", null));

        assertThat(delivery(message)).containsEntry("error", "No reason given");
    }

    @Test
    @UseCase(id = "UC-002", scenario = "A5: Subscriber reports a failure", businessRules = {"BR-009"})
    void shortens_an_error_message_to_2000_characters() {
        UUID message = handOver(ORDERS);

        report("shop", outcome(message, "FAILURE", "e".repeat(2000) + "tail"));

        assertThat(delivery(message)).containsEntry("error", "e".repeat(2000));
    }

    // Helpers

    /** Publishes a message and hands it to the subscriber "shop"; returns its message id. */
    private UUID handOver(String type) {
        PublishedMessage message = publisher.publish(type, "{}");
        subscribe("shop", List.of(type));
        return message.messageId();
    }

    private MvcTestResult subscribe(String subscriber, List<String> types) {
        return mvc.post().uri("/outbox/subscribers/" + subscriber + "/messages").contentType(MediaType.APPLICATION_JSON)
                .content(json(Map.of("messageTypes", types, "timeoutMs", 0, "messageAgeMs", 60_000)))
                .exchange();
    }

    @SafeVarargs
    private MvcTestResult report(String subscriber, Map<String, Object>... outcomes) {
        return mvc.post().uri("/outbox/subscribers/" + subscriber + "/outcomes")
                .contentType(MediaType.APPLICATION_JSON).content(json(List.of(outcomes))).exchange();
    }

    private static Map<String, Object> outcome(UUID messageId, String outcome, String error) {
        Map<String, Object> body = new HashMap<>();
        body.put("messageId", messageId.toString());
        body.put("outcome", outcome);
        body.put("error", error);
        return body;
    }

    private String messageRow(UUID messageId) {
        return jdbc.queryForObject("""
                SELECT m.message_type_id || '|' || m.correlation_id || '|' || m.payload::text || '|' || m.size_bytes
                    || '|' || m.created_at FROM outbox_message m WHERE m.id = ?
                """, String.class, messageId);
    }

    private Map<String, Object> delivery(UUID messageId) {
        return jdbc.queryForMap("""
                SELECT state, error, retries,
                    CAST(round(EXTRACT(EPOCH FROM (retry_at - state_changed_at)) * 1000) AS bigint) AS delay_ms
                FROM outbox_delivery WHERE message_id = ?
                """, messageId);
    }

    private static String json(Object body) {
        return JsonMapper.builder().build().writeValueAsString(body);
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
