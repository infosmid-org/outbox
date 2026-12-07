package org.infosmid.outbox.web;

import org.infosmid.outbox.OutboxEvent;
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
import tools.jackson.databind.json.JsonMapper;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * UC-004 Manage Subscriptions, tested through the REST API against PostgreSQL.
 */
@SpringBootTest
@AutoConfigureMockMvc
class UC004ManageSubscriptionsApiTest {

    private static final String ORDERS = "orders.v1.OrderPlaced";
    private static final String PAYMENTS = "payments.v1.PaymentTaken";
    private static final String SMALL_REPLY = "orders.v1.SmallReply";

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

    @BeforeEach
    void setUp() {
        OutboxTestAccess.emptyOutbox();
        registerType(ORDERS, null, null);
        registerType(PAYMENTS, null, null);
        // A message type whose reply size limit is smaller than its message size limit (BR-010).
        registerType(SMALL_REPLY, 100, 30);
    }

    // Main success scenario

    @Test
    @UseCase(id = "UC-004", businessRules = {"BR-002", "BR-007"})
    void hands_over_the_matching_messages_oldest_first_and_records_pending_deliveries() {
        PublishedMessage first = publisher.publish(new OutboxEvent(ORDERS, "{\"n\":1}", "c-1",
                List.of(new org.infosmid.outbox.OutboxProperty("b", "2"), new org.infosmid.outbox.OutboxProperty("a", "1"))));
        publisher.publish(PAYMENTS, "{\"n\":2}");
        PublishedMessage third = publisher.publish(ORDERS, "{\"n\":3}");

        MvcTestResult result = subscribe("shop", Map.of("messageTypes", List.of(ORDERS), "timeoutMs", 0));

        assertThat(result).hasStatusOk().hasContentType(MediaType.APPLICATION_JSON);
        assertThat(result).bodyJson().extractingPath("$[*].messageId").asArray()
                .containsExactly(first.messageId().toString(), third.messageId().toString());
        assertThat(result).bodyJson().extractingPath("$[0].messageType").asString().isEqualTo(ORDERS);
        assertThat(result).bodyJson().extractingPath("$[0].correlationId").asString().isEqualTo("c-1");
        assertThat(result).bodyJson().extractingPath("$[0].payload.n").asNumber().isEqualTo(1);
        assertThat(result).bodyJson().extractingPath("$[0].properties[*].name").asArray().containsExactly("b", "a");
        assertThat(result).bodyJson().extractingPath("$[0].receivedAt").asString()
                .isEqualTo(first.receivedAt().toString());
        assertThat(states("shop")).containsExactly("Pending", "Pending");
    }

    @Test
    @UseCase(id = "UC-004", businessRules = {"BR-002"})
    void hands_over_only_the_messages_with_the_correlation_id_when_one_is_given() {
        publisher.publish(new OutboxEvent(ORDERS, "{}", "order-1", List.of()));
        PublishedMessage match = publisher.publish(new OutboxEvent(PAYMENTS, "{}", "order-2", List.of()));
        publisher.publish(new OutboxEvent(ORDERS, "{}", "order-3", List.of()));

        MvcTestResult result = subscribe("auditor", Map.of("correlationId", "order-2", "timeoutMs", 0));

        assertThat(result).bodyJson().extractingPath("$[*].messageId").asArray()
                .containsExactly(match.messageId().toString());
    }

    // A1: Neither message type nor correlation id

    @Test
    @UseCase(id = "UC-004", scenario = "A1: Neither message type nor correlation id", businessRules = {"BR-002"})
    void refuses_a_subscription_without_message_type_and_correlation_id() {
        MvcTestResult result = subscribe("shop", Map.of("timeoutMs", 0));

        assertProblem(result, 400, "InvalidSubscriptionException");
        assertThat(result).bodyJson().extractingPath("$.errors").asArray()
                .contains("at least one message type is required without a correlation id");
        assertThat(count("outbox_subscriber")).isZero();
    }

    // A2: Unknown message type

    @Test
    @UseCase(id = "UC-004", scenario = "A2: Unknown message type")
    void refuses_a_subscription_that_names_an_unknown_message_type() {
        MvcTestResult result = subscribe("shop", Map.of("messageTypes", List.of(ORDERS, "orders.v1.Unknown"),
                "timeoutMs", 0));

        assertProblem(result, 400, "InvalidSubscriptionException");
        assertThat(result).bodyJson().extractingPath("$.errors[0]").asString().contains("orders.v1.Unknown");
        assertThat(count("outbox_subscriber")).isZero();
    }

    // A3: Subscriber subscribes again

    @Test
    @UseCase(id = "UC-004", scenario = "A3: Subscriber subscribes again", businessRules = {"BR-003", "BR-004"})
    void replaces_the_criteria_and_keeps_the_starting_point_and_the_deliveries() {
        publisher.publish(ORDERS, "{}");
        subscribe("shop", Map.of("messageTypes", List.of(ORDERS), "timeoutMs", 0, "messageAgeMs", 3_600_000));
        Instant startAt = startAt("shop");

        PublishedMessage payment = publisher.publish(PAYMENTS, "{}");
        MvcTestResult result = subscribe("shop", Map.of("messageTypes", List.of(PAYMENTS), "timeoutMs", 0,
                "messageAgeMs", 0, "autoAcknowledge", true));

        assertThat(result).bodyJson().extractingPath("$[*].messageId").asArray()
                .containsExactly(payment.messageId().toString());
        assertThat(startAt("shop")).isEqualTo(startAt);
        assertThat(jdbc.queryForObject("SELECT auto_acknowledge FROM outbox_subscriber WHERE name = 'shop'",
                Boolean.class)).isTrue();
        assertThat(states("shop")).containsExactlyInAnyOrder("Pending", "Complete");
    }

    // A4: Another call is already waiting

    @Test
    @UseCase(id = "UC-004", scenario = "A4: Another call is already waiting", businessRules = {"BR-005"})
    void refuses_a_second_call_while_another_call_of_the_subscriber_waits() throws Exception {
        subscribe("shop", Map.of("messageTypes", List.of(ORDERS), "timeoutMs", 0));
        CompletableFuture<MvcTestResult> waiting = CompletableFuture.supplyAsync(() ->
                subscribe("shop", Map.of("messageTypes", List.of(ORDERS), "timeoutMs", 2000)));
        Thread.sleep(500);

        MvcTestResult second = subscribe("shop", Map.of("messageTypes", List.of(PAYMENTS), "timeoutMs", 0));

        assertProblem(second, 409, "SubscriberBusyException");
        assertThat(jdbc.queryForList("""
                SELECT t.message_type FROM outbox_message_type_subscription x
                JOIN outbox_message_type t ON t.id = x.message_type_id
                JOIN outbox_subscriber s ON s.id = x.subscriber_id WHERE s.name = 'shop'
                """, String.class)).containsExactly(ORDERS);
        assertThat(waiting.get()).hasStatusOk();
    }

    @Test
    @UseCase(id = "UC-004", scenario = "A4: Another call is already waiting", businessRules = {"BR-005"})
    void accepts_a_call_when_the_reservation_of_a_stopped_call_has_expired() {
        subscribe("shop", Map.of("messageTypes", List.of(ORDERS), "timeoutMs", 0));
        jdbc.update("""
                UPDATE outbox_lease SET owner = 'stopped-call', lease_until = clock_timestamp() - interval '1 second'
                """);

        assertThat(subscribe("shop", Map.of("messageTypes", List.of(ORDERS), "timeoutMs", 0))).hasStatusOk();
    }

    // A5: No message is ready yet

    @Test
    @UseCase(id = "UC-004", scenario = "A5: No message is ready yet", businessRules = {"BR-006"})
    void waits_for_a_message_that_is_published_during_the_wait() {
        CompletableFuture.runAsync(() -> {
            sleep(300);
            publisher.publish(ORDERS, "{\"late\":true}");
        });
        long start = System.nanoTime();

        MvcTestResult result = subscribe("shop", Map.of("messageTypes", List.of(ORDERS), "timeoutMs", 5000));

        assertThat(result).bodyJson().extractingPath("$[0].payload.late").isEqualTo(true);
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(4));
    }

    // A6: Timeout reached

    @Test
    @UseCase(id = "UC-004", scenario = "A6: Timeout reached", businessRules = {"BR-006"})
    void hands_over_nothing_when_the_timeout_passes() {
        long start = System.nanoTime();

        MvcTestResult result = subscribe("shop", Map.of("messageTypes", List.of(ORDERS), "timeoutMs", 300));

        assertThat(result).hasStatusOk();
        assertThat(result).bodyJson().extractingPath("$").asArray().isEmpty();
        assertThat(Duration.ofNanos(System.nanoTime() - start)).isGreaterThanOrEqualTo(Duration.ofMillis(300));
        assertThat(jdbc.queryForObject("SELECT owner IS NULL FROM outbox_lease", Boolean.class)).isTrue();
    }

    // A7: Automatic acknowledgement

    @Test
    @UseCase(id = "UC-004", scenario = "A7: Automatic acknowledgement", businessRules = {"BR-011"})
    void records_the_deliveries_as_complete_when_the_reply_is_written() {
        publisher.publish(ORDERS, "{}");
        publisher.publish(ORDERS, "{}");

        subscribe("shop", Map.of("messageTypes", List.of(ORDERS), "timeoutMs", 0, "autoAcknowledge", true));

        assertThat(states("shop")).containsExactly("Complete", "Complete");
        assertThat(subscribe("shop", Map.of("messageTypes", List.of(ORDERS), "timeoutMs", 0)))
                .bodyJson().extractingPath("$").asArray().isEmpty();
    }

    // A8: Oldest ready message exceeds the reply size limit

    @Test
    @UseCase(id = "UC-004", scenario = "A8: Oldest ready message exceeds the reply size limit",
            businessRules = {"BR-010"})
    void hands_over_an_oldest_message_over_the_reply_size_limit_on_its_own() {
        PublishedMessage large = publisher.publish(SMALL_REPLY, "\"" + "x".repeat(40) + "\"");
        publisher.publish(SMALL_REPLY, "\"y\"");

        MvcTestResult result = subscribe("shop", Map.of("messageTypes", List.of(SMALL_REPLY), "timeoutMs", 0));

        assertThat(result).bodyJson().extractingPath("$[*].messageId").asArray()
                .containsExactly(large.messageId().toString());
        assertThat(states("shop")).containsExactly("Pending");
    }

    // Business rules

    @Test
    @UseCase(id = "UC-004", businessRules = {"BR-003"})
    void starts_a_new_subscription_at_the_current_time_less_the_message_age() {
        UUID old = insertMessage(ORDERS, Duration.ofMinutes(30));

        assertThat(subscribe("without-age", Map.of("messageTypes", List.of(ORDERS), "timeoutMs", 0,
                "messageAgeMs", 0)))
                .bodyJson().extractingPath("$").asArray().isEmpty();
        assertThat(subscribe("with-age", Map.of("messageTypes", List.of(ORDERS), "timeoutMs", 0,
                "messageAgeMs", 3_600_000))).bodyJson().extractingPath("$[*].messageId").asArray()
                .containsExactly(old.toString());
    }

    @Test
    @UseCase(id = "UC-004", businessRules = {"BR-007"})
    void holds_back_later_messages_of_a_type_whose_earlier_message_is_in_retry() {
        PublishedMessage first = publisher.publish(ORDERS, "{}");
        publisher.publish(ORDERS, "{}");
        PublishedMessage payment = publisher.publish(PAYMENTS, "{}");
        subscribe("shop", Map.of("messageTypes", List.of(ORDERS, PAYMENTS), "timeoutMs", 0, "maxMessages", 1));
        jdbc.update("""
                UPDATE outbox_delivery SET state = 'Retry', retries = 1, error = 'failed',
                    retry_at = clock_timestamp() + interval '1 hour' WHERE message_id = ?
                """, first.messageId());

        MvcTestResult result = subscribe("shop", Map.of("messageTypes", List.of(ORDERS, PAYMENTS), "timeoutMs", 0));

        assertThat(result).bodyJson().extractingPath("$[*].messageId").asArray()
                .containsExactly(payment.messageId().toString());
    }

    @Test
    @UseCase(id = "UC-004", businessRules = {"BR-008"})
    void hands_over_a_message_again_while_its_delivery_is_pending() {
        PublishedMessage message = publisher.publish(ORDERS, "{}");
        subscribe("shop", Map.of("messageTypes", List.of(ORDERS), "timeoutMs", 0));

        assertThat(subscribe("shop", Map.of("messageTypes", List.of(ORDERS), "timeoutMs", 0)))
                .bodyJson().extractingPath("$[*].messageId").asArray().containsExactly(message.messageId().toString());
        assertThat(states("shop")).containsExactly("Pending");
    }

    @Test
    @UseCase(id = "UC-004", businessRules = {"BR-009"})
    void hands_over_at_most_the_maximum_number_of_messages() {
        for (int i = 0; i < 3; i++) {
            publisher.publish(ORDERS, "{}");
        }

        assertThat(subscribe("two", Map.of("messageTypes", List.of(ORDERS), "timeoutMs", 0, "maxMessages", 2)))
                .bodyJson().extractingPath("$").asArray().hasSize(2);
        assertThat(subscribe("all", Map.of("messageTypes", List.of(ORDERS), "timeoutMs", 0, "maxMessages", 0)))
                .bodyJson().extractingPath("$").asArray().hasSize(3);
    }

    @Test
    @UseCase(id = "UC-004", businessRules = {"BR-009"})
    void ends_the_reply_before_the_first_message_that_would_exceed_the_reply_size_limit() {
        // Each payload "\"xxxxxxxxxx\"" is 12 bytes; the reply size limit of the type is 30 bytes.
        for (int i = 0; i < 3; i++) {
            publisher.publish(SMALL_REPLY, "\"" + "x".repeat(10) + "\"");
        }

        assertThat(subscribe("shop", Map.of("messageTypes", List.of(SMALL_REPLY), "timeoutMs", 0)))
                .bodyJson().extractingPath("$").asArray().hasSize(2);
    }

    // Helpers

    /**
     * A subscribe call. A call without a message age gets 1 minute, so that a new subscription starts before the
     * messages the test published (BR-003).
     */
    private MvcTestResult subscribe(String subscriber, Map<String, ?> given) {
        Map<String, Object> body = new java.util.HashMap<>(given);
        body.putIfAbsent("messageAgeMs", 60_000);
        return mvc.post().uri("/outbox/subscribers/" + subscriber + "/messages")
                .contentType(MediaType.APPLICATION_JSON).content(JsonMapper.builder().build().writeValueAsString(body))
                .exchange();
    }

    private static void assertProblem(MvcTestResult result, int status, String exception) {
        assertThat(result).hasStatus(status).hasContentType(MediaType.APPLICATION_PROBLEM_JSON);
        assertThat(result).bodyJson().extractingPath("$.type").asString().isEqualTo("urn:problem:" + exception);
    }

    private void registerType(String name, Integer messageSizeLimit, Integer replySizeLimit) {
        jdbc.update("""
                INSERT INTO outbox_message_type (message_type, owner, delivery_channel, destination_type,
                    retention_days, message_size_limit_bytes, reply_size_limit_bytes)
                VALUES (?, 'shop', 'orders', 'internal:topic', 7, ?, ?)
                """, name, messageSizeLimit, replySizeLimit);
    }

    private UUID insertMessage(String type, Duration age) {
        UUID id = UUID.randomUUID();
        jdbc.update("""
                INSERT INTO outbox_message (id, message_type_id, correlation_id, payload, size_bytes, created_at)
                SELECT ?, id, ?, '{}', 2, clock_timestamp() - ? * interval '1 millisecond'
                FROM outbox_message_type WHERE message_type = ?
                """, id, id.toString(), age.toMillis(), type);
        return id;
    }

    private List<String> states(String subscriber) {
        return jdbc.queryForList("""
                SELECT d.state FROM outbox_delivery d JOIN outbox_subscriber s ON s.id = d.subscriber_id
                JOIN outbox_message m ON m.id = d.message_id WHERE s.name = ? ORDER BY m.created_at
                """, String.class, subscriber);
    }

    private Instant startAt(String subscriber) {
        return jdbc.queryForObject("SELECT start_at FROM outbox_subscriber WHERE name = ?", Timestamp.class,
                subscriber).toInstant();
    }

    private int count(String table) {
        return jdbc.queryForObject("SELECT count(*) FROM " + table, Integer.class);
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
