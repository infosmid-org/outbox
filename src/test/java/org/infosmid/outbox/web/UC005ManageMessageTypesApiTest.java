package org.infosmid.outbox.web;

import org.infosmid.outbox.DestinationKind;
import org.infosmid.outbox.EventRejectedException;
import org.infosmid.outbox.OutboxPublisher;
import org.infosmid.outbox.OutboxTestAccess;
import org.infosmid.outbox.RelayHandlerImplementation;
import org.infosmid.outbox.usecase.UseCase;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Bean;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.test.web.servlet.assertj.MvcTestResult;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;
import static java.time.temporal.ChronoUnit.SECONDS;

/**
 * UC-005 Manage Message Types, tested through the REST API against PostgreSQL.
 *
 * <p>The relay message age of the tests is 1 hour. The configuration offers a tracked relay handler implementation
 * for Spring Cloud Stream bindings, next to the built-in internal queue and topic.
 */
@SpringBootTest(properties = "outbox.relay-message-age=1h")
@AutoConfigureMockMvc
class UC005ManageMessageTypesApiTest {

    private static final String BASE = "/outbox/message-types/";

    /** Whether the test relay handler implementation for streams is tracked; a test can change it. */
    private static volatile boolean streamTracked = true;

    @TestConfiguration
    static class StreamHandler {

        @Bean
        RelayHandlerImplementation streamRelayHandler() {
            return new RelayHandlerImplementation() {
                @Override
                public DestinationKind kind() {
                    return DestinationKind.STREAM;
                }

                @Override
                public boolean tracked() {
                    return streamTracked;
                }
            };
        }
    }

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry registry) {
        // Creates the test schema and applies the changelog before the application context starts.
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
    private DataSource dataSource;

    @BeforeEach
    void cleanRegistry() {
        OutboxTestAccess.emptyOutbox();
        streamTracked = true;
    }

    // Main success scenario

    @Test
    @UseCase(id = "UC-005", businessRules = {"BR-001", "BR-003", "BR-008"})
    void registers_a_message_type_with_its_owner_and_destinations() {
        MvcTestResult result = register("orders.v1.OrderPlaced", Map.of("owner", "shop",
                "deliveryChannel", "orders", "destinationTypes", List.of("stream:order-events"),
                "retentionDays", 7, "retryDelayMs", 1000, "maxRetryDelayMs", 60000, "maxRetries", 5,
                "messageSizeLimitBytes", 2048, "replySizeLimitBytes", 4096, "brokerTimeoutMs", 3000));

        assertThat(result).hasStatusOk().hasContentType(MediaType.APPLICATION_JSON);
        assertThat(result).bodyJson().extractingPath("$.name").asString().isEqualTo("orders.v1.OrderPlaced");
        assertThat(result).bodyJson().extractingPath("$.owner").asString().isEqualTo("shop");
        assertThat(result).bodyJson().extractingPath("$.deliveryChannel").asString().isEqualTo("orders");
        assertThat(result).bodyJson().extractingPath("$.destinationTypes").asArray()
                .containsExactly("stream:order-events");
        assertThat(result).bodyJson().extractingPath("$.retentionDays").asNumber().isEqualTo(7);
        assertThat(result).bodyJson().extractingPath("$.retryDelayMs").asNumber().isEqualTo(1000);
        assertThat(result).bodyJson().extractingPath("$.maxRetryDelayMs").asNumber().isEqualTo(60000);
        assertThat(result).bodyJson().extractingPath("$.maxRetries").asNumber().isEqualTo(5);
        assertThat(result).bodyJson().extractingPath("$.messageSizeLimitBytes").asNumber().isEqualTo(2048);
        assertThat(result).bodyJson().extractingPath("$.replySizeLimitBytes").asNumber().isEqualTo(4096);
        assertThat(result).bodyJson().extractingPath("$.brokerTimeoutMs").asNumber().isEqualTo(3000);
        assertThat(result).bodyJson().extractingPath("$.active").isEqualTo(true);
        // UC-003 BR-001: a message type without an internal destination type also gets the internal topic
        assertThat(result).bodyJson().extractingPath("$.destinations[*].kind").asArray()
                .containsExactlyInAnyOrder("STREAM", "INTERNAL_TOPIC");
    }

    @Test
    @UseCase(id = "UC-005", businessRules = {"BR-008"})
    void starts_a_new_destination_at_the_registration_less_the_relay_message_age() {
        register("orders.v1.OrderPlaced", definition("shop", List.of("internal:queue")));

        Instant now = jdbc.queryForObject("SELECT now()", java.sql.Timestamp.class).toInstant();
        Instant startAt = jdbc.queryForObject(
                "SELECT start_at FROM outbox_message_type_destination", java.sql.Timestamp.class).toInstant();
        assertThat(startAt).isCloseTo(now.minusSeconds(3600), within(5, SECONDS));
    }

    @Test
    @UseCase(id = "UC-005", businessRules = {"BR-003"})
    void gives_tracked_relay_handlers_a_subscriber_each_and_untracked_ones_a_shared_subscriber() {
        register("orders.v1.OrderPlaced", definition("shop", List.of("stream", "internal:topic")));
        register("orders.v1.OrderShipped", definition("shop", List.of("stream:shipping")));

        assertThat(jdbc.queryForList("SELECT name || '/' || subscriber_kind FROM outbox_subscriber ORDER BY 1",
                String.class)).containsExactly("orders/STREAM", "outbox-relay/RELAY_UNTRACKED", "shipping/STREAM");
    }

    @Test
    @UseCase(id = "UC-005")
    void announces_the_change_within_the_outbox_on_the_notification_channel() throws Exception {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(true);
            try (Statement statement = connection.createStatement()) {
                statement.execute("LISTEN outbox_message_type");
            }
            PGConnection pg = connection.unwrap(PGConnection.class);
            pg.getNotifications();

            // Step 5: registration announces change
            register("orders.v1.OrderPlaced", definition("shop", List.of("internal:topic")));
            PGNotification[] notifications = pg.getNotifications(2000);
            assertThat(notifications).isNotNull().isNotEmpty();
            assertThat(notifications[0].getName()).isEqualTo("outbox_message_type");

            // A3 -> Step 5: update announces change
            register("orders.v1.OrderPlaced", definition("shop", "orders", List.of("internal:topic"), 14));
            notifications = pg.getNotifications(2000);
            assertThat(notifications).isNotNull().isNotEmpty();
            assertThat(notifications[0].getName()).isEqualTo("outbox_message_type");

            // A4 -> Step 5: deactivation announces change
            owner("orders.v1.OrderPlaced", "deactivate", "shop");
            notifications = pg.getNotifications(2000);
            assertThat(notifications).isNotNull().isNotEmpty();
            assertThat(notifications[0].getName()).isEqualTo("outbox_message_type");

            // A5 -> Step 5: reactivation announces change
            owner("orders.v1.OrderPlaced", "reactivate", "shop");
            notifications = pg.getNotifications(2000);
            assertThat(notifications).isNotNull().isNotEmpty();
            assertThat(notifications[0].getName()).isEqualTo("outbox_message_type");
        }
    }

    // A1: Invalid definition

    @Test
    @UseCase(id = "UC-005", scenario = "A1: Invalid definition", businessRules = {"BR-002", "BR-003", "BR-004"})
    void refuses_a_definition_without_its_required_values_and_names_every_rule_broken() {
        MvcTestResult result = register("orders.v1.Empty", Map.of());

        assertProblem(result, 400, "InvalidMessageTypeException");
        assertThat(result).bodyJson().extractingPath("$.errors").asArray().hasSize(4);
        assertThat(count("outbox_message_type")).isZero();
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A1: Invalid definition", businessRules = {"BR-002"})
    void accepts_a_name_of_128_characters_and_refuses_one_of_129() {
        String name128 = "a." + "n".repeat(126);
        assertThat(register(name128, definition("shop", List.of("internal:topic")))).hasStatusOk();

        assertProblem(register("b." + "n".repeat(127), definition("shop", List.of("internal:topic"))), 400,
                "InvalidMessageTypeException");
        assertThat(count("outbox_message_type")).isEqualTo(1);
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A1: Invalid definition", businessRules = {"BR-003"})
    void accepts_a_delivery_channel_of_255_characters_and_refuses_one_of_256() {
        assertThat(register("a.One", definition("shop", "c".repeat(255), List.of("internal:topic"), 7)))
                .hasStatusOk();

        assertProblem(register("a.Two", definition("shop", "c".repeat(256), List.of("internal:topic"), 7)), 400,
                "InvalidMessageTypeException");
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A1: Invalid definition", businessRules = {"BR-003"})
    void refuses_destination_types_of_no_valid_form() {
        for (String type : List.of("kafka:orders", "sns", "sqs:", "rabbitmq:exchange:x", "internal:queue:orders",
                "internal")) {
            assertProblem(register("a.Bad", definition("shop", List.of(type))), 400, "InvalidMessageTypeException");
        }
        assertThat(count("outbox_message_type")).isZero();
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A1: Invalid definition", businessRules = {"BR-003"})
    void refuses_a_destination_type_without_a_relay_handler_implementation() {
        MvcTestResult result = register("a.Bad", definition("shop", List.of("sns:arn:aws:sns:eu-west-1:1:orders")));

        assertProblem(result, 400, "InvalidMessageTypeException");
        assertThat(result).bodyJson().extractingPath("$.errors[0]").asString().contains("relay handler");
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A1: Invalid definition", businessRules = {"BR-003"})
    void refuses_more_than_one_internal_destination_type() {
        assertProblem(register("a.Bad", definition("shop", List.of("internal:queue", "internal:topic"))), 400,
                "InvalidMessageTypeException");
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A1: Invalid definition", businessRules = {"BR-003"})
    void refuses_a_destination_type_that_occurs_twice() {
        assertProblem(register("a.Bad", definition("shop", List.of("stream:x", "stream:x"))), 400,
                "InvalidMessageTypeException");
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A1: Invalid definition", businessRules = {"BR-003"})
    void refuses_destination_types_of_4001_characters_together() {
        // "stream:" (7) + 1993 = 2000 characters each, joined with "," = 4001 characters.
        String first = "stream:" + "a".repeat(1993);

        assertProblem(register("a.Two", definition("shop", List.of(first, "stream:" + "c".repeat(1993)))), 400,
                "InvalidMessageTypeException");
    }

    @Test
    @UseCase(id = "UC-005", businessRules = {"BR-003"})
    void accepts_destination_types_of_4000_characters_and_gives_long_names_a_short_subscriber_name() {
        // 2000 + "," + 1999 = 4000 characters. The two names have the same first 1992 characters.
        String common = "n".repeat(1992);
        String first = "stream:" + common + "a";
        String second = "stream:" + common.substring(1) + "b";

        assertThat(register("a.Long", definition("shop", List.of(first, second)))).hasStatusOk();

        List<String> names = jdbc.queryForList(
                "SELECT name FROM outbox_subscriber WHERE subscriber_kind = 'STREAM'", String.class);
        assertThat(names).hasSize(2).doesNotHaveDuplicates()
                .allSatisfy(name -> assertThat(name.length()).isLessThan(128));
    }

    @Test
    @UseCase(id = "UC-005", businessRules = {"BR-003"})
    void keeps_a_subscriber_name_of_128_characters_and_shortens_one_of_129() {
        String name128 = "s".repeat(128);
        String name129 = "s".repeat(129);

        register("a.One", definition("shop", List.of("stream:" + name128)));
        register("a.Two", definition("shop", List.of("stream:" + name129)));
        register("b.Three", definition("other", List.of("stream:" + name129)));

        List<String> names = jdbc.queryForList(
                "SELECT name FROM outbox_subscriber WHERE subscriber_kind = 'STREAM' ORDER BY length(name) DESC",
                String.class);
        // The same long effective name gets the same subscriber again.
        assertThat(names).hasSize(2);
        assertThat(names.get(0)).isEqualTo(name128);
        assertThat(names.get(1).length()).isLessThan(128);
    }

    @Test
    @UseCase(id = "UC-005", businessRules = {"BR-005"})
    void accepts_a_message_size_limit_larger_than_the_reply_size_limit() {
        MvcTestResult result = register("orders.v1.Big", Map.of("owner", "shop", "deliveryChannel", "orders",
                "destinationTypes", List.of("internal:topic"), "retentionDays", 7,
                "messageSizeLimitBytes", 8192, "replySizeLimitBytes", 4096));

        assertThat(result).hasStatusOk();
        assertThat(result).bodyJson().extractingPath("$.messageSizeLimitBytes").asNumber().isEqualTo(8192);
        assertThat(result).bodyJson().extractingPath("$.replySizeLimitBytes").asNumber().isEqualTo(4096);
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A1: Invalid definition", businessRules = {"BR-004"})
    void accepts_a_retention_period_of_1_day_and_refuses_0() {
        assertThat(register("a.One", definition("shop", "orders", List.of("internal:topic"), 1))).hasStatusOk();

        assertProblem(register("a.Two", definition("shop", "orders", List.of("internal:topic"), 0)), 400,
                "InvalidMessageTypeException");
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A1: Invalid definition", businessRules = {"BR-005"})
    void accepts_the_lowest_allowed_settings() {
        Map<String, Object> body = new java.util.HashMap<>(definition("shop", List.of("internal:topic")));
        body.putAll(Map.of("retryDelayMs", 1, "maxRetryDelayMs", 1, "maxRetries", 0, "messageSizeLimitBytes", 1,
                "replySizeLimitBytes", 1, "brokerTimeoutMs", 1));

        assertThat(register("a.One", body)).hasStatusOk();
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A1: Invalid definition", businessRules = {"BR-005"})
    void refuses_settings_below_their_minimum_and_names_each() {
        Map<String, Object> body = new java.util.HashMap<>(definition("shop", List.of("internal:topic")));
        body.putAll(Map.of("retryDelayMs", 0, "maxRetryDelayMs", 0, "maxRetries", -1, "messageSizeLimitBytes", 0,
                "replySizeLimitBytes", 0, "brokerTimeoutMs", 0));

        MvcTestResult result = register("a.Bad", body);

        assertProblem(result, 400, "InvalidMessageTypeException");
        assertThat(result).bodyJson().extractingPath("$.errors").asArray().hasSize(6);
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A1: Invalid definition", businessRules = {"BR-005"})
    void refuses_a_maximum_retry_delay_smaller_than_the_retry_delay() {
        Map<String, Object> body = new java.util.HashMap<>(definition("shop", List.of("internal:topic")));
        body.putAll(Map.of("retryDelayMs", 1000, "maxRetryDelayMs", 999));

        assertProblem(register("a.Bad", body), 400, "InvalidMessageTypeException");
    }

    // A2: Prefix of another owner

    @Test
    @UseCase(id = "UC-005", scenario = "A2: Prefix of another owner", businessRules = {"BR-007"})
    void refuses_a_prefix_that_overlaps_a_prefix_of_another_owner_and_names_the_prefix() {
        register("billing.v1.Invoice", definition("billing", List.of("internal:topic")));

        for (String name : List.of("billing.v1.Credit", "billing.Thing", "billing.v1.extra.Thing", "billing")) {
            MvcTestResult result = register(name, definition("shop", List.of("internal:topic")));
            assertProblem(result, 409, "MessageTypePrefixTakenException");
            assertThat(result).bodyJson().extractingPath("$.prefix").asString().isEqualTo("billing.v1.");
            assertThat(result).bodyJson().extractingPath("$.detail").asString().doesNotContain("Invoice");
        }
        assertThat(count("outbox_message_type")).isEqualTo(1);
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A2: Prefix of another owner", businessRules = {"BR-007"})
    void accepts_a_prefix_that_only_shares_leading_characters_with_a_prefix_of_another_owner() {
        register("billing.v1.Invoice", definition("billing", List.of("internal:topic")));

        assertThat(register("billing.v10.Invoice", definition("shop", List.of("internal:topic")))).hasStatusOk();
        assertThat(register("billingx.Invoice", definition("shop", List.of("internal:topic")))).hasStatusOk();
    }

    // A3: Message type already registered by the same owner

    @Test
    @UseCase(id = "UC-005", scenario = "A3: Message type already registered by the same owner",
            businessRules = {"BR-008"})
    void replaces_the_definition_keeps_named_destinations_and_deactivates_removed_ones() {
        register("orders.v1.OrderPlaced", definition("shop", List.of("stream:a", "stream:b")));
        Instant startOfA = startAt("a");

        MvcTestResult result = register("orders.v1.OrderPlaced",
                definition("shop", "orders-v2", List.of("stream:a", "internal:queue"), 30));

        assertThat(result).hasStatusOk();
        assertThat(result).bodyJson().extractingPath("$.deliveryChannel").asString().isEqualTo("orders-v2");
        assertThat(result).bodyJson().extractingPath("$.retentionDays").asNumber().isEqualTo(30);
        assertThat(result).bodyJson().extractingPath("$.destinations[*].kind").asArray()
                .containsExactlyInAnyOrder("STREAM", "INTERNAL_QUEUE");
        assertThat(startAt("a")).isEqualTo(startOfA);
        assertThat(jdbc.queryForObject("SELECT deactivated_at IS NOT NULL FROM outbox_message_type_destination "
                + "WHERE destination_name = 'b'", Boolean.class)).isTrue();
        assertThat(jdbc.queryForObject("SELECT deactivated_at IS NOT NULL FROM outbox_message_type_destination "
                + "WHERE destination_kind = 'INTERNAL_TOPIC'", Boolean.class)).isTrue();
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A3: Message type already registered by the same owner",
            businessRules = {"BR-008"})
    void gives_a_destination_named_again_a_new_start_point() throws InterruptedException {
        register("orders.v1.OrderPlaced", definition("shop", List.of("stream:a")));
        register("orders.v1.OrderPlaced", definition("shop", List.of("stream:b")));
        Instant firstStart = startAt("a");
        Thread.sleep(5);

        register("orders.v1.OrderPlaced", definition("shop", List.of("stream:a")));

        assertThat(startAt("a")).isAfter(firstStart);
        assertThat(jdbc.queryForObject("SELECT deactivated_at IS NULL FROM outbox_message_type_destination "
                + "WHERE destination_name = 'a'", Boolean.class)).isTrue();
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A3: Message type already registered by the same owner",
            businessRules = {"BR-005"})
    void replaces_the_retry_settings_size_limits_and_broker_timeout_with_the_new_definition() {
        register("orders.v1.OrderPlaced", Map.of("owner", "shop", "deliveryChannel", "orders",
                "destinationTypes", List.of("internal:topic"), "retentionDays", 7, "retryDelayMs", 1000,
                "maxRetryDelayMs", 60000, "maxRetries", 5, "messageSizeLimitBytes", 2048,
                "replySizeLimitBytes", 4096, "brokerTimeoutMs", 3000));

        // BR-005: a setting that the new definition does not give is the global one again.
        assertThat(register("orders.v1.OrderPlaced", definition("shop", List.of("internal:topic"))))
                .hasStatusOk();

        assertThat(jdbc.queryForMap("""
                SELECT retry_delay_ms, max_retry_delay_ms, max_retries, message_size_limit_bytes,
                    reply_size_limit_bytes, broker_timeout_ms
                FROM outbox_message_type
                """)).allSatisfy((column, value) -> assertThat(value).as(column).isNull());
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A3: Message type already registered by the same owner",
            businessRules = {"BR-009"})
    void applies_changed_retry_settings_from_the_next_retry_of_a_delivery() {
        register("orders.v1.OrderPlaced", retrySettings(1000));
        UUID message = handOver("orders.v1.OrderPlaced");

        register("orders.v1.OrderPlaced", retrySettings(5000));
        mvc.post().uri("/outbox/subscribers/consumer/outcomes").contentType(MediaType.APPLICATION_JSON)
                .content(json(List.of(Map.of("messageId", message.toString(), "outcome", "FAILURE",
                        "error", "busy"))))
                .exchange();

        assertThat(jdbc.queryForObject("""
                SELECT CAST(round(EXTRACT(EPOCH FROM (retry_at - state_changed_at)) * 1000) AS bigint)
                FROM outbox_delivery WHERE message_id = ?
                """, Long.class, message)).isEqualTo(5000L);
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A3: Message type already registered by the same owner",
            businessRules = {"BR-008"})
    void keeps_the_stored_messages_and_deliveries_when_a_destination_is_removed() {
        register("orders.v1.OrderPlaced", definition("shop", List.of("internal:topic")));
        handOver("orders.v1.OrderPlaced");

        assertThat(register("orders.v1.OrderPlaced", definition("shop", List.of("internal:queue"))))
                .hasStatusOk();

        assertThat(count("outbox_message")).isEqualTo(1);
        assertThat(count("outbox_delivery")).isEqualTo(1);
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A3: Message type already registered by the same owner",
            businessRules = {"BR-008"})
    void keeps_the_start_point_of_a_destination_that_keeps_its_subscriber_when_the_channel_changes()
            throws InterruptedException {
        register("orders.v1.OrderPlaced", definition("shop", "orders", List.of("internal:topic"), 7));
        Instant firstStart = startAtOfKind("INTERNAL_TOPIC");
        Long firstSubscriber = subscriberOfKind("INTERNAL_TOPIC");
        Thread.sleep(5);

        assertThat(register("orders.v1.OrderPlaced", definition("shop", "orders-v2", List.of("internal:topic"), 7)))
                .hasStatusOk();

        assertThat(subscriberOfKind("INTERNAL_TOPIC")).isEqualTo(firstSubscriber);
        assertThat(startAtOfKind("INTERNAL_TOPIC")).isEqualTo(firstStart);
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A3: Message type already registered by the same owner",
            businessRules = {"BR-008"})
    void gives_a_new_start_point_to_a_tracked_destination_without_a_name_when_the_channel_changes()
            throws InterruptedException {
        register("orders.v1.OrderPlaced", definition("shop", "orders", List.of("stream"), 7));
        Instant firstStart = startAtOfKind("STREAM");
        Long firstSubscriber = subscriberOfKind("STREAM");
        Thread.sleep(5);

        assertThat(register("orders.v1.OrderPlaced", definition("shop", "orders-v2", List.of("stream"), 7)))
                .hasStatusOk();

        assertThat(subscriberOfKind("STREAM")).isNotEqualTo(firstSubscriber);
        Instant now = jdbc.queryForObject("SELECT now()", java.sql.Timestamp.class).toInstant();
        assertThat(startAtOfKind("STREAM")).isAfter(firstStart).isCloseTo(now.minusSeconds(3600), within(5, SECONDS));
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A3: Message type already registered by the same owner",
            businessRules = {"BR-008"})
    void gives_a_new_start_point_to_a_destination_whose_relay_handler_changes_from_tracked_to_untracked()
            throws InterruptedException {
        register("orders.v1.OrderPlaced", definition("shop", List.of("stream:a")));
        Instant firstStart = startAt("a");
        Long firstSubscriber = subscriberOfKind("STREAM");
        Thread.sleep(5);

        streamTracked = false;
        assertThat(register("orders.v1.OrderPlaced", definition("shop", List.of("stream:a")))).hasStatusOk();

        assertThat(subscriberOfKind("STREAM")).isNotEqualTo(firstSubscriber);
        assertThat(startAt("a")).isAfter(firstStart);
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A3: Message type already registered by the same owner",
            businessRules = {"BR-008"})
    void gives_a_new_start_point_to_a_destination_whose_relay_handler_changes_from_untracked_to_tracked()
            throws InterruptedException {
        streamTracked = false;
        register("orders.v1.OrderPlaced", definition("shop", List.of("stream:a")));
        Instant firstStart = startAt("a");
        Thread.sleep(5);

        streamTracked = true;
        assertThat(register("orders.v1.OrderPlaced", definition("shop", List.of("stream:a")))).hasStatusOk();

        assertThat(jdbc.queryForObject("""
                SELECT s.name || '/' || s.subscriber_kind FROM outbox_message_type_destination d
                JOIN outbox_subscriber s ON s.id = d.subscriber_id WHERE d.destination_name = 'a'
                """, String.class)).isEqualTo("a/STREAM");
        assertThat(startAt("a")).isAfter(firstStart);
    }

    // A2: Prefix of another owner, for a name that another owner registered

    @Test
    @UseCase(id = "UC-005", scenario = "A2: Prefix of another owner", businessRules = {"BR-001", "BR-007"})
    void refuses_a_registration_of_a_message_type_that_another_owner_owns() {
        register("billing.v1.Invoice", definition("billing", "invoices", List.of("internal:topic"), 7));

        // BR-007: a name that another owner registered has an overlapping prefix
        assertProblem(register("billing.v1.Invoice", definition("shop", List.of("internal:topic"))), 409,
                "MessageTypePrefixTakenException");
        assertThat(jdbc.queryForObject("SELECT owner || '/' || delivery_channel FROM outbox_message_type",
                String.class)).isEqualTo("billing/invoices");
    }

    // A4, A5: Deactivation and reactivation

    @Test
    @UseCase(id = "UC-005", scenario = "A4: Message Type Owner deactivates a message type",
            businessRules = {"BR-006"})
    void deactivates_a_message_type_of_the_owner() {
        register("orders.v1.OrderPlaced", definition("shop", List.of("internal:topic")));

        MvcTestResult result = owner("orders.v1.OrderPlaced", "deactivate", "shop");

        assertThat(result).hasStatusOk();
        assertThat(result).bodyJson().extractingPath("$.active").isEqualTo(false);
        assertThat(result).bodyJson().extractingPath("$.deactivatedAt").isNotNull();
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A4: Message Type Owner deactivates a message type",
            businessRules = {"BR-006"})
    void keeps_the_stored_messages_and_deliveries_of_a_deactivated_message_type() {
        register("orders.v1.OrderPlaced", definition("shop", List.of("internal:topic")));
        handOver("orders.v1.OrderPlaced");

        assertThat(owner("orders.v1.OrderPlaced", "deactivate", "shop")).hasStatusOk();

        assertThat(count("outbox_message")).isEqualTo(1);
        assertThat(count("outbox_delivery")).isEqualTo(1);
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A4: Message Type Owner deactivates a message type",
            businessRules = {"BR-006"})
    void still_delivers_a_stored_message_of_a_deactivated_message_type() {
        register("orders.v1.OrderPlaced", definition("shop", List.of("internal:topic")));
        UUID message = publisher.publish("orders.v1.OrderPlaced", "{}").messageId();
        owner("orders.v1.OrderPlaced", "deactivate", "shop");

        MvcTestResult result = subscribe("orders.v1.OrderPlaced");

        assertThat(result).hasStatusOk();
        assertThat(result).bodyJson().extractingPath("$[*].messageId").asArray()
                .containsExactly(message.toString());
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A4: Message Type Owner deactivates a message type",
            businessRules = {"BR-006"})
    void refuses_new_messages_of_a_deactivated_message_type() {
        register("orders.v1.OrderPlaced", definition("shop", List.of("internal:topic")));
        owner("orders.v1.OrderPlaced", "deactivate", "shop");

        assertThatThrownBy(() -> publisher.publish("orders.v1.OrderPlaced", "{}"))
                .isInstanceOf(EventRejectedException.class)
                .hasMessageContaining("deactivated");
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A5: Message Type Owner reactivates a message type")
    void reactivates_a_message_type_with_its_current_definition() {
        register("orders.v1.OrderPlaced", definition("shop", "orders", List.of("internal:topic"), 9));
        owner("orders.v1.OrderPlaced", "deactivate", "shop");

        MvcTestResult result = owner("orders.v1.OrderPlaced", "reactivate", "shop");

        assertThat(result).hasStatusOk();
        assertThat(result).bodyJson().extractingPath("$.active").isEqualTo(true);
        assertThat(result).bodyJson().extractingPath("$.retentionDays").asNumber().isEqualTo(9);
    }

    // A6: Deactivation or reactivation of a message type the Message Type Owner does not own

    @Test
    @UseCase(id = "UC-005",
            scenario = "A6: Deactivation or reactivation of a message type the Message Type Owner does not own",
            businessRules = {"BR-001"})
    void refuses_a_deactivation_by_another_owner_and_changes_nothing() {
        register("orders.v1.OrderPlaced", definition("shop", List.of("internal:topic")));

        assertProblem(owner("orders.v1.OrderPlaced", "deactivate", "billing"), 404, "MessageTypeNotOwnedException");
        assertThat(jdbc.queryForObject("SELECT deactivated_at IS NULL FROM outbox_message_type", Boolean.class))
                .isTrue();
    }

    @Test
    @UseCase(id = "UC-005",
            scenario = "A6: Deactivation or reactivation of a message type the Message Type Owner does not own")
    void refuses_a_deactivation_or_reactivation_of_a_message_type_that_is_not_registered() {
        assertProblem(owner("orders.v1.Unknown", "deactivate", "shop"), 404, "MessageTypeNotOwnedException");
        assertProblem(owner("orders.v1.Unknown", "reactivate", "shop"), 404, "MessageTypeNotOwnedException");
    }

    @Test
    @UseCase(id = "UC-005",
            scenario = "A6: Deactivation or reactivation of a message type the Message Type Owner does not own",
            businessRules = {"BR-001"})
    void refuses_a_reactivation_by_another_owner() {
        register("orders.v1.OrderPlaced", definition("shop", List.of("internal:topic")));
        owner("orders.v1.OrderPlaced", "deactivate", "shop");

        assertProblem(owner("orders.v1.OrderPlaced", "reactivate", "billing"), 404, "MessageTypeNotOwnedException");
        assertThat(jdbc.queryForObject("SELECT deactivated_at IS NOT NULL FROM outbox_message_type", Boolean.class))
                .isTrue();
    }

    // A7: Message type is already in the requested state

    @Test
    @UseCase(id = "UC-005", scenario = "A7: Message type is already in the requested state",
            businessRules = {"BR-010"})
    void deactivating_a_deactivated_message_type_changes_nothing_and_keeps_first_deactivated_time()
            throws InterruptedException {
        register("orders.v1.OrderPlaced", definition("shop", List.of("internal:topic")));
        owner("orders.v1.OrderPlaced", "deactivate", "shop");
        Instant firstDeactivatedAt = jdbc.queryForObject(
                "SELECT deactivated_at FROM outbox_message_type WHERE message_type = 'orders.v1.OrderPlaced'",
                java.sql.Timestamp.class).toInstant();
        Thread.sleep(5);

        MvcTestResult second = owner("orders.v1.OrderPlaced", "deactivate", "shop");

        assertThat(second).hasStatusOk();
        assertThat(second).bodyJson().extractingPath("$.active").isEqualTo(false);
        Instant secondDeactivatedAt = jdbc.queryForObject(
                "SELECT deactivated_at FROM outbox_message_type WHERE message_type = 'orders.v1.OrderPlaced'",
                java.sql.Timestamp.class).toInstant();
        assertThat(secondDeactivatedAt).isEqualTo(firstDeactivatedAt);
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A7: Message type is already in the requested state",
            businessRules = {"BR-010"})
    void reactivating_an_active_message_type_changes_nothing() {
        register("orders.v1.OrderPlaced", definition("shop", "orders", List.of("internal:topic"), 7));

        MvcTestResult result = owner("orders.v1.OrderPlaced", "reactivate", "shop");

        assertThat(result).hasStatusOk();
        assertThat(result).bodyJson().extractingPath("$.active").isEqualTo(true);
        assertThat(result).bodyJson().extractingPath("$.deactivatedAt").isNull();
        assertThat(jdbc.queryForObject(
                "SELECT deactivated_at IS NULL FROM outbox_message_type WHERE message_type = 'orders.v1.OrderPlaced'",
                Boolean.class)).isTrue();
    }

    @Test
    @UseCase(id = "UC-005", scenario = "A7: Message type is already in the requested state",
            businessRules = {"BR-010"})
    void does_not_announce_change_when_message_type_is_already_in_requested_state() throws Exception {
        register("orders.v1.OrderPlaced", definition("shop", List.of("internal:topic")));
        owner("orders.v1.OrderPlaced", "deactivate", "shop");

        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(true);
            try (Statement statement = connection.createStatement()) {
                statement.execute("LISTEN outbox_message_type");
            }
            PGConnection pg = connection.unwrap(PGConnection.class);
            pg.getNotifications();

            owner("orders.v1.OrderPlaced", "deactivate", "shop");
            PGNotification[] notifications = pg.getNotifications(200);
            assertThat(notifications == null || notifications.length == 0).isTrue();
        }
    }

    // Helpers

    private MvcTestResult register(String name, Map<String, ?> body) {
        return mvc.put().uri(BASE + name).contentType(MediaType.APPLICATION_JSON).content(json(body)).exchange();
    }

    private MvcTestResult owner(String name, String action, String owner) {
        return mvc.post().uri(BASE + name + "/" + action).contentType(MediaType.APPLICATION_JSON)
                .content(json(Map.of("owner", owner))).exchange();
    }

    /** Publishes a message and hands it to the direct subscriber "consumer"; returns its message id. */
    private UUID handOver(String type) {
        UUID message = publisher.publish(type, "{}").messageId();
        subscribe(type);
        return message;
    }

    private MvcTestResult subscribe(String type) {
        return mvc.post().uri("/outbox/subscribers/consumer/messages").contentType(MediaType.APPLICATION_JSON)
                .content(json(Map.of("messageTypes", List.of(type), "timeoutMs", 0, "messageAgeMs", 60_000)))
                .exchange();
    }

    private static Map<String, Object> retrySettings(int retryDelayMs) {
        Map<String, Object> body = new HashMap<>(definition("shop", List.of("internal:topic")));
        body.put("retryDelayMs", retryDelayMs);
        body.put("maxRetryDelayMs", 60000);
        body.put("maxRetries", 5);
        return body;
    }

    private static Map<String, Object> definition(String owner, List<String> destinationTypes) {
        return definition(owner, "orders", destinationTypes, 7);
    }

    private static Map<String, Object> definition(String owner, String channel, List<String> destinationTypes,
            int retentionDays) {
        return Map.of("owner", owner, "deliveryChannel", channel, "destinationTypes", destinationTypes,
                "retentionDays", retentionDays);
    }

    private static void assertProblem(MvcTestResult result, int status, String exception) {
        assertThat(result).hasStatus(status).hasContentType(MediaType.APPLICATION_PROBLEM_JSON);
        assertThat(result).bodyJson().extractingPath("$.type").asString().isEqualTo("urn:problem:" + exception);
    }

    private Instant startAt(String destinationName) {
        return jdbc.queryForObject("SELECT start_at FROM outbox_message_type_destination WHERE destination_name = ?",
                java.sql.Timestamp.class, destinationName).toInstant();
    }

    private Instant startAtOfKind(String kind) {
        return jdbc.queryForObject("SELECT start_at FROM outbox_message_type_destination WHERE destination_kind = ?",
                java.sql.Timestamp.class, kind).toInstant();
    }

    private Long subscriberOfKind(String kind) {
        return jdbc.queryForObject(
                "SELECT subscriber_id FROM outbox_message_type_destination WHERE destination_kind = ?", Long.class,
                kind);
    }

    private int count(String table) {
        return jdbc.queryForObject("SELECT count(*) FROM " + table, Integer.class);
    }

    private static String json(Object body) {
        return tools.jackson.databind.json.JsonMapper.builder().build().writeValueAsString(body);
    }
}
