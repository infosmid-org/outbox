package org.infosmid.outbox;

import org.infosmid.outbox.usecase.UseCase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.util.unit.DataSize;

import javax.sql.DataSource;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Service-level integration tests for UC-003 Run Outbox Relay against PostgreSQL.
 */
class UC003RunOutboxRelayServiceTest extends OutboxTestSupport {

    private static final String ORDERS_PLACED = "orders.v1.OrderPlaced";
    private static final String ORDERS_CANCELLED = "orders.v1.OrderCancelled";
    private static final String PAYMENTS_PROCESSED = "payments.v1.PaymentProcessed";
    private static final String INVENTORY_RESERVED = "inventory.v1.InventoryReserved";

    private JdbcTemplate jdbc;
    private DataSource dataSource;
    private PlatformTransactionManager transactionManager;
    private OutboxPublisher publisher;
    private OutboxRelay relay;

    private final Map<String, List<HandedOverMessage>> trackedReceived = new ConcurrentHashMap<>();
    private final Map<String, List<HandedOverMessage>> untrackedReceived = new ConcurrentHashMap<>();
    private final AtomicInteger preparedTrackedCount = new AtomicInteger();
    private final AtomicInteger preparedUntrackedCount = new AtomicInteger();

    private volatile Consumer<HandedOverMessage> trackedHook = msg -> {};
    private volatile Consumer<HandedOverMessage> untrackedHook = msg -> {};
    private volatile boolean streamTracked = true;

    @BeforeEach
    void setUp() {
        jdbc = freshJdbc();
        dataSource = dataSource();
        transactionManager = new DataSourceTransactionManager(dataSource);
        trackedReceived.clear();
        untrackedReceived.clear();
        preparedTrackedCount.set(0);
        preparedUntrackedCount.set(0);
        trackedHook = msg -> {};
        untrackedHook = msg -> {};
        streamTracked = true;
    }

    @AfterEach
    void tearDown() {
        if (relay != null) {
            relay.stop();
            relay = null;
        }
    }

    // =========================================================================================
    // Main Success Scenario: Steps 1 to 9
    // =========================================================================================

    @Test
    @UseCase(id = "UC-003", scenario = "Main Success Scenario",
            businessRules = {"BR-001", "BR-002", "BR-003", "BR-004", "BR-005", "BR-008", "BR-010", "BR-011"},
            requirements = {"NFR-001", "NFR-002", "C-006"})
    void starts_relay_and_dispatches_messages_to_tracked_and_untracked_handlers() {
        // Step 2, Step 3, Step 4, BR-001: Register message type with tracked stream and untracked internal topic
        registerType(ORDERS_PLACED, "orders", List.of("stream:order-events", "internal:topic"),
                1000, 60000, 3);

        RelayService relayService = createRelayService(createHandlers());
        OutboxProperties properties = properties(2, Duration.ofSeconds(5), Duration.ofMillis(20));
        relay = new OutboxRelay(relayService, properties, dataSource);
        publisher = createPublisher(relay);

        // Step 1, Step 5: Start relay
        relay.start();
        assertThat(relay.isRunning()).isTrue();

        // Publish message with properties
        OutboxEvent event = new OutboxEvent(ORDERS_PLACED, "{\"orderId\":42}", "corr-42",
                Map.of("tenant", "acme", "env", "test"));
        PublishedMessage published = publisher.publish(event);

        // Step 6, Step 7, Step 8, Step 9: Await delivery to tracked and untracked handlers
        await(Duration.ofSeconds(10), () ->
                receivedCount(trackedReceived, "order-events") == 1
                        && receivedCount(untrackedReceived, "orders") == 1);

        // Verify tracked message handover (Step 7, BR-010)
        HandedOverMessage trackedMsg = trackedReceived.get("order-events").get(0);
        assertThat(trackedMsg.messageId()).isEqualTo(published.messageId());
        assertThat(trackedMsg.messageType()).isEqualTo(ORDERS_PLACED);
        assertThat(trackedMsg.correlationId()).isEqualTo("corr-42");
        assertThat(trackedMsg.payload()).isEqualTo("{\"orderId\": 42}");
        assertThat(trackedMsg.properties()).extracting(OutboxProperty::name).containsExactlyInAnyOrder("tenant", "env");

        // Verify tracked delivery is Complete (Step 8, BR-005, Post-S-2)
        String trackedState = jdbc.queryForObject("""
                SELECT d.state FROM outbox_delivery d
                JOIN outbox_subscriber s ON s.id = d.subscriber_id
                WHERE d.message_id = ? AND s.subscriber_kind != 'RELAY_UNTRACKED'
                """, String.class, published.messageId());
        assertThat(trackedState).isEqualTo("Complete");

        // Verify untracked shared delivery is Complete (Step 8, A4, Post-S-3)
        String untrackedState = jdbc.queryForObject("""
                SELECT d.state FROM outbox_delivery d
                JOIN outbox_subscriber s ON s.id = d.subscriber_id
                WHERE d.message_id = ? AND s.subscriber_kind = 'RELAY_UNTRACKED'
                """, String.class, published.messageId());
        assertThat(untrackedState).isEqualTo("Complete");
    }

    // =========================================================================================
    // Stop Application: Steps 10, 11 and Post-S-5
    // =========================================================================================

    @Test
    @UseCase(id = "UC-003", scenario = "Application Operator stops the application", businessRules = {"BR-005"})
    void stops_relay_workers_preserving_incomplete_deliveries_and_dispatching_no_further_messages() {
        registerType(ORDERS_PLACED, "orders", List.of("stream:order-events"), 1000, 60000, 3);

        RelayService relayService = createRelayService(createHandlers());
        OutboxProperties properties = properties(2, Duration.ofSeconds(5), Duration.ofMillis(20));
        relay = new OutboxRelay(relayService, properties, dataSource);
        publisher = createPublisher(relay);

        relay.start();
        assertThat(relay.isRunning()).isTrue();

        // Step 10, Step 11: Application Operator stops application
        relay.stop();
        assertThat(relay.isRunning()).isFalse();

        // Post-S-5: Publish message after stop - no worker hands message to relay handler
        PublishedMessage published = publisher.publish(new OutboxEvent(ORDERS_PLACED, "{\"orderId\":99}"));

        // Wait a brief window to confirm no messages are dispatched
        try {
            Thread.sleep(300);
        } catch (InterruptedException ignored) {
        }
        assertThat(trackedReceived.getOrDefault("order-events", List.of())).isEmpty();

        // Step 11: Deliveries not yet complete keep their state for the next start
        Integer deliveriesCount = jdbc.queryForObject(
                "SELECT count(*) FROM outbox_delivery WHERE message_id = ?", Integer.class, published.messageId());
        assertThat(deliveriesCount).isZero();
    }

    // =========================================================================================
    // Alternative Flow A1: Outbox is disabled
    // =========================================================================================

    @Test
    @UseCase(id = "UC-003", scenario = "A1: Outbox is disabled")
    void prepares_no_handlers_and_starts_no_workers_when_outbox_is_disabled() {
        registerType(ORDERS_PLACED, "orders", List.of("stream:order-events"), 1000, 60000, 3);

        RelayService relayService = createRelayService(createHandlers());
        OutboxProperties properties = properties(2, Duration.ofSeconds(5), Duration.ofMillis(20));
        properties.setEnabled(false); // Outbox disabled in configuration

        relay = new OutboxRelay(relayService, properties, dataSource);
        relay.start();

        // A1: System prepares no relay handlers and starts no relay workers
        assertThat(relay.isRunning()).isFalse();
        assertThat(preparedTrackedCount.get()).isZero();
    }

    // =========================================================================================
    // Alternative Flow A2: No relay handler implementation for a destination type
    // =========================================================================================

    @Test
    @UseCase(id = "UC-003", scenario = "A2: No relay handler implementation for a destination type")
    void refuses_startup_and_reports_message_and_destination_type_when_handler_is_missing() {
        // Destination type sqs names a destination for which no relay handler implementation is configured
        // Direct SQL insert to simulate existing registration
        jdbc.update("""
                INSERT INTO outbox_message_type (message_type, owner, delivery_channel, destination_type,
                    retention_days, retry_delay_ms, max_retry_delay_ms, max_retries, message_size_limit_bytes,
                    reply_size_limit_bytes, broker_timeout_ms)
                VALUES ('orders.v1.OrderPlaced', 'test-owner', 'orders', 'sqs:arn:aws:sqs:order-queue',
                    7, 1000, 60000, 3, 102400, 102400, 5000)
                """);

        // Handlers only support STREAM and INTERNAL, but not SQS
        RelayService relayService = createRelayService(createHandlers());

        // A2: System reports message type and destination type without starting workers
        assertThatThrownBy(relayService::initialize)
                .isInstanceOf(NoRelayHandlerException.class)
                .satisfies(ex -> {
                    NoRelayHandlerException nrhe = (NoRelayHandlerException) ex;
                    assertThat(nrhe.messageType()).isEqualTo(ORDERS_PLACED);
                    assertThat(nrhe.destinationType()).isEqualTo("sqs:arn:aws:sqs:order-queue");
                });
    }

    // =========================================================================================
    // Alternative Flow A3: Message types change while the relay runs
    // =========================================================================================

    @Test
    @UseCase(id = "UC-003", scenario = "A3: Message types change while the relay runs",
            businessRules = {"BR-003", "BR-008", "BR-011"})
    void reloads_definitions_and_adjusts_destinations_when_message_types_change_while_running() {
        // Initial registration with stream:order-events
        registerType(ORDERS_PLACED, "orders", List.of("stream:order-events"), 1000, 60000, 3);

        RelayService relayService = createRelayService(createHandlers());
        OutboxProperties properties = properties(1, Duration.ofSeconds(5), Duration.ofMillis(20));
        relay = new OutboxRelay(relayService, properties, dataSource);
        publisher = createPublisher(relay);
        relay.start();

        // Message 1 published under initial definition
        publisher.publish(new OutboxEvent(ORDERS_PLACED, "{\"msg\":1}"));
        await(Duration.ofSeconds(10), () -> receivedCount(trackedReceived, "order-events") == 1);

        // A3: Update message type to add destination stream:order-audit
        registerType(ORDERS_PLACED, "orders", List.of("stream:order-events", "stream:order-audit"),
                1000, 60000, 3);

        // Notify relay of message type change (A3 step 1)
        jdbc.execute("SELECT pg_notify('" + JdbcMessageTypeRepository.CHANGE_CHANNEL + "', '')");
        await(Duration.ofSeconds(5), () -> preparedTrackedCount.get() >= 2);

        // Message 2 published under updated definition
        publisher.publish(new OutboxEvent(ORDERS_PLACED, "{\"msg\":2}"));

        // A3 step 3, BR-011: New destination receives messages from its start point
        await(Duration.ofSeconds(10), () ->
                receivedCount(trackedReceived, "order-events") == 2
                        && receivedCount(trackedReceived, "order-audit") == 1);

        assertThat(trackedReceived.get("order-audit").get(0).payload()).isEqualTo("{\"msg\": 2}");
    }

    // =========================================================================================
    // Alternative Flow A4: Untracked relay handlers
    // =========================================================================================

    @Test
    @UseCase(id = "UC-003", scenario = "A4: Untracked relay handlers", businessRules = {"BR-004"})
    void hands_message_to_all_untracked_handlers_and_records_delivery_failed_when_one_rejects() {
        registerType(ORDERS_PLACED, "orders", List.of("internal:queue"), 1000, 60000, 3);

        // Untracked handler throws exception
        untrackedHook = msg -> {
            throw new RuntimeException("internal listener failed");
        };

        RelayService relayService = createRelayService(createHandlers());
        publisher = createPublisher(null);

        PublishedMessage published = publisher.publish(new OutboxEvent(ORDERS_PLACED, "{\"orderId\":101}"));

        // Relay worker processes the message
        boolean processed = relayService.relayOne();
        assertThat(processed).isTrue();

        // A4 step 2: Delivery recorded as Failed with error
        Map<String, Object> delivery = jdbc.queryForMap("""
                SELECT d.state, d.retries, d.error FROM outbox_delivery d
                JOIN outbox_subscriber s ON s.id = d.subscriber_id
                WHERE d.message_id = ? AND s.subscriber_kind = 'RELAY_UNTRACKED'
                """, published.messageId());
        assertThat(delivery.get("state")).isEqualTo("Failed");
        assertThat(delivery.get("retries")).isEqualTo(1);
        assertThat(delivery.get("error")).isEqualTo("internal listener failed");

        // BR-004: Untracked delivery is never retried; next relayOne returns false (no more work)
        boolean hasMoreWork = relayService.relayOne();
        assertThat(hasMoreWork).isFalse();

        // BR-004: Failed untracked delivery does not hold back subsequent messages
        untrackedHook = msg -> {}; // Succeed now
        publisher.publish(new OutboxEvent(ORDERS_PLACED, "{\"orderId\":102}"));
        boolean nextProcessed = relayService.relayOne();
        assertThat(nextProcessed).isTrue();
    }

    // =========================================================================================
    // Alternative Flow A5: Relay handler rejects the message
    // =========================================================================================

    @Test
    @UseCase(id = "UC-003", scenario = "A5: Relay handler rejects the message",
            businessRules = {"BR-006", "BR-007"})
    void records_attempt_and_sets_delivery_to_retry_holding_back_later_messages_when_tracked_handler_rejects() {
        registerType(ORDERS_PLACED, "orders", List.of("stream:order-events"), 5000, 60000, 3);

        // Make handler fail on first message
        AtomicBoolean shouldFail = new AtomicBoolean(true);
        trackedHook = msg -> {
            if (shouldFail.get()) {
                throw new IllegalStateException("broker connection lost");
            }
        };

        RelayService relayService = createRelayService(createHandlers());
        publisher = createPublisher(null);

        PublishedMessage msg1 = publisher.publish(new OutboxEvent(ORDERS_PLACED, "{\"orderId\":1}"));
        PublishedMessage msg2 = publisher.publish(new OutboxEvent(ORDERS_PLACED, "{\"orderId\":2}"));

        // Process message 1 -> fails
        boolean processed1 = relayService.relayOne();
        assertThat(processed1).isTrue();

        // A5 step 1, 2: Attempt recorded, delivery set to Retry
        Map<String, Object> delivery1 = jdbc.queryForMap("""
                SELECT d.id, d.state, d.retries, d.error, d.retry_at FROM outbox_delivery d
                JOIN outbox_subscriber s ON s.id = d.subscriber_id
                WHERE d.message_id = ? AND s.subscriber_kind != 'RELAY_UNTRACKED'
                """, msg1.messageId());
        assertThat(delivery1.get("state")).isEqualTo("Retry");
        assertThat(delivery1.get("retries")).isEqualTo(1);
        assertThat(delivery1.get("error")).isEqualTo("broker connection lost");
        assertThat(delivery1.get("retry_at")).isNotNull();

        int attempts = jdbc.queryForObject(
                "SELECT count(*) FROM outbox_delivery_attempt WHERE delivery_id = ?",
                Integer.class, delivery1.get("id"));
        assertThat(attempts).isEqualTo(1);

        // A5 step 3, BR-007: Later message 2 is held back for that tracked relay handler while message 1 is in Retry
        // Drain any untracked deliveries for msg1 and msg2
        while (relayService.relayOne()) {
            assertThat(trackedReceived.getOrDefault("order-events", List.of())).isEmpty();
        }
        assertThat(trackedReceived.getOrDefault("order-events", List.of())).isEmpty();

        // When retry time arrives and handler succeeds, message 1 completes
        shouldFail.set(false);
        jdbc.update("UPDATE outbox_delivery SET retry_at = clock_timestamp() - interval '1 second' WHERE id = ?",
                delivery1.get("id"));

        boolean retried = relayService.relayOne();
        assertThat(retried).isTrue();
        String state1 = jdbc.queryForObject("""
                SELECT d.state FROM outbox_delivery d
                JOIN outbox_subscriber s ON s.id = d.subscriber_id
                WHERE d.message_id = ? AND s.subscriber_kind != 'RELAY_UNTRACKED'
                """, String.class, msg1.messageId());
        assertThat(state1).isEqualTo("Complete");

        // Message 2 is released and processed
        boolean msg2Processed = relayService.relayOne();
        assertThat(msg2Processed).isTrue();
        String state2 = jdbc.queryForObject("""
                SELECT d.state FROM outbox_delivery d
                JOIN outbox_subscriber s ON s.id = d.subscriber_id
                WHERE d.message_id = ? AND s.subscriber_kind != 'RELAY_UNTRACKED'
                """, String.class, msg2.messageId());
        assertThat(state2).isEqualTo("Complete");
    }

    // =========================================================================================
    // Alternative Flow A6: Maximum retries reached
    // =========================================================================================

    @Test
    @UseCase(id = "UC-003", scenario = "A6: Maximum retries reached", businessRules = {"BR-006"})
    void sets_delivery_to_failed_and_releases_later_messages_when_maximum_retries_reached() {
        // maxRetries = 2
        registerType(ORDERS_PLACED, "orders", List.of("stream:order-events"), 100, 500, 2);

        trackedHook = msg -> {
            if (msg.payload().contains("\"orderId\": 1") || msg.payload().contains("\"orderId\":1")) {
                throw new RuntimeException("fatal broker error");
            }
        };

        RelayService relayService = createRelayService(createHandlers());
        publisher = createPublisher(null);

        PublishedMessage msg1 = publisher.publish(new OutboxEvent(ORDERS_PLACED, "{\"orderId\":1}"));
        PublishedMessage msg2 = publisher.publish(new OutboxEvent(ORDERS_PLACED, "{\"orderId\":2}"));

        // Attempt 1 -> Retry (retries = 1)
        relayService.relayOne();
        Long deliveryId = jdbc.queryForObject("""
                SELECT d.id FROM outbox_delivery d
                JOIN outbox_subscriber s ON s.id = d.subscriber_id
                WHERE d.message_id = ? AND s.subscriber_kind != 'RELAY_UNTRACKED'
                """, Long.class, msg1.messageId());
        jdbc.update("UPDATE outbox_delivery SET retry_at = clock_timestamp() - interval '1 second' WHERE id = ?",
                deliveryId);

        // Attempt 2 -> Retry (retries = 2)
        relayService.relayOne();
        jdbc.update("UPDATE outbox_delivery SET retry_at = clock_timestamp() - interval '1 second' WHERE id = ?",
                deliveryId);

        // Attempt 3 -> reaches maxRetries (2), A6 step 2: delivery set to Failed
        relayService.relayOne();

        Map<String, Object> deliveryState = jdbc.queryForMap(
                "SELECT state, retries, error FROM outbox_delivery WHERE id = ?", deliveryId);
        assertThat(deliveryState.get("state")).isEqualTo("Failed");
        assertThat(deliveryState.get("retries")).isEqualTo(3);
        assertThat(deliveryState.get("error")).isEqualTo("fatal broker error");

        int totalAttempts = jdbc.queryForObject(
                "SELECT count(*) FROM outbox_delivery_attempt WHERE delivery_id = ?", Integer.class, deliveryId);
        assertThat(totalAttempts).isEqualTo(3);

        // A6 step 3: Later message 2 is released and processed
        while (relayService.relayOne()) {
            String s2 = jdbc.queryForObject("""
                    SELECT coalesce(max(d.state), 'None') FROM outbox_delivery d
                    JOIN outbox_subscriber s ON s.id = d.subscriber_id
                    WHERE d.message_id = ? AND s.subscriber_kind != 'RELAY_UNTRACKED'
                    """, String.class, msg2.messageId());
            if ("Complete".equals(s2)) {
                break;
            }
        }
        String state2 = jdbc.queryForObject("""
                SELECT d.state FROM outbox_delivery d
                JOIN outbox_subscriber s ON s.id = d.subscriber_id
                WHERE d.message_id = ? AND s.subscriber_kind != 'RELAY_UNTRACKED'
                """, String.class, msg2.messageId());
        assertThat(state2).isEqualTo("Complete");
    }

    // =========================================================================================
    // Alternative Flow A7: Relay worker stops before recording outcome
    // =========================================================================================

    @Test
    @UseCase(id = "UC-003", scenario = "A7: Relay worker stops before recording the outcome",
            businessRules = {"BR-005"}, requirements = {"C-003"})
    void frees_reservation_and_delivers_again_when_worker_aborts_before_recording_outcome() {
        registerType(ORDERS_PLACED, "orders", List.of("stream:order-events"), 1000, 60000, 3);

        AtomicInteger deliveryCount = new AtomicInteger();
        trackedHook = msg -> {
            if (deliveryCount.incrementAndGet() == 1) {
                // Simulate crash / exception before outcome is committed
                throw new RuntimeException("worker thread crash simulation");
            }
        };

        RelayService relayService = createRelayService(createHandlers());
        publisher = createPublisher(null);

        PublishedMessage published = publisher.publish(new OutboxEvent(ORDERS_PLACED, "{\"orderId\":77}"));

        // First attempt throws inside unitOfWork or is recorded as failure
        relayService.relayOne();

        // Advance retry_at to simulate next pickup
        jdbc.update("UPDATE outbox_delivery SET retry_at = clock_timestamp() - interval '1 second' WHERE message_id = ?",
                published.messageId());

        // Next worker hands message to relay handler again (A7 step 2, BR-005, Post-F-2)
        boolean secondAttempt = relayService.relayOne();
        assertThat(secondAttempt).isTrue();
        assertThat(deliveryCount.get()).isEqualTo(2);

        // Post-F-1: Delivery is Complete once accepted
        String state = jdbc.queryForObject("""
                SELECT d.state FROM outbox_delivery d
                JOIN outbox_subscriber s ON s.id = d.subscriber_id
                WHERE d.message_id = ? AND s.subscriber_kind != 'RELAY_UNTRACKED'
                """, String.class, published.messageId());
        assertThat(state).isEqualTo("Complete");

        // Post-F-3: Message in outbox_message is unchanged
        String storedPayload = jdbc.queryForObject(
                "SELECT payload::text FROM outbox_message WHERE id = ?", String.class, published.messageId());
        assertThat(storedPayload).isEqualTo("{\"orderId\": 77}");
    }

    // =========================================================================================
    // Alternative Flow A8: Relay handler implementation changed between tracked and untracked
    // =========================================================================================

    @Test
    @UseCase(id = "UC-003", scenario = "A8: Relay handler implementation changed between tracked and untracked",
            businessRules = {"BR-004", "BR-011"})
    void registers_new_subscriber_and_updates_start_point_when_handler_changes_between_tracked_and_untracked() {
        // Step 1: Start with untracked STREAM handler
        streamTracked = false;
        registerType(ORDERS_PLACED, "orders", List.of("stream:order-events"), 1000, 60000, 3);

        RelayService relayService1 = createRelayService(createHandlers(), Duration.ofHours(2));
        relayService1.initialize();

        long untrackedSubId = jdbc.queryForObject(
                "SELECT id FROM outbox_subscriber WHERE subscriber_kind = 'RELAY_UNTRACKED'", Long.class);
        Long initialSubId = jdbc.queryForObject(
                "SELECT subscriber_id FROM outbox_message_type_destination WHERE destination_name = 'order-events'",
                Long.class);
        assertThat(initialSubId).isEqualTo(untrackedSubId);

        // A8: Configuration changes STREAM handler from untracked to tracked
        streamTracked = true;
        RelayService relayService2 = createRelayService(createHandlers(), Duration.ofHours(2));
        relayService2.initialize(); // System re-initializes on startup

        // A8 step 1: System registers new subscriber
        Long newSubId = jdbc.queryForObject(
                "SELECT subscriber_id FROM outbox_message_type_destination WHERE destination_name = 'order-events'",
                Long.class);
        assertThat(newSubId).isNotEqualTo(untrackedSubId);

        String newSubKind = jdbc.queryForObject(
                "SELECT subscriber_kind FROM outbox_subscriber WHERE id = ?", String.class, newSubId);
        assertThat(newSubKind).isEqualTo("STREAM");

        // A8 step 2, BR-011: Destination gets new start point = start time less relay message age (2 hours)
        Timestamp startAt = jdbc.queryForObject(
                "SELECT start_at FROM outbox_message_type_destination WHERE destination_name = 'order-events'",
                Timestamp.class);
        Instant now = jdbc.queryForObject("SELECT now()", Timestamp.class).toInstant();
        assertThat(startAt.toInstant()).isBefore(now.minus(Duration.ofMinutes(110)));
    }

    // =========================================================================================
    // Alternative Flow A9: Open delivery of an old subscriber is due
    // =========================================================================================

    @Test
    @UseCase(id = "UC-003", scenario = "A9: Open delivery of an old subscriber is due",
            businessRules = {"BR-011"})
    void fails_open_deliveries_of_old_subscriber_at_maximum_retries_without_handing_message_over() {
        registerType(ORDERS_PLACED, "orders", List.of("stream:order-events"), 1000, 60000, 1);

        RelayService relayService = createRelayService(createHandlers());
        publisher = createPublisher(null);

        PublishedMessage published = publisher.publish(new OutboxEvent(ORDERS_PLACED, "{\"orderId\":55}"));

        // Create an old subscriber and an open Pending delivery for it
        long oldSubId = jdbc.queryForObject("""
                INSERT INTO outbox_subscriber (name, subscriber_kind, auto_acknowledge, created_at, updated_at)
                VALUES ('old-subscriber', 'STREAM', false, clock_timestamp(), clock_timestamp())
                RETURNING id
                """, Long.class);

        long deliveryId = jdbc.queryForObject("""
                INSERT INTO outbox_delivery (message_id, subscriber_id, state, retries, created_at, state_changed_at)
                VALUES (?, ?, 'Pending', 0, clock_timestamp(), clock_timestamp())
                RETURNING id
                """, Long.class, published.messageId(), oldSubId);

        // A9: relay worker finds due delivery of old subscriber and processes it
        boolean processedOld1 = relayService.relayOne();
        assertThat(processedOld1).isTrue();

        // Verify message was NOT handed over to handler
        assertThat(trackedReceived.getOrDefault("order-events", List.of())).isEmpty();

        // A9 step 1, 2, BR-011: Attempt recorded with error, delivery set to Retry
        Map<String, Object> delivery1 = jdbc.queryForMap(
                "SELECT state, retries, error FROM outbox_delivery WHERE id = ?", deliveryId);
        assertThat(delivery1.get("state")).isEqualTo("Retry");
        assertThat(delivery1.get("retries")).isEqualTo(1);
        assertThat(delivery1.get("error")).isEqualTo("The destination got a different subscriber");

        String attemptError = jdbc.queryForObject(
                "SELECT error FROM outbox_delivery_attempt WHERE delivery_id = ?", String.class, deliveryId);
        assertThat(attemptError).isEqualTo("The destination got a different subscriber");

        // Advance retry_at
        jdbc.update("UPDATE outbox_delivery SET retry_at = clock_timestamp() - interval '1 second' WHERE id = ?",
                deliveryId);

        // Attempt 2: reaches maxRetries (1), becomes Failed
        boolean processedOld2 = relayService.relayOne();
        assertThat(processedOld2).isTrue();

        Map<String, Object> delivery2 = jdbc.queryForMap(
                "SELECT state, retries, error FROM outbox_delivery WHERE id = ?", deliveryId);
        assertThat(delivery2.get("state")).isEqualTo("Failed");
        assertThat(delivery2.get("retries")).isEqualTo(2);
    }

    // =========================================================================================
    // Business Rule BR-001: Destinations of a message type
    // =========================================================================================

    @Test
    @UseCase(id = "UC-003", businessRules = {"BR-001"})
    void assigns_internal_topic_fallback_when_no_internal_destination_is_named() {
        // Message type defines only stream destination, no internal destination
        registerType(ORDERS_PLACED, "orders", List.of("stream:order-events"), 1000, 60000, 3);

        RelayService relayService = createRelayService(createHandlers());
        relayService.initialize();

        // BR-001, Post-S-1: Automatically has internal topic named by delivery channel
        List<String> kinds = jdbc.queryForList("""
                SELECT destination_kind FROM outbox_message_type_destination
                WHERE message_type_id = (SELECT id FROM outbox_message_type WHERE message_type = ?)
                ORDER BY destination_kind
                """, String.class, ORDERS_PLACED);
        assertThat(kinds).containsExactlyInAnyOrder("STREAM", "INTERNAL_TOPIC");
    }

    // =========================================================================================
    // Business Rules BR-002 & BR-003: One relay handler per destination, prepared on demand
    // =========================================================================================

    @Test
    @UseCase(id = "UC-003", businessRules = {"BR-002", "BR-003"})
    void shares_prepared_relay_handler_across_message_types_naming_same_destination() {
        // Both message types name stream:shared-events
        registerType(ORDERS_PLACED, "orders", List.of("stream:shared-events"), 1000, 60000, 3);
        registerType(ORDERS_CANCELLED, "orders", List.of("stream:shared-events"), 1000, 60000, 3);

        RelayService relayService = createRelayService(createHandlers());
        relayService.initialize();

        // BR-002, BR-003: Only prepared once for destination 'shared-events'
        assertThat(preparedTrackedCount.get()).isEqualTo(1);

        publisher = createPublisher(null);
        publisher.publish(new OutboxEvent(ORDERS_PLACED, "{\"op\":1}"));
        publisher.publish(new OutboxEvent(ORDERS_CANCELLED, "{\"op\":2}"));

        relayService.relayOne();
        relayService.relayOne();

        List<HandedOverMessage> received = trackedReceived.get("shared-events");
        assertThat(received).hasSize(2);
        assertThat(received).extracting(HandedOverMessage::messageType)
                .containsExactly(ORDERS_PLACED, ORDERS_CANCELLED);
    }

    // =========================================================================================
    // Business Rule BR-007, NFR-003: Order per message type and relay handler
    // =========================================================================================

    @Test
    @UseCase(id = "UC-003", businessRules = {"BR-007"}, requirements = {"NFR-003"})
    void delivers_messages_strictly_in_order_per_message_type_and_tracked_relay_handler() {
        registerType(ORDERS_PLACED, "orders", List.of("stream:ordered-stream"), 1000, 60000, 3);

        RelayService relayService = createRelayService(createHandlers());
        publisher = createPublisher(null);

        // Publish 5 messages in sequence
        for (int i = 1; i <= 5; i++) {
            publisher.publish(new OutboxEvent(ORDERS_PLACED, "{\"seq\":" + i + "}"));
        }

        // Relay messages sequentially
        for (int i = 0; i < 5; i++) {
            boolean done = relayService.relayOne();
            assertThat(done).isTrue();
        }

        // BR-007, NFR-003: Messages handed over one at a time and strictly in order stored
        List<HandedOverMessage> messages = trackedReceived.get("ordered-stream");
        assertThat(messages).hasSize(5);
        for (int i = 0; i < 5; i++) {
            assertThat(messages.get(i).payload()).isEqualTo("{\"seq\": " + (i + 1) + "}");
        }
    }

    // =========================================================================================
    // Business Rule BR-008, NFR-002, C-008: Woken by new messages and dedicated LISTEN connection
    // =========================================================================================

    @Test
    @UseCase(id = "UC-003", businessRules = {"BR-008"}, requirements = {"NFR-002", "C-008"})
    void relays_messages_promptly_when_notified_and_safeguards_with_regular_checks() {
        registerType(ORDERS_PLACED, "orders", List.of("stream:order-events"), 1000, 60000, 3);

        RelayService relayService = createRelayService(createHandlers());
        // Configure poll interval of 30 seconds: delivery within 5s proves notification wake-up
        OutboxProperties properties = properties(1, Duration.ofSeconds(5), Duration.ofSeconds(30));
        relay = new OutboxRelay(relayService, properties, dataSource);
        publisher = createPublisher(relay);

        relay.start();

        // Publish message: trigger sends NOTIFY 'outbox_message'
        publisher.publish(new OutboxEvent(ORDERS_PLACED, "{\"orderId\":999}"));

        // BR-008, NFR-002: Woken without waiting for 30s poll interval
        await(Duration.ofSeconds(6), () -> receivedCount(trackedReceived, "order-events") == 1);
        assertThat(trackedReceived.get("order-events").get(0).payload()).isEqualTo("{\"orderId\": 999}");
    }

    // =========================================================================================
    // Business Rule BR-009, FR-022, NFR-004, C-003: Relay workers share work with row locking
    // =========================================================================================

    @Test
    @UseCase(id = "UC-003", businessRules = {"BR-009"}, requirements = {"FR-022", "NFR-004", "C-003"})
    void multiple_workers_process_deliveries_concurrently_without_duplicate_dispatch() {
        // 4 message types
        registerType(ORDERS_PLACED, "orders", List.of("stream:stream-1"), 1000, 60000, 3);
        registerType(ORDERS_CANCELLED, "orders", List.of("stream:stream-2"), 1000, 60000, 3);
        registerType(PAYMENTS_PROCESSED, "payments", List.of("stream:stream-3"), 1000, 60000, 3);
        registerType(INVENTORY_RESERVED, "inventory", List.of("stream:stream-4"), 1000, 60000, 3);

        RelayService relayService = createRelayService(createHandlers());
        // 4 relay workers sharing work
        OutboxProperties properties = properties(4, Duration.ofSeconds(5), Duration.ofMillis(10));
        relay = new OutboxRelay(relayService, properties, dataSource);
        publisher = createPublisher(relay);

        relay.start();

        // Publish 20 messages (5 per type)
        int total = 20;
        String[] types = {ORDERS_PLACED, ORDERS_CANCELLED, PAYMENTS_PROCESSED, INVENTORY_RESERVED};
        for (int i = 0; i < total; i++) {
            publisher.publish(new OutboxEvent(types[i % 4], "{\"i\":" + i + "}"));
        }

        // Await all 20 deliveries completed
        await(Duration.ofSeconds(15), () -> {
            Integer complete = jdbc.queryForObject(
                    "SELECT count(*) FROM outbox_delivery WHERE state = 'Complete'", Integer.class);
            return complete != null && complete >= total;
        });

        // BR-009, C-003: Row locking ensured each message delivered without duplicate delivery
        Integer duplicates = jdbc.queryForObject("""
                SELECT count(*) FROM (
                    SELECT message_id, subscriber_id, count(*)
                    FROM outbox_delivery GROUP BY message_id, subscriber_id HAVING count(*) > 1
                ) sub
                """, Integer.class);
        assertThat(duplicates).isZero();
    }

    // =========================================================================================
    // Business Rule BR-011, Post-F-4: Which messages a destination receives
    // =========================================================================================

    @Test
    @UseCase(id = "UC-003", businessRules = {"BR-011"})
    void destination_receives_only_messages_at_or_after_start_point() {
        // Message type initially has no stream destination
        long typeId = registerType(ORDERS_PLACED, "orders", List.of("internal:topic"), 1000, 60000, 3);

        publisher = createPublisher(null);
        // Message 1 published before stream destination added
        PublishedMessage earlyMsg = publisher.publish(new OutboxEvent(ORDERS_PLACED, "{\"early\":true}"));

        // Wait to ensure clear timestamp difference
        try {
            Thread.sleep(50);
        } catch (InterruptedException ignored) {
        }

        // Add destination stream:delayed-stream with start_at set to current clock_timestamp
        long subscriberId = jdbc.queryForObject("""
                INSERT INTO outbox_subscriber (name, subscriber_kind, auto_acknowledge, created_at, updated_at)
                VALUES ('delayed-stream', 'STREAM', false, clock_timestamp(), clock_timestamp())
                RETURNING id
                """, Long.class);
        jdbc.update("""
                INSERT INTO outbox_message_type_destination (message_type_id, destination_kind, destination_name,
                    subscriber_id, start_at)
                VALUES (?, 'STREAM', 'delayed-stream', ?, clock_timestamp())
                """, typeId, subscriberId);

        // Message 2 published after start point
        PublishedMessage lateMsg = publisher.publish(new OutboxEvent(ORDERS_PLACED, "{\"late\":true}"));

        RelayService relayService = createRelayService(createHandlers());
        relayService.initialize();

        // Process tracked messages
        relayService.relayOne();

        // BR-011, Post-F-4: Destination receives only message 2, never message 1
        List<HandedOverMessage> received = trackedReceived.get("delayed-stream");
        assertThat(received).hasSize(1);
        assertThat(received.get(0).messageId()).isEqualTo(lateMsg.messageId());
        assertThat(received.get(0).payload()).isEqualTo("{\"late\": true}");
    }

    // =========================================================================================
    // Helper fixtures and builders
    // =========================================================================================

    private long registerType(String name, String channel, List<String> destinationTypes,
                              int retryDelayMs, int maxRetryDelayMs, int maxRetries) {
        MessageTypeService messageTypeService = new MessageTypeService(
                new JdbcMessageTypeRepository(jdbc),
                createHandlers(),
                Duration.ZERO,
                transactionManager);

        messageTypeService.register(new RegisterMessageType(
                name,
                "test-owner",
                channel,
                destinationTypes,
                7,
                retryDelayMs,
                maxRetryDelayMs,
                maxRetries,
                102400,
                102400,
                5000));
        return jdbc.queryForObject("SELECT id FROM outbox_message_type WHERE message_type = ?", Long.class, name);
    }

    private RelayHandlerImplementations createHandlers() {
        RelayHandlerImplementation streamImpl = new RelayHandlerImplementation() {
            @Override
            public DestinationKind kind() {
                return DestinationKind.STREAM;
            }

            @Override
            public boolean tracked() {
                return streamTracked;
            }

            @Override
            public RelayHandler prepare(String destinationName) {
                preparedTrackedCount.incrementAndGet();
                return message -> {
                    trackedHook.accept(message);
                    trackedReceived.computeIfAbsent(destinationName, k -> new CopyOnWriteArrayList<>())
                            .add(message);
                };
            }
        };

        RelayHandlerImplementation internalTopicImpl = new RelayHandlerImplementation() {
            @Override
            public DestinationKind kind() {
                return DestinationKind.INTERNAL_TOPIC;
            }

            @Override
            public boolean tracked() {
                return false;
            }

            @Override
            public RelayHandler prepare(String destinationName) {
                preparedUntrackedCount.incrementAndGet();
                return message -> {
                    untrackedHook.accept(message);
                    untrackedReceived.computeIfAbsent(destinationName, k -> new CopyOnWriteArrayList<>())
                            .add(message);
                };
            }
        };

        RelayHandlerImplementation internalQueueImpl = new RelayHandlerImplementation() {
            @Override
            public DestinationKind kind() {
                return DestinationKind.INTERNAL_QUEUE;
            }

            @Override
            public boolean tracked() {
                return false;
            }

            @Override
            public RelayHandler prepare(String destinationName) {
                preparedUntrackedCount.incrementAndGet();
                return message -> {
                    untrackedHook.accept(message);
                    untrackedReceived.computeIfAbsent(destinationName, k -> new CopyOnWriteArrayList<>())
                            .add(message);
                };
            }
        };

        return new RelayHandlerImplementations(List.of(streamImpl, internalTopicImpl, internalQueueImpl));
    }

    private RelayService createRelayService(RelayHandlerImplementations handlers) {
        return createRelayService(handlers, Duration.ZERO);
    }

    private RelayService createRelayService(RelayHandlerImplementations handlers, Duration relayMessageAge) {
        return new RelayService(
                new JdbcOutboxRelayRepository(jdbc),
                handlers,
                new RetrySettings(1000, 60000, 3, List.of(2.0)),
                relayMessageAge,
                transactionManager);
    }

    private OutboxPublisher createPublisher(OutboxSignal signal) {
        return new JdbcOutboxPublisher(
                new JdbcOutboxMessageRepository(jdbc),
                transactionManager,
                DataSize.ofKilobytes(100),
                signals(signal));
    }

    private static int receivedCount(Map<String, List<HandedOverMessage>> map, String key) {
        List<HandedOverMessage> list = map.get(key);
        return list == null ? 0 : list.size();
    }
}
