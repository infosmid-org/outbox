package org.infosmid.outbox;

import org.infosmid.outbox.EventRejectedException.Rejection;
import org.infosmid.outbox.usecase.UseCase;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.unit.DataSize;

import javax.sql.DataSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * UC-001 Publish Events, tested through {@link OutboxPublisher} against PostgreSQL.
 */
class UC001PublishEventsServiceTest extends OutboxTestSupport {

    private static final String ORDER_PLACED = "orders.v1.OrderPlaced";
    private static final String SMALL = "orders.v1.SmallEvent";
    private static final String RETIRED = "orders.v1.RetiredEvent";
    private static final int SMALL_LIMIT = 20;
    private static final long GLOBAL_LIMIT = 102_400;

    private JdbcTemplate jdbc;
    private TransactionTemplate unitOfWork;
    private final AtomicInteger announcements = new AtomicInteger();
    private OutboxPublisher publisher;

    @BeforeEach
    void setUp() {
        freshJdbc();
        // One DataSource for the test, the repository, and the transaction manager, so all join one unit of work.
        DataSource dataSource = dataSource();
        jdbc = new JdbcTemplate(dataSource);
        jdbc.execute("CREATE TABLE IF NOT EXISTS business_change (id integer PRIMARY KEY)");
        jdbc.execute("TRUNCATE TABLE business_change");
        registerMessageType(ORDER_PLACED, null, false);
        registerMessageType(SMALL, SMALL_LIMIT, false);
        registerMessageType(RETIRED, null, true);
        DataSourceTransactionManager transactionManager = new DataSourceTransactionManager(dataSource);
        unitOfWork = new TransactionTemplate(transactionManager);
        announcements.set(0);
        publisher = new JdbcOutboxPublisher(new JdbcOutboxMessageRepository(jdbc), transactionManager,
                new OutboxProperties().getMessageSizeLimit(), signals(announcements::incrementAndGet));
    }

    // Main success scenario

    @Test
    @UseCase(id = "UC-001", businessRules = {"BR-001", "BR-004", "BR-006", "BR-010"},
            requirements = {"C-004", "C-005"})
    void stores_the_event_as_a_message_in_the_unit_of_work_of_the_publishing_application() {
        PublishedMessage published = unitOfWork.execute(status -> {
            jdbc.update("INSERT INTO business_change (id) VALUES (1)");
            return publisher.publish(new OutboxEvent(ORDER_PLACED, "{\"orderId\":42}", "order-42",
                    List.of(new OutboxProperty("tenant", "acme"), new OutboxProperty("trace", "t-1"))));
        });

        assertThat(published.messageId().version()).isEqualTo(7);
        assertThat(published.correlationId()).isEqualTo("order-42");
        Map<String, Object> row = jdbc.queryForMap("""
                SELECT t.message_type, m.correlation_id, m.payload = CAST(? AS jsonb) AS same_payload, m.created_at
                FROM outbox_message m JOIN outbox_message_type t ON t.id = m.message_type_id
                WHERE m.id = ?
                """, "{\"orderId\":42}", published.messageId());
        assertThat(row.get("message_type")).isEqualTo(ORDER_PLACED);
        assertThat(row.get("correlation_id")).isEqualTo("order-42");
        assertThat(row.get("same_payload")).isEqualTo(true);
        assertThat(((java.sql.Timestamp) row.get("created_at")).toInstant()).isEqualTo(published.receivedAt());
        assertThat(count("business_change")).isEqualTo(1);
    }

    @Test
    @UseCase(id = "UC-001", businessRules = {"BR-007"})
    void stores_the_properties_of_a_message_in_the_order_given() {
        PublishedMessage published = publisher.publish(new OutboxEvent(ORDER_PLACED, "{}", null,
                List.of(new OutboxProperty("zeta", "1"), new OutboxProperty("alpha", "2"),
                        new OutboxProperty("mid", "3"))));

        assertThat(jdbc.queryForList(
                "SELECT name FROM outbox_message_property WHERE message_id = ? ORDER BY id", String.class,
                published.messageId())).containsExactly("zeta", "alpha", "mid");
    }

    @Test
    @UseCase(id = "UC-001", businessRules = {"BR-004", "BR-010", "BR-012"})
    void stores_a_collection_in_order_with_database_clock_timestamps_and_increasing_ids() {
        List<PublishedMessage> published = publisher.publishAll(List.of(
                new OutboxEvent(ORDER_PLACED, "\"first\""),
                new OutboxEvent(ORDER_PLACED, "\"second\""),
                new OutboxEvent(SMALL, "\"third\"")));

        assertThat(published).hasSize(3);
        assertThat(published.get(0).receivedAt()).isBefore(published.get(1).receivedAt());
        assertThat(published.get(1).receivedAt()).isBefore(published.get(2).receivedAt());
        assertThat(published.get(0).messageId()).isLessThan(published.get(1).messageId());
        assertThat(published.get(1).messageId()).isLessThan(published.get(2).messageId());
        assertThat(jdbc.queryForList("SELECT payload::text FROM outbox_message ORDER BY created_at, id",
                String.class)).containsExactly("\"first\"", "\"second\"", "\"third\"");
    }

    @Test
    @UseCase(id = "UC-001", businessRules = {"BR-006"})
    void uses_the_message_id_as_correlation_id_when_the_event_gives_none() {
        PublishedMessage published = publisher.publish(ORDER_PLACED, "{}");

        assertThat(published.correlationId()).isEqualTo(published.messageId().toString());
        assertThat(jdbc.queryForObject("SELECT correlation_id FROM outbox_message WHERE id = ?", String.class,
                published.messageId())).isEqualTo(published.messageId().toString());
    }

    @Test
    @UseCase(id = "UC-001", businessRules = {"BR-005"}, requirements = {"C-005"})
    void stores_a_payload_equal_in_meaning_to_the_published_one() {
        PublishedMessage published = publisher.publish(ORDER_PLACED, "{ \"b\" : [1, 2],   \"a\" : {\"c\": null} }");

        assertThat(jdbc.queryForObject("SELECT payload = CAST(? AS jsonb) FROM outbox_message WHERE id = ?",
                Boolean.class, "{\"a\":{\"c\":null},\"b\":[1,2]}", published.messageId())).isTrue();
    }

    @Test
    @UseCase(id = "UC-001", businessRules = {"BR-002"})
    void leaves_a_stored_message_and_its_properties_unchanged_when_more_events_are_published() {
        PublishedMessage first = publisher.publish(new OutboxEvent(ORDER_PLACED, "{\"n\":1}", "c-1",
                List.of(new OutboxProperty("tenant", "acme"))));
        String before = snapshot(first);

        publisher.publish(new OutboxEvent(ORDER_PLACED, "{\"n\":2}", "c-1",
                List.of(new OutboxProperty("tenant", "acme"))));
        publisher.publishAll(List.of(new OutboxEvent(SMALL, "1")));

        assertThat(snapshot(first)).isEqualTo(before);
    }

    private String snapshot(PublishedMessage message) {
        return jdbc.queryForObject("""
                SELECT m.message_type_id || '|' || m.correlation_id || '|' || m.payload::text || '|'
                    || m.size_bytes || '|' || m.created_at || '|'
                    || coalesce((SELECT string_agg(p.name || '=' || p.value, ',' ORDER BY p.id)
                                 FROM outbox_message_property p WHERE p.message_id = m.id), '')
                FROM outbox_message m WHERE m.id = ?
                """, String.class, message.messageId());
    }

    @Test
    @UseCase(id = "UC-001", businessRules = {"BR-008"})
    void creates_no_delivery_for_a_new_message() {
        publisher.publish(ORDER_PLACED, "{}");

        assertThat(count("outbox_delivery")).isZero();
    }

    @Test
    @UseCase(id = "UC-001", businessRules = {"BR-009"})
    void announces_new_messages_only_after_the_unit_of_work_commits() {
        int beforeCommit = unitOfWork.execute(status -> {
            publisher.publish(ORDER_PLACED, "{}");
            return announcements.get();
        });

        assertThat(beforeCommit).isZero();
        assertThat(announcements.get()).isEqualTo(1);
    }

    // Preconditions and postconditions

    @Test
    @UseCase(id = "UC-001", scenario = "Postcondition: messages are visible only after the commit",
            businessRules = {"BR-001", "BR-009"})
    void hides_the_messages_from_other_connections_until_the_unit_of_work_commits() {
        // A template on its own DataSource uses a second connection, outside the unit of work.
        JdbcTemplate otherConnection = new JdbcTemplate(dataSource());

        int visibleBeforeCommit = unitOfWork.execute(status -> {
            publisher.publish(ORDER_PLACED, "{}");
            return otherConnection.queryForObject("SELECT count(*) FROM outbox_message", Integer.class);
        });

        assertThat(visibleBeforeCommit).isZero();
        assertThat(otherConnection.queryForObject("SELECT count(*) FROM outbox_message", Integer.class))
                .isEqualTo(1);
    }

    @Test
    @UseCase(id = "UC-001", scenario = "Precondition: the outbox is enabled")
    void offers_the_publisher_when_the_outbox_is_enabled_by_default_and_not_when_it_is_disabled() {
        ApplicationContextRunner runner = new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(OutboxAutoConfiguration.class))
                .withBean(DataSource.class, OutboxTestSupport::dataSource)
                .withBean(JdbcTemplate.class, () -> new JdbcTemplate(dataSource()));

        runner.run(context -> {
            assertThat(context).hasSingleBean(OutboxPublisher.class);
            assertThat(context.getBean(OutboxPublisher.class).publish(ORDER_PLACED, "{}").messageId()).isNotNull();
        });
        runner.withPropertyValues("outbox.enabled=false")
                .run(context -> assertThat(context).doesNotHaveBean(OutboxPublisher.class));
    }

    // A1: Event is invalid

    @Test
    @UseCase(id = "UC-001", scenario = "A1: Event is invalid", businessRules = {"BR-012"})
    void refuses_an_event_without_message_type_or_payload() {
        EventRejectedException rejected = catchThrowableOfType(EventRejectedException.class,
                () -> publisher.publishAll(List.of(new OutboxEvent(null, "{}"), new OutboxEvent(ORDER_PLACED, null))));

        assertThat(rejected.getRejections()).extracting(Rejection::index).containsExactly(0, 1);
        assertThat(count("outbox_message")).isZero();
    }

    @Test
    @UseCase(id = "UC-001", scenario = "A1: Event is invalid", businessRules = {"BR-006"})
    void accepts_a_correlation_id_of_255_characters_and_refuses_one_of_256() {
        assertRejected(new OutboxEvent(ORDER_PLACED, "{}", "c".repeat(256), List.of()), 0, "correlation id");

        publisher.publish(new OutboxEvent(ORDER_PLACED, "{}", "c".repeat(255), List.of()));
        assertThat(count("outbox_message")).isEqualTo(1);
    }

    @Test
    @UseCase(id = "UC-001", scenario = "A1: Event is invalid", businessRules = {"BR-007"})
    void accepts_property_names_of_128_and_values_of_4000_characters() {
        String emoji = "😀";
        publisher.publish(new OutboxEvent(ORDER_PLACED, "{}", null,
                List.of(new OutboxProperty("n".repeat(128), "v".repeat(4000)),
                        new OutboxProperty(emoji.repeat(128), emoji.repeat(4000)))));

        assertThat(count("outbox_message_property")).isEqualTo(2);
    }

    @Test
    @UseCase(id = "UC-001", scenario = "A1: Event is invalid", businessRules = {"BR-007"})
    void refuses_a_property_name_of_129_characters() {
        assertRejected(new OutboxEvent(ORDER_PLACED, "{}", null, List.of(new OutboxProperty("n".repeat(129), "v"))),
                0, "name");
    }

    @Test
    @UseCase(id = "UC-001", scenario = "A1: Event is invalid", businessRules = {"BR-007"})
    void refuses_a_property_value_of_4001_characters() {
        assertRejected(new OutboxEvent(ORDER_PLACED, "{}", null, List.of(new OutboxProperty("n", "v".repeat(4001)))),
                0, "value");
    }

    @Test
    @UseCase(id = "UC-001", scenario = "A1: Event is invalid", businessRules = {"BR-007"})
    void refuses_a_property_without_name_or_value() {
        EventRejectedException rejected = catchThrowableOfType(EventRejectedException.class,
                () -> publisher.publish(new OutboxEvent(ORDER_PLACED, "{}", null,
                        List.of(new OutboxProperty(null, "v"), new OutboxProperty("n", null)))));

        assertThat(rejected.getRejections()).hasSize(2);
        assertThat(count("outbox_message")).isZero();
    }

    @Test
    @UseCase(id = "UC-001", scenario = "A1: Event is invalid", businessRules = {"BR-001", "BR-012"})
    void rolls_back_the_unit_of_work_with_its_business_change_when_an_event_is_invalid() {
        assertThatThrownBy(() -> unitOfWork.execute(status -> {
            jdbc.update("INSERT INTO business_change (id) VALUES (1)");
            return publisher.publishAll(List.of(new OutboxEvent(ORDER_PLACED, "{}"), new OutboxEvent(ORDER_PLACED, "")));
        })).isInstanceOf(EventRejectedException.class);

        assertThat(count("business_change")).isZero();
        assertThat(count("outbox_message")).isZero();
        assertThat(announcements.get()).isZero();
    }

    // A2: Message type is not registered

    @Test
    @UseCase(id = "UC-001", scenario = "A2: Message type is not registered", businessRules = {"BR-003", "BR-012"})
    void refuses_every_event_of_a_submission_when_one_names_an_unregistered_message_type() {
        EventRejectedException rejected = catchThrowableOfType(EventRejectedException.class,
                () -> publisher.publishAll(List.of(new OutboxEvent(ORDER_PLACED, "{}"),
                        new OutboxEvent("orders.v1.Unknown", "{}"))));

        assertThat(rejected.getRejections()).singleElement().satisfies(rejection -> {
            assertThat(rejection.index()).isEqualTo(1);
            assertThat(rejection.messageType()).isEqualTo("orders.v1.Unknown");
            assertThat(rejection.reason()).contains("not registered");
        });
        assertThat(count("outbox_message")).isZero();
    }

    @Test
    @UseCase(id = "UC-001", scenario = "A2: Message type is not registered", businessRules = {"BR-003", "BR-012"})
    void refuses_an_event_of_a_deactivated_message_type() {
        assertRejected(new OutboxEvent(RETIRED, "{}"), 0, "deactivated");
    }

    // A3: Payload is not valid JSON

    @Test
    @UseCase(id = "UC-001", scenario = "A3: Payload is not valid JSON", businessRules = {"BR-005"},
            requirements = {"C-005"})
    void refuses_a_payload_that_is_not_a_json_document() {
        assertRejected(new OutboxEvent(ORDER_PLACED, "{\"orderId\":"), 0, "JSON");
    }

    @Test
    @UseCase(id = "UC-001", scenario = "A3: Payload is not valid JSON", businessRules = {"BR-005"},
            requirements = {"C-005"})
    void refuses_a_payload_with_more_than_one_json_document() {
        assertRejected(new OutboxEvent(ORDER_PLACED, "{} {}"), 0, "JSON");
    }

    // A4: Property name repeated within a message

    @Test
    @UseCase(id = "UC-001", scenario = "A4: Property name repeated within a message", businessRules = {"BR-007"})
    void refuses_an_event_that_repeats_a_property_name() {
        assertRejected(new OutboxEvent(ORDER_PLACED, "{}", null,
                List.of(new OutboxProperty("tenant", "acme"), new OutboxProperty("tenant", "other"))), 0, "tenant");
    }

    @Test
    @UseCase(id = "UC-001", scenario = "A4: Property name repeated within a message", businessRules = {"BR-007"})
    void accepts_the_same_property_name_on_two_messages() {
        publisher.publishAll(List.of(new OutboxEvent(ORDER_PLACED, "{}", Map.of("tenant", "acme")),
                new OutboxEvent(ORDER_PLACED, "{}", Map.of("tenant", "other"))));

        assertThat(count("outbox_message_property")).isEqualTo(2);
    }

    // A5: Business change is rolled back

    @Test
    @UseCase(id = "UC-001", scenario = "A5: Business change is rolled back", businessRules = {"BR-001", "BR-009"})
    void discards_the_messages_and_announces_nothing_when_the_business_change_rolls_back() {
        assertThatThrownBy(() -> unitOfWork.execute(status -> {
            jdbc.update("INSERT INTO business_change (id) VALUES (1)");
            publisher.publish(ORDER_PLACED, "{}");
            throw new IllegalStateException("business failure after publish");
        })).isInstanceOf(IllegalStateException.class);

        assertThat(count("outbox_message")).isZero();
        assertThat(count("business_change")).isZero();
        assertThat(announcements.get()).isZero();
    }

    // A6: Publishing outside a unit of work

    @Test
    @UseCase(id = "UC-001", scenario = "A6: Publishing outside a unit of work", businessRules = {"BR-012"})
    void commits_the_submission_in_a_unit_of_work_of_its_own_and_announces_it() {
        List<PublishedMessage> published = publisher.publishAll(List.of(new OutboxEvent(ORDER_PLACED, "{}"),
                new OutboxEvent(ORDER_PLACED, "[]", Map.of("k", "v"))));

        assertThat(published).hasSize(2);
        assertThat(count("outbox_message")).isEqualTo(2);
        assertThat(count("outbox_message_property")).isEqualTo(1);
        assertThat(announcements.get()).isEqualTo(1);
    }

    @Test
    @UseCase(id = "UC-001", scenario = "A6: Publishing outside a unit of work", businessRules = {"BR-012"})
    void stores_nothing_outside_a_unit_of_work_when_one_event_is_refused() {
        assertThatThrownBy(() -> publisher.publishAll(List.of(new OutboxEvent(ORDER_PLACED, "{}"),
                new OutboxEvent(ORDER_PLACED, "not json")))).isInstanceOf(EventRejectedException.class);

        assertThat(count("outbox_message")).isZero();
        assertThat(announcements.get()).isZero();
    }

    // A7: Empty collection of events

    @Test
    @UseCase(id = "UC-001", scenario = "A7: Empty collection of events")
    void stores_and_announces_nothing_for_an_empty_collection() {
        assertThat(publisher.publishAll(List.of())).isEmpty();

        assertThat(count("outbox_message")).isZero();
        assertThat(announcements.get()).isZero();
    }

    // A8: Event exceeds the message size limit

    @Test
    @UseCase(id = "UC-001", scenario = "A8: Event exceeds the message size limit", businessRules = {"BR-011"})
    void accepts_an_event_at_the_message_size_limit_of_its_message_type() {
        // payload "\"" + 12 x + "\"" = 14 bytes, property "ab" + "cdef" = 6 bytes: 20 bytes
        publisher.publish(new OutboxEvent(SMALL, "\"" + "x".repeat(12) + "\"", Map.of("ab", "cdef")));

        assertThat(jdbc.queryForObject("SELECT size_bytes FROM outbox_message", Integer.class)).isEqualTo(SMALL_LIMIT);
    }

    @Test
    @UseCase(id = "UC-001", scenario = "A8: Event exceeds the message size limit", businessRules = {"BR-011", "BR-012"})
    void refuses_an_event_one_byte_over_the_message_size_limit_of_its_message_type() {
        assertRejected(new OutboxEvent(SMALL, "\"" + "x".repeat(13) + "\"", Map.of("ab", "cdef")), 0, "size limit");
    }

    @Test
    @UseCase(id = "UC-001", scenario = "A8: Event exceeds the message size limit", businessRules = {"BR-011"})
    void accepts_an_event_of_102400_bytes_under_the_global_message_size_limit() {
        assertThat(new OutboxProperties().getMessageSizeLimit()).isEqualTo(DataSize.ofBytes(GLOBAL_LIMIT));

        publisher.publish(ORDER_PLACED, jsonString((int) GLOBAL_LIMIT));

        assertThat(jdbc.queryForObject("SELECT size_bytes FROM outbox_message", Integer.class))
                .isEqualTo((int) GLOBAL_LIMIT);
    }

    @Test
    @UseCase(id = "UC-001", scenario = "A8: Event exceeds the message size limit", businessRules = {"BR-011"})
    void refuses_an_event_of_102401_bytes_under_the_global_message_size_limit() {
        assertRejected(new OutboxEvent(ORDER_PLACED, jsonString((int) GLOBAL_LIMIT + 1)), 0, "size limit");
    }

    @Test
    @UseCase(id = "UC-001", scenario = "A8: Event exceeds the message size limit", businessRules = {"BR-011"})
    void counts_the_size_in_uncompressed_bytes_of_payload_and_properties() {
        // "é" is 2 bytes: payload "\"é\"" = 4 bytes, property "é" + "é" = 4 bytes
        PublishedMessage published = publisher.publish(new OutboxEvent(ORDER_PLACED, "\"é\"", Map.of("é", "é")));

        assertThat(jdbc.queryForObject("SELECT size_bytes FROM outbox_message WHERE id = ?", Integer.class,
                published.messageId())).isEqualTo(8);
    }

    // Helpers

    private void assertRejected(OutboxEvent event, int index, String reasonPart) {
        EventRejectedException rejected = catchThrowableOfType(EventRejectedException.class,
                () -> publisher.publish(event));

        assertThat(rejected).as("the event is refused").isNotNull();
        List<Integer> indexes = new ArrayList<>();
        rejected.getRejections().forEach(rejection -> indexes.add(rejection.index()));
        assertThat(indexes).containsOnly(index);
        assertThat(rejected.getRejections()).anySatisfy(rejection ->
                assertThat(rejection.reason()).contains(reasonPart));
        assertThat(count("outbox_message")).as("no message is stored").isZero();
    }

    /** A JSON string document of exactly {@code bytes} bytes, the quotes included. */
    private static String jsonString(int bytes) {
        return "\"" + "x".repeat(bytes - 2) + "\"";
    }

    private void registerMessageType(String name, Integer sizeLimit, boolean deactivated) {
        jdbc.update("""
                INSERT INTO outbox_message_type (message_type, owner, delivery_channel, destination_type,
                    retention_days, message_size_limit_bytes, deactivated_at)
                VALUES (?, 'shop', 'orders', 'internal:topic', 7, ?, CASE WHEN ? THEN now() END)
                """, name, sizeLimit, deactivated);
    }

    private int count(String table) {
        Integer count = jdbc.queryForObject("SELECT count(*) FROM " + table, Integer.class);
        return count == null ? 0 : count;
    }
}
