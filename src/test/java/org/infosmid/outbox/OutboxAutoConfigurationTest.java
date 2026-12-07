package org.infosmid.outbox;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxAutoConfigurationTest extends OutboxTestSupport {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(OutboxAutoConfiguration.class))
            .withPropertyValues(
                    "outbox.poll-interval=20ms",
                    "outbox.schema.initialize=true",
                    "outbox.workers=1")
            .withBean(DataSource.class, OutboxTestSupport::dataSource)
            .withBean(JdbcTemplate.class, () -> new JdbcTemplate(dataSource()));

    @Test
    void createsPublisherAndStartsRelayWhenAHandlerExists() {
        freshJdbc();

        runner.withBean(OutboxHandler.class, () -> (queue, messages) -> { })
                .run(context -> {
                    assertThat(context).hasSingleBean(OutboxPublisher.class);
                    assertThat(context).hasSingleBean(OutboxLeaseRepository.class);
                    assertThat(context).hasSingleBean(OutboxRelay.class);
                    assertThat(context.getBean(OutboxRelay.class).isRunning()).isTrue();
                });
    }

    @Test
    void publishesWithoutStartingARelayWhenNoHandlerExists() {
        freshJdbc();

        runner.run(context -> {
            assertThat(context).hasSingleBean(OutboxPublisher.class);
            assertThat(context).doesNotHaveBean(OutboxRelay.class);
        });
    }

    @Test
    void backsOffWhenDisabled() {
        runner.withPropertyValues("outbox.enabled=false")
                .run(context -> {
                    assertThat(context).doesNotHaveBean(OutboxPublisher.class);
                    assertThat(context).doesNotHaveBean(OutboxRelay.class);
                });
    }

    @Test
    void initializerAppliesTheChangelogToAnEmptySchema() {
        String schema = "outbox_init_test";
        JdbcTemplate jdbc = emptySchema(schema);

        initializerRunner(schema).run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).hasSingleBean(OutboxAutoConfiguration.OutboxSchemaInitializer.class);
        });

        assertSchemaComplete(jdbc, schema);
        assertThat(jdbc.queryForList("SELECT id FROM databasechangelog ORDER BY orderexecuted", String.class))
                .containsExactly(
                        "001-create-outbox-message-table",
                        "001-create-outbox-message-pending-idx",
                        "001-create-outbox-message-published-idx",
                        "002-create-outbox-queue-lease-table",
                        "003-create-outbox-message-notify-function",
                        "003-create-outbox-message-notify-trigger",
                        "004-change-outbox-message-payload-to-jsonb",
                        "005-create-outbox-message-property-seq",
                        "005-create-outbox-message-property-table");
        assertThat(jdbc.queryForList("SELECT exectype FROM databasechangelog", String.class))
                .containsOnly("EXECUTED");

        // A second start finds every changeset applied and changes nothing.
        initializerRunner(schema).run(context -> assertThat(context).hasNotFailed());
        assertThat(jdbc.queryForObject("SELECT count(*) FROM databasechangelog", Integer.class)).isEqualTo(9);
    }

    @Test
    void initializerAdoptsTablesCreatedBeforeLiquibase() {
        String schema = "outbox_legacy_test";
        JdbcTemplate jdbc = emptySchema(schema);
        jdbc.execute("""
                CREATE TABLE outbox_message (
                    id uuid PRIMARY KEY, queue text NOT NULL, type text NOT NULL, payload text NOT NULL,
                    created_at timestamptz NOT NULL DEFAULT clock_timestamp(), published_at timestamptz,
                    attempts integer NOT NULL DEFAULT 0, last_error text)
                """);
        jdbc.execute("""
                CREATE TABLE outbox_queue_lease (
                    queue text PRIMARY KEY, owner text, epoch bigint NOT NULL DEFAULT 0,
                    lease_until timestamptz NOT NULL DEFAULT '-infinity',
                    updated_at timestamptz NOT NULL DEFAULT clock_timestamp())
                """);
        jdbc.update("INSERT INTO outbox_queue_lease (queue) VALUES ('kept')");
        jdbc.update("""
                INSERT INTO outbox_message (id, queue, type, payload)
                VALUES (gen_random_uuid(), 'kept', 't', '{"legacy": true}')
                """);

        initializerRunner(schema).run(context -> assertThat(context).hasNotFailed());

        assertSchemaComplete(jdbc, schema);
        assertThat(jdbc.queryForList("SELECT queue FROM outbox_queue_lease", String.class)).contains("kept");
        assertThat(jdbc.queryForObject(
                "SELECT payload ->> 'legacy' FROM outbox_message WHERE queue = 'kept'", String.class))
                .isEqualTo("true");
        assertThat(jdbc.queryForList(
                "SELECT exectype FROM databasechangelog WHERE id IN "
                        + "('001-create-outbox-message-table', '002-create-outbox-queue-lease-table')", String.class))
                .containsOnly("MARK_RAN");
    }

    @Test
    void doesNotInitializeTheSchemaByDefault() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(OutboxAutoConfiguration.class))
                .withBean(DataSource.class, OutboxTestSupport::dataSource)
                .withBean(JdbcTemplate.class, () -> new JdbcTemplate(dataSource()))
                .run(context -> assertThat(context)
                        .doesNotHaveBean(OutboxAutoConfiguration.OutboxSchemaInitializer.class));
    }

    private static ApplicationContextRunner initializerRunner(String schema) {
        return new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(OutboxAutoConfiguration.class))
                .withPropertyValues("outbox.schema.initialize=true")
                .withBean(DataSource.class, () -> dataSource(schema))
                .withBean(JdbcTemplate.class, () -> new JdbcTemplate(dataSource(schema)));
    }

    private static void assertSchemaComplete(JdbcTemplate jdbc, String schema) {
        assertThat(jdbc.queryForList(
                "SELECT indexname FROM pg_indexes WHERE schemaname = ? AND tablename = 'outbox_message'",
                String.class, schema))
                .contains("outbox_message_pending_idx", "outbox_message_published_idx");
        assertThat(jdbc.queryForObject(
                "SELECT data_type FROM information_schema.columns WHERE table_schema = ? "
                        + "AND table_name = 'outbox_message' AND column_name = 'payload'", String.class, schema))
                .isEqualTo("jsonb");
        assertThat(jdbc.queryForObject(
                "SELECT count(*) FROM information_schema.tables WHERE table_schema = ? "
                        + "AND table_name = 'outbox_message_property'", Integer.class, schema))
                .isEqualTo(1);
        assertThat(jdbc.queryForObject("""
                SELECT count(*) FROM information_schema.triggers
                WHERE trigger_schema = ? AND trigger_name = 'outbox_message_notify_trg'
                """, Integer.class, schema)).isEqualTo(1);
        jdbc.update("INSERT INTO outbox_message (id, queue, type, payload) VALUES (gen_random_uuid(), 'q', 't', '{}')");
        jdbc.update("INSERT INTO outbox_queue_lease (queue) VALUES ('q') ON CONFLICT DO NOTHING");
        assertThat(jdbc.queryForObject(
                "SELECT lease_until = '-infinity' FROM outbox_queue_lease WHERE queue = 'q'", Boolean.class))
                .isTrue();
    }
}
