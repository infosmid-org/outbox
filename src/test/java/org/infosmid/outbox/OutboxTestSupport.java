package org.infosmid.outbox;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.core.io.DefaultResourceLoader;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import javax.sql.DataSource;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.function.BooleanSupplier;

/**
 * Shared fixtures. The tests run against a real PostgreSQL instance because the entire design
 * is about PostgreSQL behaviour: row locks, lease expiry, clock semantics.
 *
 * <p>By default a PostgreSQL container is started with Testcontainers, once per JVM, and shared by
 * every test class. To run against an existing database instead, set {@code -Doutbox.test.url=...}
 * (and optionally {@code -Doutbox.test.user=...} and {@code -Doutbox.test.password=...}).
 */
abstract class OutboxTestSupport {

    static final String POSTGRES_IMAGE = System.getProperty("outbox.test.image", "postgres:17-alpine");

    static final String BASE_URL;

    static final String USER;

    static final String PASSWORD;

    static {
        String externalUrl = System.getProperty("outbox.test.url");
        if (externalUrl != null && !externalUrl.isBlank()) {
            BASE_URL = externalUrl;
            USER = System.getProperty("outbox.test.user", "postgres");
            PASSWORD = System.getProperty("outbox.test.password", "");
        } else {
            PostgreSQLContainer postgres = Postgres.CONTAINER;
            BASE_URL = postgres.getJdbcUrl();
            USER = postgres.getUsername();
            PASSWORD = postgres.getPassword();
        }
    }

    /** Lazily started container, shared across test classes and stopped by Testcontainers at JVM exit. */
    private static final class Postgres {
        static final PostgreSQLContainer CONTAINER = start();

        @SuppressWarnings("resource")
        private static PostgreSQLContainer start() {
            PostgreSQLContainer container = new PostgreSQLContainer(DockerImageName.parse(POSTGRES_IMAGE))
                    .withDatabaseName("outbox")
                    .withUsername("postgres")
                    .withPassword("postgres");
            container.start();
            return container;
        }
    }

    static final String SCHEMA = "outbox_test";

    /** Appends the test schema, keeping any query parameters already present in the URL. */
    static String schemaUrl() {
        return schemaUrl(SCHEMA);
    }

    static String schemaUrl(String schema) {
        String separator = BASE_URL.contains("?") ? "&" : "?";
        return BASE_URL + separator + "currentSchema=" + schema;
    }

    static DataSource dataSource() {
        return dataSource(SCHEMA);
    }

    static DataSource dataSource(String schema) {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                schemaUrl(schema), USER, PASSWORD);
        dataSource.setDriverClassName("org.postgresql.Driver");
        return dataSource;
    }

    /** Drops and recreates {@code schema}, returning a template bound to it. */
    static JdbcTemplate emptySchema(String schema) {
        DriverManagerDataSource admin = new DriverManagerDataSource(BASE_URL, USER, PASSWORD);
        admin.setDriverClassName("org.postgresql.Driver");
        JdbcTemplate adminJdbc = new JdbcTemplate(admin);
        adminJdbc.execute("DROP SCHEMA IF EXISTS " + schema + " CASCADE");
        adminJdbc.execute("CREATE SCHEMA " + schema);
        return new JdbcTemplate(dataSource(schema));
    }

    /** Recreates the schema from scratch and returns a template bound to it. */
    static JdbcTemplate freshJdbc() {
        DriverManagerDataSource admin = new DriverManagerDataSource(BASE_URL, USER, PASSWORD);
        admin.setDriverClassName("org.postgresql.Driver");
        new JdbcTemplate(admin).execute("CREATE SCHEMA IF NOT EXISTS " + SCHEMA);

        JdbcTemplate jdbc = new JdbcTemplate(dataSource());
        migrate();
        jdbc.execute("""
                TRUNCATE TABLE outbox_delivery_attempt, outbox_delivery, outbox_lease,
                    outbox_message_type_subscription, outbox_message_property, outbox_message,
                    outbox_message_type_destination, outbox_subscriber, outbox_message_type
                """);
        return jdbc;
    }

    private static boolean migrated;

    /** Applies the bundled Liquibase changelog once per JVM; later calls are no-ops. */
    static synchronized void migrate() {
        if (migrated) {
            return;
        }
        try {
            new OutboxAutoConfiguration.OutboxSchemaInitializer(dataSource(), new DefaultResourceLoader())
                    .afterPropertiesSet();
        } catch (Exception e) {
            throw new IllegalStateException("outbox changelog failed", e);
        }
        migrated = true;
    }

    static OutboxProperties properties(int workers, Duration lease, Duration poll) {
        OutboxProperties properties = new OutboxProperties();
        properties.setWorkers(workers);
        properties.setLeaseDuration(lease);
        properties.setPollInterval(poll);
        properties.setOwner("test-" + UUID.randomUUID().toString().substring(0, 8));
        return properties;
    }

    static ObjectProvider<OutboxSignal> signals(OutboxSignal signal) {
        DefaultListableBeanFactory factory = new DefaultListableBeanFactory();
        if (signal != null) {
            factory.registerSingleton("signal", signal);
        }
        return factory.getBeanProvider(OutboxSignal.class);
    }

    /**
     * Inserts a message whose payload is {@code label} as a JSON string. Read it back with
     * {@link #label(OutboxMessage)}.
     */
    static void insert(JdbcTemplate jdbc, String queue, String label, Instant createdAt) {
        jdbc.update("""
                        INSERT INTO outbox_message (id, queue, type, payload, created_at)
                        VALUES (?, ?, ?, to_jsonb(CAST(? AS text)), ?)
                        """,
                UUID.randomUUID(), queue, "TestEvent", label,
                OffsetDateTime.ofInstant(createdAt, ZoneOffset.UTC));
        jdbc.update("""
                        INSERT INTO outbox_queue_lease (queue) VALUES (?)
                        ON CONFLICT (queue) DO NOTHING
                        """, queue);
    }

    /** The label of a message inserted by {@link #insert}: its payload without the JSON quotes. */
    static String label(OutboxMessage message) {
        String payload = message.payload();
        return payload.substring(1, payload.length() - 1);
    }

    static int pending(JdbcTemplate jdbc, String queue) {
        Integer count = jdbc.queryForObject(
                "SELECT count(*) FROM outbox_message WHERE queue = ? AND published_at IS NULL",
                Integer.class, queue);
        return count == null ? 0 : count;
    }

    static int pendingTotal(JdbcTemplate jdbc) {
        Integer count = jdbc.queryForObject(
                "SELECT count(*) FROM outbox_message WHERE published_at IS NULL", Integer.class);
        return count == null ? 0 : count;
    }

    static void await(Duration timeout, BooleanSupplier condition) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted while waiting", e);
            }
        }
        throw new AssertionError("condition not satisfied within " + timeout);
    }
}
