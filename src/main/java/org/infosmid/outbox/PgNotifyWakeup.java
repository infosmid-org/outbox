package org.infosmid.outbox;

import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.regex.Pattern;

/**
 * Optional latency improvement: listen on the outbox notification channel and wake the relay.
 *
 * <p>This is the signal half of the hybrid described in the accompanying benchmark. It is
 * strictly an optimisation: if it is disabled, or the connection dies, or a notification is
 * lost, workers still poll and nothing is lost. That is why it can safely hold a connection
 * and be restarted without coordination.
 *
 * <p>Two operational notes. The connection is taken from the application pool and held for
 * the lifetime of the application, so the pool needs one spare connection per instance. And
 * it must not be a transaction-pooled connection (PgBouncer {@code transaction} mode does not
 * support {@code LISTEN}).
 */
public final class PgNotifyWakeup implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(PgNotifyWakeup.class);
    private static final Pattern CHANNEL = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");

    private final DataSource dataSource;
    private final OutboxRelay relay;
    private final String channel;

    private volatile boolean running;
    private volatile boolean listening;
    private volatile Connection connection;
    private Thread listener;

    public PgNotifyWakeup(DataSource dataSource, OutboxRelay relay, String channel) {
        if (!CHANNEL.matcher(channel).matches()) {
            throw new IllegalArgumentException("invalid notification channel: " + channel);
        }
        this.dataSource = dataSource;
        this.relay = relay;
        this.channel = channel;
    }

    @Override
    public void start() {
        if (running) {
            return;
        }
        running = true;
        listener = Thread.ofPlatform().name("outbox-wakeup").daemon(true).start(this::listen);
        log.info("outbox wake-up listening on channel {}", channel);
    }

    @Override
    public void stop() {
        running = false;
        closeQuietly(connection);
        Thread thread = listener;
        if (thread != null) {
            try {
                thread.join(3000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /** True once the LISTEN statement has executed on the current connection. */
    public boolean isListening() {
        return listening;
    }

    private void listen() {
        while (running) {
            try (Connection held = dataSource.getConnection()) {
                connection = held;
                held.setAutoCommit(true);
                try (Statement statement = held.createStatement()) {
                    statement.execute("LISTEN " + channel);
                }
                listening = true;
                PGConnection pg = held.unwrap(PGConnection.class);
                while (running) {
                    PGNotification[] notifications = pg.getNotifications(1000);
                    if (notifications != null && notifications.length > 0) {
                        relay.signal();
                    }
                }
            } catch (Exception e) {
                if (running) {
                    log.warn("outbox wake-up connection failed, retrying: {}", e.toString());
                    sleepQuietly();
                }
            } finally {
                connection = null;
                listening = false;
            }
        }
    }

    private void sleepQuietly() {
        try {
            Thread.sleep(1000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void closeQuietly(Connection connection) {
        if (connection != null) {
            try {
                connection.close();
            } catch (SQLException ignored) {
                // closing a broken connection is best effort
            }
        }
    }
}
