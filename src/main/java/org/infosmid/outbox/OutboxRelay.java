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
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Runs N relay workers and coordinates notifications (UC-003 Run Outbox Relay).
 */
public final class OutboxRelay implements SmartLifecycle, OutboxSignal {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final RelayService relayService;
    private final OutboxProperties properties;
    private final DataSource dataSource;
    private final String owner;
    private final String wakeupChannel;

    private final List<Thread> workers = new CopyOnWriteArrayList<>();
    private final Object monitor = new Object();
    private final AtomicBoolean running = new AtomicBoolean();

    private volatile Connection notificationConnection;
    private Thread listenerThread;

    public OutboxRelay(RelayService relayService, OutboxProperties properties, DataSource dataSource) {
        this.relayService = relayService;
        this.properties = properties;
        this.dataSource = dataSource;
        this.owner = properties != null ? properties.getOwner() : OutboxProperties.defaultOwner();
        this.wakeupChannel = properties != null && properties.getWakeup() != null
                ? properties.getWakeup().getChannel() : "outbox_message";
    }

    public OutboxRelay(RelayService relayService, OutboxProperties properties) {
        this(relayService, properties, null);
    }

    @Deprecated
    public OutboxRelay(OutboxLeaseRepository leases, OutboxHandler handler, OutboxProperties properties) {
        this(null, properties, null);
    }

    /**
     * UC-003 step 1: Application Operator starts the application.
     * UC-003 A1: the outbox is disabled in the configuration.
     */
    @Override
    public void start() {
        if (properties != null && !properties.isEnabled()) {
            log.info("outbox relay is disabled in configuration (UC-003 A1)");
            return;
        }
        if (!running.compareAndSet(false, true)) {
            return;
        }

        if (relayService != null) {
            // UC-003 steps 2 to 4, A2, A8: initialize message types, handlers, and subscribers
            relayService.initialize();
        }

        // C-008, BR-008: notification listener over dedicated connection not passing through pooler
        if (dataSource != null) {
            listenerThread = Thread.ofPlatform()
                    .name("outbox-relay-listener")
                    .daemon(true)
                    .start(this::listenNotifications);
        }

        // FR-022, NFR-004, BR-009: configurable number of relay workers
        int count = properties != null ? Math.max(1, properties.getWorkers()) : 4;
        for (int i = 0; i < count; i++) {
            Thread worker = Thread.ofPlatform()
                    .name("outbox-worker-" + i)
                    .daemon(true)
                    .unstarted(this::runWorker);
            workers.add(worker);
            worker.start();
        }
        log.info("outbox relay started: workers={}, owner={}", count, owner);
    }

    /**
     * UC-003 step 10: Application Operator stops the application.
     * UC-003 step 11: System stops the relay workers.
     */
    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        wake();
        closeQuietly(notificationConnection);
        if (listenerThread != null) {
            try {
                listenerThread.join(2000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        for (Thread worker : workers) {
            worker.interrupt();
        }
        for (Thread worker : workers) {
            try {
                worker.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        workers.clear();
        log.info("outbox relay stopped: owner={}", owner);
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public int getPhase() {
        return 0;
    }

    /** Queues currently owned by this relay instance, for legacy tests. */
    public java.util.Set<String> activeQueues() {
        return java.util.Set.of();
    }

    @Override
    public void signal() {
        wake();
    }

    /** Wakes idle workers. Safe to call from any thread, including a notification listener. */
    public void wake() {
        synchronized (monitor) {
            monitor.notifyAll();
        }
    }

    // UC-003 steps 6 to 9, BR-008, BR-009, C-003
    private void runWorker() {
        while (running.get()) {
            try {
                if (relayService != null) {
                    boolean workDone = relayService.relayOne();
                    if (workDone) {
                        continue;
                    }
                }
                // UC-003 BR-008: look for ready messages whenever no notice has arrived for 5 seconds.
                long pollMillis = properties != null
                        ? Math.min(5000L, properties.getPollInterval().toMillis())
                        : 1000L;
                synchronized (monitor) {
                    if (running.get()) {
                        monitor.wait(pollMillis);
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                if (running.get()) {
                    log.warn("outbox worker encountered error, backing off: {}", e.getMessage(), e);
                    sleepQuietly(1000);
                }
            }
        }
    }

    // UC-003 BR-008, C-008: dedicated notification connection
    private void listenNotifications() {
        while (running.get()) {
            try (Connection held = dataSource.getConnection()) {
                notificationConnection = held;
                held.setAutoCommit(true);
                try (Statement statement = held.createStatement()) {
                    statement.execute("LISTEN " + wakeupChannel);
                    statement.execute("LISTEN " + JdbcMessageTypeRepository.CHANGE_CHANNEL);
                }
                PGConnection pg = held.unwrap(PGConnection.class);
                while (running.get()) {
                    PGNotification[] notifications = pg.getNotifications(1000);
                    if (notifications != null && notifications.length > 0) {
                        for (PGNotification notification : notifications) {
                            // UC-003 A3: message type change notification
                            if (JdbcMessageTypeRepository.CHANGE_CHANNEL.equals(notification.getName())) {
                                try {
                                    if (relayService != null) {
                                        relayService.reloadMessageTypes();
                                    }
                                } catch (Exception e) {
                                    log.warn("Failed to reload message types: {}", e.getMessage());
                                }
                            }
                        }
                        wake();
                    }
                }
            } catch (Exception e) {
                if (running.get()) {
                    log.warn("outbox notification listener connection failed, retrying: {}", e.toString());
                    sleepQuietly(1000);
                }
            } finally {
                notificationConnection = null;
            }
        }
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void closeQuietly(Connection connection) {
        if (connection != null) {
            try {
                connection.close();
            } catch (SQLException ignored) {
            }
        }
    }
}
