package org.infosmid.outbox;

import org.springframework.boot.context.properties.ConfigurationProperties;

import org.springframework.util.unit.DataSize;

import java.net.InetAddress;
import java.time.Duration;
import java.util.UUID;

/**
 * Configuration for the outbox publisher and relay.
 *
 * <pre>
 * outbox:
 *   enabled: true
 *   message-size-limit: 100KB      # global message size limit (UC-001 BR-011)
 *   relay-message-age: 1h          # optional; UC-005 BR-008
 *   api:
 *     enabled: true
 *   workers: 4
 *   lease-duration: 30s
 *   poll-interval: 1s
 *   retry-backoff: 5s
 *   retry-backoff-max: 5m
 *   max-events-per-claim: 0        # 0 = every outstanding message in one batch
 *   schema:
 *     initialize: false
 *   wakeup:
 *     enabled: false
 * </pre>
 */
@ConfigurationProperties(prefix = "outbox")
public class OutboxProperties {

    /** Turns the whole starter on or off. */
    private boolean enabled = true;

    /**
     * The global message size limit for a message type that sets none: the uncompressed size of
     * the payload with the names and values of the properties (UC-001 BR-011). 100 KB is 102,400 bytes.
     */
    private DataSize messageSizeLimit = DataSize.ofKilobytes(100);

    /**
     * The relay message age (relay-message-age): a destination that is added, or added again, to a message
     * type starts this long before the change. Empty means that it starts at the change (UC-005 BR-008).
     */
    private Duration relayMessageAge;

    private final Api api = new Api();

    private final Relay relay = new Relay();

    /**
     * The global reply size limit for the messages of the message types without one of their own (UC-004 BR-009).
     * 1 MB is 1,048,576 bytes.
     */
    private DataSize replySizeLimit = DataSize.ofMegabytes(1);

    private final Retry retry = new Retry();

    private final Subscribe subscribe = new Subscribe();

    /**
     * Number of concurrent workers. Each worker owns a queue exclusively, so this is also
     * the number of queues that can be in flight at once.
     */
    private int workers = 4;

    /**
     * How long a worker may hold a queue without renewing. Renewal happens at a third of
     * this interval. Must exceed the longest handler call you are willing to have rolled
     * back to another worker.
     */
    private Duration leaseDuration = Duration.ofSeconds(30);

    /** How long an idle worker waits before looking for work again. */
    private Duration pollInterval = Duration.ofSeconds(1);

    /** First retry delay after a failed batch. */
    private Duration retryBackoff = Duration.ofSeconds(5);

    /** Ceiling for the exponential retry backoff. */
    private Duration retryBackoffMax = Duration.ofMinutes(5);

    /**
     * Messages per claim. {@code 0} means every outstanding message for the queue in a
     * single handler call, which is the default and the literal reading of "all outstanding
     * messages together". A positive value pages a large backlog through the handler while
     * preserving order across pages.
     */
    private int maxEventsPerClaim = 0;

    /** Safety valve when paging: stop re-claiming after this many pages and re-queue. */
    private int maxPagesPerClaim = 20;

    /** Worker identity stored on the lease row. Defaults to host:pid:random. */
    private String owner = defaultOwner();

    private final Schema schema = new Schema();

    private final Wakeup wakeup = new Wakeup();

    static String defaultOwner() {
        String host = "unknown";
        try {
            host = InetAddress.getLocalHost().getHostName();
        } catch (Exception ignored) {
            // hostname is cosmetic here; the random suffix keeps owners unique
        }
        return host + ":" + ProcessHandle.current().pid() + ":"
                + UUID.randomUUID().toString().substring(0, 8);
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public DataSize getMessageSizeLimit() {
        return messageSizeLimit;
    }

    public void setMessageSizeLimit(DataSize messageSizeLimit) {
        this.messageSizeLimit = messageSizeLimit;
    }

    public Duration getRelayMessageAge() {
        return relayMessageAge;
    }

    public void setRelayMessageAge(Duration relayMessageAge) {
        this.relayMessageAge = relayMessageAge;
    }

    public Api getApi() {
        return api;
    }

    public Relay getRelay() {
        return relay;
    }

    /** Configuration for the outbox relay workers (UC-003). */
    public static class Relay {

        /** Turns the outbox relay workers on or off. */
        private boolean enabled = false;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }
    }

    public DataSize getReplySizeLimit() {
        return replySizeLimit;
    }

    public void setReplySizeLimit(DataSize replySizeLimit) {
        this.replySizeLimit = replySizeLimit;
    }

    public Retry getRetry() {
        return retry;
    }

    public Subscribe getSubscribe() {
        return subscribe;
    }

    /** The global retry settings of deliveries (UC-002 BR-007, UC-008 BR-003). */
    public static class Retry {

        /** The first retry delay. */
        private Duration delay = Duration.ofMillis(5000);

        /** The longest delay between two tries. */
        private Duration maxDelay = Duration.ofMillis(300_000);

        /** The number of retries after which a delivery becomes Failed. */
        private int maxRetries = 10;

        /** The factors that multiply the previous delay; the last factor repeats. */
        private java.util.List<Double> backoffFactors = new java.util.ArrayList<>(java.util.List.of(2.0));

        public Duration getDelay() {
            return delay;
        }

        public void setDelay(Duration delay) {
            this.delay = delay;
        }

        public Duration getMaxDelay() {
            return maxDelay;
        }

        public void setMaxDelay(Duration maxDelay) {
            this.maxDelay = maxDelay;
        }

        public int getMaxRetries() {
            return maxRetries;
        }

        public void setMaxRetries(int maxRetries) {
            this.maxRetries = maxRetries;
        }

        public java.util.List<Double> getBackoffFactors() {
            return backoffFactors;
        }

        public void setBackoffFactors(java.util.List<Double> backoffFactors) {
            this.backoffFactors = backoffFactors;
        }

        public RetrySettings toSettings() {
            return new RetrySettings(delay.toMillis(), maxDelay.toMillis(), maxRetries, backoffFactors);
        }
    }

    /** The subscribe calls of direct subscribers (UC-004). */
    public static class Subscribe {

        /** How long a reservation lasts after the timeout of its call (UC-004 BR-005). */
        private Duration reservationGrace = Duration.ofSeconds(30);

        /** How often a waiting call checks for ready messages without a notification. */
        private Duration pollInterval = Duration.ofSeconds(1);

        public Duration getReservationGrace() {
            return reservationGrace;
        }

        public void setReservationGrace(Duration reservationGrace) {
            this.reservationGrace = reservationGrace;
        }

        public Duration getPollInterval() {
            return pollInterval;
        }

        public void setPollInterval(Duration pollInterval) {
            this.pollInterval = pollInterval;
        }
    }

    public int getWorkers() {
        return workers;
    }

    public void setWorkers(int workers) {
        this.workers = workers;
    }

    public Duration getLeaseDuration() {
        return leaseDuration;
    }

    public void setLeaseDuration(Duration leaseDuration) {
        this.leaseDuration = leaseDuration;
    }

    public Duration getPollInterval() {
        return pollInterval;
    }

    public void setPollInterval(Duration pollInterval) {
        this.pollInterval = pollInterval;
    }

    public Duration getRetryBackoff() {
        return retryBackoff;
    }

    public void setRetryBackoff(Duration retryBackoff) {
        this.retryBackoff = retryBackoff;
    }

    public Duration getRetryBackoffMax() {
        return retryBackoffMax;
    }

    public void setRetryBackoffMax(Duration retryBackoffMax) {
        this.retryBackoffMax = retryBackoffMax;
    }

    public int getMaxEventsPerClaim() {
        return maxEventsPerClaim;
    }

    public void setMaxEventsPerClaim(int maxEventsPerClaim) {
        this.maxEventsPerClaim = maxEventsPerClaim;
    }

    public int getMaxPagesPerClaim() {
        return maxPagesPerClaim;
    }

    public void setMaxPagesPerClaim(int maxPagesPerClaim) {
        this.maxPagesPerClaim = maxPagesPerClaim;
    }

    public String getOwner() {
        return owner;
    }

    public void setOwner(String owner) {
        this.owner = owner;
    }

    public Schema getSchema() {
        return schema;
    }

    public Wakeup getWakeup() {
        return wakeup;
    }

    /** The REST API of the outbox, offered only in a servlet web application with Spring MVC. */
    public static class Api {

        /** Turns the REST API on or off. */
        private boolean enabled = true;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }
    }

    /** Schema creation. Off by default: migrations belong to Flyway or Liquibase. */
    public static class Schema {

        /**
         * Applies the bundled Liquibase changelog at startup, creating the tables, indexes and
         * notification trigger. Requires {@code org.liquibase:liquibase-core}.
         */
        private boolean initialize = false;

        public boolean isInitialize() {
            return initialize;
        }

        public void setInitialize(boolean initialize) {
            this.initialize = initialize;
        }
    }

    /** PostgreSQL LISTEN/NOTIFY wake-up, an optional latency optimisation. */
    public static class Wakeup {

        /** Requires the {@code unix_socket}-free TCP connection from the application pool. */
        private boolean enabled = false;

        /** Channel signalled by the insert trigger. */
        private String channel = "outbox_message";

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getChannel() {
            return channel;
        }

        public void setChannel(String channel) {
            this.channel = channel;
        }
    }
}
