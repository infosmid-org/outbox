package org.infosmid.outbox;

import java.util.List;

/**
 * The retry settings of a delivery: those of its message type, or the global ones where it sets none.
 *
 * @param backoffFactors the global backoff factors; the last factor repeats (UC-002 BR-007)
 */
public record RetrySettings(long retryDelayMs, long maxRetryDelayMs, int maxRetries, List<Double> backoffFactors) {

    public RetrySettings {
        backoffFactors = backoffFactors == null || backoffFactors.isEmpty() ? List.of(2.0) : List.copyOf(backoffFactors);
    }

    /** The settings of a message type, with the global settings for the values it does not give. */
    public RetrySettings forType(Integer typeRetryDelayMs, Integer typeMaxRetryDelayMs, Integer typeMaxRetries) {
        return new RetrySettings(typeRetryDelayMs != null ? typeRetryDelayMs : retryDelayMs,
                typeMaxRetryDelayMs != null ? typeMaxRetryDelayMs : maxRetryDelayMs,
                typeMaxRetries != null ? typeMaxRetries : maxRetries, backoffFactors);
    }

    /**
     * UC-002 BR-007: the delay of the retry after the given number of earlier failures. The first retry waits the
     * retry delay; every later one multiplies the previous delay by the next backoff factor, capped at the maximum.
     */
    public long delayAfter(int earlierFailures) {
        double delay = retryDelayMs;
        for (int retry = 1; retry <= earlierFailures; retry++) {
            double factor = backoffFactors.get(Math.min(retry - 1, backoffFactors.size() - 1));
            delay = Math.min(delay * factor, maxRetryDelayMs);
        }
        return (long) Math.min(delay, maxRetryDelayMs);
    }
}
