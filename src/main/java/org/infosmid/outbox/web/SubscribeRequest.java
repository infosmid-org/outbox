package org.infosmid.outbox.web;

import org.infosmid.outbox.Subscribe;

import java.time.Duration;
import java.util.List;

/**
 * The body of a subscribe call (UC-004 step 1). Durations are given in milliseconds.
 */
public record SubscribeRequest(Long messageAgeMs, Long timeoutMs, Integer maxMessages, String correlationId,
        List<String> messageTypes, Boolean autoAcknowledge) {

    Subscribe toCommand(String subscriberName) {
        return new Subscribe(subscriberName, messageAgeMs == null ? null : Duration.ofMillis(messageAgeMs),
                timeoutMs == null ? null : Duration.ofMillis(timeoutMs), maxMessages == null ? 0 : maxMessages,
                correlationId, messageTypes, Boolean.TRUE.equals(autoAcknowledge));
    }
}
