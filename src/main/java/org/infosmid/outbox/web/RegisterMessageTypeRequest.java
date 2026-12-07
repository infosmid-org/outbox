package org.infosmid.outbox.web;

import org.infosmid.outbox.RegisterMessageType;

import java.util.List;

/**
 * The body of a registration or update of a message type (UC-005 step 1). The service checks every rule and names
 * every rule broken (UC-005 A1).
 */
public record RegisterMessageTypeRequest(String owner, String deliveryChannel, List<String> destinationTypes,
        Integer retentionDays, Integer retryDelayMs, Integer maxRetryDelayMs, Integer maxRetries,
        Integer messageSizeLimitBytes, Integer replySizeLimitBytes, Integer brokerTimeoutMs) {

    RegisterMessageType toCommand(String name) {
        return new RegisterMessageType(name, owner, deliveryChannel, destinationTypes, retentionDays, retryDelayMs,
                maxRetryDelayMs, maxRetries, messageSizeLimitBytes, replySizeLimitBytes, brokerTimeoutMs);
    }
}
