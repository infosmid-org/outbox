package org.infosmid.outbox;

import java.util.List;

/**
 * A registration or update of a message type (UC-005 step 1). Only the name, the owner, the delivery channel, the
 * destination types, and the retention period are required.
 */
public record RegisterMessageType(String name, String owner, String deliveryChannel, List<String> destinationTypes,
        Integer retentionDays, Integer retryDelayMs, Integer maxRetryDelayMs, Integer maxRetries,
        Integer messageSizeLimitBytes, Integer replySizeLimitBytes, Integer brokerTimeoutMs) {

    public RegisterMessageType {
        destinationTypes = destinationTypes == null ? List.of() : List.copyOf(destinationTypes);
    }
}
