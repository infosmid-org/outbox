package org.infosmid.outbox;

import java.time.Instant;
import java.util.List;

/**
 * A registered message type (entity OUTBOX_MESSAGE_TYPE), as the System replies with it (UC-005 step 6).
 *
 * @param destinations the destinations that the definition names, with the automatic internal topic
 */
public record MessageType(String name, String owner, String deliveryChannel, List<String> destinationTypes,
        int retentionDays, Integer retryDelayMs, Integer maxRetryDelayMs, Integer maxRetries,
        Integer messageSizeLimitBytes, Integer replySizeLimitBytes, Integer brokerTimeoutMs, Instant deactivatedAt,
        List<MessageTypeDestination> destinations) {

    public boolean active() {
        return deactivatedAt == null;
    }
}
