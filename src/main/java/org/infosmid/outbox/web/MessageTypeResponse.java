package org.infosmid.outbox.web;

import org.infosmid.outbox.MessageType;
import org.infosmid.outbox.MessageTypeDestination;

import java.time.Instant;
import java.util.List;

/**
 * A registered message type, as the System replies with it (UC-005 step 6).
 */
public record MessageTypeResponse(String name, String owner, String deliveryChannel, List<String> destinationTypes,
        int retentionDays, Integer retryDelayMs, Integer maxRetryDelayMs, Integer maxRetries,
        Integer messageSizeLimitBytes, Integer replySizeLimitBytes, Integer brokerTimeoutMs, boolean active,
        Instant deactivatedAt, List<DestinationResponse> destinations) {

    static MessageTypeResponse from(MessageType type) {
        return new MessageTypeResponse(type.name(), type.owner(), type.deliveryChannel(), type.destinationTypes(),
                type.retentionDays(), type.retryDelayMs(), type.maxRetryDelayMs(), type.maxRetries(),
                type.messageSizeLimitBytes(), type.replySizeLimitBytes(), type.brokerTimeoutMs(), type.active(),
                type.deactivatedAt(), type.destinations().stream().map(DestinationResponse::from).toList());
    }

    /** A destination of the message type and the start point from which it receives the messages. */
    public record DestinationResponse(String kind, String name, Instant startAt) {

        static DestinationResponse from(MessageTypeDestination destination) {
            return new DestinationResponse(destination.kind().name(), destination.name(), destination.startAt());
        }
    }
}
