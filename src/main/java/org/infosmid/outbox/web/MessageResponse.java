package org.infosmid.outbox.web;

import com.fasterxml.jackson.annotation.JsonRawValue;
import org.infosmid.outbox.HandedOverMessage;
import org.infosmid.outbox.OutboxProperty;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * A message handed to the Subscriber (UC-004 step 6). The payload is the JSON document of the message.
 */
public record MessageResponse(UUID messageId, String messageType, String correlationId, Instant receivedAt,
        @JsonRawValue String payload, List<PropertyResponse> properties) {

    static MessageResponse from(HandedOverMessage message) {
        return new MessageResponse(message.messageId(), message.messageType(), message.correlationId(),
                message.receivedAt(), message.payload(),
                message.properties().stream().map(PropertyResponse::from).toList());
    }

    /** A named value that the message carries. */
    public record PropertyResponse(String name, String value) {

        static PropertyResponse from(OutboxProperty property) {
            return new PropertyResponse(property.name(), property.value());
        }
    }
}
