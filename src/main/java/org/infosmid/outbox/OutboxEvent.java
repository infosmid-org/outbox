package org.infosmid.outbox;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * An event that a Publishing Application submits to the outbox (UC-001 step 2).
 *
 * <p>The record only carries the values. The publisher checks every event of a submission
 * before it stores any of them (UC-001 BR-012), so an invalid event is reported with the
 * others and not when it is created.
 *
 * @param messageType   the name of a registered message type
 * @param payload       the event body, a JSON document (UC-001 BR-005)
 * @param correlationId the optional correlation id, at most 255 characters (UC-001 BR-006);
 *                      {@code null} makes the message id the correlation id
 * @param properties    the optional named properties, in the order given
 */
public record OutboxEvent(String messageType, String payload, String correlationId,
        List<OutboxProperty> properties) {

    public OutboxEvent {
        properties = properties == null ? List.of() : Collections.unmodifiableList(new ArrayList<>(properties));
    }

    public OutboxEvent(String messageType, String payload) {
        this(messageType, payload, null, List.of());
    }

    public OutboxEvent(String messageType, String payload, Map<String, String> properties) {
        this(messageType, payload, null, toList(properties));
    }

    public OutboxEvent(String messageType, String payload, String correlationId, Map<String, String> properties) {
        this(messageType, payload, correlationId, toList(properties));
    }

    private static List<OutboxProperty> toList(Map<String, String> properties) {
        if (properties == null) {
            return List.of();
        }
        List<OutboxProperty> list = new ArrayList<>(properties.size());
        properties.forEach((name, value) -> list.add(new OutboxProperty(name, value)));
        return list;
    }
}
