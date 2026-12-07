package org.infosmid.outbox;

import java.time.Duration;
import java.util.List;

/**
 * A subscribe call of a direct Subscriber (UC-004 step 1).
 *
 * @param messageAge      optional; counts only when the subscription is created (UC-004 BR-003)
 * @param timeout         optional; 30 seconds when it is {@code null} (UC-004 BR-006)
 * @param maxMessages     the maximum number of messages; zero or less means no limit (UC-004 BR-009)
 * @param correlationId   optional
 * @param messageTypes    zero or more message types
 * @param autoAcknowledge whether the handed-over messages are acknowledged automatically (UC-004 A7)
 */
public record Subscribe(String subscriberName, Duration messageAge, Duration timeout, int maxMessages,
        String correlationId, List<String> messageTypes, boolean autoAcknowledge) {

    public Subscribe {
        messageTypes = messageTypes == null ? List.of() : List.copyOf(messageTypes);
    }
}
