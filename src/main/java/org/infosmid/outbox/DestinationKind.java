package org.infosmid.outbox;

/**
 * The kinds of destinations that a relay handler serves (UC-007 BR-006, C-006).
 */
public enum DestinationKind {
    SNS,
    SQS,
    STREAM,
    RABBITMQ_QUEUE,
    RABBITMQ_TOPIC,
    INTERNAL_QUEUE,
    INTERNAL_TOPIC;

    /** An internal queue or topic takes no name and always uses the delivery channel (UC-003 BR-001). */
    public boolean isInternal() {
        return this == INTERNAL_QUEUE || this == INTERNAL_TOPIC;
    }
}
