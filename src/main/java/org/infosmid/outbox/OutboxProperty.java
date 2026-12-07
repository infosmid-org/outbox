package org.infosmid.outbox;

/**
 * A named value that a message carries, for example a header for the Message Broker.
 *
 * @param name  the property name, at most 128 characters (UC-001 BR-007)
 * @param value the property value, at most 4,000 characters (UC-001 BR-007)
 */
public record OutboxProperty(String name, String value) {
}
