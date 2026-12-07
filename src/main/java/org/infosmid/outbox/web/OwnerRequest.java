package org.infosmid.outbox.web;

/**
 * The owner named in a deactivation or reactivation of a message type (UC-005 A4, A5).
 */
public record OwnerRequest(String owner) {
}
