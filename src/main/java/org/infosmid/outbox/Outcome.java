package org.infosmid.outbox;

import java.util.UUID;

/**
 * The outcome that a Subscriber reports for one message handed to it (UC-002 step 1).
 *
 * @param error the error message of a failure, or the reason of a discard; optional (UC-002 BR-009)
 */
public record Outcome(UUID messageId, Kind kind, String error) {

    public enum Kind {
        ACKNOWLEDGE,
        FAILURE,
        DISCARD
    }

    public static Outcome acknowledge(UUID messageId) {
        return new Outcome(messageId, Kind.ACKNOWLEDGE, null);
    }

    public static Outcome failure(UUID messageId, String error) {
        return new Outcome(messageId, Kind.FAILURE, error);
    }

    public static Outcome discard(UUID messageId, String reason) {
        return new Outcome(messageId, Kind.DISCARD, reason);
    }
}
