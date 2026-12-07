package org.infosmid.outbox;

/**
 * The message type prefix of a name, and the overlap of two prefixes (UC-005 BR-007, OQ-051).
 */
final class MessageTypePrefix {

    private MessageTypePrefix() {
    }

    /**
     * The name up to and including its last {@code .}; a name without a {@code .} is its own prefix, which is
     * compared with a {@code .} added.
     */
    static String of(String name) {
        int last = name.lastIndexOf('.');
        return last < 0 ? name + "." : name.substring(0, last + 1);
    }

    // UC-005 BR-007: Two prefixes overlap when they are equal or one starts with the other.
    static boolean overlap(String prefix, String other) {
        return prefix.startsWith(other) || other.startsWith(prefix);
    }
}
