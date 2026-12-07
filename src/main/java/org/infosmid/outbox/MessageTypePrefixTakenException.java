package org.infosmid.outbox;

/**
 * UC-005 A2: the message type prefix overlaps a message type prefix of another owner.
 */
public class MessageTypePrefixTakenException extends BusinessRuleException {

    private final String prefix;

    public MessageTypePrefixTakenException(String prefix) {
        super("The message type prefix overlaps the prefix " + prefix + " of another owner.");
        this.prefix = prefix;
    }

    /** The overlapping prefix of the other owner. */
    public String getPrefix() {
        return prefix;
    }
}
