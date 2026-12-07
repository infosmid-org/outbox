package org.infosmid.outbox;

/**
 * Thrown when a registered message type names a destination type for which no relay handler implementation is
 * configured (UC-003 A2).
 */
public class NoRelayHandlerException extends IllegalStateException {

    private final String messageType;
    private final String destinationType;

    public NoRelayHandlerException(String messageType, String destinationType) {
        super("The message type " + messageType + " names destination type " + destinationType
                + " for which no relay handler implementation is configured.");
        this.messageType = messageType;
        this.destinationType = destinationType;
    }

    public String messageType() {
        return messageType;
    }

    public String destinationType() {
        return destinationType;
    }
}
