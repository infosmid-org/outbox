package org.infosmid.outbox;

/**
 * UC-005 A6: the message type to deactivate or reactivate is not registered, or another owner owns it.
 */
public class MessageTypeNotOwnedException extends BusinessRuleException {

    public MessageTypeNotOwnedException(String name) {
        super("The message type " + name + " is not registered for this owner.");
    }
}
