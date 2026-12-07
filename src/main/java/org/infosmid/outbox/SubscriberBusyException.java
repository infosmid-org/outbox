package org.infosmid.outbox;

/**
 * UC-004 A4: another call of the same Subscriber is still waiting for messages.
 */
public class SubscriberBusyException extends BusinessRuleException {

    public SubscriberBusyException(String subscriberName) {
        super("Another call of the subscriber " + subscriberName + " is still waiting for messages.");
    }
}
