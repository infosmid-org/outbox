package org.infosmid.outbox;

/**
 * UC-002 A1: no subscription exists under the subscriber name.
 */
public class UnknownSubscriberException extends BusinessRuleException {

    public UnknownSubscriberException(String subscriberName) {
        super("No subscription exists under the subscriber name " + subscriberName + ".");
    }
}
