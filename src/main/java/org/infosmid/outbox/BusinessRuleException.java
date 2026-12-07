package org.infosmid.outbox;

/**
 * A request that is well formed but that a business rule does not allow.
 */
public class BusinessRuleException extends RuntimeException {

    public BusinessRuleException(String message) {
        super(message);
    }
}
