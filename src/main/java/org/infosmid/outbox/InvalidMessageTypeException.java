package org.infosmid.outbox;

import java.util.List;

/**
 * UC-005 A1: the definition of a message type breaks one or more rules of UC-005 BR-002 to BR-005.
 */
public class InvalidMessageTypeException extends BusinessRuleException {

    private final transient List<String> brokenRules;

    public InvalidMessageTypeException(List<String> brokenRules) {
        super("The message type is refused: " + String.join("; ", brokenRules));
        this.brokenRules = List.copyOf(brokenRules);
    }

    /** Every rule that the definition breaks. */
    public List<String> getBrokenRules() {
        return brokenRules;
    }
}
