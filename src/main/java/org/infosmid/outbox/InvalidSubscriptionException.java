package org.infosmid.outbox;

import java.util.List;

/**
 * UC-004 step 2, A1, A2: the subscription criteria are not valid; the exception names every problem.
 */
public class InvalidSubscriptionException extends BusinessRuleException {

    private final transient List<String> problems;

    public InvalidSubscriptionException(List<String> problems) {
        super("The subscription is refused: " + String.join("; ", problems));
        this.problems = List.copyOf(problems);
    }

    public List<String> getProblems() {
        return problems;
    }
}
