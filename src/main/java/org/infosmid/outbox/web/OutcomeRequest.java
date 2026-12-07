package org.infosmid.outbox.web;

import org.infosmid.outbox.Outcome;

import java.util.UUID;

/**
 * The outcome of one message in a report (UC-002 step 1): ACKNOWLEDGE, FAILURE with an error, or DISCARD with a
 * reason.
 */
public record OutcomeRequest(UUID messageId, Outcome.Kind outcome, String error) {

    Outcome toOutcome() {
        return new Outcome(messageId, outcome, error);
    }
}
