package org.infosmid.outbox.web;

import org.infosmid.outbox.RecordedOutcome;

import java.util.UUID;

/**
 * The recorded outcome of one reported message (UC-002 step 5).
 *
 * @param state      the state of the delivery: Pending, Retry, Complete, Failed, or Discarded; {@code null} when
 *                   the message was not handed to the Subscriber (UC-002 A2)
 * @param changed    {@code false} when the delivery was already finished (UC-002 A4)
 */
public record OutcomeResponse(UUID messageId, boolean handedOver, String state, boolean changed) {

    static OutcomeResponse from(RecordedOutcome outcome) {
        return new OutcomeResponse(outcome.messageId(), outcome.handedOver(),
                outcome.state() == null ? null : outcome.state().label(), outcome.changed());
    }
}
