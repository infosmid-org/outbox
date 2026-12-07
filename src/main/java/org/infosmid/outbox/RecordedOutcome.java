package org.infosmid.outbox;

import java.util.UUID;

/**
 * The System's confirmation of the outcome of one reported message (UC-002 step 5).
 *
 * @param state       the state of the delivery after the report; {@code null} when the message was not handed to
 *                    the Subscriber (UC-002 A2)
 * @param handedOver  whether the message was handed to the Subscriber
 * @param changed     whether this report changed the delivery; {@code false} for a finished delivery (UC-002 A4)
 */
public record RecordedOutcome(UUID messageId, DeliveryState state, boolean handedOver, boolean changed) {
}
