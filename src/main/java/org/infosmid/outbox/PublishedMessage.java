package org.infosmid.outbox;

import java.time.Instant;
import java.util.UUID;

/**
 * A message that the outbox stored for a published event (UC-001 step 6).
 *
 * @param messageId     the time-ordered message id that the system gave the message (UC-001 BR-010)
 * @param correlationId the correlation id; the message id when the event gave none (UC-001 BR-006)
 * @param receivedAt    the receipt timestamp from the database clock (UC-001 BR-004)
 */
public record PublishedMessage(UUID messageId, String correlationId, Instant receivedAt) {
}
