package org.infosmid.outbox;

import java.security.SecureRandom;
import java.util.UUID;

/**
 * Makes time-ordered message ids, UUID version 7 (RFC 9562, C-004).
 *
 * <p>The first 48 bits hold the Unix time in milliseconds. The 12 bits after the version hold a
 * counter, so the ids that one process makes in the same millisecond also increase.
 */
final class MessageIds {

    private static final SecureRandom RANDOM = new SecureRandom();

    private static long lastMillis = -1;

    private static int counter;

    private MessageIds() {
    }

    // UC-001 BR-010: The system gives every message a time-ordered message id (UUID version 7).
    static synchronized UUID next() {
        long millis = System.currentTimeMillis();
        if (millis > lastMillis) {
            lastMillis = millis;
            counter = RANDOM.nextInt(0x400);
        } else if (++counter > 0xFFF) {
            lastMillis++;
            counter = 0;
        }
        long most = (lastMillis << 16) | 0x7000L | counter;
        long least = (RANDOM.nextLong() & 0x3FFFFFFFFFFFFFFFL) | 0x8000000000000000L;
        return new UUID(most, least);
    }
}
