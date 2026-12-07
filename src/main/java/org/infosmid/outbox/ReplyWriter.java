package org.infosmid.outbox;

import java.io.IOException;
import java.util.List;

/**
 * Writes the reply of a subscribe call to the Subscriber, inside the unit of work of the hand-over (UC-004 BR-011).
 */
@FunctionalInterface
public interface ReplyWriter {

    /**
     * Writes the whole reply. A return means the reply is written in full.
     *
     * @throws ReplyTimeoutException when the writing times out (UC-004 A10)
     * @throws IOException           when the reply cannot be written (UC-004 A9)
     */
    void write(List<HandedOverMessage> reply) throws IOException;
}
