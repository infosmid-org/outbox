package org.infosmid.outbox;

import java.io.IOException;

/**
 * UC-004 A10: the writing of the reply to the Subscriber timed out.
 */
public class ReplyTimeoutException extends IOException {

    public ReplyTimeoutException(Throwable cause) {
        super("timeout", cause);
    }
}
