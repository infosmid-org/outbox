package org.infosmid.outbox;

import java.util.List;
import java.util.stream.Collectors;

/**
 * The outbox refused a submission of events and stored none of them (UC-001 BR-012).
 *
 * <p>The exception names each refused event and the reason (UC-001 A1, A2, A3, A4, and A8). It is
 * a runtime exception, so a unit of work that it leaves is rolled back with its business change.
 */
public class EventRejectedException extends RuntimeException {

    private final transient List<Rejection> rejections;

    public EventRejectedException(List<Rejection> rejections) {
        super(rejections.stream().map(Rejection::toString).collect(Collectors.joining("; ",
                "The outbox stored none of the events: ", "")));
        this.rejections = List.copyOf(rejections);
    }

    /** The refused events, in the order of the submission. */
    public List<Rejection> getRejections() {
        return rejections;
    }

    /**
     * One refused event.
     *
     * @param index       the position of the event in the submission, starting at 0
     * @param messageType the message type that the event names, or {@code null}
     * @param reason      why the outbox refused the event
     */
    public record Rejection(int index, String messageType, String reason) {

        @Override
        public String toString() {
            return "event " + index + (messageType == null ? "" : " (" + messageType + ")") + ": " + reason;
        }
    }
}
