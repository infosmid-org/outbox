package org.infosmid.outbox;

/**
 * A relay handler implementation that the configuration offers for one kind of destination (FR-009).
 *
 * <p>An application or a relay handler module registers one bean per kind of destination it serves. The outbox
 * offers the internal queue and the internal topic itself. A destination type of a kind without an implementation is
 * refused (UC-005 BR-003).
 */
public interface RelayHandlerImplementation {

    /** The kind of destination that this implementation serves. */
    DestinationKind kind();

    /**
     * Whether the relay handler needs retries and delivery tracking (UC-003 BR-004). A tracked relay handler has a
     * subscriber of its own; all untracked relay handlers share one subscriber.
     */
    boolean tracked();

    /**
     * Prepares a relay handler for the destination with the given name (UC-003 BR-003).
     *
     * @param destinationName the effective destination name (delivery channel or explicit name)
     * @return the relay handler for the destination
     */
    default RelayHandler prepare(String destinationName) {
        return message -> {};
    }
}
