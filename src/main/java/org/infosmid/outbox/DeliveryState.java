package org.infosmid.outbox;

/**
 * The states of a delivery (UC-002 BR-005). Complete, Failed, and Discarded are end states.
 */
public enum DeliveryState {
    PENDING("Pending"),
    RETRY("Retry"),
    COMPLETE("Complete"),
    FAILED("Failed"),
    DISCARDED("Discarded");

    private final String label;

    DeliveryState(String label) {
        this.label = label;
    }

    /** The name of the state as the entity model writes it. */
    public String label() {
        return label;
    }

    public boolean finished() {
        return this == COMPLETE || this == FAILED || this == DISCARDED;
    }
}
