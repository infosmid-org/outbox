package org.infosmid.outbox;

import java.util.EnumMap;
import java.util.Map;
import java.util.Optional;

/**
 * The relay handler implementations that the configuration offers, by kind of destination.
 *
 * <p>The internal queue and the internal topic are always offered and are untracked: they notify the internal
 * listeners that serve the direct subscribers (UC-003 BR-004).
 */
public final class RelayHandlerImplementations {

    private final Map<DestinationKind, RelayHandlerImplementation> byKind = new EnumMap<>(DestinationKind.class);

    public RelayHandlerImplementations(Iterable<RelayHandlerImplementation> implementations) {
        this(implementations, null);
    }

    public RelayHandlerImplementations(Iterable<RelayHandlerImplementation> implementations,
                                       SubscriptionWaiter waiter) {
        byKind.put(DestinationKind.INTERNAL_QUEUE, internal(DestinationKind.INTERNAL_QUEUE, waiter));
        byKind.put(DestinationKind.INTERNAL_TOPIC, internal(DestinationKind.INTERNAL_TOPIC, waiter));
        for (RelayHandlerImplementation implementation : implementations) {
            byKind.put(implementation.kind(), implementation);
        }
    }

    /** The implementation for the kind, or empty when the configuration offers none. */
    public Optional<RelayHandlerImplementation> find(DestinationKind kind) {
        return Optional.ofNullable(byKind.get(kind));
    }

    private static RelayHandlerImplementation internal(DestinationKind kind, SubscriptionWaiter waiter) {
        return new RelayHandlerImplementation() {
            @Override
            public DestinationKind kind() {
                return kind;
            }

            @Override
            public boolean tracked() {
                return false;
            }

            @Override
            public RelayHandler prepare(String destinationName) {
                return message -> {
                    if (waiter != null) {
                        waiter.signal();
                    }
                };
            }
        };
    }
}
