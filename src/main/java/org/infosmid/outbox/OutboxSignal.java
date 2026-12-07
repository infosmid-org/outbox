package org.infosmid.outbox;

/**
 * A hint that new work may be waiting. Implemented by {@link OutboxRelay}, called by the
 * publisher after commit and by the optional PostgreSQL notification listener.
 *
 * <p>Nothing depends on a signal arriving: workers also poll. A signal only shortens the
 * wait, which is why it is safe to lose one.
 */
@FunctionalInterface
public interface OutboxSignal {

    void signal();
}
