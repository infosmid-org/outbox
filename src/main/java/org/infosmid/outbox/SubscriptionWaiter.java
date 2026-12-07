package org.infosmid.outbox;

/**
 * Wakes the subscribe calls that wait for messages when new messages are announced (UC-001 step 8, UC-004 A5).
 */
public final class SubscriptionWaiter implements OutboxSignal {

    private final Object monitor = new Object();

    private long generation;

    @Override
    public void signal() {
        synchronized (monitor) {
            generation++;
            monitor.notifyAll();
        }
    }

    /** The current generation; a later {@link #await} returns at once when a signal came since. */
    public long generation() {
        synchronized (monitor) {
            return generation;
        }
    }

    /** Waits until a signal after {@code seen}, or until {@code millis} pass. */
    public void await(long seen, long millis) throws InterruptedException {
        long deadline = System.nanoTime() + millis * 1_000_000L;
        synchronized (monitor) {
            while (generation == seen) {
                long left = (deadline - System.nanoTime()) / 1_000_000L;
                if (left <= 0) {
                    return;
                }
                monitor.wait(left);
            }
        }
    }
}
