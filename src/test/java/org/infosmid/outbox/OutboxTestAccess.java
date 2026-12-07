package org.infosmid.outbox;

/**
 * Gives the test classes of other packages the shared PostgreSQL fixtures of {@link OutboxTestSupport}.
 */
public final class OutboxTestAccess extends OutboxTestSupport {

    private OutboxTestAccess() {
    }

    public static String schemaUrl() {
        return OutboxTestSupport.schemaUrl();
    }

    public static String user() {
        return USER;
    }

    public static String password() {
        return PASSWORD;
    }

    /** Applies the changelog once and empties every outbox table of the test schema. */
    public static void emptyOutbox() {
        OutboxTestSupport.freshJdbc();
    }
}
