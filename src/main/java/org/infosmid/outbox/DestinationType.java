package org.infosmid.outbox;

/**
 * A destination type of a definition (UC-003 BR-001): its kind and the optional name.
 */
record DestinationType(DestinationKind kind, String name) {

    /** Parses one of the forms of UC-003 BR-001; {@code null} when the text is of no valid form. */
    static DestinationType parse(String text) {
        if (text == null || text.isBlank() || text.contains(",") || !text.equals(text.strip())) {
            return null;
        }
        String[] parts = text.split(":", 2);
        String rest = parts.length > 1 ? parts[1] : null;
        return switch (parts[0]) {
            case "sns" -> named(DestinationKind.SNS, rest, true);
            case "sqs" -> named(DestinationKind.SQS, rest, true);
            case "stream" -> named(DestinationKind.STREAM, rest, false);
            case "rabbitmq" -> rabbit(rest);
            case "internal" -> internal(rest);
            default -> null;
        };
    }

    private static DestinationType rabbit(String rest) {
        if (rest == null) {
            return null;
        }
        String[] parts = rest.split(":", 2);
        String name = parts.length > 1 ? parts[1] : null;
        return switch (parts[0]) {
            case "queue" -> named(DestinationKind.RABBITMQ_QUEUE, name, false);
            case "topic" -> named(DestinationKind.RABBITMQ_TOPIC, name, false);
            default -> null;
        };
    }

    private static DestinationType internal(String rest) {
        // UC-003 BR-001: An internal destination takes no name.
        if ("queue".equals(rest)) {
            return new DestinationType(DestinationKind.INTERNAL_QUEUE, null);
        }
        if ("topic".equals(rest)) {
            return new DestinationType(DestinationKind.INTERNAL_TOPIC, null);
        }
        return null;
    }

    private static DestinationType named(DestinationKind kind, String name, boolean required) {
        if (name != null && name.isEmpty()) {
            return null;
        }
        if (required && name == null) {
            return null;
        }
        return new DestinationType(kind, name);
    }
}
