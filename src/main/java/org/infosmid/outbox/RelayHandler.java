package org.infosmid.outbox;

/**
 * Passes a message on to one destination: an SQS or RabbitMQ queue, an SNS or RabbitMQ topic, a Spring Cloud Stream
 * binding, or an internal queue or topic (UC-003 BR-002, UC-007).
 */
@FunctionalInterface
public interface RelayHandler {

    /**
     * Passes the message to the destination (UC-007 step 1).
     *
     * @param message the message to pass on
     * @throws Exception when the destination rejects or fails to receive the message (UC-007 A2, A4)
     */
    void handle(HandedOverMessage message) throws Exception;
}
