package org.infosmid.outbox;

import org.infosmid.outbox.JdbcDeliveryRepository.DeliveryRow;
import org.infosmid.outbox.JdbcDeliveryRepository.SubscriberRow;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Records the outcomes that a direct Subscriber reports for the messages handed to it (UC-002 Receive Messages).
 */
public class DeliveryService {

    static final int MAX_ERROR_LENGTH = 2000;
    static final String NO_ERROR = "No error given";
    static final String NO_REASON = "No reason given";

    private final JdbcDeliveryRepository repository;
    private final RetrySettings globalRetrySettings;
    private final TransactionTemplate unitOfWork;

    public DeliveryService(JdbcDeliveryRepository repository, RetrySettings globalRetrySettings,
            PlatformTransactionManager transactionManager) {
        this.repository = repository;
        this.globalRetrySettings = globalRetrySettings;
        this.unitOfWork = new TransactionTemplate(transactionManager);
    }

    /**
     * UC-002 steps 1 to 5: records the outcome of each reported message; A1 refuses the report, A2 to A7 decide the
     * outcome of one message.
     *
     * @return the recorded outcome of each message, in the order of the report
     */
    public List<RecordedOutcome> report(String subscriberName, List<Outcome> outcomes) {
        return unitOfWork.execute(status -> {
            // UC-002 BR-001: Only messages handed over through the subscription have an outcome.
            // UC-002 A1: Without a subscription under the name, the report is refused.
            SubscriberRow subscriber = repository.findDirectSubscriber(subscriberName)
                    .orElseThrow(() -> new UnknownSubscriberException(subscriberName));
            Set<UUID> messageIds = new LinkedHashSet<>();
            outcomes.forEach(outcome -> messageIds.add(outcome.messageId()));
            // UC-002 BR-010: The report holds each delivery; a second report waits for it (A3).
            Map<UUID, DeliveryRow> deliveries = repository.holdDeliveries(subscriber.id(), messageIds);
            List<RecordedOutcome> recorded = new ArrayList<>(outcomes.size());
            // UC-002 BR-003: Each message of a report is recorded on its own.
            for (Outcome outcome : outcomes) {
                DeliveryRow delivery = deliveries.get(outcome.messageId());
                if (delivery == null) {
                    // UC-002 A2: The message was not handed to the Subscriber.
                    recorded.add(new RecordedOutcome(outcome.messageId(), null, false, false));
                    continue;
                }
                DeliveryState state = record(delivery, outcome);
                recorded.add(new RecordedOutcome(outcome.messageId(), state, true, !delivery.state().finished()));
                deliveries.put(outcome.messageId(), new DeliveryRow(delivery.id(), delivery.messageId(), state,
                        delivery.retries() + (outcome.kind() == Outcome.Kind.FAILURE && !delivery.state().finished()
                                ? 1 : 0), delivery.retryDelayMs(), delivery.maxRetryDelayMs(), delivery.maxRetries()));
            }
            return recorded;
        });
    }

    /**
     * UC-004 A10: records a failed attempt with the error for each held delivery, in the unit of work of the
     * caller, as a reported failure does.
     */
    void recordFailures(long subscriberId, List<UUID> messageIds, String error) {
        for (DeliveryRow delivery : repository.holdDeliveries(subscriberId, messageIds).values()) {
            if (!delivery.state().finished()) {
                fail(delivery, error);
            }
        }
    }

    private DeliveryState record(DeliveryRow delivery, Outcome outcome) {
        // UC-002 BR-005: Complete, Failed, and Discarded are end states; A4 leaves such a delivery unchanged.
        if (delivery.state().finished()) {
            return delivery.state();
        }
        return switch (outcome.kind()) {
            case ACKNOWLEDGE -> {
                // UC-002 BR-004: A delivery becomes Complete when the Subscriber acknowledges it.
                repository.complete(List.of(delivery.id()));
                yield DeliveryState.COMPLETE;
            }
            case FAILURE -> fail(delivery, errorOrDefault(outcome.error(), NO_ERROR));
            case DISCARD -> {
                // UC-002 A7: The reason is the error of the Discarded delivery; no attempt is recorded.
                repository.discard(delivery.id(), errorOrDefault(outcome.error(), NO_REASON));
                yield DeliveryState.DISCARDED;
            }
        };
    }

    private DeliveryState fail(DeliveryRow delivery, String error) {
        RetrySettings settings = globalRetrySettings.forType(delivery.retryDelayMs(), delivery.maxRetryDelayMs(),
                delivery.maxRetries());
        // UC-002 A6: A failure at the maximum retries of the message type makes the delivery Failed.
        boolean failed = delivery.retries() >= settings.maxRetries();
        // UC-002 BR-007: The retry time is the time of the failure plus the current delay.
        repository.recordFailure(delivery.id(), error, failed, settings.delayAfter(delivery.retries()));
        return failed ? DeliveryState.FAILED : DeliveryState.RETRY;
    }

    // UC-002 BR-009: At most 2,000 characters; a missing error or reason gets its default text.
    static String errorOrDefault(String error, String fallback) {
        if (error == null || error.isBlank()) {
            return fallback;
        }
        return error.codePointCount(0, error.length()) <= MAX_ERROR_LENGTH ? error
                : error.substring(0, error.offsetByCodePoints(0, MAX_ERROR_LENGTH));
    }
}
