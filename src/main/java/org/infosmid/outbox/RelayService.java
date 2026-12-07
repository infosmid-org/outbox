package org.infosmid.outbox;

import org.infosmid.outbox.JdbcOutboxRelayRepository.DestinationInfo;
import org.infosmid.outbox.JdbcOutboxRelayRepository.DueOldSubscriberDelivery;
import org.infosmid.outbox.JdbcOutboxRelayRepository.MessageTypeWithDestinations;
import org.infosmid.outbox.JdbcOutboxRelayRepository.TrackedReadyMessage;
import org.infosmid.outbox.JdbcOutboxRelayRepository.UntrackedReadyMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Coordinates and dispatches messages to relay handlers (UC-003 Run Outbox Relay).
 */
public class RelayService {

    private static final Logger log = LoggerFactory.getLogger(RelayService.class);

    private final JdbcOutboxRelayRepository repository;
    private final RelayHandlerImplementations handlerImplementations;
    private final RetrySettings globalRetrySettings;
    private final Duration relayMessageAge;
    private final TransactionTemplate unitOfWork;

    private final Map<HandlerKey, RelayHandler> preparedHandlers = new ConcurrentHashMap<>();
    private volatile long untrackedSubscriberId;
    private volatile boolean initialized;

    public RelayService(JdbcOutboxRelayRepository repository,
                        RelayHandlerImplementations handlerImplementations,
                        RetrySettings globalRetrySettings,
                        Duration relayMessageAge,
                        PlatformTransactionManager transactionManager) {
        this.repository = repository;
        this.handlerImplementations = handlerImplementations;
        this.globalRetrySettings = globalRetrySettings;
        this.relayMessageAge = relayMessageAge;
        this.unitOfWork = new TransactionTemplate(transactionManager);
    }

    /**
     * UC-003 steps 2 to 4: reads registered message types and configured relay handler implementations, prepares
     * relay handlers, registers subscribers, and updates start points when implementations change between tracked
     * and untracked (A8); A2 refuses startup when a destination type has no configured implementation.
     */
    public synchronized void initialize() {
        // UC-003 BR-004: Untracked relay handlers share one subscriber registered by the outbox relay.
        this.untrackedSubscriberId = repository.findOrCreateSubscriber(
                JdbcMessageTypeRepository.UNTRACKED_SUBSCRIBER_NAME,
                JdbcMessageTypeRepository.UNTRACKED_SUBSCRIBER_KIND);

        // UC-003 step 2: System reads the registered message types and the relay handler implementation configured.
        List<MessageTypeWithDestinations> messageTypes = repository.readRegisteredMessageTypes();
        for (MessageTypeWithDestinations type : messageTypes) {
            configureType(type);
        }
        this.initialized = true;
        log.info("RelayService initialized: {} message types configured", messageTypes.size());
    }

    /**
     * UC-003 A3: reloads registered message types, prepares newly needed relay handlers, and adjusts destinations
     * after message types or destinations were added or changed.
     */
    public synchronized void reloadMessageTypes() {
        log.info("Reloading message types in RelayService (UC-003 A3)");
        initialize();
    }

    /**
     * UC-003 steps 6 to 8: finds a ready message or a due delivery of an old subscriber, reserves it with row-level
     * locking (C-003, BR-009), hands it over to the appropriate relay handler(s), and records the outcome (A4, A5,
     * A6, A7, A9).
     *
     * @return {@code true} if a work item was found and processed, {@code false} if no work was available
     */
    public boolean relayOne() {
        if (!initialized) {
            initialize();
        }

        // Priority 1: UC-003 A9 - open delivery of an old subscriber is due.
        Boolean oldProcessed = unitOfWork.execute(status -> processOldSubscriberDueDelivery());
        if (Boolean.TRUE.equals(oldProcessed)) {
            return true;
        }

        // Priority 2: UC-003 step 6 to 8 - message ready for a tracked relay handler.
        Boolean trackedProcessed = unitOfWork.execute(status -> processTrackedReadyMessage());
        if (Boolean.TRUE.equals(trackedProcessed)) {
            return true;
        }

        // Priority 3: UC-003 step 6 to 8 (A4) - message ready for untracked relay handlers.
        Boolean untrackedProcessed = unitOfWork.execute(status -> processUntrackedReadyMessage());
        return Boolean.TRUE.equals(untrackedProcessed);
    }

    // UC-003 step 2, step 3, step 4, A2, A8
    private void configureType(MessageTypeWithDestinations type) {
        for (String destStr : type.destinationTypes()) {
            DestinationType dest = DestinationType.parse(destStr);
            if (dest == null) {
                continue;
            }
            // UC-003 A2: A message type names a destination type for which no relay handler implementation is configured.
            RelayHandlerImplementation impl = handlerImplementations.find(dest.kind())
                    .orElseThrow(() -> new NoRelayHandlerException(type.name(), destStr));

            // UC-003 BR-002, BR-003: There is one relay handler for each destination; prepared on demand.
            String effectiveName = dest.name() != null ? dest.name() : type.deliveryChannel();
            getOrCreateHandler(dest.kind(), effectiveName);

            // UC-003 BR-004: Tracked relay handler has its own subscriber; untracked share one subscriber.
            long expectedSubscriberId;
            if (impl.tracked()) {
                String subName = MessageTypeService.subscriberName(effectiveName);
                expectedSubscriberId = repository.findOrCreateSubscriber(subName, dest.kind().name());
            } else {
                expectedSubscriberId = untrackedSubscriberId;
            }

            // UC-003 A8: Relay handler implementation changed between tracked and untracked.
            for (JdbcOutboxRelayRepository.DestinationRow destRow : type.destinations()) {
                if (destRow.kind() == dest.kind() && java.util.Objects.equals(destRow.name(), dest.name())) {
                    if (destRow.subscriberId() != expectedSubscriberId) {
                        // UC-003 BR-011: Destination start point is the time of this start less the relay message age.
                        long ageMillis = relayMessageAge != null ? relayMessageAge.toMillis() : 0;
                        Instant newStartPoint = Instant.now().minusMillis(ageMillis);
                        repository.updateDestinationSubscriberAndStartPoint(destRow.id(), expectedSubscriberId,
                                newStartPoint);
                    }
                }
            }
        }
    }

    // UC-003 A9: Open delivery of an old subscriber is due.
    private boolean processOldSubscriberDueDelivery() {
        DueOldSubscriberDelivery due = repository.findOldSubscriberDueDelivery().orElse(null);
        if (due == null) {
            return false;
        }

        RetrySettings settings = globalRetrySettings.forType(due.typeRetryDelayMs(), due.typeMaxRetryDelayMs(),
                due.typeMaxRetries());
        int currentRetries = due.retries();
        int nextRetries = currentRetries + 1;
        // UC-003 BR-011, A9: becomes Failed at the maximum retries of its message type.
        boolean failed = currentRetries >= settings.maxRetries();
        long delayMillis = settings.delayAfter(currentRetries);
        String error = "The destination got a different subscriber";

        repository.recordOldSubscriberFailure(due.deliveryId(), nextRetries, error, failed, delayMillis);
        return true;
    }

    // UC-003 step 6, step 7, step 8, A5, A6, A7
    private boolean processTrackedReadyMessage() {
        // UC-003 step 6, BR-007, BR-009, C-003: row-level locking with SKIP LOCKED.
        TrackedReadyMessage ready = repository.findTrackedReadyMessage().orElse(null);
        if (ready == null) {
            return false;
        }

        List<OutboxProperty> properties = repository.findProperties(ready.messageId());
        HandedOverMessage message = new HandedOverMessage(
                ready.messageId(),
                ready.messageType(),
                ready.correlationId(),
                ready.createdAt(),
                ready.payload(),
                properties
        );

        String effectiveName = ready.destinationName() != null ? ready.destinationName() : ready.deliveryChannel();
        RelayHandler handler = getOrCreateHandler(ready.destinationKind(), effectiveName);

        try {
            // UC-003 step 7: Relay worker hands the message to that relay handler.
            // UC-003 BR-010: What a relay handler does is specified elsewhere.
            handler.handle(message);

            // UC-003 step 8: Relay handler accepts the message; System records the delivery as Complete.
            // UC-003 BR-005: Acceptance is the acknowledgement. Handing over and recording happen in one unit of work.
            repository.recordTrackedSuccess(ready.messageId(), ready.subscriberId(), ready.deliveryId());
        } catch (Exception ex) {
            // UC-003 A5: Relay handler rejects the message.
            int currentRetries = ready.deliveryRetries() != null ? ready.deliveryRetries() : 0;
            int nextRetries = currentRetries + 1;
            RetrySettings settings = globalRetrySettings.forType(ready.typeRetryDelayMs(), ready.typeMaxRetryDelayMs(),
                    ready.typeMaxRetries());
            // UC-003 A6: Delivery reaches the maximum retries of its message type.
            boolean failed = currentRetries >= settings.maxRetries();
            String error = DeliveryService.errorOrDefault(ex.getMessage(), DeliveryService.NO_ERROR);
            long delayMillis = settings.delayAfter(currentRetries);

            // UC-003 BR-006: Rejected message offered again at retry time, becomes Failed at max retries.
            repository.recordTrackedFailure(ready.messageId(), ready.subscriberId(), ready.deliveryId(),
                    nextRetries, error, failed, delayMillis);
        }
        return true;
    }

    // UC-003 step 6, step 7 (A4), step 8, BR-004
    private boolean processUntrackedReadyMessage() {
        // UC-003 BR-004: All untracked relay handlers share one subscriber.
        UntrackedReadyMessage ready = repository.findUntrackedReadyMessage(untrackedSubscriberId).orElse(null);
        if (ready == null) {
            return false;
        }

        List<DestinationInfo> destinations = repository.findUntrackedDestinations(ready.messageTypeId(),
                ready.createdAt());
        List<OutboxProperty> properties = repository.findProperties(ready.messageId());
        HandedOverMessage message = new HandedOverMessage(
                ready.messageId(),
                ready.messageType(),
                ready.correlationId(),
                ready.createdAt(),
                ready.payload(),
                properties
        );

        boolean allSucceeded = true;
        String error = null;
        for (DestinationInfo dest : destinations) {
            String effectiveName = dest.name() != null ? dest.name() : ready.deliveryChannel();
            RelayHandler handler = getOrCreateHandler(dest.kind(), effectiveName);
            try {
                // UC-003 step 7 (A4): Relay worker hands the message to every untracked relay handler.
                handler.handle(message);
            } catch (Exception ex) {
                // UC-003 A4 step 2: one of them did not accept; delivery recorded as Failed with error.
                allSucceeded = false;
                error = DeliveryService.errorOrDefault(ex.getMessage(), DeliveryService.NO_ERROR);
                break;
            }
        }

        // UC-003 step 8, A4 step 2, BR-004: Delivery is created Complete or Failed; never retried.
        repository.recordUntrackedOutcome(ready.messageId(), untrackedSubscriberId, allSucceeded, error);
        return true;
    }

    // UC-003 BR-002, BR-003: Relay handlers are prepared on demand and cached.
    private RelayHandler getOrCreateHandler(DestinationKind kind, String destinationName) {
        return preparedHandlers.computeIfAbsent(new HandlerKey(kind, destinationName), k -> {
            RelayHandlerImplementation impl = handlerImplementations.find(kind)
                    .orElseThrow(() -> new IllegalStateException("No relay handler implementation for kind " + kind));
            return impl.prepare(destinationName);
        });
    }

    private record HandlerKey(DestinationKind kind, String name) {
    }
}
