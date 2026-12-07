package org.infosmid.outbox;

import org.infosmid.outbox.JdbcDeliveryRepository.ReadyMessage;
import org.infosmid.outbox.JdbcDeliveryRepository.SubscriberRow;
import org.infosmid.outbox.JdbcOutboxMessageRepository.MessageTypeRecord;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Records the subscriptions of direct Subscribers and hands them their messages (UC-004 Manage Subscriptions).
 */
public class SubscriptionService {

    static final int MAX_SUBSCRIBER_NAME_LENGTH = 128;
    static final int MAX_CORRELATION_ID_LENGTH = 255;
    static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30);
    /** The most rows one hand-over reads when the call gives no maximum number of messages. */
    static final int READ_LIMIT = 1000;

    private final JdbcDeliveryRepository repository;
    private final JdbcOutboxMessageRepository messageTypes;
    private final DeliveryService deliveries;
    private final SubscriptionWaiter waiter;
    private final long globalReplySizeLimit;
    private final Duration reservationGrace;
    private final Duration pollInterval;
    private final TransactionTemplate unitOfWork;

    public SubscriptionService(JdbcDeliveryRepository repository, JdbcOutboxMessageRepository messageTypes,
            DeliveryService deliveries, SubscriptionWaiter waiter, long globalReplySizeLimit,
            Duration reservationGrace, Duration pollInterval, PlatformTransactionManager transactionManager) {
        this.repository = repository;
        this.messageTypes = messageTypes;
        this.deliveries = deliveries;
        this.waiter = waiter;
        this.globalReplySizeLimit = globalReplySizeLimit;
        this.reservationGrace = reservationGrace;
        this.pollInterval = pollInterval;
        this.unitOfWork = new TransactionTemplate(transactionManager);
    }

    /**
     * UC-004 steps 1 to 7: records the subscription and hands over the ready messages, waiting up to the timeout
     * (A5, A6); A1, A2, and A4 refuse the call, A3 updates the subscription, A7 to A10 decide the hand-over.
     *
     * @param writer writes the reply to the Subscriber inside the unit of work of the hand-over
     * @return the messages handed over; empty when the timeout passed (A6)
     */
    public List<HandedOverMessage> subscribe(Subscribe command, ReplyWriter writer) {
        // UC-004 step 2: The System validates the subscription criteria.
        Map<String, MessageTypeRecord> types = validate(command);
        // UC-004 BR-006: Without a timeout, the call waits at most 30 seconds.
        Duration timeout = command.timeout() != null ? command.timeout() : DEFAULT_TIMEOUT;
        String owner = UUID.randomUUID().toString();
        long[] reservation = unitOfWork.execute(status -> reserveAndRecord(command, types, timeout, owner));
        long subscriberId = reservation[0];
        try {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (true) {
                long seen = waiter.generation();
                List<HandedOverMessage> reply = unitOfWork.execute(status -> handOver(subscriberId, command,
                        writer, false, status));
                if (!reply.isEmpty()) {
                    return reply;
                }
                long left = (deadline - System.nanoTime()) / 1_000_000L;
                if (left <= 0) {
                    // UC-004 A6: The timeout passed; the System hands nothing to the Subscriber.
                    return unitOfWork.execute(status -> handOver(subscriberId, command, writer, true, status));
                }
                // UC-004 A5: Wait for new messages, the next retry time, or the timeout.
                waiter.await(seen, Math.min(left, waitMillis(subscriberId)));
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("The subscribe call was interrupted.", e);
        } finally {
            // UC-004 step 7: The System releases the Subscriber for its next call.
            unitOfWork.executeWithoutResult(status -> repository.release(subscriberId, owner, reservation[1]));
        }
    }

    /** UC-004 steps 3 and 4, A3, A4: reserves the Subscriber and records the subscription. */
    private long[] reserveAndRecord(Subscribe command, Map<String, MessageTypeRecord> types, Duration timeout,
            String owner) {
        long messageAge = command.messageAge() == null ? 0 : command.messageAge().toMillis();
        SubscriberRow existing = repository.findDirectSubscriber(command.subscriberName()).orElse(null);
        long subscriberId;
        if (existing == null) {
            // UC-004 BR-003: The starting point is the time of the first call less the message age.
            subscriberId = repository.createDirectSubscriber(command.subscriberName(), command.correlationId(),
                    command.autoAcknowledge(), messageAge)
                    .orElseThrow(() -> new SubscriberBusyException(command.subscriberName()));
        } else {
            subscriberId = existing.id();
        }
        // UC-004 BR-005: One call at a time; the reservation expires 30 seconds after the timeout.
        long epoch = repository.reserve(subscriberId, owner, timeout.plus(reservationGrace).toMillis())
                .orElseThrow(() -> new SubscriberBusyException(command.subscriberName()));
        if (existing != null) {
            // UC-004 BR-004: Each call replaces the criteria and keeps the starting point and the deliveries.
            repository.updateCriteria(subscriberId, command.correlationId(), command.autoAcknowledge());
        }
        List<Long> typeIds = new ArrayList<>();
        types.values().forEach(type -> typeIds.add(type.id()));
        repository.replaceMessageTypes(subscriberId, typeIds);
        return new long[]{subscriberId, epoch};
    }

    /**
     * UC-004 steps 5 and 6, A7 to A10: hands the ready messages over in one unit of work (BR-011).
     *
     * @param last whether the timeout passed; the reply is then written even when it is empty
     */
    private List<HandedOverMessage> handOver(long subscriberId, Subscribe command, ReplyWriter writer, boolean last,
            TransactionStatus status) {
        List<ReadyMessage> ready = select(subscriberId, command.maxMessages());
        if (ready.isEmpty() && !last) {
            return List.of();
        }
        List<Long> deliveryIds = new ArrayList<>();
        for (ReadyMessage message : ready) {
            // UC-004 step 6: A Pending delivery for a message handed over for the first time.
            deliveryIds.add(message.deliveryId() != null ? message.deliveryId()
                    : repository.insertPending(message.id(), subscriberId));
        }
        Map<UUID, List<OutboxProperty>> properties = repository.findProperties(ready.stream()
                .map(ReadyMessage::id).toList());
        List<HandedOverMessage> reply = new ArrayList<>(ready.size());
        for (ReadyMessage message : ready) {
            reply.add(new HandedOverMessage(message.id(), message.messageType(), message.correlationId(),
                    message.receivedAt(), message.payload(), properties.getOrDefault(message.id(), List.of())));
        }
        try {
            writer.write(reply);
        } catch (ReplyTimeoutException e) {
            // UC-004 A10: Every delivery of the reply goes to Retry with the error "timeout".
            deliveries.recordFailures(subscriberId, reply.stream().map(HandedOverMessage::messageId).toList(),
                    "timeout");
            return reply;
        } catch (IOException e) {
            // UC-004 A9: The reply cannot be written; the unit of work is undone.
            status.setRollbackOnly();
            throw new UncheckedIOException(e);
        }
        // UC-004 A7: With automatic acknowledgement, the deliveries become Complete after the whole reply is written.
        if (command.autoAcknowledge()) {
            repository.complete(deliveryIds);
        }
        return reply;
    }

    /**
     * UC-004 step 5 and BR-009: the ready messages, oldest first, that the reply holds: at most the maximum number
     * of messages, within the reply size limits, without the messages whose delivery a report holds.
     */
    private List<ReadyMessage> select(long subscriberId, int maxMessages) {
        List<ReadyMessage> candidates = repository.findReady(subscriberId, maxMessages > 0 ? maxMessages : READ_LIMIT);
        List<Long> existing = candidates.stream().map(ReadyMessage::deliveryId)
                .filter(java.util.Objects::nonNull).toList();
        // UC-002 BR-010: A delivery that a report holds is not handed over again.
        Set<Long> free = repository.holdIfFree(existing);
        Map<String, Long> used = new HashMap<>();
        List<ReadyMessage> reply = new ArrayList<>();
        for (ReadyMessage message : candidates) {
            if (message.deliveryId() != null && !free.contains(message.deliveryId())) {
                continue;
            }
            // UC-004 BR-009: A type with its own reply size limit, or the global limit shared by the others.
            String group = message.replySizeLimitBytes() != null ? message.messageType() : "";
            long limit = message.replySizeLimitBytes() != null ? message.replySizeLimitBytes() : globalReplySizeLimit;
            long size = used.getOrDefault(group, 0L) + message.sizeBytes();
            if (size > limit) {
                // UC-004 BR-010, A8: The oldest message alone over its limit is handed over on its own.
                if (reply.isEmpty()) {
                    reply.add(message);
                }
                break;
            }
            used.put(group, size);
            reply.add(message);
        }
        return reply;
    }

    private long waitMillis(long subscriberId) {
        long poll = pollInterval.toMillis();
        return repository.findNextRetryTime(subscriberId)
                .map(next -> Math.max(1, Math.min(poll, Duration.between(Instant.now(), next).toMillis())))
                .orElse(poll);
    }

    /** UC-004 step 2, A1, A2. */
    private Map<String, MessageTypeRecord> validate(Subscribe command) {
        List<String> problems = new ArrayList<>();
        String name = command.subscriberName();
        if (name == null || name.isBlank()) {
            problems.add("the subscriber name is required");
        } else if (name.length() > MAX_SUBSCRIBER_NAME_LENGTH) {
            problems.add("the subscriber name must be at most " + MAX_SUBSCRIBER_NAME_LENGTH + " characters");
        }
        if (command.correlationId() != null && command.correlationId().length() > MAX_CORRELATION_ID_LENGTH) {
            problems.add("the correlation id must be at most " + MAX_CORRELATION_ID_LENGTH + " characters");
        }
        if (command.messageAge() != null && command.messageAge().isNegative()) {
            problems.add("the message age must not be negative");
        }
        if (command.timeout() != null && command.timeout().isNegative()) {
            problems.add("the timeout must not be negative");
        }
        // UC-004 BR-002: At least one message type is required without a correlation id (A1).
        if (command.messageTypes().isEmpty() && command.correlationId() == null) {
            problems.add("at least one message type is required without a correlation id");
        }
        Map<String, MessageTypeRecord> types = messageTypes.findMessageTypes(command.messageTypes());
        for (String type : command.messageTypes()) {
            // UC-004 A2: A named message type is not registered.
            if (!types.containsKey(type)) {
                problems.add("the message type " + type + " is not registered");
            }
        }
        if (!problems.isEmpty()) {
            throw new InvalidSubscriptionException(problems);
        }
        return types;
    }
}
