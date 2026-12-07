package org.infosmid.outbox;

import org.infosmid.outbox.EventRejectedException.Rejection;
import org.infosmid.outbox.JdbcOutboxMessageRepository.MessageTypeRecord;
import org.infosmid.outbox.JdbcOutboxMessageRepository.NewMessage;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.unit.DataSize;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Publishes events to the outbox (UC-001 Publish Events).
 *
 * <p>The publisher checks every event of a submission before it stores any of them. It then
 * stores the messages in the unit of work of the Publishing Application, or in a unit of work of
 * its own when none is active. It announces new messages only after the commit.
 */
public final class JdbcOutboxPublisher implements OutboxPublisher {

    static final int MAX_CORRELATION_ID_LENGTH = 255;

    static final int MAX_PROPERTY_NAME_LENGTH = 128;

    static final int MAX_PROPERTY_VALUE_LENGTH = 4000;

    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    private final JdbcOutboxMessageRepository repository;
    private final TransactionTemplate ownUnitOfWork;
    private final DataSize messageSizeLimit;
    private final ObjectProvider<OutboxSignal> signals;

    public JdbcOutboxPublisher(JdbcOutboxMessageRepository repository, PlatformTransactionManager transactionManager,
            DataSize messageSizeLimit, ObjectProvider<OutboxSignal> signals) {
        this.repository = repository;
        this.ownUnitOfWork = new TransactionTemplate(transactionManager);
        this.messageSizeLimit = messageSizeLimit;
        this.signals = signals;
    }

    /**
     * UC-001 steps 2 to 6: publishes one event; A1, A2, A3, A4, and A8 refuse it.
     */
    @Override
    public PublishedMessage publish(OutboxEvent event) {
        return publishAll(List.of(event)).getFirst();
    }

    /**
     * UC-001 steps 2 to 6: publishes the events as a whole; A1, A2, A3, A4, and A8 refuse all of them,
     * A6 commits them in a unit of work of the outbox, and A7 stores nothing.
     */
    @Override
    public List<PublishedMessage> publishAll(Collection<OutboxEvent> events) {
        // UC-001 A7: An empty collection stores and announces nothing.
        if (events == null || events.isEmpty()) {
            return List.of();
        }
        List<OutboxEvent> submission = List.copyOf(events);
        // UC-001 BR-001: The outbox joins the active unit of work and never commits on its own.
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            return store(submission);
        }
        // UC-001 A6: Without a unit of work, the events of the submission commit together.
        return ownUnitOfWork.execute(status -> store(submission));
    }

    private List<PublishedMessage> store(List<OutboxEvent> submission) {
        // UC-001 BR-012: Every event is checked before any of them is stored.
        List<NewMessage> messages = check(submission);
        // UC-001 BR-008: Publishing only stores the messages; it creates no delivery.
        Map<UUID, Instant> receivedAt = repository.insert(messages);
        // UC-001 BR-009: Announce new messages only after the unit of work commits.
        announceAfterCommit();
        List<PublishedMessage> published = new ArrayList<>(messages.size());
        for (NewMessage message : messages) {
            published.add(new PublishedMessage(message.id(), message.correlationId(), receivedAt.get(message.id())));
        }
        return published;
    }

    /**
     * UC-001 step 3: checks every event and makes the messages to store.
     *
     * @throws EventRejectedException when one or more events are refused
     */
    private List<NewMessage> check(List<OutboxEvent> submission) {
        Set<String> names = new HashSet<>();
        for (OutboxEvent event : submission) {
            if (event != null && event.messageType() != null) {
                names.add(event.messageType());
            }
        }
        Map<String, MessageTypeRecord> types = repository.findMessageTypes(names);
        List<Rejection> rejections = new ArrayList<>();
        List<NewMessage> messages = new ArrayList<>(submission.size());
        for (int index = 0; index < submission.size(); index++) {
            OutboxEvent event = submission.get(index);
            List<String> reasons = new ArrayList<>();
            NewMessage message = checkEvent(event, types, reasons);
            String messageType = event == null ? null : event.messageType();
            for (String reason : reasons) {
                rejections.add(new Rejection(index, messageType, reason));
            }
            if (reasons.isEmpty()) {
                messages.add(message);
            }
        }
        // UC-001 BR-012: One refused event refuses every event of the submission.
        if (!rejections.isEmpty()) {
            throw new EventRejectedException(rejections);
        }
        return messages;
    }

    private NewMessage checkEvent(OutboxEvent event, Map<String, MessageTypeRecord> types, List<String> reasons) {
        if (event == null) {
            reasons.add("the event is missing");
            return null;
        }
        MessageTypeRecord type = checkMessageType(event.messageType(), types, reasons);
        checkPayload(event.payload(), reasons);
        checkCorrelationId(event.correlationId(), reasons);
        checkProperties(event.properties(), reasons);
        if (!reasons.isEmpty()) {
            return null;
        }
        int size = size(event);
        // UC-001 BR-011: A message is not larger than the message size limit of its message type.
        long limit = type.messageSizeLimitBytes() != null ? type.messageSizeLimitBytes()
                : messageSizeLimit.toBytes();
        if (size > limit) {
            reasons.add("the event is " + size + " bytes and exceeds the message size limit of " + limit + " bytes");
            return null;
        }
        UUID id = MessageIds.next();
        // UC-001 BR-006: Without a correlation id, the message id is the correlation id.
        String correlationId = event.correlationId() != null ? event.correlationId() : id.toString();
        return new NewMessage(id, type.id(), correlationId, event.payload(), size, event.properties());
    }

    // UC-001 BR-003: Every event names a registered message type that is not deactivated.
    private static MessageTypeRecord checkMessageType(String name, Map<String, MessageTypeRecord> types,
            List<String> reasons) {
        if (name == null || name.isBlank()) {
            reasons.add("the message type is missing");
            return null;
        }
        MessageTypeRecord type = types.get(name);
        if (type == null) {
            reasons.add("the message type " + name + " is not registered");
            return null;
        }
        // UC-005 BR-006: A deactivated message type refuses new messages.
        if (type.deactivated()) {
            reasons.add("the message type " + name + " is deactivated");
            return null;
        }
        return type;
    }

    // UC-001 BR-005: The payload is a valid JSON document.
    private static void checkPayload(String payload, List<String> reasons) {
        if (payload == null || payload.isBlank()) {
            reasons.add("the payload is missing");
            return;
        }
        try {
            JSON.readTree(payload);
        } catch (JacksonException e) {
            reasons.add("the payload is not a valid JSON document");
        }
    }

    // UC-001 BR-006: The correlation id is optional and at most 255 characters.
    private static void checkCorrelationId(String correlationId, List<String> reasons) {
        if (correlationId != null && length(correlationId) > MAX_CORRELATION_ID_LENGTH) {
            reasons.add("the correlation id is longer than " + MAX_CORRELATION_ID_LENGTH + " characters");
        }
    }

    // UC-001 BR-007: Names and values are required, within their limits, and a name occurs once.
    private static void checkProperties(List<OutboxProperty> properties, List<String> reasons) {
        Set<String> seen = new HashSet<>();
        for (int position = 0; position < properties.size(); position++) {
            OutboxProperty property = properties.get(position);
            String name = property == null ? null : property.name();
            if (name == null || name.isEmpty()) {
                reasons.add("property " + position + " has no name");
                continue;
            }
            if (length(name) > MAX_PROPERTY_NAME_LENGTH) {
                reasons.add("property " + position + " has a name longer than " + MAX_PROPERTY_NAME_LENGTH
                        + " characters");
            } else if (!seen.add(name)) {
                // UC-001 A4: A property name is repeated within the event.
                reasons.add("the property name " + name + " occurs more than once");
            }
            if (property.value() == null) {
                reasons.add("the property " + name + " has no value");
            } else if (length(property.value()) > MAX_PROPERTY_VALUE_LENGTH) {
                reasons.add("the property " + name + " has a value longer than " + MAX_PROPERTY_VALUE_LENGTH
                        + " characters");
            }
        }
    }

    // UC-001 BR-011: The size is the uncompressed payload with the names and values of the properties.
    private static int size(OutboxEvent event) {
        int size = utf8Length(event.payload());
        for (OutboxProperty property : event.properties()) {
            size += utf8Length(property.name()) + utf8Length(property.value());
        }
        return size;
    }

    private static int utf8Length(String text) {
        return text.getBytes(StandardCharsets.UTF_8).length;
    }

    /** UC-001 BR-007: Lengths count characters, not storage units. */
    private static int length(String text) {
        return text.codePointCount(0, text.length());
    }

    /**
     * UC-001 step 8: announces the new messages to the outbox relay and the waiting subscribe calls
     * after the commit; a rolled back unit of work announces nothing (UC-001 A5).
     */
    private void announceAfterCommit() {
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                signals.orderedStream().forEach(OutboxSignal::signal);
            }
        });
    }
}
