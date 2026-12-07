package org.infosmid.outbox;

import org.infosmid.outbox.JdbcMessageTypeRepository.DestinationRow;
import org.infosmid.outbox.JdbcMessageTypeRepository.MessageTypeRow;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Manages the message types of the message registry (UC-005 Manage Message Types).
 *
 * <p>Every change runs in one unit of work and is announced within the outbox after the commit (UC-005 step 5).
 */
public class MessageTypeService {

    static final int MAX_NAME_LENGTH = 128;
    static final int MAX_OWNER_LENGTH = 128;
    static final int MAX_DELIVERY_CHANNEL_LENGTH = 255;
    static final int MAX_DESTINATION_TYPES_LENGTH = 4000;
    static final int MAX_DESTINATION_NAME_LENGTH = 2048;
    static final int MAX_SUBSCRIBER_NAME_LENGTH = 128;
    static final int SUBSCRIBER_NAME_HEAD_LENGTH = 60;

    private final JdbcMessageTypeRepository repository;
    private final RelayHandlerImplementations handlers;
    private final Duration relayMessageAge;
    private final TransactionTemplate unitOfWork;

    public MessageTypeService(JdbcMessageTypeRepository repository, RelayHandlerImplementations handlers,
            Duration relayMessageAge, PlatformTransactionManager transactionManager) {
        this.repository = repository;
        this.handlers = handlers;
        this.relayMessageAge = relayMessageAge == null ? Duration.ZERO : relayMessageAge;
        this.unitOfWork = new TransactionTemplate(transactionManager);
    }

    /**
     * UC-005 steps 1 to 6: registers a message type, or updates it when its owner registers it again (A3);
     * A1 and A2 refuse it.
     */
    public MessageType register(RegisterMessageType command) {
        return unitOfWork.execute(status -> {
            repository.lockRegistry();
            // UC-005 step 2: The System validates the definition.
            List<DestinationType> destinations = validate(command);
            // UC-005 BR-007, A2: A prefix must not overlap a prefix of another owner.
            String prefix = MessageTypePrefix.of(command.name());
            for (String otherName : repository.findNamesOfOtherOwners(command.owner())) {
                String otherPrefix = MessageTypePrefix.of(otherName);
                if (MessageTypePrefix.overlap(prefix, otherPrefix)) {
                    throw new MessageTypePrefixTakenException(otherPrefix);
                }
            }
            // UC-005 BR-001: Only the owner updates its message type. A name that another owner registered has
            // an overlapping prefix, so A2 above refuses it; an existing message type here is the owner's own.
            MessageTypeRow existing = repository.findByName(command.name()).orElse(null);
            MessageTypeRow row = toRow(existing == null ? 0 : existing.id(), command);
            long id;
            if (existing == null) {
                // UC-005 step 4: The System registers the message type with the owner.
                id = repository.insert(row);
            } else {
                // UC-005 A3: The new definition replaces the old one.
                id = existing.id();
                repository.update(row);
            }
            reconcileDestinations(id, command.deliveryChannel(), destinations);
            // UC-005 BR-009: The changes apply from the next use, after the relay reloads the definitions.
            repository.announceChange();
            return read(command.name());
        });
    }

    /** UC-005 A4, A7: the owner deactivates one of its message types; A6 refuses it. */
    public MessageType deactivate(String name, String owner) {
        return unitOfWork.execute(status -> {
            MessageTypeRow row = owned(name, owner);
            // UC-005 BR-010: Deactivating a deactivated type changes nothing.
            if (row.deactivatedAt() != null) {
                return read(name);
            }
            // UC-005 BR-006: A deactivated message type stays in the registry.
            repository.deactivate(row.id());
            repository.announceChange();
            return read(name);
        });
    }

    /** UC-005 A5, A7: the owner reactivates one of its message types; A6 refuses it. */
    public MessageType reactivate(String name, String owner) {
        return unitOfWork.execute(status -> {
            MessageTypeRow row = owned(name, owner);
            // UC-005 BR-010: Reactivating an active type changes nothing.
            if (row.deactivatedAt() == null) {
                return read(name);
            }
            repository.reactivate(row.id());
            repository.announceChange();
            return read(name);
        });
    }

    // UC-005 BR-001: Only its owner deactivates or reactivates a message type.
    private MessageTypeRow owned(String name, String owner) {
        MessageTypeRow row = repository.findByName(name).orElse(null);
        if (row == null || !row.owner().equals(owner)) {
            throw new MessageTypeNotOwnedException(name);
        }
        return row;
    }

    /** UC-005 step 2: checks the rules of BR-002 to BR-005 and names every rule broken (A1). */
    private List<DestinationType> validate(RegisterMessageType command) {
        List<String> broken = new ArrayList<>();
        // UC-005 BR-002: The name identifies the message type and is at most 128 characters.
        requireText(command.name(), "name", MAX_NAME_LENGTH, broken);
        // UC-005 BR-001: Every message type has one owner.
        requireText(command.owner(), "owner", MAX_OWNER_LENGTH, broken);
        // UC-005 BR-003: The delivery channel is at most 255 characters.
        requireText(command.deliveryChannel(), "delivery channel", MAX_DELIVERY_CHANNEL_LENGTH, broken);
        List<DestinationType> destinations = validateDestinationTypes(command.destinationTypes(), broken);
        // UC-005 BR-004: The retention period is a whole number of days, at least 1.
        if (command.retentionDays() == null) {
            broken.add("the retention period is required");
        } else if (command.retentionDays() < 1) {
            broken.add("the retention period must be at least 1 day");
        }
        validateSettings(command, broken);
        if (!broken.isEmpty()) {
            throw new InvalidMessageTypeException(broken);
        }
        return destinations;
    }

    // UC-005 BR-003: One or more destination types of the valid forms, with a relay handler implementation.
    private List<DestinationType> validateDestinationTypes(List<String> types, List<String> broken) {
        if (types.isEmpty()) {
            broken.add("at least one destination type is required");
            return List.of();
        }
        if (String.join(",", types).length() > MAX_DESTINATION_TYPES_LENGTH) {
            broken.add("the destination types together must be at most " + MAX_DESTINATION_TYPES_LENGTH
                    + " characters");
        }
        List<DestinationType> destinations = new ArrayList<>();
        Set<DestinationType> seen = new HashSet<>();
        int internal = 0;
        for (String text : types) {
            DestinationType destination = DestinationType.parse(text);
            if (destination == null) {
                broken.add("the destination type " + text + " is not of a valid form");
                continue;
            }
            if (destination.name() != null && destination.name().length() > MAX_DESTINATION_NAME_LENGTH) {
                broken.add("the name of the destination type " + text + " is longer than "
                        + MAX_DESTINATION_NAME_LENGTH + " characters");
            }
            if (handlers.find(destination.kind()).isEmpty()) {
                broken.add("the destination type " + text + " has no relay handler implementation configured");
            }
            // OQ-050: A destination type that occurs twice is refused.
            if (!seen.add(destination)) {
                broken.add("the destination type " + text + " occurs more than once");
            }
            if (destination.kind().isInternal()) {
                internal++;
            }
            destinations.add(destination);
        }
        // UC-005 BR-003: A message type names at most one internal destination type.
        if (internal > 1) {
            broken.add("at most one internal destination type is allowed");
        }
        return destinations;
    }

    // UC-005 BR-005: Retry delays at least 1 and ordered, maximum retries at least 0, limits at least 1.
    private static void validateSettings(RegisterMessageType command, List<String> broken) {
        atLeast(command.retryDelayMs(), 1, "the retry delay", broken);
        atLeast(command.maxRetryDelayMs(), 1, "the maximum retry delay", broken);
        atLeast(command.maxRetries(), 0, "the maximum retries", broken);
        atLeast(command.messageSizeLimitBytes(), 1, "the message size limit", broken);
        atLeast(command.replySizeLimitBytes(), 1, "the reply size limit", broken);
        atLeast(command.brokerTimeoutMs(), 1, "the broker timeout", broken);
        if (command.retryDelayMs() != null && command.maxRetryDelayMs() != null
                && command.maxRetryDelayMs() < command.retryDelayMs()) {
            broken.add("the maximum retry delay must not be smaller than the retry delay");
        }
    }

    /**
     * UC-005 step 4 and A3: records each destination that the definition names. A new or named-again destination
     * gets a new start point, and so does one that gets a different subscriber; a destination that stays with
     * its subscriber keeps it; a removed one is deactivated (BR-008).
     */
    private void reconcileDestinations(long messageTypeId, String deliveryChannel, List<DestinationType> named) {
        List<DestinationType> wanted = new ArrayList<>(named);
        // UC-003 BR-001: A message type without an internal destination type gets an internal topic.
        if (wanted.stream().noneMatch(destination -> destination.kind().isInternal())) {
            wanted.add(new DestinationType(DestinationKind.INTERNAL_TOPIC, null));
        }
        Map<DestinationType, DestinationRow> existing = new HashMap<>();
        for (DestinationRow row : repository.findDestinations(messageTypeId)) {
            existing.put(new DestinationType(row.kind(), row.name()), row);
        }
        // UC-005 BR-008: A destination removed from the definition is deactivated; its deliveries are kept.
        // It is deactivated first, so that the one internal destination can change (UC-007 BR-007).
        Set<DestinationType> wantedSet = new HashSet<>(wanted);
        for (Map.Entry<DestinationType, DestinationRow> entry : existing.entrySet()) {
            if (!wantedSet.contains(entry.getKey()) && entry.getValue().deactivatedAt() == null) {
                repository.deactivateDestination(entry.getValue().id());
            }
        }
        long ageMillis = relayMessageAge.toMillis();
        for (DestinationType destination : wanted) {
            DestinationRow row = existing.get(destination);
            long subscriberId = subscriberFor(destination, deliveryChannel);
            // UC-005 BR-008: A destination added, or added again, starts at the change less the relay message age.
            if (row == null) {
                repository.insertDestination(messageTypeId, destination.kind(), destination.name(), subscriberId,
                        ageMillis);
            }
            // UC-005 BR-008: A destination that gets a different subscriber gets a new start point too.
            else if (row.deactivatedAt() != null || row.subscriberId() != subscriberId) {
                repository.restartDestination(row.id(), subscriberId, ageMillis);
            }
        }
    }

    // UC-003 BR-004: A tracked relay handler has its own subscriber; untracked ones share one subscriber.
    private long subscriberFor(DestinationType destination, String deliveryChannel) {
        boolean tracked = handlers.find(destination.kind()).map(RelayHandlerImplementation::tracked).orElse(false);
        if (!tracked) {
            return repository.findOrCreateSubscriber(JdbcMessageTypeRepository.UNTRACKED_SUBSCRIBER_NAME,
                    JdbcMessageTypeRepository.UNTRACKED_SUBSCRIBER_KIND);
        }
        String effectiveName = destination.name() != null ? destination.name() : deliveryChannel;
        return repository.findOrCreateSubscriber(subscriberName(effectiveName), destination.kind().name());
    }

    // UC-005 BR-003: A subscriber name of more than 128 characters gets a short form from a hash.
    static String subscriberName(String effectiveName) {
        if (effectiveName.length() <= MAX_SUBSCRIBER_NAME_LENGTH) {
            return effectiveName;
        }
        // The first 60 characters, a "#", and the SHA-256 of the full name: 125 characters.
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256")
                    .digest(effectiveName.getBytes(StandardCharsets.UTF_8));
            return effectiveName.substring(0, SUBSCRIBER_NAME_HEAD_LENGTH) + "#" + HexFormat.of().formatHex(hash);
        }
        catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("The Java runtime has no SHA-256", ex);
        }
    }

    private MessageType read(String name) {
        MessageTypeRow row = repository.findByName(name).orElseThrow();
        List<MessageTypeDestination> destinations = new ArrayList<>();
        for (DestinationRow destination : repository.findDestinations(row.id())) {
            if (destination.deactivatedAt() == null) {
                destinations.add(new MessageTypeDestination(destination.kind(), destination.name(),
                        destination.startAt(), null));
            }
        }
        return new MessageType(row.name(), row.owner(), row.deliveryChannel(), row.destinationTypes(),
                row.retentionDays(), row.retryDelayMs(), row.maxRetryDelayMs(), row.maxRetries(),
                row.messageSizeLimitBytes(), row.replySizeLimitBytes(), row.brokerTimeoutMs(), row.deactivatedAt(),
                destinations);
    }

    private static MessageTypeRow toRow(long id, RegisterMessageType command) {
        return new MessageTypeRow(id, command.name(), command.owner(), command.deliveryChannel(),
                command.destinationTypes(), command.retentionDays(), command.retryDelayMs(),
                command.maxRetryDelayMs(), command.maxRetries(), command.messageSizeLimitBytes(),
                command.replySizeLimitBytes(), command.brokerTimeoutMs(), null);
    }

    private static void requireText(String value, String field, int maxLength, List<String> broken) {
        if (value == null || value.isBlank()) {
            broken.add("the " + field + " is required");
        } else if (value.length() > maxLength) {
            broken.add("the " + field + " must be at most " + maxLength + " characters");
        }
    }

    private static void atLeast(Integer value, int minimum, String field, List<String> broken) {
        if (value != null && value < minimum) {
            broken.add(field + " must be at least " + minimum);
        }
    }
}
