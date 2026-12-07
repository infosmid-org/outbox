# Entity Model

The global retry settings, backoff factors, message size limit, reply size limit, broker timeout, and relay message age are outbox configuration, not stored entities.

## Entity Relationship Diagram

```mermaid
---
    config:
        layout: grid
---
erDiagram
    direction LR
    
    OUTBOX_MESSAGE {
        String id PK "index: order"
        Long message_type_id FK "index: order"
        DateTime created_at "index: order"
        String correlation_id "index: correlation"
    }
    OUTBOX_MESSAGE_PROPERTY {
        Long id PK
        String message_id FK, UK
        String name UK
    }
    OUTBOX_MESSAGE_TYPE {
        Long id PK
        String message_type UK
    }
    OUTBOX_MESSAGE_TYPE_DESTINATION {
        Long id PK
        Long message_type_id FK, UK
        Long subscriber_id FK
        String destination_kind UK
        String destination_name UK
        DateTime deactivated_at "index: one internal destination"
    }
    OUTBOX_SUBSCRIBER {
        Long id PK
        String name UK
        String subscriber_kind UK
    }
    OUTBOX_LEASE {
        Long subscriber_id PK, FK
    }
    OUTBOX_DELIVERY {
        Long id PK
        String message_id FK, UK
        Long subscriber_id FK, UK "index: subscriber state"
        String state "index: subscriber state"
    }
    OUTBOX_DELIVERY_ATTEMPT {
        Long id PK
        Long delivery_id FK, UK
        Integer attempt_number UK
    }
    OUTBOX_MESSAGE_TYPE_SUBSCRIPTION {
        Long subscriber_id PK, FK
        Long message_type_id PK, FK
    }
    
    OUTBOX_MESSAGE_TYPE ||--o{ OUTBOX_MESSAGE : "classifies"
    OUTBOX_MESSAGE ||--o{ OUTBOX_MESSAGE_PROPERTY : "carries"
    OUTBOX_MESSAGE ||--o{ OUTBOX_DELIVERY : "is delivered as"
    OUTBOX_SUBSCRIBER ||--o{ OUTBOX_DELIVERY : "receives"
    OUTBOX_SUBSCRIBER ||--o| OUTBOX_LEASE : "holds"
    OUTBOX_SUBSCRIBER ||--o{ OUTBOX_MESSAGE_TYPE_SUBSCRIPTION : "subscribes to"
    OUTBOX_MESSAGE_TYPE ||--o{ OUTBOX_MESSAGE_TYPE_SUBSCRIPTION : "is subscribed by"
    OUTBOX_MESSAGE_TYPE ||--|{ OUTBOX_MESSAGE_TYPE_DESTINATION : "is delivered to"
    OUTBOX_SUBSCRIBER ||--o{ OUTBOX_MESSAGE_TYPE_DESTINATION : "tracks deliveries to"
    OUTBOX_DELIVERY ||--o{ OUTBOX_DELIVERY_ATTEMPT : "records failures in"
```

### OUTBOX_MESSAGE_TYPE

A registered kind of message in the message registry, owned by one system, that decides its delivery channel, destination type, retention period, and, optionally, its own retry settings, message size limit, reply size limit, and broker timeout, and whether it allows multiple entries.

| Attribute          | Description                                                                                                          | Data Type | Length/Precision | Validation Rules      |
|--------------------|----------------------------------------------------------------------------------------------------------------------|-----------|------------------|-----------------------|
| id                 | Unique identifier                                                                                                    | Long      | 19               | Primary Key, Sequence |
| message_type       | Name of the message type (for example orders.v1.OrderPlaced); its message type prefix is the part up to and including its last `.` | String    | 128              | Not Null, Unique      |
| owner              | Name of the system that owns the message type, as named in the registration or the message type file; no separate owner entity is kept | String    | 128              | Not Null              |
| delivery_channel   | Default name of the queue or topic the relay handlers deliver the messages of this type to                          | String    | 255              | Not Null              |
| destination_type   | Comma-separated list of one or more destinations as declared in the configuration; each becomes an OUTBOX_MESSAGE_TYPE_DESTINATION | String    | 4000             | Not Null              |
| retention_days     | Number of whole days a message of this type is kept                                                                  | Integer   | 10               | Not Null              |
| retry_delay_ms     | Base wait in milliseconds before a failed delivery of this type is tried again; empty means the global retry delay   | Integer   | 10               | Optional              |
| max_retry_delay_ms | Longest wait in milliseconds between two tries of a delivery of this type; empty means the global maximum retry delay | Integer   | 10               | Optional              |
| max_retries        | Number of retries after which a delivery of this type becomes Failed; empty means the global maximum                 | Integer   | 10               | Optional              |
| message_size_limit_bytes | Largest uncompressed size in bytes of one published message of this type (UC-001 BR-011); empty means the global message size limit | Integer   | 10               | Optional              |
| reply_size_limit_bytes | Largest uncompressed size in bytes of all messages of this type together in one subscribe reply; empty means the global reply size limit, which the messages of all types without a reply size limit of their own share in one reply (UC-004 BR-009) | Integer   | 10               | Optional              |
| broker_timeout_ms  | Longest wait in milliseconds for the Message Broker to confirm a message of this type; empty means the global broker timeout | Integer   | 10               | Optional              |
| multiple_entries_allowed | Whether more than one message of this type may be in one call to publish, one subscribe reply, or one hand-over to a relay handler (FR-034); true unless the registration or the message type file says false | Boolean   | 1                | Not Null              |
| deactivated_at     | Time the owner deactivated the message type; empty while it is active                                                | DateTime  | -                | Optional              |

#### Constraints

- `retention_days` is at least 1.
- `retry_delay_ms` and `max_retry_delay_ms`, when set, are at least 1.
- `max_retries`, when set, is at least 0.
- When both are set, `max_retry_delay_ms` is not smaller than `retry_delay_ms`.
- `message_size_limit_bytes`, `reply_size_limit_bytes`, and `broker_timeout_ms`, when set, are at least 1; `message_size_limit_bytes` may be larger than the global message size limit, and `reply_size_limit_bytes` larger than the global reply size limit.
- `message_size_limit_bytes` may be larger than the reply size limit that applies to the message type; such a message is handed over alone (UC-004 BR-010).
- No message type prefix of one owner starts with a message type prefix of another owner (FR-028).
- Only the owner changes, deactivates, or reactivates a message type; reactivating empties `deactivated_at`.
- Each entry of `destination_type` is one of `sns:<arn>`, `sqs:<arn>`, `stream[:<binding>]`, `rabbitmq:queue[:<queue-name>]`, `rabbitmq:topic[:<topic-name>]`, `internal:queue`, or `internal:topic`.
- An entry without its optional name uses `delivery_channel` as the name.
- A message type names a `delivery_channel` and at least one entry in `destination_type`; a message type with a missing or invalid entry, or an entry without a configured relay handler implementation, is refused and never stored.
- `destination_type` holds at most one internal entry, `internal:queue` or `internal:topic`; a message type with more than one is refused (UC-005 BR-003).
- A message type with no internal entry has an internal topic named by its `delivery_channel`, without an entry in `destination_type` (UC-003 BR-001, UC-007 BR-007).
- The same kind of destination, other than an internal one, may occur more than once with different names.
- The destination type does not change delivery inside the outbox: every subscriber receives every message of the type.
- A message type with a `deactivated_at` refuses new messages; its stored messages are still delivered and purged.
- When `multiple_entries_allowed` is false, one call to publish holds at most one message of the type, and one subscribe reply or one hand-over to a relay handler holds at most the oldest ready one (FR-035, FR-036, FR-037).
- A registration or an update that does not give `multiple_entries_allowed` sets it to true.

### OUTBOX_MESSAGE_TYPE_DESTINATION

One destination of a message type, created from its declared `destination_type`, with the point from which it receives the type's messages and the subscriber that tracks the deliveries to it.

| Attribute        | Description                                                                                          | Data Type | Length/Precision | Validation Rules                                                                    |
|------------------|------------------------------------------------------------------------------------------------------|-----------|------------------|-------------------------------------------------------------------------------------|
| id               | Unique identifier                                                                                    | Long      | 19               | Primary Key, Sequence                                                               |
| message_type_id  | Message type the destination belongs to                                                              | Long      | 19               | Not Null, Foreign Key (OUTBOX_MESSAGE_TYPE.id)                                      |
| destination_kind | Kind of destination, which selects the relay handler implementation                                  | String    | 14               | Not Null, Values: SNS, SQS, STREAM, RABBITMQ_QUEUE, RABBITMQ_TOPIC, INTERNAL_QUEUE, INTERNAL_TOPIC |
| destination_name | Name the destination type gives (an ARN, a binding, a queue or topic name); empty means the delivery channel | String | 2048          | Optional                                                                            |
| subscriber_id    | Subscriber that tracks the deliveries to this destination: the own subscriber of its tracked relay handler, or the subscriber shared by all untracked relay handlers | Long | 19              | Not Null, Foreign Key (OUTBOX_SUBSCRIBER.id)                                        |
| start_at         | Start point of the destination: the time it was last added to the message type, or last got a different subscriber, less the global relay message age, or that time when no relay message age is set; only messages received at or after it go to it (UC-005 BR-008) | DateTime  | -                | Not Null                                                                            |
| deactivated_at   | Time the destination was removed from the declaration; empty while it is declared                    | DateTime  | -                | Optional                                                                            |

#### Constraints

- A destination occurs at most once per message type (`message_type_id`, `destination_kind`, `destination_name` are unique together).
- `destination_name` is empty for INTERNAL_QUEUE and INTERNAL_TOPIC, which take no name and always use the delivery channel.
- Every message type has exactly one declared INTERNAL_QUEUE or INTERNAL_TOPIC row (`deactivated_at` empty): the internal entry of its `destination_type`, or else the automatic internal topic, which is a row like a declared one (UC-007 BR-007); removed internal rows keep their `deactivated_at`.
- All destinations with the same `destination_kind` and the same effective name (`destination_name`, or else the delivery channel) are served by one relay handler and share one `subscriber_id`.
- All destinations served by untracked relay handlers share the one subscriber of the untracked relay handlers (UC-003 BR-004).
- `start_at` is set each time the destination is declared after being absent — first declared, or declared again after it was removed.
- `start_at` is set again when a declared destination gets a different `subscriber_id` (UC-005 BR-008). It does not change while the destination stays declared with the same subscriber.
- A deactivated destination receives no further messages; its deliveries are kept.

### OUTBOX_MESSAGE

An immutable message stored in the same unit of work as the business change that caused it; it is never changed after it is stored, and its delivery state lives in OUTBOX_DELIVERY.

| Attribute       | Description                                                                                  | Data Type | Length/Precision | Validation Rules                               |
|-----------------|----------------------------------------------------------------------------------------------|-----------|------------------|------------------------------------------------|
| id              | Message id, a time-ordered UUID version 7 the system generates when it receives the message  | String    | 36               | Primary Key                                    |
| message_type_id | Message type of the message, which decides its delivery channel, retention, and retries      | Long      | 19               | Not Null, Foreign Key (OUTBOX_MESSAGE_TYPE.id) |
| correlation_id  | Identifier that ties related messages together; the message id when the publisher gives none | String    | 255              | Not Null                                       |
| payload         | Message body as a JSON document; whitespace and key order may differ from what was published | String    | -                | Not Null                                       |
| size_bytes      | Uncompressed size in bytes of the payload together with the names and values of the properties | Integer   | 10               | Not Null                                       |
| created_at      | Database clock time at which the system received and stored the message                      | DateTime  | -                | Not Null                                       |

#### Constraints

- Messages are delivered in the order `created_at`, then `id`.
- `size_bytes` is at least 1 and, when the message is stored, not larger than the message size limit of its message type, or the global message size limit where the message type sets none (UC-001 BR-011).
- A message may be removed once the `retention_days` of its message type have passed since its `created_at`, unless one of its deliveries is Pending or Retry.

### OUTBOX_MESSAGE_PROPERTY

A named value carried with a message, typically a header for the message broker, kept in the order it was published.

| Attribute  | Description                                                       | Data Type | Length/Precision | Validation Rules                          |
|------------|-------------------------------------------------------------------|-----------|------------------|-------------------------------------------|
| id         | Unique identifier; also preserves the order properties were given | Long      | 19               | Primary Key, Sequence                     |
| message_id | Message the property belongs to                                   | String    | 36               | Not Null, Foreign Key (OUTBOX_MESSAGE.id) |
| name       | Property name                                                     | String    | 128              | Not Null                                  |
| value      | Property value                                                    | String    | 4000             | Not Null                                  |

#### Constraints

- A property name occurs at most once per message (`message_id`, `name` are unique together).

### OUTBOX_SUBSCRIBER

A party that receives messages and acknowledges them — a tracked relay handler, the untracked relay handlers together, or a direct subscriber — and, for a direct subscriber, the record of its subscription.

| Attribute        | Description                                                                                                   | Data Type | Length/Precision | Validation Rules      |
|------------------|---------------------------------------------------------------------------------------------------------------|-----------|------------------|-----------------------|
| id               | Unique identifier                                                                                             | Long      | 19               | Primary Key, Sequence |
| name             | Subscriber name that, with the kind, identifies the subscriber and its subscription                           | String    | 128              | Not Null              |
| subscriber_kind  | Kind of subscriber: DIRECT for a direct subscriber, or a kind the tracked relay handler or listener defines | String    | 64               | Not Null              |
| correlation_id   | Correlation id the subscription is restricted to; empty means any correlation id                             | String    | 255              | Optional              |
| auto_acknowledge | Whether handed-over messages are acknowledged automatically once handed over in full                         | Boolean   | 1                | Not Null              |
| start_at         | Start point of the subscription: time of the first subscribe less its message age, or that time when no age is given; empty for relay handlers | DateTime  | -                | Optional              |
| created_at       | Time the subscriber was registered                                                                            | DateTime  | -                | Not Null              |
| updated_at       | Time the subscription criteria were last replaced                                                             | DateTime  | -                | Not Null              |

#### Constraints

- A subscriber is identified by its name and kind (`name`, `subscriber_kind` are unique together).
- `subscriber_kind` is DIRECT for a direct subscriber, or a value a tracked relay handler or listener defines for its own subscribers, or a kind of its own for the one subscriber the outbox relay registers for all untracked relay handlers (UC-003 BR-004).
- The subscriber of a tracked relay handler is named by the effective name of its destination. When the effective name is longer than 128 characters, the subscriber name is a short form of fewer than 128 characters, made from a hash of the full effective name, so that each effective name gets its own subscriber name.
- A direct subscriber has a `start_at` and either a `correlation_id` or at least one OUTBOX_MESSAGE_TYPE_SUBSCRIPTION row, or both.
- `start_at` is set when the subscription is created and never changes afterwards.
- A subscriber of a relay handler, whether a tracked relay handler's own or the one shared by the untracked relay handlers, has no `correlation_id` and no `start_at`; it receives the messages of the message types whose OUTBOX_MESSAGE_TYPE_DESTINATION rows link to it, each from that destination's `start_at`, and has OUTBOX_MESSAGE_TYPE_SUBSCRIPTION rows only where extra state per message type must be tracked.

### OUTBOX_MESSAGE_TYPE_SUBSCRIPTION

A message type a subscriber's subscription names: for a direct subscriber, the subscription matches messages of any of its message types.

| Attribute       | Description                                  | Data Type | Length/Precision | Validation Rules                                  |
|-----------------|----------------------------------------------|-----------|------------------|---------------------------------------------------|
| subscriber_id   | Subscriber whose subscription names the type | Long      | 19               | Primary Key, Foreign Key (OUTBOX_SUBSCRIBER.id)   |
| message_type_id | Message type the subscription names          | Long      | 19               | Primary Key, Foreign Key (OUTBOX_MESSAGE_TYPE.id) |

#### Constraints

- The rows of a direct subscriber are replaced as a whole by every subscribe call (UC-004 BR-004).

### OUTBOX_LEASE

The record of which subscribe call currently delivers messages to one direct subscriber, held while the call waits for messages, so that each subscriber receives its messages from one call at a time and in order.

| Attribute       | Description                                                                           | Data Type | Length/Precision | Validation Rules                                  |
|-----------------|---------------------------------------------------------------------------------------|-----------|------------------|---------------------------------------------------|
| subscriber_id   | Subscriber the lease delivers to                                                      | Long      | 19               | Primary Key, Foreign Key (OUTBOX_SUBSCRIBER.id)   |
| owner           | Identity of the subscribe call holding the lease; empty when released                 | String    | 255              | Optional                                          |
| epoch           | Ownership generation, incremented on every acquisition; fences writes by stale owners | Long      | 19               | Not Null                                          |
| lease_until     | Time until which the lease is held                                                    | DateTime  | -                | Not Null                                          |
| updated_at      | Time the lease was last acquired, renewed, or released                                | DateTime  | -                | Not Null                                          |

#### Constraints

- `epoch` is never negative and only increases.
- A subscriber has at most one lease.
- A lease exists once its subscriber has first subscribed; relay workers reserve single messages instead of holding a lease.

### OUTBOX_DELIVERY

The delivery state of one message for one subscriber, created when the message is first handed to the subscriber and updated on every state change until it is Complete, Failed, or Discarded.

| Attribute        | Description                                                                         | Data Type | Length/Precision | Validation Rules                             |
|------------------|-------------------------------------------------------------------------------------|-----------|------------------|----------------------------------------------|
| id               | Unique identifier                                                                   | Long      | 19               | Primary Key, Sequence                        |
| message_id       | Message being delivered                                                             | String    | 36               | Not Null, Foreign Key (OUTBOX_MESSAGE.id)    |
| subscriber_id    | Subscriber the message is delivered to                                              | Long      | 19               | Not Null, Foreign Key (OUTBOX_SUBSCRIBER.id) |
| state            | Delivery state                                                                      | String    | 9                | Not Null, Values: Pending, Retry, Complete, Failed, Discarded |
| retries          | Number of failures reported so far                                                  | Integer   | 10               | Not Null                                     |
| error            | Most recent error reported for the delivery, shortened to 2,000 characters          | String    | 2000             | Optional                                     |
| retry_at         | Time from which the delivery may be tried again; set only while the state is Retry  | DateTime  | -                | Optional                                     |
| created_at       | Time the message was first handed to the subscriber                                 | DateTime  | -                | Not Null                                     |
| state_changed_at | Time of the most recent state change                                                | DateTime  | -                | Not Null                                     |

#### Constraints

- A message has at most one delivery per subscriber (`message_id`, `subscriber_id` are unique together).
- `retries` is at least 0.
- A direct subscriber's delivery is created as Pending; a tracked relay handler's delivery is created with the outcome of its first hand-over, Complete, Retry, or Failed (UC-003 BR-005); the delivery of the subscriber shared by the untracked relay handlers is created Complete or Failed, one per message for all of them, and is never retried (UC-003 BR-004).
- `retry_at` is set when `state` is Retry and empty otherwise.
- `retry_at` is `state_changed_at` plus the current delay: the retry delay for the first retry, then the previous delay multiplied by the next global backoff factor (the last factor repeating), capped at the maximum retry delay of the message's type.
- Every reported failure adds 1 to `retries` and records an attempt; the delivery then becomes Failed when `retries` is larger than the maximum retries of the message's type at that time, and Retry otherwise (UC-002 A5, UC-002 A6).
- `state` becomes Discarded when the subscriber discards the message; `error` then holds the reason it gave, and no attempt is recorded.
- `error` is set when `state` is Retry, Failed, or Discarded, and equals the error of the latest attempt after a reported failure.
- `state_changed_at` is not earlier than `created_at`, and `created_at` is not earlier than the message's `created_at`.
- A delivery that is Complete, Failed, or Discarded does not change again.
- While a delivery is in Retry, no later message of the same message type is handed to the same subscriber, also after its `retry_at` has been reached; once it is Complete, Failed, or Discarded, the next message is. A Pending delivery holds no later message back (UC-002 BR-006).

### OUTBOX_DELIVERY_ATTEMPT

One failed try of a delivery, recording when it failed and the error the subscriber or relay handler reported.

| Attribute      | Description                                                                    | Data Type | Length/Precision | Validation Rules                           |
|----------------|--------------------------------------------------------------------------------|-----------|------------------|--------------------------------------------|
| id             | Unique identifier                                                              | Long      | 19               | Primary Key, Sequence                      |
| delivery_id    | Delivery that failed                                                           | Long      | 19               | Not Null, Foreign Key (OUTBOX_DELIVERY.id) |
| attempt_number | Position of this failure among the failures of the delivery, starting at 1     | Integer   | 10               | Not Null                                   |
| failed_at      | Time the failure was reported                                                  | DateTime  | -                | Not Null                                   |
| error          | Error message reported for the failure, shortened to 2,000 characters          | String    | 2000             | Not Null                                   |

#### Constraints

- An attempt number occurs at most once per delivery (`delivery_id`, `attempt_number` are unique together).
- The highest `attempt_number` of a delivery equals its `retries`.
