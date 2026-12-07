# Use Case: Run Outbox Relay

## Overview

**Use Case ID:** UC-003  
**Use Case Name:** Run Outbox Relay  
**Primary Actor:** Application Operator  
**Goal:** Have every message handed to the relay handlers of its message type's destination types for as long as the application runs, so that each message reaches every queue, topic, or listener its type names, with the delivery to each tracked relay handler recorded.  
**Trigger:** The Application Operator starts the application that includes the outbox.  
**Status:** Approved  

**Requirements:** [FR-009, FR-010, FR-011, FR-012, FR-016, FR-017, FR-018, FR-019, FR-022, FR-027, FR-032, FR-033, FR-037, NFR-001, NFR-002, NFR-003, NFR-004, C-003, C-006, C-008](../requirements.md)
**Layers:** Service

## Preconditions

- The application has a database connection.
- The outbox schema has been applied to the application's database.

## Main Success Scenario

1. Application Operator starts the application.
2. System reads the registered message types and the relay handler implementation configured for each destination type.
3. System prepares one relay handler for each destination the message types name, and assigns each message type the relay handlers of its destinations.
4. System registers each tracked relay handler as a subscriber of its own, and one subscriber shared by all untracked relay handlers (BR-004).
5. System starts the configured number of relay workers.
6. A relay worker finds the messages that a destination of its type receives (BR-011) and that are ready for the subscriber of that destination's relay handler (UC-002 BR-006), as soon as it is told that new messages were stored or at its next regular check, and reserves them so that no other relay worker takes them (BR-012).
7. Relay worker hands the reserved messages to that relay handler in one hand-over.
8. Relay handler accepts the messages, and System records the delivery of each message to that relay handler's subscriber as Complete.
9. System repeats steps 6 to 8 for every message and every relay handler of its type until the Application Operator stops the application.
10. Application Operator stops the application.
11. System stops the relay workers; deliveries not yet Complete keep their state for the next start.

## Alternative Flows

### A1: Outbox is disabled

**Trigger:** The configuration turns the outbox off (step 2)  
**Flow:**

1. System prepares no relay handlers and starts no relay workers.
2. Use case ends.

### A2: No relay handler implementation for a destination type

**Trigger:** A message type names a destination type for which no relay handler implementation is configured (step 3)  
**Flow:**

1. System reports the message type and the destination type that has no relay handler implementation.
2. System stops the application without starting any relay worker.
3. Use case ends.

### A3: Message types change while the relay runs

**Trigger:** A message type is registered, updated, deactivated, or reactivated, or its owner is changed, while the relay runs (step 6)  
**Flow:**

1. System reloads the message type definitions.
2. System prepares the relay handlers of new destinations that do not exist yet, and registers each new tracked relay handler as a subscriber.
3. System hands a destination that was added, added again, or that gets a different subscriber only the messages received from its new start point (BR-011).
4. System stops handing messages to a destination removed from its message type, keeping its deliveries (BR-011).
5. Use case continues at step 6.

### A4: Untracked relay handlers

**Trigger:** The messages are ready for the subscriber shared by the untracked relay handlers, such as one that notifies internal listeners (step 7)  
**Flow:**

1. Relay worker hands the messages to every untracked relay handler of their message type whose destination receives them (BR-011, BR-012).
2. System records the delivery of each message to the shared subscriber as Complete when every one of them accepted the hand-over, or as Failed with the error when one of them did not, such as an internal relay handler whose listener failed (UC-007 A4); the messages are not handed to the untracked relay handlers again (BR-004).
3. Use case continues at step 9.

### A5: Relay handler rejects the hand-over

**Trigger:** A tracked relay handler rejects a hand-over as a whole (UC-007 BR-008), such as an internal relay handler whose listener failed (UC-007 A4) (step 8)  
**Flow:**

1. System records an attempt with the time and the error on that relay handler's delivery of each message of the hand-over.
2. System sets each such delivery to Retry, with its error and a retry time as UC-002 BR-007 defines.
3. System holds back the later messages of that message type for that relay handler until each such delivery is Complete or Failed; the other relay handlers of the message type are not affected.
4. Use case continues at step 9.

### A6: Maximum retries reached

**Trigger:** A tracked relay handler rejects a hand-over that holds a message whose delivery has reached the maximum retries of its message type (step 8)  
**Flow:**

1. System records an attempt with the time and the error on that relay handler's delivery of each message of the hand-over.
2. System sets each delivery that has reached the maximum retries to Failed, with its error, and each other delivery to Retry as A5 describes.
3. System releases the later messages of that message type for each delivery that became Failed, and holds them back for each delivery in Retry (A5).
4. Use case continues at step 9.

### A7: Relay worker stops before recording the outcome

**Trigger:** A relay worker stops while it holds messages it has not yet recorded (step 7)  
**Flow:**

1. System frees the reservation of the messages, leaving their delivery states unchanged.
2. Another relay worker hands the messages to the relay handler again.
3. Use case continues at step 8.

### A8: Relay handler implementation changed between tracked and untracked

**Trigger:** The configuration changed the relay handler implementation of a destination kind from tracked to untracked, or from untracked to tracked, since the last start (step 4)  
**Flow:**

1. System registers the new subscriber of each destination of that kind.
2. System gives each such destination a new start point, the time of this start less the relay message age (BR-011).
3. Use case continues at step 5.

### A9: Open delivery of an old subscriber is due

**Trigger:** A relay worker finds a delivery of an old subscriber of a destination that is Pending, or Retry with its retry time passed (step 6)  
**Flow:**

1. System records an attempt with the time and an error that names the change of subscriber on the delivery, without handing the message over (BR-011).
2. System sets the delivery to Retry, with a retry time as UC-002 BR-007 defines, or to Failed when the delivery has reached the maximum retries of its message type.
3. Use case continues at step 9.

### A10: Several ready messages of a single-entry message type

**Trigger:** More than one message of a message type that does not allow multiple entries is ready for the same relay handler (step 6)  
**Flow:**

1. Relay worker reserves only the oldest of these messages (BR-012).
2. System leaves the later messages ready and not reserved, for the next pass of steps 6 to 8.
3. Use case continues at step 7.

## Postconditions

### Success Postconditions

- Every message type has the relay handlers of all its destination types assigned, its one internal destination among them (BR-001).
- Every message a tracked relay handler accepted has a Complete delivery for that relay handler's subscriber.
- Every message handed to the untracked relay handlers has one delivery for their shared subscriber, Complete or Failed.
- Every rejection by a tracked relay handler is recorded as an attempt with its time and error, and its delivery is in Retry with a retry time, or Failed.
- After the application stops, no relay worker hands a further message to a relay handler.

### Failure Postconditions

- No delivery is Complete unless its tracked relay handler accepted the message, or, for the subscriber shared by the untracked relay handlers, every untracked relay handler the message was handed to accepted it.
- A message whose delivery to a tracked relay handler is not Complete or Failed keeps its place in the order of its type and is handed to that relay handler again.
- No message is lost when a relay worker stops or crashes, and no message is changed.
- No destination receives a message received before its start point, or after it was removed from its message type.

## Business Rules

### BR-001: Destinations of a message type

A message type names one or more destination types: `sns:<arn>`, `sqs:<arn>`, `stream[:<binding>]`, `rabbitmq:queue[:<queue-name>]`, `rabbitmq:topic[:<topic-name>]`, `internal:queue`, or `internal:topic`. An internal destination takes no name and is always named by the message type's delivery channel; for the others an optional name replaces the delivery channel. The same kind of destination, other than an internal one, may occur several times with different names. A message type names at most one internal destination, `internal:queue` or `internal:topic`; when it names neither, it has an internal topic named by its delivery channel, so that every message reaches exactly one internal relay handler (UC-007 BR-007).

### BR-002: One relay handler per destination

There is one relay handler for each destination — each kind of destination and name. Message types that name the same destination share its relay handler. The configuration chooses the relay handler implementation for each kind of destination.

### BR-003: Relay handlers are prepared on demand

A relay handler that does not exist yet is prepared when it is first needed and kept for every later message of its destination while the application runs.

### BR-004: Tracked and untracked relay handlers

A relay handler states whether it needs retries and delivery tracking. A tracked relay handler is a subscriber of a kind specific to it, registered by the outbox relay, with its own delivery, retries, and order for every message it receives, handed over subject to its delivery state as for a direct subscriber. The untracked relay handlers, such as one that notifies the internal listeners serving direct subscribers, share one subscriber registered by the outbox relay: each message gets one delivery for all of them, Complete once every untracked relay handler of its type whose destination receives it has accepted it, or Failed with the error when one of them has not. That delivery is never retried and holds back no later message, so the order of BR-007 is not kept for untracked relay handlers.

### BR-005: Acceptance is the acknowledgement

A delivery to a tracked relay handler becomes Complete only when the relay handler has accepted the message; handing over and recording the outcome happen in one unit of work for each relay handler. Delivery is at least once, so a relay handler may receive a message again after a failure or a stopped relay worker.

### BR-006: Retries

A rejected message is offered to its relay handler again at its retry time and becomes Failed at the maximum retries, with the retry delay, the maximum retry delay, and the maximum retries of its message type, or the global settings where the message type sets none (see UC-002 BR-005 and UC-002 BR-007). A rejected message holds back only its own message type for its own relay handler.

### BR-007: Order per message type and relay handler

Each tracked relay handler receives the messages of one message type in hand-overs, one hand-over at a time, and in the order they were stored (see UC-002 BR-002). A hand-over holds several messages of a message type only when the message type allows multiple entries (BR-012).

### BR-008: Woken by new messages, safeguarded by regular checks

The relay workers are told when new messages are stored and start relaying them without waiting, over a database connection of their own that does not pass through a pooler that shares connections between transactions. They also look for ready messages whenever no notice has arrived for the longest time NFR-002 allows between the commit of a message and its hand-over, 5 seconds, counted from the last notice or the last such check, so a message is relayed within that time even when the notice is lost or notices are disabled.

### BR-009: Relay workers share the work

The number of relay workers is configurable, and relay workers of several application instances work together. A message is reserved by one relay worker while it is handed to a relay handler, so it is never handed to the same relay handler by two relay workers at the same time, and the order of BR-007 still holds.

### BR-010: What a relay handler does is specified elsewhere

How a relay handler passes a message on to its queue, topic, or listener is UC-007; this use case only decides which relay handlers receive a message and records the outcome.

### BR-011: Which messages a destination receives

A destination receives the messages of its message type received at or after its start point. The start point is set each time the destination is added to the message type, also again after it was removed. It is also set again each time a destination that stays in the message type gets a different subscriber (UC-005 BR-008). The start point is the time of the change less the relay message age, the one global setting of the outbox configuration for the subscribers of all relay handlers. When no relay message age is set, it is exactly the time of the change (UC-005 BR-008). A direct subscriber's subscription starts in the same way, at the time it is created less its age (UC-004 BR-003). A destination gets a different subscriber in two cases:

- The delivery channel changes for a tracked relay handler without a destination name. The time of the change is the time of the update (A3).
- The relay handler implementation of its kind changes between tracked and untracked. The time of the change is the time the outbox starts with the new configuration (A8).

The new subscriber receives no message received before the new start point. The old subscriber keeps its deliveries, but no relay handler receives a message for it again. Each of its deliveries that is Pending or Retry counts a failed attempt each time it is due, and becomes Failed at the maximum retries of its message type (A9). A Failed delivery no longer protects its message from the purge (UC-006 BR-002). A destination removed from the message type is deactivated: it receives no further messages, and its deliveries are kept (UC-005 BR-008). Within that range, a message is handed to a relay handler when it is ready for the relay handler's subscriber, as UC-002 BR-006 defines for a direct subscriber.

### BR-012: A single-entry message type

A relay worker reserves the ready messages of a message type for one hand-over to a relay handler. When the message type allows multiple entries (UC-005 BR-011), the hand-over may hold several of them, in the order they were stored. When it does not, the hand-over holds only the oldest ready message of that type. The later ready messages are not reserved. They wait for the next pass of steps 6 to 8. The untracked relay handlers keep no order (BR-004). A hand-over to them follows the same rule, and the choice of the oldest message is not a guarantee of order for them. A relay handler accepts or rejects a hand-over as a whole (UC-007 BR-008).
