# Use Case: Publish Events

## Overview

**Use Case ID:** UC-001  
**Use Case Name:** Publish Events  
**Primary Actor:** Publishing Application  
**Goal:** Record one or more messages in the outbox together with the business change that caused them, so that the messages become available to subscribers if and only if the business change commits.  
**Trigger:** The Publishing Application changes business state and asks the outbox to publish the resulting messages.  
**Status:** Approved  

**Requirements:** [FR-001, FR-002, FR-003, FR-004, FR-005, FR-026, FR-029, FR-034, FR-035, C-004, C-005](../requirements.md)  
**Layers:** Service

## Preconditions

- The outbox schema has been applied to the application's database by its own Liquibase migrations.
- The outbox is enabled for the application.

## Main Success Scenario

1. Publishing Application starts a unit of work that changes its business state.
2. Publishing Application publishes one message, or a collection of messages in one call, each with a message type, a JSON payload, an optional correlation id, and optional named properties.
3. System checks every message of the call before storing any of them.
4. System stores each message within the Publishing Application's unit of work, with a new time-ordered message id, the correlation id, and the database clock time as its receipt timestamp.
5. System stores the properties of each message in the order given.
6. System replies with the stored messages, each with its message id, correlation id, and receipt timestamp.
7. Publishing Application completes its unit of work; the business change and the outbox messages are committed together.
8. System announces to active subscriber requests and to the outbox relay that new messages are available.

## Alternative Flows

### A1: Message is invalid

**Trigger:** The message type or payload is missing, the correlation id is longer than 255 characters, a property name or value is missing, or a property exceeds its length limit (step 3)  
**Flow:**

1. System reports to the Publishing Application which message is invalid and why, and stores none of the messages (BR-012).
2. Publishing Application's unit of work is rolled back, including its business change.
3. Use case ends.

### A2: Message type is not registered or is deactivated

**Trigger:** The message names a message type that is not registered or is deactivated (step 3)  
**Flow:**

1. System refuses the message at once, reports to the Publishing Application that its message type is not registered or is deactivated, and stores none of the messages (BR-012).
2. Publishing Application's unit of work is rolled back, including its business change.
3. Use case ends.

### A3: Payload is not valid JSON

**Trigger:** The payload is not a valid JSON document (step 3)  
**Flow:**

1. System reports to the Publishing Application which message has an invalid payload, and stores none of the messages (BR-012).
2. Publishing Application's unit of work is rolled back, including its business change.
3. Use case ends.

### A4: Property name repeated within a message

**Trigger:** A message carries a second property with the same name (step 3)  
**Flow:**

1. System reports to the Publishing Application which message repeats which property name, and stores none of the messages (BR-012).
2. Publishing Application's unit of work is rolled back, including its business change.
3. Use case ends.

### A5: Business change is rolled back

**Trigger:** The Publishing Application's unit of work fails or is rolled back after the messages were stored (step 7)  
**Flow:**

1. System discards the outbox messages together with the business change.
2. System announces nothing to subscriber requests.
3. Use case ends.

### A6: Publishing outside a unit of work

**Trigger:** The Publishing Application publishes without an active unit of work (step 1)  
**Flow:**

1. System commits the stored messages of the call and their properties together, in a unit of work of its own, independent of any business change (BR-012).
2. System announces the new messages as soon as they are committed.
3. Use case ends.

### A7: Empty collection of messages

**Trigger:** The Publishing Application publishes an empty collection of messages in one call (step 2)  
**Flow:**

1. System stores nothing and announces nothing.
2. Use case ends.

### A8: Message exceeds the message size limit

**Trigger:** A message is larger than the message size limit of its message type (step 3)  
**Flow:**

1. System reports to the Publishing Application which message exceeds the message size limit, and stores none of the messages (BR-012).
2. Publishing Application's unit of work is rolled back, including its business change.
3. Use case ends.

### A9: Message type allows one entry only

**Trigger:** The call holds more than one message of a message type that does not allow multiple entries (step 3)  
**Flow:**

1. System reports to the Publishing Application which message type repeats, and stores none of the messages (BR-012, BR-013).
2. Publishing Application's unit of work is rolled back, including its business change.
3. Use case ends.

## Postconditions

### Success Postconditions

- Every published message is stored with its message id, message type, payload, correlation id, receipt timestamp, and properties.
- The messages are visible to subscribers only after the Publishing Application's unit of work has committed.
- No delivery exists yet for any of the new messages.

### Failure Postconditions

- No message of the failed unit of work is visible to subscribers.
- The business change and its messages are either both committed or both discarded.

## Business Rules

### BR-001: Messages commit with the business change

The outbox joins the Publishing Application's unit of work; it never commits on its own while one is active. The business change and its messages are committed together or not at all.

### BR-002: A message is immutable

Once stored, an outbox message and its properties are never changed. The progress of delivering it to each subscriber is recorded separately, per subscriber (see UC-002).

### BR-003: Message type is registered and active

Every message names a message type that is registered in the message registry and is not deactivated (UC-005 BR-006); a message of any other type is refused at once, before anything is stored. The message type decides where the message is delivered to and how long it is kept.

### BR-004: Order is the database clock order

Each message is stamped with the database clock at the moment it is stored, not with the Publishing Application's clock, so the order in which messages are published is the order in which they are delivered.

### BR-005: Payload is a JSON document

The payload must be a valid JSON document. The stored payload is equal in meaning to the published one, but its whitespace and key order may differ when delivered.

### BR-006: Correlation id

The correlation id is optional and at most 255 characters. When the Publishing Application gives none, the correlation id is the message id. It ties related messages together so that a subscriber can request them by it.

### BR-007: Property limits

Property names and values are required. A property name is at most 128 characters and a value at most 4,000 characters, counted in characters rather than storage units. A property name occurs at most once per message.

### BR-008: Publishing registers nothing for delivery

Publishing only stores messages. What a subscriber receives is decided by its subscription (see UC-004 BR-002) and what the outbox relay delivers by the message type, not by the publisher.

### BR-009: Announce only after commit

Active subscriber requests and the outbox relay are told about new messages only after the unit of work commits, so a subscriber is never offered a message that is not yet visible.

### BR-010: Message identity

The system gives every message a time-ordered message id (UUID version 7) when it receives it; the Publishing Application never chooses it.

### BR-011: Message size limit

The size of a message is the uncompressed size of its payload together with the names and values of its properties. It must not exceed the message size limit of its message type, or the global message size limit, 100 KB (102,400 bytes) by default, where the message type sets none. One message over its limit fails the whole unit of work (BR-012).

### BR-012: A collection is published as a whole

The messages of one call are accepted together or not at all, so no part of a collection is ever stored. The System checks every message before it stores any of them. One refused message refuses every message of the call. The System refuses a message for one of these causes:

- The message is invalid: a field is missing, the payload is not valid JSON, a property name is repeated, or a value is over its length limit.
- The message names an unregistered or deactivated message type (BR-003).
- The message exceeds its message size limit (BR-011).
- The message repeats a message type that does not allow multiple entries (BR-013).

Inside the Publishing Application's unit of work, the System rolls back that unit of work with its business change. Without one, the System commits the messages of a call together in a unit of work of its own (A6).

### BR-013: A single-entry message type

A message type that does not allow multiple entries (UC-005 BR-011) takes at most one message in one call to publish. A call with two or more messages of that message type is refused as a whole (BR-012). The messages of two calls in one unit of work count separately.
