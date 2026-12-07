# Use Case: Manage Subscriptions

## Overview

**Use Case ID:** UC-004  
**Use Case Name:** Manage Subscriptions  
**Primary Actor:** Subscriber  
**Goal:** As a direct subscriber, record or update a subscription under the subscriber's name and receive, oldest first, the messages that match it — as many as the maximum number of messages, the reply size limits, and the single-entry limit allow — waiting up to a given timeout for them to arrive.  
**Trigger:** The Subscriber subscribes, giving its subscriber name, optionally a message age, optionally a timeout, a maximum number of messages, optionally a correlation id, zero or more message types, and whether its messages are acknowledged automatically.  
**Status:** Approved  

**Requirements:** [FR-012, FR-013, FR-014, FR-016, FR-019, FR-031, FR-036](../requirements.md)  
**Layers:** API

## Preconditions

- At least one message type is registered.

## Main Success Scenario

1. Subscriber subscribes, giving its subscriber name, optionally a message age, optionally a timeout, a maximum number of messages, optionally a correlation id, zero or more message types, and its choice of automatic acknowledgement.
2. System validates the subscription criteria.
3. System makes this call the only one delivering to the Subscriber, for as long as the call waits for messages.
4. System records a new subscription under the subscriber name, with the criteria and a starting point of the current time less the message age, or the current time when no age is given (BR-003).
5. System determines the messages that match the subscription, were received no earlier than its starting point, and are ready for the Subscriber (see UC-002 BR-006).
6. System hands those messages to the Subscriber, oldest first, up to the maximum number of messages, within the reply size limits (BR-009), and with at most one message of each message type that does not allow multiple entries (BR-012). System records a Pending delivery for each message handed to the Subscriber for the first time, in one unit of work with the hand-over (BR-011).
7. System releases the Subscriber for its next call.
8. Subscriber acknowledges each message it processed, or reports its failure, as UC-002 describes.

## Alternative Flows

### A1: Neither message type nor correlation id

**Trigger:** The Subscriber names no message type and no correlation id (step 2)  
**Flow:**

1. System refuses the subscription and states that at least one message type is required without a correlation id.
2. Use case ends.

### A2: Unknown message type

**Trigger:** A named message type is not registered (step 2)  
**Flow:**

1. System refuses the subscription and names the unknown message type.
2. Use case ends.

### A3: Subscriber subscribes again

**Trigger:** A subscription already exists under the subscriber name (step 4)  
**Flow:**

1. System replaces the stored message types, correlation id, and choice of automatic acknowledgement with the new ones, and keeps the starting point and the deliveries already recorded.
2. Use case continues at step 5.

### A4: Another call is already waiting

**Trigger:** Another call of the same Subscriber is still waiting for messages (step 3)  
**Flow:**

1. System refuses the new call before recording anything, leaving the stored subscription unchanged.
2. Use case ends.

### A5: No message is ready yet

**Trigger:** No message that matches the subscription is ready for the Subscriber (step 5)  
**Flow:**

1. System waits, still holding the Subscriber, until it is notified that new messages are available or a retry time of the Subscriber's deliveries is reached.
2. Use case continues at step 5.

### A6: Timeout reached

**Trigger:** The timeout passes while no message is ready for the Subscriber (step 5)  
**Flow:**

1. System hands nothing to the Subscriber.
2. Use case continues at step 7.

### A7: Automatic acknowledgement

**Trigger:** The Subscriber chose automatic acknowledgement (step 6)  
**Flow:**

1. System records the delivery of each message as Complete when the whole reply has been written to the Subscriber (BR-011).
2. Use case continues at step 7.

### A8: Oldest ready message exceeds the reply size limit

**Trigger:** The oldest ready message alone is larger than the reply size limit that applies to it (step 6)  
**Flow:**

1. System hands that message over on its own, and records a Pending delivery for it when it is handed over for the first time.
2. Use case continues at step 7.

### A9: Reply cannot be written to the Subscriber

**Trigger:** The System cannot write the whole reply to the Subscriber (step 6)  
**Flow:**

1. System undoes the deliveries it recorded for the reply, so that the messages are handed over again by a later call (BR-011).
2. Use case continues at step 7.

### A10: Writing the reply times out

**Trigger:** The writing of the reply to the Subscriber times out (step 6)  
**Flow:**

1. System records for each message of the reply a failed attempt with the error "timeout" and sets its delivery to Retry, as UC-002 A5 and A6 describe for a reported failure (BR-011).
2. Use case continues at step 7.

### A11: Several ready messages of a single-entry message type

**Trigger:** More than one message of a message type that does not allow multiple entries is ready for the Subscriber (step 6)  
**Flow:**

1. System hands over only the oldest ready message of that message type (BR-012).
2. System leaves the later ready messages of that message type for a later call.
3. Use case continues at step 7.

## Postconditions

### Success Postconditions

- A subscription exists under the subscriber name, with the criteria of the latest call and the starting point of the first one.
- Every message handed over has a delivery for the Subscriber: Complete with automatic acknowledgement, otherwise Pending until the Subscriber acknowledges it or reports its failure. After a timeout of the reply (A10), the delivery is in Retry, or Failed at the maximum retries.
- The Subscriber is free for its next call.

### Failure Postconditions

- A refused subscription leaves the stored subscription, if any, unchanged.
- No delivery is Complete unless the Subscriber acknowledged it, or it chose automatic acknowledgement and the message was handed to it in full.
- No message is changed, and the deliveries to other subscribers are not affected.

## Business Rules

### BR-001: The subscriber record is the subscription

A direct subscriber's subscription is kept on its subscriber record, identified by the subscriber name and the kind of subscriber: its message types, its correlation id, its choice of automatic acknowledgement, and its starting point. The first call with a new name creates it; a subscriber does not remove it. A tracked relay handler with the same name is a subscriber of another kind and does not conflict with it.

### BR-002: Subscription criteria

A subscription names a correlation id, one or more message types, or both; at least one message type is required when there is no correlation id. Every criterion given must match: a message must be of one of the named message types, and carry the named correlation id when one is given.

### BR-003: Starting point from the message age

The message age is optional and counts only when the subscription is created: its starting point is the time of that first call less the age, or the time of that first call when no age is given, and only messages received at or after it are delivered. A later call keeps the starting point, whatever age it gives.

### BR-004: Criteria follow the latest call

Each call replaces the stored message types, correlation id, and choice of automatic acknowledgement. Deliveries already recorded keep their state.

### BR-005: One waiting call per subscriber

Only one call delivers to a Subscriber at a time; it holds the Subscriber while it waits for messages and releases it when it returns or when the Subscriber stops responding and its reservation expires. A reservation expires 30 seconds after the timeout of its call; the 30 seconds are a setting of the outbox configuration.

### BR-006: Waiting up to the timeout

A call returns as soon as messages are ready, handing over every ready message that matches the subscription, up to the limits of BR-009 and BR-012; when none are ready it waits for them, at most until the timeout passes, and then returns with nothing. The timeout is optional; a call without one waits at most 30 seconds, and a timeout of 0 returns at once. The wait holds only the reservation of BR-005, not a unit of work.

### BR-007: Order and readiness

Messages are handed over oldest first, and a message of a type whose earlier message is in Retry for the Subscriber is held back, as UC-002 BR-002 and UC-002 BR-006 define.

### BR-008: Unacknowledged messages are handed over again

A message whose delivery is still Pending when the next call starts is handed to the Subscriber again; delivery is at least once.

### BR-009: Maximum number of messages and reply size limits

A call hands over at most the maximum number of messages it gives; zero or less means no limit by number. Sizes are counted uncompressed, as UC-001 BR-011 defines, against the reply size limit: the messages of a message type with a reply size limit of its own together stay within that limit, which may be larger than the global one, and the messages of the message types without one together stay within the global reply size limit, 1 MB by default. A reply ends before the first message that would exceed a limit; that message and the later ones are handed over by a later call.

### BR-010: An oversized message is handed over alone

Publishing refuses a message over its message size limit, 100 KB by default (UC-001 BR-011), so with the default limits every message fits within the reply size limit, 1 MB by default. A message alone exceeds the reply size limit that applies to it only when its message type allows larger messages than that reply size limit. When the oldest ready message alone is larger than the reply size limit that applies to it, it is handed over as the only message of its reply, so that it never holds the Subscriber back.

### BR-011: The hand-over is one unit of work

Finding the ready messages, recording their deliveries, and writing the reply to the Subscriber happen in one unit of work. When the reply cannot be written, the unit of work is undone (A9). With automatic acknowledgement, the deliveries become Complete only after the whole reply is written; without it, only an acknowledgement, a failure, or a discard of UC-002 changes a delivery. When the writing of the reply times out, every delivery of the reply goes to Retry with the error "timeout", or to Failed at the maximum retries (A10, UC-002 A6).

### BR-012: A single-entry message type

A reply holds at most one message of a message type that does not allow multiple entries (UC-005 BR-011). That message is the oldest ready one. A reply may still hold messages of other message types. The later ready messages of the single-entry message type stay ready for a later call. The oldest ready message includes a message whose delivery is still Pending (BR-008). The next call hands that message over again, and no later message of its type, until its delivery is Complete, Failed, or Discarded. The limits of BR-009 still apply to the message, and A8 applies when it is too large. A message that this rule leaves for a later call does not count toward the limits of BR-009. The reply continues with the next message.
