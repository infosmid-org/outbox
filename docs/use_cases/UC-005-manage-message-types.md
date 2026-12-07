# Use Case: Manage Message Types

## Overview

**Use Case ID:** UC-005  
**Use Case Name:** Manage Message Types  
**Primary Actor:** Message Type Owner  
**Goal:** Register, update, deactivate, and reactivate the message types the Message Type Owner owns while the outbox runs — each with its delivery channel, destination types, retention period, and optional retry settings, message size limit, reply size limit, broker timeout, and multiple entries setting — so that publishing and relaying use the new definitions without a restart.  
**Trigger:** The Message Type Owner sends a registration, update, deactivation, or reactivation of a message type.  
**Status:** Approved  

**Requirements:** [FR-008, FR-023, FR-024, FR-026, FR-027, FR-028, FR-029, FR-030, FR-031, FR-032, FR-034, NFR-005](../requirements.md)
**Layers:** API

## Preconditions

- The outbox is running with its message registry available.

## Main Success Scenario

1. Message Type Owner registers a message type, naming itself as owner and giving the message type's name, delivery channel, one or more destination types, retention period, and optionally its retry settings, message size limit, reply size limit, broker timeout, and multiple entries setting.
2. System validates the definition.
3. System checks that the message type prefix of the name does not overlap a message type prefix of another owner.
4. System registers the message type with the Message Type Owner as its owner, and records each destination of it as receiving the messages received from its start point (BR-008).
5. System announces the change within the outbox, and the outbox relay reloads the message type definitions (UC-003 A3).
6. System replies with the registered message type.

## Alternative Flows

### A1: Invalid definition

**Trigger:** The definition breaks a rule of BR-002 to BR-005 or BR-011 (step 2)  
**Flow:**

1. System refuses the registration and names every rule broken.
2. Use case ends.

### A2: Prefix of another owner

**Trigger:** The message type prefix of the name overlaps a message type prefix of another owner (BR-007), also when another owner already registered a message type with the name (step 3)  
**Flow:**

1. System refuses the registration and names the overlapping prefix, without naming its owner's message types.
2. Use case ends.

### A3: Message type already registered by the same owner

**Trigger:** A message type with the name is registered and the Message Type Owner owns it (step 4)  
**Flow:**

1. System replaces the message type's delivery channel, destination types, retention period, retry settings, message size limit, reply size limit, broker timeout, and multiple entries setting with the new ones.
2. System records a destination that is new to the message type, or named again after it was removed, as receiving the messages received from its start point (BR-008), keeps the start point of a destination that stays named and keeps its subscriber, gives a new start point to a destination that gets a different subscriber (BR-008), and deactivates a destination the definition no longer names, keeping its deliveries.
3. Use case continues at step 5.

### A4: Message Type Owner deactivates a message type

**Trigger:** The Message Type Owner deactivates one of its active message types instead of registering one (step 1)  
**Flow:**

1. System records the time the message type was deactivated.
2. Use case continues at step 5.

### A5: Message Type Owner reactivates a message type

**Trigger:** The Message Type Owner reactivates one of its deactivated message types instead of registering one (step 1)  
**Flow:**

1. System makes the message type active again with its current definition.
2. Use case continues at step 5.

### A6: Deactivation or reactivation of a message type the Message Type Owner does not own

**Trigger:** The message type to deactivate or reactivate is not registered, or another owner owns it (step 1)  
**Flow:**

1. System refuses the request and changes nothing.
2. Use case ends.

### A7: Message type is already in the requested state

**Trigger:** The Message Type Owner deactivates one of its deactivated message types, or reactivates one of its active message types (step 1)  
**Flow:**

1. System accepts the request and changes nothing (BR-010).
2. Use case continues at step 6.

## Postconditions

### Success Postconditions

- The message type is registered with the Message Type Owner as its owner and the definition last given, active or deactivated as last requested.
- No message type prefix of one owner overlaps a message type prefix of another owner.
- The outbox relay uses the new definition for every message it relays after the reload.

### Failure Postconditions

- A refused request leaves the message registry unchanged.
- No message type is changed, deactivated, or reactivated by an owner other than its own.
- No stored message or delivery is removed.

## Business Rules

### BR-001: Ownership

Every message type has one owner, the system named in the request that first registered it. Only its owner updates, deactivates, or reactivates it; only the System Administrator changes its owner (UC-009). Until the authentication of NFR-005 is in place, the owner named in the request is trusted.

### BR-002: Message type name

The name of a message type identifies it, is at most 128 characters, and is unique in the message registry. A message type is never renamed; a new name is a new message type.

### BR-003: Delivery channel and destination types

A message type has a delivery channel of at most 255 characters and one or more destination types of the forms UC-003 BR-001 lists, together at most 4,000 characters. Every destination type must be of one of those forms and have a relay handler implementation configured; a message type with an invalid destination type is refused (A1). A message type names at most one internal destination type, an internal queue or an internal topic; a definition with more than one is refused (A1). A destination type that occurs more than once in a definition is refused (A1). A message type that names none gets an internal topic named by its delivery channel (UC-003 BR-001).

### BR-004: Retention period

The retention period is a whole number of days, at least 1.

### BR-005: Retry settings, size limits, and broker timeout

The retry delay and the maximum retry delay are given in milliseconds and are at least 1, and the maximum retry delay is not smaller than the retry delay; the maximum retries is at least 0. The message size limit, the reply size limit, and the broker timeout are at least 1; each size limit may be larger than its global one, and the message size limit may be larger than the reply size limit (UC-004 BR-010). A setting the message type does not give is the global one.

### BR-006: A deactivated message type

A deactivated message type stays in the message registry: new messages of it are refused as of an unregistered type (UC-001 A2), while its stored messages are still delivered and purged after their retention period (UC-006).

### BR-007: Message type prefixes

The message type prefix of a name is the name up to and including its last `.`; a name without a `.` is its own prefix, with a `.` added. An owner holds the prefixes of all the message types it owns, without limit. Two prefixes overlap when they are equal or one starts with the other: `ci.a.` overlaps `ci.a.b.`, but `ci.a.` does not overlap `ci.ab.`. A registration is refused when its prefix overlaps a prefix of another owner (A2). Because a name that another owner registered has an overlapping prefix, A2 also refuses it.

### BR-008: A destination receives the messages from its start point

When a destination is added to a message type — at its registration, by an update, or again after an update removed it — its start point is the time of the change less the relay message age, one global setting of the outbox configuration that applies to the subscribers of all relay handlers, or the time of the change when no relay message age is set; the age is applied when the destination's subscription is created, as for a direct subscriber's subscription (UC-004 BR-003). It receives the messages of the type received at or after that point; messages stored earlier are not relayed to it, and a message that already has a delivery to it from before its removal is not handed to it again. A destination that stays in the definition keeps its start point, also when the relay message age changes. It also keeps its start point when the delivery channel changes and the destination keeps its subscriber. A destination that stays in the definition gets a different subscriber in two cases: the delivery channel changes for a tracked relay handler without a destination name, or the relay handler implementation of its kind changes between tracked and untracked. In both cases, the destination gets a new start point, as for an added destination: the time of the change less the relay message age, or the time of the change when no relay message age is set. For a changed delivery channel, the time of the change is the time of the update. For a changed relay handler implementation, the time of the change is the time the outbox starts with the new configuration. At that start, the outbox relay gives every such destination its new subscriber and its new start point (UC-003 A8). In both cases, the open deliveries of the old subscriber are kept and end as Failed, as UC-003 BR-011 defines. A destination removed from the definition is deactivated and receives no further messages; its deliveries are kept.

### BR-009: Changes apply from the next use

A changed retention period is used by the next scheduled purge to decide which messages to remove (UC-006), and changed retry settings apply from the next retry of every delivery of the type.

### BR-010: Repeated deactivation and reactivation

A deactivation of a deactivated message type and a reactivation of an active message type are accepted and change nothing. A deactivated message type keeps the first time it was deactivated.

### BR-011: Multiple entries

The multiple entries setting is optional and is true or false. A message type that does not give it allows multiple entries. A message type that does not allow multiple entries has at most one message in a call to publish (UC-001 BR-013), in a subscribe reply (UC-004 BR-012), and in a hand-over to a relay handler (UC-003 BR-012). A changed setting applies from the next call to publish, subscribe reply, or hand-over. An update that does not give the setting sets it to allow multiple entries.
