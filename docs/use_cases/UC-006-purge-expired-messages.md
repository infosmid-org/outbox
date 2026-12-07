# Use Case: Purge Expired Messages

## Overview

**Use Case ID:** UC-006  
**Use Case Name:** Purge Expired Messages  
**Primary Actor:** Scheduler  
**Goal:** Remove every message whose retention period has passed, together with its properties, deliveries, and attempts, unless one of its deliveries to a destination that is still declared, or to a direct subscriber, is still Pending or Retry, so that storage stays bounded without losing a delivery in progress.  
**Trigger:** The purge interval set in the outbox configuration has passed since the last purge.  
**Status:** Approved  

**Requirements:** [FR-020](../requirements.md)  
**Layers:** Service

## Preconditions

- The message registry is available (UC-005).

## Main Success Scenario

1. Scheduler starts the purge.
2. System makes this purge the only one running across all application instances.
3. System determines the messages whose retention period, counted from their receipt timestamp, has passed.
4. System removes each of those messages with its properties, its deliveries, and their attempts.
5. System reports the number of messages removed.
6. System releases the purge for the next run.

## Alternative Flows

### A1: Another purge is running

**Trigger:** Another application instance is already purging (step 2)  
**Flow:**

1. System skips this run.
2. Use case ends.

### A2: Nothing has expired

**Trigger:** No message's retention period has passed (step 3)  
**Flow:**

1. System removes nothing.
2. Use case continues at step 5.

### A3: Delivery still in progress

**Trigger:** An expired message has a delivery that is Pending or Retry and does not belong to a removed destination (step 4)  
**Flow:**

1. System keeps the message, its properties, its deliveries, and their attempts.
2. System considers the message again in the next purge.
3. Use case continues at step 5.

## Postconditions

### Success Postconditions

- No stored message has passed its retention period unless one of its deliveries that protects it (BR-002) is Pending or Retry.
- No property, delivery, or attempt remains for a removed message.
- Messages still within their retention period are unchanged.

### Failure Postconditions

- A message is removed only together with all its properties, deliveries, and attempts.
- No message with a Pending or Retry delivery that protects it (BR-002) is removed.

## Business Rules

### BR-001: Expiry

A message has expired once the retention period of its message type, in whole days, has passed since its receipt timestamp. The retention period in force at the time of the purge applies (UC-005 BR-009), also for a deactivated message type (UC-005 BR-006).

### BR-002: Only deliveries in progress protect a message

An expired message is removed once every delivery it has is Complete, Failed, or Discarded, or belongs to a destination removed from its message type; it is kept only while one of its other deliveries is Pending or Retry. The purge treats a delivery of a removed destination (UC-005 BR-008) as completed whatever its state, without changing it, and removes it together with its message. A subscriber or tracked relay handler that has no delivery of the message does not protect it. The retention period, typically months or longer, is far longer than relaying and receiving a message take, so a message normally reaches every tracked relay handler long before it expires.

### BR-003: Removal is complete

A message is removed together with its properties, its deliveries, and their attempts, or not at all.

### BR-004: Purge interval

The purge interval comes from the outbox configuration and defaults to one hour.

### BR-005: One purge at a time

Only one application instance purges at a time; a run that finds another purge running is skipped.
