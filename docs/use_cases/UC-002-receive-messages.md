# Use Case: Receive Messages

## Overview

**Use Case ID:** UC-002  
**Use Case Name:** Receive Messages  
**Primary Actor:** Subscriber  
**Goal:** Report the outcome of the messages handed over by a subscription — processed, failed, or discarded — so that each delivery reaches its state once only, failed messages are retried in order, and finished ones are not handed over again.  
**Trigger:** The Subscriber reports the outcome of one or more messages handed to it.  
**Status:** Approved  

**Requirements:** [FR-014, FR-015, FR-016, FR-017, FR-018, FR-019, FR-021](../requirements.md)  
**Layers:** API

## Preconditions

- Messages have been handed to Subscribers through their subscriptions (UC-004).

## Main Success Scenario

1. Subscriber reports, under its subscriber name, the outcome of one or more messages handed to it: for each message an acknowledgement, a failure with an error message, or a discard with a reason.
2. System finds the Subscriber's delivery of each reported message and holds it, so that no other report changes it and no subscribe call hands its message to the Subscriber again until its outcome is recorded (BR-010).
3. System checks that each held delivery is still Pending or in Retry.
4. System records each acknowledged delivery as Complete, with the time of the state change.
5. System releases the held deliveries and confirms the recorded outcome of each message to the Subscriber.

## Alternative Flows

### A1: Unknown subscriber name

**Trigger:** No subscription exists under the subscriber name (step 2)  
**Flow:**

1. System refuses the report and records nothing.
2. Use case ends.

### A2: Message was not handed to the Subscriber

**Trigger:** The Subscriber has no delivery of a reported message (step 2)  
**Flow:**

1. System reports that the message was not handed to the Subscriber and records nothing for it.
2. Use case continues at step 3.

### A3: Delivery is held by another report

**Trigger:** Another report of the Subscriber holds the delivery of a reported message (step 2)  
**Flow:**

1. System waits until the other report has recorded its outcome and released the delivery, then holds it for this report.
2. Use case continues at step 3.

### A4: Delivery already finished

**Trigger:** The delivery of a reported message is already Complete, Failed, or Discarded (step 3)  
**Flow:**

1. System leaves the delivery unchanged and reports its state to the Subscriber.
2. Use case continues at step 4.

### A5: Subscriber reports a failure

**Trigger:** The Subscriber reported a failure for a message whose delivery has not reached the maximum retries of its message type (step 4)  
**Flow:**

1. System records an attempt with the time and the error message on the Subscriber's delivery of that message (BR-009).
2. System sets the delivery to Retry, with its error and a retry time as BR-007 defines.
3. System holds back the later messages of that message type for the Subscriber until the delivery is Complete, Failed, or Discarded, also after its retry time has been reached (BR-006).
4. Use case continues at step 5.

### A6: Maximum retries reached

**Trigger:** The Subscriber reported a failure for a message whose delivery has reached the maximum retries of its message type (step 4)  
**Flow:**

1. System records an attempt with the time and the error message on the Subscriber's delivery of that message (BR-009).
2. System sets the delivery to Failed, with its error.
3. System releases the later messages of that message type for the Subscriber.
4. Use case continues at step 5.

### A7: Subscriber discards a message

**Trigger:** The Subscriber reported a discard for a message, with a reason (step 4)  
**Flow:**

1. System sets the Subscriber's delivery of that message to Discarded, with the reason as its error (BR-009).
2. System releases the later messages of that message type for the Subscriber.
3. Use case continues at step 5.

## Postconditions

### Success Postconditions

- Every message the Subscriber acknowledged has a Complete delivery for it, with the time of the state change.
- Every reported failure is recorded as an attempt with its time and error message, and its delivery is in Retry with a retry time, or Failed.
- Every discarded message has a Discarded delivery for the Subscriber, with the reason as its error.
- No delivery of the report is held any longer.

### Failure Postconditions

- A delivery that is Complete, Failed, or Discarded is never changed by a report.
- The outcome of a delivery is recorded by one report at a time, and no message is handed to the Subscriber again while a report holds its delivery.
- No message is changed, and the deliveries to other subscribers are not affected.

## Business Rules

### BR-001: Only handed-over messages have an outcome

A Subscriber reports outcomes only for messages handed to it through its subscription (UC-004); a delivery exists from the moment its message is first handed over. The report needs no waiting call: it may arrive after the subscribe call has returned.

### BR-002: Oldest first

Messages are handed over in the order they were stored, with the message id deciding between messages stored at the same instant. One reply may hold several ready messages, also of the same message type, up to the maximum number of messages and the size limits of the subscribe call (UC-004 BR-009).

### BR-003: Outcomes of one report are independent

Each message of a report is recorded on its own: a message that cannot be recorded does not stop the others, and the confirmation names the outcome of each.

### BR-004: Acknowledgement

With separate acknowledgement a delivery becomes Complete only when the Subscriber acknowledges it; with automatic acknowledgement UC-004 makes it Complete once the message has been handed over in full. Delivery is at least once: a message whose delivery is still Pending or in Retry is handed over again by a later subscribe call, so the Subscriber must tolerate duplicates.

### BR-005: Delivery states

A delivery is created as Pending when its message is first handed to the Subscriber. It becomes Complete when acknowledged, Retry when a failure is reported before the maximum retries of its message type is reached, Failed when a failure is reported at that maximum, and Discarded when the Subscriber discards the message. Complete, Failed, and Discarded are end states; such a delivery does not change again. Every state change records its time.

### BR-006: Ready messages

A message is ready for the Subscriber when it has no delivery to the Subscriber, or its delivery is Pending, or its delivery is in Retry and its retry time has been reached — and its delivery is not held by a report (BR-010), and no earlier message of the same message type has a delivery to the Subscriber in Retry. A later message waits until that earlier delivery is Complete, Failed, or Discarded, also after the earlier message's retry time has been reached; a message in Retry whose retry time has been reached is therefore handed over without the later messages of its type. A Pending delivery holds nothing back. A message type that does not allow multiple entries limits what a reply or a hand-over holds. It does not change when a message is ready (UC-004 BR-012, UC-003 BR-012).

### BR-007: Retry time

The retry time is the time of the failure plus the current delay of the delivery. The first retry waits the retry delay; every later retry multiplies the previous delay by the next backoff factor of the global retry settings, the last factor repeating for every further retry, and the delay never exceeds the maximum retry delay. The backoff factors default to a single factor of 2. The retry delay, the maximum retry delay, and the maximum retries are those of the message type, or the global settings where the message type sets none; delays are given in milliseconds.

### BR-008: Delivery is tracked per subscriber

Each Subscriber's progress on a message is recorded on its own delivery: the state, the number of retries, the retry time, the latest error, and every failed attempt. The message itself is never changed (see UC-001 BR-002).

### BR-009: Error message and discard reason

A recorded error message or discard reason is shortened to at most 2,000 characters. A failure reported without an error message is recorded with the error "No error given", and a discard reported without a reason with the error "No reason given".

### BR-010: A report holds each delivery it records

Every outcome — acknowledgement, failure, or discard — is recorded only after the System has found the delivery, holds it, and has checked that it is still Pending or in Retry. While a report holds a delivery, no other report changes it and no subscribe call hands its message to the Subscriber again (BR-006, UC-004 step 5). A second report of the same delivery waits for the first and then sees the state it recorded, so the outcome of a delivery is recorded once only and a finished delivery is never changed. Outside a held delivery, handing over stays at least once (BR-004).
