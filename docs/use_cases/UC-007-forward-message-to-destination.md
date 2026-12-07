# Use Case: Forward Message to Destination

## Overview

**Use Case ID:** UC-007  
**Use Case Name:** Forward Message to Destination  
**Primary Actor:** Application Operator  
**Secondary Actors:** Message Broker  
**Goal:** Pass the messages of one hand-over on to one destination of their message type — a queue or topic of the Message Broker, or an internal queue or topic — with their payloads and identifying details, and report whether the destination accepted them.  
**Trigger:** The outbox relay hands one or more messages to the relay handler of one of their message type's destinations (UC-003 step 7).  
**Status:** Approved  

**Requirements:** [FR-009, FR-012, FR-030, C-006](../requirements.md)  
**Layers:** Service

## Preconditions

- A relay handler implementation is configured for the kind of destination (UC-003 step 2).

## Main Success Scenario

1. Relay handler receives a hand-over of one or more messages from the outbox relay for its destination.
2. Relay handler determines the destination name: the name given with the destination type, or otherwise the delivery channel of the message type.
3. Relay handler prepares an outgoing message for each message in the form its kind of destination takes, by default with the payload as its body and the message id, message type, correlation id, receipt timestamp, and message properties as its headers.
4. Relay handler passes the outgoing messages to the Message Broker at the destination, in the order the messages were stored.
5. Message Broker accepts every message.
6. Relay handler reports to the outbox relay that the destination accepted the hand-over (BR-008).

## Alternative Flows

### A1: Internal destination

**Trigger:** The destination is an internal queue or topic (step 4)  
**Flow:**

1. Relay handler passes each whole message, with all its details, to the internal listeners of the queue or topic named by the delivery channel, and the listeners serving direct subscribers wake their waiting subscribe calls (UC-004 A5).
2. Every listener a message is passed to receives and processes it without failing (BR-003).
3. Use case continues at step 6.

### A2: Message Broker refuses or does not answer

**Trigger:** The Message Broker refuses a message, the destination does not exist, or the Message Broker does not confirm within the broker timeout (step 5)  
**Flow:**

1. Relay handler reports to the outbox relay that the destination did not accept the hand-over, with the error (BR-008).
2. Use case ends.

### A3: Header the destination cannot carry

**Trigger:** A message property cannot be carried as a header by the kind of destination, for example because of its name or size (step 3)  
**Flow:**

1. Relay handler reports to the outbox relay that the hand-over cannot be passed on, naming the message and the property (BR-008).
2. Use case ends.

### A4: Internal listener fails

**Trigger:** The destination is an internal queue or topic, and a listener a message is passed to fails while receiving or processing it (step 5)  
**Flow:**

1. Relay handler reports to the outbox relay that the destination did not accept the hand-over, with the listener's error (BR-008), so that the delivery does not become Complete: a tracked relay handler's delivery goes to Retry (UC-003 A5), and the delivery of the subscriber shared by the untracked relay handlers becomes Failed (UC-003 BR-004).
2. Use case ends.

## Postconditions

### Success Postconditions

- The destination holds every message of the hand-over in the form BR-002 gives for its kind, or every internal listener they were passed to has received and processed them without failing.
- The outbox relay knows that the destination accepted the hand-over.

### Failure Postconditions

- The outbox relay learns of every failure of a hand-over with its error, so that a tracked relay handler's delivery can be retried (UC-003 A5).
- No message in the outbox is changed by forwarding it.

## Business Rules

### BR-001: Destination name

A destination type with a name (for example `sqs:<arn>` or `rabbitmq:queue:orders`) is passed on to that name; one without a name uses the delivery channel of the message type. An internal queue or topic always uses the delivery channel (UC-003 BR-001).

### BR-002: What the destination receives

What a destination receives depends on its kind, and its relay handler decides how to pass the message on. An internal queue or topic receives the whole message with all its details. Every other destination receives by default the payload unchanged in meaning as the body, and as headers the message id, the message type, the correlation id, the receipt timestamp, and every message property in the order it was published.

### BR-003: Accepted means confirmed by the destination

A relay handler reports acceptance only after the Message Broker has confirmed that it holds the message; for an internal destination, once every listener the message was passed to has received and processed it without failing. A listener that fails is a refusal of the destination (A4).

### BR-004: Queue and topic

A queue hands each message to one of its consumers; a topic hands it to every consumer subscribed to it. An internal queue passes the message to one listener, an internal topic to every listener; on an internal topic, the failure of any one listener is a refusal (BR-003).

### BR-005: Broker timeout

A relay handler waits for the Message Broker's confirmation no longer than the broker timeout: that of the message type, or the global broker timeout of the outbox configuration, 10 seconds by default, where the message type sets none. No confirmation within it counts as a refusal.

### BR-006: Kinds of destinations

The kinds of destinations a relay handler serves are an Amazon SNS topic, an Amazon SQS queue, a Spring Cloud Stream binding, a RabbitMQ queue or topic, and an internal queue or topic (C-006).

### BR-007: One internal destination per message type

A message type has exactly one internal destination, and so one internal relay handler: the internal queue or the internal topic it names, or, when it names neither, the internal topic named by its delivery channel (UC-003 BR-001, UC-005 BR-003).

### BR-008: A hand-over is accepted or rejected as a whole

A relay handler reports one result for a hand-over. It reports acceptance only when the destination accepted every message of the hand-over. When the destination refuses or fails on one message, the relay handler reports the whole hand-over as not accepted. This also holds for messages that the Message Broker already took. Delivery is at least once (UC-002 BR-004), so the destination may receive those messages again.
