# Open Questions

Questions about the specification that the specification does not answer yet. A question is `Resolved` only when
the answer is in the specification itself; **Resolved in** names where. Resolved and withdrawn questions stay as
history.

## OQ-001: Does a new subscription receive messages stored before it was made?

**Element:** Entity: OUTBOX_SUBSCRIPTION  
**Raised by:** /entity-model, 2026-12-03  
**Blocking:** Yes  
**Status:** Resolved  

A delivery is created only at the first attempt, so a message without a delivery for a subscribed subscriber counts
as pending. As modelled, a new subscription therefore receives every message still stored on its queue, however old.
Readings: (a) a new subscription receives every stored message of the queue (replay); (b) it receives only messages
stored at or after the subscription's `created_at`.

**Answer:** the subscriber intial subscriptions indicates how far back they want to go.  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** Entity: OUTBOX_SUBSCRIPTION.deliver_from, Entity: OUTBOX_DELIVERY  

## OQ-002: When may a message be deleted?

**Element:** Entity: OUTBOX_MESSAGE  
**Raised by:** /entity-model, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  

OUTBOX_MESSAGE is immutable and no longer carries `published_at`, so nothing on the message marks it as finished.
The model has no retention or clean-up rule. Readings: (a) once every subscriber subscribed to its queue has a
delivered delivery for it; (b) after a fixed retention period, whether or not it has been delivered; (c) never by the
outbox, left to the application.

**Answer:** message deletion will be a separate use-cases that operates on retention configuration per message type.  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** Entity: OUTBOX_MESSAGE, Entity: OUTBOX_MESSAGE_TYPE.retention_days  

## OQ-003: How does delivery work per subscriber?

**Element:** UC-002  
**Raised by:** /entity-model, 2026-12-03  
**Blocking:** Yes  
**Status:** Resolved  

UC-002 still describes one Message Consumer, a lease per queue, and messages marked published. The entity model now
has subscribers, subscriptions, a lease per subscription, and a delivery per message and subscriber. Open points: is
the secondary actor Message Consumer now the subscriber; is the lease acquired per subscription; does a failure
record attempts and the error on the subscriber's deliveries only.

**Answer:** the subscriber request is used to query outbox-message and outbox-delivery to determine what has not been delivered and return those messages and then use internal subscription notification listener to determine new messages are available and then deliver those that match criteria. the subscriber request messages by a zero or more types and/or a correlation_id. The outbox_message entity must have a correlation id which is 255 character string  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** UC-002, UC-001 BR-006  

## OQ-004: Does publishing still register the queue?

**Element:** UC-001 step 6  
**Raised by:** /entity-model, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  

UC-001 step 6 registers each new queue so it becomes available for delivery, which today creates the queue's lease.
Leases now belong to subscriptions, so a queue may need no registration at publish time. Readings: (a) publishing
registers nothing, and a queue becomes deliverable through its subscriptions; (b) publishing still records the queue,
for example so subscribers can see which queues exist.

**Answer:** publishing does not register the queue, the subscription does  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** UC-001 BR-008  

## OQ-005: What does a subscription cover now that messages have no queue?

**Element:** Entity: OUTBOX_LEASE  
**Raised by:** /use-case-spec, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** A subscription covers one message type; ordering and the one-request-at-a-time reservation apply per subscription.  

Messages no longer carry a queue; they carry a message type, which names a destination (deliver_to) and a destination
type (TOPIC or QUEUE). The entity model still links a subscription to a queue. UC-002 is written as "messages covered
by the subscriber's subscriptions". Readings: (a) a subscription covers one message type; (b) a subscription covers a
destination, and so every message type delivered to it.

**Answer:** Drop subscriptions: requests name the message types directly, the lease moves to the subscriber, and the relay needs no subscription rows.  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** Entity: OUTBOX_LEASE, Entity: OUTBOX_DELIVERY  

## OQ-006: How does a subscriber confirm that it received a message?

**Element:** UC-002 step 5  
**Raised by:** /use-case-spec, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** The subscriber confirms the messages handed to it; a message it does not confirm stays undelivered.  

The answer to OQ-003 says the subscriber requests messages and receives them, but not how a message becomes delivered.
Readings: (a) explicit confirmation of the messages handed over; (b) a message counts as delivered as soon as it has
been handed over.

**Answer:** each relay handler will set the state itself. the handler will have a method indicating if it needs to support retries and message tracking. for each of those handlers the core outbox relay will set to the state comfirmed when the handler returns without an exception. All within a transaction using transaction template. Thus the relay will create and complete a transaction for each 'durable' handler. The handlers reponsible for internal notifications will not require retries. The direction subscription processing will update the delivery state depending on the client indicates in the request that it will acknowledge separately or automatically. The automatic acknowledgement will require the HTTP endpoint to write and flush to http servlet response stream and confirm no output failure. Thus the core service providing capabilities to endpoints will provide an acknowledge and failure method that indicates the response could not be delivered or the direct subscriber reported failure or acknowledged receipt. The endpoint will pass timestamp and age along with request and response with resulting messages. when automatic acknowledgement is enabled it will acknowledge the message on successful write and flush of outputstream.  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** UC-002 BR-004  

## OQ-007: Can a message of an unregistered type be published?

**Element:** UC-001 A2  
**Raised by:** /use-case-spec, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** No; publishing an event of an unregistered message type is rejected.  

The message type decides the destination and the retention of a message, so a message of an unknown type has neither.
Readings: (a) rejected; (b) stored, and delivered or kept only once its type is registered.

**Answer:** No an immediate error will be throw by service when message type is not registered. the endpoint will return a precondition failed error code.  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** UC-001 A2  

## OQ-008: Do the message types and the correlation id of a request combine?

**Element:** UC-002 BR-004  
**Raised by:** /use-case-spec, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** Both must match: a message must be of one of the named types and carry the named correlation id.  

The subscriber requests messages by zero or more types and/or a correlation id. Readings: (a) both must match;
(b) either one matching is enough.

**Answer:** all requirements provided must match when multiple message types are provided then at least one must match  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** UC-002 BR-003  

## OQ-009: What happens after a subscriber reports a failure?

**Element:** UC-002 A3  
**Raised by:** /use-case-spec, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** The request ends, nothing after the failed message is handed over, and the next request starts again with the failed message; the outbox applies no retry delay.  

The earlier relay retried a failed batch after an exponential backoff. With subscriber requests the subscriber decides
when to request again. Readings: (a) the request ends and the subscriber retries; (b) the outbox retries the message
within the same request after a delay.

**Answer:** when a subscriber reports a failure the delivery-attempt entry is created and delivery is updated with same error and state of retrying subject to max-retries. The subscriber may report discard and message which only writes message to error and sets state to discared. completed and discarded are valid end states for delivery  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** UC-002 A6  

## OQ-010: Does the destination type change how messages are delivered?

**Element:** Entity: OUTBOX_MESSAGE_TYPE.destination_type  
**Raised by:** /entity-model, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** It is routing data only: the subscriber uses it to publish to the right kind of broker destination, and every subscriber of the message type receives every message.  

A message type names a destination (`deliver_to`) and whether it is a TOPIC or a QUEUE. Readings: (a) routing data
for the subscriber only; (b) it changes delivery inside the outbox: TOPIC delivers each message to every subscriber,
QUEUE to only one subscriber, so at most one delivery per message is confirmed.

**Answer:** Routing only: every subscriber gets its own delivery of every message; TOPIC or QUEUE only selects the relay handler and the kind of broker destination. Refined: the destination types will be a combination of one or more of the following sns:<arn>,sqs:<arn>,stream[:<binding>],rabbitmq:queue[:<queue-name>],rabbitmq:topic[:<topic-name>],internal:queue[:name],internal:topic[:name] for internal:queue or internal:topic the name delivery-channel is used as name. For the other types the extra value my be optional and then the delivery-channel is used unless provided. There may be multiple of same type with different names.  
**Answered by:** Corneil du Plessis, 2026-12-03; Corneil du Plessis, 2026-12-03 (refinement)  
**Resolved in:** Entity: OUTBOX_MESSAGE_TYPE.destination_type  

## OQ-011: Is the retention period part of the message type?

**Element:** Entity: OUTBOX_MESSAGE_TYPE.retention_days  
**Raised by:** /entity-model, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** Yes; `retention_days` is an attribute of OUTBOX_MESSAGE_TYPE, and the separate OUTBOX_RETENTION entity is removed.  

The answer to OQ-002 puts retention per message type, and OUTBOX_RETENTION had one row per message type. Readings:
(a) one attribute of the message type; (b) a separate retention entity referencing the message type, for example to
keep a history of retention changes.

**Answer:** Message registry will determine that message-type, delivery-channel and destination-type along with retention period.  
**Answered by:** Corneil du Plessis, 2026-12-03 (requirements brief)  
**Resolved in:** Entity: OUTBOX_MESSAGE_TYPE.retention_days  

## OQ-012: How long may a message type name and a destination name be?

**Element:** Entity: OUTBOX_MESSAGE_TYPE  
**Raised by:** /entity-model, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** At most 255 characters each for `message_type` and `deliver_to`.  

No limit was given. Readings: (a) 255 characters, as for the correlation id; (b) the limit of the target broker's
destination names, which differs between brokers.

**Answer:** message-type 128 chars, deliver-to 255 chars, destination_type 4000 chars, delivery-channel 255 chars  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** Entity: OUTBOX_MESSAGE_TYPE  

## OQ-013: How does the outbox relay obtain the messages it relays?

**Element:** UC-003 step 4  
**Raised by:** /use-case-spec, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** The outbox relay is a subscriber: it holds a subscription to every registered message type and receives the messages as described in UC-002.  

UC-002 delivers messages to subscribers; UC-003 hands messages to outbox handlers by message type. Readings: (a) the
relay is a subscriber and uses UC-002; (b) the relay reads undelivered messages directly, without subscriptions;
(c) each outbox handler is a subscriber of its own.

**Answer:** the outbox relay will use a combination or listen/notify and skip locked to read the outbox-message table and delivery to handlers. the outbox-relay will register itself as a subscriber in order to handle that delivery status of messages it delivers to handlers.  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** UC-003 step 4, UC-003 step 5, UC-003 A2, UC-003 BR-008, UC-003 BR-009, UC-003 BR-010  

## OQ-014: Does the outbox relay wait before offering a rejected message again?

**Element:** UC-003 A3  
**Raised by:** /use-case-spec, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** Yes, with the delay of the earlier relay: 5 seconds, doubled for every failed attempt, at most 5 minutes; only the message type of the rejected message is held back.  

OQ-009 assumes that the outbox itself applies no retry delay to a subscriber's request, so the delay belongs to the
relay as a subscriber. Readings: (a) the earlier exponential delay; (b) a fixed delay; (c) no delay.

**Answer:** global relay-timeout, backoff and max-relay-timeout will determine behaviour.  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** UC-003 BR-006  

## OQ-015: What are the global default retry settings?

**Element:** FR-007  
**Raised by:** /requirements, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** Retry delay 5 seconds, maximum retry delay 5 minutes, maximum retries 10.  

The brief says the retry delay and maximum retry delay are configured globally and may be overridden per message
type, but gives no default values and no default for the maximum number of retries. The 5 seconds and 5 minutes are
the defaults of the existing relay; the 10 retries is new.

**Answer:** assumption is correct. The values will be configurable in spring application configuration properties for outbox.relay  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** FR-007  

## OQ-016: Is 1 second at the 95th percentile the right relay latency?

**Element:** NFR-001  
**Raised by:** /requirements, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** 95% of committed messages reach their relay handler within 1 second while notifications arrive.  

The brief names LISTEN/NOTIFY for wake-up but no latency target. Readings: (a) 1 second at p95; (b) a tighter target
such as 100 milliseconds; (c) no latency target.

**Answer:** 500ms at p95  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** NFR-001  

## OQ-017: How long may a message wait when notifications are lost?

**Element:** NFR-002  
**Raised by:** /requirements, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** 2 seconds, from the existing poll interval of 1 second plus processing.  

The relay polls as a safety net, but the brief gives no interval. Readings: (a) 2 seconds; (b) a longer bound such as
30 seconds to reduce database load.

**Answer:** 5 seconds  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** NFR-002  

## OQ-018: How is "no message loss" tested and how many relay instances must share the work?

**Element:** NFR-003  
**Raised by:** /requirements, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** 0 lost messages over 10,000 messages with relay restarts (NFR-003), and up to 4 concurrent relay instances (NFR-004).  

The brief asks for at-least-once delivery through SKIP LOCKED and several relays but sets no numbers; the 4 instances
follow the existing concurrency tests.

**Answer:** the amount of relay workers should be configurable. testing with 1 and 4 workers. Added: zero-loss 10k messages test with 1 worker and another test to 50k messages with 4 workers.  
**Answered by:** Corneil du Plessis, 2026-12-03; Corneil du Plessis, 2026-12-03 (addition)  
**Resolved in:** NFR-003  

## OQ-019: Is a lease held per subscriber, or per subscriber and message type?

**Element:** Entity: OUTBOX_LEASE  
**Raised by:** /entity-model, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** Per subscriber and message type: one lease row for each pair, created on first use.  

The answer to OQ-005 moves the lease from the subscription to the subscriber. One lease per subscriber would let only
one relay instance work at a time (the outbox relay is a single subscriber), against NFR-004. A lease per subscriber
and message type keeps the order per type (FR-019) and lets several relay instances share the types. Readings: (a) per
subscriber and message type; (b) per subscriber only, with one request or relay instance at a time.

**Answer:** lease per subscriber  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** Entity: OUTBOX_LEASE  

## OQ-020: Does a subscriber record whether it is the outbox relay or a direct subscriber?

**Element:** Entity: OUTBOX_SUBSCRIBER.subscriber_kind  
**Raised by:** /entity-model, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** Yes, `subscriber_kind` with the values RELAY and DIRECT.  

The glossary separates the outbox relay from a direct subscriber, but the requirements do not say whether the
distinction is stored. Readings: (a) a stored kind; (b) only the subscriber's name tells them apart.

**Answer:** subscriber-kind with RELAY, DIRECT or other type specific to the handler/listener  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** Entity: OUTBOX_SUBSCRIBER.subscriber_kind  

## OQ-021: In which unit are the per-type retry delays given?

**Element:** Entity: OUTBOX_MESSAGE_TYPE.retry_delay_ms  
**Raised by:** /entity-model, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** Whole seconds for `retry_delay_seconds` and `max_retry_delay_seconds`.  

FR-008 lets a message type override the retry delay and the maximum retry delay but sets no unit. Readings: (a) whole
seconds; (b) milliseconds, for retry delays below one second.

**Answer:** retry-delay in milliseconds. Refined: retry-delay and max-retry-delay should be milliseconds and update names where used accordingly  
**Answered by:** Corneil du Plessis, 2026-12-03; Corneil du Plessis, 2026-12-03 (refinement)  
**Resolved in:** Entity: OUTBOX_MESSAGE_TYPE.retry_delay_ms  

## OQ-022: How long may a subscriber kind be?

**Element:** Entity: OUTBOX_SUBSCRIBER.subscriber_kind  
**Raised by:** /entity-model, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** At most 64 characters.  

The answer to OQ-020 allows kinds other than RELAY and DIRECT that a relay handler or listener defines, so the
length of the two fixed values no longer bounds it. Readings: (a) 64 characters; (b) 128 characters, as for the
subscriber's name.

**Answer:** the assumption is correct.  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** Entity: OUTBOX_SUBSCRIBER.subscriber_kind  

## OQ-023: By how much does the retry delay grow with every retry?

**Element:** UC-002 BR-007  
**Raised by:** /use-case-spec, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** The retry delay doubles for every earlier retry, capped at the maximum retry delay, as in the existing relay.  

FR-017 says the wait grows with every retry up to the maximum retry delay but not by how much. Readings: (a) doubled
for every retry (exponential backoff); (b) the retry delay added once more for every retry (linear backoff).

**Answer:** global configuration will provide a list of factors with the default being 2 and the last factor in the list is applied until max-retry-delay is reached.  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** UC-002 BR-007  

## OQ-024: What happens to a destination type without a relay handler implementation?

**Element:** UC-003 A2  
**Raised by:** /use-case-spec, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** The relay reports the message type and the destination type, relays the type's other destinations, and holds back the messages for that destination until an implementation is configured.  

FR-009 lets the configuration choose the relay handler implementation per destination type, but does not say what
happens when a registered message type names a destination type that has none. Readings: (a) report it and hold the
messages back for that destination only; (b) refuse to start the relay; (c) refuse to register such a message type
(UC-005).

**Answer:** system will report error on startup and exit  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** UC-003 A2  

## OQ-025: Does a subscribe call return as soon as messages are ready, or wait out its timeout?

**Element:** UC-004 BR-006  
**Raised by:** /use-case-spec, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** It returns as soon as ready messages have been handed over, and waits up to the timeout only while none are ready.  

The subscribe call carries a timeout for waiting for messages, and the lease holds while the direct subscriber waits.
Readings: (a) return with the first ready messages; (b) keep handing over new messages until the timeout passes.

**Answer:** subscribe will return all available messages matching the requirement. However there is a need to an argument indicating max number of messages which limits the amount of messages returned by subscribe call with 0 or less than 0 indicating all available messages within a size limit. The size limit will be configured globally and can be overridden on message-type. The default will be 1MB uncompressed. This means the subscribe method will determine the uncompressed size of each message before cutoff.  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** UC-004 BR-006, UC-004 BR-009, UC-004 BR-010, UC-004 A8  

## OQ-026: May a direct subscriber use the name of a relay handler's subscriber?

**Element:** UC-004 A3  
**Raised by:** /use-case-spec, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** No; the subscription is refused because the name is taken.  

Subscriber names are unique, and tracked relay handlers are subscribers too. Readings: (a) refuse the subscription;
(b) direct subscribers and relay handlers have separate name spaces.

**Answer:** The unique subscriber key will be name and kind.  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** UC-004 BR-001  

## OQ-027: Does one unrecordable outcome stop the rest of a report?

**Element:** UC-002 BR-003  
**Raised by:** /use-case-spec, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** No; each outcome of a report is recorded on its own, and the confirmation names the outcome of each message.  

A Subscriber may report the outcome of several messages at once, and one of them may have no delivery or an already
finished one. Readings: (a) record the others and report the problem per message; (b) refuse the whole report.

**Answer:** Assumption accepted  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** UC-002 BR-003  

## OQ-028: Does an invalid message type declaration stop the outbox from starting?

**Element:** UC-005 A1  
**Raised by:** /use-case-spec, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** Yes; every invalid declaration is reported, the message registry stays unchanged, and the outbox does not start.  

Message types are declared in the application configuration and read at startup. Readings: (a) refuse to start the
outbox; (b) skip the invalid declarations and start with the valid ones.

**Answer:** Assumption correct.  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** UC-008 A2, UC-008 BR-002  

## OQ-029: When do changed retention and retry settings apply to stored messages?

**Element:** UC-005 BR-008  
**Raised by:** /use-case-spec, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** A changed retention period applies to every stored message of the type, and changed retry settings apply from the next retry of every delivery.  

A declaration may change the retention period or the retry settings of a message type that already has stored
messages and deliveries in Retry. Readings: (a) the new settings apply to stored messages and open deliveries;
(b) only messages received after the change use them.

**Answer:** After changes the next scheduled message cleanup will use later configuration to determine which message to delete.  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** UC-005 BR-009  

## OQ-030: Which details of a message travel with it to the destination?

**Element:** UC-007 BR-002  
**Raised by:** /use-case-spec, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** The payload is the body; the message id, message type, correlation id, receipt timestamp, and every message property travel as headers.  

The glossary says message properties are typically passed on as headers, but not which other details of the message
the destination receives. Readings: (a) all identifying details plus the properties as headers; (b) the properties
only; (c) a configurable selection per destination type.

**Answer:** It depends on the destination. A message class will hold everything and be delivered internally, for most messaging services the assumptions from question is the default. However the handler will be making the decision on how to deliver the message.  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** UC-007 BR-002, UC-007 A1  

## OQ-031: How long does a relay handler wait for the Message Broker to confirm?

**Element:** UC-007 BR-005  
**Raised by:** /use-case-spec, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** A broker timeout from the outbox configuration, 10 seconds by default; no confirmation within it counts as a refusal.  

A broker that does not answer would otherwise hold a relay worker indefinitely. Readings: (a) one configurable
timeout, 10 seconds by default; (b) a timeout per destination type; (c) the client library's own default.

**Answer:** A globally configured timeout will determine the wait for confirmation and the message-type can override the default.  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** UC-007 BR-005  

## OQ-032: Does an internal queue notify one listener and an internal topic every listener?

**Element:** UC-007 BR-004  
**Raised by:** /use-case-spec, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** Yes, as for broker queues and topics: an internal queue notifies one listener, an internal topic every listener.  

FR-012 says internal relay handlers notify the listeners that serve direct subscribers, but not how internal queues and
topics differ. Readings: (a) queue to one listener, topic to all; (b) both notify every listener.

**Answer:** Yes. The direct subscription will use a common messageeventpublisher that maintains a single SubmissionPublisher for a queue and a concurrent list of SubmissionPublishers per topic. This will be used to publish and deliver internal messages.  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** UC-007 BR-004  

## OQ-033: How is a deactivated message type marked?

**Element:** Entity: OUTBOX_MESSAGE_TYPE.deactivated_at  
**Raised by:** /entity-model, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** By the time it was deactivated, `deactivated_at`, empty while the message type is active; declaring it again empties it.  

UC-005 deactivates a message type that is no longer declared instead of removing it. Readings: (a) a deactivation
time; (b) an active flag only.

**Answer:** Assumption is correct.  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** Entity: OUTBOX_MESSAGE_TYPE.deactivated_at  

## OQ-034: What happens to a destination removed from a message type's declaration?

**Element:** Entity: OUTBOX_MESSAGE_TYPE_DESTINATION.deactivated_at  
**Raised by:** /entity-model, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** It is deactivated, not removed: it receives no further messages, and its deliveries are kept.  

UC-005 covers a destination added to a declaration (BR-007) but not one removed from it. Readings: (a) deactivate the
destination and keep its deliveries; (b) remove the destination with its deliveries.

**Answer:** Assumption is correct.  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** Entity: OUTBOX_MESSAGE_TYPE_DESTINATION.deactivated_at  

## OQ-035: What happens when the message type file declares a type owned by a different owner?

**Element:** FR-006  
**Raised by:** /requirements, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** The outbox reports the error at startup and exits, as for a destination type without a relay handler implementation (OQ-024).  

Every message type of the file names its owner, and a registered message type cannot be changed by a different owner
(FR-024). A message type registered at runtime by an external system may later appear in the file with another owner.
Readings: (a) report and exit; (b) skip that message type and start; (c) the file wins and takes the ownership.

**Answer:** Assumption is correct.  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** FR-006  

## OQ-036: Is the owner named in a registration request trusted without checking?

**Element:** FR-023  
**Raised by:** /requirements, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  

FR-024 protects a message type against a different owner, but when the owner is only named in the request, any
system can name another system's owner. Readings: (a) the owner is the authenticated caller; (b) the owner named in
the request is trusted.

**Answer:** Owner named in request  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** FR-023  

## OQ-037: Which part of a message type name is its prefix?

**Element:** FR-028  
**Raised by:** /requirements, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** The leading part of the name up to and including its last `.`, for example `orders.v1.` for `orders.v1.OrderPlaced`; a name without a `.` is its own prefix.  

The prefixes of a system are taken from the names of the message types it registers, and two prefixes overlap when
one starts with the other. Readings: (a) everything up to the last `.`; (b) only the first segment up to the first
`.`; (c) a separator other than `.`.

**Answer:** Assumption is correct.  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** FR-028, Glossary: Message Type Prefix  

## OQ-038: Which internal destination does a message type get when it names none?

**Element:** UC-003 BR-001  
**Raised by:** /use-case-spec, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** An internal topic named by its delivery channel.  

Every message is delivered to an internal queue or topic depending on its message type, so there is always a relay
handler for it. A message type may name neither `internal:queue` nor `internal:topic`. Readings: (a) an internal topic
by default; (b) an internal queue by default; (c) registration requires one of them.

**Answer:** the message-type must name a delivery_channel and at least on destination_type invalid message-type stops the configuration process  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** UC-003 BR-001, UC-005 BR-003  

## OQ-039: What happens to a destination type without an implementation that is added while the relay runs?

**Element:** UC-003 A8  
**Raised by:** /use-case-spec, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** The relay reports it, relays the type's messages to its internal queue or topic and its other destinations, and holds back the messages for that destination until an implementation is configured.  

At startup such a destination stops the application (UC-003 A2), but a message type can be registered at runtime
(FR-023). Readings: (a) report and hold back that destination's messages; (b) refuse the registration (UC-005).

**Answer:** and invalid destintion-type stop the configuration process.  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** UC-005 BR-003, UC-005 A1  

## OQ-040: What counts toward the size of a published message?

**Element:** UC-001 BR-011  
**Raised by:** /use-case-spec, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** The uncompressed payload together with the names and values of its properties.  

A published message over the message size limit of its message type, or the global message size limit, is refused. Readings: (a) the
payload and the properties, as a subscribe call hands them over; (b) the payload only, since UC-001 BR-007 already
limits the properties.

**Answer:** assumption is correct  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** UC-001 BR-011  

## OQ-041: Is the size of a message stored with it?

**Element:** Entity: OUTBOX_MESSAGE.size_bytes  
**Raised by:** /entity-model, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** Yes; the uncompressed size is computed once when the message is stored and kept in `size_bytes`, so a subscribe call can apply its size limits without measuring each message again.  

A subscribe call cuts its reply off by the uncompressed size of each message (UC-004 BR-009). Readings: (a) store the
size with the message; (b) measure each message on every subscribe call.

**Answer:** assumption is correct  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** Entity: OUTBOX_MESSAGE.size_bytes  

## OQ-042: Is a message type owner only a name?

**Element:** Entity: OUTBOX_MESSAGE_TYPE.owner  
**Raised by:** /entity-model, 2026-12-03  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** Yes; the owner is the system name given in the registration or the message type file, and its message type prefixes are derived from the names of the message types it owns, so no separate owner entity is kept.  

FR-023 names the owner in the request, FR-025 lets the system administrator change it, and FR-028 keeps each owner's
prefixes apart. Readings: (a) a name on the message type; (b) a separate owner entity with its own prefixes.

**Answer:** the owner is a name and field in message-type.  
**Answered by:** Corneil du Plessis, 2026-12-03  
**Resolved in:** Entity: OUTBOX_MESSAGE_TYPE.owner  

## OQ-043: Does the relay hand a destination only the messages received while it is declared?

**Element:** UC-003 step 6  
**Raised by:** Corneil du Plessis, 2026-12-04  
**Blocking:** Yes  
**Status:** Resolved  

Step 6 lets a relay worker find "a message ready for a relay handler of its type" without saying which messages a
destination receives. UC-005 BR-008 says a destination added to a message type receives only the messages received
after the change, and a removed destination is deactivated and receives no further messages; the entity model holds
this in `OUTBOX_MESSAGE_TYPE_DESTINATION.deliver_from` and `deactivated_at`. UC-003 A3 only prepares the relay handlers
of new destinations and never stops a deactivated one. Readings: (a) step 6 and A3 apply UC-005 BR-008: a message goes
to a destination only when it was received at or after the destination's start point and the destination is not
deactivated; (b) the relay hands every stored message of the type to every destination it has ever had, and UC-005
BR-008 and the entity model are wrong. Implemented and tested from UC-003 alone, a new destination would receive the
whole history and a removed one would keep receiving messages.

**Answer:** the relay with acts as a subscriber for each trackable handler. handover to those handlers are subject to delivery status same as direct subscriber  
**Answered by:** Corneil du Plessis, 2026-12-04  
**Resolved in:** UC-003 step 6, UC-003 A3, UC-003 BR-004, UC-003 BR-011  

## OQ-044: What makes a message ready for an untracked relay handler, and how is it handed over once?

**Element:** UC-003 A4  
**Raised by:** Corneil du Plessis, 2026-12-04  
**Blocking:** Yes  
**Status:** Resolved  

An untracked relay handler has no subscriber and no delivery (UC-003 BR-004), and A4 promises that a message it fails
to pass on is not handed to it again. Readiness (UC-002 BR-006), the reservation by one relay worker (UC-003 BR-009),
and the order per message type (UC-003 BR-007) are all defined through deliveries, so step 6 has no way to find each
message once for such a handler, across relay workers, application instances, and restarts. Readings: (a) the relay
hands each message to its untracked relay handlers once, together with its first hand-over to the tracked relay
handlers of its type or when it is announced, and a lost hand-over is accepted; (b) untracked relay handlers get a
light record of their own, such as the last message handed over per message type, without retries; (c) every relay
worker that is told of new messages hands them to the untracked relay handlers of its own instance, and nothing is
recorded.

**Answer:** the outbox-relay will have one subscriber that is used for all untracked handlers to manage delivery status  
**Answered by:** Corneil du Plessis, 2026-12-04  
**Resolved in:** UC-003 step 4, UC-003 A4, UC-003 BR-004  

## OQ-045: How is the message age of a relay handler's subscriber set, and what is its default?

**Element:** UC-005 BR-008  
**Raised by:** /use-case-spec, 2026-12-04  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** Each relay handler's subscriber (a tracked relay handler's own, and the one shared by the untracked relay handlers) has its own message age in the outbox configuration, 0 by default, so a destination added or re-added receives only the messages received from the change on unless an age is configured.  

UC-005 BR-008 sets a destination's start point to the time it is added or re-added less the message age of its relay
handler's subscriber. The specification does not say whether that age is set per relay handler's subscriber or once
for all of them, nor its default. Readings: (a) one age per relay handler's subscriber, 0 by default; (b) one global
relay age for all of them, 0 by default; (c) a default other than 0, such as the retention period of the message type.

**Answer:** the message age for relay handler will be a global configuration name relay-message-age calculate and applied when subscription is created.  
**Answered by:** Corneil du Plessis, 2026-12-04  
**Resolved in:** UC-005 BR-008  

## OQ-046: How do the open deliveries of a removed destination end, so that their messages can be purged?

**Element:** UC-006 BR-002  
**Raised by:** Corneil du Plessis, 2026-12-04  
**Blocking:** Yes  
**Status:** Resolved  

UC-006 BR-002 keeps an expired message while one of its deliveries is Pending or Retry. UC-003 A3 step 3 and UC-005
BR-008 stop handing messages to a destination removed from its message type and keep its deliveries, but no
specification says whether its open deliveries are still retried or how they end. A delivery of a removed destination
that is in Retry, or Pending, would then never reach an end state, and UC-006 A3 would keep its message forever,
against the goal of UC-006 and FR-020 that storage stays bounded. Readings: (a) the open deliveries of a removed
destination are still retried until they are Complete or Failed, and only new messages stop; (b) removing a destination
ends its open deliveries, as Failed or Discarded with the removal as the reason; (c) the purge ignores the deliveries of
removed destinations when it decides whether a message is protected.

**Answer:** when purge runs all removed destination are considered completed  
**Answered by:** Corneil du Plessis, 2026-12-04  
**Resolved in:** UC-006 BR-002, UC-006 A3  

## OQ-047: What does an internal listener that fails to receive or process a message mean for its relay handler?

**Element:** UC-007 A1  
**Raised by:** Corneil du Plessis, 2026-12-04  
**Blocking:** Yes  
**Status:** Resolved  


UC-007 A1 passes a message to the internal listeners of an internal queue or topic and always continues at step 6,
reporting acceptance. No flow covers a listener that fails, although UC-007 BR-003 ties acceptance to the listeners
having received the message, and UC-003 BR-004 makes the delivery of the subscriber shared by the untracked relay
handlers Failed when one of them does not accept a message. Readings: (a) a failing listener counts as a refusal, like
a Message Broker refusal (UC-007 A2): the relay handler reports the error, a tracked internal destination's delivery goes
to Retry, and the shared untracked delivery becomes Failed; (b) a listener's failure is the listener's own concern and
the relay handler still reports acceptance once the listeners were called; (c) on an internal topic, acceptance needs
every listener, on an internal queue the one listener that takes the message.

**Answer:** the internal handler throws an exception and the relay handler doesn't set the delivery to complete. There will only be one internal handler allowed and if none is specified then an internal topic is implied.  
**Answered by:** Corneil du Plessis, 2026-12-04  ; Corneil du Plessis, 2026-12-04 (one internal destination per message type; listener failure follows UC-003 Retry or Failed)  
**Resolved in:** UC-007 A1, UC-007 A4, UC-007 BR-003, UC-007 BR-004, UC-007 BR-007, UC-003 BR-001, UC-005 BR-003  

## OQ-048: When the file takes a message type back from another owner, do its connected prefixes move too?

**Element:** UC-008 A4  
**Raised by:** /use-case-spec, 2026-12-04  
**Blocking:** No  
**Status:** Resolved  
**Assumed:** Yes. The owner that the file names gets the message type and every message type of the other owner whose prefix is connected to its prefix, as UC-009 BR-002 defines.

The user decided that the message type file wins over a change of owner at runtime (UC-009). The other owner can hold
more message types with connected prefixes than the file declares. Readings: (a) move the connected group, so that no
prefixes of two owners overlap (assumed); (b) give back only the declared message types, and stop the application
through UC-008 A5 when a prefix of the other owner then overlaps; (c) give back only the declared message types and
accept the overlap until an administrator fixes it.

**Answer:** assumption is correct.  
**Answered by:** Corneil du Plessis, 2026-12-04  
**Resolved in:** UC-008 A4, UC-008 A5, UC-008 BR-001, UC-009 BR-005  

## OQ-049: How many bytes is the global message size limit of 100 KB?

**Element:** UC-001 BR-011  
**Raised by:** /use-case-implement, 2026-12-04  
**Blocking:** No  
**Status:** Resolved  

UC-001 BR-011 and UC-008 BR-003 give the global message size limit as 100 KB. The specification does not say the
size of 1 KB. Readings: (a) 102,400 bytes, with 1 KB = 1,024 bytes, as Spring reads "100KB" in a configuration;
(b) 100,000 bytes, with 1 KB = 1,000 bytes.

**Answer:** 102,400 bytes (1 KB = 1,024 bytes).  
**Answered by:** Corneil du Plessis, 2026-12-04  
**Resolved in:** UC-001 BR-011, UC-008 BR-003  

## OQ-050: What happens when a definition names the same destination type twice?

**Element:** UC-005 BR-003  
**Raised by:** /use-case-implement, 2026-12-04  
**Blocking:** No  
**Status:** Resolved  

UC-005 BR-003 lists the forms of a destination type, and the entity model allows a destination only once per message
type. The specification does not say what happens when a definition names the same kind and name twice. Readings:
(a) the System refuses the definition as invalid (A1) and names the repeated destination type; (b) the System stores
the destination once and accepts the definition.

**Answer:** The System refuses the definition (A1) and names the repeated destination type.  
**Answered by:** Corneil du Plessis, 2026-12-04  
**Resolved in:** UC-005 BR-003  

## OQ-051: Which flow does a registration of a message type that another owner owns get?

**Element:** UC-005 A4  
**Raised by:** /use-case-implement, 2026-12-04  
**Blocking:** No  
**Status:** Resolved  

UC-005 checks the prefixes at step 3 (A2) before the owner at step 4 (A4). A message type that another owner owns
always has an overlapping prefix, because it has the same name. So A2 always refuses it, and A4 can never occur.
Readings: (a) A4 comes first for a name that another owner already registered; (b) A2 always applies, and A4 is not
reachable.

**Answer:** if the set of prefixes (everything before the last .) from two owners over laps which is determined if they are the same or one prefix is the start of another when . is added to either. so ci.a.name is a prefix of ci.a.b.name because 'ci.a.b' starts with 'ci.a.' thhe overlap stop the application of configuration  
**Answered by:** Corneil du Plessis, 2026-12-04  
**Resolved in:** UC-005 A2, UC-005 BR-007  

## OQ-052: How is the subscriber of a tracked relay handler named when its destination name is longer than 128 characters?

**Element:** Entity: OUTBOX_SUBSCRIBER.name  
**Raised by:** /spring-rest-test, 2026-12-04  
**Blocking:** Yes  
**Status:** Resolved  

The entity model names the subscriber of a tracked relay handler by the effective name of its destination. A
destination name can have 2,048 characters (OUTBOX_MESSAGE_TYPE_DESTINATION.destination_name), and UC-005 BR-003
allows destination types of 4,000 characters together. But OUTBOX_SUBSCRIBER.name has at most 128 characters. A
registration with a tracked destination name of more than 128 characters fails. Readings: (a) OUTBOX_SUBSCRIBER.name
gets 2,048 characters; (b) the subscriber name is a shortened, unique form of the destination name; (c) UC-005
BR-003 limits a destination name to 128 characters.

**Answer:** if the name is longer then create a short unique hash guaranteed to be shorter than 128  
**Answered by:** Corneil du Plessis, 2026-12-04  
**Resolved in:** Entity: OUTBOX_SUBSCRIBER.name  

## OQ-053: What limits apply to the subscribe timeout?

**Element:** UC-004 BR-006  
**Raised by:** /use-case-implement, 2026-12-04  
**Blocking:** No  
**Status:** Resolved  

UC-004 named a timeout but gave no limits. Readings: (a) required, 0 to 5 minutes; (b) 0 or more, no maximum; (c) optional, 30 seconds by default.

**Answer:** Optional, default 30 s.  
**Answered by:** Corneil du Plessis, 2026-12-04  
**Resolved in:** UC-004 step 1, UC-004 BR-006  

## OQ-054: How long does the reservation of a Subscriber last?

**Element:** UC-004 BR-005  
**Raised by:** /use-case-implement, 2026-12-04  
**Blocking:** No  
**Status:** Resolved  

UC-004 BR-005 lets a reservation expire when the Subscriber stops responding, without a duration. Readings: (a) the timeout of the call plus 30 seconds, configurable; (b) a fixed 5 minutes.

**Answer:** Timeout + 30 s (configurable).  
**Answered by:** Corneil du Plessis, 2026-12-04  
**Resolved in:** UC-004 BR-005  

## OQ-055: What happens when the reply cannot be written to the Subscriber in full?

**Element:** UC-004 A9  
**Raised by:** /use-case-implement, 2026-12-04  
**Blocking:** No  
**Status:** Resolved  

UC-004 A9 recorded a failed attempt when a message could not be handed over in full, but the use case ran in the service, where the reply is a return value. Readings: (a) the caller reports a message it could not hand over; (b) leave A9 out until an entry point writes the reply.

**Answer:** with automatic acknowledgement the http endpoint code will write the response to outputstream on servletresponse and if it is flushed successfully then an delivery is set completed. the whole subscribe method will be transactional which means a failure will rollback changes. when automatic acknowledgement is not set then only an acknowldege, discard or failure message will change the delivery state. A timeout will change delivery state to retrying with error message timeout. (Clarified: the timeout is the write of the reply; the wait runs outside the unit of work, the hand-over in one unit of work.)  
**Answered by:** Corneil du Plessis, 2026-12-04  
**Resolved in:** UC-004 step 6, UC-004 A7, UC-004 A9, UC-004 A10, UC-004 BR-006, UC-004 BR-011  

## OQ-056: Through which entry point is UC-004 offered?

**Element:** UC-004  
**Raised by:** /use-case-implement, 2026-12-04  
**Blocking:** No  
**Status:** Resolved  

UC-004 had the Layers line Service, but the answer to OQ-055 needs an HTTP endpoint that writes the reply. Readings: (a) the API; (b) the service now and the API later.

**Answer:** Add API to UC-004 and UC-002.  
**Answered by:** Corneil du Plessis, 2026-12-04  
**Resolved in:** UC-004  

## OQ-057: Through which entry point is UC-002 offered?

**Element:** UC-002  
**Raised by:** /use-case-implement, 2026-12-04  
**Blocking:** No  
**Status:** Resolved  

UC-002 had the Layers line Service. The Subscriber of UC-004 reports its outcomes through the same API. Readings: (a) the API; (b) the service.

**Answer:** Add API to UC-004 and UC-002.  
**Answered by:** Corneil du Plessis, 2026-12-04  
**Resolved in:** UC-002  

## OQ-058: Does an unnamed destination get a new start point when the delivery channel changes?

**Element:** UC-005 BR-008  
**Raised by:** Corneil du Plessis, 2026-12-05  
**Blocking:** Yes  
**Status:** Resolved  

BR-008 and UC-005 A3 step 2 say that a destination that stays in the definition keeps its start point. UC-003 BR-001 says that a destination without a name, for example `stream` or `internal:topic`, uses the delivery channel. When an update changes the delivery channel, such a destination stays in the definition, but it now sends to a different channel. The code gives it a new start point. Readings:

- (a) The destination keeps its start point. The new channel receives the messages that the old channel did not receive yet.
- (b) The destination is new. Its start point is the time of the change less the relay message age (BR-008).
- (c) The destination is new, and its start point is the time of the change without the relay message age.

**Answer:** if the change results in a new subscriber instance it will use the provided age or default age before current time  
**Answered by:** Corneil du Plessis, 2026-12-05  
**Resolved in:** UC-005 BR-008, UC-005 A3  


## OQ-059: Does a destination get a new start point when its subscriber changes?

**Element:** UC-005 BR-008  
**Raised by:** Corneil du Plessis, 2026-12-05  
**Blocking:** Yes  
**Status:** Resolved  

A destination of a tracked relay handler has its own subscriber, which its effective name identifies (UC-003 BR-004). The subscriber changes when the delivery channel changes for a destination without a name. It also changes when the configured relay handler implementation of a destination kind changes from tracked to untracked, or from untracked to tracked. BR-008 says that a destination that stays in the definition keeps its start point. The code gives the destination a new start point when its subscriber changes. Readings:

- (a) The destination keeps its start point. The new subscriber receives the messages from that start point that it did not receive yet.
- (b) The destination gets a new start point, the time of the change less the relay message age (BR-008).

**Answer:** if the change results in a new subscriber instance it will use the provided age or default age before current time  
**Answered by:** Corneil du Plessis, 2026-12-05  
**Resolved in:** UC-005 BR-008, UC-005 A3  

## OQ-060: Does the relay give a new start point to a destination that gets a different subscriber?

**Element:** UC-003 BR-011  
**Raised by:** Corneil du Plessis, 2026-12-07  
**Blocking:** Yes  
**Status:** Resolved  

UC-003 BR-011 sets the start point of a destination only each time the destination is added to the message type. UC-003 A3 step 2 says the same. UC-005 BR-008 now also gives a new start point when a destination that stays in the definition gets a different subscriber. Readings:

- (a) UC-003 BR-011 and A3 follow UC-005 BR-008. The relay hands a destination with a new subscriber only the messages from the new start point, the time of the change less the relay message age.
- (b) The relay keeps the start point of the destination. The new subscriber gets the messages from the old start point that it did not get yet.

**Answer:** new subscriber is new starting point based on provided age  
**Answered by:** Corneil du Plessis, 2026-12-07  
**Resolved in:** UC-003 BR-011, UC-003 A3  

## OQ-061: When does a destination get its new start point after its relay handler changes between tracked and untracked?

**Element:** UC-005 BR-008  
**Raised by:** Corneil du Plessis, 2026-12-07  
**Blocking:** Yes  
**Status:** Resolved  

BR-008 says that a destination gets a different subscriber, and a new start point, when the relay handler implementation of its kind changes between tracked and untracked. That change comes from the outbox configuration, not from a UC-005 request. BR-008 does not say which time is "the time of the change". The code changes the subscriber and the start point only at the next registration of the message type. Until then, the destination keeps the old subscriber. Readings:

- (a) The time the outbox starts with the new configuration. The relay changes the subscriber and the start point of every such destination at that time.
- (b) The time of the next registration of the message type (UC-005 A3). The destination keeps its old subscriber until then.
- (c) The time the relay first prepares the new relay handler for the destination (UC-003 BR-003).

**Answer:** The answer is (a)  
**Answered by:** Corneil du Plessis, 2026-12-07  
**Resolved in:** UC-005 BR-008, UC-003 A8  

## OQ-062: What happens when the Message Type Owner deactivates a message type that is already deactivated?

**Element:** UC-005 A4  
**Raised by:** Corneil du Plessis, 2026-12-07  
**Blocking:** Yes  
**Status:** Resolved  

A4 records the time the message type was deactivated. No flow says what happens when the message type is already deactivated. A6 covers only a message type that is not registered or that another owner owns. The code accepts the request and keeps the first time of deactivation. Readings:

- (a) The system accepts the request and keeps the first time of deactivation.
- (b) The system accepts the request and records the new time of deactivation.
- (c) The system refuses the request and changes nothing.

**Answer:** The answer is (a)  
**Answered by:** Corneil du Plessis, 2026-12-07  
**Resolved in:** UC-005 BR-010, UC-005 A7  

## OQ-063: What happens when the Message Type Owner reactivates a message type that is active?

**Element:** UC-005 A5  
**Raised by:** Corneil du Plessis, 2026-12-07  
**Blocking:** Yes  
**Status:** Resolved  

The trigger of A5 names only a deactivated message type. No flow says what happens when the message type is active. A6 covers only a message type that is not registered or that another owner owns. The code accepts the request, changes nothing, and announces the change. Readings:

- (a) The system accepts the request and changes nothing.
- (b) The system refuses the request and changes nothing.

**Answer:** The answer is (a)  
**Answered by:** Corneil du Plessis, 2026-12-07  
**Resolved in:** UC-005 BR-010, UC-005 A7  

## OQ-064: Does a Pending message of a single-entry message type hold back its later messages?

**Element:** UC-004 BR-012  
**Raised by:** /use-case-spec, 2026-12-07  
**Blocking:** No  
**Status:** Open  

A reply holds the oldest ready message of a message type that does not allow multiple entries. A message whose delivery is Pending is ready (UC-002 BR-006). Readings:

- (a) The next call hands the Pending message over again, and no later message of its type, until the Subscriber acknowledges, fails, or discards it.
- (b) A later call skips a message that was handed over before, and hands over the next one.

**Assumed:** Reading (a). It keeps one message at a time and the order.  

## OQ-065: Which hand-overs does the single-entry rule limit?

**Element:** UC-003 BR-012  
**Raised by:** /use-case-spec, 2026-12-07  
**Blocking:** No  
**Status:** Open  

UC-003 BR-007 already gives a tracked relay handler one message of a message type at a time. The untracked relay handlers keep no order (UC-003 BR-004). Readings:

- (a) The rule limits the hand-over to the untracked relay handlers, and the tracked ones are already limited.
- (b) The rule also changes how a tracked relay handler receives a message type that allows multiple entries.

**Assumed:** Reading (a). It changes nothing for message types that allow multiple entries.  

## OQ-066: How does a rejected hand-over of several messages count against each message?

**Element:** UC-003 A5  
**Raised by:** /use-case-spec, 2026-12-07  
**Blocking:** No  
**Status:** Resolved  

A hand-over to a relay handler may now hold several messages of a message type that allows multiple entries (UC-003 BR-012). A relay handler may reject the hand-over as a whole. Readings:

- (a) Each message of the hand-over gets an attempt, and each delivery is set to Retry or Failed on its own.
- (b) The relay worker splits the hand-over and offers the messages again one at a time, so the rejection counts for the message that failed.

**Assumed:** Reading (a). It needs no extra rule, and UC-003 A5 now says so.  

**Answer:** The answer is (a), with the hand-over accepted or rejected as a whole.  
**Answered by:** Corneil du Plessis, 2026-12-07  
**Resolved in:** UC-003 A5, UC-003 A6, UC-007 BR-008  
