# Infosmid Outbox

A transactional outbox for Spring Boot 4 on PostgreSQL, with a delivery guarantee that row-level
polling cannot give you: **one worker at a time per queue, and every outstanding message on that
queue delivered together in timestamp order**.

- Java 21
- Spring Boot 4.0.x
- PostgreSQL 13+
- `JdbcTemplate` implementation; jOOQ equivalents are included as comments where they would be
  clearer (see [jOOQ](#jooq))

## Why a queue lease instead of `FOR UPDATE SKIP LOCKED` on the rows

`SKIP LOCKED` gives parallel workers and at-least-once delivery, but not order. Two workers can
each claim half of a queue's backlog and deliver the halves concurrently, so message 7 can reach
the consumer before message 3. If the requirement is ordering, the unit of locking has to be the
queue.

This library locks a row in `outbox_queue_lease` instead. The worker that holds the lease is the
only one allowed to read that queue, reads every outstanding message ordered by `created_at`,
delivers them as one batch, and acknowledges with the lease's fencing token. Parallelism exists
across queues, never inside one.

The cost is deliberate: a single hot queue is handled by a single worker. That is what the
ordering guarantee costs.

## Install

Not published to Maven Central; build it locally:

```bash
mvn install
```

```xml
<dependency>
    <groupId>org.infosmid</groupId>
    <artifactId>outbox</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
```

## Schema

The schema ships as a Liquibase changelog at
`classpath:db/changelog/outbox/db.changelog-master.xml`. With Liquibase, include it from your own
master changelog so the outbox tables migrate with the rest of your schema:

```xml
<include file="db/changelog/outbox/db.changelog-master.xml"/>
```

Alternatively, `outbox.schema.initialize=true` applies the same changelog at startup. Either way
`org.liquibase:liquibase-core` must be on the classpath; the library declares it as optional. The
changesets that create the tables are marked as ran when the tables already exist, so databases
created before the changelog are adopted without changes.

With Flyway or plain SQL, this is the equivalent DDL:

```sql
CREATE TABLE IF NOT EXISTS outbox_message (
    id           uuid        PRIMARY KEY,
    queue        text        NOT NULL,
    type         text        NOT NULL,
    payload      jsonb       NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    published_at timestamptz,
    attempts     integer     NOT NULL DEFAULT 0,
    last_error   text
);

CREATE INDEX IF NOT EXISTS outbox_message_pending_idx
    ON outbox_message (queue, created_at, id)
    WHERE published_at IS NULL;

CREATE INDEX IF NOT EXISTS outbox_message_published_idx
    ON outbox_message (published_at)
    WHERE published_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS outbox_queue_lease (
    queue       text        PRIMARY KEY,
    owner       text,
    epoch       bigint      NOT NULL DEFAULT 0,
    lease_until timestamptz NOT NULL DEFAULT '-infinity',
    updated_at  timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE OR REPLACE FUNCTION outbox_message_notify() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('outbox_message', '');
    RETURN NULL;
END $$;

DROP TRIGGER IF EXISTS outbox_message_notify_trg ON outbox_message;

CREATE TRIGGER outbox_message_notify_trg
    AFTER INSERT ON outbox_message
    FOR EACH STATEMENT EXECUTE FUNCTION outbox_message_notify();

CREATE SEQUENCE IF NOT EXISTS outbox_message_property_seq CACHE 50;

CREATE TABLE IF NOT EXISTS outbox_message_property (
    id         bigint        NOT NULL DEFAULT nextval('outbox_message_property_seq'),
    message_id uuid          NOT NULL,
    name       varchar(128)  NOT NULL,
    value      varchar(4000) NOT NULL,
    CONSTRAINT outbox_message_property_pk PRIMARY KEY (id),
    CONSTRAINT outbox_message_property_message_id_fk FOREIGN KEY (message_id)
        REFERENCES outbox_message (id) ON DELETE CASCADE,
    CONSTRAINT outbox_message_property_message_id_name_uk UNIQUE (message_id, name)
);
```

An outbox table that stored `payload` as `text` is converted by the changelog with
`ALTER COLUMN payload TYPE jsonb USING payload::jsonb`, which fails if any stored payload is not
valid JSON.

Adopting the library on an existing outbox table needs one backfill, because a queue becomes
claimable the moment its lease row exists:

```sql
INSERT INTO outbox_queue_lease (queue)
SELECT DISTINCT queue FROM outbox_message
ON CONFLICT (queue) DO NOTHING;
```

The trigger only fires the optional wake-up. It carries no payload, so it cannot hit the 8,000-byte
limit and cannot be folded away by an identical payload.

## Quick start

Publish inside the transaction that changes your business state:

```java
@Service
public class OrderService {

    private final OrderRepository orders;
    private final OutboxPublisher outbox;

    @Transactional
    public void placeOrder(Order order) {
        orders.save(order);
        outbox.publish("orders", "OrderPlaced",
                objectMapper.writeValueAsString(new OrderPlaced(order.id(), order.total())),
                Map.of("traceparent", currentTraceparent()));   // properties are optional
    }
}
```

There is no `@Transactional` on the publisher itself: it joins the caller's transaction, so the
order row and the event commit together or not at all.

The payload must be valid JSON; it is stored as `jsonb`, so a handler receives it as PostgreSQL
renders it (equal in meaning, but whitespace and key order may differ). Properties are name/value
pairs stored in `outbox_message_property`, typically headers for the broker: a name occurs once
per message, names are at most 128 characters and values at most 4,000, and `OutboxEvent` rejects
longer ones before they reach the database.

Consume with a bean. One call per queue, oldest first:

```java
@Bean
OutboxHandler outboxHandler(KafkaTemplate<String, String> kafka) {
    return (queue, messages) -> {
        for (OutboxMessage message : messages) {
            ProducerRecord<String, String> record = new ProducerRecord<>(queue, message.payload());
            message.properties().forEach((name, value) ->
                    record.headers().add(name, value.getBytes(StandardCharsets.UTF_8)));
            kafka.send(record).get();   // publish, in order
        }
        // returning acks the batch; throwing retries it
    };
}
```

## How a worker runs

```
acquire (one statement, SKIP LOCKED on the lease row)
  └─ claim   SELECT ... WHERE queue = $1 ORDER BY created_at, id
       └─ handle   one call, every outstanding message, oldest first
            └─ ack   UPDATE ... WHERE id = ANY($1) AND lease epoch is still ours
                 └─ repeat while pages remain, then release
```

## Guarantees and failure behaviour

| Situation | Result |
|---|---|
| Handler returns normally | Batch marked published in one statement |
| Handler throws | Nothing marked; `attempts` incremented; queue released with exponential backoff; same batch redelivered in the same order |
| Worker process dies | Lease expires after `lease-duration`; another worker takes the queue; unacked messages redelivered |
| Worker stalls past its lease, then resumes | Its epoch is stale; `acknowledge` updates zero rows; it cannot mark anything or corrupt order |
| Slow handler (longer than the lease) | The lease keeper renews at a third of the lease duration, so nobody steals the queue mid-batch |
| Broker duplicate after a crash between publish and ack | Possible by design: at-least-once. Consumers must be idempotent |
| Two publishers, same queue | Serialised by the lease, not by the publisher |

Delivery is at-least-once. Ordering is guaranteed per queue, for the messages outstanding at the
time of the claim, and across pages when `max-events-per-claim` is set.

## Configuration

| Property | Default | Meaning |
|---|---|---|
| `outbox.enabled` | `true` | Turns the starter off entirely |
| `outbox.workers` | `4` | Concurrent queues in flight; also the thread count |
| `outbox.lease-duration` | `30s` | How long a queue stays owned without renewal |
| `outbox.poll-interval` | `1s` | Idle wait; the sweep that makes lost signals harmless |
| `outbox.retry-backoff` | `5s` | First delay after a failed batch |
| `outbox.retry-backoff-max` | `5m` | Cap for the exponential backoff |
| `outbox.max-events-per-claim` | `0` | `0` = all outstanding messages in one handler call |
| `outbox.max-pages-per-claim` | `20` | Pages per acquisition before re-queueing, when bounded |
| `outbox.owner` | `host:pid:random` | Identity written to the lease row |
| `outbox.schema.initialize` | `false` | Apply the bundled Liquibase changelog at startup |
| `outbox.wakeup.enabled` | `false` | Listen for `NOTIFY` and wake workers early |
| `outbox.wakeup.channel` | `outbox_message` | Channel name |

Set `lease-duration` above your slowest acceptable handler call. It is the window in which a
crashed worker's queue is unavailable, and the point at which a stalled worker loses its claim.

## Optional: NOTIFY wake-up

Polling at one second is fine for most systems. Where it is not, enable the wake-up:

```yaml
outbox:
  wakeup:
    enabled: true
```

The publisher signals after commit, and a dedicated `LISTEN` connection wakes idle workers when a
row is inserted by any process. It is strictly an optimisation: if the connection dies or a
notification is lost, the poll interval still drains the queue. Two operational notes: the
listener holds one pooled connection for the life of the application, and it cannot run through
PgBouncer in transaction mode, which does not support `LISTEN`.

## jOOQ

The publisher uses `JdbcTemplate` for two single-row inserts, where jOOQ adds nothing. The
repository is where jOOQ starts to earn its keep, and each method carries a jOOQ translation in a
block comment:

- `acquireNext` — a `WITH ... FOR UPDATE SKIP LOCKED` CTE feeding an `UPDATE ... FROM`. Kept as SQL
  because the CTE form is clearer than the jOOQ equivalent, which cannot nest the locking subquery
  as directly.
- `claimBatch` — the one query whose shape varies (optional `LIMIT`). In jOOQ that is a builder
  call rather than a second SQL string, which is the strongest argument for jOOQ in this class.
- `acknowledge` / `recordFailure` — `UPDATE ... WHERE id = ANY(?)` fenced by the lease epoch.

If your application already uses jOOQ, replace `JdbcOutboxLeaseRepository` with a jOOQ version and
register it as a bean; the auto-configuration backs off on `@ConditionalOnMissingBean`.

## Monitoring

Pending depth and age per queue:

```sql
SELECT queue,
       count(*)                                   AS pending,
       now() - min(created_at)                    AS oldest_age,
       max(attempts)                              AS worst_attempts
  FROM outbox_message
 WHERE published_at IS NULL
 GROUP BY queue
 ORDER BY oldest_age DESC;
```

Leases that are held but no longer renewed, which is what a dead worker looks like:

```sql
SELECT queue, owner, epoch, now() - updated_at AS since
  FROM outbox_queue_lease
 WHERE owner IS NOT NULL
   AND updated_at < now() - interval '1 minute';
```

## Tests

The tests run against a real PostgreSQL: the design depends on row locks, lease expiry and clock
behaviour, and an in-memory database cannot exercise any of it.

By default the tests start a `postgres:17-alpine` container with Testcontainers (Docker must be
available), once per JVM, shared by all test classes:

```bash
./mvnw test
```

Use `-Doutbox.test.image=postgres:13-alpine` to test another PostgreSQL version, or point the tests
at an existing database instead of a container:

```bash
./mvnw test \
  -Doutbox.test.url=jdbc:postgresql://127.0.0.1:5432/postgres \
  -Doutbox.test.user=postgres \
  -Doutbox.test.password=secret
```

The tests apply the Liquibase changelog to a schema named `outbox_test` and truncate it between
tests. Thirty-nine tests cover transaction participation, timestamp ordering, queue exclusivity
under four workers, lease expiry, fencing of stale workers, lease renewal during a slow handler,
failure redelivery and backoff, paging order, JSON payloads, message properties,
auto-configuration, Liquibase schema creation, and the notification wake-up path.
