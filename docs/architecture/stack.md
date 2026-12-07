# Stack

**For the agent:** read before writing code. This file is the AI Unified Process record of the technical layers,
independent of how the team documents its architecture. The Layers table says which layer skill builds and tests
each technical layer: `/use-case-implement` runs the Skill column bottom-up, `/use-case-test` runs the Test skill
column from the integration layer up, and `/use-case-coverage` searches for the markers in the last table.

**Last updated:** 2026-12-04

## Layers

| Layer       | Technology                                     | Skill              | Test skill            | Location                                                   |
|-------------|------------------------------------------------|--------------------|-----------------------|------------------------------------------------------------|
| Migration   | Liquibase (C-007)                              | `liquibase-schema` | –                     | `src/main/resources/db/changelog/outbox/`                  |
| Persistence | Spring JDBC (`JdbcTemplate`), PostgreSQL (C-002) | –                | –                     | `org.infosmid.outbox` (`Jdbc*` repositories)               |
| Client      | Spring Boot clients for the Message Broker (C-006) | `spring-client` | `spring-client-test`  | `org.infosmid.outbox` (relay handlers)                     |
| Service     | Spring Boot 4.0, Java 21 (C-001)               | `spring-service`   | `spring-service-test` | `org.infosmid.outbox`                                      |
| API         | Spring MVC REST                                | `spring-rest`      | `spring-rest-test`    | `org.infosmid.outbox`                                      |
| UI          | –                                              | –                  | –                     | –                                                          |
| E2E         | –                                              | –                  | –                     | –                                                          |

**Integration layer:**

| Use case offered through | Tested in | Test skill            |
|--------------------------|-----------|-----------------------|
| API                      | API       | `spring-rest-test`    |
| Service                  | Service   | `spring-service-test` |

The project is a library with no UI and no E2E layer. The Persistence layer has no layer skill:
`/use-case-implement` builds the `JdbcTemplate` repositories from its own knowledge, and the service and API tests,
which run in process against a real PostgreSQL database (Testcontainers), cover them. A use case is tested in the
first row its `**Layers:**` line names: UC-005 and UC-009 in the API, the other use cases in the service. The tests of
that layer exercise every layer below it, so `/use-case-test` writes no tests of their own for the layers below unless
a run names them (`/use-case-test UC-001 persistence`).

## External systems

| System         | Contract | Location                                                       |
|----------------|----------|----------------------------------------------------------------|
| Message Broker | –        | `org.infosmid.outbox` (relay handlers for SNS, SQS, Spring Cloud Stream, RabbitMQ) |

The systems our system calls, by the name the use cases write on their `**Secondary Actors:**` line: the Client
layer builds an adapter for each one from its contract (OpenAPI or AsyncAPI; `–` while there is none). A secondary
actor without a row is a person or a role. The internal queues and topics (UC-007 A1) are not an external system.

## Module layout

Flat single Maven module (`org.infosmid:outbox`), root package `org.infosmid.outbox`. Main code is in
`src/main/java/org/infosmid/outbox/`, the Spring Boot auto-configuration is registered in
`src/main/resources/META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`, and the
Liquibase changelogs are in `src/main/resources/db/changelog/outbox/`, included by `db.changelog-master.xml`. Tests are
in `src/test/java/org/infosmid/outbox/`.

## API contract

REST with JSON bodies, built with Spring MVC. Code-first: an OpenAPI document, when the project generates one, is
created from the controllers and is output, never input. The base path and the error format are not decided yet.

## Commands

| Purpose            | Command          |
|--------------------|------------------|
| Build              | `./mvnw verify`  |
| Unit tests         | `./mvnw test`    |
| Integration tests  | `./mvnw test` (Testcontainers PostgreSQL; needs a running container runtime) |
| End-to-end tests   | –                |

## Markers

Each layer skill keeps its own rows here: on every run it checks that the rows for its layer match its marker
reference and corrects them. Do not edit the rows by hand; rerun the layer skill instead.

| Layer | Skill | Kind | Marker to grep for |
|-------|-------|------|--------------------|
| All   | –     | Code | `// UC-XXX BR-YYY:` directly above the method, query condition, or validator that enforces the rule |
| Migration | liquibase-schema | Code | `<!-- UC-XXX BR-YYY: ... -->` (XML) directly above the constraint or `sql` block that enforces the rule |
| Migration | liquibase-schema | Name | `src/main/resources/db/changelog/outbox/*-*.xml` included by `db.changelog-master.xml`, named after the tables they change |
| Service | spring-service | Code | `// UC-XXX BR-YYY:` directly above the service method or guard clause that enforces the rule |
| Service | spring-service | Code | `UC-XXX` in the Javadoc of the public service method that realizes a step or an alternative flow |
| Service | spring-service | Name | `<Entity>Service` classes annotated `@Service`; domain exceptions `<Reason>Exception` |
| Service | spring-service-test | Test | `@UseCase(id = "UC-XXX", scenario = "…", businessRules = {"BR-YYY"}, requirements = {"NFR-XXX"})` on every service test method |
| Service | spring-service-test | Name | `UC<id><Name>ServiceTest`, e.g. `UC001PublishEventsServiceTest` |
| API   | spring-rest | Code | `UC-XXX` in the Javadoc of the `@RestController` handler method that realizes a step or an alternative flow |
| API   | spring-rest | Code | `// UC-XXX BR-YYY:` directly above a request DTO constraint that repeats a rule the service enforces |
| API   | spring-rest | Name | `<Entity>Controller` classes annotated `@RestController`; `<Entity>Request` / `<Entity>Response` records |
| API   | spring-rest-test | Test | `@UseCase(id = "UC-XXX", scenario = "…", businessRules = {"BR-YYY"}, requirements = {"NFR-XXX"})` on every API test method |
| API   | spring-rest-test | Name | `UC<id><Name>ApiTest`, e.g. `UC005ManageMessageTypesApiTest` |
