# AGENTS.md

These instructions are for AI coding agents that work in this repository.

## 1. Use the AI Unified Process skills

The specification in `docs/` is the source of truth. Use the AI Unified Process (aiup-core) skills to change it.
Do not change a specification file in other ways.

| Task | Skill |
|------|-------|
| Write or change requirements or glossary terms | `/requirements` |
| Write or change the use case diagram | `/use-case-diagram` |
| Write or change a use case (`docs/use_cases/UC-XXX-*.md`) | `/use-case-spec UC-XXX` |
| Write or change the entity model (`docs/entity_model.md`) | `/entity-model` |
| Record, answer, or withdraw a question | `/open-questions` |
| Review the specification | `/spec-review` or `/spec-review UC-XXX` |
| Record an architecture decision | `/architecture-decision` |
| Set up the technical layers | `/stack` |
| Implement or test a use case | `/use-case-implement UC-XXX`, `/use-case-test UC-XXX` |
| Find the next step | `/next` |

Obey these rules:

1. Write the answer to a specification gap into the specification. Do not write it only in code or in a chat.
2. If you cannot answer a gap, record it in `docs/open_questions.md` with `/open-questions`.
3. After you change a use case, run the validator of the `use-case-spec` skill:
   `python3 <skills>/use-case-spec/scripts/validate_use_case.py --strict <file>`.
4. After you change a file in `docs/`, run the lint of the `spec-review` skill:
   `python3 <skills>/spec-review/scripts/spec_lint.py --docs docs`.
5. Fix all errors and warnings before you stop.
6. Do not set a use case to `Approved` while it has a blocking question that is `Open` or `Answered`.
7. Refer to a business rule of a different use case with the use case ID, for example `UC-005 BR-008`.

## 2. Write in Simplified Technical English

Write all text in `docs/` in Simplified Technical English (ASD-STE100 style).
Also use it for code comments, commit messages, and the descriptions of pull requests.

1. Write short sentences. Use a maximum of 20 words in an instruction and 25 words in a description.
2. Write one instruction in each sentence.
3. Use the active voice. Write "The system stores the message", not "The message is stored".
4. Use one word for one meaning. Use the terms in `docs/glossary.md`.
5. Do not use a word from the "Avoid" column of the glossary.
6. Use simple verbs in the simple tenses: present, past, and future.
7. Do not use "-ing" forms as nouns or adjectives when a simple verb is possible.
8. Use articles ("a", "an", "the") before nouns. Do not write in a telegraphic style.
9. Do not use idioms, slang, or abbreviations that the glossary does not define.
10. Write numbers with their units, for example "5,000 ms" or "100 KB".
11. Make lists when a sentence contains more than three items.

## 3. Show the keys in the entity model diagram

This project changes the default rule of the `/entity-model` skill.
In the Mermaid `erDiagram` in `docs/entity_model.md`, each entity shows its key fields and index fields

1. Show each primary key field with `PK`.
2. Show each foreign key field with `FK`.
3. Show a field that is a primary key and a foreign key with `PK, FK`.
4. Show fields that are used in indexes.
4. Show only key fields and index fields. Do not show the other attributes in the diagram.
5. Use the data type and the name from the attribute table of the entity.
   Use only the data types of the entity model: `Long`, `String`, `Integer`, `Decimal`, `Boolean`, `Date`, `DateTime`.
6. Write the type first, then the name, then the key marker.
7. Give each entity of the attribute tables a block in the diagram.
8. When you add, remove, or rename a key field in an attribute table, change the diagram in the same edit.
9. When you run `/entity-model`, keep the key fields in the diagram.

Example:

```mermaid
erDiagram
    OUTBOX_DELIVERY {
        Long id PK
        String message_id FK
        Long subscriber_id FK
    }
    OUTBOX_LEASE {
        Long subscriber_id PK, FK
    }
    OUTBOX_MESSAGE ||--o{ OUTBOX_DELIVERY : "is delivered as"
```

To make sure that the diagram is correct, render it with the Mermaid CLI (`mmdc`).

## 4. Use the CodeGraphContext MCP server to understand the code

Before you read, change, or explain code, use the `codegraphcontext` MCP tools.
Do not guess about the structure of the code.

1. Make sure that the repository is in the graph. Use `list_indexed_repositories`.
   If the repository is not in the graph, add it with `add_code_to_graph`.
   Use `check_job_status` to monitor the indexing job.
2. Find classes, functions, and files with `find_code`.
3. Find the callers, callees, imports, and class hierarchy with `analyze_code_relationships`.
4. Find Spring beans with `find_java_spring_beans` and REST endpoints with `find_java_spring_endpoints`.
5. Find complex functions with `find_most_complex_functions` and `calculate_cyclomatic_complexity`.
6. Find unused code with `find_dead_code`.
7. Use `execute_cypher_query` only when the other tools cannot give the answer.
8. To keep the graph current while you work, use `watch_directory` on the repository.
9. After you find the code with the graph, read the file before you change it.

Use the use case ID (`UC-XXX`) and the business rule ID (`BR-XXX`) to find the code that implements a use case.

## 5. Liquibase 

If a changelog files was never committed to source control it can be updated instead of creating separate changes.

