# Use Case: Load Message Type File

## Overview

**Use Case ID:** UC-008  
**Use Case Name:** Load Message Type File  
**Primary Actor:** Application Operator  
**Goal:** Have the message registry hold, from the first start on, every message type of the message type file named in the outbox configuration, with its owner and the declared definition, together with the global settings, so that publishing and relaying work without registering message types at runtime.  
**Trigger:** The Application Operator starts the application.  
**Status:** Approved  

**Requirements:** [FR-006, FR-007, FR-008, FR-028, FR-029, FR-030, FR-031, FR-034](../requirements.md)  
**Layers:** Service

## Preconditions

- The outbox schema has been applied to the application's database.

## Main Success Scenario

1. Application Operator names a message type file in the outbox configuration, sets the global settings, and starts the application.
2. System reads the message type file and checks it against the message type schema, every message type against UC-005 BR-002 to BR-005 and UC-005 BR-011, and the global settings against BR-003.
3. System checks that every message type of the file is not owned by another owner, and that no message type prefix of the file overlaps a message type prefix of another owner.
4. System registers each message type of the file that is not yet registered, with the owner the file names, and updates each registered one to the definition of the file.
5. System makes the message registry available to publishing and relaying.

## Alternative Flows

### A1: No message type file named

**Trigger:** The outbox configuration names no message type file (step 2)  
**Flow:**

1. System keeps the message registry as it is.
2. Use case continues at step 5.

### A2: Message type file missing or invalid

**Trigger:** The named file does not exist, does not match the message type schema, a message type breaks a rule of UC-005 BR-002 to BR-005 or UC-005 BR-011, two message types share a name, or a global setting breaks BR-003 (step 2)  
**Flow:**

1. System reports every error with the message type and the rule it breaks.
2. System leaves the message registry unchanged and stops the application.
3. Use case ends.

### A3: Global settings not given

**Trigger:** The outbox configuration gives some or none of the global settings (step 2)  
**Flow:**

1. System uses the defaults of BR-003 for every global setting not given.
2. Use case continues at step 3.

### A4: Message type owned by another owner

**Trigger:** A message type of the file is registered with an owner other than the one the file names (step 3)  
**Flow:**

1. System gives the message type to the owner that the file names, together with every message type of the other owner whose prefix is connected to its prefix through overlaps, as a change of owner does (UC-009 BR-002).
2. System reports each message type whose owner changes, with its old owner. The change takes effect only when the whole file is applied (BR-002).
3. Use case continues at step 3.

### A5: Prefix of another owner

**Trigger:** After the changes of owner of A4, a message type prefix of the file still starts with a message type prefix of another owner, or one of that owner's prefixes starts with it (step 3)  
**Flow:**

1. System reports the overlapping prefixes, their owners, and the message types of the file that hold them.
2. System applies no part of the file, also no change of owner of A4, and stops the application.
3. Use case ends.

### A6: Deactivated message type in the file

**Trigger:** A message type of the file is registered but deactivated (step 4)  
**Flow:**

1. System reactivates the message type with the definition of the file.
2. Use case continues at step 5.

## Postconditions

### Success Postconditions

- Every message type of the file is registered, active, owned by the owner the file names, and holds the definition of the file.
- Loading the file can reactivate message types (A6) and transfer their owner to the owner that the file names (A4).
- A registered message type that the file does not name is unchanged, except that it moves to the owner that the file names when its prefix is connected to the prefix of a message type of the file (A4).
- No message type prefix of one owner overlaps a message type prefix of another owner.
- The global settings are those of the outbox configuration, or the defaults where none are given.

### Failure Postconditions

- The message registry is unchanged when the file or any of its message types is refused.
- No message type of another owner is changed, except when the file declares it, or its prefix is connected to the prefix of a message type that the file declares (A4).
- No stored message or delivery is changed or removed.

## Business Rules

### BR-001: The file wins

Each start registers or updates the message types of the file as declared, also over changes their owner made at runtime (UC-005), and reactivates a deactivated one. The file also decides the owner: a change of owner at runtime (UC-009) lasts only until the next start, unless the file is updated (A4). The file never deactivates or removes a message type it does not name.

### BR-002: All or nothing

The file is applied as a whole: a single refused message type leaves the message registry unchanged and stops the application. The whole includes the reactivations of A6 and the changes of owner of A4. When the result leaves message type prefixes that overlap and have different owners, the System applies no part of the file and does not start the application (A5).

### BR-003: Global settings

The global settings are the retry delay and the maximum retry delay in milliseconds, at least 1, the maximum retry delay not smaller than the retry delay; the maximum retries, at least 0; one or more backoff factors; the message size limit and the reply size limit, at least 1; the broker timeout; and the relay message age (relay-message-age), an optional duration that is not negative. Their defaults are 5,000 ms, 300,000 ms, 10 retries, a single backoff factor of 2, a message size limit of 100 KB (102,400 bytes) uncompressed, a reply size limit of 1 MB (1,048,576 bytes) uncompressed, a broker timeout of 10 seconds, and no relay message age, so that a destination starts at the time it is added. A changed relay message age applies only to destinations added or added again after the start; a destination that stays named keeps its start point (UC-005 BR-008).

### BR-004: The rules of runtime registration apply

The message types of the file follow the same rules as those registered at runtime: UC-005 BR-002 to BR-005 and UC-005 BR-011 for the definition, UC-005 BR-007 for prefixes, and UC-005 BR-008 and UC-005 BR-009 for changes to a registered message type.
