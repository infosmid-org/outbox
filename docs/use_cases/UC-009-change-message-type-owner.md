# Use Case: Change Message Type Owner

## Overview

**Use Case ID:** UC-009  
**Use Case Name:** Change Message Type Owner  
**Primary Actor:** System Administrator  
**Goal:** Hand a message type over to another owner, together with every message type of the old owner whose message type prefix is connected to its prefix through overlaps, so that the new owner manages them and prefixes stay unambiguous.  
**Trigger:** The System Administrator asks to change the owner of a message type.  
**Status:** Approved  

**Requirements:** [FR-025, FR-027, FR-028, NFR-005](../requirements.md)  
**Layers:** API

## Preconditions

- The outbox is running with its message registry available.

## Main Success Scenario

1. System Administrator names a message type and its new owner.
2. System finds the message type and its current owner.
3. System determines every message type of the current owner whose message type prefix is connected to the prefix of the named message type through overlaps (BR-002).
4. System makes the new owner the owner of all those message types.
5. System announces the change within the outbox, and the outbox relay reloads the message type definitions (UC-003 A3).
6. System replies with every message type whose owner changed.

## Alternative Flows

### A1: Unknown message type

**Trigger:** No message type with the name is registered (step 2)  
**Flow:**

1. System refuses the change and names the unknown message type.
2. Use case ends.

### A2: New owner already owns the message type

**Trigger:** The new owner is the current owner of the message type (step 2)  
**Flow:**

1. System changes nothing and replies that the message type already belongs to the new owner.
2. Use case ends.

### A3: Invalid owner name

**Trigger:** The System Administrator gives no new owner, or a new owner name that breaks BR-004 (step 1)  
**Flow:**

1. System refuses the change and states the rule that the owner name breaks.
2. Use case ends.

## Postconditions

### Success Postconditions

- The named message type, and every message type of the old owner whose prefix is connected to its prefix through overlaps, is owned by the new owner.
- No message type prefix of one owner overlaps a message type prefix of another owner.

### Failure Postconditions

- A refused change leaves every owner unchanged.
- No definition, deactivation, stored message, or delivery is changed by a change of owner.

## Business Rules

### BR-001: Only the System Administrator

Only the System Administrator changes the owner of a message type. Until the authentication of NFR-005 is in place, the request is trusted.

### BR-002: The whole prefix moves

Two message type prefixes overlap when one starts with the other (UC-005 BR-007). Two prefixes of the old owner are connected when a chain of overlapping prefixes of the old owner joins them. A change of owner moves every message type of the old owner whose prefix is connected to the prefix of the named message type. Thus the old owner keeps no prefix that overlaps a prefix of the new owner. For example, when the old owner has `a.`, `a.b.`, and `a.c.`, and the named message type has the prefix `a.b.`, all three prefixes move.

### BR-003: Only the owner changes

A change of owner keeps the definition of each message type, whether it is active or deactivated, its stored messages, and their deliveries.

### BR-004: Owner name

The new owner is a system name of at most 128 characters.

### BR-005: The message type file wins

A change of owner does not change the message type file. When the file declares a moved message type, the next start gives the message type back to the owner that the file names, together with its connected prefixes (UC-008 A4). To keep the change, update the owner in the file before the next start.
