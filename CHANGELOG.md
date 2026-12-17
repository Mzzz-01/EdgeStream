## 0.4.0 · 2026-12-17

Add an opt-in transactional partition cursor, checked takeover, repeated paired runs and rollback tests. Preserve the original three policies.

# Version history

## 0.3.0 · 2026-12-17

- Added a four-partition Kafka experiment with two consumer processes and a forced exit between a committed SQLite transaction and the Kafka offset commit.
- Added synchronous, fixed-size and adaptive policies, partition continuity checks, assignment logs and a million-event experiment.
- Added regression tests for transaction rollback, corrupt identities, replay audit and policy boundaries.

## 0.2.1 · baseline

The original source archive and its two-platform verification remain at c249945. This is the private handoff snapshot. Development history before that handoff remains separate.
