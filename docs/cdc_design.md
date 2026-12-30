# CDC Processing & Delete Handling Design

## Event Envelope (`cdc_changes.json`)
Each event contains: `entity`, `business_key`, `operation` (`INSERT`/`UPDATE`/`DELETE`), `source_sequence`, `event_timestamp`, and `payload`.

## Determinism & Safety Guarantees
1. **Duplicate Protection**: `cdc/sequence_manager.py` persists every applied `(entity, business_key, source_sequence)` key atomically. Replays return `SKIPPED_DUPLICATE` and never create duplicate SCD2 rows.
2. **Out-of-Order Protection**: Tracks the highest applied `source_sequence` per `(entity, business_key)`. Any event arriving with `source_sequence <= max_sequence` returns `SKIPPED_OUT_OF_ORDER`.
3. **Atomic Persistence**: Sequence state updates use write-to-`.tmp` + `fsync` + `os.replace`.

## Delete Handling Strategy: Soft-Delete Tombstones
We intentionally use **soft-delete tombstones** (`is_deleted = true`, `cdc_operation = 'DELETE_TOMBSTONE'`) instead of physical row deletion:
- **Financial & Audit Integrity**: Past visits, bills, and payments still resolve their foreign keys cleanly.
- **Historical Accuracy**: Point-in-time queries before the deletion date continue returning the patient's active record.
- **Analytics Isolation**: Active dashboards and `gold_patients` filter `COALESCE(is_deleted, FALSE) = FALSE`.
