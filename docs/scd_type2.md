# Slowly Changing Dimension Type 2 (SCD Type 2) Specification

Tracked tables: `data/silver/patient_history` and `data/silver/clinic_history`.

## Columns
- Business key: `patient_id` (or `clinic_id`)
- Tracked attributes: `full_name`, `city`, `source_system` (patients); `clinic_name`, `city`, `region`, `active_flag` (clinics)
- Lifecycle columns: `effective_from`, `effective_to` (`9999-12-31 23:59:59` for current row), `current_flag` (`true`/`false`), `is_deleted` (`true`/`false`), `version_number`, `source_sequence`, `cdc_operation`

## Invariant Enforced on Every Write
`validate_scd2_invariant()` asserts that **every business key has exactly one `current_flag = true` record** (`violations = 0`). Verified across 4,526 unique patients (4,731 versions, 205 historical rows, 16 soft-deletes).

## SQL Lookup Examples
- Current state: `WHERE current_flag = TRUE AND is_deleted = FALSE`
- Previous versions: `WHERE current_flag = FALSE`
- As-of date: `WHERE TIMESTAMP '<target>' BETWEEN CAST(effective_from AS TIMESTAMP) AND CAST(effective_to AS TIMESTAMP)` (see [`analytics/sql/q07_scd2_historical_lookup.sql`](../analytics/sql/q07_scd2_historical_lookup.sql)).
