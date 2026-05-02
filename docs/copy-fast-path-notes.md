# COPY Fast-Path Notes (Backend)

Date: 2026-05-01

## Goal

Improve ingest throughput while preserving HDB++ schema and behavior by adding `COPY` as an optional fast path inside `libhdbpp-timescale`.

## Core decision

- Do **not** rewrite backend semantics.
- Keep existing insert/prepared-statement path as baseline.
- Add `COPY` only for event-data rows where batch shape is favorable.

## Why this shape

- `libhdbpp-timescale` is already the schema/behavior authority for HDB++ Timescale writes.
- `COPY` reduces per-row client/server overhead for large homogeneous batches.
- Small batches and duplicate-sensitive flows may still favor current insert path.

## Scope for phase 1

- Data events only.
- Scalar numeric tables first.
- Keep `add_attribute`, `history`, `param`, `ttl`, and control flows on existing path.
- Keep arrays/strings/error-special cases on current path initially.

## Proposed backend config knobs

```text
store_method=insert|copy|auto
copy_min_rows_per_table=256
copy_max_rows_per_stream=10000
copy_fallback_to_insert=true
```

## Selection policy (auto mode)

Use `COPY` only when all are true:

- supported data kind/table encoder
- rows for target table >= `copy_min_rows_per_table`
- duplicate semantics do not require unsupported conflict handling path

Else use existing prepared-insert path.

## Duplicate handling strategy

Initial safe approach:

- `ignore_duplicates=false` -> COPY candidate
- `ignore_duplicates=true` -> keep insert path

Possible phase 2:

- COPY to staging
- `INSERT ... ON CONFLICT DO NOTHING` into final table

## Grouping rule for COPY

Group flush rows by exact DB target contract:

- target table
- column layout
- duplicate mode
- event kind
- encoder type

## Metrics required before merge

```text
hdbpp_flush_rows_total
hdbpp_flush_duration_ms
hdbpp_insert_rows_total
hdbpp_copy_rows_total
hdbpp_copy_batches_total
hdbpp_copy_fallback_batches_total
hdbpp_rows_per_flush
hdbpp_rows_per_table_per_flush
hdbpp_db_errors_total
hdbpp_duplicate_rows_ignored_total
```

## Benchmark plan

1. Backend-only microbench (`INSERT` vs `COPY`) across batch sizes.
2. Real HDB++ schema benchmark (single-hot-table and mixed-table traffic).
3. End-to-end subscriber benchmark (queue depth, latency, backlog drain, DB impact).

## Acceptance criteria

- No regression for small batches (auto falls back).
- Clear gain for large scalar batches (throughput and/or CPU per row).
- No regression in p95 flush latency, queue depth, or DB error rate in production-like mixed traffic.
- Duplicate behavior remains equivalent to current backend behavior.

## Implementation outline

```cpp
enum class DbStoreMethod { Insert, Copy, Auto };

for (auto &group : grouped_rows) {
    if (should_use_copy(group, config)) {
        if (!copy_insert_group(group) && config.copy_fallback_to_insert) {
            insert_group_existing_path(group);
        }
    } else {
        insert_group_existing_path(group);
    }
}
```

## References

- libhdbpp-timescale project: https://gitlab.com/tango-controls/hdbpp/libhdbpp-timescale
- PostgreSQL bulk load guidance: https://www.postgresql.org/docs/current/populate.html
- libpq COPY API (`PQputCopyData`, `PQputCopyEnd`): https://www.postgresql.org/docs/current/libpq-copy.html
- Ingest comparison article (contextual): https://www.tigerdata.com/learn/testing-postgres-ingest-insert-vs-batch-insert-vs-copy
