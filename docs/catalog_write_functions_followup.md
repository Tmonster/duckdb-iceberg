# Catalog write functions: implementation follow-up

## Status (2026-12-29)

What has been implemented on `use_catalog_functions_for_writes` (duckdb-iceberg) and `gravitino-poc` (the Gravitino
catalog extension, a separate repository), with the tests that show it. The original handoff follows unchanged below
this section, with a short status line added under each item.

| item | status | where |
|---|---|---|
| 1. SQL composition of COPY and manifest functions | **Done on the Iceberg side.** The Gravitino POC still plans in C++ (blocked on item 3) | `catalog_agnostic/functions/iceberg_manifest_functions_sql.test` |
| 2. Bind staged collections directly to SQL | **Done** in the Gravitino POC | Gravitino `GravitinoTransaction::Commit`, `test/sql/gravitino/dml.test` |
| 3. C API catalog write lifecycle | **Blocked: Requires C API implementation** | dependency documented in `docs/catalog_write_functions.md` ("C API status") |
| 4. SQL helper for pointer-swap publication | **Done**: `iceberg_prepare_metadata` | `src/function/copy/iceberg_prepare_metadata_function.cpp`, `catalog_specifc/sql/prepare_metadata.test` |

Guardrails:

| guardrail | status |
|---|---|
| Unknown publication | **Done** in the Gravitino POC. A 5xx, timeout or lost response is reported as an unknown outcome: the commit is never sent again and its files are kept. Only a 4xx is a rejection |
| Conflict retries | **Done.** A 409 is rebased only for append-only transactions, and only onto the same, compatible table: `iceberg_write_manifest_list(..., written_against := <original version>)` refuses a replaced table and a changed format version, schema or partition spec. The Gravitino POC passes it on retries. A transaction with deletes or updates fails |
| Read-your-writes | **Designed, not built**: `docs/catalog_write_functions.md`, "Design: reading a transaction's own writes". The target is what Iceberg's own catalog supports on `main`. Until then, the Gravitino POC rejects a scan, DELETE or UPDATE of a table the transaction already wrote |
| V3 UPDATE row ids | **Noted for later**: `docs/catalog_write_functions.md`, "Note: UPDATE on V3 tables". Until then, the Gravitino POC refuses UPDATE on V3 tables |
| Rollback cleanup | **Decided: left to maintenance** (orphan file removal). The transaction doesn't track data and delete files. A rollback removes only the manifests, and not after an unknown outcome |
| Public contracts | `iceberg_prepare_metadata` documents version 1 of its result. The other row schemas aren't versioned yet |
| Atomicity | Documented as per table. The POC allows one Iceberg table per transaction |

Review (2026-12-29) and the fixes for it:
- **Parallel V3 deletes produced an unreadable snapshot** (high). `iceberg_copy_to_delete_manifest` ran as parallel as
  its input, so one data file could get several deletion vectors. It now limits its pipeline to one thread.
  `catalog_write_functions_safety.test` reproduces the case (positions of a 600,000-row file read by several threads):
  it failed before the fix with 3 vectors for one file.
- **Append retries accepted a replaced table** (high). The rebuilt commit request asserted the refreshed table's UUID.
  `iceberg_write_manifest_list` now takes `written_against` and checks identity and compatibility. The same test covers
  a compatible rebase, a schema change and a dropped-and-recreated table.
- **The proposed `replaces` contract could drop unrelated deletes** (medium). The design now replaces per deletion
  vector: rewritten pending manifests carry their other entries forward.
- **The acknowledged gaps weren't enforced.** The Gravitino POC now rejects reads, DELETE and UPDATE after a write in
  the same transaction, and UPDATE of V3 tables.

Second review (2026-12-30) and the fix for it:
- **One thread per pipeline isn't one call** (high for deletes, medium for manifest lists). The branches of a UNION ALL
  are separate pipelines, each finalized on its own. `iceberg_copy_to_delete_manifest` could still give one data file
  two deletion vectors, and `iceberg_write_manifest_list` failed with an internal error. DuckDB has no hook that runs
  once after all pipelines of an input. So both functions now refuse an input that reaches them in several parts, with
  an error that says to materialize it first. The query fails before any snapshot of a partial input can be published.
- **The documented contract:** combine inputs with `AS MATERIALIZED`, a temp table, or a bound collection.
  `catalog_write_functions_safety.test` covers both functions with a direct UNION ALL (refused) and a materialized one:
  one deletion vector and 300,000 remaining rows, or one snapshot readable with both appended rows.
- **The Gravitino POC needed no change.** Its commit queries each read one bound collection (`pending_deletes`,
  `pending_manifests`), which is one part.

Findings while implementing:
- **A COPY CTE must be at the top level.** A WITH clause containing a COPY must be the top level of its statement (a
  SELECT, or `CREATE TABLE ... AS`). It can't be nested in a subquery or in `SET VARIABLE`.
- **Table function arguments can't contain subqueries.** A catalog passes the pinned `metadata.json` as a value or a
  variable.
- **`duckdb_v2_statement_add_collection` has a C++ equivalent.** It binds a CTE over a `ColumnDataRef` that borrows
  the collection. The Gravitino POC, a C++ extension, uses that. The collection must outlive the query result.
- **`iceberg_prepare_metadata` needed no new commit logic.** It reuses `IcebergClientCommit` (`Apply`,
  `WriteMetadataFile`), as Iceberg's SQL catalog does.
- **The SQL catalog can stand in for a pointer-swap catalog in tests.** Its pointer table is attached as
  `__iceberg_sql_<catalog>`, so a test can publish with a conditional `UPDATE` instead of calling Glue.

Tests run for this follow-up, serially:
- Iceberg's local tests;
- the `catalog_agnostic` suite and the `catalog_specifc/sql` tests on the SQL catalog;
- the new SQL composition test, also on Gravitino's Iceberg REST service;
- the Gravitino extension's tests on a freshly seeded Gravitino setup.

All passed. The `duckdb/` and `extension-ci-tools/` submodules were not changed.

## Task and constraints

Implement the follow-up to `docs/catalog_write_functions.md` described below. Keep the table-function architecture:
catalogs own authentication, transaction state and publication; Iceberg owns data-file layout, manifests, snapshots
and table-metadata preparation.

The user approved these four directions:

1. Compose COPY and manifest functions through SQL instead of foreign-catalog C++ physical-plan assembly.
2. Bind staged column-data collections directly to SQL instead of converting them to `LIST(STRUCT)` parameters.
3. Use a thin C API catalog write-lifecycle adapter over existing C++ hooks. This is already believed to be in progress.
4. Expose format-side publication preparation through SQL for pointer-swap catalogs such as Glue.

Hard constraints:

- Preserve existing DuckDB C++ APIs and the existing cross-extension C++ API surface. Do not add catalog virtual
  methods, change their signatures, or introduce a shared C++ table-format interface.
- Prefer C API functionality for catalog-side orchestration. Internal Iceberg implementation changes are allowed;
  they must not require other catalogs to consume Iceberg C++ types or call Iceberg C++ helpers.
- At the beginning of any recommendation or implementation step that needs additional C API functionality, say
  **Requires C API implementation** and identify the missing functionality. Do not disguise a dependency as an
  already available capability.
- Do not duplicate the in-progress work for item 3. Locate its current implementation or coordinate its expected
  interface. If unavailable in this checkout, document the dependency and continue with independent work.
- Do not modify or update the `duckdb/` or `extension-ci-tools/` submodules as part of this follow-up. Report a missing
  core prerequisite rather than implementing a competing core API here.
- Keep existing user changes intact. Follow applicable `AGENTS.md` files and the owning `STRUCTURE.md` guides.

This handoff was prepared from static source inspection. The existing proposal's test counts were not rerun or
independently verified. Verify capabilities against the checkout where this work is applied; the C API references
below describe developing v2 functionality, not a promise about a stable released API.

## 1. SQL composition of COPY and manifest functions

**No new C API implementation needed in the reviewed checkout for explicit SQL composition.** Normal catalog DML
interception remains dependent on item 3.

### Existing capability

The checked-in DuckDB supports `COPY TO` as a CTE body, including `RETURN_STATS`:

- `duckdb/test/sql/copy/copy_cte.test`: COPY statistics consumed by an outer query, plus prepared execution.
- `duckdb/test/sql/copy/return_stats_variant.test`: SQL assertions over COPY statistics.
- `duckdb/src/parser/peg/transformer/transform_select.cpp`: transforms a COPY CTE into a `CopyQueryNode`.
- `duckdb/src/planner/binder/query_node/bind_cte_node.cpp`: recognizes COPY CTEs as side-effecting query nodes.

The original proposal's blanket statement that COPY statistics cannot feed a table function is therefore outdated
for this checkout. This is CTE support, not unrestricted use of COPY in arbitrary nested subqueries. Check the
binder's scope restrictions before choosing where to place the generated statement.

### Implementation

- Obtain the write projection, partition expressions, ordering and COPY options from `iceberg_get_copy_options`.
- Pin the exact immutable metadata-file location used to derive those options. Use that same base for the associated
  data/manifest preparation rather than repeatedly resolving a qualified table name to potentially different metadata.
- Build a SQL statement whose COPY CTE feeds `iceberg_copy_to_manifest`.
- Preserve all required field IDs, casts, partition routing, write-column selection and file/row-group settings.
  Enforce the advertised sort order, or continue to reject unsupported sorted writes explicitly.
- Do not implement a second catalog-specific interpretation of Iceberg transforms or metadata semantics.
- Replace the foreign catalog's equivalent C++ physical-plan construction where its repository is available. The
  Gravitino proof of concept lives in a separate repository; do not claim that integration was changed if it is absent.
- This is not a requirement to rewrite Iceberg's native INSERT physical planner. Keep its shared manifest-writing
  implementation and existing no-manifest-read behavior intact.

The following is schematic, not a runnable example: substitute the actual projection, destination and complete
COPY options obtained above.

```sql
WITH copied AS (
    COPY (<projected input query>)
    TO '<data destination>'
    (<Iceberg COPY options>, RETURN_STATS)
)
SELECT *
FROM iceberg_copy_to_manifest(
    (SELECT * FROM copied),
    '<pinned metadata.json>'
);
```

Execute and consume the staging result explicitly. Test execution/finalization behavior; a side-effecting table
function is not automatically guaranteed exactly-once execution by virtue of appearing in a SELECT. COPY CTE
materialization may also change downstream parallelism, so do not rely on the old physical plan's thread count.

**Status: done on the Iceberg side.** `iceberg_manifest_functions_sql.test` covers a simple table, a partitioned table,
several data files, empty input, and that staging publishes no snapshot. The native INSERT tests, including
`test_merge_append_no_manifest_reads`, still pass. The Gravitino POC's C++ plan is unchanged. To plan its DML in SQL,
it needs item 3.

### Acceptance criteria

- A standalone SQL test feeds real COPY statistics into `iceberg_copy_to_manifest` and then consumes its manifest
  rows with `iceberg_write_manifest_list`.
- Cover a simple table and a partitioned table with the correct field IDs and partition values.
- Cover empty input and multiple output files. Ensure a staging invocation does not accidentally publish a snapshot.
- Preserve the native INSERT path's existing tests, including its no-manifest-read regression coverage.

## 2. Bind staged collections directly to SQL

**No new C API implementation needed in the reviewed checkout.**

### Existing capability

Use `duckdb_v2_statement_add_collection` to make a C API column-data collection visible to a parsed statement as a
named relation. The function adds a CTE backed by the collection; no temporary catalog table is required.

Relevant references:

- `duckdb/api_spec/v2/sql_statement/sql_statement.yaml`: `statement_add_collection` and its ownership rules.
- `duckdb/src/main/capi/v2/capi_v2_statement.cpp`: concrete implementation.
- `duckdb/api_spec/v2/data_chunk/column_data_collection.yaml`: buffer-managed collection storage.
- `duckdb/test/api/capi/v2/test_capi_v2_statement_collection.cpp`: usage and lifecycle coverage.

### Implementation

- Retain pending manifest rows and deleted `(file_path, pos)` rows in C API column-data collections.
- Bind those collections to the relevant SELECT statements, with explicit column names and the expected types.
- Replace the large `LIST(STRUCT)` parameter construction and double-`unnest` transport shown in the original proposal.
- This collection transport is for staged bookkeeping. It does not solve normal DML input interception, and it is
  not a reason to materialize every raw INSERT row before writing; preserve streaming where the adapter supports it.

For example, bind a collection as `pending_manifests` and execute:

```sql
SELECT *
FROM iceberg_write_manifest_list(
    (SELECT * FROM pending_manifests),
    '<pinned metadata.json>'
);
```

The binding borrows the collection. Keep it alive and unchanged while the statement, its prepared copies or an
executing result references it. Destroy those consumers before clearing/refilling the collection. Check supported
statement types and CTE-name collisions rather than assuming collections can be attached to every statement kind.

Where nested SQL must share the caller's transaction, evaluate the existing
`duckdb_v2_connection_create_in_transaction` API. It cannot independently BEGIN/COMMIT/ROLLBACK, and must be destroyed
before the enclosing transaction ends. Verify that SQL execution is legal at the chosen callback phase and that
transaction-vended storage credentials remain usable; do not assume a fresh independent connection inherits them.

**Status: done** in the Gravitino POC. The pending manifest rows and `(file_path, pos)` rows are bound as
`pending_manifests` and `pending_deletes`, with no `LIST(STRUCT)` round trip. `dml.test` covers a DELETE of 5,000 rows,
which spans several chunks. The query result ends before the collection is released.

### Acceptance criteria

- Exercise direct binding of both manifest rows and deletion-target rows without a `LIST(STRUCT)` round trip.
- Cover empty collections, multiple chunks and correct cleanup/lifetime handling.
- Keep collection-backed staging compatible with buffer-managed storage instead of building a single giant value.

## 3. Coordinate the C API catalog write-lifecycle adapter

**Requires C API implementation: catalog DML routing, scan/target identity and fail-capable publication lifecycle.**
This work is believed to be in progress elsewhere. Treat it as an integration dependency, not a second implementation
assignment.

The intended adapter should wrap existing C++ catalog and transaction hooks without changing those APIs. Catalog
implementers should not need to exchange C++ physical operators, Iceberg classes or C++ callbacks with Iceberg.

Confirm that the in-progress interface can support:

- INSERT input routed through the SQL/format staging path and its result collected in transaction-owned state.
- DELETE/UPDATE row identity, including the originating catalog table and `(file_path, pos)` values.
- UPDATE collecting its new rows and old-row deletion targets atomically at statement scope.
- A commit operation that can fail before the transaction is reported committed, plus rollback cleanup ownership.
- Reads of pending writes and subsequent DML against those writes, or explicit rejection of unsupported combinations.

Do not use the existing context-state transaction-commit notification as the publication mechanism. Its contract says
it runs after the transaction has ended and cannot fail; see
`duckdb/api_spec/v2/state/context_state.yaml`. It is not a substitute for a catalog commit hook.

**Status: blocked. Requires C API implementation.** The missing pieces are DML routing to the catalog, row identity
for DELETE and UPDATE, and a commit step that can fail.
- At DuckDB `e621ee2`, the commit this work builds on, there is no `vcatalog`.
- On DuckDB `main`, `vcatalog` has no INSERT, UPDATE or DELETE hooks.

Items 1, 2 and 4 were completed independently. The end-to-end C-API-only DML is not claimed.

### Acceptance criteria

- Identify the actual in-progress interface and its status; list any remaining dependencies precisely.
- If available, demonstrate normal DML through the C-facing adapter. If unavailable, complete and test items 1, 2
  and 4 independently, and label the end-to-end integration as blocked rather than claiming full C-API-only DML.
- Do not expand the C++ API surface to work around an unfinished adapter.

## 4. SQL helper for pointer-swap publication preparation

**No new DuckDB C API implementation needed for an Iceberg SQL helper callable through existing query APIs.**
This does require a new Iceberg SQL entry point and its internal implementation; it must not become a public C++
dependency for other catalogs.

### Responsibility boundary

Keep REST requirements/updates as a useful standardized transport. Add a companion SQL helper that can apply those
updates to a specified base metadata file, validate the requirements and write a complete new metadata file.

Reuse the existing implementation rather than duplicating its rules:

- `src/include/catalog/transaction/iceberg_client_commit.hpp`: `IcebergClientCommit::Apply`, `CheckRequirements` and
  `WriteMetadataFile`.
- `src/catalog/transaction/iceberg_client_commit.cpp`: metadata updates, validation and metadata-log handling.
- Existing metastore staging/publication code for established cleanup and uncertain-outcome behavior.

Choose a clear SQL name and document the exact versioned input/output contract. The helper should accept the pinned
base metadata location and the prepared commit request. Its result should identify at least:

- The base metadata location and table UUID the preparation used.
- The new immutable metadata location to publish.
- The snapshot identity when the update creates a snapshot.
- Newly created artifacts owned by this preparation attempt, sufficient to track safe cleanup.

The helper prepares files only. It does not POST to REST, call Glue `UpdateTable`, change the catalog pointer or
claim a commit succeeded. The catalog retains any catalog-specific version token and performs the conditional update
against that token and/or the expected old metadata pointer. Local requirement validation does not replace this
publication-time concurrency check.

Do not make Glue or another catalog implement Iceberg metadata patching, V3 row-ID allocation, snapshot logs or
metadata-file serialization. Those remain format-owned responsibilities behind SQL.

**Status: done.** The helper is `iceberg_prepare_metadata(base_metadata, commit_request)`. Its result (version 1) is
`base_metadata_location, table_uuid, metadata_location, snapshot_id, created_files`. `prepare_metadata.test` shows:
- the prepared metadata is readable with `iceberg_scan`;
- the table is unchanged before publication;
- publication goes through the SQL catalog's pointer;
- a stale request (`assert-ref-snapshot-id`) and a request for another table (`assert-table-uuid`) are rejected
  before anything is written.

Not yet covered: the distinction between cleaning up abandoned attempts and preserving files after an uncertain
publication, beyond `created_files`.

### Acceptance criteria

- Exercise snapshot preparation and verify the resulting metadata is readable using existing Iceberg readers.
- Assert that preparation alone leaves the registered table unchanged.
- Reject a mismatched UUID or failed snapshot requirement before publication.
- Exercise publication using the SQL metastore and/or existing native test harness when practical; do not add a
  live Glue/network dependency just to test format-side preparation.
- Distinguish cleanup of abandoned attempts from preservation of artifacts after an uncertain publication outcome.

## Correctness guardrails for all four items

- **Conflict retries:** an append may be rebased only after compatibility validation. DELETE/UPDATE also need target
  validation, including relevant concurrent deletion-vector changes. If that validation is absent, reject the
  conflicting operation rather than blindly rebuilding a manifest list against a new base.
- **Unknown publication:** distinguish confirmed success, confirmed rejection and unknown outcome. A timeout or lost
  response after publication may have succeeded. Reconcile with the catalog where possible, preserve potentially
  referenced artifacts and never blindly replay an ambiguous commit.
- **Read-your-writes:** specify how pending data/deletes become visible to later statements. The current delete
  helper discovers targets from the supplied metadata snapshot; it cannot discover unpublished data files from the
  base metadata alone. Test INSERT followed by SELECT, DELETE and UPDATE in the same transaction, or explicitly
  reject combinations the current integration cannot safely support.
- **Rollback and statement failure:** publishing nothing is not the same as removing staged files. Define ownership
  of data files, delete files, manifests, manifest lists and new metadata files, including files produced before a
  failing operation returns its result.
- **V3 support:** do not silently advertise correct UPDATE while assigning replacement rows new `_row_id` values.
  Preserve identity or reject the operation. Continue to reject existing-vector replacement until implemented safely.
- **Public contracts:** document exact types, nullability, column ordering, operation/version support and schema
  versioning. Do not equate a row-based boundary with an automatically stable API, especially where COPY statistics
  are currently interpreted using DuckDB's internal result layout.
- **Atomicity:** state guarantees per table. One snapshot per table does not provide atomic multi-table publication
  unless the backing catalog explicitly supports it.

## Documentation, validation and final report

Update `docs/catalog_write_functions.md` to reflect the implemented flow, COPY CTE support, direct collection binding,
the status of the C API adapter and the pointer-swap helper. Separate demonstrated behavior from future dependencies;
do not carry forward unverified test counts as results of this work.

Add focused standalone SQL coverage now that COPY statistics can feed the manifest functions. Broaden validation in
proportion to implementation changes, following the repository's build/format/test instructions. Run tests serially
unless isolation has actually been verified. Keep metadata-path lookups and subsequent direct file reads inside the
same explicit transaction when using catalog-vended credentials. Do not start unrelated services or change skip
policy to hide a failure.

In the final report, list changed files, tests actually run, unsupported cases still rejected, changes made in any
external catalog repository, and outstanding C API dependencies. Keep implementation of the approved follow-up
separate from optional future work such as equality deletes, copy-on-write or V1/V4 support.
