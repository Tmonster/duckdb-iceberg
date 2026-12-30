# Writing Iceberg tables from other catalogs, with table functions

Branch: `use_catalog_functions_for_writes` (based on duckdb-iceberg `main`) · Status: proof of concept, for discussion

## TL;DR

Catalogs such as Glue, Gravitino, Unity or Lakekeeper hold Iceberg tables next to other formats. Today, to write those
tables, a catalog extension has two options: attach Iceberg's own catalog as a hidden second catalog, or copy
Iceberg's write code. This branch adds a third option: **duckdb-iceberg exposes its write path as table functions.**
A catalog composes them in SQL, keeps their result rows in its transaction, and publishes through its own API.

```
iceberg_get_copy_options(metadata)               how to COPY the data files of this table
iceberg_copy_to_manifest(TABLE, metadata)        COPY statistics       -> a written manifest
iceberg_copy_to_delete_manifest(TABLE, metadata) (file_path, pos) rows -> delete files + their manifests
iceberg_write_manifest_list(TABLE, metadata)     manifest rows         -> manifest list + REST commit request
iceberg_prepare_metadata(base, commit_request)   commit request        -> the next metadata.json (pointer-swap catalogs)
```

- **Only rows and a `metadata.json` path cross extension boundaries.** No C++ types, callbacks or hidden catalogs.
  The row schemas *are* the contract, which also makes the approach a candidate for the C API.
- **Iceberg's own INSERT goes through the same code.** It plans `iceberg_copy_to_manifest`, so there is one write
  path, not two.
- **It works in plain SQL.** A COPY CTE with `RETURN_STATS` feeds `iceberg_copy_to_manifest`. The tests in this repo
  stage snapshots this way and publish them through a pointer swap.
- **It is proven end to end by a Gravitino catalog extension** (separate repository):
  - INSERT, DELETE and UPDATE inside transactions;
  - the other connections see the changes only after COMMIT;
  - commit retries, outcomes of unknown result, and reads of the results by Iceberg's own catalog.

## Why

The problems this addresses:

- **P1: one catalog, one transaction, one contract.** A hidden Iceberg catalog brings a second transaction and calls
  Iceberg REST endpoints instead of the catalog's own (Glue, Gravitino).
- **P2: auth.** The format extension shouldn't own every catalog's authentication.
- **P3: table functions are tied to `GetCatalogType() == "iceberg"`.** `iceberg_snapshots()` and the others should work
  on any catalog's Iceberg table.

The split of responsibilities:
- **The catalog owns** authentication, endpoints, transaction state and publication.
- **Iceberg owns** the data-file layout, manifests, snapshots and table metadata.

C++ API changes stay minimal, because the C API is the long-term target.

## The functions

The staging functions take the table's `metadata.json` (or a qualified table name) as their last argument. A catalog
should **pin** the exact `metadata.json` and use it for every step of a change. A table name may resolve to a newer
version between the steps.

### `iceberg_get_copy_options(metadata)` → one row

This describes how Iceberg itself would write the table's data files. It is computed by `IcebergCopyOptions::Bind`,
the same code that plans Iceberg's own INSERT.

| column | meaning |
|---|---|
| `data_path`, `format`, `file_extension` | where and as what to write |
| `options MAP(VARCHAR, VARIANT)`, `option_types` | COPY options (`field_ids`, compression, ...) and the type to cast each back to |
| `columns LIST(STRUCT(name, type, expression, written))` | the chunk the COPY receives, as **SQL over the table's columns**: partition transforms are computed columns, e.g. `iceberg_bucket(4, id)` |
| `partition_columns`, `write_partition_columns` | how to partition the output |
| `order_by` | the sort order, as SQL |
| `file_size_bytes`, `batch_size`, `batch_size_bytes` | file and row group sizes from the table properties |

Expressions use registered functions only. A new scalar function, `iceberg_timestamp_ns_floor`, covers the one
custom cast the temporal transforms need.

### `iceberg_copy_to_manifest(TABLE, metadata)` → one row per manifest

- **Input:** the statistics rows of `COPY ... (RETURN_STATS)`.
- **Output:** the `IcebergWrittenManifest` row of each manifest it wrote:
  `manifest_path, manifest_length, partition_spec_id, content, added_files_count, added_rows_count, added_files_size,
  partitions`.
- **Threads:** it may run on several threads, and then writes one manifest per thread.

The manifest is written **before its snapshot exists**. Its ADDED entries leave the snapshot id, the sequence numbers
and (V3) the first row ids unset, and inherit them from the manifest list entry. This is why V2 and V3 work and **V1
can't**: V1 entries must name their snapshot. V4 has no manifest list and isn't supported by the functions yet.

### `iceberg_copy_to_delete_manifest(TABLE, metadata)` → one row per manifest (`content = 1`)

- **Input:** `(file_path VARCHAR, pos BIGINT)`, the `filename` and `file_row_number` of the table's scan.
- **What it does:** writes V2 position delete files or V3 deletion vectors with Iceberg's own `IcebergDeleteWriter`.
  It reads each data file's partition from the table's manifests, since a delete file carries its data file's
  partition, and writes one delete manifest per partition spec.
- **One input part.** All positions of a data file must reach the same call, because a V3 data file can have only
  one deletion vector. See "Input contract" below.
- **Not yet:** a V3 data file that **already has a deletion vector** is refused, because the new vector would have to
  replace the old one in its manifest.

### `iceberg_write_manifest_list(TABLE, metadata [, written_against := ...])` → one row

- **Input:** manifest rows, data and delete manifests together.
- **Output:** `snapshot_id, sequence_number, manifest_list, added_rows, commit_request`.
- **One input part**, so it sees all manifests of the snapshot. See "Input contract" below.

It keeps the current snapshot's manifests, adds the new ones and writes the manifest list:
- **Operation:** APPEND, DELETE or OVERWRITE, depending on whether there are data manifests, delete manifests or both.
- **V3 row ids:** start at the table's `next-row-id`.
- **`commit_request`:** a REST `CommitTableRequest` with `assert-table-uuid`, `assert-ref-snapshot-id`, `add-snapshot`
  and `set-snapshot-ref`.

**`written_against`** names the version the manifests were written against, when the snapshot is built on a newer one
(a retry). The function refuses a **replaced table** (another UUID), and a changed **format version**, **current
schema** or **default partition spec**. Without it, the request asserts the UUID of whatever table `metadata` belongs
to. A catalog that rebases must pass it.

### Input contract of `iceberg_copy_to_delete_manifest` and `iceberg_write_manifest_list`

Both functions must see **their whole input in one call**. Limiting them to one thread is not enough. An input with
several pipelines, such as the branches of a UNION ALL, finalizes once per pipeline, and DuckDB has no hook that runs
once after all of them. So:

- **Each function runs on one thread per pipeline** (`MaxThreads() == 1`).
- **Each function refuses an input that reaches it in several parts.** The first part with rows produces the result.
  Any later part with rows fails the query with *"its input reached it in several parts"*. Since the query fails, no
  snapshot built from a partial input can be published. The files the first part wrote are left to maintenance.
- **Combine inputs before passing them.** Use a materialized CTE
  (`WITH x AS MATERIALIZED (... UNION ALL ...) SELECT * FROM f((SELECT * FROM x), ...)`), a temp table, or a bound
  collection, as a catalog's commit does. A scan of one collection or table is one part.

`iceberg_copy_to_manifest` has no such restriction: each part writes its own manifest, which is fine.
`catalog_write_functions_safety.test` covers both functions with a direct UNION ALL (refused) and a materialized one
(one deletion vector or one snapshot, readable after preparation).

### `iceberg_prepare_metadata(base_metadata, commit_request)` → one row

This is for catalogs that store a pointer to each table's current `metadata.json` (Glue, a Hive metastore) instead of
accepting REST commits. It does what an Iceberg REST server does on a table commit, short of publishing, with the
`IcebergClientCommit` code Iceberg's SQL catalog already uses:
1. checks the request's requirements against the pinned base, and throws before writing anything if one fails (for
   example a mismatched table UUID, or a snapshot that moved on);
2. applies the request's updates;
3. writes the next `metadata.json` next to the base.

| column (contract version 1) | meaning |
|---|---|
| `base_metadata_location VARCHAR` | the base it was applied to |
| `table_uuid VARCHAR` | the table's UUID |
| `metadata_location VARCHAR` | the new file to publish |
| `snapshot_id BIGINT` | the current snapshot after the change, or NULL |
| `created_files VARCHAR[]` | the files this call created, which are the caller's to remove if it abandons the attempt |

It publishes nothing. The catalog swaps its pointer from `base_metadata_location` to `metadata_location` with its own
conditional update, using its version token and/or the expected old pointer. That publication-time check is still the
catalog's. The catalog never implements Iceberg metadata patching, row-id allocation, snapshot logs or serialization.

## Composing them

### In plain SQL

```sql
-- stage: write the data files and their manifest
WITH copied AS (
    COPY (<the rows, projected as iceberg_get_copy_options says>)
    TO '<data path>' (FORMAT parquet, FIELD_IDS {...}, <partitioning, sizes>, RETURN_STATS)
)
SELECT * FROM iceberg_copy_to_manifest((SELECT * FROM copied), '<pinned metadata.json>');

-- snapshot: the manifest list and the commit request
SELECT commit_request FROM iceberg_write_manifest_list((SELECT * FROM <manifest rows>), '<pinned metadata.json>');

-- publish: POST the request to a REST catalog, or prepare the next metadata.json and swap the pointer
SELECT * FROM iceberg_prepare_metadata('<pinned metadata.json>', '<commit_request>');
```

Three rules matter:
- **A WITH clause containing a COPY must be the top level of its statement:** a SELECT, or `CREATE TABLE ... AS`. It
  can't be nested in a subquery or in `SET VARIABLE`.
- **Table function arguments can't contain subqueries.** Pass the pinned `metadata.json` as a value or a variable.
- **`iceberg_copy_to_delete_manifest` and `iceberg_write_manifest_list` need their input in one part.** Materialize
  a UNION ALL first (see "Input contract").

### In a catalog's transaction (the Gravitino POC)

In `PlanInsert`, `PlanDelete` and `PlanUpdate`, a C++ catalog receives a physical plan of the rows, not SQL. So the
POC builds the same steps as physical operators. Planning them in SQL needs the C API write lifecycle (see "C API
status").

```
INSERT                                  DELETE                         UPDATE
CATALOG SINK (stores manifest rows)     CATALOG SINK (stores rows)     CATALOG SINK (stores manifest rows)
  iceberg_copy_to_manifest                PROJECTION file_path, pos      iceberg_copy_to_manifest
    COPY TO parquet (RETURN_STATS)          <scan, filter>                 COPY TO parquet
      PROJECTION (partition values)                                          (records file_path, pos)
        <rows>                                                                 <scan, new values>
```

**Statements only store rows.** Each statement keeps its rows in memory in the catalog's transaction, as a
`ColumnDataCollection`:
- manifest rows, for INSERT and UPDATE;
- `(file_path, pos)` rows, for DELETE and UPDATE.

**COMMIT publishes them.** On an internal connection, the catalog binds each collection to the query as a named
relation. The relation is a CTE over a borrowed reference to the collection, never copied. A C API catalog does the
same with `duckdb_v2_statement_add_collection`. The collection must outlive the query's result.

```sql
-- 1. the delete files of all deleted rows, against the version the statements read
SELECT * FROM iceberg_copy_to_delete_manifest((SELECT * FROM pending_deletes), '<pinned metadata.json>');
-- 2. one snapshot over all data and delete manifests of the transaction
SELECT commit_request, manifest_list
FROM iceberg_write_manifest_list((SELECT * FROM pending_manifests), '<pinned metadata.json>');
-- 3. publish commit_request
```

**Commit outcomes.** The catalog tells three outcomes apart:

| outcome | example | what the catalog does |
|---|---|---|
| confirmed success | 2xx | done |
| confirmed rejection | 4xx | **409, appends only:** reload the table and repeat step 2 with `written_against :=` the original version. The manifests stay; a replaced or incompatible table fails the transaction. **409 with deletes or updates:** fail the transaction, because its deletes point at data files of the old version. **Other 4xx:** fail |
| unknown | 5xx, timeout, lost response | fail **without** removing anything and without sending the commit again: it may have been applied |

**What a transaction guarantees:**
- **One snapshot per table**, invisible to other connections until COMMIT.
- **Nothing published on ROLLBACK.** Files a ROLLBACK leaves behind are left to maintenance (orphan file removal).
- **Atomicity per table only.** Several tables aren't published atomically unless the catalog supports multi-table
  commits. The POC allows one Iceberg table per transaction.

**What the POC refuses for now:**
- **Reading a table after writing it in the same transaction:** a SELECT, or the scan of a DELETE or UPDATE. The scan
  reads the committed version, so it would miss the pending writes (see the design below).
- **UPDATE of a V3 table.** The new versions of the rows would get new `_row_id`s. The POC recognizes V3 tables by the
  `_row_id` virtual column of their scan.

## What changed inside duckdb-iceberg

| area | files | what |
|---|---|---|
| **New functions** | `function/copy/iceberg_manifest_functions.cpp`, `iceberg_delete_manifest_function.cpp`, `iceberg_copy_options_function.cpp`, `iceberg_prepare_metadata_function.cpp`, `function/iceberg_scalar_functions.cpp` | the five functions and `iceberg_timestamp_ns_floor` |
| **One manifest-writing core** | `storage/metadata/iceberg_written_manifest.{hpp,cpp}` | `IcebergManifestWrites` writes every manifest and manifest list, for Iceberg's own commits and for the functions. `IcebergWrittenManifest` is the row contract |
| **Iceberg's own INSERT** | `execution/operator/iceberg_insert.{hpp,cpp}` | V2/V3 INSERTs plan `iceberg_copy_to_manifest`. The sink takes its rows, and the commit only writes the manifest list |
| **Commit side** | `catalog/transaction/iceberg_add_snapshot.*`, `iceberg_transaction_data.*`, `iceberg_transaction.cpp`, `storage/metadata/iceberg_pending_manifest.hpp`, `iceberg_snapshot_writer.*`, `iceberg_snapshot_metrics.*` | a pending manifest can carry the manifest its statement already wrote. The commit adds it to the list, or writes the entries again if a later statement deleted files. The snapshot summary counts delete manifests |
| **Deletes** | `execution/operator/copy/iceberg_delete_writer.*` | `MaterializeForPartition`: Iceberg's delete writer, given the partition instead of a scan |
| **Copy options** | `execution/operator/copy/iceberg_copy_options.*` | `ExpressionToSQL`: copy expressions as SQL |
| **Other catalogs' tables (P3)** | `catalog/iceberg_catalog_lookup.cpp` | a table of another catalog resolves through its own `iceberg_scan`, so `iceberg_snapshots('glue.db.t')` etc. work |

Two details worth knowing:
- **The INSERT reads no manifests.** When Iceberg's own plan calls `iceberg_copy_to_manifest`, the function keeps the
  entries it wrote for the query (`KeepEntries`). The transaction needs them for reads of its own writes and for
  later deletes. Without them, the INSERT would read back the manifest it just wrote, which
  `test_merge_append_no_manifest_reads` forbids.
- **V4 is unchanged.** Its tables keep the old path.

## Tests

| test | covers |
|---|---|
| `catalog_agnostic/functions/iceberg_get_copy_options.test` | the copy options of plain, partitioned and transformed tables |
| `catalog_agnostic/functions/iceberg_manifest_functions_sql.test` | plain SQL: COPY CTE → `iceberg_copy_to_manifest` → `iceberg_write_manifest_list`. Covers several data files, a partitioned table, empty input, and that staging publishes no snapshot |
| `catalog_specifc/sql/prepare_metadata.test` | `iceberg_prepare_metadata`: the new metadata is readable, the table is unchanged until the pointer swap, the publication goes through the SQL catalog's pointer, and stale or foreign requests are rejected |
| `catalog_specifc/sql/catalog_write_functions_safety.test` | one deletion vector for a 600,000-row V3 data file whose positions are read by several threads; a UNION ALL input refused by both functions, and accepted once materialized; `written_against` allows a rebase onto a newer version and refuses one onto a schema change or a replaced table |
| Gravitino extension, `test/sql/gravitino/*` (separate repository) | INSERT, DELETE and UPDATE in transactions; a DELETE spanning several chunks of stored rows; retries; a DELETE not rebased onto a concurrent commit; a commit of unknown outcome that keeps its files; the rejections above |

The SQL catalog stands in for a pointer-swap catalog in these tests. It attaches its pointer table as
`__iceberg_sql_<catalog>`, so a test can publish with a conditional `UPDATE`. Results of the suites are in the status
reports, not here, so they don't go stale.

## Limitations

- **V1 and V4:** neither works with the functions.
- **V3 DELETE:** refused for data files that already have a deletion vector.
- **V3 UPDATE:** would assign new `_row_id`s, so the POC refuses it (see the note below).
- **Reading a transaction's own writes:** not supported yet (design below). The POC refuses it.
- **Retries:** an append is rebased only onto the same, compatible table. A transaction with deletes or updates isn't
  rebased; rebasing it needs a check that the data files it deletes from are unchanged.
- **Sort orders:** reported by `iceberg_get_copy_options`, but the POC refuses sorted tables.
- **Contracts:** only `iceberg_prepare_metadata` versions its result. The rows of `COPY ... RETURN_STATS` are
  interpreted using DuckDB's current result layout, which is not a stable API.
- **Core gaps found on the way:**
  - A catalog can't name itself as the table behind a format's scan (`TableFunction::get_table_entry`). DELETE and
    UPDATE need it, and the POC works around it with a registry of its scans' bind data.
  - A WITH clause containing a COPY must be the top level of its statement.

## C API status

**Requires C API implementation:**
- routing a catalog's INSERT, UPDATE and DELETE to it;
- row identity for DELETE and UPDATE: the table, and `(file_path, pos)`;
- a commit step that can fail before the transaction is reported committed.

At DuckDB `e621ee2`, the commit this branch builds on, there is no C API catalog (`vcatalog`). On DuckDB `main`,
`vcatalog` has attach, schema, table, scan and transaction callbacks, but no INSERT, UPDATE or DELETE hooks. This work
is believed to be in progress elsewhere. Until it lands, the functions and the SQL composition are ready for it, but
no catalog can intercept DML through the C API. The context-state commit notification is no substitute: it runs after
the transaction has ended and can't fail.

What the C API already offers:
- column data collections;
- binding a collection to a statement (`duckdb_v2_statement_add_collection`);
- connections (`duckdb_v2_connection_create`, and `duckdb_v2_connection_create_in_transaction` for SQL inside a
  callback's transaction).

## Design: reading a transaction's own writes (proposed, not built)

**Goal: what Iceberg's own catalog supports on `main`.** Inside one transaction, a later statement sees the
transaction's earlier INSERTs and DELETEs. A DELETE or UPDATE can also remove rows the same transaction inserted.

**Why it doesn't work through the functions today.** The catalog scans `iceberg_scan('<metadata.json>')`, which only
knows the committed snapshot. And `iceberg_copy_to_delete_manifest` only finds data files of that snapshot.

**How Iceberg's own catalog does it.** Its scan reads the transaction's changes through a narrow interface on
`IcebergTransactionData`, which the manifest store consumes (`planning/scan_plan/iceberg_manifest_store.cpp`):
- `GetPendingManifests()`: each pending manifest's entries and metadata, plus a transaction-local *scan sequence
  number*, so that a delete only applies to data written before it;
- `HasPendingSnapshots()` and `GetExistingManifestList()`;
- `IsFileInvalidated()`: deletion vectors that a later delete in the transaction superseded.

**Proposal: feed the same interface from function arguments.**

1. **Every statement writes its manifests when it finishes, DELETE included.** A DELETE runs
   `iceberg_copy_to_delete_manifest` at statement end, not at COMMIT. The transaction's state becomes an ordered list
   of manifest rows, each tagged with the ordinal of the statement that wrote it.
2. **`iceberg_scan(metadata, pending := <manifest rows>)`.** A new named parameter carries the transaction's manifest
   rows as a constant `LIST(STRUCT)`. These are a few rows per statement, not data. Iceberg builds a pending-state
   object from them that implements the interface above:
   - entries come from the manifests (kept in memory if this connection wrote them, read back otherwise);
   - the scan sequence number is the base snapshot's next sequence number plus the ordinal.

   The catalog passes the rows when it binds the table's scan.
3. **`iceberg_copy_to_delete_manifest(TABLE, metadata, pending := ...)`** resolves its targets in the base snapshot
   **and** in the pending data manifests. On V3 it also merges a pending deletion vector of the same data file: the
   new vector includes its positions and replaces it.

   **Replacement works per deletion vector, not per manifest.** A delete manifest holds the entries of *all* data files
   of its partition spec. Suppose statement 1 deletes from files A and B, writing manifest M, and statement 2 extends
   A's vector. Dropping M would also drop B's deletes. So the function **rewrites every pending delete manifest that
   holds a superseded vector**: the new manifest keeps all its other entries unchanged and leaves out only the
   superseded vectors. Its output rows are:
   - the new delete manifests, with the new vectors and the carried-forward entries;
   - for each rewritten manifest, a `replaces` value naming the pending manifest it supersedes.

   The catalog swaps each replaced manifest for its replacement. The invariant: every data file keeps **exactly one
   live vector** across the transaction's pending manifests, and no other entry is lost.
4. **`iceberg_write_manifest_list` is unchanged.** It takes the final list of rows at COMMIT.
5. **Retries are unchanged.** Appends rebase with `written_against`; transactions with deletes don't rebase.

What changes in the contract:
- a statement ordinal on the manifest rows;
- a `pending` parameter on `iceberg_scan` and `iceberg_copy_to_delete_manifest`;
- a `replaces` column on delete manifest rows.

Tests it needs:
- INSERT, then SELECT, DELETE and UPDATE, in one transaction;
- a statement that extends one file's vector while another file in the same manifest keeps its own.

Replacing a *committed* vector stays open. It needs the same per-entry rewrite of a committed manifest, plus a retry
check that the manifest is still current.

Rough cost: medium. Most of it is implementing the pending-state interface from rows.

## Note: UPDATE on V3 tables (to revisit)

An UPDATE through the functions deletes the old rows and inserts new ones. The new rows get **new `_row_id`s**, which
breaks V3 row lineage: an updated row must keep its `_row_id`. Iceberg's own UPDATE carries the row id through the
COPY (`IcebergCopyVirtualColumns::WRITE_ROW_ID`). To fix it:
- the catalog's UPDATE must project `_row_id` from the scan;
- `iceberg_get_copy_options` must describe the written row-id column for UPDATE.

Until then, catalogs must refuse UPDATE on V3 tables, as the POC does.

## Questions for discussion

1. **The row schemas as a public contract.** Are these the right columns? How do we version them?
2. **Plain SQL.** A COPY CTE works at the top level of a statement. Is that enough for the C API write lifecycle, or
   does a catalog need COPY in nested positions?
3. **Reading a transaction's own writes.** Is the `pending` design the right shape, and where should the
   pending-state object live?
4. **Equality deletes and copy-on-write:** do they belong in these functions, or stay Iceberg-only?
5. **Pointer-swap catalogs.** `iceberg_prepare_metadata` covers them on top of the REST request. Do some catalogs need
   more in its result (for example Glue's version token)?

## How to review this branch

The branch history mixes the work with regular syncs from upstream `main` and `separate_catalogs_phase_2`. Read it in
this order:

1. `storage/metadata/iceberg_written_manifest.*`: the row contract and the shared manifest writer.
2. `function/copy/iceberg_manifest_functions.cpp`: `iceberg_copy_to_manifest` and `iceberg_write_manifest_list`,
   including `written_against`.
3. `function/copy/iceberg_copy_options_function.cpp`: `iceberg_get_copy_options`.
4. `function/copy/iceberg_delete_manifest_function.cpp` and `iceberg_delete_writer.cpp`: deletes.
5. `function/copy/iceberg_prepare_metadata_function.cpp`: pointer-swap publication.
6. `execution/operator/iceberg_insert.cpp` and the commit-side files: Iceberg's own INSERT on the shared path.
7. `catalog/iceberg_catalog_lookup.cpp`: other catalogs' tables.

The tests listed above show each function in use.
