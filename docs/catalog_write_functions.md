# Writing Iceberg tables from other catalogs, with table functions

Branch: `use_catalog_functions_for_writes` · Status: proof of concept, for discussion

## TL;DR

Catalogs such as Glue, Gravitino, Unity or Lakekeeper hold Iceberg tables next to other formats. Today, to write those
Iceberg tables, a catalog extension has two options: attach Iceberg's own catalog as a hidden second catalog, or copy
Iceberg's write code. This branch adds a third option. **duckdb-iceberg exposes its write path as table functions.**
Another catalog composes them in SQL or plans them by name, then commits the result through its own API.

```
iceberg_get_copy_options(metadata)           how to COPY the data files of this table
iceberg_copy_to_manifest(TABLE, metadata)    COPY statistics       -> a written manifest (one row)
iceberg_copy_to_delete_manifest(TABLE, md)   (file_path, pos) rows -> delete files + their manifests
iceberg_write_manifest_list(TABLE, md)       manifest rows         -> manifest list + REST commit request
iceberg_prepare_metadata(base, request)      commit request        -> the next metadata.json (pointer-swap catalogs)
```

- **Only rows and a `metadata.json` path cross extension boundaries.** No C++ types, callbacks or hidden catalogs.
  The row schemas *are* the contract, which also makes the approach a candidate for the C API.
- **Iceberg's own INSERT goes through the same code.** It plans `iceberg_copy_to_manifest`, so there is one write
  path, not two.
- **Composable in plain SQL.** A COPY CTE with `RETURN_STATS` feeds `iceberg_copy_to_manifest`. Standalone SQL tests
  in this repo stage a snapshot this way, and publish it through a pointer swap.
- **Proven end to end** by a Gravitino catalog extension (separate repo):
  - INSERT, DELETE and UPDATE inside transactions;
  - commit retries on 409, for appends only;
  - Iceberg's own catalog reads the results.

## Why

The problems this addresses:

- **P1: one catalog, one transaction, one contract.** A hidden Iceberg catalog brings a second transaction and calls
  Iceberg REST endpoints instead of the catalog's own (Glue, Gravitino).
- **P2: auth.** The format extension shouldn't own every catalog's authentication.
- **P3: table functions are tied to `GetCatalogType() == "iceberg"`.** `iceberg_snapshots()` and the others should work
  on any catalog's Iceberg table.

Goals: catalogs reuse Iceberg's write logic and keep their own auth, endpoints and commit call. C++ API changes stay
minimal, because the C API is the long-term target.

## The functions

The staging functions take the table's `metadata.json`, or a qualified table name, as their last argument. A catalog
should pin the exact `metadata.json` and use the same one for every step of a change. A table name may resolve to a
newer version between the steps.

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
- **Output:** the manifest it wrote. These are the `IcebergWrittenManifest` columns:
  `manifest_path, manifest_length, partition_spec_id, content, added_files_count, added_rows_count, added_files_size,
  partitions`.

The manifest is written **before its snapshot exists**. Its ADDED entries leave the snapshot id, the sequence numbers
and (V3) the first row ids unset, and inherit them from the manifest list entry. This is why V2 and V3 work and
**V1 can't**: V1 entries must name their snapshot. V4 has no manifest list and isn't supported by the functions yet.

### `iceberg_copy_to_delete_manifest(TABLE, metadata)` → one row per manifest (`content = 1`)

- **Input:** `(file_path VARCHAR, pos BIGINT)`, the `filename` and `file_row_number` of the table's scan.
- **What it does:** writes V2 position delete files or V3 deletion vectors with Iceberg's own `IcebergDeleteWriter`.
  It then writes one delete manifest per partition spec.
- **Partitions:** it reads each data file's partition from the table's manifests, since a delete file must carry its
  data file's partition.
- **Threads:** it runs on **one thread**, whatever its input. All positions of a data file must reach the same call,
  because a V3 data file can have only one deletion vector. Parallel input once produced several vectors for one file
  and an unreadable snapshot. `catalog_write_functions_safety.test` covers this.
- **Not yet:** a V3 data file that **already has a deletion vector** is refused, because the new vector would have to
  replace the old one in its manifest.

### `iceberg_write_manifest_list(TABLE, metadata)` → one row

- **Input:** manifest rows, data and delete manifests together.
- **Output:** `snapshot_id, sequence_number, manifest_list, added_rows, commit_request`.
- **`written_against := '<metadata.json>'`** (optional): the version the manifests were written against, when the
  snapshot is built on a newer one (a retry). The function refuses a replaced table (another UUID), and a changed
  format version, current schema or default partition spec. Without the parameter, the `commit_request` asserts the
  UUID of whatever table the metadata belongs to. A catalog that rebases must pass it.

It keeps the current snapshot's manifests, adds the new ones and writes the manifest list:
- **Operation:** APPEND, DELETE or OVERWRITE, depending on whether there are data manifests, delete manifests or both.
- **V3 row ids:** start at the table's `next-row-id`.
- **`commit_request`:** a REST `CommitTableRequest` with `assert-table-uuid`, `assert-ref-snapshot-id`, `add-snapshot`
  and `set-snapshot-ref`.

The catalog decides what to do with it: POST it to an Iceberg REST service, or prepare the next `metadata.json` with
`iceberg_prepare_metadata` and swap a pointer (Glue `UpdateTable`).

### `iceberg_prepare_metadata(base_metadata, commit_request)` → one row

This is for catalogs that store a pointer to each table's current `metadata.json` instead of accepting REST commits.
It does what an Iceberg REST server does on a table commit, short of publishing. It reuses `IcebergClientCommit`,
which Iceberg's SQL catalog uses for its own commits:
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
catalog's: preparing against the base doesn't replace it. Glue and the other pointer-swap catalogs never implement
Iceberg metadata patching, row-id allocation, snapshot logs or serialization themselves.

## How a catalog uses them (Gravitino as the example)

**In plain SQL.** A COPY CTE with `RETURN_STATS` feeds `iceberg_copy_to_manifest`, and its rows feed
`iceberg_write_manifest_list`. One restriction: a WITH clause containing a COPY must be the top level of the statement
(a SELECT, or a `CREATE TABLE ... AS`). It can't be nested in a subquery or in `SET VARIABLE`.

```sql
WITH copied AS (
    COPY (<the rows, projected as iceberg_get_copy_options says>)
    TO '<data path>' (FORMAT parquet, FIELD_IDS {...}, <partitioning, sizes>, RETURN_STATS)
)
SELECT * FROM iceberg_copy_to_manifest((SELECT * FROM copied), '<pinned metadata.json>');
```

**In the Gravitino POC, the plans are still built in C++.** In `PlanInsert` the catalog receives a physical plan of
the rows to insert, not SQL, so it has no query to put in the COPY CTE. Planning INSERT, UPDATE and DELETE in SQL needs
the catalog write lifecycle of the C API (see "C API status" below). The shape of the plans:

```
INSERT                                   DELETE                         UPDATE
CATALOG SINK  (stores manifest rows)     CATALOG SINK (stores rows)     CATALOG SINK (stores manifest rows)
  iceberg_copy_to_manifest                 PROJECTION file_path, pos      iceberg_copy_to_manifest
    COPY TO parquet (RETURN_STATS)           <scan, filter>                 COPY TO parquet
      PROJECTION (partition values)                                           (records file_path, pos)
        <rows>                                                                  <scan, new values>
```

**Statements only store rows.** Each statement keeps its intermediate rows in memory in the catalog's transaction, as
a `ColumnDataCollection`: manifest rows for INSERT and UPDATE, and `(file_path, pos)` rows for DELETE and UPDATE.

**COMMIT publishes them.** The catalog opens an internal connection and binds the stored collections to the queries
as named relations. Each relation is a CTE over a borrowed reference to the collection, never copied or materialized.
A C API catalog does the same with `duckdb_v2_statement_add_collection`. The collection must stay alive and unchanged
until the query's result is gone.

```sql
-- 1. delete files of all deleted rows, against the version the statements read
SELECT * FROM iceberg_copy_to_delete_manifest((SELECT * FROM pending_deletes), '<pinned metadata.json>');
-- 2. one snapshot over all data and delete manifests of the transaction
SELECT commit_request, manifest_list
FROM iceberg_write_manifest_list((SELECT * FROM pending_manifests), '<pinned metadata.json>');
-- 3. the catalog publishes commit_request (POST, or iceberg_prepare_metadata + pointer swap)
```

**Commit outcomes.** The catalog must tell three outcomes apart:

| outcome | example | what the catalog does |
|---|---|---|
| confirmed success | 2xx | done |
| confirmed rejection | 4xx | 409 and only appends: reload the table and repeat step 2 with `written_against :=` the original version. The manifests stay, only the manifest list is written again, and a replaced or incompatible table fails the transaction. 409 with deletes or updates: fail the transaction, because its deletes point at data files of the old version. Anything else: fail |
| unknown | 5xx, timeout, lost response | fail **without** removing anything and without sending the commit again: the commit may have been applied |

Result: one snapshot per transaction, invisible to other connections until COMMIT, and nothing published on ROLLBACK.
Files a ROLLBACK leaves behind are left to maintenance (orphan file removal). The guarantee is per table: a transaction
that writes several tables doesn't publish them atomically unless the catalog supports multi-table commits. The POC
allows one Iceberg table per transaction.

## What changed inside duckdb-iceberg

The change is about 1,400 added lines in 28 files, most of them new files.

| area | files | what |
|---|---|---|
| **New functions** | `function/copy/iceberg_manifest_functions.cpp`, `iceberg_delete_manifest_function.cpp`, `iceberg_copy_options_function.cpp`, `iceberg_prepare_metadata_function.cpp`, `function/iceberg_scalar_functions.cpp` | the five functions and `iceberg_timestamp_ns_floor` |
| **One manifest-writing core** | `storage/metadata/iceberg_written_manifest.{hpp,cpp}` | `IcebergManifestWrites` writes every manifest and manifest list, for Iceberg's own commits and for the functions. `IcebergWrittenManifest` is the row contract |
| **Iceberg's own INSERT** | `execution/operator/iceberg_insert.{hpp,cpp}` | V2/V3 INSERTs plan `iceberg_copy_to_manifest`. The sink takes its rows, and the commit only writes the manifest list |
| **Commit side** | `catalog/transaction/iceberg_add_snapshot.*`, `iceberg_transaction_data.*`, `storage/metadata/iceberg_pending_manifest.hpp`, `iceberg_snapshot_writer.*` | a pending manifest can carry the manifest its statement already wrote. The commit adds it to the list, or writes the entries again if a later statement deleted files |
| **Deletes** | `execution/operator/copy/iceberg_delete_writer.*` | `MaterializeForPartition`: Iceberg's delete writer, given the partition instead of a scan |
| **Other catalogs' tables (P3)** | `catalog/iceberg_catalog_lookup.cpp` | a table of another catalog resolves through its own `iceberg_scan`, so `iceberg_snapshots('glue.db.t')` etc. work |

Three details worth knowing:
- **The INSERT reads no manifests.** When Iceberg's own plan calls `iceberg_copy_to_manifest`, the function keeps the
  entries it wrote for the query (`KeepEntries`). The transaction needs those entries for reads of its own writes and
  for later deletes. Without this, the INSERT would read back the manifest it just wrote, which
  `test_merge_append_no_manifest_reads` forbids.
- **Threads.** `iceberg_copy_to_manifest` may run on several threads, and then writes one manifest per thread, which
  is fine. `iceberg_write_manifest_list` and `iceberg_copy_to_delete_manifest` limit their pipeline to one thread
  (`MaxThreads() == 1`), because each must see all of its input.
- **V4 is unchanged.** Its tables keep the old path.

## Testing

Tests of the functions in this repo:

| test | covers |
|---|---|
| `catalog_agnostic/functions/iceberg_get_copy_options.test` | the copy options of plain, partitioned and transformed tables |
| `catalog_agnostic/functions/iceberg_manifest_functions_sql.test` | plain SQL: COPY CTE → `iceberg_copy_to_manifest` → `iceberg_write_manifest_list`. Covers several data files, a partitioned table, empty input, and that staging publishes no snapshot |
| `catalog_specifc/sql/prepare_metadata.test` | `iceberg_prepare_metadata`: the new metadata is readable, the table is unchanged until the pointer swap, the publication goes through the SQL catalog's pointer, and stale or foreign requests are rejected |
| `catalog_specifc/sql/catalog_write_functions_safety.test` | one deletion vector for a 600,000-row V3 data file whose positions are read by several threads; `written_against` allows a rebase onto a newer version and refuses one onto a schema change or a replaced table |

The Gravitino extension's `dml.test` also tests `iceberg_copy_to_delete_manifest`, and covers:
- a DELETE spanning several chunks of stored rows;
- a DELETE that isn't rebased onto a concurrent commit;
- a commit of unknown outcome that keeps its files;
- rejection of reads, DELETE and UPDATE after a write in the same transaction;
- rejection of UPDATE on V3 tables. The results of the suites are in the latest status report, not here, so they
don't go stale.

## Limitations

- **V1 and V4:** neither works with the functions.
- **V3 DELETE:** refused for data files that already have a deletion vector.
- **V3 UPDATE through the functions:** the updated rows would get new `_row_id`s, so the Gravitino POC refuses it.
- **Sort orders:** reported by `iceberg_get_copy_options`, but the Gravitino POC refuses sorted tables.
- **Retries:** an append is rebased only onto the same table with the same format version, schema and partition spec
  (`written_against`). A transaction with deletes or updates isn't rebased: it fails. Rebasing it needs a check that
  the data files it deletes from are unchanged.
- **Reading a transaction's own writes:** not supported through the functions yet (design below). The Gravitino POC
  rejects a scan, DELETE or UPDATE of a table the transaction already wrote.
- **Contracts:** the row schemas aren't versioned yet. Rows of `COPY ... RETURN_STATS` are interpreted using DuckDB's
  current result layout, which is not a stable API.
- **Core gaps found on the way:**
  - A catalog can't name itself as the table behind a format's scan (`TableFunction::get_table_entry`). DELETE and
    UPDATE need it, and the POC works around it.
  - A WITH clause containing a COPY must be the top level of its statement.

## C API status

**Requires C API implementation:** routing a catalog's INSERT, UPDATE and DELETE to it, row identity for DELETE and
UPDATE (the table and `(file_path, pos)`), and a commit step that can fail before the transaction is reported
committed.
- At DuckDB `e621ee2`, the commit this branch builds on, there is no C API catalog (`vcatalog`).
- On DuckDB `main`, `vcatalog` has attach, schema, table, scan and transaction callbacks, but no INSERT, UPDATE or
  DELETE hooks.

This work is believed to be in progress elsewhere. Until it lands, the functions and the SQL composition above are
ready for it, but no catalog can intercept DML through the C API. The context-state commit notification is no
substitute: it runs after the transaction has ended and can't fail.

What the C API already offers for this:
- C API column data collections;
- binding a collection to a statement (`duckdb_v2_statement_add_collection`);
- connections (`duckdb_v2_connection_create`, and `duckdb_v2_connection_create_in_transaction` for SQL inside a
  callback's transaction).

## Design: reading a transaction's own writes (proposed, not built)

**Goal: what Iceberg's own catalog supports on `main`.** Inside one transaction, a later statement sees the
transaction's earlier INSERTs and DELETEs. A DELETE or UPDATE can also remove rows the same transaction inserted.

**Today, through the functions, it doesn't work.** The catalog scans `iceberg_scan('<metadata.json>')`, which only
knows the committed snapshot:
- a SELECT after an INSERT misses the new rows;
- a DELETE after an INSERT misses rows, and `iceberg_copy_to_delete_manifest` would reject the new data files as "not
  a data file of the table's current snapshot".

Until this design lands, the catalog must reject a scan or DML of a table the transaction has already written. The
Gravitino POC does: its table entry checks the transaction when it binds the scan.

**How Iceberg's own catalog does it.** Its scan reads the transaction's changes through a narrow interface on
`IcebergTransactionData`, which the manifest store consumes (`planning/scan_plan/iceberg_manifest_store.cpp`):
- `GetPendingManifests()`: each pending manifest's entries and metadata, plus a transaction-local *scan sequence
  number*, so that a delete only applies to data written before it;
- `HasPendingSnapshots()` and `GetExistingManifestList()`;
- `IsFileInvalidated()`: deletion vectors that a later delete in the transaction superseded.

**Proposal: feed the same interface from function arguments.**

1. **Every statement writes its manifests when it finishes, DELETE included.** A DELETE runs
   `iceberg_copy_to_delete_manifest` at statement end instead of at COMMIT. The transaction's state is then just an
   ordered list of manifest rows, each tagged with the ordinal of the statement that wrote it.
2. **`iceberg_scan(metadata, pending := <manifest rows>)`.** A new named parameter carries the transaction's manifest
   rows as a constant `LIST(STRUCT)`. These are a few rows per statement, not data. Iceberg builds a pending-state
   object from them that implements the interface above:
   - entries come from the manifests (kept in memory if this connection wrote them, read back otherwise);
   - the scan sequence number is the base snapshot's next sequence number plus the ordinal.

   The scan then needs no other change. The catalog passes the rows when it binds the table's scan
   (`GetScanFunction`).
3. **`iceberg_copy_to_delete_manifest(TABLE, metadata, pending := ...)`** resolves its targets in the base snapshot
   **and** in the pending data manifests. On V3 it also merges a pending deletion vector for the same data file: the
   new vector includes its positions and replaces it.

   **Replacement works per deletion vector, not per manifest.** A delete manifest holds the entries of *all* data files
   of its partition spec. Suppose statement 1 deletes from files A and B, writing manifest M, and statement 2 extends
   A's vector. Dropping M would also drop B's deletes. So the function **rewrites every pending delete manifest that
   holds a superseded vector**: the new manifest keeps all its other entries unchanged and leaves out only the
   superseded vectors. Its output rows are:
   - the new delete manifests, with the new vectors and the carried-forward entries;
   - for each rewritten manifest, a `replaces` value naming the pending manifest it supersedes.

   The catalog swaps each replaced manifest for its replacement. The invariant: every data file keeps **exactly one
   live vector** across the transaction's pending manifests, and no other entry is lost. Tests must cover a statement
   that extends one file's vector while another file in the same manifest keeps its own.

   Replacing a *committed* vector remains the open item below. It needs the same per-entry rewrite of a committed
   manifest, plus a check on retry that the manifest is still current.
4. **`iceberg_write_manifest_list` is unchanged.** It takes the final list of rows at COMMIT.
5. **Retries are unchanged.** Appends may be rebased; transactions with deletes are not.

What changes in the contract:
- a statement ordinal on the manifest rows;
- a `pending` parameter on two functions;
- a `replaces` column on delete manifest rows, naming a superseded pending manifest whose other entries the
  replacement carries forward.

Rough cost: medium. Most of it is implementing the pending-state interface from rows, plus tests for INSERT followed
by SELECT, DELETE and UPDATE in one transaction.

## Note: UPDATE on V3 tables (to revisit)

An UPDATE through the functions deletes the old rows and inserts new ones. The new rows get **new `_row_id`s**, which
breaks V3 row lineage: an updated row must keep its `_row_id`. Iceberg's own UPDATE carries the row id through the
COPY (`IcebergCopyVirtualColumns::WRITE_ROW_ID`).

To fix it, a catalog's UPDATE must project `_row_id` from the scan, and `iceberg_get_copy_options` must describe the
written row-id column for UPDATE. Until then, the catalog must refuse UPDATE on V3 tables. The Gravitino POC does: it
recognizes a V3 table by the `_row_id` virtual column of its `iceberg_scan`.

## Questions for discussion

1. **The row schemas as a public contract.** Are these the right columns? How do we version them?
2. **Plain SQL.** A COPY CTE works at the top level of a statement. Is that enough for the C API write lifecycle, or
   does a catalog need COPY in nested positions?
3. **Replacing V3 deletion vectors.** This needs a "replaces manifest" column in the manifest rows. Do we add it, or
   keep it out of the functions?
4. **Equality deletes and copy-on-write:** do they belong in these functions, or stay Iceberg-only?
5. **The commit format:** `iceberg_prepare_metadata` covers pointer-swap catalogs on top of the REST request. Is a
   REST request the right common format, or do some catalogs need more (for example Glue's version token in the
   result)?

## How to review this branch

The branch history mixes the work with regular syncs from upstream `main` and `separate_catalogs_phase_2`. Read it in
this order:

1. `storage/metadata/iceberg_written_manifest.*`: the row contract and the shared manifest writer.
2. `function/copy/iceberg_manifest_functions.cpp`: `iceberg_copy_to_manifest` and `iceberg_write_manifest_list`.
3. `function/copy/iceberg_copy_options_function.cpp`: `iceberg_get_copy_options`.
4. `function/copy/iceberg_delete_manifest_function.cpp` and `iceberg_delete_writer.cpp`: deletes.
5. `function/copy/iceberg_prepare_metadata_function.cpp`: pointer-swap publication.
6. `execution/operator/iceberg_insert.cpp` and the commit-side files: Iceberg's own INSERT on the shared path.
7. `catalog/iceberg_catalog_lookup.cpp`: other catalogs' tables.

The tests in "Testing" show each function in use.
