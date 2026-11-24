//===----------------------------------------------------------------------===//
//                         DuckDB
//
// execution/operator/iceberg_external_table.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/mutex.hpp"
#include "duckdb/execution/physical_operator.hpp"

#include "core/metadata/manifest/iceberg_manifest.hpp"

namespace duckdb {
struct IcebergTableMetadata;
class LogicalInsert;
class PhysicalPlanGenerator;

//! A commit of an IcebergExternalTable: the new snapshot's manifests and manifest list are written, publishing it is
//! the catalog's part. A catalog speaking the Iceberg REST protocol sends commit_request (CommitTableRequest JSON) to
//! its tables/{table} endpoint; a catalog that keeps a pointer to the current metadata.json (Glue, a Hive Metastore)
//! swaps it from previous_metadata_location to metadata_location.
struct IcebergExternalCommit {
	string previous_metadata_location;
	//! The new metadata.json, when Stage was asked to write it
	string metadata_location;
	string commit_request;
	//! The metadata files the commit wrote, for the catalog to remove if publishing definitely failed
	vector<string> written_files;
};

//! An Iceberg table of a catalog other than Iceberg's own, e.g. one that holds tables of several formats (Gravitino,
//! Glue): the catalog loads the table and publishes its commits, this writes the table's files. Holds the changes of
//! one transaction: the INSERTs planned with PlanInsert add their data files, Stage writes them as one snapshot.
class IcebergExternalTable {
public:
	IcebergExternalTable(ClientContext &context, string metadata_location);

	const IcebergTableMetadata &GetMetadata() const;
	const string &GetMetadataLocation() const {
		return metadata_location;
	}

	//! Plans INSERT INTO the table: the rows of `plan` are written as data files of the table's current schema and
	//! partition spec; they become part of the table at Stage. The operator returns the number of inserted rows
	PhysicalOperator &PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
	                             optional_ptr<PhysicalOperator> plan);

	bool HasChanges();
	//! Writes the snapshot appending the inserted files, and returns its commit. The table is identified by
	//! namespace_items and table_name in the commit request; with write_metadata_file the new metadata.json is
	//! written too
	IcebergExternalCommit Stage(ClientContext &context, const vector<string> &namespace_items,
	                            const string &table_name, bool write_metadata_file);

	//! Adds the data files a copy wrote (one row per file, WRITTEN_FILE_STATISTICS)
	void AddWrittenFiles(ClientContext &context, vector<IcebergManifestEntry> files);
	//! The data files written by the INSERTs of this transaction
	vector<string> GetWrittenDataFiles();

private:
	string metadata_location;
	shared_ptr<const IcebergTableMetadata> metadata;
	mutex lock;
	vector<IcebergManifestEntry> appended_files;
};

} // namespace duckdb
