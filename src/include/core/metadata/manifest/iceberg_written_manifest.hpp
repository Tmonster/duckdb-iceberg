//===----------------------------------------------------------------------===//
//                         DuckDB
//
// core/metadata/manifest/iceberg_written_manifest.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/types/data_chunk.hpp"

#include "core/metadata/manifest/iceberg_manifest_list.hpp"

namespace duckdb {
struct IcebergTableMetadata;

//! A manifest written before the snapshot that adds it. Its ADDED entries leave snapshot id, sequence numbers and
//! (V3) first row ids unset: they inherit them from the manifest list entry, which the snapshot writer creates
//! (IcebergSnapshotWriter::AddWrittenManifest). This is what iceberg_copy_to_manifest returns, one row per manifest,
//! and iceberg_write_manifest_list takes.
struct IcebergWrittenManifest {
public:
	string manifest_path;
	int64_t manifest_length = 0;
	int32_t partition_spec_id = 0;
	IcebergManifestContentType content = IcebergManifestContentType::DATA;
	int64_t added_files_count = 0;
	int64_t added_rows_count = 0;
	//! The size of the added files, for the snapshot summary
	int64_t added_files_size = 0;
	ManifestPartitions partitions;

public:
	//! Writes `entries` (ADDED data files) as a manifest of the table, in its metadata directory
	static IcebergWrittenManifest Write(ClientContext &context, const IcebergTableMetadata &metadata,
	                                    const vector<IcebergManifestEntry> &entries);

	//! The manifest as an entry of a manifest list of the snapshot with this sequence number
	IcebergManifest ToManifest(sequence_number_t sequence_number) const;

	//! The columns of the rows of iceberg_copy_to_manifest / iceberg_write_manifest_list
	static vector<LogicalType> Types();
	static vector<Identifier> Names();
	//! Appends the manifest as a row to the vectors of `chunk`; the caller sets the chunk's cardinality
	void Append(DataChunk &chunk) const;
	static IcebergWrittenManifest FromChunk(DataChunk &chunk, idx_t row);
};

} // namespace duckdb
