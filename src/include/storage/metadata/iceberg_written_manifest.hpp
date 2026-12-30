//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/metadata/iceberg_written_manifest.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/types/data_chunk.hpp"

#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "storage/metadata/iceberg_loaded_manifest.hpp"

namespace duckdb {
struct IcebergTableMetadata;

//! Every Iceberg manifest and manifest list is written through these: the snapshot writer of Iceberg's own commits
//! and the table functions iceberg_copy_to_manifest / iceberg_write_manifest_list, which other catalogs use
struct IcebergManifestWrites {
	//! A new manifest's path, in the table's metadata directory
	static string NewManifestPath(ClientContext &context, const IcebergTableMetadata &metadata);
	//! Writes `entries` as the manifest at `path`; returns its length
	static int64_t WriteManifest(ClientContext &context, const IcebergTableMetadata &metadata,
	                             const IcebergManifestMetadata &manifest_metadata,
	                             const vector<IcebergManifestEntry> &entries, const string &path);
	static void WriteManifestList(ClientContext &context, const IcebergTableMetadata &metadata,
	                              const IcebergLoadedManifestList &manifest_list);
};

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
	//! Writes `entries` (ADDED files of `content`) as a manifest of the partition spec `partition_spec_id`: delete
	//! files go into a manifest of the spec of the data files they delete from
	static IcebergWrittenManifest Write(ClientContext &context, const IcebergTableMetadata &metadata,
	                                    const vector<IcebergManifestEntry> &entries, IcebergManifestContentType content,
	                                    optional<int32_t> partition_spec_id);

	//! The manifest as an entry of a manifest list of the snapshot with this sequence number
	IcebergManifest ToManifest(sequence_number_t sequence_number) const;
	//! The manifest's entries: the ones this query kept when it wrote the manifest (KeepEntries), or else read back
	//! from its file. Their inherited fields (snapshot id, sequence numbers, V3 first row ids) are unset, as in the
	//! entries it was written from
	vector<IcebergManifestEntry> ReadEntries(ClientContext &context, const IcebergTableMetadata &metadata) const;
	//! Keeps the entries of the manifest at `path` until ReadEntries takes them or the query ends: Iceberg's own
	//! INSERT plans iceberg_copy_to_manifest and needs the entries, without reading the manifest it just wrote
	static void KeepEntries(ClientContext &context, const string &path, vector<IcebergManifestEntry> entries);

	//! The columns of the rows of iceberg_copy_to_manifest / iceberg_write_manifest_list
	static vector<LogicalType> Types();
	static vector<Identifier> Names();
	//! Appends the manifest as a row to the vectors of `chunk`; the caller sets the chunk's cardinality
	void Append(DataChunk &chunk) const;
	static IcebergWrittenManifest FromChunk(DataChunk &chunk, idx_t row);
};

} // namespace duckdb
