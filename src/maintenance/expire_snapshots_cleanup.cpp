#include "storage/metadata/iceberg_loaded_manifest.hpp"
#include "storage/metadata/avro/iceberg_manifest_list_reader.hpp"
#include "maintenance/expire_snapshots_cleanup.hpp"

#include "duckdb/common/helper.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/main/client_context.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "core/metadata/snapshot/iceberg_snapshot.hpp"
#include "planning/metadata_io/avro/avro_scan.hpp"
#include "planning/metadata_io/manifest/iceberg_manifest_reader.hpp"
#include "storage/metadata/iceberg_snapshot_selection.hpp"
#include "storage/metadata/avro/iceberg_avro_manifest_reader.hpp"
#include "storage/metadata/parquet/parquet_manifest_reader.hpp"
#include "common/iceberg_location.hpp"
#include "iceberg_options.hpp"

#include <algorithm>

namespace duckdb {

namespace {

//! Only file paths are read, so a snapshot without a schema-id reads with the current schema.
IcebergSnapshotScanInfo ScanInfoFor(const IcebergTableMetadata &metadata, const IcebergSnapshot &snapshot) {
	IcebergSnapshotScanInfo snapshot_info;
	snapshot_info.snapshot = &snapshot;
	snapshot_info.schema_id = snapshot.HasSchemaId() ? snapshot.GetSchemaId() : metadata.GetCurrentSchemaId();
	return snapshot_info;
}

void ReadManifestList(ClientContext &context, const IcebergTableMetadata &metadata, const IcebergSnapshot &snapshot,
                      vector<IcebergManifestListEntry> &result) {
	manifest_list::LoadManifestFiles(ScanInfoFor(metadata, snapshot), metadata, context, result);
}

//! The file paths of the manifest's live entries (ADDED and EXISTING). DELETED entries are tombstones of
//! files that other manifests may still list.
void ReadLivePaths(ClientContext &context, const IcebergTableMetadata &metadata, const IcebergSnapshot &snapshot,
                   const IcebergManifestListEntry &manifest, unordered_set<string> &paths) {
	vector<IcebergManifestListEntry> manifest_files;
	manifest_files.push_back(manifest);
	manifest_files[0].ResetManifestEntries();
	IcebergOptions options;
	auto &fs = FileSystem::GetFileSystem(context);
	auto snapshot_info = ScanInfoFor(metadata, snapshot);
	auto scan = AvroScan::ScanManifest(snapshot_info, manifest_files, options, fs, "", metadata, context);
	auto reader = make_uniq<manifest_file::ManifestReader>(*scan);
	while (!reader->Finished()) {
		reader->Read();
	}
	scan->Complete();
	for (auto &entry : manifest_files[0].GetManifestEntries()) {
		if (entry.status != IcebergManifestEntryStatusType::DELETED) {
			paths.insert(entry.data_file.file_path);
		}
	}
}

//! A location in v4 metadata: relative to the table location, unless it has a URI scheme or is an absolute local path
//! (as DuckDB writes the metadata-log and statistics entries)
string ResolveV4Location(const string &table_location, const string &location) {
	if (StringUtil::StartsWith(location, "/")) {
		return location;
	}
	return IcebergLocation::ResolveTableRelativeLocation(table_location, location);
}

//! The files a tracked data file of a v4 manifest references: the data file, its deletion vector and its column files
void AddTrackedDataFilePaths(const string &table_location, const IcebergTrackedDataFile &file,
                             unordered_set<string> &paths) {
	paths.insert(ResolveV4Location(table_location, file.location));
	if (file.deletion_vector) {
		paths.insert(ResolveV4Location(table_location, file.deletion_vector->location));
	}
	if (file.column_files) {
		for (auto &column_file : *file.column_files) {
			paths.insert(ResolveV4Location(table_location, column_file.location));
		}
	}
}

//! The live entries of an Avro data or delete manifest that a v4 root references. The root's mask of the manifest is
//! not applied: a masked entry was live in an earlier snapshot, whose root may not mask it.
void ReadRootAvroManifestPaths(ClientContext &context, const IcebergTableMetadata &metadata,
                               const IcebergSnapshot &snapshot, shared_ptr<const IcebergManifestRef> ref,
                               IcebergManifestContentType content, unordered_set<string> &paths) {
	auto manifest = IcebergManifestFile::FromRootReference(metadata.GetLocation(), metadata, std::move(ref), content);
	auto read = manifest_file::ReadManifest(manifest, metadata, ScanInfoFor(metadata, snapshot), context);
	for (auto &entry : read.GetManifestEntries()) {
		if (entry.status != IcebergManifestEntryStatusType::DELETED) {
			paths.insert(entry.data_file.file_path);
		}
	}
}

//! The files a v4 snapshot reaches through its root manifest (Parquet): the root, the live data files and deletion
//! vectors it tracks directly, and the live manifests it references (Parquet leaf manifests, or Avro data and delete
//! manifests carried forward from an earlier format version) with their live entries. Manifests already in
//! 'manifest_paths' were read for another snapshot; manifests are immutable, so they are read once.
void ReadRootPaths(ClientContext &context, const IcebergTableMetadata &metadata, const IcebergSnapshot &snapshot,
                   unordered_set<string> &manifest_paths, unordered_set<string> &paths) {
	auto &table_location = metadata.GetLocation();
	auto root_file = ParquetManifestReader::ResolveRootFile(table_location, *snapshot.root_manifest, {});
	paths.insert(root_file.path);
	auto root = make_shared_ptr<IcebergRootManifest>(ParquetManifestReader::ReadRoot(context, root_file));
	for (auto &tracked : root->entries) {
		if (auto data_file = std::get_if<IcebergTrackedDataFile>(&tracked)) {
			if (data_file->tracking.IsLive()) {
				AddTrackedDataFilePaths(table_location, *data_file, paths);
			}
			continue;
		}
		if (auto delete_manifest = std::get_if<IcebergDeleteManifestRef>(&tracked)) {
			auto path = ResolveV4Location(table_location, delete_manifest->location);
			if (!delete_manifest->tracking.IsLive() || !manifest_paths.insert(path).second) {
				continue;
			}
			paths.insert(path);
			ReadRootAvroManifestPaths(context, metadata, snapshot,
			                          shared_ptr<const IcebergManifestRef>(root, delete_manifest),
			                          IcebergManifestContentType::DELETE, paths);
			continue;
		}
		auto &data_manifest = std::get<IcebergDataManifestRef>(tracked);
		auto path = ResolveV4Location(table_location, data_manifest.location);
		if (!data_manifest.tracking.IsLive() || !manifest_paths.insert(path).second) {
			continue;
		}
		paths.insert(path);
		auto leaf = std::get_if<IcebergLeafManifestRef>(&data_manifest.target);
		if (!leaf) {
			ReadRootAvroManifestPaths(context, metadata, snapshot,
			                          shared_ptr<const IcebergManifestRef>(root, &data_manifest),
			                          IcebergManifestContentType::DATA, paths);
			continue;
		}
		if (leaf->column_files) {
			for (auto &column_file : *leaf->column_files) {
				paths.insert(ResolveV4Location(table_location, column_file.location));
			}
		}
		if (data_manifest.key_metadata) {
			throw NotImplementedException("Reading encrypted V4 leaf manifest '%s' is not supported",
			                              data_manifest.location);
		}
		auto leaf_file = ParquetManifestReader::ResolveFile(table_location, data_manifest.location,
		                                                    data_manifest.file_size_in_bytes, {});
		// As for Avro manifests, the root's mask of the leaf is not applied
		for (auto &entry : ParquetManifestReader::ReadLeaf(context, leaf_file).entries) {
			if (entry.tracking.IsLive()) {
				AddTrackedDataFilePaths(table_location, entry, paths);
			}
		}
	}
}

vector<string> Sorted(const unordered_set<string> &paths) {
	vector<string> result(paths.begin(), paths.end());
	std::sort(result.begin(), result.end());
	return result;
}

} // namespace

ExpiredSnapshotFiles PlanExpiredSnapshotFiles(ClientContext &context, const IcebergTableMetadata &before,
                                              const vector<IcebergSnapshot> &expired_snapshots,
                                              const IcebergTableMetadata &after) {
	before.RequireWritableVersion();
	after.RequireWritableVersion();
	ExpiredSnapshotFiles result;
	unordered_set<int64_t> expired_ids;
	unordered_set<string> manifest_lists;
	//! Manifests of the expired snapshots, with the snapshot they were read from (for the schema)
	vector<pair<IcebergManifestListEntry, reference<const IcebergSnapshot>>> candidates;
	for (auto &snapshot : expired_snapshots) {
		if (after.snapshots.count(snapshot.snapshot_id)) {
			//! The catalog kept it; nothing of it may go.
			continue;
		}
		expired_ids.insert(snapshot.snapshot_id);
		if (!snapshot.manifest_list.empty()) {
			manifest_lists.insert(snapshot.manifest_list);
		}
		vector<IcebergManifestListEntry> manifests;
		ReadManifestList(context, before, snapshot, manifests);
		for (auto &manifest : manifests) {
			candidates.emplace_back(std::move(manifest), snapshot);
		}
	}
	if (expired_ids.empty()) {
		return result;
	}

	//! Everything a retained snapshot still lists stays, whichever snapshot added it.
	unordered_set<string> current_manifest_paths;
	vector<pair<IcebergManifestListEntry, reference<const IcebergSnapshot>>> current_manifests;
	for (auto &entry : after.snapshots) {
		vector<IcebergManifestListEntry> manifests;
		ReadManifestList(context, after, entry.second, manifests);
		for (auto &manifest : manifests) {
			if (current_manifest_paths.insert(manifest.GetFile().manifest_path).second) {
				current_manifests.emplace_back(std::move(manifest), entry.second);
			}
		}
	}

	unordered_set<string> manifests_to_delete;
	unordered_set<string> data_files;
	for (auto &candidate : candidates) {
		auto &path = candidate.first.GetFile().manifest_path;
		if (current_manifest_paths.count(path) || !manifests_to_delete.insert(path).second) {
			continue;
		}
		ReadLivePaths(context, before, candidate.second.get(), candidate.first, data_files);
	}
	if (!data_files.empty()) {
		unordered_set<string> live_paths;
		for (auto &manifest : current_manifests) {
			ReadLivePaths(context, after, manifest.second.get(), manifest.first, live_paths);
		}
		for (auto &path : live_paths) {
			data_files.erase(path);
		}
	}

	unordered_set<string> statistics_files;
	unordered_set<string> retained_statistics;
	for (auto &entry : after.statistics) {
		retained_statistics.insert(entry.path);
	}
	for (auto &entry : after.partition_statistics) {
		retained_statistics.insert(entry.path);
	}
	for (auto &entry : before.statistics) {
		if (expired_ids.count(entry.snapshot_id) && !retained_statistics.count(entry.path)) {
			statistics_files.insert(entry.path);
		}
	}
	for (auto &entry : before.partition_statistics) {
		if (expired_ids.count(entry.snapshot_id) && !retained_statistics.count(entry.path)) {
			statistics_files.insert(entry.path);
		}
	}

	result.data_files = Sorted(data_files);
	result.manifests = Sorted(manifests_to_delete);
	result.manifest_lists = Sorted(manifest_lists);
	result.statistics_files = Sorted(statistics_files);
	return result;
}

vector<string> PlanTableFiles(ClientContext &context, const IcebergTableMetadata &metadata,
                              const string &metadata_location) {
	unordered_set<string> paths;
	// V4 metadata can reference its files relative to the table location
	const bool relative_locations = metadata.iceberg_version >= 4;
	auto resolve = [&](const string &location) {
		return relative_locations ? ResolveV4Location(metadata.GetLocation(), location) : location;
	};
	if (!metadata_location.empty()) {
		paths.insert(metadata_location);
	}
	for (auto &entry : metadata.metadata_log) {
		paths.insert(resolve(entry.metadata_file));
	}
	unordered_set<string> manifest_paths;
	for (auto &entry : metadata.snapshots) {
		auto &snapshot = entry.second;
		if (snapshot.root_manifest) {
			ReadRootPaths(context, metadata, snapshot, manifest_paths, paths);
			continue;
		}
		if (!snapshot.manifest_list.empty()) {
			paths.insert(snapshot.manifest_list);
		} else if (snapshot.manifests.empty()) {
			// A v1 snapshot without manifests has no files
			continue;
		}
		// A v1 snapshot can list its manifests inline rather than in a manifest list
		vector<IcebergManifestListEntry> manifests;
		ReadManifestList(context, metadata, snapshot, manifests);
		for (auto &manifest : manifests) {
			auto &manifest_path = manifest.GetFile().manifest_path;
			if (!manifest_paths.insert(manifest_path).second) {
				continue;
			}
			paths.insert(manifest_path);
			ReadLivePaths(context, metadata, snapshot, manifest, paths);
		}
	}
	for (auto &entry : metadata.statistics) {
		paths.insert(resolve(entry.path));
	}
	for (auto &entry : metadata.partition_statistics) {
		paths.insert(resolve(entry.path));
	}
	return Sorted(paths);
}

} // namespace duckdb
