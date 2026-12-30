#include "storage/metadata/iceberg_written_manifest.hpp"
#include "storage/metadata/iceberg_table_metadata_io.hpp"

#include "duckdb/common/file_system.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/database.hpp"

#include "common/iceberg_utils.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "storage/metadata/avro/iceberg_avro_manifest_writer.hpp"
#include "core/metadata/manifest/iceberg_manifest.hpp"
#include "core/metadata/snapshot/iceberg_snapshot.hpp"
#include "storage/metadata/avro/iceberg_avro_manifest_reader.hpp"
#include "storage/metadata/iceberg_snapshot_selection.hpp"

namespace duckdb {

namespace {

LogicalType FieldSummaryType() {
	child_list_t<LogicalType> children;
	children.emplace_back("contains_null", LogicalType::BOOLEAN);
	children.emplace_back("contains_nan", LogicalType::BOOLEAN);
	children.emplace_back("lower_bound", LogicalType::BLOB);
	children.emplace_back("upper_bound", LogicalType::BLOB);
	return LogicalType::STRUCT(std::move(children));
}

Value PartitionsToValue(const ManifestPartitions &partitions) {
	auto summary_type = FieldSummaryType();
	if (!partitions.has_partitions) {
		return Value(LogicalType::LIST(summary_type));
	}
	vector<Value> summaries;
	for (auto &summary : partitions.field_summary) {
		child_list_t<Value> fields;
		fields.emplace_back("contains_null", Value::BOOLEAN(summary.contains_null));
		fields.emplace_back("contains_nan",
		                    summary.contains_nan ? Value::BOOLEAN(*summary.contains_nan) : Value(LogicalType::BOOLEAN));
		fields.emplace_back("lower_bound", summary.lower_bound.DefaultCastAs(LogicalType::BLOB));
		fields.emplace_back("upper_bound", summary.upper_bound.DefaultCastAs(LogicalType::BLOB));
		summaries.push_back(Value::STRUCT(std::move(fields)));
	}
	return Value::LIST(summary_type, std::move(summaries));
}

ManifestPartitions PartitionsFromValue(const Value &value) {
	ManifestPartitions result;
	if (value.IsNull()) {
		return result;
	}
	result.has_partitions = true;
	for (auto &summary_value : ListValue::GetChildren(value)) {
		auto &fields = StructValue::GetChildren(summary_value);
		FieldSummary summary;
		summary.contains_null = !fields[0].IsNull() && fields[0].GetValue<bool>();
		if (fields[1].IsNull()) {
			summary.contains_nan.reset();
		} else {
			summary.contains_nan = fields[1].GetValue<bool>();
		}
		summary.lower_bound = fields[2];
		summary.upper_bound = fields[3];
		result.field_summary.push_back(std::move(summary));
	}
	return result;
}

//! V4 writes its metadata files as Parquet, earlier versions as Avro
const char *MetadataCopyFormat(const IcebergTableMetadata &metadata) {
	return metadata.iceberg_version >= 4 ? "parquet" : "avro";
}

} // namespace

string IcebergManifestWrites::NewManifestPath(ClientContext &context, const IcebergTableMetadata &metadata) {
	auto &fs = FileSystem::GetFileSystem(context);
	return fs.JoinPath(IcebergTableMetadataIO::GetMetadataPath(metadata, fs),
	                   UUID::ToString(UUID::GenerateRandomUUID()) + "-m0.avro");
}

int64_t IcebergManifestWrites::WriteManifest(ClientContext &context, const IcebergTableMetadata &metadata,
                                             const IcebergManifestMetadata &manifest_metadata,
                                             const vector<IcebergManifestEntry> &entries, const string &path) {
	auto &copy = IcebergUtils::GetCopyFunction(context, MetadataCopyFormat(metadata)).function;
	return NumericCast<int64_t>(manifest_file::WriteToFile(metadata, manifest_metadata, entries, path, copy,
	                                                       DatabaseInstance::GetDatabase(context), context));
}

void IcebergManifestWrites::WriteManifestList(ClientContext &context, const IcebergTableMetadata &metadata,
                                              const IcebergLoadedManifestList &manifest_list) {
	auto &copy = IcebergUtils::GetCopyFunction(context, MetadataCopyFormat(metadata)).function;
	manifest_list::WriteToFile(metadata, manifest_list, copy, DatabaseInstance::GetDatabase(context), context);
}

IcebergWrittenManifest IcebergWrittenManifest::Write(ClientContext &context, const IcebergTableMetadata &metadata,
                                                     const vector<IcebergManifestEntry> &entries) {
	return Write(context, metadata, entries, IcebergManifestContentType::DATA, optional<int32_t>());
}

IcebergWrittenManifest IcebergWrittenManifest::Write(ClientContext &context, const IcebergTableMetadata &metadata,
                                                     const vector<IcebergManifestEntry> &entries,
                                                     IcebergManifestContentType content,
                                                     optional<int32_t> partition_spec_id) {
	if (entries.empty()) {
		throw InternalException("Cannot write an empty Iceberg manifest");
	}
	if (metadata.iceberg_version < 2 || metadata.iceberg_version > 3) {
		// V1 manifest entries must name their snapshot: they can't be written before it. V4 snapshots have a root
		// manifest instead of a manifest list, which the functions don't write yet
		throw NotImplementedException("Writing a manifest before its snapshot for a V%d table",
		                              metadata.iceberg_version);
	}
	auto manifest_metadata = IcebergManifestMetadata::FromTableMetadata(metadata, content, partition_spec_id);
	// the sequence number and first row id are assigned by the manifest list entry, the entries inherit them
	auto manifest =
	    IcebergManifest::CreateFromEntries(context, 0, metadata, manifest_metadata, entries, optional<int64_t>());
	IcebergWrittenManifest result;
	result.manifest_path = IcebergManifestWrites::NewManifestPath(context, metadata);
	result.manifest_length =
	    IcebergManifestWrites::WriteManifest(context, metadata, manifest_metadata, entries, result.manifest_path);
	result.partition_spec_id = manifest.partition_spec_id;
	result.content = content;
	result.added_files_count = NumericCast<int64_t>(entries.size());
	for (auto &entry : entries) {
		if (entry.status != IcebergManifestEntryStatusType::ADDED) {
			throw InternalException("A manifest written before its snapshot holds ADDED entries only");
		}
		result.added_rows_count += entry.data_file.record_count;
		result.added_files_size += entry.data_file.file_size_in_bytes;
	}
	result.partitions = manifest.partitions;
	return result;
}

IcebergManifest IcebergWrittenManifest::ToManifest(sequence_number_t sequence_number) const {
	IcebergManifest manifest(partition_spec_id, content, sequence_number);
	manifest.min_sequence_number = sequence_number;
	auto counts = IcebergManifestCounts::Zero();
	counts.added_files_count = NumericCast<idx_t>(added_files_count);
	counts.added_rows_count = NumericCast<idx_t>(added_rows_count);
	manifest.counts = counts;
	manifest.partitions = partitions;
	return manifest;
}

namespace {

//! The entries of the manifests this query wrote for Iceberg's own INSERT (IcebergWrittenManifest::KeepEntries)
class IcebergKeptManifestEntries : public ClientContextState {
public:
	static constexpr const char *KEY = "iceberg_kept_manifest_entries";

	void QueryEnd(ClientContext &context) override {
		lock_guard<mutex> guard(lock);
		entries.clear();
	}

	mutex lock;
	unordered_map<string, vector<IcebergManifestEntry>> entries;
};

} // namespace

void IcebergWrittenManifest::KeepEntries(ClientContext &context, const string &path,
                                         vector<IcebergManifestEntry> entries) {
	auto state = context.GetContext().GetRegisteredState().GetOrCreate<IcebergKeptManifestEntries>(
	    IcebergKeptManifestEntries::KEY);
	lock_guard<mutex> guard(state->lock);
	state->entries[path] = std::move(entries);
}

vector<IcebergManifestEntry> IcebergWrittenManifest::ReadEntries(ClientContext &context,
                                                                 const IcebergTableMetadata &metadata) const {
	auto state =
	    context.GetContext().GetRegisteredState().Get<IcebergKeptManifestEntries>(IcebergKeptManifestEntries::KEY);
	if (state) {
		lock_guard<mutex> guard(state->lock);
		auto kept = state->entries.find(manifest_path);
		if (kept != state->entries.end()) {
			auto result = std::move(kept->second);
			state->entries.erase(kept);
			return result;
		}
	}
	// the manifest list entry it gets: the sequence number only matters for inherited fields, which the reader
	// keeps unset
	auto sequence_number = IcebergSnapshot::NextSequenceNumber(metadata.last_sequence_number);
	IcebergManifestFile file(manifest_path, manifest_length, 0, ToManifest(sequence_number));
	// the reader takes the snapshot it reads manifests of; a table without snapshots gets a placeholder, as the
	// entries of a single manifest don't depend on it
	IcebergSnapshot placeholder(metadata.GetCurrentSchemaId(), 0);
	IcebergSnapshotScanInfo snapshot_info;
	snapshot_info.snapshot = metadata.GetLatestSnapshot();
	if (!snapshot_info.snapshot) {
		snapshot_info.snapshot = &placeholder;
	}
	snapshot_info.schema_id = metadata.GetCurrentSchemaId();
	auto loaded = manifest_file::ReadManifest(file, metadata, snapshot_info, context);
	return loaded.TakeManifestEntries();
}

vector<LogicalType> IcebergWrittenManifest::Types() {
	return {LogicalType::VARCHAR, LogicalType::BIGINT, LogicalType::INTEGER, LogicalType::INTEGER,
	        LogicalType::BIGINT,  LogicalType::BIGINT, LogicalType::BIGINT,  LogicalType::LIST(FieldSummaryType())};
}

vector<Identifier> IcebergWrittenManifest::Names() {
	return {Identifier("manifest_path"),    Identifier("manifest_length"),   Identifier("partition_spec_id"),
	        Identifier("content"),          Identifier("added_files_count"), Identifier("added_rows_count"),
	        Identifier("added_files_size"), Identifier("partitions")};
}

void IcebergWrittenManifest::Append(DataChunk &chunk) const {
	chunk.data[0].Append(Value(manifest_path));
	chunk.data[1].Append(Value::BIGINT(manifest_length));
	chunk.data[2].Append(Value::INTEGER(partition_spec_id));
	chunk.data[3].Append(Value::INTEGER(static_cast<int32_t>(content)));
	chunk.data[4].Append(Value::BIGINT(added_files_count));
	chunk.data[5].Append(Value::BIGINT(added_rows_count));
	chunk.data[6].Append(Value::BIGINT(added_files_size));
	chunk.data[7].Append(PartitionsToValue(partitions));
}

IcebergWrittenManifest IcebergWrittenManifest::FromChunk(DataChunk &chunk, idx_t row) {
	IcebergWrittenManifest result;
	result.manifest_path = chunk.GetValue(0, row).GetValue<string>();
	result.manifest_length = chunk.GetValue(1, row).GetValue<int64_t>();
	result.partition_spec_id = chunk.GetValue(2, row).GetValue<int32_t>();
	auto content = chunk.GetValue(3, row).GetValue<int32_t>();
	if (content != static_cast<int32_t>(IcebergManifestContentType::DATA) &&
	    content != static_cast<int32_t>(IcebergManifestContentType::DELETE)) {
		throw InvalidInputException("A written manifest has content 0 (data) or 1 (deletes), not %d", content);
	}
	result.content = static_cast<IcebergManifestContentType>(content);
	result.added_files_count = chunk.GetValue(4, row).GetValue<int64_t>();
	result.added_rows_count = chunk.GetValue(5, row).GetValue<int64_t>();
	result.added_files_size = chunk.GetValue(6, row).GetValue<int64_t>();
	result.partitions = PartitionsFromValue(chunk.GetValue(7, row));
	return result;
}

} // namespace duckdb
