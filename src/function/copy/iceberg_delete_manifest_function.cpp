//===----------------------------------------------------------------------===//
// iceberg_copy_to_delete_manifest(TABLE(file_path, pos), metadata)
//
// Deletes rows of an Iceberg table for a catalog other than Iceberg's own: the input names the rows, by the data
// file and the position in it (the filename and file_row_number columns of the table's scan). The function writes
// their delete files, V2 position delete files or V3 deletion vectors, with the writers of Iceberg's own DELETE, and
// the manifests that add them, one per partition spec. It returns the rows of iceberg_copy_to_manifest, with content
// 1 (deletes), which iceberg_write_manifest_list takes next to the data manifests:
//
//   iceberg_write_manifest_list(TABLE, metadata.json)
//     iceberg_copy_to_manifest(...)          the written rows of an UPDATE or INSERT
//     UNION ALL
//     iceberg_copy_to_delete_manifest(TABLE(file_path, pos), metadata.json)
//
// The rows of one data file must come in one call: a V3 data file has at most one deletion vector. Not yet: deleting
// from a V3 data file that already has a deletion vector (the new vector would replace it in its manifest).
//===----------------------------------------------------------------------===//

#include "duckdb/common/file_system.hpp"
#include "duckdb/function/table_function.hpp"

#include "common/iceberg_utils.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "core/metadata/manifest/iceberg_written_manifest.hpp"
#include "core/metadata/puffin/iceberg_puffin_metadata.hpp"
#include "execution/operator/iceberg_delete.hpp"
#include "function/iceberg_functions.hpp"
#include "iceberg_options.hpp"
#include "planning/metadata_io/manifest/iceberg_manifest_reader.hpp"
#include "planning/snapshot/iceberg_snapshot_scan_info.hpp"

namespace duckdb {

namespace {

struct DeleteManifestBindData : public TableFunctionData {
	string metadata_path;
	shared_ptr<const IcebergTableMetadata> metadata;
};

unique_ptr<FunctionData> DeleteManifestBind(ClientContext &context, TableFunctionBindInput &input,
                                            vector<LogicalType> &return_types, vector<Identifier> &names) {
	if (input.inputs.size() != 2 || input.inputs[1].IsNull()) {
		throw BinderException("iceberg_copy_to_delete_manifest(TABLE, metadata) needs the path of the table's "
		                      "metadata.json");
	}
	vector<LogicalType> expected {LogicalType::VARCHAR, LogicalType::BIGINT};
	if (input.input_table_types != expected) {
		throw BinderException("iceberg_copy_to_delete_manifest takes the rows to delete as (file_path VARCHAR, pos "
		                      "BIGINT): the filename and file_row_number of the table's scan");
	}
	auto result = make_uniq<DeleteManifestBindData>();
	result->metadata_path = input.inputs[1].GetValue<string>();
	result->metadata = IcebergUtils::ResolveTableMetadata(context, result->metadata_path, IcebergOptions()).metadata;
	auto version = result->metadata->iceberg_version;
	if (version < 2 || version > 3) {
		throw NotImplementedException("iceberg_copy_to_delete_manifest supports Iceberg V2 and V3 tables, not V%d",
		                              version);
	}
	return_types = IcebergWrittenManifest::Types();
	names = IcebergWrittenManifest::Names();
	return std::move(result);
}

struct DeleteManifestLocalState : public LocalTableFunctionState {
	//! The deleted positions of each data file
	map<string, set<idx_t>> deletes;
};

unique_ptr<LocalTableFunctionState> DeleteManifestInitLocal(ExecutionContext &context, TableFunctionInitInput &input,
                                                            GlobalTableFunctionState *global_state) {
	return make_uniq<DeleteManifestLocalState>();
}

OperatorResultType DeleteManifestFunction(ExecutionContext &context, TableFunctionInput &data, DataChunk &input,
                                          DataChunk &output) {
	auto &state = data.local_state->Cast<DeleteManifestLocalState>();
	for (idx_t row = 0; row < input.size(); row++) {
		auto file_path = input.GetValue(0, row);
		auto pos = input.GetValue(1, row);
		if (file_path.IsNull() || pos.IsNull()) {
			throw InvalidInputException("iceberg_copy_to_delete_manifest: a deleted row needs a file_path and a pos");
		}
		state.deletes[file_path.GetValue<string>()].insert(NumericCast<idx_t>(pos.GetValue<int64_t>()));
	}
	output.SetChildCardinality(0);
	return OperatorResultType::NEED_MORE_INPUT;
}

//! The partitions of the data files deletes are written for, from the manifests of the table's current snapshot: a
//! delete file has the partition of its data file. Throws for V3 data files that already have a deletion vector.
unordered_map<string, IcebergPartition> FindDeleteTargets(ClientContext &context, const IcebergTableMetadata &metadata,
                                                          const map<string, set<idx_t>> &deletes) {
	unordered_map<string, IcebergPartition> result;
	auto snapshot = metadata.GetLatestSnapshot();
	if (!snapshot) {
		throw InvalidInputException("iceberg_copy_to_delete_manifest: the table has no snapshot, so no rows to delete");
	}
	IcebergSnapshotScanInfo snapshot_info;
	snapshot_info.snapshot = snapshot;
	snapshot_info.schema_id = metadata.GetCurrentSchemaId();
	vector<IcebergManifestListEntry> manifests;
	IcebergManifestList::LoadManifestFiles(snapshot_info, metadata, context, manifests);
	for (auto &manifest : manifests) {
		auto &file = manifest.GetFile();
		bool is_delete_manifest = file.content == IcebergManifestContentType::DELETE;
		if (is_delete_manifest && metadata.iceberg_version < 3) {
			// V2 position delete files add up: the existing ones don't matter
			continue;
		}
		auto loaded = manifest_file::ManifestReader::ReadManifest(file, metadata, snapshot_info, context);
		for (auto &entry : loaded.GetManifestEntries()) {
			if (entry.status == IcebergManifestEntryStatusType::DELETED) {
				continue;
			}
			auto &data_file = entry.data_file;
			if (!is_delete_manifest) {
				if (deletes.count(data_file.file_path)) {
					result[data_file.file_path] = IcebergPartition {file.partition_spec_id, data_file.partition_info};
				}
				continue;
			}
			auto referenced = data_file.SingleReferencedDataFile();
			if (data_file.IsDeletionVector() && referenced && deletes.count(*referenced)) {
				throw NotImplementedException(
				    "Deleting rows of '%s', which already has a deletion vector: its new vector would replace the "
				    "existing one, which iceberg_copy_to_delete_manifest doesn't do yet",
				    *referenced);
			}
		}
	}
	for (auto &entry : deletes) {
		if (!result.count(entry.first)) {
			throw InvalidInputException("iceberg_copy_to_delete_manifest: '%s' is not a data file of the table's "
			                            "current snapshot",
			                            entry.first);
		}
	}
	return result;
}

OperatorFinalizeResultType DeleteManifestFinal(ExecutionContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<DeleteManifestBindData>();
	auto &state = data.local_state->Cast<DeleteManifestLocalState>();
	if (state.deletes.empty()) {
		output.SetChildCardinality(0);
		return OperatorFinalizeResultType::FINISHED;
	}
	auto &client = context.client;
	auto &metadata = *bind_data.metadata;
	auto &fs = FileSystem::GetFileSystem(client);
	auto targets = FindDeleteTargets(client, metadata, state.deletes);

	IcebergDeleteWriteResult result;
	if (metadata.iceberg_version < 3) {
		// V2: a position delete file per data file
		for (auto &entry : state.deletes) {
			IcebergDeleteFileInfo delete_file;
			delete_file.data_file_path = entry.first;
			delete_file.partition_info = targets[entry.first];
			delete_file.file_name = IcebergDelete::DeleteFilePath(fs, entry.first, "parquet");
			result.written_files.emplace(entry.first,
			                             IcebergDelete::WritePositionalDeleteFile(client, metadata, entry.first,
			                                                                      std::move(delete_file), entry.second));
		}
	} else {
		// V3: a deletion vector per data file, all in one Puffin file next to the first data file
		IcebergPuffinWriter writer(fs, IcebergDelete::DeleteFilePath(fs, state.deletes.begin()->first, "puffin"),
		                           client);
		vector<string> written;
		for (auto &entry : state.deletes) {
			auto vector_blob = IcebergDelete::SerializeDeletionVector(entry.second);
			IcebergDeleteFileInfo delete_file;
			delete_file.data_file_path = entry.first;
			delete_file.partition_info = targets[entry.first];
			delete_file.file_format = "puffin";
			delete_file.delete_count = entry.second.size();
			delete_file.content_size_in_bytes = vector_blob.size();
			delete_file.file_name = writer.GetPath();
			delete_file.content_offset =
			    writer.WriteBlob(vector_blob, IcebergDelete::DeletionVectorMetadata(delete_file));
			result.written_files.emplace(entry.first, std::move(delete_file));
			written.push_back(entry.first);
		}
		auto file_size = writer.Finish();
		for (auto &path : written) {
			result.written_files[path].file_size_bytes = file_size;
		}
	}

	// a manifest per partition spec of the data files
	auto entries_by_spec = result.GenerateManifestEntries();
	idx_t row = 0;
	for (auto &spec_entries : entries_by_spec) {
		auto manifest = IcebergWrittenManifest::Write(client, metadata, spec_entries.second,
		                                              IcebergManifestContentType::DELETE, spec_entries.first);
		IcebergWrittenManifest::KeepEntries(client, manifest.manifest_path, spec_entries.second);
		manifest.Append(output);
		row++;
	}
	output.SetChildCardinality(row);
	return OperatorFinalizeResultType::FINISHED;
}

} // namespace

TableFunctionSet IcebergFunctions::GetIcebergCopyToDeleteManifestFunction() {
	TableFunction function("iceberg_copy_to_delete_manifest",
	                       FunctionSignature()
	                           .AddPositionalOnly("input", LogicalType::TABLE)
	                           .AddPositionalOnly("metadata", LogicalType::VARCHAR),
	                       nullptr, DeleteManifestBind, nullptr, DeleteManifestInitLocal);
	function.in_out_function = DeleteManifestFunction;
	function.in_out_function_final = DeleteManifestFinal;
	TableFunctionSet set("iceberg_copy_to_delete_manifest");
	set.AddFunction(function);
	return set;
}

} // namespace duckdb
