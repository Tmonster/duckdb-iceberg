//===----------------------------------------------------------------------===//
// iceberg_copy_to_manifest / iceberg_write_manifest_list
//
// Table in-out functions that let a catalog other than Iceberg's own (Gravitino, Glue, ...) write an Iceberg table
// with nothing but a plan of registered functions:
//
//   <catalog insert>                       sends commit_request to the catalog
//     iceberg_write_manifest_list(TABLE, metadata.json)   the new snapshot's manifest list -> one row
//       iceberg_copy_to_manifest(TABLE, metadata.json)    data files -> one manifest per thread
//         COPY TO parquet (FIELD_IDS ..., RETURN_STATS)   data files, one row of statistics each
//
// The manifests are written before the snapshot exists: their ADDED entries leave snapshot id and sequence numbers
// unset, and inherit those of the manifest list entry that adds them (Iceberg spec, "Sequence Number Inheritance").
//===----------------------------------------------------------------------===//

#include "duckdb/common/json_document.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/database.hpp"

#include "common/iceberg_utils.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "core/metadata/manifest/iceberg_manifest.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "core/metadata/snapshot/iceberg_snapshot_writer.hpp"
#include "execution/operator/iceberg_insert.hpp"
#include "function/iceberg_functions.hpp"
#include "iceberg_options.hpp"
#include "planning/snapshot/iceberg_snapshot_scan_info.hpp"
#include "rest_catalog/objects/list.hpp"

namespace duckdb {

namespace {

LogicalType FieldSummaryListType() {
	child_list_t<LogicalType> children;
	children.emplace_back("contains_null", LogicalType::BOOLEAN);
	children.emplace_back("contains_nan", LogicalType::BOOLEAN);
	children.emplace_back("lower_bound", LogicalType::BLOB);
	children.emplace_back("upper_bound", LogicalType::BLOB);
	return LogicalType::LIST(LogicalType::STRUCT(std::move(children)));
}

//! The rows of iceberg_copy_to_manifest, one per written manifest: the fields of a manifest list entry that are known
//! before the snapshot, and the size of the added data files (for the snapshot summary)
void ManifestColumns(vector<LogicalType> &types, vector<Identifier> &names) {
	names = {Identifier("manifest_path"),     Identifier("manifest_length"),  Identifier("partition_spec_id"),
	         Identifier("content"),           Identifier("added_files_count"), Identifier("added_rows_count"),
	         Identifier("added_files_size"), Identifier("partitions")};
	types = {LogicalType::VARCHAR, LogicalType::BIGINT, LogicalType::INTEGER, LogicalType::INTEGER,
	         LogicalType::BIGINT,  LogicalType::BIGINT, LogicalType::BIGINT,  FieldSummaryListType()};
}

shared_ptr<const IcebergTableMetadata> LoadMetadata(ClientContext &context, TableFunctionBindInput &input,
                                                    const char *function_name, string &metadata_path) {
	if (input.inputs.size() != 2 || input.inputs[1].IsNull()) {
		throw BinderException("%s(TABLE, metadata) needs the path of the table's metadata.json", function_name);
	}
	metadata_path = input.inputs[1].GetValue<string>();
	auto metadata = IcebergUtils::ResolveTableMetadata(context, metadata_path, IcebergOptions()).metadata;
	if (metadata->iceberg_version != 2) {
		throw NotImplementedException("%s supports Iceberg V2 tables, not V%d", function_name,
		                              metadata->iceberg_version);
	}
	return metadata;
}

struct IcebergManifestFunctionData : public TableFunctionData {
	string metadata_path;
	shared_ptr<const IcebergTableMetadata> metadata;
};

//===--------------------------------------------------------------------===//
// iceberg_copy_to_manifest
//===--------------------------------------------------------------------===//
unique_ptr<FunctionData> CopyToManifestBind(ClientContext &context, TableFunctionBindInput &input,
                                            vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto expected = GetCopyFunctionReturnLogicalTypes(CopyFunctionReturnType::WRITTEN_FILE_STATISTICS);
	if (input.input_table_types.size() != expected.size()) {
		throw BinderException("iceberg_copy_to_manifest takes the rows of a COPY ... (RETURN_STATS): %d columns, not %d",
		                      expected.size(), input.input_table_types.size());
	}
	auto result = make_uniq<IcebergManifestFunctionData>();
	result->metadata = LoadMetadata(context, input, "iceberg_copy_to_manifest", result->metadata_path);
	ManifestColumns(return_types, names);
	return std::move(result);
}

struct CopyToManifestLocalState : public LocalTableFunctionState {
	explicit CopyToManifestLocalState(ClientContext &context) : files(context) {
	}
	IcebergInsertGlobalState files;
};

unique_ptr<LocalTableFunctionState> CopyToManifestInitLocal(ExecutionContext &context, TableFunctionInitInput &input,
                                                            GlobalTableFunctionState *global_state) {
	return make_uniq<CopyToManifestLocalState>(context.client);
}

OperatorResultType CopyToManifestFunction(ExecutionContext &context, TableFunctionInput &data, DataChunk &input,
                                          DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<IcebergManifestFunctionData>();
	auto &state = data.local_state->Cast<CopyToManifestLocalState>();
	// a copy reports a row without a file for output it did not write (e.g. a thread without rows): only the files
	// with rows are data files of the table
	SelectionVector sel(input.size());
	idx_t count = 0;
	for (idx_t row = 0; row < input.size(); row++) {
		auto record_count = input.GetValue(1, row);
		if (!record_count.IsNull() && record_count.GetValue<uint64_t>() > 0) {
			sel.set_index(count++, row);
		}
	}
	if (count < input.size()) {
		input.Slice(sel, count);
	}
	// the data files become manifest entries: field ids, partition values and column metrics of the table
	if (count > 0) {
		state.files.AddFiles(input, bind_data.metadata_path, *bind_data.metadata);
	}
	output.SetCardinality(0);
	return OperatorResultType::NEED_MORE_INPUT;
}

OperatorFinalizeResultType CopyToManifestFinal(ExecutionContext &context, TableFunctionInput &data,
                                               DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<IcebergManifestFunctionData>();
	auto &state = data.local_state->Cast<CopyToManifestLocalState>();
	auto entries = std::move(state.files.written_files);
	state.files.written_files.clear();
	if (entries.empty()) {
		output.SetCardinality(0);
		return OperatorFinalizeResultType::FINISHED;
	}
	auto &client = context.client;
	auto &metadata = *bind_data.metadata;
	auto manifest_metadata = IcebergManifestMetadata::FromTableMetadata(metadata, IcebergManifestContentType::DATA);
	// the sequence number is assigned by the manifest list that adds the manifest; the entries inherit it
	auto manifest = IcebergManifest::CreateFromEntries(0, metadata, manifest_metadata, entries, optional<int64_t>());
	auto &fs = FileSystem::GetFileSystem(client);
	auto path = fs.JoinPath(metadata.GetMetadataPath(fs), UUID::ToString(UUID::GenerateRandomUUID()) + "-m0.avro");
	auto &avro_copy = IcebergUtils::GetCopyFunction(client, "avro").function;
	auto length = manifest_file::WriteToFile(metadata, manifest_metadata, entries, path, avro_copy,
	                                         DatabaseInstance::GetDatabase(client), client);
	int64_t files_size = 0;
	for (auto &entry : entries) {
		files_size += entry.data_file.file_size_in_bytes;
	}

	Value partitions(FieldSummaryListType());
	if (manifest.partitions.has_partitions) {
		vector<Value> summaries;
		for (auto &summary : manifest.partitions.field_summary) {
			child_list_t<Value> fields;
			fields.emplace_back("contains_null", Value::BOOLEAN(summary.contains_null));
			fields.emplace_back("contains_nan",
			                    summary.contains_nan ? Value::BOOLEAN(*summary.contains_nan) : Value(LogicalType::BOOLEAN));
			fields.emplace_back("lower_bound", summary.lower_bound.DefaultCastAs(LogicalType::BLOB));
			fields.emplace_back("upper_bound", summary.upper_bound.DefaultCastAs(LogicalType::BLOB));
			summaries.push_back(Value::STRUCT(std::move(fields)));
		}
		partitions = Value::LIST(ListType::GetChildType(FieldSummaryListType()), std::move(summaries));
	}
	output.SetValue(0, 0, Value(path));
	output.SetValue(1, 0, Value::BIGINT(length));
	output.SetValue(2, 0, Value::INTEGER(manifest.partition_spec_id));
	output.SetValue(3, 0, Value::INTEGER(static_cast<int32_t>(IcebergManifestContentType::DATA)));
	output.SetValue(4, 0, Value::BIGINT(NumericCast<int64_t>(entries.size())));
	output.SetValue(5, 0, Value::BIGINT(NumericCast<int64_t>(state.files.insert_count.load())));
	output.SetValue(6, 0, Value::BIGINT(files_size));
	output.SetValue(7, 0, partitions);
	output.SetCardinality(1);
	return OperatorFinalizeResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// iceberg_write_manifest_list
//===--------------------------------------------------------------------===//
unique_ptr<FunctionData> WriteManifestListBind(ClientContext &context, TableFunctionBindInput &input,
                                               vector<LogicalType> &return_types, vector<Identifier> &names) {
	vector<LogicalType> manifest_types;
	vector<Identifier> manifest_names;
	ManifestColumns(manifest_types, manifest_names);
	if (input.input_table_types != manifest_types) {
		throw BinderException("iceberg_write_manifest_list takes the rows of iceberg_copy_to_manifest");
	}
	auto result = make_uniq<IcebergManifestFunctionData>();
	result->metadata = LoadMetadata(context, input, "iceberg_write_manifest_list", result->metadata_path);
	names = {Identifier("snapshot_id"), Identifier("sequence_number"), Identifier("manifest_list"),
	         Identifier("added_rows"), Identifier("commit_request")};
	return_types = {LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::VARCHAR, LogicalType::BIGINT,
	                LogicalType::VARCHAR};
	return std::move(result);
}

struct WriteManifestListGlobalState : public GlobalTableFunctionState {
	mutex lock;
	bool written = false;
	idx_t MaxThreads() const override {
		return 1;
	}
};

struct WriteManifestListLocalState : public LocalTableFunctionState {
	vector<vector<Value>> manifests;
};

unique_ptr<GlobalTableFunctionState> WriteManifestListInitGlobal(ClientContext &context,
                                                                 TableFunctionInitInput &input) {
	return make_uniq<WriteManifestListGlobalState>();
}

unique_ptr<LocalTableFunctionState> WriteManifestListInitLocal(ExecutionContext &context,
                                                               TableFunctionInitInput &input,
                                                               GlobalTableFunctionState *global_state) {
	return make_uniq<WriteManifestListLocalState>();
}

OperatorResultType WriteManifestListFunction(ExecutionContext &context, TableFunctionInput &data, DataChunk &input,
                                             DataChunk &output) {
	auto &state = data.local_state->Cast<WriteManifestListLocalState>();
	for (idx_t row = 0; row < input.size(); row++) {
		vector<Value> manifest;
		for (idx_t col = 0; col < input.ColumnCount(); col++) {
			manifest.push_back(input.GetValue(col, row));
		}
		state.manifests.push_back(std::move(manifest));
	}
	output.SetCardinality(0);
	return OperatorResultType::NEED_MORE_INPUT;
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
		if (!fields[1].IsNull()) {
			summary.contains_nan = fields[1].GetValue<bool>();
		} else {
			summary.contains_nan.reset();
		}
		summary.lower_bound = fields[2];
		summary.upper_bound = fields[3];
		result.field_summary.push_back(std::move(summary));
	}
	return result;
}

template <class RESTObject>
string ToJSONString(const RESTObject &object) {
	JSONWriter writer;
	writer.SetRoot(object.ToJSON(writer));
	return writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN);
}

//! The REST commit of an append snapshot: the table must still be the one, at the snapshot, it was written against
string CreateCommitRequest(const IcebergTableMetadata &metadata, optional_ptr<const IcebergSnapshot> parent,
                           const IcebergSnapshot &snapshot) {
	rest_api_objects::CommitTableRequest request;

	rest_api_objects::TableRequirement uuid_requirement;
	uuid_requirement.assert_table_uuid = rest_api_objects::AssertTableUUID();
	uuid_requirement.assert_table_uuid->type = "assert-table-uuid";
	uuid_requirement.assert_table_uuid->uuid = metadata.table_uuid;
	request.requirements.push_back(std::move(uuid_requirement));

	rest_api_objects::TableRequirement ref_requirement;
	ref_requirement.assert_ref_snapshot_id = rest_api_objects::AssertRefSnapshotId();
	ref_requirement.assert_ref_snapshot_id->type = "assert-ref-snapshot-id";
	ref_requirement.assert_ref_snapshot_id->ref = "main";
	if (parent) {
		ref_requirement.assert_ref_snapshot_id->snapshot_id = parent->snapshot_id;
	}
	request.requirements.push_back(std::move(ref_requirement));

	rest_api_objects::TableUpdate add_snapshot;
	add_snapshot.add_snapshot_update = rest_api_objects::AddSnapshotUpdate();
	add_snapshot.add_snapshot_update->base_update.action = "add-snapshot";
	add_snapshot.add_snapshot_update->snapshot = snapshot.ToRESTObject();
	request.updates.push_back(std::move(add_snapshot));

	rest_api_objects::SnapshotReference main_ref;
	main_ref.type = "branch";
	if (metadata.refs) {
		auto entry = metadata.refs->additional_properties.find("main");
		if (entry != metadata.refs->additional_properties.end()) {
			// keep the retention settings of the branch
			main_ref = entry->second.Copy();
		}
	}
	main_ref.snapshot_id = snapshot.snapshot_id;
	rest_api_objects::TableUpdate set_ref;
	set_ref.set_snapshot_ref_update = rest_api_objects::SetSnapshotRefUpdate();
	set_ref.set_snapshot_ref_update->base_update.action = "set-snapshot-ref";
	set_ref.set_snapshot_ref_update->ref_name = "main";
	set_ref.set_snapshot_ref_update->snapshot_reference = std::move(main_ref);
	request.updates.push_back(std::move(set_ref));
	return ToJSONString(request);
}

OperatorFinalizeResultType WriteManifestListFinal(ExecutionContext &context, TableFunctionInput &data,
                                                  DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<IcebergManifestFunctionData>();
	auto &global_state = data.global_state->Cast<WriteManifestListGlobalState>();
	auto &state = data.local_state->Cast<WriteManifestListLocalState>();
	output.SetCardinality(0);
	if (state.manifests.empty()) {
		// nothing was written: no snapshot
		return OperatorFinalizeResultType::FINISHED;
	}
	{
		lock_guard<mutex> guard(global_state.lock);
		if (global_state.written) {
			throw InternalException("iceberg_write_manifest_list must write a single snapshot: its input has to come "
			                        "from a single thread");
		}
		global_state.written = true;
	}

	auto &client = context.client;
	auto &metadata = *bind_data.metadata;
	auto parent = metadata.GetLatestSnapshot();
	// the snapshot keeps the manifests of the current one
	vector<IcebergManifestListEntry> existing_manifests;
	if (parent) {
		IcebergSnapshotScanInfo snapshot_info;
		snapshot_info.snapshot = parent;
		snapshot_info.schema_id = metadata.GetCurrentSchemaId();
		IcebergManifestList::LoadManifestFiles(snapshot_info, metadata, client, existing_manifests);
	}
	auto sequence_number = IcebergSnapshot::NextSequenceNumber(metadata.last_sequence_number);
	IcebergRowIdAllocator row_ids(0);
	vector<string> written_files;
	IcebergSnapshotWriter writer(client, metadata, metadata.GetCurrentSchemaId(), IcebergSnapshotOperationType::APPEND,
	                             sequence_number, row_ids, written_files, parent);
	for (auto &manifest : existing_manifests) {
		writer.AddExistingManifest(std::move(manifest));
	}
	int64_t added_rows = 0;
	for (auto &row : state.manifests) {
		IcebergManifest manifest(row[2].GetValue<int32_t>(), IcebergManifestContentType::DATA, sequence_number);
		auto counts = IcebergManifestCounts::Zero();
		counts.added_files_count = NumericCast<idx_t>(row[4].GetValue<int64_t>());
		counts.added_rows_count = NumericCast<idx_t>(row[5].GetValue<int64_t>());
		manifest.counts = counts;
		manifest.partitions = PartitionsFromValue(row[7]);
		added_rows += row[5].GetValue<int64_t>();
		writer.AddWrittenDataManifest(row[0].GetValue<string>(), row[1].GetValue<int64_t>(), std::move(manifest),
		                              row[6].GetValue<int64_t>());
	}
	auto written = IcebergWrittenSnapshot::Create(std::move(writer));
	auto &snapshot = written.snapshot;

	output.SetValue(0, 0, Value::BIGINT(snapshot.snapshot_id));
	output.SetValue(1, 0, Value::BIGINT(sequence_number));
	output.SetValue(2, 0, Value(snapshot.manifest_list));
	output.SetValue(3, 0, Value::BIGINT(added_rows));
	output.SetValue(4, 0, Value(CreateCommitRequest(metadata, parent, snapshot)));
	output.SetCardinality(1);
	return OperatorFinalizeResultType::FINISHED;
}

} // namespace

TableFunctionSet IcebergFunctions::GetIcebergCopyToManifestFunction() {
	TableFunction function("iceberg_copy_to_manifest",
	                       FunctionSignature()
	                           .AddPositionalOnly("input", LogicalType::TABLE)
	                           .AddPositionalOnly("metadata", LogicalType::VARCHAR),
	                       nullptr, CopyToManifestBind, nullptr, CopyToManifestInitLocal);
	function.in_out_function = CopyToManifestFunction;
	function.in_out_function_final = CopyToManifestFinal;
	TableFunctionSet set("iceberg_copy_to_manifest");
	set.AddFunction(function);
	return set;
}

TableFunctionSet IcebergFunctions::GetIcebergWriteManifestListFunction() {
	TableFunction function("iceberg_write_manifest_list",
	                       FunctionSignature()
	                           .AddPositionalOnly("input", LogicalType::TABLE)
	                           .AddPositionalOnly("metadata", LogicalType::VARCHAR),
	                       nullptr, WriteManifestListBind, WriteManifestListInitGlobal, WriteManifestListInitLocal);
	function.in_out_function = WriteManifestListFunction;
	function.in_out_function_final = WriteManifestListFinal;
	TableFunctionSet set("iceberg_write_manifest_list");
	set.AddFunction(function);
	return set;
}

} // namespace duckdb
