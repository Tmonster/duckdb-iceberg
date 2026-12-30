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
// The manifests are written before the snapshot exists (IcebergWrittenManifest): their ADDED entries inherit snapshot
// id, sequence numbers and (V3) first row ids from the manifest list entry that adds them.
//===----------------------------------------------------------------------===//

#include "duckdb/common/json_document.hpp"
#include "storage/metadata/avro/iceberg_manifest_list_reader.hpp"
#include "catalog/iceberg_catalog_lookup.hpp"
#include "duckdb/execution/operator/projection/physical_tableinout_function.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/function/table_function.hpp"

#include "common/iceberg_utils.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "storage/metadata/iceberg_written_manifest.hpp"
#include "storage/metadata/iceberg_snapshot_writer.hpp"
#include "execution/operator/copy/iceberg_copy_result.hpp"
#include "function/iceberg_functions.hpp"
#include "iceberg_options.hpp"
#include "storage/metadata/iceberg_snapshot_selection.hpp"
#include "rest_catalog/objects/list.hpp"

namespace duckdb {

namespace {

shared_ptr<const IcebergTableMetadata> LoadMetadata(ClientContext &context, TableFunctionBindInput &input,
                                                    const char *function_name, string &metadata_path) {
	if (input.inputs.size() != 2 || input.inputs[1].IsNull()) {
		throw BinderException("%s(TABLE, metadata) needs the path of the table's metadata.json", function_name);
	}
	metadata_path = input.inputs[1].GetValue<string>();
	auto metadata = IcebergCatalogLookup::ResolveTableMetadata(context, metadata_path, IcebergOptions()).metadata;
	if (metadata->iceberg_version < 2 || metadata->iceberg_version > 3) {
		// V1 manifest entries name their snapshot, so they can't be written before it; V4 snapshots have a root
		// manifest instead of a manifest list
		throw NotImplementedException("%s supports Iceberg V2 and V3 tables, not V%d", function_name,
		                              metadata->iceberg_version);
	}
	return metadata;
}

struct IcebergManifestFunctionData : public TableFunctionData {
	string metadata_path;
	shared_ptr<const IcebergTableMetadata> metadata;
	//! Planned by Iceberg's own INSERT: keep the manifest's entries for it (IcebergWrittenManifest::KeepEntries)
	bool keep_entries = false;
	//! Whether iceberg_copy_to_manifest removes the files of its input when it fails. Always for SQL callers; Iceberg's
	//! own INSERT follows its catalog (REMOVE_FILES_ON_DELETE), as for the files of its COPY
	bool remove_files_on_error = true;
};

//===--------------------------------------------------------------------===//
// iceberg_copy_to_manifest
//===--------------------------------------------------------------------===//
unique_ptr<FunctionData> CopyToManifestBind(ClientContext &context, TableFunctionBindInput &input,
                                            vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto expected = GetCopyFunctionReturnLogicalTypes(CopyFunctionReturnType::WRITTEN_FILE_STATISTICS);
	if (input.input_table_types.size() != expected.size()) {
		throw BinderException(
		    "iceberg_copy_to_manifest takes the rows of a COPY ... (RETURN_STATS): %d columns, not %d", expected.size(),
		    input.input_table_types.size());
	}
	auto result = make_uniq<IcebergManifestFunctionData>();
	result->metadata = LoadMetadata(context, input, "iceberg_copy_to_manifest", result->metadata_path);
	return_types = IcebergWrittenManifest::Types();
	names = IcebergWrittenManifest::Names();
	return std::move(result);
}

//! The data files of the input belong to this function until it returns the manifest that references them: if the
//! function fails, or the query does before the manifest row is returned, they are removed (for every caller). Once
//! the row is returned, they are its consumer's
struct CopyToManifestLocalState : public LocalTableFunctionState {
	CopyToManifestLocalState(ClientContext &context, bool remove_files_on_error)
	    : files(context, remove_files_on_error) {
	}
	IcebergCopyResultState files;
	//! The statistics rows, decoded once every chunk's paths are recorded: decoding can fail (e.g. a NOT NULL
	//! violation), and a COPY returns its files in several chunks
	unique_ptr<ColumnDataCollection> statistics;
};

unique_ptr<LocalTableFunctionState> CopyToManifestInitLocal(ExecutionContext &context, TableFunctionInitInput &input,
                                                            GlobalTableFunctionState *global_state) {
	auto &bind_data = input.bind_data->Cast<IcebergManifestFunctionData>();
	return make_uniq<CopyToManifestLocalState>(context.client, bind_data.remove_files_on_error);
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
	if (count > 0) {
		state.files.RecordProducedPaths(input);
		if (!state.statistics) {
			state.statistics = make_uniq<ColumnDataCollection>(context.client, input.GetTypes());
		}
		state.statistics->Append(input);
	}
	output.SetChildCardinality(0);
	return OperatorResultType::NEED_MORE_INPUT;
}

OperatorFinalizeResultType CopyToManifestFinal(ExecutionContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<IcebergManifestFunctionData>();
	auto &state = data.local_state->Cast<CopyToManifestLocalState>();
	if (state.statistics) {
		// the data files become manifest entries: field ids, partition values and column metrics of the table
		for (auto &chunk : state.statistics->Chunks()) {
			state.files.AddFiles(chunk, bind_data.metadata_path, *bind_data.metadata);
		}
		state.statistics.reset();
	}
	auto entries = state.files.TakeEntries();
	if (entries.empty()) {
		output.SetChildCardinality(0);
		return OperatorFinalizeResultType::FINISHED;
	}
	auto manifest = IcebergWrittenManifest::Write(context.client, *bind_data.metadata, entries);
	state.files.RecordProducedPath(manifest.manifest_path);
	if (bind_data.keep_entries) {
		IcebergWrittenManifest::KeepEntries(context.client, manifest.manifest_path, std::move(entries));
	}
	manifest.Append(output);
	// the manifest row is returned: the files are its consumer's now
	state.files.MarkStaged();
	output.SetChildCardinality(1);
	return OperatorFinalizeResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// iceberg_write_manifest_list
//===--------------------------------------------------------------------===//
//! The manifests were written against `base`; the snapshot is built on `current`, a newer version of the table when a
//! commit is retried. That is only safe on the same table, with the format, schema and partition spec the manifests
//! were written with
void VerifyRebase(const IcebergTableMetadata &base, const string &base_path, const IcebergTableMetadata &current,
                  const string &current_path) {
	auto refuse = [&](const string &reason) {
		throw TransactionException("iceberg_write_manifest_list: the manifests written against '%s' can't be added to "
		                           "'%s': %s",
		                           base_path, current_path, reason);
	};
	if (base.table_uuid != current.table_uuid) {
		refuse(StringUtil::Format("it is another table (uuid %s, the manifests were written for %s): the table was "
		                          "replaced",
		                          current.table_uuid, base.table_uuid));
	}
	if (base.iceberg_version != current.iceberg_version) {
		refuse(StringUtil::Format("the table's format version changed from %d to %d", base.iceberg_version,
		                          current.iceberg_version));
	}
	if (base.GetCurrentSchemaId() != current.GetCurrentSchemaId()) {
		refuse(StringUtil::Format("the table's schema changed (schema %d, the manifests were written with %d)",
		                          current.GetCurrentSchemaId(), base.GetCurrentSchemaId()));
	}
	if (base.default_spec_id != current.default_spec_id) {
		refuse(StringUtil::Format("the table's partition spec changed (spec %d, the manifests were written with %d)",
		                          current.default_spec_id, base.default_spec_id));
	}
	auto &base_specs = base.GetPartitionSpecs();
	auto &current_specs = current.GetPartitionSpecs();
	auto base_spec = base_specs.find(base.default_spec_id);
	auto current_spec = current_specs.find(current.default_spec_id);
	if (base_spec == base_specs.end() || current_spec == current_specs.end() ||
	    !base_spec->second.Equals(current_spec->second, true)) {
		refuse(StringUtil::Format("the table's partition spec %d is not the one the manifests were written with",
		                          current.default_spec_id));
	}
}

unique_ptr<FunctionData> WriteManifestListBind(ClientContext &context, TableFunctionBindInput &input,
                                               vector<LogicalType> &return_types, vector<Identifier> &names) {
	if (input.input_table_types != IcebergWrittenManifest::Types()) {
		throw BinderException("iceberg_write_manifest_list takes the rows of iceberg_copy_to_manifest");
	}
	auto result = make_uniq<IcebergManifestFunctionData>();
	result->metadata = LoadMetadata(context, input, "iceberg_write_manifest_list", result->metadata_path);
	for (auto &entry : input.named_parameters) {
		if (entry.first != "written_against") {
			throw InternalException("iceberg_write_manifest_list: unhandled named parameter '%s'",
			                        entry.first.GetIdentifierName());
		}
		if (entry.second.IsNull()) {
			throw BinderException("iceberg_write_manifest_list: 'written_against' cannot be NULL");
		}
		// a retry: the manifests were written against an older version of the table
		auto base_path = entry.second.GetValue<string>();
		auto base = IcebergCatalogLookup::ResolveTableMetadata(context, base_path, IcebergOptions()).metadata;
		VerifyRebase(*base, base_path, *result->metadata, result->metadata_path);
	}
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
	vector<IcebergWrittenManifest> manifests;
};

unique_ptr<GlobalTableFunctionState> WriteManifestListInitGlobal(ClientContext &context,
                                                                 TableFunctionInitInput &input) {
	return make_uniq<WriteManifestListGlobalState>();
}

unique_ptr<LocalTableFunctionState> WriteManifestListInitLocal(ExecutionContext &context, TableFunctionInitInput &input,
                                                               GlobalTableFunctionState *global_state) {
	return make_uniq<WriteManifestListLocalState>();
}

OperatorResultType WriteManifestListFunction(ExecutionContext &context, TableFunctionInput &data, DataChunk &input,
                                             DataChunk &output) {
	auto &state = data.local_state->Cast<WriteManifestListLocalState>();
	for (idx_t row = 0; row < input.size(); row++) {
		state.manifests.push_back(IcebergWrittenManifest::FromChunk(input, row));
	}
	output.SetChildCardinality(0);
	return OperatorResultType::NEED_MORE_INPUT;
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
	add_snapshot.add_snapshot_update->snapshot = snapshot.ToRESTObject(metadata);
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
	if (state.manifests.empty()) {
		// nothing was written: no snapshot
		output.SetChildCardinality(0);
		return OperatorFinalizeResultType::FINISHED;
	}
	{
		lock_guard<mutex> guard(global_state.lock);
		if (global_state.written) {
			// one thread per pipeline is not one call: an input of several pipelines (a UNION ALL) finalizes once
			// per pipeline, and each part would be a snapshot of its own
			throw InvalidInputException(
			    "iceberg_write_manifest_list: its input reached it in several parts (e.g. the branches of a UNION "
			    "ALL), "
			    "which would be separate snapshots. Materialize the input first, e.g. WITH manifests AS MATERIALIZED "
			    "(...) SELECT * FROM iceberg_write_manifest_list((SELECT * FROM manifests), ...)");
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
		manifest_list::LoadManifestFiles(snapshot_info, metadata, client, existing_manifests);
	}
	auto sequence_number = IcebergSnapshot::NextSequenceNumber(metadata.last_sequence_number);
	// V3: the new manifests get the row ids from the table's next-row-id on
	IcebergRowIdAllocator row_ids(metadata.next_row_id ? *metadata.next_row_id : 0);
	vector<string> written_files;
	// appending data files, deleting rows (delete files only) or both
	bool adds_data = false;
	bool adds_deletes = false;
	for (auto &manifest : state.manifests) {
		if (manifest.content == IcebergManifestContentType::DELETE) {
			adds_deletes = true;
		} else {
			adds_data = true;
		}
	}
	auto operation = !adds_deletes ? IcebergSnapshotOperationType::APPEND
	                 : adds_data   ? IcebergSnapshotOperationType::OVERWRITE
	                               : IcebergSnapshotOperationType::DELETE;
	IcebergSnapshotWriter writer(client, metadata, metadata.GetCurrentSchemaId(), operation, sequence_number, row_ids,
	                             written_files, parent);
	for (auto &manifest : existing_manifests) {
		writer.AddExistingManifest(std::move(manifest));
	}
	int64_t added_rows = 0;
	for (auto &manifest : state.manifests) {
		if (manifest.content != IcebergManifestContentType::DELETE) {
			added_rows += manifest.added_rows_count;
		}
		writer.AddWrittenManifest(manifest);
	}
	auto written = std::move(writer).Finish();
	auto &snapshot = written.snapshot;

	output.data[0].Append(Value::BIGINT(snapshot.snapshot_id));
	output.data[1].Append(Value::BIGINT(sequence_number));
	output.data[2].Append(Value(snapshot.manifest_list));
	output.data[3].Append(Value::BIGINT(added_rows));
	output.data[4].Append(Value(CreateCommitRequest(metadata, parent, snapshot)));
	output.SetChildCardinality(1);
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

PhysicalOperator &IcebergFunctions::PlanCopyToManifest(ClientContext &context, PhysicalPlanGenerator &planner,
                                                       PhysicalOperator &copy, const string &table_name,
                                                       shared_ptr<const IcebergTableMetadata> metadata,
                                                       bool remove_files_on_error) {
	if (metadata->iceberg_version < 2 || metadata->iceberg_version > 3) {
		throw InternalException("iceberg_copy_to_manifest planned for a V%d table", metadata->iceberg_version);
	}
	auto function = *GetIcebergCopyToManifestFunction().GetFunctionByOffset(0);
	// the bind data CopyToManifestBind creates, for the transaction's own version of the table
	auto bind_data = make_uniq<IcebergManifestFunctionData>();
	bind_data->metadata_path = table_name;
	bind_data->metadata = std::move(metadata);
	bind_data->keep_entries = true;
	bind_data->remove_files_on_error = remove_files_on_error;
	auto return_types = IcebergWrittenManifest::Types();
	vector<ColumnIndex> column_ids;
	for (idx_t i = 0; i < return_types.size(); i++) {
		column_ids.emplace_back(i);
	}
	BoundTableFunction bound_function(function);
	auto &in_out = planner.Make<PhysicalTableInOutFunction>(
	    return_types, std::move(bound_function), cow_ptr<FunctionData>(std::move(bind_data)), std::move(column_ids),
	    vector<idx_t>(), nullptr, copy.estimated_cardinality, vector<column_t>());
	in_out.children.push_back(copy);
	return in_out;
}

TableFunctionSet IcebergFunctions::GetIcebergWriteManifestListFunction() {
	TableFunction function("iceberg_write_manifest_list",
	                       FunctionSignature()
	                           .AddPositionalOnly("input", LogicalType::TABLE)
	                           .AddPositionalOnly("metadata", LogicalType::VARCHAR),
	                       nullptr, WriteManifestListBind, WriteManifestListInitGlobal, WriteManifestListInitLocal);
	// the metadata.json the manifests were written against, when the snapshot is built on a newer version (a retry)
	function.GetSignature().WithTypedKwargs(
	    "options", [&](TypedKwargs &options) { options.Add("written_against", LogicalType::VARCHAR); });
	function.in_out_function = WriteManifestListFunction;
	function.in_out_function_final = WriteManifestListFinal;
	TableFunctionSet set("iceberg_write_manifest_list");
	set.AddFunction(function);
	return set;
}

} // namespace duckdb
