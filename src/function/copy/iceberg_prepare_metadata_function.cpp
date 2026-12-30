//===----------------------------------------------------------------------===//
// iceberg_prepare_metadata(base_metadata, commit_request)
//
// Prepares the publication of a table change for catalogs that store a pointer to each table's current metadata
// file (Glue's UpdateTable, a Hive metastore) instead of accepting REST commits. It does what an Iceberg REST server
// does on 'POST .../tables/{table}', short of publishing: the commit request's requirements are checked against the
// base metadata, its updates are applied, and the result is written as the next metadata file, next to the base.
//
//   base_metadata    the pinned metadata.json the change was prepared against (not a table name: the version must
//                    be exact)
//   commit_request   a REST CommitTableRequest, e.g. the commit_request of iceberg_write_manifest_list
//
// One row (version 1 of the contract):
//   base_metadata_location VARCHAR   the base it was applied to
//   table_uuid VARCHAR               the table's uuid
//   metadata_location VARCHAR        the new metadata file to publish
//   snapshot_id BIGINT               the table's current snapshot after the change (NULL if it has none)
//   created_files VARCHAR[]          the files this call created, which are the caller's to remove if it abandons
//                                    the attempt (not after an uncertain publication)
//
// Nothing is published: the catalog swaps its pointer from base_metadata_location to metadata_location with its own
// conditional update (a version token, the expected old pointer). A failed requirement throws before any file is
// written. The new metadata file does not change the table until the catalog publishes it.
//===----------------------------------------------------------------------===//

#include "duckdb/common/file_system.hpp"
#include "duckdb/common/json_document.hpp"
#include "duckdb/function/table_function.hpp"

#include "catalog/metastore/iceberg_metastore_backend.hpp"
#include "catalog/transaction/iceberg_client_commit.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "function/iceberg_functions.hpp"
#include "rest_catalog/objects/commit_table_request.hpp"
#include "storage/metadata/iceberg_table_metadata_io.hpp"

namespace duckdb {

namespace {

struct PrepareMetadataBindData : public TableFunctionData {
	string base_metadata_location;
	string commit_request;
};

unique_ptr<FunctionData> PrepareMetadataBind(ClientContext &context, TableFunctionBindInput &input,
                                             vector<LogicalType> &return_types, vector<Identifier> &names) {
	if (input.inputs.size() != 2 || input.inputs[0].IsNull() || input.inputs[1].IsNull()) {
		throw BinderException("iceberg_prepare_metadata(base_metadata, commit_request) needs the path of the base "
		                      "metadata.json and a commit request");
	}
	auto result = make_uniq<PrepareMetadataBindData>();
	result->base_metadata_location = input.inputs[0].GetValue<string>();
	result->commit_request = input.inputs[1].GetValue<string>();
	names = {Identifier("base_metadata_location"), Identifier("table_uuid"), Identifier("metadata_location"),
	         Identifier("snapshot_id"), Identifier("created_files")};
	return_types = {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BIGINT,
	                LogicalType::LIST(LogicalType::VARCHAR)};
	return std::move(result);
}

struct PrepareMetadataGlobalState : public GlobalTableFunctionState {
	//! The metadata file is written once per execution, when the function first produces its row
	bool finished = false;
	idx_t MaxThreads() const override {
		return 1;
	}
};

unique_ptr<GlobalTableFunctionState> PrepareMetadataInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<PrepareMetadataGlobalState>();
}

void PrepareMetadataFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<PrepareMetadataBindData>();
	auto &state = data.global_state->Cast<PrepareMetadataGlobalState>();
	if (state.finished) {
		output.SetChildCardinality(0);
		return;
	}
	state.finished = true;

	auto &base_location = bind_data.base_metadata_location;
	auto base =
	    IcebergTableMetadata::FromTableMetadata(IcebergMetastoreBackend::ReadMetadataFile(context, base_location));

	auto document = JSONDocument::Parse(bind_data.commit_request.c_str(), bind_data.commit_request.size());
	auto request = rest_api_objects::CommitTableRequest::FromJSON(document->GetRoot());
	IcebergTableChange change(IcebergEntryId(IcebergNamespace(), base.table_uuid));
	change.requirements = std::move(request.requirements);
	change.updates = std::move(request.updates);
	if (IcebergClientCommit::CreatesTable(change)) {
		throw InvalidInputException("iceberg_prepare_metadata applies a change to an existing table, not one that "
		                            "creates it (assert-create)");
	}

	// checks the requirements (a TransactionException before anything is written) and applies the updates
	auto metadata = IcebergClientCommit::Apply(&base, change);
	auto &fs = FileSystem::GetFileSystem(context);
	auto metadata_directory = IcebergTableMetadataIO::GetMetadataPath(metadata, fs);
	if (!fs.IsRemoteFile(metadata_directory)) {
		fs.CreateDirectoriesRecursive(metadata_directory);
	}
	auto new_location =
	    IcebergClientCommit::WriteMetadataFile(context, metadata, &base, base_location, metadata_directory);

	output.data[0].Append(Value(base_location));
	output.data[1].Append(Value(metadata.table_uuid));
	output.data[2].Append(Value(new_location));
	output.data[3].Append(metadata.current_snapshot_id ? Value::BIGINT(*metadata.current_snapshot_id)
	                                                   : Value(LogicalType::BIGINT));
	output.data[4].Append(Value::LIST(LogicalType::VARCHAR, {Value(new_location)}));
	output.SetChildCardinality(1);
}

} // namespace

TableFunctionSet IcebergFunctions::GetIcebergPrepareMetadataFunction() {
	TableFunction function("iceberg_prepare_metadata",
	                       FunctionSignature()
	                           .AddPositionalOnly("base_metadata", LogicalType::VARCHAR)
	                           .AddPositionalOnly("commit_request", LogicalType::VARCHAR),
	                       PrepareMetadataFunction, PrepareMetadataBind, PrepareMetadataInitGlobal);
	TableFunctionSet set("iceberg_prepare_metadata");
	set.AddFunction(function);
	return set;
}

} // namespace duckdb
