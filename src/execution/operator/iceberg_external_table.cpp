#include "execution/operator/iceberg_external_table.hpp"

#include "duckdb/common/json_document.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"

#include "common/iceberg_utils.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "core/metadata/manifest/iceberg_manifest_list.hpp"
#include "core/metadata/manifest/iceberg_pending_manifest.hpp"
#include "core/metadata/snapshot/iceberg_snapshot_writer.hpp"
#include "execution/operator/iceberg_insert.hpp"
#include "iceberg_options.hpp"
#include "planning/snapshot/iceberg_snapshot_scan_info.hpp"
#include "rest_catalog/objects/list.hpp"

namespace duckdb {

namespace {

//! INSERT INTO an IcebergExternalTable: collects the files the copy below it writes, and adds them to the table when
//! the statement finishes
class IcebergExternalInsert : public PhysicalOperator {
public:
	IcebergExternalInsert(PhysicalPlan &physical_plan, const vector<LogicalType> &types,
	                      IcebergExternalTable &table)
	    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, types, 1), table(table) {
	}

	IcebergExternalTable &table;

public:
	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override {
		return make_uniq<IcebergInsertGlobalState>(context);
	}
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override {
		auto &global_state = input.global_state.Cast<IcebergInsertGlobalState>();
		global_state.AddFiles(chunk, table.GetMetadataLocation(), table.GetMetadata());
		return SinkResultType::NEED_MORE_INPUT;
	}
	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override {
		auto &global_state = input.global_state.Cast<IcebergInsertGlobalState>();
		vector<IcebergManifestEntry> written_files;
		{
			lock_guard<mutex> guard(global_state.lock);
			written_files = std::move(global_state.written_files);
		}
		table.AddWrittenFiles(context, std::move(written_files));
		return SinkFinalizeType::READY;
	}
	bool IsSink() const override {
		return true;
	}
	bool ParallelSink() const override {
		return false;
	}

	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override {
		auto &global_state = sink_state->Cast<IcebergInsertGlobalState>();
		chunk.data[0].Append(Value::BIGINT(NumericCast<int64_t>(global_state.insert_count.load())));
		chunk.SetChildCardinality(1);
		return SourceResultType::FINISHED;
	}
	bool IsSource() const override {
		return true;
	}

	string GetName() const override {
		return "ICEBERG_EXTERNAL_INSERT";
	}
};

template <class RESTObject>
string ToJSONString(const RESTObject &object) {
	JSONWriter writer;
	writer.SetRoot(object.ToJSON(writer));
	return writer.ToString(JSONWriteFlags::ALLOW_INF_AND_NAN);
}

//! The name of the next metadata.json: <version>-<uuid>.metadata.json, the version one past the current one's
string NextMetadataFileName(const string &current_location) {
	auto file_name = current_location.substr(current_location.find_last_of('/') + 1);
	auto dash = file_name.find('-');
	idx_t version = 0;
	if (dash != string::npos) {
		try {
			version = std::stoull(file_name.substr(0, dash)) + 1;
		} catch (...) {
			version = 0;
		}
	}
	auto version_text = std::to_string(version);
	if (version_text.size() < 5) {
		version_text = string(5 - version_text.size(), '0') + version_text;
	}
	return version_text + "-" + UUID::ToString(UUID::GenerateRandomUUID()) + ".metadata.json";
}

} // namespace

IcebergExternalTable::IcebergExternalTable(ClientContext &context, string metadata_location_p)
    : metadata_location(std::move(metadata_location_p)) {
	metadata = IcebergUtils::ResolveTableMetadata(context, metadata_location, IcebergOptions()).metadata;
}

const IcebergTableMetadata &IcebergExternalTable::GetMetadata() const {
	return *metadata;
}

PhysicalOperator &IcebergExternalTable::PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner,
                                                   LogicalInsert &op, optional_ptr<PhysicalOperator> plan) {
	if (op.return_chunk) {
		throw BinderException("RETURNING clause not yet supported for insertion into Iceberg table");
	}
	if (op.on_conflict_info.action_type != OnConflictAction::THROW) {
		throw BinderException("ON CONFLICT clause not yet supported for insertion into Iceberg table");
	}
	if (metadata->iceberg_version < 2) {
		throw NotImplementedException("Insert into Iceberg V%d tables", metadata->iceberg_version);
	}
	if (metadata->iceberg_version >= 3) {
		// row lineage needs the row ids of the existing manifests, which Stage does not assign yet
		throw NotImplementedException("Insert into Iceberg V%d tables of this catalog", metadata->iceberg_version);
	}
	if (!op.column_index_map.empty()) {
		plan = planner.ResolveDefaultsProjection(op, *plan);
	}
	auto &schema = metadata->GetLatestSchema();
	IcebergCopyInput copy_input(context, *metadata, schema);
	vector<LogicalType> return_types {LogicalType::BIGINT};
	auto &insert = planner.Make<IcebergExternalInsert>(return_types, *this);
	auto &copy = IcebergInsert::PlanCopyForInsert(context, planner, copy_input, plan);
	insert.children.push_back(copy);
	return insert;
}

void IcebergExternalTable::AddWrittenFiles(ClientContext &context, vector<IcebergManifestEntry> files) {
	lock_guard<mutex> guard(lock);
	for (auto &file : files) {
		appended_files.push_back(std::move(file));
	}
}

bool IcebergExternalTable::HasChanges() {
	lock_guard<mutex> guard(lock);
	return !appended_files.empty();
}

vector<string> IcebergExternalTable::GetWrittenDataFiles() {
	lock_guard<mutex> guard(lock);
	vector<string> result;
	for (auto &file : appended_files) {
		result.push_back(file.data_file.file_path);
	}
	return result;
}

IcebergExternalCommit IcebergExternalTable::Stage(ClientContext &context, const vector<string> &namespace_items,
                                                  const string &table_name, bool write_metadata_file) {
	lock_guard<mutex> guard(lock);
	auto &table_metadata = *metadata;
	IcebergExternalCommit result;
	result.previous_metadata_location = metadata_location;

	// the new snapshot keeps the manifests of the current one, and adds one with the appended files
	auto parent = table_metadata.GetLatestSnapshot();
	vector<IcebergManifestListEntry> existing_manifests;
	if (parent) {
		IcebergSnapshotScanInfo snapshot_info;
		snapshot_info.snapshot = parent;
		snapshot_info.schema_id = table_metadata.GetCurrentSchemaId();
		IcebergManifestList::LoadManifestFiles(snapshot_info, table_metadata, context, existing_manifests);
	}
	auto sequence_number = IcebergSnapshot::NextSequenceNumber(table_metadata.last_sequence_number);
	IcebergRowIdAllocator row_ids(table_metadata.next_row_id ? *table_metadata.next_row_id : 0);
	IcebergSnapshotWriter writer(context, table_metadata, table_metadata.GetCurrentSchemaId(),
	                             IcebergSnapshotOperationType::APPEND, sequence_number, row_ids,
	                             result.written_files, parent);
	for (auto &manifest : existing_manifests) {
		writer.AddExistingManifest(std::move(manifest));
	}
	if (!appended_files.empty()) {
		writer.WriteManifest(IcebergPendingManifest(
		    IcebergManifestMetadata::FromTableMetadata(table_metadata, IcebergManifestContentType::DATA),
		    appended_files));
	}
	auto written = IcebergWrittenSnapshot::Create(std::move(writer));
	auto &snapshot = written.snapshot;

	// the REST commit: the table must still be the one, at the snapshot, the files were written against
	rest_api_objects::CommitTableRequest request;
	request.identifier = rest_api_objects::TableIdentifier();
	request.identifier->_namespace.value = namespace_items;
	request.identifier->name = table_name;

	rest_api_objects::TableRequirement uuid_requirement;
	uuid_requirement.assert_table_uuid = rest_api_objects::AssertTableUUID();
	uuid_requirement.assert_table_uuid->type = "assert-table-uuid";
	uuid_requirement.assert_table_uuid->uuid = table_metadata.table_uuid;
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
	if (table_metadata.refs) {
		auto entry = table_metadata.refs->additional_properties.find("main");
		if (entry != table_metadata.refs->additional_properties.end()) {
			// keep the retention settings of the branch
			main_ref = entry->second.Copy();
		}
	}
	main_ref.snapshot_id = snapshot.snapshot_id;
	rest_api_objects::TableUpdate set_ref;
	set_ref.set_snapshot_ref_update = rest_api_objects::SetSnapshotRefUpdate();
	set_ref.set_snapshot_ref_update->base_update.action = "set-snapshot-ref";
	set_ref.set_snapshot_ref_update->ref_name = "main";
	set_ref.set_snapshot_ref_update->snapshot_reference = main_ref.Copy();
	request.updates.push_back(std::move(set_ref));
	result.commit_request = ToJSONString(request);

	if (write_metadata_file) {
		// the same changes applied to the metadata, for catalogs that swap a pointer to the metadata.json
		auto new_metadata = table_metadata.Copy();
		new_metadata.metadata_log.emplace_back(metadata_location, table_metadata.last_updated_ms);
		new_metadata.last_updated_ms = snapshot.timestamp_ms;
		new_metadata.last_sequence_number = sequence_number;
		new_metadata.current_snapshot_id = snapshot.snapshot_id;
		new_metadata.snapshot_log.emplace_back(snapshot.snapshot_id, snapshot.timestamp_ms);
		if (!new_metadata.refs) {
			new_metadata.refs = rest_api_objects::SnapshotReferences();
		}
		new_metadata.refs->additional_properties["main"] = std::move(main_ref);
		new_metadata.snapshots.emplace(snapshot.snapshot_id, std::move(snapshot));
		auto &fs = FileSystem::GetFileSystem(context);
		result.metadata_location =
		    fs.JoinPath(new_metadata.GetMetadataPath(fs), NextMetadataFileName(metadata_location));
		result.written_files.push_back(result.metadata_location);
		new_metadata.WriteMetadata(context, result.metadata_location);
	}
	return result;
}

} // namespace duckdb
