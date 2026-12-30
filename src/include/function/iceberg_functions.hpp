//===----------------------------------------------------------------------===//
//                         DuckDB
//
// iceberg_functions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/parser/parsed_data/create_copy_function_info.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/parser/parsed_data/create_table_function_info.hpp"

namespace duckdb {
class ExtensionLoader;
class PhysicalOperator;
class PhysicalPlanGenerator;
struct IcebergTableMetadata;

class IcebergFunctions {
public:
	static vector<TableFunctionSet> GetTableFunctions(ExtensionLoader &loader);
	static vector<ScalarFunctionSet> GetScalarFunctions();
	static TableFunctionSet GetIcebergDeletesScanFunction(ClientContext &context);
	static CopyFunction GetMumblingCopyFunction();
	//! Plans iceberg_copy_to_manifest on the statistics rows of `copy`, against `metadata`: how Iceberg's own INSERT
	//! writes its manifest, as other catalogs do by planning the function by name
	static PhysicalOperator &PlanCopyToManifest(ClientContext &context, PhysicalPlanGenerator &planner,
	                                            PhysicalOperator &copy, const string &table_name,
	                                            shared_ptr<const IcebergTableMetadata> metadata,
	                                            bool remove_files_on_error);

private:
	static TableFunctionSet GetReadMumblingFunction();
	static ScalarFunctionSet GetIcebergBucketFunction();
	static ScalarFunctionSet GetIcebergTruncateFunction();
	static ScalarFunctionSet GetIcebergTimestampNsFloorFunction();
	static TableFunctionSet GetIcebergGetCopyOptionsFunction();

	static TableFunctionSet GetIcebergScanPlanFunction();
	static TableFunctionSet GetIcebergScanTasksFunction();
	static TableFunctionSet GetIcebergSnapshotsFunction();
	static TableFunctionSet GetIcebergHistoryFunction();
	static TableFunctionSet GetIcebergRefsFunction();
	static TableFunctionSet GetIcebergPartitionSpecsFunction();
	static TableFunctionSet GetIcebergSchemasFunction();
	static TableFunctionSet GetIcebergPartitionsFunction();
	static TableFunctionSet GetIcebergScanFunction(ExtensionLoader &loader);
	static TableFunctionSet GetIcebergMetadataFunction();
	static TableFunctionSet GetIcebergLoadTableResponseFunction();
	static TableFunctionSet GetIcebergViewMetadataFunction();
	static TableFunctionSet GetIcebergCopyToManifestFunction();
	static TableFunctionSet GetIcebergWriteManifestListFunction();
	static TableFunctionSet GetIcebergCopyToDeleteManifestFunction();
	static TableFunctionSet GetIcebergPrepareMetadataFunction();
	static TableFunctionSet GetIcebergColumnStatsFunction();
	static TableFunctionSet GetIcebergPartitionStatsFunction();
	static TableFunctionSet GetIcebergTableStatsFunction();
	static TableFunctionSet GetIcebergPartitionStatisticsFunction();
	static TableFunctionSet GetIcebergManifestsFunction();
	static TableFunctionSet GetIcebergFilesFunction();
	static TableFunctionSet GetIcebergToDuckLakeFunction();
	static TableFunctionSet GetIcebergTablePropertiesFunctions();
	static TableFunctionSet SetIcebergTablePropertiesFunctions();
	static TableFunctionSet RemoveIcebergTablePropertiesFunctions();
	static TableFunctionSet GetIcebergSchemaPropertiesFunctions();
	static TableFunctionSet SetIcebergSchemaPropertiesFunctions();
	static TableFunctionSet RemoveIcebergSchemaPropertiesFunctions();
	static TableFunctionSet GetIcebergExpireSnapshotsFunction();
	static TableFunctionSet GetIcebergRemoveOrphanFilesFunction();
	static TableFunctionSet GetIcebergRewriteDataFilesFunction();
	static TableFunctionSet GetIcebergRewritePositionDeleteFilesFunction();
	static TableFunctionSet GetIcebergRollbackToSnapshotFunction();
	static TableFunctionSet GetIcebergMoveColumnFunction();
};

} // namespace duckdb
