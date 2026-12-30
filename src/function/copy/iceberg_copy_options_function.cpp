//===----------------------------------------------------------------------===//
// iceberg_get_copy_options(<metadata.json or table>)
//
// How Iceberg writes the data files of a table, for catalogs other than Iceberg's own that plan the COPY of an
// INSERT themselves (see iceberg_copy_to_manifest): one row with
//   data_path, format, file_extension       where and as what the data files are written
//   options MAP(VARCHAR, VARIANT)           the COPY options: field_ids (nested too), compression, ...
//   option_types MAP(VARCHAR, VARCHAR)      the type of each option, to cast its VARIANT back to
//   columns LIST(STRUCT(name, type, expression, written))
//                                           the chunk the COPY receives, in order: each column as a SQL expression
//                                           over the table's columns (partition transforms are computed columns,
//                                           not written to the file)
//   partition_columns LIST(INTEGER)         positions in `columns` to partition the output by
//   write_partition_columns BOOLEAN
//   order_by LIST(STRUCT(expression, descending, nulls_first))
//                                           the table's sort order, as SQL over the table's columns
//   file_size_bytes, batch_size, batch_size_bytes
//                                           file rotation and row group sizes from the table properties
// It is computed by the same code that plans Iceberg's own INSERTs (IcebergCopyOptions::Bind).
//===----------------------------------------------------------------------===//

#include "duckdb/function/table_function.hpp"
#include "catalog/iceberg_catalog_lookup.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/planner/bound_result_modifier.hpp"

#include "common/iceberg_utils.hpp"
#include "core/metadata/iceberg_table_metadata.hpp"
#include "execution/operator/copy/iceberg_copy_options.hpp"
#include "function/iceberg_functions.hpp"
#include "iceberg_options.hpp"

namespace duckdb {

namespace {

LogicalType ColumnsType() {
	child_list_t<LogicalType> children;
	children.emplace_back("name", LogicalType::VARCHAR);
	children.emplace_back("type", LogicalType::VARCHAR);
	children.emplace_back("expression", LogicalType::VARCHAR);
	children.emplace_back("written", LogicalType::BOOLEAN);
	return LogicalType::LIST(LogicalType::STRUCT(std::move(children)));
}

LogicalType OrderByType() {
	child_list_t<LogicalType> children;
	children.emplace_back("expression", LogicalType::VARCHAR);
	children.emplace_back("descending", LogicalType::BOOLEAN);
	children.emplace_back("nulls_first", LogicalType::BOOLEAN);
	return LogicalType::LIST(LogicalType::STRUCT(std::move(children)));
}

struct CopyOptionsBindData : public TableFunctionData {
	vector<Value> row;
};

Value OptionalIndex(const optional_idx &value) {
	return value.IsValid() ? Value::BIGINT(NumericCast<int64_t>(value.GetIndex())) : Value(LogicalType::BIGINT);
}

unique_ptr<FunctionData> CopyOptionsBind(ClientContext &context, TableFunctionBindInput &input,
                                         vector<LogicalType> &return_types, vector<Identifier> &names) {
	if (input.inputs.empty() || input.inputs[0].IsNull()) {
		throw BinderException("iceberg_get_copy_options needs a table or the path of its metadata.json");
	}
	auto table = input.inputs[0].GetValue<string>();
	auto metadata = IcebergCatalogLookup::ResolveTableMetadata(context, table, IcebergOptions()).metadata;
	if (metadata->iceberg_version < 2 || metadata->iceberg_version > 3) {
		throw NotImplementedException("iceberg_get_copy_options supports Iceberg V2 and V3 tables, not V%d",
		                              metadata->iceberg_version);
	}
	auto &schema = metadata->GetLatestSchema();
	IcebergCopyInput copy_input(context, *metadata, schema);
	auto copy_options = IcebergCopyOptions::Bind(context, copy_input);

	// the expressions are over the child plan of the COPY: the table's columns, in schema order
	vector<string> input_names;
	for (auto &column : schema.columns) {
		input_names.push_back(column->name);
	}

	vector<Value> option_keys;
	vector<Value> option_values;
	vector<Value> option_types;
	for (auto &option : copy_options.info->options) {
		if (option.second.size() != 1) {
			throw NotImplementedException("Copy option '%s' with %d values", option.first.GetIdentifierName(),
			                              option.second.size());
		}
		option_keys.emplace_back(option.first.GetIdentifierName());
		option_values.push_back(option.second[0].DefaultCastAs(LogicalType::VARIANT()));
		option_types.emplace_back(option.second[0].type().ToString());
	}

	auto partition_column_set =
	    unordered_set<idx_t>(copy_options.partition_columns.begin(), copy_options.partition_columns.end());
	vector<Value> columns;
	for (idx_t i = 0; i < copy_options.names.size(); i++) {
		string expression;
		if (copy_options.projection_list.empty()) {
			// no projection: the column passes the table's column at its position through
			expression = SQLIdentifier::ToString(input_names[i]);
		} else {
			expression = IcebergCopyOptions::ExpressionToSQL(*copy_options.projection_list[i], input_names);
		}
		bool written = copy_options.write_partition_columns || partition_column_set.count(i) == 0;
		child_list_t<Value> column;
		column.emplace_back("name", Value(copy_options.names[i].GetIdentifierName()));
		column.emplace_back("type", Value(copy_options.expected_types[i].ToString()));
		column.emplace_back("expression", Value(expression));
		column.emplace_back("written", Value::BOOLEAN(written));
		columns.push_back(Value::STRUCT(std::move(column)));
	}
	vector<Value> partition_columns;
	for (auto &index : copy_options.partition_columns) {
		partition_columns.push_back(Value::INTEGER(NumericCast<int32_t>(index)));
	}
	vector<Value> order_by;
	for (auto &order : copy_options.order_columns) {
		child_list_t<Value> entry;
		entry.emplace_back("expression", Value(IcebergCopyOptions::ExpressionToSQL(*order.expression, input_names)));
		entry.emplace_back("descending", Value::BOOLEAN(order.type == OrderType::DESCENDING));
		entry.emplace_back("nulls_first", Value::BOOLEAN(order.null_order == OrderByNullType::NULLS_FIRST));
		order_by.push_back(Value::STRUCT(std::move(entry)));
	}

	auto result = make_uniq<CopyOptionsBindData>();
	result->row = {Value(copy_options.file_path),
	               Value(copy_options.info->format),
	               Value(copy_options.file_extension),
	               Value::MAP(LogicalType::VARCHAR, LogicalType::VARIANT(), option_keys, std::move(option_values)),
	               Value::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR, option_keys, std::move(option_types)),
	               Value::LIST(ListType::GetChildType(ColumnsType()), std::move(columns)),
	               Value::LIST(LogicalType::INTEGER, std::move(partition_columns)),
	               Value::BOOLEAN(copy_options.write_partition_columns),
	               Value::LIST(ListType::GetChildType(OrderByType()), std::move(order_by)),
	               Value::BIGINT(NumericCast<int64_t>(copy_options.file_size_bytes)),
	               OptionalIndex(copy_options.batch_size),
	               OptionalIndex(copy_options.batch_size_bytes)};
	names = {Identifier("data_path"),         Identifier("format"),
	         Identifier("file_extension"),    Identifier("options"),
	         Identifier("option_types"),      Identifier("columns"),
	         Identifier("partition_columns"), Identifier("write_partition_columns"),
	         Identifier("order_by"),          Identifier("file_size_bytes"),
	         Identifier("batch_size"),        Identifier("batch_size_bytes")};
	for (auto &value : result->row) {
		return_types.push_back(value.type());
	}
	return std::move(result);
}

struct CopyOptionsState : public GlobalTableFunctionState {
	bool done = false;
};

unique_ptr<GlobalTableFunctionState> CopyOptionsInit(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<CopyOptionsState>();
}

void CopyOptionsFunction(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &state = data.global_state->Cast<CopyOptionsState>();
	if (state.done) {
		output.SetChildCardinality(0);
		return;
	}
	auto &bind_data = data.bind_data->Cast<CopyOptionsBindData>();
	for (idx_t col = 0; col < bind_data.row.size(); col++) {
		output.data[col].Append(bind_data.row[col]);
	}
	output.SetChildCardinality(1);
	state.done = true;
}

} // namespace

TableFunctionSet IcebergFunctions::GetIcebergGetCopyOptionsFunction() {
	TableFunction function("iceberg_get_copy_options",
	                       FunctionSignature().AddPositionalOnly("table", LogicalType::VARCHAR), CopyOptionsFunction,
	                       CopyOptionsBind, CopyOptionsInit);
	TableFunctionSet set("iceberg_get_copy_options");
	set.AddFunction(function);
	return set;
}

} // namespace duckdb
