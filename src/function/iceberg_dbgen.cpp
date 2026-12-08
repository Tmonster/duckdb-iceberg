#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/parser/keyword_helper.hpp"
#include "duckdb/planner/binder.hpp"

#include "function/iceberg_functions.hpp"

namespace duckdb {

namespace {

static constexpr const char *TPCH_TABLES[] = {"region", "nation",   "supplier", "customer",
                                              "part",   "partsupp", "orders",   "lineitem"};

struct IcebergDBGenBindData : public TableFunctionData {
	double sf = 0;
	int64_t inserts = 1;
	string catalog;
	string schema;
	string suffix;
	bool overwrite = false;
};

struct IcebergDBGenResult {
	string table_name;
	int64_t row_count;
	int64_t insert_count;
};

struct IcebergDBGenGlobalState : public GlobalTableFunctionState {
	~IcebergDBGenGlobalState() override {
		if (connection && !scratch_catalog.empty()) {
			try {
				connection->Query("DETACH DATABASE IF EXISTS " + KeywordHelper::WriteOptionallyQuoted(scratch_catalog));
			} catch (...) { // NOLINT: best-effort cleanup
			}
		}
	}

	unique_ptr<Connection> connection;
	string scratch_catalog;
	bool generated = false;
	vector<IcebergDBGenResult> results;
	idx_t offset = 0;
};

static unique_ptr<QueryResult> RunQuery(Connection &connection, const string &query) {
	auto result = connection.Query(query);
	if (result->HasError()) {
		result->ThrowError("iceberg_dbgen: ");
	}
	return std::move(result);
}

static int64_t QueryCount(Connection &connection, const string &query) {
	auto result = RunQuery(connection, query);
	auto chunk = result->Fetch();
	if (!chunk || chunk->size() != 1) {
		throw InternalException("iceberg_dbgen: count query returned no rows");
	}
	return chunk->GetValue(0, 0).GetValue<int64_t>();
}

static unique_ptr<FunctionData> IcebergDBGenBind(ClientContext &context, TableFunctionBindInput &input,
                                                 vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto result = make_uniq<IcebergDBGenBindData>();
	result->catalog = DatabaseManager::GetDefaultDatabase(context).GetIdentifierName();
	result->schema = ClientData::Get(context).catalog_search_path->GetDefault().GetSchema().GetIdentifierName();

	bool catalog_set = false;
	bool schema_set = false;
	for (auto &kv : input.named_parameters) {
		if (kv.second.IsNull()) {
			throw BinderException("iceberg_dbgen: cannot use NULL as function argument");
		}
		auto &name = kv.first;
		if (name == "sf") {
			result->sf = DoubleValue::Get(kv.second);
		} else if (name == "inserts") {
			result->inserts = BigIntValue::Get(kv.second);
		} else if (name == "catalog") {
			result->catalog = StringValue::Get(kv.second);
			catalog_set = true;
		} else if (name == "schema") {
			result->schema = StringValue::Get(kv.second);
			schema_set = true;
		} else if (name == "suffix") {
			result->suffix = StringValue::Get(kv.second);
		} else if (name == "overwrite") {
			result->overwrite = BooleanValue::Get(kv.second);
		}
	}
	if (result->sf < 0) {
		throw InvalidInputException("iceberg_dbgen: sf must be non-negative");
	}
	if (result->inserts < 1) {
		throw InvalidInputException("iceberg_dbgen: inserts must be at least 1");
	}

	auto &catalog = Catalog::GetCatalog(context, Identifier(result->catalog));
	if (catalog.GetCatalogType() != "iceberg") {
		throw InvalidInputException("iceberg_dbgen: catalog '%s' is not an attached Iceberg catalog", result->catalog);
	}
	if (catalog_set && !schema_set) {
		auto default_schema = catalog.GetDefaultSchema();
		if (!default_schema) {
			throw InvalidInputException("iceberg_dbgen: catalog '%s' has no default schema, pass schema=...",
			                            result->catalog);
		}
		result->schema = default_schema->GetIdentifierName();
	}
	if (input.binder) {
		DatabaseModificationType modification;
		modification |= DatabaseModificationType::CREATE_CATALOG_ENTRY;
		modification |= DatabaseModificationType::INSERT_DATA;
		input.binder->GetStatementProperties().RegisterDBModify(catalog, context, modification);
	}

	names.emplace_back("table_name");
	return_types.emplace_back(LogicalType::VARCHAR);
	names.emplace_back("row_count");
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("inserts");
	return_types.emplace_back(LogicalType::BIGINT);
	return std::move(result);
}

static unique_ptr<GlobalTableFunctionState> IcebergDBGenInit(ClientContext &context, TableFunctionInitInput &input) {
	auto result = make_uniq<IcebergDBGenGlobalState>();
	auto &db = DatabaseInstance::GetDatabase(context);
	if (!db.ExtensionIsLoaded("tpch")) {
		ExtensionHelper::AutoLoadExtension(context, "tpch");
	}
	result->connection = make_uniq<Connection>(db);
	return std::move(result);
}

static void Generate(const IcebergDBGenBindData &data, IcebergDBGenGlobalState &state) {
	auto &connection = *state.connection;
	auto scratch_name = "__iceberg_dbgen_" + StringUtil::Replace(UUID::ToString(UUID::GenerateRandomUUID()), "-", "");
	RunQuery(connection, "ATTACH ':memory:' AS " + scratch_name);
	state.scratch_catalog = scratch_name;
	RunQuery(connection, StringUtil::Format("CALL dbgen(sf=%s, catalog=%s)", to_string(data.sf),
	                                        KeywordHelper::WriteQuoted(scratch_name)));

	auto target_prefix =
	    KeywordHelper::WriteOptionallyQuoted(data.catalog) + "." + KeywordHelper::WriteOptionallyQuoted(data.schema);
	for (auto table : TPCH_TABLES) {
		auto source = scratch_name + ".main." + table;
		auto target = target_prefix + "." + KeywordHelper::WriteOptionallyQuoted(table + data.suffix);
		if (data.overwrite) {
			RunQuery(connection, "DROP TABLE IF EXISTS " + target);
		}
		// Each statement autocommits, so every batch becomes its own Iceberg snapshot.
		RunQuery(connection, "CREATE TABLE " + target + " AS SELECT * FROM " + source + " LIMIT 0");

		auto row_count = QueryCount(connection, "SELECT count(*) FROM " + source);
		int64_t insert_count = 0;
		for (int64_t i = 0; i < data.inserts; i++) {
			auto begin = row_count * i / data.inserts;
			auto end = row_count * (i + 1) / data.inserts;
			if (begin == end) {
				continue;
			}
			RunQuery(connection, StringUtil::Format("INSERT INTO %s SELECT * FROM %s WHERE rowid >= %d AND rowid < %d",
			                                        target, source, begin, end));
			insert_count++;
		}
		state.results.push_back(IcebergDBGenResult {table + data.suffix, row_count, insert_count});
		RunQuery(connection, "DROP TABLE " + source);
	}
}

static void IcebergDBGenFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.bind_data->Cast<IcebergDBGenBindData>();
	auto &state = data_p.global_state->Cast<IcebergDBGenGlobalState>();
	if (!state.generated) {
		state.generated = true;
		Generate(data, state);
	}
	idx_t count = 0;
	while (state.offset < state.results.size() && count < STANDARD_VECTOR_SIZE) {
		auto &entry = state.results[state.offset++];
		output.SetValue(0, count, Value(entry.table_name));
		output.SetValue(1, count, Value::BIGINT(entry.row_count));
		output.SetValue(2, count, Value::BIGINT(entry.insert_count));
		count++;
	}
	output.SetCardinality(count);
}

} // namespace

TableFunctionSet IcebergFunctions::GetIcebergDBGenFunction() {
	TableFunctionSet function_set("iceberg_dbgen");
	TableFunction fun("iceberg_dbgen", {}, IcebergDBGenFunction, IcebergDBGenBind, IcebergDBGenInit);
	fun.GetSignature().WithTypedKwargs("options", [](TypedKwargs &options) {
		options.Add("sf", LogicalType::DOUBLE)
		    .Add("inserts", LogicalType::BIGINT)
		    .Add("catalog", LogicalType::VARCHAR)
		    .Add("schema", LogicalType::VARCHAR)
		    .Add("suffix", LogicalType::VARCHAR)
		    .Add("overwrite", LogicalType::BOOLEAN);
	});
	function_set.AddFunction(fun);
	return function_set;
}

} // namespace duckdb
