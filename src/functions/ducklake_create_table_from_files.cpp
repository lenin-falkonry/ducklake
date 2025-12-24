#include "functions/ducklake_table_functions.hpp"
#include "storage/ducklake_transaction.hpp"
#include "functions/ducklake_file_processor.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/catalog/catalog.hpp"

namespace duckdb {

struct DuckLakeCreateTableFromFilesData : public TableFunctionData {
	DuckLakeCreateTableFromFilesData(Catalog &catalog) : catalog(catalog) {
	}

	Catalog &catalog;
	string schema_name;
	string table_name;
	vector<string> globs;
	bool allow_missing = true; // Default to true for creation?
	bool ignore_extra_columns = true; // Default to true?
	HivePartitioningType hive_partitioning = HivePartitioningType::AUTOMATIC;
};

static unique_ptr<FunctionData> DuckLakeCreateTableFromFilesBind(ClientContext &context, TableFunctionBindInput &input,
                                                                 vector<LogicalType> &return_types,
                                                                 vector<string> &names) {
	auto &catalog = BaseMetadataFunction::GetCatalog(context, input.inputs[0]);
	string schema_name = DEFAULT_SCHEMA;
	string table_name;

	if (input.inputs[1].IsNull()) {
		throw InvalidInputException("Table name cannot be NULL");
	}
	table_name = StringValue::Get(input.inputs[1]);
	
	// Handle schema in table name (e.g. "schema.table")? 
    // Usually arguments are "catalog", "table". Schema is optional named arg?
	// Existing add_files uses named arg 'schema'.
	if (input.named_parameters.find("schema") != input.named_parameters.end()) {
		schema_name = StringValue::Get(input.named_parameters["schema"]);
	}

	auto result = make_uniq<DuckLakeCreateTableFromFilesData>(catalog);
	result->schema_name = schema_name;
	result->table_name = table_name;

	auto &file_list = input.inputs[2];
	if (file_list.IsNull()) {
		throw InvalidInputException("File list cannot be NULL");
	}
	if (file_list.type() == LogicalType::VARCHAR) {
		result->globs.push_back(StringValue::Get(file_list));
	} else if (file_list.type() == LogicalType::LIST(LogicalType::VARCHAR)) {
		auto paths = ListValue::GetChildren(file_list);
		for (const auto &path : paths) {
			result->globs.push_back(StringValue::Get(path));
		}
	} else {
		throw InvalidInputException("File list must be a string or a list of strings");
	}

	for (auto &entry : input.named_parameters) {
		auto lower = StringUtil::Lower(entry.first);
		if (lower == "allow_missing") {
			result->allow_missing = BooleanValue::Get(entry.second);
		} else if (lower == "ignore_extra_columns") {
			result->ignore_extra_columns = BooleanValue::Get(entry.second);
		} else if (lower == "hive_partitioning") {
			result->hive_partitioning =
			    BooleanValue::Get(entry.second) ? HivePartitioningType::YES : HivePartitioningType::NO;
		} else if (lower != "schema") {
			throw InternalException("Unknown named parameter %s for create_from_files", entry.first);
		}
	}

	names.emplace_back("success");
	return_types.emplace_back(LogicalType::BOOLEAN);
	return std::move(result);
}

struct DuckLakeCreateTableFromFilesState : public GlobalTableFunctionState {
	bool finished = false;
};

static unique_ptr<GlobalTableFunctionState> DuckLakeCreateTableFromFilesInit(ClientContext &context,
                                                                             TableFunctionInitInput &input) {
	return make_uniq<DuckLakeCreateTableFromFilesState>();
}

static void DuckLakeCreateTableFromFilesExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &state = data_p.global_state->Cast<DuckLakeCreateTableFromFilesState>();
	if (state.finished) {
		return;
	}

	auto &bind_data = data_p.bind_data->Cast<DuckLakeCreateTableFromFilesData>();
	
	// 1. Infer Schema
	// Construct a query to get schema from files
	string file_list_sql;
	for (size_t i = 0; i < bind_data.globs.size(); i++) {
		if (i > 0) file_list_sql += ", ";
		file_list_sql += SQLString(bind_data.globs[i]);
	}
	
	// Use DESCRIBE SELECT * FROM parquet_scan(...)
	string describe_query = "SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM parquet_scan([" + file_list_sql + "]))";
	
	auto describe_result = context.Query(describe_query, false);
	if (!describe_result || describe_result->HasError()) {
		throw InvalidInputException("Failed to infer schema from files: %s", describe_result ? describe_result->GetError() : "Unknown error");
	}
	
	string create_columns;
	for (auto &row : *describe_result) {
		string col_name = row.GetValue(0).ToString();
		string col_type = row.GetValue(1).ToString();
		if (!create_columns.empty()) create_columns += ", ";
		create_columns += SQLIdentifier(col_name) + " " + col_type;
	}
	
	if (create_columns.empty()) {
		throw InvalidInputException("No columns found in files");
	}

	// 2. Create Table
	// We need to use the fully qualified ducklake name: "catalog.schema.table"
    // bind_data.catalog.GetName() gives the catalog name (e.g. "ducklake", "my_ducklake")
	string catalog_name = bind_data.catalog.GetName();
	string full_table_name = SQLIdentifier(catalog_name) + "." + SQLIdentifier(bind_data.schema_name) + "." + SQLIdentifier(bind_data.table_name);
	
	string create_sql = "CREATE TABLE " + full_table_name + " (" + create_columns + ")";
	// context.Query executes as the user.
	auto create_result = context.Query(create_sql, false);
	if (!create_result || create_result->HasError()) {
		throw InvalidInputException("Failed to create table: %s. Query: %s", create_result ? create_result->GetError() : "Unknown error", create_sql);
	}

	// 3. Add Files
	// Now get the table entry.
	// We need to fetch it again because we just created it.
	auto entry = bind_data.catalog.GetEntry<TableCatalogEntry>(context, bind_data.schema_name, bind_data.table_name, OnEntryNotFound::THROW_EXCEPTION);
	auto &table = entry->Cast<DuckLakeTableEntry>();
    
    // Get transaction for DuckLake
    auto &transaction = DuckLakeTransaction::Get(context, bind_data.catalog);

	DuckLakeFileProcessor processor(transaction, table, bind_data.allow_missing,
	                                bind_data.ignore_extra_columns, bind_data.hive_partitioning);
	auto files_to_add = processor.AddFiles(bind_data.globs);
	
	// add the files
	transaction.AppendFiles(table.GetTableId(), std::move(files_to_add));

	output.SetCardinality(1);
	output.SetValue(0, 0, Value::BOOLEAN(true));
	state.finished = true;
}

TableFunctionSet DuckLakeCreateTableFromFilesFunction::GetFunctions() {
	TableFunctionSet set("ducklake_create_table_from_files");
	vector<LogicalType> at_types {LogicalType::VARCHAR, LogicalType::LIST(LogicalType::VARCHAR)};
	for (auto &type : at_types) {
		TableFunction function("ducklake_create_table_from_files", {LogicalType::VARCHAR, LogicalType::VARCHAR, type},
		                       DuckLakeCreateTableFromFilesExecute, DuckLakeCreateTableFromFilesBind, DuckLakeCreateTableFromFilesInit);
		function.named_parameters["allow_missing"] = LogicalType::BOOLEAN;
		function.named_parameters["ignore_extra_columns"] = LogicalType::BOOLEAN;
		function.named_parameters["hive_partitioning"] = LogicalType::BOOLEAN;
		function.named_parameters["schema"] = LogicalType::VARCHAR;
		set.AddFunction(function);
	}
	return set;
}

} // namespace duckdb
