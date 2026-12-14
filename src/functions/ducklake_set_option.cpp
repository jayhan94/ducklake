#include "functions/ducklake_table_functions.hpp"
#include "common/ducklake_util.hpp"
#include "common/ducklake_version.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_file_format.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_schema_entry.hpp"

namespace duckdb {

static void ValidateCanEnableInlining(const DuckLakeCatalog &catalog, DuckLakeTableEntry &table) {
	DuckLakeUtil::ValidateCanEnableInlining(table.GetColumns(), catalog, table.name);
}

static void ValidateTablesWithoutOverride(const DuckLakeCatalog &catalog,
                                          const vector<reference<DuckLakeTableEntry>> &tables, bool global_scope) {
	for (auto &table_ref : tables) {
		auto &table = table_ref.get();
		SchemaIndex override_scope_id;
		if (global_scope) {
			override_scope_id = table.GetSchemaId();
		}
		string override_val;
		DuckLakeOptionScope scope(override_scope_id, table.GetTableId(), &table.GetTableOptions());
		if (catalog.TryGetScopedConfigOption("data_inlining_row_limit", override_val, scope) &&
		    std::stoull(override_val) == 0) {
			continue;
		}
		ValidateCanEnableInlining(catalog, table);
	}
}

static void ValidateNoReservedInliningColumns(ClientContext &context, DuckLakeCatalog &catalog,
                                              optional_ptr<DuckLakeSchemaEntry> schema,
                                              optional_ptr<DuckLakeTableEntry> table) {
	if (table) {
		ValidateCanEnableInlining(catalog, *table);
	} else if (schema) {
		ValidateTablesWithoutOverride(catalog, DuckLakeBaseMetadataFunction::GetTablesInSchema(context, *schema),
		                              false);
	} else {
		ValidateTablesWithoutOverride(catalog, DuckLakeBaseMetadataFunction::GetTablesInScope(context, catalog, "", ""),
		                              true);
	}
}

static void ValidateDataFileFormatForTable(DuckLakeCatalog &catalog, DuckLakeTransaction &transaction,
                                           DuckLakeTableEntry &table, const DuckLakeFileFormat &format) {
	auto &schema = table.ParentSchema().Cast<DuckLakeSchemaEntry>();
	auto current_format =
	    catalog.GetDataFileFormatName(schema.GetSchemaId(), table.GetTableId(), &table.GetTableOptions(), &transaction);
	if (!StringUtil::CIEquals(current_format, format.GetName()) && table.HasDataFiles(transaction)) {
		throw InvalidInputException("Cannot change data_file_format on table %s because it already contains data files",
		                            table.name);
	}
	format.CheckSupportedTypes(table.GetColumns());
}

static void ValidateDataFileFormatForScope(ClientContext &context, DuckLakeCatalog &catalog,
                                           optional_ptr<DuckLakeSchemaEntry> schema,
                                           optional_ptr<DuckLakeTableEntry> table, const DuckLakeFileFormat &format) {
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	if (table) {
		ValidateDataFileFormatForTable(catalog, transaction, *table, format);
		return;
	}
	bool global_scope = !schema;
	auto tables = schema ? DuckLakeBaseMetadataFunction::GetTablesInSchema(context, *schema)
	                     : DuckLakeBaseMetadataFunction::GetTablesInScope(context, catalog, "", "");
	for (auto &table_ref : tables) {
		auto &entry = table_ref.get();
		SchemaIndex override_scope_id;
		if (global_scope) {
			override_scope_id = entry.ParentSchema().Cast<DuckLakeSchemaEntry>().GetSchemaId();
		}
		string override_val;
		DuckLakeOptionScope scope(override_scope_id, entry.GetTableId(), &entry.GetTableOptions());
		if (catalog.TryGetDataFileFormatOption(override_val, scope, false, &transaction)) {
			continue;
		}
		ValidateDataFileFormatForTable(catalog, transaction, entry, format);
	}
}

struct DuckLakeSetOptionData : public TableFunctionData {
	DuckLakeSetOptionData(DuckLakeCatalog &catalog, DuckLakeConfigOption option_p, string schema_name_p,
	                      string table_name_p)
	    : catalog(catalog), option(std::move(option_p)), schema_name(std::move(schema_name_p)),
	      table_name(std::move(table_name_p)) {
	}

	DuckLakeCatalog &catalog;
	DuckLakeConfigOption option;
	string schema_name;
	string table_name;
};

static unique_ptr<FunctionData> DuckLakeSetOptionBind(ClientContext &context, TableFunctionBindInput &input,
                                                      vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &catalog = DuckLakeBaseMetadataFunction::GetCatalog(context, input);
	catalog.VerifyWritable();
	DuckLakeConfigOption config_option;
	auto &option = config_option.option.key;
	auto &value = config_option.option.value;

	if (input.inputs[1].IsNull()) {
		throw BinderException("Option name cannot be NULL");
	}
	option = StringUtil::Lower(StringValue::Get(input.inputs[1]));
	auto &val = input.inputs[2];

	value = DuckLakeUtil::ParseConfigOptionValue(context, option, val);
	auto schema = DuckLakeTableFunctionUtil::GetStringOption(input, "schema");
	auto table = DuckLakeTableFunctionUtil::GetStringOption(input, "table_name");
	DuckLakeUtil::ValidateConfigOptionScope(option, !schema.empty(), !table.empty());

	optional_ptr<DuckLakeTableEntry> table_entry;
	optional_ptr<DuckLakeSchemaEntry> schema_entry;
	if (!table.empty()) {
		table_entry = DuckLakeBaseMetadataFunction::GetTableEntry(context, catalog, schema, table);
	} else if (!schema.empty()) {
		schema_entry = catalog.ResolveSchema(context, schema).Cast<DuckLakeSchemaEntry>();
	}
	if (option == "data_inlining_row_limit" && std::stoull(value) > 0) {
		ValidateNoReservedInliningColumns(context, catalog, schema_entry, table_entry);
	}
	if (option == "data_file_format") {
		if (!catalog.SupportsCustomDataFileFormats()) {
			ThrowUnsupportedByVersion(catalog.GetDuckLakeVersion(), "the data_file_format option");
		}
		auto format = DuckLakeFileFormats::Get(*context.db).GetFormat(*context.db, value);
		value = format->GetName();
		catalog.CheckDataFileFormatEncryption(*format);
		ValidateDataFileFormatForScope(context, catalog, schema_entry, table_entry, *format);
	}
	if (table_entry) {
		config_option.table_id = table_entry->GetTableId();
		if (IsTransactionLocal(config_option.table_id)) {
			throw NotImplementedException("Settings cannot be set for transaction-local tables");
		}
		if (option == "skip_stats_columns") {
			value = DuckLakeTableEntry::ResolveSkippedStatsColumns(*table_entry, val);
		}
	} else if (schema_entry) {
		config_option.schema_id = schema_entry->GetSchemaId();
		if (config_option.schema_id.IsTransactionLocal()) {
			throw NotImplementedException("Settings cannot be set for transaction-local schemas");
		}
	}

	DuckLakeTableFunctionUtil::SuccessReturnType(return_types, names);
	return make_uniq<DuckLakeSetOptionData>(catalog, std::move(config_option), std::move(schema), std::move(table));
}

void DuckLakeSetOptionExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &bind_data = data_p.bind_data->Cast<DuckLakeSetOptionData>();
	auto option = bind_data.option;
	if (option.option.key == "data_file_format") {
		optional_ptr<DuckLakeTableEntry> table_entry;
		optional_ptr<DuckLakeSchemaEntry> schema_entry;
		if (!bind_data.table_name.empty()) {
			table_entry = DuckLakeBaseMetadataFunction::GetTableEntry(context, bind_data.catalog, bind_data.schema_name,
			                                                          bind_data.table_name);
			option.table_id = table_entry->GetTableId();
			if (IsTransactionLocal(option.table_id)) {
				throw NotImplementedException("Settings cannot be set for transaction-local tables");
			}
		} else if (!bind_data.schema_name.empty()) {
			schema_entry = bind_data.catalog.ResolveSchema(context, bind_data.schema_name).Cast<DuckLakeSchemaEntry>();
			option.schema_id = schema_entry->GetSchemaId();
			if (option.schema_id.IsTransactionLocal()) {
				throw NotImplementedException("Settings cannot be set for transaction-local schemas");
			}
		}
		auto format = DuckLakeFileFormats::Get(*context.db).GetFormat(*context.db, option.option.value);
		option.option.value = format->GetName();
		bind_data.catalog.CheckDataFileFormatEncryption(*format);
		ValidateDataFileFormatForScope(context, bind_data.catalog, schema_entry, table_entry, *format);
	}
	auto &transaction = DuckLakeTransaction::Get(context, bind_data.catalog);
	transaction.SetConfigOption(option);
}

DuckLakeSetOptionFunction::DuckLakeSetOptionFunction()
    : TableFunction("ducklake_set_option",
                    FunctionSignature()
                        .AddPositionalOnly("catalog", LogicalType::VARCHAR)
                        .AddPositionalOnly("option", LogicalType::VARCHAR)
                        .AddPositionalOnly("value", LogicalType::ANY),
                    DuckLakeSetOptionExecute, DuckLakeSetOptionBind) {
	GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("table_name", LogicalType::VARCHAR).Add("schema", LogicalType::VARCHAR);
	});
}

} // namespace duckdb
