#include "functions/ducklake_table_functions.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "storage/ducklake_file_format.hpp"

namespace duckdb {

struct DuckLakeRegisterFileFormatData final : public TableFunctionData {
	DuckLakeRegisterFileFormatData(string name_p, string descriptor_p, bool replace_p)
	    : name(std::move(name_p)), descriptor(std::move(descriptor_p)), replace(replace_p) {
	}

	string name;
	string descriptor;
	bool replace;
};

static unique_ptr<FunctionData> DuckLakeRegisterFileFormatBind(ClientContext &context, TableFunctionBindInput &input,
                                                               vector<LogicalType> &return_types,
                                                               vector<Identifier> &names) {
	for (auto &value : input.inputs) {
		if (value.IsNull()) {
			throw InvalidInputException("ducklake_register_file_format does not accept NULL arguments");
		}
	}
	bool replace = true;
	Value replace_value;
	if (DuckLakeTableFunctionUtil::TryGetNonNullOption(input, "replace", "boolean", replace_value)) {
		replace = BooleanValue::Get(replace_value);
	}
	return_types.push_back(LogicalType::BOOLEAN);
	names.push_back("Success");
	return make_uniq<DuckLakeRegisterFileFormatData>(StringValue::Get(input.inputs[0]),
	                                                 StringValue::Get(input.inputs[1]), replace);
}

static void DuckLakeRegisterFileFormatExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &bind_data = data_p.bind_data->Cast<DuckLakeRegisterFileFormatData>();
	DuckLakeFileFormats::Get(*context.db).Register(bind_data.name, bind_data.descriptor, bind_data.replace);
}

DuckLakeRegisterFileFormatFunction::DuckLakeRegisterFileFormatFunction()
    : TableFunction("ducklake_register_file_format",
                    FunctionSignature()
                        .AddPositionalOnly("name", LogicalType::VARCHAR)
                        .AddPositionalOnly("descriptor", LogicalType::VARCHAR),
                    DuckLakeRegisterFileFormatExecute, DuckLakeRegisterFileFormatBind) {
	GetSignature().WithTypedKwargs("options",
	                               [&](TypedKwargs &options) { options.Add("replace", LogicalType::BOOLEAN); });
}

} // namespace duckdb
