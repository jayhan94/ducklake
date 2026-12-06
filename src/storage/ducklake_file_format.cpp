#include "storage/ducklake_file_format.hpp"
#include "common/ducklake_util.hpp"
#include "duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/json_document.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parser/column_list.hpp"
#include "duckdb/parser/parsed_data/copy_info.hpp"
#include "duckdb/storage/storage_extension.hpp"
#include "duckdb/storage/storage_info.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_insert.hpp"
#include "storage/ducklake_scan.hpp"
#include "storage/ducklake_storage.hpp"

namespace duckdb {

static constexpr idx_t MINIMUM_WRITE_FILE_SIZE = 4096;

vector<DuckLakeDataFile> DuckLakeFileFormat::AddExternalFiles(ClientContext &, DuckLakeTransaction &,
                                                              const DuckLakeAddDataFilesData &) const {
	throw NotImplementedException("Adding external \"%s\" data files via ducklake_add_data_files is not supported",
	                              GetName());
}

void DuckLakeFileFormat::CheckSupportedTypes(const ColumnList &columns) const {
	for (auto &col : columns.Logical()) {
		CheckSupportedType(col.Type());
	}
}

const DuckLakeFileFormat &DuckLakeFileFormats::Parquet() {
	return *ParquetPtr();
}

const shared_ptr<const DuckLakeFileFormat> &DuckLakeFileFormats::ParquetPtr() {
	static const shared_ptr<const DuckLakeFileFormat> format = make_shared_ptr<DuckLakeParquetFormat>();
	return format;
}

const string &DuckLakeParquetFormat::GetName() const {
	static const string NAME = "parquet";
	return NAME;
}

const string &DuckLakeParquetFormat::GetExtensionName() const {
	static const string EXTENSION = "parquet";
	return EXTENSION;
}

const char *DuckLakeParquetFormat::GetFileExtension() const {
	return "parquet";
}

bool DuckLakeParquetFormat::FileStatsShowNulls(const LogicalType &type) const {
	// Nested columns have per-field statistics, and Parquet collects none for INTERVAL.
	return !type.IsNested() && type.id() != LogicalTypeId::INTERVAL;
}

static string ParseParquetCompression(ClientContext &, const string &, const Value &val) {
	auto codec = val.DefaultCastAs(LogicalType::VARCHAR).GetValue<string>();
	vector<string> supported_algorithms {"uncompressed", "snappy", "gzip", "zstd", "brotli", "lz4", "lz4_raw"};
	bool found = false;
	for (auto &algorithm : supported_algorithms) {
		if (StringUtil::CIEquals(algorithm, codec)) {
			found = true;
			break;
		}
	}
	if (!found) {
		auto supported = StringUtil::Join(supported_algorithms, ", ");
		throw NotImplementedException("Unsupported codec \"%s\" for parquet, supported options are %s", codec,
		                              supported);
	}
	return StringUtil::Lower(codec);
}

static string ParseParquetVersion(ClientContext &, const string &, const Value &val) {
	auto version = val.DefaultCastAs(LogicalType::UBIGINT).GetValue<idx_t>();
	if (version != 1 && version != 2) {
		throw NotImplementedException("Only Parquet version 1 and 2 are supported");
	}
	return "V" + to_string(version);
}

static string ParseCompressionLevel(ClientContext &context, const string &, const Value &val) {
	auto level = val.DefaultCastAs(LogicalType::BIGINT);
	// the Parquet writer checks the level, which inserts pass to it only for ZSTD
	CopyInfo info;
	info.format = "parquet";
	info.options["compression"].emplace_back("zstd");
	info.options["compression_level"].push_back(level);
	CopyFunctionBindInput bind_input(info);
	auto &copy_fun = DuckLakeFunctions::GetCopyFunction(context, "parquet");
	copy_fun.function.copy_to_bind(context, bind_input, {Identifier("i")}, {LogicalType::INTEGER});
	return level.ToString();
}

static string ParseRowGroupSize(ClientContext &, const string &, const Value &val) {
	auto row_group_size = val.DefaultCastAs(LogicalType::UBIGINT).GetValue<idx_t>();
	if (row_group_size == 0) {
		throw NotImplementedException("Row group size cannot be 0");
	}
	return to_string(row_group_size);
}

static string ParseRowGroupSizeBytes(ClientContext &, const string &, const Value &val) {
	auto row_group_size_bytes = DBConfig::ParseMemoryLimitOrMaximum(val.ToString());
	if (row_group_size_bytes == 0) {
		throw NotImplementedException("Row group size bytes cannot be 0");
	}
	if (row_group_size_bytes == NumericLimits<idx_t>::Maximum()) {
		throw InvalidInputException("Row group size bytes must be a finite size, not \"%s\"", val.ToString());
	}
	return to_string(row_group_size_bytes);
}

using parquet_option_parser_t = string (*)(ClientContext &context, const string &option, const Value &value);

static const unordered_map<string, parquet_option_parser_t> &ParquetOptionParsers() {
	static const unordered_map<string, parquet_option_parser_t> parsers {
	    {"parquet_compression", ParseParquetCompression},         {"parquet_version", ParseParquetVersion},
	    {"parquet_compression_level", ParseCompressionLevel},     {"parquet_row_group_size", ParseRowGroupSize},
	    {"parquet_row_group_size_bytes", ParseRowGroupSizeBytes},
	};
	return parsers;
}

bool DuckLakeParquetFormat::HasConfigOption(const string &option) const {
	return ParquetOptionParsers().count(option) > 0;
}

bool DuckLakeParquetFormat::TryParseConfigOption(ClientContext &context, const string &option, const Value &value,
                                                 string &result) const {
	const auto &parsers = ParquetOptionParsers();
	auto entry = parsers.find(option);
	if (entry == parsers.end()) {
		return false;
	}
	result = entry->second(context, option, value);
	return true;
}

shared_ptr<const TableFunction> DuckLakeParquetFormat::GetScanFunction(DatabaseInstance &instance,
                                                                       OnEntryNotFound on_not_found) const {
	ExtensionHelper::TryAutoLoadExtension(instance, "parquet");
	ExtensionLoader loader(instance, "ducklake");
	const Identifier scan_name("parquet_scan");
	if (on_not_found == OnEntryNotFound::THROW_EXCEPTION) {
		return loader.GetTableFunction(scan_name).functions.GetFunctionByOffset(0);
	}
	auto entry = loader.TryGetTableFunction(scan_name);
	if (!entry) {
		return nullptr;
	}
	return entry->Cast<TableFunctionCatalogEntry>().functions.GetFunctionByOffset(0);
}

void DuckLakeParquetFormat::AddScanParameters(named_argument_map_t &parameters) const {
	// The column types come from the catalog, so a session setting must not turn BLOB columns into VARCHAR.
	parameters.insert(Identifier("binary_as_string"), Value::BOOLEAN(false));
}

void DuckLakeParquetFormat::AddDirectScanParameters(const DuckLakeFileData &file,
                                                    named_argument_map_t &parameters) const {
	// Paths may contain incidental key=value segments.
	parameters["hive_partitioning"] = Value::BOOLEAN(false);
	if (!file.encryption_key.empty()) {
		parameters["encryption_config"] = EncryptionConfig(file.encryption_key);
	}
}

Value DuckLakeParquetFormat::EncryptionConfig(const string &encryption_key) {
	child_list_t<Value> values;
	values.emplace_back("footer_key_value", Value::BLOB_RAW(encryption_key));
	return Value::STRUCT(std::move(values));
}

unique_ptr<CopyInfo> DuckLakeParquetFormat::CreateCopyInfo(const string &file_path, Value field_ids,
                                                           const string &encryption_key) {
	auto info = make_uniq<CopyInfo>();
	info->file_path = file_path;
	info->format = "parquet";
	info->is_from = false;
	info->options["field_ids"].push_back(std::move(field_ids));
	if (!encryption_key.empty()) {
		info->options["encryption_config"].push_back(EncryptionConfig(encryption_key));
	}
	return info;
}

unique_ptr<CopyInfo> DuckLakeParquetFormat::CreateCopyInfo(const DuckLakeCopyInput &copy_input, Value field_ids) const {
	const auto &catalog = copy_input.catalog;
	auto info = CreateCopyInfo(copy_input.data_path, std::move(field_ids), copy_input.encryption_key);
	DuckLakeOptionScope scope(copy_input.schema_id, copy_input.table_id, &copy_input.table_options);
	static const pair<const char *, const char *> PARQUET_OPTIONS[] = {
	    {"parquet_compression", "compression"},
	    {"parquet_version", "parquet_version"},
	    {"parquet_compression_level", "compression_level"}};
	for (const auto &option : PARQUET_OPTIONS) {
		string option_value;
		if (catalog.TryGetConfigOption(option.first, option_value, scope)) {
			info->options[option.second].emplace_back(option_value);
		}
	}
	// the writer accepts a compression level only for ZSTD, which a table can override
	auto compression = info->options.find("compression");
	if (compression == info->options.end() || !StringUtil::CIEquals(compression->second[0].ToString(), "zstd")) {
		info->options.erase("compression_level");
	}
	// Always use native parquet geometry for writing
	info->options["geoparquet_version"].emplace_back("NONE");

	return info;
}

void DuckLakeParquetFormat::ConfigureCopyToFile(const DuckLakeCopyInput &copy_input, idx_t target_file_size,
                                                LogicalCopyToFile &copy) const {
	const auto &catalog = copy_input.catalog;
	DuckLakeOptionScope scope(copy_input.schema_id, copy_input.table_id, &copy_input.table_options);
	copy.file_size_bytes = MaxValue<idx_t>(target_file_size, MINIMUM_WRITE_FILE_SIZE);
	copy.rotate = true;
	// the batch copy computes with its sizes as BIGINT, and no row group reaches a larger size
	static constexpr idx_t MAXIMUM_BATCH_SIZE = NumericLimits<int64_t>::Maximum();
	copy.batch_size = MinValue<idx_t>(
	    catalog.GetConfigOption<idx_t>("parquet_row_group_size", scope, DEFAULT_ROW_GROUP_SIZE), MAXIMUM_BATCH_SIZE);
	string row_group_size_bytes;
	if (catalog.TryGetConfigOption("parquet_row_group_size_bytes", row_group_size_bytes, scope)) {
		auto batch_size_bytes = DBConfig::ParseMemoryLimit(row_group_size_bytes + " bytes");
		if (batch_size_bytes.IsValid()) {
			batch_size_bytes = MinValue<idx_t>(batch_size_bytes.GetIndex(), MAXIMUM_BATCH_SIZE);
		}
		copy.batch_size_bytes = batch_size_bytes;
	}
}

//===--------------------------------------------------------------------===//
// DuckLakeRegisteredFileFormat
//===--------------------------------------------------------------------===//

namespace {

bool IsValidIdentifierToken(const string &value) {
	if (value.empty()) {
		return false;
	}
	for (char c : value) {
		if (!StringUtil::CharacterIsAlphaNumeric(c) && c != '_' && c != '-') {
			return false;
		}
	}
	return true;
}

class DuckLakeFileFormatParser {
public:
	explicit DuckLakeFileFormatParser(DuckLakeRegisteredFileFormat &format) : format(format) {
	}

	void Parse(JSONValue root) {
		root.IterateObject([&](const string &key, JSONValue value) {
			if (key == "scan_function") {
				format.scan_function = GetNonEmptyString(key, value);
			} else if (key == "copy_function") {
				format.copy_function = GetNonEmptyString(key, value);
			} else if (key == "file_extension") {
				format.file_extension = GetNonEmptyString(key, value);
				if (!IsValidIdentifierToken(format.file_extension)) {
					throw InvalidInputException("\"file_extension\" must contain only letters, digits, '_' or '-'");
				}
			} else if (key == "extension") {
				format.extension_name = GetString(key, value);
			} else if (key == "field_ids_option") {
				format.field_ids_option = GetString(key, value);
			} else if (key == "encryption_option") {
				format.encryption_option = GetString(key, value);
			} else if (key == "supports_file_rotation") {
				format.supports_file_rotation = GetBoolean(key, value);
			} else if (key == "supports_encryption") {
				format.supports_encryption = GetBoolean(key, value);
			} else if (key == "stats_show_nulls") {
				ParseStatsShowNulls(value);
			} else if (key == "unsupported_types") {
				format.unsupported_types.clear();
				IterateStrings(key, value,
				               [&](const string &type_name) { format.unsupported_types.insert(GetTypeId(type_name)); });
			} else if (key == "scan_parameters") {
				ParseScalarMap(key, value, format.scan_parameters);
			} else if (key == "direct_scan_parameters") {
				ParseScalarMap(key, value, format.direct_scan_parameters);
			} else if (key == "copy_options") {
				ParseScalarMap(key, value, format.copy_options);
			} else if (key == "table_options") {
				ParseTableOptions(value);
			} else {
				throw InvalidInputException("unknown field \"%s\"", key);
			}
		});
		if (format.scan_function.empty()) {
			throw InvalidInputException("missing required field \"scan_function\"");
		}
		if (format.copy_function.empty()) {
			throw InvalidInputException("missing required field \"copy_function\"");
		}
		if (format.file_extension.empty()) {
			throw InvalidInputException("missing required field \"file_extension\"");
		}
		if (format.supports_encryption && format.encryption_option.empty()) {
			throw InvalidInputException("\"supports_encryption\" requires a non-empty \"encryption_option\"");
		}
	}

private:
	void ParseStatsShowNulls(JSONValue obj) {
		ExpectObject("stats_show_nulls", obj);
		obj.IterateObject([&](const string &key, JSONValue value) {
			if (key == "supported") {
				format.stats_show_nulls = GetBoolean(key, value);
			} else if (key == "exclude_nested") {
				format.stats_show_nulls_exclude_nested = GetBoolean(key, value);
			} else if (key == "exclude_types") {
				format.stats_show_nulls_exclude_types.clear();
				IterateStrings(key, value, [&](const string &type_name) {
					format.stats_show_nulls_exclude_types.insert(GetTypeId(type_name));
				});
			} else {
				throw InvalidInputException("unknown field \"stats_show_nulls.%s\"", key);
			}
		});
	}

	void ParseTableOptions(JSONValue obj) {
		ExpectObject("table_options", obj);
		format.table_options.clear();
		string required_prefix = format.name + "_";
		obj.IterateObject([&](const string &option_name, JSONValue spec_value) {
			auto lower_option = StringUtil::Lower(option_name);
			if (!StringUtil::StartsWith(lower_option, required_prefix) ||
			    lower_option.size() == required_prefix.size()) {
				throw InvalidInputException("table option \"%s\" must start with \"%s\"", option_name, required_prefix);
			}
			if (DuckLakeUtil::IsBuiltInConfigOption(lower_option)) {
				throw InvalidInputException("table option \"%s\" conflicts with a built-in DuckLake option",
				                            option_name);
			}
			ExpectObject(option_name, spec_value);
			DuckLakeRegisteredFileFormat::TableOptionSpec spec;
			bool has_allowed_values = false;
			spec_value.IterateObject([&](const string &key, JSONValue value) {
				if (key == "copy_option") {
					spec.copy_option = GetNonEmptyString(key, value);
				} else if (key == "type") {
					auto type_id = GetTypeId(GetString(key, value));
					switch (type_id) {
					case LogicalTypeId::VARCHAR:
					case LogicalTypeId::BOOLEAN:
					case LogicalTypeId::BIGINT:
					case LogicalTypeId::UBIGINT:
					case LogicalTypeId::DOUBLE:
						spec.value_type = type_id;
						break;
					default:
						throw InvalidInputException("unsupported option type \"%s\" for table option \"%s\"",
						                            EnumUtil::ToString(type_id), option_name);
					}
				} else if (key == "allowed_values") {
					has_allowed_values = true;
					spec.allowed_values.clear();
					IterateStrings(key, value, [&](const string &allowed) { spec.allowed_values.push_back(allowed); });
				} else {
					throw InvalidInputException("unknown field \"table_options.%s.%s\"", option_name, key);
				}
			});
			if (spec.copy_option.empty()) {
				throw InvalidInputException("table option \"%s\" is missing required field \"copy_option\"",
				                            option_name);
			}
			if (has_allowed_values && spec.value_type != LogicalTypeId::VARCHAR) {
				throw InvalidInputException("\"allowed_values\" is only supported for VARCHAR table options");
			}
			format.table_options[lower_option] = std::move(spec);
		});
	}

	static void ParseScalarMap(const string &map_name, JSONValue obj, vector<pair<string, Value>> &target) {
		ExpectObject(map_name, obj);
		target.clear();
		obj.IterateObject([&](const string &key, JSONValue value) {
			if (key.empty()) {
				throw InvalidInputException("empty key in \"%s\"", map_name);
			}
			target.emplace_back(key, GetScalarValue(map_name + "." + key, value));
		});
	}

	static Value GetScalarValue(const string &key, JSONValue value) {
		switch (value.GetType()) {
		case JSONValueType::BOOLEAN:
			return Value::BOOLEAN(value.GetBoolean());
		case JSONValueType::SIGNED_INTEGER:
			return Value::BIGINT(value.GetSignedInteger());
		case JSONValueType::UNSIGNED_INTEGER:
			return Value::UBIGINT(value.GetUnsignedInteger());
		case JSONValueType::DOUBLE:
			return Value::DOUBLE(value.GetDouble());
		case JSONValueType::STRING:
			return Value(value.GetString());
		default:
			throw InvalidInputException("\"%s\" must be a scalar JSON value", key);
		}
	}

	static LogicalTypeId GetTypeId(const string &name) {
		try {
			return EnumUtil::FromString<LogicalTypeId>(name);
		} catch (std::exception &ex) {
			ErrorData error(ex);
			throw InvalidInputException("unknown type \"%s\": %s", name, error.RawMessage());
		}
	}

	static void ExpectObject(const string &key, JSONValue value) {
		if (!value.IsObject()) {
			throw InvalidInputException("\"%s\" must be an object", key);
		}
	}

	static string GetString(const string &key, JSONValue value) {
		if (!value.IsString()) {
			throw InvalidInputException("\"%s\" must be a string", key);
		}
		return value.GetString();
	}

	static string GetNonEmptyString(const string &key, JSONValue value) {
		auto result = GetString(key, value);
		if (result.empty()) {
			throw InvalidInputException("\"%s\" cannot be empty", key);
		}
		return result;
	}

	static bool GetBoolean(const string &key, JSONValue value) {
		if (value.GetType() != JSONValueType::BOOLEAN) {
			throw InvalidInputException("\"%s\" must be a boolean", key);
		}
		return value.GetBoolean();
	}

	static void IterateStrings(const string &key, JSONValue value,
	                           const std::function<void(const string &)> &callback) {
		if (!value.IsArray()) {
			throw InvalidInputException("\"%s\" must be an array of strings", key);
		}
		value.IterateArray([&](JSONValue element) { callback(GetString(key, element)); });
	}

private:
	DuckLakeRegisteredFileFormat &format;
};

Value ParseStoredTableOptionValue(const DuckLakeRegisteredFileFormat::TableOptionSpec &spec,
                                  const string &stored_value) {
	switch (spec.value_type) {
	case LogicalTypeId::BOOLEAN:
		return Value::BOOLEAN(StringUtil::CIEquals(stored_value, "true"));
	case LogicalTypeId::BIGINT:
		return Value(stored_value).DefaultCastAs(LogicalType::BIGINT);
	case LogicalTypeId::UBIGINT:
		return Value(stored_value).DefaultCastAs(LogicalType::UBIGINT);
	case LogicalTypeId::DOUBLE:
		return Value(stored_value).DefaultCastAs(LogicalType::DOUBLE);
	default:
		return Value(stored_value);
	}
}

} // namespace

bool DuckLakeRegisteredFileFormat::FileStatsShowNulls(const LogicalType &type) const {
	if (!stats_show_nulls) {
		return false;
	}
	if (stats_show_nulls_exclude_nested && type.IsNested()) {
		return false;
	}
	return stats_show_nulls_exclude_types.count(type.id()) == 0;
}

void DuckLakeRegisteredFileFormat::CheckSupportedType(const LogicalType &type) const {
	if (unsupported_types.empty()) {
		return;
	}
	TypeVisitor::Contains(type, [&](const LogicalType &child) {
		if (unsupported_types.count(child.id()) > 0) {
			throw NotImplementedException("Data file format \"%s\" does not support type %s", name, child.ToString());
		}
		return false;
	});
}

bool DuckLakeRegisteredFileFormat::HasConfigOption(const string &option) const {
	return table_options.count(option) > 0;
}

bool DuckLakeRegisteredFileFormat::TryParseConfigOption(ClientContext &context, const string &option,
                                                        const Value &value, string &result) const {
	auto entry = table_options.find(option);
	if (entry == table_options.end()) {
		return false;
	}
	const auto &spec = entry->second;
	switch (spec.value_type) {
	case LogicalTypeId::BOOLEAN:
		result = DuckLakeUtil::BoolLiteral(value.CastAs(context, LogicalType::BOOLEAN).GetValue<bool>());
		break;
	case LogicalTypeId::BIGINT:
		result = to_string(value.DefaultCastAs(LogicalType::BIGINT).GetValue<int64_t>());
		break;
	case LogicalTypeId::UBIGINT:
		result = to_string(value.DefaultCastAs(LogicalType::UBIGINT).GetValue<uint64_t>());
		break;
	case LogicalTypeId::DOUBLE:
		result = value.DefaultCastAs(LogicalType::DOUBLE).ToString();
		break;
	case LogicalTypeId::VARCHAR: {
		auto str_val = value.DefaultCastAs(LogicalType::VARCHAR).GetValue<string>();
		if (!spec.allowed_values.empty()) {
			bool found = false;
			for (const auto &allowed : spec.allowed_values) {
				if (StringUtil::CIEquals(allowed, str_val)) {
					str_val = allowed;
					found = true;
					break;
				}
			}
			if (!found) {
				auto supported = StringUtil::Join(spec.allowed_values, ", ");
				throw NotImplementedException("Unsupported value \"%s\" for option \"%s\", supported options are %s",
				                              str_val, option, supported);
			}
		}
		result = std::move(str_val);
		break;
	}
	default:
		// LCOV_EXCL_START
		throw InternalException("Unsupported registered option type");
		// LCOV_EXCL_STOP
	}
	return true;
}

shared_ptr<const TableFunction> DuckLakeRegisteredFileFormat::GetScanFunction(DatabaseInstance &instance,
                                                                              OnEntryNotFound on_not_found) const {
	if (!extension_name.empty()) {
		ExtensionHelper::TryAutoLoadExtension(instance, extension_name);
	}
	ExtensionLoader loader(instance, "ducklake");
	const Identifier scan_name(scan_function);
	auto entry = loader.TryGetTableFunction(scan_name);
	if (!entry) {
		if (on_not_found == OnEntryNotFound::THROW_EXCEPTION) {
			throw MissingExtensionException("Could not load the scan function \"%s\" for data file format \"%s\". Try "
			                                "explicitly loading the %s extension",
			                                scan_function, name, extension_name.empty() ? name : extension_name);
		}
		return nullptr;
	}
	auto &functions = entry->Cast<TableFunctionCatalogEntry>().functions;
	for (idx_t i = 0; i < functions.Size(); i++) {
		auto func = functions.GetFunctionByOffset(i);
		idx_t positional_count = 0;
		LogicalTypeId first_positional_type = LogicalTypeId::INVALID;
		for (const auto &param : func->GetSignature().GetParameters()) {
			if (param.AcceptsPosition()) {
				if (positional_count == 0) {
					first_positional_type = param.GetType().id();
				}
				positional_count++;
			}
		}
		if (positional_count == 1 && first_positional_type == LogicalTypeId::VARCHAR) {
			return func;
		}
	}
	return functions.GetFunctionByOffset(0);
}

void DuckLakeRegisteredFileFormat::AddScanParameters(named_argument_map_t &parameters) const {
	for (const auto &entry : scan_parameters) {
		parameters.insert(Identifier(entry.first), entry.second);
	}
}

void DuckLakeRegisteredFileFormat::AddDirectScanParameters(const DuckLakeFileData &file,
                                                           named_argument_map_t &parameters) const {
	for (const auto &entry : direct_scan_parameters) {
		parameters[Identifier(entry.first)] = entry.second;
	}
	if (!file.encryption_key.empty() && !encryption_option.empty()) {
		parameters[Identifier(encryption_option)] = Value::BLOB_RAW(file.encryption_key);
	}
}

unique_ptr<CopyInfo> DuckLakeRegisteredFileFormat::CreateCopyInfo(const DuckLakeCopyInput &copy_input,
                                                                  Value field_ids) const {
	const auto &catalog = copy_input.catalog;
	auto info = make_uniq<CopyInfo>();
	info->file_path = copy_input.data_path;
	info->format = copy_function;
	info->is_from = false;
	if (!field_ids_option.empty()) {
		info->options[Identifier(field_ids_option)].push_back(std::move(field_ids));
	}
	if (!copy_input.encryption_key.empty() && !encryption_option.empty()) {
		info->options[Identifier(encryption_option)].push_back(Value::BLOB_RAW(copy_input.encryption_key));
	}
	for (const auto &entry : copy_options) {
		info->options[Identifier(entry.first)].push_back(entry.second);
	}
	const auto schema_id = copy_input.schema_id;
	const auto table_id = copy_input.table_id;
	for (const auto &entry : table_options) {
		string option_value;
		if (catalog.TryGetConfigOption(entry.first, option_value, schema_id, table_id, &copy_input.table_options)) {
			auto &option_values = info->options[Identifier(entry.second.copy_option)];
			option_values.clear();
			option_values.push_back(ParseStoredTableOptionValue(entry.second, option_value));
		}
	}
	return info;
}

void DuckLakeRegisteredFileFormat::ConfigureCopyToFile(const DuckLakeCopyInput &, idx_t target_file_size,
                                                       LogicalCopyToFile &copy) const {
	if (supports_file_rotation) {
		copy.file_size_bytes = MaxValue<idx_t>(target_file_size, MINIMUM_WRITE_FILE_SIZE);
		copy.rotate = true;
	} else {
		copy.rotate = false;
	}
}

//===--------------------------------------------------------------------===//
// DuckLakeFileFormats
//===--------------------------------------------------------------------===//

DuckLakeFileFormats &DuckLakeFileFormats::Get(DatabaseInstance &db) {
	auto extension = StorageExtension::Find(DBConfig::GetConfig(db), "ducklake");
	if (!extension) {
		// LCOV_EXCL_START
		throw InternalException("DuckLake storage extension is not registered");
		// LCOV_EXCL_STOP
	}
	return static_cast<DuckLakeStorageExtension &>(*extension).file_formats;
}

void DuckLakeFileFormats::Register(const string &name, const string &json, bool replace) {
	try {
		if (!IsValidIdentifierToken(name)) {
			throw InvalidInputException("format name must contain only letters, digits, '_' or '-'");
		}
		if (StringUtil::CIEquals(name, "parquet")) {
			throw InvalidInputException("DuckLake has a built-in data file format of this name");
		}
		JSONParseError parse_error;
		auto document = JSONDocument::TryParse(json.c_str(), json.size(), parse_error);
		if (!document) {
			throw InvalidInputException("invalid JSON at position %d: %s", parse_error.position, parse_error.message);
		}
		auto root = document->GetRoot();
		if (!root.IsObject()) {
			throw InvalidInputException("the format descriptor must be a JSON object");
		}
		auto format = make_shared_ptr<DuckLakeRegisteredFileFormat>();
		format->name = StringUtil::Lower(name);
		DuckLakeFileFormatParser(*format).Parse(root);
		lock_guard<mutex> guard(lock);
		auto existing_entry = formats.find(format->name);
		if (existing_entry != formats.end() && !replace) {
			return;
		}
		for (const auto &other : formats) {
			if (other.first == format->name) {
				continue;
			}
			for (const auto &opt : format->table_options) {
				if (other.second->HasConfigOption(opt.first)) {
					throw InvalidInputException("table option \"%s\" is already registered by file format \"%s\"",
					                            opt.first, other.first);
				}
			}
		}
		formats[format->name] = std::move(format);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		if (error.Type() != ExceptionType::INVALID_INPUT) {
			throw;
		}
		throw InvalidInputException("Failed to register DuckLake file format \"%s\": %s", name, error.RawMessage());
	}
}

shared_ptr<const DuckLakeFileFormat> DuckLakeFileFormats::Find(const string &name) const {
	if (name.empty() || StringUtil::CIEquals(name, "parquet")) {
		return ParquetPtr();
	}
	lock_guard<mutex> guard(lock);
	auto entry = formats.find(name);
	if (entry == formats.end()) {
		return nullptr;
	}
	return entry->second;
}

shared_ptr<const DuckLakeFileFormat> DuckLakeFileFormats::GetFormat(DatabaseInstance &db, const string &name) {
	auto format = Find(name);
	if (format) {
		return format;
	}
	if (IsValidIdentifierToken(name)) {
		ExtensionHelper::TryAutoLoadExtension(db, StringUtil::Lower(name));
		format = Find(name);
		if (format) {
			return format;
		}
	}
	throw NotImplementedException("Unsupported data file format: %s", name);
}

shared_ptr<const DuckLakeFileFormat> DuckLakeFileFormats::FindByConfigOption(const string &option) const {
	lock_guard<mutex> guard(lock);
	for (const auto &entry : formats) {
		if (entry.second->HasConfigOption(option)) {
			return entry.second;
		}
	}
	return nullptr;
}

vector<string> DuckLakeFileFormats::GetFileExtensions() const {
	vector<string> result;
	set<string> seen;
	string parquet_ext = Parquet().GetFileExtension();
	seen.insert(parquet_ext);
	result.push_back(std::move(parquet_ext));
	lock_guard<mutex> guard(lock);
	for (const auto &entry : formats) {
		string ext = entry.second->GetFileExtension();
		if (seen.insert(ext).second) {
			result.push_back(std::move(ext));
		}
	}
	return result;
}

} // namespace duckdb
