#include "storage/ducklake_file_format.hpp"
#include "duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parser/parsed_data/copy_info.hpp"
#include "duckdb/storage/storage_info.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_insert.hpp"
#include "storage/ducklake_scan.hpp"

namespace duckdb {

const DuckLakeFileFormat &DuckLakeFileFormats::Parquet() {
	static const DuckLakeParquetFormat format;
	return format;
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

DuckLakeFileFormat::config_option_parser_t DuckLakeParquetFormat::GetConfigOptionParser(const string &option) const {
	static const unordered_map<string, config_option_parser_t> parsers {
	    {"parquet_compression", ParseParquetCompression},         {"parquet_version", ParseParquetVersion},
	    {"parquet_compression_level", ParseCompressionLevel},     {"parquet_row_group_size", ParseRowGroupSize},
	    {"parquet_row_group_size_bytes", ParseRowGroupSizeBytes},
	};
	auto entry = parsers.find(option);
	return entry == parsers.end() ? nullptr : entry->second;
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
	const auto schema_id = copy_input.schema_id;
	const auto table_id = copy_input.table_id;
	static const pair<const char *, const char *> PARQUET_OPTIONS[] = {
	    {"parquet_compression", "compression"},
	    {"parquet_version", "parquet_version"},
	    {"parquet_compression_level", "compression_level"}};
	for (const auto &option : PARQUET_OPTIONS) {
		string option_value;
		if (catalog.TryGetConfigOption(option.first, option_value, schema_id, table_id, &copy_input.table_options)) {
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
	const auto schema_id = copy_input.schema_id;
	const auto table_id = copy_input.table_id;
	static constexpr idx_t MINIMUM_WRITE_FILE_SIZE = 4096;
	copy.file_size_bytes = MaxValue<idx_t>(target_file_size, MINIMUM_WRITE_FILE_SIZE);
	copy.rotate = true;
	// the batch copy computes with its sizes as BIGINT, and no row group reaches a larger size
	static constexpr idx_t MAXIMUM_BATCH_SIZE = NumericLimits<int64_t>::Maximum();
	copy.batch_size = MinValue<idx_t>(catalog.GetConfigOption<idx_t>("parquet_row_group_size", schema_id, table_id,
	                                                                 DEFAULT_ROW_GROUP_SIZE, &copy_input.table_options),
	                                  MAXIMUM_BATCH_SIZE);
	string row_group_size_bytes;
	if (catalog.TryGetConfigOption("parquet_row_group_size_bytes", row_group_size_bytes, schema_id, table_id,
	                               &copy_input.table_options)) {
		auto batch_size_bytes = DBConfig::ParseMemoryLimit(row_group_size_bytes + " bytes");
		if (batch_size_bytes.IsValid()) {
			batch_size_bytes = MinValue<idx_t>(batch_size_bytes.GetIndex(), MAXIMUM_BATCH_SIZE);
		}
		copy.batch_size_bytes = batch_size_bytes;
	}
}

} // namespace duckdb
