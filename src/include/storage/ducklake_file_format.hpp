//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_file_format.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/enums/on_entry_not_found.hpp"
#include "duckdb/common/named_parameter_map.hpp"

namespace duckdb {
class ClientContext;
class DatabaseInstance;
class DuckLakeTransaction;
class LogicalCopyToFile;
class TableFunction;
struct CopyInfo;
struct DuckLakeAddDataFilesData;
struct DuckLakeCopyInput;
struct DuckLakeDataFile;
struct DuckLakeFileData;

class DuckLakeFileFormat {
public:
	using config_option_parser_t = string (*)(ClientContext &context, const string &option, const Value &value);

	virtual ~DuckLakeFileFormat() = default;

	virtual const char *GetFileExtension() const = 0;
	virtual bool FileStatsShowNulls(const LogicalType &type) const = 0;
	virtual config_option_parser_t GetConfigOptionParser(const string &option) const = 0;
	virtual shared_ptr<const TableFunction> GetScanFunction(DatabaseInstance &instance,
	                                                        OnEntryNotFound on_not_found) const = 0;
	virtual void AddScanParameters(named_argument_map_t &parameters) const = 0;
	virtual void AddDirectScanParameters(const DuckLakeFileData &file, named_argument_map_t &parameters) const = 0;
	virtual vector<DuckLakeDataFile> AddExternalFiles(ClientContext &context, DuckLakeTransaction &transaction,
	                                                  const DuckLakeAddDataFilesData &bind_data) const = 0;
	virtual unique_ptr<CopyInfo> CreateCopyInfo(const DuckLakeCopyInput &copy_input, Value field_ids) const = 0;
	virtual void ConfigureCopyToFile(const DuckLakeCopyInput &copy_input, idx_t target_file_size,
	                                 LogicalCopyToFile &copy) const = 0;
};

class DuckLakeParquetFormat final : public DuckLakeFileFormat {
public:
	const char *GetFileExtension() const override;
	bool FileStatsShowNulls(const LogicalType &type) const override;
	config_option_parser_t GetConfigOptionParser(const string &option) const override;
	shared_ptr<const TableFunction> GetScanFunction(DatabaseInstance &instance,
	                                                OnEntryNotFound on_not_found) const override;
	void AddScanParameters(named_argument_map_t &parameters) const override;
	void AddDirectScanParameters(const DuckLakeFileData &file, named_argument_map_t &parameters) const override;
	vector<DuckLakeDataFile> AddExternalFiles(ClientContext &context, DuckLakeTransaction &transaction,
	                                          const DuckLakeAddDataFilesData &bind_data) const override;
	unique_ptr<CopyInfo> CreateCopyInfo(const DuckLakeCopyInput &copy_input, Value field_ids) const override;
	void ConfigureCopyToFile(const DuckLakeCopyInput &copy_input, idx_t target_file_size,
	                         LogicalCopyToFile &copy) const override;

	//! The positional delete writer uses Parquet without the table's data-file options.
	static unique_ptr<CopyInfo> CreateCopyInfo(const string &file_path, Value field_ids, const string &encryption_key);

private:
	static Value EncryptionConfig(const string &encryption_key);
};

class DuckLakeFileFormats {
public:
	static const DuckLakeFileFormat &Parquet();
};

} // namespace duckdb
