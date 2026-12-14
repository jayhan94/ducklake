//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_file_format.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/enums/on_entry_not_found.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/named_parameter_map.hpp"
#include "duckdb/common/set.hpp"

namespace duckdb {
class ClientContext;
class ColumnList;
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
	virtual ~DuckLakeFileFormat() = default;

	virtual const string &GetName() const = 0;
	virtual const string &GetExtensionName() const = 0;
	virtual const char *GetFileExtension() const = 0;
	virtual bool SupportsEncryption() const {
		return false;
	}
	virtual bool FileStatsShowNulls(const LogicalType &type) const {
		return false;
	}
	virtual void CheckSupportedType(const LogicalType &type) const {
	}
	void CheckSupportedTypes(const ColumnList &columns) const;
	virtual bool HasConfigOption(const string &option) const {
		return false;
	}
	virtual bool TryParseConfigOption(ClientContext &context, const string &option, const Value &value,
	                                  string &result) const {
		return false;
	}
	virtual shared_ptr<const TableFunction> GetScanFunction(DatabaseInstance &instance,
	                                                        OnEntryNotFound on_not_found) const = 0;
	virtual void AddScanParameters(named_argument_map_t &parameters) const {
	}
	virtual void AddDirectScanParameters(const DuckLakeFileData &file, named_argument_map_t &parameters) const {
	}
	virtual vector<DuckLakeDataFile> AddExternalFiles(ClientContext &context, DuckLakeTransaction &transaction,
	                                                  const DuckLakeAddDataFilesData &bind_data) const;
	virtual unique_ptr<CopyInfo> CreateCopyInfo(const DuckLakeCopyInput &copy_input, Value field_ids) const = 0;
	virtual void ConfigureCopyToFile(const DuckLakeCopyInput &copy_input, idx_t target_file_size,
	                                 LogicalCopyToFile &copy) const = 0;
};

class DuckLakeParquetFormat final : public DuckLakeFileFormat {
public:
	const string &GetName() const override;
	const string &GetExtensionName() const override;
	const char *GetFileExtension() const override;
	bool SupportsEncryption() const override {
		return true;
	}
	bool FileStatsShowNulls(const LogicalType &type) const override;
	bool HasConfigOption(const string &option) const override;
	bool TryParseConfigOption(ClientContext &context, const string &option, const Value &value,
	                          string &result) const override;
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

//! Declarative data file format registered via ducklake_register_file_format
class DuckLakeRegisteredFileFormat final : public DuckLakeFileFormat {
public:
	struct TableOptionSpec {
		string copy_option;
		LogicalTypeId value_type = LogicalTypeId::VARCHAR;
		vector<string> allowed_values;
	};

	const string &GetName() const override {
		return name;
	}
	const string &GetExtensionName() const override {
		return extension_name;
	}
	const char *GetFileExtension() const override {
		return file_extension.c_str();
	}
	bool SupportsEncryption() const override {
		return supports_encryption;
	}
	bool FileStatsShowNulls(const LogicalType &type) const override;
	void CheckSupportedType(const LogicalType &type) const override;
	bool HasConfigOption(const string &option) const override;
	bool TryParseConfigOption(ClientContext &context, const string &option, const Value &value,
	                          string &result) const override;
	shared_ptr<const TableFunction> GetScanFunction(DatabaseInstance &instance,
	                                                OnEntryNotFound on_not_found) const override;
	void AddScanParameters(named_argument_map_t &parameters) const override;
	void AddDirectScanParameters(const DuckLakeFileData &file, named_argument_map_t &parameters) const override;
	unique_ptr<CopyInfo> CreateCopyInfo(const DuckLakeCopyInput &copy_input, Value field_ids) const override;
	void ConfigureCopyToFile(const DuckLakeCopyInput &copy_input, idx_t target_file_size,
	                         LogicalCopyToFile &copy) const override;

	string name;
	string extension_name;
	string file_extension;
	string scan_function;
	string copy_function;
	string field_ids_option;
	string encryption_option;
	bool supports_file_rotation = false;
	bool supports_encryption = false;
	bool stats_show_nulls = false;
	bool stats_show_nulls_exclude_nested = true;
	set<LogicalTypeId> stats_show_nulls_exclude_types;
	set<LogicalTypeId> unsupported_types;
	vector<pair<string, Value>> scan_parameters;
	vector<pair<string, Value>> direct_scan_parameters;
	vector<pair<string, Value>> copy_options;
	case_insensitive_map_t<TableOptionSpec> table_options;
};

//! Per-database registry of managed data file formats owned by DuckLakeStorageExtension
class DuckLakeFileFormats {
public:
	static DuckLakeFileFormats &Get(DatabaseInstance &db);
	//! Lock-free fast path for the built-in Parquet format
	static const DuckLakeFileFormat &Parquet();
	static const shared_ptr<const DuckLakeFileFormat> &ParquetPtr();

	//! Register a format descriptor JSON via ducklake_register_file_format
	void Register(const string &name, const string &json, bool replace = true);
	shared_ptr<const DuckLakeFileFormat> Find(const string &name) const;
	//! Resolve a format by name, attempting extension autoload if not yet registered
	shared_ptr<const DuckLakeFileFormat> GetFormat(DatabaseInstance &db, const string &name);
	shared_ptr<const DuckLakeFileFormat> FindByConfigOption(const string &option) const;
	vector<string> GetFileExtensions() const;

private:
	mutable mutex lock;
	case_insensitive_map_t<shared_ptr<const DuckLakeFileFormat>> formats;
};

} // namespace duckdb
