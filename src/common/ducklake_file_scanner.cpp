#include "common/ducklake_file_scanner.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "storage/ducklake_file_format.hpp"

namespace duckdb {

DuckLakeFileScanner::DuckLakeFileScanner(ClientContext &context, const DuckLakeFileFormat &format,
                                         const DuckLakeFileData &file, bool use_file_metadata)
    : context(context),
      scan_function(format.GetScanFunction(DatabaseInstance::GetDatabase(context), OnEntryNotFound::THROW_EXCEPTION)) {
	// Prepare the inputs for the bind
	vector<Value> children;
	if (use_file_metadata) {
		child_list_t<Value> file_entry;
		file_entry.emplace_back(MultiFileReader::FILE_PATH_FIELD, Value(file.path));
		file_entry.emplace_back("file_size", Value::UBIGINT(file.file_size_bytes));
		file_entry.emplace_back("etag", Value(""));
		file_entry.emplace_back("last_modified", Value::TIMESTAMP(timestamp_t(0)));
		// files managed by DuckLake are never modified - we can keep them cached
		file_entry.emplace_back("validate_external_file_cache", Value::BOOLEAN(false));
		if (!file.encryption_key.empty()) {
			file_entry.emplace_back("encryption_key", Value::BLOB_RAW(file.encryption_key));
		}
		children.push_back(Value::STRUCT(std::move(file_entry)));
	} else {
		children.push_back(Value(file.path));
	}
	named_argument_map_t named_params;
	format.AddDirectScanParameters(file, named_params);
	vector<LogicalType> input_types;
	vector<Identifier> input_names;
	TableFunctionRef empty;

	D_ASSERT(scan_function && scan_function->bind);
	BoundTableFunction bound_table_function(scan_function);
	TableFunctionBindInput bind_input(children, named_params, input_types, input_names, nullptr, nullptr,
	                                  bound_table_function, empty);

	bind_data = scan_function->bind(context, bind_input, return_types, return_names);
}

const vector<LogicalType> &DuckLakeFileScanner::GetTypes() const {
	return return_types;
}

const vector<Identifier> &DuckLakeFileScanner::GetNames() const {
	return return_names;
}

optional_idx DuckLakeFileScanner::FindColumn(const Identifier &name) const {
	auto index = StringUtil::CIFind(return_names, name);
	return index == DConstants::INVALID_INDEX ? optional_idx() : optional_idx(index);
}

void DuckLakeFileScanner::SetFilters(unique_ptr<TableFilterSet> filters_p) {
	filters = std::move(filters_p);
}

void DuckLakeFileScanner::SetColumnIds(vector<column_t> column_ids_p) {
	column_ids = std::move(column_ids_p);
}

void DuckLakeFileScanner::InitializeScan() {
	if (initialized) {
		// LCOV_EXCL_START
		return;
		// LCOV_EXCL_STOP
	}

	// If no column_ids specified, read all columns
	if (column_ids.empty()) {
		for (idx_t i = 0; i < return_types.size(); i++) {
			column_ids.push_back(i);
		}
	}

	thread_context = make_uniq<ThreadContext>(context);
	execution_context = make_uniq<ExecutionContext>(context, *thread_context, nullptr);

	TableFunctionInitInput input(bind_data.get(), column_ids, vector<idx_t>(), filters.get());
	if (scan_function->init_global) {
		global_state = scan_function->init_global(context, input);
	}
	if (scan_function->init_local) {
		local_state = scan_function->init_local(*execution_context, input, global_state.get());
	}

	initialized = true;
}

bool DuckLakeFileScanner::Scan(DataChunk &chunk) {
	if (!initialized) {
		InitializeScan();
	}

	TableFunctionInput function_input(bind_data.get(), local_state.get(), global_state.get());
	chunk.Reset();
	scan_function->function(context, function_input, chunk);

	return chunk.size() > 0;
}

} // namespace duckdb
