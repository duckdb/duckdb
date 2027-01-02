//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/transaction/wal_write_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/transaction/undo_buffer.hpp"
#include "duckdb/common/vector_size.hpp"

namespace duckdb {
class CatalogEntry;
class DuckTableEntry;
class DuckTransaction;
class WriteAheadLog;
class ClientContext;

struct DeleteInfo;
struct UpdateInfo;

class WALWriteState {
public:
	explicit WALWriteState(DuckTransaction &transaction, WriteAheadLog &log,
	                       optional_ptr<StorageCommitState> commit_state);
	~WALWriteState();

public:
	void CommitEntry(UndoFlags type, data_ptr_t data);
	void Flush();

private:
	struct PendingUpdate {
		PendingUpdate(vector<column_t> column_path_p, unique_ptr<DataChunk> chunk_p)
		    : column_path(std::move(column_path_p)), chunk(std::move(chunk_p)) {
		}

		vector<column_t> column_path;
		unique_ptr<DataChunk> chunk;
	};

	struct PendingTableWrites {
		explicit PendingTableWrites(DuckTableEntry &table_p) : table(table_p) {
		}

		reference<DuckTableEntry> table;
		unique_ptr<DataChunk> delete_chunk;
		vector<PendingUpdate> updates;
	};

	void SwitchTable(DuckTableEntry &table_entry);
	PendingTableWrites &GetOrCreateTableWrites(DuckTableEntry &table_entry);
	void FlushUpdate(DuckTableEntry &table_entry, PendingUpdate &pending_update);
	void FlushTable(PendingTableWrites &table_writes);

	void WriteCatalogEntry(CatalogEntry &entry, data_ptr_t extra_data);
	void WriteDelete(DeleteInfo &info);
	void WriteUpdate(UpdateInfo &info);

private:
	DuckTransaction &transaction;
	WriteAheadLog &log;
	optional_ptr<StorageCommitState> commit_state;

	optional_ptr<DuckTableEntry> current_table_entry;
	vector<PendingTableWrites> pending_tables;
};

} // namespace duckdb
