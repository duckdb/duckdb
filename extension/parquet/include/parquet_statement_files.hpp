//===----------------------------------------------------------------------===//
//                         DuckDB
//
// parquet_statement_files.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "parquet_reader.hpp"
#include "duckdb/common/types/value_map.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/main/settings.hpp"

#include <algorithm>

namespace duckdb {

struct ParquetBindReader {
	mutex lock;
	shared_ptr<ParquetReader> reader;

	shared_ptr<ParquetReader> Take() {
		lock_guard<mutex> guard(lock);
		return std::move(reader);
	}
};

//! Only the physical handle is shared between scans. Each operator configures its own reader and Thrift transports.
class ParquetStatementFiles : public ClientContextState {
	struct Entry {
		mutex lock;
		weak_ptr<CachingFileHandle> handle;
	};

public:
	explicit ParquetStatementFiles(ClientContext &context) {
		auto limit = Settings::Get<DebugFileDescriptorLimitSetting>(context);
		if (limit == 0) {
			auto system_limit = FileSystem::GetFileDescriptorLimit();
			if (!system_limit.IsValid()) {
				return;
			}
			limit = system_limit.GetIndex();
		}
		max_pending = MinValue(max_pending, FileSystem::GetFileDescriptorShare(limit));
	}

	static shared_ptr<ParquetStatementFiles> Get(ClientContext &context) {
		return context.GetContext().GetRegisteredState().GetOrCreate<ParquetStatementFiles>("parquet.statement_files",
		                                                                                    context);
	}

	shared_ptr<CachingFileHandle> Open(ClientContext &context, CachingFileSystem &fs, const OpenFileInfo &file,
	                                   const FileOpenFlags &flags) {
		// Include open options in the key: the same path can have different credentials or versions.
		auto key = file.ToValue();
		shared_ptr<Entry> entry;
		{
			lock_guard<mutex> guard(lock);
			if (files.size() >= next_cleanup) {
				for (auto it = files.begin(); it != files.end();) {
					bool expired = false;
					if (it->second.use_count() == 1) {
						lock_guard<mutex> entry_guard(it->second->lock);
						expired = it->second->handle.expired();
					}
					if (expired) {
						it = files.erase(it);
					} else {
						++it;
					}
				}
				next_cleanup = MaxValue<idx_t>(256, files.size() * 2);
			}
			auto &slot = files[key];
			if (!slot) {
				slot = make_shared_ptr<Entry>();
			}
			entry = slot;
		}
		lock_guard<mutex> guard(entry->lock);
		auto handle = entry->handle.lock();
		if (handle) {
			FileSystem::GetFileSystem(context).VerifyCanAccessFile(file.path);
			return handle;
		}
		handle = fs.OpenFile(context, file, flags);
		entry->handle = handle;
		return handle;
	}

	shared_ptr<ParquetBindReader> Reserve(shared_ptr<ParquetReader> reader) {
		lock_guard<mutex> guard(lock);
		// Large schema unions can bind every input before the first row group is scheduled.
		if (pending.size() == max_pending) {
			pending.erase(std::remove_if(pending.begin(), pending.end(),
			                             [](const weak_ptr<ParquetBindReader> &p) { return p.expired(); }),
			              pending.end());
			if (pending.size() == max_pending) {
				return nullptr;
			}
		}
		auto reservation = make_shared_ptr<ParquetBindReader>();
		reservation->reader = std::move(reader);
		pending.emplace_back(reservation);
		return reservation;
	}

	void StatementEnd(ClientContext &context) override {
		Clear(context);
	}
	void QueryEnd(ClientContext &context) override {
		Clear(context);
	}

private:
	void Clear(ClientContext &context) {
		lock_guard<mutex> guard(lock);
		for (auto &reservation : pending) {
			if (auto live = reservation.lock()) {
				live->Take();
			}
		}
		pending.clear();
		files.clear();
		context.GetContext().GetRegisteredState().Remove("parquet.statement_files");
	}

	idx_t max_pending = 32;
	idx_t next_cleanup = 256;
	mutex lock;
	value_map_t<shared_ptr<Entry>> files;
	vector<weak_ptr<ParquetBindReader>> pending;
};

} // namespace duckdb
