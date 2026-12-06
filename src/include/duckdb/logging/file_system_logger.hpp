//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/logging/file_system_logger.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

namespace duckdb {

#define DUCKDB_LOG_FILE_SYSTEM_BYTES(HANDLE, OP, BYTES, POS)                                                           \
	{                                                                                                                  \
		if (HANDLE.logger) {                                                                                           \
			DUCKDB_LOG(HANDLE.logger, FileSystemLogType, HANDLE, OP, BYTES, POS)                                       \
		}                                                                                                              \
	}
#define DUCKDB_LOG_FILE_SYSTEM(HANDLE, OP)                                                                             \
	{                                                                                                                  \
		if (HANDLE.logger) {                                                                                           \
			DUCKDB_LOG(HANDLE.logger, FileSystemLogType, HANDLE, OP)                                                   \
		}                                                                                                              \
	}

// A handle gets its logger when it is opened. One opened while FileSystem logging was off, such as the database
// file, logs to the database's logger instead, so that turning logging on later covers it too.
#define DUCKDB_LOG_FILE_SYSTEM_BYTES_OR_DATABASE(HANDLE, DB, OP, BYTES, POS)                                         \
	{                                                                                                                  \
		if (HANDLE.logger) {                                                                                           \
			DUCKDB_LOG(HANDLE.logger, FileSystemLogType, HANDLE, OP, BYTES, POS)                                       \
		} else if (DB && !HANDLE.flags.DisableLogging()) {                                                             \
			DUCKDB_LOG(*DB, FileSystemLogType, HANDLE, OP, BYTES, POS)                                                 \
		}                                                                                                              \
	}

// Macros for logging to file handles
#define DUCKDB_LOG_FILE_SYSTEM_READ(HANDLE, BYTES, POS)  DUCKDB_LOG_FILE_SYSTEM_BYTES(HANDLE, "READ", BYTES, POS);
#define DUCKDB_LOG_FILE_SYSTEM_WRITE(HANDLE, BYTES, POS) DUCKDB_LOG_FILE_SYSTEM_BYTES(HANDLE, "WRITE", BYTES, POS);
#define DUCKDB_LOG_FILE_SYSTEM_OPEN(HANDLE)              DUCKDB_LOG_FILE_SYSTEM(HANDLE, "OPEN");
#define DUCKDB_LOG_FILE_SYSTEM_CLOSE(HANDLE)             DUCKDB_LOG_FILE_SYSTEM(HANDLE, "CLOSE");
#define DUCKDB_LOG_FILE_SYSTEM_READ_OR_DATABASE(HANDLE, DB, BYTES, POS)                                               \
	DUCKDB_LOG_FILE_SYSTEM_BYTES_OR_DATABASE(HANDLE, DB, "READ", BYTES, POS);
#define DUCKDB_LOG_FILE_SYSTEM_WRITE_OR_DATABASE(HANDLE, DB, BYTES, POS)                                              \
	DUCKDB_LOG_FILE_SYSTEM_BYTES_OR_DATABASE(HANDLE, DB, "WRITE", BYTES, POS);

} // namespace duckdb
