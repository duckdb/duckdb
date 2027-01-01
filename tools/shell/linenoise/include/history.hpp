//===----------------------------------------------------------------------===//
//                         DuckDB
//
// history.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"

namespace duckdb {

class LinenoiseContext;

class History {
public:
	explicit History(LinenoiseContext &ctx);
	~History();
	History(const History &) = delete;
	History &operator=(const History &) = delete;

public:
	//! Frees the entries
	void Free();
	idx_t GetLength();
	const char *GetEntry(idx_t index);
	void Overwrite(idx_t index, const char *new_entry);
	void RemoveLastEntry();
	int Add(const char *line);
	int Add(const char *line, idx_t len);
	int SetMaxLength(idx_t len);
	int Save(const char *filename);
	int Load(const char *filename);

private:
	LinenoiseContext &ctx;
	idx_t history_max_len;
	idx_t history_len = 0;
	char **history = nullptr;
	char *history_file = nullptr;
};

} // namespace duckdb
