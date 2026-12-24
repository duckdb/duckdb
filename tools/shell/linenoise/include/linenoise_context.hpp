//===----------------------------------------------------------------------===//
//                         DuckDB
//
// linenoise_context.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "history.hpp"
#include "linenoise.h"
#include "linenoise.hpp"
#include "terminal.hpp"

namespace duckdb {

//! Everything the line editor keeps between lines: the terminal it talks to, the history, the callbacks and the
//! rendering settings. One context per terminal; the line editor holds no state outside of it.
class LinenoiseContext {
public:
	LinenoiseContext();

public:
	Terminal terminal;
	History history;
	BufferedKeyPresses key_presses;

	//! Handed to the callbacks
	void *user_data = nullptr;
	linenoiseCompletionCallback *completionCallback = nullptr;
	linenoiseFormatCallback *formatCallback = nullptr;
	const char *continuationPrompt = "  ";
	const char *continuationSelectedPrompt = "  ";
	const char *scrollUpPrompt = "^ ";
	const char *scrollDownPrompt = "v ";
	bool enableCompletionRendering = false;
	bool enableErrorRendering = true;
	//! Whether the input is syntax highlighted
	bool highlighting_enabled = true;
};

} // namespace duckdb
