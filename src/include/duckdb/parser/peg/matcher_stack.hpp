//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/peg/matcher_stack.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/optional.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/parser/peg/matcher.hpp"

namespace duckdb {

struct MatchStackFrame;

//! What a match is run for. The driver is compiled for each, so parsing does not test for the autocomplete cursor.
enum class MatchDriver {
	//! Builds parse results over tokens without an autocomplete cursor
	PARSE,
	//! Any other complete match: collects suggestions at the cursor, or only recognizes the input
	AUTOCOMPLETE,
	//! Resumes one built-in process on behalf of an extension
	SINGLE_STEP
};

class MatchStack {
public:
	MatchStack();
	~MatchStack();
	//! The stack owns the frames it links
	MatchStack(const MatchStack &) = delete;
	MatchStack &operator=(const MatchStack &) = delete;

	MatcherResult Execute(MatchInput input);

private:
	friend struct MatchStackFrame;

	template <MatchDriver DRIVER>
	MatcherResult ExecuteFrames(MatchInput input);
	template <MatchDriver DRIVER>
	static MatchStep ExecuteInternal(optional_ptr<MatchStack> stack, MatchStackFrame &initial_frame,
	                                 optional<MatcherResult> child_result);
	MatcherResult ExecuteAtomicMatcher(MatchInput input);
	template <MatchDriver DRIVER>
	optional<MatcherResult> PushFrame(MatchInput input);
	void DestroyTopFrame();
	void Clear();

private:
	//! The frame being run. Frames live in the process arena and are destroyed by the stack when they complete.
	optional_ptr<MatchStackFrame> top;
};

} // namespace duckdb
