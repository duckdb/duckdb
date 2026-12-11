//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/multi_file/pending_input.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"

namespace duckdb {

//! Input that a scan of a file waits for. Some files can only be read front to back, like a compressed file, and the
//! next scan of such a file can only be handed out once the input it starts in was read
struct PendingInput {
	//! Identifies the input within the file. A request for input that was read meanwhile does not read on
	idx_t input_idx = 0;
	//! The scan of the file the request belongs to: a file can be scanned again while requests of its previous scan
	//! are still around
	idx_t generation = 0;
	//! The most input the file holds once input is read ahead of its scans, in bytes: what was read ahead and what the
	//! scans that were handed out have not returned. The file reports WAITING rather than exceed it
	idx_t charge = 0;
};

//! The outcome of trying to hand out the next scan of a file
enum class ScanClaimResult : uint8_t {
	CLAIMED,  //! a scan was handed out
	PENDING,  //! the next scan waits for input, see PendingInput
	WAITING,  //! the next scan waits for scans of the file to return the input they hold: there is nothing to read
	EXHAUSTED //! the file has no scans left
};

//! Told when input of a file that is read front to back was read, whoever read it: the scan that asked for it, a
//! scanner that ran into the end of its input, or a task that loads the input of a claimed scan. The end of the file
//! and a failed read count as well
class InputListener {
public:
	virtual ~InputListener() = default;
	virtual void InputAdvanced() = 0;
	//! Input that the scans of a file held was returned, so a file that reported WAITING may hand out its next scan.
	//! Called with locks of the file and of the scan held, unlike InputAdvanced: the listener only takes note
	virtual void InputReleased() = 0;
};

} // namespace duckdb
