//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/trampoline_branch_options.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/to_string.hpp"

#include <algorithm>

namespace duckdb {

class Serializer;
class Deserializer;

//! How a trampoline branch receives the rows routed to it
enum class TrampolineBranchInputMode : uint8_t {
	//! Each producing execution's routed rows arrive as their own wave
	DEFAULT,
	//! Round-wide admission against all rows ever routed; one admitted wave per round
	DISTINCT,
	//! The round's routed rows arrive as one bag wave, coalesced without admission
	MERGE
};

//! Options of one trampoline branch, fixed at parse time
struct TrampolineBranchOptions {
	TrampolineBranchInputMode input_mode = TrampolineBranchInputMode::DEFAULT;
	//! Every row routed to the branch is also emitted (BRANCH n TEE)
	bool tee = false;

	bool Distinct() const {
		return input_mode == TrampolineBranchInputMode::DISTINCT;
	}
	bool Merge() const {
		return input_mode == TrampolineBranchInputMode::MERGE;
	}
	//! The branch coalesces its round at the boundary (DISTINCT or MERGE)
	bool Coalescing() const {
		return input_mode != TrampolineBranchInputMode::DEFAULT;
	}

	bool operator==(const TrampolineBranchOptions &other) const {
		return input_mode == other.input_mode && tee == other.tee;
	}
	bool operator!=(const TrampolineBranchOptions &other) const {
		return !(*this == other);
	}

	void Serialize(Serializer &serializer) const;
	static TrampolineBranchOptions Deserialize(Deserializer &deserializer);
};

//! The BRANCH labels of a trampoline. Branch slot i holds the i-th smallest label. An empty
//! list stands for the labels 1..n, the common case, so routing can index by selector value.
struct TrampolineBranchLabels {
	//! The label of branch slot i
	static idx_t Label(const vector<idx_t> &labels, idx_t slot) {
		return labels.empty() ? slot + 1 : labels[slot];
	}
	//! The slot of a positive label, or INVALID_INDEX when no branch carries it
	static idx_t Slot(const vector<idx_t> &labels, idx_t branch_count, idx_t label) {
		if (labels.empty()) {
			return label >= 1 && label <= branch_count ? label - 1 : DConstants::INVALID_INDEX;
		}
		auto entry = std::lower_bound(labels.begin(), labels.end(), label);
		if (entry == labels.end() || *entry != label) {
			return DConstants::INVALID_INDEX;
		}
		return NumericCast<idx_t>(entry - labels.begin());
	}
	//! Whether a deserialized label list is one the parser produces: empty, or one strictly ascending label per
	//! branch within 1 to the BIGINT maximum
	static bool IsValid(const vector<idx_t> &labels, idx_t branch_count) {
		if (labels.empty()) {
			return true;
		}
		if (labels.size() != branch_count || labels[0] < 1 ||
		    labels.back() > static_cast<idx_t>(NumericLimits<int64_t>::Maximum())) {
			return false;
		}
		for (idx_t slot = 1; slot < labels.size(); slot++) {
			if (labels[slot] <= labels[slot - 1]) {
				return false;
			}
		}
		return true;
	}
	//! The labels in ascending order, or an empty list when they are exactly 1..n
	static vector<idx_t> Normalize(vector<idx_t> labels) {
		std::sort(labels.begin(), labels.end());
		for (idx_t slot = 0; slot < labels.size(); slot++) {
			if (labels[slot] != slot + 1) {
				return labels;
			}
		}
		return vector<idx_t>();
	}
	//! The valid selector values, for error messages
	static string ValidValues(const vector<idx_t> &labels, idx_t branch_count) {
		if (labels.empty()) {
			return "0 to " + to_string(branch_count);
		}
		string result = "0 or one of ";
		for (idx_t slot = 0; slot < labels.size(); slot++) {
			result += (slot == 0 ? "" : ", ") + to_string(labels[slot]);
		}
		return result;
	}
};

} // namespace duckdb
