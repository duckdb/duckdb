#include "duckdb/execution/operator/scan/physical_positional_scan.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/transaction/transaction.hpp"

#include <utility>
#include "duckdb/common/vector_operations/vector_operations.hpp"

namespace duckdb {

PhysicalPositionalScan::PhysicalPositionalScan(PhysicalPlan &physical_plan, vector<LogicalType> types,
                                               PhysicalOperator &left, PhysicalOperator &right, bool left_marker,
                                               bool right_marker)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::POSITIONAL_SCAN, std::move(types),
                       MaxValue(left.estimated_cardinality, right.estimated_cardinality)) {
	auto append_scan = [&](PhysicalOperator &op, idx_t column_offset, bool add_marker) {
		const auto begin = child_tables.size();
		if (op.type == PhysicalOperatorType::TABLE_SCAN) {
			child_tables.emplace_back(op);
			table_offsets.push_back(column_offset);
		} else {
			auto &scan = op.Cast<PhysicalPositionalScan>();
			if (begin == 0) {
				D_ASSERT(column_offset == 0);
				child_tables = std::move(scan.child_tables);
				table_offsets = std::move(scan.table_offsets);
				markers = std::move(scan.markers);
			} else {
				child_tables.reserve(begin + scan.child_tables.size());
				for (idx_t i = 0; i < scan.child_tables.size(); i++) {
					child_tables.emplace_back(scan.child_tables[i]);
					table_offsets.push_back(column_offset + scan.table_offsets[i]);
				}
				for (auto &marker : scan.markers) {
					markers.push_back(
					    {column_offset + marker.column, begin + marker.begin_table, begin + marker.end_table});
				}
			}
		}
		if (add_marker) {
			markers.push_back({column_offset + op.types.size(), begin, child_tables.size()});
		}
	};
	append_scan(left, 0, left_marker);
	append_scan(right, left.types.size() + idx_t(left_marker), right_marker);
}

class PositionalScanGlobalSourceState : public GlobalSourceState {
public:
	PositionalScanGlobalSourceState(ClientContext &context, const PhysicalPositionalScan &op) {
		for (const auto &table : op.child_tables) {
			global_states.emplace_back(table.get().GetGlobalSourceState(context));
		}
	}

	vector<unique_ptr<GlobalSourceState>> global_states;

	idx_t MaxThreads() override {
		return 1;
	}
};

class PositionalTableScanner {
public:
	PositionalTableScanner(ExecutionContext &context, PhysicalOperator &table_p, GlobalSourceState &gstate_p)
	    : table(table_p), global_state(gstate_p), source_count(0), source_offset(0), exhausted(false) {
		local_state = table.GetLocalSourceState(context, gstate_p);
		source.Initialize(Allocator::Get(context.client), table.types);
	}

	idx_t Refill(ExecutionContext &context) {
		if (source_offset >= source_count) {
			if (!exhausted) {
				source.Reset();
				source_count = 0;

				InterruptState interrupt_state;
				OperatorSourceInput source_input {global_state, *local_state, interrupt_state};
				auto source_result = SourceResultType::HAVE_MORE_OUTPUT;
				while (source_result == SourceResultType::HAVE_MORE_OUTPUT && source_count == 0) {
					// TODO: this could as well just be propagated further, but for now iterating it is
					source_result = table.GetData(context, source, source_input);
					source_count = source.size();
					if (source_result == SourceResultType::BLOCKED) {
						throw NotImplementedException(
						    "Unexpected interrupt from table Source in PositionalTableScanner refill");
					}
				}
			}
			source_offset = 0;
		}

		const auto available = source_count - source_offset;
		if (!available) {
			if (!exhausted) {
				source.Reset();
				source_count = 0;
				for (idx_t i = 0; i < source.ColumnCount(); ++i) {
					auto &vec = source.data[i];
					ConstantVector::SetNull(vec, count_t(STANDARD_VECTOR_SIZE));
				}
				exhausted = true;
			}
		}

		return available;
	}

	//! Copy one output chunk and return the number of rows from this input before padding.
	idx_t CopyData(ExecutionContext &context, DataChunk &output, idx_t count, idx_t col_offset) {
		idx_t real_count = 0;
		if (!source_offset && (source_count >= count || exhausted)) {
			real_count = exhausted ? 0 : count;
			//	Fast track: aligned and has enough data
			for (idx_t i = 0; i < source.ColumnCount(); ++i) {
				output.data[col_offset + i].Reference(source.data[i]);
			}
			source_offset += count;
		} else {
			// Copy data
			for (idx_t target_offset = 0; target_offset < count;) {
				const auto needed = count - target_offset;
				const auto available = exhausted ? needed : (source_count - source_offset);
				const auto copy_count = MinValue(needed, available);
				if (!exhausted) {
					real_count += copy_count;
				}
				const auto source_end = source_offset + copy_count;
				for (idx_t i = 0; i < source.ColumnCount(); ++i) {
					VectorOperations::Copy(source.data[i], output.data[col_offset + i], source_end, source_offset,
					                       target_offset);
				}
				target_offset += copy_count;
				source_offset += copy_count;
				Refill(context);
			}
		}

		return real_count;
	}

	ProgressData GetProgress(ClientContext &context) {
		return table.GetProgress(context, global_state);
	}

	PhysicalOperator &table;
	GlobalSourceState &global_state;
	unique_ptr<LocalSourceState> local_state;
	DataChunk source;
	idx_t source_count;
	idx_t source_offset;
	bool exhausted;
};

class PositionalScanLocalSourceState : public LocalSourceState {
public:
	PositionalScanLocalSourceState(ExecutionContext &context, PositionalScanGlobalSourceState &gstate,
	                               const PhysicalPositionalScan &op, bool track_presence) {
		if (track_presence) {
			real_counts.resize(op.child_tables.size());
		}
		for (size_t i = 0; i < op.child_tables.size(); ++i) {
			auto &child = op.child_tables[i];
			auto &global_state = *gstate.global_states[i];
			scanners.emplace_back(make_uniq<PositionalTableScanner>(context, child, global_state));
		}
	}

	vector<unique_ptr<PositionalTableScanner>> scanners;
	vector<idx_t> real_counts;
};

unique_ptr<LocalSourceState> PhysicalPositionalScan::GetLocalSourceState(ExecutionContext &context,
                                                                         GlobalSourceState &gstate) const {
	return make_uniq<PositionalScanLocalSourceState>(context, gstate.Cast<PositionalScanGlobalSourceState>(), *this,
	                                                 !markers.empty());
}

unique_ptr<GlobalSourceState> PhysicalPositionalScan::GetGlobalSourceState(ClientContext &context) const {
	return make_uniq<PositionalScanGlobalSourceState>(context, *this);
}

SourceResultType PhysicalPositionalScan::GetDataInternal(ExecutionContext &context, DataChunk &output,
                                                         OperatorSourceInput &input) const {
	auto &lstate = input.local_state.Cast<PositionalScanLocalSourceState>();

	// Find the longest source block
	idx_t count = 0;
	for (auto &scanner : lstate.scanners) {
		count = MaxValue(count, scanner->Refill(context));
	}

	//	All done?
	if (!count) {
		return SourceResultType::FINISHED;
	}

	for (idx_t i = 0; i < lstate.scanners.size(); i++) {
		const auto real_count = lstate.scanners[i]->CopyData(context, output, count, table_offsets[i]);
		if (!markers.empty()) {
			lstate.real_counts[i] = real_count;
		}
	}
	for (auto &marker : markers) {
		// All real rows precede padding. A positional subtree lasts as long as its longest source.
		idx_t real_count = 0;
		for (idx_t i = marker.begin_table; i < marker.end_table; i++) {
			real_count = MaxValue(real_count, lstate.real_counts[i]);
		}
		auto &result = output.data[marker.column];
		if (real_count == count) {
			ConstantVector::Reference(result, Value::BOOLEAN(true), count_t(count));
		} else if (real_count == 0) {
			ConstantVector::SetNull(result, count_t(count));
		} else {
			auto writer = FlatVector::Writer<bool>(result, count);
			for (idx_t i = 0; i < real_count; i++) {
				writer.WriteValue(true);
			}
			for (idx_t i = real_count; i < count; i++) {
				writer.WriteNull();
			}
		}
	}

	output.SetChildCardinality(count);
	return SourceResultType::HAVE_MORE_OUTPUT;
}

ProgressData PhysicalPositionalScan::GetProgress(ClientContext &context, GlobalSourceState &gstate_p) const {
	auto &gstate = gstate_p.Cast<PositionalScanGlobalSourceState>();

	ProgressData res;

	for (size_t t = 0; t < child_tables.size(); ++t) {
		res.Add(child_tables[t].get().GetProgress(context, *gstate.global_states[t]));
	}

	return res;
}

bool PhysicalPositionalScan::Equals(const PhysicalOperator &other_p) const {
	if (type != other_p.type) {
		return false;
	}

	auto &other = other_p.Cast<PhysicalPositionalScan>();
	if (table_offsets != other.table_offsets || markers.size() != other.markers.size()) {
		return false;
	}
	for (size_t i = 0; i < child_tables.size(); ++i) {
		if (!child_tables[i].get().Equals(other.child_tables[i])) {
			return false;
		}
	}

	for (idx_t i = 0; i < markers.size(); i++) {
		auto &left = markers[i];
		auto &right = other.markers[i];
		if (left.column != right.column || left.begin_table != right.begin_table || left.end_table != right.end_table) {
			return false;
		}
	}
	return true;
}

vector<const_reference<PhysicalOperator>> PhysicalPositionalScan::GetChildren() const {
	auto result = PhysicalOperator::GetChildren();
	for (auto &entry : child_tables) {
		result.push_back(entry.get());
	}
	return result;
}

} // namespace duckdb
