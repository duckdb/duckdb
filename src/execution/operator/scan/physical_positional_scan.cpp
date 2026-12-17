#include "duckdb/execution/operator/scan/physical_positional_scan.hpp"

#include "duckdb/common/vector/constant_vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/parallel/interrupt.hpp"

namespace duckdb {

static bool IsPositionalSource(const PhysicalOperator &op) {
	return op.type == PhysicalOperatorType::TABLE_SCAN || op.type == PhysicalOperatorType::POSITIONAL_SCAN;
}

bool PhysicalPositionalScan::IsSupportedInput(const PhysicalOperator &input) {
	if (input.type == PhysicalOperatorType::PROJECTION) {
		return input.children.size() == 1 && IsPositionalSource(input.children[0].get()) && input.ParallelOperator();
	}
	return IsPositionalSource(input);
}

static PhysicalOperator &GetPositionalSource(PhysicalOperator &input) {
	return input.type == PhysicalOperatorType::PROJECTION ? input.children[0].get() : input;
}

PhysicalPositionalScan::PhysicalPositionalScan(PhysicalPlan &physical_plan, vector<LogicalType> types,
                                               PhysicalOperator &left, PhysicalOperator &right)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::POSITIONAL_SCAN, std::move(types),
                       MaxValue(left.estimated_cardinality, right.estimated_cardinality)) {
	D_ASSERT(IsSupportedInput(left));
	D_ASSERT(IsSupportedInput(right));
	auto append_input = [&](PhysicalOperator &input) {
		// A projection consumes the nested scan's rows before the outer scan pads its output.
		if (input.type != PhysicalOperatorType::POSITIONAL_SCAN) {
			inputs.emplace_back(input);
			return;
		}
		auto &nested = input.Cast<PhysicalPositionalScan>();
		if (inputs.empty()) {
			inputs = std::move(nested.inputs);
			return;
		}
		inputs.reserve(inputs.size() + nested.inputs.size());
		std::move(nested.inputs.begin(), nested.inputs.end(), std::back_inserter(inputs));
	};
	append_input(left);
	append_input(right);
}

class PositionalScanGlobalSourceState : public GlobalSourceState {
public:
	PositionalScanGlobalSourceState(ClientContext &context, const PhysicalPositionalScan &op) {
		for (const auto &input : op.inputs) {
			global_states.emplace_back(GetPositionalSource(input.get()).GetGlobalSourceState(context));
		}
	}

	vector<unique_ptr<GlobalSourceState>> global_states;

	idx_t MaxThreads() override {
		return 1;
	}
};

class PositionalInputScanner {
public:
	PositionalInputScanner(ExecutionContext &context, PhysicalOperator &input, GlobalSourceState &global_state)
	    : scan(GetPositionalSource(input)), global_state(global_state), source_count(0), source_offset(0),
	      exhausted(false) {
		local_state = scan.GetLocalSourceState(context, global_state);
		auto &allocator = Allocator::Get(context.client);
		if (input.type == PhysicalOperatorType::PROJECTION) {
			auto &projection = input.Cast<PhysicalProjection>();
			projection_executor = make_uniq<ExpressionExecutor>(context.client, projection.select_list);
			unprojected.Initialize(allocator, scan.types);
			projection.InitializeOutputChunk(allocator, source);
		} else {
			source.Initialize(allocator, scan.types);
		}
	}

	idx_t Refill(ExecutionContext &context) {
		if (source_offset < source_count) {
			return source_count - source_offset;
		}
		source_offset = 0;
		if (exhausted) {
			return 0;
		}
		auto &scan_chunk = projection_executor ? unprojected : source;
		InterruptState interrupt_state;
		OperatorSourceInput source_input {global_state, *local_state, interrupt_state};
		SourceResultType source_result;
		do {
			scan_chunk.Reset();
			source_result = scan.GetData(context, scan_chunk, source_input);
			if (source_result == SourceResultType::BLOCKED) {
				throw NotImplementedException("Unexpected interrupt from source in positional scan");
			}
			source_count = scan_chunk.size();
		} while (!source_count && source_result == SourceResultType::HAVE_MORE_OUTPUT);

		if (!source_count) {
			source.Reset();
			for (auto &vec : source.data) {
				ConstantVector::SetNull(vec, count_t(STANDARD_VECTOR_SIZE));
			}
			exhausted = true;
		} else if (projection_executor) {
			// Only evaluate expressions on real input rows. CopyData pads the resulting columns.
			source.Reset();
			projection_executor->Execute(unprojected, source);
		}

		return source_count;
	}

	idx_t CopyData(ExecutionContext &context, DataChunk &output, idx_t count, idx_t col_offset) {
		if (!source_offset && (source_count >= count || exhausted)) {
			// Reference an aligned chunk.
			for (idx_t i = 0; i < source.ColumnCount(); ++i) {
				output.data[col_offset + i].Reference(source.data[i]);
			}
			source_offset += count;
		} else {
			for (idx_t target_offset = 0; target_offset < count;) {
				const auto needed = count - target_offset;
				const auto available = exhausted ? needed : (source_count - source_offset);
				const auto copy_count = MinValue(needed, available);
				const auto source_end = source_offset + copy_count;
				for (idx_t i = 0; i < source.ColumnCount(); ++i) {
					VectorOperations::Copy(source.data[i], output.data[col_offset + i], source_end, source_offset,
					                       target_offset);
				}
				target_offset += copy_count;
				source_offset += copy_count;
				if (target_offset < count) {
					Refill(context);
				}
			}
		}
		return source.ColumnCount();
	}

private:
	PhysicalOperator &scan;
	GlobalSourceState &global_state;
	unique_ptr<LocalSourceState> local_state;
	unique_ptr<ExpressionExecutor> projection_executor;
	DataChunk unprojected;
	DataChunk source;
	idx_t source_count;
	idx_t source_offset;
	bool exhausted;
};

class PositionalScanLocalSourceState : public LocalSourceState {
public:
	PositionalScanLocalSourceState(ExecutionContext &context, PositionalScanGlobalSourceState &gstate,
	                               const PhysicalPositionalScan &op) {
		for (idx_t i = 0; i < op.inputs.size(); ++i) {
			scanners.emplace_back(make_uniq<PositionalInputScanner>(context, op.inputs[i], *gstate.global_states[i]));
		}
	}

	vector<unique_ptr<PositionalInputScanner>> scanners;
};

unique_ptr<LocalSourceState> PhysicalPositionalScan::GetLocalSourceState(ExecutionContext &context,
                                                                         GlobalSourceState &gstate) const {
	return make_uniq<PositionalScanLocalSourceState>(context, gstate.Cast<PositionalScanGlobalSourceState>(), *this);
}

unique_ptr<GlobalSourceState> PhysicalPositionalScan::GetGlobalSourceState(ClientContext &context) const {
	return make_uniq<PositionalScanGlobalSourceState>(context, *this);
}

SourceResultType PhysicalPositionalScan::GetDataInternal(ExecutionContext &context, DataChunk &output,
                                                         OperatorSourceInput &input) const {
	auto &lstate = input.local_state.Cast<PositionalScanLocalSourceState>();

	idx_t count = 0;
	for (auto &scanner : lstate.scanners) {
		count = MaxValue(count, scanner->Refill(context));
	}

	if (!count) {
		return SourceResultType::FINISHED;
	}

	idx_t col_offset = 0;
	for (auto &scanner : lstate.scanners) {
		col_offset += scanner->CopyData(context, output, count, col_offset);
	}
	output.SetChildCardinality(count);
	return SourceResultType::HAVE_MORE_OUTPUT;
}

ProgressData PhysicalPositionalScan::GetProgress(ClientContext &context, GlobalSourceState &gstate_p) const {
	auto &gstate = gstate_p.Cast<PositionalScanGlobalSourceState>();
	ProgressData res;
	for (idx_t i = 0; i < inputs.size(); ++i) {
		res.Add(GetPositionalSource(inputs[i].get()).GetProgress(context, *gstate.global_states[i]));
	}
	return res;
}

bool PhysicalPositionalScan::Equals(const PhysicalOperator &other_p) const {
	if (type != other_p.type) {
		return false;
	}

	auto &other = other_p.Cast<PhysicalPositionalScan>();
	if (inputs.size() != other.inputs.size()) {
		return false;
	}
	for (idx_t i = 0; i < inputs.size(); ++i) {
		if (!inputs[i].get().Equals(other.inputs[i])) {
			return false;
		}
	}
	return true;
}

vector<const_reference<PhysicalOperator>> PhysicalPositionalScan::GetChildren() const {
	auto result = PhysicalOperator::GetChildren();
	for (const auto &input : inputs) {
		result.emplace_back(input.get());
	}
	return result;
}

} // namespace duckdb
