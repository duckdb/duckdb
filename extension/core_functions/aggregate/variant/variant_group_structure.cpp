#include "core_functions/aggregate/variant_functions.hpp"
#include "duckdb/common/types/variant/variant_builder.hpp"
#include "duckdb/common/types/variant_iterator.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/function/aggregate_function.hpp"
#include "duckdb/function/variant/variant_structure.hpp"

namespace duckdb {

namespace {

struct VariantGroupStructureState {
	//! The combined structure of the aggregated rows, in the aggregate's arena (empty if there are none)
	VariantStructure structure;
};

struct VariantGroupStructureOperation {
	template <class STATE>
	static void Initialize(STATE &state) {
		state.structure = VariantStructure();
	}
};

void VariantGroupStructureUpdate(Vector inputs[], AggregateInputData &aggr_input_data, idx_t input_count,
                                 Vector &state_vector, idx_t count) {
	D_ASSERT(input_count == 1);
	const VectorIterator<VectorVariantType> variants(inputs[0]);
	const auto states = state_vector.Values<VariantGroupStructureState *>();
	VariantStructureScratch scratch;
	for (idx_t i = 0; i < count; i++) {
		// a SQL NULL is merged as a "NULL" structure, so the result is only NULL without rows
		states[i].GetValue()->structure.Merge(variants[i], aggr_input_data.allocator, scratch);
	}
}

void VariantGroupStructureCombine(Vector &source, Vector &target, AggregateInputData &aggr_input_data, idx_t count) {
	const auto sources = source.Values<const VariantGroupStructureState *>();
	const auto targets = target.Values<VariantGroupStructureState *>();
	const auto destructive = aggr_input_data.combine_type == AggregateCombineType::ALLOW_DESTRUCTIVE;
	VariantStructureScratch scratch;
	auto combine = [&](idx_t i) {
		const auto &source_structure = sources[i].GetValue()->structure;
		auto &target_structure = targets[i].GetValue()->structure;
		if (destructive && target_structure.IsEmpty()) {
			// the target may keep referencing the memory of the source
			target_structure = source_structure;
			return;
		}
		target_structure.Combine(source_structure, aggr_input_data.allocator, scratch);
	};
	if (!aggr_input_data.combine_multiplicities) {
		for (idx_t i = 0; i < count; i++) {
			combine(i);
		}
		return;
	}
	// combining a structure more than once does not change it
	const auto multiplicities = aggr_input_data.combine_multiplicities->Values<int64_t>();
	for (idx_t i = 0; i < count; i++) {
		const auto multiplicity = multiplicities[i];
		if (!multiplicity.IsValid()) {
			continue;
		}
		if (multiplicity.GetValue() < 0) {
			InvalidInputException::Throw("combine_aggr multiplicity must be non-negative");
		}
		if (multiplicity.GetValue() > 0) {
			combine(i);
		}
	}
}

class VariantGroupStructureSource {
public:
	explicit VariantGroupStructureSource(const VectorIterator<VariantGroupStructureState *> &states) : states(states) {
	}

	//! Returns whether the row is a SQL NULL
	bool Emit(idx_t row, VariantBuilder &builder) {
		const auto &structure = states[row].GetValue()->structure;
		if (structure.IsEmpty()) {
			return true;
		}
		structure.Emit(builder, scratch);
		return false;
	}

private:
	const VectorIterator<VariantGroupStructureState *> &states;
	VariantStructureScratch scratch;
};

void VariantGroupStructureFinalize(Vector &state_vector, AggregateFinalizeInputData &, Vector &result, idx_t count,
                                   idx_t offset) {
	D_ASSERT(result.GetType().id() == LogicalTypeId::VARIANT);
	const auto states = state_vector.Values<VariantGroupStructureState *>();
	Vector structures(LogicalType::VARIANT(), count);
	VariantGroupStructureSource source(states);
	BuildVariant(source, count, structures);

	VectorOperations::Copy(structures, result, count, 0, offset);
	FlatVector::SetSize(result, offset + count);
}

} // namespace

AggregateFunction VariantGroupStructureFun::GetFunction() {
	using STATE = VariantGroupStructureState;
	using OP = VariantGroupStructureOperation;
	AggregateFunction function({LogicalType::VARIANT()}, LogicalType::VARIANT(), AggregateFunction::StateSize<STATE>,
	                           AggregateFunction::StateInitialize<STATE, OP>, VariantGroupStructureUpdate,
	                           VariantGroupStructureCombine, VariantGroupStructureFinalize,
	                           FunctionNullHandling::SPECIAL_HANDLING);
	function.GetSignature().GetParameter(0).SetName("value");
	function.SetOrderDependent(AggregateOrderDependent::NOT_ORDER_DEPENDENT);
	function.SetDistinctDependent(AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT);
	return function;
}

} // namespace duckdb
