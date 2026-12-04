//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/aggregate_function_helpers.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/aggregate_function_input.hpp"
#include "duckdb/common/vector_operations/aggregate_executor.hpp"

namespace duckdb {

template <class STATE, class INPUT_TYPE, class OP>
inline aggregate_cluster_update_t AggregateFunction::UnaryClusterUpdateCallback() {
	if constexpr (AggregateExecutor::HasClusteredLocalState<OP, STATE>::value ||
	              AggregateExecutor::HasClusteredOperation<OP, INPUT_TYPE, STATE>::value) {
		return AggregateFunction::UnaryClusterUpdate<STATE, INPUT_TYPE, OP>;
	} else {
		return nullptr;
	}
}

template <class STATE, class RESULT_TYPE, class OP>
inline void AggregateFunction::WireFinalize(AggregateFunction &result) {
	if constexpr (OperationHasFinalize<STATE, RESULT_TYPE, OP>::value) {
		result.callbacks.finalize = AggregateFunction::StateFinalize<STATE, RESULT_TYPE, OP>;
	} else {
		if constexpr (HasScalarStateLayoutValue<STATE>::value) {
			static_assert(sizeof(typename StateLayoutValue<STATE>::type) == sizeof(RESULT_TYPE),
			              "the state value of an operation without Finalize must have the width of RESULT_TYPE");
		}
		CheckStateLayoutResult<STATE>(GetTypeId<RESULT_TYPE>());
		UseStateLayoutFinalize<STATE>(result);
	}
}

template <class STATE>
inline void AggregateFunction::UseStateLayoutFinalize(AggregateFunction &function) {
	CheckStateLayoutResult<STATE>(function.GetReturnType().InternalType());
	auto &read = StateValueRead<STATE>();
	function.callbacks.state_value_read = &read;
	function.callbacks.finalize = read.finalize;
}

template <class STATE>
inline const AggregateStateValueRead &AggregateFunction::StateValueRead() {
	static_assert(HasScalarStateLayoutValue<STATE>::value,
	              "UseStateLayoutFinalize needs a state layout holding a single scalar value");
	if constexpr (HasStructStateType<STATE>::value) {
		static const auto read =
		    AggregateStateValueRead::FromField(BuildStateField<typename STATE::STATE_TYPE>(), sizeof(STATE));
		return read;
	} else {
		static const auto read = AggregateStateValueRead::FromField(BuildStateField<STATE>(), sizeof(STATE));
		return read;
	}
}

template <class STATE>
inline void AggregateFunction::CheckStateLayoutResult(PhysicalType result_type) {
	static_assert(HasScalarStateLayoutValue<STATE>::value,
	              "UseStateLayoutFinalize needs a state layout holding a single scalar value");
	using VALUE_TYPE = typename StateLayoutValue<STATE>::type;
	if (!StorageTypeCompatible<VALUE_TYPE>(result_type)) {
		throw InternalException("UseStateLayoutFinalize: a state value stored as %s cannot finalize to %s",
		                        TypeIdToString(GetTypeId<VALUE_TYPE>()), TypeIdToString(result_type));
	}
}

template <class STATE, class RESULT_TYPE, class OP>
inline AggregateFunction AggregateFunction::NullaryAggregate(const LogicalType &return_type) {
	AggregateFunction result(
	    Identifier(), {}, return_type, AggregateFunction::StateSize<STATE>,
	    AggregateFunction::StateInitialize<STATE, OP>, AggregateFunction::NullaryScatterUpdate<STATE, OP>,
	    AggregateFunction::StateCombine<STATE, OP>, nullptr, FunctionNullHandling::DEFAULT_NULL_HANDLING,
	    AggregateFunction::NullaryClusterUpdate<STATE, OP>);
	WireFinalize<STATE, RESULT_TYPE, OP>(result);
	WireStructStateType<STATE>(result);
	return result;
}

template <class STATE, class INPUT_TYPE, class RESULT_TYPE, class OP, AggregateDestructorType destructor_type>
inline AggregateFunction AggregateFunction::UnaryAggregate(const LogicalType &input_type,
                                                           const LogicalType &return_type,
                                                           FunctionNullHandling null_handling) {
	AggregateFunction result(Identifier(), {input_type}, return_type, AggregateFunction::StateSize<STATE>,
	                         AggregateFunction::StateInitialize<STATE, OP, destructor_type>,
	                         AggregateFunction::UnaryScatterUpdate<STATE, INPUT_TYPE, OP>,
	                         AggregateFunction::StateCombine<STATE, OP>, nullptr, null_handling,
	                         UnaryClusterUpdateCallback<STATE, INPUT_TYPE, OP>());
	WireFinalize<STATE, RESULT_TYPE, OP>(result);
	// automatically wire up the destructor if the operation defines a Destroy method
	if constexpr (OperationHasDestroy<STATE, OP>::value) {
		result.callbacks.destructor = AggregateFunction::StateDestroy<STATE, OP>;
	}
	WireStructStateType<STATE>(result);
	return result;
}

template <class STATE, class INPUT_TYPE, class RESULT_TYPE, class OP, AggregateDestructorType destructor_type>
[[deprecated("Use UnaryAggregate instead - the destructor is now wired up automatically")]] inline AggregateFunction
AggregateFunction::UnaryAggregateDestructor(LogicalType input_type, LogicalType return_type) {
	auto aggregate = UnaryAggregate<STATE, INPUT_TYPE, RESULT_TYPE, OP, destructor_type>(input_type, return_type);
	aggregate.callbacks.destructor = AggregateFunction::StateDestroy<STATE, OP>;
	return aggregate;
}

template <class STATE, class A_TYPE, class B_TYPE, class RESULT_TYPE, class OP, AggregateDestructorType destructor_type>
inline AggregateFunction AggregateFunction::BinaryAggregate(const LogicalType &a_type, const LogicalType &b_type,
                                                            const LogicalType &return_type) {
	AggregateFunction result({a_type, b_type}, return_type, AggregateFunction::StateSize<STATE>,
	                         AggregateFunction::StateInitialize<STATE, OP, destructor_type>,
	                         AggregateFunction::BinaryScatterUpdate<STATE, A_TYPE, B_TYPE, OP>,
	                         AggregateFunction::StateCombine<STATE, OP>,
	                         AggregateFunction::StateFinalize<STATE, RESULT_TYPE, OP>, nullptr);
	WireStructStateType<STATE>(result);
	return result;
}

template <class STATE>
inline idx_t AggregateFunction::StateSize(AggregateStateInput &) {
	return sizeof(STATE);
}

template <class STATE, class OP, AggregateDestructorType destructor_type>
inline void AggregateFunction::StateInitialize(AggregateStateInput &, data_ptr_t *states, idx_t count) {
	// FIXME: we should remove the "destructor_type" option in the future
#if !defined(__GNUC__) || (__GNUC__ >= 5)
	static_assert(std::is_trivially_move_constructible<STATE>::value ||
	                  destructor_type == AggregateDestructorType::LEGACY,
	              "Aggregate state must be trivially move constructible");
#endif
	for (idx_t i = 0; i < count; i++) {
		if constexpr (OperationHasInitialize<STATE, OP>::value) {
			OP::Initialize(*reinterpret_cast<STATE *>(states[i]));
		} else {
			// if the operation does not define an Initialize method - initialize the state by zero-initializing it
			memset(states[i], 0, sizeof(STATE));
		}
	}
}

template <class STATE, class OP>
inline void AggregateFunction::NullaryScatterUpdate(Vector inputs[], AggregateInputData &aggr_input_data,
                                                    idx_t input_count, Vector &states, idx_t count) {
	D_ASSERT(input_count == 0);
	AggregateExecutor::NullaryScatter<STATE, OP>(states, aggr_input_data, count);
}

template <class STATE, class OP>
inline void AggregateFunction::NullaryUpdate(Vector inputs[], AggregateInputData &aggr_input_data, idx_t input_count,
                                             data_ptr_t state, idx_t count) {
	D_ASSERT(input_count == 0);
	AggregateExecutor::NullaryUpdate<STATE, OP>(state, aggr_input_data, count);
}

template <class STATE, class OP>
inline void AggregateFunction::NullaryClusterUpdate(Vector inputs[], AggregateInputData &aggr_input_data,
                                                    idx_t input_count, const ClusteredAggr &clustered, idx_t count) {
	D_ASSERT(input_count == 0);
	AggregateExecutor::NullaryClustUpdate<STATE, OP>(aggr_input_data, clustered, count);
}

template <class STATE, class T, class OP>
inline void AggregateFunction::UnaryScatterUpdate(Vector inputs[], AggregateInputData &aggr_input_data,
                                                  idx_t input_count, Vector &states, idx_t count) {
	D_ASSERT(input_count >= 1);
	AggregateExecutor::UnaryScatter<STATE, T, OP>(inputs[0], states, aggr_input_data, count);
}

template <class STATE, class INPUT_TYPE, class OP>
inline void AggregateFunction::UnaryUpdate(Vector inputs[], AggregateInputData &aggr_input_data, idx_t input_count,
                                           data_ptr_t state, idx_t count) {
	D_ASSERT(input_count >= 1);
	AggregateExecutor::UnaryUpdate<STATE, INPUT_TYPE, OP>(inputs[0], aggr_input_data, state, count);
}

template <class STATE, class INPUT_TYPE, class OP>
inline void AggregateFunction::UnaryClusterUpdate(Vector inputs[], AggregateInputData &aggr_input_data,
                                                  idx_t input_count, const ClusteredAggr &clustered, idx_t count) {
	D_ASSERT(input_count >= 1);
	AggregateExecutor::ExecuteUnaryClustered<STATE, INPUT_TYPE, OP>(inputs[0], aggr_input_data, clustered, count);
}

template <class STATE, class A_TYPE, class B_TYPE, class OP>
inline void AggregateFunction::BinaryScatterUpdate(Vector inputs[], AggregateInputData &aggr_input_data,
                                                   idx_t input_count, Vector &states, idx_t count) {
	D_ASSERT(input_count >= 2);
	AggregateExecutor::BinaryScatter<STATE, A_TYPE, B_TYPE, OP>(aggr_input_data, inputs[0], inputs[1], states, count);
}

template <class STATE, class A_TYPE, class B_TYPE, class OP>
inline void AggregateFunction::BinaryUpdate(Vector inputs[], AggregateInputData &aggr_input_data, idx_t input_count,
                                            data_ptr_t state, idx_t count) {
	D_ASSERT(input_count >= 2);
	AggregateExecutor::BinaryUpdate<STATE, A_TYPE, B_TYPE, OP>(aggr_input_data, inputs[0], inputs[1], state, count);
}

template <class STATE, class OP>
inline void AggregateFunction::StateCombine(Vector &source, Vector &target, AggregateInputData &aggr_input_data,
                                            idx_t count) {
	AggregateExecutor::Combine<STATE, OP>(source, target, aggr_input_data, count);
}

template <class STATE, class RESULT_TYPE, class OP>
inline void AggregateFunction::StateFinalize(Vector &states, AggregateFinalizeInputData &finalize_input_data,
                                             Vector &result, idx_t count, idx_t offset) {
	AggregateExecutor::Finalize<STATE, RESULT_TYPE, OP>(states, finalize_input_data, result, count, offset);
}

template <class STATE, class OP>
inline void AggregateFunction::StateVoidFinalize(Vector &states, AggregateFinalizeInputData &finalize_input_data,
                                                 Vector &result, idx_t count, idx_t offset) {
	AggregateExecutor::VoidFinalize<STATE, OP>(states, finalize_input_data, result, count, offset);
}

template <class STATE, class OP>
inline void AggregateFunction::StateDestroy(Vector &states, AggregateInputData &aggr_input_data, idx_t count) {
	AggregateExecutor::Destroy<STATE, OP>(states, aggr_input_data, count);
}

// Defined here (after BoundAggregateFunction is complete) so the lambda body can call GetReturnType().
template <class STATE>
inline void AggregateFunction::WireStructStateType(AggregateFunction &result) {
	if constexpr (HasStructStateType<STATE>::value) {
		result.SetStructStateExport(StructStateLayout<STATE>);
	} else if constexpr (HasPrimitiveLogicalType<STATE>::value) {
		result.SetStructStateExport([](AggregateLayoutInput &) {
			return AggregateStateLayout(PrimitiveToLogicalType<STATE>(), AlignValue<idx_t>(sizeof(STATE)));
		});
	}
}

template <class STATE>
inline AggregateStateLayout AggregateFunction::StructStateLayout(AggregateLayoutInput &input) {
	using ST = typename STATE::STATE_TYPE;
	auto &bound = input.function;
	AggregateStateLayout layout;
	if (bound.ReturnsExportedState()) {
		// the function has been modified for state export (see ExportAggregateFunction::SetStateExport) -
		// its return type IS the state type already
		layout.type = bound.GetReturnType();
	} else {
		layout.type = AggregateFunction::BuildStateLogical<ST, STATE>(bound);
	}
	layout.total_state_size = AlignValue<idx_t>(sizeof(STATE));
	layout.field = BuildStateField<ST>();
	AggregateStateField::PopulateListFunctions(layout.type, layout.field);
	return layout;
}

// Defined here (after BoundAggregateFunction is complete) so the body can access the bound function's types.
template <class ST, class STATE>
inline LogicalType AggregateFunction::BuildStateLogical(const BoundAggregateFunction &bound_function) {
	// the runtime types of the bound function - used to resolve StateReturnType/StateInputType sources
	StateLayoutTypeInfo info {bound_function.GetReturnType(), bound_function.GetArguments()};
	if constexpr (IsStateListType<ST>::value) {
		using SRC = typename ST::SOURCE_TYPE;
		if constexpr (IsStateTypeSource<SRC>::value) {
			return ResolveStateSourceType<SRC>(info);
		} else {
			// the element is described by a nested field descriptor (e.g. a sort key)
			return LogicalType::LIST(FieldToLogicalType<SRC>(info));
		}
	} else if constexpr (IsOptionalStateType<ST>::value) {
		using V = typename ST::value_type;
		if constexpr (IsStructStateType<V>::value) {
			return V::GetLogicalType(STATE::STATE_NAMES, info);
		} else {
			return FieldToLogicalType<V>(info);
		}
	} else {
		return ST::GetLogicalType(STATE::STATE_NAMES, info);
	}
}

} // namespace duckdb
