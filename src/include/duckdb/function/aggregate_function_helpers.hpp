//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/aggregate_function_helpers.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/aggregate_state_layout.hpp"

#include "duckdb/function/aggregate_function_input.hpp"
#include "duckdb/common/vector_operations/aggregate_executor.hpp"

namespace duckdb {

template <class STATE>
struct AggregateFunctionHelpers {
	template <class INPUT_TYPE, class OP>
	static aggregate_cluster_update_t UnaryClusterUpdateCallback() {
		if constexpr (AggregateExecutor::HasClusteredLocalState<OP, STATE>::value ||
		              AggregateExecutor::HasClusteredOperation<OP, INPUT_TYPE, STATE>::value) {
			return AggregateFunction::UnaryClusterUpdate<STATE, INPUT_TYPE, OP>;
		} else {
			return nullptr;
		}
	}

	template <class RESULT_TYPE, class OP>
	static void WireFinalize(AggregateFunction &result) {
		if constexpr (AggregateFunction::OperationHasFinalize<STATE, RESULT_TYPE, OP>::value) {
			result.callbacks.finalize = AggregateFunction::StateFinalize<STATE, RESULT_TYPE, OP>;
		} else {
			if constexpr (HasScalarStateLayoutValue<STATE>::value) {
				static_assert(sizeof(typename StateLayoutValue<STATE>::type) == sizeof(RESULT_TYPE),
				              "the state value of an operation without Finalize must have the width of RESULT_TYPE");
			}
			AggregateFunction::CheckStateLayoutResult<STATE>(GetTypeId<RESULT_TYPE>());
			AggregateFunction::UseStateLayoutFinalize<STATE>(result);
		}
	}

	static void UseStateLayoutFinalize(AggregateFunction &function) {
		AggregateFunction::CheckStateLayoutResult<STATE>(function.GetReturnType().InternalType());
		auto &read = AggregateFunction::StateValueRead<STATE>();
		function.callbacks.state_value_read = &read;
		function.callbacks.finalize = read.finalize;
	}

	static const AggregateStateValueRead &StateValueRead() {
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

	static void CheckStateLayoutResult(PhysicalType result_type) {
		static_assert(HasScalarStateLayoutValue<STATE>::value,
		              "UseStateLayoutFinalize needs a state layout holding a single scalar value");
		using VALUE_TYPE = typename StateLayoutValue<STATE>::type;
		if (!StorageTypeCompatible<VALUE_TYPE>(result_type)) {
			throw InternalException("UseStateLayoutFinalize: a state value stored as %s cannot finalize to %s",
			                        TypeIdToString(GetTypeId<VALUE_TYPE>()), TypeIdToString(result_type));
		}
	}

	template <class RESULT_TYPE, class OP>
	static AggregateFunction NullaryAggregate(const LogicalType &return_type) {
		AggregateFunction result(
		    Identifier(), {}, return_type, AggregateFunction::StateSize<STATE>,
		    AggregateFunction::StateInitialize<STATE, OP>, AggregateFunction::NullaryScatterUpdate<STATE, OP>,
		    AggregateFunction::StateCombine<STATE, OP>, nullptr, FunctionNullHandling::DEFAULT_NULL_HANDLING,
		    AggregateFunction::NullaryClusterUpdate<STATE, OP>);
		AggregateFunction::WireFinalize<STATE, RESULT_TYPE, OP>(result);
		AggregateFunction::WireStructStateType<STATE>(result);
		return result;
	}

	template <class INPUT_TYPE, class RESULT_TYPE, class OP, AggregateDestructorType destructor_type>
	static AggregateFunction UnaryAggregate(const LogicalType &input_type, const LogicalType &return_type,
	                                        FunctionNullHandling null_handling) {
		AggregateFunction result(Identifier(), {input_type}, return_type, AggregateFunction::StateSize<STATE>,
		                         AggregateFunction::StateInitialize<STATE, OP, destructor_type>,
		                         AggregateFunction::UnaryScatterUpdate<STATE, INPUT_TYPE, OP>,
		                         AggregateFunction::StateCombine<STATE, OP>, nullptr, null_handling,
		                         AggregateFunction::UnaryClusterUpdateCallback<STATE, INPUT_TYPE, OP>());
		AggregateFunction::WireFinalize<STATE, RESULT_TYPE, OP>(result);
		// automatically wire up the destructor if the operation defines a Destroy method
		if constexpr (AggregateFunction::OperationHasDestroy<STATE, OP>::value) {
			result.callbacks.destructor = AggregateFunction::StateDestroy<STATE, OP>;
		}
		AggregateFunction::WireStructStateType<STATE>(result);
		return result;
	}

	template <class INPUT_TYPE, class RESULT_TYPE, class OP, AggregateDestructorType destructor_type>
	static AggregateFunction UnaryAggregateDestructor(LogicalType input_type, LogicalType return_type) {
		auto aggregate = AggregateFunction::UnaryAggregate<STATE, INPUT_TYPE, RESULT_TYPE, OP, destructor_type>(
		    input_type, return_type);
		aggregate.callbacks.destructor = AggregateFunction::StateDestroy<STATE, OP>;
		return aggregate;
	}

	template <class A_TYPE, class B_TYPE, class RESULT_TYPE, class OP, AggregateDestructorType destructor_type>
	static AggregateFunction BinaryAggregate(const LogicalType &a_type, const LogicalType &b_type,
	                                         const LogicalType &return_type) {
		AggregateFunction result({a_type, b_type}, return_type, AggregateFunction::StateSize<STATE>,
		                         AggregateFunction::StateInitialize<STATE, OP, destructor_type>,
		                         AggregateFunction::BinaryScatterUpdate<STATE, A_TYPE, B_TYPE, OP>,
		                         AggregateFunction::StateCombine<STATE, OP>,
		                         AggregateFunction::StateFinalize<STATE, RESULT_TYPE, OP>, nullptr);
		AggregateFunction::WireStructStateType<STATE>(result);
		return result;
	}

	static idx_t StateSize(AggregateStateInput &) {
		return sizeof(STATE);
	}

	template <class OP, AggregateDestructorType destructor_type>
	static void StateInitialize(AggregateStateInput &, data_ptr_t *states, idx_t count) {
		// FIXME: we should remove the "destructor_type" option in the future
#if !defined(__GNUC__) || (__GNUC__ >= 5)
		static_assert(std::is_trivially_move_constructible<STATE>::value ||
		                  destructor_type == AggregateDestructorType::LEGACY,
		              "Aggregate state must be trivially move constructible");
#endif
		for (idx_t i = 0; i < count; i++) {
			if constexpr (AggregateFunction::OperationHasInitialize<STATE, OP>::value) {
				AggregateFunction::InitializeState<STATE, OP>(*reinterpret_cast<STATE *>(states[i]));
			} else {
				// if the operation does not define an Initialize method - initialize the state by zero-initializing it
				memset(states[i], 0, sizeof(STATE));
			}
		}
	}

	template <class OP>
	static void NullaryScatterUpdate(Vector inputs[], AggregateInputData &aggr_input_data, idx_t input_count,
	                                 Vector &states, idx_t count) {
		D_ASSERT(input_count == 0);
		AggregateExecutor::NullaryScatter<STATE, OP>(states, aggr_input_data, count);
	}

	template <class OP>
	static void NullaryUpdate(Vector inputs[], AggregateInputData &aggr_input_data, idx_t input_count, data_ptr_t state,
	                          idx_t count) {
		D_ASSERT(input_count == 0);
		AggregateExecutor::NullaryUpdate<STATE, OP>(state, aggr_input_data, count);
	}

	template <class OP>
	static void NullaryClusterUpdate(Vector inputs[], AggregateInputData &aggr_input_data, idx_t input_count,
	                                 const ClusteredAggr &clustered, idx_t count) {
		D_ASSERT(input_count == 0);
		AggregateExecutor::NullaryClustUpdate<STATE, OP>(aggr_input_data, clustered, count);
	}

	template <class T, class OP>
	static void UnaryScatterUpdate(Vector inputs[], AggregateInputData &aggr_input_data, idx_t input_count,
	                               Vector &states, idx_t count) {
		D_ASSERT(input_count >= 1);
		AggregateExecutor::UnaryScatter<STATE, T, OP>(inputs[0], states, aggr_input_data, count);
	}

	template <class INPUT_TYPE, class OP>
	static void UnaryUpdate(Vector inputs[], AggregateInputData &aggr_input_data, idx_t input_count, data_ptr_t state,
	                        idx_t count) {
		D_ASSERT(input_count >= 1);
		AggregateExecutor::UnaryUpdate<STATE, INPUT_TYPE, OP>(inputs[0], aggr_input_data, state, count);
	}

	template <class INPUT_TYPE, class OP>
	static void UnaryClusterUpdate(Vector inputs[], AggregateInputData &aggr_input_data, idx_t input_count,
	                               const ClusteredAggr &clustered, idx_t count) {
		D_ASSERT(input_count >= 1);
		AggregateExecutor::ExecuteUnaryClustered<STATE, INPUT_TYPE, OP>(inputs[0], aggr_input_data, clustered, count);
	}

	template <class A_TYPE, class B_TYPE, class OP>
	static void BinaryScatterUpdate(Vector inputs[], AggregateInputData &aggr_input_data, idx_t input_count,
	                                Vector &states, idx_t count) {
		D_ASSERT(input_count >= 2);
		AggregateExecutor::BinaryScatter<STATE, A_TYPE, B_TYPE, OP>(aggr_input_data, inputs[0], inputs[1], states,
		                                                            count);
	}

	template <class A_TYPE, class B_TYPE, class OP>
	static void BinaryUpdate(Vector inputs[], AggregateInputData &aggr_input_data, idx_t input_count, data_ptr_t state,
	                         idx_t count) {
		D_ASSERT(input_count >= 2);
		AggregateExecutor::BinaryUpdate<STATE, A_TYPE, B_TYPE, OP>(aggr_input_data, inputs[0], inputs[1], state, count);
	}

	template <class OP>
	static void StateCombine(Vector &source, Vector &target, AggregateInputData &aggr_input_data, idx_t count) {
		AggregateExecutor::Combine<STATE, OP>(source, target, aggr_input_data, count);
	}

	template <class RESULT_TYPE, class OP>
	static void StateFinalize(Vector &states, AggregateFinalizeInputData &finalize_input_data, Vector &result,
	                          idx_t count, idx_t offset) {
		AggregateExecutor::Finalize<STATE, RESULT_TYPE, OP>(states, finalize_input_data, result, count, offset);
	}

	template <class OP>
	static void StateVoidFinalize(Vector &states, AggregateFinalizeInputData &finalize_input_data, Vector &result,
	                              idx_t count, idx_t offset) {
		AggregateExecutor::VoidFinalize<STATE, OP>(states, finalize_input_data, result, count, offset);
	}

	template <class OP>
	static void StateDestroy(Vector &states, AggregateInputData &aggr_input_data, idx_t count) {
		AggregateExecutor::Destroy<STATE, OP>(states, aggr_input_data, count);
	}

	// Defined here (after BoundAggregateFunction is complete) so the lambda body can call GetReturnType().
	static void WireStructStateType(AggregateFunction &result) {
		if constexpr (HasStructStateType<STATE>::value) {
			result.SetStructStateExport(AggregateFunction::StructStateLayout<STATE>);
		} else if constexpr (HasPrimitiveLogicalType<STATE>::value) {
			result.SetStructStateExport([](AggregateLayoutInput &) {
				return AggregateStateLayout(PrimitiveToLogicalType<STATE>(), AlignValue<idx_t>(sizeof(STATE)));
			});
		}
	}

	static AggregateStateLayout StructStateLayout(AggregateLayoutInput &input) {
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
	template <class ST>
	static LogicalType BuildStateLogical(const BoundAggregateFunction &bound_function) {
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
};

} // namespace duckdb
