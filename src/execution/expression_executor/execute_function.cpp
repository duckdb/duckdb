#include "duckdb/common/autovec.hpp"
#include "duckdb/common/vector/for_vector.hpp"
#include "duckdb/common/enums/debug_verification_mode.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"

namespace duckdb {

ExecuteFunctionState::ExecuteFunctionState(const Expression &expr, ExpressionExecutorState &root)
    : ExpressionState(expr, root) {
	// Check if the expression is eligible for dictionary optimization
	if (!expr.IsConsistent() || expr.IsVolatile() || expr.CanThrow()) {
		return; // Needs to be consistent, non-volatile, and non-throwing
	}

	if (expr.GetReturnType().InternalType() == PhysicalType::STRUCT) {
		return; // FIXME: get this working for STRUCT
	}

	// Collect the non-constant children, marking the expression as eligible for dictionary optimization
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_FUNCTION: {
		auto &bound_function = expr.Cast<BoundFunctionExpression>();
		dense_autovec_capable = bound_function.Function().GetAutoVectorized() && CpuBenefitsFromAutoVec();
		auto &children = bound_function.GetChildren();
		for (idx_t child_idx = 0; child_idx < children.size(); child_idx++) {
			auto &child = *children[child_idx];
			if (child.IsFoldable()) {
				continue; // Constant
			}
			if (child.GetReturnType().InternalType() == PhysicalType::STRUCT) {
				dictionary_input_indices.clear();
				break; // FIXME
			}
			dictionary_input_indices.push_back(child_idx);
		}
		if (dictionary_input_indices.size() > 1 && !dense_autovec_capable) {
			dictionary_input_indices.clear(); // only the dense path can evaluate several dictionaries
		}
		break;
	}
	default:
		break;
	}
}

ExecuteFunctionState::~ExecuteFunctionState() {
}

bool ExecuteFunctionState::TryExecuteDictionaryExpression(const BoundFunctionExpression &expr, DataChunk &args,
                                                          ExpressionState &state, Vector &result) {
	static constexpr idx_t MAX_DICTIONARY_SIZE_THRESHOLD = 20000;
	static constexpr double CHUNK_FILL_RATIO_THRESHOLD = 0.5;

	if (dictionary_input_indices.size() != 1) {
		return false; // This expression is not eligible for dictionary optimization
	}

	// Figure out if we can do the optimization
	const auto &unary_input = args.data[dictionary_input_indices[0]];
	if (unary_input.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
		return false; // Not a dictionary
	}

	const auto input_dictionary_size_opt = DictionaryVector::DictionarySize(unary_input);
	const auto &input_dictionary_id = DictionaryVector::DictionaryId(unary_input);
	if (!input_dictionary_size_opt.IsValid() || input_dictionary_id.empty()) {
		return false; // Not a dictionary that comes from storage
	}

	const auto input_dictionary_size = input_dictionary_size_opt.GetIndex();
	if (input_dictionary_size >= MAX_DICTIONARY_SIZE_THRESHOLD) {
		return false; // Dictionary is too large, bail
	}

	if (!output_dictionary || current_input_dictionary_id != input_dictionary_id) {
		// We haven't seen this dictionary before
		for (idx_t col_idx = 0; col_idx < args.ColumnCount(); col_idx++) {
			if (col_idx == dictionary_input_indices[0]) {
				continue;
			}
			if (args.data[col_idx].GetVectorType() != VectorType::CONSTANT_VECTOR) {
				// these arguments are foldable, so ExpressionExecutor::Execute normalized them to constant vectors -
				// replaying a vector sized to args.size() over the dictionary entries would read it out of bounds
				throw InternalException(
				    "Dictionary expression execution of %s: foldable argument %llu is not a constant vector",
				    expr.Function().GetName(), col_idx);
			}
		}
		const auto chunk_fill_ratio = static_cast<double>(args.size()) / STANDARD_VECTOR_SIZE;
		if (input_dictionary_size > STANDARD_VECTOR_SIZE && chunk_fill_ratio <= CHUNK_FILL_RATIO_THRESHOLD) {
			// If the dictionary size is <= STANDARD_VECTOR_SIZE, we always do the optimization
			// If it's greater, we only do the optimization if the chunk is more than 50% full
			// This protects the optimization against selective filters
			return false;
		}

		// We can do dictionary optimization! Re-initialize
		// We only store the new dictionary in the state after it has been fully computed,
		// so that a function that throws halfway through does not leave a partially initialized dictionary behind
		auto new_dictionary = DictionaryVector::CreateReusableDictionary(result.GetType(), input_dictionary_size);

		// Set up the input chunk
		DataChunk input_chunk;
		input_chunk.InitializeEmpty(args.GetTypes());
		for (idx_t col_idx = 0; col_idx < args.ColumnCount(); col_idx++) {
			if (col_idx != dictionary_input_indices[0]) {
				input_chunk.data[col_idx].Reference(args.data[col_idx]);
			}
		}

		// Loop over the dictionary, executing at most STANDARD_VECTOR_SIZE at a time
		for (idx_t offset = 0; offset < input_dictionary_size; offset += STANDARD_VECTOR_SIZE) {
			const auto count = MinValue<idx_t>(input_dictionary_size - offset, STANDARD_VECTOR_SIZE);

			// Offset the input dictionary
			Vector offset_input(DictionaryVector::Child(unary_input), offset, offset + count);
			input_chunk.data[dictionary_input_indices[0]].Reference(offset_input);
			input_chunk.SetChildCardinality(count);

			// Execute, storing the result in an intermediate vector, and copying it to the output dictionary
			Vector output_intermediate(result.GetType());
			expr.Function().Execute(input_chunk, state, output_intermediate);
			VectorOperations::Copy(output_intermediate, new_dictionary->data, count, 0, offset);
		}

		output_dictionary = std::move(new_dictionary);
		current_input_dictionary_id = input_dictionary_id;
	}

	// Result references the dictionary
	result.Dictionary(output_dictionary, DictionaryVector::SelVector(unary_input), args.size());

	return true;
}

//! Chunks below this fill cannot amortize the widened-kernel entry overhead
static bool AutoVecCountPaysOff(idx_t count) {
	return count >= STANDARD_VECTOR_SIZE / 4;
}

//! Evaluate the function once per dictionary entry when every non-constant input indexes the same dictionary.
//! An auto-vectorized kernel computes the whole (small) dictionary for less than the per-row work it replaces.
bool ExecuteFunctionState::TryExecuteDenseFunction(const BoundFunctionExpression &expr, DataChunk &args,
                                                   ExpressionState &state, Vector &result) {
	if (!dense_autovec_capable || dictionary_input_indices.empty() || !AutoVecCountPaysOff(args.size())) {
		return false;
	}
	const auto &first_input = args.data[dictionary_input_indices[0]];
	if (first_input.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
		return false;
	}
	const auto dictionary_size_opt = DictionaryVector::DictionarySize(first_input);
	if (!dictionary_size_opt.IsValid()) {
		return false;
	}
	const auto dictionary_size = dictionary_size_opt.GetIndex();
	// the lane width the kernel runs at: a narrow payload behind the dictionary pays off like the slice that made it,
	// and reading it per row would widen it unread, so the row count alone never rules the dense evaluation out
	auto lane_width = GetTypeIdSize(result.GetType().InternalType());
	auto &first_child = DictionaryVector::Child(first_input);
	const bool narrow_child = ForVector::IsFor(first_child);
	if (narrow_child) {
		lane_width = MinValue(lane_width, ForVector::StoredWidth(first_child));
	} else if (!AutoVecCountPaysOff(args.size())) {
		return false;
	}
	if (dictionary_size > STANDARD_VECTOR_SIZE || !DenseAutoVecPaysOff(args.size(), dictionary_size, lane_width)) {
		return false;
	}
	auto &input_sel = DictionaryVector::SelVector(first_input);
	for (idx_t i = 1; i < dictionary_input_indices.size(); i++) { // every input must index the same dictionary
		const auto &input = args.data[dictionary_input_indices[i]];
		if (input.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
			return false;
		}
		const auto size = DictionaryVector::DictionarySize(input);
		if (!size.IsValid() || size.GetIndex() != dictionary_size ||
		    !SelectionVector::SameSelection(input_sel, DictionaryVector::SelVector(input))) {
			return false;
		}
	}
	if (!dense_output_dictionary || dense_output_dictionary->data.size() != dictionary_size) {
		dense_output_dictionary = DictionaryVector::CreateReusableDictionary(result.GetType(), dictionary_size);
		dense_output_dictionary->id.clear(); // the contents change per chunk: no stable dictionary id
	}
	if (dictionary_input_chunk.data.empty()) {
		dictionary_input_chunk.InitializeEmpty(args.GetTypes()); // reused across chunks
	}
	dense_argument_buffers.clear();
	for (idx_t i = 0; i < args.ColumnCount(); i++) {
		dictionary_input_chunk.data[i].Reference(args.data[i]); // constants stay as-is
		dense_argument_buffers.push_back(args.data[i].GetBufferRef());
	}
	for (auto idx : dictionary_input_indices) {
		dictionary_input_chunk.data[idx].Reference(DictionaryVector::Child(args.data[idx]));
	}
	dictionary_input_chunk.SetChildCardinality(dictionary_size);
	expr.Function().Execute(dictionary_input_chunk, state, dense_output_dictionary->data);
	// the constant arguments share their buffers with args: give them their size back
	for (auto &buffer : dense_argument_buffers) {
		if (buffer) {
			buffer->SetVectorSize(args.size());
		}
	}
	dense_argument_buffers.clear();
	result.Dictionary(dense_output_dictionary, input_sel, args.size());
	return true;
}

void ExecuteFunctionState::ResetDictionaryStates() {
	// Clear the cached dictionary information
	current_input_dictionary_id.clear();
	output_dictionary.reset();

	for (const auto &child_state : child_states) {
		child_state->ResetDictionaryStates();
	}
}

unique_ptr<ExpressionState> ExpressionExecutor::InitializeState(const BoundFunctionExpression &expr,
                                                                ExpressionExecutorState &root) {
	auto result = make_uniq<ExecuteFunctionState>(expr, root);
	for (auto &child : expr.GetChildren()) {
		result->AddChild(*child);
	}

	result->Finalize();
	if (expr.Function().HasInitStateCallback()) {
		try {
			result->local_state = expr.Function().GetInitStateCallback()(*result, expr, expr.BindInfo().get());
		} catch (std::exception &ex) {
			ErrorData error(ex);
			if (!root.inside_try || !Exception::IsExecutionError(error.Type())) {
				throw;
			}
			result->init_error = std::move(error);
		}
	}
	return std::move(result);
}

static void VerifyNullHandling(const BoundFunctionExpression &expr, DataChunk &args, Vector &result) {
	if (DBConfigOptions::global_verification_mode != DebugVerificationMode::VERIFY_FUNCTIONS) {
		return;
	}
	if (args.data.empty() || expr.Function().GetNullHandling() != FunctionNullHandling::DEFAULT_NULL_HANDLING) {
		return;
	}

	// Combine all the argument validity masks into a flat validity mask
	idx_t count = args.size();
	ValidityMask combined_mask(count);
	for (const auto &arg : args.data) {
		auto entries = arg.Validity();
		if (!entries.CanHaveNull()) {
			continue;
		}
		for (idx_t i = 0; i < count; i++) {
			if (!entries.IsValid(i)) {
				combined_mask.SetInvalid(i);
			}
		}
	}

	// Default is that if any of the arguments are NULL, the result is also NULL
	auto result_validity = result.Validity();
	for (idx_t i = 0; i < count; i++) {
		if (!combined_mask.RowIsValid(i) && result_validity.IsValid(i)) {
			throw InternalException(
			    "VerifyNullHandling failed for scalar function %s: row %d has a NULL argument but the result is "
			    "not NULL - functions with default NULL handling should return NULL for any NULL input",
			    expr.Function().GetName(), i);
		}
	}
}

static idx_t SelectBooleanResult(Vector &result, const SelectionVector *sel, idx_t count, SelectionVector *true_sel,
                                 SelectionVector *false_sel) {
	return UnaryExecutor::Select<bool>(
	    result, sel, count, [](bool value) { return value; }, true_sel, false_sel);
}

static void SetConstantArgumentCardinality(DataChunk &arguments, vector<buffer_ptr<VectorBuffer>> &buffers) {
	buffers.clear();
	for (auto &arg : arguments.data) {
		buffers.push_back(arg.GetBufferRef());
	}
	arguments.SetChildCardinality(1ULL);
}

static void RestoreConstantArgumentCardinality(DataChunk &arguments, vector<buffer_ptr<VectorBuffer>> &buffers,
                                               idx_t count) {
	for (auto &arg : arguments.data) {
		arg.SetVectorType(VectorType::CONSTANT_VECTOR);
	}
	arguments.SetChildCardinality(count);
	// the function can have replaced an argument's buffer (e.g. by flattening it)
	for (auto &buffer : buffers) {
		if (buffer) {
			buffer->SetVectorSize(count);
		}
	}
	buffers.clear();
}

static void ExecuteConstantSelectFunction(const BoundFunctionExpression &expr, DataChunk &args, ExpressionState &state,
                                          Vector &result) {
	D_ASSERT(args.size() == 1);
	result.SetVectorType(VectorType::CONSTANT_VECTOR);
	ConstantVector::Validity(result).SetAllValid(1);

	SelectionVector true_sel(1);
	SelectionVector false_sel(1);
	auto true_count = expr.Function().Select(args, state, nullptr, &true_sel, &false_sel);
	*ConstantVector::GetData<bool>(result) = true_count == 1;
}

void ExpressionExecutor::Execute(const BoundFunctionExpression &expr, ExpressionState *state,
                                 const SelectionVector *sel, idx_t count, Vector &result) {
	state->intermediate_chunk.Reset();
	auto &arguments = state->intermediate_chunk;
	// if the input is constant and there function is non-volatile we only need to run it on one value
	bool all_constant = true;
	if (expr.Function().GetStability() == FunctionStability::VOLATILE) {
		// we cannot optimize away constant vectors for volatile functions
		all_constant = false;
	}
	auto default_null_handling = expr.Function().GetNullHandling() == FunctionNullHandling::DEFAULT_NULL_HANDLING;
	if (!state->types.empty()) {
		for (idx_t i = 0; i < expr.GetChildren().size(); i++) {
			D_ASSERT(state->types[i] == expr.GetChildren()[i]->GetReturnType());
			Execute(*expr.GetChildren()[i], state->child_states[i].get(), sel, count, arguments.data[i]);
			if (arguments.data[i].GetVectorType() != VectorType::CONSTANT_VECTOR) {
				all_constant = false;
			} else if (default_null_handling && ConstantVector::IsNull(arguments.data[i])) {
				// constant NULL input: result is NULL
				ConstantVector::SetNull(result, count_t(count));
				return;
			}
		}
	}
	auto &execute_function_state = state->Cast<ExecuteFunctionState>();
	if (execute_function_state.init_error.HasError()) {
		execute_function_state.init_error.Throw();
	}
	if (all_constant) {
		// if all arguments are constant temporarily set the child cardinality to 1
		SetConstantArgumentCardinality(arguments, execute_function_state.constant_argument_buffers);
	} else {
		arguments.SetChildCardinality(count);
	}
	arguments.Verify(context.GetDatabase());

	auto dictionary_executed =
	    expr.Function().HasFunctionCallback() && !all_constant &&
	    (execute_function_state.TryExecuteDictionaryExpression(expr, arguments, *state, result) ||
	     execute_function_state.TryExecuteDenseFunction(expr, arguments, *state, result));
	if (!dictionary_executed) {
		if (expr.Function().HasFunctionCallback()) {
			expr.Function().Execute(arguments, *state, result);
		} else if (all_constant && expr.Function().HasSelectCallback()) {
			ExecuteConstantSelectFunction(expr, arguments, *state, result);
		} else {
			throw InternalException("Scalar function %s has no execution callback", expr.Function().GetName());
		}
	}
	if (all_constant) {
		RestoreConstantArgumentCardinality(arguments, execute_function_state.constant_argument_buffers, count);
		// ensure the result type is constant
		result.FlattenAndSetConstant();
	}
	FlatVector::SetSize(result, count_t(count));

	VerifyNullHandling(expr, arguments, result);
	D_ASSERT(result.GetType() == expr.GetReturnType());
}

idx_t ExpressionExecutor::Select(const BoundFunctionExpression &expr, ExpressionState *state,
                                 const SelectionVector *sel, idx_t count, SelectionVector *true_sel,
                                 SelectionVector *false_sel) {
	if (!expr.Function().HasSelectCallback()) {
		return DefaultSelect(expr, state, sel, count, true_sel, false_sel);
	}
	state->intermediate_chunk.Reset();
	auto &arguments = state->intermediate_chunk;
	bool all_constant = true;
	if (expr.Function().GetStability() == FunctionStability::VOLATILE) {
		all_constant = false;
	}
	auto default_null_handling = expr.Function().GetNullHandling() == FunctionNullHandling::DEFAULT_NULL_HANDLING;
	for (idx_t i = 0; i < expr.GetChildren().size(); i++) {
		D_ASSERT(state->types[i] == expr.GetChildren()[i]->GetReturnType());
		Execute(*expr.GetChildren()[i], state->child_states[i].get(), sel, count, arguments.data[i]);
		if (arguments.data[i].GetVectorType() != VectorType::CONSTANT_VECTOR) {
			all_constant = false;
		} else if (default_null_handling && ConstantVector::IsNull(arguments.data[i])) {
			Vector result(LogicalType::BOOLEAN);
			ConstantVector::SetNull(result, count_t(1));
			return SelectBooleanResult(result, sel, count, true_sel, false_sel);
		}
	}
	auto &execute_function_state = state->Cast<ExecuteFunctionState>();
	if (execute_function_state.init_error.HasError()) {
		execute_function_state.init_error.Throw();
	}
	if (all_constant) {
		// if all arguments are constant we only need to run the function on one value
		SetConstantArgumentCardinality(arguments, execute_function_state.constant_argument_buffers);
	} else {
		arguments.SetChildCardinality(count);
	}
	arguments.Verify(context.GetDatabase());
	if (all_constant) {
		Vector result(LogicalType::BOOLEAN);
		if (expr.Function().HasFunctionCallback()) {
			expr.Function().Execute(arguments, *state, result);
			result.FlattenAndSetConstant();
		} else {
			ExecuteConstantSelectFunction(expr, arguments, *state, result);
		}
		RestoreConstantArgumentCardinality(arguments, execute_function_state.constant_argument_buffers, count);
		return SelectBooleanResult(result, sel, count, true_sel, false_sel);
	}
	if (expr.Function().HasFunctionCallback()) {
		Vector result(LogicalType::BOOLEAN);
		if (execute_function_state.TryExecuteDictionaryExpression(expr, arguments, *state, result) ||
		    execute_function_state.TryExecuteDenseFunction(expr, arguments, *state, result)) {
			return SelectBooleanResult(result, sel, count, true_sel, false_sel);
		}
	}
	return expr.Function().Select(arguments, *state, sel, true_sel, false_sel);
}

} // namespace duckdb
