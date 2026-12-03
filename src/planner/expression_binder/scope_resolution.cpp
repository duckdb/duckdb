#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/scalar_macro_catalog_entry.hpp"
#include "duckdb/planner/expression_binder/lambda_binding.hpp"

#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/lambda_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/column_qualifier.hpp"

namespace duckdb {

idx_t ExpressionBinder::ScopeCount() const {
	return binder.GetEnclosingScopes().size() + 1;
}

ExpressionBinder &ExpressionBinder::ScopeAt(idx_t depth) {
	D_ASSERT(depth < ScopeCount());
	if (depth == 0) {
		return *this;
	}
	// the enclosing scopes are stored outermost first, so the index is counted from the back
	auto &enclosing = binder.GetEnclosingScopes();
	return enclosing[enclosing.size() - depth];
}

static QueryLocation ExtractLocation(const unordered_map<string, string> &info) {
	auto pos_entry = info.find("position");
	if (pos_entry == info.end()) {
		return QueryLocation();
	}
	uint64_t start;
	if (!TryCast::Operation<string_t, uint64_t>(string_t(pos_entry->second), start)) {
		return QueryLocation();
	}
	uint64_t length = 0;
	auto location_entry = info.find("location");
	if (location_entry != info.end()) {
		// value is formatted as "[start,length]"
		auto comma = location_entry->second.find(',');
		if (comma != string::npos) {
			auto len_str = location_entry->second.substr(comma + 1);
			if (!len_str.empty() && len_str.back() == ']') {
				len_str.pop_back();
			}
			TryCast::Operation<string_t, uint64_t>(string_t(len_str), length);
		}
	}
	return QueryLocation(start, length);
}

static bool CombineMissingColumns(ErrorData &current, ErrorData new_error) {
	auto &current_info = current.ExtraInfo();
	auto &new_info = new_error.ExtraInfo();
	auto current_entry = current_info.find("error_subtype");
	auto new_entry = new_info.find("error_subtype");
	if (current_entry == current_info.end() || new_entry == new_info.end()) {
		// no subtype info in either expression
		return false;
	}
	if (current_entry->second != "COLUMN_NOT_FOUND" || new_entry->second != "COLUMN_NOT_FOUND") {
		// either info is not a `COLUMN_NOT_FOUND`
		return false;
	}
	current_entry = current_info.find("name");
	new_entry = new_info.find("name");
	if (current_entry == current_info.end() || new_entry == new_info.end()) {
		// no candidate info in either column
		return false;
	}
	if (current_entry->second != new_entry->second) {
		// error does not concern the same name/column
		return false;
	}
	auto column_name = current_entry->second;
	current_entry = current_info.find("candidates");
	new_entry = new_info.find("candidates");
	if (current_entry == current_info.end()) {
		// no current candidates - use new candidates
		current = std::move(new_error);
		return true;
	}
	if (new_entry == new_info.end()) {
		// no new candidates - use current candidates
		return true;
	}
	// both errors have candidates - combine the candidates
	auto current_candidates = StringUtil::Split(current_entry->second, ",");
	auto new_candidates = StringUtil::Split(new_entry->second, ",");
	current_candidates.insert(current_candidates.end(), new_candidates.begin(), new_candidates.end());

	// run the similarity ranking on both sets of candidates
	unordered_set<string> candidates;
	vector<pair<string, double>> scores;
	for (auto &candidate : current_candidates) {
		// split by "." since the candidates might be in the form "table.column"
		auto column_splits = StringUtil::Split(candidate, ".");
		if (column_splits.empty()) {
			continue;
		}
		auto &candidate_column = column_splits.back();
		auto entry = candidates.find(candidate);
		if (entry != candidates.end()) {
			// already found
			continue;
		}
		auto score = StringUtil::SimilarityRating(candidate_column, column_name);
		candidates.insert(candidate);
		scores.emplace_back(std::move(candidate), score);
	}
	// get a new top-n
	auto top_candidates = StringUtil::TopNStrings(scores);
	// get query location (prefer the current error's location, fall back to the new error's)
	auto location = ExtractLocation(current_info);
	if (!location.IsValid()) {
		location = ExtractLocation(new_info);
	}
	QueryErrorContext context(location);
	// generate a new (combined) error
	current = BinderException::ColumnNotFound(Identifier(column_name), StringsToIdentifiers(top_candidates), context);
	return true;
}

void ExpressionBinder::CombineErrors(ErrorData &current, ErrorData new_error) {
	// try to combine missing column exceptions in order to pick the most relevant one
	if (CombineMissingColumns(current, new_error)) {
		// keep the old info
		return;
	}

	// override the error with the new one
	// FIXME: the outermost scope searched always wins here, which can bury a more specific error from
	// the scope the reference was actually written in - e.g. HAVING's "must appear in the GROUP BY
	// clause" is replaced by an enclosing scope's "table not found". Preserving the innermost error
	// unless the outer one is strictly more specific would read better, but it changes many existing
	// error messages, so it is left as is here.
	current = std::move(new_error);
}

ColumnResolution ExpressionBinder::ResolveColumn(ColumnRefExpression &colref, idx_t start) {
	ColumnResolution result;
	for (idx_t depth = start; depth < ScopeCount(); depth++) {
		auto &scope = ScopeAt(depth);
		if (scope.ClaimsAlias(colref)) {
			// the scope has a select-list alias of this name: it owns the reference even though
			// qualification cannot produce a replacement for it
			result.found = true;
			result.depth = depth;
			return result;
		}
		auto qualifier = scope.CreateColumnQualifier();
		ErrorData error;
		auto qualified = qualifier->QualifyColumnName(colref, error);
		if (qualified) {
			result.found = true;
			result.depth = depth;
			result.qualified = std::move(qualified);
			return result;
		}
		if (scope.MatchesGroup(colref)) {
			// the name is one of this scope's groups by alias, which qualification cannot see
			result.found = true;
			result.depth = depth;
			return result;
		}
		if (depth == start) {
			result.error = std::move(error);
		} else {
			CombineErrors(result.error, std::move(error));
		}
	}
	return result;
}

namespace {

static bool ContainsOwnershipArrow(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
		return false;
	}
	if (expr.GetExpressionClass() == ExpressionClass::LAMBDA) {
		return true;
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(
	    expr, [&](const ParsedExpression &child) { found = found || ContainsOwnershipArrow(child); });
	return found;
}

// A lambda's parameter types are needed only if a macro in its body selects an overload by type.
class OwnershipLambdaScope {
public:
	OwnershipLambdaScope(FunctionExpression &call, ScalarFunctionCatalogEntry &function, idx_t slot,
	                     optional_ptr<OwnershipLambdaScope> parent)
	    : call(call), function(function), slot(slot), parent(parent) {
	}

	vector<DummyBinding> &Bindings(ExpressionBinder &scope) {
		if (bindings.empty()) {
			if (parent) {
				bindings = parent->Bindings(scope);
			} else if (scope.lambda_bindings) {
				bindings = *scope.lambda_bindings;
			}
			auto parents = bindings.empty() ? nullptr : &bindings;
			bindings.push_back(BindOwnershipLambdaParameters(scope, call, function, slot, parents));
		}
		return bindings;
	}

private:
	FunctionExpression &call;
	ScalarFunctionCatalogEntry &function;
	idx_t slot;
	optional_ptr<OwnershipLambdaScope> parent;
	vector<DummyBinding> bindings;
};

} // namespace

//! Collect free columns from the selected parsed body, before binding can fold a reference away.
class ExpressionBinder::OwnershipColumnCollector {
public:
	OwnershipColumnCollector(ExpressionBinder &scope, idx_t start, bool expand_macros)
	    : scope(scope), qualifier(scope.GetBinder(), scope.lambda_bindings), start(start),
	      expand_macros(expand_macros) {
	}

	void Collect(ParsedExpression &expr, optional_ptr<OwnershipLambdaScope> lambda_scope = nullptr,
	             bool lambda_slot = false) {
		switch (expr.GetExpressionClass()) {
		case ExpressionClass::SUBQUERY:
			return;
		case ExpressionClass::COLUMN_REF: {
			auto &column = expr.Cast<ColumnRefExpression>();
			if (column.IsQualified() || !LambdaExpression::IsLambdaParameter(lambda_params, column.GetColumnName())) {
				auto resolution = scope.ResolveColumn(column, start);
				if (resolution.found && (!owner.IsValid() || resolution.depth < owner.GetIndex())) {
					owner = resolution.depth;
				}
			}
			return;
		}
		case ExpressionClass::LAMBDA: {
			auto &lambda = expr.Cast<LambdaExpression>();
			string error;
			auto params = lambda.ExtractColumnRefExpressions(error);
			if (!error.empty() || (lambda.GetLambdaSyntaxType() == LambdaSyntaxType::SINGLE_ARROW && !lambda_slot)) {
				Collect(*lambda.LeftMutable(), lambda_scope);
				Collect(*lambda.RightMutable(), lambda_scope);
				return;
			}
			lambda_params.emplace_back();
			for (auto &param : params) {
				lambda_params.back().emplace(param.get().Cast<ColumnRefExpression>().GetName());
			}
			Collect(*lambda.RightMutable(), lambda_scope);
			lambda_params.pop_back();
			return;
		}
		case ExpressionClass::FUNCTION:
			if (CollectFunction(expr.Cast<FunctionExpression>(), lambda_scope)) {
				return;
			}
			break;
		default:
			break;
		}
		ParsedExpressionIterator::EnumerateChildren(expr,
		                                            [&](ParsedExpression &child) { Collect(child, lambda_scope); });
	}

	optional_idx owner;

private:
	void CollectMacro(unique_ptr<ParsedExpression> call, ScalarMacroCatalogEntry &macro,
	                  optional_ptr<OwnershipLambdaScope> lambda_scope) {
		auto guard = scope.StackCheck(*call, 3);
		auto &binder = scope.GetBinder();
		binder.context.FastInterruptCheck();
		// UnfoldMacroExpression publishes lambda bindings to sub-binders while selecting an overload.
		struct RestoreBindings {
			Binder &binder;
			optional_ptr<vector<DummyBinding>> saved;
			~RestoreBindings() {
				binder.lambda_bindings = saved;
			}
		} restore {binder, binder.lambda_bindings};
		ExpressionBinder expander(binder, binder.context);
		expander.ContinueStackDepth(scope);
		expander.inaccessible_lambda_binding_count = scope.inaccessible_lambda_binding_count;
		expander.lambda_bindings = scope.lambda_bindings;
		if (lambda_scope && MacroFunction::RequiresArgumentTypes(macro.macros)) {
			expander.lambda_bindings = &lambda_scope->Bindings(scope);
		}
		expander.UnfoldMacroExpression(call->Cast<FunctionExpression>(), macro, call, 0);
		Collect(*call, lambda_scope);
	}

	bool CollectFunction(FunctionExpression &function, optional_ptr<OwnershipLambdaScope> parent) {
		if ((!expand_macros && !function.IsLambdaFunction()) || IsUnnestFunction(function.FunctionName())) {
			return false;
		}
		// Qualify just the name: most scalar calls only need their original children walked.
		FunctionExpression lookup(function.GetQualifiedName(), vector<FunctionArgument>());
		lookup.SetQueryLocation(function.GetQueryLocation());
		auto entry = qualifier.QualifyFunction(lookup);
		if (!entry) {
			return false;
		}
		auto copy_qualified = [&]() {
			auto copy = function.Copy();
			auto &call = copy->Cast<FunctionExpression>();
			call.SetQualifiedName(lookup.GetQualifiedName());
			if (!lookup.GetArguments().empty()) {
				// A dot-call has an implicit first argument.
				call.GetArgumentsMutable().insert(call.GetArgumentsMutable().begin(),
				                                  std::move(lookup.GetArgumentsMutable().front()));
			}
			return copy;
		};
		if (expand_macros && entry->type == CatalogType::MACRO_ENTRY) {
			CollectMacro(copy_qualified(), entry->Cast<ScalarMacroCatalogEntry>(), parent);
			return true;
		}
		if (entry->type != CatalogType::SCALAR_FUNCTION_ENTRY || !function.IsLambdaFunction()) {
			return false;
		}
		auto &scalar = entry->Cast<ScalarFunctionCatalogEntry>();
		if (!scalar.functions.functions.front()->GetBindLambdaCallback()) {
			return false;
		}
		auto qualified = lookup.GetArguments().empty() ? nullptr : copy_qualified();
		auto &call = qualified ? qualified->Cast<FunctionExpression>() : function;
		const auto slot = LambdaArgumentIndex(scalar);
		if (slot >= call.GetArguments().size()) {
			return false;
		}
		auto &argument = call.GetArguments()[slot].GetExpression();
		if (argument.GetExpressionClass() != ExpressionClass::LAMBDA) {
			return false;
		}
		OwnershipLambdaScope lambda_scope(call, scalar, slot, parent);
		ParsedExpressionIterator::EnumerateChildren(call, [&](ParsedExpression &child) {
			if (&child == &argument) {
				Collect(child, lambda_scope, true);
			} else {
				Collect(child, parent);
			}
		});
		return true;
	}

	ExpressionBinder &scope;
	ColumnQualifier qualifier;
	idx_t start;
	bool expand_macros;
	vector<identifier_set_t> lambda_params;
};

optional_idx ExpressionBinder::ResolveAggregateOwner(FunctionExpression &aggregate, idx_t start) {
	if (start >= ScopeCount()) {
		return optional_idx();
	}
	OwnershipColumnCollector collector(*this, start, ContainsOwnershipArrow(aggregate));
	for (auto &argument : aggregate.GetArgumentsMutable()) {
		collector.Collect(*argument.GetExpressionMutable());
	}
	if (aggregate.Filter()) {
		collector.Collect(*aggregate.FilterMutable());
	}
	if (aggregate.OrderBy()) {
		for (auto &order : aggregate.OrderByMutable()->orders) {
			collector.Collect(*order.expression);
		}
	}
	return collector.owner;
}

optional_idx ExpressionBinder::ResolveExpressionOwner(ParsedExpression &expr, idx_t start) {
	OwnershipColumnCollector collector(*this, start, false);
	collector.Collect(expr);
	return collector.owner;
}

optional_idx ExpressionBinder::ResolveOuterGroup(vector<reference<ParsedExpression>> &expressions, idx_t start) {
	for (idx_t depth = start; depth < ScopeCount(); depth++) {
		bool all_match = true;
		for (auto &expr : expressions) {
			if (!ScopeAt(depth).MatchesGroup(expr.get())) {
				all_match = false;
				break;
			}
		}
		if (all_match) {
			return depth;
		}
	}
	return optional_idx();
}

//! Expression classes that can never equal a group expression, or that are already matched against
//! the groups elsewhere: a column reference is matched by name and alias in `ResolveColumn`
static bool CanMatchGroup(const ParsedExpression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF:
	case ExpressionClass::CONSTANT:
	case ExpressionClass::PARAMETER:
	case ExpressionClass::POSITIONAL_REFERENCE:
	case ExpressionClass::LAMBDA_REF:
	case ExpressionClass::LAMBDA:
	case ExpressionClass::STAR:
	case ExpressionClass::DEFAULT:
	case ExpressionClass::SUBQUERY:
	case ExpressionClass::TYPE:
	case ExpressionClass::WINDOW:
		return false;
	default:
		return true;
	}
}

optional_idx ExpressionBinder::ResolveOuterGroupOwner(ParsedExpression &expr) {
	if (!CanMatchGroup(expr)) {
		return optional_idx();
	}
	// resolving the owner walks the expression, so only do so when some enclosing scope can match at all -
	// plain column groups are already matched in `ResolveColumn`
	bool any_compound_groups = false;
	for (idx_t scope = 1; scope < ScopeCount() && !any_compound_groups; scope++) {
		any_compound_groups = ScopeAt(scope).HasCompoundGroups();
	}
	if (!any_compound_groups) {
		return optional_idx();
	}
	// the expression only refers to a group of the scope that owns all of its columns, so that e.g. a
	// column of an inner scope that shadows the grouped one keeps the expression in the inner scope
	auto owner = ResolveExpressionOwner(expr, 0);
	if (!owner.IsValid() || owner.GetIndex() == 0) {
		return optional_idx();
	}
	// the columns of a nested subquery can resolve in other scopes than the expression's own columns
	if (!ScopeAt(owner.GetIndex()).MatchesGroupWithoutSubquery(expr)) {
		return optional_idx();
	}
	return owner;
}

BindResult ExpressionBinder::BindGroupInEnclosingScope(unique_ptr<ParsedExpression> &expr_ptr, idx_t owner,
                                                       idx_t depth) {
	// the groups are keyed by the qualified form, so bind a qualified copy and leave the original intact
	auto qualified = expr_ptr->Copy();
	QualifyColumnNames(ScopeAt(owner).binder, qualified);
	return DispatchToScope(owner, qualified, depth);
}

} // namespace duckdb
