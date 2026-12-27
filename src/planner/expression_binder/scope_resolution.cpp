#include "duckdb/planner/expression_binder.hpp"

#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/main/settings/sql.hpp"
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

ColumnResolution ExpressionBinder::ResolveColumn(const ColumnRefExpression &colref, idx_t start) {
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
//! Subqueries own their references and lambda parameters are local to the body.
//! Only an arrow passed directly to a possible lambda slot can introduce parameters.
class ScopeColumnCollector {
public:
	ScopeColumnCollector(ExpressionBinder &scope_p, ClientContext &context)
	    : scope(scope_p), qualifier(scope.CreateColumnQualifier()),
	      syntax(Settings::Get<LambdaSyntaxSetting>(context)) {
	}

	vector<const_reference<ColumnRefExpression>> columns;

private:
	enum class ArrowMode : uint8_t { JSON, LAMBDA };
	ExpressionBinder &scope;
	unique_ptr<ColumnQualifier> qualifier;
	LambdaSyntax syntax;
	vector<identifier_set_t> lambda_params;
	// ResolveOwner borrows references into these implicit arguments.
	vector<unique_ptr<ParsedExpression>> receivers;

private:
	bool IsAmbiguousArrow(const ParsedExpression &expr) const {
		if (expr.GetExpressionClass() != ExpressionClass::LAMBDA) {
			return false;
		}
		auto type = expr.Cast<LambdaExpression>().GetLambdaSyntaxType();
		return type == LambdaSyntaxType::SINGLE_ARROW_STORAGE ||
		       (type == LambdaSyntaxType::SINGLE_ARROW && syntax == LambdaSyntax::ENABLE_SINGLE_ARROW);
	}

	bool IsLambdaField(const ColumnRefExpression &ref) {
		if (!ref.IsQualified() || !LambdaExpression::IsLambdaParameter(lambda_params, ref.ColumnNames()[0])) {
			return false;
		}
		// A real table qualification can still bind if the parameter lacks the field.
		if (qualifier->HasTableColumn(ref)) {
			return false;
		}
		for (idx_t depth = 1; depth < scope.ScopeCount(); depth++) {
			if (scope.ScopeAt(depth).CreateColumnQualifier()->HasTableColumn(ref)) {
				return false;
			}
		}
		return true;
	}

	void CollectFunction(const FunctionExpression &function) {
		bool has_arrow = false;
		for (auto &arg : function.GetArguments()) {
			if (IsAmbiguousArrow(arg.GetExpression())) {
				has_arrow = true;
				break;
			}
		}
		optional_ptr<const ParsedExpression> lambda_arg;
		bool macro = false;
		if (has_arrow || !function.GetQualifiedName().Schema().empty()) {
			ColumnQualifier::FunctionQualification qualification;
			auto entry = qualifier->ResolveFunction(function, qualification, lambda_params);
			const idx_t offset = qualification.receiver ? 1 : 0;
			if (qualification.receiver) {
				receivers.push_back(std::move(qualification.receiver));
				Collect(*receivers.back());
			}
			// A macro can forward a direct argument into a lambda slot.
			macro = !entry || entry->type == CatalogType::MACRO_ENTRY;
			if (has_arrow && entry && entry->type == CatalogType::SCALAR_FUNCTION_ENTRY) {
				auto &scalar = entry->Cast<ScalarFunctionCatalogEntry>();
				const auto slot = ExpressionBinder::GetLambdaArgumentIndex(scalar.name);
				if (scalar.functions.functions.front()->GetBindLambdaCallback() && slot >= offset &&
				    slot - offset < function.GetArguments().size()) {
					lambda_arg = function.GetArguments()[slot - offset].GetExpression();
				}
			}
		}
		ParsedExpressionIterator::EnumerateChildren(function, [&](const ParsedExpression &child) {
			const auto mode =
			    (macro || lambda_arg.get() == &child) && IsAmbiguousArrow(child) ? ArrowMode::LAMBDA : ArrowMode::JSON;
			Collect(child, mode);
		});
	}

public:
	void Collect(const ParsedExpression &expr, ArrowMode mode = ArrowMode::JSON) {
		switch (expr.GetExpressionClass()) {
		case ExpressionClass::SUBQUERY:
			return;
		case ExpressionClass::COLUMN_REF: {
			auto &col_ref = expr.Cast<ColumnRefExpression>();
			if (col_ref.IsQualified() || !LambdaExpression::IsLambdaParameter(lambda_params, col_ref.GetColumnName())) {
				columns.push_back(col_ref);
			}
			return;
		}
		case ExpressionClass::LAMBDA: {
			auto &lambda = expr.Cast<LambdaExpression>();
			const bool json =
			    lambda.GetLambdaSyntaxType() != LambdaSyntaxType::LAMBDA_KEYWORD && mode == ArrowMode::JSON;
			if (json && lambda_params.empty()) {
				break;
			}
			string error_message;
			auto parameters = lambda.ExtractColumnRefExpressions(error_message);
			if (!error_message.empty()) {
				break;
			}
			if (json) {
				// A JSON operand can be a single name or a row of names.
				for (auto &column : parameters) {
					auto &ref = column.get().Cast<ColumnRefExpression>();
					if (!IsLambdaField(ref)) {
						Collect(ref);
					}
				}
				Collect(lambda.Right());
				return;
			}
			lambda_params.emplace_back();
			for (auto &parameter : parameters) {
				lambda_params.back().emplace(parameter.get().Cast<ColumnRefExpression>().GetName());
			}
			Collect(lambda.Right());
			lambda_params.pop_back();
			return;
		}
		case ExpressionClass::FUNCTION: {
			auto &function = expr.Cast<FunctionExpression>();
			if (!ExpressionBinder::IsUnnestFunction(function.FunctionName())) {
				CollectFunction(function);
				return;
			}
			break;
		}
		default:
			break;
		}
		ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) { Collect(child); });
	}
};
} // namespace

optional_idx ExpressionBinder::ResolveAggregateOwner(const FunctionExpression &aggregate, idx_t start) {
	ScopeColumnCollector collector(*this, context);
	for (auto &child : aggregate.GetArguments()) {
		collector.Collect(child.GetExpression());
	}
	if (aggregate.Filter()) {
		collector.Collect(*aggregate.Filter());
	}
	if (aggregate.OrderBy()) {
		for (auto &order : aggregate.OrderBy()->orders) {
			collector.Collect(*order.expression);
		}
	}
	return ResolveOwner(collector.columns, start);
}

optional_idx ExpressionBinder::ResolveExpressionOwner(const ParsedExpression &expr, idx_t start) {
	ScopeColumnCollector collector(*this, context);
	collector.Collect(expr);
	return ResolveOwner(collector.columns, start);
}

optional_idx ExpressionBinder::ResolveOwner(vector<const_reference<ColumnRefExpression>> &columns, idx_t start) {
	auto owner = start;
	bool found = false;
	for (auto &colref : columns) {
		auto resolution = ResolveColumn(colref.get(), start);
		if (!resolution.found) {
			// an alias or a column that does not resolve at all - it says nothing about ownership,
			// and the scope we settle on reports the error
			continue;
		}
		if (!found || resolution.depth < owner) {
			owner = resolution.depth;
			found = true;
		}
	}
	return found ? optional_idx(owner) : optional_idx();
}

optional_idx ExpressionBinder::ResolveOuterGroup(const vector<const_reference<ParsedExpression>> &expressions,
                                                 idx_t start) {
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

optional_idx ExpressionBinder::ResolveOuterGroupOwner(const ParsedExpression &expr) {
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

BindResult ExpressionBinder::BindGroupInEnclosingScope(const ParsedExpression &expr, idx_t owner, idx_t depth) {
	// the groups are keyed by the qualified form, so bind a qualified copy
	auto qualified = expr.Copy();
	QualifyColumnNames(ScopeAt(owner).binder, qualified);
	return DispatchToScope(owner, *qualified, depth);
}

} // namespace duckdb
