#include "duckdb/planner/sql_export/operand_collations.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/planner/collation_binding.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/planner/expression_iterator.hpp"

namespace duckdb {

//! How binding an expression again treats the collations its operands state
enum class OperandCollationHandling : uint8_t {
	//! they are not looked at
	IGNORED,
	//! those of the VARCHAR operands are combined into the collation of the result
	PROPAGATED,
	//! they are combined, and the key functions of the combinable ones are pushed into the operands
	PUSHED_COMBINABLE,
	//! they are combined, and their key functions are pushed into the operands
	PUSHED
};

static OperandCollationHandling GetOperandCollationHandling(const Expression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_OPERATOR:
		// the parser writes NOT IN as the negation of IN, a parsed expression built elsewhere can still hold it
		return expr.GetExpressionType() == ExpressionType::COMPARE_IN ||
		               expr.GetExpressionType() == ExpressionType::COMPARE_NOT_IN
		           ? OperandCollationHandling::PUSHED
		           : OperandCollationHandling::IGNORED;
	case ExpressionClass::BOUND_FUNCTION:
		break;
	default:
		return OperandCollationHandling::IGNORED;
	}
	if (expr.GetExpressionType() != ExpressionType::BOUND_FUNCTION) {
		return expr.GetExpressionType() == ExpressionType::COMPARE_BETWEEN ||
		               BoundComparisonExpression::IsComparison(expr.GetExpressionType())
		           ? OperandCollationHandling::PUSHED
		           : OperandCollationHandling::IGNORED;
	}
	switch (expr.Cast<BoundFunctionExpression>().Function().GetCollationHandling()) {
	case FunctionCollationHandling::IGNORE_COLLATIONS:
		return OperandCollationHandling::IGNORED;
	case FunctionCollationHandling::PROPAGATE_COLLATIONS: {
		auto &type = expr.GetReturnType();
		return type.id() == LogicalTypeId::VARCHAR && !type.HasAlias() ? OperandCollationHandling::PROPAGATED
		                                                               : OperandCollationHandling::IGNORED;
	}
	case FunctionCollationHandling::PUSH_COMBINABLE_COLLATIONS:
		return OperandCollationHandling::PUSHED_COMBINABLE;
	case FunctionCollationHandling::PUSH_DISTINCT_COLLATIONS:
		throw InternalException("PUSH_DISTINCT_COLLATIONS is only supported for aggregate functions");
	}
	throw InternalException("Unrecognized collation handling");
}

//! The collations the VARCHAR leaves of the operands of an expression state. A leaf is what the binder combines and
//! pushes collations into (ExtractCollationFromType in function_binder.cpp): the VARCHARs of lists, arrays and
//! structs, not those of an aliased type.
struct StatedCollations {
	//! The first collation stated, empty if no leaf states one
	string collation;
	//! Whether two leaves state different collations. The binder refuses that for leaves it combines. It combines
	//! the leaves of each struct field apart from the others, which is not told apart here.
	bool differ = false;
	//! Whether a leaf states none: the default collation applies to it unless a leaf it is combined with states one
	bool has_default = false;
	//! Whether a leaf is in a struct field, so that not all leaves are combined with each other
	bool has_fields = false;

	void Add(const LogicalType &type) {
		if (type.HasAlias()) {
			return;
		}
		switch (type.id()) {
		case LogicalTypeId::VARCHAR: {
			auto stated = StringType::GetCollation(type);
			has_default |= stated.empty();
			if (collation.empty()) {
				collation = std::move(stated);
			} else if (!stated.empty() && stated != collation) {
				differ = true;
			}
			break;
		}
		case LogicalTypeId::LIST:
			Add(ListType::GetChildType(type));
			break;
		case LogicalTypeId::ARRAY:
			Add(ArrayType::GetChildType(type));
			break;
		case LogicalTypeId::STRUCT:
		case LogicalTypeId::TUPLE:
			for (auto &child : StructType::GetChildTypes(type)) {
				has_fields = true;
				Add(child.second);
			}
			break;
		default:
			break;
		}
	}
};

//! The type with its VARCHAR leaves stated under the collation: those that name a collation, and with state_default
//! those that name none as well
static LogicalType StateCollation(const LogicalType &type, const string &collation, bool state_default) {
	if (type.HasAlias()) {
		return type;
	}
	switch (type.id()) {
	case LogicalTypeId::VARCHAR:
		if (!state_default && StringType::GetCollation(type).empty()) {
			return type;
		}
		return LogicalType::VARCHAR_COLLATION(collation);
	case LogicalTypeId::LIST:
		return LogicalType::LIST(StateCollation(ListType::GetChildType(type), collation, state_default));
	case LogicalTypeId::ARRAY:
		return LogicalType::ARRAY(StateCollation(ArrayType::GetChildType(type), collation, state_default),
		                          ArrayType::GetSize(type));
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::TUPLE: {
		auto children = StructType::GetChildTypes(type);
		for (auto &child : children) {
			child.second = StateCollation(child.second, collation, state_default);
		}
		// a tuple stays one, as it does where the binder collates its fields: a struct is written by another
		// constructor, which takes no two members without a name
		return type.id() == LogicalTypeId::TUPLE ? LogicalType::TUPLE(std::move(children))
		                                         : LogicalType::STRUCT(std::move(children));
	}
	default:
		return type;
	}
}

//! An operand whose collation the expression combines
struct CollatedOperand {
	reference<const Expression> expression;
	//! The type the text of the operand has
	LogicalType type;
};

//! Whether the collation of an operand of the type is combined: only those of VARCHAR arguments are propagated
static bool Combines(const LogicalType &type, bool propagates) {
	return !propagates || (type.id() == LogicalTypeId::VARCHAR && !type.HasAlias());
}

//! Adds the operands with the type that states them under the collation. Adds none and returns false if that takes
//! another type for a nested operand that is not a constant: nested then holds what those operands state.
static bool StateOperands(const vector<CollatedOperand> &operands, const string &collation, bool state_default,
                          StatedCollations &nested, StatedOperands &stated) {
	const auto stated_count = stated.size();
	bool keeps_nested_operand = false;
	for (auto &operand : operands) {
		auto &type = operand.type;
		const bool is_restatable = type.id() == LogicalTypeId::VARCHAR ||
		                           operand.expression.get().GetExpressionClass() == ExpressionClass::BOUND_CONSTANT;
		if (!is_restatable) {
			nested.Add(type);
		}
		auto restated = StateCollation(type, collation, state_default);
		if (type.EqualsIncludingCollation(restated)) {
			continue;
		}
		if (!is_restatable) {
			keeps_nested_operand = true;
			continue;
		}
		stated.emplace_back(operand.expression, std::move(restated));
	}
	if (keeps_nested_operand) {
		while (stated.size() > stated_count) {
			stated.pop_back();
		}
		return false;
	}
	return true;
}

OperandCollations::OperandCollations(const BoundExpressionSQLExportContext &context_p, bool state_default_p)
    : context(context_p.client_context), resolve_binding(context_p.resolve_binding), state_default(state_default_p),
      cache(context_p.collations ? *context_p.collations.get_mutable() : own_cache) {
}

bool OperandCollations::CanRestate(const Expression &expr) const {
	if (!context) {
		return false;
	}
	const auto handling = GetOperandCollationHandling(expr);
	if (handling == OperandCollationHandling::IGNORED) {
		return false;
	}
	const bool propagates = handling == OperandCollationHandling::PROPAGATED;
	StatedCollations stated;
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) {
		if (Combines(child.GetReturnType(), propagates)) {
			stated.Add(child.GetReturnType());
		}
	});
	if (propagates) {
		// the binder pushes nothing and refuses operands that state different collations
		return stated.differ;
	}
	return !stated.collation.empty() ||
	       (state_default && stated.has_default && !Settings::Get<DefaultCollationSetting>(*context).empty());
}

void OperandCollations::Restate(const Expression &expr, StatedOperands &stated) {
	const auto handling = GetOperandCollationHandling(expr);
	if (handling == OperandCollationHandling::IGNORED) {
		return;
	}
	const bool propagates = handling == OperandCollationHandling::PROPAGATED;
	vector<CollatedOperand> operands;
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) {
		if (Combines(child.GetReturnType(), propagates)) {
			operands.push_back({child, child.GetReturnType()});
		}
	});
	Restate(handling, operands, stated);
}

void OperandCollations::RestateOwned(Expression &expr) {
	StatedOperands stated;
	Restate(expr, stated);
	// the operands are stated in the order they are enumerated in
	idx_t next = 0;
	ExpressionIterator::EnumerateChildren(expr, [&](Expression &child) {
		if (next < stated.size() && RefersToSameObject(stated[next].first.get(), child)) {
			// the setter of a constant states the type of its value as well, which is what a constant is exported
			// under
			child.SetReturnType(std::move(stated[next++].second));
		}
	});
}

void OperandCollations::RestateComparison(const Expression &left, const Expression &right, StatedOperands &stated) {
	vector<CollatedOperand> operands;
	for (auto &side : {reference<const Expression>(left), reference<const Expression>(right)}) {
		auto &expr = side.get();
		if (resolve_binding && expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			auto resolved = resolve_binding(expr.Cast<BoundColumnRefExpression>().Binding());
			if (resolved && resolved->optimizer_type && *resolved->optimizer_type == expr.GetReturnType()) {
				// The plan compares the values of the type the optimizer chose (compressed materialization), which
				// names no collation. The text names the column, and binding it compares under the collation the
				// column has in SQL.
				operands.push_back({expr, std::move(resolved->type)});
				continue;
			}
		}
		operands.push_back({expr, expr.GetReturnType()});
	}
	Restate(OperandCollationHandling::PUSHED, operands, stated);
}

void OperandCollations::Restate(OperandCollationHandling handling, const vector<CollatedOperand> &operands,
                                StatedOperands &result) {
	if (!context || !context->transaction.HasActiveTransaction()) {
		// a collation is looked up in the catalog
		return;
	}
	const bool propagates = handling == OperandCollationHandling::PROPAGATED;
	const auto pushed = handling == OperandCollationHandling::PUSHED_COMBINABLE ? CollationType::COMBINABLE_COLLATIONS
	                                                                            : CollationType::ALL_COLLATIONS;
	StatedCollations stated;
	StatedCollations columns;
	for (auto &operand : operands) {
		stated.Add(operand.type);
		auto &expr = operand.expression.get();
		if (resolve_binding && expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			auto resolved = resolve_binding(expr.Cast<BoundColumnRefExpression>().Binding());
			if (resolved && resolved->type.id() == LogicalTypeId::VARCHAR && !resolved->type.HasAlias()) {
				columns.Add(resolved->type);
			}
		}
	}
	if (stated.collation.empty() && !stated.has_default) {
		// no strings are combined
		return;
	}
	// The default collation is pushed, and never propagated. It is asked about once, and not before the text
	// depends on it.
	bool states_default = false;
	bool default_is_known = !state_default || propagates || !stated.has_default;
	auto pushes_default = [&]() {
		if (!default_is_known) {
			states_default = PushesKeyFunctions(string(), pushed);
			default_is_known = true;
		}
		return states_default;
	};
	if (!stated.differ) {
		// A leaf that states no collation takes the one a leaf it is combined with states. Only the leaves of a
		// struct field are combined apart from the others: there a leaf can take the default collation beside a
		// stated one.
		const bool takes_default = (stated.collation.empty() || stated.has_fields) && pushes_default();
		const bool pushes_key_functions =
		    takes_default || (!propagates && !stated.collation.empty() && PushesKeyFunctions(stated.collation, pushed));
		if (!pushes_key_functions) {
			// binds to the expression it is
			return;
		}
	}
	// The collation of a column matters where the reference to the column is an operand itself: that reference is
	// what planning the generated statement types from the column again. A collation that is propagated pushes
	// nothing, and the generated statement still has to resolve it.
	const bool keeps_column_collation =
	    !columns.differ && !columns.collation.empty() &&
	    (propagates ? IsResolvable(columns.collation) : !PushesKeyFunctions(columns.collation, pushed));
	const string collation = keeps_column_collation ? columns.collation : "binary";
	StatedCollations nested;
	if (StateOperands(operands, collation, pushes_default(), nested, result)) {
		return;
	}
	// Only a VARCHAR expression or a constant can be stated under another type than its own. A nested column and
	// a nested function result are written under the type they were bound with. The other operands can still be
	// stated under the collation such an operand states, if that pushes nothing. If not, the expression is left
	// as it is: its nested operands state what it combined them under.
	if (nested.differ || nested.collation.empty() || PushesKeyFunctions(nested.collation, pushed)) {
		return;
	}
	StatedCollations unused;
	StateOperands(operands, nested.collation, pushes_default(), unused, result);
}

bool OperandCollations::IsResolvable(const string &collation) {
	auto name = StringUtil::Lower(collation.empty() ? Settings::Get<DefaultCollationSetting>(*context) : collation);
	if (name.empty() || name == "binary" || name == "c" || name == "posix") {
		// no function is looked up
		return true;
	}
	auto known = cache.resolvable.find(name);
	if (known != cache.resolvable.end()) {
		return known->second;
	}
	// The functions are looked up in their schema. A lookup through the catalog loads the extension that registers
	// a function of a missing name in any schema, and collations share names with functions (chr, ln).
	auto &catalog = Catalog::GetSystemCatalog(*context);
	auto schema = catalog.GetSchema(*context, CollationFunctions::GetSchema(), OnEntryNotFound::RETURN_NULL);
	bool resolvable = schema;
	if (schema) {
		auto transaction = catalog.GetCatalogTransaction(*context);
		for (auto &part : StringUtil::Split(name, ".")) {
			if (!schema->GetEntry(transaction, CatalogType::SCALAR_FUNCTION_ENTRY, Identifier(part))) {
				resolvable = false;
				break;
			}
		}
	}
	cache.resolvable.emplace(std::move(name), resolvable);
	return resolvable;
}

bool OperandCollations::PushesKeyFunctions(const string &collation, CollationType pushed) {
	auto &known = pushed == CollationType::COMBINABLE_COLLATIONS ? cache.pushes_combinable : cache.pushes_all;
	auto entry = known.find(collation);
	if (entry != known.end()) {
		return entry->second;
	}
	bool pushes = true;
	if (IsResolvable(collation)) {
		auto type = collation.empty() ? LogicalType::VARCHAR : LogicalType::VARCHAR_COLLATION(collation);
		unique_ptr<Expression> operand = make_uniq<BoundConstantExpression>(Value(type));
		try {
			pushes = ExpressionBinder::PushCollation(*context, operand, type, pushed);
		} catch (const BinderException &) {
			pushes = true;
		}
	}
	known.emplace(collation, pushes);
	return pushes;
}

} // namespace duckdb
