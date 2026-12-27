#include "duckdb/optimizer/rule/list_comprehension_rewrite.hpp"

#include "duckdb/planner/expression/bound_lambda_expression.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/common/assert.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/function/lambda_functions.hpp"
#include "duckdb/planner/expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"

namespace duckdb {

namespace {

bool IsListLambdaCandidate(const BoundFunctionExpression &expr) {
	if (expr.GetReturnType().id() != LogicalTypeId::LIST || !expr.Function().HasBindLambdaCallback() ||
	    !expr.BindInfo()) {
		return false;
	}
	auto &children = expr.GetChildren();
	return children.size() == 2 && children[0]->GetReturnType().id() == LogicalTypeId::LIST &&
	       children[LambdaFunctions::LIST_LAMBDA_INDEX]->GetExpressionClass() == ExpressionClass::BOUND_LAMBDA;
}

bool IsTargetListFunction(ClientContext &context, const BoundFunctionExpression &expr, const string &target_name) {
	D_ASSERT(IsListLambdaCandidate(expr));
	if (expr.Function().GetName() == target_name) {
		return true;
	}

	// Compare function name with catalog to recognize aliases
	auto &catalog = Catalog::GetSystemCatalog(context);
	auto entry = catalog.GetEntry<ScalarFunctionCatalogEntry>(
	    context, QualifiedName(catalog.GetName(), Identifier::DefaultSchema(), expr.Function().GetName()),
	    OnEntryNotFound::RETURN_NULL);
	if (!entry) {
		return false;
	}
	if (!entry->alias_of.empty()) {
		return entry->alias_of == target_name;
	}
	return entry->name == target_name;
}

bool IsStructPack(const BoundFunctionExpression &expr) {
	return expr.Function().GetName() == "struct_pack";
}

optional_ptr<const Expression> FindStructPackChildByName(const BoundFunctionExpression &struct_pack,
                                                         const string &name) {
	D_ASSERT(struct_pack.GetReturnType().id() == LogicalTypeId::STRUCT);
	for (auto &child : struct_pack.GetChildren()) {
		if (child->GetAlias() == name) {
			return child.get();
		}
	}
	return nullptr;
}

bool UsesIndexParameter(const Expression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_REF) {
		auto &ref = expr.Cast<BoundReferenceExpression>();
		if (ref.Index() == 0) {
			return true;
		}
	}
	bool uses_index = false;
	ExpressionIterator::EnumerateChildren(
	    expr, [&uses_index](const Expression &child) { uses_index = uses_index || UsesIndexParameter(child); });
	return uses_index;
}

void RemoveIndexInputSlot(unique_ptr<Expression> &expr) {
	expr = ExpressionIterator::PreorderReplace<BoundReferenceExpression>(std::move(expr),
	                                                                     [&](const BoundReferenceExpression &ref) {
		                                                                     D_ASSERT(ref.Index() > 0);
		                                                                     return ref.WithIndex(ref.Index() - 1);
	                                                                     });
}

bool MatchesStructFieldProjection(const Expression &expr, const string &field_name, bool allow_boolean_cast = false) {
	optional_ptr<const Expression> base = expr;
	if (allow_boolean_cast && BoundCastExpression::IsCast(*base) && base->GetReturnType() == LogicalType::BOOLEAN) {
		auto &cast_expr = base->Cast<BoundFunctionExpression>();
		if (BoundCastExpression::IsTryCast(cast_expr)) {
			return false;
		}
		// The rewritten filter recreates this single BOOLEAN cast.
		base = BoundCastExpression::Child(cast_expr);
	}
	if (base->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return false;
	}
	auto &extract_expr = base->Cast<BoundFunctionExpression>();
	if (extract_expr.Function().GetName() != "struct_extract" || extract_expr.GetChildren().size() != 2) {
		return false;
	}

	auto &struct_arg = extract_expr.GetChildren()[0];
	if (struct_arg->GetExpressionClass() != ExpressionClass::BOUND_REF) {
		return false;
	}
	auto &struct_ref = struct_arg->Cast<BoundReferenceExpression>();
	if (struct_ref.Index() != 0) {
		return false;
	}

	auto &field_arg = extract_expr.GetChildren()[1];
	if (field_arg->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		return false;
	}
	auto &field_constant = field_arg->Cast<BoundConstantExpression>();
	if (field_constant.GetValue().IsNull() || field_constant.GetValue().type() != LogicalTypeId::VARCHAR) {
		return false;
	}

	return StringValue::Get(field_constant.GetValue()) == field_name;
}

struct ListComprehensionMatch {
	optional_ptr<BoundFunctionExpression> root;
	optional_ptr<BoundFunctionExpression> list_filter_expr;
	optional_ptr<BoundFunctionExpression> inner_apply;
	optional_ptr<const ListLambdaBindData> inner_bind;
	optional_ptr<const Expression> filter_expr;
	optional_ptr<const Expression> result_expr;
};

//! Builds the lambda child that accompanies a rewritten list function. The bind data keeps its own copy
//! of the body, this is the copy that stays in the expression tree
unique_ptr<Expression> MakeLambdaChild(const Expression &lambda_body, const bool has_index,
                                       const BoundLambdaExpression &source) {
	const idx_t parameter_count = has_index ? 2 : 1;
	auto lambda = make_uniq<BoundLambdaExpression>(ExpressionType::LAMBDA, LogicalType::LAMBDA, lambda_body.Copy(),
	                                               parameter_count);
	// carry the original names over, so that the rewritten lambda still prints like the one the user wrote
	auto parameter_names = source.ParameterNames();
	if (parameter_names.size() > parameter_count) {
		parameter_names.resize(parameter_count);
	}
	lambda->SetParameterNames(std::move(parameter_names));
	// the body is a part of the source lambda's body, so it refers to the same captures
	for (auto &capture : source.Captures()) {
		lambda->CapturesMutable().push_back(capture->Copy());
	}
	return std::move(lambda);
}

unique_ptr<ListComprehensionMatch> MatchListComprehensionRewrite(ClientContext &context,
                                                                 BoundFunctionExpression &root) {
	// Check structural invariants before resolving function aliases through the system catalog
	D_ASSERT(IsListLambdaCandidate(root));
	D_ASSERT(root.GetChildren()[0]->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION);
	auto root_lambda = root.BindInfo()->Cast<LambdaFunctionData>().GetLambdaExpression();
	if (!root_lambda || !MatchesStructFieldProjection(*root_lambda, "result")) {
		return nullptr;
	}

	auto &list_filter_expr = root.GetChildren()[0]->Cast<BoundFunctionExpression>();
	if (!IsListLambdaCandidate(list_filter_expr) ||
	    list_filter_expr.GetChildren()[0]->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return nullptr;
	}
	auto list_filter_lambda = list_filter_expr.BindInfo()->Cast<LambdaFunctionData>().GetLambdaExpression();
	if (!list_filter_lambda || !MatchesStructFieldProjection(*list_filter_lambda, "filter", true)) {
		return nullptr;
	}

	auto &inner_apply = list_filter_expr.GetChildren()[0]->Cast<BoundFunctionExpression>();
	if (!IsListLambdaCandidate(inner_apply)) {
		return nullptr;
	}
	auto inner_lambda = inner_apply.BindInfo()->Cast<LambdaFunctionData>().GetLambdaExpression();
	if (!inner_lambda || inner_lambda->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return nullptr;
	}
	auto &struct_pack = inner_lambda->Cast<BoundFunctionExpression>();
	// The rewrite discards any fields other than filter and result.
	if (!IsStructPack(struct_pack) || struct_pack.GetChildren().size() != 2) {
		return nullptr;
	}
	auto filter_expr = FindStructPackChildByName(struct_pack, "filter");
	auto result_expr = FindStructPackChildByName(struct_pack, "result");
	if (!filter_expr || !result_expr || result_expr->IsVolatile()) {
		return nullptr;
	}
	if (!IsTargetListFunction(context, root, "list_transform") ||
	    !IsTargetListFunction(context, list_filter_expr, "list_filter") ||
	    !IsTargetListFunction(context, inner_apply, "list_transform")) {
		return nullptr;
	}
	auto &inner_bind = inner_apply.BindInfo()->Cast<ListLambdaBindData>();
	if (inner_bind.has_index && UsesIndexParameter(*result_expr)) {
		return nullptr;
	}

	auto match = make_uniq<ListComprehensionMatch>();
	match->root = root;
	match->list_filter_expr = list_filter_expr;
	match->inner_apply = inner_apply;
	match->inner_bind = inner_bind;
	match->filter_expr = filter_expr;
	match->result_expr = result_expr;
	return match;
}

unique_ptr<Expression> BuildListComprehensionRewrite(ClientContext &context, ListComprehensionMatch &match) {
	auto &inner_apply = *match.inner_apply;
	auto &list_filter_expr = *match.list_filter_expr;
	auto &root = *match.root;
	auto &inner_bind = *match.inner_bind;
	auto &filter_expr = *match.filter_expr;
	auto &result_expr = *match.result_expr;

	auto &inner_lambda = inner_apply.GetChildren()[LambdaFunctions::LIST_LAMBDA_INDEX]->Cast<BoundLambdaExpression>();

	// Build list_filter(list, lambda filter_expr)
	auto filter_return_type = inner_apply.GetChildren()[0]->GetReturnType();
	auto filter_lambda = filter_expr.Copy();
	if (filter_lambda->GetReturnType() != LogicalType::BOOLEAN) {
		filter_lambda = BoundCastExpression::AddCastToType(context, std::move(filter_lambda), LogicalType::BOOLEAN);
	}
	vector<unique_ptr<Expression>> filter_children;
	filter_children.push_back(std::move(inner_apply.GetChildrenMutable()[0]));
	filter_children.push_back(MakeLambdaChild(*filter_lambda, inner_bind.has_index, inner_lambda));
	auto filter_bind_info =
	    make_uniq<ListLambdaBindData>(filter_return_type, std::move(filter_lambda), inner_bind.has_index);

	auto new_func = list_filter_expr.Function();
	new_func.SetReturnType(filter_return_type);

	auto new_filter = make_uniq<BoundFunctionExpression>(std::move(new_func), std::move(filter_children),
	                                                     std::move(filter_bind_info), list_filter_expr.IsOperator());

	// Build list_apply(list_filter(...), lambda result_expr)
	auto apply_return_type = LogicalType::LIST(result_expr.GetReturnType());
	auto apply_lambda = result_expr.Copy();
	if (inner_bind.has_index) {
		// The apply function included an index but it was not used. Adapt references to exclude index
		RemoveIndexInputSlot(apply_lambda);
	}

	vector<unique_ptr<Expression>> apply_children;
	apply_children.push_back(std::move(new_filter));
	apply_children.push_back(MakeLambdaChild(*apply_lambda, false, inner_lambda));

	auto apply_bind_info = make_uniq<ListLambdaBindData>(apply_return_type, std::move(apply_lambda));
	return make_uniq<BoundFunctionExpression>(root.Function(), std::move(apply_children), std::move(apply_bind_info),
	                                          root.IsOperator());
}

class ListComprehensionRootMatcher final : public ExpressionMatcher {
public:
	ListComprehensionRootMatcher() : ExpressionMatcher(ExpressionClass::BOUND_FUNCTION) {
	}

	bool Match(Expression &expr, vector<reference<Expression>> &bindings) override {
		if (expr.GetReturnType().id() != LogicalTypeId::LIST ||
		    expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
			return false;
		}
		auto &func = expr.Cast<BoundFunctionExpression>();
		if (!IsListLambdaCandidate(func) ||
		    func.GetChildren()[0]->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
			return false;
		}
		bindings.push_back(expr);
		return true;
	}
};

} // namespace

ListComprehensionRewriteRule::ListComprehensionRewriteRule(ExpressionRewriter &rewriter) : Rule(rewriter) {
	root = make_uniq<ListComprehensionRootMatcher>();
}

unique_ptr<Expression> ListComprehensionRewriteRule::Apply(LogicalOperator &, vector<reference<Expression>> &bindings,
                                                           bool &, bool) {
	auto &root = bindings[0].get().Cast<BoundFunctionExpression>();
	auto match = MatchListComprehensionRewrite(GetContext(), root);
	if (!match) {
		return nullptr;
	}
	return BuildListComprehensionRewrite(GetContext(), *match);
}

} // namespace duckdb
