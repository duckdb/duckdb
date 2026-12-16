#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/sql_export/logical_plan_sql_exporter_internal.hpp"
#include "duckdb/planner/logical_plan_sql_exporter.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/settings/default_collation.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/at_clause.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/planner/bound_expression_sql_exporter.hpp"
#include "duckdb/planner/collation_binding.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/planner/sql_export_helpers.hpp"
#include "duckdb/planner/operator/logical_secure_view.hpp"

namespace duckdb {

static LogicalPlanVerificationIssue ExtensionIssue(LogicalPlanVerificationIssueCode code,
                                                   const LogicalPlanVerificationPath &path, const string &identifier,
                                                   string message) {
	return SQLExportHelpers::MakeIssue(code, LogicalPlanVerificationPhase::PLAN_EXPORT, path,
	                                   LogicalPlanVerificationConstructIdentity::Extension(identifier),
	                                   std::move(message));
}

//! How binding an expression again treats the collations its operands state
enum class OperandCollations : uint8_t {
	//! they are not looked at
	IGNORED,
	//! those of the VARCHAR operands are combined into the collation of the result
	PROPAGATED,
	//! they are combined, and the key functions of the combinable ones are pushed into the operands
	PUSHED_COMBINABLE,
	//! they are combined, and their key functions are pushed into the operands
	PUSHED
};

static OperandCollations GetOperandCollations(const Expression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_OPERATOR:
		// the parser writes NOT IN as the negation of IN, a parsed expression built elsewhere can still hold it
		return expr.GetExpressionType() == ExpressionType::COMPARE_IN ||
		               expr.GetExpressionType() == ExpressionType::COMPARE_NOT_IN
		           ? OperandCollations::PUSHED
		           : OperandCollations::IGNORED;
	case ExpressionClass::BOUND_FUNCTION:
		break;
	default:
		return OperandCollations::IGNORED;
	}
	if (expr.GetExpressionType() != ExpressionType::BOUND_FUNCTION) {
		return expr.GetExpressionType() == ExpressionType::COMPARE_BETWEEN ||
		               BoundComparisonExpression::IsComparison(expr.GetExpressionType())
		           ? OperandCollations::PUSHED
		           : OperandCollations::IGNORED;
	}
	switch (expr.Cast<BoundFunctionExpression>().Function().GetCollationHandling()) {
	case FunctionCollationHandling::IGNORE_COLLATIONS:
		return OperandCollations::IGNORED;
	case FunctionCollationHandling::PROPAGATE_COLLATIONS: {
		auto &type = expr.GetReturnType();
		return type.id() == LogicalTypeId::VARCHAR && !type.HasAlias() ? OperandCollations::PROPAGATED
		                                                               : OperandCollations::IGNORED;
	}
	case FunctionCollationHandling::PUSH_COMBINABLE_COLLATIONS:
		return OperandCollations::PUSHED_COMBINABLE;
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
		// a struct without member names is a tuple again
		return LogicalType::STRUCT(std::move(children));
	}
	default:
		return type;
	}
}

//! A pushed filter is evaluated on the stored values. The collation functions its predicate was bound with are part
//! of the expression, and nothing in it collates beyond them, whatever collations the types of its operands still
//! name. The reference to a VARCHAR column does not even carry the type it was bound with: the export writes it
//! under the collation the column declares. Bound again, an expression that pushes collations takes the one its
//! operands state, or the default collation where they state none, and one that propagates them refuses operands
//! that state different ones.
//!
//! An expression whose operands, as they are written, bind without a key function being pushed is left as it is.
//! The operands of any other are stated under one collation that pushes none, down to the VARCHAR leaves of a nested
//! constant. That collation is the one the column declares where the reference to the column is one of the operands
//! and its collation pushes none into the expression, and binary otherwise. Planning the generated statement types
//! the reference to the column from the column again, and a function that is bound once more after that (plan
//! deserialization) refuses a sibling that names another collation.
//!
//! A collation is only asked about where the text depends on the answer. One the session cannot resolve (its
//! extension is not loaded) is taken to push a key function, and so is one the binder refuses: the operands are then
//! stated as binary, which needs no knowledge of it. The export loads no extension, and it adds no collation to an
//! operand that the session cannot resolve.
class ScanFilterCollation {
public:
	ScanFilterCollation(ClientContext &context_p, const BoundExpressionSQLExportContext &bindings_p)
	    : context(context_p), bindings(bindings_p) {
	}

	void Restate(Expression &expr) {
		RestateColumnReference(expr);
		ExpressionIterator::EnumerateChildren(expr, [&](Expression &child) { Restate(child); });
		const auto combination = GetOperandCollations(expr);
		if (combination == OperandCollations::IGNORED) {
			return;
		}
		const bool propagates = combination == OperandCollations::PROPAGATED;
		const auto pushed = combination == OperandCollations::PUSHED_COMBINABLE ? CollationType::COMBINABLE_COLLATIONS
		                                                                        : CollationType::ALL_COLLATIONS;
		StatedCollations stated;
		StatedCollations columns;
		ExpressionIterator::EnumerateChildren(expr, [&](Expression &child) {
			if (Combines(child, propagates)) {
				stated.Add(child.GetReturnType());
				if (child.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
					auto resolved = bindings.resolve_binding(child.Cast<BoundColumnRefExpression>().Binding());
					if (resolved && resolved->type.id() == LogicalTypeId::VARCHAR && !resolved->type.HasAlias()) {
						columns.Add(resolved->type);
					}
				}
			}
		});
		if (stated.collation.empty() && !stated.has_default) {
			// no strings are combined
			return;
		}
		// The default collation is pushed, and never propagated. It is asked about once, and not before the text
		// depends on it.
		bool state_default = false;
		bool default_is_known = propagates || !stated.has_default;
		auto pushes_default = [&]() {
			if (!default_is_known) {
				state_default = PushesKeyFunctions(string(), pushed);
				default_is_known = true;
			}
			return state_default;
		};
		if (!stated.differ) {
			// A leaf that states no collation takes the one a leaf it is combined with states. Only the leaves of a
			// struct field are combined apart from the others: there a leaf can take the default collation beside a
			// stated one.
			const bool takes_default = (stated.collation.empty() || stated.has_fields) && pushes_default();
			const bool pushes_key_functions = takes_default || (!propagates && !stated.collation.empty() &&
			                                                    PushesKeyFunctions(stated.collation, pushed));
			if (!pushes_key_functions) {
				// binds to the expression it is
				return;
			}
		}
		// The collation of the column matters where the reference to the column is an operand itself: that reference
		// is what planning the generated statement types from the column again. A collation that is propagated pushes
		// nothing, and the generated statement still has to resolve it.
		const bool keeps_column_collation =
		    !columns.differ && !columns.collation.empty() &&
		    (propagates ? IsResolvable(columns.collation) : !PushesKeyFunctions(columns.collation, pushed));
		const string collation = keeps_column_collation ? columns.collation : "binary";
		StatedCollations nested;
		if (StateOperands(expr, propagates, collation, pushes_default(), nested)) {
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
		StateOperands(expr, propagates, nested.collation, pushes_default(), unused);
	}

private:
	void RestateColumnReference(Expression &expr) const {
		if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
		    expr.GetReturnType().id() != LogicalTypeId::VARCHAR || expr.GetReturnType().HasAlias() ||
		    !StringType::GetCollation(expr.GetReturnType()).empty()) {
			return;
		}
		auto resolved = bindings.resolve_binding(expr.Cast<BoundColumnRefExpression>().Binding());
		if (resolved && resolved->type.id() == LogicalTypeId::VARCHAR && !resolved->type.HasAlias() &&
		    !StringType::GetCollation(resolved->type).empty()) {
			// A raw stored reference reads bytes. Spell that explicitly when its SQL column declares a collation.
			expr.SetReturnType(LogicalType::VARCHAR_COLLATION("binary"));
		}
	}

	//! Whether the collation of the operand is combined: only those of VARCHAR arguments are propagated
	static bool Combines(const Expression &operand, bool propagates) {
		auto &type = operand.GetReturnType();
		return !propagates || (type.id() == LogicalTypeId::VARCHAR && !type.HasAlias());
	}

	//! Whether the session has the functions of the collation, or of the default collation if it is empty. The binder
	//! resolves the names as GetVarcharCollationFunctions in collation_binding.cpp does, and loads the extension of
	//! one that is missing. A default collation set when the database was opened has not been resolved yet.
	bool IsResolvable(const string &collation) {
		auto name = StringUtil::Lower(collation.empty() ? Settings::Get<DefaultCollationSetting>(context) : collation);
		if (name.empty() || name == "binary" || name == "c" || name == "posix") {
			// no function is looked up
			return true;
		}
		// The functions are looked up in their schema. A lookup through the catalog loads the extension that registers
		// a function of a missing name in any schema, and collations share names with functions (chr, ln).
		auto &catalog = Catalog::GetSystemCatalog(context);
		auto schema = catalog.GetSchema(context, CollationFunctions::GetSchema(), OnEntryNotFound::RETURN_NULL);
		if (!schema) {
			return false;
		}
		auto transaction = catalog.GetCatalogTransaction(context);
		for (auto &part : StringUtil::Split(name, ".")) {
			if (!schema->GetEntry(transaction, CatalogType::SCALAR_FUNCTION_ENTRY, Identifier(part))) {
				return false;
			}
		}
		return true;
	}

	//! Whether the binder pushes a key function into an operand that states the collation, or none if it is empty.
	//! A collation the session cannot resolve is taken to push one, and so is one the binder refuses: the names of
	//! a default collation set when the database was opened can resolve and not combine.
	bool PushesKeyFunctions(const string &collation, CollationType pushed) {
		if (!IsResolvable(collation)) {
			return true;
		}
		auto type = collation.empty() ? LogicalType::VARCHAR : LogicalType::VARCHAR_COLLATION(collation);
		unique_ptr<Expression> operand = make_uniq<BoundConstantExpression>(Value(type));
		try {
			return ExpressionBinder::PushCollation(context, operand, type, pushed);
		} catch (const BinderException &) {
			return true;
		}
	}

	//! States the operands of the expression under the collation. States none and returns false if that takes
	//! another type for a nested operand that is not a constant: nested then holds what those operands state.
	static bool StateOperands(Expression &expr, bool propagates, const string &collation, bool state_default,
	                          StatedCollations &nested) {
		vector<reference<Expression>> operands;
		vector<LogicalType> types;
		bool keeps_nested_operand = false;
		ExpressionIterator::EnumerateChildren(expr, [&](Expression &child) {
			if (!Combines(child, propagates)) {
				return;
			}
			auto &type = child.GetReturnType();
			const bool is_restatable =
			    type.id() == LogicalTypeId::VARCHAR || child.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT;
			if (!is_restatable) {
				nested.Add(type);
			}
			auto restated = StateCollation(type, collation, state_default);
			if (type.EqualsIncludingCollation(restated)) {
				return;
			}
			if (!is_restatable) {
				keeps_nested_operand = true;
				return;
			}
			operands.push_back(child);
			types.push_back(std::move(restated));
		});
		if (keeps_nested_operand) {
			return false;
		}
		for (idx_t i = 0; i < operands.size(); i++) {
			// the setter of a constant states the type of its value as well, which is what a constant is exported under
			operands[i].get().SetReturnType(std::move(types[i]));
		}
		return true;
	}

	ClientContext &context;
	const BoundExpressionSQLExportContext &bindings;
};

LogicalPlanSQLExportResult LogicalGet::ExportSQLSource(LogicalPlanSQLExportContext &export_context,
                                                       const LogicalPlanVerificationPath &path,
                                                       optional_ptr<const LogicalPlanSQLExportField> ordinality) {
	auto &get = *this;
	D_ASSERT(get.children.size() <= 1);
	if (get.has_pushed_projection) {
		return LogicalPlanSQLExportResult::Failure({LogicalPlanSQLExportHelpers::UnsupportedSource(
		    path, LogicalPlanSQLExportHelpers::LogicalSourceIdentity(get), "pushed_projection")});
	}
	auto fields = LogicalPlanSQLExportHelpers::CreateFields(get, path);
	if (fields.HasError()) {
		return LogicalPlanSQLExportResult::Failure(fields);
	}
	if ((!get.extra_info.file_filters.empty() || get.extra_info.total_files.IsValid()) &&
	    !get.extra_info.file_filter_expressions) {
		return LogicalPlanSQLExportResult::Failure({LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
		    path, "file_filter_residual", "The source does not retain the SQL predicate used for file pruning")});
	}
	if (get.row_group_order_options &&
	    (get.row_group_order_options->row_group_offset || get.row_group_order_options->leading_null_group_offset)) {
		bool has_unpruned_offset = false;
		for (idx_t i = export_context.Ancestors().size(); i > 0; i--) {
			auto &ancestor = export_context.Ancestors()[i - 1].get();
			if (ancestor.type == LogicalOperatorType::LOGICAL_LIMIT) {
				has_unpruned_offset = ancestor.Cast<LogicalLimit>().unpruned_offset.IsValid();
				break;
			} else if (ancestor.type == LogicalOperatorType::LOGICAL_TOP_N) {
				has_unpruned_offset = ancestor.Cast<LogicalTopN>().unpruned_offset.IsValid();
				break;
			}
		}
		if (!has_unpruned_offset) {
			return LogicalPlanSQLExportResult::Failure({LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
			    path, "pruned_offset", "The row group pruning does not retain its original SQL offset")});
		}
	}

	vector<LogicalPlanSQLExportField> scan_fields;
	for (idx_t i = 0; i < get.GetColumnIds().size(); i++) {
		auto &type = get.GetColumnType(get.GetColumnIds()[i]);
		if (!SQLExportHelpers::IsSQLValueType(type)) {
			return LogicalPlanSQLExportResult::Failure({LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
			    path, "scan_type", "Scan type cannot be represented in SQL")});
		}
		scan_fields.push_back({ColumnBinding(get.table_index, ProjectionIndex(i)), type});
	}
	unique_ptr<TableRef> input;
	if (!get.children.empty()) {
		auto child = export_context.ExportChild(*get.children[0], LogicalPlanSQLExportHelpers::PlanChildPath(path, 0));
		if (child.HasError()) {
			return LogicalPlanSQLExportResult::Failure(child);
		}
		for (auto index : get.projected_input) {
			scan_fields.push_back(child.GetValue().relation.fields[index]);
		}
		input = LogicalPlanSQLExportHelpers::CreateSubquery(std::move(child.GetValue()));
	}
	if (ordinality) {
		fields.GetValue().push_back(*ordinality);
		scan_fields.push_back(*ordinality);
	}
	auto relation_alias = export_context.NextRelationAlias();
	auto source_sql = LogicalPlanSQLExportHelpers::ReconstructSQLSource(
	    export_context.GetClientContext(), get, std::move(input), relation_alias, bool(ordinality));
	if (!source_sql.query) {
		auto guard = source_sql.unsupported_reason.empty() ? "to_sql_callback_declined" : source_sql.unsupported_reason;
		return LogicalPlanSQLExportResult::Failure({LogicalPlanSQLExportHelpers::UnsupportedSource(
		    path, LogicalPlanSQLExportHelpers::LogicalSourceIdentity(get), std::move(guard))});
	}
	auto query = std::move(source_sql.query);
	if (get.extra_info.sample_options) {
		auto sampling = get.extra_info.sample_options->Copy();
		if (!sampling->repeatable && sampling->seed.IsValid()) {
			sampling->seed = optional_idx::Invalid();
		}
		if (sampling->repeatable && !sampling->seed.IsValid()) {
			return LogicalPlanSQLExportResult::Failure({LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
			    path, "sample_repeatability", "SQL sampling seeds imply repeatable sampling")});
		}
		if (sampling->seed.IsValid() && sampling->seed.GetIndex() > idx_t(NumericLimits<int64_t>::Maximum())) {
			return LogicalPlanSQLExportResult::Failure({LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
			    path, "sample_seed", "The sampling seed has no SQL spelling")});
		}
		sampling->sample_rate = -1.0;
		LogicalPlanSQLExportedChild unsampled {{std::move(query), scan_fields}, export_context.NextRelationAlias()};
		auto sampled = export_context.ForwardFields(unsampled, scan_fields);
		sampled->sample = std::move(sampling);
		sampled->from_table = LogicalPlanSQLExportHelpers::CreateSubquery(std::move(unsampled));
		query = std::move(sampled);
	}
	LogicalPlanSQLExportedChild source {{std::move(query), std::move(scan_fields)}, std::move(relation_alias)};
	auto plain = LogicalPlanSQLExportHelpers::PlainScope(*source.relation.query);
	if (plain && (plain->where_clause || plain->select_list.size() != source.relation.fields.size())) {
		plain = nullptr;
	}
	auto binding_context =
	    LogicalPlanSQLExportHelpers::CreateBindingContext(export_context.GetClientContext(), {source}, {plain});
	auto select = export_context.ForwardFields(source, fields.GetValue(), plain);
	vector<unique_ptr<Expression>> predicates;
	get.table_filters.VisitFilters([&](const TableFilter &entry, array_ptr<const ProjectionIndex> columns) {
		const auto &filter = ExpressionFilter::GetExpressionFilter(entry, "LogicalGet::ToSQL");
		if (!ExpressionFilter::IsOptionalFilter(entry)) {
			predicates.push_back(filter.ToExpression(get, columns));
			ScanFilterCollation(export_context.GetClientContext(), binding_context).Restate(*predicates.back());
		}
	});
	auto conjunction = make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND);
	auto ordinal = LogicalPlanSQLExportHelpers::CollectExpressions(get).size();
	for (auto &predicate : predicates) {
		auto exported = BoundExpressionSQLExporter::ExportAtPath(
		    *predicate, binding_context, LogicalPlanSQLExportHelpers::PlanExpressionPath(path, ordinal++));
		if (exported.HasError()) {
			return LogicalPlanSQLExportResult::Failure(exported);
		}
		conjunction->AddExpression(std::move(exported.GetValue()));
	}
	if (conjunction->GetChildren().size() == 1) {
		select->where_clause = std::move(conjunction->GetChildrenMutable()[0]);
	} else if (!conjunction->GetChildren().empty()) {
		select->where_clause = std::move(conjunction);
	}
	LogicalPlanSQLExportHelpers::SetChildScope(*select, std::move(source), plain);
	return LogicalPlanSQLExportResult::Success({std::move(select), std::move(fields.GetValue())});
}

LogicalPlanSQLExportResult LogicalSecureView::ToSQL(LogicalPlanSQLExportContext &export_context,
                                                    const LogicalPlanVerificationPath &path) {
	auto &view = *this;
	auto fields = LogicalPlanSQLExportHelpers::CreateFields(view, path);
	if (fields.HasError()) {
		return LogicalPlanSQLExportResult::Failure(fields);
	}
	if (!view.has_source || view.source_name.Path().empty() || view.source_types.empty()) {
		return LogicalPlanSQLExportResult::Failure({LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
		    path, "secure_view_source", "The secure view does not retain its qualified source metadata")});
	}
	for (auto &component : view.source_name.Path()) {
		if (component.empty()) {
			return LogicalPlanSQLExportResult::Failure({LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
			    path, "secure_view_source", "The secure view source name cannot be represented in SQL")});
		}
	}
	if (view.output_bindings.size() != fields.GetValue().size() ||
	    view.output_expressions.size() != fields.GetValue().size()) {
		return LogicalPlanSQLExportResult::Failure({LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
		    path, "secure_view_output", "The secure view output mapping is incomplete")});
	}
	for (auto &type : view.source_types) {
		if (!SQLExportHelpers::IsSQLRepresentableType(type)) {
			return LogicalPlanSQLExportResult::Failure({LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
			    path, "secure_view_source", "A secure view source type cannot be represented in SQL")});
		}
	}

	if (view.source_filters.size() != view.pushed_filters.size()) {
		return LogicalPlanSQLExportResult::Failure({LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
		    path, "secure_view_filter", "The secure view does not retain every caller predicate")});
	}

	auto source_alias = export_context.NextRelationAlias();
	auto table = make_uniq<BaseTableRef>();
	table->SetQualifiedName(view.source_name);
	table->alias = source_alias;
	for (idx_t i = 0; i < view.source_types.size(); i++) {
		table->column_name_alias.push_back(LogicalPlanSQLExportHelpers::FieldIdentifier(i));
	}
	if (view.has_at_clause) {
		table->at_clause = make_uniq<AtClause>(view.at_unit, ConstantExpression::FromValue(view.at_value));
	}

	BoundExpressionSQLExportContext expression_context;
	expression_context.client_context = &export_context.GetClientContext();
	expression_context.resolve_binding = [source_alias, source_types = view.source_types](
	                                         const ColumnBinding &binding) -> optional<ResolvedSQLColumnReference> {
		if (binding.table_index != TableIndex(0) || binding.column_index.GetIndex() >= source_types.size()) {
			return {};
		}
		auto index = binding.column_index.GetIndex();
		return ResolvedSQLColumnReference {{source_alias, LogicalPlanSQLExportHelpers::FieldIdentifier(index)},
		                                   source_types[index]};
	};

	auto select = make_uniq<SelectNode>();
	select->from_table = std::move(table);
	for (idx_t i = 0; i < fields.GetValue().size(); i++) {
		if (view.output_bindings[i] != fields.GetValue()[i].source_binding ||
		    !view.output_expressions[i]->GetReturnType().EqualsIncludingCollation(fields.GetValue()[i].type)) {
			return LogicalPlanSQLExportResult::Failure({LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
			    path, "secure_view_output", "The secure view output mapping does not match its current schema")});
		}
		auto expression = BoundExpressionSQLExporter::ExportAtPath(
		    *view.output_expressions[i], expression_context, LogicalPlanSQLExportHelpers::PlanExpressionPath(path, i));
		if (expression.HasError()) {
			return LogicalPlanSQLExportResult::Failure(expression);
		}
		expression.GetValue()->SetAlias(LogicalPlanSQLExportHelpers::FieldIdentifier(i));
		select->select_list.push_back(std::move(expression.GetValue()));
	}
	for (idx_t i = 0; i < view.source_filters.size(); i++) {
		if (!view.source_filters[i]) {
			return LogicalPlanSQLExportResult::Failure({LogicalPlanSQLExportHelpers::PlanUnsupportedFeature(
			    path, "secure_view_filter", "The secure view caller predicate has no complete source mapping")});
		}
		auto predicate = BoundExpressionSQLExporter::ExportAtPath(
		    *view.source_filters[i], expression_context,
		    LogicalPlanSQLExportHelpers::PlanExpressionPath(path, fields.GetValue().size() + i));
		if (predicate.HasError()) {
			return LogicalPlanSQLExportResult::Failure(predicate);
		}
		select->where_clause =
		    SQLExportHelpers::Conjoin(std::move(select->where_clause), std::move(predicate.GetValue()));
	}

	return LogicalPlanSQLExportResult::Success({std::move(select), std::move(fields.GetValue())});
}

LogicalPlanVerificationResult<LogicalPlanSQLExportRelation> LogicalGet::ToSQL(LogicalPlanSQLExportContext &context,
                                                                              const LogicalPlanVerificationPath &path) {
	return ExportSQLSource(context, path);
}

LogicalPlanVerificationResult<LogicalPlanSQLExportRelation>
LogicalExtensionOperator::ToSQL(LogicalPlanSQLExportContext &context, const LogicalPlanVerificationPath &path) {
	return LogicalPlanSQLExportResult::Failure(
	    {ExtensionIssue(LogicalPlanVerificationIssueCode::UNSUPPORTED_EXTENSION, path, GetExtensionName(),
	                    "The extension operator does not implement SQL reconstruction")});
}

} // namespace duckdb
