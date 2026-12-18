#include "duckdb/parser/query_node.hpp"

#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/query_node/recursive_cte_node.hpp"
#include "duckdb/parser/query_node/trampoline_cte_node.hpp"
#include "duckdb/parser/query_node/cte_node.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/parser/common_table_expression_info.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/function/macro_function.hpp"
#include "duckdb/function/scalar_macro_function.hpp"
#include "duckdb/function/table_macro_function.hpp"

namespace duckdb {

CommonTableExpressionMap::CommonTableExpressionMap() {
}

CommonTableExpressionMap::CommonTableExpressionMap(CommonTableExpressionMap &&other) noexcept = default;

CommonTableExpressionMap &CommonTableExpressionMap::operator=(CommonTableExpressionMap &&other) noexcept = default;

CommonTableExpressionMap::~CommonTableExpressionMap() {
}

CommonTableExpressionMap CommonTableExpressionMap::Copy() const {
	CommonTableExpressionMap res;
	for (auto &kv : this->map) {
		res.map[kv.first] = kv.second->Copy();
	}
	for (auto &macro : macros) {
		res.macros.push_back(macro.Copy());
	}

	return res;
}

const vector<CommonTableExpressionMacro> &
CommonTableExpressionMap::GetMacrosForSerialization(Serializer &serializer) const {
	// reject instead of writing a field that older engines cannot read, or silently dropping the macros
	if (!macros.empty() && !serializer.ShouldSerialize(StorageVersion::V2_1_0)) {
		throw SerializationException(
		    "Macros in WITH clauses are not supported in storage versions prior to v2.1.0. Re-attach with "
		    "(STORAGE_VERSION 'v2.1.0') or define the macro with CREATE MACRO");
	}
	return macros;
}

string CommonTableExpressionMap::ToString() const {
	if (Empty()) {
		return string();
	}
	// check if there are any recursive CTEs
	bool has_recursive = false;
	for (auto &kv : map) {
		if (kv.second->query_node && (kv.second->query_node->type == QueryNodeType::RECURSIVE_CTE_NODE ||
		                              kv.second->query_node->type == QueryNodeType::TRAMPOLINE_CTE_NODE)) {
			has_recursive = true;
			break;
		}
	}
	string result = "WITH ";
	if (has_recursive) {
		result += "RECURSIVE ";
	}
	bool first_cte = true;

	for (auto &macro : macros) {
		if (!first_cte) {
			result += ", ";
		}
		result += macro.ToString();
		first_cte = false;
	}
	for (auto &kv : map) {
		if (!first_cte) {
			result += ", ";
		}
		auto &cte = *kv.second;
		result += SQLIdentifier(kv.first);
		if (!cte.aliases.empty()) {
			result += " (";
			for (idx_t k = 0; k < cte.aliases.size(); k++) {
				if (k > 0) {
					result += ", ";
				}
				result += SQLIdentifier(cte.aliases[k]);
			}
			result += ")";
		}
		if (cte.query_node && cte.query_node->type == QueryNodeType::TRAMPOLINE_CTE_NODE) {
			auto &trampoline_node = cte.query_node->Cast<TrampolineCTENode>();
			result += " USING TRAMPOLINE (" + SQLIdentifier(trampoline_node.selector) + ")";
			if (trampoline_node.emit_distinct) {
				result += " EMIT DISTINCT";
			}
		}
		if (!cte.key_targets.empty()) {
			result += " USING KEY (";
			for (idx_t k = 0; k < cte.key_targets.size(); k++) {
				if (k > 0) {
					result += ", ";
				}
				result += cte.key_targets[k]->ToString();
				if (cte.key_targets[k]->HasAlias()) {
					result += StringUtil::Format(" AS %s", SQLIdentifier(cte.key_targets[k]->GetAlias()));
				}
			}
			result += ") ";
		}
		if (kv.second->materialized == CTEMaterialize::CTE_MATERIALIZE_ALWAYS) {
			result += " AS MATERIALIZED (";
		} else if (kv.second->materialized == CTEMaterialize::CTE_MATERIALIZE_NEVER) {
			result += " AS NOT MATERIALIZED (";
		} else {
			result += " AS (";
		}
		D_ASSERT(cte.query_node);
		result += cte.query_node->ToString();
		result += ")";
		first_cte = false;
	}
	return result + " ";
}

string QueryNode::ResultModifiersToString(const string &node) const {
	// a statement level holds one ORDER BY, one LIMIT BY and one LIMIT / OFFSET, in that order, so a modifier that
	// does not fit the level was written behind a parenthesized select, and everything in front of it is printed in
	// parentheses again
	string result;
	idx_t parenthesized_levels = 0;
	bool has_order = false;
	bool has_limit_by = false;
	bool has_limit = false;
	auto close_level = [&]() {
		result += ")";
		parenthesized_levels++;
		has_order = false;
		has_limit_by = false;
		has_limit = false;
	};
	for (idx_t modifier_idx = 0; modifier_idx < modifiers.size(); modifier_idx++) {
		auto &modifier = *modifiers[modifier_idx];
		if (modifier.type == ResultModifierType::ORDER_MODIFIER) {
			auto &order_modifier = modifier.Cast<OrderModifier>();
			if (has_order || has_limit_by || has_limit) {
				close_level();
			}
			has_order = true;
			result += " ORDER BY ";
			for (idx_t k = 0; k < order_modifier.orders.size(); k++) {
				if (k > 0) {
					result += ", ";
				}
				result += order_modifier.orders[k].ToString();
			}
		} else if (modifier.type == ResultModifierType::LIMIT_MODIFIER) {
			auto &limit_modifier = modifier.Cast<LimitModifier>();
			if (!limit_modifier.limit && !limit_modifier.offset) {
				continue;
			}
			if (has_limit) {
				close_level();
			}
			has_limit = true;
			if (limit_modifier.limit) {
				if (limit_modifier.limit_type == LimitValueType::PERCENTAGE) {
					result += " LIMIT (" + limit_modifier.limit->ToString() + ") %";
				} else {
					result += " LIMIT " + limit_modifier.limit->ToString();
				}
			}
			if (limit_modifier.offset) {
				result += " OFFSET " + limit_modifier.offset->ToString();
			}
		} else if (modifier.type == ResultModifierType::LIMIT_BY_MODIFIER) {
			if (has_limit_by || has_limit) {
				close_level();
			}
			has_limit_by = true;
			result += modifier.Cast<LimitByModifier>().ToString();
		}
	}
	return string(parenthesized_levels, '(') + node + result;
}

bool QueryNode::Equals(const QueryNode *other) const {
	if (!other) {
		return false;
	}
	if (this == other) {
		return true;
	}
	if (other->type != this->type) {
		return false;
	}

	if (modifiers.size() != other->modifiers.size()) {
		return false;
	}
	for (idx_t i = 0; i < modifiers.size(); i++) {
		if (!modifiers[i]->Equals(*other->modifiers[i])) {
			return false;
		}
	}
	// WITH clauses (CTEs)
	if (cte_map.map.size() != other->cte_map.map.size() || cte_map.macros.size() != other->cte_map.macros.size()) {
		return false;
	}
	for (idx_t i = 0; i < cte_map.macros.size(); i++) {
		// macro bodies are compared through their SQL representation
		if (cte_map.macros[i].ToString() != other->cte_map.macros[i].ToString()) {
			return false;
		}
	}

	for (auto &entry : cte_map.map) {
		auto other_entry = other->cte_map.map.find(entry.first);
		if (other_entry == other->cte_map.map.end()) {
			return false;
		}

		if (entry.second->aliases != other->cte_map.map.at(entry.first)->aliases) {
			return false;
		}
		if (!ParsedExpression::ListEquals(entry.second->key_targets, other_entry->second->key_targets)) {
			return false;
		}
		if (!ParsedExpression::ListEquals(entry.second->payload_aggregates, other_entry->second->payload_aggregates)) {
			return false;
		}
		if (!entry.second->query_node ||
		    !entry.second->query_node->Equals(other->cte_map.map.at(entry.first)->query_node.get())) {
			return false;
		}
	}
	return true;
}

void QueryNode::CopyProperties(QueryNode &other) const {
	for (auto &modifier : modifiers) {
		other.modifiers.push_back(modifier->Copy());
	}
	for (auto &kv : cte_map.map) {
		other.cte_map.map[kv.first] = kv.second->Copy();
	}
	for (auto &macro : cte_map.macros) {
		other.cte_map.macros.push_back(macro.Copy());
	}
}

void QueryNode::VerifyDeserialized(const unique_ptr<QueryNode> &node) {
	if (!node) {
		throw SerializationException("Failed to deserialize query node: missing query node");
	}
	for (auto &modifier : node->modifiers) {
		if (!modifier) {
			throw SerializationException("Failed to deserialize query node: missing result modifier");
		}
		if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
			if (modifier->Cast<OrderModifier>().orders.empty()) {
				throw SerializationException("Failed to deserialize query node: ORDER BY without expressions");
			}
			for (auto &order : modifier->Cast<OrderModifier>().orders) {
				if (!order.expression) {
					throw SerializationException("Failed to deserialize query node: missing ORDER BY expression");
				}
			}
		} else if (modifier->type == ResultModifierType::DISTINCT_MODIFIER) {
			for (auto &target : modifier->Cast<DistinctModifier>().distinct_on_targets) {
				if (!target) {
					throw SerializationException("Failed to deserialize query node: missing DISTINCT ON expression");
				}
			}
		} else if (modifier->type == ResultModifierType::LIMIT_BY_MODIFIER) {
			auto &limit_by = modifier->Cast<LimitByModifier>();
			if (!limit_by.limit) {
				throw SerializationException("Failed to deserialize query node: missing LIMIT BY limit");
			}
			if (limit_by.targets.empty()) {
				throw SerializationException("Failed to deserialize query node: LIMIT BY without expressions");
			}
			for (auto &target : limit_by.targets) {
				if (!target) {
					throw SerializationException("Failed to deserialize query node: missing LIMIT BY expression");
				}
			}
		}
	}
	for (auto &cte : node->cte_map.map) {
		if (!cte.second || !cte.second->query_node) {
			throw SerializationException("Failed to deserialize query node: missing CTE query");
		}
	}
	for (auto &macro : node->cte_map.macros) {
		if (macro.functions.empty()) {
			throw SerializationException("Failed to deserialize query node: macro without definitions");
		}
		for (auto &function : macro.functions) {
			if (!function) {
				throw SerializationException("Failed to deserialize query node: missing macro definition");
			}
			if (function->type != macro.functions[0]->type) {
				throw SerializationException("Failed to deserialize query node: mixed table and scalar macro");
			}
			if (function->type == MacroType::SCALAR_MACRO) {
				if (!function->Cast<ScalarMacroFunction>().expression) {
					throw SerializationException("Failed to deserialize query node: missing macro body");
				}
			} else if (function->type == MacroType::TABLE_MACRO) {
				if (!function->Cast<TableMacroFunction>().query_node) {
					throw SerializationException("Failed to deserialize query node: missing macro body");
				}
			} else {
				throw SerializationException("Failed to deserialize query node: invalid macro type");
			}
		}
	}
	switch (node->type) {
	case QueryNodeType::SELECT_NODE: {
		auto &select_node = node->Cast<SelectNode>();
		if (select_node.select_list.empty()) {
			throw SerializationException("Failed to deserialize query node: empty select list");
		}
		for (auto &expr : select_node.select_list) {
			if (!expr) {
				throw SerializationException("Failed to deserialize query node: missing select list expression");
			}
		}
		for (auto &expr : select_node.groups.group_expressions) {
			if (!expr) {
				throw SerializationException("Failed to deserialize query node: missing group expression");
			}
		}
		break;
	}
	case QueryNodeType::RECURSIVE_CTE_NODE: {
		auto &cte_node = node->Cast<RecursiveCTENode>();
		if (!cte_node.left || !cte_node.right) {
			throw SerializationException("Failed to deserialize query node: missing recursive CTE child");
		}
		break;
	}
	case QueryNodeType::TRAMPOLINE_CTE_NODE: {
		auto &cte_node = node->Cast<TrampolineCTENode>();
		if (!cte_node.seed || cte_node.branches.empty()) {
			throw SerializationException("Failed to deserialize query node: incomplete trampoline CTE");
		}
		for (auto &branch : cte_node.branches) {
			if (!branch) {
				throw SerializationException("Failed to deserialize query node: missing trampoline branch");
			}
		}
		if (!TrampolineBranchLabels::IsValid(cte_node.branch_labels, cte_node.branches.size())) {
			throw SerializationException("Failed to deserialize query node: invalid trampoline branch labels");
		}
		break;
	}
	default:
		break;
	}
}

} // namespace duckdb
