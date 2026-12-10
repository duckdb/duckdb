//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/optimizer/plan_signature.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/arena_containers/arena_ptr.hpp"
#include "duckdb/common/arena_containers/arena_unordered_map.hpp"
#include "duckdb/common/column_index.hpp"
#include "duckdb/common/enums/ordinality_request_type.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/storage/arena_allocator.hpp"

namespace duckdb {

class ClientContext;
class LogicalGet;
class PlanSignatureCreateState;

//! Whether the indexes of an operator are converted to their canonical form or restored to the original
enum class PlanSignatureConversionType {
	TO_CANONICAL,
	RESTORE_ORIGINAL,
};

//! The canonical column indexes of one table index, and the original ones
class PlanSignatureColumnIndexMap {
public:
	explicit PlanSignatureColumnIndexMap(ArenaAllocator &allocator)
	    : to_canonical(allocator), restore_original(allocator) {
	}

public:
	template <PlanSignatureConversionType TYPE>
	bool Empty() const {
		return GetMap<TYPE>().empty();
	}

	void Insert(const ProjectionIndex original, const ProjectionIndex canonical) {
		D_ASSERT(to_canonical.find(original) == to_canonical.end());
		D_ASSERT(restore_original.find(canonical) == restore_original.end());
		to_canonical.emplace(make_pair(original, canonical));
		restore_original.emplace(make_pair(canonical, original));
	}

	template <PlanSignatureConversionType TYPE>
	ProjectionIndex Get(const ProjectionIndex index) const {
		D_ASSERT(!Empty<TYPE>());
		return GetMap<TYPE>().at(index);
	}

private:
	template <PlanSignatureConversionType TYPE>
	const arena_unordered_map<ProjectionIndex, ProjectionIndex> &GetMap() const {
		return TYPE == PlanSignatureConversionType::TO_CANONICAL ? to_canonical : restore_original;
	}

private:
	//! Map from original column index to canonical column index (and reverse)
	arena_unordered_map<ProjectionIndex, ProjectionIndex> to_canonical;
	arena_unordered_map<ProjectionIndex, ProjectionIndex> restore_original;
};

//! Converts the table and column indexes of an operator to a canonical form, so that operators that differ only in
//! their indexes serialize to the same bytes, and restores them afterwards
class PlanSignatureTableIndexMap {
public:
	explicit PlanSignatureTableIndexMap(ArenaAllocator &allocator_p);

public:
	const arena_unordered_map<TableIndex, PlanSignatureColumnIndexMap> &GetMap() const {
		return table_index_map;
	}

	void AddColumnMapping(TableIndex table_index, ProjectionIndex original, ProjectionIndex canonical) {
		table_index_map.at(table_index).Insert(original, canonical);
	}

	//! Converts op to its canonical form, or returns false if op cannot be materialized
	bool Canonicalize(LogicalOperator &op);
	//! Restores the original form of op after Canonicalize, or returns false if op cannot be materialized
	bool Restore(LogicalOperator &op);

private:
	template <PlanSignatureConversionType TYPE>
	void Initialize(LogicalOperator &op);
	template <PlanSignatureConversionType TYPE>
	void ConvertTableIndices(LogicalOperator &op);
	template <PlanSignatureConversionType TYPE>
	void ConvertProjectionMaps(LogicalOperator &op);
	template <PlanSignatureConversionType TYPE>
	void ConvertTableIndex(TableIndex &table_index, const idx_t i);
	template <PlanSignatureConversionType TYPE>
	bool ConvertColumnIndices(LogicalOperator &op);
	template <PlanSignatureConversionType TYPE>
	void ConvertChildren(LogicalOperator &op);
	template <PlanSignatureConversionType TYPE>
	bool ConvertExpressions(LogicalOperator &op);
	template <PlanSignatureConversionType TYPE>
	void ConvertExpression(unique_ptr<Expression> &expr_p, idx_t &info_idx, bool &can_materialize);

private:
	//! Offset for table index conversion
	static constexpr idx_t CANONICAL_TABLE_INDEX_OFFSET = 10000000000000;

	//! For batching allocations
	ArenaAllocator &allocator;

	//! Map from original table index to column index map
	arena_unordered_map<TableIndex, PlanSignatureColumnIndexMap> table_index_map;

	//! Temporary map from original table index to canonical table index (and reverse)
	arena_unordered_map<TableIndex, TableIndex> to_canonical_table_index;
	arena_unordered_map<TableIndex, TableIndex> restore_original_table_index;
	//! Temporary map from canonical table filter index to original table filter index
	arena_unordered_map<ProjectionIndex, ProjectionIndex> restore_original_table_filter_index;
	//! Temporary vector to store table indices
	vector<TableIndex> table_indices;
	//! Temporary vector to store projection maps
	vector<vector<ProjectionIndex>> projection_maps;

	//! Utility to temporarily store column ids, projection_ids, table indices, expression info and children
	OrdinalityType source_ordinality = OrdinalityType::WITHOUT_ORDINALITY;
	vector<ColumnIndex> column_ids;
	vector<column_t> chunk_column_ids;
	vector<ProjectionIndex> projection_ids;
	vector<pair<Identifier, QueryLocation>> expression_info;
	//! Restore the original shared bind data after serializing the temporary predicate copies.
	vector<pair<reference<BoundFunctionExpression>, cow_ptr<FunctionData>>> optional_filter_bindings;
	vector<unique_ptr<LogicalOperator>> children;
};

//! The serialized canonical form of an operator and the signatures of its children, which tells whether two subplans
//! of one query are the same up to their table and column indexes
class PlanSignature {
private:
	PlanSignature(const MemoryStream &stream_p, idx_t offset_p, idx_t length_p,
	              vector<reference<const PlanSignature>> &&child_signatures_p, idx_t operator_count_p)
	    : stream(stream_p), offset(offset_p), length(length_p),
	      signature_hash(ComputeHash(stream_p, offset_p, length_p, child_signatures_p)),
	      child_signatures(std::move(child_signatures_p)), operator_count(operator_count_p) {
	}

public:
	//! The signature of op given those of its children, or none if op cannot be materialized or shared
	static optional_ptr<const PlanSignature> Create(PlanSignatureCreateState &state, LogicalOperator &op,
	                                                vector<reference<const PlanSignature>> &&child_signatures,
	                                                const vector<vector<ColumnBinding>> &positional_inputs = {});

	PlanSignature(PlanSignature &&) = default;
	PlanSignature(const PlanSignature &) = delete;

	idx_t OperatorCount() const {
		return operator_count;
	}

	hash_t HashSignature() const {
		return signature_hash;
	}

	bool Equals(const PlanSignature &other) const;

public:
	//! The column bindings of op, with the bindings of the operators that it passes through (filters, joins, ...)
	//! expanded. Scans and expression sources (aggregates, projections) are collected along the way if requested
	static vector<ColumnBinding>
	GetExpandedColumnBindings(LogicalOperator &op, optional_ptr<vector<reference<LogicalGet>>> scans = nullptr,
	                          optional_ptr<vector<reference<LogicalOperator>>> expression_sources = nullptr);

	//! The options for every serialization that compares parts of one plan with each other
	static SerializationOptions SignatureOptions();

	//! The serialized form of a value, its type with all modifiers and the value as it is stored, with the options of
	//! the signatures so that every type that a plan can hold is serialized
	static string SerializedValue(const Value &value);

	//! The serialized form of an expression, which tells whether two expressions of one plan are the same expression,
	//! as the signatures do for operators. That covers constants as they are stored, the types of casts with their
	//! modifiers and collations, the bind data of functions and the bodies of lambdas, where Expression::Equals
	//! compares constants by SQL equality and a walk over the children does not reach all of them. Aliases and
	//! positions in the query text are left out as far as the walk reaches, so two lambdas that are written twice count
	//! as different. Empty for an expression that cannot be serialized, which is the same as none
	static string SerializedExpression(const Expression &expr);

private:
	static hash_t ComputeHash(const MemoryStream &stream, idx_t offset, idx_t length,
	                          const vector<reference<const PlanSignature>> &children);

	String GetSignature() const;

	static bool OperatorIsSupported(LogicalOperator &op);

private:
	const MemoryStream &stream;
	const idx_t offset;
	const idx_t length;

	const hash_t signature_hash;

	vector<reference<const PlanSignature>> child_signatures;
	const idx_t operator_count;
};

struct PlanSignatureHash {
	std::size_t operator()(const PlanSignature &k) const {
		return k.HashSignature();
	}
};

struct PlanSignatureEquality {
	bool operator()(const PlanSignature &a, const PlanSignature &b) const {
		return a.Equals(b);
	}
};

//! The state for creating signatures of the operators of one plan, which owns the signatures
class PlanSignatureCreateState {
public:
	explicit PlanSignatureCreateState(ClientContext &context);

private:
	//! For serializing operators to a binary string
	MemoryStream stream;
	BinarySerializer serializer;

public:
	//! For batching allocations together
	ArenaAllocator allocator;

	//! Manages mappings
	PlanSignatureTableIndexMap table_index_map;

private:
	friend class PlanSignature;

	//! Serializes op into the stream, or returns false if op cannot be serialized
	bool SerializeOperator(LogicalOperator &op);

	//! The one signature of this state that equals signature
	const PlanSignature &Intern(PlanSignature signature);

private:
	//! Own canonical signatures for this discovery pass; parent signatures borrow their children.
	unordered_map<reference<const PlanSignature>, arena_ptr<PlanSignature>, PlanSignatureHash, PlanSignatureEquality>
	    signatures;
};

} // namespace duckdb
