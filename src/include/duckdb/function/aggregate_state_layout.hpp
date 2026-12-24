//===----------------------------------------------------------------------===//
//
// duckdb/function/aggregate_state_layout.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/aggregate_state_layout_decl.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/type_util.hpp"
#include "duckdb/common/types/list_segment.hpp"
#include "duckdb/common/types/value.hpp"

namespace duckdb {

//! Detection trait: true when STATE defines a nested STATE_TYPE (i.e. StructStateType<...> or OptionalStateType<T>)
template <class STATE, class = void>
struct HasStructStateType : std::false_type {};

template <class STATE>
struct HasStructStateType<STATE, std::void_t<typename STATE::STATE_TYPE>> : std::true_type {};

//! Phantom marker type for use in StructStateType only.
//! Represents two consecutive flat fields at base+0 and base+sizeof(T): T value, bool is_set.
//! memset(0) initializes to "not set" (is_set = false, value = 0).
template <class T>
struct OptionalStateType {
	using value_type = T;
};

//! Detection trait: true when T is OptionalStateType<U> for some U.
template <class T>
struct IsOptionalStateType : std::false_type {};
template <class T>
struct IsOptionalStateType<OptionalStateType<T>> : std::true_type {};

//! Phantom marker type: resolves to the return type of the bound aggregate function.
struct StateReturnType {};

//! Phantom marker type: resolves to the type of the bound aggregate function's INDEX'th argument.
template <idx_t INDEX>
struct StateInputType {
	static constexpr idx_t index = INDEX;
};

//! Detection trait: true when T is StateInputType<INDEX> for some INDEX.
template <class T>
struct IsStateInputType : std::false_type {};
template <idx_t I>
struct IsStateInputType<StateInputType<I>> : std::true_type {};

//! Detection trait: true when T is a type source marker (StateReturnType or StateInputType<INDEX>) - as opposed to a
//! field descriptor (StateSortKey, StateTypedValue, ...) that describes a physical field rather than just a type.
template <class T>
struct IsStateTypeSource
    : std::integral_constant<bool, std::is_same<T, StateReturnType>::value || IsStateInputType<T>::value> {};

//! The runtime types of a bound aggregate function - used to resolve the logical types of state fields that are
//! only known after binding (see StateReturnType / StateInputType).
struct StateLayoutTypeInfo {
	const LogicalType &return_type;
	const vector<LogicalType> &argument_types;
};

//! Resolves a type source marker (StateReturnType or StateInputType<INDEX>) to a LogicalType.
template <class SOURCE>
LogicalType ResolveStateSourceType(const StateLayoutTypeInfo &info) {
	if constexpr (IsStateInputType<SOURCE>::value) {
		D_ASSERT(SOURCE::index < info.argument_types.size());
		return info.argument_types[SOURCE::index];
	} else {
		static_assert(std::is_same<SOURCE, StateReturnType>::value,
		              "the type source must be StateReturnType or StateInputType<INDEX>");
		return info.return_type;
	}
}

//! Phantom marker type for use inside OptionalStateType.
//! Signals that the field stores a binary sort key (string_t) that must be decoded/encoded
//! via CreateSortKeyHelpers when exporting/importing aggregate state.
//! SOURCE describes where the decoded logical type comes from; ORDER is the ordering used when creating the sort key.
template <class SOURCE, OrderType ORDER = OrderType::ASCENDING>
struct StateSortKey {
	using SOURCE_TYPE = SOURCE;
	static constexpr OrderType order_type = ORDER;
};

//! Detection trait: true when T is StateSortKey<SOURCE, ORDER> for some SOURCE/ORDER.
template <class T>
struct IsStateSortKeyType : std::false_type {};
template <class S, OrderType O>
struct IsStateSortKeyType<StateSortKey<S, O>> : std::true_type {};

//! Phantom marker type for fields that are physically stored as T, while their exported logical type comes from
//! the bound aggregate function as described by SOURCE - e.g. exporting a string_t as VARCHAR, BLOB or BIT, or
//! an int64_t "by" value as TIMESTAMP.
template <class T, class SOURCE>
struct StateTypedValue {
	using PHYSICAL_TYPE = T;
	using SOURCE_TYPE = SOURCE;
};

//! Detection trait: true when T is StateTypedValue<V, SOURCE> for some V/SOURCE.
template <class T>
struct IsStateTypedValueType : std::false_type {};
template <class T, class S>
struct IsStateTypedValueType<StateTypedValue<T, S>> : std::true_type {};

//! Shorthand for values physically stored as a string_t.
template <class SOURCE>
using StateString = StateTypedValue<string_t, SOURCE>;

//! Phantom marker type for use as an aggregate STATE's STATE_TYPE.
//! Signals that the state is a LinkedList (see list_segment.hpp) holding the rows of a LIST value.
//! Export reads the linked list into a LIST vector; import appends the LIST value's rows back into a linked list.
//! SOURCE describes where the list's logical type comes from.
//! SOURCE may be a StateSortKey<ELEMENT_SOURCE, ORDER>, signalling that the linked list physically stores binary
//! sort keys (string_t): export decodes each element via CreateSortKeyHelpers, import re-encodes them.
template <class SOURCE>
struct StateListType {
	using SOURCE_TYPE = SOURCE;
};

//! Detection trait: true when T is StateListType<SOURCE> for some SOURCE.
template <class T>
struct IsStateListType : std::false_type {};
template <class S>
struct IsStateListType<StateListType<S>> : std::true_type {};

//! Detection trait: true when STATE is itself a C++ primitive type mappable to a LogicalType via PrimitiveToLogicalType
template <class T>
struct HasPrimitiveLogicalType : std::false_type {};

template <>
struct HasPrimitiveLogicalType<bool> : std::true_type {};
template <>
struct HasPrimitiveLogicalType<int8_t> : std::true_type {};
template <>
struct HasPrimitiveLogicalType<int16_t> : std::true_type {};
template <>
struct HasPrimitiveLogicalType<int32_t> : std::true_type {};
template <>
struct HasPrimitiveLogicalType<int64_t> : std::true_type {};
template <>
struct HasPrimitiveLogicalType<uint8_t> : std::true_type {};
template <>
struct HasPrimitiveLogicalType<uint16_t> : std::true_type {};
template <>
struct HasPrimitiveLogicalType<uint32_t> : std::true_type {};
template <>
struct HasPrimitiveLogicalType<uint64_t> : std::true_type {};
template <>
struct HasPrimitiveLogicalType<hugeint_t> : std::true_type {};
template <>
struct HasPrimitiveLogicalType<uhugeint_t> : std::true_type {};
template <>
struct HasPrimitiveLogicalType<float> : std::true_type {};
template <>
struct HasPrimitiveLogicalType<double> : std::true_type {};
template <>
struct HasPrimitiveLogicalType<date_t> : std::true_type {};
template <>
struct HasPrimitiveLogicalType<dtime_t> : std::true_type {};
template <>
struct HasPrimitiveLogicalType<dtime_tz_t> : std::true_type {};
template <>
struct HasPrimitiveLogicalType<dtime_ns_t> : std::true_type {};
template <>
struct HasPrimitiveLogicalType<timestamp_t> : std::true_type {};
template <>
struct HasPrimitiveLogicalType<timestamp_sec_t> : std::true_type {};
template <>
struct HasPrimitiveLogicalType<timestamp_ms_t> : std::true_type {};
template <>
struct HasPrimitiveLogicalType<timestamp_ns_t> : std::true_type {};
template <>
struct HasPrimitiveLogicalType<timestamp_tz_t> : std::true_type {};
template <>
struct HasPrimitiveLogicalType<timestamp_tz_ns_t> : std::true_type {};
template <>
struct HasPrimitiveLogicalType<interval_t> : std::true_type {};

//! Maps a single C++ field type to a LogicalType.
//! info holds the runtime types of the bound function - used to resolve fields whose logical type cannot be
//! expressed statically (sort keys and StateTypedValue fields).
//! OptionalStateType<T> → the type of T (the optional encoding is captured in AggregateStateField::kind)
//! StateSortKey<SOURCE, ORDER> / StateTypedValue<T, SOURCE> → the resolved SOURCE type
//! T with STATE_TYPE → nested struct type   otherwise → PrimitiveToLogicalType<T>()
template <class T>
LogicalType FieldToLogicalType(const StateLayoutTypeInfo &info) {
	if constexpr (IsOptionalStateType<T>::value) {
		return FieldToLogicalType<typename T::value_type>(info);
	} else if constexpr (IsStateListType<T>::value) {
		using SRC = typename T::SOURCE_TYPE;
		if constexpr (IsStateTypeSource<SRC>::value) {
			return ResolveStateSourceType<SRC>(info);
		} else {
			// the element is described by a nested field descriptor (e.g. a sort key)
			return LogicalType::LIST(FieldToLogicalType<SRC>(info));
		}
	} else if constexpr (IsStateSortKeyType<T>::value || IsStateTypedValueType<T>::value) {
		return ResolveStateSourceType<typename T::SOURCE_TYPE>(info);
	} else if constexpr (HasStructStateType<T>::value) {
		return T::STATE_TYPE::GetLogicalType(T::STATE_NAMES, info);
	} else {
		return PrimitiveToLogicalType<T>();
	}
}

// Forward-declared so StructStateType::AppendChildren can call it before the full definition below.
template <class T>
AggregateStateField BuildStateField();

//! Describes a struct-typed aggregate state layout. Intended for use as a nested type inside an aggregate STATE struct:
//!   static constexpr const char *STATE_NAMES[] = {"field_a", "field_b"};
//!   using STATE_TYPE = StructStateType<uint64_t, double>;
//! UnaryAggregate/BinaryAggregate/NullaryAggregate detect STATE_TYPE and wire up SetStructStateExport automatically.
//! Fields that themselves have STATE_TYPE are recursively expanded into nested struct types.
//! OptionalStateType<T> fields are exported as nullable T (T value at base+0, bool is_set at base+sizeof(T)).
//! Names are passed at call time (STATE::STATE_NAMES) rather than as template arguments.
template <typename... Ts>
struct StructStateType {
	static LogicalType GetLogicalType(const char *const *names, const StateLayoutTypeInfo &info) {
		child_list_t<LogicalType> children;
		idx_t i = 0;
		(children.emplace_back(names[i++], FieldToLogicalType<Ts>(info)), ...);
		return LogicalType::STRUCT(std::move(children));
	}

	//! Appends one child field for type T into field.children, advancing offset by the field's physical size.
	template <class T>
	static void AppendChildField(AggregateStateField &field, idx_t &offset) {
		auto child = BuildStateField<T>();
		offset = AlignValue(offset, child.GetAlignment());
		child.ShiftBase(offset);
		offset += child.field_size;
		field.children.push_back(std::move(child));
	}

	//! Populate field.children for all member types, computing offsets from sizes.
	static void AppendChildren(AggregateStateField &field, idx_t &offset) {
		(AppendChildField<Ts>(field, offset), ...);
	}
};

//! Detection trait: true when T is StructStateType<Us...> for some Us.
template <class T>
struct IsStructStateType : std::false_type {};
template <class... Ts>
struct IsStructStateType<StructStateType<Ts...>> : std::true_type {};

//! The C++ type of the single value a state layout holds: optionals and single-field structs are unwrapped, and a
//! StateTypedValue yields its physical type. void when the layout holds no single value (several fields, sort keys,
//! lists).
template <class T, class = void>
struct StateLayoutValue {
	using type = T;
};
template <class T>
struct StateLayoutValue<T, std::enable_if_t<HasStructStateType<T>::value>> {
	using type = typename StateLayoutValue<typename T::STATE_TYPE>::type;
};
template <class T>
struct StateLayoutValue<OptionalStateType<T>> {
	using type = typename StateLayoutValue<T>::type;
};
template <class T>
struct StateLayoutValue<StructStateType<T>> {
	using type = typename StateLayoutValue<T>::type;
};
template <class... Ts>
struct StateLayoutValue<StructStateType<Ts...>, std::enable_if_t<sizeof...(Ts) != 1>> {
	using type = void;
};
template <class T, class SOURCE>
struct StateLayoutValue<StateTypedValue<T, SOURCE>> {
	using type = T;
};
template <class SOURCE, OrderType ORDER>
struct StateLayoutValue<StateSortKey<SOURCE, ORDER>> {
	using type = void;
};
template <class SOURCE>
struct StateLayoutValue<StateListType<SOURCE>> {
	using type = void;
};

//! Detection trait: true when the layout of STATE holds a single scalar value that a plain copy finalizes - strings,
//! pointers, sort keys and lists are excluded, their values need more than a copy of the state bytes.
template <class STATE>
struct HasScalarStateLayoutValue : HasPrimitiveLogicalType<typename StateLayoutValue<STATE>::type> {};

//! Build an AggregateStateField for a compile-time state type T, with field_offset=0.
//! field_size is always set to the physical byte size of T's data (see kind docs for details).
//!
//! Composable rules:
//!   - OptionalStateType<V>  → OPTIONAL_VALUE: is_set at field_offset=V.field_size, wraps BuildStateField<V>()
//!   - StateSortKey<ORDER>   → SORT_KEY: field_size=sizeof(string_t)
//!   - StructStateType<Ts…>  → STRUCT: children built via AppendChildren, field_size=total child data size
//!   - anything else         → PRIMITIVE: field_size=sizeof(T)
template <class T>
AggregateStateField BuildStateField() {
	AggregateStateField field;
	if constexpr (IsOptionalStateType<T>::value) {
		using V = typename T::value_type;
		field.kind = AggregateFieldKind::OPTIONAL_VALUE;
		auto value_child = BuildStateField<V>();
		value_child.field_offset = 0;
		field.field_offset = value_child.field_size; // is_set follows the value data
		field.field_size = value_child.field_size + sizeof(bool);
		field.children.push_back(std::move(value_child));
	} else if constexpr (IsStateSortKeyType<T>::value) {
		field.kind = AggregateFieldKind::SORT_KEY;
		field.sort_key_order = T::order_type;
		field.field_size = sizeof(string_t);
		field.field_alignment = alignof(string_t);
	} else if constexpr (IsStateTypedValueType<T>::value) {
		// stored as a plain value - only the logical type is resolved at bind time
		field.field_size = sizeof(typename T::PHYSICAL_TYPE);
		field.field_alignment = alignof(typename T::PHYSICAL_TYPE);
	} else if constexpr (IsStateListType<T>::value) {
		field.kind = AggregateFieldKind::LIST;
		field.field_size = sizeof(LinkedList);
		field.field_alignment = alignof(LinkedList);
		using SRC = typename T::SOURCE_TYPE;
		if constexpr (IsStateTypeSource<SRC>::value) {
			// the elements are stored directly - the (PRIMITIVE) element field resolves its type from the logical child
			field.children.emplace_back();
		} else {
			// the source is a field descriptor (e.g. a sort key) describing a per-element transform
			field.children.push_back(BuildStateField<SRC>());
		}
	} else if constexpr (IsStructStateType<T>::value) {
		// T is StructStateType<Ts...> — the phantom descriptor type itself
		field.kind = AggregateFieldKind::STRUCT;
		idx_t offset = 0;
		T::AppendChildren(field, offset);
		field.field_size = offset; // total physical size of all members
		for (auto &child : field.children) {
			field.field_alignment = MaxValue<idx_t>(field.field_alignment, child.GetAlignment());
		}
	} else if constexpr (HasStructStateType<T>::value) {
		// T is a concrete C++ struct that declares STATE_TYPE = StructStateType<...>
		field.kind = AggregateFieldKind::STRUCT;
		idx_t offset = 0;
		T::STATE_TYPE::AppendChildren(field, offset);
		field.field_size = sizeof(T);
		field.field_alignment = alignof(T);
	} else {
		// PRIMITIVE
		field.field_size = sizeof(T);
		field.field_alignment = alignof(T);
	}
	return field;
}

} // namespace duckdb
