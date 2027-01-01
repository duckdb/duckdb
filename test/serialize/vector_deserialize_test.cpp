#include "catch.hpp"

#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"

namespace duckdb {

//! Deserializes a vector of the given type from data written by write, and returns it
template <class FUNC>
static unique_ptr<Vector> DeserializeVectorReturn(const LogicalType &type, idx_t count, FUNC write) {
	Allocator allocator;
	MemoryStream stream(allocator);
	BinarySerializer serializer(stream);
	serializer.Begin();
	write(serializer);
	serializer.End();
	stream.Rewind();

	BinaryDeserializer deserializer(stream);
	deserializer.Begin();
	auto result = make_uniq<Vector>(type, MaxValue<idx_t>(count, STANDARD_VECTOR_SIZE));
	result->Deserialize(deserializer, count);
	deserializer.End();
	return result;
}

//! Deserializes a vector of the given type from data written by write
template <class FUNC>
static void DeserializeVector(const LogicalType &type, idx_t count, FUNC write) {
	DeserializeVectorReturn(type, count, write);
}

static void WriteFlatHeader(Serializer &serializer, VectorType vector_type = VectorType::FLAT_VECTOR) {
	serializer.WriteProperty(90, "vector_type", vector_type);
	serializer.WriteProperty(100, "has_validity_mask", false);
}

static void WriteIntegerChild(Serializer &serializer, field_id_t field_id, idx_t count) {
	serializer.WriteObject(field_id, "child", [&](Serializer &obj) {
		WriteFlatHeader(obj);
		vector<int32_t> data(count, 42);
		obj.WriteProperty(102, "data", const_data_ptr_cast(data.data()), count * sizeof(int32_t));
	});
}

static void WriteListVector(Serializer &serializer, idx_t list_size, const vector<list_entry_t> &entries) {
	WriteFlatHeader(serializer);
	serializer.WriteProperty<uint64_t>(104, "list_size", list_size);
	serializer.WriteList(105, "entries", entries.size(), [&](Serializer::List &list, idx_t i) {
		list.WriteObject([&](Serializer &obj) {
			obj.WriteProperty<uint64_t>(100, "offset", entries[i].offset);
			obj.WriteProperty<uint64_t>(101, "length", entries[i].length);
		});
	});
	WriteIntegerChild(serializer, 106, list_size);
}

TEST_CASE("Deserialize LIST vectors with out-of-range entries", "[serialization]") {
	auto type = LogicalType::LIST(LogicalType::INTEGER);
	REQUIRE_NOTHROW(DeserializeVector(type, 2, [&](Serializer &s) { WriteListVector(s, 3, {{0, 1}, {1, 2}}); }));
	REQUIRE_THROWS_WITH(DeserializeVector(type, 1,
	                                      [&](Serializer &s) {
		                                      WriteListVector(s, 3, {{2, 2}});
	                                      }),
	                    Catch::Contains("list entry is out of range"));
	REQUIRE_THROWS_WITH(DeserializeVector(type, 1,
	                                      [&](Serializer &s) {
		                                      WriteListVector(s, 3, {{5, 0}});
	                                      }),
	                    Catch::Contains("list entry is out of range"));
	REQUIRE_THROWS_WITH(DeserializeVector(type, 1,
	                                      [&](Serializer &s) {
		                                      WriteListVector(s, 3, {{1, NumericLimits<uint64_t>::Maximum()}});
	                                      }),
	                    Catch::Contains("list entry is out of range"));
	// more entries than rows in the vector
	REQUIRE_THROWS_WITH(DeserializeVector(type, 1,
	                                      [&](Serializer &s) {
		                                      WriteListVector(s, 3, {{0, 1}, {1, 1}});
	                                      }),
	                    Catch::Contains("more entries than the vector size"));
}

TEST_CASE("Deserialize ARRAY vectors with a mismatching array size", "[serialization]") {
	auto type = LogicalType::ARRAY(LogicalType::INTEGER, 2);
	auto write_array = [&](idx_t array_size, idx_t count) {
		return [=](Serializer &s) {
			WriteFlatHeader(s);
			s.WriteProperty<uint64_t>(103, "array_size", array_size);
			WriteIntegerChild(s, 104, array_size * count);
		};
	};
	REQUIRE_NOTHROW(DeserializeVector(type, 3, write_array(2, 3)));
	REQUIRE_THROWS_WITH(DeserializeVector(type, 3, write_array(1, 3)), Catch::Contains("array size"));
	REQUIRE_THROWS_WITH(DeserializeVector(type, 3, write_array(3, 3)), Catch::Contains("array size"));
}

TEST_CASE("Deserialize dictionary vectors with out-of-range selection indices", "[serialization]") {
	auto write_dictionary = [&](sel_t index) {
		return [=](Serializer &s) {
			s.WriteProperty(90, "vector_type", VectorType::DICTIONARY_VECTOR);
			vector<sel_t> sel {0, index};
			s.WriteProperty(91, "sel_vector", const_data_ptr_cast(sel.data()), sel.size() * sizeof(sel_t));
			s.WriteProperty<idx_t>(92, "dict_count", 1);
			s.WriteProperty(100, "has_validity_mask", false);
			int32_t value = 42;
			s.WriteProperty(102, "data", const_data_ptr_cast(&value), sizeof(int32_t));
		};
	};
	REQUIRE_NOTHROW(DeserializeVector(LogicalType::INTEGER, 2, write_dictionary(0)));
	REQUIRE_THROWS_WITH(DeserializeVector(LogicalType::INTEGER, 2, write_dictionary(1000)),
	                    Catch::Contains("Failed to deserialize dictionary vector: selection index"));
}

TEST_CASE("Deserialize VARCHAR vectors with string lengths exceeding the string data", "[serialization]") {
	auto write_strings = [&](uint32_t second_length) {
		return [=](Serializer &s) {
			WriteFlatHeader(s);
			s.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(4));
			vector<uint32_t> lengths {2, second_length};
			s.WriteProperty(108, "length_data", const_data_ptr_cast(lengths.data()), lengths.size() * sizeof(uint32_t));
			s.WriteProperty(109, "byte_data", const_data_ptr_cast("abcd"), 4);
		};
	};
	REQUIRE_NOTHROW(DeserializeVector(LogicalType::VARCHAR, 2, write_strings(2)));
	REQUIRE_THROWS_WITH(DeserializeVector(LogicalType::VARCHAR, 2, write_strings(3)),
	                    Catch::Contains("string lengths exceed the serialized string data"));
	REQUIRE_THROWS_WITH(DeserializeVector(LogicalType::VARCHAR, 2, write_strings(1000000)),
	                    Catch::Contains("string lengths exceed the serialized string data"));
}

TEST_CASE("Deserialize shredded VARIANT vectors with a mismatched unshredded layout", "[serialization]") {
	auto write_shredded = [&](const LogicalType &child0_type, const LogicalType &child1_type) {
		return [=](Serializer &s) {
			auto shredded_type = LogicalType::STRUCT({{"unshredded", child0_type}, {"shredded", child1_type}});
			s.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
			s.WriteProperty(91, "shredded_type", shredded_type);
			// matches the declared child count, so this doesn't trip the (unrelated) child-count check
			s.WriteObject(92, "shredded_data", [&](Serializer &obj) {
				WriteFlatHeader(obj);
				obj.WriteList(103, "children", 2, [&](Serializer::List &list, idx_t i) {
					list.WriteObject([&](Serializer &child_obj) {
						WriteFlatHeader(child_obj);
						int32_t value = 42;
						child_obj.WriteProperty(102, "data", const_data_ptr_cast(&value), sizeof(int32_t));
					});
				});
			});
		};
	};
	// a shredded_type whose first child isn't the canonical VARIANT struct layout is rejected
	REQUIRE_THROWS_WITH(
	    DeserializeVector(LogicalType::VARIANT(), 1, write_shredded(LogicalType::INTEGER, LogicalType::INTEGER)),
	    Catch::Contains("first child must be the canonical VARIANT struct"));
}

TEST_CASE("Deserialize STRUCT vectors with too many children", "[serialization]") {
	auto type = LogicalType::STRUCT({{"a", LogicalType::INTEGER}});
	auto write_struct = [&](idx_t child_count) {
		return [=](Serializer &s) {
			WriteFlatHeader(s);
			s.WriteList(103, "children", child_count, [&](Serializer::List &list, idx_t i) {
				list.WriteObject([&](Serializer &obj) {
					WriteFlatHeader(obj);
					int32_t value = 42;
					obj.WriteProperty(102, "data", const_data_ptr_cast(&value), sizeof(int32_t));
				});
			});
		};
	};
	REQUIRE_NOTHROW(DeserializeVector(type, 1, write_struct(1)));
	REQUIRE_THROWS_WITH(DeserializeVector(type, 1, write_struct(2)),
	                    Catch::Contains("more entries than the vector size"));
	REQUIRE_THROWS_WITH(DeserializeVector(type, 1, write_struct(0)),
	                    Catch::Contains("Failed to deserialize vector: expected 1 entries but got 0"));
}

TEST_CASE("GetValue on a UNION vector with an out-of-range stored tag", "[serialization]") {
	auto type = LogicalType::UNION({{"a", LogicalType::INTEGER}, {"b", LogicalType::INTEGER}});
	auto write_union = [&](uint8_t tag) {
		return [=](Serializer &s) {
			WriteFlatHeader(s);
			s.WriteList(103, "children", 3, [&](Serializer::List &list, idx_t i) {
				list.WriteObject([&](Serializer &obj) {
					WriteFlatHeader(obj);
					if (i == 0) {
						obj.WriteProperty(102, "data", const_data_ptr_cast(&tag), sizeof(uint8_t));
					} else {
						int32_t value = 42;
						obj.WriteProperty(102, "data", const_data_ptr_cast(&value), sizeof(int32_t));
					}
				});
			});
		};
	};
	// a valid tag (0 or 1, since there are 2 members) materializes without issue
	auto valid = DeserializeVectorReturn(type, 1, write_union(0));
	REQUIRE_NOTHROW(valid->GetValue(0));
	// a stored tag beyond the member count must be rejected, not index past the children array
	auto invalid = DeserializeVectorReturn(type, 1, write_union(5));
	REQUIRE_THROWS_WITH(invalid->GetValue(0), Catch::Contains("Union tag (5) is out of bounds"));
}

static void CheckVectorRoundTrip(Vector &source, bool compressed_serialization = true) {
	auto count = source.size();
	vector<Value> expected;
	expected.reserve(count);
	for (idx_t i = 0; i < count; i++) {
		expected.push_back(source.GetValue(i));
	}

	Allocator allocator;
	MemoryStream stream(allocator);
	BinarySerializer serializer(stream);
	serializer.Begin();
	source.Serialize(serializer, compressed_serialization);
	serializer.End();
	stream.Rewind();

	BinaryDeserializer deserializer(stream);
	deserializer.Begin();
	Vector result(source.GetType(), MaxValue<idx_t>(count, STANDARD_VECTOR_SIZE));
	result.Deserialize(deserializer, count);
	deserializer.End();

	for (idx_t i = 0; i < count; i++) {
		auto actual = result.GetValue(i);
		if (expected[i].IsNull()) {
			REQUIRE(actual.IsNull());
		} else {
			REQUIRE(!actual.IsNull());
			REQUIRE(actual == expected[i]);
		}
	}
}

static void CheckSerializedBytesEqual(Vector &a, Vector &b, bool compressed_serialization = true) {
	Allocator allocator;
	MemoryStream stream_a(allocator);
	MemoryStream stream_b(allocator);
	{
		BinarySerializer s(stream_a);
		s.Begin();
		a.Serialize(s, compressed_serialization);
		s.End();
	}
	{
		BinarySerializer s(stream_b);
		s.Begin();
		b.Serialize(s, compressed_serialization);
		s.End();
	}
	REQUIRE(stream_a.GetPosition() == stream_b.GetPosition());
	if (stream_a.GetPosition() > 0) {
		REQUIRE(memcmp(stream_a.GetData(), stream_b.GetData(), stream_a.GetPosition()) == 0);
	}
}

TEST_CASE("Vector::Serialize round-trip for constant-size, VARCHAR, and LIST vectors", "[serialization]") {
	SECTION("Constant-size flat, sliced, constant, and dictionary vectors") {
		for (idx_t count : {idx_t(0), idx_t(1), idx_t(10), idx_t(64), idx_t(100), idx_t(STANDARD_VECTOR_SIZE),
		                    idx_t(STANDARD_VECTOR_SIZE + 70)}) {
			Vector no_nulls(LogicalType::BIGINT, MaxValue<idx_t>(count, STANDARD_VECTOR_SIZE));
			FlatVector::SetSize(no_nulls, count);
			for (idx_t i = 0; i < count; i++) {
				no_nulls.SetValue(i, Value::BIGINT(static_cast<int64_t>(i) * 3 - 50));
			}
			CheckVectorRoundTrip(no_nulls);

			Vector with_nulls(LogicalType::BIGINT, MaxValue<idx_t>(count, STANDARD_VECTOR_SIZE));
			FlatVector::SetSize(with_nulls, count);
			for (idx_t i = 0; i < count; i++) {
				with_nulls.SetValue(i,
				                    (i % 5 == 0) ? Value(LogicalType::BIGINT) : Value::BIGINT(static_cast<int64_t>(i)));
			}
			CheckVectorRoundTrip(with_nulls);
		}

		// Trailing validity bits past count must be normalized identically to a fresh flat vector
		// Cover single-word, multi-word, > STANDARD_VECTOR_SIZE, and non-zero offset slices
		for (idx_t slice_count : {idx_t(3), idx_t(67), idx_t(STANDARD_VECTOR_SIZE + 3)}) {
			const idx_t slice_offset = 5;
			const idx_t full_count = slice_offset + slice_count + 10;
			Vector full(LogicalType::INTEGER, MaxValue<idx_t>(full_count, STANDARD_VECTOR_SIZE));
			FlatVector::SetSize(full, full_count);
			for (idx_t i = 0; i < full_count; i++) {
				bool is_null = (i == 1 || i == 65 || i >= slice_count + 2);
				full.SetValue(i, is_null ? Value(LogicalType::INTEGER) : Value::INTEGER(static_cast<int32_t>(i)));
			}
			Vector sliced(full, 0, slice_count);
			Vector fresh(LogicalType::INTEGER, MaxValue<idx_t>(slice_count, STANDARD_VECTOR_SIZE));
			FlatVector::SetSize(fresh, slice_count);
			for (idx_t i = 0; i < slice_count; i++) {
				bool is_null = (i == 1 || i == 65);
				fresh.SetValue(i, is_null ? Value(LogicalType::INTEGER) : Value::INTEGER(static_cast<int32_t>(i)));
			}
			CheckSerializedBytesEqual(sliced, fresh);
			CheckVectorRoundTrip(sliced);

			Vector offset_sliced(full, slice_offset, slice_offset + slice_count);
			CheckVectorRoundTrip(offset_sliced);
		}

		// NULL slots must serialize deterministically regardless of stale underlying buffer bytes
		{
			const idx_t count = 8;
			Vector dirty(LogicalType::BIGINT, MaxValue<idx_t>(count, STANDARD_VECTOR_SIZE));
			Vector clean(LogicalType::BIGINT, MaxValue<idx_t>(count, STANDARD_VECTOR_SIZE));
			FlatVector::SetSize(dirty, count);
			FlatVector::SetSize(clean, count);
			auto dirty_data = FlatVector::GetDataMutable<int64_t>(dirty);
			for (idx_t i = 0; i < count; i++) {
				if (i % 2 == 0) {
					dirty_data[i] = static_cast<int64_t>(0x123456789ABCDEF0ULL);
					FlatVector::SetNull(dirty, i, true);
					clean.SetValue(i, Value(LogicalType::BIGINT));
				} else {
					dirty.SetValue(i, Value::BIGINT(static_cast<int64_t>(i)));
					clean.SetValue(i, Value::BIGINT(static_cast<int64_t>(i)));
				}
			}
			CheckSerializedBytesEqual(dirty, clean);
			CheckVectorRoundTrip(dirty);
		}

		// Constant-size types with NULLs across single-row and multi-word batches
		auto check_nullable_type = [](const LogicalType &type, Value (*make_val)(idx_t)) {
			for (idx_t count : {idx_t(1), idx_t(70)}) {
				Vector v(type, MaxValue<idx_t>(count, STANDARD_VECTOR_SIZE));
				FlatVector::SetSize(v, count);
				for (idx_t i = 0; i < count; i++) {
					v.SetValue(i, (i % 3 == 0) ? Value(type) : make_val(i));
				}
				CheckVectorRoundTrip(v);

				// Single valid row on a vector that has an initialized validity mask
				if (count == 1) {
					Vector valid_with_mask(type, MaxValue<idx_t>(1, STANDARD_VECTOR_SIZE));
					FlatVector::SetSize(valid_with_mask, 1);
					FlatVector::ValidityMutable(valid_with_mask).Initialize();
					valid_with_mask.SetValue(0, make_val(0));
					CheckVectorRoundTrip(valid_with_mask);
				}
			}
		};
		check_nullable_type(LogicalType::BOOLEAN, [](idx_t i) { return Value::BOOLEAN((i % 2) == 0); });
		check_nullable_type(LogicalType::FLOAT, [](idx_t i) { return Value::FLOAT(static_cast<float>(i) + 0.5f); });
		check_nullable_type(LogicalType::DOUBLE, [](idx_t i) { return Value::DOUBLE(static_cast<double>(i) * 1.25); });
		check_nullable_type(LogicalType::HUGEINT,
		                    [](idx_t i) { return Value::HUGEINT(hugeint_t(static_cast<int64_t>(i) - 10)); });
		check_nullable_type(LogicalType::UHUGEINT, [](idx_t i) { return Value::UHUGEINT(uhugeint_t(i + 1)); });
		check_nullable_type(LogicalType::INTERVAL, [](idx_t i) {
			return Value::INTERVAL(static_cast<int32_t>(i), static_cast<int32_t>(i + 1), static_cast<int64_t>(i * 10));
		});

		// Constant vector (compressed and uncompressed, valid and null)
		Vector const_valid(LogicalType::INTERVAL);
		const_valid.Reference(Value::INTERVAL(1, 2, 3), count_t(5));
		CheckVectorRoundTrip(const_valid, true);
		CheckVectorRoundTrip(const_valid, false);

		Vector const_null(LogicalType::DOUBLE);
		const_null.Reference(Value(LogicalType::DOUBLE), count_t(3));
		CheckVectorRoundTrip(const_null, true);
		CheckVectorRoundTrip(const_null, false);

		// Dictionary vectors (size 1, small, and multi-word > 64 rows, with and without NULLs)
		Vector dict_base(LogicalType::HUGEINT, 4);
		FlatVector::SetSize(dict_base, 4);
		for (idx_t i = 0; i < 4; i++) {
			dict_base.SetValue(i, Value::HUGEINT(hugeint_t(static_cast<int64_t>(i + 10))));
		}
		SelectionVector sel1(1);
		sel1.set_index(0, 2);
		Vector dict1(LogicalType::HUGEINT);
		dict1.Slice(dict_base, sel1, 1);
		CheckVectorRoundTrip(dict1, false);

		SelectionVector sel4(4);
		sel4.set_index(0, 3);
		sel4.set_index(1, 1);
		sel4.set_index(2, 0);
		sel4.set_index(3, 2);
		Vector dict4(LogicalType::HUGEINT);
		dict4.Slice(dict_base, sel4, 4);
		CheckVectorRoundTrip(dict4, false);

		Vector nullable_dict_base(LogicalType::HUGEINT, 4);
		FlatVector::SetSize(nullable_dict_base, 4);
		nullable_dict_base.SetValue(0, Value(LogicalType::HUGEINT));
		nullable_dict_base.SetValue(1, Value::HUGEINT(hugeint_t(11)));
		nullable_dict_base.SetValue(2, Value(LogicalType::HUGEINT));
		nullable_dict_base.SetValue(3, Value::HUGEINT(hugeint_t(33)));
		const idx_t multi_word_count = 70;
		SelectionVector sel_multi(multi_word_count);
		for (idx_t i = 0; i < multi_word_count; i++) {
			sel_multi.set_index(i, i % 4);
		}
		Vector dict_nullable(LogicalType::HUGEINT);
		dict_nullable.Slice(nullable_dict_base, sel_multi, multi_word_count);
		CheckVectorRoundTrip(dict_nullable, false);
	}

	SECTION("VARCHAR vectors with empty, single-row, multi-row, dictionary, and nulls") {
		for (idx_t count :
		     {idx_t(0), idx_t(1), idx_t(10), idx_t(STANDARD_VECTOR_SIZE), idx_t(STANDARD_VECTOR_SIZE + 50)}) {
			Vector v(LogicalType::VARCHAR, MaxValue<idx_t>(count, STANDARD_VECTOR_SIZE));
			FlatVector::SetSize(v, count);
			for (idx_t i = 0; i < count; i++) {
				if (i % 7 == 1) {
					v.SetValue(i, Value(LogicalType::VARCHAR));
				} else if (i % 7 == 2) {
					v.SetValue(i, Value(""));
				} else if (i % 500 == 3) {
					v.SetValue(i, Value(string(5000, static_cast<char>('a' + (i % 26)))));
				} else {
					v.SetValue(i, Value("row_" + to_string(i)));
				}
			}
			CheckVectorRoundTrip(v);
		}

		// Multi-row non-null flat VARCHAR and all-empty multi-row VARCHAR
		Vector non_null_short(LogicalType::VARCHAR, 16);
		FlatVector::SetSize(non_null_short, 16);
		for (idx_t i = 0; i < 16; i++) {
			non_null_short.SetValue(i, Value("short_" + to_string(i)));
		}
		CheckVectorRoundTrip(non_null_short);

		Vector all_empty(LogicalType::VARCHAR, 8);
		FlatVector::SetSize(all_empty, 8);
		for (idx_t i = 0; i < 8; i++) {
			all_empty.SetValue(i, Value(""));
		}
		CheckVectorRoundTrip(all_empty);

		// Single-row NULL and single-row empty string
		Vector single_null(LogicalType::VARCHAR, 1);
		FlatVector::SetSize(single_null, 1);
		single_null.SetValue(0, Value(LogicalType::VARCHAR));
		CheckVectorRoundTrip(single_null);

		Vector single_empty(LogicalType::VARCHAR, 1);
		FlatVector::SetSize(single_empty, 1);
		single_empty.SetValue(0, Value(""));
		CheckVectorRoundTrip(single_empty);

		// Constant VARCHAR (compressed and uncompressed, valid and null)
		Vector const_str(LogicalType::VARCHAR);
		const_str.Reference(Value("constant_value"), count_t(4));
		CheckVectorRoundTrip(const_str, true);
		CheckVectorRoundTrip(const_str, false);

		Vector const_null_str(LogicalType::VARCHAR);
		const_null_str.Reference(Value(LogicalType::VARCHAR), count_t(4));
		CheckVectorRoundTrip(const_null_str, true);
		CheckVectorRoundTrip(const_null_str, false);

		// Dictionary VARCHAR with NULLs, empty strings, and > 64 rows
		Vector str_dict_base(LogicalType::VARCHAR, 4);
		FlatVector::SetSize(str_dict_base, 4);
		str_dict_base.SetValue(0, Value("alpha"));
		str_dict_base.SetValue(1, Value(LogicalType::VARCHAR));
		str_dict_base.SetValue(2, Value(""));
		str_dict_base.SetValue(3, Value("longer_string_value"));
		const idx_t dict_count = 70;
		SelectionVector str_sel(dict_count);
		for (idx_t i = 0; i < dict_count; i++) {
			str_sel.set_index(i, (i * 3 + 1) % 4);
		}
		Vector str_dict(LogicalType::VARCHAR);
		str_dict.Slice(str_dict_base, str_sel, dict_count);
		CheckVectorRoundTrip(str_dict, false);

		// A string left behind a NULL row must not reach the serialized bytes, and the no-NULL fast loop must write
		// the same bytes as the per-row loop of a selection
		{
			const idx_t count = 70;
			const auto capacity = MaxValue<idx_t>(count, STANDARD_VECTOR_SIZE);
			Vector fresh(LogicalType::VARCHAR, capacity);
			Vector stale(LogicalType::VARCHAR, capacity);
			Vector no_nulls(LogicalType::VARCHAR, capacity);
			FlatVector::SetSize(fresh, count);
			FlatVector::SetSize(stale, count);
			FlatVector::SetSize(no_nulls, count);
			SelectionVector identity(count);
			for (idx_t i = 0; i < count; i++) {
				auto val = i % 5 == 1 ? Value(LogicalType::VARCHAR) : Value("row_" + to_string(i));
				fresh.SetValue(i, val);
				stale.SetValue(i, Value("a stale string"));
				stale.SetValue(i, val);
				no_nulls.SetValue(i, Value("row_" + to_string(i)));
				identity.set_index(i, i);
			}
			CheckSerializedBytesEqual(stale, fresh);
			Vector selected(LogicalType::VARCHAR);
			selected.Slice(no_nulls, identity, count);
			CheckSerializedBytesEqual(selected, no_nulls, false);
		}
	}

	SECTION("LIST vectors with and without nulls") {
		auto list_type = LogicalType::LIST(LogicalType::INTEGER);
		Vector lists(list_type, 4);
		FlatVector::SetSize(lists, 4);
		lists.SetValue(0, Value::LIST(LogicalType::INTEGER, {Value::INTEGER(1), Value::INTEGER(2)}));
		lists.SetValue(1, Value(list_type));
		lists.SetValue(2, Value::LIST(LogicalType::INTEGER, {}));
		lists.SetValue(3, Value::LIST(LogicalType::INTEGER, {Value::INTEGER(42)}));
		CheckVectorRoundTrip(lists);
	}
}

} // namespace duckdb
