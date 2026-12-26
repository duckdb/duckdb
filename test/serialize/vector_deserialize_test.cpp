#include "catch.hpp"

#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"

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

static void RoundTripDataChunk(const DataChunk &input, DataChunk &output, bool compressed_serialization = true) {
	Allocator allocator;
	MemoryStream stream(allocator);
	SerializationOptions options;
	options.storage_compatibility = StorageCompatibility::Latest();
	BinarySerializer serializer(stream, options);
	serializer.Begin();
	input.Serialize(serializer, compressed_serialization);
	serializer.End();
	stream.Rewind();

	BinaryDeserializer deserializer(stream);
	deserializer.Begin();
	output.Deserialize(deserializer);
	deserializer.End();
}

TEST_CASE("DataChunk::Deserialize sizes vectors to the actual row count", "[serialization]") {
	vector<LogicalType> types = {
	    LogicalType::BOOLEAN,
	    LogicalType::BIGINT,
	    LogicalType::DOUBLE,
	    LogicalType::HUGEINT,
	    LogicalType::INTERVAL,
	    LogicalType::VARCHAR,
	    LogicalType::STRUCT({{"a", LogicalType::INTEGER}, {"b", LogicalType::VARCHAR}}),
	    LogicalType::LIST(LogicalType::INTEGER),
	    LogicalType::ARRAY(LogicalType::INTEGER, 2),
	};

	for (idx_t row_count : {idx_t(0), idx_t(1), idx_t(5)}) {
		DataChunk input;
		input.Initialize(Allocator::DefaultAllocator(), types, MaxValue<idx_t>(row_count, idx_t(1)));
		for (idx_t r = 0; r < row_count; r++) {
			bool is_null = (r % 2 == 1);
			input.data[0].Append(is_null ? Value(LogicalType::BOOLEAN) : Value::BOOLEAN(r % 3 == 0));
			input.data[1].Append(is_null ? Value(LogicalType::BIGINT) : Value::BIGINT(static_cast<int64_t>(r * 10)));
			input.data[2].Append(is_null ? Value(LogicalType::DOUBLE) : Value::DOUBLE(static_cast<double>(r) + 0.5));
			input.data[3].Append(is_null ? Value(LogicalType::HUGEINT)
			                             : Value::HUGEINT(hugeint_t(static_cast<int64_t>(r))));
			input.data[4].Append(is_null ? Value(LogicalType::INTERVAL)
			                             : Value::INTERVAL(1, 2, static_cast<int64_t>(r)));
			input.data[5].Append(is_null ? Value(LogicalType::VARCHAR) : Value("s" + to_string(r)));
			input.data[6].Append(is_null ? Value(types[6])
			                             : Value::STRUCT(types[6], {Value::INTEGER(static_cast<int32_t>(r)),
			                                                        Value("x" + to_string(r))}));
			input.data[7].Append(
			    is_null ? Value(types[7])
			            : Value::LIST(LogicalType::INTEGER, {Value::INTEGER(static_cast<int32_t>(r)),
			                                                 Value::INTEGER(static_cast<int32_t>(r + 1))}));
			input.data[8].Append(
			    is_null ? Value(types[8])
			            : Value::ARRAY(LogicalType::INTEGER, {Value::INTEGER(static_cast<int32_t>(r)),
			                                                  Value::INTEGER(static_cast<int32_t>(r + 10))}));
		}
		input.CheckCardinality(row_count);

		DataChunk output;
		RoundTripDataChunk(input, output, false);
		output.Verify();

		REQUIRE(output.size() == row_count);
		REQUIRE(output.GetCapacity() == row_count);
		if (row_count == 0) {
			REQUIRE(ListVector::GetListCapacity(output.data[7]) == 0);
		}
		for (idx_t c = 0; c < types.size(); c++) {
			REQUIRE(FlatVector::GetCapacity(output.data[c]) == row_count);
			REQUIRE(FlatVector::Validity(output.data[c]).Capacity() == row_count);
			for (idx_t r = 0; r < row_count; r++) {
				REQUIRE(Value::NotDistinctFrom(output.GetValue(c, r), input.GetValue(c, r)));
			}
		}
	}
}

TEST_CASE("Deserialize VARCHAR V2 avoids auxiliary buffers for inlined-only vectors", "[serialization]") {
	SECTION("Single short string") {
		DataChunk input;
		input.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR}, 1);
		input.data[0].Append(Value("hello"));
		input.CheckCardinality(1);

		DataChunk output;
		RoundTripDataChunk(input, output, false);
		output.Verify();
		REQUIRE(output.GetValue(0, 0) == Value("hello"));
		if (string_t::INLINE_LENGTH >= 5) {
			REQUIRE(!output.data[0].Buffer().GetAuxiliaryData());
		}
	}

	SECTION("Many short strings exceeding stack buffers") {
		constexpr idx_t ROW_COUNT = 100;
		DataChunk input;
		input.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR}, ROW_COUNT);
		for (idx_t i = 0; i < ROW_COUNT; i++) {
			if (i % 7 == 0) {
				input.data[0].Append(Value(LogicalType::VARCHAR));
			} else {
				input.data[0].Append(Value("short_" + to_string(i)));
			}
		}
		input.CheckCardinality(ROW_COUNT);

		DataChunk output;
		RoundTripDataChunk(input, output, false);
		output.Verify();
		REQUIRE(output.size() == ROW_COUNT);
		for (idx_t i = 0; i < ROW_COUNT; i++) {
			REQUIRE(Value::NotDistinctFrom(output.GetValue(0, i), input.GetValue(0, i)));
		}
		if (string_t::INLINE_LENGTH >= 12) {
			REQUIRE(!output.data[0].Buffer().GetAuxiliaryData());
		}
	}

	SECTION("Empty and NULL strings attach no auxiliary buffer") {
		DataChunk input;
		input.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR}, 3);
		input.data[0].Append(Value(""));
		input.data[0].Append(Value(LogicalType::VARCHAR));
		input.data[0].Append(Value(""));
		input.CheckCardinality(3);

		DataChunk output;
		RoundTripDataChunk(input, output, false);
		output.Verify();
		for (idx_t i = 0; i < 3; i++) {
			REQUIRE(Value::NotDistinctFrom(output.GetValue(0, i), input.GetValue(0, i)));
		}
		REQUIRE(!output.data[0].Buffer().GetAuxiliaryData());
	}

	SECTION("Mixed short and non-inlined strings keep auxiliary buffer") {
		DataChunk input;
		input.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR}, 3);
		input.data[0].Append(Value("tiny"));
		input.data[0].Append(Value(string(40, 'a')));
		input.data[0].Append(Value(LogicalType::VARCHAR));
		input.CheckCardinality(3);

		DataChunk output;
		RoundTripDataChunk(input, output, false);
		output.Verify();
		for (idx_t i = 0; i < 3; i++) {
			REQUIRE(Value::NotDistinctFrom(output.GetValue(0, i), input.GetValue(0, i)));
		}
		REQUIRE(output.data[0].Buffer().GetAuxiliaryData());
	}

	SECTION("Exact inline length boundary") {
		string at_boundary(string_t::INLINE_LENGTH, 'a');
		DataChunk inlined_input;
		inlined_input.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR}, 1);
		inlined_input.data[0].Append(Value(at_boundary));
		inlined_input.CheckCardinality(1);

		DataChunk inlined_output;
		RoundTripDataChunk(inlined_input, inlined_output, false);
		inlined_output.Verify();
		REQUIRE(inlined_output.GetValue(0, 0) == Value(at_boundary));
		REQUIRE(!inlined_output.data[0].Buffer().GetAuxiliaryData());

		string past_boundary(string_t::INLINE_LENGTH + 1, 'b');
		DataChunk non_inlined_input;
		non_inlined_input.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR}, 1);
		non_inlined_input.data[0].Append(Value(past_boundary));
		non_inlined_input.CheckCardinality(1);

		DataChunk non_inlined_output;
		RoundTripDataChunk(non_inlined_input, non_inlined_output, false);
		non_inlined_output.Verify();
		REQUIRE(non_inlined_output.GetValue(0, 0) == Value(past_boundary));
		REQUIRE(non_inlined_output.data[0].Buffer().GetAuxiliaryData());
	}
}

TEST_CASE("Deserialize compressed CONSTANT and DICTIONARY vectors sizes buffers tightly", "[serialization]") {
	SECTION("Constant vector allocates capacity 1") {
		DataChunk input;
		input.InitializeEmpty({LogicalType::BIGINT});
		input.data[0].Reference(Value::BIGINT(42), count_t(100));
		input.SetChildCardinality(100);

		DataChunk output;
		RoundTripDataChunk(input, output, true);
		output.Verify();
		REQUIRE(output.size() == 100);
		REQUIRE(output.data[0].GetVectorType() == VectorType::CONSTANT_VECTOR);
		REQUIRE(output.data[0].Buffer().Capacity() == 1);
		REQUIRE(output.GetValue(0, 0) == Value::BIGINT(42));
		REQUIRE(output.GetValue(0, 99) == Value::BIGINT(42));
	}

	SECTION("Malformed constant vector with zero-capacity target does not crash") {
		auto write_const = [](Serializer &s) {
			s.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
			s.WriteProperty(100, "has_validity_mask", false);
			int32_t value = 7;
			s.WriteProperty(102, "data", const_data_ptr_cast(&value), sizeof(int32_t));
		};
		Allocator allocator;
		MemoryStream stream(allocator);
		BinarySerializer serializer(stream);
		serializer.Begin();
		write_const(serializer);
		serializer.End();
		stream.Rewind();

		BinaryDeserializer deserializer(stream);
		deserializer.Begin();
		Vector result(LogicalType::INTEGER, idx_t(0));
		result.Deserialize(deserializer, 0);
		deserializer.End();
		REQUIRE(result.GetVectorType() == VectorType::CONSTANT_VECTOR);
		REQUIRE(result.Buffer().Capacity() == 1);
		REQUIRE(result.size() == 0);
	}

	SECTION("List with constant child preserves list size") {
		DataChunk input;
		input.Initialize(Allocator::DefaultAllocator(),
		                 {LogicalType::LIST(LogicalType::INTEGER), LogicalType::LIST(LogicalType::VARCHAR)}, 2);
		for (idx_t col = 0; col < 2; col++) {
			auto entries = FlatVector::GetDataMutable<list_entry_t>(input.data[col]);
			entries[0] = list_entry_t(0, 2);
			entries[1] = list_entry_t(2, 3);
			auto &child = ListVector::GetChildMutable(input.data[col]);
			child.Reference(col == 0 ? Value::INTEGER(7) : Value("const_str"), count_t(5));
		}
		input.SetChildCardinality(2);

		DataChunk output;
		RoundTripDataChunk(input, output, true);
		output.Verify();
		REQUIRE(output.size() == 2);
		for (idx_t col = 0; col < 2; col++) {
			REQUIRE(ListVector::GetListSize(output.data[col]) == 5);
			auto &child = ListVector::GetChild(output.data[col]);
			REQUIRE(child.GetVectorType() == VectorType::CONSTANT_VECTOR);
			REQUIRE(child.Buffer().Capacity() == 1);
			for (idx_t r = 0; r < 2; r++) {
				REQUIRE(output.GetValue(col, r) == input.GetValue(col, r));
			}
		}
	}

	SECTION("Dictionary vector sizes dictionary child to dict_count") {
		auto write_dictionary = [](Serializer &s) {
			s.WriteProperty(90, "vector_type", VectorType::DICTIONARY_VECTOR);
			vector<sel_t> sel {0, 1, 0, 1};
			s.WriteProperty(91, "sel_vector", const_data_ptr_cast(sel.data()), sel.size() * sizeof(sel_t));
			s.WriteProperty<idx_t>(92, "dict_count", 2);
			s.WriteProperty(100, "has_validity_mask", false);
			vector<int32_t> values {10, 20};
			s.WriteProperty(102, "data", const_data_ptr_cast(values.data()), values.size() * sizeof(int32_t));
		};
		auto result = DeserializeVectorReturn(LogicalType::INTEGER, 4, write_dictionary);
		REQUIRE(result->GetVectorType() == VectorType::DICTIONARY_VECTOR);
		auto &child = DictionaryVector::Child(*result);
		REQUIRE(FlatVector::GetCapacity(child) == 2);
		REQUIRE(result->GetValue(0) == Value::INTEGER(10));
		REQUIRE(result->GetValue(1) == Value::INTEGER(20));
		REQUIRE(result->GetValue(2) == Value::INTEGER(10));
		REQUIRE(result->GetValue(3) == Value::INTEGER(20));
	}
}

TEST_CASE("Vector::Deserialize preserves validity capacity of larger target buffers", "[serialization]") {
	Allocator allocator;
	MemoryStream stream(allocator);
	BinarySerializer serializer(stream);
	serializer.Begin();
	serializer.WriteProperty(90, "vector_type", VectorType::FLAT_VECTOR);
	serializer.WriteProperty(100, "has_validity_mask", true);
	ValidityMask mask(64);
	mask.Initialize();
	mask.SetInvalid(1);
	serializer.WriteProperty(101, "validity", const_data_ptr_cast(mask.GetData()), mask.ValidityMaskSize(64));
	vector<int32_t> values(64, 11);
	serializer.WriteProperty(102, "data", const_data_ptr_cast(values.data()), values.size() * sizeof(int32_t));
	serializer.End();
	stream.Rewind();

	BinaryDeserializer deserializer(stream);
	deserializer.Begin();
	Vector result(LogicalType::INTEGER, idx_t(128));
	result.Deserialize(deserializer, 64);
	deserializer.End();

	REQUIRE(result.size() == 64);
	REQUIRE(FlatVector::GetCapacity(result) == 128);
	REQUIRE(FlatVector::Validity(result).Capacity() == 128);
	REQUIRE(result.GetValue(0) == Value::INTEGER(11));
	REQUIRE(result.GetValue(1).IsNull());

	// Appending past the deserialized count stays within the target buffer's capacity and validity mask.
	result.Append(Value::INTEGER(99));
	REQUIRE(result.size() == 65);
	REQUIRE(result.GetValue(64) == Value::INTEGER(99));
}

} // namespace duckdb
