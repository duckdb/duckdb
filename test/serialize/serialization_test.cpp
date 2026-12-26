#include "catch.hpp"
#include "test_helpers.hpp"

#include "duckdb.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/buffered_file_reader.hpp"
#include "duckdb/common/serializer/buffered_file_writer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/storage/data_pointer.hpp"
#include "duckdb/storage/storage_info.hpp"
#include "duckdb/parser/constraints/unique_constraint.hpp"

namespace duckdb {

struct Bar {
	uint32_t b;
	void Serialize(Serializer &serializer) const {
		serializer.WriteProperty<uint32_t>(1, "b", b);
	}

	static unique_ptr<Bar> Deserialize(Deserializer &deserializer) {
		auto result = make_uniq<Bar>();
		deserializer.ReadProperty<uint32_t>(1, "b", result->b);
		return result;
	}
};

struct Foo {
	int32_t a;
	unique_ptr<Bar> bar;
	int32_t c;

	void Serialize(Serializer &serializer) const {
		serializer.WriteProperty<int32_t>(1, "a", a);
		serializer.WritePropertyWithDefault<unique_ptr<Bar>>(2, "bar", bar, unique_ptr<Bar>());
		serializer.WriteProperty<int32_t>(3, "c", c);
	}

	static unique_ptr<Foo> Deserialize(Deserializer &deserializer) {
		auto result = make_uniq<Foo>();
		deserializer.ReadProperty<int32_t>(1, "a", result->a);
		deserializer.ReadPropertyWithExplicitDefault<unique_ptr<Bar>>(2, "bar", result->bar, unique_ptr<Bar>());
		deserializer.ReadProperty<int32_t>(3, "c", result->c);
		return result;
	}
};

TEST_CASE("Test default values", "[serialization]") {
	Foo foo_in;
	foo_in.a = 42;
	foo_in.bar = make_uniq<Bar>();
	foo_in.bar->b = 43;
	foo_in.c = 44;

	Allocator allocator;
	MemoryStream stream(allocator);
	SerializationOptions options;
	options.serialize_default_values = false;
	BinarySerializer::Serialize(foo_in, stream, options);
	auto pos1 = stream.GetPosition();
	stream.Rewind();
	auto foo_out_ptr = BinaryDeserializer::Deserialize<Foo>(stream);
	auto &foo_out = *foo_out_ptr.get();

	REQUIRE(foo_in.a == foo_out.a);
	REQUIRE(foo_in.bar->b == foo_out.bar->b);
	REQUIRE(foo_in.c == foo_out.c);

	// Now try with a default value
	foo_in.bar = nullptr;

	stream.Rewind();

	options.serialize_default_values = false;
	BinarySerializer::Serialize(foo_in, stream, options);
	auto pos2 = stream.GetPosition();
	stream.Rewind();

	foo_out_ptr = BinaryDeserializer::Deserialize<Foo>(stream);
	auto &foo_out2 = *foo_out_ptr.get();

	REQUIRE(foo_in.a == foo_out2.a);
	REQUIRE(foo_out2.bar == nullptr);
	REQUIRE(foo_in.c == foo_out2.c);

	// We should not have written the default value
	REQUIRE(pos1 > pos2);
}

//------------------------------------------------------
// Test deleted properties
//------------------------------------------------------

struct Complex {
	int c1;
	string c2;
	Complex(int c1, string c2) : c1(c1), c2(c2) {
	}
	Complex() : c1(0), c2("") {
	}

	void Serialize(Serializer &serializer) const {
		serializer.WriteProperty<int>(1, "c1", c1);
		serializer.WriteProperty<string>(2, "c2", c2);
	}

	static unique_ptr<Complex> Deserialize(Deserializer &deserializer) {
		auto result = make_uniq<Complex>();
		deserializer.ReadProperty<int>(1, "c1", result->c1);
		deserializer.ReadProperty<string>(2, "c2", result->c2);
		return result;
	}
};

struct FooV1 {
	int p1;
	vector<unique_ptr<Complex>> p2;
	int p3;
	unique_ptr<Complex> p4;

	void Serialize(Serializer &serializer) const {
		serializer.WriteProperty<int>(1, "p1", p1);
		serializer.WritePropertyWithDefault<vector<unique_ptr<Complex>>>(2, "p2", p2);
		serializer.WriteProperty<int>(3, "p3", p3);
		serializer.WriteProperty<unique_ptr<Complex>>(4, "p4", p4);
	}

	static unique_ptr<FooV1> Deserialize(Deserializer &deserializer) {
		auto result = make_uniq<FooV1>();
		deserializer.ReadProperty<int>(1, "p1", result->p1);
		deserializer.ReadPropertyWithDefault<vector<unique_ptr<Complex>>>(2, "p2", result->p2);
		deserializer.ReadProperty<int>(3, "p3", result->p3);
		deserializer.ReadProperty<unique_ptr<Complex>>(4, "p4", result->p4);
		return result;
	}
};

struct FooV2 {
	int p1;
	/*vector<unique_ptr<Complex>> p2;*/ // In v2, this is deleted
	int p3;
	unique_ptr<Complex> p4;
	unique_ptr<Complex> p5; // In v2, this is added

	void Serialize(Serializer &serializer) const {
		serializer.WriteProperty<int>(1, "p1", p1);
		// This field is deleted!
		/* serializer.WriteDeletedProperty<vector<unique_ptr<Complex>>>(2, "p2"); */
		serializer.WriteProperty<int>(3, "p3", p3);
		serializer.WriteProperty<unique_ptr<Complex>>(4, "p4", p4);

		// Because this is a new field, we have to provide a default value
		// to try to preserve backwards compatibility (in best case)
		serializer.WritePropertyWithDefault<unique_ptr<Complex>>(5, "p5", p5);
	}

	static unique_ptr<FooV2> Deserialize(Deserializer &deserializer) {
		auto result = make_uniq<FooV2>();
		deserializer.ReadProperty(1, "p1", result->p1);
		deserializer.ReadDeletedProperty<vector<unique_ptr<Complex>>>(2, "p2");
		deserializer.ReadProperty(3, "p3", result->p3);
		deserializer.ReadProperty(4, "p4", result->p4);
		deserializer.ReadPropertyWithDefault<unique_ptr<Complex>>(5, "p5", result->p5);
		return result;
	}
};

TEST_CASE("Test deleted values", "[serialization]") {
	FooV1 v1_in = {1, {}, 6, make_uniq<Complex>(1, "foo")};
	v1_in.p2.push_back(make_uniq<Complex>(2, "3"));
	v1_in.p2.push_back(make_uniq<Complex>(4, "5"));

	FooV2 v2_in = {1, 3, make_uniq<Complex>(1, "foo"), nullptr};

	Allocator allocator;
	MemoryStream stream(allocator);
	SerializationOptions options;
	options.serialize_default_values = false;
	// First of, sanity check that foov1 <-> foov1 works
	BinarySerializer::Serialize(v1_in, stream, options);
	{
		stream.Rewind();
		auto v1_out_ptr = BinaryDeserializer::Deserialize<FooV1>(stream);
		auto &v1_out = *v1_out_ptr.get();
		REQUIRE(v1_in.p1 == v1_out.p1);
		REQUIRE(v1_in.p2.size() == v1_out.p2.size());
		REQUIRE(v1_in.p2[0]->c1 == v1_out.p2[0]->c1);
		REQUIRE(v1_in.p2[0]->c2 == v1_out.p2[0]->c2);
		REQUIRE(v1_in.p2[1]->c1 == v1_out.p2[1]->c1);
		REQUIRE(v1_in.p2[1]->c2 == v1_out.p2[1]->c2);
		REQUIRE(v1_in.p3 == v1_out.p3);
		REQUIRE(v1_in.p4->c1 == v1_out.p4->c1);
		REQUIRE(v1_in.p4->c2 == v1_out.p4->c2);
	}

	stream.Rewind();

	// Also check that foov2 <-> foov2 works
	options.serialize_default_values = false;
	BinarySerializer::Serialize(v2_in, stream, options);
	{
		stream.Rewind();
		auto v2_out_ptr = BinaryDeserializer::Deserialize<FooV2>(stream);
		auto &v2_out = *v2_out_ptr.get();
		REQUIRE(v2_in.p1 == v2_out.p1);
		REQUIRE(v2_in.p3 == v2_out.p3);
		REQUIRE(v2_in.p4->c1 == v2_out.p4->c1);
		REQUIRE(v2_in.p4->c2 == v2_out.p4->c2);
		REQUIRE(v2_in.p5 == v2_out.p5);
	}

	// Check that foov1 -> foov2 works (backwards compatible)
	stream.Rewind();
	options.serialize_default_values = false;
	BinarySerializer::Serialize(v1_in, stream, options);
	{
		stream.Rewind();
		auto v2_out_ptr = BinaryDeserializer::Deserialize<FooV2>(stream);
		auto &v2_out = *v2_out_ptr.get();
		REQUIRE(v1_in.p1 == v2_out.p1);
		REQUIRE(v1_in.p3 == v2_out.p3);
		REQUIRE(v1_in.p4->c1 == v2_out.p4->c1);
		REQUIRE(v1_in.p4->c2 == v2_out.p4->c2);
		REQUIRE(v2_out.p5 == nullptr);
	}

	// Check that foov2 -> foov1 works (forwards compatible)
	// This should be ok, since the property we deleted was optional (had a default value)
	stream.Rewind();
	options.serialize_default_values = false;
	BinarySerializer::Serialize(v2_in, stream, options);
	{
		stream.Rewind();
		auto v1_out_ptr = BinaryDeserializer::Deserialize<FooV1>(stream);
		auto &v1_out = *v1_out_ptr.get();
		REQUIRE(v2_in.p1 == v1_out.p1);
		REQUIRE(v2_in.p3 == v1_out.p3);
		REQUIRE(v2_in.p4->c1 == v1_out.p4->c1);
		REQUIRE(v2_in.p4->c2 == v1_out.p4->c2);
		REQUIRE(v1_out.p2.empty());
	}

	// If we change the new value in foov2 to something thats not the default, we break forwards compatibility.
	// But thats life. Tough shit.
	stream.Rewind();
	v2_in.p5 = make_uniq<Complex>(2, "foo");
	options.serialize_default_values = false;
	BinarySerializer::Serialize(v2_in, stream, options);
	{
		stream.Rewind();
		REQUIRE_THROWS(BinaryDeserializer::Deserialize<FooV1>(stream));
	}

	// However, the new value should be read correctly!
	stream.Rewind();
	options.serialize_default_values = false;
	BinarySerializer::Serialize(v2_in, stream, options);
	{
		stream.Rewind();
		auto v2_out_ptr = BinaryDeserializer::Deserialize<FooV2>(stream);
		auto &v2_out = *v2_out_ptr.get();
		REQUIRE(v2_in.p1 == v2_out.p1);
		REQUIRE(v2_in.p3 == v2_out.p3);
		REQUIRE(v2_in.p4->c1 == v2_out.p4->c1);
		REQUIRE(v2_in.p4->c2 == v2_out.p4->c2);
		REQUIRE(v2_out.p5->c1 == 2);
		REQUIRE(v2_out.p5->c2 == "foo");
	}
}

static DataPointer DeserializeDataPointer(MemoryStream &stream, const LogicalType &type) {
	BinaryDeserializer deserializer(stream);
	deserializer.Set<const LogicalType &>(type);
	deserializer.Begin();
	auto result = DataPointer::Deserialize(deserializer);
	deserializer.End();
	return result;
}

TEST_CASE("Test DataPointer byte size storage version compatibility", "[serialization]") {
	Allocator allocator;
	MemoryStream stream(allocator);
	auto type = LogicalType::INTEGER;
	DataPointer pointer(BaseStatistics::CreateUnknown(type));
	pointer.tuple_count = 42;
	pointer.block_pointer = BlockPointer(7, 11);
	pointer.compression_type = CompressionType::COMPRESSION_UNCOMPRESSED;
	pointer.byte_size = 1234;

	SerializationOptions options;
	options.storage_compatibility.storage_version = StorageVersion::V2_0_0;
	BinarySerializer::Serialize(pointer, stream, options);
	stream.Rewind();
	auto current = DeserializeDataPointer(stream, type);
	REQUIRE(current.byte_size == pointer.byte_size);

	stream.Rewind();
	options.storage_compatibility.storage_version = StorageVersion::V1_5_0;
	BinarySerializer::Serialize(pointer, stream, options);
	stream.Rewind();
	auto legacy = DeserializeDataPointer(stream, type);
	REQUIRE(!legacy.byte_size);
}

TEST_CASE("Test the empty member name STRUCT marker is only written for v2.1.0 readers", "[serialization]") {
	// readers before v2.1.0 fail on the unknown marker, and read a STRUCT with only empty member names as a TUPLE
	child_list_t<LogicalType> children;
	children.emplace_back(Identifier(string()), LogicalType::INTEGER);
	auto type = LogicalType::STRUCT(children);
	REQUIRE(type.id() == LogicalTypeId::STRUCT);
	for (auto version : {StorageVersion::V1_5_0, StorageVersion::V2_0_0, StorageVersion::V2_1_0}) {
		INFO(GetStorageVersionName(version, false));
		Allocator allocator;
		MemoryStream stream(allocator);
		SerializationOptions options;
		options.storage_compatibility.storage_version = version;
		BinarySerializer::Serialize(type, stream, options);
		stream.Rewind();
		BinaryDeserializer deserializer(stream);
		deserializer.Begin();
		auto copy = LogicalType::Deserialize(deserializer);
		deserializer.End();
		auto expected = version >= StorageVersion::V2_1_0 ? LogicalTypeId::STRUCT : LogicalTypeId::TUPLE;
		REQUIRE(copy.id() == expected);
	}
}

TEST_CASE("Constraint check mode survives serialization", "[serialization][deferred]") {
	for (auto check_mode :
	     {ConstraintCheckMode::DEFAULT, ConstraintCheckMode::IMMEDIATE, ConstraintCheckMode::DEFERRED}) {
		for (auto primary_key : {false, true}) {
			UniqueConstraint constraint(vector<Identifier> {Identifier("i")}, primary_key, check_mode);

			Allocator allocator;
			MemoryStream stream(allocator);
			SerializationOptions options;
			options.storage_compatibility = StorageCompatibility::Latest();
			BinarySerializer::Serialize(constraint, stream, options);
			stream.Rewind();
			auto restored = BinaryDeserializer::Deserialize<Constraint>(stream);
			REQUIRE(restored->Cast<UniqueConstraint>().check_mode == check_mode);
			REQUIRE(restored->ToString() == constraint.ToString());
		}
	}
}

TEST_CASE("Test window expression type survives serialization", "[serialization]") {
	auto parser = Parser::GetBuiltinParser();
	auto expressions = parser.ParseExpressionList(
	    "row_number() OVER (), lag(x, 1) OVER (ORDER BY x), sum(x) OVER (PARTITION BY y), first_value(x) OVER ()");
	for (auto version : {StorageVersion::V1_5_0, StorageVersion::V2_0_0}) {
		for (auto &expr : expressions) {
			INFO(expr->ToString());
			Allocator allocator;
			MemoryStream stream(allocator);
			SerializationOptions options;
			options.storage_compatibility.storage_version = version;
			BinarySerializer::Serialize(*expr, stream, options);
			stream.Rewind();
			auto copy = BinaryDeserializer::Deserialize<ParsedExpression>(stream);
			REQUIRE(copy->GetExpressionType() == expr->GetExpressionType());
		}
	}
}

TEST_CASE("Test KeyValueSecret deserialization validates redact_keys", "[serialization]") {
	for (bool valid : {true, false}) {
		Allocator allocator;
		MemoryStream stream(allocator);
		BinarySerializer serializer(stream);
		serializer.Begin();
		auto map_type = LogicalType::MAP(LogicalType::VARCHAR, LogicalType::ANY);
		serializer.WriteProperty(201, "secret_map", Value::MAP(ListType::GetChildType(map_type), vector<Value>()));
		auto redact_keys = valid ? Value::LIST(LogicalType::VARCHAR, vector<Value>()) : Value::INTEGER(42);
		serializer.WriteProperty(202, "redact_keys", redact_keys);
		serializer.End();
		stream.Rewind();

		BinaryDeserializer deserializer(stream);
		deserializer.Begin();
		BaseSecret base({"s3://"}, Identifier("s3"), Identifier("config"), Identifier("name"));
		if (valid) {
			REQUIRE_NOTHROW(KeyValueSecret::Deserialize<KeyValueSecret>(deserializer, base));
		} else {
			REQUIRE_THROWS_WITH(KeyValueSecret::Deserialize<KeyValueSecret>(deserializer, base),
			                    Catch::Contains("Secret redact_keys must be a non-NULL list"));
		}
	}
}

TEST_CASE("Test refresh metadata redaction with legacy redaction lists", "[serialization][secrets]") {
	DuckDB db(nullptr);
	KeyValueSecret secret({"s3://"}, "s3", "config", "legacy_refresh");
	secret.redact_keys = {"secret", "session_token"};
	secret.secret_map["key_id"] = "visible-key";
	auto refresh_info = Value::STRUCT({{"secret", "dummy-secret"}, {"session_token", "dummy-session-token"}});
	secret.secret_map["REFRESH_INFO"] = refresh_info;

	auto check_redaction = [&](const KeyValueSecret &value) {
		auto redacted = value.ToString();
		REQUIRE(StringUtil::Contains(redacted, "REFRESH_INFO=redacted"));
		REQUIRE(StringUtil::Contains(redacted, "key_id=visible-key"));
		REQUIRE_FALSE(StringUtil::Contains(redacted, "dummy-secret"));
		REQUIRE_FALSE(StringUtil::Contains(redacted, "dummy-session-token"));
		auto unredacted = value.ToString(SecretDisplayType::UNREDACTED);
		REQUIRE(StringUtil::Contains(unredacted, refresh_info.ToString()));
		REQUIRE(Value::NotDistinctFrom(value.TryGetValue("refresh_info"), refresh_info));
	};
	check_redaction(secret);

	Allocator allocator;
	MemoryStream stream(allocator);
	BinarySerializer::Serialize(secret, stream);
	stream.Rewind();
	BinaryDeserializer deserializer(stream);
	deserializer.Begin();
	auto restored = SecretManager::Get(*db.instance).DeserializeSecret(deserializer);
	deserializer.End();
	check_redaction(restored->Cast<KeyValueSecret>());
}

namespace {

class UnbufferedReadStream : public ReadStream {
public:
	UnbufferedReadStream(const_data_ptr_t data_p, idx_t size_p) : data(data_p), size(size_p), pos(0) {
	}

	void ReadData(data_ptr_t buffer, idx_t read_size) override {
		if (read_size > size - pos) {
			throw SerializationException("Failed to deserialize: not enough data in buffer to fulfill read request");
		}
		memcpy(buffer, data + pos, read_size);
		pos += read_size;
	}

private:
	const_data_ptr_t data;
	idx_t size;
	idx_t pos;
};

class ChunkedReadStream : public ReadStream {
public:
	ChunkedReadStream(const_data_ptr_t data_p, idx_t size_p, idx_t chunk_size_p)
	    : data(data_p), size(size_p), next_pos(0), chunk_size(chunk_size_p) {
	}

	void ReadData(data_ptr_t buffer, idx_t read_size) override {
		while (read_size > Available()) {
			idx_t to_read = Available();
			if (to_read > 0) {
				memcpy(buffer, buffer_ptr, to_read);
				buffer += to_read;
				read_size -= to_read;
				buffer_ptr += to_read;
			}
			if (next_pos >= size) {
				throw SerializationException(
				    "Failed to deserialize: not enough data in buffer to fulfill read request");
			}
			idx_t next_chunk = MinValue<idx_t>(chunk_size, size - next_pos);
			SetBuffer(data + next_pos, data + next_pos + next_chunk);
			next_pos += next_chunk;
		}
		if (read_size > 0) {
			memcpy(buffer, buffer_ptr, read_size);
			buffer_ptr += read_size;
		}
	}

private:
	const_data_ptr_t data;
	idx_t size;
	idx_t next_pos;
	idx_t chunk_size;
};

struct VarIntAndStringPayload {
	vector<int8_t> i8;
	vector<uint8_t> u8;
	vector<int16_t> i16;
	vector<uint16_t> u16;
	vector<int32_t> i32;
	vector<uint32_t> u32;
	vector<int64_t> i64;
	vector<uint64_t> u64;
	vector<string> strings;

	void Serialize(Serializer &serializer) const {
		serializer.WriteProperty(1, "i8", i8);
		serializer.WriteProperty(2, "u8", u8);
		serializer.WriteProperty(3, "i16", i16);
		serializer.WriteProperty(4, "u16", u16);
		serializer.WriteProperty(5, "i32", i32);
		serializer.WriteProperty(6, "u32", u32);
		serializer.WriteProperty(7, "i64", i64);
		serializer.WriteProperty(8, "u64", u64);
		serializer.WriteProperty(9, "strings", strings);
	}

	static unique_ptr<VarIntAndStringPayload> Deserialize(Deserializer &deserializer) {
		auto result = make_uniq<VarIntAndStringPayload>();
		deserializer.ReadProperty(1, "i8", result->i8);
		deserializer.ReadProperty(2, "u8", result->u8);
		deserializer.ReadProperty(3, "i16", result->i16);
		deserializer.ReadProperty(4, "u16", result->u16);
		deserializer.ReadProperty(5, "i32", result->i32);
		deserializer.ReadProperty(6, "u32", result->u32);
		deserializer.ReadProperty(7, "i64", result->i64);
		deserializer.ReadProperty(8, "u64", result->u64);
		deserializer.ReadProperty(9, "strings", result->strings);
		return result;
	}
};

} // namespace

TEST_CASE("Test BinaryDeserializer VarInt and ReadString across buffered, chunked, and unbuffered streams",
          "[serialization]") {
	VarIntAndStringPayload payload;
	payload.i8 = {0, 1, -1, 63, 64, -64, -65, NumericLimits<int8_t>::Minimum(), NumericLimits<int8_t>::Maximum()};
	payload.u8 = {0, 1, 127, 128, NumericLimits<uint8_t>::Maximum()};
	payload.i16 = {
	    0, 1, -1, 63, 64, -64, -65, 8191, -8192, NumericLimits<int16_t>::Minimum(), NumericLimits<int16_t>::Maximum()};
	payload.u16 = {0, 1, 127, 128, 16383, 16384, NumericLimits<uint16_t>::Maximum()};
	payload.i32 = {
	    0, 1, -1, 63, -64, -65, 16384, -16385, NumericLimits<int32_t>::Minimum(), NumericLimits<int32_t>::Maximum()};
	payload.u32 = {0, 1, 127, 128, 16383, 16384, NumericLimits<uint32_t>::Maximum()};
	payload.i64 = {0,
	               1,
	               -1,
	               63,
	               64,
	               -64,
	               -65,
	               (int64_t(1) << 48) - 1,
	               -(int64_t(1) << 48),
	               NumericLimits<int64_t>::Minimum(),
	               NumericLimits<int64_t>::Maximum()};
	payload.u64 = {0, 1, 127, 128, 16383, 16384, uint64_t(1) << 62, uint64_t(1) << 63, DConstants::INVALID_INDEX};
	payload.strings = {
	    "",
	    "a",
	    string("a\0b\0c", 5),
	    string(15, 'x'),
	    string(22, 'y'),
	    string(23, 'z'),
	    string(128, 'm'),
	    string(FILE_BUFFER_SIZE + 500, 'L'),
	    string(FILE_BUFFER_SIZE * 4 + 13, 'M'),
	};

	Allocator allocator;
	MemoryStream mem_stream(allocator);
	BinarySerializer::Serialize(payload, mem_stream);
	const auto serialized_size = mem_stream.GetPosition();

	auto verify_payload = [&](const VarIntAndStringPayload &restored) {
		REQUIRE(restored.i8 == payload.i8);
		REQUIRE(restored.u8 == payload.u8);
		REQUIRE(restored.i16 == payload.i16);
		REQUIRE(restored.u16 == payload.u16);
		REQUIRE(restored.i32 == payload.i32);
		REQUIRE(restored.u32 == payload.u32);
		REQUIRE(restored.i64 == payload.i64);
		REQUIRE(restored.u64 == payload.u64);
		REQUIRE(restored.strings == payload.strings);
	};

	// 1. Contiguous MemoryStream fast path
	mem_stream.Rewind();
	verify_payload(*BinaryDeserializer::Deserialize<VarIntAndStringPayload>(mem_stream));
	REQUIRE(mem_stream.GetPosition() == serialized_size);

	// 2. Chunked buffered stream crossing 3-byte buffer boundaries
	ChunkedReadStream chunked_stream(mem_stream.GetData(), serialized_size, 3);
	verify_payload(*BinaryDeserializer::Deserialize<VarIntAndStringPayload>(chunked_stream));

	// 3. Unbuffered ReadStream fallback path
	UnbufferedReadStream unbuffered_stream(mem_stream.GetData(), serialized_size);
	verify_payload(*BinaryDeserializer::Deserialize<VarIntAndStringPayload>(unbuffered_stream));

	// 4. BufferedFileReader crossing FILE_BUFFER_SIZE boundaries
	DuckDB db(nullptr);
	auto &fs = db.instance->GetFileSystem();
	auto path = TestCreatePath("binary_deserializer_fast_path.bin");
	{
		BufferedFileWriter writer(fs, db.instance->GetContext(), path);
		writer.WriteData(mem_stream.GetData(), serialized_size);
		writer.Sync();
	}
	{
		BufferedFileReader reader(fs, path.c_str());
		verify_payload(*BinaryDeserializer::Deserialize<VarIntAndStringPayload>(reader));
		REQUIRE(reader.CurrentOffset() == serialized_size);
		REQUIRE(reader.Finished());

		reader.Reset();
		REQUIRE(reader.CurrentOffset() == 0);
		verify_payload(*BinaryDeserializer::Deserialize<VarIntAndStringPayload>(reader));
		REQUIRE(reader.CurrentOffset() == serialized_size);

		reader.Seek(0);
		REQUIRE(reader.CurrentOffset() == 0);
		verify_payload(*BinaryDeserializer::Deserialize<VarIntAndStringPayload>(reader));
		REQUIRE(reader.CurrentOffset() == serialized_size);
	}
	TestDeleteFile(path);
}

TEST_CASE("Test BinaryDeserializer rejects corrupt and truncated VarInts", "[serialization]") {
	auto make_field_bytes = [](const vector<uint8_t> &payload_bytes) {
		MemoryStream stream;
		stream.Write<field_id_t>(1);
		stream.WriteData(payload_bytes.data(), payload_bytes.size());
		auto data = stream.GetData();
		return vector<uint8_t>(data, data + stream.GetPosition());
	};

	// 10 continuation bytes and a terminator exceed the 64-bit LEB128 limit
	{
		auto bytes = make_field_bytes({0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00});
		MemoryStream bounded(bytes.data(), bytes.size());
		BinaryDeserializer deserializer(bounded);
		deserializer.Begin();
		REQUIRE_THROWS_WITH(deserializer.ReadProperty<uint64_t>(1, "val"),
		                    Catch::Contains("Failed to decode LEB128 integer"));
	}
	{
		auto bytes = make_field_bytes({0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00});
		UnbufferedReadStream unbuffered(bytes.data(), bytes.size());
		BinaryDeserializer deserializer(unbuffered);
		deserializer.Begin();
		REQUIRE_THROWS_WITH(deserializer.ReadProperty<uint64_t>(1, "val"),
		                    Catch::Contains("Failed to decode LEB128 integer"));
	}

	// 3 bytes exceed the 8-bit LEB128 limit
	{
		auto bytes = make_field_bytes({0x80, 0x80, 0x00});
		MemoryStream bounded(bytes.data(), bytes.size());
		BinaryDeserializer deserializer(bounded);
		deserializer.Begin();
		REQUIRE_THROWS_WITH(deserializer.ReadProperty<uint8_t>(1, "val"),
		                    Catch::Contains("Failed to decode LEB128 integer"));
	}

	// Truncated over-long varint for 8-bit type fails as corrupt LEB128 before reading past the stream
	{
		auto bytes = make_field_bytes({0x80, 0x80});
		MemoryStream bounded(bytes.data(), bytes.size());
		BinaryDeserializer deserializer(bounded);
		deserializer.Begin();
		REQUIRE_THROWS_WITH(deserializer.ReadProperty<uint8_t>(1, "val"),
		                    Catch::Contains("Failed to decode LEB128 integer"));
	}

	// Truncated stream mid-varint
	{
		auto bytes = make_field_bytes({0x80, 0x80});
		MemoryStream bounded(bytes.data(), bytes.size());
		BinaryDeserializer deserializer(bounded);
		deserializer.Begin();
		REQUIRE_THROWS_WITH(deserializer.ReadProperty<uint64_t>(1, "val"), Catch::Contains("not enough data"));
	}

	// Truncated stream mid-string (length = 10, only 3 bytes follow)
	{
		auto bytes = make_field_bytes({10, 'a', 'b', 'c'});
		MemoryStream bounded(bytes.data(), bytes.size());
		BinaryDeserializer deserializer(bounded);
		deserializer.Begin();
		REQUIRE_THROWS_WITH(deserializer.ReadProperty<string>(1, "val"), Catch::Contains("not enough data"));
	}

	// Corrupt huge string length (length = 0x7FFFFFFF, only 3 bytes follow) must fail with bounded read chunks
	{
		auto bytes = make_field_bytes({0xFF, 0xFF, 0xFF, 0xFF, 0x07, 'a', 'b', 'c'});
		MemoryStream bounded(bytes.data(), bytes.size());
		BinaryDeserializer deserializer(bounded);
		deserializer.Begin();
		REQUIRE_THROWS_WITH(deserializer.ReadProperty<string>(1, "val"), Catch::Contains("not enough data"));
	}
	{
		class MaxReadTrackingStream : public UnbufferedReadStream {
		public:
			using UnbufferedReadStream::UnbufferedReadStream;
			idx_t max_read_size = 0;

			void ReadData(data_ptr_t buffer, idx_t read_size) override {
				max_read_size = MaxValue<idx_t>(max_read_size, read_size);
				UnbufferedReadStream::ReadData(buffer, read_size);
			}
		};

		auto bytes = make_field_bytes({0xFF, 0xFF, 0xFF, 0xFF, 0x07, 'a', 'b', 'c'});
		MaxReadTrackingStream tracking(bytes.data(), bytes.size());
		BinaryDeserializer deserializer(tracking);
		deserializer.Begin();
		REQUIRE_THROWS_WITH(deserializer.ReadProperty<string>(1, "val"), Catch::Contains("not enough data"));
		REQUIRE(tracking.max_read_size <= 4096);
	}

	// MemoryStream::SetPosition past capacity throws instead of advancing past buffer_end
	{
		MemoryStream stream(64);
		REQUIRE_THROWS_WITH(stream.SetPosition(100), Catch::Contains("exceeds capacity"));
	}
}

} // namespace duckdb
