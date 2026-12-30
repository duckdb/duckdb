#include "catch.hpp"
#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/radix.hpp"
#include "duckdb/common/types/string_type.hpp"
#include "duckdb/execution/index/art/art_key.hpp"
#include "duckdb/execution/index/art/iterator.hpp"

#include <cstring>
#include <iostream>

using namespace duckdb;

static void TestKeyEqual(ARTKey &left, ARTKey &right) {
	REQUIRE(left == right);
	REQUIRE(left >= right);
	REQUIRE(!(left > right));

	REQUIRE(right == left);
	REQUIRE(right >= left);
	REQUIRE(!(right > left));
}

static void TestKeyBigger(ARTKey &big_key, ARTKey &small_key) {
	REQUIRE(!(big_key == small_key));
	if (!(big_key >= small_key)) {
		REQUIRE(0);
	}
	REQUIRE(big_key > small_key);

	REQUIRE(!(small_key == big_key));
	REQUIRE(!(small_key >= big_key));
	REQUIRE(!(small_key > big_key));
}

static void TestKeys(duckdb::vector<ARTKey> &keys) {
	for (idx_t outer = 0; outer < keys.size(); outer++) {
		for (idx_t inner = 0; inner < keys.size(); inner++) {
			if (inner == outer) {
				TestKeyEqual(keys[inner], keys[outer]);
			} else if (inner > outer) {
				TestKeyBigger(keys[inner], keys[outer]);
			} else {
				TestKeyBigger(keys[outer], keys[inner]);
			}
		}
	}
}

static ARTKey CreateCompoundKey(ArenaAllocator &arena_allocator, const string &str_val, int32_t int_val) {
	auto key_left = ARTKey::CreateARTKey<string_t>(arena_allocator, string_t(str_val.c_str(), str_val.size()));
	auto key_right = ARTKey::CreateARTKey<int32_t>(arena_allocator, int_val);

	auto data = arena_allocator.Allocate(key_left.len + key_right.len);
	memcpy(data, key_left.data, key_left.len);
	memcpy(data + key_left.len, key_right.data, key_right.len);
	return ARTKey(data, key_left.len + key_right.len);
}

TEST_CASE("Test correct functioning of art keys", "[art]") {
	ArenaAllocator arena_allocator(Allocator::DefaultAllocator());

	// Test tiny int
	duckdb::vector<ARTKey> keys;
	keys.push_back(ARTKey::CreateARTKey<int8_t>(arena_allocator, -127));
	keys.push_back(ARTKey::CreateARTKey<int8_t>(arena_allocator, -55));
	keys.push_back(ARTKey::CreateARTKey<int8_t>(arena_allocator, -1));
	keys.push_back(ARTKey::CreateARTKey<int8_t>(arena_allocator, 0));
	keys.push_back(ARTKey::CreateARTKey<int8_t>(arena_allocator, 1));
	keys.push_back(ARTKey::CreateARTKey<int8_t>(arena_allocator, 55));
	keys.push_back(ARTKey::CreateARTKey<int8_t>(arena_allocator, 127));
	TestKeys(keys);

	keys.clear();

	// Test small int
	keys.push_back(ARTKey::CreateARTKey<int16_t>(arena_allocator, -32767));
	keys.push_back(ARTKey::CreateARTKey<int16_t>(arena_allocator, -127));
	keys.push_back(ARTKey::CreateARTKey<int16_t>(arena_allocator, -55));
	keys.push_back(ARTKey::CreateARTKey<int16_t>(arena_allocator, -1));
	keys.push_back(ARTKey::CreateARTKey<int16_t>(arena_allocator, 0));
	keys.push_back(ARTKey::CreateARTKey<int16_t>(arena_allocator, 1));
	keys.push_back(ARTKey::CreateARTKey<int16_t>(arena_allocator, 55));
	keys.push_back(ARTKey::CreateARTKey<int16_t>(arena_allocator, 127));
	keys.push_back(ARTKey::CreateARTKey<int16_t>(arena_allocator, 32767));
	TestKeys(keys);

	keys.clear();

	// Test int
	keys.push_back(ARTKey::CreateARTKey<int32_t>(arena_allocator, -2147483647));
	keys.push_back(ARTKey::CreateARTKey<int32_t>(arena_allocator, -8388608));
	keys.push_back(ARTKey::CreateARTKey<int32_t>(arena_allocator, -32767));
	keys.push_back(ARTKey::CreateARTKey<int32_t>(arena_allocator, -1));
	keys.push_back(ARTKey::CreateARTKey<int32_t>(arena_allocator, 0));
	keys.push_back(ARTKey::CreateARTKey<int32_t>(arena_allocator, 1));
	keys.push_back(ARTKey::CreateARTKey<int32_t>(arena_allocator, 32767));
	keys.push_back(ARTKey::CreateARTKey<int32_t>(arena_allocator, 8388608));
	keys.push_back(ARTKey::CreateARTKey<int32_t>(arena_allocator, 2147483647));
	TestKeys(keys);

	keys.clear();

	// Test big int
	keys.push_back(ARTKey::CreateARTKey<int64_t>(arena_allocator, -9223372036854775807));
	keys.push_back(ARTKey::CreateARTKey<int64_t>(arena_allocator, -72057594037927936));
	keys.push_back(ARTKey::CreateARTKey<int64_t>(arena_allocator, -281474976710656));
	keys.push_back(ARTKey::CreateARTKey<int64_t>(arena_allocator, -1099511627776));
	keys.push_back(ARTKey::CreateARTKey<int64_t>(arena_allocator, -2147483647));
	keys.push_back(ARTKey::CreateARTKey<int64_t>(arena_allocator, -8388608));
	keys.push_back(ARTKey::CreateARTKey<int64_t>(arena_allocator, -32767));
	keys.push_back(ARTKey::CreateARTKey<int64_t>(arena_allocator, -1));
	keys.push_back(ARTKey::CreateARTKey<int64_t>(arena_allocator, 0));
	keys.push_back(ARTKey::CreateARTKey<int64_t>(arena_allocator, 1));
	keys.push_back(ARTKey::CreateARTKey<int64_t>(arena_allocator, 32767));
	keys.push_back(ARTKey::CreateARTKey<int64_t>(arena_allocator, 8388608));
	keys.push_back(ARTKey::CreateARTKey<int64_t>(arena_allocator, 2147483647));
	keys.push_back(ARTKey::CreateARTKey<int64_t>(arena_allocator, 1099511627776));
	keys.push_back(ARTKey::CreateARTKey<int64_t>(arena_allocator, 281474976710656));
	keys.push_back(ARTKey::CreateARTKey<int64_t>(arena_allocator, 72057594037927936));
	keys.push_back(ARTKey::CreateARTKey<int64_t>(arena_allocator, 9223372036854775807));
	TestKeys(keys);

	keys.clear();

	// Test utiny int
	keys.push_back(ARTKey::CreateARTKey<uint8_t>(arena_allocator, 0));
	keys.push_back(ARTKey::CreateARTKey<uint8_t>(arena_allocator, 1));
	keys.push_back(ARTKey::CreateARTKey<uint8_t>(arena_allocator, 55));
	keys.push_back(ARTKey::CreateARTKey<uint8_t>(arena_allocator, 127));
	keys.push_back(ARTKey::CreateARTKey<uint8_t>(arena_allocator, 200));
	keys.push_back(ARTKey::CreateARTKey<uint8_t>(arena_allocator, 250));
	TestKeys(keys);

	keys.clear();

	// Test usmall int
	keys.push_back(ARTKey::CreateARTKey<uint16_t>(arena_allocator, 0));
	keys.push_back(ARTKey::CreateARTKey<uint16_t>(arena_allocator, 1));
	keys.push_back(ARTKey::CreateARTKey<uint16_t>(arena_allocator, 55));
	keys.push_back(ARTKey::CreateARTKey<uint16_t>(arena_allocator, 127));
	keys.push_back(ARTKey::CreateARTKey<uint16_t>(arena_allocator, 32767));
	keys.push_back(ARTKey::CreateARTKey<uint16_t>(arena_allocator, 40000));
	keys.push_back(ARTKey::CreateARTKey<uint16_t>(arena_allocator, 60000));

	TestKeys(keys);

	keys.clear();

	// Test uint
	keys.push_back(ARTKey::CreateARTKey<uint32_t>(arena_allocator, 0));
	keys.push_back(ARTKey::CreateARTKey<uint32_t>(arena_allocator, 1));
	keys.push_back(ARTKey::CreateARTKey<uint32_t>(arena_allocator, 32767));
	keys.push_back(ARTKey::CreateARTKey<uint32_t>(arena_allocator, 8388608));
	keys.push_back(ARTKey::CreateARTKey<uint32_t>(arena_allocator, 2147483647));
	keys.push_back(ARTKey::CreateARTKey<uint32_t>(arena_allocator, 3047483647));
	keys.push_back(ARTKey::CreateARTKey<uint32_t>(arena_allocator, 4047483647));
	TestKeys(keys);

	keys.clear();

	// Test ubig int
	keys.push_back(ARTKey::CreateARTKey<uint64_t>(arena_allocator, 0));
	keys.push_back(ARTKey::CreateARTKey<uint64_t>(arena_allocator, 1));
	keys.push_back(ARTKey::CreateARTKey<uint64_t>(arena_allocator, 32767));
	keys.push_back(ARTKey::CreateARTKey<uint64_t>(arena_allocator, 8388608));
	keys.push_back(ARTKey::CreateARTKey<uint64_t>(arena_allocator, 2147483647));
	keys.push_back(ARTKey::CreateARTKey<uint64_t>(arena_allocator, 1099511627776));
	keys.push_back(ARTKey::CreateARTKey<uint64_t>(arena_allocator, 281474976710656));
	keys.push_back(ARTKey::CreateARTKey<uint64_t>(arena_allocator, 72057594037927936));
	TestKeys(keys);

	keys.clear();

	// Test strings
	keys.push_back(ARTKey::CreateARTKey<const char *>(arena_allocator, "abc"));
	keys.push_back(ARTKey::CreateARTKey<const char *>(arena_allocator, "babababa"));
	keys.push_back(ARTKey::CreateARTKey<const char *>(arena_allocator, "hello"));
	keys.push_back(ARTKey::CreateARTKey<const char *>(arena_allocator, "hellow"));
	keys.push_back(ARTKey::CreateARTKey<const char *>(arena_allocator, "torororororo"));
	keys.push_back(ARTKey::CreateARTKey<const char *>(arena_allocator, "torororororp"));
	keys.push_back(ARTKey::CreateARTKey<const char *>(arena_allocator, "z"));

	TestKeys(keys);

	keys.clear();

	// test compound keys
	keys.push_back(CreateCompoundKey(arena_allocator, "abc", -100));
	keys.push_back(CreateCompoundKey(arena_allocator, "abc", 1000));
	keys.push_back(CreateCompoundKey(arena_allocator, "abcd", -100000));
	keys.push_back(CreateCompoundKey(arena_allocator, "hello", -100000));
	keys.push_back(CreateCompoundKey(arena_allocator, "hello", -1));
	keys.push_back(CreateCompoundKey(arena_allocator, "hello", 0));
	keys.push_back(CreateCompoundKey(arena_allocator, "hello", 1));
	keys.push_back(CreateCompoundKey(arena_allocator, "hellow", -10000));
	keys.push_back(CreateCompoundKey(arena_allocator, "z", 30));

	TestKeys(keys);

	keys.clear();

	keys.push_back(ARTKey::CreateARTKey<double>(arena_allocator, 0));
	keys.push_back(ARTKey::CreateARTKey<double>(arena_allocator, 0.1));
	keys.push_back(ARTKey::CreateARTKey<double>(arena_allocator, 488566));
	keys.push_back(ARTKey::CreateARTKey<double>(arena_allocator, 1163404482));

	TestKeys(keys);

	keys.clear();
}

TEST_CASE("Test correct functioning of art EncodeFloat/EncodeDouble", "[art-enc]") {
	{
		// EncodeFloat
		// positive values
		duckdb::vector<float> values;
		float current_value = 0.00001f;
		while (std::isfinite(current_value)) {
			values.push_back(current_value);
			current_value *= 2;
		}
		// negative values
		current_value = -0.00001f;
		while (std::isfinite(current_value)) {
			values.push_back(current_value);
			current_value *= 2;
		}
		std::sort(values.begin(), values.end());
		uint32_t current_encoded = Radix::EncodeFloat(values[0]);
		for (idx_t i = 1; i < values.size(); i++) {
			uint32_t next_encoded = Radix::EncodeFloat(values[i]);
			if (next_encoded <= current_encoded) {
				printf("Failure in Key::EncodeFloat!\n");
				printf(
				    "Generated value for key %f (=> %u) is bigger or equal to the generated value for key %f (=> %u)\n",
				    values[i - 1], current_encoded, values[i], next_encoded);
			}
			REQUIRE(next_encoded > current_encoded);
			current_encoded = next_encoded;
		}
	}
	{
		// EncodeDouble
		// positive values
		duckdb::vector<double> values;
		double current_value = 0.0000001;
		while (std::isfinite(current_value)) {
			values.push_back(current_value);
			current_value *= 2;
		}
		// negative values
		current_value = -0.0000001;
		while (std::isfinite(current_value)) {
			values.push_back(current_value);
			current_value *= 2;
		}
		std::sort(values.begin(), values.end());
		uint64_t current_encoded = Radix::EncodeDouble(values[0]);
		for (idx_t i = 1; i < values.size(); i++) {
			uint64_t next_encoded = Radix::EncodeDouble(values[i]);
			if (next_encoded <= current_encoded) {
				std::cout << "Failure in Key::EncodeDouble!" << std::endl;
				std::cout << "Generated value for key " << values[i - 1] << " (=> %" << current_encoded
				          << ") is bigger or equal to the generated value for key " << values[i] << "(=> %"
				          << next_encoded << ")" << std::endl;
			}
			REQUIRE(next_encoded > current_encoded);
			current_encoded = next_encoded;
		}
	}
}

TEST_CASE("RowIdVectorOutput reclaims duplicates at capacity", "[art]") {
	RowIdVectorOutput output(3);
	REQUIRE(output.TryAdd(2));
	REQUIRE(output.TryAdd(0));
	REQUIRE(output.TryAdd(2));
	REQUIRE(output.TryAdd(1));
	auto rows = output.Rows();
	std::sort(rows.begin(), rows.end());
	REQUIRE(rows.size() == 3);
	REQUIRE(rows[0] == 0);
	REQUIRE(rows[1] == 1);
	REQUIRE(rows[2] == 2);
}

TEST_CASE("RowIdVectorOutput keeps deduplication for a second scan", "[art]") {
	RowIdVectorOutput output(3);
	output.BeginScan(/*guarantees_unique_row_ids=*/true);
	REQUIRE(output.TryAdd(2));
	REQUIRE(output.TryAdd(0));
	output.BeginScan(/*guarantees_unique_row_ids=*/true);
	REQUIRE(output.TryAdd(2));
	REQUIRE(output.TryAdd(1));
	auto rows = output.Rows();
	std::sort(rows.begin(), rows.end());
	REQUIRE(rows.size() == 3);
	REQUIRE(rows[0] == 0);
	REQUIRE(rows[1] == 1);
	REQUIRE(rows[2] == 2);
}

TEST_CASE("Test ARTKey comparisons with empty, prefix, and high-byte keys", "[art]") {
	ArenaAllocator arena_allocator(Allocator::DefaultAllocator());

	ARTKey empty_a;
	ARTKey empty_b;
	TestKeyEqual(empty_a, empty_b);

	duckdb::vector<ARTKey> ordered;
	ordered.push_back(ARTKey());

	const uint8_t b00[] = {0x00};
	const uint8_t b00_00[] = {0x00, 0x00};
	const uint8_t b7f[] = {0x7F};
	const uint8_t b80[] = {0x80};
	const uint8_t b80_00[] = {0x80, 0x00};
	const uint8_t long_a[16] = {0x80, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
	                            0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x7F};
	const uint8_t long_b[16] = {0x80, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
	                            0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x80};
	const uint8_t bff[] = {0xFF};
	ordered.push_back(ARTKey::CreateARTKeyFromBytes(arena_allocator, b00, sizeof(b00)));
	ordered.push_back(ARTKey::CreateARTKeyFromBytes(arena_allocator, b00_00, sizeof(b00_00)));
	ordered.push_back(ARTKey::CreateARTKeyFromBytes(arena_allocator, b7f, sizeof(b7f)));
	ordered.push_back(ARTKey::CreateARTKeyFromBytes(arena_allocator, b80, sizeof(b80)));
	ordered.push_back(ARTKey::CreateARTKeyFromBytes(arena_allocator, b80_00, sizeof(b80_00)));
	ordered.push_back(ARTKey::CreateARTKeyFromBytes(arena_allocator, long_a, sizeof(long_a)));
	ordered.push_back(ARTKey::CreateARTKeyFromBytes(arena_allocator, long_b, sizeof(long_b)));
	ordered.push_back(ARTKey::CreateARTKeyFromBytes(arena_allocator, bff, sizeof(bff)));
	TestKeys(ordered);
}

TEST_CASE("Test ARTKey string encoding across SWAR boundaries and escape bytes", "[art]") {
	ArenaAllocator arena_allocator(Allocator::DefaultAllocator());

	auto verify_string = [&](const string &input) {
		// Reference byte-by-byte encoding.
		duckdb::vector<data_t> expected;
		for (unsigned char ch : input) {
			if (ch <= 1) {
				expected.push_back(1);
			}
			expected.push_back(ch);
		}
		expected.push_back(0);

		string_t str_val(input.data(), UnsafeNumericCast<uint32_t>(input.size()));
		auto key = ARTKey::CreateARTKey<string_t>(arena_allocator, str_val);
		REQUIRE(key.len == expected.size());
		REQUIRE(memcmp(key.data, expected.data(), expected.size()) == 0);

		REQUIRE(ARTKey::GetStringKeyLength(str_val) == expected.size());
		duckdb::vector<data_t> direct_buf(expected.size());
		const auto written = ARTKey::EncodeStringData(direct_buf.data(), str_val);
		REQUIRE(written == expected.size());
		REQUIRE(memcmp(direct_buf.data(), expected.data(), expected.size()) == 0);

		if (expected.size() == input.size() + 1) {
			duckdb::vector<data_t> fast_buf(expected.size());
			const auto fast_written = ARTKey::EncodeStringData(fast_buf.data(), str_val, true);
			REQUIRE(fast_written == expected.size());
			REQUIRE(memcmp(fast_buf.data(), expected.data(), expected.size()) == 0);
		}
	};

	// Plain strings spanning lengths 0..25 (below, at, and above 8-byte SWAR boundaries).
	for (idx_t len = 0; len <= 25; len++) {
		string plain(len, 'a');
		for (idx_t i = 0; i < len; i++) {
			plain[i] = static_cast<char>('a' + (i % 26));
		}
		verify_string(plain);
	}

	// Single escape byte placed at every offset in a 20-byte string.
	for (char esc : {'\x00', '\x01'}) {
		for (idx_t pos = 0; pos < 20; pos++) {
			string s(20, 'x');
			s[pos] = esc;
			verify_string(s);
		}
	}

	// All-escape, mixed escape, and high-bit byte patterns.
	verify_string(string(8, '\x00'));
	verify_string(string(8, '\x01'));
	verify_string(string(17, '\x00'));
	verify_string(string("\x80\x81\xFF\x02\x7F\x00\x01\xFE\x02\x80\x00", 11));
	verify_string(string("\x00", 1));
	verify_string(string("\x01", 1));
}
