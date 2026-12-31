#include "catch.hpp"
#include "duckdb/common/fsst.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"
#include "fsst.h"

using namespace duckdb;

namespace {

struct FSSTEncoderDeleter {
	void operator()(duckdb_fsst_encoder_t *encoder) const {
		duckdb_fsst_destroy(encoder);
	}
};

vector<uint8_t> GreedyFSST(const vector<uint8_t> &input, const duckdb_fsst_decoder_t &decoder) {
	vector<uint8_t> result;
	for (idx_t offset = 0; offset < input.size();) {
		idx_t match_length = 0;
		uint8_t match_code = FSST_ESC;
		for (idx_t code = 0; code < FSST_ESC; code++) {
			auto length = decoder.len[code];
			if (length > match_length && length <= input.size() - offset &&
			    memcmp(input.data() + offset, &decoder.symbol[code], length) == 0) {
				match_length = length;
				match_code = NumericCast<uint8_t>(code);
			}
		}
		result.push_back(match_code);
		if (match_length == 0) {
			result.push_back(input[offset++]);
		} else {
			offset += match_length;
		}
	}
	return result;
}

} // namespace

TEST_CASE("FSST uses the longest symbol across former chunk boundaries", "[fsst]") {
	const string pattern = "abcdefgh";
	vector<uint8_t> training(32768);
	for (idx_t i = 0; i < training.size(); i++) {
		training[i] = static_cast<uint8_t>(pattern[i % pattern.size()]);
	}
	auto training_size = training.size();
	auto training_ptr = training.data();
	unique_ptr<duckdb_fsst_encoder_t, FSSTEncoderDeleter> encoder(
	    duckdb_fsst_create(1, &training_size, &training_ptr, 0));
	REQUIRE(encoder);
	auto decoder = duckdb_fsst_decoder(encoder.get());

	// Ensure a multi-byte symbol crosses byte 511 in the long inputs.
	bool has_full_symbol = false;
	for (idx_t code = 0; code < FSST_ESC; code++) {
		if (decoder.len[code] == pattern.size() && memcmp(&decoder.symbol[code], pattern.data(), pattern.size()) == 0) {
			has_full_symbol = true;
		}
	}
	REQUIRE(has_full_symbol);

	for (idx_t length : {0, 1, 7, 8, 9, 510, 511, 512, 513, 520, 528, 1022, 1023, 1024, 1025, 4096}) {
		for (idx_t start = 0; start < pattern.size(); start++) {
			CAPTURE(length, start);
			// Keep the address valid for an empty input, too.
			vector<uint8_t> input(length ? length : 1);
			for (idx_t i = 0; i < length; i++) {
				input[i] = static_cast<uint8_t>(pattern[(i + start) % pattern.size()]);
			}
			auto input_ptr = input.data();
			auto input_size = input.size();
			if (length == 0) {
				input_size = 0;
			}
			vector<uint8_t> compressed(2 * length + 7);
			auto compressed_size = compressed.size();
			uint8_t *compressed_ptr = nullptr;
			REQUIRE(duckdb_fsst_compress(encoder.get(), 1, &input_size, &input_ptr, compressed.size(),
			                             compressed.data(), &compressed_size, &compressed_ptr) == 1);
			input.resize(length);
			compressed.resize(compressed_size);
			REQUIRE(compressed == GreedyFSST(input, decoder));

			vector<uint8_t> decoded(length + 8);
			REQUIRE(duckdb_fsst_decompress(&decoder, compressed.size(), compressed.data(), decoded.size(),
			                               decoded.data()) == length);
			decoded.resize(length);
			REQUIRE(decoded == input);
		}
	}
}

TEST_CASE("FSSTPrimitives::DecompressValue handles padding, chunk rollovers, escapes, and errors", "[fsst]") {
	const string pattern = "abcdefgh";
	vector<uint8_t> training(32768);
	for (idx_t i = 0; i < training.size(); i++) {
		training[i] = static_cast<uint8_t>(pattern[i % pattern.size()]);
	}
	auto training_size = training.size();
	auto training_ptr = training.data();
	unique_ptr<duckdb_fsst_encoder_t, FSSTEncoderDeleter> encoder(
	    duckdb_fsst_create(1, &training_size, &training_ptr, 0));
	REQUIRE(encoder);
	auto decoder = duckdb_fsst_decoder(encoder.get());

	// Cover empty, inlined, short non-inlined (<4 compressed bytes), escaped bytes, and multi-word strings.
	const vector<idx_t> lengths {0, 1, 7, 11, 12, 13, 15, 16, 23, 24, 30, 32, 33, 63, 80, 250};
	vector<string> expected;
	vector<vector<uint8_t>> compressed_inputs;
	idx_t expected_arena_bytes = 0;
	for (idx_t rep = 0; rep < 4; rep++) {
		for (idx_t length : lengths) {
			string s(length, '\0');
			for (idx_t i = 0; i < length; i++) {
				// Inject out-of-alphabet bytes on odd reps to exercise FSST_ESC handling.
				if ((rep & 1) && i % 7 == 3) {
					s[i] = 'Z';
				} else {
					s[i] = pattern[(i + rep) % pattern.size()];
				}
			}
			vector<uint8_t> compressed;
			if (length > 0) {
				compressed.resize(2 * length + 7);
				size_t in_size = s.size();
				auto in_ptr = reinterpret_cast<unsigned char *>(&s[0]);
				size_t out_size = compressed.size();
				unsigned char *out_ptr = nullptr;
				REQUIRE(duckdb_fsst_compress(encoder.get(), 1, &in_size, &in_ptr, compressed.size(), compressed.data(),
				                             &out_size, &out_ptr) == 1);
				compressed.resize(out_size);
			}
			if (length > string_t::INLINE_LENGTH) {
				expected_arena_bytes += length;
			}
			expected.push_back(std::move(s));
			compressed_inputs.push_back(std::move(compressed));
		}
	}

	SECTION("Decodes across multiple ArenaChunk rollovers with exact arena usage") {
		ArenaAllocator arena(Allocator::DefaultAllocator(), 64);
		vector<string_t> decoded;
		decoded.reserve(expected.size());
		for (const auto &comp : compressed_inputs) {
			const auto comp_ptr = comp.empty() ? "" : const_char_ptr_cast(comp.data());
			decoded.push_back(FSSTPrimitives::DecompressValue(&decoder, arena, comp_ptr, comp.size()));
		}
		REQUIRE(arena.GetHead());
		REQUIRE(arena.GetHead()->next);
		REQUIRE(arena.SizeInBytes() == expected_arena_bytes);
		for (idx_t i = 0; i < expected.size(); i++) {
			REQUIRE(decoded[i].GetString() == expected[i]);
		}
	}

	SECTION("Empty input does not allocate from the arena") {
		ArenaAllocator arena(Allocator::DefaultAllocator(), 64);
		auto empty = FSSTPrimitives::DecompressValue(&decoder, arena, "", 0);
		REQUIRE(empty.GetSize() == 0);
		REQUIRE(arena.IsEmpty());
		REQUIRE(arena.SizeInBytes() == 0);
	}

	SECTION("Corrupt trailing escape throws without advancing the arena") {
		ArenaAllocator arena(Allocator::DefaultAllocator(), 64);
		const uint8_t corrupt[] = {FSST_ESC};
		const auto &valid = compressed_inputs.back();
		auto first = FSSTPrimitives::DecompressValue(&decoder, arena, const_char_ptr_cast(valid.data()), valid.size());
		REQUIRE(first.GetString() == expected.back());
		const idx_t valid_bytes = expected.back().size() > string_t::INLINE_LENGTH ? expected.back().size() : 0;
		REQUIRE(arena.SizeInBytes() == valid_bytes);

		REQUIRE_THROWS_WITH(
		    FSSTPrimitives::DecompressValue(&decoder, arena, const_char_ptr_cast(corrupt), sizeof(corrupt)),
		    Catch::Contains("escape code has no following byte"));
		REQUIRE(arena.SizeInBytes() == valid_bytes);

		// Interleaved allocations and subsequent decodes remain valid after an error.
		auto extra = arena.Allocate(16);
		memset(extra, 0xAB, 16);
		auto second = FSSTPrimitives::DecompressValue(&decoder, arena, const_char_ptr_cast(valid.data()), valid.size());
		REQUIRE(second.GetString() == expected.back());
		REQUIRE(arena.SizeInBytes() == valid_bytes * 2 + 16);
	}
}

TEST_CASE("duckdb_fsst_decompress fast path handles 8B/4B blocks, escapes, boundaries, and zero-termination",
          "[fsst]") {
	duckdb_fsst_decoder_t decoder {};
	decoder.version = 0;
	decoder.zeroTerminated = 0;
	// Populate codes 0..254 with lengths 1..8 and distinct byte patterns, including code 0xFE adjacent to FSST_ESC.
	for (idx_t code = 0; code < FSST_ESC; code++) {
		uint8_t sym_len = static_cast<uint8_t>((code % 8) + 1);
		decoder.len[code] = sym_len;
		unsigned long long sym = 0;
		auto *sym_bytes = reinterpret_cast<uint8_t *>(&sym);
		for (uint8_t j = 0; j < sym_len; j++) {
			sym_bytes[j] = static_cast<uint8_t>('a' + ((code + j) % 26));
		}
		decoder.symbol[code] = sym;
	}

	auto reference_decode = [&](const vector<uint8_t> &compressed) -> vector<uint8_t> {
		vector<uint8_t> out;
		for (idx_t i = 0; i < compressed.size();) {
			uint8_t c = compressed[i++];
			if (c == FSST_ESC) {
				REQUIRE(i < compressed.size());
				out.push_back(compressed[i++]);
			} else {
				const auto *sym_bytes = reinterpret_cast<const uint8_t *>(&decoder.symbol[c]);
				for (uint8_t j = 0; j < decoder.len[c]; j++) {
					out.push_back(sym_bytes[j]);
				}
			}
		}
		return out;
	};

	auto verify_all_buffer_sizes = [&](const vector<uint8_t> &compressed) {
		auto expected = reference_decode(compressed);
		vector<idx_t> buf_sizes {0, 1};
		if (expected.size() > 1) {
			buf_sizes.push_back(expected.size() - 1);
		}
		for (idx_t extra : {idx_t(0), idx_t(1), idx_t(8), idx_t(31), idx_t(32), idx_t(63), idx_t(64), idx_t(96)}) {
			buf_sizes.push_back(expected.size() + extra);
		}
		const uint8_t sentinel = 0xA5;
		for (idx_t buf_size : buf_sizes) {
			CAPTURE(compressed.size(), expected.size(), buf_size);
			vector<uint8_t> buf(buf_size + 16, sentinel);
			const auto *in_ptr = compressed.empty() ? nullptr : compressed.data();
			auto *out_ptr = buf_size == 0 ? nullptr : buf.data();
			auto decoded_len = duckdb_fsst_decompress(&decoder, compressed.size(), in_ptr, buf_size, out_ptr);
			REQUIRE(decoded_len == expected.size());
			const idx_t checked = MinValue<idx_t>(expected.size(), buf_size);
			for (idx_t i = 0; i < checked; i++) {
				REQUIRE(buf[i] == expected[i]);
			}
			for (idx_t i = buf_size; i < buf.size(); i++) {
				REQUIRE(buf[i] == sentinel);
			}
		}
	};

	SECTION("Non-escape inputs across all block and tail lengths including code 0xFE") {
		for (idx_t len_in = 0; len_in <= 25; len_in++) {
			vector<uint8_t> compressed(len_in);
			for (idx_t i = 0; i < len_in; i++) {
				compressed[i] = (i % 3 == 0) ? static_cast<uint8_t>(0xFE) : static_cast<uint8_t>(i * 7 + 1);
			}
			verify_all_buffer_sizes(compressed);
		}
		// Exact max-length symbol blocks (code 7 has len 8) hit posOut + 32 == size and posOut + 64 == size.
		for (idx_t len_in : {idx_t(4), idx_t(8), idx_t(12), idx_t(16)}) {
			verify_all_buffer_sizes(vector<uint8_t>(len_in, 7));
		}
		// SWAR boundary byte values around 0x00, 0x7F, 0x80, and 0xFE.
		for (uint8_t boundary_code : {uint8_t(0x00), uint8_t(0x7F), uint8_t(0x80), uint8_t(0xFE)}) {
			verify_all_buffer_sizes(vector<uint8_t>(16, boundary_code));
		}
	}

	SECTION("Valid escapes at every offset in 8B, 4B, and tail blocks") {
		for (idx_t total_len :
		     {idx_t(2), idx_t(3), idx_t(4), idx_t(5), idx_t(7), idx_t(8), idx_t(9), idx_t(12), idx_t(16), idx_t(17)}) {
			for (idx_t esc_pos = 0; esc_pos + 1 < total_len; esc_pos++) {
				for (uint8_t literal : {uint8_t('Z'), uint8_t(0xFE), uint8_t(FSST_ESC)}) {
					vector<uint8_t> compressed(total_len, static_cast<uint8_t>(0xFE));
					for (idx_t i = 0; i < total_len; i++) {
						if (i != esc_pos && i != esc_pos + 1 && (i & 1)) {
							compressed[i] = static_cast<uint8_t>((i * 5 + 3) % FSST_ESC);
						}
					}
					compressed[esc_pos] = FSST_ESC;
					compressed[esc_pos + 1] = literal;
					verify_all_buffer_sizes(compressed);
				}
			}
		}
		verify_all_buffer_sizes(vector<uint8_t>(8, FSST_ESC));
		verify_all_buffer_sizes(vector<uint8_t>(16, FSST_ESC));
	}

	SECTION("Corrupt trailing escapes are rejected in 8B, 4B, tail, and fallback paths") {
		for (idx_t len_in :
		     {idx_t(1), idx_t(2), idx_t(3), idx_t(4), idx_t(7), idx_t(8), idx_t(9), idx_t(12), idx_t(16)}) {
			vector<uint8_t> corrupt(len_in, static_cast<uint8_t>(0xFE));
			corrupt.back() = FSST_ESC;
			for (idx_t buf_size : {idx_t(0), idx_t(4), idx_t(32), idx_t(64), idx_t(256)}) {
				CAPTURE(len_in, buf_size);
				vector<uint8_t> buf(buf_size + 1, 0);
				auto res = duckdb_fsst_decompress(&decoder, corrupt.size(), corrupt.data(), buf_size, buf.data());
				REQUIRE(res == DUCKDB_FSST_DECOMPRESS_INVALID_INPUT);
			}
		}
		vector<uint8_t> odd_escapes(9, FSST_ESC);
		vector<uint8_t> buf(128, 0);
		REQUIRE(duckdb_fsst_decompress(&decoder, odd_escapes.size(), odd_escapes.data(), buf.size(), buf.data()) ==
		        DUCKDB_FSST_DECOMPRESS_INVALID_INPUT);
	}

	SECTION("Zero-terminated mode terminates truncated output and preserves full output on fast path") {
		decoder.zeroTerminated = 1;
		decoder.len[0] = 1;
		decoder.symbol[0] = 0;
		vector<uint8_t> compressed {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 0};
		auto expected = reference_decode(compressed);
		REQUIRE(expected.back() == 0);

		vector<uint8_t> full_buf(expected.size() + 64, 0xCC);
		REQUIRE(duckdb_fsst_decompress(&decoder, compressed.size(), compressed.data(), full_buf.size(),
		                               full_buf.data()) == expected.size());
		full_buf.resize(expected.size());
		REQUIRE(full_buf == expected);

		const idx_t trunc_size = 5;
		vector<uint8_t> trunc_buf(trunc_size, 0xCC);
		REQUIRE(duckdb_fsst_decompress(&decoder, compressed.size(), compressed.data(), trunc_buf.size(),
		                               trunc_buf.data()) == expected.size());
		for (idx_t i = 0; i + 1 < trunc_size; i++) {
			REQUIRE(trunc_buf[i] == expected[i]);
		}
		REQUIRE(trunc_buf.back() == 0);

		// Exact 8B-loop capacity boundary (posOut == size == 64) skips the fast-path return and zero-terminates.
		vector<uint8_t> exact_block(8, 7);
		vector<uint8_t> exact_buf(64, 0xCC);
		REQUIRE(duckdb_fsst_decompress(&decoder, exact_block.size(), exact_block.data(), exact_buf.size(),
		                               exact_buf.data()) == 64);
		REQUIRE(exact_buf.back() == 0);
	}
}
