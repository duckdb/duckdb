#include "duckdb/common/gzip/deflate.hpp"
#include "duckdb/common/crc.hpp"
#include "duckdb/common/gzip/deflate_internal.hpp"
#include "duckdb/common/helper.hpp"

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <utility>

namespace duckdb {

uint32_t GZipCRC32(uint32_t crc, const void *data, idx_t size) {
	return CRC::Crc32Ieee(crc, data, size);
}

using namespace deflate_internal; // NOLINT

namespace deflate_internal {

struct LevelParams {
	uint16_t good;
	uint16_t lazy;
	uint16_t nice;
	uint16_t chain;
	bool greedy;
};

} // namespace deflate_internal

namespace {

constexpr uint32_t WINDOW_SIZE = 32768;
constexpr uint32_t WINDOW_MASK = WINDOW_SIZE - 1;
//! The hash chain slot of a position is recycled WINDOW_SIZE positions later, so that is the maximum distance + 1
constexpr uint32_t MAX_MATCH_DIST = WINDOW_SIZE - 1;
constexpr uint32_t MIN_MATCH = 4;
constexpr uint32_t MAX_MATCH = 258;
constexpr uint32_t HASH_BITS = 15;
constexpr uint32_t MAX_TOKENS = 1U << 15;
constexpr uint32_t TOKEN_MATCH = 0x80000000U;
constexpr idx_t SEGMENT_SIZE = 1U << 18;
constexpr idx_t ONE_SHOT_SEGMENT_SIZE = 1U << 30;
//! Positions are 32 bit: restart the position numbering before they overflow
constexpr uint32_t POSITION_LIMIT = 0x7F000000U;
constexpr uint32_t NUM_LITLEN_SYMBOLS = 286;
constexpr uint32_t NUM_DIST_SYMBOLS = 30;

//! Same trade-offs as zlib's configuration table
constexpr LevelParams DEFLATE_LEVELS[10] = {
    {0, 0, 0, 0, true},          {4, 4, 8, 4, true},         {4, 5, 16, 8, true},      {4, 6, 32, 32, true},
    {4, 4, 16, 16, false},       {8, 16, 32, 32, false},     {8, 16, 128, 128, false}, {8, 32, 128, 256, false},
    {32, 128, 258, 1024, false}, {32, 258, 258, 4096, false}};

struct CodeTables {
	uint8_t len_slot[256] {};
	uint16_t fixed_litlen_code[288] {};
	uint8_t fixed_litlen_len[288] {};
	uint16_t fixed_dist_code[32] {};

	constexpr CodeTables() {
		for (uint32_t slot = 0; slot < 28; slot++) {
			for (uint32_t i = 0; i < (1U << LENGTH_EXTRA[slot]); i++) {
				len_slot[LENGTH_BASE[slot] - 3 + i] = static_cast<uint8_t>(slot);
			}
		}
		len_slot[255] = 28;
		for (uint32_t i = 0; i < 288; i++) {
			fixed_litlen_len[i] = i < 144 ? 8 : i < 256 ? 9 : i < 280 ? 7 : 8;
		}
		uint32_t count[16] = {0};
		for (uint32_t i = 0; i < 288; i++) {
			count[fixed_litlen_len[i]]++;
		}
		uint32_t next_code[16] = {0};
		uint32_t code = 0;
		for (uint32_t bits = 1; bits <= 15; bits++) {
			code = (code + count[bits - 1]) << 1;
			next_code[bits] = code;
		}
		for (uint32_t i = 0; i < 288; i++) {
			fixed_litlen_code[i] =
			    static_cast<uint16_t>(ReverseCodeBits(next_code[fixed_litlen_len[i]]++, fixed_litlen_len[i]));
		}
		for (uint32_t i = 0; i < 32; i++) {
			fixed_dist_code[i] = static_cast<uint16_t>(ReverseCodeBits(i, 5));
		}
	}
};

//! Computed at compile time
constexpr CodeTables code_tables {};

//! Assigns canonical codewords (bit-reversed for LSB-first output) to code lengths
void AssignCodes(const uint8_t *lens, uint32_t num_symbols, uint16_t *codes) {
	uint32_t count[16] = {0};
	for (uint32_t i = 0; i < num_symbols; i++) {
		count[lens[i]]++;
	}
	count[0] = 0;
	uint32_t next_code[16];
	uint32_t code = 0;
	for (uint32_t bits = 1; bits <= MAX_CODEWORD_LENGTH; bits++) {
		code = (code + count[bits - 1]) << 1;
		next_code[bits] = code;
	}
	for (uint32_t i = 0; i < num_symbols; i++) {
		if (lens[i]) {
			codes[i] = static_cast<uint16_t>(ReverseCodeBits(next_code[lens[i]]++, lens[i]));
		} else {
			codes[i] = 0;
		}
	}
}

} // namespace

namespace deflate_internal {

//! Computes length-limited Huffman code lengths. At least two symbols always receive a code, so that the
//! resulting code is complete.
void BuildCodeLengths(const uint32_t *freq, uint32_t num_symbols, uint32_t max_bits, uint8_t *lens) {
	uint64_t keys[NUM_LITLEN_SYMBOLS + 2];
	uint32_t count = 0;
	memset(lens, 0, num_symbols);
	for (uint32_t i = 0; i < num_symbols; i++) {
		if (freq[i]) {
			keys[count++] = (static_cast<uint64_t>(freq[i]) << 16) | i;
		}
	}
	if (num_symbols < 2) {
		// no complete code is possible
		if (num_symbols == 1) {
			lens[0] = 1;
		}
		return;
	}
	if (count < 2) {
		uint32_t symbol = count == 1 ? static_cast<uint32_t>(keys[0] & 0xFFFF) : 0;
		lens[symbol] = 1;
		lens[symbol == 0 ? 1 : 0] = 1;
		return;
	}
	std::sort(keys, keys + count);

	// two-queue Huffman construction: leaves are sorted, internal nodes are created in increasing weight order
	uint64_t weight[2 * NUM_LITLEN_SYMBOLS];
	uint16_t parent[2 * NUM_LITLEN_SYMBOLS];
	uint16_t depth[2 * NUM_LITLEN_SYMBOLS];
	for (uint32_t i = 0; i < count; i++) {
		weight[i] = keys[i] >> 16;
	}
	uint32_t leaf = 0;
	uint32_t internal = count;
	uint32_t next_internal = count;
	for (uint32_t node = 0; node < count - 1; node++) {
		uint32_t picked[2];
		for (uint32_t k = 0; k < 2; k++) {
			if (leaf < count && (internal >= next_internal || weight[leaf] <= weight[internal])) {
				picked[k] = leaf++;
			} else {
				picked[k] = internal++;
			}
		}
		weight[next_internal] = weight[picked[0]] + weight[picked[1]];
		parent[picked[0]] = parent[picked[1]] = static_cast<uint16_t>(next_internal);
		next_internal++;
	}
	uint32_t root = next_internal - 1;
	depth[root] = 0;
	for (uint32_t i = root; i-- > 0;) {
		depth[i] = static_cast<uint16_t>(depth[parent[i]] + 1);
	}

	uint32_t length_count[MAX_CODEWORD_LENGTH + 1] = {0};
	// every node below the maximum depth (leaf or not) adds to the overflow, as limiting the depth of a node also
	// limits the depth of its descendants
	int32_t overflow = 0;
	for (uint32_t i = 0; i <= root; i++) {
		if (depth[i] > max_bits) {
			overflow++;
		}
	}
	for (uint32_t i = 0; i < count; i++) {
		length_count[std::min<uint32_t>(depth[i], max_bits)]++;
	}
	// reduce the length of the over-long codes while keeping the Kraft sum at exactly one
	while (overflow > 0) {
		uint32_t bits = max_bits - 1;
		while (length_count[bits] == 0) {
			bits--;
		}
		length_count[bits]--;
		length_count[bits + 1] += 2;
		length_count[max_bits]--;
		overflow -= 2;
	}
	// the rarest symbols get the longest codes
	uint32_t idx = 0;
	for (uint32_t bits = max_bits; bits >= 1; bits--) {
		for (uint32_t k = length_count[bits]; k > 0; k--) {
			lens[keys[idx++] & 0xFFFF] = static_cast<uint8_t>(bits);
		}
	}
}

} // namespace deflate_internal

struct DeflateCompressor::Impl {
	explicit Impl(int level);

	// bit output
	uint8_t *out_ptr = nullptr;
	uint64_t bit_acc = 0;
	uint32_t bit_count = 0;
	//! Internal growable output (streaming mode)
	unsafe_unique_array<uint8_t> out_buf;
	idx_t out_cap = 0;
	bool external_out = false;

	LevelParams params;
	unsafe_unique_array<uint32_t> head;
	unsafe_unique_array<uint32_t> prev;
	//! Position of data[0] in the hash chain numbering
	uint32_t bias = 1;

	unsafe_unique_array<uint32_t> tokens;
	uint32_t num_tokens = 0;
	uint32_t litlen_freq[NUM_LITLEN_SYMBOLS];
	uint32_t dist_freq[NUM_DIST_SYMBOLS];
	uint32_t block_start = 0;

	// codes of the current block
	uint8_t litlen_len[288];
	uint16_t litlen_code[288];
	uint8_t dist_len[32];
	uint16_t dist_code[32];
	uint32_t length_codeword[MAX_MATCH + 1];
	uint8_t length_bits[MAX_MATCH + 1];

	// streaming input
	unsafe_unique_array<uint8_t> input_buf;
	idx_t input_fill = 0;
	idx_t input_history = 0;
	bool finished = false;

public:
	void ResetMatchFinder();
	void Reserve(idx_t bytes);
	idx_t OutputPosition() const {
		return static_cast<idx_t>(out_ptr - out_buf.get());
	}

	void Put(uint64_t value, uint32_t bits) {
		bit_acc |= value << bit_count;
		bit_count += bits;
	}
	void FlushBits() {
		StoreLE64(out_ptr, bit_acc);
		uint32_t bytes = bit_count >> 3;
		out_ptr += bytes;
		bit_acc >>= bytes * 8;
		bit_count &= 7;
	}
	void PutAndFlush(uint64_t value, uint32_t bits) {
		Put(value, bits);
		FlushBits();
	}
	void AlignToByte() {
		PutAndFlush(0, (8 - bit_count) & 7);
	}

	void AddLiteral(uint8_t value) {
		tokens[num_tokens++] = value;
		litlen_freq[value]++;
	}
	void AddMatch(uint32_t length, uint32_t dist) {
		tokens[num_tokens++] = TOKEN_MATCH | ((dist - 1) << 8) | (length - 3);
		litlen_freq[257 + code_tables.len_slot[length - 3]]++;
		dist_freq[DistSlot(dist)]++;
	}
	static uint32_t DistSlot(uint32_t dist) {
		uint32_t x = dist - 1;
		if (x < 4) {
			return x;
		}
		uint32_t top = HighestBit32(x);
		return 2 * top + ((x >> (top - 1)) & 1);
	}
	static uint32_t Hash(uint32_t value) {
		return (value * 0x9E3779B1U) >> (32 - HASH_BITS);
	}

	void InsertPosition(const uint8_t *data, uint32_t pos) {
		uint32_t h = Hash(LoadLE32(data + pos));
		uint32_t abs_pos = bias + pos;
		prev[abs_pos & WINDOW_MASK] = head[h];
		head[h] = abs_pos;
	}
	static uint32_t CommonPrefix(const uint8_t *a, const uint8_t *b, uint32_t max_len) {
		uint32_t k = 0;
		while (k + 8 <= max_len) {
			uint64_t x = LoadLE64(a + k) ^ LoadLE64(b + k);
			if (x) {
				return k + (CountTrailingZeros64(x) >> 3);
			}
			k += 8;
		}
		while (k < max_len && a[k] == b[k]) {
			k++;
		}
		return k;
	}
	uint32_t LongestMatch(const uint8_t *data, uint32_t pos, uint32_t end, uint32_t candidate, uint32_t bar,
	                      uint32_t &match_dist) const;

	template <bool LAZY>
	void Parse(const uint8_t *data, uint32_t start, uint32_t end, bool final);
	void Process(const uint8_t *data, uint32_t start, uint32_t end, bool final);
	void FlushBlock(const uint8_t *raw, idx_t raw_len, bool final);
	void WriteStored(const uint8_t *raw, idx_t raw_len, bool final);
	void WriteTokens();
	void EndOfStream();

	void StreamWrite(const uint8_t *input, idx_t size);
	void StreamProcess(bool final);
};

DeflateCompressor::Impl::Impl(int level) {
	if (level < 1) {
		level = 1;
	}
	if (level > 9) {
		level = 9;
	}
	params = DEFLATE_LEVELS[level];
	head = make_unsafe_uniq_array_uninitialized<uint32_t>(1U << HASH_BITS);
	prev = make_unsafe_uniq_array_uninitialized<uint32_t>(WINDOW_SIZE);
	tokens = make_unsafe_uniq_array_uninitialized<uint32_t>(MAX_TOKENS);
	ResetMatchFinder();
	memset(litlen_freq, 0, sizeof(litlen_freq));
	memset(dist_freq, 0, sizeof(dist_freq));
}

void DeflateCompressor::Impl::ResetMatchFinder() {
	memset(head.get(), 0, sizeof(uint32_t) * (1U << HASH_BITS));
	bias = 1;
}

void DeflateCompressor::Impl::Reserve(idx_t bytes) {
	if (external_out) {
		return;
	}
	idx_t used = OutputPosition();
	// leave room for the 8-byte stores of the bit writer
	if (used + bytes + 16 <= out_cap) {
		return;
	}
	idx_t new_cap = std::max<idx_t>(out_cap * 2, used + bytes + 16);
	auto new_buf = make_unsafe_uniq_array_uninitialized<uint8_t>(new_cap);
	if (used > 0) {
		memcpy(new_buf.get(), out_buf.get(), used);
	}
	out_buf = std::move(new_buf);
	out_cap = new_cap;
	out_ptr = out_buf.get() + used;
}

uint32_t DeflateCompressor::Impl::LongestMatch(const uint8_t *data, uint32_t pos, uint32_t end, uint32_t candidate,
                                               uint32_t bar, uint32_t &match_dist) const {
	const uint8_t *cur = data + pos;
	uint32_t max_len = std::min<uint32_t>(MAX_MATCH, end - pos);
	uint32_t best_len = bar;
	if (best_len >= max_len) {
		return 0;
	}
	uint32_t abs_pos = bias + pos;
	uint32_t min_candidate = abs_pos > MAX_MATCH_DIST ? std::max<uint32_t>(bias, abs_pos - MAX_MATCH_DIST) : bias;
	if (candidate < min_candidate) {
		return 0;
	}
	uint32_t nice = std::min<uint32_t>(params.nice, max_len);
	uint32_t chain = params.chain;
	if (bar >= params.good) {
		chain >>= 2;
	}
	uint32_t scan = LoadLE32(cur);
	uint32_t found = 0;
	for (;;) {
		const uint8_t *match = data + (candidate - bias);
		if (match[best_len] == cur[best_len] && LoadLE32(match) == scan) {
			uint32_t len = 4 + CommonPrefix(match + 4, cur + 4, max_len - 4);
			if (len > best_len) {
				best_len = len;
				found = len;
				match_dist = abs_pos - candidate;
				if (len >= nice) {
					break;
				}
			}
		}
		uint32_t next = prev[candidate & WINDOW_MASK];
		if (next >= candidate || next < min_candidate || --chain == 0) {
			break;
		}
		candidate = next;
	}
	return found;
}

template <bool LAZY>
void DeflateCompressor::Impl::Parse(const uint8_t *data, uint32_t start, uint32_t end, bool final) {
	// positions that have four bytes of lookahead can be hashed
	const uint32_t hash_end = end >= 3 ? end - 3 : 0;
	const uint32_t max_lazy = params.lazy;
	uint32_t pos = start;
	uint32_t prev_len = 0;
	uint32_t prev_dist = 0;
	bool have_prev = false;
	block_start = start;

	while (pos < end) {
		uint32_t cur_len = 0;
		uint32_t cur_dist = 0;
		if (pos < hash_end) {
			uint32_t h = Hash(LoadLE32(data + pos));
			uint32_t candidate = head[h];
			uint32_t abs_pos = bias + pos;
			prev[abs_pos & WINDOW_MASK] = candidate;
			head[h] = abs_pos;
			if (candidate != 0 && (!LAZY || prev_len < max_lazy)) {
				uint32_t bar = LAZY && prev_len >= MIN_MATCH ? prev_len : MIN_MATCH - 1;
				cur_len = LongestMatch(data, pos, end, candidate, bar, cur_dist);
			}
		}
		if (!LAZY) {
			if (cur_len >= MIN_MATCH) {
				AddMatch(cur_len, cur_dist);
				uint32_t match_end = pos + cur_len;
				if (cur_len <= max_lazy) {
					for (uint32_t j = pos + 1; j < match_end && j < hash_end; j++) {
						InsertPosition(data, j);
					}
				}
				pos = match_end;
			} else {
				AddLiteral(data[pos]);
				pos++;
			}
		} else if (prev_len >= MIN_MATCH && cur_len <= prev_len) {
			// the match found at the previous position wins
			AddMatch(prev_len, prev_dist);
			uint32_t match_end = pos - 1 + prev_len;
			for (uint32_t j = pos + 1; j < match_end && j < hash_end; j++) {
				InsertPosition(data, j);
			}
			pos = match_end;
			prev_len = 0;
			have_prev = false;
		} else {
			if (have_prev) {
				AddLiteral(data[pos - 1]);
			}
			have_prev = true;
			prev_len = cur_len;
			prev_dist = cur_dist;
			pos++;
		}
		if (num_tokens >= MAX_TOKENS) {
			// the pending position is not part of this block
			uint32_t covered = LAZY && have_prev ? pos - 1 : pos;
			FlushBlock(data + block_start, covered - block_start, false);
			block_start = covered;
		}
	}
	if (LAZY && have_prev) {
		AddLiteral(data[end - 1]);
	}
	if (num_tokens > 0 || final) {
		FlushBlock(data + block_start, end - block_start, final);
	}
}

void DeflateCompressor::Impl::Process(const uint8_t *data, uint32_t start, uint32_t end, bool final) {
	if (params.greedy) {
		Parse<false>(data, start, end, final);
	} else {
		Parse<true>(data, start, end, final);
	}
}

void DeflateCompressor::Impl::WriteStored(const uint8_t *raw, idx_t raw_len, bool final) {
	do {
		idx_t chunk = std::min<idx_t>(raw_len, 65535);
		raw_len -= chunk;
		bool last = final && raw_len == 0;
		PutAndFlush(last ? 1 : 0, 3);
		AlignToByte();
		uint32_t len = static_cast<uint32_t>(chunk);
		PutAndFlush(len | ((~len & 0xFFFF) << 16), 32);
		if (chunk > 0) {
			memcpy(out_ptr, raw, chunk);
		}
		out_ptr += chunk;
		raw += chunk;
	} while (raw_len > 0);
}

void DeflateCompressor::Impl::FlushBlock(const uint8_t *raw, idx_t raw_len, bool final) {
	Reserve(static_cast<idx_t>(num_tokens) * 6 + 4096);
	litlen_freq[256] = 1;

	uint8_t dyn_litlen_len[NUM_LITLEN_SYMBOLS];
	uint8_t dyn_dist_len[NUM_DIST_SYMBOLS];
	BuildCodeLengths(litlen_freq, NUM_LITLEN_SYMBOLS, MAX_CODEWORD_LENGTH, dyn_litlen_len);
	BuildCodeLengths(dist_freq, NUM_DIST_SYMBOLS, MAX_CODEWORD_LENGTH, dyn_dist_len);
	uint32_t num_litlen = NUM_LITLEN_SYMBOLS;
	while (num_litlen > 257 && dyn_litlen_len[num_litlen - 1] == 0) {
		num_litlen--;
	}
	uint32_t num_dist = NUM_DIST_SYMBOLS;
	while (num_dist > 1 && dyn_dist_len[num_dist - 1] == 0) {
		num_dist--;
	}

	// run-length encode the code lengths
	uint8_t rle_symbol[NUM_LITLEN_SYMBOLS + NUM_DIST_SYMBOLS];
	uint8_t rle_extra[NUM_LITLEN_SYMBOLS + NUM_DIST_SYMBOLS];
	uint32_t num_rle = 0;
	uint32_t precode_freq[19] = {0};
	for (uint32_t part = 0; part < 2; part++) {
		const uint8_t *lens = part == 0 ? dyn_litlen_len : dyn_dist_len;
		uint32_t n = part == 0 ? num_litlen : num_dist;
		auto emit = [&](uint32_t symbol, uint32_t extra) {
			rle_symbol[num_rle] = static_cast<uint8_t>(symbol);
			rle_extra[num_rle++] = static_cast<uint8_t>(extra);
			precode_freq[symbol]++;
		};
		for (uint32_t i = 0; i < n;) {
			uint32_t value = lens[i];
			uint32_t run = 1;
			while (i + run < n && lens[i + run] == value) {
				run++;
			}
			i += run;
			if (value == 0) {
				while (run >= 11) {
					uint32_t r = std::min<uint32_t>(run, 138);
					emit(18, r - 11);
					run -= r;
				}
				if (run >= 3) {
					emit(17, run - 3);
					run = 0;
				}
			} else {
				emit(value, 0);
				run--;
				while (run >= 3) {
					uint32_t r = std::min<uint32_t>(run, 6);
					emit(16, r - 3);
					run -= r;
				}
			}
			for (; run > 0; run--) {
				emit(value, 0);
			}
		}
	}
	uint8_t precode_len[19];
	uint16_t precode_code[19];
	BuildCodeLengths(precode_freq, 19, 7, precode_len);
	AssignCodes(precode_len, 19, precode_code);
	uint32_t num_precode = 19;
	while (num_precode > 4 && precode_len[PRECODE_ORDER[num_precode - 1]] == 0) {
		num_precode--;
	}

	// choose the cheapest representation
	uint64_t dynamic_bits = 3 + 14 + 3 * num_precode;
	for (uint32_t i = 0; i < 19; i++) {
		dynamic_bits += static_cast<uint64_t>(precode_freq[i]) * precode_len[i];
	}
	dynamic_bits += static_cast<uint64_t>(precode_freq[16]) * 2 + static_cast<uint64_t>(precode_freq[17]) * 3 +
	                static_cast<uint64_t>(precode_freq[18]) * 7;
	uint64_t fixed_bits = 3;
	uint64_t extra_bits = 0;
	for (uint32_t i = 0; i < NUM_LITLEN_SYMBOLS; i++) {
		dynamic_bits += static_cast<uint64_t>(litlen_freq[i]) * dyn_litlen_len[i];
		fixed_bits += static_cast<uint64_t>(litlen_freq[i]) * code_tables.fixed_litlen_len[i];
		if (i >= 257 && i < 257 + 29) {
			extra_bits += static_cast<uint64_t>(litlen_freq[i]) * LENGTH_EXTRA[i - 257];
		}
	}
	for (uint32_t i = 0; i < NUM_DIST_SYMBOLS; i++) {
		dynamic_bits += static_cast<uint64_t>(dist_freq[i]) * dyn_dist_len[i];
		fixed_bits += static_cast<uint64_t>(dist_freq[i]) * 5;
		extra_bits += static_cast<uint64_t>(dist_freq[i]) * DIST_EXTRA[i];
	}
	dynamic_bits += extra_bits;
	fixed_bits += extra_bits;
	uint64_t stored_bits = UINT64_MAX;
	if (raw_len > 0) {
		stored_bits = (raw_len + 5 * ((raw_len + 65534) / 65535)) * 8 + 7;
	}

	if (stored_bits <= dynamic_bits && stored_bits <= fixed_bits) {
		WriteStored(raw, raw_len, final);
	} else if (fixed_bits <= dynamic_bits) {
		PutAndFlush((final ? 1 : 0) | (1 << 1), 3);
		memcpy(litlen_len, code_tables.fixed_litlen_len, 288);
		memcpy(litlen_code, code_tables.fixed_litlen_code, sizeof(litlen_code));
		memset(dist_len, 5, 32);
		memcpy(dist_code, code_tables.fixed_dist_code, sizeof(dist_code));
		WriteTokens();
	} else {
		PutAndFlush((final ? 1 : 0) | (2 << 1), 3);
		PutAndFlush(num_litlen - 257, 5);
		PutAndFlush(num_dist - 1, 5);
		PutAndFlush(num_precode - 4, 4);
		for (uint32_t i = 0; i < num_precode; i++) {
			PutAndFlush(precode_len[PRECODE_ORDER[i]], 3);
		}
		for (uint32_t i = 0; i < num_rle; i++) {
			uint32_t symbol = rle_symbol[i];
			uint32_t bits = precode_len[symbol];
			uint64_t value = precode_code[symbol];
			if (symbol >= 16) {
				uint32_t extra_count = symbol == 16 ? 2 : symbol == 17 ? 3 : 7;
				value |= static_cast<uint64_t>(rle_extra[i]) << bits;
				bits += extra_count;
			}
			PutAndFlush(value, bits);
		}
		memcpy(litlen_len, dyn_litlen_len, NUM_LITLEN_SYMBOLS);
		memset(litlen_len + NUM_LITLEN_SYMBOLS, 0, 2);
		AssignCodes(litlen_len, 288, litlen_code);
		memcpy(dist_len, dyn_dist_len, NUM_DIST_SYMBOLS);
		memset(dist_len + NUM_DIST_SYMBOLS, 0, 2);
		AssignCodes(dist_len, 32, dist_code);
		WriteTokens();
	}
	num_tokens = 0;
	memset(litlen_freq, 0, sizeof(litlen_freq));
	memset(dist_freq, 0, sizeof(dist_freq));
}

void DeflateCompressor::Impl::WriteTokens() {
	// combined codeword + extra bits for every match length
	for (uint32_t len = 3; len <= MAX_MATCH; len++) {
		uint32_t slot = code_tables.len_slot[len - 3];
		uint32_t symbol = 257 + slot;
		length_codeword[len] = litlen_code[symbol] | ((len - LENGTH_BASE[slot]) << litlen_len[symbol]);
		length_bits[len] = static_cast<uint8_t>(litlen_len[symbol] + LENGTH_EXTRA[slot]);
	}
	uint8_t *out = out_ptr;
	uint64_t acc = bit_acc;
	uint32_t count = bit_count;
	const uint32_t *const token_end = tokens.get() + num_tokens;
	for (const uint32_t *t = tokens.get(); t != token_end; t++) {
		uint32_t token = *t;
		if (token & TOKEN_MATCH) {
			uint32_t len = (token & 0xFF) + 3;
			uint32_t dist = ((token >> 8) & 0x7FFF) + 1;
			acc |= static_cast<uint64_t>(length_codeword[len]) << count;
			count += length_bits[len];
			uint32_t slot = DistSlot(dist);
			uint64_t dist_value = dist_code[slot] | (static_cast<uint64_t>(dist - DIST_BASE[slot]) << dist_len[slot]);
			acc |= dist_value << count;
			count += dist_len[slot] + DIST_EXTRA[slot];
		} else {
			acc |= static_cast<uint64_t>(litlen_code[token]) << count;
			count += litlen_len[token];
		}
		StoreLE64(out, acc);
		uint32_t bytes = count >> 3;
		out += bytes;
		acc >>= bytes * 8;
		count &= 7;
	}
	// end of block
	acc |= static_cast<uint64_t>(litlen_code[256]) << count;
	count += litlen_len[256];
	StoreLE64(out, acc);
	uint32_t bytes = count >> 3;
	out += bytes;
	acc >>= bytes * 8;
	count &= 7;
	out_ptr = out;
	bit_acc = acc;
	bit_count = count;
}

void DeflateCompressor::Impl::EndOfStream() {
	Reserve(16);
	AlignToByte();
}

void DeflateCompressor::Impl::StreamWrite(const uint8_t *input, idx_t size) {
	if (!input_buf) {
		input_buf = make_unsafe_uniq_array_uninitialized<uint8_t>(WINDOW_SIZE + SEGMENT_SIZE);
	}
	while (size > 0) {
		idx_t chunk = std::min<idx_t>(size, WINDOW_SIZE + SEGMENT_SIZE - input_fill);
		memcpy(input_buf.get() + input_fill, input, chunk);
		input_fill += chunk;
		input += chunk;
		size -= chunk;
		if (input_fill == WINDOW_SIZE + SEGMENT_SIZE) {
			StreamProcess(false);
		}
	}
}

void DeflateCompressor::Impl::StreamProcess(bool final) {
	Process(input_buf.get(), static_cast<uint32_t>(input_history), static_cast<uint32_t>(input_fill), final);
	if (final) {
		return;
	}
	// keep the last window of data as history for the next segment
	idx_t keep = std::min<idx_t>(input_fill, WINDOW_SIZE);
	idx_t shift = input_fill - keep;
	memmove(input_buf.get(), input_buf.get() + shift, keep);
	bias += static_cast<uint32_t>(shift);
	input_fill = keep;
	input_history = keep;
	if (bias >= POSITION_LIMIT) {
		ResetMatchFinder();
	}
}

DeflateCompressor::DeflateCompressor(int level) : impl(make_uniq<Impl>(level)) {
}

DeflateCompressor::~DeflateCompressor() {
}

idx_t DeflateCompressor::MaxCompressedSize(idx_t input_size) {
	return input_size + (input_size >> 11) + 128;
}

idx_t DeflateCompressor::Compress(const uint8_t *input, idx_t input_size, uint8_t *out) {
	auto &s = *impl;
	s.external_out = true;
	s.out_ptr = out;
	s.bit_acc = 0;
	s.bit_count = 0;
	idx_t offset = 0;
	do {
		idx_t size = std::min<idx_t>(input_size - offset, ONE_SHOT_SEGMENT_SIZE);
		bool final = offset + size == input_size;
		s.ResetMatchFinder();
		s.Process(input + offset, 0, static_cast<uint32_t>(size), final);
		offset += size;
	} while (offset < input_size);
	s.AlignToByte();
	return static_cast<idx_t>(s.out_ptr - out);
}

void DeflateCompressor::Write(const uint8_t *input, idx_t input_size) {
	auto &s = *impl;
	if (!s.out_ptr) {
		s.Reserve(0);
		s.out_ptr = s.out_buf.get();
	}
	s.StreamWrite(input, input_size);
}

void DeflateCompressor::Finish() {
	auto &s = *impl;
	if (s.finished) {
		return;
	}
	if (!s.out_ptr) {
		s.Reserve(0);
		s.out_ptr = s.out_buf.get();
	}
	if (!s.input_buf) {
		s.input_buf = make_unsafe_uniq_array_uninitialized<uint8_t>(WINDOW_SIZE + SEGMENT_SIZE);
	}
	s.StreamProcess(true);
	s.EndOfStream();
	s.finished = true;
}

uint8_t *DeflateCompressor::Output() {
	return impl->out_buf.get();
}

idx_t DeflateCompressor::OutputSize() const {
	return impl->out_ptr ? impl->OutputPosition() : 0;
}

void DeflateCompressor::ClearOutput() {
	if (impl->out_ptr) {
		impl->out_ptr = impl->out_buf.get();
	}
}

} // namespace duckdb
