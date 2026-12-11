#include "duckdb/common/gzip/deflate.hpp"
#include "duckdb/common/gzip/deflate_internal.hpp"
#include "duckdb/common/helper.hpp"

#include <cstring>

namespace duckdb {

using namespace deflate_internal; // NOLINT

namespace {

//===--------------------------------------------------------------------===//
// Decode table entries
//===--------------------------------------------------------------------===//
// bits 0-7:   number of bits to consume (codeword length + extra bits)
// bits 8-11:  codeword length (to locate the extra bits)
// bits 12-15: flags
// bits 16-30: base value / subtable offset / literal
// bit 31:     literal
constexpr uint32_t ENTRY_LITERAL = 0x80000000U;
constexpr uint32_t ENTRY_EXCEPTIONAL = 0x8000U;
constexpr uint32_t ENTRY_SUBTABLE = 0x4000U;
constexpr uint32_t ENTRY_END_OF_BLOCK = 0x2000U;
constexpr uint32_t ENTRY_INVALID = 0x1000U;
//! flags used by the precode table only
constexpr uint32_t PRECODE_REPEAT = 0x2000U;
constexpr uint32_t PRECODE_ZEROS = 0x4000U;

constexpr uint32_t LITLEN_TABLE_BITS = 11;
constexpr uint32_t DIST_TABLE_BITS = 8;
constexpr uint32_t PRECODE_TABLE_BITS = 7;
constexpr uint32_t LITLEN_MASK = (1U << LITLEN_TABLE_BITS) - 1;
constexpr uint32_t DIST_MASK = (1U << DIST_TABLE_BITS) - 1;

//! Bytes that an iteration of the fast loop can write at most (literals, a match and word-copy overshoot)
constexpr idx_t FAST_LOOP_OUTPUT_MARGIN = 2 + 258 + 24;
//! Bytes that an iteration of the fast loop can read at most (two 8-byte refills)
constexpr idx_t FAST_LOOP_INPUT_MARGIN = 16;

inline uint32_t MakeEntry(uint32_t symbol_entry, uint32_t codeword_length) {
	// symbol entries hold the extra bit count in the low bits
	return (symbol_entry & 0xFFFFF000U) | (codeword_length << 8) | (codeword_length + (symbol_entry & 0x1F));
}

//! Builds a decode table for a canonical Huffman code. Returns false if the code is over-subscribed, incomplete
//! (unless allowed) or does not fit in capacity.
bool BuildDecodeTable(uint32_t *table, uint32_t capacity, uint32_t root_bits, const uint8_t *lens, uint32_t num_symbols,
                      const uint32_t *symbol_entries, bool allow_incomplete) {
	uint32_t count[MAX_CODEWORD_LENGTH + 1];
	memset(count, 0, sizeof(count));
	for (uint32_t i = 0; i < num_symbols; i++) {
		count[lens[i]]++;
	}
	count[0] = 0;
	int32_t left = 1;
	uint32_t used_symbols = 0;
	for (uint32_t len = 1; len <= MAX_CODEWORD_LENGTH; len++) {
		left <<= 1;
		left -= static_cast<int32_t>(count[len]);
		if (left < 0) {
			return false;
		}
		used_symbols += count[len];
	}
	if (left > 0) {
		// the only incomplete codes we accept are a lone codeword of length 1 and an empty code
		bool lone_code = used_symbols == 1 && count[1] == 1;
		if (!allow_incomplete || (used_symbols != 0 && !lone_code)) {
			return false;
		}
	}

	uint32_t offsets[MAX_CODEWORD_LENGTH + 2];
	offsets[1] = 0;
	for (uint32_t len = 1; len <= MAX_CODEWORD_LENGTH; len++) {
		offsets[len + 1] = offsets[len] + count[len];
	}
	uint16_t sorted[288];
	for (uint32_t i = 0; i < num_symbols; i++) {
		if (lens[i]) {
			sorted[offsets[lens[i]]++] = static_cast<uint16_t>(i);
		}
	}

	const uint32_t root_size = 1U << root_bits;
	const uint32_t root_mask = root_size - 1;
	for (uint32_t i = 0; i < root_size; i++) {
		table[i] = ENTRY_EXCEPTIONAL | ENTRY_INVALID;
	}

	uint32_t next_free = root_size;
	uint32_t code = 0;
	uint32_t sorted_idx = 0;
	uint32_t subtable_prefix = 0xFFFFFFFFU;
	uint32_t subtable_start = 0;
	uint32_t subtable_bits = 0;
	for (uint32_t len = 1; len <= MAX_CODEWORD_LENGTH; len++) {
		for (; count[len] > 0; count[len]--) {
			auto symbol = sorted[sorted_idx++];
			auto symbol_entry = symbol_entries[symbol];
			auto reversed = ReverseCodeBits(code++, len);
			if (len <= root_bits) {
				auto entry = MakeEntry(symbol_entry, len);
				for (uint32_t i = reversed; i < root_size; i += 1U << len) {
					table[i] = entry;
				}
				continue;
			}
			auto prefix = reversed & root_mask;
			if (prefix != subtable_prefix) {
				// start a new subtable: size it to fit all remaining codewords with this prefix
				uint32_t bits = len - root_bits;
				int32_t space = 1 << bits;
				while (bits + root_bits < MAX_CODEWORD_LENGTH) {
					space -= static_cast<int32_t>(count[bits + root_bits]);
					if (space <= 0) {
						break;
					}
					bits++;
					space <<= 1;
				}
				subtable_prefix = prefix;
				subtable_start = next_free;
				subtable_bits = bits;
				next_free += 1U << bits;
				if (next_free > capacity) {
					return false;
				}
				for (uint32_t i = 0; i < (1U << bits); i++) {
					table[subtable_start + i] = ENTRY_EXCEPTIONAL | ENTRY_INVALID;
				}
				table[prefix] = ENTRY_EXCEPTIONAL | ENTRY_SUBTABLE | (subtable_start << 16) | (bits << 8) | root_bits;
			}
			auto sub_len = len - root_bits;
			auto entry = MakeEntry(symbol_entry, sub_len);
			for (uint32_t i = reversed >> root_bits; i < (1U << subtable_bits); i += 1U << sub_len) {
				table[subtable_start + i] = entry;
			}
		}
		code <<= 1;
	}
	return true;
}

struct StaticTables {
	uint32_t litlen_symbols[288];
	uint32_t dist_symbols[32];
	uint32_t precode_symbols[19];
	uint32_t fixed_litlen[1U << LITLEN_TABLE_BITS];
	uint32_t fixed_dist[1U << DIST_TABLE_BITS];

	StaticTables() {
		for (uint32_t i = 0; i < 256; i++) {
			litlen_symbols[i] = ENTRY_LITERAL | (i << 16);
		}
		litlen_symbols[256] = ENTRY_EXCEPTIONAL | ENTRY_END_OF_BLOCK;
		for (uint32_t i = 0; i < 29; i++) {
			litlen_symbols[257 + i] = (static_cast<uint32_t>(LENGTH_BASE[i]) << 16) | LENGTH_EXTRA[i];
		}
		litlen_symbols[286] = litlen_symbols[287] = ENTRY_EXCEPTIONAL | ENTRY_INVALID;
		for (uint32_t i = 0; i < 30; i++) {
			dist_symbols[i] = (static_cast<uint32_t>(DIST_BASE[i]) << 16) | DIST_EXTRA[i];
		}
		dist_symbols[30] = dist_symbols[31] = ENTRY_EXCEPTIONAL | ENTRY_INVALID;
		for (uint32_t i = 0; i < 16; i++) {
			precode_symbols[i] = i << 16;
		}
		precode_symbols[16] = PRECODE_REPEAT | (3U << 16) | 2;
		precode_symbols[17] = PRECODE_ZEROS | (3U << 16) | 3;
		precode_symbols[18] = PRECODE_ZEROS | (11U << 16) | 7;

		uint8_t lens[288];
		for (uint32_t i = 0; i < 288; i++) {
			lens[i] = i < 144 ? 8 : i < 256 ? 9 : i < 280 ? 7 : 8;
		}
		BuildDecodeTable(fixed_litlen, 1U << LITLEN_TABLE_BITS, LITLEN_TABLE_BITS, lens, 288, litlen_symbols, false);
		memset(lens, 5, 32);
		BuildDecodeTable(fixed_dist, 1U << DIST_TABLE_BITS, DIST_TABLE_BITS, lens, 32, dist_symbols, false);
	}
};

const StaticTables &GetStaticTables() {
	static const StaticTables tables;
	return tables;
}

} // namespace

DeflateDecompressor::DeflateDecompressor(bool streaming_p) : streaming(streaming_p) {
}

DeflateDecompressor::~DeflateDecompressor() {
}

void DeflateDecompressor::Reset() {
	state = State::BLOCK_HEADER;
	final_block = false;
	bitbuf = 0;
	bitcount = 0;
	length = 0;
	match_dist = 0;
	error = nullptr;
	window_size = 0;
	stream_origin = nullptr;
	stream_next = nullptr;
}

InflateStatus DeflateDecompressor::Fail(const char *message) {
	state = State::FAILED;
	error = message;
	return InflateStatus::DATA_ERROR;
}

bool DeflateDecompressor::BuildDynamicTables() {
	auto &tables = GetStaticTables();
	if (lens[256] == 0) {
		error = "invalid literal/length code: missing end-of-block";
		return false;
	}
	if (!BuildDecodeTable(dynamic_litlen_table, LITLEN_TABLE_CAPACITY, LITLEN_TABLE_BITS, lens, num_litlen,
	                      tables.litlen_symbols, true)) {
		error = "invalid literal/length code lengths";
		return false;
	}
	if (!BuildDecodeTable(dynamic_dist_table, DIST_TABLE_CAPACITY, DIST_TABLE_BITS, lens + num_litlen, num_dist,
	                      tables.dist_symbols, true)) {
		error = "invalid distance code lengths";
		return false;
	}
	litlen_table = dynamic_litlen_table;
	dist_table = dynamic_dist_table;
	return true;
}

void DeflateDecompressor::SaveWindow(const uint8_t *out_base, const uint8_t *out_end) {
	if (!window) {
		window = make_unsafe_uniq_array_uninitialized<uint8_t>(WINDOW_SIZE);
	}
	idx_t written = static_cast<idx_t>(out_end - out_base);
	if (written >= WINDOW_SIZE) {
		memcpy(window.get(), out_end - WINDOW_SIZE, WINDOW_SIZE);
		window_size = WINDOW_SIZE;
		return;
	}
	idx_t keep = window_size < WINDOW_SIZE - written ? window_size : WINDOW_SIZE - written;
	if (keep > 0 && keep != window_size) {
		memmove(window.get(), window.get() + window_size - keep, keep);
	}
	if (written > 0) {
		memcpy(window.get() + keep, out_base, written);
	}
	window_size = keep + written;
}

InflateStatus DeflateDecompressor::Inflate(const uint8_t *&in_ref, const uint8_t *in_end, uint8_t *&out_ref,
                                           uint8_t *out_end) {
	if (state == State::FAILED) {
		return InflateStatus::DATA_ERROR;
	}
	if (!streaming) {
		if (!stream_origin) {
			stream_origin = out_ref;
		} else if (out_ref != stream_next) {
			return Fail("non-streaming output must continue where the previous call stopped");
		}
	}
	const uint8_t *in = in_ref;
	const uint8_t *const in_base = in;
	uint8_t *out = out_ref;
	// matches may reference all earlier output of the stream in non-streaming mode
	uint8_t *const out_base = streaming ? out : stream_origin;
	uint64_t bb = bitbuf;
	uint32_t bc = bitcount;
	InflateStatus result = InflateStatus::NEED_INPUT;
	const char *fail_message = nullptr;

#define INFLATE_CONSUME(n)                                                                                             \
	do {                                                                                                               \
		bb >>= (n);                                                                                                    \
		bc -= (n);                                                                                                     \
	} while (0)

#define INFLATE_NEED(n)                                                                                                \
	do {                                                                                                               \
		while (bc < (n) && in < in_end) {                                                                              \
			bb |= static_cast<uint64_t>(*in++) << bc;                                                                  \
			bc += 8;                                                                                                   \
		}                                                                                                              \
		if (bc < (n)) {                                                                                                \
			result = InflateStatus::NEED_INPUT;                                                                        \
			goto done;                                                                                                 \
		}                                                                                                              \
	} while (0)

#define INFLATE_SLOW_REFILL()                                                                                          \
	do {                                                                                                               \
		while (bc < 56 && in < in_end) {                                                                               \
			bb |= static_cast<uint64_t>(*in++) << bc;                                                                  \
			bc += 8;                                                                                                   \
		}                                                                                                              \
	} while (0)

#define INFLATE_FAIL(message)                                                                                          \
	do {                                                                                                               \
		fail_message = (message);                                                                                      \
		goto failed;                                                                                                   \
	} while (0)

	for (;;) {
		switch (state) {
		case State::BLOCK_HEADER: {
			INFLATE_NEED(3);
			final_block = bb & 1;
			uint32_t type = (bb >> 1) & 3;
			INFLATE_CONSUME(3);
			if (type == 0) {
				INFLATE_CONSUME(bc & 7);
				state = State::STORED_LENGTH;
			} else if (type == 1) {
				auto &tables = GetStaticTables();
				litlen_table = tables.fixed_litlen;
				dist_table = tables.fixed_dist;
				state = State::BLOCK_SYMBOLS;
			} else if (type == 2) {
				state = State::DYNAMIC_COUNTS;
			} else {
				INFLATE_FAIL("invalid block type");
			}
			break;
		}
		case State::STORED_LENGTH: {
			INFLATE_NEED(32);
			uint32_t len = bb & 0xFFFF;
			uint32_t nlen = (bb >> 16) & 0xFFFF;
			if ((len ^ nlen) != 0xFFFF) {
				INFLATE_FAIL("invalid stored block lengths");
			}
			INFLATE_CONSUME(32);
			length = len;
			state = State::STORED_COPY;
			break;
		}
		case State::STORED_COPY: {
			// bytes that are still in the bit buffer come first
			while (length > 0 && bc >= 8 && out < out_end) {
				*out++ = static_cast<uint8_t>(bb);
				INFLATE_CONSUME(8);
				length--;
			}
			if (length > 0) {
				if (bc >= 8) {
					result = InflateStatus::NEED_OUTPUT;
					goto done;
				}
				idx_t n = length;
				if (n > static_cast<idx_t>(in_end - in)) {
					n = static_cast<idx_t>(in_end - in);
				}
				if (n > static_cast<idx_t>(out_end - out)) {
					n = static_cast<idx_t>(out_end - out);
				}
				if (n > 0) {
					memcpy(out, in, n);
					in += n;
					out += n;
					length -= static_cast<uint32_t>(n);
				}
				if (length > 0) {
					result = out == out_end ? InflateStatus::NEED_OUTPUT : InflateStatus::NEED_INPUT;
					goto done;
				}
			}
			state = final_block ? State::FINISH : State::BLOCK_HEADER;
			break;
		}
		case State::DYNAMIC_COUNTS: {
			INFLATE_NEED(14);
			num_litlen = (bb & 31) + 257;
			num_dist = ((bb >> 5) & 31) + 1;
			num_precode = ((bb >> 10) & 15) + 4;
			INFLATE_CONSUME(14);
			if (num_litlen > 286 || num_dist > 30) {
				INFLATE_FAIL("too many length or distance symbols");
			}
			memset(lens, 0, 19);
			header_index = 0;
			state = State::DYNAMIC_PRECODE;
			break;
		}
		case State::DYNAMIC_PRECODE: {
			while (header_index < num_precode) {
				INFLATE_NEED(3);
				lens[PRECODE_ORDER[header_index++]] = static_cast<uint8_t>(bb & 7);
				INFLATE_CONSUME(3);
			}
			if (!BuildDecodeTable(precode_table, 128, PRECODE_TABLE_BITS, lens, 19, GetStaticTables().precode_symbols,
			                      false)) {
				INFLATE_FAIL("invalid code lengths set");
			}
			header_index = 0;
			state = State::DYNAMIC_LENGTHS;
			break;
		}
		case State::DYNAMIC_LENGTHS: {
			const uint32_t total = num_litlen + num_dist;
			while (header_index < total) {
				INFLATE_SLOW_REFILL();
				uint32_t entry = precode_table[bb & ((1U << PRECODE_TABLE_BITS) - 1)];
				if (entry & ENTRY_INVALID) {
					if (bc < PRECODE_TABLE_BITS) {
						result = InflateStatus::NEED_INPUT;
						goto done;
					}
					INFLATE_FAIL("invalid code length code");
				}
				uint32_t bits = entry & 0xFF;
				if (bits > bc) {
					result = InflateStatus::NEED_INPUT;
					goto done;
				}
				uint32_t value =
				    (entry >> 16) + static_cast<uint32_t>((bb & ((1U << bits) - 1)) >> ((entry >> 8) & 15));
				INFLATE_CONSUME(bits);
				if (entry & (PRECODE_REPEAT | PRECODE_ZEROS)) {
					uint8_t fill = 0;
					if (entry & PRECODE_REPEAT) {
						if (header_index == 0) {
							INFLATE_FAIL("invalid bit length repeat");
						}
						fill = lens[header_index - 1];
					}
					if (header_index + value > total) {
						INFLATE_FAIL("invalid bit length repeat");
					}
					memset(lens + header_index, fill, value);
					header_index += value;
				} else {
					lens[header_index++] = static_cast<uint8_t>(value);
				}
			}
			if (!BuildDynamicTables()) {
				INFLATE_FAIL(error);
			}
			state = State::BLOCK_SYMBOLS;
			break;
		}
		case State::BLOCK_SYMBOLS: {
			const uint32_t *const ll = litlen_table;
			const uint32_t *const dt = dist_table;
			bool end_of_block = false;
			if (static_cast<idx_t>(in_end - in) > FAST_LOOP_INPUT_MARGIN &&
			    static_cast<idx_t>(out_end - out) > FAST_LOOP_OUTPUT_MARGIN) {
				const uint8_t *const in_fast_end = in_end - FAST_LOOP_INPUT_MARGIN;
				uint8_t *const out_fast_end = out_end - FAST_LOOP_OUTPUT_MARGIN;
				while (in < in_fast_end && out < out_fast_end) {
					bb |= LoadLE64(in) << bc;
					in += (63 - bc) >> 3;
					bc |= 56;

					uint32_t entry = ll[bb & LITLEN_MASK];
					if (entry & ENTRY_LITERAL) {
						INFLATE_CONSUME(entry & 0xFF);
						uint32_t literal = entry >> 16;
						entry = ll[bb & LITLEN_MASK];
						if (entry & ENTRY_LITERAL) {
							INFLATE_CONSUME(entry & 0xFF);
							out[0] = static_cast<uint8_t>(literal);
							out[1] = static_cast<uint8_t>(entry >> 16);
							out += 2;
							continue;
						}
						*out++ = static_cast<uint8_t>(literal);
					}
					if (entry & ENTRY_EXCEPTIONAL) {
						if (entry & ENTRY_SUBTABLE) {
							INFLATE_CONSUME(entry & 0xFF);
							entry = ll[(entry >> 16) + (bb & ((1U << ((entry >> 8) & 15)) - 1))];
							if (entry & ENTRY_LITERAL) {
								INFLATE_CONSUME(entry & 0xFF);
								*out++ = static_cast<uint8_t>(entry >> 16);
								continue;
							}
						}
						if (entry & ENTRY_EXCEPTIONAL) {
							if (entry & ENTRY_END_OF_BLOCK) {
								INFLATE_CONSUME(entry & 0xFF);
								end_of_block = true;
								break;
							}
							INFLATE_FAIL("invalid literal/length code");
						}
					}

					// length
					uint32_t bits = entry & 0xFF;
					uint32_t match_len =
					    (entry >> 16) + static_cast<uint32_t>((bb & ((1U << bits) - 1)) >> ((entry >> 8) & 15));
					INFLATE_CONSUME(bits);

					bb |= LoadLE64(in) << bc;
					in += (63 - bc) >> 3;
					bc |= 56;

					entry = dt[bb & DIST_MASK];
					if (entry & ENTRY_EXCEPTIONAL) {
						if (entry & ENTRY_SUBTABLE) {
							INFLATE_CONSUME(entry & 0xFF);
							entry = dt[(entry >> 16) + (bb & ((1U << ((entry >> 8) & 15)) - 1))];
						}
						if (entry & ENTRY_EXCEPTIONAL) {
							INFLATE_FAIL("invalid distance code");
						}
					}
					bits = entry & 0xFF;
					uint32_t dist =
					    (entry >> 16) + static_cast<uint32_t>((bb & ((1U << bits) - 1)) >> ((entry >> 8) & 15));
					INFLATE_CONSUME(bits);

					idx_t written = static_cast<idx_t>(out - out_base);
					if (dist > written) {
						if (dist > written + window_size) {
							INFLATE_FAIL("invalid distance too far back");
						}
						for (uint32_t i = 0; i < match_len; i++) {
							idx_t pos = written + i;
							out[i] = dist <= pos ? out_base[pos - dist] : window[window_size - (dist - pos)];
						}
						out += match_len;
						continue;
					}
					const uint8_t *src = out - dist;
					uint8_t *dst = out;
					out += match_len;
					if (dist >= 8) {
						do {
							memcpy(dst, src, 8);
							dst += 8;
							src += 8;
						} while (dst < out);
					} else if (dist == 1) {
						memset(dst, *src, match_len);
					} else {
						// periodic data: copy the first bytes one by one, then continue with a word-sized period
						uint32_t head = match_len < 16 ? match_len : 16;
						for (uint32_t i = 0; i < head; i++) {
							dst[i] = src[i];
						}
						if (match_len > 16) {
							uint32_t period = dist * ((7 + dist) / dist);
							dst += 16;
							src = dst - period;
							do {
								memcpy(dst, src, 8);
								dst += 8;
								src += 8;
							} while (dst < out);
						}
					}
				}
				// drop the bits that were prefetched beyond bitcount
				bb &= (static_cast<uint64_t>(1) << bc) - 1;
			}
			if (end_of_block) {
				state = final_block ? State::FINISH : State::BLOCK_HEADER;
				break;
			}
			// decode a single symbol with full bounds checking
			INFLATE_SLOW_REFILL();
			uint32_t entry = ll[bb & LITLEN_MASK];
			uint32_t used = 0;
			uint64_t peek = bb;
			if (entry & ENTRY_SUBTABLE) {
				used = entry & 0xFF;
				if (used > bc) {
					result = InflateStatus::NEED_INPUT;
					goto done;
				}
				peek = bb >> used;
				entry = ll[(entry >> 16) + (peek & ((1U << ((entry >> 8) & 15)) - 1))];
			}
			if ((entry & ENTRY_INVALID) && (entry & ENTRY_EXCEPTIONAL)) {
				if (bc < MAX_CODEWORD_LENGTH) {
					result = InflateStatus::NEED_INPUT;
					goto done;
				}
				INFLATE_FAIL("invalid literal/length code");
			}
			uint32_t bits = entry & 0xFF;
			if (used + bits > bc) {
				result = InflateStatus::NEED_INPUT;
				goto done;
			}
			if (entry & ENTRY_END_OF_BLOCK) {
				INFLATE_CONSUME(used + bits);
				state = final_block ? State::FINISH : State::BLOCK_HEADER;
				break;
			}
			if (entry & ENTRY_LITERAL) {
				if (out == out_end) {
					result = InflateStatus::NEED_OUTPUT;
					goto done;
				}
				*out++ = static_cast<uint8_t>(entry >> 16);
				INFLATE_CONSUME(used + bits);
				break;
			}
			length = (entry >> 16) + static_cast<uint32_t>((peek & ((1U << bits) - 1)) >> ((entry >> 8) & 15));
			INFLATE_CONSUME(used + bits);

			match_dist = 0;
			state = State::MATCH_COPY;
			break;
		}
		case State::MATCH_COPY: {
			if (match_dist == 0) {
				// the distance code is still pending
				INFLATE_SLOW_REFILL();
				uint32_t entry = dist_table[bb & DIST_MASK];
				uint32_t used = 0;
				uint64_t peek = bb;
				if (entry & ENTRY_SUBTABLE) {
					used = entry & 0xFF;
					if (used > bc) {
						result = InflateStatus::NEED_INPUT;
						goto done;
					}
					peek = bb >> used;
					entry = dist_table[(entry >> 16) + (peek & ((1U << ((entry >> 8) & 15)) - 1))];
				}
				if (entry & ENTRY_EXCEPTIONAL) {
					if (bc < MAX_CODEWORD_LENGTH) {
						result = InflateStatus::NEED_INPUT;
						goto done;
					}
					INFLATE_FAIL("invalid distance code");
				}
				uint32_t bits = entry & 0xFF;
				if (used + bits > bc) {
					result = InflateStatus::NEED_INPUT;
					goto done;
				}
				match_dist = (entry >> 16) + static_cast<uint32_t>((peek & ((1U << bits) - 1)) >> ((entry >> 8) & 15));
				INFLATE_CONSUME(used + bits);
			}
			idx_t written = static_cast<idx_t>(out - out_base);
			if (match_dist > written + window_size) {
				INFLATE_FAIL("invalid distance too far back");
			}
			idx_t n = length;
			if (n > static_cast<idx_t>(out_end - out)) {
				n = static_cast<idx_t>(out_end - out);
			}
			for (idx_t i = 0; i < n; i++) {
				idx_t pos = written + i;
				out[i] = match_dist <= pos ? out_base[pos - match_dist] : window[window_size - (match_dist - pos)];
			}
			out += n;
			length -= static_cast<uint32_t>(n);
			if (length > 0) {
				result = InflateStatus::NEED_OUTPUT;
				goto done;
			}
			match_dist = 0;
			state = State::BLOCK_SYMBOLS;
			break;
		}
		case State::FINISH: {
			// drop the padding bits and hand back the bytes that were read ahead
			INFLATE_CONSUME(bc & 7);
			idx_t unread = bc >> 3;
			if (unread > static_cast<idx_t>(in - in_base)) {
				unread = static_cast<idx_t>(in - in_base);
			}
			in -= unread;
			bb = 0;
			bc = 0;
			state = State::DONE;
			break;
		}
		case State::DONE:
			result = InflateStatus::STREAM_END;
			goto done;
		case State::FAILED:
			result = InflateStatus::DATA_ERROR;
			goto done;
		}
	}

failed:
	state = State::FAILED;
	error = fail_message;
	result = InflateStatus::DATA_ERROR;

done:
	if (bc < 64) {
		bb &= (static_cast<uint64_t>(1) << bc) - 1;
	}
	if (result == InflateStatus::NEED_OUTPUT) {
		// hand back whole bytes that were read ahead during this call
		idx_t unread = bc >> 3;
		if (unread > static_cast<idx_t>(in - in_base)) {
			unread = static_cast<idx_t>(in - in_base);
		}
		in -= unread;
		bc -= static_cast<uint32_t>(unread) * 8;
		bb &= (static_cast<uint64_t>(1) << bc) - 1;
	}
	bitbuf = bb;
	bitcount = bc;
	if (streaming) {
		SaveWindow(out_ref, out);
	} else {
		stream_next = out;
	}
	in_ref = in;
	out_ref = out;
	return result;

#undef INFLATE_CONSUME
#undef INFLATE_NEED
#undef INFLATE_SLOW_REFILL
#undef INFLATE_FAIL
}

} // namespace duckdb
