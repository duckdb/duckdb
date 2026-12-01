#include "catch.hpp"
#include "duckdb/common/gzip/deflate.hpp"
#include "duckdb/common/gzip/deflate_internal.hpp"
#include "duckdb/common/gzip/gzip_stream.hpp"

#include <algorithm>
#include <string>
#include <vector>

using namespace duckdb; // NOLINT

namespace {

using Bytes = std::vector<uint8_t>;

//! Deterministic generator, so that the reference data of the test vectors can be recreated
struct TestRandom {
	explicit TestRandom(uint32_t seed) : x(seed) {
	}
	uint32_t Next() {
		x = (x * 1103515245U + 12345U) & 0x7FFFFFFFU;
		return x >> 16;
	}
	uint32_t x;
};

Bytes FromHex(const std::string &hex) {
	Bytes result;
	for (idx_t i = 0; i + 1 < hex.size(); i += 2) {
		result.push_back(static_cast<uint8_t>(std::stoi(hex.substr(i, 2), nullptr, 16)));
	}
	return result;
}

Bytes GenerateText(idx_t word_count = 120) {
	static const char *words[] = {"alpha", "beta", "gamma", "delta", "epsilon",
	                              "zeta",  "eta",  "theta", "iota",  "kappa"};
	TestRandom r(1);
	std::string text;
	for (idx_t i = 0; i < word_count; i++) {
		text += (i > 0 ? " " : "");
		text += words[r.Next() % 10];
	}
	return Bytes(text.begin(), text.end());
}

Bytes GenerateSkewed() {
	static const uint8_t table[12] = {0, 0, 0, 0, 0, 0, 0, 1, 1, 2, 3, 255};
	TestRandom r(2);
	Bytes result;
	for (idx_t i = 0; i < 500; i++) {
		result.push_back(table[r.Next() % 12]);
	}
	return result;
}

Bytes GenerateRandom(idx_t size, uint32_t seed = 3) {
	TestRandom r(seed);
	Bytes result;
	for (idx_t i = 0; i < size; i++) {
		result.push_back(static_cast<uint8_t>(r.Next() & 255));
	}
	return result;
}

//! Streams through input/output buffers of the given sizes. Returns false if the stream is invalid.
bool StreamInflate(const Bytes &compressed, Bytes &result, idx_t in_chunk, idx_t out_chunk, idx_t trailing = 0,
                   bool check_trailing = true) {
	DeflateDecompressor decompressor(true);
	Bytes out_buffer(out_chunk);
	idx_t position = 0;
	const uint8_t *in = compressed.data();
	const uint8_t *in_end = in;
	result.clear();
	auto status = InflateStatus::NEED_INPUT;
	while (true) {
		// pending output can be decoded without further input
		if (in == in_end && status != InflateStatus::NEED_OUTPUT) {
			if (position == compressed.size()) {
				return false;
			}
			auto n = std::min<idx_t>(in_chunk, compressed.size() - position);
			in = compressed.data() + position;
			in_end = in + n;
			position += n;
		}
		auto out = out_buffer.data();
		status = decompressor.Inflate(in, in_end, out, out_buffer.data() + out_chunk);
		result.insert(result.end(), out_buffer.data(), out);
		if (status == InflateStatus::DATA_ERROR) {
			return false;
		}
		if (status == InflateStatus::STREAM_END) {
			// input following the stream must not be consumed
			if (check_trailing) {
				REQUIRE(static_cast<idx_t>(in_end - in) + (compressed.size() - position) == trailing);
			}
			return true;
		}
	}
}

bool OneShotInflate(const Bytes &compressed, Bytes &result, idx_t output_size) {
	DeflateDecompressor decompressor(false);
	result.resize(output_size);
	const uint8_t *in = compressed.data();
	uint8_t *out = result.data();
	auto status = decompressor.Inflate(in, in + compressed.size(), out, out + output_size);
	result.resize(static_cast<idx_t>(out - result.data()));
	return status == InflateStatus::STREAM_END;
}

Bytes Compress(const Bytes &input, int level) {
	DeflateCompressor compressor(level);
	Bytes out(DeflateCompressor::MaxCompressedSize(input.size()));
	auto size = compressor.Compress(input.data(), input.size(), out.data());
	REQUIRE(size <= out.size());
	out.resize(size);
	return out;
}

Bytes CompressStreaming(const Bytes &input, int level, idx_t write_size) {
	DeflateCompressor compressor(level);
	Bytes out;
	for (idx_t pos = 0; pos < input.size(); pos += write_size) {
		compressor.Write(input.data() + pos, std::min<idx_t>(write_size, input.size() - pos));
		out.insert(out.end(), compressor.Output(), compressor.Output() + compressor.OutputSize());
		compressor.ClearOutput();
	}
	compressor.Finish();
	out.insert(out.end(), compressor.Output(), compressor.Output() + compressor.OutputSize());
	return out;
}

struct TestVector {
	const char *name;
	const char *hex;
};

// raw deflate streams produced by zlib (stored, fixed, empty, dynamic, skewed dynamic, stored random data)
const TestVector TEST_VECTORS[] = {
    {"stored", "010b00f4ff68656c6c6f20776f726c64"},
    {"fixed", "cb48cdc9c957c8402701"},
    {"empty", "0300"},
    {"dynamic",
     "6d52d10ec32008fc157f0d32b29ad9d5647df2eb57398c60fb50821cde1dd87c9c94720f2f29576c7205eee1dc7aa452374a1f"
     "aa95d29bf69d52afe28c0ea9bf5c8eaf75ea7d50a109b9b5daa77aabd2e0d19282536f60cd1f003f30409283da945c0db9a2090"
     "61a8c156be8534aa460436cb2cccef72d0156025c4261584293c2f78125eceec918f2f5f558fc5278c2ce70d8b3d158c959e6f"
     "938c1034601d086d034131ed8fd724ffb5618a99be10f"},
    {"skewed",
     "45510912c4300812fcff9b5d8e7436d3315501a9c5e8dccc9eef8322303b39cb4bfb76400637ad402004dccc5108ba8942a8e704"
     "27f614d3c346004ac2c778223aad89f95558cd9f107986d6633b6fbadbb8a79d142e89d72f3857af746ee5035cd826502f9ea3d"
     "2be366dd890ca723a2cc6b7336c21c97eeeddb3a4d890213c501c3e73b1cf9074eb4505defdbf9f783a1b864d7a654058e0d640"
     "ec7dabe07374b3597625b4785a287fc776ca4be40f"},
    {"stored_random",
     "015000afff53c37d788eb44db7482f6d463d19e570244cbba0e358fc7874fa8cb1955cafb5321253fe93d1232c53c37d78"
     "8eb44db7482f6d463d19e570244cbba0e358fc7874fa8cb1955cafb5321253fe93d1232c"},
};

Bytes VectorReference(const std::string &name) {
	if (name == "stored") {
		return Bytes {'h', 'e', 'l', 'l', 'o', ' ', 'w', 'o', 'r', 'l', 'd'};
	}
	if (name == "fixed") {
		std::string s = "hello hello hello hello";
		return Bytes(s.begin(), s.end());
	}
	if (name == "dynamic") {
		return GenerateText();
	}
	if (name == "skewed") {
		return GenerateSkewed();
	}
	if (name == "stored_random") {
		auto half = GenerateRandom(40);
		half.insert(half.end(), half.begin(), half.end());
		return half;
	}
	return Bytes();
}

} // namespace

TEST_CASE("CRC32 matches the reference value", "[gzip]") {
	const char *check = "123456789";
	REQUIRE(GZipCRC32(0, check, 9) == 0xCBF43926U);
	REQUIRE(GZipCRC32(0, check, 0) == 0);
	// incremental computation
	auto crc = GZipCRC32(0, check, 4);
	crc = GZipCRC32(crc, check + 4, 5);
	REQUIRE(crc == 0xCBF43926U);
	// unaligned and long inputs agree with the incremental result
	auto data = GenerateRandom(1000);
	auto full = GZipCRC32(0, data.data(), data.size());
	for (idx_t offset = 0; offset < 17; offset++) {
		auto partial = GZipCRC32(0, data.data(), offset);
		partial = GZipCRC32(partial, data.data() + offset, data.size() - offset);
		REQUIRE(partial == full);
	}
}

TEST_CASE("Inflate zlib-produced streams", "[gzip]") {
	for (auto &vector : TEST_VECTORS) {
		CAPTURE(vector.name);
		auto compressed = FromHex(vector.hex);
		auto reference = VectorReference(vector.name);
		Bytes result;
		REQUIRE(OneShotInflate(compressed, result, reference.size()));
		REQUIRE(result == reference);
		for (idx_t in_chunk : {1, 2, 7, 4096}) {
			for (idx_t out_chunk : {1, 3, 64, 100000}) {
				REQUIRE(StreamInflate(compressed, result, in_chunk, out_chunk));
				REQUIRE(result == reference);
			}
		}
		// data following the end of the stream is left untouched
		auto with_trailer = compressed;
		for (uint8_t i = 0; i < 8; i++) {
			with_trailer.push_back(i);
		}
		for (idx_t in_chunk : {1, 5, 4096}) {
			REQUIRE(StreamInflate(with_trailer, result, in_chunk, 1000, 8));
			REQUIRE(result == reference);
		}
	}
}

TEST_CASE("Non-streaming inflate across several calls", "[gzip]") {
	// stored "a", then a fixed block with a match that refers back to the output of the first call
	const uint8_t compressed[] = {0x00, 0x01, 0x00, 0xfe, 0xff, 0x61, 0x03, 0x02, 0x00};
	uint8_t output[4];
	DeflateDecompressor decoder(false);
	const uint8_t *in = compressed;
	uint8_t *out = output;
	REQUIRE(decoder.Inflate(in, compressed + 6, out, output + 4) == InflateStatus::NEED_INPUT);
	REQUIRE(decoder.Inflate(in, compressed + sizeof(compressed), out, output + 4) == InflateStatus::STREAM_END);
	REQUIRE(out == output + 4);
	REQUIRE(std::string(reinterpret_cast<const char *>(output), 4) == "aaaa");

	// output that does not continue the previous call is rejected
	decoder.Reset();
	in = compressed;
	out = output;
	REQUIRE(decoder.Inflate(in, compressed + 6, out, output + 4) == InflateStatus::NEED_INPUT);
	uint8_t other[4];
	out = other;
	REQUIRE(decoder.Inflate(in, compressed + sizeof(compressed), out, other + 4) == InflateStatus::DATA_ERROR);
	REQUIRE(std::string(decoder.ErrorMessage()).find("continue") != std::string::npos);

	// every zlib vector, split into small input and output pieces of one contiguous buffer
	for (auto &vector : TEST_VECTORS) {
		CAPTURE(vector.name);
		auto data = FromHex(vector.hex);
		auto reference = VectorReference(vector.name);
		for (idx_t in_chunk : {1, 3}) {
			for (idx_t out_chunk : {1, 5, 1000}) {
				DeflateDecompressor decompressor(false);
				Bytes result(reference.size());
				const uint8_t *src = data.data();
				uint8_t *dst = result.data();
				auto status = InflateStatus::NEED_INPUT;
				while (status == InflateStatus::NEED_INPUT || status == InflateStatus::NEED_OUTPUT) {
					auto src_end = src + std::min<idx_t>(in_chunk, static_cast<idx_t>(data.data() + data.size() - src));
					auto dst_end =
					    dst + std::min<idx_t>(out_chunk, static_cast<idx_t>(result.data() + result.size() - dst));
					status = decompressor.Inflate(src, src_end, dst, dst_end);
					if (status == InflateStatus::NEED_INPUT && src == data.data() + data.size()) {
						break;
					}
				}
				REQUIRE(status == InflateStatus::STREAM_END);
				REQUIRE(dst == result.data() + result.size());
				REQUIRE(result == reference);
			}
		}
	}
}

TEST_CASE("Inflate reports output exhaustion and truncation", "[gzip]") {
	auto compressed = FromHex(TEST_VECTORS[3].hex);
	auto reference = VectorReference("dynamic");
	Bytes result;
	// output buffer too small
	REQUIRE(!OneShotInflate(compressed, result, reference.size() - 1));
	// truncated input
	for (idx_t size = 0; size < compressed.size(); size += 7) {
		Bytes truncated(compressed.begin(), compressed.begin() + static_cast<int64_t>(size));
		DeflateDecompressor decompressor(false);
		Bytes out(reference.size());
		const uint8_t *in = truncated.data();
		uint8_t *o = out.data();
		auto status = decompressor.Inflate(in, in + truncated.size(), o, o + out.size());
		REQUIRE(status == InflateStatus::NEED_INPUT);
		REQUIRE(in == truncated.data() + truncated.size());
	}
}

TEST_CASE("Inflate rejects invalid streams", "[gzip]") {
	Bytes result;
	// invalid block type
	REQUIRE(!OneShotInflate({0x07}, result, 10));
	// stored block with a mismatching complement
	REQUIRE(!OneShotInflate({0x01, 0x01, 0x00, 0x01, 0x00, 'a'}, result, 10));
	// fixed block with a match that refers to data before the start of the output
	REQUIRE(!OneShotInflate({0x03, 0x02, 0x00}, result, 10));

	// mutations of a valid stream must never crash or write out of bounds
	auto compressed = FromHex(TEST_VECTORS[4].hex);
	auto reference = VectorReference("skewed");
	TestRandom r(9);
	for (idx_t i = 0; i < 3000; i++) {
		auto mutated = compressed;
		for (idx_t k = 0; k <= r.Next() % 3; k++) {
			mutated[r.Next() % mutated.size()] ^= static_cast<uint8_t>(1 + r.Next() % 255);
		}
		Bytes out(reference.size());
		DeflateDecompressor decompressor(false);
		const uint8_t *in = mutated.data();
		uint8_t *o = out.data();
		decompressor.Inflate(in, in + mutated.size(), o, out.data() + out.size());
		REQUIRE(o <= out.data() + out.size());
		// the streaming decoder must handle the same input without crashing
		Bytes streamed;
		if (StreamInflate(mutated, streamed, 1 + r.Next() % 20, 1 + r.Next() % 500, 0, false)) {
			REQUIRE(streamed.size() > 0);
		}
	}
}

TEST_CASE("Deflate round trips", "[gzip]") {
	std::vector<Bytes> inputs;
	inputs.push_back(Bytes());
	for (idx_t size : {1, 2, 3, 4, 5, 258, 259, 1000, 32767, 32768, 32769, 65535, 65536, 70000}) {
		inputs.push_back(Bytes(size, 'a'));
		inputs.push_back(GenerateRandom(size, static_cast<uint32_t>(size)));
	}
	inputs.push_back(GenerateText());
	inputs.push_back(GenerateSkewed());
	for (idx_t period : {1, 2, 3, 5, 7, 8, 9, 100, 257, 258, 259, 1000, 32767, 32768}) {
		auto pattern = GenerateRandom(period, static_cast<uint32_t>(period));
		Bytes data;
		while (data.size() < 200000) {
			data.insert(data.end(), pattern.begin(), pattern.end());
		}
		inputs.push_back(data);
	}
	{
		// text with varying redundancy that spans multiple blocks
		auto text = GenerateText();
		Bytes data;
		for (idx_t i = 0; i < 300; i++) {
			data.insert(data.end(), text.begin(), text.end());
			auto noise = GenerateRandom(500, static_cast<uint32_t>(i));
			data.insert(data.end(), noise.begin(), noise.end());
		}
		inputs.push_back(data);
	}
	idx_t index = 0;
	for (auto &input : inputs) {
		index++;
		for (int level : {1, 4, 6, 9}) {
			CAPTURE(index, input.size(), level);
			auto compressed = Compress(input, level);
			Bytes result;
			REQUIRE(OneShotInflate(compressed, result, input.size()));
			REQUIRE(result == input);
			REQUIRE(StreamInflate(compressed, result, 1000, 777));
			REQUIRE(result == input);
			if (input.size() > 100000) {
				continue;
			}
			for (idx_t write_size : {1, 17, 5000, 400000}) {
				if (write_size == 1 && input.size() > 5000) {
					continue;
				}
				auto streamed = CompressStreaming(input, level, write_size);
				REQUIRE(OneShotInflate(streamed, result, input.size()));
				REQUIRE(result == input);
			}
		}
	}
}

TEST_CASE("Deflate streaming across segment boundaries", "[gzip]") {
	// more than one internal segment, with matches that reach back into the previous segment
	auto text = GenerateText();
	Bytes data;
	while (data.size() < 1500000) {
		data.insert(data.end(), text.begin(), text.end());
		auto noise = GenerateRandom(100, static_cast<uint32_t>(data.size()));
		data.insert(data.end(), noise.begin(), noise.end());
	}
	for (int level : {1, 6}) {
		for (idx_t write_size : {1000, 65536, 3000000}) {
			CAPTURE(level, write_size);
			auto streamed = CompressStreaming(data, level, write_size);
			Bytes result;
			REQUIRE(StreamInflate(streamed, result, 32768, 32768));
			REQUIRE(result == data);
			REQUIRE(streamed.size() < data.size() / 2);
		}
	}
}

TEST_CASE("Deflate compresses redundant data well", "[gzip]") {
	Bytes zeros(1000000, 0);
	REQUIRE(Compress(zeros, 6).size() < 2000);
	auto text = GenerateText();
	Bytes repeated;
	for (idx_t i = 0; i < 100; i++) {
		repeated.insert(repeated.end(), text.begin(), text.end());
	}
	auto compressed = Compress(repeated, 6);
	REQUIRE(compressed.size() < text.size());
}

TEST_CASE("GZipStream compression and decompression", "[gzip]") {
	GZipStream stream;
	for (auto &input : {Bytes(), Bytes(1, 'x'), GenerateText(), GenerateRandom(100000)}) {
		CAPTURE(input.size());
		idx_t compressed_size = GZipStream::MaxCompressedLength(input.size());
		Bytes compressed(compressed_size);
		stream.Compress(reinterpret_cast<const char *>(input.data()), input.size(),
		                reinterpret_cast<char *>(compressed.data()), &compressed_size);
		REQUIRE(compressed_size <= compressed.size());
		REQUIRE(compressed[0] == 0x1F);
		REQUIRE(compressed[1] == 0x8B);
		compressed.resize(compressed_size);

		Bytes result(input.size());
		auto remaining = stream.Decompress(reinterpret_cast<const char *>(compressed.data()), compressed.size(),
		                                   reinterpret_cast<char *>(result.data()), result.size());
		REQUIRE(remaining == 0);
		REQUIRE(result == input);

		// concatenated members
		Bytes concatenated = compressed;
		concatenated.insert(concatenated.end(), compressed.begin(), compressed.end());
		Bytes double_result(input.size() * 2);
		remaining = stream.Decompress(reinterpret_cast<const char *>(concatenated.data()), concatenated.size(),
		                              reinterpret_cast<char *>(double_result.data()), double_result.size());
		REQUIRE(remaining == 0);
		REQUIRE(std::equal(input.begin(), input.end(), double_result.begin()));
		REQUIRE(std::equal(input.begin(), input.end(), double_result.begin() + static_cast<int64_t>(input.size())));

		// the footer holds the CRC and size
		auto crc = GZipCRC32(0, input.data(), input.size());
		auto footer = compressed.data() + compressed.size() - GZipStream::GZIP_FOOTER_SIZE;
		REQUIRE(footer[0] == (crc & 0xFF));
		REQUIRE(footer[3] == (crc >> 24));
		REQUIRE(footer[4] == (input.size() & 0xFF));

		// truncation and too small output buffers are reported
		if (!input.empty()) {
			Bytes short_output(input.size() - 1);
			REQUIRE_THROWS(stream.Decompress(reinterpret_cast<const char *>(compressed.data()), compressed.size(),
			                                 reinterpret_cast<char *>(short_output.data()), short_output.size()));
		}
		for (idx_t cut : {idx_t(1), idx_t(5), idx_t(GZipStream::GZIP_FOOTER_SIZE)}) {
			REQUIRE_THROWS(stream.Decompress(reinterpret_cast<const char *>(compressed.data()), compressed.size() - cut,
			                                 reinterpret_cast<char *>(result.data()), result.size()));
		}
	}
}

namespace {

//! Checks that the code lengths describe a complete prefix code that respects the limit
void VerifyCodeLengths(const std::vector<uint32_t> &freq, const std::vector<uint8_t> &lens, uint32_t max_bits) {
	uint64_t kraft = 0;
	idx_t used = 0;
	for (idx_t i = 0; i < freq.size(); i++) {
		REQUIRE(lens[i] <= max_bits);
		if (freq[i] > 0) {
			REQUIRE(lens[i] > 0);
		}
		if (lens[i] > 0) {
			kraft += uint64_t(1) << (max_bits - lens[i]);
			used++;
		}
	}
	REQUIRE(used >= 2);
	REQUIRE(kraft == (uint64_t(1) << max_bits));
}

} // namespace

TEST_CASE("Huffman code lengths are complete and length limited", "[gzip]") {
	// a distribution that needs nodes below the maximum depth to be moved up (found in Parquet data)
	std::vector<uint32_t> freq = {1, 2, 0, 0, 0, 0, 7, 35, 88, 61, 16, 1, 1, 2, 0, 0, 12, 0, 1};
	std::vector<uint8_t> lens(freq.size());
	deflate_internal::BuildCodeLengths(freq.data(), freq.size(), 7, lens.data());
	VerifyCodeLengths(freq, lens, 7);

	// degenerate distributions still produce a complete code
	for (idx_t used : {0, 1, 2}) {
		std::vector<uint32_t> few(30, 0);
		for (idx_t i = 0; i < used; i++) {
			few[3 + i * 5] = 10;
		}
		std::vector<uint8_t> few_lens(few.size());
		deflate_internal::BuildCodeLengths(few.data(), few.size(), 15, few_lens.data());
		VerifyCodeLengths(few, few_lens, 15);
	}

	// random distributions with geometric weights
	TestRandom r(5);
	for (idx_t trial = 0; trial < 3000; trial++) {
		uint32_t max_bits = trial % 3 == 0 ? 7 : 15;
		idx_t symbols = 2 + r.Next() % (max_bits == 7 ? 18 : 285);
		double ratio = 1.05 + (r.Next() % 1000) / 400.0;
		std::vector<uint32_t> weights(symbols, 0);
		for (idx_t i = 0; i < symbols; i++) {
			if (r.Next() % 4 != 0) {
				double w = 1;
				for (idx_t k = r.Next() % 40; k > 0; k--) {
					w *= ratio;
				}
				weights[i] = static_cast<uint32_t>(std::min(w, 1e9));
				weights[i] = std::max<uint32_t>(weights[i], 1);
			}
		}
		std::vector<uint8_t> code_lens(symbols);
		deflate_internal::BuildCodeLengths(weights.data(), symbols, max_bits, code_lens.data());
		VerifyCodeLengths(weights, code_lens, max_bits);
	}
}
