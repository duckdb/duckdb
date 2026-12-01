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

idx_t PickWeighted(TestRandom &r, const uint32_t *weights, idx_t count) {
	uint32_t total = 0;
	for (idx_t i = 0; i < count; i++) {
		total += weights[i];
	}
	uint32_t v = r.Next() % total;
	for (idx_t i = 0; i < count; i++) {
		if (v < weights[i]) {
			return i;
		}
		v -= weights[i];
	}
	return count - 1;
}

//! Fibonacci-weighted literals and distances, which give zlib very unbalanced codes
Bytes GenerateDeepCodes() {
	static const uint32_t fib[] = {1, 1, 2, 3, 5, 8, 13, 21, 34, 55, 89, 144, 233, 377, 610, 987};
	const idx_t size = 8000;
	TestRandom r(1);
	Bytes result;
	idx_t rare = 0;
	while (result.size() < size) {
		if (result.size() > 1024 && r.Next() % 4 == 0) {
			auto k = PickWeighted(r, fib, 12);
			idx_t dist = (idx_t(1) << (14 - k)) + r.Next() % (uint32_t(1) << (13 - k));
			dist = std::min<idx_t>(dist, result.size());
			idx_t length = 3 + r.Next() % 8;
			for (idx_t i = 0; i < length; i++) {
				result.push_back(result[result.size() - dist]);
			}
		} else if (result.size() % 1500 == 7) {
			result.push_back(static_cast<uint8_t>(128 + rare % 128));
			rare++;
		} else {
			result.push_back(static_cast<uint8_t>(PickWeighted(r, fib + 6, 10)));
		}
	}
	result.resize(size);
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

// raw deflate streams produced by zlib (stored, fixed, empty, dynamic, skewed dynamic, stored random data, and
// zlib 1.3 level 9 output with 12-bit literal/length and 9-bit distance codes, beyond the root tables)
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
    {"deep_codes",
     "75598b82e5ba899c634b3cfe3ad92f0f550592e76633d3dd2a638c3042087078e6b6fc577aac8cfa9f45a8bf4ffdee7c732f5c"
     "4684f35e58fdf1953bc2ea4e11dcfcdd66514c45f05db744df909478ccdfc8456a1663d6cf2f0284b7a4d603bf9d10b6eb463d"
     "149cf967be6a0e4c9a698e59ebf1ba19d0b426af67eaa7940bdc76dc8182352d00e00e10d7f6903a3bf12a4e89789ff45ffd2e"
     "30db0ec31bd6cfbb0272bdff972eee7f6c695e485fb81bfee201c7bc502da0b8c59fc4db25f5ac8902d6a032f1e055a3e7b09a"
     "7097754b71c3934926bc41e95966c06b19b8df7ad09fd83004cc526aac9fc34c0f5ea2a6012a2d7fb8825e561a3d503bc96284"
     "789a2b456b51bd5a8294a2960b56e0abda70e3756829ac665d056df7e6a2c95faae866f987f60cf94c60b69a265edabffc824b"
     "929cd7634badec55e56bd4c2d76ac2c7eaf616890ca5ca868cb059b15a50d09d02e516d46ef355372d0f336365ca79924f7342"
     "a7b1c45f4c54d68d7e13cfeb6ecd5896df6f516db91cb1df2952fb8222e8b2cec5c20218ec9ada390b1eb3613898908beb452c"
     "b339cdcb3fd0b2b643cdac35853edc795821c834e3abe167d7ca6fec15f91248da1ffc472a65c06e7024aa115c24c7ce2d3338"
     "166fbfd1a6885e51bc4c60c3d5b3fbb035aa0785a83124c7072cbeaf03db91a9a50de9306320a40c32edc9e6f6d016dccde4b5"
     "172f1996938a79d0a62745872b973ec6c56c1034fc3fc608ce2194bd907d5f3eab10b5ff41e07e3fd723b459b05ef28b7d463a"
     "715905ee08aa1d0ac0b94fafb2723a8682bd360351796dc33176feb1fd27fbfa8d43a329ad847119b8e10e4128873504fddf73"
     "cd607900232459eee8f9b13ce1162ba3e35bb79fbf469b9141ff102b00c80920f0c9263ed6c747498d076e101fb4db89ee7801"
     "f71a6e28125dd33044c0725298938ae60c1feb5a13f1240ead14c698a29a59d37092e57e3a6ec89402de1a0daa68a83d05d200"
     "f1c70d59f7b0d9f057ae7ad075fd2281c3688f740828c85d2f67c98e17d8a76069a8e8b42d0ed308c81e19f70ef76734c580ff"
     "0729866d6e1f9c56a648ee1745c7701bb0607669ccbb6d3a1c35470f327a25179093d663de712b7c60042702336306490fb85e"
     "1afab2479f384d85e7bd177ec1a65fc64435e43c290fcf373b26f22471fbad810f77f861e5e924eea3b43217b0f739c8279f43"
     "d34b094893f40e5197d0f1bf4fdaff8232e4de8f33a9eac8eb71f836d3b2c452c145918ae5b394937dc0c378db68f5e61e3b71"
     "c9645ab3718992bc901d90ba4082639d31f6f3ea60f820066aa1bf80db9d0b41b21483c32c1d437a1c7905739a4318e2203fb4"
     "6cf4708390b6b16b7a871a41c9c9ab074758be00e2c9b8d1d1f342496f1913ed792d86bcb4b1f8ff04a9145509006987a33de3"
     "4542cdb4f1a27a04b98391229a1da12b2eb890c72977a51f24ab0b541c34575228b762c018e9ed8d4d468e2132e2f3e659604d"
     "e588ec27983c71810f231e7fb7cef343bad0fae586c630d2a30bc1f15b2ed3f7a0d26f8f7e3232673e3a900797eb549ca8cd20"
     "a6e906a2f64010e2c1cf3169181e806fc7fc222813e02d26ef4acd0e38c9da23320f13808f3fe7252006726691ab2632a393bf"
     "da839b996e70da1e7fda9e243d4c193abb6a236ac9a44ff36e172529e18c7e58630e12e5a45d0d9cb1b7ca8449d0d72b4a1fa5"
     "a62cea99330ea77efdae2a7e568d2ee83944cf814aedce35cf40c2bc5067e494a4811377e3265c4e1976b3c5cf3566efab01fd"
     "9ead677376a23ad713754c89369642365a271e362a698fbffebe94acd2e1a8f720ef914d42b2722cd4cc9679044a09a3124df3"
     "739fcef17c1927991e02d2c0461f8170eb010f2367c38394c7b236e3f6288d7fa69aa5857d8a83b8a42e94b8110d55b2a11091"
     "c081e68df4b66fd3700453071ec674773ca2c241291db26149351b6234051ba4ca76a7f8ba7104b05042bd3494dd5946371a68"
     "2425edf2656ccffd05f997a4468a861708ad212f572802b2b8d45acab73c61a8b7c0608a38eeb5557313cc4de5e51f081342f1"
     "bfc1812821b55f5f54faf97e5e43c4cb1a03a34786e99d1f6adbeb63a6b90ff54d8149a960b2c66fcaca3b6a658ec734f23f72"
     "26b591eee83a1b78d6501af4feb16954467029a29478ee57c2d8f39f35b6655d810f1c9497489017d5a128590ca4dd3740f4e9"
     "96c0814ff633c8a00ec975c2c8059eaa23f25c6beb13196b93f5c61a1f6b47d47d3aaa53c6ee9e91c6466c053c300a115a080d"
     "9a0267b920051aea1ccf0facd126d76c18790351a9b6d5a8dbc78fe0004bcd221c277fd86b113952ef5a10e4634aac1fcb13a3"
     "4f7619b0ac3354261f28fb464f7f3ab27b7ec0bebca430351ea8ca78c09161c3b787ffa244bf4cc64aa66d7f2335230fc83a94"
     "76f719870be708c601d1e04344e61a0a83a4303319a4f8cf42d7ff09dea5b9a7f736a01b0b4c73b3bb9afc7f9564cfab505e66"
     "b615f1f7a75d82634d1bc684a8ceec2021261e8daad86594b30b098e1ab81878afd9016d58c353e7e9b93ec007a02107f8909b"
     "4b29425ce886cad1789620de0737ea16c308e8eb43443a4ad023535f89f8ebfa0359724a5b8d722bc9ebe4089d20437b798477"
     "1608262c730554a5ffdeb519b7a9daabd18c0c163b670cacdbaf7b195ceef8bf9c5a18292de37849a7b547374246d3ed8f77e7"
     "ae51e8789de344f1fc614d49535ec218bbed8976fe426370c83e5d5f67cb8a4d299d118b45785fffa26dc134139d77457c2c83"
     "9c8d8154a9fa250cd19eb916c53983de7f5f3025006b5a9648e2c3de7bd63bc4396cbc13dd89b59b48e973b21bcec6688f3d11"
     "7db0d9d81b1c38991512e0854524eb7bf80ef1dee5b12ecde2e848a43a03486d649c28fb4f92c75eaadb60c525129110730db3"
     "65c3eeaaf9214e20401a544f9e91b01badc403e8302c30a2023919abc42c34d77d5a8bd4edd60bf3245167ea50f329bb097e78"
     "b900bf2ead06d05ba1c807b1d478525f70d23f77ec022ef39b523dd1b16f5729ef6b7845f44ef4830eb18fa372647d8e221cf2"
     "8a412d541f7c24dff8f961409b1e7e24d8248618570b56c2f39052a55793af88d4d9b5275312208b3e7350ca7ac9d81518d35e"
     "1fd1bb9f8dcbc76408d2cf35215b00fa12c1a28a19d356526d6a5ce787caf955dac8eafc9c31f0c7e009a98d94cf28a032fe23"
     "a738ccf8e815ea760c9fc755ad0923bc838b8970180ce773486a74fb851adb7e7d48a7971cd312b5fe16e7fd4d283eb5ce24e5"
     "6a8afb167a73287db389d38f48d17818d4a862d8edcfd4c5faee35dccaa1476b096843cac09ff11568bbf761efecebc1fb47bf"
     "3820aeea080d00d142ec4f0c53b9f6929c36a972208d715872b894af3cfa36a9c6a248ec92b86a1b7db0f8d22e7937f87997bc"
     "cf1c552c7cd89465f3a589531bb62f4fce7f3aea07ef03a2bf260e37ab0a7da0e387a7467efa3bbdc7ac3f7376d63a36cc79c1"
     "feecf2e9e2d7e1b1f896a1dd92bdf699ff01"},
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
	if (name == "deep_codes") {
		return GenerateDeepCodes();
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
