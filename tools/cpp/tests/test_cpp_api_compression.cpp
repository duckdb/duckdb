#include "catch.hpp"
#include "duckdb_cpp.hpp"
#include "duckdb_v2.h"
#include "test_cpp_api.hpp"

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <optional>
#include <string>
#include <vector>

// ---------------------------------------------------------------------------
// Stable C++ API tests: FileDecompressor and FileFrameScanner (Context::CreateFileDecompressor). They are only
// reachable from inside a callback, so the tests drive them from the bind of a small table function.
// ---------------------------------------------------------------------------

namespace {

using namespace duckdb::cxx;

struct Observed {
	bool uncompressed_has_decompressor = true;
	bool decompressor_created = false;
	std::string decompressed;
	bool finished = false;
	bool truncated_refused = false;
	bool compressed_round_trip = false;
	bool uncompressed_has_compressor = true;
	bool frames_recognized = true;
	bool decode_before_start_refused = false;
	bool restarted_after_failure = false;
};
Observed observed;

std::string ReadFile(const std::string &path) {
	std::ifstream in(path, std::ios::binary);
	return std::string(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
}

std::string DecodeAll(FileDecompressor &decompressor, const std::string &compressed, idx_t piece) {
	std::string result;
	std::vector<uint8_t> out(1000);
	decompressor.StartStream();
	idx_t position = 0;
	while (!decompressor.IsFinished()) {
		const auto size = std::min<idx_t>(piece, compressed.size() - position);
		const bool is_last = position + size == compressed.size();
		auto step = decompressor.Decode(reinterpret_cast<const uint8_t *>(compressed.data()) + position, size,
		                                out.data(), out.size(), is_last);
		result.append(reinterpret_cast<const char *>(out.data()), step.written);
		position += step.consumed;
		if (step.consumed == 0 && step.written == 0 && position == compressed.size()) {
			break;
		}
	}
	return result;
}

// cpp_decompress_probe(path): decompresses the file and latches what happened. Produces no rows.
void ProbeBind(TableFunction::BindInput &input) {
	input.AddResultColumn("i", input.GetContext().GetFactory().ParseType("BIGINT"));
	const auto path = std::string(input.GetConstantArgument(0).Get<varchar_t>().view());
	auto &context = input.GetContext();

	observed.uncompressed_has_decompressor = context.CreateFileDecompressor("auto", "plain.csv").has_value();
	auto decompressor = context.CreateFileDecompressor("auto", path);
	observed.decompressor_created = decompressor.has_value();
	if (!decompressor) {
		return;
	}
	const auto compressed = ReadFile(path);
	std::vector<uint8_t> first_out(16);
	try {
		decompressor->Decode(reinterpret_cast<const uint8_t *>(compressed.data()), compressed.size(), first_out.data(),
		                     first_out.size(), false);
	} catch (Exception &) {
		observed.decode_before_start_refused = true;
	}
	observed.decompressed = DecodeAll(*decompressor, compressed, 777);
	observed.finished = decompressor->IsFinished();

	// two compressed streams concatenate into one that decompresses to both
	observed.uncompressed_has_compressor = context.CreateFileCompressor("auto", "plain.csv").has_value();
	auto compressor = context.CreateFileCompressor("auto", path);
	if (compressor) {
		const std::string piece = observed.decompressed.substr(0, 1000);
		std::string joined;
		for (int i = 0; i < 2; i++) {
			auto output = compressor->Compress(reinterpret_cast<const uint8_t *>(piece.data()), piece.size());
			joined.append(reinterpret_cast<const char *>(output.first), output.second);
		}
		observed.compressed_round_trip = DecodeAll(*decompressor, joined, 100) == piece + piece;
	}

	// a truncated stream is refused once the input ends
	auto truncated = compressed.substr(0, compressed.size() / 2);
	decompressor->StartStream();
	std::vector<uint8_t> out(1 << 20);
	try {
		decompressor->Decode(reinterpret_cast<const uint8_t *>(truncated.data()), truncated.size(), out.data(),
		                     out.size(), true);
	} catch (Exception &) {
		observed.truncated_refused = true;
	}

	// a failed decode leaves the decompressor usable for the next stream
	const std::string garbage(10, '\0');
	decompressor->StartStream();
	try {
		decompressor->Decode(reinterpret_cast<const uint8_t *>(garbage.data()), garbage.size(), out.data(), out.size(),
		                     false);
	} catch (Exception &) {
	}
	observed.restarted_after_failure = DecodeAll(*decompressor, compressed, 777) == observed.decompressed;

	// a plain gzip file is one member, not a stream of frames: the scanner may exist, and refuses it
	auto scanner = context.CreateFileFrameScanner("auto", path);
	if (scanner) {
		std::vector<CompressionFrame> frames;
		observed.frames_recognized =
		    scanner->Scan(reinterpret_cast<const uint8_t *>(compressed.data()), compressed.size(), frames);
		for (auto &frame : frames) {
			REQUIRE(frame.compressed_end <= compressed.size());
		}
	}
}

void ProbeExec(TableFunction::ExecInput &input) {
	input.GetOutputChunk().GetVector(0).SetSize(0);
}

} // namespace

TEST_CASE("Stable C++API: decompress a file in pieces", "[cpp_api]") {
	auto db = Instance(":memory:");
	auto conn = db.Connect();
	auto function = TableFunction::Create(conn.GetFactory());
	function.SetName("cpp_decompress_probe");
	function.GetSignature().AddParameter("path", conn.GetFactory().ParseType("VARCHAR"));
	function.SetBindCallback(ProbeBind).SetExecCallback(ProbeExec);
	conn.Register(function);

	const auto dir = std::filesystem::temp_directory_path() / "duckdb_cpp_api_compression";
	std::filesystem::create_directories(dir);
	const auto gz = (dir / "data.csv.gz").string();
	const auto plain = (dir / "data.csv").string();
	conn.Execute("COPY (SELECT i, repeat('abc', i % 50) AS s FROM range(5000) t(i)) TO '" + gz + "'").Drain();
	conn.Execute("COPY (SELECT i, repeat('abc', i % 50) AS s FROM range(5000) t(i)) TO '" + plain + "'").Drain();

	observed = Observed {};
	conn.Execute("SELECT * FROM cpp_decompress_probe('" + gz + "')").Drain();
	REQUIRE_FALSE(observed.uncompressed_has_decompressor);
	REQUIRE(observed.decompressor_created);
	REQUIRE(observed.finished);
	REQUIRE(observed.decompressed == ReadFile(plain));
	REQUIRE(observed.truncated_refused);
	REQUIRE(observed.compressed_round_trip);
	REQUIRE_FALSE(observed.uncompressed_has_compressor);
	REQUIRE(observed.decode_before_start_refused);
	REQUIRE(observed.restarted_after_failure);

	// an uncompressed file has no decompressor
	observed = Observed {};
	conn.Execute("SELECT * FROM cpp_decompress_probe('" + plain + "')").Drain();
	REQUIRE_FALSE(observed.decompressor_created);

	std::filesystem::remove_all(dir);
}
