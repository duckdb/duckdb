#include "catch.hpp"
#include "test_exception_matcher.hpp"
#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/base_file_system.hpp"
#include "duckdb/common/compression/compressed_file_reader.hpp"
#include "duckdb/common/no_destructor.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_buffer_manager.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_reader_options.hpp"
#include "duckdb/function/file_compression_function.hpp"
#include "duckdb/parallel/async_result.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "test_helpers.hpp"

#include <chrono>
#include <cstring>
#include <fstream>
#include <functional>
#include <future>
#include <thread>

using namespace duckdb;

// CompressedFileReader is driven directly here, to order the threads of a decode around a failure or an eviction
// deterministically

namespace {

//! An in-memory file whose reads fail from an offset on, which counts its reads
class FailingReadFileSystem : public BaseFileSystem {
public:
	FailingReadFileSystem(string data_p, idx_t fail_from_p) : data(std::move(data_p)), fail_from(fail_from_p) {
	}

	unique_ptr<FileHandle> Open();

	string GetName() const override {
		return "FailingReadFileSystem";
	}
	void Read(FileHandle &, void *buffer, int64_t nr_bytes, idx_t location) override {
		++reads;
		bytes_read += NumericCast<idx_t>(nr_bytes);
		if (location >= fail_from) {
			throw IOException("injected read failure at offset %llu", location);
		}
		memcpy(buffer, data.data() + location, NumericCast<idx_t>(nr_bytes));
	}
	int64_t GetFileSize(FileHandle &) override {
		return NumericCast<int64_t>(data.size());
	}
	bool OnDiskFile(FileHandle &) override {
		return true;
	}

	atomic<idx_t> reads {0};
	atomic<idx_t> bytes_read {0};

private:
	string data;
	idx_t fail_from;
};

class FailingReadFileHandle : public FileHandle {
public:
	explicit FailingReadFileHandle(FailingReadFileSystem &fs)
	    : FileHandle(fs, "test_compressed_file_reader.bin", FileFlags::FILE_FLAGS_READ) {
	}
	void Close() override {
	}
};

unique_ptr<FileHandle> FailingReadFileSystem::Open() {
	return make_uniq<FailingReadFileHandle>(*this);
}

//! Called once, at the first decode of the identity codec
std::function<void()> &DecodeHook() {
	static NoDestructor<std::function<void()>> hook;
	return *hook;
}

//! A codec whose compressed form is the data itself
class IdentityDecoder : public FileDecoder {
public:
	void Decode(FileDecodeBuffers &buffers) override {
		auto size = MinValue<idx_t>(NumericCast<idx_t>(buffers.in_end - buffers.in),
		                            NumericCast<idx_t>(buffers.out_end - buffers.out));
		if (size == 0) {
			return;
		}
		auto hook = std::move(DecodeHook());
		DecodeHook() = nullptr;
		if (hook) {
			hook();
		}
		memcpy(buffers.out, buffers.in, size);
		buffers.in += size;
		buffers.out += size;
	}
	void Finish() override {
	}
};

unique_ptr<FileDecoder> CreateIdentityDecoder() {
	return make_uniq<IdentityDecoder>();
}

static constexpr idx_t TEST_FRAME_SIZE = 16384;

//! Frames of TEST_FRAME_SIZE bytes, which store their decompressed size
class FixedFrameScanner : public FileFrameScanner {
public:
	bool Scan(const_data_ptr_t, idx_t size, vector<FileCompressionFrame> &frames) override {
		const auto end = position + size;
		for (auto frame_end = (position / TEST_FRAME_SIZE + 1) * TEST_FRAME_SIZE; frame_end <= end;
		     frame_end += TEST_FRAME_SIZE) {
			FileCompressionFrame frame;
			frame.compressed_end = frame_end;
			frame.decompressed_size = TEST_FRAME_SIZE;
			frames.push_back(frame);
		}
		position = end;
		return true;
	}

private:
	idx_t position = 0;
};

unique_ptr<FileFrameScanner> CreateFixedFrameScanner() {
	return make_uniq<FixedFrameScanner>();
}

void RegisterFunctionSet(DuckDB &db, ScalarFunctionSet set) {
	CreateScalarFunctionInfo info(std::move(set));
	FileCompressionFunction::SetSchema(info);
	info.internal = true;
	auto transaction = CatalogTransaction::GetSystemTransaction(*db.instance);
	Catalog::GetSystemCatalog(*db.instance).CreateFunction(transaction, info);
}

//! The functions of a C++ codec, the streaming decompress function only if with_decompress is set
void RegisterCodec(DuckDB &db, const string &name, bool with_frames, bool with_decompress) {
	FileCompressionCodecFunctions codec;
	codec.name = name;
	codec.create_decoder = CreateIdentityDecoder;
	if (with_frames) {
		codec.create_frame_scanner = CreateFixedFrameScanner;
	}
	for (auto &set : codec.CreateFunctions()) {
		if (with_decompress || !(set.name == FileCompressionFunction::DecompressName(name))) {
			RegisterFunctionSet(db, std::move(set));
		}
	}
}

void ReturnNothing(DataChunk &, ExpressionState &, Vector &) {
	throw InternalException("the function is never bound");
}

//! A streaming decompress function with the wrong return type, so that its decoders cannot be created
void RegisterUnbindableDecompress(DuckDB &db, const string &codec) {
	const Identifier name(FileCompressionFunction::DecompressName(codec));
	ScalarFunction function(name, FileCompressionFunction::StreamArguments(), LogicalType::BLOB, ReturnNothing);
	function.GetProperties().SetProperty(FileCompressionFunction::CODEC_PROPERTY, Value(codec));
	ScalarFunctionSet set(name);
	set.AddFunction(std::move(function));
	RegisterFunctionSet(db, std::move(set));
}

enum class CallOutcome { RETURNED, PARKED, THREW, TIMED_OUT };

struct CallResult {
	CallOutcome outcome;
	string error;
};

//! Run the call on a thread, so that a call that waits forever fails the test instead of hanging it. A call that
//! timed out keeps the objects it shares alive, and is left behind
CallResult RunBounded(std::function<bool()> call) {
	auto result = make_shared_ptr<std::promise<CallResult>>();
	auto future = result->get_future();
	std::thread thread([call, result]() {
		try {
			result->set_value(CallResult {call() ? CallOutcome::RETURNED : CallOutcome::PARKED, string()});
		} catch (std::exception &ex) {
			result->set_value(CallResult {CallOutcome::THREW, ErrorData(ex).RawMessage()});
		}
	});
	if (future.wait_for(std::chrono::seconds(30)) != std::future_status::ready) {
		thread.detach();
		return CallResult {CallOutcome::TIMED_OUT, string()};
	}
	thread.join();
	return future.get();
}

//! Decode a block, with an interrupt state that parks the call or without one (which waits instead)
CallResult DecodeBounded(shared_ptr<CompressedFileReader> reader, idx_t block_idx, bool with_interrupt_state) {
	auto buffer = make_shared_ptr<string>(reader->BlockSize(), '\0');
	return RunBounded([reader, buffer, block_idx, with_interrupt_state]() {
		auto signal = make_shared_ptr<InterruptDoneSignalState>();
		InterruptState interrupt_state {weak_ptr<InterruptDoneSignalState>(signal)};
		idx_t size;
		return reader->TryDecode(block_idx, data_ptr_cast(&(*buffer)[0]),
		                         with_interrupt_state ? &interrupt_state : nullptr, size);
	});
}

void RequireThrows(const CallResult &result, const string &message) {
	INFO("outcome " << static_cast<int>(result.outcome) << ": " << result.error);
	REQUIRE(result.outcome == CallOutcome::THREW);
	REQUIRE(StringUtil::Contains(result.error, message));
}

} // namespace

TEST_CASE("CompressedFileReader: a decode that waits for a read that failed throws its error", "[api]") {
	static constexpr idx_t CHUNK_SIZE = 1ULL << 18;
	for (bool with_interrupt_state : {false, true}) {
		DuckDB db(nullptr);
		Connection con(db);
		RegisterCodec(db, "test_identity", false, true);
		// the codec functions are found and bound in the transaction of the client
		con.BeginTransaction();
		// the first chunk is read, the second one fails
		FailingReadFileSystem fs(string(2 * CHUNK_SIZE + 1000, 'x'), CHUNK_SIZE);
		auto reader = make_shared_ptr<CompressedFileReader>(*con.context, fs.Open(), "test_identity", 1ULL << 20);
		auto io = reader->ScheduleIO(0);
		REQUIRE(io.size() == 1);
		// while the decode decodes the first chunk, without the lock, the I/O task reads ahead and fails
		bool io_failed = false;
		DecodeHook() = [&]() {
			try {
				io[0]->Execute();
			} catch (std::exception &) {
				io_failed = true;
			}
		};
		// the decode then needs the chunk that failed
		auto result = DecodeBounded(reader, 0, with_interrupt_state);
		DecodeHook() = nullptr;
		INFO("with interrupt state: " << with_interrupt_state);
		REQUIRE(io_failed);
		RequireThrows(result, "injected read failure");
		RequireThrows(DecodeBounded(reader, 0, with_interrupt_state), "injected read failure");
	}
}

TEST_CASE("CompressedFileReader: a decoder that cannot be created fails the decodes that wait for it", "[api]") {
	// a stream without frames is decoded in order, a stream of frames with known sizes in pieces
	for (bool with_frames : {false, true}) {
		DuckDB db(nullptr);
		Connection con(db);
		const string codec = with_frames ? "test_unbindable_frames" : "test_unbindable";
		RegisterCodec(db, codec, with_frames, false);
		RegisterUnbindableDecompress(db, codec);
		con.BeginTransaction();
		FailingReadFileSystem fs(string(8 * TEST_FRAME_SIZE, 'x'), NumericLimits<idx_t>::Maximum());
		auto reader = make_shared_ptr<CompressedFileReader>(*con.context, fs.Open(), codec, 4 * TEST_FRAME_SIZE);
		INFO("with frames: " << with_frames);
		const string bind_error = "Compression function \"" + codec + "_decompress\" must return STRUCT(";
		RequireThrows(DecodeBounded(reader, 0, false), bind_error);
		// the block, and the block after it, are not waited for forever
		RequireThrows(DecodeBounded(reader, 0, true), bind_error);
		RequireThrows(DecodeBounded(reader, 1, false), bind_error);
		auto reset = RunBounded([reader]() {
			reader->Reset();
			return true;
		});
		REQUIRE(reset.outcome == CallOutcome::RETURNED);
	}
}

TEST_CASE("CompressedFileReader: failing the reader ends the decodes that wait for a block nobody decodes", "[api]") {
	static constexpr idx_t BLOCK_SIZE = 4 * TEST_FRAME_SIZE;
	DuckDB db(nullptr);
	Connection con(db);
	// without frames, the stream is decoded in order: block 1 waits for block 0, which no thread decodes
	RegisterCodec(db, "test_identity", false, true);
	con.BeginTransaction();
	FailingReadFileSystem fs(string(4 * BLOCK_SIZE, 'x'), NumericLimits<idx_t>::Maximum());
	auto reader = make_shared_ptr<CompressedFileReader>(*con.context, fs.Open(), "test_identity", BLOCK_SIZE);
	REQUIRE(DecodeBounded(reader, 1, true).outcome == CallOutcome::PARKED);
	auto waiting = std::async(std::launch::async, [reader]() { return DecodeBounded(reader, 1, false); });
	std::this_thread::sleep_for(std::chrono::milliseconds(100));
	reader->Fail(ErrorData(IOException("block 0 was abandoned")));
	RequireThrows(waiting.get(), "block 0 was abandoned");
	RequireThrows(DecodeBounded(reader, 1, true), "block 0 was abandoned");
	RequireThrows(DecodeBounded(reader, 0, false), "block 0 was abandoned");
}

//! Fill the memory with pinned buffers until it runs out, which destroys every buffer the buffer manager can destroy
static void EvictEverything(DuckDB &db) {
	auto &buffer_manager = BufferManager::GetBufferManager(*db.instance);
	static constexpr idx_t FILL_SIZE = 1ULL << 20;
	vector<BufferHandle> pinned;
	auto exhaust_memory = [&]() {
		for (idx_t i = 0; i <= buffer_manager.GetMaxMemory() / FILL_SIZE; i++) {
			pinned.push_back(buffer_manager.Allocate(MemoryTag::EXTENSION, FILL_SIZE, false));
		}
	};
	REQUIRE_THROWS_MATCHES(exhaust_memory(), std::exception,
	                       ExceptionMatches(ExceptionType::OUT_OF_MEMORY, Catch::Contains("could not allocate block")));
}

TEST_CASE("CompressedFileReader: input that the buffer manager destroyed is read again", "[api]") {
	static constexpr idx_t CHUNK_SIZE = 1ULL << 18;
	static constexpr idx_t BLOCK_SIZE = 4 * TEST_FRAME_SIZE;
	// bytes that differ at every offset, so that data read from the wrong place shows
	string data(4 * CHUNK_SIZE, '\0');
	uint32_t state = 12345;
	for (auto &c : data) {
		state = state * 1103515245 + 12345;
		c = static_cast<char>(state >> 24);
	}
	// a stream without frames is decoded in order, a stream of frames with known sizes in pieces
	for (bool with_frames : {false, true}) {
		DuckDB db(nullptr);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("SET memory_limit='64MB'"));
		const string codec = with_frames ? "test_identity_frames" : "test_identity";
		RegisterCodec(db, codec, with_frames, true);
		con.BeginTransaction();
		FailingReadFileSystem fs(data, NumericLimits<idx_t>::Maximum());
		auto reader = make_shared_ptr<CompressedFileReader>(*con.context, fs.Open(), codec, BLOCK_SIZE);
		INFO("with frames: " << with_frames);
		// every chunk holds several blocks: the chunk the next block is decoded from is destroyed before it is
		string decoded;
		for (idx_t block_idx = 0; block_idx <= data.size() / BLOCK_SIZE; block_idx++) {
			EvictEverything(db);
			auto buffer = make_shared_ptr<string>(BLOCK_SIZE, '\0');
			auto size = make_shared_ptr<idx_t>(0);
			auto result = RunBounded([reader, buffer, size, block_idx]() {
				return reader->TryDecode(block_idx, data_ptr_cast(&(*buffer)[0]), nullptr, *size);
			});
			INFO("block " << block_idx << ", outcome " << static_cast<int>(result.outcome) << ": " << result.error);
			REQUIRE(result.outcome == CallOutcome::RETURNED);
			decoded.append(buffer->data(), *size);
		}
		REQUIRE(decoded == data);
		// each chunk was read once, and again for the blocks decoded after it was destroyed
		REQUIRE(fs.reads > data.size() / CHUNK_SIZE);
	}
}

TEST_CASE("CompressedFileReader: a block of a single zstd frame is decoded without reading the whole frame", "[api]") {
	static constexpr idx_t BLOCK_SIZE = 1ULL << 20;
	DuckDB db(nullptr);
	Connection con(db);
	string plain(9 * BLOCK_SIZE, '\0');
	RandomEngine generator(42);
	generator.RandomData(data_ptr_cast(&plain[0]), plain.size());
	auto compressed_result = con.Query("SELECT system.compression.zstd_compress($1::BLOB)",
	                                   Value::BLOB(const_data_ptr_cast(plain.data()), plain.size()));
	REQUIRE_NO_FAIL(*compressed_result);
	const auto compressed = StringValue::Get(compressed_result->Collection().GetValue(0, 0));
	REQUIRE(compressed.size() > 8 * BLOCK_SIZE);
	con.BeginTransaction();
	FailingReadFileSystem fs(compressed, NumericLimits<idx_t>::Maximum());
	auto reader = make_shared_ptr<CompressedFileReader>(*con.context, fs.Open(), "zstd", BLOCK_SIZE);
	auto buffer = make_shared_ptr<string>(BLOCK_SIZE, '\0');
	auto size = make_shared_ptr<idx_t>(0);
	auto result = RunBounded(
	    [reader, buffer, size]() { return reader->TryDecode(0, data_ptr_cast(&(*buffer)[0]), nullptr, *size); });
	INFO("outcome " << static_cast<int>(result.outcome) << ": " << result.error);
	REQUIRE(result.outcome == CallOutcome::RETURNED);
	REQUIRE(*size == BLOCK_SIZE);
	REQUIRE(*buffer == plain.substr(0, BLOCK_SIZE));
	// the frame holds the whole file: the first block needs about a block of it
	INFO("read " << fs.bytes_read.load() << " of " << compressed.size() << " bytes");
	REQUIRE(fs.bytes_read <= 2 * BLOCK_SIZE);
}

TEST_CASE("CompressedFileReader: a BGZF member that states a wrong size fails the read", "[api]") {
	std::ifstream input("data/csv/test/bgzf_members.csv.gz", std::ios::binary);
	REQUIRE(input.good());
	const string original((std::istreambuf_iterator<char>(input)), std::istreambuf_iterator<char>());
	auto read_u16 = [&](idx_t offset) {
		return idx_t(uint8_t(original[offset])) | idx_t(uint8_t(original[offset + 1])) << 8;
	};
	// the second member ends with its ISIZE, the size it states
	const idx_t first_member_size = read_u16(16) + 1;
	const idx_t second_member_end = first_member_size + read_u16(first_member_size + 16) + 1;
	const idx_t isize_offset = second_member_end - 4;
	uint32_t isize = 0;
	for (idx_t i = 0; i < 4; i++) {
		isize |= uint32_t(uint8_t(original[isize_offset + i])) << (8 * i);
	}
	DuckDB db(nullptr);
	Connection con(db);
	for (int32_t delta : {-7, 7}) {
		auto corrupted = original;
		const auto stated = uint32_t(int64_t(isize) + delta);
		for (idx_t i = 0; i < 4; i++) {
			corrupted[isize_offset + i] = char((stated >> (8 * i)) & 0xFF);
		}
		const auto path = TestCreatePath("bgzf_wrong_isize.csv.gz");
		{
			std::ofstream output(path, std::ios::binary | std::ios::trunc);
			output.write(corrupted.data(), std::streamsize(corrupted.size()));
		}
		for (const string buffer_size : {"65536", "33554432"}) {
			INFO("size off by " << delta << ", buffer size " << buffer_size);
			auto result =
			    con.Query("SELECT count(*), sum(a), sum(b) FROM read_csv('" + path +
			              "', header=false, columns={'a': 'BIGINT', 'b': 'BIGINT'}, buffer_size=" + buffer_size + ")");
			// a block that holds the member checks its size - a member decoded in order is decoded without it
			if (result->HasError()) {
				REQUIRE(StringUtil::Contains(result->GetError(), "decompress to a different size than they state"));
			} else {
				REQUIRE(CHECK_COLUMN(*result, 0, {150000}));
				REQUIRE(CHECK_COLUMN(*result, 1, {Value::HUGEINT(11249925000)}));
				REQUIRE(CHECK_COLUMN(*result, 2, {Value::HUGEINT(74925000)}));
			}
			if (buffer_size == "65536") {
				REQUIRE(result->HasError());
			}
		}
	}
}

TEST_CASE("CSV compressed buffer manager: decoding past the end first leaves the buffers before it", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	con.BeginTransaction();
	CSVReaderOptions options;
	options.buffer_size_option.Set(65536);
	auto manager = CSVBufferManager::Open(*con.context, options, OpenFileInfo("data/csv/test/bgzf_members.csv.gz"));
	// members store their sizes, so a buffer past the end can be decoded first
	REQUIRE(!manager->GetBuffer(1000));
	shared_ptr<CSVBufferHandle> handle;
	REQUIRE(manager->GetBufferResidency(0, handle) != CSVBufferResidency::END_OF_FILE);
	REQUIRE(manager->GetBufferExtent(0).exists);
	auto first = manager->GetBuffer(0);
	REQUIRE(first);
	REQUIRE(first->actual_size == 65536);
	// every buffer up to the end is found, as when the buffers are decoded in order
	auto in_order = CSVBufferManager::Open(*con.context, options, OpenFileInfo("data/csv/test/bgzf_members.csv.gz"));
	for (idx_t buffer_idx = 0; buffer_idx < 1000; buffer_idx++) {
		auto expected = in_order->GetBuffer(buffer_idx);
		auto buffer = manager->GetBuffer(buffer_idx);
		REQUIRE(bool(buffer) == bool(expected));
		if (!buffer) {
			REQUIRE(buffer_idx > 1);
			break;
		}
		REQUIRE(buffer->actual_size == expected->actual_size);
	}
}

TEST_CASE("Sized decompress of a codec without a sized decompress callback runs its decoder", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterCodec(db, "test_identity", false, true);
	// the SQL function: exact size, one byte short, one byte too long and empty input
	auto result = con.Query("SELECT system.compression.test_identity_decompress('hello'::BLOB, 5)");
	REQUIRE(CHECK_COLUMN(result, 0, {Value::BLOB("hello")}));
	result = con.Query("SELECT octet_length(system.compression.test_identity_decompress(''::BLOB, 0))");
	REQUIRE(CHECK_COLUMN(result, 0, {0}));
	const vector<std::pair<string, idx_t>> wrong_sizes {{"hello", 4}, {"hello", 6}, {"", 1}};
	for (auto &entry : wrong_sizes) {
		result = con.Query(StringUtil::Format("SELECT system.compression.test_identity_decompress('%s'::BLOB, %llu)",
		                                      entry.first, entry.second));
		REQUIRE(result->HasError());
		REQUIRE(StringUtil::Contains(result->GetError(),
		                             StringUtil::Format("does not decompress to %llu bytes", entry.second)));
	}
	// the executor that readers of blocks of known size, such as Parquet pages, use
	con.BeginTransaction();
	auto function = FileCompressionFunction::GetSizedDecompress(*con.context, "test_identity");
	REQUIRE(function);
	BlockDecompressionExecutor executor(*con.context, *function);
	char output[8];
	for (auto &entry : wrong_sizes) {
		auto &input = entry.first;
		executor.Decompress(const_data_ptr_cast(input.data()), input.size(), data_ptr_cast(output), input.size());
		REQUIRE(string(output, input.size()) == input);
		REQUIRE_THROWS_WITH(
		    executor.Decompress(const_data_ptr_cast(input.data()), input.size(), data_ptr_cast(output), entry.second),
		    Catch::Contains(StringUtil::Format("does not decompress to %llu bytes", entry.second)));
	}
	con.Rollback();
}

namespace {

idx_t plain_codec_calls = 0;

//! A plain codec function, not created by FileCompressionCodecFunctions: reverses the bytes, returns NULL for "null"
//! and appends the level if it takes one
void ReverseBytes(DataChunk &args, ExpressionState &, Vector &result) {
	plain_codec_calls++;
	auto data = args.data[0].Values<string_t>();
	const bool with_level = args.ColumnCount() == 2 && args.data[1].GetType() == LogicalType::INTEGER;
	auto writer = FlatVector::Writer<string_t>(result, args.size());
	for (idx_t row = 0; row < args.size(); row++) {
		auto input = data[row].GetValue().GetString();
		if (input == "null") {
			writer.WriteNull();
			continue;
		}
		string output(input.rbegin(), input.rend());
		if (with_level) {
			output += std::to_string(args.data[1].Values<int32_t>()[row].GetValue());
		}
		writer.WriteValue(string_t(output));
	}
}

void RegisterPlainCodec(DuckDB &db, const string &codec) {
	const Identifier decompress_name(FileCompressionFunction::DecompressName(codec));
	ScalarFunction decompress(decompress_name, FileCompressionFunction::SizedDecompressArguments(), LogicalType::BLOB,
	                          ReverseBytes);
	decompress.GetProperties().SetProperty(FileCompressionFunction::CODEC_PROPERTY, Value(codec));
	ScalarFunctionSet decompress_set(decompress_name);
	decompress_set.AddFunction(std::move(decompress));
	RegisterFunctionSet(db, std::move(decompress_set));

	const Identifier compress_name(FileCompressionFunction::CompressName(codec));
	ScalarFunctionSet compress_set(compress_name);
	for (bool with_level : {false, true}) {
		vector<LogicalType> arguments {LogicalType::BLOB};
		if (with_level) {
			arguments.push_back(LogicalType::INTEGER);
		}
		ScalarFunction compress(compress_name, std::move(arguments), LogicalType::BLOB, ReverseBytes);
		compress.GetProperties().SetProperty(FileCompressionFunction::CODEC_PROPERTY, Value(codec));
		compress.GetProperties().SetProperty(FileCompressionFunction::COMPRESS_PROPERTY, Value::BOOLEAN(true));
		compress_set.AddFunction(std::move(compress));
	}
	RegisterFunctionSet(db, std::move(compress_set));
}

} // namespace

TEST_CASE("Block executors run plain codec functions through their expression", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterPlainCodec(db, "test_plain");
	con.BeginTransaction();
	auto decompress_function = FileCompressionFunction::GetSizedDecompress(*con.context, "test_plain");
	auto compress_function = FileCompressionFunction::GetCompress(*con.context, "test_plain", false);
	auto level_function = FileCompressionFunction::GetCompress(*con.context, "test_plain", true);
	REQUIRE(decompress_function);
	REQUIRE(compress_function);
	REQUIRE(level_function);
	BlockDecompressionExecutor decompressor(*con.context, *decompress_function);
	BlockCompressionExecutor compressor(*con.context, *compress_function, optional<int32_t>());
	BlockCompressionExecutor level_compressor(*con.context, *level_function, optional<int32_t>(7));

	// a round trip, long enough not to be inlined
	const string input = "the quick brown fox jumps over the lazy dog";
	const string reversed(input.rbegin(), input.rend());
	plain_codec_calls = 0;
	REQUIRE(compressor.Compress(const_data_ptr_cast(input.data()), input.size()).GetString() == reversed);
	string output(input.size(), '\0');
	decompressor.Decompress(const_data_ptr_cast(reversed.data()), reversed.size(), data_ptr_cast(&output[0]),
	                        output.size());
	REQUIRE(output == input);
	REQUIRE(level_compressor.Compress(const_data_ptr_cast(input.data()), input.size()).GetString() == reversed + "7");
	REQUIRE(plain_codec_calls == 3);
	compressor.Release();
	level_compressor.Release();

	// NULL results
	const string null_input = "null";
	REQUIRE_THROWS_WITH(compressor.Compress(const_data_ptr_cast(null_input.data()), null_input.size()),
	                    Catch::Contains("The compress function returned NULL"));
	REQUIRE_THROWS_WITH(level_compressor.Compress(const_data_ptr_cast(null_input.data()), null_input.size()),
	                    Catch::Contains("The compress function returned NULL"));
	REQUIRE_THROWS_WITH(decompressor.Decompress(const_data_ptr_cast(null_input.data()), null_input.size(),
	                                            data_ptr_cast(&output[0]), null_input.size()),
	                    Catch::Contains("The decompress function returned NULL"));
	REQUIRE(plain_codec_calls == 6);

	// a decompressed size that differs from the one asked for, shorter and longer
	for (idx_t out_size : {input.size() - 1, input.size() + 1}) {
		string sized_output(out_size, '\0');
		REQUIRE_THROWS_WITH(
		    decompressor.Decompress(const_data_ptr_cast(reversed.data()), reversed.size(),
		                            data_ptr_cast(&sized_output[0]), out_size),
		    Catch::Contains(StringUtil::Format("returned %llu bytes instead of %llu", input.size(), out_size)));
	}
	REQUIRE(plain_codec_calls == 8);

	// the executors keep working after an error
	decompressor.Decompress(const_data_ptr_cast(reversed.data()), reversed.size(), data_ptr_cast(&output[0]),
	                        output.size());
	REQUIRE(output == input);
	REQUIRE(compressor.Compress(const_data_ptr_cast(input.data()), input.size()).GetString() == reversed);
	REQUIRE(plain_codec_calls == 10);
	con.Rollback();
}

TEST_CASE("Block executors run replacement callbacks on built-in codecs", "[api]") {
	DuckDB db(nullptr);
	Connection con(db);
	con.BeginTransaction();
	auto native_compress = FileCompressionFunction::GetCompress(*con.context, "gzip", false);
	auto native_decompress = FileCompressionFunction::GetSizedDecompress(*con.context, "gzip");
	REQUIRE(native_compress);
	REQUIRE(native_decompress);

	const auto replacement = [](DataChunk &, ExpressionState &, Vector &) {
		throw InvalidInputException("replacement codec callback ran");
	};
	ScalarFunction compress(*native_compress);
	ScalarFunction decompress(*native_decompress);
	compress.SetFunctionCallback(replacement);
	decompress.SetFunctionCallback(replacement);

	BlockCompressionExecutor compressor(*con.context, compress, optional<int32_t>());
	BlockDecompressionExecutor decompressor(*con.context, decompress);
	const string input = "abc";
	string output(input.size(), '\0');
	REQUIRE_THROWS_WITH(compressor.Compress(const_data_ptr_cast(input.data()), input.size()),
	                    Catch::Contains("replacement codec callback ran"));
	REQUIRE_THROWS_WITH(decompressor.Decompress(const_data_ptr_cast(input.data()), input.size(),
	                                            data_ptr_cast(&output[0]), output.size()),
	                    Catch::Contains("replacement codec callback ran"));
	con.Rollback();
}
