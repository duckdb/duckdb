#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/multi_file/multi_file_input_state.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_buffer_manager.hpp"
#include "duckdb/execution/operator/csv_scanner/string_value_scanner.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/storage_info.hpp"
#include "test_helpers.hpp"

#include <chrono>
#include <condition_variable>
#include <thread>

using namespace duckdb;

// These tests hold the scan of an early part of a gzip file while the parts behind it are scanned, and look at the
// buffers the file keeps meanwhile. SQL cannot hold a scan at a row, cannot interrupt a query at that point, and
// cannot hold or return the usage of one buffer of a buffer manager.

#ifndef DUCKDB_NO_THREADS

namespace {

constexpr auto TEST_TIMEOUT = std::chrono::seconds(60);
constexpr idx_t BUFFER_SIZE = 256 * 1024;
//! "%016d\n": a row does not end where a buffer does
constexpr idx_t ROW_SIZE = 17;
//! close to 39 buffers per file
constexpr int64_t ROWS = 600000;
constexpr int64_t SECOND_FILE = 1000000000;
constexpr idx_t THREADS = 4;
//! A part is a buffer with buffers of this size, so parts start in as many buffers as there are threads
constexpr idx_t WINDOW_BUFFERS = THREADS;
//! The last row that starts in the last buffer of the first window of a file. It ends in the buffer behind it
constexpr int64_t LAST_ROW_OF_WINDOW = (WINDOW_BUFFERS * BUFFER_SIZE - 1) / ROW_SIZE;

template <class CONDITION>
bool WaitFor(CONDITION condition) {
	const auto deadline = std::chrono::steady_clock::now() + TEST_TIMEOUT;
	while (!condition()) {
		if (std::chrono::steady_clock::now() > deadline) {
			return false;
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	}
	return true;
}

//! What the scans of the query have passed through hold_scan, which holds the scan of the first row of either file
//! while its gate is closed
struct HeldScans {
	void Reset(bool hold_p) {
		lock_guard<mutex> guard(lock);
		hold = hold_p;
		for (idx_t file = 0; file < 2; file++) {
			rows[file] = 0;
			last_row[file] = -1;
		}
		held = 0;
	}
	void Release() {
		{
			lock_guard<mutex> guard(lock);
			hold = false;
		}
		released.notify_all();
	}
	void Pass(int64_t value) {
		const idx_t file = value >= SECOND_FILE ? 1 : 0;
		const int64_t row = value - (file == 1 ? SECOND_FILE : 0);
		unique_lock<mutex> guard(lock);
		if (row == 0 && hold) {
			held++;
			if (!released.wait_for(guard, TEST_TIMEOUT, [&]() { return !hold; })) {
				throw IOException("the scan held by the test was never released");
			}
		}
		rows[file]++;
		last_row[file] = MaxValue(last_row[file], row);
	}
	idx_t Held() {
		lock_guard<mutex> guard(lock);
		return held;
	}
	idx_t Rows() {
		lock_guard<mutex> guard(lock);
		return rows[0] + rows[1];
	}
	int64_t LastRow(idx_t file) {
		lock_guard<mutex> guard(lock);
		return last_row[file];
	}
	//! Whether no row passes for a while: the scans wait
	bool Quiet() {
		idx_t passed = Rows();
		return WaitFor([&]() {
			std::this_thread::sleep_for(std::chrono::milliseconds(200));
			const auto now = Rows();
			const bool quiet = now == passed;
			passed = now;
			return quiet;
		});
	}

	mutex lock;
	std::condition_variable released;
	bool hold = false;
	idx_t held = 0;
	idx_t rows[2] = {0, 0};
	int64_t last_row[2] = {-1, -1};
};

HeldScans held_scans;

void HoldScan(DataChunk &args, ExpressionState &, Vector &result) {
	UnaryExecutor::Execute<int64_t, int64_t>(args.data[0], result, args.size(), [](int64_t value) {
		held_scans.Pass(value);
		return value;
	});
}

//! Runs a statement on a thread of its own
struct RunningStatement {
	RunningStatement(Connection &con_p, PreparedStatement &statement) : con(con_p) {
		runner = std::thread([this, &statement]() {
			result = statement.Execute();
			done = true;
		});
	}
	~RunningStatement() {
		if (runner.joinable()) {
			// the test failed: leave no thread behind
			held_scans.Release();
			con.Interrupt();
			runner.join();
		}
	}
	duckdb::unique_ptr<QueryResult> &Finish() {
		REQUIRE(WaitFor([&]() { return done.load(); }));
		runner.join();
		return result;
	}

	Connection &con;
	std::thread runner;
	duckdb::unique_ptr<QueryResult> result;
	atomic<bool> done {false};
};

idx_t CSVReaderMemory(Connection &con) {
	auto result = con.Query("SELECT memory_usage_bytes FROM duckdb_memory() WHERE tag = 'CSV_READER'");
	REQUIRE_NO_FAIL(*result);
	return result->Collection().GetValue(0, 0).GetValue<idx_t>();
}

struct CountingListener : public InputListener {
	void InputAdvanced() override {
		advanced++;
	}
	void InputReleased() override {
		released++;
	}
	atomic<idx_t> advanced {0};
	atomic<idx_t> released {0};
};

idx_t RetainedBuffers(CSVBufferManager &buffer_manager, idx_t buffer_count) {
	idx_t retained = 0;
	for (idx_t buffer_idx = 0; buffer_idx < buffer_count; buffer_idx++) {
		idx_t actual_size;
		bool is_last;
		retained += buffer_manager.TryGetBufferInfo(buffer_idx, actual_size, is_last) ? 1 : 0;
	}
	return retained;
}

//! Writes the result of a query as a CSV file in one gzip member, as gzip does. COPY writes members that are compressed
//! on their own, which are not decoded in order
void WriteGzipMember(Connection &con, const string &query, const string &path, const string &options = string()) {
	const auto plain_path = path + ".plain.csv";
	REQUIRE_NO_FAIL(con.Query("COPY (" + query + ") TO '" + plain_path + "' (FORMAT csv" + options + ")"));
	REQUIRE_NO_FAIL(con.Query("COPY (SELECT system.compression.gzip_compress(content) FROM read_blob('" + plain_path +
	                          "')) TO '" + path + "' (FORMAT BLOB, COMPRESSION none)"));
}

} // namespace

TEST_CASE("A gzip CSV file keeps a bounded number of buffers while an early scan is held", "[api][csv]") {
	// Parked scans, scans that block their thread, and both again after a cancelled execution. Each of them for a
	// file that is read in blocks by a CSVCompressedBufferManager, and for a file in another encoding than UTF-8,
	// which is read front to back by a CSVSequentialBufferManager
	for (idx_t mode = 0; mode < 8; mode++) {
		const bool synchronous = mode % 2 == 1;
		const bool cancel_first = (mode / 2) % 2 == 1;
		const bool sequential = mode >= 4;
		DuckDB db(nullptr);
		Connection con(db);
		Connection observer(db);
		const auto first_path = TestCreatePath("scan_window_a.csv.gz");
		const auto second_path = TestCreatePath("scan_window_b.csv.gz");
		const auto rows = to_string(ROWS);
		WriteGzipMember(con, "SELECT printf('%016d', range) FROM range(" + rows + ")", first_path, ", HEADER false");
		WriteGzipMember(con, "SELECT printf('%016d', range + " + to_string(SECOND_FILE) + ") FROM range(" + rows + ")",
		                second_path, ", HEADER false");
		auto &fs = FileSystem::GetFileSystem(*con.context);
		const idx_t compressed_size =
		    NumericCast<idx_t>(fs.OpenFile(first_path, FileFlags::FILE_FLAGS_READ)->GetFileSize() +
		                       fs.OpenFile(second_path, FileFlags::FILE_FLAGS_READ)->GetFileSize());
		auto expected = con.Query("SELECT (sum(range) + sum(range + " + to_string(SECOND_FILE) +
		                          "))::VARCHAR FROM range(" + rows + ")");
		REQUIRE_NO_FAIL(*expected);
		CreateScalarFunctionInfo hold_scan(
		    ScalarFunction("hold_scan", {LogicalType::BIGINT}, LogicalType::BIGINT, HoldScan));
		con.context->RegisterFunction(hold_scan);

		REQUIRE_NO_FAIL(con.Query("SET threads=" + to_string(THREADS)));
		// the input budget is an eighth of the memory limit: both files are admitted
		REQUIRE_NO_FAIL(con.Query("SET async_threads=0"));
		// Either file has 10 MB of CSV. Without a temporary directory nothing a file keeps can be written out, so
		// the limit holds what is in memory: five buffers per file, and what the query needs next to them
		REQUIRE_NO_FAIL(con.Query("SET temp_directory=''"));
		REQUIRE_NO_FAIL(con.Query("SET memory_limit='12MiB'"));
		if (synchronous) {
			REQUIRE_NO_FAIL(con.Query("SET debug_physical_table_scan_execution_strategy='synchronous'"));
		}
		auto statement =
		    con.Prepare("SELECT sum(hold_scan(i))::VARCHAR FROM read_csv(['" + first_path + "', '" + second_path +
		                "'], header = false, columns = {'i': 'BIGINT'}, buffer_size = " + to_string(BUFFER_SIZE) +
		                (sequential ? ", encoding = 'latin-1'" : "") + ")");
		REQUIRE(!statement->HasError());

		for (idx_t execution = 0; execution < (cancel_first ? 2U : 1U); execution++) {
			const bool cancel = cancel_first && execution == 0;
			INFO("synchronous " << synchronous << ", cancelled first " << cancel_first << ", sequential " << sequential
			                    << ", execution " << execution);
			held_scans.Reset(true);
			RunningStatement running(con, *statement);
			// The scan of the first part of either file is held at its first row. The other threads scan the parts
			// that start in the three buffers behind it, the last of which ends in the fifth buffer
			const bool window_scanned = WaitFor([&]() {
				return held_scans.Held() == 2 && held_scans.LastRow(0) == LAST_ROW_OF_WINDOW &&
				       held_scans.LastRow(1) == LAST_ROW_OF_WINDOW;
			});
			INFO("held " << held_scans.Held() << ", last rows " << held_scans.LastRow(0) << " and "
			             << held_scans.LastRow(1) << ", CSV reader memory " << CSVReaderMemory(observer));
			REQUIRE(window_scanned);
			// and then wait: the first buffer is kept for the scan that is held, and with it the ones behind it
			REQUIRE(held_scans.Quiet());
			REQUIRE(held_scans.LastRow(0) == LAST_ROW_OF_WINDOW);
			REQUIRE(held_scans.LastRow(1) == LAST_ROW_OF_WINDOW);
			const auto retained = CSVReaderMemory(observer);
			INFO("CSV reader memory " << retained);
			// What the admissions of the two files charge: the buffers of the window and the one behind it, as they
			// are allocated. Next to them, the bind data keeps the buffer the first file was sniffed with
			const idx_t buffer_allocation =
			    BufferManager::GetAllocSize(BUFFER_SIZE + Storage::DEFAULT_BLOCK_HEADER_SIZE);
			const idx_t retained_buffers = (2 * (WINDOW_BUFFERS + 1) + 1) * buffer_allocation;
			if (sequential) {
				REQUIRE(retained == retained_buffers);
			} else {
				// The block reader also holds compressed data it has read ahead of the decoder, under a bound of its
				// own. That is no more than the files, which are a fraction of the 78 buffers they decompress to
				REQUIRE(retained >= retained_buffers);
				REQUIRE(retained - retained_buffers <= 2 * compressed_size + 2 * buffer_allocation);
			}

			if (cancel) {
				con.Interrupt();
				held_scans.Release();
				auto &result = running.Finish();
				REQUIRE(result->HasError());
				continue;
			}
			// The scans that were held finish their part, which ends in the second buffer, and return the first.
			// The scans that waited go on
			held_scans.Release();
			auto &result = running.Finish();
			REQUIRE_NO_FAIL(*result);
			REQUIRE(result->Collection().GetValue(0, 0) == expected->Collection().GetValue(0, 0));
			REQUIRE(held_scans.Rows() == NumericCast<idx_t>(2 * ROWS));
		}
	}
}

TEST_CASE("A sequential CSV file hands out parts within a window of the buffers it keeps", "[api][csv]") {
	DuckDB db(nullptr);
	Connection con(db);
	Connection observer(db);
	// a part is a buffer with buffers of this size: parts start in two buffers
	REQUIRE_NO_FAIL(con.Query("SET threads=2"));
	auto path = TestCreatePath("scan_window.csv.gz");
	WriteGzipMember(con, "SELECT range AS i, repeat('x', 100) AS s FROM range(60000)", path);
	con.BeginTransaction();
	{
		CSVReaderOptions options;
		// 6 MB of CSV in buffers of 512 KB
		options.buffer_size_option = 512 * 1024;
		// a file in another encoding than UTF-8 is read front to back by a CSVSequentialBufferManager
		options.encoding = "latin-1";
		auto buffer_manager = CSVBufferManager::Open(*con.context, options, OpenFileInfo(path));
		const auto buffer_allocation = buffer_manager->GetBufferAllocationSize();
		idx_t actual_size;
		bool is_last;

		// without a listener the scan of the file is not held to a window
		buffer_manager->StartScan(false);
		REQUIRE(buffer_manager->InScanWindow(7));

		// The listener is the input state of a scan, which admits the file with the charge it reports
		buffer_manager->StartScan(false);
		auto generation = buffer_manager->ScanGeneration();
		auto input_state = make_shared_ptr<MultiFileInputState>(nullptr, 0);
		REQUIRE(buffer_manager->ScanWindowBuffers() == 2);
		const idx_t retained_limit = buffer_manager->RetainedBufferLimit();
		// what the scan of the file reports with its pending input
		const auto charge = buffer_manager->ReadAheadCharge();
		REQUIRE(charge == retained_limit * buffer_allocation);
		auto permit = input_state->TryAdmit(charge);
		REQUIRE(permit);
		buffer_manager->SetReadListener(input_state);

		// Parts start in the first two buffers. The scan of the first buffer is held: its usage is what a part
		// keeps of the buffer it starts in
		auto first_usage = make_shared_ptr<CSVBufferUsage>(*buffer_manager, 0);
		REQUIRE(buffer_manager->InScanWindow(0));
		REQUIRE(buffer_manager->InScanWindow(1));
		REQUIRE_FALSE(buffer_manager->InScanWindow(2));
		// the file is read one buffer past the window, where the rows of its last buffer end
		REQUIRE(buffer_manager->ReadAhead(1, generation));
		REQUIRE(buffer_manager->ReadAhead(2, generation));
		REQUIRE(buffer_manager->TryGetBufferInfo(2, actual_size, is_last));
		// and no further, however often it is asked
		REQUIRE(buffer_manager->ReadAhead(3, generation));
		REQUIRE_FALSE(buffer_manager->TryGetBufferInfo(3, actual_size, is_last));
		REQUIRE(RetainedBuffers(*buffer_manager, 12) == retained_limit);
		// the admission covers what the buffers take in memory
		REQUIRE(CSVReaderMemory(observer) == retained_limit * buffer_allocation);
		REQUIRE(CSVReaderMemory(observer) == input_state->AdmittedBytes());

		// The parts of the second buffer are done. It is kept: the last row of the first buffer ends in it, and
		// the scan of that row is the one that is held. The window does not move
		const auto epoch = input_state->Epoch();
		{ CSVBufferUsage second_usage(*buffer_manager, 1); }
		REQUIRE(buffer_manager->TryGetBufferInfo(1, actual_size, is_last));
		REQUIRE_FALSE(input_state->HasReleasedInput());
		REQUIRE_FALSE(buffer_manager->InScanWindow(2));
		REQUIRE(buffer_manager->ReadAhead(3, generation));
		REQUIRE_FALSE(buffer_manager->TryGetBufferInfo(3, actual_size, is_last));

		// The scan that was held is done: both buffers are returned, and the listener takes note of it. It is
		// called with the locks of the file held, so the scans that wait are woken later
		first_usage.reset();
		REQUIRE_FALSE(buffer_manager->TryGetBufferInfo(0, actual_size, is_last));
		REQUIRE_FALSE(buffer_manager->TryGetBufferInfo(1, actual_size, is_last));
		REQUIRE(input_state->HasReleasedInput());
		REQUIRE(input_state->Epoch() == epoch);
		REQUIRE(input_state->FlushReleased());
		REQUIRE(input_state->Epoch() == epoch + 1);
		REQUIRE_FALSE(input_state->FlushReleased());
		REQUIRE(input_state->Epoch() == epoch + 1);

		// the window starts at the third buffer now
		REQUIRE(buffer_manager->InScanWindow(3));
		REQUIRE_FALSE(buffer_manager->InScanWindow(4));
		REQUIRE(buffer_manager->ReadAhead(3, generation));
		REQUIRE(buffer_manager->ReadAhead(4, generation));
		REQUIRE(buffer_manager->ReadAhead(5, generation));
		REQUIRE(buffer_manager->TryGetBufferInfo(4, actual_size, is_last));
		REQUIRE_FALSE(buffer_manager->TryGetBufferInfo(5, actual_size, is_last));
		REQUIRE(RetainedBuffers(*buffer_manager, 12) == retained_limit);

		// A usage of this scan that outlives it returns nothing of the next scan, and its listener is not told
		auto stale_usage = make_shared_ptr<CSVBufferUsage>(*buffer_manager, 3);
		buffer_manager->StartScan(false);
		generation = buffer_manager->ScanGeneration();
		auto listener = make_shared_ptr<CountingListener>();
		// The first part of this scan starts in the fourth buffer, as behind rows that are skipped. No scan returns
		// the buffers before it: they are released when the window is set up
		REQUIRE(buffer_manager->TryGetBufferInfo(2, actual_size, is_last));
		buffer_manager->SetReadListener(listener, 3);
		REQUIRE_FALSE(buffer_manager->TryGetBufferInfo(2, actual_size, is_last));
		stale_usage.reset();
		REQUIRE(listener->released == 0);
		REQUIRE(buffer_manager->TryGetBufferInfo(3, actual_size, is_last));
		// the window is counted from the fourth buffer
		REQUIRE(buffer_manager->InScanWindow(4));
		REQUIRE_FALSE(buffer_manager->InScanWindow(5));
		REQUIRE(buffer_manager->ReadAhead(5, generation));
		REQUIRE(buffer_manager->TryGetBufferInfo(5, actual_size, is_last));
		REQUIRE(buffer_manager->ReadAhead(6, generation));
		REQUIRE_FALSE(buffer_manager->TryGetBufferInfo(6, actual_size, is_last));
		REQUIRE(RetainedBuffers(*buffer_manager, 12) == retained_limit);
		REQUIRE(CSVReaderMemory(observer) == retained_limit * buffer_allocation);
		// and moves on when the parts of that buffer are done
		{ CSVBufferUsage usage(*buffer_manager, 3); }
		REQUIRE(listener->released == 1);
		REQUIRE_FALSE(buffer_manager->TryGetBufferInfo(3, actual_size, is_last));
		REQUIRE(buffer_manager->InScanWindow(5));
		REQUIRE(buffer_manager->ReadAhead(6, generation));
		REQUIRE(buffer_manager->TryGetBufferInfo(6, actual_size, is_last));
		REQUIRE(RetainedBuffers(*buffer_manager, 12) == retained_limit);
	}
	{
		// The window of a scan is as large as the threads there are when its listener is set. The file is admitted
		// later, with the first input its scan waits for, and the number of threads can be set in between, by
		// another connection as well. The charge is for the window the scan has, not for one of the threads there
		// are by then: the file is read as far as that window reaches
		REQUIRE_NO_FAIL(observer.Query("SET threads=4"));
		CSVReaderOptions options;
		options.buffer_size_option = 512 * 1024;
		// a file in another encoding than UTF-8 is read front to back by a CSVSequentialBufferManager
		options.encoding = "latin-1";
		auto buffer_manager = CSVBufferManager::Open(*con.context, options, OpenFileInfo(path));
		const auto buffer_allocation = buffer_manager->GetBufferAllocationSize();
		idx_t actual_size;
		bool is_last;
		buffer_manager->StartScan(false);
		const auto generation = buffer_manager->ScanGeneration();
		auto input_state = make_shared_ptr<MultiFileInputState>(nullptr, 0);
		buffer_manager->SetReadListener(input_state);
		REQUIRE(buffer_manager->ScanWindowBuffers() == 4);

		REQUIRE_NO_FAIL(observer.Query("SET threads=2"));
		REQUIRE(buffer_manager->ScanWindowBuffers() == 4);
		const auto charge = buffer_manager->ReadAheadCharge();
		REQUIRE(charge == 5 * buffer_allocation);
		auto permit = input_state->TryAdmit(charge);
		REQUIRE(permit);

		auto first_usage = make_shared_ptr<CSVBufferUsage>(*buffer_manager, 0);
		REQUIRE(buffer_manager->InScanWindow(3));
		REQUIRE_FALSE(buffer_manager->InScanWindow(4));
		for (idx_t buffer_idx = 1; buffer_idx <= 5; buffer_idx++) {
			REQUIRE(buffer_manager->ReadAhead(buffer_idx, generation));
		}
		REQUIRE(buffer_manager->TryGetBufferInfo(4, actual_size, is_last));
		REQUIRE_FALSE(buffer_manager->TryGetBufferInfo(5, actual_size, is_last));
		REQUIRE(RetainedBuffers(*buffer_manager, 12) == 5);
		REQUIRE(CSVReaderMemory(observer) == input_state->AdmittedBytes());

		// the next scan of the file has the window of the threads there are now
		buffer_manager->StartScan(false);
		REQUIRE(buffer_manager->ScanWindowBuffers() == 2);
	}
	con.Rollback();
}

#endif
