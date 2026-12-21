#include "catch.hpp"
#include "duckdb.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/multi_file/multi_file_input_state.hpp"
#include "duckdb/common/multi_file/table_function_multi_file.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_buffer_manager.hpp"
#include "duckdb/execution/operator/csv_scanner/scanner_boundary.hpp"
#include "duckdb/execution/operator/csv_scanner/string_value_scanner.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "test_helpers.hpp"

#include <chrono>
#include <fstream>
#include <thread>

using namespace duckdb;

// These tests hold a file open, a read of its input or one of its scans at a chosen point, and look at the admissions
// of the scan while they do. SQL can do neither: the interleavings below only happen by chance with real files, and
// the admissions are not visible in a result.

#ifndef DUCKDB_NO_THREADS

namespace {

constexpr auto TEST_TIMEOUT = std::chrono::seconds(60);

//! Returns whether the condition became true before the timeout: nothing here waits without a bound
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

//! Threads pass an open gate. They wait at a closed one until the test opens it
class Gate {
public:
	void Close() {
		lock_guard<mutex> guard(lock);
		open = false;
	}
	void Open() {
		{
			lock_guard<mutex> guard(lock);
			open = true;
		}
		opened.notify_all();
	}
	void Pass() {
		unique_lock<mutex> guard(lock);
		waiting++;
		const bool passed = opened.wait_for(guard, TEST_TIMEOUT, [&]() { return open; });
		waiting--;
		if (!passed) {
			throw IOException("a gate of the test was never opened");
		}
	}
	idx_t Waiting() {
		lock_guard<mutex> guard(lock);
		return waiting;
	}

private:
	mutex lock;
	std::condition_variable opened;
	bool open = true;
	idx_t waiting = 0;
};

//! A file that is read front to back. Each of its parts is one scan of one row, which can be claimed once the input
//! of the part was read. The end of the file takes one more read to find
struct ControlledFile {
	explicit ControlledFile(idx_t parts_p) : parts(parts_p) {
	}

	const idx_t parts;
	idx_t charge = 1024 * 1024;
	//! Passed when the file is opened, when its input is read, and by a scan of part held_part (or of any part)
	Gate open_gate;
	Gate read_gate;
	Gate scan_gate;
	optional_idx held_part;
	bool fail_read = false;
	bool fail_scan = false;
	//! A scan reads the input behind its own part itself, like a parser that runs into the end of its buffer
	bool scans_read_on = false;
	//! The most scans that hold input of the file at one time. A scan holds it until its thread asks for the next
	//! scan or is done, like a parser that keeps its buffer. The file reports WAITING rather than hand out more
	optional_idx window;
	//! The file reports WAITING whatever it has, until the test lets it go on
	atomic<bool> defer {false};
	//! No thread of the scan gets to read this input or the input behind it: as if another thread were reading it
	optional_idx read_limit;

	mutex lock;
	idx_t generation = 0;
	//! The parts whose input was read, and whether the end of the file was
	idx_t available = 0;
	bool end_found = false;
	idx_t claimed = 0;
	//! The scans that hold input
	idx_t holding = 0;
	bool reading = false;
	weak_ptr<InputListener> listener;

	atomic<idx_t> claim_attempts {0};
	atomic<idx_t> reads {0};
	atomic<bool> exhausted {false};

	//! Reads the given input. Whoever calls this is a producer of input: the listener is told by all of them.
	//! Returns false when another thread is reading
	bool Advance(idx_t input_idx, idx_t generation_p) {
		{
			lock_guard<mutex> guard(lock);
			if (generation_p != generation || input_idx != available || end_found) {
				// of an earlier scan, or read meanwhile
				return true;
			}
			if (reading || (read_limit.IsValid() && input_idx >= read_limit.GetIndex())) {
				return false;
			}
			reading = true;
		}
		shared_ptr<InputListener> told;
		bool failed = false;
		try {
			read_gate.Pass();
		} catch (...) {
			failed = true;
		}
		{
			lock_guard<mutex> guard(lock);
			reading = false;
			failed = failed || fail_read;
			if (!failed && generation_p == generation && input_idx == available && !end_found) {
				reads++;
				if (available == parts) {
					end_found = true;
				} else {
					available++;
				}
			}
			told = listener.lock();
		}
		if (told) {
			told->InputAdvanced();
		}
		if (failed) {
			throw IOException("injected read error");
		}
		return true;
	}

	//! Input that arrives without a thread of the scan having asked for it
	void Publish() {
		shared_ptr<InputListener> told;
		{
			lock_guard<mutex> guard(lock);
			if (available == parts) {
				end_found = true;
			} else {
				available++;
			}
			told = listener.lock();
		}
		if (told) {
			told->InputAdvanced();
		}
	}

	idx_t Claimed() {
		lock_guard<mutex> guard(lock);
		return claimed;
	}
};

mutex files_lock;
unordered_map<string, shared_ptr<ControlledFile>> files;
//! The input state of the scan that last had a listener set
weak_ptr<MultiFileInputState> scan_input_state;
atomic<idx_t> active_scans {0};
atomic<idx_t> max_active_scans {0};
//! The scans that were handed out, the ones their thread was told to finish, and the times a thread was told to
//! finish a scan it had finished already or never had
atomic<idx_t> claimed_batches {0};
atomic<idx_t> finished_batches {0};
atomic<idx_t> repeated_finishes {0};

shared_ptr<ControlledFile> GetFile(const string &path) {
	lock_guard<mutex> guard(files_lock);
	auto entry = files.find(path);
	if (entry == files.end()) {
		throw InternalException("No controlled file for %s", path);
	}
	return entry->second;
}

idx_t ClaimAttempts() {
	lock_guard<mutex> guard(files_lock);
	idx_t result = 0;
	for (auto &entry : files) {
		result += entry.second->claim_attempts;
	}
	return result;
}

shared_ptr<MultiFileInputState> InputState() {
	lock_guard<mutex> guard(files_lock);
	return scan_input_state.lock();
}

struct ControlledBindData : public TableFunctionData {
	shared_ptr<ControlledFile> file;
};

struct ControlledGlobalState : public GlobalTableFunctionState {
	idx_t generation = 0;
	idx_t MaxThreads() const override {
		return 8;
	}
};

struct ControlledLocalState : public LocalTableFunctionState {
	~ControlledLocalState() override {
		ReturnInput();
	}
	//! The scan is done with the input it held. The listener is told with the lock of the file held, as a CSV file
	//! tells it with the locks of its scan held
	void ReturnInput() {
		if (!held_file) {
			return;
		}
		lock_guard<mutex> guard(held_file->lock);
		held_file->holding--;
		const auto told = held_file->listener.lock();
		if (told) {
			told->InputReleased();
		}
		held_file = nullptr;
	}

	optional_idx part;
	shared_ptr<ControlledFile> held_file;
	//! Whether the thread was handed a scan that it was not told to finish yet
	bool unfinished = false;
};

unique_ptr<FunctionData> ControlledBind(ClientContext &, TableFunctionBindInput &input,
                                        vector<LogicalType> &return_types, vector<Identifier> &names) {
	return_types.emplace_back(LogicalType::BIGINT);
	names.emplace_back("i");
	auto result = make_uniq<ControlledBindData>();
	result->file = GetFile(input.inputs[0].GetValue<string>());
	return std::move(result);
}

//! Opens the file: a scan of it starts
unique_ptr<GlobalTableFunctionState> ControlledInitGlobal(ClientContext &, TableFunctionInitInput &input) {
	auto &file = *input.bind_data->Cast<ControlledBindData>().file;
	file.open_gate.Pass();
	auto result = make_uniq<ControlledGlobalState>();
	lock_guard<mutex> guard(file.lock);
	result->generation = ++file.generation;
	file.available = 0;
	file.end_found = false;
	file.claimed = 0;
	file.holding = 0;
	file.exhausted = false;
	file.listener.reset();
	return std::move(result);
}

unique_ptr<LocalTableFunctionState> ControlledInitLocal(ExecutionContext &, TableFunctionInitInput &,
                                                        GlobalTableFunctionState *) {
	return make_uniq<ControlledLocalState>();
}

ScanClaimResult ControlledTryClaimBatch(ClientContext &, TableFunctionInput &input, PendingInput &pending) {
	auto &file = *input.bind_data->Cast<ControlledBindData>().file;
	auto &lstate = input.local_state->Cast<ControlledLocalState>();
	file.claim_attempts++;
	lstate.ReturnInput();
	lock_guard<mutex> guard(file.lock);
	lstate.part = optional_idx();
	if (file.defer) {
		return ScanClaimResult::WAITING;
	}
	if (file.claimed < file.available) {
		if (file.window.IsValid() && file.holding >= file.window.GetIndex()) {
			return ScanClaimResult::WAITING;
		}
		lstate.part = file.claimed++;
		lstate.held_file = input.bind_data->Cast<ControlledBindData>().file;
		file.holding++;
		lstate.unfinished = true;
		claimed_batches++;
		return ScanClaimResult::CLAIMED;
	}
	if (file.end_found) {
		file.exhausted = true;
		return ScanClaimResult::EXHAUSTED;
	}
	pending.input_idx = file.available;
	pending.generation = file.generation;
	pending.charge = file.charge;
	return ScanClaimResult::PENDING;
}

//! The claim of a scan that hands out its files in order, which reads the input it waits for
bool ControlledClaimBatch(ClientContext &context, TableFunctionInput &input) {
	auto &file = *input.bind_data->Cast<ControlledBindData>().file;
	while (true) {
		PendingInput pending;
		switch (ControlledTryClaimBatch(context, input, pending)) {
		case ScanClaimResult::CLAIMED:
			return true;
		case ScanClaimResult::EXHAUSTED:
			return false;
		case ScanClaimResult::PENDING:
			file.Advance(pending.input_idx, pending.generation);
			break;
		case ScanClaimResult::WAITING:
			// the scans of another thread return their input
			std::this_thread::yield();
			break;
		}
	}
}

//! The thread is done with the scan it was handed last
void ControlledFinishBatch(ClientContext &, TableFunctionInput &input) {
	auto &lstate = input.local_state->Cast<ControlledLocalState>();
	if (lstate.unfinished) {
		lstate.unfinished = false;
		finished_batches++;
	} else {
		repeated_finishes++;
	}
	lstate.ReturnInput();
}

bool ControlledReadInput(ClientContext &, TableFunctionInput &input, const PendingInput &pending) {
	return input.bind_data->Cast<ControlledBindData>().file->Advance(pending.input_idx, pending.generation);
}

void ControlledSetInputListener(ClientContext &, TableFunctionInput &input, const weak_ptr<InputListener> &listener) {
	auto &file = *input.bind_data->Cast<ControlledBindData>().file;
	{
		lock_guard<mutex> guard(files_lock);
		scan_input_state = shared_ptr_cast<InputListener, MultiFileInputState>(listener.lock());
	}
	lock_guard<mutex> guard(file.lock);
	file.listener = listener;
}

void ControlledFunction(ClientContext &, TableFunctionInput &input, DataChunk &output) {
	auto &file = *input.bind_data->Cast<ControlledBindData>().file;
	auto &gstate = input.global_state->Cast<ControlledGlobalState>();
	auto &lstate = input.local_state->Cast<ControlledLocalState>();
	if (!lstate.part.IsValid()) {
		output.SetChildCardinality(0);
		return;
	}
	const auto part = lstate.part.GetIndex();
	lstate.part = optional_idx();
	const auto active = ++active_scans;
	idx_t seen = max_active_scans;
	while (seen < active && !max_active_scans.compare_exchange_weak(seen, active)) {
	}
	try {
		if (!file.held_part.IsValid() || file.held_part.GetIndex() == part) {
			file.scan_gate.Pass();
		}
		if (file.fail_scan) {
			throw IOException("injected scan error");
		}
		if (file.scans_read_on) {
			file.Advance(part + 1, gstate.generation);
		}
	} catch (...) {
		--active_scans;
		throw;
	}
	--active_scans;
	FlatVector::GetDataMutable<int64_t>(output.data[0])[0] = 1;
	output.SetChildCardinality(1);
}

TableFunction ControlledSingleFileFunction() {
	TableFunction result("controlled_scan_single_file", {LogicalType::VARCHAR}, ControlledFunction, ControlledBind,
	                     ControlledInitGlobal, ControlledInitLocal);
	return result;
}

TableFunctionMultiFileSettings ControlledSettings() {
	TableFunctionMultiFileSettings settings;
	settings.claim_batch = ControlledClaimBatch;
	settings.try_claim_batch = ControlledTryClaimBatch;
	settings.read_input = ControlledReadInput;
	settings.set_input_listener = ControlledSetInputListener;
	settings.finish_batch = ControlledFinishBatch;
	return settings;
}

void RegisterControlledScan(DuckDB &db) {
	ExtensionInfo extension_info {};
	ExtensionActiveLoad load_info {*db.instance, extension_info, "test_extension", ""};
	ExtensionLoader loader {load_info};
	loader.RegisterFunction(TableFunctionMultiFileWrapper::CreateFunctionSet(
	    ControlledSingleFileFunction(), Identifier("controlled_scan"), ControlledSettings()));
}

//! The files of a test, in the order of the scan
struct ControlledFiles {
	explicit ControlledFiles(const vector<idx_t> &parts) {
		lock_guard<mutex> guard(files_lock);
		files.clear();
		scan_input_state.reset();
		active_scans = 0;
		max_active_scans = 0;
		claimed_batches = 0;
		finished_batches = 0;
		repeated_finishes = 0;
		for (idx_t i = 0; i < parts.size(); i++) {
			// the multi-file wrapper globs its files, so they have to exist. Their content is never read
			auto path = TestCreatePath("controlled_file_" + to_string(i));
			std::ofstream file(path);
			file << "unused" << std::endl;
			file.close();
			list.push_back(make_shared_ptr<ControlledFile>(parts[i]));
			files[path] = list.back();
			paths += (i == 0 ? "'" : ", '") + path + "'";
		}
		query = "SELECT sum(i) FROM controlled_scan([" + paths + "])";
	}
	~ControlledFiles() {
		OpenGates();
	}
	//! A test that failed leaves no thread behind a gate
	void OpenGates() {
		for (auto &file : list) {
			file->open_gate.Open();
			file->read_gate.Open();
			file->scan_gate.Open();
		}
	}

	ControlledFile &operator[](idx_t i) {
		return *list[i];
	}

	vector<shared_ptr<ControlledFile>> list;
	string paths;
	string query;
};

//! Runs a query on a thread of its own, so the test can hold it at its gates
struct RunningQuery {
	RunningQuery(Connection &con_p, ControlledFiles &scan_files_p, const string &query_p = string())
	    : con(con_p), scan_files(scan_files_p), query(query_p.empty() ? scan_files_p.query : query_p) {
		runner = std::thread([this]() {
			result = con.Query(query);
			done = true;
		});
	}
	~RunningQuery() {
		if (runner.joinable()) {
			// The test failed. A query that still waits with its gates open and interrupted is a hang of the scan:
			// the join then lasts until the test runner gives up on the test
			scan_files.OpenGates();
			con.Interrupt();
			runner.join();
		}
	}
	//! Call once the gates the query waits at are open
	duckdb::unique_ptr<QueryResult> &Finish() {
		REQUIRE(WaitFor([&]() { return done.load(); }));
		runner.join();
		return result;
	}

	Connection &con;
	ControlledFiles &scan_files;
	const string query;
	std::thread runner;
	duckdb::unique_ptr<QueryResult> result;
	atomic<bool> done {false};
};

//! Whether the scans of the query make no attempt to claim for a while: they wait, they do not poll
bool ClaimsAreQuiet() {
	idx_t attempts = ClaimAttempts();
	// a thread that is on its way to wait still claims once or twice
	return WaitFor([&]() {
		std::this_thread::sleep_for(std::chrono::milliseconds(200));
		const auto now = ClaimAttempts();
		const bool quiet = now == attempts;
		attempts = now;
		return quiet;
	});
}

constexpr idx_t MEBIBYTE = 1024 * 1024;

//! Without threads for asynchronous work the input budget of a scan is an eighth of the memory limit, whatever the
//! machine grants a reservation
void SetThreads(Connection &con, idx_t threads) {
	REQUIRE_NO_FAIL(con.Query("SET threads=" + to_string(threads)));
	REQUIRE_NO_FAIL(con.Query("SET async_threads=0"));
}

//! The scans of the connection cannot park their tasks: a scan that finds nothing to do blocks its thread
void DisableParking(Connection &con) {
	REQUIRE_NO_FAIL(con.Query("SET debug_physical_table_scan_execution_strategy='synchronous'"));
}

//! A scan whose input budget is an eighth of the memory limit: one file on top of the first one
void SetFixedBudget(Connection &con, ControlledFiles &scan_files) {
	REQUIRE_NO_FAIL(con.Query("SET memory_limit='800MiB'"));
	for (auto &file : scan_files.list) {
		file->charge = 60 * MEBIBYTE;
	}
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

TEST_CASE("Input admission keeps the first file and the budget", "[api][multi_file]") {
	auto state = make_shared_ptr<MultiFileInputState>(nullptr, 100);
	// the first file is admitted whatever it holds
	auto first = state->TryAdmit(500);
	REQUIRE(first);
	// the budget covers the others
	auto second = state->TryAdmit(60);
	REQUIRE(second);
	REQUIRE_FALSE(state->TryAdmit(60));
	REQUIRE(state->AdmittedFiles() == 2);
	REQUIRE(state->AdmittedBytes() == 560);
	// a refusal changes nothing, and nothing is taken from the files that were admitted
	REQUIRE(state->PeakAdmittedBytes() == 560);
	auto epoch = state->Epoch();
	// a copy of an admission is the same admission: it is returned once, by the last copy
	auto copy = second;
	second.reset();
	REQUIRE(state->AdmittedFiles() == 2);
	REQUIRE(state->Epoch() == epoch);
	copy.reset();
	REQUIRE(state->AdmittedFiles() == 1);
	REQUIRE(state->AdmittedBytes() == 500);
	// returning it counts as something a scan may have waited for
	REQUIRE(state->Epoch() != epoch);
	auto third = state->TryAdmit(100);
	REQUIRE(third);
	REQUIRE_FALSE(state->TryAdmit(1));
	// The first file is done. The one that is left fills the budget, which it was admitted within: there is no
	// room for another until it is done, and the next one is then admitted whatever it holds
	first.reset();
	REQUIRE(state->AdmittedBytes() == 100);
	REQUIRE_FALSE(state->TryAdmit(1));
	third.reset();
	REQUIRE(state->AdmittedFiles() == 0);
	REQUIRE(state->AdmittedBytes() == 0);
	REQUIRE(state->PeakAdmittedBytes() == 600);
	auto alone = state->TryAdmit(1000);
	REQUIRE(alone);
	auto beside = state->TryAdmit(100);
	REQUIRE(beside);
	REQUIRE_FALSE(state->TryAdmit(1));
	REQUIRE(state->PeakAdmittedBytes() == 1100);
	REQUIRE(state->ReadingFiles() == 2);

	// A file that was admitted within the budget and has handed out its last scan keeps its charge in the budget
	epoch = state->Epoch();
	REQUIRE(beside->FinishReading());
	REQUIRE_FALSE(beside->FinishReading());
	REQUIRE(state->ReadingFiles() == 1);
	REQUIRE(state->AdmittedFiles() == 2);
	REQUIRE(state->AdmittedBytes() == 1100);
	REQUIRE_FALSE(state->TryAdmit(1));
	// the caller tells the scans that wait, without its locks
	REQUIRE(state->Epoch() == epoch);
	// Once no admitted file reads, the next one is admitted whatever it holds: it is read while the last scans of
	// the others run, and their charges stay admitted
	REQUIRE(alone->FinishReading());
	REQUIRE(state->ReadingFiles() == 0);
	auto next = state->TryAdmit(2000);
	REQUIRE(next);
	REQUIRE(state->AdmittedBytes() == 3100);
	REQUIRE_FALSE(state->TryAdmit(1));
	// Two files are admitted outside the budget: one whose last scans run, and one that reads. A third is not
	// admitted that way when that one has handed out its last scan as well
	REQUIRE(next->FinishReading());
	REQUIRE(state->ReadingFiles() == 0);
	REQUIRE_FALSE(state->TryAdmit(50));
	// until one of the two is done
	alone.reset();
	auto outside = state->TryAdmit(5000);
	REQUIRE(outside);
	REQUIRE(state->AdmittedBytes() == 7100);
	REQUIRE(state->ReadingFiles() == 1);
	// the budget is free again when the file that was admitted within it is gone
	REQUIRE_FALSE(state->TryAdmit(100));
	beside.reset();
	auto within = state->TryAdmit(100);
	REQUIRE(within);
	outside.reset();
	next.reset();
	REQUIRE(state->ReadingFiles() == 1);
	REQUIRE(state->AdmittedBytes() == 100);
	within.reset();
	REQUIRE(state->AdmittedFiles() == 0);
	REQUIRE(state->ReadingFiles() == 0);
	REQUIRE(state->AdmittedBytes() == 0);
}

TEST_CASE("A scan does not park behind input that arrived after it looked", "[api][multi_file]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto state = make_shared_ptr<MultiFileInputState>(nullptr, 100);
	auto signal = make_shared_ptr<InterruptDoneSignalState>();
	InterruptState interrupt_state {weak_ptr<InterruptDoneSignalState>(signal)};
	TableFunctionInput input(nullptr, nullptr, nullptr);

	// a scan that cannot be parked is not: it waits, and returns at once when input arrived since it looked
	auto epoch = state->Epoch();
	REQUIRE_FALSE(state->TryPark(input, epoch));
	state->InputAdvanced();
	state->Wait(*con.context, epoch);

	input.results_execution_mode = AsyncResultsExecutionMode::TASK_EXECUTOR;
	input.interrupt_state = &interrupt_state;
	// input that arrives between the look for work and the parking
	epoch = state->Epoch();
	state->InputAdvanced();
	REQUIRE_FALSE(state->TryPark(input, epoch));

	// parked, the scan is woken by the next input
	epoch = state->Epoch();
	REQUIRE(state->TryPark(input, epoch));
	REQUIRE(input.async_result.GetResultType() == AsyncResultType::BLOCKED);
	atomic<bool> woken {false};
	std::thread waiter([&]() {
		signal->Await();
		woken = true;
	});
	state->InputAdvanced();
	const bool was_woken = WaitFor([&]() { return woken.load(); });
	if (!was_woken) {
		// do not leave the thread behind
		signal->Signal();
	}
	waiter.join();
	REQUIRE(was_woken);
}

// Both refusals are internal errors, which abort the process with DUCKDB_CRASH_ON_ASSERT
#ifndef DUCKDB_CRASH_ON_ASSERT
TEST_CASE("A wrapped function reports pending input completely or not at all", "[api][multi_file]") {
	const auto create = [](TableFunctionMultiFileSettings settings, bool with_local_state) {
		auto function = ControlledSingleFileFunction();
		if (!with_local_state) {
			function.init_local = nullptr;
		}
		TableFunctionMultiFileWrapper::CreateFunction(std::move(function), Identifier("incomplete"),
		                                              std::move(settings));
	};
	REQUIRE_NOTHROW(create(ControlledSettings(), true));
	auto settings = ControlledSettings();
	settings.read_input = nullptr;
	REQUIRE_THROWS(create(settings, true));
	settings = ControlledSettings();
	settings.set_input_listener = nullptr;
	REQUIRE_THROWS(create(settings, true));
	settings = ControlledSettings();
	settings.try_claim_batch = nullptr;
	REQUIRE_THROWS(create(settings, true));
	settings = ControlledSettings();
	settings.claim_batch = nullptr;
	REQUIRE_THROWS(create(settings, true));
	REQUIRE_THROWS(create(ControlledSettings(), false));

	// pending input without a charge is refused when it is reported
	DuckDB db(nullptr);
	Connection con(db);
	RegisterControlledScan(db);
	SetThreads(con, 2);
	ControlledFiles scan_files({1, 1});
	scan_files[0].charge = 0;
	auto result = con.Query(scan_files.query);
	REQUIRE(result->HasError());
	INFO(result->GetError());
	REQUIRE(StringUtil::Contains(result->GetError(), "without a charge"));
}
#endif

TEST_CASE("A file that is opened late does not take the admission of another", "[api][multi_file]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterControlledScan(db);
	SetThreads(con, 3);
	ControlledFiles scan_files({1, 1, 3});
	SetFixedBudget(con, scan_files);
	auto &a = scan_files[0];
	auto &b = scan_files[1];
	auto &c = scan_files[2];
	a.read_gate.Close();
	b.open_gate.Close();
	c.scan_gate.Close();

	RunningQuery query(con, scan_files);
	// A waits for its input, B is being opened, and the scan has moved on to C: its input was read and its first
	// part is being scanned
	REQUIRE(WaitFor([&]() { return a.read_gate.Waiting() == 1 && b.open_gate.Waiting() == 1; }));
	REQUIRE(WaitFor([&]() { return c.scan_gate.Waiting() == 1; }));
	auto state = InputState();
	REQUIRE(state);
	REQUIRE(state->AdmittedFiles() == 2);
	REQUIRE(state->AdmittedBytes() == 120 * MEBIBYTE);

	// B is opened. It comes before C in the scan, and there is no room for it next to A and C
	b.open_gate.Open();
	REQUIRE(WaitFor([&]() { return b.claim_attempts > 0; }));
	REQUIRE(ClaimsAreQuiet());
	REQUIRE(b.reads == 0);
	REQUIRE(state->AdmittedFiles() == 2);
	REQUIRE(state->AdmittedBytes() == 120 * MEBIBYTE);
	// C keeps its admission meanwhile, and the thread that opened B scans it as well
	REQUIRE(c.scan_gate.Waiting() >= 1);

	// C is scanned to its end and returns its admission, which B gets
	c.scan_gate.Open();
	REQUIRE(WaitFor([&]() { return c.exhausted && b.exhausted; }));
	REQUIRE(a.read_gate.Waiting() == 1);
	REQUIRE(WaitFor([&]() { return state->AdmittedFiles() == 1; }));
	REQUIRE(state->AdmittedBytes() == 60 * MEBIBYTE);

	a.read_gate.Open();
	auto &result = query.Finish();
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {5}));
	REQUIRE(state->AdmittedFiles() == 0);
	REQUIRE(state->AdmittedBytes() == 0);
	// never three files
	REQUIRE(state->PeakAdmittedBytes() == 120 * MEBIBYTE);
}

TEST_CASE("A file that holds the admission is read on after the number of threads went down", "[api][multi_file]") {
	DuckDB db(nullptr);
	Connection con(db);
	Connection other(db);
	RegisterControlledScan(db);
	SetThreads(con, 2);
	ControlledFiles scan_files({1, 2});
	SetFixedBudget(con, scan_files);
	auto &a = scan_files[0];
	auto &b = scan_files[1];
	// no room for a second file
	a.charge = 120 * MEBIBYTE;
	b.charge = 120 * MEBIBYTE;
	// A asks for no input yet, so B is admitted. Its first part is read and scanned. Its second one is not read:
	// the scans of the query wait for it, and no thread is held by the test
	a.defer = true;
	b.read_limit = 1;

	RunningQuery query(con, scan_files);
	REQUIRE(WaitFor([&]() { return b.Claimed() == 1; }));
	REQUIRE(ClaimsAreQuiet());
	auto state = InputState();
	REQUIRE(state);
	REQUIRE(state->AdmittedFiles() == 1);
	REQUIRE(b.reads == 1);

	// The threads go down to one while the scan runs: the workers are stopped when the next query starts
	REQUIRE_NO_FAIL(other.Query("SET threads=1"));
	REQUIRE_NO_FAIL(other.Query("SELECT 1"));
	REQUIRE(TaskScheduler::GetScheduler(*con.context).NumberOfThreads() == 1);

	// A asks for input now, and there is no room for it next to B. The scan still looks at two files. With one it
	// would see A, which waits for the admission of B, and nobody would read B to its end
	{
		lock_guard<mutex> guard(b.lock);
		b.read_limit = optional_idx();
	}
	a.defer = false;
	state->InputAdvanced();
	auto &result = query.Finish();
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {3}));
	REQUIRE(a.exhausted);
	REQUIRE(b.exhausted);
	REQUIRE(state->AdmittedFiles() == 0);
	REQUIRE(state->PeakAdmittedBytes() == 120 * MEBIBYTE);
}

TEST_CASE("A thread is told to finish a scan once", "[api][multi_file]") {
	for (const bool parking : {true, false}) {
		DuckDB db(nullptr);
		Connection con(db);
		RegisterControlledScan(db);
		SetThreads(con, 3);
		if (!parking) {
			DisableParking(con);
		}
		ControlledFiles scan_files({3, 3});
		SetFixedBudget(con, scan_files);
		auto &a = scan_files[0];
		auto &b = scan_files[1];
		a.read_gate.Close();
		b.read_gate.Close();

		RunningQuery query(con, scan_files);
		// two threads read, the third one found nothing to do and waits: parked, or blocked
		REQUIRE(WaitFor([&]() { return a.read_gate.Waiting() == 1 && b.read_gate.Waiting() == 1; }));
		REQUIRE(ClaimsAreQuiet());
		REQUIRE(claimed_batches == 0);
		REQUIRE(finished_batches == 0);
		REQUIRE(repeated_finishes == 0);

		a.read_gate.Open();
		b.read_gate.Open();
		auto &result = query.Finish();
		REQUIRE_NO_FAIL(*result);
		REQUIRE(CHECK_COLUMN(result, 0, {6}));
		// Every scan that was handed out was finished, and none twice: not by the thread that was woken, and not
		// by the threads that found the scan exhausted
		REQUIRE(claimed_batches == 6);
		REQUIRE(finished_batches == 6);
		REQUIRE(repeated_finishes == 0);
	}
}

TEST_CASE("A file keeps its admission until its last scan is done", "[api][multi_file]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterControlledScan(db);
	SetThreads(con, 2);
	ControlledFiles scan_files({2, 1});
	SetFixedBudget(con, scan_files);
	auto &a = scan_files[0];
	auto &b = scan_files[1];
	a.held_part = 1;
	a.scan_gate.Close();

	RunningQuery query(con, scan_files);
	// The last part of A is being scanned. All of its input was read, it has no scans left to hand out, and neither
	// has the scan: B is done
	REQUIRE(WaitFor([&]() { return a.scan_gate.Waiting() == 1 && a.exhausted && b.exhausted; }));
	auto state = InputState();
	REQUIRE(state);
	REQUIRE(ClaimsAreQuiet());
	REQUIRE(state->AdmittedFiles() == 1);
	REQUIRE(state->AdmittedBytes() == 60 * MEBIBYTE);

	a.scan_gate.Open();
	auto &result = query.Finish();
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {3}));
	REQUIRE(state->AdmittedFiles() == 0);
	REQUIRE(state->AdmittedBytes() == 0);
}

TEST_CASE("The next file is read while the last scan of the only admitted file runs", "[api][multi_file]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterControlledScan(db);
	SetThreads(con, 2);
	SECTION("Scans are parked") {
	}
	SECTION("Scans cannot be parked") {
		DisableParking(con);
	}
	ControlledFiles scan_files({2, 1});
	SetFixedBudget(con, scan_files);
	// the budget of 100 MiB has no room for either file: one is admitted at a time
	for (auto &file : scan_files.list) {
		file->charge = 200 * MEBIBYTE;
	}
	auto &a = scan_files[0];
	auto &b = scan_files[1];
	a.held_part = 1;
	a.scan_gate.Close();

	RunningQuery query(con, scan_files);
	// The last part of A is being scanned, and nothing is read for A anymore. B does not wait for that scan
	REQUIRE(WaitFor([&]() { return a.scan_gate.Waiting() == 1 && a.exhausted && b.exhausted; }));
	auto state = InputState();
	REQUIRE(state);
	REQUIRE(WaitFor([&]() { return state->AdmittedFiles() == 1; }));
	// A still holds its charge
	REQUIRE(state->AdmittedBytes() == 200 * MEBIBYTE);
	REQUIRE(state->ReadingFiles() == 0);
	REQUIRE(state->PeakAdmittedBytes() == 400 * MEBIBYTE);

	a.scan_gate.Open();
	auto &result = query.Finish();
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {3}));
	REQUIRE(state->AdmittedFiles() == 0);
	REQUIRE(state->AdmittedBytes() == 0);
}

namespace {

enum class InputProducer { ASKED_SCAN, UNASKED, SCANS_OF_THE_FILE };

void WakeWaitingScans(bool parked, InputProducer producer) {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterControlledScan(db);
	SetThreads(con, 4);
	if (!parked) {
		DisableParking(con);
	}
	ControlledFiles scan_files({2, 2});
	auto &a = scan_files[0];
	auto &b = scan_files[1];
	a.read_gate.Close();
	b.read_gate.Close();

	RunningQuery query(con, scan_files);
	// the input of both files is being read at once, and the other two threads wait without asking again
	REQUIRE(WaitFor([&]() { return a.read_gate.Waiting() == 1 && b.read_gate.Waiting() == 1; }));
	REQUIRE(ClaimsAreQuiet());
	const auto attempts = ClaimAttempts();

	switch (producer) {
	case InputProducer::ASKED_SCAN:
		break;
	case InputProducer::UNASKED:
		// both parts and the end of A arrive while the thread that asked for the first part is still at the gate
		a.Publish();
		REQUIRE(WaitFor([&]() { return a.Claimed() == 1; }));
		a.Publish();
		a.Publish();
		REQUIRE(WaitFor([&]() { return a.exhausted.load(); }));
		REQUIRE(ClaimAttempts() > attempts);
		REQUIRE(a.read_gate.Waiting() == 1);
		break;
	case InputProducer::SCANS_OF_THE_FILE:
		// a scan reads the input behind its part itself
		a.scans_read_on = true;
		b.scans_read_on = true;
		break;
	}
	a.read_gate.Open();
	b.read_gate.Open();
	auto &result = query.Finish();
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {4}));
	auto state = InputState();
	REQUIRE((!state || state->AdmittedFiles() == 0));
}

} // namespace

TEST_CASE("Waiting scans are woken by whoever reads the input", "[api][multi_file]") {
	for (const auto parked : {true, false}) {
		for (const auto producer :
		     {InputProducer::ASKED_SCAN, InputProducer::UNASKED, InputProducer::SCANS_OF_THE_FILE}) {
			WakeWaitingScans(parked, producer);
		}
	}
}

namespace {

//! B is closed and its last scan is held, A waits for its input, and C is not admitted next to them: the scan of C
//! waits for an admission that only the thread scanning B can return. C is opened last, so that it is not admitted
//! before the other two
void HoldLastScanWhileAnotherFileWaits(ControlledFiles &scan_files) {
	auto &a = scan_files[0];
	auto &b = scan_files[1];
	auto &c = scan_files[2];
	const bool held =
	    WaitFor([&]() { return a.read_gate.Waiting() == 1 && b.scan_gate.Waiting() == 1 && b.exhausted; });
	INFO("A read " << a.read_gate.Waiting() << " reads " << a.reads << " claims " << a.claim_attempts << ", B scan "
	               << b.scan_gate.Waiting() << " exhausted " << b.exhausted << " reads " << b.reads << " claims "
	               << b.claim_attempts << ", C open " << c.open_gate.Waiting() << ", state " << (InputState() ? 1 : 0));
	REQUIRE(held);
	auto state = InputState();
	REQUIRE(state);
	REQUIRE(state->AdmittedFiles() == 2);
	c.open_gate.Open();
	REQUIRE(WaitFor([&]() { return c.claim_attempts > 0; }));
	REQUIRE(ClaimsAreQuiet());
	REQUIRE(state->AdmittedFiles() == 2);
	REQUIRE(c.reads == 0);
}

} // namespace

TEST_CASE("A thread that leaves its scan returns the admission of the file", "[api][multi_file]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterControlledScan(db);
	SetThreads(con, 4);
	SECTION("Scans are parked") {
	}
	SECTION("Scans cannot be parked") {
		DisableParking(con);
	}
	ControlledFiles scan_files({1, 1, 1});
	SetFixedBudget(con, scan_files);
	auto &a = scan_files[0];
	auto &b = scan_files[1];
	auto &c = scan_files[2];
	a.read_gate.Close();
	b.scan_gate.Close();
	c.open_gate.Close();

	// one distinct value is enough for the query: the thread that scans B does not ask for another scan
	RunningQuery query(con, scan_files, "SELECT DISTINCT i FROM controlled_scan([" + scan_files.paths + "]) LIMIT 1");
	HoldLastScanWhileAnotherFileWaits(scan_files);
	b.scan_gate.Open();
	REQUIRE(WaitFor([&]() { return c.reads > 0; }));
	a.read_gate.Open();
	auto &result = query.Finish();
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
}

TEST_CASE("A file that holds as much input as it may waits for its scans to return it", "[api][multi_file]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterControlledScan(db);
	SetThreads(con, 4);
	SECTION("Scans are parked") {
	}
	SECTION("Scans cannot be parked") {
		DisableParking(con);
	}
	ControlledFiles scan_files({3, 1});
	SetFixedBudget(con, scan_files);
	auto &a = scan_files[0];
	auto &b = scan_files[1];
	// one scan of A holds input at a time, and the first one is held
	a.window = 1;
	a.held_part = 0;
	a.scan_gate.Close();

	RunningQuery query(con, scan_files);
	// B is scanned, and the input of the second part of A is read. That part is not handed out, and the input
	// behind it is not read
	REQUIRE(WaitFor([&]() { return a.scan_gate.Waiting() == 1 && a.reads == 2 && b.exhausted; }));
	REQUIRE(ClaimsAreQuiet());
	REQUIRE(a.Claimed() == 1);
	REQUIRE(a.reads == 2);
	// the scan returns its input when its thread asks for the next one
	a.scan_gate.Open();
	auto &result = query.Finish();
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {4}));
}

TEST_CASE("A thread that leaves its scan returns the input of the file", "[api][multi_file]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterControlledScan(db);
	SetThreads(con, 4);
	SECTION("Scans are parked") {
	}
	SECTION("Scans cannot be parked") {
		DisableParking(con);
	}
	ControlledFiles scan_files({2, 1});
	SetFixedBudget(con, scan_files);
	auto &a = scan_files[0];
	auto &b = scan_files[1];
	a.window = 1;
	a.held_part = 0;
	a.scan_gate.Close();
	// B has nothing to hand out: the scans that wait can only go on with A
	b.read_gate.Close();

	// One distinct value is enough for the query: the thread that scans the first part of A does not ask for
	// another scan. The input it holds is returned when its task is destroyed, and nobody else wakes the scans that
	// wait for it
	RunningQuery query(con, scan_files, "SELECT DISTINCT i FROM controlled_scan([" + scan_files.paths + "]) LIMIT 1");
	REQUIRE(WaitFor([&]() { return a.scan_gate.Waiting() == 1 && a.reads == 2 && b.read_gate.Waiting() == 1; }));
	REQUIRE(ClaimsAreQuiet());
	REQUIRE(a.Claimed() == 1);
	a.scan_gate.Open();
	REQUIRE(WaitFor([&]() { return a.Claimed() == 2; }));
	b.read_gate.Open();
	auto &result = query.Finish();
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {1}));
}

TEST_CASE("A scan that fails ends the scans that wait for an admission", "[api][multi_file]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterControlledScan(db);
	SetThreads(con, 4);
	SECTION("Scans are parked") {
	}
	SECTION("Scans cannot be parked") {
		DisableParking(con);
	}
	ControlledFiles scan_files({1, 1, 1});
	SetFixedBudget(con, scan_files);
	auto &a = scan_files[0];
	auto &b = scan_files[1];
	a.read_gate.Close();
	b.scan_gate.Close();
	scan_files[2].open_gate.Close();

	RunningQuery query(con, scan_files);
	HoldLastScanWhileAnotherFileWaits(scan_files);
	// no input is read and no admission is returned: only the error ends the wait
	b.fail_scan = true;
	b.scan_gate.Open();
	REQUIRE(WaitFor([&]() { return a.read_gate.Waiting() == 1 && b.scan_gate.Waiting() == 0; }));
	a.read_gate.Open();
	auto &result = query.Finish();
	REQUIRE(result->HasError());
	REQUIRE(StringUtil::Contains(result->GetError(), "injected scan error"));
}

TEST_CASE("Several scans of one file run at once", "[api][multi_file]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterControlledScan(db);
	SetThreads(con, 4);
	ControlledFiles scan_files({3, 1});
	auto &a = scan_files[0];
	a.scan_gate.Close();

	RunningQuery query(con, scan_files);
	REQUIRE(WaitFor([&]() { return a.scan_gate.Waiting() == 3; }));
	REQUIRE(max_active_scans >= 3);
	a.scan_gate.Open();
	auto &result = query.Finish();
	REQUIRE_NO_FAIL(*result);
	REQUIRE(CHECK_COLUMN(result, 0, {4}));
}

TEST_CASE("A failed read ends the scans that wait for it", "[api][multi_file]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterControlledScan(db);
	SetThreads(con, 4);
	SECTION("Scans are parked") {
	}
	SECTION("Scans cannot be parked") {
		DisableParking(con);
	}
	ControlledFiles scan_files({2, 2});
	auto &a = scan_files[0];
	auto &b = scan_files[1];
	a.read_gate.Close();
	b.read_gate.Close();

	RunningQuery query(con, scan_files);
	REQUIRE(WaitFor([&]() { return a.read_gate.Waiting() == 1 && b.read_gate.Waiting() == 1; }));
	REQUIRE(ClaimsAreQuiet());
	a.fail_read = true;
	a.read_gate.Open();
	b.read_gate.Open();
	auto &result = query.Finish();
	REQUIRE(result->HasError());
	REQUIRE(StringUtil::Contains(result->GetError(), "injected read error"));
	auto state = InputState();
	REQUIRE((!state || state->AdmittedFiles() == 0));
}

TEST_CASE("A cancelled scan returns its admissions and can be executed again", "[api][multi_file]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterControlledScan(db);
	SetThreads(con, 4);
	SECTION("Scans are parked") {
	}
	SECTION("Scans cannot be parked") {
		DisableParking(con);
	}
	ControlledFiles scan_files({2, 2});
	auto &a = scan_files[0];
	auto &b = scan_files[1];
	auto prepared = con.Prepare(scan_files.query);
	REQUIRE(!prepared->HasError());

	a.read_gate.Close();
	b.read_gate.Close();
	duckdb::unique_ptr<QueryResult> cancelled;
	atomic<bool> done {false};
	std::thread runner([&]() {
		cancelled = prepared->Execute();
		done = true;
	});
	const bool reading = WaitFor([&]() { return a.read_gate.Waiting() == 1 && b.read_gate.Waiting() == 1; });
	const bool quiet = reading && ClaimsAreQuiet();
	weak_ptr<MultiFileInputState> cancelled_state = InputState();
	const idx_t cancelled_generation = a.generation;
	// cancelled with both reads in flight, which only return afterwards
	con.Interrupt();
	a.read_gate.Open();
	b.read_gate.Open();
	const bool finished = WaitFor([&]() { return done.load(); });
	runner.join();
	REQUIRE(reading);
	REQUIRE(quiet);
	REQUIRE(finished);
	REQUIRE(cancelled->HasError());
	cancelled.reset();
	{
		auto state = cancelled_state.lock();
		REQUIRE((!state || state->AdmittedFiles() == 0));
	}

	// The next execution is a scan of its own. A read of the cancelled one that completes now reads nothing and
	// hands out nothing
	a.read_gate.Close();
	std::thread next_runner([&]() {
		cancelled = prepared->Execute();
		done = true;
	});
	done = false;
	const bool reading_again = WaitFor([&]() { return a.read_gate.Waiting() == 1; });
	const auto reads = a.reads.load();
	a.Advance(0, cancelled_generation);
	const bool untouched = a.reads == reads && a.Claimed() == 0;
	auto next_state = InputState();
	const bool own_state = next_state && next_state != cancelled_state.lock();
	a.read_gate.Open();
	const bool finished_again = WaitFor([&]() { return done.load(); });
	next_runner.join();
	REQUIRE(reading_again);
	REQUIRE(untouched);
	REQUIRE(own_state);
	REQUIRE(finished_again);
	REQUIRE(!cancelled->HasError());
	REQUIRE(CHECK_COLUMN(cancelled, 0, {4}));
	REQUIRE(next_state->AdmittedFiles() == 0);
}

TEST_CASE("A scan in file order reads the input it waits for itself", "[api][multi_file]") {
	DuckDB db(nullptr);
	Connection con(db);
	RegisterControlledScan(db);
	SetThreads(con, 4);
	ControlledFiles scan_files({3, 2});
	// the order of the files is kept, so they are handed out one after the other and nothing is admitted
	auto result = con.Query("CREATE TABLE ordered AS SELECT * FROM controlled_scan(['" +
	                        TestCreatePath("controlled_file_0") + "', '" + TestCreatePath("controlled_file_1") + "'])");
	REQUIRE_NO_FAIL(*result);
	REQUIRE_FALSE(InputState());
	result = con.Query("SELECT count(*) FROM ordered");
	REQUIRE(CHECK_COLUMN(result, 0, {5}));
}

TEST_CASE("A sequential CSV file tells its listener about every read of the current scan", "[api][csv]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto path = TestCreatePath("pending_input_listener.csv.gz");
	WriteGzipMember(con, "SELECT range AS i, repeat('x', 100) AS s FROM range(40000)", path);

	struct CountingListener : public InputListener {
		void InputAdvanced() override {
			count++;
		}
		void InputReleased() override {
		}
		atomic<idx_t> count {0};
	};
	auto listener = make_shared_ptr<CountingListener>();
	auto next_listener = make_shared_ptr<CountingListener>();

	con.BeginTransaction();
	{
		CSVReaderOptions options;
		// 4 MB of CSV in buffers of 512 KB
		options.buffer_size_option = 512 * 1024;
		// a file in another encoding than UTF-8 is read front to back by a CSVSequentialBufferManager
		options.encoding = "latin-1";
		auto buffer_manager = CSVBufferManager::Open(*con.context, options, OpenFileInfo(path));
		buffer_manager->StartScan(false);
		const auto generation = buffer_manager->ScanGeneration();
		buffer_manager->SetReadListener(listener);

		// the first buffer was read when the file was opened
		idx_t actual_size;
		bool is_last;
		REQUIRE(buffer_manager->TryGetBufferInfo(0, actual_size, is_last));
		REQUIRE_FALSE(buffer_manager->TryGetBufferInfo(1, actual_size, is_last));
		REQUIRE(listener->count == 0);

		// A part that reaches the end of its buffer is scanned into the next one. It waits for that buffer rather
		// than having its scan read the file: the first part of the file does
		CSVIterator boundary;
		boundary.SetCurrentBoundaryToPosition(false, options);
		REQUIRE(CSVIterator::BytesPerThread(options) >= actual_size);
		REQUIRE(boundary.PendingBuffer(*buffer_manager, options) == optional_idx(1));
		REQUIRE(listener->count == 0);

		// a read that was asked for
		REQUIRE(buffer_manager->ReadAhead(1, generation));
		REQUIRE(listener->count == 1);
		REQUIRE_FALSE(boundary.PendingBuffer(*buffer_manager, options).IsValid());
		// the part behind it starts in the second buffer and runs into the third
		REQUIRE(boundary.NextPendingBuffer(*buffer_manager, options) == optional_idx(2));
		REQUIRE(buffer_manager->TryGetBufferInfo(1, actual_size, is_last));
		// asked for again, it is not read again, and nothing behind it is
		REQUIRE(buffer_manager->ReadAhead(1, generation));
		REQUIRE(listener->count == 1);
		REQUIRE_FALSE(buffer_manager->TryGetBufferInfo(2, actual_size, is_last));
		// nor is a buffer that is not the next one
		REQUIRE(buffer_manager->ReadAhead(3, generation));
		REQUIRE(listener->count == 1);

		// a scanner that asks for a buffer that was not read
		REQUIRE(buffer_manager->GetBuffer(2));
		REQUIRE(listener->count == 2);
		// and for one that was
		REQUIRE(buffer_manager->GetBuffer(1));
		REQUIRE(listener->count == 2);

		// The next scan of the file: the listener of the earlier one is not told about what it reads, and a request
		// of the earlier scan reads nothing
		buffer_manager->StartScan(false);
		REQUIRE(buffer_manager->ScanGeneration() != generation);
		REQUIRE(buffer_manager->ReadAhead(3, generation));
		REQUIRE_FALSE(buffer_manager->TryGetBufferInfo(3, actual_size, is_last));
		buffer_manager->SetReadListener(next_listener);
		// The scan stays within a window of the buffers the file keeps, see CSVBufferManager::InScanWindow. The
		// parts of its first buffer are done: the window moves on, and the fourth buffer can be read
		{ CSVBufferUsage first_usage(*buffer_manager, 0); }
		REQUIRE(buffer_manager->ReadAhead(3, generation));
		REQUIRE_FALSE(buffer_manager->TryGetBufferInfo(3, actual_size, is_last));
		REQUIRE(next_listener->count == 0);
		REQUIRE(buffer_manager->ReadAhead(3, buffer_manager->ScanGeneration()));
		REQUIRE(buffer_manager->TryGetBufferInfo(3, actual_size, is_last));
		REQUIRE(next_listener->count == 1);
		REQUIRE(listener->count == 2);

		// To the end of the file. Every buffer behind the third one was read once. The last buffer knows that it is
		// the last, so asking for the one behind it reads nothing
		idx_t buffer_idx = 4;
		while (buffer_manager->GetBuffer(buffer_idx)) {
			buffer_idx++;
		}
		REQUIRE(buffer_idx >= 5);
		REQUIRE(next_listener->count == buffer_idx - 3);
		REQUIRE(buffer_manager->TryGetBufferInfo(buffer_idx - 1, actual_size, is_last));
		REQUIRE(is_last);
		REQUIRE(buffer_manager->Done());
		REQUIRE(listener->count == 2);

		// a listener that is gone is not told
		next_listener.reset();
		buffer_manager->StartScan(false);
		REQUIRE(buffer_manager->GetBuffer(1));
	}
	con.Rollback();
}

TEST_CASE("A scan of a compressed CSV file decodes the buffers before the one it needs", "[api][csv]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto path = TestCreatePath("pending_input_decode_before.csv.gz");
	WriteGzipMember(con, "SELECT range AS i, repeat('x', 100) AS s FROM range(60000)", path);
	con.BeginTransaction();
	{
		CSVReaderOptions options;
		// 6 MB of CSV in buffers of 512 KB. One gzip member: a buffer continues the decoder of the one before it
		options.buffer_size_option = 512 * 1024;
		auto buffer_manager = CSVBufferManager::Open(*con.context, options, OpenFileInfo(path));
		buffer_manager->StartScan(false);
		// A scan that can be parked needs the fourth buffer, and no scan has asked for the three before it. It
		// does not wait for one that may never ask: the scan of a part whose pipeline has finished
		auto signal = make_shared_ptr<InterruptDoneSignalState>();
		InterruptState interrupt_state {weak_ptr<InterruptDoneSignalState>(signal)};
		REQUIRE(buffer_manager->TryLoadBuffer(3, interrupt_state));
		idx_t actual_size;
		bool is_last;
		for (idx_t buffer_idx = 0; buffer_idx < 4; buffer_idx++) {
			REQUIRE(buffer_manager->TryGetBufferInfo(buffer_idx, actual_size, is_last));
			REQUIRE(actual_size == 512 * 1024);
		}
		REQUIRE_FALSE(buffer_manager->TryGetBufferInfo(4, actual_size, is_last));
		// the buffers before it are there for their scans
		REQUIRE(buffer_manager->GetBuffer(1));

		// The scans return the four buffers, and the file is scanned again. The first buffer that is asked for is
		// the fourth one again. It is known as decoded and released, and so are the three before it: all of them
		// are decoded again, by a decoder that starts over, rather than the fourth one alone, which would wait for
		// the first
		const auto generation = buffer_manager->ScanGeneration();
		for (idx_t buffer_idx = 0; buffer_idx < 4; buffer_idx++) {
			buffer_manager->ResetBuffer(buffer_idx, generation);
		}
		buffer_manager->StartScan(false);
		REQUIRE(buffer_manager->TryLoadBuffer(3, interrupt_state));
		for (idx_t buffer_idx = 0; buffer_idx < 4; buffer_idx++) {
			REQUIRE(buffer_manager->TryGetBufferInfo(buffer_idx, actual_size, is_last));
			REQUIRE(actual_size == 512 * 1024);
		}
		REQUIRE_FALSE(buffer_manager->TryGetBufferInfo(4, actual_size, is_last));
		auto first = buffer_manager->GetBuffer(0);
		REQUIRE(first);
		REQUIRE(string(first->Ptr(), 4) == "i,s\n");
	}
	con.Rollback();
}

TEST_CASE("The buffers a scan of a compressed CSV file decodes for the scans behind it can be spilled", "[api][csv]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto path = TestCreatePath("pending_input_decode_spill.csv.gz");
	WriteGzipMember(con, "SELECT range AS i, repeat('x', 100) AS s FROM range(240000)", path);
	REQUIRE_NO_FAIL(con.Query("SET temp_directory='" + TestCreatePath("pending_input_decode_spill_tmp") + "'"));
	REQUIRE_NO_FAIL(con.Query("SET memory_limit='10MB'"));
	con.BeginTransaction();
	{
		CSVReaderOptions options;
		// 25 MB of CSV in buffers of 512 KB, one gzip member
		options.buffer_size_option = 512 * 1024;
		auto buffer_manager = CSVBufferManager::Open(*con.context, options, OpenFileInfo(path));
		buffer_manager->StartScan(false);
		// 20 MB are decoded before the buffer the scan needs. Nothing pins them until their scans ask for them
		auto signal = make_shared_ptr<InterruptDoneSignalState>();
		InterruptState interrupt_state {weak_ptr<InterruptDoneSignalState>(signal)};
		REQUIRE(buffer_manager->TryLoadBuffer(40, interrupt_state));
		idx_t actual_size;
		bool is_last;
		REQUIRE(buffer_manager->TryGetBufferInfo(0, actual_size, is_last));
		REQUIRE(buffer_manager->TryGetBufferInfo(39, actual_size, is_last));
		// a buffer that was spilled is there for its scan
		auto first = buffer_manager->GetBuffer(0);
		REQUIRE(first);
		REQUIRE(string(first->Ptr(), 4) == "i,s\n");
	}
	con.Rollback();
}

TEST_CASE("A compressed CSV file that is decoded in order tells its listener and stays within its window",
          "[api][csv]") {
	DuckDB db(nullptr);
	Connection con(db);
	// a part is a buffer with buffers of this size: parts start in two buffers
	REQUIRE_NO_FAIL(con.Query("SET threads=2"));
	auto path = TestCreatePath("pending_input_block_reader.csv.gz");
	WriteGzipMember(con, "SELECT range AS i, repeat('x', 100) AS s FROM range(60000)", path);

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
	auto listener = make_shared_ptr<CountingListener>();
	auto next_listener = make_shared_ptr<CountingListener>();

	con.BeginTransaction();
	{
		CSVReaderOptions options;
		// 6 MB of CSV in buffers of 512 KB. One gzip member: a buffer is decoded once the one before it was
		options.buffer_size_option = 512 * 1024;
		auto buffer_manager = CSVBufferManager::Open(*con.context, options, OpenFileInfo(path));
		REQUIRE(buffer_manager->HasPredictableBufferRanges());
		idx_t actual_size;
		bool is_last;

		// without a listener the scan is not held to a window: its scans decode what they need
		buffer_manager->StartScan(false);
		REQUIRE(buffer_manager->InScanWindow(7));

		buffer_manager->StartScan(false);
		const auto generation = buffer_manager->ScanGeneration();
		buffer_manager->SetReadListener(listener);
		REQUIRE(buffer_manager->ScanWindowBuffers() == 2);

		// nothing is decoded when the file is opened: the first part waits for the first buffer
		REQUIRE_FALSE(buffer_manager->TryGetBufferInfo(0, actual_size, is_last));
		REQUIRE_FALSE(buffer_manager->IsBufferAvailable(0));
		CSVIterator boundary;
		boundary.SetCurrentBoundaryToPosition(false, options);
		REQUIRE(boundary.PendingBuffer(*buffer_manager, options) == optional_idx(0));
		REQUIRE(buffer_manager->ReadAhead(0, generation));
		REQUIRE(listener->advanced == 1);
		REQUIRE(buffer_manager->TryGetBufferInfo(0, actual_size, is_last));
		REQUIRE(actual_size == 512 * 1024);
		REQUIRE_FALSE(is_last);
		// it reaches the end of its buffer, and is scanned into the next one
		REQUIRE(boundary.PendingBuffer(*buffer_manager, options) == optional_idx(1));

		REQUIRE(buffer_manager->ReadAhead(1, generation));
		REQUIRE(listener->advanced == 2);
		REQUIRE_FALSE(boundary.PendingBuffer(*buffer_manager, options).IsValid());
		// asked for again, it is not decoded again, and nothing behind it is
		REQUIRE(buffer_manager->ReadAhead(1, generation));
		REQUIRE(listener->advanced == 2);
		REQUIRE_FALSE(buffer_manager->IsBufferAvailable(2));
		// nor is a buffer that is not the next one, or one an earlier scan asked for
		REQUIRE(buffer_manager->ReadAhead(3, generation));
		REQUIRE(buffer_manager->ReadAhead(2, generation - 1));
		REQUIRE(listener->advanced == 2);
		REQUIRE_FALSE(buffer_manager->IsBufferAvailable(2));

		// Parts start in the first two buffers. The third is decoded for the rows that end there, the fourth is not
		REQUIRE(buffer_manager->InScanWindow(1));
		REQUIRE_FALSE(buffer_manager->InScanWindow(2));
		REQUIRE(buffer_manager->ReadAhead(2, generation));
		REQUIRE(listener->advanced == 3);
		REQUIRE(buffer_manager->ReadAhead(3, generation));
		REQUIRE(listener->advanced == 3);
		REQUIRE_FALSE(buffer_manager->IsBufferAvailable(3));
		REQUIRE(listener->released == 0);

		// the parts of the first buffer are done: the window moves on by one buffer
		{ CSVBufferUsage first_usage(*buffer_manager, 0); }
		REQUIRE(listener->released == 1);
		// the size of a buffer that was returned is still known: the part behind its last one waits for its buffer
		REQUIRE(buffer_manager->TryGetBufferInfo(0, actual_size, is_last));
		REQUIRE(actual_size == 512 * 1024);
		REQUIRE_FALSE(is_last);
		REQUIRE(buffer_manager->InScanWindow(2));
		REQUIRE_FALSE(buffer_manager->InScanWindow(3));
		REQUIRE(buffer_manager->ReadAhead(3, generation));
		REQUIRE(listener->advanced == 4);
		REQUIRE(buffer_manager->ReadAhead(4, generation));
		REQUIRE(listener->advanced == 4);

		// a scanner whose row is longer than a part decodes the buffer it reads on into, and the listener is told
		REQUIRE(buffer_manager->GetBuffer(4));
		REQUIRE(listener->advanced == 5);
		REQUIRE(buffer_manager->GetBuffer(4));
		REQUIRE(listener->advanced == 5);

		// The next scan of the file. The listener of the earlier one is not told, a request of the earlier scan
		// decodes nothing, and a buffer the earlier scan returns late is kept
		buffer_manager->StartScan(false);
		buffer_manager->SetReadListener(next_listener);
		buffer_manager->ResetBuffer(1, generation);
		REQUIRE(next_listener->released == 0);
		REQUIRE(buffer_manager->TryGetBufferInfo(1, actual_size, is_last));
		REQUIRE(buffer_manager->ReadAhead(5, generation));
		REQUIRE_FALSE(buffer_manager->IsBufferAvailable(5));

		// to the end of the file
		idx_t buffer_idx = 5;
		while (buffer_manager->GetBuffer(buffer_idx)) {
			buffer_idx++;
		}
		REQUIRE(buffer_idx >= 11);
		REQUIRE(buffer_manager->Done());
		REQUIRE(buffer_manager->IsBufferAvailable(buffer_idx + 1));
		REQUIRE(next_listener->advanced >= buffer_idx - 5);
		REQUIRE(listener->advanced == 5);
		REQUIRE(listener->released == 1);
	}
	con.Rollback();
}

#endif
