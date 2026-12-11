#include "duckdb/common/multi_file/multi_file_input_state.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/storage/buffer_manager.hpp"

namespace duckdb {

MultiFileInputPermit::MultiFileInputPermit(shared_ptr<MultiFileInputState> state_p, idx_t charge_p, bool uncharged_p)
    : state(std::move(state_p)), charge(charge_p), uncharged(uncharged_p) {
}

MultiFileInputPermit::~MultiFileInputPermit() {
	try {
		state->Release(charge, uncharged, reading.load());
	} catch (...) { // NOLINT
		// Rescheduling a parked scan can fail when memory runs out. The admission is returned all the same, and a
		// destructor has nobody to report to
	}
}

bool MultiFileInputPermit::FinishReading() {
	if (!reading.exchange(false)) {
		return false;
	}
	state->FinishReading();
	return true;
}

MultiFileReleasedInput::~MultiFileReleasedInput() {
	if (!state) {
		return;
	}
	try {
		state->FlushReleased();
	} catch (...) { // NOLINT
		// as for a permit: rescheduling a parked scan can fail when memory runs out, and a destructor has nobody to
		// report to
	}
}

MultiFileInputState::MultiFileInputState(unique_ptr<ManagedAsyncMemoryGovernor> governor_p, idx_t fixed_budget_p)
    : governor(std::move(governor_p)), fixed_budget(fixed_budget_p) {
}

MultiFileInputState::~MultiFileInputState() = default;

shared_ptr<MultiFileInputState> MultiFileInputState::Create(ClientContext &context) {
	auto governor = make_uniq<ManagedAsyncMemoryGovernor>(context.GetContext());
	if (governor->IsActive()) {
		return make_shared_ptr<MultiFileInputState>(std::move(governor), 0);
	}
	// Without threads for asynchronous work there is no reservation. The input is read by the threads of the scan
	// all the same, so it gets the share of the memory limit a reservation is capped at
	const idx_t budget = BufferManager::GetBufferManager(context).GetMaxMemory() /
	                     ManagedAsyncMemoryConfig::MAX_PENDING_MEMORY_LIMIT_DIVISOR;
	return make_shared_ptr<MultiFileInputState>(nullptr, budget);
}

shared_ptr<MultiFileInputPermit> MultiFileInputState::TryAdmit(idx_t charge) {
	lock_guard<mutex> guard(lock);
	// One file whose last scans run next to the one that reads: without the limit, files that are handed out as soon
	// as they are admitted would be admitted one after the other, each of them outside the budget
	const bool uncharged = reading_files == 0 && uncharged_files <= 1;
	if (uncharged) {
		uncharged_files++;
		uncharged_bytes += charge;
	} else {
		const idx_t charged_bytes = admitted_bytes - uncharged_bytes + charge;
		idx_t budget = fixed_budget;
		if (governor) {
			governor->UpdateReservation(charged_bytes);
			budget = governor->BackpressureBudget();
		}
		if (charged_bytes > budget) {
			return nullptr;
		}
	}
	admitted_files++;
	reading_files++;
	admitted_bytes += charge;
	peak_admitted_bytes = MaxValue(peak_admitted_bytes, admitted_bytes);
	return make_shared_ptr<MultiFileInputPermit>(shared_from_this(), charge, uncharged);
}

void MultiFileInputState::FinishReading() {
	lock_guard<mutex> guard(lock);
	D_ASSERT(reading_files > 0);
	reading_files--;
}

void MultiFileInputState::Release(idx_t charge, bool uncharged, bool reading) {
	{
		lock_guard<mutex> guard(lock);
		D_ASSERT(admitted_files > 0 && admitted_bytes >= charge);
		admitted_files--;
		admitted_bytes -= charge;
		if (reading) {
			D_ASSERT(reading_files > 0);
			reading_files--;
		}
		if (uncharged) {
			// The files that remain and were admitted within the budget stay within it. The next file is admitted
			// without room in the budget once none of them reads
			D_ASSERT(uncharged_bytes >= charge && uncharged_files > 0);
			uncharged_bytes -= charge;
			uncharged_files--;
		}
		if (admitted_files == 0) {
			D_ASSERT(admitted_bytes == 0 && uncharged_bytes == 0 && uncharged_files == 0 && reading_files == 0);
			if (governor) {
				// nothing is read ahead anymore: the operators behind the scan can have the memory
				governor->Release();
			}
		}
	}
	// a file that did not fit the budget may now
	InputAdvanced();
}

idx_t MultiFileInputState::AdmittedBytes() const {
	lock_guard<mutex> guard(lock);
	return admitted_bytes;
}

idx_t MultiFileInputState::AdmittedFiles() const {
	lock_guard<mutex> guard(lock);
	return admitted_files;
}

idx_t MultiFileInputState::ReadingFiles() const {
	lock_guard<mutex> guard(lock);
	return reading_files;
}

idx_t MultiFileInputState::PeakAdmittedBytes() const {
	lock_guard<mutex> guard(lock);
	return peak_admitted_bytes;
}

void MultiFileInputState::InputAdvanced() {
	vector<InterruptState> parked;
	{
		const annotated_lock_guard<annotated_mutex> guard {parked_scans.lock};
		epoch++;
		parked = parked_scans.TakeBlockedTasks();
	}
	// rescheduling can fail when memory runs out: the scans behind the one that failed are woken all the same
	ErrorData error;
	for (auto &scan : parked) {
		try {
			scan.Callback();
		} catch (std::exception &ex) {
			if (!error.HasError()) {
				error = ErrorData(ex);
			}
		}
	}
	{
		// a thread between its check of the epoch and its wait holds this lock
		lock_guard<mutex> guard(wait_lock);
	}
	input_advanced.notify_all();
	if (error.HasError()) {
		error.Throw();
	}
}

void MultiFileInputState::InputReleased() {
	input_released = true;
}

bool MultiFileInputState::FlushReleased() {
	if (!input_released.exchange(false)) {
		return false;
	}
	InputAdvanced();
	return true;
}

idx_t MultiFileInputState::Epoch() const {
	return epoch.load();
}

bool MultiFileInputState::TryPark(TableFunctionInput &input, idx_t epoch_p) {
	if (input.results_execution_mode != AsyncResultsExecutionMode::TASK_EXECUTOR || !input.interrupt_state) {
		return false;
	}
	const annotated_lock_guard<annotated_mutex> guard {parked_scans.lock};
	if (epoch.load() != epoch_p || !parked_scans.BlockTask(*input.interrupt_state)) {
		return false;
	}
	input.async_result = AsyncResultType::BLOCKED;
	return true;
}

void MultiFileInputState::Wait(ClientContext &context, idx_t epoch_p) {
	unique_lock<mutex> guard(wait_lock);
	while (!input_advanced.wait_for(guard, std::chrono::milliseconds(INTERRUPT_CHECK_MS),
	                                [&]() { return epoch.load() != epoch_p; })) {
		// Woken by InputAdvanced otherwise. An error on another thread interrupts the query without input being
		// read, and the executor then waits for this thread
		context.InterruptCheck();
	}
}

} // namespace duckdb
