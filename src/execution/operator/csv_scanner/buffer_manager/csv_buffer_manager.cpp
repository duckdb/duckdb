#include "duckdb/execution/operator/csv_scanner/csv_buffer_manager.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_sequential_buffer_manager.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_random_access_buffer_manager.hpp"
#include "duckdb/execution/operator/csv_scanner/scanner_boundary.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_buffer.hpp"
#include "duckdb/execution/operator/csv_scanner/csv_compressed_buffer_manager.hpp"
#include "duckdb/function/table/read_csv.hpp"
#include "duckdb/parallel/callback_async_task.hpp"
namespace duckdb {

CSVBufferManager::CSVBufferManager(ClientContext &context_p, const CSVReaderOptions &options,
                                   const OpenFileInfo &file_p, bool per_file_single_threaded_p,
                                   unique_ptr<CSVFileHandle> file_handle_p)
    : file_handle(std::move(file_handle_p)), context(context_p), per_file_single_threaded(per_file_single_threaded_p),
      file(file_p), buffer_size(options.buffer_size_option.GetValue()),
      bytes_per_thread(CSVIterator::BytesPerThread(options)) {
	D_ASSERT(file_handle);
}

shared_ptr<CSVBufferManager> CSVBufferManager::Open(ClientContext &context, const CSVReaderOptions &options,
                                                    const OpenFileInfo &file, bool per_file_single_threaded,
                                                    unique_ptr<CSVFileHandle> file_handle) {
	D_ASSERT(!file.path.empty());
	if (!file_handle) {
		file_handle = ReadCSV::OpenCSV(file, options, context);
	}
	if (file_handle->GetCompressedReader()) {
		return make_shared_ptr<CSVCompressedBufferManager>(context, options, file, per_file_single_threaded,
		                                                   std::move(file_handle));
	}
	if (file_handle->HasKnownBufferRanges()) {
		return make_shared_ptr<CSVRandomAccessBufferManager>(context, options, file, per_file_single_threaded,
		                                                     std::move(file_handle));
	}
	return make_shared_ptr<CSVSequentialBufferManager>(context, options, file, per_file_single_threaded,
	                                                   std::move(file_handle));
}

void CSVBufferManager::StartScan(bool per_file_single_threaded_p) {
	lock_guard<mutex> parallel_lock(main_mutex);
	StartScanLocked(per_file_single_threaded_p);
}

void CSVBufferManager::StartScanLocked(bool per_file_single_threaded_p) {
	per_file_single_threaded = per_file_single_threaded_p;
	scan_generation++;
	// the earlier scan is not told about what this one reads
	read_listener.reset();
	windowed_scan = false;
	first_scan_buffer = 0;
	window_start = 0;
}

void CSVBufferManager::SetScanWindow(const weak_ptr<InputListener> &listener, const idx_t first_scan_buffer_p,
                                     const bool release_skipped) {
	read_listener = listener;
	windowed_scan = true;
	scan_window_buffers = ScanWindowBuffersForThreads();
	first_scan_buffer = first_scan_buffer_p;
	window_start = 0;
	if (!release_skipped) {
		return;
	}
	for (idx_t buffer_idx = 0; buffer_idx < first_scan_buffer && buffer_idx < cached_buffers.size(); buffer_idx++) {
		cached_buffers[buffer_idx].reset();
	}
}

void CSVBufferManager::ScanWindowMoved() {
	if (!windowed_scan) {
		return;
	}
	const auto listener = read_listener.lock();
	if (listener) {
		listener->InputReleased();
	}
}

idx_t CSVBufferManager::ScanWindowBuffers() const {
	lock_guard<mutex> parallel_lock(main_mutex);
	return windowed_scan ? scan_window_buffers : ScanWindowBuffersForThreads();
}

idx_t CSVBufferManager::ScanGeneration() const {
	lock_guard<mutex> parallel_lock(main_mutex);
	return scan_generation;
}

bool CSVBufferManager::HasKnownBufferRanges() const {
	return file_handle->HasKnownBufferRanges();
}

bool CSVBufferManager::TryLoadBuffer(const idx_t buffer_idx, const InterruptState &interrupt_state) {
	GetBuffer(buffer_idx);
	return true;
}

bool CSVBufferManager::HasPredictableBufferRanges() const {
	return false;
}

CSVBufferExtent CSVBufferManager::GetBufferExtent(const idx_t buffer_idx) {
	throw InternalException("CSVBufferManager::GetBufferExtent: the buffer ranges of \"%s\" are not predictable",
	                        GetFilePath());
}

vector<unique_ptr<AsyncTask>> CSVBufferManager::ScheduleBufferLoad(const idx_t buffer_idx) {
	vector<unique_ptr<AsyncTask>> tasks;
	shared_ptr<CSVBufferHandle> buffer_handle;
	if (GetBufferResidency(buffer_idx, buffer_handle) != CSVBufferResidency::NEEDS_LOAD) {
		return tasks;
	}
	// the task loads the buffer on the async pool, sized for the read-ahead I/O budget
	const idx_t io_size = HasKnownBufferRanges() ? KnownBufferSize(buffer_idx) : GetBufferSize();
	auto manager = shared_from_this();
	tasks.push_back(make_uniq<CallbackAsyncTask>([manager, buffer_idx] { manager->GetBuffer(buffer_idx); }, io_size));
	return tasks;
}

idx_t CSVBufferManager::KnownBufferCount() const {
	D_ASSERT(HasKnownBufferRanges());
	const idx_t file_size = file_handle->FileSize();
	if (file_size == 0) {
		// an empty file still materializes a single empty buffer
		return 1;
	}
	return (file_size + buffer_size - 1) / buffer_size;
}

idx_t CSVBufferManager::KnownBufferSize(const idx_t buffer_idx) const {
	D_ASSERT(HasKnownBufferRanges() && buffer_idx < KnownBufferCount());
	const idx_t file_size = file_handle->FileSize();
	const idx_t buffer_start = buffer_idx * buffer_size;
	return MinValue<idx_t>(buffer_size, file_size - buffer_start);
}

idx_t CSVBufferManager::GetBufferSize() const {
	return buffer_size;
}

idx_t CSVBufferManager::GetBufferAllocationSize() const {
	// as CSVBuffer::AllocateBuffer allocates it
	auto &buffer_manager = BufferManager::GetBufferManager(context);
	return BufferManager::GetAllocSize(MaxValue<idx_t>(buffer_manager.GetBlockSize(), buffer_size) +
	                                   Storage::DEFAULT_BLOCK_HEADER_SIZE);
}

idx_t CSVBufferManager::ReadAheadCharge() const {
	return RetainedBufferLimit() * GetBufferAllocationSize();
}

idx_t CSVBufferManager::ScanWindowBuffersForThreads() const {
	const idx_t threads = NumericCast<idx_t>(TaskScheduler::GetScheduler(context).NumberOfThreads());
	// a part is no larger than a buffer
	const idx_t part_size = MinValue<idx_t>(bytes_per_thread, buffer_size);
	const idx_t buffers_for_threads = (threads * part_size + buffer_size - 1) / MaxValue<idx_t>(buffer_size, 1);
	const idx_t buffers_in_bytes = SCAN_WINDOW_BYTES / GetBufferAllocationSize();
	return MaxValue<idx_t>(MIN_SCAN_WINDOW_BUFFERS, MinValue<idx_t>(buffers_for_threads, buffers_in_bytes));
}

idx_t CSVBufferManager::BufferCount() const {
	lock_guard<mutex> parallel_lock(main_mutex);
	return cached_buffers.size();
}

string CSVBufferManager::GetFilePath() const {
	return file.path;
}

bool CSVBufferManager::IsBlockUnloaded(idx_t block_idx) {
	if (block_idx < cached_buffers.size()) {
		return cached_buffers[block_idx]->IsUnloaded();
	}
	return false;
}

} // namespace duckdb
