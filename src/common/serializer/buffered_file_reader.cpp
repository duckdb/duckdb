#include "duckdb/common/serializer/buffered_file_reader.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/serializer/buffered_file_writer.hpp"

#include <algorithm>
#include <cstring>

namespace duckdb {

BufferedFileReader::BufferedFileReader(FileSystem &fs, const char *path, FileLockType lock_type)
    : fs(fs), data(make_unsafe_uniq_array_uninitialized<data_t>(FILE_BUFFER_SIZE)), total_read(0) {
	handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ | lock_type);
	file_size = NumericCast<idx_t>(fs.GetFileSize(*handle));
	SetBuffer(data.get(), data.get());
}

BufferedFileReader::BufferedFileReader(FileSystem &fs, unique_ptr<FileHandle> handle_p)
    : fs(fs), data(make_unsafe_uniq_array_uninitialized<data_t>(FILE_BUFFER_SIZE)), handle(std::move(handle_p)),
      total_read(0) {
	file_size = NumericCast<idx_t>(fs.GetFileSize(*handle));
	SetBuffer(data.get(), data.get());
}

void BufferedFileReader::ReadData(data_ptr_t target_buffer, uint64_t read_size) {
	// first copy anything we can from the buffer
	data_ptr_t end_ptr = target_buffer + read_size;
	while (true) {
		idx_t to_read = MinValue<idx_t>(UnsafeNumericCast<idx_t>(end_ptr - target_buffer), Available());
		if (to_read > 0) {
			memcpy(target_buffer, buffer_ptr, to_read);
			buffer_ptr += to_read;
			target_buffer += to_read;
		}
		if (target_buffer < end_ptr) {
			D_ASSERT(buffer_ptr == buffer_end);
			total_read += UnsafeNumericCast<idx_t>(buffer_end - data.get());
			SetBuffer(data.get(), data.get());
			// did not finish reading yet but exhausted buffer
			// read data into buffer
			auto read_data = UnsafeNumericCast<idx_t>(fs.Read(*handle, data.get(), FILE_BUFFER_SIZE));
			if (read_data == 0) {
				throw SerializationException("not enough data in file to deserialize result");
			}
			SetBuffer(data.get(), data.get() + read_data);
		} else {
			return;
		}
	}
}

bool BufferedFileReader::Finished() {
	return CurrentOffset() == file_size;
}

void BufferedFileReader::Seek(uint64_t location) {
	D_ASSERT(location <= file_size);
	handle->Seek(location);
	total_read = location;
	SetBuffer(data.get(), data.get());
}

void BufferedFileReader::Reset() {
	handle->Reset();
	total_read = 0;
	SetBuffer(data.get(), data.get());
}

uint64_t BufferedFileReader::CurrentOffset() {
	return total_read + UnsafeNumericCast<idx_t>(buffer_ptr - data.get());
}

} // namespace duckdb
