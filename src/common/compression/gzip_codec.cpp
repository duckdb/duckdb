#include "duckdb/common/compression/gzip_codec.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/gzip_file_system.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/numeric_utils.hpp"

#include "miniz.hpp"
#include "miniz_wrapper.hpp"

namespace duckdb {

namespace {

enum class GZipDecodeState : uint8_t { HEADER, EXTRA_LENGTH, EXTRA_DATA, FILE_NAME, DEFLATE, FOOTER };

//! Decodes a gzip stream of one or more members, parsing the member headers in the stream
class GZipStreamDecoder : public StreamDecoder {
public:
	explicit GZipStreamDecoder(string path_p) : path(std::move(path_p)) {
		memset(&stream, 0, sizeof(stream));
	}
	~GZipStreamDecoder() override {
		if (inflating) {
			duckdb_miniz::mz_inflateEnd(&stream);
		}
	}

	void Decode(StreamDecodeBuffers &buffers) override;
	void Finish() override;

private:
	//! Consume member header (or footer) bytes, returns true once the deflate data of a member starts
	bool ConsumeHeader(StreamDecodeBuffers &buffers);
	void VerifyHeader() const;
	void StartInflate();

private:
	string path;
	duckdb_miniz::mz_stream stream;
	bool inflating = false;
	GZipDecodeState state = GZipDecodeState::HEADER;
	idx_t state_bytes_remaining = 0;
	idx_t header_size = 0;
	idx_t header_bytes = 0;
	uint8_t header[GZIP_HEADER_MINSIZE];
	idx_t xlen_bytes = 0;
	uint8_t xlen[2];
	//! Number of members whose header was read
	idx_t member_count = 0;
};

void GZipStreamDecoder::VerifyHeader() const {
	if (header[0] != 0x1F || header[1] != 0x8B) {
		throw IOException("Input is not a GZIP stream: %s", path);
	}
	if (header[2] != GZIP_COMPRESSION_DEFLATE) {
		throw IOException("Unsupported GZIP compression method: %s", path);
	}
	if (header[3] & GZIP_FLAG_UNSUPPORTED) {
		throw IOException("Unsupported GZIP archive: %s", path);
	}
}

void GZipStreamDecoder::StartInflate() {
	if (inflating) {
		duckdb_miniz::mz_inflateEnd(&stream);
		inflating = false;
	}
	memset(&stream, 0, sizeof(stream));
	auto ret = duckdb_miniz::mz_inflateInit2(&stream, -MZ_DEFAULT_WINDOW_BITS);
	if (ret != duckdb_miniz::MZ_OK) {
		throw InternalException("Failed to initialize miniz");
	}
	inflating = true;
}

bool GZipStreamDecoder::ConsumeHeader(StreamDecodeBuffers &buffers) {
	while (buffers.in < buffers.in_end) {
		auto available = NumericCast<idx_t>(buffers.in_end - buffers.in);
		switch (state) {
		case GZipDecodeState::FOOTER: {
			auto consume_count = MinValue<idx_t>(available, state_bytes_remaining);
			buffers.in += consume_count;
			state_bytes_remaining -= consume_count;
			if (state_bytes_remaining > 0) {
				return false;
			}
			state = GZipDecodeState::HEADER;
			header_size = 0;
			header_bytes = 0;
			break;
		}
		case GZipDecodeState::HEADER: {
			auto consume_count = MinValue<idx_t>(available, GZIP_HEADER_MINSIZE - header_bytes);
			memcpy(header + header_bytes, buffers.in, consume_count);
			buffers.in += consume_count;
			header_bytes += consume_count;
			header_size += consume_count;
			if (header_bytes < GZIP_HEADER_MINSIZE) {
				return false;
			}
			VerifyHeader();
			member_count++;
			if (header[3] & GZIP_FLAG_EXTRA) {
				state = GZipDecodeState::EXTRA_LENGTH;
				xlen_bytes = 0;
			} else if (header[3] & GZIP_FLAG_NAME) {
				state = GZipDecodeState::FILE_NAME;
			} else {
				state = GZipDecodeState::DEFLATE;
				return true;
			}
			break;
		}
		case GZipDecodeState::EXTRA_LENGTH: {
			auto consume_count = MinValue<idx_t>(available, 2 - xlen_bytes);
			memcpy(xlen + xlen_bytes, buffers.in, consume_count);
			buffers.in += consume_count;
			xlen_bytes += consume_count;
			header_size += consume_count;
			if (xlen_bytes < 2) {
				return false;
			}
			state_bytes_remaining = NumericCast<idx_t>(xlen[0] | xlen[1] << 8);
			if (header_size + state_bytes_remaining >= GZIP_HEADER_MAXSIZE) {
				throw DataCorruptionException("Extra field resulting in GZIP header larger than defined maximum (%d)",
				                              GZIP_HEADER_MAXSIZE);
			}
			state = GZipDecodeState::EXTRA_DATA;
			break;
		}
		case GZipDecodeState::EXTRA_DATA: {
			auto consume_count = MinValue<idx_t>(available, state_bytes_remaining);
			buffers.in += consume_count;
			state_bytes_remaining -= consume_count;
			header_size += consume_count;
			if (state_bytes_remaining > 0) {
				return false;
			}
			if (header[3] & GZIP_FLAG_NAME) {
				state = GZipDecodeState::FILE_NAME;
			} else {
				state = GZipDecodeState::DEFLATE;
				return true;
			}
			break;
		}
		case GZipDecodeState::FILE_NAME:
			while (buffers.in < buffers.in_end) {
				auto c = *buffers.in++;
				header_size++;
				if (header_size >= GZIP_HEADER_MAXSIZE) {
					throw DataCorruptionException("Filename resulting in GZIP header larger than defined maximum (%d)",
					                              GZIP_HEADER_MAXSIZE);
				}
				if (c == '\0') {
					state = GZipDecodeState::DEFLATE;
					return true;
				}
			}
			return false;
		case GZipDecodeState::DEFLATE:
			return true;
		}
	}
	return false;
}

void GZipStreamDecoder::Decode(StreamDecodeBuffers &buffers) {
	while (true) {
		if (state != GZipDecodeState::DEFLATE) {
			if (!ConsumeHeader(buffers)) {
				return;
			}
			StartInflate();
		}
		if (buffers.out == buffers.out_end) {
			return;
		}
		const auto in_size =
		    MinValue<idx_t>(NumericCast<idx_t>(buffers.in_end - buffers.in), NumericLimits<uint32_t>::Maximum());
		const auto out_size =
		    MinValue<idx_t>(NumericCast<idx_t>(buffers.out_end - buffers.out), NumericLimits<uint32_t>::Maximum());
		stream.next_in = buffers.in;
		stream.avail_in = UnsafeNumericCast<uint32_t>(in_size);
		stream.next_out = buffers.out;
		stream.avail_out = UnsafeNumericCast<uint32_t>(out_size);
		auto ret = duckdb_miniz::mz_inflate(&stream, duckdb_miniz::MZ_NO_FLUSH);
		const bool progress = stream.avail_in != in_size || stream.avail_out != out_size;
		buffers.in = stream.next_in;
		buffers.out = stream.next_out;
		if (ret == duckdb_miniz::MZ_STREAM_END) {
			// the member ended: its footer follows, then possibly another member
			state = GZipDecodeState::FOOTER;
			state_bytes_remaining = GZIP_FOOTER_SIZE;
			continue;
		}
		if (ret == duckdb_miniz::MZ_BUF_ERROR) {
			// needs more input, possibly after flushing output it held back
			return;
		}
		if (ret != duckdb_miniz::MZ_OK) {
			throw IOException("Failed to decode gzip stream: %s", duckdb_miniz::mz_error(ret));
		}
		if (!progress) {
			return;
		}
	}
}

void GZipStreamDecoder::Finish() {
	if (member_count == 0) {
		throw IOException("Input is not a GZIP stream: %s", path);
	}
	if (state != GZipDecodeState::HEADER || header_bytes != 0) {
		throw IOException("Unexpected end of GZIP stream: %s", path);
	}
}

//! Finds the members of a BGZF file: gzip members whose header holds their compressed size, and whose footer holds
//! their decompressed size
class BGZFFrameScanner : public StreamFrameScanner {
public:
	bool Scan(const_data_ptr_t data, idx_t size, vector<CompressedFrame> &frames) override {
		idx_t position = 0;
		while (position < size) {
			if (skip_remaining > 0) {
				auto skip_count = MinValue<idx_t>(skip_remaining, size - position);
				// the member ends with the decompressed size (ISIZE), modulo 2^32
				for (idx_t idx = 0; idx < skip_count; idx++) {
					if (skip_remaining - idx <= sizeof(uint32_t)) {
						isize = (isize >> 8) | (static_cast<uint32_t>(data[position + idx]) << 24);
					}
				}
				position += skip_count;
				skip_remaining -= skip_count;
				if (skip_remaining == 0) {
					CompressedFrame frame;
					frame.compressed_end = stream_offset + position;
					frame.decompressed_size = isize;
					frames.push_back(frame);
				}
				continue;
			}
			header.push_back(data[position++]);
			if (header.size() == FIXED_HEADER_SIZE) {
				if (header[0] != 0x1F || header[1] != 0x8B || header[2] != GZIP_COMPRESSION_DEFLATE ||
				    !(header[3] & GZIP_FLAG_EXTRA)) {
					return false;
				}
				header_size = FIXED_HEADER_SIZE + NumericCast<idx_t>(header[10] | header[11] << 8);
			}
			if (header.size() < FIXED_HEADER_SIZE || header.size() < header_size) {
				continue;
			}
			auto member_size = FindMemberSize();
			if (!member_size.IsValid() || member_size.GetIndex() < header_size + GZIP_FOOTER_SIZE) {
				return false;
			}
			skip_remaining = member_size.GetIndex() - header_size;
			isize = 0;
			header.clear();
		}
		stream_offset += size;
		return true;
	}

private:
	//! The size of the member, from the "BC" subfield of the extra field
	optional_idx FindMemberSize() const {
		idx_t offset = FIXED_HEADER_SIZE;
		while (offset + 4 <= header_size) {
			auto subfield_size = NumericCast<idx_t>(header[offset + 2] | header[offset + 3] << 8);
			if (header[offset] == 'B' && header[offset + 1] == 'C' && subfield_size == 2 && offset + 6 <= header_size) {
				return NumericCast<idx_t>(header[offset + 4] | header[offset + 5] << 8) + 1;
			}
			offset += 4 + subfield_size;
		}
		return optional_idx();
	}

private:
	//! The gzip header up to and including the length of the extra field
	static constexpr idx_t FIXED_HEADER_SIZE = GZIP_HEADER_MINSIZE + 2;
	idx_t stream_offset = 0;
	vector<uint8_t> header;
	idx_t header_size = 0;
	idx_t skip_remaining = 0;
	uint32_t isize = 0;
};

} // namespace

GZipCodec::GZipCodec() : FileCompressionCodec(FileCompressionType::GZIP) {
}

unique_ptr<StreamDecoder> GZipCodec::CreateDecoder(const string &path) const {
	return make_uniq<GZipStreamDecoder>(path);
}

unique_ptr<StreamFrameScanner> GZipCodec::CreateFrameScanner() const {
	return make_uniq<BGZFFrameScanner>();
}

} // namespace duckdb
