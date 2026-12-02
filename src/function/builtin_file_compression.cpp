#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/gzip_file_system.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/function/built_in_functions.hpp"
#include "duckdb/function/file_compression_function.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"

#include "miniz.hpp"
#include "miniz_wrapper.hpp"

namespace duckdb {

namespace {

enum class GZipDecodeState : uint8_t { HEADER, EXTRA_LENGTH, EXTRA_DATA, FILE_NAME, DEFLATE, FOOTER };

//! Decodes a gzip stream of one or more members, parsing the member headers in the stream
class GZipDecoder : public FileDecoder {
public:
	GZipDecoder() {
		memset(&stream, 0, sizeof(stream));
	}
	~GZipDecoder() override {
		if (inflating) {
			duckdb_miniz::mz_inflateEnd(&stream);
		}
	}

	void Decode(FileDecodeBuffers &buffers) override;
	void Finish() override;

private:
	//! Consume member header (or footer) bytes, returns true once the deflate data of a member starts
	bool ConsumeHeader(FileDecodeBuffers &buffers);
	void VerifyHeader() const;
	void StartInflate();

private:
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

void GZipDecoder::VerifyHeader() const {
	if (header[0] != 0x1F || header[1] != 0x8B) {
		throw IOException("Input is not a GZIP stream");
	}
	if (header[2] != GZIP_COMPRESSION_DEFLATE) {
		throw IOException("Unsupported GZIP compression method");
	}
	if (header[3] & GZIP_FLAG_UNSUPPORTED) {
		throw IOException("Unsupported GZIP archive");
	}
}

void GZipDecoder::StartInflate() {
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

bool GZipDecoder::ConsumeHeader(FileDecodeBuffers &buffers) {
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

void GZipDecoder::Decode(FileDecodeBuffers &buffers) {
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

void GZipDecoder::Finish() {
	if (member_count == 0) {
		throw IOException("Input is not a GZIP stream");
	}
	if (state != GZipDecodeState::HEADER || header_bytes != 0) {
		throw IOException("Unexpected end of GZIP stream");
	}
}

//! Finds the members of a BGZF file: gzip members whose header holds their compressed size, and whose footer holds
//! their decompressed size
class BGZFFrameScanner : public FileFrameScanner {
public:
	bool Scan(const_data_ptr_t data, idx_t size, vector<FileCompressionFrame> &frames) override {
		idx_t position = 0;
		while (position < size) {
			if (skip_remaining > 0) {
				auto skip_count = MinValue<idx_t>(skip_remaining, size - position);
				// the member ends with the decompressed size (ISIZE), modulo 2^32
				const idx_t isize_start = skip_remaining > sizeof(uint32_t) ? skip_remaining - sizeof(uint32_t) : 0;
				for (idx_t idx = isize_start; idx < skip_count; idx++) {
					isize = (isize >> 8) | (static_cast<uint32_t>(data[position + idx]) << 24);
				}
				position += skip_count;
				skip_remaining -= skip_count;
				if (skip_remaining == 0) {
					FileCompressionFrame frame;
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

void GZipCompress(const_data_ptr_t input, idx_t input_size, int32_t level, string &output) {
	if (level < 0 || level > 10) {
		throw InvalidInputException("gzip_compress: the level must be between 0 and 10, not %d", level);
	}
	duckdb_miniz::mz_stream stream;
	memset(&stream, 0, sizeof(stream));
	auto ret = duckdb_miniz::mz_deflateInit2(&stream, level, MZ_DEFLATED, -MZ_DEFAULT_WINDOW_BITS, 9, 0);
	if (ret != duckdb_miniz::MZ_OK) {
		throw InternalException("Failed to initialize miniz");
	}
	const auto start = output.size();
	output.resize(start + MiniZStream::MaxCompressedLength(input_size));
	auto header = reinterpret_cast<unsigned char *>(&output[start]);
	MiniZStream::InitializeGZIPHeader(header);
	stream.next_in = input;
	stream.avail_in = NumericCast<unsigned int>(input_size);
	stream.next_out = header + GZIP_HEADER_MINSIZE;
	stream.avail_out = NumericCast<unsigned int>(output.size() - start - GZIP_HEADER_MINSIZE - GZIP_FOOTER_SIZE);
	ret = duckdb_miniz::mz_deflate(&stream, duckdb_miniz::MZ_FINISH);
	const auto compressed_size = NumericCast<idx_t>(stream.total_out);
	duckdb_miniz::mz_deflateEnd(&stream);
	if (ret != duckdb_miniz::MZ_STREAM_END) {
		throw IOException("Failed to compress gzip stream: %s", duckdb_miniz::mz_error(ret));
	}
	auto footer = header + GZIP_HEADER_MINSIZE + compressed_size;
	MiniZStream::InitializeGZIPFooter(footer, duckdb_miniz::mz_crc32(MZ_CRC32_INIT, input, input_size), input_size);
	output.resize(start + GZIP_HEADER_MINSIZE + compressed_size + GZIP_FOOTER_SIZE);
}

} // namespace

void BuiltinFunctions::RegisterFileCompressionFunctions() {
	CreateSchemaInfo schema;
	schema.SetQualifiedName(QualifiedName({Identifier(FileCompressionFunction::SCHEMA)}, Identifier()));
	schema.internal = true;
	schema.on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
	catalog.CreateSchema(transaction, schema);

	FileCompressionCodecFunctions gzip;
	gzip.name = "gzip";
	gzip.file_extensions = {".gz"};
	gzip.create_decoder = []() -> unique_ptr<FileDecoder> {
		return make_uniq<GZipDecoder>();
	};
	gzip.create_frame_scanner = []() -> unique_ptr<FileFrameScanner> {
		return make_uniq<BGZFFrameScanner>();
	};
	gzip.compress = GZipCompress;
	gzip.default_level = duckdb_miniz::MZ_DEFAULT_LEVEL;
	for (auto &set : gzip.CreateFunctions()) {
		CreateScalarFunctionInfo info(std::move(set));
		FileCompressionFunction::SetSchema(info);
		info.internal = true;
		catalog.CreateFunction(transaction, info);
	}
}

} // namespace duckdb
