#include "duckdb/common/compression/compression_codec.hpp"

#include "duckdb/common/compression/gzip_codec.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"

namespace duckdb {

StreamDecoder::~StreamDecoder() {
}

StreamFrameScanner::~StreamFrameScanner() {
}

FileCompressionCodec::FileCompressionCodec(FileCompressionType type_p) : type(std::move(type_p)) {
}

FileCompressionCodec::~FileCompressionCodec() {
}

const FileCompressionType &FileCompressionCodec::GetType() const {
	return type;
}

bool FileCompressionCodec::CanHandleFile(const string &path) const {
	return IsFileCompressed(path, type);
}

unique_ptr<StreamFrameScanner> FileCompressionCodec::CreateFrameScanner() const {
	return nullptr;
}

FileCompressionCodecRegistry::FileCompressionCodecRegistry() {
	codecs.push_back(make_shared_ptr<GZipCodec>());
}

FileCompressionCodecRegistry &FileCompressionCodecRegistry::Get(DatabaseInstance &db) {
	return DBConfig::GetConfig(db).GetCompressionCodecs();
}

void FileCompressionCodecRegistry::Register(shared_ptr<FileCompressionCodec> codec) {
	lock_guard<mutex> guard(lock);
	for (auto &existing : codecs) {
		if (existing->GetType() == codec->GetType()) {
			existing = std::move(codec);
			return;
		}
	}
	codecs.push_back(std::move(codec));
}

shared_ptr<FileCompressionCodec> FileCompressionCodecRegistry::Find(const FileCompressionType &compression,
                                                                    const string &path) const {
	if (compression.IsUncompressed()) {
		return nullptr;
	}
	lock_guard<mutex> guard(lock);
	if (compression.IsAutoDetect()) {
		auto lower_path = StringUtil::Lower(path);
		for (auto &codec : codecs) {
			if (codec->CanHandleFile(lower_path)) {
				return codec;
			}
		}
		return nullptr;
	}
	for (auto &codec : codecs) {
		if (codec->GetType() == compression) {
			return codec;
		}
	}
	return nullptr;
}

} // namespace duckdb
