#include "duckdb/function/file_compression_function.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/transaction/transaction_context.hpp"
#include "duckdb/parser/parsed_data/create_function_info.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"

namespace duckdb {

string FileCompressionFunction::DecompressName(const string &codec) {
	return StringUtil::Lower(codec) + "_decompress";
}

string FileCompressionFunction::FramesName(const string &codec) {
	return StringUtil::Lower(codec) + "_frames";
}

string FileCompressionFunction::CompressName(const string &codec) {
	return StringUtil::Lower(codec) + "_compress";
}

void FileCompressionFunction::SetSchema(CreateFunctionInfo &info) {
	info.SetQualifiedName(
	    QualifiedName(Identifier::InvalidCatalog(), Identifier(SCHEMA), info.GetQualifiedName().Name()));
}

LogicalType FileCompressionFunction::StreamResultType() {
	child_list_t<LogicalType> children;
	children.emplace_back("decompressed", LogicalType::BLOB);
	children.emplace_back("consumed", LogicalType::UBIGINT);
	children.emplace_back("finished", LogicalType::BOOLEAN);
	return LogicalType::STRUCT(std::move(children));
}

vector<LogicalType> FileCompressionFunction::StreamArguments() {
	return {LogicalType::BLOB, LogicalType::BOOLEAN, LogicalType::BOOLEAN, LogicalType::UBIGINT};
}

vector<LogicalType> FileCompressionFunction::SizedDecompressArguments() {
	return {LogicalType::BLOB, LogicalType::UBIGINT};
}

vector<LogicalType> FileCompressionFunction::FramesArguments() {
	return {LogicalType::BLOB, LogicalType::BOOLEAN};
}

LogicalType FileCompressionFunction::FramesResultType() {
	child_list_t<LogicalType> frame;
	frame.emplace_back("compressed_end", LogicalType::UBIGINT);
	frame.emplace_back("decompressed_size", LogicalType::UBIGINT);
	child_list_t<LogicalType> children;
	children.emplace_back("frames", LogicalType::LIST(LogicalType::STRUCT(std::move(frame))));
	children.emplace_back("recognized", LogicalType::BOOLEAN);
	return LogicalType::STRUCT(std::move(children));
}

namespace {

//! Whether a function takes exactly the given arguments, by position
bool TakesArguments(const ScalarFunction &function, const vector<LogicalType> &arguments) {
	auto &signature = function.GetSignature();
	if (signature.GetParameterCount() != arguments.size()) {
		return false;
	}
	for (idx_t i = 0; i < arguments.size(); i++) {
		auto &parameter = signature.GetParameter(i);
		if (parameter.IsVariadic() || !parameter.AcceptsPosition() || parameter.GetType() != arguments[i]) {
			return false;
		}
	}
	return true;
}

//! The codec a function of the compression schema belongs to, empty if it has no codec property
string GetCodecName(const ScalarFunction &function) {
	auto codec = function.GetProperties().GetProperty(FileCompressionFunction::CODEC_PROPERTY);
	if (!codec || codec->IsNull()) {
		return string();
	}
	return StringUtil::Lower(codec->ToString());
}

//! Calls the callback with every function of the compression schema
template <class F>
void ScanCodecFunctions(ClientContext &context, F &&callback) {
	// files are also opened outside of a query (e.g. through the C++ API), then the committed functions are used
	auto transaction = context.transaction.HasActiveTransaction()
	                       ? CatalogTransaction::GetSystemCatalogTransaction(context)
	                       : CatalogTransaction::GetSystemTransaction(DatabaseInstance::GetDatabase(context));
	auto &schema =
	    Catalog::GetSystemCatalog(context).GetSchema(transaction, Identifier(FileCompressionFunction::SCHEMA));
	schema.Scan(transaction, CatalogType::SCALAR_FUNCTION_ENTRY, [&](CatalogEntry &entry) {
		if (entry.type != CatalogType::SCALAR_FUNCTION_ENTRY) {
			return;
		}
		for (auto &function : entry.Cast<ScalarFunctionCatalogEntry>().functions.functions) {
			callback(function);
		}
	});
}

bool IsCompressFunction(const ScalarFunction &function) {
	auto compress = function.GetProperties().GetProperty(FileCompressionFunction::COMPRESS_PROPERTY);
	return compress && compress->type() == LogicalType::BOOLEAN && !compress->IsNull() && BooleanValue::Get(*compress);
}

//! The (de)compress function of a codec that takes the given arguments
shared_ptr<const ScalarFunction> FindCodecFunction(ClientContext &context, const string &codec,
                                                   const vector<LogicalType> &arguments, bool compress = false) {
	auto lower_codec = StringUtil::Lower(codec);
	shared_ptr<const ScalarFunction> result;
	ScanCodecFunctions(context, [&](const auto &function) {
		if (!result && TakesArguments(*function, arguments) && GetCodecName(*function) == lower_codec &&
		    IsCompressFunction(*function) == compress) {
			result = function;
		}
	});
	return result;
}

} // namespace

string FileCompressionFunction::DetectCodec(ClientContext &context, const string &path) {
	auto lower_path = StringUtil::Lower(path);
	if (!StringUtil::StartsWith(lower_path, "\\\\?\\")) {
		lower_path = lower_path.substr(0, lower_path.find('?'));
	}
	// a temporary file is detected by the name it gets once it is complete
	if (StringUtil::EndsWith(lower_path, ".tmp")) {
		lower_path = lower_path.substr(0, lower_path.size() - 4);
	}
	const auto stream_arguments = FileCompressionFunction::StreamArguments();
	string result;
	ScanCodecFunctions(context, [&](const auto &function) {
		if (!result.empty() || !TakesArguments(*function, stream_arguments)) {
			return;
		}
		auto extensions = function->GetProperties().GetProperty(FileCompressionFunction::FILE_EXTENSIONS_PROPERTY);
		if (!extensions || extensions->IsNull()) {
			return;
		}
		for (auto &extension : ListValue::GetChildren(*extensions)) {
			if (!extension.IsNull() && StringUtil::EndsWith(lower_path, StringUtil::Lower(extension.ToString()))) {
				result = GetCodecName(*function);
				return;
			}
		}
	});
	return result;
}

namespace {

//! The C++ implementation of a codec, shared by its functions
struct FileCompressionFunctionInfo : public ScalarFunctionInfo {
	create_file_decoder_t create_decoder = nullptr;
	create_file_frame_scanner_t create_frame_scanner = nullptr;
	file_decompress_sized_t decompress_sized = nullptr;
	file_compress_t compress = nullptr;
	file_compress_t compress_frame = nullptr;
	int32_t default_level = 0;
};

const FileCompressionFunctionInfo &GetInfo(const BoundFunctionExpression &expr) {
	return expr.Function().GetExtraFunctionInfo().Cast<FileCompressionFunctionInfo>();
}

const FileCompressionFunctionInfo &GetInfo(ExpressionState &state) {
	return GetInfo(state.expr.Cast<BoundFunctionExpression>());
}

//! The decoder of the stream that the last row with is_first started
struct DecoderLocalState : public FunctionLocalState {
	explicit DecoderLocalState(create_file_decoder_t create_p) : create(create_p) {
	}
	create_file_decoder_t create;
	//! nullptr until a stream is started, and once it finished
	unique_ptr<FileDecoder> decoder;
	//! Whether the decoder decoded nothing yet, so it can start the next stream as it is
	bool fresh = false;

	void StartStream() {
		if (!decoder || !fresh) {
			decoder = create();
			fresh = true;
		}
	}
};

//! The frame scanner of the stream that the last row with is_first started
struct FrameScannerLocalState : public FunctionLocalState {
	explicit FrameScannerLocalState(create_file_frame_scanner_t create_p) : create(create_p) {
	}
	create_file_frame_scanner_t create;
	unique_ptr<FileFrameScanner> scanner;
	bool recognized = true;
	vector<FileCompressionFrame> frames;
};

unique_ptr<FunctionLocalState> InitDecoder(ExpressionState &, const BoundFunctionExpression &expr,
                                           optional_ptr<const FunctionData>) {
	return make_uniq<DecoderLocalState>(GetInfo(expr).create_decoder);
}

unique_ptr<FunctionLocalState> InitFrameScanner(ExpressionState &, const BoundFunctionExpression &expr,
                                                optional_ptr<const FunctionData>) {
	return make_uniq<FrameScannerLocalState>(GetInfo(expr).create_frame_scanner);
}

//! Decode until the output is full or the decoder makes no progress, returns the bytes written
idx_t DecodeAvailable(FileDecoder &decoder, const_data_ptr_t &in, const_data_ptr_t in_end, data_ptr_t out,
                      idx_t capacity) {
	FileDecodeBuffers buffers;
	buffers.in = in;
	buffers.in_end = in_end;
	buffers.out = out;
	buffers.out_end = out + capacity;
	while (buffers.out < buffers.out_end) {
		auto previous_in = buffers.in;
		auto previous_out = buffers.out;
		decoder.Decode(buffers);
		if (buffers.in == previous_in && buffers.out == previous_out) {
			break;
		}
	}
	in = buffers.in;
	return NumericCast<idx_t>(buffers.out - out);
}

void DecompressAll(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &info = GetInfo(state);
	auto inputs = args.data[0].Values<string_t>();
	auto writer = FlatVector::Writer<string_t>(result, args.size());
	string output;
	for (auto entry : inputs) {
		if (!entry.IsValid()) {
			writer.WriteNull();
			continue;
		}
		auto input = entry.GetValue();
		auto decoder = info.create_decoder();
		const_data_ptr_t in = const_data_ptr_cast(input.GetData());
		const_data_ptr_t in_end = in + input.GetSize();
		output.resize(MaxValue<idx_t>(input.GetSize() * 4, 1024));
		idx_t size = 0;
		while (true) {
			auto written =
			    DecodeAvailable(*decoder, in, in_end, data_ptr_cast(&output[0]) + size, output.size() - size);
			size += written;
			if (size < output.size()) {
				if (in != in_end) {
					throw IOException("Failed to decompress: the decoder made no progress");
				}
				break;
			}
			if (output.size() > string_t::MAX_STRING_SIZE) {
				throw InvalidInputException(
				    "Failed to decompress: the output is larger than the maximum BLOB size of %llu bytes",
				    string_t::MAX_STRING_SIZE);
			}
			output.resize(MinValue<idx_t>(output.size() * 2, string_t::MAX_STRING_SIZE + 1));
		}
		decoder->Finish();
		writer.WriteValue(string_t(output.data(), UnsafeNumericCast<uint32_t>(size)));
	}
}

void DecompressStream(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &local_state = ExecuteFunctionState::GetFunctionState(state)->Cast<DecoderLocalState>();
	auto inputs = args.data[0].Values<string_t>();
	auto is_first_values = args.data[1].Values<bool>();
	auto is_last_values = args.data[2].Values<bool>();
	auto max_output_values = args.data[3].Values<uint64_t>();
	auto writer = FlatVector::Writer<VectorStructType<string_t, uint64_t, bool>>(result, args.size());
	for (auto entry : inputs) {
		auto is_first = is_first_values[entry.GetIndex()];
		auto is_last = is_last_values[entry.GetIndex()];
		auto max_output = max_output_values[entry.GetIndex()];
		if (!entry.IsValid() || !is_first.IsValid() || !is_last.IsValid() || !max_output.IsValid()) {
			writer.WriteNull();
			continue;
		}
		if (is_first.GetValue()) {
			local_state.StartStream();
		} else if (!local_state.decoder) {
			throw InvalidInputException("Failed to decompress: a stream starts with a row with is_first set");
		}
		auto &decoder = *local_state.decoder;
		auto input = entry.GetValue();
		const idx_t capacity = max_output.GetValue();
		writer.WriteValue([&](auto &decompressed_writer, auto &consumed_writer, auto &finished_writer) {
			auto &output = decompressed_writer.WriteEmptyString(capacity);
			const_data_ptr_t in = const_data_ptr_cast(input.GetData());
			const_data_ptr_t in_end = in + input.GetSize();
			auto written = DecodeAvailable(decoder, in, in_end, data_ptr_cast(output.GetDataWriteable()), capacity);
			if (in != const_data_ptr_cast(input.GetData()) || written > 0) {
				local_state.fresh = false;
			}
			// the input ends the stream and the decoder is drained: the stream must be complete
			const bool finished = is_last.GetValue() && in == in_end && written < capacity;
			if (finished) {
				decoder.Finish();
				local_state.decoder.reset();
			}
			output.SetSizeAndFinalize(UnsafeNumericCast<uint32_t>(written), capacity);
			consumed_writer.WriteValue(NumericCast<uint64_t>(in - const_data_ptr_cast(input.GetData())));
			finished_writer.WriteValue(finished);
		});
	}
}

void ScanFrames(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &local_state = ExecuteFunctionState::GetFunctionState(state)->Cast<FrameScannerLocalState>();
	auto inputs = args.data[0].Values<string_t>();
	auto is_first_values = args.data[1].Values<bool>();
	auto writer = FlatVector::Writer<VectorStructType<VectorListType<VectorStructType<uint64_t, uint64_t>>, bool>>(
	    result, args.size());
	for (auto entry : inputs) {
		auto is_first = is_first_values[entry.GetIndex()];
		if (!entry.IsValid() || !is_first.IsValid()) {
			writer.WriteNull();
			continue;
		}
		if (is_first.GetValue()) {
			local_state.scanner = local_state.create();
			local_state.recognized = true;
		} else if (!local_state.scanner) {
			throw InvalidInputException("Failed to scan frames: a stream starts with a row with is_first set");
		}
		auto input = entry.GetValue();
		local_state.frames.clear();
		if (local_state.recognized) {
			local_state.recognized =
			    local_state.scanner->Scan(const_data_ptr_cast(input.GetData()), input.GetSize(), local_state.frames);
		}
		writer.WriteValue([&](auto &frames_writer, auto &recognized_writer) {
			idx_t frame_idx = 0;
			for (auto &frame_writer : frames_writer.WriteList(local_state.frames.size())) {
				auto &frame = local_state.frames[frame_idx++];
				frame_writer.WriteValue([&](auto &end_writer, auto &size_writer) {
					end_writer.WriteValue(NumericCast<uint64_t>(frame.compressed_end));
					if (frame.decompressed_size.IsValid()) {
						size_writer.WriteValue(NumericCast<uint64_t>(frame.decompressed_size.GetIndex()));
					} else {
						size_writer.WriteNull();
					}
				});
			}
			recognized_writer.WriteValue(local_state.recognized);
		});
	}
}

//! Decompress a complete stream into exactly out_size bytes through the streaming decoder
void DecompressSizedWithDecoder(create_file_decoder_t create_decoder, const_data_ptr_t in, idx_t in_size,
                                data_ptr_t out, idx_t out_size) {
	auto decoder = create_decoder();
	const_data_ptr_t in_end = in + in_size;
	auto written = DecodeAvailable(*decoder, in, in_end, out, out_size);
	if (written == out_size) {
		// the stream must not decompress to more
		data_t extra;
		written += DecodeAvailable(*decoder, in, in_end, &extra, 1);
	}
	if (written != out_size) {
		throw InvalidInputException("Failed to decompress: the stream does not decompress to %llu bytes", out_size);
	}
	if (in != in_end) {
		throw InvalidInputException("Failed to decompress: the decoder made no progress");
	}
	decoder->Finish();
}

void DecompressSized(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &info = GetInfo(state);
	auto inputs = args.data[0].Values<string_t>();
	auto size_values = args.data[1].Values<uint64_t>();
	auto writer = FlatVector::Writer<string_t>(result, args.size());
	for (auto entry : inputs) {
		auto size_entry = size_values[entry.GetIndex()];
		if (!entry.IsValid() || !size_entry.IsValid()) {
			writer.WriteNull();
			continue;
		}
		auto input = entry.GetValue();
		const idx_t size = size_entry.GetValue();
		if (size > string_t::MAX_STRING_SIZE) {
			throw InvalidInputException(
			    "Failed to decompress: the decompressed size %llu exceeds the maximum BLOB size", size);
		}
		auto &output = writer.WriteEmptyString(size);
		auto in = const_data_ptr_cast(input.GetData());
		auto out = data_ptr_cast(output.GetDataWriteable());
		if (info.decompress_sized) {
			info.decompress_sized(in, input.GetSize(), out, size);
		} else {
			DecompressSizedWithDecoder(info.create_decoder, in, input.GetSize(), out, size);
		}
		output.Finalize();
	}
}

void CompressAll(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &info = GetInfo(state);
	auto inputs = args.data[0].Values<string_t>();
	auto writer = FlatVector::Writer<string_t>(result, args.size());
	const bool has_level = args.ColumnCount() > 1;
	string output;
	for (auto entry : inputs) {
		int32_t level = info.default_level;
		if (has_level) {
			auto level_values = args.data[1].Values<int32_t>();
			auto level_entry = level_values[entry.GetIndex()];
			if (!level_entry.IsValid()) {
				writer.WriteNull();
				continue;
			}
			level = level_entry.GetValue();
		}
		if (!entry.IsValid()) {
			writer.WriteNull();
			continue;
		}
		auto input = entry.GetValue();
		output.clear();
		info.compress(const_data_ptr_cast(input.GetData()), input.GetSize(), level, output);
		writer.WriteValue(string_t(output.data(), UnsafeNumericCast<uint32_t>(output.size())));
	}
}

//! Marks functions backed by native block codecs.
unique_ptr<FunctionLocalState> InitBlockCodec(ExpressionState &, const BoundFunctionExpression &,
                                              optional_ptr<const FunctionData>) {
	return nullptr;
}

using block_codec_callback_t = decltype(&CompressAll);

optional_ptr<const FileCompressionFunctionInfo> GetCodecInfo(const ScalarFunction &function,
                                                             block_codec_callback_t callback) {
	if (function.GetInitStateCallback() != InitBlockCodec || !function.HasExtraFunctionInfo()) {
		return nullptr;
	}
	const auto function_callback = function.GetFunctionCallback();
	optional_ptr<const block_codec_callback_t> target = function_callback.target<block_codec_callback_t>();
	if (!target || *target != callback) {
		return nullptr;
	}
	return &function.GetExtraFunctionInfo().Cast<FileCompressionFunctionInfo>();
}

} // namespace

FileDecoder::~FileDecoder() {
}

FileFrameScanner::~FileFrameScanner() {
}

vector<ScalarFunctionSet> FileCompressionCodecFunctions::CreateFunctions() const {
	D_ASSERT(!name.empty() && (create_decoder || decompress_sized));
	auto info = make_shared_ptr<FileCompressionFunctionInfo>();
	info->create_decoder = create_decoder;
	info->create_frame_scanner = create_frame_scanner;
	info->decompress_sized = decompress_sized;
	info->compress = compress;
	info->compress_frame = compress_frame;
	info->default_level = default_level;

	vector<Value> extension_values;
	for (auto &extension : file_extensions) {
		extension_values.emplace_back(extension);
	}
	auto extensions = Value::LIST(LogicalType::VARCHAR, std::move(extension_values));
	const Value codec_name(StringUtil::Lower(name));

	vector<ScalarFunctionSet> result;
	const Identifier decompress_name(FileCompressionFunction::DecompressName(name));
	ScalarFunction decompress_all(decompress_name, {LogicalType::BLOB}, LogicalType::BLOB, DecompressAll);
	decompress_all.GetSignature().GetParameter(0).SetName(Identifier("data"));

	ScalarFunction decompress_stream(decompress_name, FileCompressionFunction::StreamArguments(),
	                                 FileCompressionFunction::StreamResultType(), DecompressStream);
	decompress_stream.GetSignature().GetParameter(0).SetName(Identifier("data"));
	decompress_stream.GetSignature().GetParameter(1).SetName(Identifier("is_first"));
	decompress_stream.GetSignature().GetParameter(2).SetName(Identifier("is_last"));
	decompress_stream.GetSignature().GetParameter(3).SetName(Identifier("max_output"));
	decompress_stream.SetInitStateCallback(InitDecoder);
	// the rows are consecutive pieces of a stream
	decompress_stream.SetVolatile();
	decompress_stream.SetRequiresOrderedExecution(true);

	ScalarFunction decompress_sized_function(decompress_name, FileCompressionFunction::SizedDecompressArguments(),
	                                         LogicalType::BLOB, DecompressSized);
	decompress_sized_function.GetSignature().GetParameter(0).SetName(Identifier("data"));
	decompress_sized_function.GetSignature().GetParameter(1).SetName(Identifier("decompressed_size"));
	decompress_sized_function.SetInitStateCallback(InitBlockCodec);

	vector<ScalarFunction> decompress_functions;
	if (create_decoder) {
		decompress_functions.push_back(std::move(decompress_all));
		decompress_functions.push_back(std::move(decompress_stream));
	}
	decompress_functions.push_back(std::move(decompress_sized_function));
	ScalarFunctionSet decompress(decompress_name);
	for (auto &function : decompress_functions) {
		function.SetFallible();
		function.SetExtraFunctionInfo(info);
		function.GetProperties().SetProperty(FileCompressionFunction::CODEC_PROPERTY, codec_name);
		function.GetProperties().SetProperty(FileCompressionFunction::FILE_EXTENSIONS_PROPERTY, extensions);
		decompress.AddFunction(std::move(function));
	}
	result.push_back(std::move(decompress));

	if (create_frame_scanner) {
		const Identifier frames_name(FileCompressionFunction::FramesName(name));
		ScalarFunction frames(frames_name, FileCompressionFunction::FramesArguments(),
		                      FileCompressionFunction::FramesResultType(), ScanFrames);
		frames.GetSignature().GetParameter(0).SetName(Identifier("data"));
		frames.GetSignature().GetParameter(1).SetName(Identifier("is_first"));
		frames.SetInitStateCallback(InitFrameScanner);
		frames.SetFallible();
		frames.SetVolatile();
		frames.SetRequiresOrderedExecution(true);
		frames.SetExtraFunctionInfo(info);
		frames.GetProperties().SetProperty(FileCompressionFunction::CODEC_PROPERTY, codec_name);
		result.emplace_back(frames_name);
		result.back().AddFunction(std::move(frames));
	}

	if (compress) {
		const Identifier compress_name(FileCompressionFunction::CompressName(name));
		ScalarFunctionSet compress_set(compress_name);
		vector<ScalarFunction> compress_functions;
		compress_functions.emplace_back(compress_name, vector<LogicalType> {LogicalType::BLOB}, LogicalType::BLOB,
		                                CompressAll);
		compress_functions.back().GetSignature().GetParameter(0).SetName(Identifier("data"));
		if (compress_has_level) {
			compress_functions.emplace_back(compress_name,
			                                vector<LogicalType> {LogicalType::BLOB, LogicalType::INTEGER},
			                                LogicalType::BLOB, CompressAll);
			compress_functions.back().GetSignature().GetParameter(0).SetName(Identifier("data"));
			compress_functions.back().GetSignature().GetParameter(1).SetName(Identifier("level"));
		}
		for (auto &function : compress_functions) {
			function.SetInitStateCallback(InitBlockCodec);
			function.SetFallible();
			function.SetExtraFunctionInfo(info);
			function.GetProperties().SetProperty(FileCompressionFunction::CODEC_PROPERTY, codec_name);
			function.GetProperties().SetProperty(FileCompressionFunction::COMPRESS_PROPERTY, Value::BOOLEAN(true));
			function.GetProperties().SetProperty(FileCompressionFunction::FRAME_SIZE_PROPERTY,
			                                     Value::UBIGINT(NumericCast<uint64_t>(frame_size)));
			compress_set.AddFunction(std::move(function));
		}
		result.push_back(std::move(compress_set));
	}
	return result;
}

bool FileCompressionFunction::Exists(ClientContext &context, const string &codec) {
	return GetStreamDecompress(context, codec) != nullptr;
}

FileCompressionType FileCompressionFunction::ParseCompression(optional_ptr<ClientContext> context,
                                                              const string &compression) {
	if (FileCompressionType::IsBuiltIn(compression)) {
		return FileCompressionType(compression);
	}
	auto lower_compression = StringUtil::Lower(compression);
	if (!context || !Exists(*context, lower_compression)) {
		throw NotImplementedException("Attempting to open a compressed file, but the compression type is not "
		                              "supported (compression type \"%s\")",
		                              lower_compression);
	}
	return FileCompressionType(lower_compression);
}

string FileCompressionFunction::FindCodec(ClientContext &context, const FileCompressionType &compression,
                                          const string &path) {
	if (compression.IsUncompressed()) {
		return string();
	}
	auto codec = compression.IsAutoDetect() ? DetectCodec(context, path) : compression.ToString();
	if (codec.empty() || !Exists(context, codec)) {
		return string();
	}
	return codec;
}

shared_ptr<const ScalarFunction> FileCompressionFunction::GetStreamDecompress(ClientContext &context,
                                                                              const string &codec) {
	return FindCodecFunction(context, codec, StreamArguments());
}

shared_ptr<const ScalarFunction> FileCompressionFunction::GetFrames(ClientContext &context, const string &codec) {
	return FindCodecFunction(context, codec, FramesArguments());
}

shared_ptr<const ScalarFunction> FileCompressionFunction::GetSizedDecompress(ClientContext &context,
                                                                             const string &codec) {
	return FindCodecFunction(context, codec, SizedDecompressArguments());
}

shared_ptr<const ScalarFunction> FileCompressionFunction::GetCompress(ClientContext &context, const string &codec,
                                                                      bool with_level) {
	vector<LogicalType> arguments {LogicalType::BLOB};
	if (with_level) {
		arguments.push_back(LogicalType::INTEGER);
	}
	return FindCodecFunction(context, codec, arguments, true);
}

idx_t FileCompressionFunction::GetFrameSize(const ScalarFunction &compress) {
	auto frame_size = compress.GetProperties().GetProperty(FRAME_SIZE_PROPERTY);
	if (!frame_size || frame_size->IsNull()) {
		return DEFAULT_FRAME_SIZE;
	}
	auto result = frame_size->DefaultCastAs(LogicalType::UBIGINT).GetValue<uint64_t>();
	if (result == 0 || result > NumericLimits<uint32_t>::Maximum()) {
		throw InvalidInputException("Compression function \"%s\" has an invalid frame size %llu", compress.GetName(),
		                            result);
	}
	return result;
}

namespace {

unique_ptr<Expression> BindCodecFunction(ClientContext &context, const ScalarFunction &function,
                                         const vector<LogicalType> &arguments, const LogicalType &result_type) {
	vector<unique_ptr<Expression>> children;
	for (idx_t i = 0; i < arguments.size(); i++) {
		children.push_back(make_uniq<BoundReferenceExpression>(arguments[i], i));
	}
	auto expression = function.Bind(context, std::move(children));
	if (expression->GetReturnType() != result_type) {
		throw InvalidInputException("Compression function %s must return %s", function.GetName(),
		                            result_type.ToString());
	}
	return std::move(expression);
}

} // namespace

FileDecompressionExecutor::FileDecompressionExecutor(ClientContext &context, const ScalarFunction &function,
                                                     string path_p)
    : path(std::move(path_p)) {
	const auto arguments = FileCompressionFunction::StreamArguments();
	expression = BindCodecFunction(context, function, arguments, FileCompressionFunction::StreamResultType());
	executor = make_uniq<ExpressionExecutor>(context, *expression);
	input.Initialize(context, arguments, 1);
	output.Initialize(context, {FileCompressionFunction::StreamResultType()}, 1);
}

FileDecompressionExecutor::~FileDecompressionExecutor() {
}

void FileDecompressionExecutor::StartStream() {
	start_stream = true;
	finished = false;
}

idx_t FileDecompressionExecutor::Decode(const_data_ptr_t &in, const_data_ptr_t in_end, data_ptr_t out, idx_t capacity,
                                        bool is_last) {
	D_ASSERT(!finished);
	if (capacity == 0) {
		return 0;
	}
	const auto input_size = NumericCast<idx_t>(in_end - in);
	const auto max_output = MinValue<idx_t>(capacity, MAX_OUTPUT_SLICE);
	input.Reset();
	FlatVector::Writer<string_t>(input.data[0], 1)
	    .WriteStringRef(string_t(const_char_ptr_cast(in), UnsafeNumericCast<uint32_t>(input_size)));
	FlatVector::Writer<bool>(input.data[1], 1).WriteValue(start_stream);
	FlatVector::Writer<bool>(input.data[2], 1).WriteValue(is_last);
	FlatVector::Writer<uint64_t>(input.data[3], 1).WriteValue(max_output);
	input.CheckCardinality(1);
	output.Reset();
	try {
		executor->ExecuteExpression(input, output.data[0]);
	} catch (std::exception &ex) {
		// the function does not know which file it decompresses
		ErrorData error(ex);
		ErrorData(error.Type(), error.RawMessage() + ": " + path).Throw();
	}
	start_stream = false;
	auto values = output.data[0].Values<VectorStructType<string_t, uint64_t, bool>>();
	auto entry = values[0];
	auto decompressed = entry.GetChildValue<0>();
	auto consumed = entry.GetChildValue<1>();
	auto finished_entry = entry.GetChildValue<2>();
	if (!entry.IsValid() || !decompressed.IsValid() || !consumed.IsValid() || !finished_entry.IsValid()) {
		throw InvalidInputException("Failed to decompress \"%s\": the decompress function returned NULL", path);
	}
	auto decompressed_data = decompressed.GetValue();
	const auto consumed_size = consumed.GetValue();
	if (consumed_size > input_size || decompressed_data.GetSize() > max_output) {
		throw InvalidInputException("Failed to decompress \"%s\": the decompress function returned more than asked",
		                            path);
	}
	finished = finished_entry.GetValue();
	if (finished && (!is_last || consumed_size != input_size)) {
		throw InvalidInputException(
		    "Failed to decompress \"%s\": the decompress function finished the stream before its last input", path);
	}
	memcpy(out, decompressed_data.GetData(), decompressed_data.GetSize());
	in += consumed_size;
	return decompressed_data.GetSize();
}

BlockDecompressionExecutor::BlockDecompressionExecutor(ClientContext &context, const ScalarFunction &function) {
	const auto arguments = FileCompressionFunction::SizedDecompressArguments();
	expression = BindCodecFunction(context, function, arguments, LogicalType::BLOB);
	auto info = GetCodecInfo(function, DecompressSized);
	if (info) {
		decompress_sized = info->decompress_sized;
		create_decoder = info->create_decoder;
		return;
	}
	executor = make_uniq<ExpressionExecutor>(context, *expression);
	input.Initialize(context, arguments, 1);
	output.Initialize(context, {LogicalType::BLOB}, 1);
}

BlockDecompressionExecutor::~BlockDecompressionExecutor() {
}

void BlockDecompressionExecutor::Decompress(const_data_ptr_t in, idx_t in_size, data_ptr_t out, idx_t out_size) {
	if (decompress_sized) {
		decompress_sized(in, in_size, out, out_size);
		return;
	}
	if (create_decoder) {
		DecompressSizedWithDecoder(create_decoder, in, in_size, out, out_size);
		return;
	}
	input.Reset();
	FlatVector::Writer<string_t>(input.data[0], 1)
	    .WriteStringRef(string_t(const_char_ptr_cast(in), UnsafeNumericCast<uint32_t>(in_size)));
	FlatVector::Writer<uint64_t>(input.data[1], 1).WriteValue(out_size);
	input.CheckCardinality(1);
	output.Reset();
	executor->ExecuteExpression(input, output.data[0]);
	auto values = output.data[0].Values<string_t>();
	auto entry = values[0];
	if (!entry.IsValid()) {
		throw InvalidInputException("The decompress function returned NULL");
	}
	auto decompressed = entry.GetValue();
	if (decompressed.GetSize() != out_size) {
		throw InvalidInputException("The decompress function returned %llu bytes instead of %llu",
		                            decompressed.GetSize(), out_size);
	}
	memcpy(out, decompressed.GetData(), out_size);
}

BlockCompressionExecutor::BlockCompressionExecutor(ClientContext &context, const ScalarFunction &function,
                                                   optional<int32_t> level_p, bool file_frames) {
	vector<LogicalType> arguments {LogicalType::BLOB};
	if (level_p) {
		arguments.push_back(LogicalType::INTEGER);
		has_level = true;
		level = *level_p;
	}
	expression = BindCodecFunction(context, function, arguments, LogicalType::BLOB);
	auto info = GetCodecInfo(function, CompressAll);
	if (info && info->compress) {
		compress = file_frames && info->compress_frame ? info->compress_frame : info->compress;
		if (!has_level) {
			level = info->default_level;
		}
		return;
	}
	executor = make_uniq<ExpressionExecutor>(context, *expression);
	input.Initialize(context, arguments, 1);
	output.Initialize(context, {LogicalType::BLOB}, 1);
}

BlockCompressionExecutor::~BlockCompressionExecutor() {
}

void BlockCompressionExecutor::Release() {
	string().swap(compressed);
	if (executor) {
		output.Reset();
	}
}

string_t BlockCompressionExecutor::Compress(const_data_ptr_t in, idx_t in_size) {
	if (compress) {
		compressed.clear();
		compress(in, in_size, level, compressed);
		return string_t(compressed.data(), NumericCast<uint32_t>(compressed.size()));
	}
	input.Reset();
	FlatVector::Writer<string_t>(input.data[0], 1)
	    .WriteStringRef(string_t(const_char_ptr_cast(in), UnsafeNumericCast<uint32_t>(in_size)));
	if (has_level) {
		FlatVector::Writer<int32_t>(input.data[1], 1).WriteValue(level);
	}
	input.CheckCardinality(1);
	output.Reset();
	executor->ExecuteExpression(input, output.data[0]);
	auto values = output.data[0].Values<string_t>();
	auto entry = values[0];
	if (!entry.IsValid()) {
		throw InvalidInputException("The compress function returned NULL");
	}
	return entry.GetValue();
}

FileFrameScanExecutor::FileFrameScanExecutor(ClientContext &context, const ScalarFunction &function) {
	const auto arguments = FileCompressionFunction::FramesArguments();
	expression = BindCodecFunction(context, function, arguments, FileCompressionFunction::FramesResultType());
	executor = make_uniq<ExpressionExecutor>(context, *expression);
	input.Initialize(context, arguments, 1);
	output.Initialize(context, {FileCompressionFunction::FramesResultType()}, 1);
}

FileFrameScanExecutor::~FileFrameScanExecutor() {
}

bool FileFrameScanExecutor::Scan(const_data_ptr_t data, idx_t size, vector<FileCompressionFrame> &frames) {
	input.Reset();
	FlatVector::Writer<string_t>(input.data[0], 1)
	    .WriteStringRef(string_t(const_char_ptr_cast(data), UnsafeNumericCast<uint32_t>(size)));
	FlatVector::Writer<bool>(input.data[1], 1).WriteValue(start_stream);
	input.CheckCardinality(1);
	output.Reset();
	executor->ExecuteExpression(input, output.data[0]);
	start_stream = false;
	auto values = output.data[0].Values<VectorStructType<VectorListType<VectorStructType<uint64_t, uint64_t>>, bool>>();
	auto entry = values[0];
	auto frame_list = entry.GetChildValue<0>();
	auto recognized = entry.GetChildValue<1>();
	if (!entry.IsValid() || !recognized.IsValid() || !recognized.GetValue()) {
		return false;
	}
	if (!frame_list.IsValid()) {
		return true;
	}
	for (auto frame_entry : frame_list.GetChildValues()) {
		auto compressed_end = frame_entry.GetChildValue<0>();
		auto decompressed_size = frame_entry.GetChildValue<1>();
		if (!frame_entry.IsValid() || !compressed_end.IsValid()) {
			return false;
		}
		FileCompressionFrame frame;
		frame.compressed_end = compressed_end.GetValue();
		if (decompressed_size.IsValid()) {
			frame.decompressed_size = decompressed_size.GetValue();
		}
		frames.push_back(frame);
	}
	return true;
}

} // namespace duckdb
