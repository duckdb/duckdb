#include "duckdb/function/file_compression_function.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/execution/expression_executor.hpp"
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
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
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

//! The function of a codec that takes the given arguments
shared_ptr<const ScalarFunction> FindCodecFunction(ClientContext &context, const string &codec,
                                                   const vector<LogicalType> &arguments) {
	auto lower_codec = StringUtil::Lower(codec);
	shared_ptr<const ScalarFunction> result;
	ScanCodecFunctions(context, [&](const auto &function) {
		if (!result && TakesArguments(*function, arguments) && GetCodecName(*function) == lower_codec) {
			result = function;
		}
	});
	return result;
}

//! The codec whose streaming decompress function lists a file extension the path ends with
string DetectCodec(ClientContext &context, const string &path) {
	auto lower_path = StringUtil::Lower(path);
	if (!StringUtil::StartsWith(lower_path, "\\\\?\\")) {
		lower_path = lower_path.substr(0, lower_path.find('?'));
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

//! The C++ implementation of a codec, shared by its functions
struct FileCompressionFunctionInfo : public ScalarFunctionInfo {
	create_file_decoder_t create_decoder = nullptr;
	create_file_frame_scanner_t create_frame_scanner = nullptr;
	file_compress_t compress = nullptr;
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

} // namespace

FileDecoder::~FileDecoder() {
}

FileFrameScanner::~FileFrameScanner() {
}

vector<ScalarFunctionSet> FileCompressionCodecFunctions::CreateFunctions() const {
	D_ASSERT(!name.empty() && create_decoder);
	auto info = make_shared_ptr<FileCompressionFunctionInfo>();
	info->create_decoder = create_decoder;
	info->create_frame_scanner = create_frame_scanner;
	info->compress = compress;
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

	ScalarFunctionSet decompress(decompress_name);
	for (auto function : {decompress_all, decompress_stream}) {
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
		ScalarFunction compress_default(compress_name, {LogicalType::BLOB}, LogicalType::BLOB, CompressAll);
		compress_default.GetSignature().GetParameter(0).SetName(Identifier("data"));
		ScalarFunction compress_level(compress_name, {LogicalType::BLOB, LogicalType::INTEGER}, LogicalType::BLOB,
		                              CompressAll);
		compress_level.GetSignature().GetParameter(0).SetName(Identifier("data"));
		compress_level.GetSignature().GetParameter(1).SetName(Identifier("level"));
		for (auto function : {compress_default, compress_level}) {
			function.SetFallible();
			function.SetExtraFunctionInfo(info);
			function.GetProperties().SetProperty(FileCompressionFunction::CODEC_PROPERTY, codec_name);
			compress_set.AddFunction(std::move(function));
		}
		result.push_back(std::move(compress_set));
	}
	return result;
}

bool FileCompressionFunction::Exists(ClientContext &context, const string &codec) {
	return GetStreamDecompress(context, codec) != nullptr;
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
