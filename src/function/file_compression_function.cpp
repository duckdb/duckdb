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
	return LogicalType::STRUCT(std::move(children));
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

optional_ptr<ScalarFunctionCatalogEntry> LookupFunction(ClientContext &context, const string &name) {
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	auto &schema =
	    Catalog::GetSystemCatalog(context).GetSchema(transaction, Identifier(FileCompressionFunction::SCHEMA));
	auto entry = schema.GetEntry(transaction, CatalogType::SCALAR_FUNCTION_ENTRY, Identifier(name));
	if (!entry) {
		return nullptr;
	}
	return &entry->Cast<ScalarFunctionCatalogEntry>();
}

//! The codec whose decompress functions list a file extension the path ends with
string DetectCodec(ClientContext &context, const string &path) {
	auto lower_path = StringUtil::Lower(path);
	if (!StringUtil::StartsWith(lower_path, "\\\\?\\")) {
		lower_path = lower_path.substr(0, lower_path.find('?'));
	}
	static constexpr const char *SUFFIX = "_decompress";
	string result;
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	auto &schema =
	    Catalog::GetSystemCatalog(context).GetSchema(transaction, Identifier(FileCompressionFunction::SCHEMA));
	schema.Scan(transaction, CatalogType::SCALAR_FUNCTION_ENTRY, [&](CatalogEntry &entry) {
		auto name = entry.name.GetIdentifierName();
		if (!result.empty() || entry.type != CatalogType::SCALAR_FUNCTION_ENTRY ||
		    !StringUtil::EndsWith(name, SUFFIX)) {
			return;
		}
		for (auto &function : entry.Cast<ScalarFunctionCatalogEntry>().functions.functions) {
			auto extensions = function->GetProperties().GetProperty(FileCompressionFunction::FILE_EXTENSIONS_PROPERTY);
			if (!extensions || extensions->IsNull()) {
				continue;
			}
			for (auto &extension : ListValue::GetChildren(*extensions)) {
				if (!extension.IsNull() && StringUtil::EndsWith(lower_path, StringUtil::Lower(extension.ToString()))) {
					result = name.substr(0, name.size() - strlen(SUFFIX));
					return;
				}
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

//! The decoder of the stream the rows of a streaming decompress function belong to
struct DecoderLocalState : public FunctionLocalState {
	explicit DecoderLocalState(create_file_decoder_t create_p) : create(create_p), decoder(create()) {
	}
	create_file_decoder_t create;
	unique_ptr<FileDecoder> decoder;
};

struct FrameScannerLocalState : public FunctionLocalState {
	explicit FrameScannerLocalState(create_file_frame_scanner_t create) : scanner(create()) {
	}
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
			output.resize(output.size() * 2);
		}
		decoder->Finish();
		writer.WriteValue(string_t(output.data(), UnsafeNumericCast<uint32_t>(size)));
	}
}

void DecompressStream(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &local_state = ExecuteFunctionState::GetFunctionState(state)->Cast<DecoderLocalState>();
	auto inputs = args.data[0].Values<string_t>();
	auto is_last_values = args.data[1].Values<bool>();
	auto max_output_values = args.data[2].Values<uint64_t>();
	auto writer = FlatVector::Writer<VectorStructType<string_t, uint64_t>>(result, args.size());
	for (auto entry : inputs) {
		auto is_last = is_last_values[entry.GetIndex()];
		auto max_output = max_output_values[entry.GetIndex()];
		if (!entry.IsValid() || !is_last.IsValid() || !max_output.IsValid()) {
			writer.WriteNull();
			continue;
		}
		auto input = entry.GetValue();
		const idx_t capacity = max_output.GetValue();
		writer.WriteValue([&](auto &decompressed_writer, auto &consumed_writer) {
			auto &output = decompressed_writer.WriteEmptyString(capacity);
			const_data_ptr_t in = const_data_ptr_cast(input.GetData());
			const_data_ptr_t in_end = in + input.GetSize();
			auto written =
			    DecodeAvailable(*local_state.decoder, in, in_end, data_ptr_cast(output.GetDataWriteable()), capacity);
			if (is_last.GetValue() && in == in_end && written < capacity) {
				// the decoder is drained: the stream ends here, the next row starts a new one
				local_state.decoder->Finish();
				local_state.decoder = local_state.create();
			}
			output.SetSizeAndFinalize(UnsafeNumericCast<uint32_t>(written), capacity);
			consumed_writer.WriteValue(NumericCast<uint64_t>(in - const_data_ptr_cast(input.GetData())));
		});
	}
}

void ScanFrames(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &local_state = ExecuteFunctionState::GetFunctionState(state)->Cast<FrameScannerLocalState>();
	auto inputs = args.data[0].Values<string_t>();
	auto writer = FlatVector::Writer<VectorStructType<VectorListType<VectorStructType<uint64_t, uint64_t>>, bool>>(
	    result, args.size());
	for (auto entry : inputs) {
		if (!entry.IsValid()) {
			writer.WriteNull();
			continue;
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

	vector<ScalarFunctionSet> result;
	const Identifier decompress_name(FileCompressionFunction::DecompressName(name));
	ScalarFunction decompress_all(decompress_name, {LogicalType::BLOB}, LogicalType::BLOB, DecompressAll);
	decompress_all.GetSignature().GetParameter(0).SetName(Identifier("data"));

	ScalarFunction decompress_stream(decompress_name, {LogicalType::BLOB, LogicalType::BOOLEAN, LogicalType::UBIGINT},
	                                 FileCompressionFunction::StreamResultType(), DecompressStream);
	decompress_stream.GetSignature().GetParameter(0).SetName(Identifier("data"));
	decompress_stream.GetSignature().GetParameter(1).SetName(Identifier("is_last"));
	decompress_stream.GetSignature().GetParameter(2).SetName(Identifier("max_output"));
	decompress_stream.SetInitStateCallback(InitDecoder);
	// the rows are consecutive pieces of a stream
	decompress_stream.SetVolatile();
	decompress_stream.SetRequiresOrderedExecution(true);

	ScalarFunctionSet decompress(decompress_name);
	for (auto function : {decompress_all, decompress_stream}) {
		function.SetFallible();
		function.SetExtraFunctionInfo(info);
		function.GetProperties().SetProperty(FileCompressionFunction::FILE_EXTENSIONS_PROPERTY, extensions);
		decompress.AddFunction(std::move(function));
	}
	result.push_back(std::move(decompress));

	if (create_frame_scanner) {
		const Identifier frames_name(FileCompressionFunction::FramesName(name));
		ScalarFunction frames(frames_name, {LogicalType::BLOB}, FileCompressionFunction::FramesResultType(),
		                      ScanFrames);
		frames.GetSignature().GetParameter(0).SetName(Identifier("data"));
		frames.SetInitStateCallback(InitFrameScanner);
		frames.SetVolatile();
		frames.SetRequiresOrderedExecution(true);
		frames.SetExtraFunctionInfo(info);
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
			compress_set.AddFunction(std::move(function));
		}
		result.push_back(std::move(compress_set));
	}
	return result;
}

bool FileCompressionFunction::Exists(ClientContext &context, const string &codec) {
	return LookupFunction(context, DecompressName(codec)) != nullptr;
}

FileCompressionCodec::FileCompressionCodec(ClientContext &context_p, string name_p,
                                           shared_ptr<const ScalarFunction> decompress_p,
                                           shared_ptr<const ScalarFunction> frames_p)
    : context(context_p), name(std::move(name_p)), decompress(std::move(decompress_p)), frames(std::move(frames_p)) {
	vector<unique_ptr<Expression>> children;
	children.push_back(make_uniq<BoundReferenceExpression>(LogicalType::BLOB, 0));
	children.push_back(make_uniq<BoundReferenceExpression>(LogicalType::BOOLEAN, 1));
	children.push_back(make_uniq<BoundReferenceExpression>(LogicalType::UBIGINT, 2));
	decompress_expression = decompress->Bind(context, std::move(children));
	if (decompress_expression->GetReturnType() != FileCompressionFunction::StreamResultType()) {
		throw InvalidInputException("Compression function \"%s\" must return %s", decompress->GetName(),
		                            FileCompressionFunction::StreamResultType().ToString());
	}
	if (frames) {
		children.clear();
		children.push_back(make_uniq<BoundReferenceExpression>(LogicalType::BLOB, 0));
		frames_expression = frames->Bind(context, std::move(children));
		if (frames_expression->GetReturnType() != FileCompressionFunction::FramesResultType()) {
			throw InvalidInputException("Compression function \"%s\" must return %s", frames->GetName(),
			                            FileCompressionFunction::FramesResultType().ToString());
		}
	}
}

FileCompressionCodec::~FileCompressionCodec() {
}

shared_ptr<FileCompressionCodec>
FileCompressionCodec::Find(ClientContext &context, const FileCompressionType &compression, const string &path) {
	if (compression.IsUncompressed()) {
		return nullptr;
	}
	auto codec = compression.IsAutoDetect() ? DetectCodec(context, path) : compression.ToString();
	if (codec.empty()) {
		return nullptr;
	}
	auto decompress_entry = LookupFunction(context, FileCompressionFunction::DecompressName(codec));
	if (!decompress_entry) {
		return nullptr;
	}
	auto decompress = decompress_entry->functions.GetFunctionByArguments(
	    context, {LogicalType::BLOB, LogicalType::BOOLEAN, LogicalType::UBIGINT});
	shared_ptr<const ScalarFunction> frames;
	auto frames_entry = LookupFunction(context, FileCompressionFunction::FramesName(codec));
	if (frames_entry) {
		frames = frames_entry->functions.GetFunctionByArguments(context, {LogicalType::BLOB});
	}
	return make_shared_ptr<FileCompressionCodec>(context, std::move(codec), std::move(decompress), std::move(frames));
}

FileDecompressionExecutor::FileDecompressionExecutor(const FileCompressionCodec &codec, string path_p)
    : path(std::move(path_p)) {
	executor = make_uniq<ExpressionExecutor>(codec.context, *codec.decompress_expression);
	input.Initialize(codec.context, {LogicalType::BLOB, LogicalType::BOOLEAN, LogicalType::UBIGINT}, 1);
	output.Initialize(codec.context, {FileCompressionFunction::StreamResultType()}, 1);
}

FileDecompressionExecutor::~FileDecompressionExecutor() {
}

idx_t FileDecompressionExecutor::Decode(const_data_ptr_t &in, const_data_ptr_t in_end, data_ptr_t out, idx_t capacity,
                                        bool is_last) {
	complete = false;
	if (capacity == 0) {
		return 0;
	}
	const auto input_size = NumericCast<idx_t>(in_end - in);
	const auto max_output = MinValue<idx_t>(capacity, MAX_OUTPUT_SLICE);
	input.Reset();
	input.SetChildCardinality(1);
	FlatVector::GetDataMutable<string_t>(input.data[0])[0] =
	    string_t(const_char_ptr_cast(in), UnsafeNumericCast<uint32_t>(input_size));
	FlatVector::GetDataMutable<bool>(input.data[1])[0] = is_last;
	FlatVector::GetDataMutable<uint64_t>(input.data[2])[0] = max_output;
	output.Reset();
	try {
		executor->ExecuteExpression(input, output.data[0]);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		if (error.Type() == ExceptionType::IO) {
			throw IOException("%s: %s", error.RawMessage(), path);
		}
		throw;
	}
	auto values = output.data[0].Values<VectorStructType<string_t, uint64_t>>();
	auto entry = values[0];
	auto decompressed = entry.GetChildValue<0>();
	auto consumed = entry.GetChildValue<1>();
	if (!entry.IsValid() || !decompressed.IsValid() || !consumed.IsValid()) {
		throw InvalidInputException("Failed to decompress \"%s\": the decompress function returned NULL", path);
	}
	auto decompressed_data = decompressed.GetValue();
	const auto consumed_size = consumed.GetValue();
	if (consumed_size > input_size || decompressed_data.GetSize() > max_output) {
		throw InvalidInputException("Failed to decompress \"%s\": the decompress function returned more than asked",
		                            path);
	}
	memcpy(out, decompressed_data.GetData(), decompressed_data.GetSize());
	in += consumed_size;
	complete = is_last && consumed_size == input_size && decompressed_data.GetSize() < max_output;
	return decompressed_data.GetSize();
}

FileFrameScanExecutor::FileFrameScanExecutor(const FileCompressionCodec &codec) {
	D_ASSERT(codec.frames_expression);
	executor = make_uniq<ExpressionExecutor>(codec.context, *codec.frames_expression);
	input.Initialize(codec.context, {LogicalType::BLOB}, 1);
	output.Initialize(codec.context, {FileCompressionFunction::FramesResultType()}, 1);
}

FileFrameScanExecutor::~FileFrameScanExecutor() {
}

bool FileFrameScanExecutor::Scan(const_data_ptr_t data, idx_t size, vector<FileCompressionFrame> &frames) {
	input.Reset();
	input.SetChildCardinality(1);
	FlatVector::GetDataMutable<string_t>(input.data[0])[0] =
	    string_t(const_char_ptr_cast(data), UnsafeNumericCast<uint32_t>(size));
	output.Reset();
	executor->ExecuteExpression(input, output.data[0]);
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
