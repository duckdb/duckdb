#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/function/scalar/string_functions.hpp"

namespace duckdb {

namespace {

constexpr uint8_t NON_ASCII_BYTE_MIN = 0x80;

bool IsIdentStart(char ch) {
	return StringUtil::CharacterIsAlpha(ch) || ch == '_' || static_cast<uint8_t>(ch) >= NON_ASCII_BYTE_MIN;
}

bool IsIdentCont(char ch) {
	return IsIdentStart(ch) || StringUtil::CharacterIsDigit(ch) || ch == '$';
}

string ParseQuotedIdent(const char *data, idx_t size, idx_t &pos, const string_t &raw) {
	D_ASSERT(pos < size && data[pos] == '"'); // Caller verified opening quote
	pos++;
	string part;
	while (pos < size) {
		if (data[pos] == '"') {
			if (pos + 1 < size && data[pos + 1] == '"') {
				part.push_back('"');
				pos += 2;
				continue;
			}
			pos++;
			if (part.empty()) {
				throw InvalidInputException("string is not a valid identifier: \"%s\"", raw.GetString());
			}
			return part;
		}
		part.push_back(data[pos]);
		pos++;
	}
	throw InvalidInputException("string is not a valid identifier: \"%s\"", raw.GetString());
}

string ParseUnquotedIdent(const char *data, idx_t size, idx_t &pos) {
	string part;
	while (pos < size && IsIdentCont(data[pos])) {
		part.push_back(StringUtil::CharacterToLower(data[pos]));
		pos++;
	}
	return part;
}

string ParseNextIdentPart(const char *data, idx_t size, idx_t &pos, const string_t &raw) {
	while (pos < size && StringUtil::CharacterIsSpace(data[pos])) {
		pos++;
	}
	if (pos >= size) {
		throw InvalidInputException("string is not a valid identifier: \"%s\"", raw.GetString());
	}
	string part;
	if (data[pos] == '"') {
		part = ParseQuotedIdent(data, size, pos, raw);
	} else if (IsIdentStart(data[pos])) {
		part = ParseUnquotedIdent(data, size, pos);
	} else {
		throw InvalidInputException("string is not a valid identifier: \"%s\"", raw.GetString());
	}
	while (pos < size && StringUtil::CharacterIsSpace(data[pos])) {
		pos++;
	}
	return part;
}

void ParseIdentParts(const string_t &input, bool strict, vector<string> &parts) {
	parts.clear();
	const auto data = input.GetData();
	const auto size = input.GetSize();
	idx_t pos = 0;

	while (true) {
		parts.push_back(ParseNextIdentPart(data, size, pos, input));
		if (pos >= size) {
			break;
		}
		if (data[pos] == '.') {
			pos++;
			continue;
		}
		if (strict) {
			throw InvalidInputException("string is not a valid identifier: \"%s\"", input.GetString());
		}
		break;
	}
}

void WriteIdentParts(VectorWriter<VectorListType<string_t>> &list_writer, const vector<string> &parts) {
	idx_t idx = 0;
	for (auto &elem_writer : list_writer.WriteList(parts.size())) {
		elem_writer.WriteValue(string_t(parts[idx]));
		idx++;
	}
}

void ParseIdentDefaultStrict(DataChunk &args, ExpressionState &state, Vector &result) {
	D_ASSERT(result.GetType().id() == LogicalTypeId::LIST); // Output is LIST(VARCHAR)
	result.SetVectorType(VectorType::FLAT_VECTOR);

	auto input_entries = args.data[0].Values<string_t>();
	auto list_writer = FlatVector::Writer<VectorListType<string_t>>(result, args.size());
	vector<string> parts;
	for (auto entry : input_entries) {
		if (!entry.IsValid()) {
			list_writer.WriteNull();
			continue;
		}
		ParseIdentParts(entry.GetValue(), true, parts);
		WriteIdentParts(list_writer, parts);
	}
}

void ParseIdentWithStrictFlag(DataChunk &args, ExpressionState &state, Vector &result) {
	D_ASSERT(result.GetType().id() == LogicalTypeId::LIST); // Output is LIST(VARCHAR)
	result.SetVectorType(VectorType::FLAT_VECTOR);

	auto input_entries = args.data[0].Values<string_t>();
	auto strict_entries = args.data[1].Values<bool>();
	auto list_writer = FlatVector::Writer<VectorListType<string_t>>(result, args.size());
	vector<string> parts;
	for (idx_t i = 0; i < args.size(); i++) {
		auto input_entry = input_entries[i];
		auto strict_entry = strict_entries[i];
		if (!input_entry.IsValid() || !strict_entry.IsValid()) {
			list_writer.WriteNull();
			continue;
		}
		ParseIdentParts(input_entry.GetValue(), strict_entry.GetValue(), parts);
		WriteIdentParts(list_writer, parts);
	}
}

} // namespace

ScalarFunctionSet ParseIdentFun::GetFunctions() {
	ScalarFunctionSet set("parse_ident");
	ScalarFunction unary("parse_ident", {}, LogicalType::LIST(LogicalType::VARCHAR), ParseIdentDefaultStrict);
	unary.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	unary.SetFallible();
	set.AddFunction(std::move(unary));

	ScalarFunction binary("parse_ident", {}, LogicalType::LIST(LogicalType::VARCHAR), ParseIdentWithStrictFlag);
	binary.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	binary.GetSignature().AddParameter("strict", LogicalType::BOOLEAN);
	binary.SetFallible();
	set.AddFunction(std::move(binary));
	return set;
}

} // namespace duckdb
