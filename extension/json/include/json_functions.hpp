//===----------------------------------------------------------------------===//
//                         DuckDB
//
// json_functions.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/scalar_function_input.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/setting_info.hpp"
#include "json_common.hpp"
#include "yyjson_memory.hpp"

namespace duckdb {

class TableRef;
class Expression;
class ClientContext;
class Context;
struct ReplacementScanData;
class CastFunctionSet;
struct CastParameters;
struct CastLocalStateParameters;
struct JSONScanInfo;
class BuiltinFunctions;

// Scalar function stuff
struct JSONReadFunctionData : public FunctionData {
public:
	JSONReadFunctionData(bool constant, string path_p, idx_t len, JSONCommon::JSONPathType path_type);
	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other_p) const override;
	static JSONCommon::JSONPathType CheckPath(Context &context, const Value &path_val, string &path, idx_t &len);
	static void ResolveTypes(ResolveScalarFunctionTypesInput &input);
	static unique_ptr<FunctionData> Bind(BindScalarFunctionInput &input);

public:
	const bool constant;
	const string path;
	const JSONCommon::JSONPathType path_type;
	const char *ptr;
	const idx_t len;
	//! Path elements parsed once at bind time (constant regular '$' paths only)
	vector<JSONPathElement> elements;
	bool use_elements = false;
};

struct JSONReadManyFunctionData : public FunctionData {
public:
	JSONReadManyFunctionData(vector<string> paths_p, vector<idx_t> lens_p);
	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other_p) const override;
	static unique_ptr<FunctionData> Bind(BindScalarFunctionInput &input);

public:
	const vector<string> paths;
	vector<const char *> ptrs;
	const vector<idx_t> lens;
	//! Per-path elements parsed once at bind time (regular '$' paths only)
	vector<vector<JSONPathElement>> elements;
	vector<bool> use_elements;
};

struct JSONFunctionLocalState : public FunctionLocalState {
public:
	explicit JSONFunctionLocalState(Allocator &allocator);
	explicit JSONFunctionLocalState(Context &context);
	static unique_ptr<FunctionLocalState> Init(ExpressionState &state, const BoundFunctionExpression &expr,
	                                           optional_ptr<const FunctionData> bind_data);
	static unique_ptr<FunctionLocalState> InitCastLocalState(CastLocalStateParameters &parameters);
	static JSONFunctionLocalState &ResetAndGet(ExpressionState &state);

public:
	//! Holds what outlives a row, such as results. It is reset once per vector, and kept alive by the result vector
	shared_ptr<JSONAllocator> json_allocator;
	//! Holds the documents parsed through a JSONTransientParser, which are used only within their row
	JSONAllocator document_allocator;
};

//! Parses documents that are used only within their row, such as to validate them or to extract a value from them.
//! Frees the documents of earlier rows once their text adds up to RESET_SIZE, so it never holds a vector of large
//! documents at once. Results must not point into the documents. Copy them, or write them with another allocator
class JSONTransientParser {
public:
	static constexpr idx_t RESET_SIZE = 65536;

	//! Frees all documents parsed with the allocator before
	explicit JSONTransientParser(JSONAllocator &allocator_p) : allocator(allocator_p) {
		allocator.Reset();
	}

	//! Starts the next row. The documents of earlier rows may no longer be used. Without it, nothing is freed
	void NextRow() {
		if (DUCKDB_UNLIKELY(parsed_size > RESET_SIZE)) {
			allocator.Reset();
			parsed_size = 0;
			mutable_document = nullptr;
		}
	}

	//! A mutable document for building values within the current row. It is shared by the rows until the documents
	//! are freed, so values built for earlier rows may still be in it, but must not be used
	yyjson_mut_doc *GetMutableDocument() {
		if (!mutable_document) {
			mutable_document = JSONCommon::CreateDocument(allocator.GetYYAlc());
		}
		return mutable_document;
	}

	//! Parses a document of the current row, or returns nullptr if the input is not valid JSON
	yyjson_doc *Parse(const string_t &input, yyjson_read_err *error = nullptr) {
		parsed_size += input.GetSize();
		return JSONCommon::ReadDocumentUnsafe(input, JSONCommon::READ_FLAG, allocator.GetYYAlc(), error);
	}

	//! Parses a document of the current row, or throws if the input is not valid JSON
	yyjson_doc *ParseOrThrow(const string_t &input) {
		parsed_size += input.GetSize();
		return JSONCommon::ReadDocument(input, JSONCommon::READ_FLAG, allocator.GetYYAlc());
	}

	//! The allocator for documents built within the current row, such as a patched copy of a parsed document
	yyjson_alc *GetYYAlc() {
		return allocator.GetYYAlc();
	}

	//! Counts input that a document of the current row is built from without parsing it, such as a geometry
	void CountInput(idx_t size) {
		parsed_size += size;
	}

private:
	JSONAllocator &allocator;
	//! The text size of the documents parsed since the last reset
	idx_t parsed_size = 0;
	//! The document of GetMutableDocument, until the documents are freed
	yyjson_mut_doc *mutable_document = nullptr;
};

class JSONFunctions {
public:
	static vector<ScalarFunctionSet> GetScalarFunctions();
	static vector<PragmaFunctionSet> GetPragmaFunctions();
	static vector<TableFunctionSet> GetTableFunctions();
	static unique_ptr<TableRef> ReadJSONReplacement(ClientContext &context, ReplacementScanInput &input,
	                                                optional_ptr<ReplacementScanData> data);
	static TableFunction GetJSONTableFunction(Identifier name, shared_ptr<JSONScanInfo> function_info);
	static CopyFunction GetJSONCopyFunction();
	static ScalarFunction GetJSONCopyToJSONFunction();
	static ScalarFunction GetJSONCopyToGeoJSONFunction();
	static CopyFunction GetGeoJSONCopyFunction();
	static unique_ptr<Expression> CreateJSONCopyToJSONExpression(ClientContext &context, unique_ptr<Expression> payload,
	                                                             unique_ptr<Expression> date_format,
	                                                             unique_ptr<Expression> timestamp_format);
	//! Validation callback for the json_geometry_format setting, so an invalid value is rejected by SET rather
	//! than by every subsequent conversion
	static void ValidateGeometryFormat(ClientContext &context, SetScope scope, Value &parameter);
	static void RegisterSimpleCastFunctions(ExtensionLoader &loader);
	static void RegisterJSONCreateCastFunctions(ExtensionLoader &loader);
	static void RegisterJSONTransformCastFunctions(ExtensionLoader &loader);

private:
	// Scalar functions
	static ScalarFunctionSet GetExtractFunction();
	static ScalarFunctionSet GetExtractStringFunction();
	static ScalarFunctionSet GetSubscriptFunction();

	static ScalarFunctionSet GetArrayFunction();
	static ScalarFunctionSet GetObjectFunction();
	static ScalarFunctionSet GetToJSONFunction();
	static ScalarFunctionSet GetArrayToJSONFunction();
	static ScalarFunctionSet GetRowToJSONFunction();
	static ScalarFunctionSet GetMergePatchFunction();
	static ScalarFunctionSet GetMergePatchDiffFunction();
	static ScalarFunctionSet GetDeepMergeFunction();

	static ScalarFunctionSet GetStructureFunction();
	static ScalarFunctionSet GetTransformFunction();
	static ScalarFunctionSet GetTransformStrictFunction();

	static ScalarFunctionSet GetAsGeoJSONFunction();
	static ScalarFunctionSet GetGeomFromGeoJSONFunction();

	static ScalarFunctionSet GetArrayLengthFunction();
	static ScalarFunctionSet GetContainsFunction();
	static ScalarFunctionSet GetExistsFunction();
	static ScalarFunctionSet GetKeysFunction();
	static ScalarFunctionSet GetTypeFunction();
	static ScalarFunctionSet GetValidFunction();
	static ScalarFunctionSet GetValueFunction();
	static ScalarFunctionSet GetSerializeSqlFunction();
	static ScalarFunctionSet GetDeserializeSqlFunction();
	static ScalarFunctionSet GetSerializePlanFunction();

	static ScalarFunctionSet GetPrettyPrintFunction();
	static ScalarFunctionSet GetNormalizeFunction();
	static ScalarFunctionSet GetStripNullsFunction();
	static ScalarFunctionSet GetInsertFunction();
	static ScalarFunctionSet GetRemoveFunction();
	static ScalarFunctionSet GetReplaceFunction();
	static ScalarFunctionSet GetSetFunction();

	static PragmaFunctionSet GetExecuteJsonSerializedSqlPragmaFunction();

	template <class FUNCTION_INFO>
	static void AddAliases(const vector<string> &names, FUNCTION_INFO fun, vector<FUNCTION_INFO> &functions) {
		for (auto &name : names) {
			fun.name = Identifier(name);
			functions.push_back(fun);
		}
	}

private:
	// Table functions
	static TableFunctionSet GetReadJSONObjectsFunction();
	static TableFunctionSet GetReadNDJSONObjectsFunction();
	static TableFunctionSet GetReadJSONObjectsAutoFunction();

	static TableFunctionSet GetReadJSONFunction();
	static TableFunctionSet GetReadNDJSONFunction();
	static TableFunctionSet GetReadJSONAutoFunction();
	static TableFunctionSet GetReadNDJSONAutoFunction();
	static TableFunction GetReadSingleJSONFileTableFunction(shared_ptr<JSONScanInfo> function_info);
	static TableFunctionSet GetReadSingleJSONFileFunction();

	static TableFunctionSet GetJSONEachFunction();
	static TableFunctionSet GetJSONTreeFunction();

	static TableFunctionSet GetExecuteJsonSerializedSqlFunction();
};

} // namespace duckdb
