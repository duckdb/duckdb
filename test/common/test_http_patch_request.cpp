#include "catch.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/main/http/http_util.hpp"
#include "duckdb/common/error_data.hpp"

namespace duckdb {

namespace {

//! Minimal client that implements the required verbs; PATCH is left to the base-class default.
class StubHTTPClient : public HTTPClient {
public:
	void Initialize(HTTPParams &http_params) override {
	}
	unique_ptr<HTTPResponse> Get(GetRequestInfo &info) override {
		throw NotImplementedException("GET not used in this test");
	}
	unique_ptr<HTTPResponse> Put(PutRequestInfo &info) override {
		throw NotImplementedException("PUT not used in this test");
	}
	unique_ptr<HTTPResponse> Head(HeadRequestInfo &info) override {
		throw NotImplementedException("HEAD not used in this test");
	}
	unique_ptr<HTTPResponse> Delete(DeleteRequestInfo &info) override {
		throw NotImplementedException("DELETE not used in this test");
	}
	unique_ptr<HTTPResponse> Post(PostRequestInfo &info) override {
		throw NotImplementedException("POST not used in this test");
	}
	unique_ptr<HTTPResponse> Options(OptionsRequestInfo &info) override {
		throw NotImplementedException("OPTIONS not used in this test");
	}
};

//! Client that records what the PATCH dispatch delivers.
class PatchRecordingClient : public StubHTTPClient {
public:
	unique_ptr<HTTPResponse> Patch(PatchRequestInfo &info) override {
		patched_url = info.url;
		patched_body = string(const_char_ptr_cast(info.buffer_in), info.buffer_in_len);
		patched_content_type = info.content_type;
		auto response = make_uniq<HTTPResponse>(HTTPStatusCode::OK_200);
		response->url = info.url;
		return response;
	}

	string patched_url;
	string patched_body;
	string patched_content_type;
};

} // namespace

TEST_CASE("RequestType PATCH round-trips through EnumUtil", "[http]") {
	REQUIRE(EnumUtil::ToString(RequestType::PATCH_REQUEST) == "PATCH");
	REQUIRE(EnumUtil::FromString<RequestType>("PATCH") == RequestType::PATCH_REQUEST);
}

TEST_CASE("PATCH is not considered idempotent", "[http]") {
	REQUIRE(!HTTPUtil::IsIdempotent(RequestType::PATCH_REQUEST));
	REQUIRE(!HTTPUtil::IsIdempotent(RequestType::POST_REQUEST));
	REQUIRE(HTTPUtil::IsIdempotent(RequestType::GET_REQUEST));
	REQUIRE(HTTPUtil::IsIdempotent(RequestType::PUT_REQUEST));
	REQUIRE(HTTPUtil::IsIdempotent(RequestType::HEAD_REQUEST));
	REQUIRE(HTTPUtil::IsIdempotent(RequestType::DELETE_REQUEST));
	REQUIRE(HTTPUtil::IsIdempotent(RequestType::OPTIONS_REQUEST));
}

TEST_CASE("PatchRequestInfo carries body and content type through the dispatch", "[http]") {
	HTTPUtil http_util;
	HTTPParams params(http_util);
	const string url = "http://localhost:1234/resource/42";
	const string body = "{\"op\": \"replace\"}";
	const string content_type = "application/json-patch+json";
	PatchRequestInfo request(url, HTTPHeaders(), params, const_data_ptr_cast(body.data()), body.size(), content_type);

	REQUIRE(request.type == RequestType::PATCH_REQUEST);
	REQUIRE(request.request_body_length == body.size());
	REQUIRE(request.proto_host_port == "http://localhost:1234");
	REQUIRE(request.path == "/resource/42");

	PatchRecordingClient client;
	auto response = client.Request(request);
	REQUIRE(response);
	REQUIRE(response->status == HTTPStatusCode::OK_200);
	REQUIRE(client.patched_url == url);
	REQUIRE(client.patched_body == body);
	REQUIRE(client.patched_content_type == content_type);
}

TEST_CASE("Clients without PATCH support throw NotImplemented", "[http]") {
	HTTPUtil http_util;
	HTTPParams params(http_util);
	const string body = "body";
	PatchRequestInfo request("http://localhost/resource", HTTPHeaders(), params, const_data_ptr_cast(body.data()),
	                         body.size(), "text/plain");

	StubHTTPClient client;
	bool thrown = false;
	try {
		client.Request(request);
	} catch (std::exception &ex) {
		ErrorData error(ex);
		REQUIRE(error.Type() == ExceptionType::NOT_IMPLEMENTED);
		REQUIRE_THAT(error.RawMessage(), Catch::Contains("PATCH request not implemented"));
		thrown = true;
	}
	REQUIRE(thrown);
}

} // namespace duckdb
