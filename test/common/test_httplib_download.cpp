#include "catch.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/http/http_util.hpp"
#include "httplib.hpp"

#include <thread>

namespace duckdb {

TEST_CASE("Built-in HTTP client downloads responses", "[httplib]") {
	DBConfig config;
	config.options.load_extensions = false;
	DuckDB db(nullptr, &config);
	bool linked = false;
	for (auto &entry : db.instance->config.linked_extensions) {
		linked = linked || entry.name == "httplib";
	}
	if (!linked) {
		return;
	}
	auto &http_util = HTTPUtil::Get(*db.instance);
	REQUIRE(http_util.GetName() == "Built-In");

	idx_t response_length = 100 * 1024 * 1024 + 1;
	bool chunked = false;
	bool truncated = false;
	bool content_only = false;
	auto expected_status = HTTPStatusCode::OK_200;
	SECTION("Content-Length") {
	}
	SECTION("Chunked") {
		chunked = true;
	}
	SECTION("Truncated Content-Length") {
		response_length = 128;
		truncated = true;
	}
	SECTION("Content-only callback, 200 OK") {
		response_length = 128;
		content_only = true;
	}
	SECTION("Content-only callback, 204 No Content") {
		response_length = 0;
		content_only = true;
		expected_status = HTTPStatusCode::NoContent_204;
	}

	const string block(64 * 1024, 'x');
	duckdb_httplib::Server server;
	server.Get("/", [&](const duckdb_httplib::Request &, duckdb_httplib::Response &response) {
		if (expected_status == HTTPStatusCode::NoContent_204) {
			response.status = static_cast<int32_t>(expected_status);
			return;
		}
		if (chunked) {
			response.set_chunked_content_provider(
			    "application/octet-stream", [&](idx_t offset, duckdb_httplib::DataSink &sink) {
				    auto length = MinValue<idx_t>(block.size(), response_length - offset);
				    if (!sink.write(block.data(), length)) {
					    return false;
				    }
				    if (offset + length == response_length) {
					    sink.done();
				    }
				    return true;
			    });
		} else {
			response.set_content_provider(
			    response_length, "application/octet-stream", [&](idx_t offset, idx_t, duckdb_httplib::DataSink &sink) {
				    if (truncated && offset > 0) {
					    return false;
				    }
				    auto length = truncated ? idx_t(16) : MinValue<idx_t>(block.size(), response_length - offset);
				    return sink.write(block.data(), length);
			    });
		}
	});
	auto port = server.bind_to_any_port("127.0.0.1");
	REQUIRE(port > 0);
	std::thread listener([&]() { server.listen_after_bind(); });
	duckdb_httplib::detail::scope_exit cleanup([&]() {
		server.stop();
		listener.join();
	});
	server.wait_until_ready();

	HTTPParams params(http_util);
	params.retries = 0;
	params.keep_alive = false;
	params.follow_location = false;
	const auto url = StringUtil::Format("http://127.0.0.1:%d/", port);
	string content;
	idx_t content_calls = 0;
	GetRequestInfo request(url, HTTPHeaders(), params, nullptr, nullptr);
	if (content_only) {
		request.content_handler = [&](const_data_ptr_t data, idx_t length) {
			content_calls++;
			content.append(reinterpret_cast<const char *>(data), length);
			return true;
		};
	}
	auto client = http_util.InitializeClient(params, request.proto_host_port);
	REQUIRE(client);
	auto response = client->Get(request);
	REQUIRE(response);
	if (truncated) {
		CHECK(response->HasRequestError());
		CHECK(response->GetRequestError().GetType() == HTTPRequestErrorType::UNKNOWN);
		CHECK(response->GetRequestError().GetMessage() == "Failed to read connection");
	} else {
		REQUIRE(!response->HasRequestError());
		CHECK(response->status == expected_status);
		const auto &body = content_only ? content : response->body;
		CHECK(body.size() == response_length);
		CHECK(body.find_first_not_of('x') == string::npos);
		if (expected_status == HTTPStatusCode::NoContent_204) {
			CHECK(response->body.empty());
			CHECK(content_calls == 0);
		}
	}
}

} // namespace duckdb
