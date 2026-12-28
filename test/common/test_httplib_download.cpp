#include "catch.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/exception/http_exception.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/http/http_util.hpp"
#include "httplib.hpp"
#include "test_helpers.hpp"

#include <atomic>
#include <chrono>
#include <stdexcept>
#include <thread>

namespace duckdb {

static void CheckHTTPDownloads(idx_t response_length, bool large_body_only);

TEST_CASE("Built-in HTTP client downloads responses", "[httplib]") {
	CheckHTTPDownloads(256 * 1024 + 1, false);
}

TEST_CASE("Built-in HTTP client downloads 100 MiB responses", "[httplib][.]") {
	CheckHTTPDownloads(100 * 1024 * 1024 + 1, true);
}

static void CheckHTTPDownloads(idx_t response_length, bool large_body_only) {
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

	Connection connection(db);
	REQUIRE_NO_FAIL(connection.Query("CALL enable_logging('HTTP', storage = 'memory')"));

	bool chunked = false;
	bool truncated = false;
	bool retry_truncated = false;
	bool automatic_retries = true;
	bool use_callbacks = false;
	bool stream_content = false;
	bool no_content = false;
	bool not_found = false;
	bool delay_callbacks = false;
	bool delay_body = false;
	optional<double> first_byte_seconds;
	SECTION("Content-Length") {
	}
	SECTION("Chunked") {
		chunked = true;
	}
	if (!large_body_only) {
		SECTION("Truncated Content-Length") {
			response_length = 128;
			truncated = true;
			automatic_retries = GENERATE(false, true);
		}
		SECTION("Truncated Content-Length retries with a complete body") {
			response_length = 128;
			retry_truncated = true;
			use_callbacks = GENERATE(false, true);
			stream_content = use_callbacks;
		}
		SECTION("Completed HTTP error retains its reason in logs") {
			response_length = 128;
			not_found = true;
		}
		SECTION("Successful streaming delivers headers before content") {
			response_length = 128;
			use_callbacks = true;
			stream_content = true;
		}
		SECTION("Duration includes header and body consumer delays but time to first byte excludes them") {
			response_length = 128;
			use_callbacks = true;
			stream_content = true;
			delay_callbacks = true;
		}
		SECTION("Delayed body does not change time to first byte") {
			response_length = 128;
			use_callbacks = true;
			stream_content = true;
			delay_body = true;
		}
		SECTION("Content-only callback receives the body") {
			response_length = 128;
			stream_content = true;
		}
		SECTION("Response-only callback retains the buffered body") {
			response_length = 128;
			use_callbacks = true;
		}
		SECTION("204 delivers headers without a body") {
			response_length = 0;
			use_callbacks = true;
			no_content = true;
		}
		SECTION("Content-only callback, 204 No Content") {
			response_length = 0;
			stream_content = true;
			no_content = true;
		}
	}

	const string block(64 * 1024, 'x');
	std::atomic<idx_t> sends {0};
	duckdb_httplib::Server server;
	server.Get("/", [&](const duckdb_httplib::Request &, duckdb_httplib::Response &response) {
		const auto attempt = ++sends;
		const bool truncate = truncated || (retry_truncated && attempt == 1);
		if (no_content) {
			response.status = 204;
			return;
		}
		if (not_found) {
			response.status = 404;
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
			    response_length, "application/octet-stream",
			    [&, truncate](idx_t offset, idx_t, duckdb_httplib::DataSink &sink) {
				    if (delay_body && offset == 0) {
					    std::this_thread::sleep_for(std::chrono::milliseconds(25));
				    }
				    if (truncate && offset > 0) {
					    return false;
				    }
				    auto length = truncate ? idx_t(16) : MinValue<idx_t>(block.size(), response_length - offset);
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

	const auto url = StringUtil::Format("http://127.0.0.1:%d/", port);
	auto initialized_params = http_util.InitializeParameters(*connection.context, url);
	auto &params = *initialized_params;
	params.retries = retry_truncated || !automatic_retries ? 1 : 0;
	params.retry_wait_ms = 0;
	params.keep_alive = false;
	params.follow_location = false;
	GetRequestInfo request(url, HTTPHeaders(), params, nullptr, nullptr);
	request.automatic_retries = automatic_retries;
	request.error_policy = HTTPErrorPolicy::RETURN_ERRORS;
	const auto expected_status = no_content  ? HTTPStatusCode::NoContent_204
	                             : not_found ? HTTPStatusCode::NotFound_404
	                                         : HTTPStatusCode::OK_200;
	idx_t response_calls = 0;
	idx_t content_calls = 0;
	optional_ptr<const HTTPResponse> delivered_response;
	string content;
	if (use_callbacks) {
		request.response_headers_handler = [&](const HTTPResponse &response) {
			delivered_response = response;
			response_calls++;
			CHECK(response_calls == sends.load());
			if (retry_truncated && response_calls == 2) {
				CHECK(content == string(16, 'x'));
				// The consumer owns any content already delivered by the failed attempt.
				content.clear();
			}
			CHECK(response.status == expected_status);
			CHECK(response.url == url);
			if (!no_content) {
				CHECK(response.GetHeaderValue("Content-Length") == to_string(response_length));
			}
			CHECK(content.empty());
			CHECK(response.body.empty());
			REQUIRE(request.metrics.time_to_first_byte_seconds);
			if (delay_callbacks || delay_body) {
				first_byte_seconds = request.metrics.time_to_first_byte_seconds;
			}
			if (delay_callbacks) {
				std::this_thread::sleep_for(std::chrono::milliseconds(25));
				CHECK(request.metrics.time_to_first_byte_seconds == first_byte_seconds);
			}
			return HTTPResponseAction::CONTINUE;
		};
	}
	if (stream_content) {
		request.response_content_handler = [&](const_data_ptr_t data, idx_t size) {
			content_calls++;
			REQUIRE(request.metrics.time_to_first_byte_seconds);
			if (delay_callbacks || delay_body) {
				REQUIRE(first_byte_seconds);
				CHECK(request.metrics.time_to_first_byte_seconds == first_byte_seconds);
			}
			if (delay_callbacks && content_calls == 1) {
				std::this_thread::sleep_for(std::chrono::milliseconds(25));
				CHECK(request.metrics.time_to_first_byte_seconds == first_byte_seconds);
			}
			CHECK(response_calls == (use_callbacks ? sends.load() : 0));
			content.append(const_char_ptr_cast(data), size);
			return HTTPResponseAction::CONTINUE;
		};
	}
	auto client = http_util.InitializeClient(params, request.proto_host_port);
	REQUIRE(client);
	auto response = http_util.Request(request, client);
	REQUIRE(response);
	CHECK_FALSE(response->stopped_by_callback);
	REQUIRE(request.metrics.start_time);
	REQUIRE(request.metrics.duration_us);
	CHECK(*request.metrics.duration_us >= 0);
	CHECK(request.metrics.response_body_bytes == (truncated ? 16 : response_length));
	REQUIRE(request.metrics.time_to_first_byte_seconds);
	CHECK(*request.metrics.time_to_first_byte_seconds >= 0);
	if (delay_callbacks || delay_body) {
		REQUIRE(first_byte_seconds);
		CHECK(request.metrics.time_to_first_byte_seconds == first_byte_seconds);
	}
	if (delay_callbacks) {
		CHECK(*request.metrics.duration_us >= static_cast<int64_t>(*first_byte_seconds * 1000000) + 50000);
	}
	auto logs = connection.Query("SELECT response.status, response.reason FROM duckdb_logs_parsed('HTTP')");
	REQUIRE_NO_FAIL(*logs);
	if (retry_truncated) {
		CHECK(CHECK_COLUMN(logs, 0, {"OK_200", "OK_200"}));
		CHECK(CHECK_COLUMN(logs, 1, {"UNKNOWN: Failed to read connection", "OK"}));
		CHECK(response->GetDiagnostic() == "OK");
	} else {
		CHECK(CHECK_COLUMN(logs, 0, {no_content ? "NoContent_204" : not_found ? "NotFound_404" : "OK_200"}));
		CHECK(CHECK_COLUMN(logs, 1,
		                   {truncated    ? "UNKNOWN: Failed to read connection"
		                    : no_content ? "No Content"
		                    : not_found  ? "Not Found"
		                                 : "OK"}));
	}
	const idx_t expected_attempts = retry_truncated ? 2 : 1;
	CHECK(sends.load() == expected_attempts);
	CHECK(response_calls == (use_callbacks ? expected_attempts : 0));
	if (use_callbacks) {
		CHECK(delivered_response.get() == response.get());
	}
	if (stream_content) {
		CHECK(response->body.empty());
	}
	if (truncated) {
		CHECK(response->retry_stop_reason ==
		      (automatic_retries ? HTTPRetryStopReason::RETRY_LIMIT : HTTPRetryStopReason::NONE));
		CHECK(response->retry_note.empty());
		CHECK(response->HasRequestError());
		CHECK(response->GetRequestError().GetType() == HTTPRequestErrorType::UNKNOWN);
		CHECK(response->GetDiagnostic() == "UNKNOWN: Failed to read connection");
		ErrorData error(HTTPException(*response, "download failed"));
		CHECK(error.ExtraInfo().at("reason") == response->GetDiagnostic());
		CHECK(response->status == HTTPStatusCode::OK_200);
		CHECK(response->GetHeaderValue("Content-Length") == to_string(response_length));
		CHECK(response->body == string(16, 'x'));
	} else {
		REQUIRE(!response->HasRequestError());
		CHECK(response->status == expected_status);
		const auto &body = stream_content ? content : response->body;
		CHECK(body.size() == response_length);
		CHECK(body.find_first_not_of('x') == string::npos);
		if (no_content) {
			CHECK(response->body.empty());
			CHECK(content_calls == 0);
		}
	}
}

TEST_CASE("Built-in HTTP logging redacts sensitive parts of URLs", "[httplib][logging]") {
	DBConfig config;
	config.options.load_extensions = false;
	config.SetOptionByName("extension_directories", Value::LIST({Value(TestCreatePath("http_url_log_redaction"))}));
	config.SetOptionByName("autoload_known_extensions", false);
	config.SetOptionByName("autoinstall_known_extensions", false);
	DuckDB db(nullptr, &config);
	if (HTTPUtil::Get(*db.instance).GetName() != "Built-In") {
		return;
	}

	duckdb_httplib::Server server;
	server.Get(R"(/.*)",
	           [](const duckdb_httplib::Request &, duckdb_httplib::Response &response) { response.status = 404; });
	const auto port = server.bind_to_any_port("127.0.0.1");
	REQUIRE(port > 0);
	std::thread listener([&]() { server.listen_after_bind(); });
	duckdb_httplib::detail::scope_exit cleanup([&]() {
		server.stop();
		listener.join();
	});
	server.wait_until_ready();

	Connection connection(db);
	REQUIRE_NO_FAIL(connection.Query("CALL enable_logging('HTTP', storage = 'memory')"));
	const auto base_url = StringUtil::Format("http://127.0.0.1:%d/duckdb/duckdb", port);
	const struct {
		string suffix;
		string redacted_suffix;
	} cases[] = {
	    {"", ""},
	    {"?custom_token=dummy-token&email=dummy@example.com", "?redacted"},
	    {"#dummy-token", "#redacted"},
	    {"?token=dummy-token#dummy-fragment", "?redacted"},
	    {"#dummy-fragment?token=dummy-token", "#redacted"},
	    {"@dummy", "@dummy"},
	    {"%3Fdummy%23dummy%40dummy", "%3Fdummy%23dummy%40dummy"},
	    {"?", "?redacted"},
	};
	for (const auto redact : {true, false}) {
		REQUIRE_NO_FAIL(connection.Query(redact ? "SET redact_http_logs=true" : "SET redact_http_logs=false"));
		for (const auto &entry : cases) {
			const auto url = base_url + entry.suffix;
			const auto expected = base_url + (redact ? entry.redacted_suffix : entry.suffix);
			CAPTURE(redact, url);
			REQUIRE_NO_FAIL(connection.Query("CALL truncate_duckdb_logs()"));
			auto install = connection.Query("INSTALL '" + url + "'");
			REQUIRE(install->HasError());
			auto logs = connection.Query("SELECT request.url, response.status FROM duckdb_logs_parsed('HTTP')");
			REQUIRE_NO_FAIL(*logs);
			CHECK(CHECK_COLUMN(logs, 0, {expected}));
			CHECK(CHECK_COLUMN(logs, 1, {"NotFound_404"}));
		}
	}
}

TEST_CASE("HTTP exceptions retain native httplib response metadata", "[httplib]") {
	duckdb_httplib::Response response;
	response.status = 404;
	response.reason = "Custom missing object";
	response.body = "missing object";
	response.headers.emplace("ETag", "missing-etag");
	ErrorData error(HTTPException(response, "download failed"));
	CHECK(error.ExtraInfo().at("status_code") == "404");
	CHECK(error.ExtraInfo().at("reason") == response.reason);
	CHECK(error.ExtraInfo().at("response_body") == response.body);
	CHECK(error.ExtraInfo().at("header_ETag") == "missing-etag");
}

TEST_CASE("Built-in HTTP delivery stops and exceptions do not retry and requests can be reused", "[httplib]") {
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

	bool stop_in_body = false;
	bool throw_in_callback = false;
	SECTION("Header stop") {
	}
	SECTION("Body stop") {
		stop_in_body = true;
	}
	SECTION("Header exception") {
		throw_in_callback = true;
	}
	SECTION("Body exception") {
		stop_in_body = true;
		throw_in_callback = true;
	}

	std::atomic<idx_t> sends {0};
	duckdb_httplib::Server server;
	server.Get("/", [&](const duckdb_httplib::Request &, duckdb_httplib::Response &response) {
		response.status = ++sends == 1 ? 503 : 200;
		response.set_content("response body", "text/plain");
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
	params.retries = 1;
	params.retry_wait_ms = 0;
	params.keep_alive = false;
	const auto url = StringUtil::Format("http://127.0.0.1:%d/", port);
	GetRequestInfo request(url, HTTPHeaders(), params);
	request.error_policy = HTTPErrorPolicy::RETURN_ERRORS;
	auto stop = [&]() -> HTTPResponseAction {
		if (throw_in_callback) {
			throw std::runtime_error("consumer callback failed");
		}
		return HTTPResponseAction::STOP;
	};
	idx_t header_calls = 0;
	idx_t body_calls = 0;
	idx_t body_bytes = 0;
	request.response_headers_handler = [&](const HTTPResponse &response) {
		header_calls++;
		CHECK(response.status == HTTPStatusCode::ServiceUnavailable_503);
		CHECK(response.url == url);
		return stop_in_body ? HTTPResponseAction::CONTINUE : stop();
	};
	request.response_content_handler = [&](const_data_ptr_t, idx_t size) {
		body_calls++;
		body_bytes += size;
		CHECK(header_calls == 1);
		return stop();
	};
	if (throw_in_callback) {
		REQUIRE_THROWS_WITH(http_util.Request(request), Catch::Contains("consumer callback failed"));
	} else {
		auto response = http_util.Request(request);
		CHECK(response->status == HTTPStatusCode::ServiceUnavailable_503);
		CHECK_FALSE(response->Success());
		CHECK(response->stopped_by_callback);
		CHECK_FALSE(response->HasRequestError());
		CHECK(response->retry_stop_reason == HTTPRetryStopReason::NONE);
		CHECK(response->GetHeaderValue("Content-Length") == "13");
	}
	CHECK(sends.load() == 1);
	CHECK(header_calls == 1);
	CHECK(body_calls == (stop_in_body ? 1 : 0));
	REQUIRE(request.metrics.start_time);
	REQUIRE(request.metrics.duration_us);
	CHECK(*request.metrics.duration_us >= 0);
	CHECK(request.metrics.response_body_bytes == body_bytes);
	CHECK((body_bytes > 0) == stop_in_body);
	CHECK(request.metrics.time_to_first_byte_seconds.has_value());

	request.response_headers_handler = nullptr;
	request.response_content_handler = nullptr;
	auto response = http_util.Request(request);
	CHECK(sends.load() == 2);
	CHECK(response->Success());
	CHECK_FALSE(response->stopped_by_callback);
	CHECK(response->body == "response body");
	CHECK(request.metrics.response_body_bytes == 13);
	CHECK(request.metrics.time_to_first_byte_seconds.has_value());
}

TEST_CASE("Built-in HTTP direct requests reset response delivery on reuse", "[httplib]") {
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

	auto action = HTTPResponseAction::STOP;
	bool throw_in_callback = false;
	SECTION("STOP") {
	}
	SECTION("Callback exception") {
		throw_in_callback = true;
	}
	SECTION("BUFFER") {
		action = HTTPResponseAction::BUFFER;
	}
	SECTION("BUFFER_BOUNDED") {
		action = HTTPResponseAction::BUFFER_BOUNDED;
	}

	const string first_body = action == HTTPResponseAction::BUFFER_BOUNDED ? string(65537, 'x') : "first body";
	std::atomic<idx_t> sends {0};
	duckdb_httplib::Server server;
	server.Get("/", [&](const duckdb_httplib::Request &, duckdb_httplib::Response &response) {
		const auto first_send = ++sends == 1;
		response.status = 200;
		response.set_content(first_send ? first_body : "second body", "text/plain");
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
	params.keep_alive = false;
	const auto url = StringUtil::Format("http://127.0.0.1:%d/", port);
	GetRequestInfo request(url, HTTPHeaders(), params);
	auto client = http_util.InitializeClient(params, request.proto_host_port);
	REQUIRE(client);
	request.response_headers_handler = [&](const HTTPResponse &) -> HTTPResponseAction {
		if (throw_in_callback) {
			throw std::runtime_error("consumer callback failed");
		}
		return action;
	};
	if (throw_in_callback) {
		REQUIRE_THROWS_WITH(client->Request(request), Catch::Contains("consumer callback failed"));
	} else {
		auto response = client->Request(request);
		CHECK(response->status == HTTPStatusCode::OK_200);
		CHECK(response->Success());
		CHECK(response->stopped_by_callback == (action == HTTPResponseAction::STOP));
		CHECK(response->body == (action == HTTPResponseAction::STOP ? "" : first_body.substr(0, 65536)));
		CHECK(response->body_truncated == (action == HTTPResponseAction::BUFFER_BOUNDED));
	}
	CHECK(sends.load() == 1);
	REQUIRE(request.metrics.start_time);
	REQUIRE(request.metrics.duration_us);
	CHECK(*request.metrics.duration_us >= 0);
	const bool received_body = !throw_in_callback && action != HTTPResponseAction::STOP;
	CHECK(request.metrics.response_body_bytes == (received_body ? first_body.size() : 0));
	CHECK(request.metrics.time_to_first_byte_seconds.has_value());

	request.response_headers_handler = nullptr;
	string content;
	request.response_content_handler = [&](const_data_ptr_t data, idx_t size) {
		content.append(const_char_ptr_cast(data), size);
		return HTTPResponseAction::CONTINUE;
	};
	auto response = client->Request(request);
	CHECK(sends.load() == 2);
	CHECK(response->Success());
	CHECK_FALSE(response->stopped_by_callback);
	CHECK(content == "second body");
	CHECK(response->body.empty());
	CHECK(request.metrics.response_body_bytes == content.size());
	CHECK(request.metrics.time_to_first_byte_seconds.has_value());
	CHECK(request.metrics.start_time.has_value());
	CHECK(request.metrics.duration_us.has_value());

	server.stop();
	listener.join();
	cleanup.release();
	response = client->Request(request);
	CHECK(response->HasRequestError());
	CHECK(response->status == HTTPStatusCode::INVALID);
	CHECK_FALSE(request.metrics.time_to_first_byte_seconds);
	CHECK_FALSE(request.metrics.response_body_bytes);
	REQUIRE(request.metrics.start_time);
	REQUIRE(request.metrics.duration_us);
	CHECK(*request.metrics.duration_us >= 0);
}

} // namespace duckdb
