#include "catch.hpp"
#include "duckdb/common/file_system.hpp"

#include "test_config.hpp"
#include "test_exception_matcher.hpp"
#include "test_helpers.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/common/file_lookup_info.hpp"
#include "duckdb/common/exception/http_exception.hpp"
#include "duckdb/main/http/http_transport_manager.hpp"
#include "duckdb/main/http/http_transport_manager_state.hpp"
#include "duckdb/main/extension/linked_extension_registry.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/main/database_file_system.hpp"
#include "duckdb/main/extension_helper.hpp"

#include <atomic>
#include <chrono>
#include <exception>
#include <future>
#include <stdexcept>
#include <thread>

namespace duckdb {

TEST_CASE("PUT requests retain their content type", "[http_transport_manager]") {
	HTTPUtil http;
	HTTPParams params(http);
	string content_type = "application/json";
	PutRequestInfo request("http://localhost/upload", HTTPHeaders(), params, nullptr, 0, content_type);
	content_type = "text/plain";
	CHECK(request.content_type == "application/json");
}

TEST_CASE("HTTP logs keep the first field line per header name", "[http_transport_manager]") {
	DuckDB db(nullptr);
	Connection connection(db);
	REQUIRE_NO_FAIL(connection.Query("CALL enable_logging('HTTP', storage = 'memory')"));

	HTTPUtil http;
	const string url = "http://mock.test/log_headers";
	auto params = http.InitializeParameters(*connection.context, url);
	GetRequestInfo request(url, HTTPHeaders(), *params, nullptr, nullptr);
	request.headers.Append("AcCePt", "text/plain");
	request.headers.Append("accept", "text/csv");
	HTTPResponse response(HTTPStatusCode::OK_200);
	response.headers.Append("Cache-Control", "private");
	response.headers.Append("Cache-Control", "no-store");
	response.headers.Append("Set-Cookie", "first");
	response.headers.Append("set-cookie", "second");
	http.LogRequest(request, &response);

	auto result = connection.Query("SELECT request.headers = MAP {'AcCePt': 'text/plain'}, "
	                               "cardinality(response.headers), response.headers['Cache-Control'], "
	                               "response.headers['Set-Cookie'] FROM duckdb_logs_parsed('HTTP')");
	REQUIRE_NO_FAIL(*result);
	CHECK(CHECK_COLUMN(result, 0, {true}));
	CHECK(CHECK_COLUMN(result, 1, {2}));
	CHECK(CHECK_COLUMN(result, 2, {"private"}));
	CHECK(CHECK_COLUMN(result, 3, {"redacted"}));
}

TEST_CASE("HTTP logs distinguish unknown timing from zero", "[http_transport_manager]") {
	DuckDB db(nullptr);
	Connection connection(db);
	REQUIRE_NO_FAIL(connection.Query("CALL enable_logging('HTTP', storage = 'memory')"));
	HTTPUtil http;
	const string url = "http://mock.test/log_metrics";
	auto params = http.InitializeParameters(*connection.context, url);
	GetRequestInfo request(url, HTTPHeaders(), *params);
	http.LogRequest(request, nullptr);
	request.metrics.start_time = timestamp_t(0);
	request.metrics.duration_us = 0;
	http.LogRequest(request, nullptr);
	request.metrics.start_time.reset();
	request.metrics.duration_us = 1999;
	http.LogRequest(request, nullptr);
	auto result = connection.Query("SELECT request.start_time IS NULL, request.duration_ms, request.duration_us, "
	                               "request.request_body_length IS NULL FROM duckdb_logs_parsed('HTTP')");
	REQUIRE_NO_FAIL(*result);
	CHECK(CHECK_COLUMN(result, 0, {true, false, true}));
	CHECK(CHECK_COLUMN(result, 1, {Value(), Value::BIGINT(0), Value::BIGINT(1)}));
	CHECK(CHECK_COLUMN(result, 2, {Value(), Value::BIGINT(0), Value::BIGINT(1999)}));
	CHECK(CHECK_COLUMN(result, 3, {true, true, true}));
}

enum class MockResponseMode : uint8_t {
	SUCCESS,
	NULL_RESPONSE,
	REQUEST_ERROR,
	HTTP_ERROR,
	RETRYABLE_HTTP_ERROR,
	NOT_MODIFIED,
	THROW,
	CLIENT_THROW
};

//! A context to initialize the parameters of the mock providers with
static Context &HTTPTestContext() {
	static DuckDB db(nullptr);
	return db.instance->GetContext();
}

struct HTTPTransportManagerTestHelper {
	//! Creates a session on a manager that does not belong to a database
	static HTTPTransportManager::Session CreateSession(HTTPTransportManager &manager) {
		auto reservation = manager.ReserveSession();
		return manager.FinishSession(reservation,
		                             reservation.state->http_util->InitializeParameters(HTTPTestContext(), nullptr));
	}

	static unique_ptr<HTTPTransportManager> Create(const shared_ptr<HTTPUtil> &provider, idx_t capacity) {
		auto result = HTTPTransportManager::Create(provider);
		HTTPClientPool clients(capacity);
		annotated_lock_guard<annotated_mutex> guard(result->lock);
		result->clients = std::move(clients);
		result->initialized = true;
		return result;
	}

	static idx_t CalculateCapacity(idx_t concurrency, optional_idx file_descriptor_limit) {
		return HTTPTransportManager::CalculateCapacity(concurrency, file_descriptor_limit);
	}

	static bool AdvanceConnectionEpoch(uint64_t &connection_epoch, bool &reuse_poisoned) {
		return HTTPTransportManager::AdvanceConnectionEpoch(connection_epoch, reuse_poisoned);
	}

	static idx_t OccupiedSlots(HTTPTransportManager &manager) {
		annotated_lock_guard<annotated_mutex> guard(manager.lock);
		return manager.clients.ReservedClients();
	}

	static idx_t IdleClients(HTTPTransportManager &manager) {
		annotated_lock_guard<annotated_mutex> guard(manager.lock);
		return manager.clients.IdleClients();
	}

	static idx_t IdleKeys(HTTPTransportManager &manager) {
		annotated_lock_guard<annotated_mutex> guard(manager.lock);
		return manager.clients.BucketCount();
	}

	static idx_t AdmissionWaiters(HTTPTransportManager &manager) {
		annotated_lock_guard<annotated_mutex> guard(manager.lock);
		return manager.clients.AdmissionWaiters();
	}

	static void Close(HTTPTransportManager &manager) {
		manager.Close();
	}

	static void SetHTTPUtil(HTTPTransportManager &manager, const shared_ptr<HTTPUtil> &provider) {
		manager.SetHTTPUtil(provider);
	}

	static HTTPUtil &GetHTTPUtil(HTTPTransportManager &manager) {
		return manager.GetHTTPUtil();
	}
};

struct MockTransportState {
	std::atomic<idx_t> created {0};
	std::atomic<idx_t> destroyed {0};
	std::atomic<idx_t> live {0};
	std::atomic<idx_t> high_water {0};
	std::atomic<idx_t> initialized {0};
	std::atomic<idx_t> compatibility_checks {0};
	std::atomic<idx_t> cleaned {0};
	std::atomic<idx_t> last_initialized_client {0};
	std::atomic<idx_t> creation_failures {0};
	std::atomic<idx_t> response_attempt {0};
	std::atomic<idx_t> bypass_initializations {0};
	MockResponseMode response_mode = MockResponseMode::SUCCESS;
	vector<MockResponseMode> response_sequence;
	string response_body;
	string observed_if_none_match;
	vector<string> initialized_paths;
	vector<bool> initialized_with_context;
	idx_t retries = 0;
	uint64_t retry_wait_ms = HTTPParams::DEFAULT_RETRY_WAIT_MS;
	bool can_reuse = true;
	bool return_null = false;
	bool return_null_after_first = false;
	bool throw_on_create = false;
	bool throw_on_initialize = false;
	bool throw_on_can_reuse = false;
	bool throw_on_cleanup = false;
	std::function<void()> callback;
	std::function<void()> create_callback;
	std::function<void()> initialize_callback;
	std::function<void()> reuse_callback;
	std::function<void()> cleanup_callback;
	std::function<void()> request_callback;
	std::function<unique_ptr<HTTPResponse>(GetRequestInfo &)> get_callback;
	std::function<void()> destroy_callback;
	mutex request_lock;
	condition_variable request_cv;
	std::atomic<idx_t> requests_started {0};
	idx_t requests_allowed = NumericLimits<idx_t>::Maximum();
	vector<idx_t> request_client_ids;
	vector<string> request_urls;
};

static void UpdateHighWater(MockTransportState &state, idx_t live) {
	auto high_water = state.high_water.load();
	while (live > high_water && !state.high_water.compare_exchange_weak(high_water, live)) {
	}
}

class MockHTTPClient : public HTTPClient {
public:
	MockHTTPClient(const shared_ptr<MockTransportState> &state_p, const string &origin)
	    : HTTPClient(origin), state(state_p), client_id(++state->created) {
		auto live = ++state->live;
		UpdateHighWater(*state, live);
	}

	~MockHTTPClient() override {
		if (state->callback) {
			state->callback();
		}
		if (state->destroy_callback) {
			state->destroy_callback();
		}
		state->destroyed++;
		state->live--;
	}

	void Initialize(HTTPParams &) override {
		if (state->callback) {
			state->callback();
		}
		if (state->initialize_callback) {
			state->initialize_callback();
		}
		state->initialized++;
		state->last_initialized_client = client_id;
		if (state->throw_on_initialize) {
			throw IOException("mock initialize failure");
		}
	}

	bool CanReuse(const HTTPParams &) const override {
		if (state->callback) {
			state->callback();
		}
		if (state->reuse_callback) {
			state->reuse_callback();
		}
		state->compatibility_checks++;
		if (state->throw_on_can_reuse) {
			throw IOException("mock compatibility failure");
		}
		return state->can_reuse;
	}

	void Cleanup() override {
		if (state->callback) {
			state->callback();
		}
		if (state->cleanup_callback) {
			state->cleanup_callback();
		}
		state->cleaned++;
		if (state->throw_on_cleanup) {
			throw IOException("mock cleanup failure");
		}
	}

	unique_ptr<HTTPResponse> Get(GetRequestInfo &info) override {
		if (state->callback) {
			state->callback();
		}
		if (state->request_callback) {
			state->request_callback();
		}
		if (info.headers.HasHeader("If-None-Match")) {
			state->observed_if_none_match = info.headers.GetHeaderValue("If-None-Match");
		}
		{
			unique_lock<mutex> guard(state->request_lock);
			auto request_index = state->requests_started++;
			state->request_client_ids.push_back(client_id);
			state->request_urls.push_back(info.url);
			state->request_cv.notify_all();
			state->request_cv.wait(guard, [&]() { return request_index < state->requests_allowed; });
		}
		auto attempt = state->response_attempt++;
		if (state->get_callback) {
			return state->get_callback(info);
		}
		auto mode = state->response_sequence.empty()
		                ? state->response_mode
		                : state->response_sequence[MinValue<idx_t>(attempt, state->response_sequence.size() - 1)];
		switch (mode) {
		case MockResponseMode::SUCCESS: {
			auto response = make_uniq<HTTPResponse>(HTTPStatusCode::OK_200);
			response->body = state->response_body;
			response->headers.InsertIfAbsent("ETag", "mock-etag");
			return response;
		}
		case MockResponseMode::REQUEST_ERROR: {
			auto response = make_uniq<HTTPResponse>(HTTPStatusCode::INVALID);
			response->request_error = {HTTPRequestErrorType::UNKNOWN, "mock request error"};
			return response;
		}
		case MockResponseMode::HTTP_ERROR: {
			auto response = make_uniq<HTTPResponse>(HTTPStatusCode::NotFound_404);
			response->headers.InsertIfAbsent("ETag", "mock-etag");
			return response;
		}
		case MockResponseMode::RETRYABLE_HTTP_ERROR:
			return make_uniq<HTTPResponse>(HTTPStatusCode::InternalServerError_500);
		case MockResponseMode::NOT_MODIFIED:
			return make_uniq<HTTPResponse>(HTTPStatusCode::NotModified_304);
		case MockResponseMode::CLIENT_THROW:
			throw IOException("mock client request failure");
		case MockResponseMode::NULL_RESPONSE:
		case MockResponseMode::THROW:
			return nullptr;
		}
		return nullptr;
	}
	unique_ptr<HTTPResponse> Put(PutRequestInfo &) override {
		return nullptr;
	}
	unique_ptr<HTTPResponse> Head(HeadRequestInfo &) override {
		return nullptr;
	}
	unique_ptr<HTTPResponse> Delete(DeleteRequestInfo &) override {
		return nullptr;
	}
	unique_ptr<HTTPResponse> Post(PostRequestInfo &) override {
		return nullptr;
	}
	unique_ptr<HTTPResponse> Options(OptionsRequestInfo &) override {
		return nullptr;
	}

private:
	shared_ptr<MockTransportState> state;
	idx_t client_id;
};

class MockHTTPParams : public HTTPParams {
public:
	explicit MockHTTPParams(HTTPUtil &http_util) : HTTPParams(http_util) {
	}

public:
	void SetReuseDomain(idx_t reuse_domain) {
		SetTransportReuseDomain(reuse_domain);
	}
};

class MockHTTPUtil : public HTTPUtil {
public:
	MockHTTPUtil(HTTPTransportReusePolicy policy_p, string name_p = "mock")
	    : policy(policy_p), name(std::move(name_p)), state(make_shared_ptr<MockTransportState>()) {
	}

	string GetName() const override {
		return name;
	}

	HTTPTransportReusePolicy GetTransportReusePolicy() const override {
		return policy;
	}

	unique_ptr<HTTPParams> InitializeParameters(Context &context, optional_ptr<FileLookupInfo> info) override {
		if (state->callback) {
			state->callback();
		}
		state->initialized_paths.push_back(info ? info->file.path : string());
		state->initialized_with_context.push_back(context.IsClient());
		auto result = make_uniq<MockHTTPParams>(*this);
		result->Initialize(context);
		result->retries = state->retries;
		result->retry_wait_ms = state->retry_wait_ms;
		return unique_ptr<HTTPParams>(std::move(result));
	}

	unique_ptr<HTTPClient> InitializeClientExtended(HTTPParams &, const string &origin,
	                                                const HTTPClientInitializationOptions &options) override {
		if (state->callback) {
			state->callback();
		}
		if (state->create_callback) {
			state->create_callback();
		}
		if (options.cache_policy == HTTPClientCachePolicy::BYPASS_CACHE) {
			state->bypass_initializations++;
		}
		if (state->throw_on_create) {
			throw IOException("mock create failure");
		}
		auto failures = state->creation_failures.load();
		while (failures > 0 && !state->creation_failures.compare_exchange_weak(failures, failures - 1)) {
		}
		if (failures > 0) {
			throw IOException("mock one-shot create failure");
		}
		if (state->return_null || (state->return_null_after_first && state->created > 0)) {
			return nullptr;
		}
		return make_uniq<MockHTTPClient>(state, origin);
	}

	unique_ptr<HTTPResponse> SendRequest(BaseRequest &request, unique_ptr<HTTPClient> &client) override {
		if (policy == HTTPTransportReusePolicy::CLIENT_FREE) {
			state->response_attempt++;
			return make_uniq<HTTPResponse>(state->response_mode == MockResponseMode::RETRYABLE_HTTP_ERROR
			                                   ? HTTPStatusCode::InternalServerError_500
			                                   : HTTPStatusCode::OK_200);
		}
		if (state->response_mode == MockResponseMode::NULL_RESPONSE) {
			return nullptr;
		}
		if (state->response_mode == MockResponseMode::THROW) {
			throw IOException("mock send failure");
		}
		if (policy == HTTPTransportReusePolicy::EPHEMERAL && !client) {
			return make_uniq<HTTPResponse>(HTTPStatusCode::OK_200);
		}
		return HTTPUtil::SendRequest(request, client);
	}

	HTTPTransportReusePolicy policy;
	string name;
	shared_ptr<MockTransportState> state;
};

TEST_CASE("HTTP dispatch metrics are reset and recorded without logging", "[http_transport_manager]") {
	DuckDB db(nullptr);
	Connection connection(db);
	REQUIRE_NO_FAIL(connection.Query("SET logging_sink = 'memory'; SET enable_logging = false"));
	auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED);
	auto manager = HTTPTransportManagerTestHelper::Create(provider, 1);
	auto session = HTTPTransportManagerTestHelper::CreateSession(*manager);
	const string url = "http://mock.test/metrics";
	auto params = provider->HTTPUtil::InitializeParameters(*connection.context, url);
	session.Parameters().logger = params->logger;
	REQUIRE(session.Parameters().logger);
	GetRequestInfo request(url, HTTPHeaders(), session.Parameters());
	unique_ptr<HTTPClient> client = make_uniq<MockHTTPClient>(provider->state, request.proto_host_port);
	std::function<unique_ptr<HTTPResponse>()> send;
	SECTION("Direct") {
		send = [&]() {
			return client->Request(request);
		};
	}
	SECTION("Default") {
		send = [&]() {
			return provider->Request(request, client);
		};
	}
	SECTION("Managed") {
		send = [&]() {
			return session.Request(request);
		};
	}
	bool fail = false;
	provider->state->get_callback = [&](GetRequestInfo &info) -> unique_ptr<HTTPResponse> {
		CHECK(info.metrics.start_time.has_value());
		CHECK_FALSE(info.metrics.duration_us);
		CHECK_FALSE(info.metrics.time_to_first_byte_seconds);
		CHECK_FALSE(info.metrics.response_body_bytes);
		if (fail) {
			throw IOException("dispatch failed");
		}
		info.metrics.time_to_first_byte_seconds = 0;
		info.metrics.response_body_bytes = 0;
		return make_uniq<HTTPResponse>(HTTPStatusCode::OK_200);
	};
	CHECK(send()->Success());
	REQUIRE(request.metrics.start_time);
	REQUIRE(request.metrics.duration_us);
	CHECK(*request.metrics.duration_us >= 0);
	CHECK(request.metrics.time_to_first_byte_seconds == 0);
	CHECK(request.metrics.response_body_bytes == 0);
	fail = true;
	REQUIRE_THROWS_WITH(send(), Catch::Contains("dispatch failed"));
	REQUIRE(request.metrics.start_time);
	REQUIRE(request.metrics.duration_us);
	CHECK(*request.metrics.duration_us >= 0);
	CHECK_FALSE(request.metrics.time_to_first_byte_seconds);
	CHECK_FALSE(request.metrics.response_body_bytes);
	auto logs = connection.Query("SELECT count(*) FROM duckdb_logs_parsed('HTTP')");
	REQUIRE_NO_FAIL(*logs);
	CHECK(CHECK_COLUMN(logs, 0, {0}));
}

// The metadata reader requires httpfs to be loaded, but uses only its HTTP provider, not its file system.
class MetadataHTTPTestExtension : public Extension {
public:
	void Load(ExtensionLoader &loader) override {
		loader.GetDatabaseInstance().config.SetHTTPUtil(
		    make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED));
	}
	string Name() override {
		return "httpfs";
	}
};

TEST_CASE("Repository metadata downloads stop at the size cap without retrying",
          "[http_transport_manager][http_metadata_size]") {
	DBConfig config;
	config.options.load_extensions = false;
	config.SetOptionByName("autoload_known_extensions", false);
	config.SetOptionByName("autoinstall_known_extensions", false);
	DuckDB db(nullptr, &config);
	db.LoadStaticExtension<MetadataHTTPTestExtension>();
	Connection connection(db);
	auto &provider = static_cast<MockHTTPUtil &>(HTTPUtil::Get(*db.instance));
	provider.state->retries = 3;

	string content_length;
	// Invalid JSON makes the size diagnostic distinguish a stopped download from a later parsing failure.
	vector<string> chunks {string(32768, 'x'), string(32768, 'x'), "x", "not delivered"};
	SECTION("announced length stops before body delivery") {
		content_length = "65537";
	}
	SECTION("streamed content without Content-Length stops on overflow") {
	}

	vector<bool> chunks_accepted;
	provider.state->get_callback = [&](GetRequestInfo &request) {
		CHECK(request.params.retries == 3);
		auto response = make_uniq<HTTPResponse>(HTTPStatusCode::OK_200);
		if (!content_length.empty()) {
			response->headers.InsertIfAbsent("Content-Length", content_length);
		}
		if (request.OnResponseHeaders(std::move(response))) {
			for (auto &chunk : chunks) {
				auto accepted = request.OnResponseContent(const_data_ptr_cast(chunk.data()), chunk.size());
				chunks_accepted.push_back(accepted);
				if (!accepted) {
					break;
				}
			}
		}
		// A transport can report an aborted transfer after the consumer stops it.
		return request.FinalizeResponse(HTTPRequestError(HTTPRequestErrorType::TRANSPORT, "transfer stopped"));
	};

	auto result = connection.Query("SELECT extension_repository_url('metadata.test')");
	REQUIRE(result->HasError());
	CHECK(result->GetErrorType() == ExceptionType::IO);
	CHECK(StringUtil::Contains(result->GetError(), "larger than the 65536 bytes a repository metadata file can take"));
	if (content_length.empty()) {
		CHECK(chunks_accepted == vector<bool> {true, true, false});
	} else {
		CHECK(chunks_accepted.empty());
	}
	CHECK(provider.state->requests_started == 1);
}

TEST_CASE("Repository metadata HTTP errors drain with bounded retention and preserve retries",
          "[http_transport_manager][http_metadata_size][http_metadata_errors]") {
	DBConfig config;
	config.options.load_extensions = false;
	config.SetOptionByName("autoload_known_extensions", false);
	config.SetOptionByName("autoinstall_known_extensions", false);
	DuckDB db(nullptr, &config);
	db.LoadStaticExtension<MetadataHTTPTestExtension>();
	Connection connection(db);
	auto &provider = static_cast<MockHTTPUtil &>(HTTPUtil::Get(*db.instance));
	provider.state->retries = 1;
	provider.state->retry_wait_ms = 0;

	auto status = HTTPStatusCode::NotFound_404;
	bool announce_length = false;
	SECTION("404 without Content-Length retains the status diagnostic without retrying") {
	}
	SECTION("503 without Content-Length retries with uncontaminated metadata") {
		status = HTTPStatusCode::ServiceUnavailable_503;
	}
	SECTION("404 with oversized Content-Length still drains the error body") {
		announce_length = true;
	}

	const vector<string> error_chunks {string(32768, 'x'), string(32768, 'y'), "overflow", "drained"};
	const string metadata = R"({"version":1,"repository_url":"https://resolved.test/extensions"})";
	provider.state->get_callback = [&](GetRequestInfo &request) {
		const bool first_attempt = provider.state->requests_started == 1;
		auto response = make_uniq<HTTPResponse>(first_attempt ? status : HTTPStatusCode::OK_200);
		response->reason = HTTPUtil::GetStatusMessage(response->status);
		if (first_attempt && announce_length) {
			response->headers.InsertIfAbsent("Content-Length", "65550");
		}
		if (request.OnResponseHeaders(std::move(response))) {
			if (first_attempt) {
				for (auto &chunk : error_chunks) {
					auto accepted = request.OnResponseContent(const_data_ptr_cast(chunk.data()), chunk.size());
					CHECK(accepted);
					if (!accepted) {
						break;
					}
				}
			} else {
				CHECK(request.OnResponseContent(const_data_ptr_cast(metadata.data()), metadata.size()));
			}
		}
		auto result = request.FinalizeResponse();
		if (first_attempt) {
			CHECK((result->body == error_chunks[0] + error_chunks[1]));
		}
		return result;
	};

	auto result = connection.Query("SELECT extension_repository_url('metadata.test')");
	INFO((result->HasError() ? result->GetError() : string()));
	if (status == HTTPStatusCode::NotFound_404) {
		REQUIRE(result->HasError());
		CHECK(result->GetErrorType() == ExceptionType::IO);
		CHECK(StringUtil::Contains(result->GetError(), "HTTP 404 Not Found"));
		CHECK(provider.state->requests_started == 1);
	} else {
		CHECK(provider.state->requests_started == 2);
		REQUIRE_NO_FAIL(*result);
		CHECK(CHECK_COLUMN(result, 0, {"https://resolved.test/extensions"}));
	}
}

TEST_CASE("HTTP transport manager capacity and provider contracts", "[http_transport_manager]") {
	SECTION("database configuration sets the initial capacity") {
		DBConfig config;
		config.SetOptionByName("http_client_pool_capacity", Value::BIGINT(2));
		DuckDB db(nullptr, &config);
		CHECK(db.instance->config.GetHTTPTransportManager().GetCapacity() == 2);
	}

	SECTION("capacity calculation is bounded and descriptor aware") {
		CHECK(HTTPTransportManagerTestHelper::CalculateCapacity(0, optional_idx()) == 16);
		CHECK(HTTPTransportManagerTestHelper::CalculateCapacity(1, optional_idx()) == 16);
		CHECK(HTTPTransportManagerTestHelper::CalculateCapacity(12, optional_idx()) == 24);
		CHECK(HTTPTransportManagerTestHelper::CalculateCapacity(128, optional_idx()) == 256);
		CHECK(HTTPTransportManagerTestHelper::CalculateCapacity(NumericLimits<idx_t>::Maximum(), optional_idx()) ==
		      256);
		CHECK(HTTPTransportManagerTestHelper::CalculateCapacity(64, optional_idx(0)) == 1);
		CHECK(HTTPTransportManagerTestHelper::CalculateCapacity(64, optional_idx(7)) == 1);
		CHECK(HTTPTransportManagerTestHelper::CalculateCapacity(64, optional_idx(80)) == 10);
		CHECK(HTTPTransportManagerTestHelper::CalculateCapacity(64, optional_idx(4096)) == 128);
	}

	SECTION("connection epoch exhaustion permanently poisons reuse") {
		auto connection_epoch = NumericLimits<uint64_t>::Maximum() - 1;
		bool reuse_poisoned = false;
		CHECK_FALSE(HTTPTransportManagerTestHelper::AdvanceConnectionEpoch(connection_epoch, reuse_poisoned));
		CHECK(connection_epoch == NumericLimits<uint64_t>::Maximum());
		CHECK_FALSE(reuse_poisoned);
		CHECK(HTTPTransportManagerTestHelper::AdvanceConnectionEpoch(connection_epoch, reuse_poisoned));
		CHECK(connection_epoch == NumericLimits<uint64_t>::Maximum());
		CHECK(reuse_poisoned);
		CHECK(HTTPTransportManagerTestHelper::AdvanceConnectionEpoch(connection_epoch, reuse_poisoned));
	}

	SECTION("pool coalesces prepared buckets and separates colliding origins and configurations") {
		HTTPClientPool pool(2);
		HTTPClientPool::ClientKey key;
		key.provider_epoch = 0;
		key.origin_hash = 42;
		key.transport_config_hash = 42;
		const string first_origin = "https://first.example.com";
		string second_origin = first_origin;
		const HTTPTransportConfig first_config;
		HTTPTransportConfig second_config;
		SECTION("origin hash collision") {
			second_origin = "https://second.example.com";
		}
		SECTION("transport configuration hash collision") {
			HTTPUtil provider;
			HTTPParams params(provider);
			params.http_proxy = "proxy.example.com";
			params.http_proxy_port = 8080;
			second_config = HTTPTransportConfig(params);
		}
		auto state = make_shared_ptr<MockTransportState>();

		auto first = pool.Reserve(key, first_origin, first_config, true);
		auto second = pool.Reserve(key, first_origin, first_config, true);
		REQUIRE(first.PrepareBucket(first_origin, first_config));
		REQUIRE(second.PrepareBucket(first_origin, first_config));
		pool.AdoptPreparedBucket(first);
		pool.AdoptPreparedBucket(second);
		CHECK(pool.BucketCount() == 1);
		CHECK(pool.ReservedClients() == 2);
		CHECK_FALSE(pool.HasAdmissionResource());
		pool.Return(first.bucket, make_uniq<MockHTTPClient>(state, first_origin));
		CHECK(pool.HasAdmissionResource());
		pool.SetCapacity(1);
		CHECK_FALSE(pool.HasAdmissionResource());
		pool.SetCapacity(2);
		CHECK(pool.HasAdmissionResource());

		// Hash collisions must not reuse clients with a different origin or configuration.
		auto collision = pool.Reserve(key, second_origin, second_config, true);
		CHECK(collision.kind == HTTPClientPool::ReservationKind::NEW_CLIENT);
		REQUIRE(collision.client);
		CHECK(collision.client->GetBaseUrl() == first_origin);
		collision.client.reset();
		CHECK(pool.ReservedClients() == 2);
		REQUIRE(collision.PrepareBucket(second_origin, second_config));
		pool.AdoptPreparedBucket(collision);
		CHECK(pool.BucketCount() == 2);
		pool.Return(collision.bucket, make_uniq<MockHTTPClient>(state, second_origin));
		auto removed_first = pool.FinishDestruction(second.bucket);
		CHECK(pool.ReservedClients() == 1);
		CHECK(pool.BucketCount() == 1);

		auto reused = pool.Reserve(key, second_origin, second_config, true);
		CHECK(reused.kind == HTTPClientPool::ReservationKind::REUSE);
		REQUIRE(reused.client);
		CHECK(reused.client->GetBaseUrl() == second_origin);
		reused.client.reset();
		CHECK(pool.ReservedClients() == 1);
		auto removed_second = pool.FinishDestruction(reused.bucket);
		CHECK(pool.IsEmpty());
		CHECK(state->live == 0);
	}

	SECTION("default provider contracts preserve direct callers") {
		HTTPUtil provider;
		CHECK(provider.GetTransportReusePolicy() == HTTPTransportReusePolicy::EPHEMERAL);
		auto params = provider.InitializeParameters(HTTPTestContext(), nullptr);
		CHECK(&params->http_util == &provider);
	}

	SECTION("publication retains old direct parameters and republishes the same object") {
		auto first = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::EPHEMERAL, "first");
		auto second = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::EPHEMERAL, "second");
		auto manager = HTTPTransportManagerTestHelper::Create(first, 1);
		auto direct_params = first->InitializeParameters(HTTPTestContext(), nullptr);

		HTTPTransportManagerTestHelper::SetHTTPUtil(*manager, second);
		CHECK(HTTPTransportManagerTestHelper::GetHTTPUtil(*manager).GetName() == "second");
		first.reset();
		CHECK(direct_params->http_util.GetName() == "first");

		HTTPTransportManagerTestHelper::SetHTTPUtil(*manager, second);
		CHECK(HTTPTransportManagerTestHelper::GetHTTPUtil(*manager).GetName() == "second");
	}

	SECTION("session construction rejects another database") {
		DuckDB first(nullptr);
		DuckDB second(nullptr);
		Connection second_connection(second);
		auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::EPHEMERAL);
		auto &manager = first.instance->config.GetHTTPTransportManager();
		first.instance->config.SetHTTPUtil(provider);

		auto wrong_database = Catch::Contains("belongs to a different database");
		CHECK_THROWS_WITH(manager.CreateSession(*second.instance, "https://example.com/"), wrong_database);
		CHECK_THROWS_WITH(manager.CreateSession(*second_connection.context, "https://example.com/"), wrong_database);
		FileLookupInfo info {"https://example.com/"};
		CHECK_THROWS_WITH(manager.CreateSession(second.instance->GetContext(), info), wrong_database);

		auto session = manager.CreateSession(*first.instance, "https://example.com/");
		CHECK(&session.Parameters().http_util == provider.get());
		auto context_session = manager.CreateSession(first.instance->GetContext(), info);
		CHECK(&context_session.Parameters().http_util == provider.get());
	}
}

static unique_ptr<HTTPResponse> RunManagedRequest(HTTPTransportManager::Session &session, HTTPParams &params,
                                                  const string &url) {
	HTTPHeaders headers;
	GetRequestInfo request(url, headers, params, nullptr, nullptr);
	request.error_policy = HTTPErrorPolicy::RETURN_ERRORS;
	return session.Request(request);
}

static void BlockMockRequests(MockTransportState &state) {
	lock_guard<mutex> guard(state.request_lock);
	state.requests_allowed = 0;
}

static bool WaitForMockRequests(MockTransportState &state, idx_t count) {
	unique_lock<mutex> guard(state.request_lock);
	return state.request_cv.wait_for(guard, std::chrono::seconds(5), [&]() { return state.requests_started >= count; });
}

static void AllowMockRequests(MockTransportState &state, idx_t count) {
	lock_guard<mutex> guard(state.request_lock);
	state.requests_allowed = count;
	state.request_cv.notify_all();
}

static bool WaitForAdmissionWaiters(HTTPTransportManager &manager, idx_t count) {
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
	while (std::chrono::steady_clock::now() < deadline) {
		if (HTTPTransportManagerTestHelper::AdmissionWaiters(manager) == count) {
			return true;
		}
		std::this_thread::yield();
	}
	return false;
}

TEST_CASE("HTTP transport manager synchronous session API", "[http_transport_manager]") {
	SECTION("resizing wakes waiters and retires excess clients") {
		auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED);
		auto manager = HTTPTransportManagerTestHelper::Create(provider, 1);
		auto session = HTTPTransportManagerTestHelper::CreateSession(*manager);
		auto params = make_uniq<HTTPParams>(session.Parameters());
		BlockMockRequests(*provider->state);
		auto first = std::async(std::launch::async, [&]() {
			return RunManagedRequest(session, session.Parameters(), "https://example.com/");
		});
		REQUIRE(WaitForMockRequests(*provider->state, 1));
		auto second = std::async(std::launch::async,
		                         [&]() { return RunManagedRequest(session, *params, "https://example.com/"); });
		REQUIRE(WaitForAdmissionWaiters(*manager, 1));
		manager->SetCapacity(2);
		REQUIRE(WaitForMockRequests(*provider->state, 2));
		manager->SetCapacity(1);
		AllowMockRequests(*provider->state, 1);
		REQUIRE(first.get());
		CHECK(provider->state->live == 1);
		AllowMockRequests(*provider->state, NumericLimits<idx_t>::Maximum());
		REQUIRE(second.get());
		CHECK(HTTPTransportManagerTestHelper::IdleClients(*manager) == 1);
		manager->SetCapacity(2);
		REQUIRE(RunManagedRequest(session, session.Parameters(), "https://other.example.com/"));
		CHECK(provider->state->live == 2);
		manager->SetCapacity(1);
		CHECK(provider->state->live == 1);
		CHECK(HTTPTransportManagerTestHelper::OccupiedSlots(*manager) == 1);
	}

	SECTION("reuse policies have distinct capacity and lifetime behavior") {
		for (auto policy : {HTTPTransportReusePolicy::CLIENT_FREE, HTTPTransportReusePolicy::EPHEMERAL,
		                    HTTPTransportReusePolicy::SESSION_LOCAL, HTTPTransportReusePolicy::SHARED}) {
			auto provider = make_shared_ptr<MockHTTPUtil>(policy);
			auto manager = HTTPTransportManagerTestHelper::Create(provider, 1);
			{
				auto session = HTTPTransportManagerTestHelper::CreateSession(*manager);
				REQUIRE(RunManagedRequest(session, session.Parameters(), "https://example.com/"));
				if (policy == HTTPTransportReusePolicy::SESSION_LOCAL || policy == HTTPTransportReusePolicy::SHARED) {
					CHECK(provider->state->live == 1);
					CHECK(HTTPTransportManagerTestHelper::OccupiedSlots(*manager) == 1);
				} else {
					CHECK(provider->state->live == 0);
					CHECK(HTTPTransportManagerTestHelper::OccupiedSlots(*manager) == 0);
				}
				CHECK(provider->state->bypass_initializations ==
				      (policy == HTTPTransportReusePolicy::CLIENT_FREE ? 0 : 1));
			}
			CHECK(provider->state->live == (policy == HTTPTransportReusePolicy::SHARED ? 1 : 0));
			manager.reset();
			CHECK(provider->state->live == 0);
		}
	}

	SECTION("cloned parameters reuse and explicit invalidation advances the connection epoch") {
		auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SESSION_LOCAL);
		auto manager = HTTPTransportManagerTestHelper::Create(provider, 1);
		auto session = HTTPTransportManagerTestHelper::CreateSession(*manager);
		auto clone = make_uniq<HTTPParams>(session.Parameters());
		REQUIRE(RunManagedRequest(session, session.Parameters(), "https://example.com/"));
		REQUIRE(RunManagedRequest(session, *clone, "https://example.com/"));
		CHECK(provider->state->created == 1);
		CHECK(provider->state->compatibility_checks == 1);
		session.Invalidate();
		CHECK(provider->state->live == 0);
		REQUIRE(RunManagedRequest(session, *clone, "https://example.com/"));
		CHECK(provider->state->created == 2);
	}

	SECTION("transport reuse domains separate otherwise identical clients") {
		auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED);
		auto manager = HTTPTransportManagerTestHelper::Create(provider, 1);
		auto session = HTTPTransportManagerTestHelper::CreateSession(*manager);
		auto &params = session.Parameters().Cast<MockHTTPParams>();
		params.SetReuseDomain(42);
		auto clone = make_uniq<HTTPParams>(params);
		CHECK(clone->GetTransportReuseDomain() == 42);

		REQUIRE(RunManagedRequest(session, params, "https://example.com/"));
		REQUIRE(RunManagedRequest(session, *clone, "https://example.com/"));
		CHECK(provider->state->created == 1);

		params.SetReuseDomain(43);
		REQUIRE(RunManagedRequest(session, params, "https://example.com/"));
		CHECK(provider->state->created == 2);
		CHECK(provider->state->high_water == 1);
	}

	SECTION("core isolates transport settings even when the provider accepts every client") {
		auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED);
		auto manager = HTTPTransportManagerTestHelper::Create(provider, 2);
		auto first = HTTPTransportManagerTestHelper::CreateSession(*manager);
		auto second = HTTPTransportManagerTestHelper::CreateSession(*manager);
		auto &first_params = first.Parameters();
		auto &second_params = second.Parameters();
		first_params.http_proxy = second_params.http_proxy = "proxy.example.com";
		first_params.http_proxy_port = second_params.http_proxy_port = 8080;
		first_params.http_proxy_username = second_params.http_proxy_username = "user";
		first_params.http_proxy_password = second_params.http_proxy_password = "password";
		first_params.override_verify_ssl = second_params.override_verify_ssl = true;
		first_params.verify_ssl = second_params.verify_ssl = true;
		REQUIRE(first_params.GetTransportReuseDomain() == second_params.GetTransportReuseDomain());
		REQUIRE(provider->state->can_reuse);
		const string url = "https://example.com/";
		REQUIRE(RunManagedRequest(first, first_params, url));
		REQUIRE(RunManagedRequest(second, second_params, url));
		CHECK(provider->state->created == 1);

		SECTION("proxy host") {
			second_params.http_proxy = "other-proxy.example.com";
		}
		SECTION("proxy port") {
			second_params.http_proxy_port++;
		}
		SECTION("proxy username") {
			second_params.http_proxy_username = "other-user";
		}
		SECTION("proxy password") {
			second_params.http_proxy_password = "other-password";
		}
		SECTION("proxy removed") {
			second_params.http_proxy.clear();
		}
		SECTION("TLS verification") {
			second_params.verify_ssl = false;
		}
		SECTION("TLS override removed") {
			second_params.override_verify_ssl = false;
		}
		REQUIRE(RunManagedRequest(second, second_params, url));
		CHECK(provider->state->created == 2);
		// The cached configuration must not follow mutations of the session's parameters.
		REQUIRE(RunManagedRequest(first, first_params, url));
		REQUIRE(RunManagedRequest(second, second_params, url));
		CHECK(provider->state->created == 2);
		CHECK(HTTPTransportManagerTestHelper::IdleKeys(*manager) == 2);
	}

	SECTION("inactive transport fields and request-local settings do not split clients") {
		auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED);
		auto manager = HTTPTransportManagerTestHelper::Create(provider, 1);
		auto first = HTTPTransportManagerTestHelper::CreateSession(*manager);
		auto second = HTTPTransportManagerTestHelper::CreateSession(*manager);
		auto &params = second.Parameters();
		params.http_proxy_port = 8080;
		params.http_proxy_username = "unused-user";
		params.http_proxy_password = "unused-password";
		params.verify_ssl = false;
		params.timeout++;
		params.keep_alive = false;
		params.follow_location = false;
		params.extra_headers["Authorization"] = "request-local";
		const HTTPTransportConfig first_config(first.Parameters());
		const HTTPTransportConfig second_config(params);
		CHECK(first_config == second_config);
		CHECK(first_config.Hash() == second_config.Hash());
		CHECK(first_config.Matches(params));
		REQUIRE(RunManagedRequest(first, first.Parameters(), "https://example.com/"));
		REQUIRE(RunManagedRequest(second, params, "https://example.com/"));
		CHECK(provider->state->created == 1);
	}

	SECTION("generic failure discards only its client") {
		auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED);
		auto manager = HTTPTransportManagerTestHelper::Create(provider, 2);
		auto session = HTTPTransportManagerTestHelper::CreateSession(*manager);
		REQUIRE(RunManagedRequest(session, session.Parameters(), "https://healthy.example.com/"));
		provider->state->response_mode = MockResponseMode::REQUEST_ERROR;
		auto response = RunManagedRequest(session, session.Parameters(), "https://failing.example.com/");
		REQUIRE(response);
		CHECK(response->HasRequestError());
		CHECK(provider->state->live == 1);
		CHECK(HTTPTransportManagerTestHelper::OccupiedSlots(*manager) == 1);
		session.Invalidate();
		CHECK(provider->state->live == 0);
	}

	SECTION("capacity waiters sleep and reuse a client across threads") {
		auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED);
		auto manager = HTTPTransportManagerTestHelper::Create(provider, 1);
		auto session = HTTPTransportManagerTestHelper::CreateSession(*manager);
		auto second_params = make_uniq<HTTPParams>(session.Parameters());
		BlockMockRequests(*provider->state);

		auto first = std::async(std::launch::async, [&]() {
			return RunManagedRequest(session, session.Parameters(), "https://example.com/");
		});
		REQUIRE(WaitForMockRequests(*provider->state, 1));
		std::promise<void> second_started;
		auto second = std::async(std::launch::async, [&]() {
			second_started.set_value();
			return RunManagedRequest(session, *second_params, "https://example.com/");
		});
		second_started.get_future().wait();
		CHECK(second.wait_for(std::chrono::milliseconds(50)) == std::future_status::timeout);
		CHECK(provider->state->requests_started == 1);

		AllowMockRequests(*provider->state, 1);
		REQUIRE(first.get());
		REQUIRE(WaitForMockRequests(*provider->state, 2));
		AllowMockRequests(*provider->state, 2);
		REQUIRE(second.get());
		CHECK(provider->state->created == 1);
		CHECK(provider->state->high_water == 1);
		CHECK(HTTPTransportManagerTestHelper::OccupiedSlots(*manager) == 1);
	}

	SECTION("FIFO admission prevents a later exact-key request from barging") {
		auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED);
		auto manager = HTTPTransportManagerTestHelper::Create(provider, 1);
		auto busy_session = HTTPTransportManagerTestHelper::CreateSession(*manager);
		auto waiting_session = HTTPTransportManagerTestHelper::CreateSession(*manager);
		auto busy_params = make_uniq<HTTPParams>(busy_session.Parameters());
		BlockMockRequests(*provider->state);

		auto holder = std::async(std::launch::async, [&]() {
			return RunManagedRequest(busy_session, busy_session.Parameters(), "https://busy.example.com/holder");
		});
		REQUIRE(WaitForMockRequests(*provider->state, 1));

		auto first_waiter = std::async(std::launch::async, [&]() {
			return RunManagedRequest(waiting_session, waiting_session.Parameters(), "https://waiting.example.com/");
		});
		REQUIRE(WaitForAdmissionWaiters(*manager, 1));

		auto later_exact_request = std::async(std::launch::async, [&]() {
			return RunManagedRequest(busy_session, *busy_params, "https://busy.example.com/later");
		});
		REQUIRE(WaitForAdmissionWaiters(*manager, 2));

		AllowMockRequests(*provider->state, 1);
		REQUIRE(holder.get());
		REQUIRE(WaitForMockRequests(*provider->state, 2));
		{
			lock_guard<mutex> guard(provider->state->request_lock);
			REQUIRE(provider->state->request_urls.size() == 2);
			CHECK(provider->state->request_urls[1] == "https://waiting.example.com/");
		}

		AllowMockRequests(*provider->state, 2);
		REQUIRE(first_waiter.get());
		REQUIRE(WaitForMockRequests(*provider->state, 3));
		{
			lock_guard<mutex> guard(provider->state->request_lock);
			REQUIRE(provider->state->request_urls.size() == 3);
			CHECK(provider->state->request_urls[2] == "https://busy.example.com/later");
		}
		AllowMockRequests(*provider->state, 3);
		REQUIRE(later_exact_request.get());
		CHECK(provider->state->high_water == 1);
	}

	SECTION("FIFO admission hands off after client creation fails") {
		auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED);
		auto manager = HTTPTransportManagerTestHelper::Create(provider, 1);
		auto holding_session = HTTPTransportManagerTestHelper::CreateSession(*manager);
		auto failing_session = HTTPTransportManagerTestHelper::CreateSession(*manager);
		auto succeeding_session = HTTPTransportManagerTestHelper::CreateSession(*manager);
		BlockMockRequests(*provider->state);

		auto holder = std::async(std::launch::async, [&]() {
			return RunManagedRequest(holding_session, holding_session.Parameters(), "https://holder.example.com/");
		});
		REQUIRE(WaitForMockRequests(*provider->state, 1));
		auto failing_waiter = std::async(std::launch::async, [&]() {
			return RunManagedRequest(failing_session, failing_session.Parameters(), "https://failing.example.com/");
		});
		REQUIRE(WaitForAdmissionWaiters(*manager, 1));
		auto succeeding_waiter = std::async(std::launch::async, [&]() {
			return RunManagedRequest(succeeding_session, succeeding_session.Parameters(),
			                         "https://succeeding.example.com/");
		});
		REQUIRE(WaitForAdmissionWaiters(*manager, 2));

		provider->state->creation_failures = 1;
		AllowMockRequests(*provider->state, 1);
		REQUIRE(holder.get());
		CHECK_THROWS_WITH(failing_waiter.get(), Catch::Contains("mock one-shot create failure"));
		REQUIRE(WaitForMockRequests(*provider->state, 2));
		{
			lock_guard<mutex> guard(provider->state->request_lock);
			REQUIRE(provider->state->request_urls.size() == 2);
			CHECK(provider->state->request_urls[1] == "https://succeeding.example.com/");
		}
		AllowMockRequests(*provider->state, 2);
		REQUIRE(succeeding_waiter.get());
		CHECK(HTTPTransportManagerTestHelper::AdmissionWaiters(*manager) == 0);
		CHECK(provider->state->high_water == 1);
	}

	SECTION("exact keys reuse clients and local sessions remain separate") {
		auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SESSION_LOCAL);
		auto manager = HTTPTransportManagerTestHelper::Create(provider, 2);
		auto first_session = HTTPTransportManagerTestHelper::CreateSession(*manager);
		auto first_clone = make_uniq<HTTPParams>(first_session.Parameters());
		BlockMockRequests(*provider->state);

		auto first = std::async(std::launch::async, [&]() {
			return RunManagedRequest(first_session, first_session.Parameters(), "https://example.com/");
		});
		REQUIRE(WaitForMockRequests(*provider->state, 1));
		auto second = std::async(std::launch::async, [&]() {
			return RunManagedRequest(first_session, *first_clone, "https://example.com/");
		});
		REQUIRE(WaitForMockRequests(*provider->state, 2));
		AllowMockRequests(*provider->state, 1);
		REQUIRE(first.get());
		AllowMockRequests(*provider->state, 2);
		REQUIRE(second.get());
		AllowMockRequests(*provider->state, NumericLimits<idx_t>::Maximum());
		CHECK(HTTPTransportManagerTestHelper::IdleClients(*manager) == 2);
		CHECK(HTTPTransportManagerTestHelper::IdleKeys(*manager) == 1);

		REQUIRE(RunManagedRequest(first_session, first_session.Parameters(), "https://example.com/"));
		CHECK(provider->state->last_initialized_client >= 1);
		CHECK(provider->state->last_initialized_client <= 2);
		CHECK(provider->state->created == 2);
		auto second_session = HTTPTransportManagerTestHelper::CreateSession(*manager);
		REQUIRE(RunManagedRequest(second_session, second_session.Parameters(), "https://example.com/"));
		CHECK(provider->state->created == 3);
		CHECK(provider->state->high_water == 2);
	}

	SECTION("shared clients cross sessions and idle keys remain bounded during origin churn") {
		auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED);
		auto manager = HTTPTransportManagerTestHelper::Create(provider, 2);
		auto first_session = HTTPTransportManagerTestHelper::CreateSession(*manager);
		auto second_session = HTTPTransportManagerTestHelper::CreateSession(*manager);
		REQUIRE(RunManagedRequest(first_session, first_session.Parameters(), "https://shared.example.com/"));
		REQUIRE(RunManagedRequest(second_session, second_session.Parameters(), "https://shared.example.com/"));
		CHECK(provider->state->created == 1);

		for (idx_t index = 0; index < 20; index++) {
			REQUIRE(RunManagedRequest(first_session, first_session.Parameters(),
			                          "https://origin" + to_string(index) + ".example.com/"));
			CHECK(HTTPTransportManagerTestHelper::IdleKeys(*manager) <= 2);
			CHECK(HTTPTransportManagerTestHelper::IdleKeys(*manager) ==
			      HTTPTransportManagerTestHelper::IdleClients(*manager));
			CHECK(HTTPTransportManagerTestHelper::OccupiedSlots(*manager) == 2);
		}
		CHECK(provider->state->high_water == 2);
		CHECK(provider->state->created == 21);
		CHECK(provider->state->destroyed == 19);
	}

	SECTION("creation compatibility initialization and cleanup failures release capacity") {
		auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED);
		auto manager = HTTPTransportManagerTestHelper::Create(provider, 1);
		auto session = HTTPTransportManagerTestHelper::CreateSession(*manager);

		provider->state->throw_on_create = true;
		CHECK_THROWS_WITH(RunManagedRequest(session, session.Parameters(), "https://example.com/"),
		                  Catch::Contains("mock create failure"));
		CHECK(HTTPTransportManagerTestHelper::OccupiedSlots(*manager) == 0);
		provider->state->throw_on_create = false;
		REQUIRE(RunManagedRequest(session, session.Parameters(), "https://example.com/"));

		provider->state->can_reuse = false;
		REQUIRE(RunManagedRequest(session, session.Parameters(), "https://example.com/"));
		CHECK(provider->state->created == 2);
		CHECK(provider->state->high_water == 1);
		provider->state->can_reuse = true;
		provider->state->throw_on_can_reuse = true;
		CHECK_THROWS_WITH(RunManagedRequest(session, session.Parameters(), "https://example.com/"),
		                  Catch::Contains("mock compatibility failure"));
		CHECK(HTTPTransportManagerTestHelper::OccupiedSlots(*manager) == 0);
		provider->state->throw_on_can_reuse = false;
		REQUIRE(RunManagedRequest(session, session.Parameters(), "https://example.com/"));

		provider->state->throw_on_initialize = true;
		CHECK_THROWS_WITH(RunManagedRequest(session, session.Parameters(), "https://example.com/"),
		                  Catch::Contains("mock initialize failure"));
		CHECK(HTTPTransportManagerTestHelper::OccupiedSlots(*manager) == 0);
		provider->state->throw_on_initialize = false;
		provider->state->throw_on_cleanup = true;
		REQUIRE(RunManagedRequest(session, session.Parameters(), "https://example.com/"));
		CHECK(HTTPTransportManagerTestHelper::OccupiedSlots(*manager) == 0);
		CHECK(provider->state->high_water == 1);
	}

	SECTION("null-client handling follows the provider policy") {
		auto reusable_provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED);
		reusable_provider->state->return_null = true;
		auto reusable_manager = HTTPTransportManagerTestHelper::Create(reusable_provider, 1);
		auto reusable_session = HTTPTransportManagerTestHelper::CreateSession(*reusable_manager);
		CHECK_THROWS_WITH(RunManagedRequest(reusable_session, reusable_session.Parameters(), "https://example.com/"),
		                  Catch::Contains("Reusable HTTP provider returned a null client"));
		CHECK(HTTPTransportManagerTestHelper::OccupiedSlots(*reusable_manager) == 0);

		auto ephemeral_provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::EPHEMERAL);
		ephemeral_provider->state->return_null = true;
		auto ephemeral_manager = HTTPTransportManagerTestHelper::Create(ephemeral_provider, 1);
		auto ephemeral_session = HTTPTransportManagerTestHelper::CreateSession(*ephemeral_manager);
		REQUIRE(RunManagedRequest(ephemeral_session, ephemeral_session.Parameters(), "https://example.com/"));
		CHECK(HTTPTransportManagerTestHelper::OccupiedSlots(*ephemeral_manager) == 0);
	}

	SECTION("provider publication and invalidation reject active stale returns") {
		auto first_provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED, "first");
		auto second_provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED, "second");
		auto manager = HTTPTransportManagerTestHelper::Create(first_provider, 2);
		auto first_session = HTTPTransportManagerTestHelper::CreateSession(*manager);
		BlockMockRequests(*first_provider->state);
		auto request = std::async(std::launch::async, [&]() {
			return RunManagedRequest(first_session, first_session.Parameters(), "https://example.com/");
		});
		REQUIRE(WaitForMockRequests(*first_provider->state, 1));
		HTTPTransportManagerTestHelper::SetHTTPUtil(*manager, second_provider);
		AllowMockRequests(*first_provider->state, 1);
		REQUIRE(request.get());
		CHECK(first_provider->state->live == 0);

		auto second_session = HTTPTransportManagerTestHelper::CreateSession(*manager);
		BlockMockRequests(*second_provider->state);
		auto invalidated_request = std::async(std::launch::async, [&]() {
			return RunManagedRequest(second_session, second_session.Parameters(), "https://example.com/");
		});
		REQUIRE(WaitForMockRequests(*second_provider->state, 1));
		second_session.Invalidate();
		AllowMockRequests(*second_provider->state, 1);
		REQUIRE(invalidated_request.get());
		CHECK(second_provider->state->live == 0);
		CHECK(HTTPTransportManagerTestHelper::OccupiedSlots(*manager) == 0);
	}

	SECTION("stale invalidation does not discard clients from a newer connection epoch") {
		auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED);
		auto manager = HTTPTransportManagerTestHelper::Create(provider, 2);
		auto session = HTTPTransportManagerTestHelper::CreateSession(*manager);
		REQUIRE(RunManagedRequest(session, session.Parameters(), "https://example.com/"));

		bool nested_request_succeeded = false;
		std::atomic<bool> invalidated {false};
		provider->state->destroy_callback = [&]() {
			if (!invalidated.exchange(true)) {
				session.Invalidate();
				nested_request_succeeded =
				    bool(RunManagedRequest(session, session.Parameters(), "https://example.com/"));
			}
		};
		session.Invalidate();
		provider->state->destroy_callback = nullptr;

		CHECK(nested_request_succeeded);
		CHECK(provider->state->created == 2);
		CHECK(provider->state->destroyed == 1);
		CHECK(provider->state->live == 1);
		CHECK(HTTPTransportManagerTestHelper::IdleClients(*manager) == 1);
		CHECK(HTTPTransportManagerTestHelper::OccupiedSlots(*manager) == 1);
	}

	SECTION("capacity-owning callbacks fail nested waits without deadlocking") {
		for (idx_t callback_index = 0; callback_index < 5; callback_index++) {
			auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED);
			auto manager = HTTPTransportManagerTestHelper::Create(provider, 1);
			auto session = HTTPTransportManagerTestHelper::CreateSession(*manager);
			if (callback_index != 0) {
				REQUIRE(RunManagedRequest(session, session.Parameters(), "https://example.com/"));
			}

			std::atomic<bool> invoked {false};
			auto callback = [&]() {
				if (!invoked.exchange(true)) {
					CHECK_THROWS_WITH(RunManagedRequest(session, session.Parameters(), "https://nested.example.com/"),
					                  Catch::Contains("Nested HTTP client acquisition"));
				}
			};
			switch (callback_index) {
			case 0:
				provider->state->create_callback = callback;
				break;
			case 1:
				provider->state->reuse_callback = callback;
				break;
			case 2:
				provider->state->initialize_callback = callback;
				break;
			case 3:
				provider->state->cleanup_callback = callback;
				break;
			case 4:
				provider->state->destroy_callback = callback;
				break;
			default:
				FAIL("unreachable callback kind");
			}

			if (callback_index == 4) {
				session.Invalidate();
			} else {
				REQUIRE(RunManagedRequest(session, session.Parameters(), "https://example.com/"));
			}
			CHECK(invoked);
		}
	}

	SECTION("shutdown wakes capacity waiters") {
		auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED);
		auto manager = HTTPTransportManagerTestHelper::Create(provider, 1);
		auto session = HTTPTransportManagerTestHelper::CreateSession(*manager);
		auto second_params = make_uniq<HTTPParams>(session.Parameters());
		auto third_params = make_uniq<HTTPParams>(session.Parameters());
		BlockMockRequests(*provider->state);
		auto first = std::async(std::launch::async, [&]() {
			return RunManagedRequest(session, session.Parameters(), "https://example.com/");
		});
		REQUIRE(WaitForMockRequests(*provider->state, 1));
		auto first_waiter = std::async(
		    std::launch::async, [&]() { return RunManagedRequest(session, *second_params, "https://example.com/"); });
		REQUIRE(WaitForAdmissionWaiters(*manager, 1));
		auto second_waiter = std::async(
		    std::launch::async, [&]() { return RunManagedRequest(session, *third_params, "https://example.com/"); });
		REQUIRE(WaitForAdmissionWaiters(*manager, 2));
		HTTPTransportManagerTestHelper::Close(*manager);
		auto closed = Catch::Contains("HTTP transport manager is closed");
		CHECK_THROWS_WITH(HTTPTransportManagerTestHelper::CreateSession(*manager), closed);
		CHECK_THROWS_WITH(HTTPTransportManagerTestHelper::SetHTTPUtil(*manager, provider), closed);
		CHECK_THROWS_WITH(first_waiter.get(), closed);
		CHECK_THROWS_WITH(second_waiter.get(), closed);
		CHECK(HTTPTransportManagerTestHelper::AdmissionWaiters(*manager) == 0);
		AllowMockRequests(*provider->state, 1);
		REQUIRE(first.get());
		CHECK(provider->state->live == 0);
		CHECK(HTTPTransportManagerTestHelper::OccupiedSlots(*manager) == 0);
	}

	SECTION("parameters cannot cross manager identity") {
		auto first_provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::EPHEMERAL);
		auto second_provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::EPHEMERAL);
		auto first_manager = HTTPTransportManagerTestHelper::Create(first_provider, 1);
		auto second_manager = HTTPTransportManagerTestHelper::Create(second_provider, 1);
		auto first_session = HTTPTransportManagerTestHelper::CreateSession(*first_manager);
		auto second_session = HTTPTransportManagerTestHelper::CreateSession(*second_manager);
		CHECK_THROWS_WITH(RunManagedRequest(first_session, second_session.Parameters(), "https://example.com/"),
		                  Catch::Contains("HTTP parameters do not belong to this transport session"));
	}

	SECTION("client-free requests still validate shutdown admission") {
		auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::CLIENT_FREE);
		auto manager = HTTPTransportManagerTestHelper::Create(provider, 1);
		auto session = HTTPTransportManagerTestHelper::CreateSession(*manager);
		HTTPTransportManagerTestHelper::Close(*manager);
		CHECK_THROWS_WITH(RunManagedRequest(session, session.Parameters(), "https://example.com/"),
		                  Catch::Contains("HTTP transport manager is closed"));
	}
}

static string ReadExtensionBinary(const string &path) {
	LocalFileSystem fs;
	auto handle = fs.OpenFile(HTTPTestContext(), path, FileFlags::FILE_FLAGS_READ);
	auto size = NumericCast<idx_t>(handle->GetFileSize());
	string result(size, '\0');
	handle->Read(data_ptr_cast(result.data()), size, 0);
	return result;
}

static string CaptureExceptionMessage(const std::function<void()> &action) {
	try {
		action();
	} catch (std::exception &exception) {
		return exception.what();
	}
	return string();
}

TEST_CASE("Core extension downloads use managed HTTP transports", "[http_transport_manager]") {
	auto extension_directory = TestCreatePath("http_transport_manager_extensions");
	TestDeleteDirectory(extension_directory);
	DBConfig config;
	config.SetOptionByName("allow_unsigned_extensions", true);
	config.SetOptionByName("extension_directory", extension_directory);
	DuckDB db(nullptr, &config);
	Connection connection(db);
	auto build_directory = TestConfiguration::Get().GetTestEnv("BUILD_DIR", "build/reldebug");
	const string extension_filename = "cpp_api_demo.duckdb_extension";
	const string extension_url = "http://mock.test/" + extension_filename;
	auto extension_body = ReadExtensionBinary(build_directory + "/test/extension/" + extension_filename);

	SECTION("client and database contexts preserve provider capture") {
		auto first = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED, "first");
		auto second = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED, "second");
		first->state->response_body = extension_body;
		second->state->response_body = extension_body;
		db.instance->config.SetHTTPUtil(first);
		std::atomic<bool> republished {false};
		first->state->callback = [&]() {
			if (!republished.exchange(true)) {
				db.instance->config.SetHTTPUtil(second);
			}
		};

		ExtensionInstallOptions options;
		options.force_install = true;
		options.use_etags = true;
		auto context_info = ExtensionHelper::InstallExtension(*connection.context, extension_url, options);
		first->state->callback = nullptr;
		REQUIRE(context_info);
		CHECK(context_info->etag == "mock-etag");
		CHECK(first->state->initialized_paths == vector<string> {extension_url});
		CHECK(first->state->initialized_with_context == vector<bool> {true});
		CHECK(first->state->created == 1);
		CHECK(first->state->live == 0);
		CHECK(second->state->created == 0);

		second->state->response_mode = MockResponseMode::NOT_MODIFIED;
		auto &local_fs = FileSystem::GetLocal(*db.instance);
		auto database_info = ExtensionHelper::InstallExtension(*db.instance, local_fs, extension_url, options);
		REQUIRE(database_info);
		CHECK(database_info->etag == "mock-etag");
		CHECK(second->state->initialized_paths == vector<string> {extension_url});
		CHECK(second->state->initialized_with_context == vector<bool> {false});
		CHECK(second->state->observed_if_none_match == "mock-etag");
		CHECK(second->state->created == 1);
		CHECK(second->state->live == 1);
	}

	SECTION("returned failures retry and exceptions or null responses are terminal") {
		auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED);
		provider->state->response_body = extension_body;
		provider->state->retries = 1;
		provider->state->retry_wait_ms = 0;
		db.instance->config.SetHTTPUtil(provider);
		ExtensionInstallOptions options;
		options.force_install = true;

		provider->state->response_sequence = {MockResponseMode::REQUEST_ERROR, MockResponseMode::SUCCESS};
		REQUIRE(ExtensionHelper::InstallExtension(*connection.context, extension_url, options));
		CHECK(provider->state->response_attempt == 2);
		CHECK(provider->state->created == 2);
		CHECK(provider->state->destroyed == 1);
		CHECK(provider->state->high_water == 1);

		provider->state->response_attempt = 0;
		auto failure_mode = GENERATE(MockResponseMode::CLIENT_THROW, MockResponseMode::NULL_RESPONSE);
		provider->state->response_sequence = {failure_mode, MockResponseMode::SUCCESS};
		auto client_error = CaptureExceptionMessage(
		    [&]() { ExtensionHelper::InstallExtension(*connection.context, extension_url, options); });
		CHECK(StringUtil::Contains(client_error, "\"exception_type\":\"IO\""));
		CHECK(StringUtil::Contains(client_error, failure_mode == MockResponseMode::CLIENT_THROW
		                                             ? "mock client request failure"
		                                             : "HTTP provider returned no response"));
		CHECK(provider->state->response_attempt == 1);
		CHECK(provider->state->created == 2);
		CHECK(provider->state->destroyed == 2);
		CHECK(provider->state->live == 0);
		CHECK(HTTPTransportManagerTestHelper::OccupiedSlots(db.instance->config.GetHTTPTransportManager()) == 0);
		CHECK(provider->state->high_water == 1);

		provider->state->response_attempt = 0;
		provider->state->response_sequence = {MockResponseMode::RETRYABLE_HTTP_ERROR, MockResponseMode::SUCCESS};
		REQUIRE(ExtensionHelper::InstallExtension(*connection.context, extension_url, options));
		CHECK(provider->state->response_attempt == 2);
		CHECK(provider->state->created == 4);
		CHECK(provider->state->destroyed == 3);
		CHECK(provider->state->bypass_initializations == 4);
		CHECK(provider->state->high_water == 1);

		provider->state->response_attempt = 0;
		provider->state->response_sequence = {MockResponseMode::REQUEST_ERROR, MockResponseMode::SUCCESS};
		provider->state->return_null_after_first = true;
		auto null_retry_error = CaptureExceptionMessage(
		    [&]() { ExtensionHelper::InstallExtension(*connection.context, extension_url, options); });
		CHECK(StringUtil::Contains(null_retry_error, "HTTP provider returned a null client during retry"));
		CHECK(provider->state->response_attempt == 1);
		CHECK(provider->state->created == 4);
		CHECK(provider->state->destroyed == 4);
		CHECK(provider->state->live == 0);

		provider->state->response_attempt = 0;
		provider->state->response_sequence = {MockResponseMode::SUCCESS};
		provider->state->return_null_after_first = false;
		REQUIRE(ExtensionHelper::InstallExtension(*connection.context, extension_url, options));
		CHECK(provider->state->created == 5);
		CHECK(provider->state->high_water == 1);
	}

	SECTION("transport failures invalidate shared clients") {
		auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED);
		provider->state->response_body = extension_body;
		db.instance->config.SetHTTPUtil(provider);
		ExtensionInstallOptions options;
		options.force_install = true;
		REQUIRE(ExtensionHelper::InstallExtension(*connection.context, extension_url, options));
		CHECK(provider->state->live == 1);

		provider->state->response_mode = MockResponseMode::NULL_RESPONSE;
		auto null_error = CaptureExceptionMessage([&]() {
			ExtensionHelper::InstallExtension(*connection.context, "http://mock.test/null.duckdb_extension", options);
		});
		CHECK(StringUtil::Contains(null_error, "HTTP provider returned no response"));
		CHECK(StringUtil::Contains(null_error, "null.duckdb_extension"));
		CHECK(provider->state->live == 0);
		CHECK(HTTPTransportManagerTestHelper::OccupiedSlots(db.instance->config.GetHTTPTransportManager()) == 0);

		provider->state->response_mode = MockResponseMode::REQUEST_ERROR;
		auto request_error = CaptureExceptionMessage([&]() {
			ExtensionHelper::InstallExtension(*connection.context, "http://mock.test/request_error.duckdb_extension",
			                                  options);
		});
		CHECK(StringUtil::Contains(request_error, "\"exception_type\":\"IO\""));
		CHECK(StringUtil::Contains(request_error, "request_error.duckdb_extension"));
		CHECK(StringUtil::Contains(request_error, "mock request error"));
		CHECK(provider->state->live == 0);

		provider->state->response_mode = MockResponseMode::THROW;
		auto throw_error = CaptureExceptionMessage([&]() {
			ExtensionHelper::InstallExtension(*connection.context, "http://mock.test/throw.duckdb_extension", options);
		});
		CHECK(StringUtil::Contains(throw_error, "mock send failure"));
		CHECK(provider->state->live == 0);

		provider->state->response_mode = MockResponseMode::HTTP_ERROR;
		auto http_error = CaptureExceptionMessage([&]() {
			ExtensionHelper::InstallExtension(*connection.context, "http://mock.test/not_found.duckdb_extension",
			                                  options);
		});
		CHECK(StringUtil::Contains(http_error, "\"exception_type\":\"HTTP\""));
		CHECK(StringUtil::Contains(http_error, "not_found.duckdb_extension"));
		CHECK(StringUtil::Contains(http_error, "\"status_code\":\"404\""));
		CHECK(provider->state->live == 1);
	}

	TestDeleteDirectory(extension_directory);
}

TEST_CASE("UPDATE EXTENSIONS does not send an etag to a moved repository", "[http_transport_manager]") {
	static constexpr const char *PUBLIC_KEY =
	    "MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAt9+KeDkWJa7SiBb7AMdXAPV2qpRunztoC2c7DtRmN9+Lq2YQm4rMQmmAQcwyxTxcK8"
	    "vwPKOiE4mLMwmQMvTty9tL+buREfvg5KJ+FY3Bv05cZYsf7VuYgUDcw41zSEE5W1thh5PiafcrMn7CPF0jN0oFfVvAHB/fAM0yaZGPKs3WYqnH"
	    "AHa6v/cVMeiWZ/lQORCBqqL2hii1fEiuIqw6AOEoZVsN0/lqm7GfnD899zrzLOPRuP4YFg46drL1UyNdg+4TquJ2OV9kR4CAfdGRexqHFWLmox"
	    "kTfnUxJ4yL+gkV57K1H+smEdKrDhDX68pEFM/34E2eVKZoRU/0paxDZQIDAQAB";
	auto extension_directory = TestCreatePath("upd_etag_ext");
	auto repository_directory = TestCreatePath("upd_etag_repos");
	TestDeleteDirectory(extension_directory);
	TestDeleteDirectory(repository_directory);
	DBConfig config;
	config.SetOptionByName("allow_unsigned_extensions", true);
	config.SetOptionByName("allow_extension_repositories", "allowed");
	config.SetOptionByName("extension_directories", Value::LIST({Value(extension_directory)}));
	config.SetOptionByName("extension_repository_directory", repository_directory);
	DuckDB db(nullptr, &config);
	Connection connection(db);
	auto build_directory = TestConfiguration::Get().GetTestEnv("BUILD_DIR", "build/reldebug");
	auto extension_body =
	    ReadExtensionBinary(build_directory + "/test/extension/loadable_extension_demo.duckdb_extension");

	// the mock serves every url under the same etag
	auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED);
	provider->state->response_body = extension_body;
	db.instance->config.SetHTTPUtil(provider);
	auto create_repository = [&](const string &prefix) {
		REQUIRE_NO_FAIL(connection.Query(
		    StringUtil::Format("CREATE OR REPLACE EXTENSION REPOSITORY my_repo WITH PREFIX '%s' USING PUBLIC KEY '%s'",
		                       prefix, PUBLIC_KEY)));
	};

	auto update = [&]() {
		provider->state->observed_if_none_match.clear();
		REQUIRE_NO_FAIL(connection.Query("UPDATE EXTENSIONS"));
		REQUIRE(!provider->state->request_urls.empty());
		auto url = provider->state->request_urls.back();
		auto scheme_end = url.find("://");
		REQUIRE(scheme_end != string::npos);
		return url.substr(scheme_end + 3);
	};
	create_repository("http://old.test/repo");
	REQUIRE_NO_FAIL(connection.Query("INSTALL loadable_extension_demo FROM my_repo"));

	// the repository still points where the extension came from: the etag is sent
	auto url = update();
	CHECK(StringUtil::StartsWith(url, "old.test/repo/"));
	CHECK(provider->state->observed_if_none_match == "mock-etag");

	// the repository moved: the etag of the old url is not sent, so the new binary is downloaded
	create_repository("http://new.test/repo");
	url = update();
	CHECK(StringUtil::StartsWith(url, "new.test/repo/"));
	CHECK(provider->state->observed_if_none_match.empty());

	// the install info now records the new url, so the etag is sent again
	url = update();
	CHECK(StringUtil::StartsWith(url, "new.test/repo/"));
	CHECK(provider->state->observed_if_none_match == "mock-etag");

	TestDeleteDirectory(extension_directory);
	TestDeleteDirectory(repository_directory);
}

TEST_CASE("Completed HTTP failures keep the pooled client", "[http_transport_manager][http_single_attempt]") {
	auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED);
	auto manager = HTTPTransportManagerTestHelper::Create(provider, 1);
	auto session = HTTPTransportManagerTestHelper::CreateSession(*manager);
	auto &params = session.Parameters();
	params.retries = GENERATE(0, 1);
	params.retry_wait_ms = 0;
	GetRequestInfo request("http://mock.test/completed_error", HTTPHeaders(), params, nullptr, nullptr);
	request.automatic_retries = GENERATE(false, true);
	request.error_policy = GENERATE(HTTPErrorPolicy::THROW_ALL_ERRORS, HTTPErrorPolicy::THROW_REQUEST_ERRORS,
	                                HTTPErrorPolicy::RETURN_ERRORS);

	auto stop_reason = HTTPRetryStopReason::NONE;
	idx_t attempts = 1;
	SECTION("non-retryable HTTP failure") {
		provider->state->response_mode = MockResponseMode::HTTP_ERROR;
	}
	SECTION("exhausted HTTP retries") {
		provider->state->response_mode = MockResponseMode::RETRYABLE_HTTP_ERROR;
		if (request.automatic_retries) {
			stop_reason = HTTPRetryStopReason::RETRY_LIMIT;
			attempts += params.retries;
		}
	}
	SECTION("host quota refuses an HTTP retry") {
		provider->state->response_mode = MockResponseMode::RETRYABLE_HTTP_ERROR;
		auto quota = provider->GetRetryQuota(request.proto_host_port);
		REQUIRE(quota->TryAcquire(HTTPRetryQuota::INITIAL_CAPACITY));
		if (request.automatic_retries) {
			stop_reason = params.retries > 0 ? HTTPRetryStopReason::HOST_QUOTA : HTTPRetryStopReason::RETRY_LIMIT;
		}
	}

	if (request.error_policy != HTTPErrorPolicy::THROW_ALL_ERRORS) {
		auto response = session.Request(request);
		CHECK(response->retry_stop_reason == stop_reason);
		CHECK_FALSE(response->HasRequestError());
		CHECK_FALSE(response->Success());
		CHECK(StringUtil::Contains(response->GetDiagnostic(), "retry limit reached") == (attempts > 1));
	} else {
		REQUIRE_THROWS_MATCHES(
		    session.Request(request), std::exception,
		    ExceptionMatches(ExceptionType::HTTP,
		                     Catch::Contains(attempts > 1 ? "retry limit reached" : "Request returned HTTP")));
	}
	CHECK(provider->state->requests_started == attempts);
	CHECK(provider->state->live == 1);
	CHECK(HTTPTransportManagerTestHelper::IdleClients(*manager) == 1);
	auto created = provider->state->created.load();
	auto last_client = provider->state->request_client_ids.back();

	provider->state->response_mode = MockResponseMode::SUCCESS;
	auto response = session.Request(request);
	CHECK(response->Success());
	CHECK(response->retry_stop_reason == HTTPRetryStopReason::NONE);
	CHECK(provider->state->created == created);
	CHECK(provider->state->request_client_ids.back() == last_client);
}

TEST_CASE("Client-free requests report retry refusal", "[http_transport_manager][http_single_attempt]") {
	auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::CLIENT_FREE);
	auto manager = HTTPTransportManagerTestHelper::Create(provider, 1);
	auto session = HTTPTransportManagerTestHelper::CreateSession(*manager);
	auto &params = session.Parameters();
	params.retries = 1;
	params.retry_wait_ms = 0;
	GetRequestInfo request("http://mock.test/retry_refused", HTTPHeaders(), params, nullptr, nullptr);
	request.metrics.start_time = timestamp_t(1);
	request.metrics.duration_us = 1;
	request.metrics.time_to_first_byte_seconds = 1;
	request.metrics.response_body_bytes = 1;
	request.error_policy = GENERATE(HTTPErrorPolicy::THROW_ALL_ERRORS, HTTPErrorPolicy::THROW_REQUEST_ERRORS,
	                                HTTPErrorPolicy::RETURN_ERRORS);
	request.automatic_retries = GENERATE(false, true);
	auto quota = provider->GetRetryQuota(request.proto_host_port);
	const bool empty_quota = GENERATE(false, true);
	if (empty_quota) {
		REQUIRE(quota->TryAcquire(HTTPRetryQuota::INITIAL_CAPACITY));
	}
	const auto available = quota->Available();
	provider->state->response_mode = MockResponseMode::RETRYABLE_HTTP_ERROR;
	if (request.error_policy == HTTPErrorPolicy::THROW_ALL_ERRORS) {
		REQUIRE_THROWS_MATCHES(session.Request(request), std::exception,
		                       ExceptionMatches(ExceptionType::HTTP, Catch::Contains("HTTP 500")));
	} else {
		auto response = session.Request(request);
		CHECK_FALSE(response->Success());
		CHECK(response->retry_stop_reason == (!request.automatic_retries ? HTTPRetryStopReason::NONE
		                                      : empty_quota              ? HTTPRetryStopReason::HOST_QUOTA
		                                                                 : HTTPRetryStopReason::RETRY_LIMIT));
		CHECK(response->retry_note.empty() == !request.automatic_retries);
	}
	CHECK(provider->state->response_attempt == (request.automatic_retries && !empty_quota ? 2 : 1));
	if (!request.automatic_retries) {
		CHECK(quota->Available() == available);
	}
	CHECK_FALSE(request.metrics.start_time);
	CHECK_FALSE(request.metrics.duration_us);
	CHECK_FALSE(request.metrics.time_to_first_byte_seconds);
	CHECK_FALSE(request.metrics.response_body_bytes);
	CHECK(provider->state->created == 0);
	CHECK(HTTPTransportManagerTestHelper::OccupiedSlots(*manager) == 0);
}

TEST_CASE("Request execution failures still invalidate a pooled client",
          "[http_transport_manager][http_single_attempt]") {
	auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::SHARED);
	auto manager = HTTPTransportManagerTestHelper::Create(provider, 1);
	auto session = HTTPTransportManagerTestHelper::CreateSession(*manager);
	session.Parameters().retries = 1;
	session.Parameters().retry_wait_ms = 0;
	GetRequestInfo request("http://mock.test/execution_error", HTTPHeaders(), session.Parameters(), nullptr, nullptr);
	request.error_policy = GENERATE(HTTPErrorPolicy::THROW_ALL_ERRORS, HTTPErrorPolicy::THROW_REQUEST_ERRORS,
	                                HTTPErrorPolicy::RETURN_ERRORS);
	request.automatic_retries = GENERATE(false, true);
	// A previously healthy client must still be discarded on execution failure.
	REQUIRE(session.Request(request)->Success());

	SECTION("typed request error") {
		provider->state->response_mode = MockResponseMode::REQUEST_ERROR;
	}
	SECTION("null provider response") {
		provider->state->response_mode = MockResponseMode::NULL_RESPONSE;
	}
	SECTION("provider HTTP exception") {
		provider->state->request_callback = []() {
			HTTPResponse response(HTTPStatusCode::NotFound_404);
			throw HTTPException(response, "provider failure");
		};
	}

	if (request.error_policy == HTTPErrorPolicy::RETURN_ERRORS &&
	    provider->state->response_mode == MockResponseMode::REQUEST_ERROR) {
		auto response = session.Request(request);
		CHECK(response->HasRequestError());
		CHECK(response->GetRequestError().GetType() == HTTPRequestErrorType::UNKNOWN);
		CHECK(response->retry_stop_reason ==
		      (request.automatic_retries ? HTTPRetryStopReason::RETRY_LIMIT : HTTPRetryStopReason::NONE));
	} else {
		const bool provider_exception = bool(provider->state->request_callback);
		const auto message = provider_exception ? "provider failure"
		                     : provider->state->response_mode == MockResponseMode::REQUEST_ERROR
		                         ? "mock request error"
		                         : "HTTP provider returned no response";
		REQUIRE_THROWS_MATCHES(
		    session.Request(request), std::exception,
		    ExceptionMatches(provider_exception ? ExceptionType::HTTP : ExceptionType::IO, Catch::Contains(message)));
	}
	CHECK(provider->state->live == 0);
	CHECK(HTTPTransportManagerTestHelper::OccupiedSlots(*manager) == 0);
	auto created = provider->state->created.load();

	provider->state->response_mode = MockResponseMode::SUCCESS;
	provider->state->request_callback = nullptr;
	REQUIRE(session.Request(request)->Success());
	CHECK(provider->state->created == created + 1);
}

TEST_CASE("HTTP final error reporting preserves response metadata", "[http_transport_manager]") {
	MockHTTPUtil http(HTTPTransportReusePolicy::SHARED);
	HTTPParams params(http);
	params.retries = 0;
	GetRequestInfo request("http://mock.test/final_error", HTTPHeaders(), params, nullptr, nullptr);
	unique_ptr<HTTPClient> client = make_uniq<MockHTTPClient>(http.state, request.proto_host_port);
	client->Initialize(params);
	http.state->response_mode = MockResponseMode::HTTP_ERROR;
	auto message = CaptureExceptionMessage([&]() { http.Request(request, client); });
	CHECK(StringUtil::Contains(message, "\"exception_type\":\"HTTP\""));
	CHECK(StringUtil::Contains(message, "\"status_code\":\"404\""));
	CHECK(StringUtil::Contains(message, "\"reason\":\"Not Found\""));
	CHECK(StringUtil::Contains(message, "\"header_ETag\":\"mock-etag\""));

	http.state->response_mode = MockResponseMode::RETRYABLE_HTTP_ERROR;
	params.retries = 1;
	params.retry_wait_ms = 0;
	ErrorData retry_error(CaptureExceptionMessage([&]() { http.Request(request, client); }));
	CHECK(retry_error.ExtraInfo().at("reason") == "Internal Server Error (retry limit reached)");
	CHECK(retry_error.RawMessage() ==
	      "Request returned HTTP 500 for HTTP GET to 'http://mock.test/final_error' (retry limit reached)");
	params.retries = 0;

	request.error_policy = GENERATE(HTTPErrorPolicy::THROW_ALL_ERRORS, HTTPErrorPolicy::THROW_REQUEST_ERRORS,
	                                HTTPErrorPolicy::RETURN_ERRORS);
	const bool throw_all = request.error_policy == HTTPErrorPolicy::THROW_ALL_ERRORS;
	http.state->response_mode = throw_all ? MockResponseMode::SUCCESS : MockResponseMode::HTTP_ERROR;
	auto response = http.Request(request, client);
	CHECK(response->status == (throw_all ? HTTPStatusCode::OK_200 : HTTPStatusCode::NotFound_404));
	CHECK(response->GetHeaderValue("ETag") == "mock-etag");
	CHECK(response->retry_stop_reason == HTTPRetryStopReason::NONE);
}

TEST_CASE("HTTP request exceptions and null responses are terminal", "[http_transport_manager]") {
	MockHTTPUtil http(HTTPTransportReusePolicy::SHARED);
	HTTPParams params(http);
	params.retries = 1;
	params.retry_wait_ms = 0;
	params.retry_throttled_wait_ms = 0;
	GetRequestInfo request("http://mock.test/request_exception", HTTPHeaders(), params, nullptr, nullptr);
	request.error_policy = GENERATE(HTTPErrorPolicy::THROW_ALL_ERRORS, HTTPErrorPolicy::THROW_REQUEST_ERRORS,
	                                HTTPErrorPolicy::RETURN_ERRORS);
	string message;
	std::exception_ptr error;
	auto set_error = [&](const auto &exception) {
		message = exception.what();
		error = std::make_exception_ptr(exception);
	};

	SECTION("IO errors are terminal") {
		set_error(IOException("request failure"));
	}
	SECTION("retryable HTTP statuses in exceptions are terminal") {
		HTTPResponse response(HTTPStatusCode::ServiceUnavailable_503);
		response.headers.Append("Retry-After", "0");
		response.headers.Append("Retry-After", "1");
		response.headers.Append("retry-after", "2");
		auto http_error = HTTPException(response, "HTTP failure");
		ErrorData error_data(http_error);
		REQUIRE(error_data.ExtraInfo().at("header_Retry-After") == "0");
		REQUIRE(error_data.ExtraInfo().count("header_retry-after") == 0);
		set_error(http_error);
	}
	SECTION("non-retryable HTTP errors retain their response details") {
		HTTPResponse response(HTTPStatusCode::NotFound_404);
		response.body = "missing object";
		response.reason = "custom missing object diagnostic";
		response.headers.InsertIfAbsent("test-header", "test-value");
		auto http_error = HTTPException(response, "HTTP failure");
		ErrorData error_data(http_error);
		CHECK(error_data.ExtraInfo().at("reason") == response.reason);
		CHECK(error_data.ExtraInfo().at("response_body") == response.body);
		CHECK(error_data.ExtraInfo().at("status_code") == "404");
		CHECK(error_data.ExtraInfo().at("header_test-header") == "test-value");
		set_error(http_error);
	}
	SECTION("permission errors are terminal") {
		set_error(PermissionException("permission failure"));
	}
	SECTION("unstructured errors are terminal") {
		set_error(std::runtime_error("unstructured request failure"));
	}
	SECTION("serialized IO errors are terminal") {
		set_error(std::runtime_error(IOException("serialized request failure").what()));
	}
	SECTION("serialized HTTP errors are terminal") {
		HTTPResponse response(HTTPStatusCode::ServiceUnavailable_503);
		set_error(std::runtime_error(HTTPException(response, "serialized HTTP failure").what()));
	}
	SECTION("null responses are terminal") {
		message = IOException("HTTP provider returned no response for HTTP GET to '%s'", request.url).what();
	}

	idx_t attempts = 0;
	idx_t retries = 0;
	auto quota = http.GetRetryQuota(request.proto_host_port);
	unique_ptr<HTTPClient> client = make_uniq<MockHTTPClient>(http.state, request.proto_host_port);
	client->Initialize(params);
	http.state->response_sequence = {MockResponseMode::NULL_RESPONSE};
	http.state->request_callback = [&]() {
		attempts++;
		if (error) {
			std::rethrow_exception(error);
		}
	};
	http.state->create_callback = [&]() {
		retries++;
	};
	CHECK_THROWS_WITH(http.Request(request, client), message);
	CHECK(attempts == 1);
	CHECK(retries == 0);
	CHECK(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY);
}

TEST_CASE("HTTP retry client setup failures are terminal", "[http_transport_manager]") {
	MockHTTPUtil http(HTTPTransportReusePolicy::SHARED);
	HTTPParams params(http);
	params.retries = 2;
	params.retry_wait_ms = 0;
	HTTPRetryBudget budget(params);
	GetRequestInfo request("http://mock.test/retry_setup", HTTPHeaders(), params, nullptr, nullptr);
	request.retry_budget = budget;
	request.error_policy = GENERATE(HTTPErrorPolicy::THROW_ALL_ERRORS, HTTPErrorPolicy::THROW_REQUEST_ERRORS,
	                                HTTPErrorPolicy::RETURN_ERRORS);
	unique_ptr<HTTPClient> client = make_uniq<MockHTTPClient>(http.state, request.proto_host_port);
	client->Initialize(params);
	http.state->response_mode = MockResponseMode::RETRYABLE_HTTP_ERROR;
	const bool null_client = GENERATE(false, true);
	http.state->return_null_after_first = null_client;
	http.state->throw_on_create = !null_client;
	http.state->request_callback = [&]() {
		request.metrics.time_to_first_byte_seconds = 0;
		request.metrics.response_body_bytes = 7;
	};
	HTTPRequestMetrics previous;
	idx_t retries = 0;
	http.state->create_callback = [&]() {
		retries++;
		previous = request.metrics;
	};
	const auto type = null_client ? ExceptionType::INVALID_CONFIGURATION : ExceptionType::IO;
	const auto message = null_client ? "HTTP provider returned a null client during retry" : "mock create failure";
	REQUIRE_THROWS_MATCHES(http.Request(request, client), std::exception,
	                       ExceptionMatches(type, Catch::Contains(message)));
	CHECK(http.state->response_attempt == 1);
	CHECK(retries == 1);
	REQUIRE(previous.start_time);
	REQUIRE(previous.duration_us);
	CHECK(request.metrics.start_time == previous.start_time);
	CHECK(request.metrics.duration_us == previous.duration_us);
	CHECK(request.metrics.time_to_first_byte_seconds == 0);
	CHECK(request.metrics.response_body_bytes == 7);
	CHECK(http.state->live == 0);
	CHECK(budget.RetriesUsed() == 1);
	auto quota = http.GetRetryQuota(request.proto_host_port);
	CHECK(quota->Available() == HTTPRetryQuota::INITIAL_CAPACITY - HTTPRetryQuota::RETRY_COST);

	// Retry setup failed after admission, so the shared budget still includes that retry.
	idx_t attempts = 0;
	CHECK(budget.Run([&]() {
		attempts++;
		return HTTPRetryDecision::Retry();
	}) == HTTPRetryStopReason::RETRY_LIMIT);
	CHECK(attempts == 2);
}

TEST_CASE("A linked httplib client is the default HTTP provider", "[http_transport_manager]") {
	// statically linked extensions, such as httpfs, may replace the provider when they load
	DBConfig config;
	config.options.load_extensions = false;
	DuckDB db(nullptr, &config);
	Connection connection(db);
	auto &http_util = HTTPUtil::Get(*db.instance);
	bool linked = false;
	for (auto &entry : db.instance->config.linked_extensions) {
		linked = linked || entry.name == "httplib";
	}
	CHECK(http_util.GetName() == (linked ? "Built-In" : "none"));
	if (!linked) {
		return;
	}
	auto result = connection.Query("SELECT count(*) FROM duckdb_extensions() WHERE extension_name = 'httplib'");
	REQUIRE_NO_FAIL(*result);
	CHECK(CHECK_COLUMN(result, 0, {0}));
}

class NoClientHTTPUtil : public HTTPUtil {
public:
	string GetName() const override {
		return "none";
	}
	unique_ptr<HTTPClient> InitializeClient(HTTPParams &, const string &) override {
		return nullptr;
	}
};

TEST_CASE("Extension downloads without an HTTP client", "[http_transport_manager]") {
	auto extension_directory = TestCreatePath("http_transport_manager_no_client");
	TestDeleteDirectory(extension_directory);
	DBConfig config;
	config.SetOptionByName("extension_directory", extension_directory);
	DuckDB db(nullptr, &config);
	Connection connection(db);
	db.instance->config.SetHTTPUtil(make_shared_ptr<NoClientHTTPUtil>());

	ExtensionInstallOptions options;
	options.force_install = true;
	const string extension_url = "http://mock.test/no_client.duckdb_extension";
	auto error = CaptureExceptionMessage(
	    [&]() { ExtensionHelper::InstallExtension(*connection.context, extension_url, options); });
	CHECK(StringUtil::Contains(error, "HTTP provider 'none' has no HTTP client"));
	CHECK(StringUtil::Contains(error, extension_url));
	CHECK(StringUtil::Contains(error, "ENABLE_BUILTIN_HTTPLIB=ON"));
	TestDeleteDirectory(extension_directory);
}

TEST_CASE("HTTP transport manager enforces enable_external_access", "[http_transport_manager]") {
	auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::EPHEMERAL);

	// with external access enabled (the default), the request goes through to the provider
	{
		DuckDB db(nullptr);
		db.instance->config.SetHTTPUtil(provider);
		auto &manager = db.instance->config.GetHTTPTransportManager();
		auto session = manager.CreateSession(*db.instance, "https://example.com/");
		REQUIRE(RunManagedRequest(session, session.Parameters(), "https://example.com/"));
	}

	// with external access disabled, the request is rejected before it is sent, even though it does not go through
	// the file system
	{
		DuckDB db(nullptr);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("SET enable_external_access=false"));
		db.instance->config.SetHTTPUtil(provider);
		auto &manager = db.instance->config.GetHTTPTransportManager();
		auto session = manager.CreateSession(*db.instance, "https://example.com/");
		CHECK_THROWS_WITH(RunManagedRequest(session, session.Parameters(), "https://example.com/"),
		                  Catch::Contains("file system operations are disabled by configuration"));
	}

	// a caller that performs its own access control (e.g. extension installation) can skip the check
	{
		DuckDB db(nullptr);
		Connection con(db);
		REQUIRE_NO_FAIL(con.Query("SET enable_external_access=false"));
		db.instance->config.SetHTTPUtil(provider);
		auto &manager = db.instance->config.GetHTTPTransportManager();
		auto session = manager.CreateSession(*db.instance, "https://example.com/");
		auto &params = session.Parameters();
		params.skip_external_access_check = true;
		REQUIRE(RunManagedRequest(session, params, "https://example.com/"));
	}
}

TEST_CASE("Extension downloads respect enable_external_access", "[http_transport_manager]") {
	auto extension_directory = TestCreatePath("http_transport_manager_external_access");
	TestDeleteDirectory(extension_directory);
	TestCreateDirectory(extension_directory);
	DBConfig config;
	config.SetOptionByName("extension_directory", extension_directory);
	DuckDB db(nullptr, &config);
	Connection connection(db);
	auto provider = make_shared_ptr<MockHTTPUtil>(HTTPTransportReusePolicy::EPHEMERAL);
	db.instance->config.SetHTTPUtil(provider);
	REQUIRE_NO_FAIL(
	    connection.Query("SET allowed_directories=['" + extension_directory + "', 'http://mock.test/allowed/']"));
	REQUIRE_NO_FAIL(connection.Query("SET enable_external_access=false"));

	// returns whether the install was denied by the access check
	auto install_denied = [&](const string &url) {
		ExtensionInstallOptions options;
		options.force_install = true;
		auto error =
		    CaptureExceptionMessage([&]() { ExtensionHelper::InstallExtension(*connection.context, url, options); });
		return StringUtil::Contains(error, "Cannot download extension");
	};
	auto requested = [&](const string &url) {
		auto &paths = provider->state->initialized_paths;
		return std::find(paths.begin(), paths.end(), url) != paths.end();
	};

	SECTION("urls outside of allowed_directories are rejected before any request is made") {
		const vector<string> rejected_urls {"http://mock.test/ext.duckdb_extension",
		                                    "http://mock.test/allowed_not/ext.duckdb_extension",
		                                    "http://extensions.duckdb.org.mock.test/ext.duckdb_extension",
		                                    "http://mock.test/extensions.duckdb.org/ext.duckdb_extension",
		                                    "http://extensions.duckdb.org@mock.test/ext.duckdb_extension",
		                                    "http://mock.test/allowed/../ext.duckdb_extension",
		                                    "http://mock.test/allowed/%2E%2E/ext.duckdb_extension"};
		for (auto &url : rejected_urls) {
			CHECK(install_denied(url));
		}
		CHECK(provider->state->initialized_paths.empty());
	}
	SECTION("a custom repository outside of allowed_directories is rejected") {
		REQUIRE_NO_FAIL(connection.Query("SET custom_extension_repository='http://mock.test/repository'"));
		auto result = connection.Query("INSTALL ext");
		REQUIRE(result->HasError());
		CHECK(result->GetErrorType() == ExceptionType::PERMISSION);
		result = connection.Query("INSTALL ext FROM 'http://mock.test/repository'");
		REQUIRE(result->HasError());
		CHECK(result->GetErrorType() == ExceptionType::PERMISSION);
		CHECK(provider->state->initialized_paths.empty());
	}
	SECTION("urls inside allowed_directories are requested") {
		const string url = "http://mock.test/allowed/ext.duckdb_extension";
		CHECK(!install_denied(url));
		CHECK(requested(url));
	}
	SECTION("the official repositories are requested") {
		const vector<string> official_urls {"http://extensions.duckdb.org/v/osx/ext.duckdb_extension",
		                                    "http://community-extensions.duckdb.org/v/osx/ext.duckdb_extension",
		                                    "http://extensions.duckdb-backup.org/v/osx/ext.duckdb_extension"};
		for (auto &url : official_urls) {
			CHECK(!install_denied(url));
			CHECK(requested(url));
		}
	}
	TestDeleteDirectory(extension_directory);
}

} // namespace duckdb
