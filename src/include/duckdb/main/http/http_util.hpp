//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/http/http_util.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/types.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/encryption_state.hpp"
#include "duckdb/common/enums/http_status_code.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/time_point.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/main/http/http_retry_budget.hpp"
#include <exception>
#include <functional>

namespace duckdb {
class DatabaseInstance;
class Logger;
class HTTPUtil;
class HTTPRetryBudget;
class HTTPTransportManager;
class HTTPTransportManagerState;
class Context;
struct FileLookupInfo;

struct HTTPParams {
	explicit HTTPParams(HTTPUtil &http_util) : http_util(http_util) {
	}
	virtual ~HTTPParams();

	static constexpr uint64_t DEFAULT_TIMEOUT_SECONDS = 30; // 30 sec
	static constexpr uint64_t DEFAULT_RETRIES = 3;
	static constexpr uint64_t DEFAULT_RETRY_WAIT_MS = 100;
	static constexpr float DEFAULT_RETRY_BACKOFF = 4;
	static constexpr bool DEFAULT_KEEP_ALIVE = true;

	uint64_t timeout = DEFAULT_TIMEOUT_SECONDS; // seconds component of a timeout
	uint64_t timeout_usec = 0;                  // usec component of a timeout
	uint64_t retries = DEFAULT_RETRIES;
	uint64_t retry_wait_ms = DEFAULT_RETRY_WAIT_MS;
	float retry_backoff = DEFAULT_RETRY_BACKOFF;
	//! Whether the host's retry quota may refuse a throttled retry (http_retry_quota_throttled)
	bool retry_quota_throttled = true;
	//! Smallest base wait of the back-off between throttled retries (http_retry_throttled_wait_ms)
	uint64_t retry_throttled_wait_ms = 0;
	bool keep_alive = DEFAULT_KEEP_ALIVE;
	bool follow_location = true;
	bool override_verify_ssl = false;
	bool verify_ssl = true;
	//! When set, the caller has already checked the url against the file access settings, so the central check in
	//! HTTPUtil::Request is skipped (used by extension installation, which also allows the official repositories)
	bool skip_external_access_check = false;
	//! The path the request accesses, for file systems that map their own paths onto HTTP urls (e.g. s3://bucket/key).
	//! When set, the file access settings are checked against it instead of the url
	string access_path;

	string http_proxy;
	idx_t http_proxy_port = 0;
	string http_proxy_username;
	string http_proxy_password;
	unordered_map<string, string> extra_headers;
	HTTPUtil &http_util;
	shared_ptr<Logger> logger;

public:
	void Initialize(Context &context);
	DUCKDB_API idx_t GetTransportReuseDomain() const;
	//! Require server certificate verification for the requests made with these parameters, whatever the settings and
	//! secrets they were initialized from said. The provider recaptures its connection-reuse domain from the new values
	DUCKDB_API void RequireServerCertificateVerification();

	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}

protected:
	//! Adds a provider-specific partition to the manager's reuse key.
	DUCKDB_API void SetTransportReuseDomain(idx_t transport_reuse_domain);

private:
	friend class HTTPUtil;
	friend class HTTPTransportManager;

	bool ShouldRedactLogs() const;

	//! Borrowed database.
	optional_ptr<DatabaseInstance> db;
	//! Manager borrowed from the owning DatabaseInstance.
	optional_ptr<HTTPTransportManager> transport_manager;
	//! Provider publication captured by the creating manager session.
	optional_ptr<HTTPTransportManagerState> transport_state;
	//! Manager-issued identity used for session-local reuse.
	idx_t transport_session_id = DConstants::INVALID_INDEX;
	//! Provider-issued identity for transport-compatible parameters.
	idx_t transport_reuse_domain = 0;
};

struct SignatureV4Params {
	string canonical_request;
	string credential_scope;
	string region;
	string service;
	string secret_access_key;
	string date_now;
	string datetime_now;
};

enum class RequestType : uint8_t {
	GET_REQUEST,
	PUT_REQUEST,
	HEAD_REQUEST,
	DELETE_REQUEST,
	POST_REQUEST,
	OPTIONS_REQUEST,
	PATCH_REQUEST
};

enum class HTTPClientCachePolicy : uint8_t { DEFAULT, BYPASS_CACHE };

struct HTTPClientInitializationOptions {
	HTTPClientCachePolicy cache_policy = HTTPClientCachePolicy::DEFAULT;
};

struct HTTPHeaders {
	using header_values_t = vector<string>;
	using header_map_t = multimap<string, string, CaseInsensitiveStringCompare>;

public:
	HTTPHeaders() = default;
	explicit HTTPHeaders(DatabaseInstance &db);
	// Out-of-line so the symbol is emitted/exported for loadable (WASM side-module) extensions.
	DUCKDB_API ~HTTPHeaders();

	//! Insert only if the name is absent.
	void InsertIfAbsent(string key, string value);
	[[deprecated("Use InsertIfAbsent instead")]] void Insert(string key, string value);
	//! Append another field line without combining its value.
	void Append(string key, string value);
	//! Replace all field lines with this name.
	void Set(string key, string value);
	//! Remove all field lines with this name.
	void RemoveAll(const string &key);
	bool HasHeader(const string &key) const;
	//! Return the first field value.
	string GetHeaderValue(const string &key) const;
	header_values_t GetHeaderValues(const string &key) const;

	//! Iteration visits every field line, in insertion order for each name.
	header_map_t::iterator begin() { // NOLINT: match stl API
		return headers.begin();
	}
	header_map_t::iterator end() { // NOLINT: match stl API
		return headers.end();
	}
	header_map_t::const_iterator begin() const { // NOLINT: match stl API
		return headers.begin();
	}
	header_map_t::const_iterator end() const { // NOLINT: match stl API
		return headers.end();
	}
	header_map_t::const_iterator cbegin() const { // NOLINT: match stl API
		return headers.begin();
	}
	header_map_t::const_iterator cend() const { // NOLINT: match stl API
		return headers.end();
	}

private:
	header_map_t headers;
};

enum class HTTPRequestErrorType : uint8_t {
	//! No request failure
	NONE,
	//! Unclassified request failure, not necessarily a transport failure
	UNKNOWN,
	//! Connecting or transferring took too long
	TIMEOUT,
	//! Resolving or connecting to the host or proxy failed
	CONNECT,
	//! The TLS handshake or peer certificate verification failed
	TLS,
	//! Known transport failure not classified as TIMEOUT, CONNECT or TLS
	TRANSPORT
};

class HTTPRequestError {
public:
	HTTPRequestError() = default;
	DUCKDB_API HTTPRequestError(HTTPRequestErrorType type, string message);

public:
	HTTPRequestErrorType GetType() const {
		return type;
	}
	const string &GetMessage() const {
		return message;
	}
	DUCKDB_API string ToString() const;

private:
	HTTPRequestErrorType type = HTTPRequestErrorType::NONE;
	string message;
};

struct HTTPResponse {
	explicit HTTPResponse(HTTPStatusCode code);
	// Out-of-line so the symbol is emitted/exported for loadable (WASM side-module) extensions.
	DUCKDB_API ~HTTPResponse();

	HTTPStatusCode status;
	string url;
	string body;
	//! True if BUFFER_BOUNDED discarded body bytes.
	bool body_truncated = false;
	//! True if a response callback requested STOP.
	bool stopped_by_callback = false;
	HTTPRequestError request_error;
	//! Set by core when the request's retry loop returns. Outer loops have their own stop reason.
	HTTPRetryStopReason retry_stop_reason = HTTPRetryStopReason::NONE;
	//! Formatted diagnostic suffix supplied by the retry-loop owner during finalization.
	string retry_note;
	//! Server reason phrase or a provider-supplied HTTP status description.
	string reason;
	HTTPHeaders headers;

public:
	bool HasHeader(const string &key) const;
	string GetHeaderValue(const string &key) const;

	//! True for 2xx or 304 responses without a request error.
	//! The body may be incomplete if delivery was stopped.
	bool Success() const;

	bool HasRequestError() const;
	const HTTPRequestError &GetRequestError() const;
	//! Format the request error or status message, falling back to the HTTP status description.
	string GetDiagnostic() const;

	bool ShouldRetry() const;
};

enum class HTTPErrorPolicy : uint8_t {
	//! Throw for any final failure.
	THROW_ALL_ERRORS,
	//! Return completed HTTP responses, throw for typed request errors.
	THROW_REQUEST_ERRORS,
	//! Return both HTTP failures and typed request errors.
	RETURN_ERRORS
};

enum class HTTPResponseAction : uint8_t {
	//! Continue delivery through the registered callbacks, buffering the full body if no content callback is set.
	CONTINUE,
	//! Buffer the entire current chunk and remaining body in HTTPResponse::body without further content callbacks.
	BUFFER,
	//! Stop delivery without retrying this response.
	STOP,
	//! Like BUFFER, but discard bytes beyond the first 64 KiB of the buffered portion.
	BUFFER_BOUNDED
};

//! Measurements for one attempt, not totals across retries. Absent means unknown.
struct HTTPRequestMetrics {
	//! Wall-clock dispatch start.
	optional<timestamp_t> start_time;
	//! Monotonic dispatch duration including callbacks, excluding client acquisition and retry backoff.
	optional<int64_t> duration_us;
	//! Seconds from the provider's transfer start to the first response byte.
	optional<double> time_to_first_byte_seconds;
	//! Selected response body bytes observed by the transport, including bytes discarded during delivery.
	optional<idx_t> response_body_bytes;
};

struct BaseRequest {
	BaseRequest(
	    RequestType type, const string &url, const HTTPHeaders &headers, HTTPParams &params,
	    std::function<HTTPResponseAction(const HTTPResponse &response)> response_headers_handler = nullptr,
	    std::function<HTTPResponseAction(const_data_ptr_t data, idx_t data_length)> response_content_handler = nullptr);
	// Out-of-line so the symbol is emitted/exported for loadable (WASM side-module) extensions.
	// Non-virtual on purpose: these types carry no vtable and are only destroyed as their concrete
	// stack type, so keeping the dtor non-virtual preserves object layout / ABI.
	DUCKDB_API ~BaseRequest();

	RequestType type;
	string url;
	string path;
	string proto_host_port;
	HTTPHeaders headers;
	HTTPParams &params;
	//! Final failure reporting after retries. Exceptions from execution always propagate.
	HTTPErrorPolicy error_policy = HTTPErrorPolicy::THROW_ALL_ERRORS;
	//! Allow automatic retries under core's default policy.
	bool automatic_retries = true;
	//! Borrowed operation-local budget; it must outlive all participating requests.
	optional_ptr<HTTPRetryBudget> retry_budget;
	//! Callback support depends on the provider and request method.
	//! Optional callback invoked with response headers before body delivery.
	//! The response is borrowed until the callback returns.
	std::function<HTTPResponseAction(const HTTPResponse &response)> response_headers_handler;
	//! Optional body callback. The bytes are borrowed until the callback returns.
	std::function<HTTPResponseAction(const_data_ptr_t data, idx_t data_length)> response_content_handler;

	HTTPRequestMetrics metrics;
	//! Request body size in bytes (the Content-Length we send). Only set for PUT/POST/PATCH.
	idx_t request_body_length = 0;

	template <class TARGET>
	TARGET &Cast() {
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		return reinterpret_cast<const TARGET &>(*this);
	}

	//! Deliver final response headers before body bytes. Returns false to stop delivery.
	DUCKDB_API bool OnResponseHeaders(unique_ptr<HTTPResponse> response) noexcept;
	//! Deliver content chunks according to the response-local routing. Returns false to stop delivery.
	DUCKDB_API bool OnResponseContent(const_data_ptr_t data, idx_t data_length) noexcept;
	//! Finish after the transport returns, rethrowing any callback exception.
	DUCKDB_API unique_ptr<HTTPResponse> FinalizeResponse(HTTPRequestError error = {});

	static HTTPHeaders MergeHeaders(const HTTPHeaders &headers, HTTPParams &params) {
		HTTPHeaders result = headers;
		for (const auto &header : params.extra_headers) {
			result.InsertIfAbsent(header.first, header.second);
		}
		return result;
	}

private:
	friend class HTTPUtil;
	friend class HTTPClient;

	void ResetAttemptState();

	struct ResponseDelivery {
		bool
		OnHeaders(unique_ptr<HTTPResponse> response, const string &url,
		          const std::function<HTTPResponseAction(const HTTPResponse &)> &response_headers_handler) noexcept;
		bool
		OnContent(const_data_ptr_t data, idx_t data_length,
		          const std::function<HTTPResponseAction(const_data_ptr_t, idx_t)> &response_content_handler) noexcept;
		void Reset();
		unique_ptr<HTTPResponse> Finalize(HTTPRequestError error, const string &url);

		bool CallbackStopped() const {
			return callback_stopped;
		}

	private:
		void ApplyAction(HTTPResponseAction action);

	private:
		unique_ptr<HTTPResponse> delivery_response;
		//! Once selected, core buffering lasts until the next attempt, without changing callback registration.
		HTTPResponseAction buffer_action = HTTPResponseAction::CONTINUE;
		bool callback_stopped = false;
		std::exception_ptr callback_exception;
	};

	//! Per-attempt delivery state, sends on the same request must not overlap.
	ResponseDelivery response_delivery;
};

struct GetRequestInfo : public BaseRequest {
	GetRequestInfo(const string &url, const HTTPHeaders &headers, HTTPParams &params,
	               std::function<HTTPResponseAction(const HTTPResponse &response)> response_headers_handler_p = nullptr,
	               std::function<HTTPResponseAction(const_data_ptr_t data, idx_t data_length)>
	                   response_content_handler_p = nullptr)
	    : BaseRequest(RequestType::GET_REQUEST, url, headers, params, std::move(response_headers_handler_p),
	                  std::move(response_content_handler_p)) {
	}

	DUCKDB_API ~GetRequestInfo();
};

struct PutRequestInfo : public BaseRequest {
	PutRequestInfo(const string &path, const HTTPHeaders &headers, HTTPParams &params, const_data_ptr_t buffer_in,
	               idx_t buffer_in_len, const string &content_type)
	    : BaseRequest(RequestType::PUT_REQUEST, path, headers, params), buffer_in(buffer_in),
	      buffer_in_len(buffer_in_len), content_type(content_type) {
		request_body_length = buffer_in_len;
	}
	DUCKDB_API ~PutRequestInfo();

	const_data_ptr_t buffer_in;
	idx_t buffer_in_len;
	string content_type;
};

struct HeadRequestInfo : public BaseRequest {
	HeadRequestInfo(const string &path, const HTTPHeaders &headers, HTTPParams &params)
	    : BaseRequest(RequestType::HEAD_REQUEST, path, headers, params) {
	}
	DUCKDB_API ~HeadRequestInfo();
};

struct DeleteRequestInfo : public BaseRequest {
	DeleteRequestInfo(const string &path, const HTTPHeaders &headers, HTTPParams &params)
	    : BaseRequest(RequestType::DELETE_REQUEST, path, headers, params) {
	}
	DUCKDB_API ~DeleteRequestInfo();
};

struct OptionsRequestInfo : public BaseRequest {
	OptionsRequestInfo(const string &path, const HTTPHeaders &headers, HTTPParams &params)
	    : BaseRequest(RequestType::OPTIONS_REQUEST, path, headers, params) {
	}
};

struct PostRequestInfo : public BaseRequest {
	PostRequestInfo(const string &path, const HTTPHeaders &headers, HTTPParams &params, const_data_ptr_t buffer_in,
	                idx_t buffer_in_len)
	    : BaseRequest(RequestType::POST_REQUEST, path, headers, params), buffer_in(buffer_in),
	      buffer_in_len(buffer_in_len) {
		request_body_length = buffer_in_len;
	}

	DUCKDB_API ~PostRequestInfo();

	const_data_ptr_t buffer_in;
	idx_t buffer_in_len;
	//! Used to send a GET request with a body (non-standard but supported by some servers)
	bool send_post_as_get_request = false;
};

struct PatchRequestInfo : public BaseRequest {
	PatchRequestInfo(const string &path, const HTTPHeaders &headers, HTTPParams &params, const_data_ptr_t buffer_in,
	                 idx_t buffer_in_len, const string &content_type)
	    : BaseRequest(RequestType::PATCH_REQUEST, path, headers, params), buffer_in(buffer_in),
	      buffer_in_len(buffer_in_len), content_type(content_type) {
		request_body_length = buffer_in_len;
	}
	DUCKDB_API ~PatchRequestInfo();

	const_data_ptr_t buffer_in;
	idx_t buffer_in_len;
	string content_type;
};

class HTTPClient {
public:
	HTTPClient() = default;
	explicit HTTPClient(const string &proto_host_port) : base_url(proto_host_port) {
	}
	virtual ~HTTPClient() = default;
	//! Apply all request-local settings before use, including clearing absent credentials.
	virtual void Initialize(HTTPParams &http_params) = 0;
	//! Additional provider-specific compatibility check for managed reuse; defaults to false.
	//! Must account for connection-affecting state not represented by HTTPTransportConfig.
	DUCKDB_API virtual bool CanReuse(const HTTPParams &http_params) const;

protected:
	//! Request methods must return a response or throw, never null.
	//! Report transport failures through HTTPResponse::request_error.
	//! Providers using OnResponseHeaders/OnResponseContent must stop when either returns false.
	//! Complete event delivery with FinalizeResponse after the transport returns.
	//! Only cancellation caused by that stop may be omitted from the returned request error.
	virtual unique_ptr<HTTPResponse> Get(GetRequestInfo &info) = 0;
	virtual unique_ptr<HTTPResponse> Put(PutRequestInfo &info) = 0;
	virtual unique_ptr<HTTPResponse> Head(HeadRequestInfo &info) = 0;
	virtual unique_ptr<HTTPResponse> Delete(DeleteRequestInfo &info) = 0;
	virtual unique_ptr<HTTPResponse> Post(PostRequestInfo &info) = 0;
	virtual unique_ptr<HTTPResponse> Options(OptionsRequestInfo &info) = 0;
	//! Defaults to NotImplemented so providers that predate PATCH keep compiling.
	DUCKDB_API virtual unique_ptr<HTTPResponse> Patch(PatchRequestInfo &info);

public:
	//! Remove request-local credentials, headers, callbacks and borrowed state before pooling.
	//! Throw if cleanup cannot make the client reusable; the manager will destroy it.
	virtual void Cleanup() {};

	//! Reset response delivery and metrics, then time one dispatch to the provider, including exceptions.
	unique_ptr<HTTPResponse> Request(BaseRequest &request);

	const string &GetBaseUrl() const {
		return base_url;
	}

private:
	//! The base URL (scheme + host + port) this client was created for
	const string base_url;
};

enum class HTTPTransportReusePolicy : uint8_t {
	//! Requests do not use an HTTPClient and do not consume manager capacity.
	CLIENT_FREE,
	//! Each request uses a bounded client that is destroyed after the request.
	EPHEMERAL,
	//! Compatible clients may be reused only by their creating session.
	SESSION_LOCAL,
	//! Compatible clients may be reused across sessions in one DatabaseInstance.
	SHARED
};

class HTTPUtil {
	friend class HTTPTransportManager;

public:
	HTTPUtil();
	virtual ~HTTPUtil() = default;
	// disable copy constructors
	HTTPUtil(const HTTPUtil &other) = delete;
	HTTPUtil &operator=(const HTTPUtil &) = delete;

	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}

public:
	static HTTPUtil &Get(DatabaseInstance &db);

	virtual string GetName() const;
	//! Defaults to EPHEMERAL. Reuse requires the CanReuse, Initialize and Cleanup contracts.
	DUCKDB_API virtual HTTPTransportReusePolicy GetTransportReusePolicy() const;

	virtual unique_ptr<HTTPParams> InitializeParameters(DatabaseInstance &db, const string &path);
	virtual unique_ptr<HTTPParams> InitializeParameters(ClientContext &context, const string &path);
	virtual unique_ptr<HTTPParams> InitializeParameters(Context &context, optional_ptr<FileLookupInfo> info);

	virtual unique_ptr<HTTPClient> InitializeClient(HTTPParams &http_params, const string &proto_host_port);
	DUCKDB_API virtual unique_ptr<HTTPClient> InitializeClientExtended(HTTPParams &http_params,
	                                                                   const string &proto_host_port,
	                                                                   const HTTPClientInitializationOptions &options);

	//! Close a client — implementations may cache it for reuse
	virtual void CloseClient(unique_ptr<HTTPClient> &&client);

	//! Perform a checked request. When automatic_retries is enabled, retry eligible methods and responses.
	//! Exceptions and null provider responses are terminal.
	unique_ptr<HTTPResponse> Request(BaseRequest &request);
	unique_ptr<HTTPResponse> Request(BaseRequest &request, unique_ptr<HTTPClient> &client);

	virtual void LogRequest(BaseRequest &request, optional_ptr<HTTPResponse> response);
	//! Runs before every attempt with its 1-based number and maximum attempts, e.g. to tag headers.
	DUCKDB_API virtual void PrepareAttempt(BaseRequest &request, idx_t attempt, idx_t max_attempts);
	//! Retry quota shared by all requests of this provider against one host.
	DUCKDB_API shared_ptr<HTTPRetryQuota> GetRetryQuota(const string &proto_host_port);
	//! Whether a received status is worth retrying: 408, 418, 429 and the server errors that can clear up.
	DUCKDB_API static bool IsRetryableStatus(HTTPStatusCode status);
	//! Hosts remembered for retry quotas; past this the host unused for longest makes room.
	static constexpr idx_t MAX_RETRY_QUOTAS = 1024;

	//! Whether replaying this request is safe. POST and PATCH are the methods we cannot assume are idempotent.
	DUCKDB_API static bool IsIdempotent(RequestType type);

	static void ParseHTTPProxyHost(string &proxy_value, string &hostname_out, idx_t &port_out, idx_t default_port = 80);
	static void DecomposeURL(const string &url, string &path_out, string &proto_host_port_out);
	static HTTPStatusCode ToStatusCode(int32_t status_code);
	static string GetStatusMessage(HTTPStatusCode status);
	static bool IsHTTPProtocol(const string &url);
	static void BumpToSecureProtocol(string &url);
	static string CreateSignatureV4(EncryptionUtil &encryption_util, const SignatureV4Params &sig_params);

protected:
	//! Perform one unchecked attempt. Request handles access checks, retries and final error reporting.
	virtual unique_ptr<HTTPResponse> SendRequest(BaseRequest &request, unique_ptr<HTTPClient> &client);

private:
	//! Execute without final error reporting so the manager can decide whether to retain the client.
	unique_ptr<HTTPResponse> ExecuteRequest(BaseRequest &request, unique_ptr<HTTPClient> &client);
	static unique_ptr<HTTPResponse> ExecuteRequestWithRetry(const std::function<unique_ptr<HTTPResponse>()> &on_request,
	                                                        BaseRequest &request,
	                                                        const std::function<void()> &retry_cb);
	static void ApplyErrorPolicy(const BaseRequest &request, const HTTPResponse &response);

	unique_ptr<HTTPClient> InitializeClientWithPolicy(BaseRequest &request, HTTPClientCachePolicy cache_policy);
	unique_ptr<HTTPResponse> SendRequestOnce(BaseRequest &request, HTTPClient &client);

private:
	//! Protects retry_quotas.
	mutex retry_quota_lock;
	//! Per-host retry quotas, created on first use; budgets keep theirs alive across an eviction.
	unordered_map<string, shared_ptr<HTTPRetryQuota>> retry_quotas;
};
} // namespace duckdb
