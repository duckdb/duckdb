#include "duckdb/main/context.hpp"
#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/exception/http_exception.hpp"
#include "duckdb/common/hash_functions.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/database_file_system.hpp"
#include "duckdb/main/http/http_util.hpp"
#include "duckdb/common/file_lookup_info.hpp"
#include "duckdb/main/http/http_retry_budget.hpp"
#include "duckdb/main/settings/http.hpp"

namespace duckdb {

static constexpr idx_t MAX_BOUNDED_BODY_SIZE = 65536;

HTTPParams::~HTTPParams() {
}

bool HTTPParams::ShouldRedactLogs() const {
	return !db || Settings::Get<RedactHttpLogsSetting>(*db);
}

idx_t HTTPParams::GetTransportReuseDomain() const {
	return transport_reuse_domain;
}

void HTTPParams::SetTransportReuseDomain(idx_t transport_reuse_domain_p) {
	transport_reuse_domain = transport_reuse_domain_p;
}

void HTTPParams::RequireServerCertificateVerification() {
	override_verify_ssl = true;
	verify_ssl = true;
	// the domain captured at initialization described the unforced parameters; a provider recaptures a cleared one
	transport_reuse_domain = 0;
}

HTTPHeaders::HTTPHeaders(DatabaseInstance &db) {
	Append("User-Agent", StringUtil::Format("%s %s", db.config.UserAgent(), DuckDB::SourceID()));
}

HTTPHeaders::~HTTPHeaders() = default;

void HTTPHeaders::Insert(string key, string value) {
	InsertIfAbsent(std::move(key), std::move(value));
}

void HTTPHeaders::InsertIfAbsent(string key, string value) {
	if (!HasHeader(key)) {
		Append(std::move(key), std::move(value));
	}
}

void HTTPHeaders::Append(string key, string value) {
	headers.emplace(std::move(key), std::move(value));
}

void HTTPHeaders::Set(string key, string value) {
	RemoveAll(key);
	Append(std::move(key), std::move(value));
}

void HTTPHeaders::RemoveAll(const string &key) {
	headers.erase(key);
}

bool HTTPHeaders::HasHeader(const string &key) const {
	return headers.find(key) != headers.end();
}

string HTTPHeaders::GetHeaderValue(const string &key) const {
	auto range = headers.equal_range(key);
	if (range.first == range.second) {
		throw InternalException("Header value not found");
	}
	return range.first->second;
}

HTTPHeaders::header_values_t HTTPHeaders::GetHeaderValues(const string &key) const {
	auto range = headers.equal_range(key);
	if (range.first == range.second) {
		throw InternalException("Header value not found");
	}
	header_values_t values;
	for (auto it = range.first; it != range.second; ++it) {
		values.push_back(it->second);
	}
	return values;
}

HTTPRequestError::HTTPRequestError(HTTPRequestErrorType type_p, string message_p)
    : type(type_p), message(std::move(message_p)) {
	if (type == HTTPRequestErrorType::NONE) {
		throw InternalException("HTTP request errors require a non-NONE error type");
	}
}

string HTTPRequestError::ToString() const {
	if (type == HTTPRequestErrorType::NONE) {
		return string();
	}
	auto name = EnumUtil::ToString(type);
	return message.empty() ? name : name + ": " + message;
}

HTTPResponse::HTTPResponse(HTTPStatusCode code) : status(code) {
}

HTTPResponse::~HTTPResponse() = default;

bool HTTPResponse::HasHeader(const string &key) const {
	return headers.HasHeader(key);
}

string HTTPResponse::GetHeaderValue(const string &key) const {
	return headers.GetHeaderValue(key);
}

bool HTTPResponse::Success() const {
	const auto code = static_cast<uint16_t>(status);
	return !HasRequestError() && ((code >= 200 && code < 300) || status == HTTPStatusCode::NotModified_304);
}

bool HTTPResponse::HasRequestError() const {
	return request_error.GetType() != HTTPRequestErrorType::NONE;
}

const HTTPRequestError &HTTPResponse::GetRequestError() const {
	return request_error;
}

string HTTPResponse::GetDiagnostic() const {
	if (HasRequestError()) {
		return request_error.ToString();
	}
	return reason.empty() ? HTTPUtil::GetStatusMessage(status) : reason;
}

HTTPUtil::HTTPUtil() {
}

HTTPUtil &HTTPUtil::Get(DatabaseInstance &db) {
	return db.config.GetHTTPUtil();
}

string HTTPUtil::GetName() const {
	return "none";
}

HTTPTransportReusePolicy HTTPUtil::GetTransportReusePolicy() const {
	return HTTPTransportReusePolicy::EPHEMERAL;
}

bool HTTPResponse::ShouldRetry() const {
	if (HasRequestError()) {
		// request errors are eligible for retry
		return true;
	}
	// Service-specific response bodies belong to the consumer's retry policy.
	return HTTPUtil::IsRetryableStatus(status);
}

bool HTTPUtil::IsRetryableStatus(HTTPStatusCode status) {
	switch (status) {
	case HTTPStatusCode::RequestTimeout_408:
	case HTTPStatusCode::ImATeapot_418:
	case HTTPStatusCode::TooManyRequests_429:
		return true;
	// Server errors that describe the request or the server's abilities, not a passing condition.
	case HTTPStatusCode::NotImplemented_501:
	case HTTPStatusCode::HttpVersionNotSupported_505:
	case HTTPStatusCode::NetworkAuthenticationRequired_511:
		return false;
	default: {
		// Any other server error is eligible, as in the AWS SDKs.
		const auto code = static_cast<uint16_t>(status);
		return code >= 500 && code < 600;
	}
	}
}

bool HTTPUtil::IsIdempotent(RequestType type) {
	return type != RequestType::POST_REQUEST && type != RequestType::PATCH_REQUEST;
}

void HTTPUtil::PrepareAttempt(BaseRequest &request, idx_t attempt, idx_t max_attempts) {
	// default: requests are sent as-is
}

shared_ptr<HTTPRetryQuota> HTTPUtil::GetRetryQuota(const string &proto_host_port) {
	lock_guard<mutex> guard(retry_quota_lock);
	auto entry = retry_quotas.find(proto_host_port);
	if (entry != retry_quotas.end()) {
		return entry->second;
	}
	if (retry_quotas.size() >= MAX_RETRY_QUOTAS) {
		// Forget the host that has been quiet for longest; an idle quota would have been reset anyway.
		const auto now_ms = TimePoint::GetTickMs();
		auto victim = retry_quotas.begin();
		for (auto it = retry_quotas.begin(); it != retry_quotas.end(); ++it) {
			if (it->second->IdleMs(now_ms) > victim->second->IdleMs(now_ms)) {
				victim = it;
			}
		}
		retry_quotas.erase(victim);
	}
	auto quota = make_shared_ptr<HTTPRetryQuota>();
	retry_quotas.emplace(proto_host_port, quota);
	return quota;
}

unique_ptr<HTTPResponse> HTTPUtil::Request(BaseRequest &request) {
	unique_ptr<HTTPClient> client;
	return Request(request, client);
}

unique_ptr<HTTPResponse> HTTPUtil::Request(BaseRequest &request, unique_ptr<HTTPClient> &client) {
	auto response = ExecuteRequest(request, client);
	ApplyErrorPolicy(request, *response);
	return response;
}

unique_ptr<HTTPResponse> HTTPUtil::ExecuteRequest(BaseRequest &request, unique_ptr<HTTPClient> &client) {
	if (request.params.db && !request.params.skip_external_access_check) {
		// HTTP requests access an external resource - check this is allowed by the file access settings. This is the
		// central check for requests that do not go through the file system (e.g. the REST catalog calls of iceberg).
		auto &config = request.params.db->config;
		auto &access_path = request.params.access_path.empty() ? request.url : request.params.access_path;
		auto &services = request.params.db->GetContext();
		if (!config.CanAccessFile(services, access_path, FileType::FILE_TYPE_REGULAR)) {
			throw PermissionException("Cannot access \"%s\" - file system operations are disabled by configuration",
			                          access_path);
		}
	}
	const auto initial_cache_policy =
	    request.params.transport_manager ? HTTPClientCachePolicy::BYPASS_CACHE : HTTPClientCachePolicy::DEFAULT;
	auto retry_cache_policy = initial_cache_policy;
	auto send_attempt = [&]() {
		auto response = SendRequest(request, client);
		retry_cache_policy =
		    response && !response->HasRequestError() ? initial_cache_policy : HTTPClientCachePolicy::BYPASS_CACHE;
		return response;
	};
	auto prepare_retry = [&]() {
		if (!client) {
			// Client-free providers manage their own attempt state.
			return;
		}
		client.reset();
		client = InitializeClientWithPolicy(request, retry_cache_policy);
		if (!client) {
			throw InvalidConfigurationException("HTTP provider returned a null client during retry");
		}
	};
	return ExecuteRequestWithRetry(send_attempt, request, prepare_retry);
}

BaseRequest::BaseRequest(
    RequestType type, const string &url, const HTTPHeaders &headers, HTTPParams &params,
    std::function<HTTPResponseAction(const HTTPResponse &response)> response_headers_handler,
    std::function<HTTPResponseAction(const_data_ptr_t data, idx_t data_length)> response_content_handler)
    : type(type), url(url), headers(MergeHeaders(headers, params)), params(params),
      response_headers_handler(std::move(response_headers_handler)),
      response_content_handler(std::move(response_content_handler)) {
	HTTPUtil::DecomposeURL(url, path, proto_host_port);
}

bool BaseRequest::OnResponseHeaders(unique_ptr<HTTPResponse> response) noexcept {
	return response_delivery.OnHeaders(std::move(response), url, response_headers_handler);
}

bool BaseRequest::OnResponseContent(const_data_ptr_t data, idx_t data_length) noexcept {
	return response_delivery.OnContent(data, data_length, response_content_handler);
}

unique_ptr<HTTPResponse> BaseRequest::FinalizeResponse(HTTPRequestError error) {
	return response_delivery.Finalize(std::move(error), url);
}

void BaseRequest::ResponseDelivery::ApplyAction(HTTPResponseAction action) {
	switch (action) {
	case HTTPResponseAction::CONTINUE:
		break;
	case HTTPResponseAction::BUFFER:
	case HTTPResponseAction::BUFFER_BOUNDED:
		buffer_action = action;
		break;
	case HTTPResponseAction::STOP:
		callback_stopped = true;
		break;
	}
}

bool BaseRequest::ResponseDelivery::OnHeaders(
    unique_ptr<HTTPResponse> response, const string &url,
    const std::function<HTTPResponseAction(const HTTPResponse &)> &response_headers_handler) noexcept {
	if (callback_stopped || callback_exception) {
		return false;
	}
	try {
		D_ASSERT(response);
		D_ASSERT(!delivery_response);
		delivery_response = std::move(response);
		delivery_response->url = url;
		if (response_headers_handler) {
			ApplyAction(response_headers_handler(*delivery_response));
		}
	} catch (...) {
		callback_exception = std::current_exception();
	}
	return !callback_stopped && !callback_exception;
}

bool BaseRequest::ResponseDelivery::OnContent(
    const_data_ptr_t data, idx_t data_length,
    const std::function<HTTPResponseAction(const_data_ptr_t, idx_t)> &response_content_handler) noexcept {
	if (callback_stopped || callback_exception) {
		return false;
	}
	try {
		D_ASSERT(delivery_response);
		if (buffer_action == HTTPResponseAction::CONTINUE && response_content_handler) {
			auto action = response_content_handler(data, data_length);
			ApplyAction(action);
			if (callback_stopped) {
				return false;
			}
			if (action == HTTPResponseAction::CONTINUE) {
				return true;
			}
		}
		auto &body = delivery_response->body;
		if (buffer_action == HTTPResponseAction::BUFFER_BOUNDED) {
			const auto remaining = MAX_BOUNDED_BODY_SIZE > body.size() ? MAX_BOUNDED_BODY_SIZE - body.size() : 0;
			if (data_length > remaining) {
				delivery_response->body_truncated = true;
			}
			data_length = MinValue<idx_t>(data_length, remaining);
		}
		if (data_length > 0) {
			body.append(const_char_ptr_cast(data), data_length);
		}
	} catch (...) {
		callback_exception = std::current_exception();
	}
	return !callback_stopped && !callback_exception;
}

void BaseRequest::ResponseDelivery::Reset() {
	delivery_response.reset();
	buffer_action = HTTPResponseAction::CONTINUE;
	callback_stopped = false;
	callback_exception = nullptr;
}

unique_ptr<HTTPResponse> BaseRequest::ResponseDelivery::Finalize(HTTPRequestError error, const string &url) {
	if (callback_exception) {
		std::rethrow_exception(callback_exception);
	}
	if (!delivery_response) {
		delivery_response = make_uniq<HTTPResponse>(HTTPStatusCode::INVALID);
		delivery_response->url = url;
	}
	delivery_response->request_error = std::move(error);
	delivery_response->stopped_by_callback = callback_stopped;
	return std::move(delivery_response);
}

// Out-of-line destructors: force the symbols to be emitted and exported from the main WASM module so
// loadable side-module extensions (e.g. the aws/httpfs extensions) can link against them at load time.
BaseRequest::~BaseRequest() = default;
GetRequestInfo::~GetRequestInfo() = default;
PutRequestInfo::~PutRequestInfo() = default;
HeadRequestInfo::~HeadRequestInfo() = default;
DeleteRequestInfo::~DeleteRequestInfo() = default;
PostRequestInfo::~PostRequestInfo() = default;
PatchRequestInfo::~PatchRequestInfo() = default;

unique_ptr<HTTPClient> HTTPUtil::InitializeClient(HTTPParams &http_params, const string &proto_host_port) {
	return nullptr;
}

unique_ptr<HTTPClient> HTTPUtil::InitializeClientExtended(HTTPParams &http_params, const string &proto_host_port,
                                                          const HTTPClientInitializationOptions &) {
	return InitializeClient(http_params, proto_host_port);
}

void HTTPUtil::CloseClient(unique_ptr<HTTPClient> &&) {
	// default: no-op, client is destroyed
}

unique_ptr<HTTPClient> HTTPUtil::InitializeClientWithPolicy(BaseRequest &request, HTTPClientCachePolicy cache_policy) {
	HTTPClientInitializationOptions options;
	options.cache_policy = cache_policy;
	return InitializeClientExtended(request.params, request.proto_host_port, options);
}

unique_ptr<HTTPResponse> HTTPUtil::SendRequestOnce(BaseRequest &request, HTTPClient &client) {
	// When logging is enabled, we collect request timings
	if (request.params.logger) {
		request.have_request_timing = request.params.logger->ShouldLog(HTTPLogType::NAME, HTTPLogType::LEVEL);
	}

	unique_ptr<HTTPResponse> response;
	try {
		request.request_system_start = Timestamp::GetCurrentTimestamp();
		request.request_monotonic_start = TimePoint::Tick();
		response = client.Request(request);
	} catch (...) {
		request.request_monotonic_end = TimePoint::Tick();
		LogRequest(request, nullptr);
		throw;
	}
	request.request_monotonic_end = TimePoint::Tick();
	LogRequest(request, response ? response.get() : nullptr);
	return response;
}

unique_ptr<HTTPResponse> HTTPUtil::SendRequest(BaseRequest &request, unique_ptr<HTTPClient> &client) {
	const auto initial_cache_policy =
	    request.params.transport_manager ? HTTPClientCachePolicy::BYPASS_CACHE : HTTPClientCachePolicy::DEFAULT;
	if (!client) {
		if (initial_cache_policy == HTTPClientCachePolicy::BYPASS_CACHE) {
			client = InitializeClientWithPolicy(request, initial_cache_policy);
		} else {
			client = InitializeClient(request.params, request.proto_host_port);
		}
		if (!client) {
			throw InvalidConfigurationException(
			    "HTTP provider '%s' has no HTTP client for '%s', no HTTP request can be performed. Load an extension "
			    "that provides one (such as httpfs), or build with ENABLE_BUILTIN_HTTPLIB=ON",
			    GetName(), request.url);
		}
	}

	return SendRequestOnce(request, *client);
}

void HTTPUtil::LogRequest(BaseRequest &request, optional_ptr<HTTPResponse> response) {
	if (!request.params.logger || !request.params.logger->ShouldLog(HTTPLogType::NAME, HTTPLogType::LEVEL)) {
		return;
	}
	auto log_string = HTTPLogType::ConstructLogMessage(request, response, request.params.ShouldRedactLogs());
	request.params.logger->WriteLog(HTTPLogType::NAME, HTTPLogType::LEVEL, log_string);
}

void HTTPUtil::ParseHTTPProxyHost(string &proxy_value, string &hostname_out, idx_t &port_out, idx_t default_port) {
	auto sanitized_proxy_value = proxy_value;
	if (StringUtil::StartsWith(proxy_value, "http://")) {
		sanitized_proxy_value = proxy_value.substr(7);
	}
	auto proxy_split = StringUtil::Split(sanitized_proxy_value, ":");
	if (proxy_split.size() == 1) {
		hostname_out = proxy_split[0];
		port_out = default_port;
	} else if (proxy_split.size() == 2) {
		idx_t port;
		if (!TryCast::Operation<string_t, idx_t>(proxy_split[1], port, false)) {
			throw InvalidInputException("Failed to parse port from http_proxy '%s'", proxy_value);
		}
		hostname_out = proxy_split[0];
		port_out = port;
	} else {
		throw InvalidInputException("Failed to parse http_proxy '%s' into a host and port", proxy_value);
	}
}

namespace {

enum class URISchemeType { HTTP, HTTPS, NONE, OTHER };

struct URISchemeDetectionResult {
	string lower_scheme;
	URISchemeType scheme_type = URISchemeType::NONE;
};

bool IsValidSchemeChar(char c) {
	return std::isalnum(static_cast<unsigned char>(c)) || c == '+' || c == '.' || c == '-';
}

//! See https://datatracker.ietf.org/doc/html/rfc3986#section-3.1
URISchemeDetectionResult DetectURIScheme(const string &uri) {
	URISchemeDetectionResult result;
	auto colon_pos = uri.find(':');

	// No colon or it's before any non-scheme content
	if (colon_pos == string::npos || colon_pos == 0) {
		result.lower_scheme = "";
		result.scheme_type = URISchemeType::NONE;
		return result;
	}

	if (!std::isalpha(static_cast<unsigned char>(uri[0]))) {
		//! Scheme names consist of a sequence of characters beginning with a letter
		result.lower_scheme = "";
		result.scheme_type = URISchemeType::NONE;
		return result;
	}

	// Validate scheme characters
	for (size_t i = 1; i < colon_pos; ++i) {
		if (!IsValidSchemeChar(uri[i])) {
			//! Scheme can't contain this character, assume the URI has no scheme
			result.lower_scheme = "";
			result.scheme_type = URISchemeType::NONE;
			return result;
		}
	}

	string scheme = uri.substr(0, colon_pos);
	result.lower_scheme = StringUtil::Lower(scheme);

	if (result.lower_scheme == "http") {
		result.scheme_type = URISchemeType::HTTP;
		return result;
	}
	if (result.lower_scheme == "https") {
		result.scheme_type = URISchemeType::HTTPS;
		return result;
	}
	result.scheme_type = URISchemeType::OTHER;
	return result;
}

} // namespace

void HTTPUtil::DecomposeURL(const string &input, string &path_out, string &proto_host_port_out) {
	auto detection_result = DetectURIScheme(input);
	auto url = input;
	if (detection_result.scheme_type == URISchemeType::NONE) {
		//! Assume it's HTTP
		url = "http://" + url;
	}

	auto slash_pos = url.find('/', 8);
	if (slash_pos == string::npos) {
		throw IOException("URL needs to contain a '/' after the host");
	}
	proto_host_port_out = url.substr(0, slash_pos);

	path_out = url.substr(slash_pos);

	if (path_out.empty()) {
		throw IOException("URL needs to contain a path");
	}
}

static void ResetAttemptState(BaseRequest &request) {
	request.have_time_to_fst_byte = false;
	request.time_to_fst_byte_sec = 0;
	request.bytes_received = 0;
}

static HTTPRetryDecision GetRetryDecision(const BaseRequest &request, const HTTPResponse &response) {
	if (!HTTPUtil::IsIdempotent(request.type) || !response.ShouldRetry()) {
		return HTTPRetryDecision::Finish();
	}
	if (response.HasRequestError()) {
		return HTTPRetryDecision::Transient();
	}
	if (response.status == HTTPStatusCode::TooManyRequests_429 ||
	    response.status == HTTPStatusCode::ServiceUnavailable_503) {
		return HTTPRetryDecision::Throttled(response.HasHeader("Retry-After") ? response.GetHeaderValue("Retry-After")
		                                                                      : string());
	}
	return HTTPRetryDecision::Retry();
}

// Core retries eligible methods and responses within the shared budget.
// A coordinator-owned budget waits for the consumer's final outcome report.
unique_ptr<HTTPResponse> HTTPUtil::ExecuteRequestWithRetry(const std::function<unique_ptr<HTTPResponse>()> &on_request,
                                                           BaseRequest &request,
                                                           const std::function<void()> &retry_cb) {
	auto &params = request.params;
	HTTPRetryBudget local_retry_budget(params);
	auto retry_budget = request.retry_budget;
	if (!retry_budget) {
		retry_budget = local_retry_budget;
	}
	// Charge this request's host, even when a shared budget was bound to another host before.
	retry_budget->BindQuota(params.http_util.GetRetryQuota(request.proto_host_port));

	unique_ptr<HTTPResponse> response;
	const auto stop_reason = retry_budget->Run(
	    [&]() {
		    response.reset();
		    ResetAttemptState(request);
		    request.response_delivery.Reset();
		    // Attempts are numbered per operation, so a re-send after a correction counts as the attempt it is, the
		    // bound grows with such re-sends, which do not consume retries.
		    const auto attempt = retry_budget->BeginAttempt();
		    params.http_util.PrepareAttempt(request, attempt, retry_budget->MaxAttempts());
		    response = on_request();
		    if (!response) {
			    auto method = EnumUtil::ToString(request.type);
			    throw IOException("HTTP provider returned no response for HTTP %s to '%s'", method, request.url);
		    }
		    response->url = request.url;
		    return request.response_delivery.CallbackStopped() ? HTTPRetryDecision::Finish()
		                                                       : GetRetryDecision(request, *response);
	    },
	    retry_cb);

	// With a coordinator-owned budget the outcome is settled by the coordinator once it has validated the response:
	// an error document behind HTTP 200 is a failure or a retry there and must not refund the retry it consumed.
	response->retry_stop_reason = stop_reason;
	retry_budget->RecordStatusOutcome(stop_reason == HTTPRetryStopReason::NONE && response->Success());
	return response;
}

static string GetRetryNote(const BaseRequest &request, HTTPRetryStopReason stop_reason) {
	switch (stop_reason) {
	case HTTPRetryStopReason::NONE:
		return string();
	case HTTPRetryStopReason::RETRY_LIMIT:
		return " (retry limit reached)";
	case HTTPRetryStopReason::HOST_QUOTA:
		return StringUtil::Format(" (retry quota for '%s' exhausted: requests to this host keep failing)",
		                          request.proto_host_port);
	case HTTPRetryStopReason::CORRECTION_LIMIT:
		return " (request correction limit reached)";
	default:
		throw InternalException("Invalid HTTP retry stop reason");
	}
}

static void AppendRetryQuotaNote(const BaseRequest &request, HTTPResponse &response) {
	if (response.retry_stop_reason != HTTPRetryStopReason::HOST_QUOTA) {
		return;
	}
	const auto note = GetRetryNote(request, response.retry_stop_reason);
	// A received error keeps its status, the note goes to the field GetDiagnostic() reports.
	if (response.HasRequestError()) {
		auto &error = response.request_error;
		error = {error.GetType(), error.GetMessage() + note};
	} else {
		response.reason += note;
	}
}

void HTTPUtil::ApplyErrorPolicy(const BaseRequest &request, HTTPResponse &response) {
	if (response.Success() && response.retry_stop_reason == HTTPRetryStopReason::NONE) {
		return;
	}
	// Failed responses use the same reporting path, whether or not they were eligible for retry.
	bool return_error;
	switch (request.error_policy) {
	case HTTPErrorPolicy::RETURN_ERRORS:
		return_error = true;
		break;
	case HTTPErrorPolicy::THROW_REQUEST_ERRORS:
		return_error = !response.HasRequestError();
		break;
	case HTTPErrorPolicy::THROW_ALL_ERRORS:
		return_error = false;
		break;
	default:
		throw InternalException("Invalid HTTP error policy");
	}
	if (return_error) {
		AppendRetryQuotaNote(request, response);
		return;
	}
	const auto retry_note = GetRetryNote(request, response.retry_stop_reason);
	auto method = EnumUtil::ToString(request.type);
	if (!response.HasRequestError()) {
		throw HTTPException(response, "Request returned HTTP %d for HTTP %s to '%s'%s",
		                    static_cast<int>(response.status), method, request.url, retry_note);
	}
	throw IOException("%s error for HTTP %s to '%s'%s", response.GetDiagnostic(), method, request.url, retry_note);
}

void HTTPParams::Initialize(Context &context) {
	db = &context.GetDatabase();
	auto http_proxy_setting = Settings::Get<HTTPProxySetting>(db->config);
	if (!http_proxy_setting.empty()) {
		idx_t port;
		string host;
		HTTPUtil::ParseHTTPProxyHost(http_proxy_setting, host, port);
		http_proxy = host;
		http_proxy_port = port;
	}
	http_proxy_username = Settings::Get<HTTPProxyUsernameSetting>(*db);
	http_proxy_password = Settings::Get<HTTPProxyPasswordSetting>(*db);

	if (context.IsClient()) {
		logger = context.GetLoggerPtr();
	}
	// a session's own value wins over the database's
	retry_quota_throttled = Settings::Get<HTTPRetryQuotaThrottledSetting>(context);
	retry_throttled_wait_ms = Settings::Get<HTTPRetryThrottledWaitMsSetting>(context);
}

unique_ptr<HTTPParams> HTTPUtil::InitializeParameters(DatabaseInstance &db, const string &url) {
	FileLookupInfo info(url);
	return InitializeParameters(db.GetContext(), &info);
}

unique_ptr<HTTPParams> HTTPUtil::InitializeParameters(ClientContext &context, const string &url) {
	FileLookupInfo info(url);
	return InitializeParameters(context.GetContext(), &info);
}

unique_ptr<HTTPParams> HTTPUtil::InitializeParameters(Context &context, optional_ptr<FileLookupInfo> info) {
	auto result = make_uniq<HTTPParams>(*this);
	result->Initialize(context);
	return result;
}

unique_ptr<HTTPResponse> HTTPClient::Request(BaseRequest &request) {
	// Direct sends can reuse a request without entering the retry loop.
	request.response_delivery.Reset();
	switch (request.type) {
	case RequestType::GET_REQUEST:
		return Get(request.Cast<GetRequestInfo>());
	case RequestType::PUT_REQUEST:
		return Put(request.Cast<PutRequestInfo>());
	case RequestType::HEAD_REQUEST:
		return Head(request.Cast<HeadRequestInfo>());
	case RequestType::DELETE_REQUEST:
		return Delete(request.Cast<DeleteRequestInfo>());
	case RequestType::POST_REQUEST:
		return Post(request.Cast<PostRequestInfo>());
	case RequestType::OPTIONS_REQUEST:
		return Options(request.Cast<OptionsRequestInfo>());
	case RequestType::PATCH_REQUEST:
		return Patch(request.Cast<PatchRequestInfo>());
	default:
		throw InternalException("Unsupported request type");
	}
}

unique_ptr<HTTPResponse> HTTPClient::Patch(PatchRequestInfo &info) {
	throw NotImplementedException("PATCH request not implemented by this HTTP client");
}

bool HTTPClient::CanReuse(const HTTPParams &) const {
	return false;
}

bool HTTPUtil::IsHTTPProtocol(const string &url) {
	return StringUtil::StartsWith(url, "http://");
}
void HTTPUtil::BumpToSecureProtocol(string &url) {
	if (IsHTTPProtocol(url)) {
		url = "https://" + url.substr(7);
	}
}

string HTTPUtil::CreateSignatureV4(EncryptionUtil &encryption_util, const SignatureV4Params &sig_params) {
	hash_bytes canonical_request_hash;
	hash_str canonical_request_hash_str;
	sha256(encryption_util, const_data_ptr_cast(sig_params.canonical_request.data()),
	       sig_params.canonical_request.length(), canonical_request_hash);
	hex256(canonical_request_hash, canonical_request_hash_str);

	auto string_to_sign = "AWS4-HMAC-SHA256\n" + sig_params.datetime_now + "\n" + sig_params.credential_scope + "\n" +
	                      string(const_char_ptr_cast(canonical_request_hash_str), sizeof(hash_str));
	hash_bytes k_date, k_region, k_service, signing_key, signature;
	auto sign_key = "AWS4" + sig_params.secret_access_key;
	hmac256(encryption_util, sig_params.date_now, const_data_ptr_cast(sign_key.data()), sign_key.length(), k_date);
	hmac256(encryption_util, sig_params.region, k_date, k_region);
	hmac256(encryption_util, sig_params.service, k_region, k_service);
	hmac256(encryption_util, "aws4_request", k_service, signing_key);
	hmac256(encryption_util, string_to_sign, signing_key, signature);

	hash_str signature_str;
	hex256(signature, signature_str);
	return string(const_char_ptr_cast(signature_str), sizeof(hash_str));
}

} // namespace duckdb
